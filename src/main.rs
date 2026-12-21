mod auth;
mod config;
mod db;
mod db_migrate;
mod legacy_import;
mod sync;

use axum::{
    Router,
    extract::{ConnectInfo, DefaultBodyLimit, Query, Request, State},
    http::{
        HeaderValue, Method, StatusCode, Uri,
        header::{CACHE_CONTROL, REFERRER_POLICY, RETRY_AFTER, X_CONTENT_TYPE_OPTIONS},
        uri::PathAndQuery,
    },
    middleware::{self, Next},
    response::{Html, IntoResponse, Response},
    routing::get,
};
use sqlx::AnyPool;
use std::{
    collections::HashMap,
    net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr},
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    sync::Semaphore,
};
use tower_http::{
    compression::CompressionLayer,
    request_id::{MakeRequestUuid, PropagateRequestIdLayer, SetRequestIdLayer},
};
use tracing::Instrument;

#[derive(Clone)]
pub struct AppState {
    pub pool: AnyPool,
    pub dialect: String,
    config: Arc<config::Config>,
    limiter: RateLimiter,
    mailer: auth::Mailer,
    hash_slots: Arc<Semaphore>,
    dummy_password_hash: String,
}

async fn healthz(State(state): State<AppState>) -> Response {
    match sqlx::query("SELECT 1").execute(&state.pool).await {
        Ok(_) => (StatusCode::OK, "ok").into_response(),
        Err(error) => {
            tracing::error!("health check failed: {error}");
            StatusCode::SERVICE_UNAVAILABLE.into_response()
        }
    }
}

fn healthcheck_ip(bind: Option<&str>) -> IpAddr {
    match bind.and_then(|value| value.parse::<IpAddr>().ok()) {
        Some(IpAddr::V4(ip)) if ip.is_unspecified() => IpAddr::V4(Ipv4Addr::LOCALHOST),
        Some(IpAddr::V6(ip)) if ip.is_unspecified() => IpAddr::V6(Ipv6Addr::LOCALHOST),
        Some(ip) => ip,
        None => IpAddr::V4(Ipv4Addr::LOCALHOST),
    }
}

fn health_response_ok(response: &str) -> bool {
    let Some(status_line) = response.lines().next() else {
        return false;
    };
    let mut parts = status_line.split_whitespace();
    matches!(parts.next(), Some(version) if version.starts_with("HTTP/1."))
        && parts.next() == Some("200")
}

/// Probe mode for the Docker HEALTHCHECK, which has no HTTP client in the
/// runtime image. Exits non-zero unless `/healthz` answers 200.
async fn healthcheck() -> Result<(), Box<dyn std::error::Error>> {
    let port: u16 = std::env::var("PORT")
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(8080);
    let bind = std::env::var("BIND_ADDRESS").ok();
    let address = SocketAddr::new(healthcheck_ip(bind.as_deref()), port);
    let response = tokio::time::timeout(Duration::from_secs(3), async {
        let mut stream = tokio::net::TcpStream::connect(address).await?;
        stream
            .write_all(b"GET /healthz HTTP/1.0\r\nHost: localhost\r\n\r\n")
            .await?;
        let mut response = String::new();
        stream.take(512).read_to_string(&mut response).await?;
        Ok::<_, std::io::Error>(response)
    })
    .await??;
    if health_response_ok(&response) {
        Ok(())
    } else {
        Err("health check failed".into())
    }
}

#[derive(Clone, Copy, Eq, PartialEq, Hash)]
enum RateKind {
    Auth,
    Forgot,
    Reset,
}

impl RateKind {
    fn window(self) -> Duration {
        match self {
            Self::Auth => Duration::from_secs(60),
            Self::Forgot | Self::Reset => Duration::from_secs(600),
        }
    }
}

struct RateData {
    entries: HashMap<(IpAddr, RateKind), Window>,
    global: Window,
    cleaned: Instant,
}

struct Window {
    started: Instant,
    count: usize,
}

impl Window {
    /// Non-consuming check: would `allow` reject right now, and for how
    /// long? Lets `RateLimiter::allow` peek at both windows before
    /// consuming either, so a rejection at one layer never burns the
    /// budget of the other.
    fn exceeded(&self, now: Instant, duration: Duration, limit: usize) -> Option<u64> {
        let elapsed = now.duration_since(self.started);
        if elapsed < duration && self.count >= limit {
            let remaining = duration - elapsed;
            return Some(remaining.as_secs() + u64::from(remaining.subsec_nanos() != 0));
        }
        None
    }

    fn allow(&mut self, now: Instant, duration: Duration, limit: usize) -> Option<u64> {
        if let Some(wait) = self.exceeded(now, duration, limit) {
            return Some(wait);
        }
        if now.duration_since(self.started) >= duration {
            self.started = now;
            self.count = 0;
        }
        self.count += 1;
        None
    }
}

/// Bound on tracked per-IP windows. Beyond it, fresh addresses degrade
/// to global-only limiting instead of growing the map without bound
/// (rotated IPv6 sources could otherwise pin one entry per address for
/// the whole 10-minute Forgot/Reset window).
const MAX_RATE_ENTRIES: usize = 100_000;

#[derive(Clone)]
struct RateLimiter(Arc<Mutex<RateData>>);

impl RateLimiter {
    fn new() -> Self {
        Self(Arc::new(Mutex::new(RateData {
            entries: HashMap::new(),
            global: Window {
                started: Instant::now(),
                count: 0,
            },
            cleaned: Instant::now(),
        })))
    }

    fn allow(&self, ip: IpAddr, kind: Option<RateKind>, config: &config::Config) -> Option<u64> {
        let now = Instant::now();
        // A poisoned limiter must not take the whole API down: the
        // guarded state is plain counters, safe to keep using.
        let mut data = self
            .0
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if now.duration_since(data.cleaned) >= Duration::from_secs(60) {
            data.entries
                .retain(|(_, kind), window| now.duration_since(window.started) < kind.window());
            data.cleaned = now;
        }
        let limit = kind.map(|kind| match kind {
            RateKind::Auth => config.auth_rate_limit,
            RateKind::Forgot => config.forgot_rate_limit,
            RateKind::Reset => config.reset_rate_limit,
        });
        if let (Some(kind), Some(limit)) = (kind, limit)
            && let Some(window) = data.entries.get(&(ip, kind))
            && let Some(wait) = window.exceeded(now, kind.window(), limit)
        {
            return Some(wait);
        }
        if let Some(wait) = data
            .global
            .exceeded(now, Duration::from_secs(1), config.api_rate_limit)
        {
            return Some(wait);
        }
        if let (Some(kind), Some(limit)) = (kind, limit)
            && (data.entries.contains_key(&(ip, kind)) || data.entries.len() < MAX_RATE_ENTRIES)
        {
            let window = data.entries.entry((ip, kind)).or_insert(Window {
                started: now,
                count: 0,
            });
            let consumed = window.allow(now, kind.window(), limit);
            debug_assert!(consumed.is_none(), "per-IP window was peeked clean");
        }
        // NOTE: allow() must run unconditionally — never call it inside
        // debug_assert!, whose argument vanishes in release builds and
        // would silently disable limiting in production.
        let consumed = data
            .global
            .allow(now, Duration::from_secs(1), config.api_rate_limit);
        debug_assert!(consumed.is_none(), "global window was peeked clean");
        None
    }
}

fn canonical_ip(ip: IpAddr) -> IpAddr {
    match ip {
        IpAddr::V6(v6) => v6
            .to_ipv4_mapped()
            .map(IpAddr::V4)
            .unwrap_or(IpAddr::V6(v6)),
        other => other,
    }
}

async fn limit_api(State(state): State<AppState>, request: Request, next: Next) -> Response {
    let kind = if request.method() == Method::POST {
        match request.uri().path() {
            "/auth" => Some(RateKind::Auth),
            "/forgot-password" => Some(RateKind::Forgot),
            "/reset-password" => Some(RateKind::Reset),
            _ => None,
        }
    } else {
        None
    };
    // Production serving always installs ConnectInfo; anything else
    // (tests, embeddings) falls back to loopback instead of panicking
    // per request — all such callers then share one bucket, fail-closed.
    let peer_ip = canonical_ip(
        request
            .extensions()
            .get::<ConnectInfo<SocketAddr>>()
            .map(|info| info.0.ip())
            .unwrap_or(IpAddr::V4(Ipv4Addr::LOCALHOST)),
    );
    let ip = if state.config.trusted_proxy_ip == Some(peer_ip) {
        request
            .headers()
            .get_all("x-forwarded-for")
            .iter()
            .next_back()
            .and_then(|value| value.to_str().ok())
            .and_then(|value| value.rsplit(',').next())
            .and_then(|value| value.trim().parse::<IpAddr>().ok())
            .map(canonical_ip)
            .unwrap_or(peer_ip)
    } else {
        peer_ip
    };
    if let Some(wait) = state.limiter.allow(ip, kind, &state.config) {
        return (
            StatusCode::TOO_MANY_REQUESTS,
            [(RETRY_AFTER, wait.to_string())],
        )
            .into_response();
    }
    next.run(request).await
}

fn html_escape(value: &str) -> String {
    let mut escaped = String::with_capacity(value.len());
    for ch in value.chars() {
        match ch {
            '&' => escaped.push_str("&amp;"),
            '<' => escaped.push_str("&lt;"),
            '>' => escaped.push_str("&gt;"),
            '"' => escaped.push_str("&quot;"),
            '\'' => escaped.push_str("&#39;"),
            _ => escaped.push(ch),
        }
    }
    escaped
}

fn reset_deeplink_link(base_url: &str, token: &str) -> String {
    let query = url::form_urlencoded::Serializer::new(String::new())
        .append_pair("base_url", base_url)
        .append_pair("token", token)
        .finish();
    format!("kotatsu://reset-password?{query}")
}

fn render_reset_template(template: &str, js_link: &str, html_link: &str) -> String {
    const JS_PLACEHOLDER: &str = "\"{{{deep_link}}}\"";
    const HTML_PLACEHOLDER: &str = "{{deep_link}}";
    let mut output = String::with_capacity(template.len() + js_link.len() + html_link.len());
    let mut rest = template;
    loop {
        let js = rest.find(JS_PLACEHOLDER);
        let html = rest.find(HTML_PLACEHOLDER);
        match (js, html) {
            (Some(js_pos), html_pos) if html_pos.is_none_or(|h| js_pos <= h) => {
                output.push_str(&rest[..js_pos]);
                output.push_str(js_link);
                rest = &rest[js_pos + JS_PLACEHOLDER.len()..];
            }
            (_, Some(html_pos)) => {
                output.push_str(&rest[..html_pos]);
                output.push_str(html_link);
                rest = &rest[html_pos + HTML_PLACEHOLDER.len()..];
            }
            (None, None) => {
                output.push_str(rest);
                break;
            }
            (Some(_), None) => unreachable!("guarded arm covers this case"),
        }
    }
    output
}

async fn reset_deeplink(
    State(state): State<AppState>,
    Query(query): Query<HashMap<String, String>>,
) -> Response {
    let Some(token) = query.get("token").filter(|token| !token.trim().is_empty()) else {
        return (StatusCode::BAD_REQUEST, "Missing token").into_response();
    };
    let link = reset_deeplink_link(&state.config.base_url, token);
    let js_link = serde_json::to_string(&link)
        .expect("serializing a string cannot fail")
        .replace('<', "\\u003c")
        .replace('>', "\\u003e");
    let html = render_reset_template(
        include_str!("../templates/reset-password.hbs"),
        &js_link,
        &html_escape(&link),
    );
    let mut response = Html(html).into_response();
    let headers = response.headers_mut();
    headers.insert(CACHE_CONTROL, HeaderValue::from_static("no-store"));
    headers.insert(REFERRER_POLICY, HeaderValue::from_static("no-referrer"));
    headers.insert(X_CONTENT_TYPE_OPTIONS, HeaderValue::from_static("nosniff"));
    response
}

async fn log_request_id(request: Request, next: Next) -> Response {
    let request_id = request
        .headers()
        .get("x-request-id")
        .and_then(|value| value.to_str().ok())
        .unwrap_or("-")
        .to_owned();
    let method = request.method().clone();
    let path = request.uri().path().to_owned();
    let span = tracing::info_span!(
        "request",
        request_id = %request_id,
        method = %method,
        path = %path
    );
    next.run(request).instrument(span).await
}

async fn normalize_path(mut request: Request, next: Next) -> Response {
    let path = request.uri().path();
    if path.contains("//") {
        let mut normalized = String::with_capacity(path.len());
        let mut previous_slash = false;
        for ch in path.chars() {
            if ch == '/' {
                if !previous_slash {
                    normalized.push(ch);
                }
                previous_slash = true;
            } else {
                normalized.push(ch);
                previous_slash = false;
            }
        }
        if let Some(query) = request.uri().query() {
            normalized.push('?');
            normalized.push_str(query);
        }
        if let Ok(path_and_query) = normalized.parse::<PathAndQuery>() {
            let mut parts = request.uri().clone().into_parts();
            parts.path_and_query = Some(path_and_query);
            if let Ok(uri) = Uri::from_parts(parts) {
                *request.uri_mut() = uri;
            }
        }
    }
    next.run(request).await
}

const USAGE: &str = "usage: kotatsu-sync [--healthcheck | --help | migrate-db [--replace] <source-url> <target-url> | migrate-legacy [--replace] <legacy-mysql-url> <target-url>]";

enum Command {
    Serve,
    Healthcheck,
    Help,
    MigrateDb {
        source: String,
        target: String,
        replace: bool,
    },
    LegacyImport {
        source: String,
        target: String,
        replace: bool,
    },
}

fn parse_command(args: &[String]) -> std::io::Result<Command> {
    let rest = args.get(1..).unwrap_or(&[]);
    match rest {
        [] => Ok(Command::Serve),
        [flag] if flag == "--healthcheck" => Ok(Command::Healthcheck),
        [flag] if flag == "--help" || flag == "-h" => Ok(Command::Help),
        [command, tail @ ..] if command == "migrate-db" || command == "migrate-legacy" => {
            let mut replace = false;
            let mut positional = Vec::new();
            for arg in tail {
                match arg.as_str() {
                    "--replace" => replace = true,
                    "--help" | "-h" => return Ok(Command::Help),
                    value if value.starts_with('-') => {
                        return Err(std::io::Error::new(
                            std::io::ErrorKind::InvalidInput,
                            format!("unknown option: {value}\n{USAGE}"),
                        ));
                    }
                    value => positional.push(value.to_owned()),
                }
            }
            if positional.len() != 2 {
                return Err(std::io::Error::new(std::io::ErrorKind::InvalidInput, USAGE));
            }
            if command == "migrate-legacy" {
                Ok(Command::LegacyImport {
                    source: positional[0].clone(),
                    target: positional[1].clone(),
                    replace,
                })
            } else {
                Ok(Command::MigrateDb {
                    source: positional[0].clone(),
                    target: positional[1].clone(),
                    replace,
                })
            }
        }
        [other, ..] => Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            format!("unknown command or option: {other}\n{USAGE}"),
        )),
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<String> = std::env::args().collect();
    let command = parse_command(&args)?;
    match &command {
        Command::Healthcheck => return healthcheck().await,
        Command::Help => {
            println!("{USAGE}");
            return Ok(());
        }
        Command::Serve | Command::MigrateDb { .. } | Command::LegacyImport { .. } => {}
    }
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()),
        )
        .init();
    match command {
        Command::MigrateDb {
            source,
            target,
            replace,
        } => {
            db_migrate::run(&source, &target, replace).await?;
            return Ok(());
        }
        Command::LegacyImport {
            source,
            target,
            replace,
        } => {
            legacy_import::run(&source, &target, replace).await?;
            return Ok(());
        }
        Command::Serve => {}
        Command::Healthcheck | Command::Help => unreachable!("handled above"),
    }
    let config = config::Config::from_env()?;
    if matches!(config.mail, config::MailConfig::Console) {
        tracing::warn!(
            "MAIL_PROVIDER=console: password-reset links containing live tokens are written to the log; configure SMTP before production use"
        );
    }
    let mailer = auth::Mailer::new(&config.mail)?;
    let address = SocketAddr::new(config.bind_address, config.port);
    let (pool, dialect) = db::connect().await?;
    db::migrate(&pool, &dialect).await?;
    sync::migrate(&pool, &dialect).await?;
    let hash_slots = Arc::new(Semaphore::new(config.password_concurrency));
    let dummy_password_hash = auth::dummy_password_hash();
    let state = AppState {
        pool,
        dialect,
        config: Arc::new(config),
        limiter: RateLimiter::new(),
        mailer,
        hash_slots,
        dummy_password_hash,
    };
    let api = Router::new()
        .merge(auth::routes())
        .merge(sync::routes())
        .route("/healthz", get(healthz))
        .route("/deeplink/reset-password", get(reset_deeplink))
        .route_layer(middleware::from_fn_with_state(state.clone(), limit_api));
    let routes = Router::new()
        .route("/", get(|| async { "Alive" }))
        .merge(api)
        .layer(DefaultBodyLimit::max(64 * 1024 * 1024))
        .with_state(state);
    // A fallback service is used so URI normalization runs before the inner router matches.
    let request_id = axum::http::HeaderName::from_static("x-request-id");
    let app = Router::new()
        .fallback_service(routes)
        .layer(middleware::from_fn(normalize_path))
        .layer(CompressionLayer::new())
        .layer(middleware::from_fn(log_request_id))
        .layer(PropagateRequestIdLayer::new(request_id.clone()))
        .layer(SetRequestIdLayer::new(request_id, MakeRequestUuid));
    let listener = tokio::net::TcpListener::bind(address).await?;
    tracing::info!("listening on {address}");
    #[cfg(unix)]
    let mut terminate = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
    axum::serve(
        listener,
        app.into_make_service_with_connect_info::<SocketAddr>(),
    )
    .with_graceful_shutdown(async move {
        #[cfg(unix)]
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {},
            _ = terminate.recv() => {},
        }
        #[cfg(not(unix))]
        let _ = tokio::signal::ctrl_c().await;
    })
    .await?;
    Ok(())
}

#[cfg(test)]
pub(crate) static MYSQL_TEST_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

#[cfg(test)]
mod tests {
    use super::*;

    fn test_config() -> config::Config {
        config::Config {
            port: 8080,
            bind_address: "127.0.0.1".parse().expect("loopback"),
            trusted_proxy_ip: None,
            jwt_secret: "test-secret-that-is-long-enough-for-tests".into(),
            base_url: "http://127.0.0.1:8080".into(),
            allow_new_register: true,
            api_rate_limit: 10,
            auth_rate_limit: 1,
            forgot_rate_limit: 1,
            reset_rate_limit: 1,
            password_concurrency: 2,
            mail: config::MailConfig::Console,
        }
    }

    fn args(values: &[&str]) -> Vec<String> {
        values.iter().map(|value| value.to_string()).collect()
    }

    #[test]
    fn healthcheck_parses_status_and_bind_address() {
        assert!(health_response_ok("HTTP/1.1 200 OK\r\n\r\nok"));
        assert!(health_response_ok("HTTP/1.0 200 OK\r\n\r\n"));
        assert!(!health_response_ok(
            "HTTP/1.1 503 Service Unavailable\r\n\r\n"
        ));
        assert!(!health_response_ok("garbage 200 OK\r\n\r\n"));
        assert_eq!(
            healthcheck_ip(Some("0.0.0.0")),
            IpAddr::V4(Ipv4Addr::LOCALHOST)
        );
        assert_eq!(healthcheck_ip(Some("::")), IpAddr::V6(Ipv6Addr::LOCALHOST));
        assert_eq!(
            healthcheck_ip(Some("10.0.0.5")),
            "10.0.0.5".parse::<IpAddr>().expect("address")
        );
        assert_eq!(healthcheck_ip(None), IpAddr::V4(Ipv4Addr::LOCALHOST));
    }

    #[test]
    fn reset_template_substitutes_once_and_encodes_token() {
        let template = "<script>window.location.href = \"{{{deep_link}}}\";</script><a href=\"{{deep_link}}\">click</a>";
        let js = "\"\\\"{{deep_link}}\\\" <script>\"";
        let html = "&lt;{{deep_link}}&gt;";
        let rendered = render_reset_template(template, js, html);
        assert_eq!(
            rendered,
            format!("<script>window.location.href = {js};</script><a href=\"{html}\">click</a>")
        );

        let link = reset_deeplink_link("https://sync.example.org", "a&b={{deep_link}}");
        assert!(link.starts_with(
            "kotatsu://reset-password?base_url=https%3A%2F%2Fsync.example.org&token="
        ));
        assert_eq!(link.matches('&').count(), 1);
        assert!(link.contains("%7B%7Bdeep_link%7D%7D"));
    }

    #[test]
    fn rejected_per_ip_requests_do_not_consume_global_budget() {
        let limiter = RateLimiter::new();
        let config = test_config();
        let ip: IpAddr = "10.0.0.1".parse().expect("ip");
        assert!(limiter.allow(ip, Some(RateKind::Auth), &config).is_none());
        assert!(limiter.allow(ip, Some(RateKind::Auth), &config).is_some());
        assert_eq!(limiter.0.lock().expect("limiter").global.count, 1);
        assert!(
            limiter
                .allow(
                    "10.0.0.2".parse().expect("other ip"),
                    Some(RateKind::Auth),
                    &config
                )
                .is_none()
        );
    }

    #[test]
    fn canonicalizes_ipv4_mapped_addresses() {
        let mapped: IpAddr = "::ffff:10.0.0.1".parse().expect("mapped");
        assert_eq!(
            canonical_ip(mapped),
            "10.0.0.1".parse::<IpAddr>().expect("v4")
        );
        assert_eq!(
            canonical_ip("::1".parse().expect("v6")),
            "::1".parse::<IpAddr>().expect("v6")
        );
    }

    #[test]
    fn parses_only_known_cli_commands() {
        assert!(matches!(
            parse_command(&args(&["kotatsu-sync"])).expect("serve"),
            Command::Serve
        ));
        assert!(matches!(
            parse_command(&args(&["kotatsu-sync", "--healthcheck"])).expect("healthcheck"),
            Command::Healthcheck
        ));
        assert!(matches!(
            parse_command(&args(&["kotatsu-sync", "--help"])).expect("help"),
            Command::Help
        ));
        assert!(parse_command(&args(&["kotatsu-sync", "migrate_db"])).is_err());
        assert!(
            parse_command(&args(&[
                "kotatsu-sync",
                "migrate-db",
                "a",
                "b",
                "--healthcheck"
            ]))
            .is_err()
        );
        assert!(matches!(
            parse_command(&args(&[
                "kotatsu-sync",
                "migrate-db",
                "--replace",
                "source",
                "target"
            ]))
            .expect("migrate"),
            Command::MigrateDb { replace: true, .. }
        ));
        assert!(matches!(
            parse_command(&args(&[
                "kotatsu-sync",
                "migrate-legacy",
                "mysql://legacy/db",
                "target.sqlite"
            ]))
            .expect("legacy"),
            Command::LegacyImport { replace: false, .. }
        ));
    }
}
