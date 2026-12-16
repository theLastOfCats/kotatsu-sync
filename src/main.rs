mod auth;
mod config;
mod db;
mod db_migrate;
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
    net::{IpAddr, SocketAddr},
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

/// Probe mode for the Docker HEALTHCHECK, which has no HTTP client in the
/// runtime image. Exits non-zero unless `/healthz` answers 200.
async fn healthcheck() -> Result<(), Box<dyn std::error::Error>> {
    let port: u16 = std::env::var("PORT")
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(8080);
    let mut stream = tokio::time::timeout(
        Duration::from_secs(2),
        tokio::net::TcpStream::connect(("127.0.0.1", port)),
    )
    .await??;
    stream
        .write_all(b"GET /healthz HTTP/1.0\r\nHost: 127.0.0.1\r\n\r\n")
        .await?;
    let mut response = String::new();
    stream.take(512).read_to_string(&mut response).await?;
    if response.contains(" 200") {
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
    fn allow(&mut self, now: Instant, duration: Duration, limit: usize) -> Option<u64> {
        let elapsed = now.duration_since(self.started);
        if elapsed >= duration {
            self.started = now;
            self.count = 0;
        } else if self.count >= limit {
            let remaining = duration - elapsed;
            return Some(remaining.as_secs() + u64::from(remaining.subsec_nanos() != 0));
        }
        self.count += 1;
        None
    }
}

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
        let mut data = self.0.lock().expect("rate limiter mutex poisoned");
        if let Some(wait) = data
            .global
            .allow(now, Duration::from_secs(1), config.api_rate_limit)
        {
            return Some(wait);
        }
        if now.duration_since(data.cleaned) >= Duration::from_secs(60) {
            data.entries
                .retain(|(_, kind), window| now.duration_since(window.started) < kind.window());
            data.cleaned = now;
        }
        let kind = kind?;
        let limit = match kind {
            RateKind::Auth => config.auth_rate_limit,
            RateKind::Forgot => config.forgot_rate_limit,
            RateKind::Reset => config.reset_rate_limit,
        };
        data.entries
            .entry((ip, kind))
            .or_insert(Window {
                started: now,
                count: 0,
            })
            .allow(now, kind.window(), limit)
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
    let peer_ip = request
        .extensions()
        .get::<ConnectInfo<SocketAddr>>()
        .expect("connection information missing")
        .0
        .ip();
    let ip = if state.config.trusted_proxy_ip == Some(peer_ip) {
        request
            .headers()
            .get_all("x-forwarded-for")
            .iter()
            .next_back()
            .and_then(|value| value.to_str().ok())
            .and_then(|value| value.rsplit(',').next())
            .and_then(|value| value.trim().parse::<IpAddr>().ok())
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

async fn reset_deeplink(
    State(state): State<AppState>,
    Query(query): Query<HashMap<String, String>>,
) -> Response {
    let Some(token) = query.get("token").filter(|token| !token.trim().is_empty()) else {
        return (StatusCode::BAD_REQUEST, "Missing token").into_response();
    };
    let link = format!(
        "kotatsu://reset-password?base_url={}&token={token}",
        state.config.base_url
    );
    let js_link = serde_json::to_string(&link)
        .expect("serializing a string cannot fail")
        .replace('<', "\\u003c")
        .replace('>', "\\u003e");
    let html = include_str!("../templates/reset-password.hbs")
        .replace("\"{{{deep_link}}}\"", &js_link)
        .replace("{{deep_link}}", &html_escape(&link));
    let mut response = Html(html).into_response();
    let headers = response.headers_mut();
    headers.insert(CACHE_CONTROL, HeaderValue::from_static("no-store"));
    headers.insert(REFERRER_POLICY, HeaderValue::from_static("no-referrer"));
    headers.insert(X_CONTENT_TYPE_OPTIONS, HeaderValue::from_static("nosniff"));
    response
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

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<String> = std::env::args().collect();
    if args.iter().any(|arg| arg == "--healthcheck") {
        return healthcheck().await;
    }
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()),
        )
        .init();
    if args.get(1).map(String::as_str) == Some("migrate-db") {
        let mut replace = false;
        let mut positional = Vec::new();
        for arg in args.iter().skip(2) {
            match arg.as_str() {
                "--replace" => replace = true,
                "--help" | "-h" => {
                    println!(
                        "usage: kotatsu-sync migrate-db [--replace] <source-url> <target-url>"
                    );
                    return Ok(());
                }
                value if value.starts_with('-') => {
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::InvalidInput,
                        format!("unknown option: {value}"),
                    )
                    .into());
                }
                value => positional.push(value),
            }
        }
        if positional.len() != 2 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "usage: kotatsu-sync migrate-db [--replace] <source-url> <target-url>",
            )
            .into());
        }
        db_migrate::run(positional[0], positional[1], replace).await?;
        return Ok(());
    }
    let config = config::Config::from_env()?;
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
        .route_layer(middleware::from_fn_with_state(state.clone(), limit_api));
    let routes = Router::new()
        .route("/", get(|| async { "Alive" }))
        .route("/healthz", get(healthz))
        .route("/deeplink/reset-password", get(reset_deeplink))
        .merge(api)
        .layer(DefaultBodyLimit::max(64 * 1024 * 1024))
        .with_state(state);
    // A fallback service is used so URI normalization runs before the inner router matches.
    let request_id = axum::http::HeaderName::from_static("x-request-id");
    let app = Router::new()
        .fallback_service(routes)
        .layer(middleware::from_fn(normalize_path))
        .layer(CompressionLayer::new())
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
