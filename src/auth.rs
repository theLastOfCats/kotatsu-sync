use crate::{AppState, config::MailConfig, html_escape};
use argon2::{
    Algorithm as Argon2Algorithm, Argon2, Params, Version,
    password_hash::{PasswordHasher, PasswordVerifier, phc::PasswordHash},
};
use axum::{
    Json, Router,
    extract::{DefaultBodyLimit, State, rejection::JsonRejection},
    http::{
        HeaderMap, StatusCode,
        header::{AUTHORIZATION, RETRY_AFTER},
    },
    response::{IntoResponse, Response},
    routing::{get, post},
};
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use jsonwebtoken::{Algorithm, DecodingKey, EncodingKey, Header, Validation, decode, encode};
use lettre::{
    AsyncSmtpTransport, AsyncTransport, Message, Tokio1Executor,
    message::{Mailbox, MultiPart},
    transport::smtp::{
        authentication::Credentials,
        client::{Tls, TlsParameters},
    },
};
use rand::{TryRng, rngs::SysRng};
use serde::{Deserialize, Serialize};
use serde_json::json;
use sha2::{Digest, Sha256};
use sqlx::{Row, any::AnyRow};
use std::time::{SystemTime, UNIX_EPOCH};

const ISSUER: &str = "http://0.0.0.0:8080/";
const AUDIENCE: &str = "http://0.0.0.0:8080/resource";
const WRONG_PASSWORD: &str = "Wrong password";
const INVALID_TOKEN: &str = "Invalid or expired token";

type ApiResult = Result<Response, ApiError>;

enum ApiError {
    Status(StatusCode),
    PasswordBusy,
}

impl From<StatusCode> for ApiError {
    fn from(status: StatusCode) -> Self {
        Self::Status(status)
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        match self {
            Self::Status(status) => status.into_response(),
            Self::PasswordBusy => (
                StatusCode::SERVICE_UNAVAILABLE,
                [(RETRY_AFTER, "1")],
                "Password service is busy",
            )
                .into_response(),
        }
    }
}

#[derive(Clone)]
pub enum Mailer {
    Console,
    Smtp {
        from: Mailbox,
        transport: Box<AsyncSmtpTransport<Tokio1Executor>>,
    },
}

impl Mailer {
    pub fn new(config: &MailConfig) -> Result<Self, Box<dyn std::error::Error>> {
        match config {
            MailConfig::Console => Ok(Self::Console),
            MailConfig::Smtp(config) => {
                let params = TlsParameters::new(config.host.clone())?;
                let tls = if config.port == 465 {
                    Tls::Wrapper(params)
                } else if !config.username.is_empty() {
                    Tls::Required(params)
                } else {
                    // Unauthenticated local relays such as Mailpit need not offer STARTTLS.
                    Tls::Opportunistic(params)
                };
                let mut builder =
                    AsyncSmtpTransport::<Tokio1Executor>::builder_dangerous(&config.host)
                        .port(config.port)
                        .tls(tls);
                if !config.username.is_empty() {
                    builder = builder.credentials(Credentials::new(
                        config.username.clone(),
                        config.password.clone(),
                    ));
                }
                Ok(Self::Smtp {
                    from: config.from.parse()?,
                    transport: Box::new(builder.build()),
                })
            }
        }
    }

    async fn send_reset(&self, to: &str, link: &str) -> Result<(), String> {
        let text = format!("You can reset your password at {link}");
        match self {
            Self::Console => {
                tracing::info!("Password reset email to {to}: {text}");
                Ok(())
            }
            Self::Smtp { from, transport } => {
                let escaped = html_escape(link);
                let html = format!(
                    "<!DOCTYPE html><html><body><p>We received a request to reset your password.</p><p>You can reset your password at <a href=\"{escaped}\">{escaped}</a></p><p>If you didn't make this request, please ignore this email.</p></body></html>"
                );
                let to = to.parse::<Mailbox>().map_err(|e| e.to_string())?;
                let message = Message::builder()
                    .from(from.clone())
                    .to(to)
                    .subject("Password reset")
                    .multipart(MultiPart::alternative_plain_html(text, html))
                    .map_err(|e| e.to_string())?;
                transport.send(message).await.map_err(|e| e.to_string())?;
                Ok(())
            }
        }
    }
}

#[derive(Deserialize)]
struct LoginRequest {
    email: String,
    password: String,
}

#[derive(Deserialize)]
struct ForgotRequest {
    email: String,
}

#[derive(Deserialize)]
struct ResetRequest {
    reset_token: String,
    password: String,
}

#[derive(Serialize, Deserialize)]
struct Claims {
    iss: String,
    aud: String,
    exp: u64,
    user_id: i64,
    version: i64,
}

fn now() -> i64 {
    // A clock set before the epoch (dead RTC) yields 0 instead of
    // panicking inside every auth handler.
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_secs() as i64)
        .unwrap_or(0)
}

fn failure(context: &str, error: impl std::fmt::Display) -> StatusCode {
    tracing::error!("{context}: {error}");
    StatusCode::INTERNAL_SERVER_ERROR
}

pub(crate) fn normalize_email(email: &str) -> String {
    email.trim().to_lowercase()
}

fn argon2_hash(password: &str) -> Result<String, String> {
    let params = Params::new(65536, 3, 4, Some(32)).map_err(|e| e.to_string())?;
    Argon2::new(Argon2Algorithm::Argon2id, Version::V0x13, params)
        .hash_password(password.as_bytes())
        .map(|hash| hash.to_string())
        .map_err(|e| e.to_string())
}

/// Well-formed hash of a non-credential, computed once at startup so a
/// login for a missing account can pay the same Argon2 cost as a real
/// password check instead of leaking account existence through timing.
pub fn dummy_password_hash() -> String {
    argon2_hash("kotatsu-sync timing dummy; not a credential")
        .expect("hashing the timing dummy cannot fail")
}

fn decode_user(row: AnyRow) -> Result<(i64, String, i64), sqlx::Error> {
    Ok((
        row.try_get("id")?,
        row.try_get("password_hash")?,
        row.try_get("token_version")?,
    ))
}

async fn find_user(
    state: &AppState,
    email: &str,
) -> Result<Option<(i64, String, i64)>, sqlx::Error> {
    crate::db::query(
        &state.dialect,
        "SELECT id, password_hash, token_version FROM users WHERE email = ?",
    )
    .bind(email)
    .fetch_optional(&state.pool)
    .await?
    .map(decode_user)
    .transpose()
}

async fn hash_password(state: &AppState, password: String) -> Result<String, ApiError> {
    let permit = state
        .hash_slots
        .clone()
        .try_acquire_owned()
        .map_err(|_| ApiError::PasswordBusy)?;
    tokio::task::spawn_blocking(move || {
        let _permit = permit;
        argon2_hash(&password)
    })
    .await
    .map_err(|e| ApiError::from(failure("password hash task", e)))?
    .map_err(|e| ApiError::from(failure("password hash", e)))
}

async fn verify_password(
    state: &AppState,
    password: String,
    stored: String,
) -> Result<bool, ApiError> {
    let permit = state
        .hash_slots
        .clone()
        .try_acquire_owned()
        .map_err(|_| ApiError::PasswordBusy)?;
    // A malformed stored hash (corrupt import, manual edit) must pay the
    // same Argon2 cost as a well-formed wrong password; falling through
    // instantly would reveal account existence/corruption by timing.
    // The dummy verification result is discarded: the dummy password is
    // a fixed string in the source and must never authenticate anyone.
    let malformed = PasswordHash::new(&stored).is_err();
    let effective = if malformed {
        state.dummy_password_hash.clone()
    } else {
        stored
    };
    let verified = tokio::task::spawn_blocking(move || {
        let _permit = permit;
        PasswordHash::new(&effective).is_ok_and(|hash| {
            Argon2::default()
                .verify_password(password.as_bytes(), &hash)
                .is_ok()
        })
    })
    .await
    .map_err(|e| ApiError::from(failure("password verification task", e)))?;
    Ok(verified && !malformed)
}

fn password_valid(password: &str) -> bool {
    (2..=24).contains(&password.encode_utf16().count())
}

async fn login(
    State(state): State<AppState>,
    request: Result<Json<LoginRequest>, JsonRejection>,
) -> ApiResult {
    let Json(request) = match request {
        Ok(json) => json,
        Err(_) => return Ok((StatusCode::BAD_REQUEST, "Invalid JSON").into_response()),
    };
    if !password_valid(&request.password) {
        return Ok((StatusCode::BAD_REQUEST, "400: java.lang.IllegalArgumentException: Password should be from 2 to 24 characters long").into_response());
    }
    let email = normalize_email(&request.email);
    let email_length = email.encode_utf16().count();
    // The character bound mirrors MySQL VARCHAR(320) semantics: UTF-16
    // length alone can pass while the stored form exceeds 320 characters
    // after Unicode lowercase expansion.
    if !(5..=320).contains(&email_length)
        || email.chars().count() > 320
        || !email.contains('@')
        || email.bytes().any(|byte| byte < 0x20 || byte == 0x7f)
    {
        return Ok((
            StatusCode::BAD_REQUEST,
            "400: java.lang.IllegalArgumentException: Invalid email address",
        )
            .into_response());
    }
    let mut user = find_user(&state, &email)
        .await
        .map_err(|e| failure("finding user", e))?;
    let mut newly_created = false;
    if user.is_none() && state.config.allow_new_register {
        let hash = hash_password(&state, request.password.clone()).await?;
        match crate::db::query(
            &state.dialect,
            "INSERT INTO users (email, password_hash) VALUES (?, ?)",
        )
        .bind(&email)
        .bind(&hash)
        .execute(&state.pool)
        .await
        {
            Ok(result) => {
                newly_created = true;
                if let Some(id) = result.last_insert_id() {
                    user = Some((id, hash, 0));
                } else {
                    user = find_user(&state, &email)
                        .await
                        .map_err(|e| failure("finding created user", e))?;
                }
            }
            Err(error)
                if error
                    .as_database_error()
                    .is_some_and(|e| e.is_unique_violation()) =>
            {
                user = find_user(&state, &email)
                    .await
                    .map_err(|e| failure("finding concurrently created user", e))?;
            }
            Err(error) => return Err(failure("creating user", error).into()),
        }
    }
    let Some((id, stored, version)) = user else {
        // Pay the same Argon2 cost as a failed password check so the
        // response time does not reveal that the account does not exist.
        // Propagate PasswordBusy as well, otherwise a saturated password
        // service would answer 503 for existing accounts and 400 for
        // missing ones, revealing account existence under load.
        verify_password(&state, request.password, state.dummy_password_hash.clone()).await?;
        return Ok((StatusCode::BAD_REQUEST, WRONG_PASSWORD).into_response());
    };
    if !newly_created && !verify_password(&state, request.password, stored).await? {
        return Ok((StatusCode::BAD_REQUEST, WRONG_PASSWORD).into_response());
    }
    let claims = Claims {
        iss: ISSUER.into(),
        aud: AUDIENCE.into(),
        exp: (now() + 30 * 24 * 60 * 60) as u64,
        user_id: id,
        version,
    };
    let token = encode(
        &Header::new(Algorithm::HS256),
        &claims,
        &EncodingKey::from_secret(state.config.jwt_secret.as_bytes())
            .map_err(|e| failure("signing token", e))?,
    )
    .map_err(|e| failure("signing token", e))?;
    Ok(Json(json!({ "token": token })).into_response())
}

pub async fn current_user(headers: &HeaderMap, state: &AppState) -> Result<i64, StatusCode> {
    let authorization = headers
        .get(AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .ok_or(StatusCode::UNAUTHORIZED)?;
    let (scheme, token) = authorization
        .split_once(' ')
        .ok_or(StatusCode::UNAUTHORIZED)?;
    if !scheme.eq_ignore_ascii_case("Bearer") || token.is_empty() {
        return Err(StatusCode::UNAUTHORIZED);
    }
    let mut validation = Validation::new(Algorithm::HS256);
    validation.leeway = 0;
    validation.set_audience(&[AUDIENCE]);
    validation.set_issuer(&[ISSUER]);
    validation.set_required_spec_claims(&["exp", "iss", "aud"]);
    let claims = decode::<Claims>(
        token,
        &DecodingKey::from_secret(state.config.jwt_secret.as_bytes())
            .map_err(|_| StatusCode::UNAUTHORIZED)?,
        &validation,
    )
    .map_err(|_| StatusCode::UNAUTHORIZED)?
    .claims;
    let row = crate::db::query(
        &state.dialect,
        "SELECT token_version FROM users WHERE id = ?",
    )
    .bind(claims.user_id)
    .fetch_optional(&state.pool)
    .await
    .map_err(|e| failure("reading session", e))?
    .ok_or(StatusCode::UNAUTHORIZED)?;
    let version: i64 = row
        .try_get("token_version")
        .map_err(|e| failure("decoding session", e))?;
    if claims.version != version {
        return Err(StatusCode::UNAUTHORIZED);
    }
    Ok(claims.user_id)
}

async fn me(State(state): State<AppState>, headers: HeaderMap) -> ApiResult {
    let id = current_user(&headers, &state).await?;
    let row = crate::db::query(&state.dialect, "SELECT email FROM users WHERE id = ?")
        .bind(id)
        .fetch_optional(&state.pool)
        .await
        .map_err(|e| failure("reading profile", e))?
        .ok_or(StatusCode::UNAUTHORIZED)?;
    let email: String = row
        .try_get("email")
        .map_err(|e| failure("decoding profile", e))?;
    Ok(Json(json!({ "id": id, "email": email, "nickname": null })).into_response())
}

async fn forgot_password(
    State(state): State<AppState>,
    request: Result<Json<ForgotRequest>, JsonRejection>,
) -> ApiResult {
    let Json(request) = match request {
        Ok(json) => json,
        Err(_) => return Ok((StatusCode::BAD_REQUEST, "Invalid JSON").into_response()),
    };
    let mut bytes = [0_u8; 32];
    SysRng
        .try_fill_bytes(&mut bytes)
        .map_err(|e| failure("generating password reset token", e))?;
    let token = URL_SAFE_NO_PAD.encode(bytes);
    let digest = hex::encode(Sha256::digest(token.as_bytes()));
    let email = normalize_email(&request.email);
    let now = now();
    // Control characters can never match a registered account (login
    // rejects them), and some (NUL on PostgreSQL) would fail the query
    // outright. Skip the update for such addresses; the unconditional
    // 200 below must not depend on address validity.
    let updated = if email.bytes().any(|byte| byte < 0x20 || byte == 0x7f) {
        0
    } else {
        crate::db::query(
            &state.dialect,
            "UPDATE users SET reset_hash = ?, reset_expires_at = ? WHERE email = ? AND (reset_hash IS NULL OR reset_expires_at IS NULL OR reset_expires_at <= ?)",
        )
            .bind(&digest).bind(now + 900).bind(&email).bind(now).execute(&state.pool).await
            .map_err(|e| failure("creating password reset", e))?
            .rows_affected()
    };
    if updated == 1 {
        let link = format!(
            "{}/deeplink/reset-password?token={token}",
            state.config.base_url.trim_end_matches('/')
        );
        // Send in the background so response timing does not reveal
        // whether the account exists (a missing account skips this).
        // Cleanup of an undelivered token is best-effort in the task;
        // an interrupted send leaves the token to expire within 15
        // minutes instead of holding the response hostage to SMTP.
        let mailer = state.mailer.clone();
        let pool = state.pool.clone();
        let dialect = state.dialect.clone();
        tokio::spawn(async move {
            if let Err(error) = mailer.send_reset(&email, &link).await {
                tracing::error!("sending password reset email: {error}");
                if let Err(error) = crate::db::query(
                    &dialect,
                    "UPDATE users SET reset_hash = NULL, reset_expires_at = NULL WHERE reset_hash = ?",
                )
                .bind(&digest)
                .execute(&pool)
                .await
                {
                    tracing::error!("clearing undelivered reset token: {error}");
                }
            }
        });
    }
    Ok((StatusCode::OK, "A password reset email was sent").into_response())
}

async fn reset_password(
    State(state): State<AppState>,
    request: Result<Json<ResetRequest>, JsonRejection>,
) -> ApiResult {
    let Json(request) = match request {
        Ok(json) => json,
        Err(_) => return Ok((StatusCode::BAD_REQUEST, "Invalid JSON").into_response()),
    };
    // Password validity first: checking the token first would confirm a
    // candidate token's validity for free (distinct body, token not
    // consumed) whenever the password is malformed.
    if !password_valid(&request.password) {
        return Ok((
            StatusCode::BAD_REQUEST,
            "Password should be from 2 to 24 characters long",
        )
            .into_response());
    }
    let digest = hex::encode(Sha256::digest(request.reset_token.as_bytes()));
    let row = crate::db::query(
        &state.dialect,
        "SELECT id FROM users WHERE reset_hash = ? AND reset_expires_at >= ?",
    )
    .bind(&digest)
    .bind(now())
    .fetch_optional(&state.pool)
    .await
    .map_err(|e| failure("finding password reset", e))?;
    if row.is_none() {
        return Ok((StatusCode::BAD_REQUEST, INVALID_TOKEN).into_response());
    }
    let hash = hash_password(&state, request.password).await?;
    let result = crate::db::query(
        &state.dialect,
        "UPDATE users SET password_hash = ?, reset_hash = NULL, reset_expires_at = NULL, token_version = token_version + 1 WHERE reset_hash = ? AND reset_expires_at >= ?",
    )
        .bind(hash).bind(digest).bind(now()).execute(&state.pool).await
        .map_err(|e| failure("changing password", e))?;
    if result.rows_affected() != 1 {
        return Ok((StatusCode::BAD_REQUEST, INVALID_TOKEN).into_response());
    }
    Ok((StatusCode::OK, "Password has been reset successfully").into_response())
}

pub fn routes() -> Router<AppState> {
    // Auth payloads are tiny (bounded email and password lengths); the
    // generous global limit exists for full sync packages on other routes.
    Router::new()
        .route("/auth", post(login))
        .route("/me", get(me))
        .route("/forgot-password", post(forgot_password))
        .route("/reset-password", post(reset_password))
        .layer(DefaultBodyLimit::max(8 * 1024))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::{Config, MailConfig};
    use std::sync::Arc;

    async fn test_state(allow_new_register: bool) -> AppState {
        let (pool, dialect) = crate::db::connect_sqlite(":memory:")
            .await
            .expect("memory pool");
        crate::db::migrate(&pool, &dialect)
            .await
            .expect("users schema");
        crate::sync::migrate(&pool, &dialect)
            .await
            .expect("sync schema");
        AppState {
            pool,
            dialect,
            config: Arc::new(Config {
                port: 8080,
                bind_address: "127.0.0.1".parse().expect("loopback"),
                trusted_proxy_ip: None,
                jwt_secret: "test-secret-that-is-long-enough-for-tests".into(),
                base_url: "http://127.0.0.1:8080".into(),
                allow_new_register,
                api_rate_limit: 100_000,
                auth_rate_limit: 100_000,
                forgot_rate_limit: 100_000,
                reset_rate_limit: 100_000,
                password_concurrency: 2,
                mail: MailConfig::Console,
            }),
            limiter: crate::RateLimiter::new(),
            mailer: Mailer::Console,
            hash_slots: Arc::new(tokio::sync::Semaphore::new(2)),
            dummy_password_hash: dummy_password_hash(),
        }
    }

    fn result_status(result: ApiResult) -> StatusCode {
        match result {
            Ok(response) => response.status(),
            Err(ApiError::Status(status)) => status,
            Err(ApiError::PasswordBusy) => StatusCode::SERVICE_UNAVAILABLE,
        }
    }

    async fn login_status(state: &AppState, email: &str, password: &str) -> StatusCode {
        result_status(
            login(
                State(state.clone()),
                Ok(Json(LoginRequest {
                    email: email.into(),
                    password: password.into(),
                })),
            )
            .await,
        )
    }

    #[tokio::test]
    async fn login_rejects_control_characters_in_email() {
        let state = test_state(true).await;
        assert_eq!(
            login_status(&state, "a\r\nBcc: x@y.z@example.com", "pw").await,
            StatusCode::BAD_REQUEST
        );
        assert_eq!(
            login_status(&state, "a\u{0}@example.com", "pw").await,
            StatusCode::BAD_REQUEST
        );
    }

    #[tokio::test]
    async fn register_then_login_with_different_case_and_whitespace() {
        let state = test_state(true).await;
        assert_eq!(
            login_status(&state, "  User@Example.COM ", "pw").await,
            StatusCode::OK
        );
        assert_eq!(
            login_status(&state, "user@example.com", "pw").await,
            StatusCode::OK
        );
        assert_eq!(
            login_status(&state, "USER@EXAMPLE.COM", "wrong").await,
            StatusCode::BAD_REQUEST
        );
    }

    #[tokio::test]
    async fn overloaded_password_service_hides_existing_account() {
        let mut state = test_state(false).await;
        sqlx::query("INSERT INTO users (email, password_hash) VALUES (?, ?)")
            .bind("user@example.com")
            .bind("not-a-valid-hash")
            .execute(&state.pool)
            .await
            .expect("insert existing user");
        state.hash_slots = Arc::new(tokio::sync::Semaphore::new(0));
        assert_eq!(
            login_status(&state, "user@example.com", "pw").await,
            StatusCode::SERVICE_UNAVAILABLE
        );
        assert_eq!(
            login_status(&state, "missing@example.com", "pw").await,
            StatusCode::SERVICE_UNAVAILABLE
        );
    }

    #[tokio::test]
    async fn unknown_user_with_register_closed_is_wrong_password() {
        let state = test_state(false).await;
        assert_eq!(
            login_status(&state, "nobody@example.com", "pw").await,
            StatusCode::BAD_REQUEST
        );
    }

    #[tokio::test]
    async fn reset_password_flow_consumes_token_and_changes_password() {
        let state = test_state(true).await;
        assert_eq!(
            login_status(&state, "user@example.com", "oldpw").await,
            StatusCode::OK
        );
        let digest = hex::encode(Sha256::digest(b"test-reset-token"));
        sqlx::query("UPDATE users SET reset_hash = ?, reset_expires_at = ? WHERE email = ?")
            .bind(&digest)
            .bind(now() + 600)
            .bind("user@example.com")
            .execute(&state.pool)
            .await
            .expect("seed reset token");
        let reset = |token: &str, password: &str| {
            let state = state.clone();
            let token = token.to_owned();
            let password = password.to_owned();
            async move {
                result_status(
                    reset_password(
                        State(state),
                        Ok(Json(ResetRequest {
                            reset_token: token,
                            password,
                        })),
                    )
                    .await,
                )
            }
        };
        assert_eq!(reset("test-reset-token", "newpw").await, StatusCode::OK);
        assert_eq!(
            reset("test-reset-token", "third").await,
            StatusCode::BAD_REQUEST
        );
        assert_eq!(
            login_status(&state, "user@example.com", "oldpw").await,
            StatusCode::BAD_REQUEST
        );
        assert_eq!(
            login_status(&state, "user@example.com", "newpw").await,
            StatusCode::OK
        );
    }

    #[tokio::test]
    async fn forgot_password_stores_token_and_answers_immediately() {
        let state = test_state(true).await;
        assert_eq!(
            login_status(&state, "user@example.com", "pw").await,
            StatusCode::OK
        );
        // The token is stored synchronously; only the send is spawned,
        // so the handler answers without waiting for the mailer and
        // tells existing and missing accounts the same thing.
        let status = result_status(
            forgot_password(
                State(state.clone()),
                Ok(Json(ForgotRequest {
                    email: "USER@example.com".into(),
                })),
            )
            .await,
        );
        assert_eq!(status, StatusCode::OK);
        let row = sqlx::query("SELECT reset_hash FROM users WHERE email = ?")
            .bind("user@example.com")
            .fetch_one(&state.pool)
            .await
            .expect("user row");
        let reset_hash: Option<String> = row.try_get("reset_hash").expect("reset hash");
        assert!(reset_hash.is_some(), "reset token must be stored");

        let missing_status = result_status(
            forgot_password(
                State(state.clone()),
                Ok(Json(ForgotRequest {
                    email: "nobody@example.com".into(),
                })),
            )
            .await,
        );
        assert_eq!(missing_status, StatusCode::OK);

        // Control characters skip the update silently; the answer stays
        // the same unconditional 200 (no validity oracle).
        let control_status = result_status(
            forgot_password(
                State(state.clone()),
                Ok(Json(ForgotRequest {
                    email: "a\u{0}@example.com".into(),
                })),
            )
            .await,
        );
        assert_eq!(control_status, StatusCode::OK);
    }
}
