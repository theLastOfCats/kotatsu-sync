use sqlx::query::Query;
use sqlx::{
    Any, AnyPool, AssertSqlSafe, ConnectOptions, Row, any::AnyArguments, any::AnyPoolOptions,
    sqlite::SqliteConnectOptions,
};
use std::{env, io, str::FromStr, time::Duration};
use url::Url;

pub(crate) fn is_postgres(dialect: &str) -> bool {
    dialect == "postgres"
}

/// Renders `?` placeholders for the selected dialect. SQLite and MySQL use
/// positional `?`, while Postgres requires numbered `$1..$N` markers.
/// Postgres lexical states that can contain a literal `?` are skipped
/// verbatim: single-quoted strings (`''` escape), double-quoted
/// identifiers (`""` escape), `--` line comments, `/* */` block comments
/// (nestable in Postgres), and dollar-quoted strings (`$tag$...$tag$`).
/// Backslash is an ordinary character in standard-conforming strings,
/// so it needs no special handling. No current call site uses literals,
/// but a future literal-bearing query must not corrupt bind numbering.
pub(crate) fn rewrite_placeholders(sql: &str) -> String {
    let chars: Vec<char> = sql.chars().collect();
    let mut output = String::with_capacity(sql.len() + 8);
    let mut index = 0;
    let mut i = 0;
    while i < chars.len() {
        let ch = chars[i];
        match ch {
            '\'' | '"' => {
                output.push(ch);
                i += 1;
                while i < chars.len() {
                    output.push(chars[i]);
                    if chars[i] == ch {
                        i += 1;
                        if chars.get(i) == Some(&ch) {
                            output.push(ch);
                            i += 1;
                            continue;
                        }
                        break;
                    }
                    i += 1;
                }
            }
            '-' if chars.get(i + 1) == Some(&'-') => {
                while i < chars.len() && chars[i] != '\n' {
                    output.push(chars[i]);
                    i += 1;
                }
            }
            '/' if chars.get(i + 1) == Some(&'*') => {
                let mut depth = 0;
                while i < chars.len() {
                    if chars[i] == '/' && chars.get(i + 1) == Some(&'*') {
                        depth += 1;
                        output.push('/');
                        output.push('*');
                        i += 2;
                    } else if chars[i] == '*' && chars.get(i + 1) == Some(&'/') {
                        depth -= 1;
                        output.push('*');
                        output.push('/');
                        i += 2;
                        if depth == 0 {
                            break;
                        }
                    } else {
                        output.push(chars[i]);
                        i += 1;
                    }
                }
            }
            '$' => {
                let mut j = i + 1;
                if j < chars.len() && (chars[j].is_ascii_alphabetic() || chars[j] == '_') {
                    while j < chars.len() && (chars[j].is_ascii_alphanumeric() || chars[j] == '_') {
                        j += 1;
                    }
                }
                if chars.get(j) == Some(&'$') {
                    let delimiter: Vec<char> = chars[i..=j].to_vec();
                    output.extend(&delimiter);
                    i = j + 1;
                    while i < chars.len() {
                        if i + delimiter.len() <= chars.len()
                            && chars[i..i + delimiter.len()] == delimiter[..]
                        {
                            output.extend(&delimiter);
                            i += delimiter.len();
                            break;
                        }
                        output.push(chars[i]);
                        i += 1;
                    }
                } else {
                    output.push(ch);
                    i += 1;
                }
            }
            '?' => {
                index += 1;
                output.push('$');
                output.push_str(&index.to_string());
                i += 1;
            }
            _ => {
                output.push(ch);
                i += 1;
            }
        }
    }
    output
}

pub(crate) fn query(dialect: &str, sql: &'static str) -> Query<'static, Any, AnyArguments> {
    if is_postgres(dialect) {
        sqlx::query(AssertSqlSafe(rewrite_placeholders(sql)))
    } else {
        sqlx::query(sql)
    }
}

pub(crate) fn list_placeholders(dialect: &str, count: usize) -> String {
    let mut output = String::new();
    for index in 0..count {
        if index > 0 {
            output.push_str(", ");
        }
        if is_postgres(dialect) {
            output.push('$');
            output.push_str(&(index + 1).to_string());
        } else {
            output.push('?');
        }
    }
    output
}

pub(crate) fn values_placeholders(dialect: &str, rows: usize, columns: usize) -> String {
    let mut output = String::new();
    let mut index = 1;
    for row in 0..rows {
        if row > 0 {
            output.push_str(", ");
        }
        output.push('(');
        for column in 0..columns {
            if column > 0 {
                output.push_str(", ");
            }
            if is_postgres(dialect) {
                output.push('$');
                output.push_str(&index.to_string());
                index += 1;
            } else {
                output.push('?');
            }
        }
        output.push(')');
    }
    output
}

pub(crate) fn redact_url(raw: &str) -> String {
    match Url::parse(raw) {
        Ok(mut url) => {
            let _ = url.set_username("");
            let _ = url.set_password(None);
            url.set_query(None);
            url.set_fragment(None);
            url.to_string()
        }
        // A bare path carries no credentials and stays readable; anything
        // URL-shaped that failed to parse may embed a password, so it is
        // never echoed back.
        Err(_) if raw.contains("://") || raw.contains('@') => {
            "<unparseable database url>".to_owned()
        }
        Err(_) => raw.to_owned(),
    }
}

pub fn dialect_from_url(url: &str) -> Result<String, Box<dyn std::error::Error>> {
    let scheme = url
        .split_once(':')
        .map(|(scheme, _)| scheme.to_ascii_lowercase())
        .unwrap_or_default();
    if scheme == "sqlite" || !url.contains("://") {
        // Bare filesystem paths (including ones containing ':') stay SQLite.
        return Ok("sqlite".into());
    }
    match scheme.as_str() {
        "postgres" | "postgresql" => Ok("postgres".into()),
        "mysql" => Ok("mysql".into()),
        _ => Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("unsupported database URL scheme: {scheme}"),
        )
        .into()),
    }
}

/// Whether two network database URLs name the same database: scheme class
/// (`postgres`/`postgresql` unified), host (case-insensitive, trailing dot
/// ignored), effective port (scheme default filled in), path, and the
/// MySQL `socket` query parameter. Credentials and other query parameters
/// do not change which database is addressed. Fails closed: a URL that
/// looks like a network URL but does not parse counts as the same
/// database, so aliasing checks refuse instead of guessing.
pub(crate) fn same_network_database(first: &str, second: &str) -> bool {
    if !first.contains("://") || !second.contains("://") {
        return false;
    }
    let (Ok(first), Ok(second)) = (Url::parse(first), Url::parse(second)) else {
        return true;
    };
    fn port_class(url: &Url) -> Option<u16> {
        match url.scheme() {
            "postgres" | "postgresql" => Some(5432),
            "mysql" => Some(3306),
            _ => None,
        }
    }
    let first_default = port_class(&first);
    let second_default = port_class(&second);
    if first_default != second_default {
        return false;
    }
    let fallback = first_default.unwrap_or(0);
    fn host_key(url: &Url) -> Option<String> {
        url.host_str()
            .map(|host| host.trim_end_matches('.').to_ascii_lowercase())
            .filter(|host| !host.is_empty())
    }
    fn socket_param(url: &Url) -> Option<String> {
        url.query_pairs()
            .find(|(key, _)| key == "socket")
            .map(|(_, value)| value.into_owned())
    }
    host_key(&first) == host_key(&second)
        && first.port().unwrap_or(fallback) == second.port().unwrap_or(fallback)
        && first.path().trim_end_matches('/') == second.path().trim_end_matches('/')
        && socket_param(&first) == socket_param(&second)
}

/// Optional DATABASE_SSL_MODE for the DATABASE_* connection path, mapped
/// to the dialect's query parameter. Without it sqlx defaults to
/// opportunistic TLS and may fall back to plaintext against a remote
/// host; setting `require` (or stronger) makes downgrade fail loudly.
/// DATABASE_URL users pin the same parameters directly in the URL.
fn ssl_mode_param(
    dialect: &str,
) -> Result<Option<(&'static str, &'static str)>, Box<dyn std::error::Error>> {
    let raw = match env::var("DATABASE_SSL_MODE") {
        Ok(value) => value,
        Err(env::VarError::NotPresent) => return Ok(None),
        Err(_) => {
            return Err(
                io::Error::new(io::ErrorKind::InvalidInput, "invalid DATABASE_SSL_MODE").into(),
            );
        }
    };
    let (key, values): (&'static str, &[(&str, &str)]) = if dialect == "postgres" {
        (
            "sslmode",
            &[
                ("disable", "disable"),
                ("allow", "allow"),
                ("prefer", "prefer"),
                ("require", "require"),
                ("verify-ca", "verify-ca"),
                ("verify-full", "verify-full"),
            ],
        )
    } else {
        (
            "ssl-mode",
            &[
                ("disabled", "DISABLED"),
                ("preferred", "PREFERRED"),
                ("required", "REQUIRED"),
                ("verify-ca", "VERIFY_CA"),
                ("verify-identity", "VERIFY_IDENTITY"),
            ],
        )
    };
    match values
        .iter()
        .find(|(accepted, _)| *accepted == raw.as_str())
    {
        Some((_, mapped)) => Ok(Some((key, mapped))),
        None => Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("invalid DATABASE_SSL_MODE for {dialect}: {raw}"),
        )
        .into()),
    }
}

fn normalize_dialect(raw: &str) -> Result<String, Box<dyn std::error::Error>> {
    match raw {
        "sqlite" | "mysql" => Ok(raw.to_owned()),
        "postgres" | "postgresql" => Ok("postgres".into()),
        _ => Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "DATABASE_DIALECT must be sqlite, mysql, or postgres",
        )
        .into()),
    }
}

fn network_pool_options() -> AnyPoolOptions {
    AnyPoolOptions::new()
        .acquire_timeout(Duration::from_secs(60))
        .max_lifetime(Some(Duration::from_secs(1800)))
        .idle_timeout(Some(Duration::from_secs(600)))
        .max_connections(16)
}

pub async fn connect_url(
    raw: &str,
    create: bool,
) -> Result<(AnyPool, String), Box<dyn std::error::Error>> {
    sqlx::any::install_default_drivers();
    let dialect = dialect_from_url(raw)?;
    let database_url = if dialect == "sqlite" {
        let options = if raw.starts_with("sqlite:") {
            SqliteConnectOptions::from_str(raw)?
        } else {
            SqliteConnectOptions::new().filename(raw)
        };
        options.create_if_missing(create).to_url_lossy().to_string()
    } else {
        raw.to_owned()
    };
    let options = if dialect == "sqlite" {
        AnyPoolOptions::new()
            .acquire_timeout(Duration::from_secs(60))
            .max_lifetime(None)
            .idle_timeout(None)
            .max_connections(1)
            .after_connect(|conn, _| {
                Box::pin(async move {
                    sqlx::query("PRAGMA journal_mode = WAL")
                        .execute(&mut *conn)
                        .await?;
                    sqlx::query("PRAGMA synchronous = FULL")
                        .execute(&mut *conn)
                        .await?;
                    sqlx::query("PRAGMA busy_timeout = 30000")
                        .execute(&mut *conn)
                        .await?;
                    sqlx::query("PRAGMA foreign_keys = ON")
                        .execute(&mut *conn)
                        .await?;
                    Ok(())
                })
            })
    } else {
        network_pool_options()
    };
    let pool = options.connect(&database_url).await?;
    Ok((pool, dialect))
}

pub async fn connect() -> Result<(AnyPool, String), Box<dyn std::error::Error>> {
    sqlx::any::install_default_drivers();
    let explicit_dialect = env::var("DATABASE_DIALECT").ok();
    let database_url = env::var("DATABASE_URL").ok();
    let dialect = match (explicit_dialect.as_deref(), database_url.as_deref()) {
        (Some(raw), _) => normalize_dialect(raw)?,
        (None, Some(url)) => dialect_from_url(url)?,
        (None, None) => "sqlite".to_owned(),
    };
    if let Some(url) = database_url {
        let url_dialect = dialect_from_url(&url)?;
        if url_dialect != dialect {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "DATABASE_URL dialect does not match DATABASE_DIALECT",
            )
            .into());
        }
        return match dialect.as_str() {
            "sqlite" => {
                let options = if url.starts_with("sqlite:") {
                    SqliteConnectOptions::from_str(&url)?
                } else {
                    SqliteConnectOptions::new().filename(&url)
                };
                let url = options.create_if_missing(true).to_url_lossy().to_string();
                connect_sqlite_url(&url).await
            }
            _ => {
                let pool = network_pool_options().connect(&url).await?;
                Ok((pool, dialect))
            }
        };
    }
    match dialect.as_str() {
        "sqlite" => {
            let path = env::var("DATABASE_PATH").unwrap_or_else(|_| "kotatsu.sqlite".into());
            connect_sqlite(&path).await
        }
        "postgres" => {
            let host = env::var("DATABASE_HOST").unwrap_or_else(|_| "localhost".into());
            let port = env::var("DATABASE_PORT")
                .unwrap_or_else(|_| "5432".into())
                .parse::<u16>()?;
            let user = env::var("DATABASE_USER").unwrap_or_else(|_| "kotatsu".into());
            let password = env::var("DATABASE_PASSWORD").unwrap_or_default();
            let name = env::var("DATABASE_NAME").unwrap_or_else(|_| "kotatsu_db".into());
            let mut url = Url::parse("postgres://localhost/")?;
            url.set_host(Some(&host))
                .map_err(|_| io::Error::other("invalid DATABASE_HOST"))?;
            url.set_port(Some(port))
                .map_err(|_| io::Error::other("invalid DATABASE_PORT"))?;
            url.set_username(&user)
                .map_err(|_| io::Error::other("invalid DATABASE_USER"))?;
            url.set_password(Some(&password))
                .map_err(|_| io::Error::other("invalid DATABASE_PASSWORD"))?;
            url.set_path(&name);
            if let Some((key, value)) = ssl_mode_param("postgres")? {
                url.query_pairs_mut().append_pair(key, value);
            }
            let pool = network_pool_options().connect(url.as_str()).await?;
            Ok((pool, dialect))
        }
        "mysql" => {
            let host = env::var("DATABASE_HOST").unwrap_or_else(|_| "localhost".into());
            let port = env::var("DATABASE_PORT")
                .unwrap_or_else(|_| "3306".into())
                .parse::<u16>()?;
            let user = env::var("DATABASE_USER").unwrap_or_else(|_| "kotatsu".into());
            let password = env::var("DATABASE_PASSWORD").unwrap_or_default();
            let name = env::var("DATABASE_NAME").unwrap_or_else(|_| "kotatsu_db".into());
            let mut url = Url::parse("mysql://localhost/")?;
            url.set_host(Some(&host))
                .map_err(|_| io::Error::other("invalid DATABASE_HOST"))?;
            url.set_port(Some(port))
                .map_err(|_| io::Error::other("invalid DATABASE_PORT"))?;
            url.set_username(&user)
                .map_err(|_| io::Error::other("invalid DATABASE_USER"))?;
            url.set_password(Some(&password))
                .map_err(|_| io::Error::other("invalid DATABASE_PASSWORD"))?;
            url.set_path(&name);
            if let Some((key, value)) = ssl_mode_param("mysql")? {
                url.query_pairs_mut().append_pair(key, value);
            }
            let pool = network_pool_options().connect(url.as_str()).await?;
            Ok((pool, dialect))
        }
        _ => unreachable!("normalize_dialect validates the dialect"),
    }
}

async fn connect_sqlite_url(
    database_url: &str,
) -> Result<(AnyPool, String), Box<dyn std::error::Error>> {
    let options = AnyPoolOptions::new()
        .acquire_timeout(Duration::from_secs(60))
        .max_lifetime(None)
        .idle_timeout(None)
        .max_connections(1)
        .after_connect(|conn, _| {
            Box::pin(async move {
                sqlx::query("PRAGMA journal_mode = WAL")
                    .execute(&mut *conn)
                    .await?;
                sqlx::query("PRAGMA synchronous = FULL")
                    .execute(&mut *conn)
                    .await?;
                sqlx::query("PRAGMA busy_timeout = 30000")
                    .execute(&mut *conn)
                    .await?;
                sqlx::query("PRAGMA foreign_keys = ON")
                    .execute(&mut *conn)
                    .await?;
                Ok(())
            })
        });
    let pool = options.connect(database_url).await?;
    Ok((pool, "sqlite".to_owned()))
}

pub(crate) async fn connect_sqlite(
    path: &str,
) -> Result<(AnyPool, String), Box<dyn std::error::Error>> {
    sqlx::any::install_default_drivers();
    let database_url = if path == ":memory:" {
        "sqlite::memory:".to_owned()
    } else {
        SqliteConnectOptions::new()
            .filename(path)
            .create_if_missing(true)
            .to_url_lossy()
            .to_string()
    };
    connect_sqlite_url(&database_url).await
}

/// Current database schema version. Bump this and add a migration step in
/// `migrate` whenever the shape of existing tables changes; `CREATE TABLE
/// IF NOT EXISTS` alone never alters a database that already exists.
pub const SCHEMA_VERSION: i64 = 1;

pub async fn migrate(pool: &AnyPool, dialect: &str) -> Result<(), sqlx::Error> {
    // Check the schema version before any other DDL or DML: a database
    // written by a newer version must be refused untouched. Creating the
    // version table itself is a no-op on such a database.
    sqlx::query("CREATE TABLE IF NOT EXISTS schema_version (version BIGINT NOT NULL)")
        .execute(pool)
        .await?;
    // MAX: the table has no uniqueness constraint, so concurrent first
    // boots can leave duplicate rows; the newest row is the one that
    // must veto startup (a LIMIT 1 read could pick an older row instead).
    let stored_version: Option<i64> = {
        let row = sqlx::query("SELECT MAX(version) AS version FROM schema_version")
            .fetch_one(pool)
            .await?;
        let version: Option<i64> = row.try_get("version")?;
        if let Some(version) = version.filter(|version| *version > SCHEMA_VERSION) {
            return Err(sqlx::Error::Configuration(
                format!(
                    "database schema version {version} is newer than supported {SCHEMA_VERSION}"
                )
                .into(),
            ));
        }
        version
    };
    let users = if dialect == "postgres" {
        "CREATE TABLE IF NOT EXISTS users (\
            id BIGSERIAL PRIMARY KEY,\
            email TEXT NOT NULL UNIQUE,\
            password_hash TEXT NOT NULL,\
            reset_hash TEXT,\
            reset_expires_at BIGINT,\
            token_version BIGINT NOT NULL DEFAULT 0\
        )"
    } else if dialect == "mysql" {
        "CREATE TABLE IF NOT EXISTS users (\
            id BIGINT NOT NULL AUTO_INCREMENT PRIMARY KEY,\
            email VARCHAR(320) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL UNIQUE,\
            password_hash VARCHAR(255) NOT NULL,\
            reset_hash VARCHAR(64),\
            reset_expires_at BIGINT,\
            token_version BIGINT NOT NULL DEFAULT 0,\
            INDEX users_reset_hash (reset_hash)\
        ) ENGINE=InnoDB"
    } else {
        "CREATE TABLE IF NOT EXISTS users (\
            id INTEGER PRIMARY KEY AUTOINCREMENT,\
            email TEXT NOT NULL UNIQUE,\
            password_hash TEXT NOT NULL,\
            reset_hash TEXT,\
            reset_expires_at INTEGER,\
            token_version INTEGER NOT NULL DEFAULT 0\
        )"
    };
    sqlx::query(users).execute(pool).await?;
    if dialect != "mysql" {
        sqlx::query("CREATE INDEX IF NOT EXISTS users_reset_hash ON users(reset_hash)")
            .execute(pool)
            .await?;
    }
    // Login normalizes addresses with the same Unicode lowercase, so
    // stored addresses must match it exactly. SQL LOWER/TRIM would only
    // cover ASCII in SQLite. This normalization runs only when migrating
    // from an older schema, not on every startup.
    if stored_version.is_none_or(|version| version < SCHEMA_VERSION) {
        let rows = sqlx::query("SELECT id, email FROM users")
            .fetch_all(pool)
            .await?;
        // Preflight every local failure before the first UPDATE: two
        // stored addresses that normalize to the same value would
        // collide on the UNIQUE constraint mid-loop (and then on every
        // boot, bricking startup), and on MySQL a normalized address
        // longer than VARCHAR(320) characters can never be written.
        // Login's bound counts UTF-16 units while MySQL counts
        // characters, and Unicode lowercase can expand characters
        // (e.g. 'İ' -> 'i̇'), hence the explicit character count.
        let mut normalized_ids: std::collections::HashMap<String, i64> =
            std::collections::HashMap::new();
        let mut pending: Vec<(i64, String)> = Vec::new();
        for row in rows {
            let id: i64 = row.try_get("id")?;
            let email: String = row.try_get("email")?;
            let normalized = crate::auth::normalize_email(&email);
            if dialect == "mysql" && normalized.chars().count() > 320 {
                return Err(sqlx::Error::Configuration(
                    format!("normalized email for user {id} exceeds the 320-character MySQL limit")
                        .into(),
                ));
            }
            if let Some(previous) = normalized_ids.insert(normalized.clone(), id) {
                return Err(sqlx::Error::Configuration(
                    format!(
                        "users {previous} and {id} normalize to the same email address; resolve the collision before starting"
                    )
                    .into(),
                ));
            }
            if normalized != email {
                pending.push((id, normalized));
            }
        }
        for (id, normalized) in pending {
            query(dialect, "UPDATE users SET email = ? WHERE id = ?")
                .bind(&normalized)
                .bind(id)
                .execute(pool)
                .await?;
        }
    }
    match stored_version {
        None => {
            query(dialect, "INSERT INTO schema_version (version) VALUES (?)")
                .bind(SCHEMA_VERSION)
                .execute(pool)
                .await?;
        }
        Some(version) if version < SCHEMA_VERSION => {
            // No migrations yet: version 1 is the first tracked shape.
            query(dialect, "UPDATE schema_version SET version = ?")
                .bind(SCHEMA_VERSION)
                .execute(pool)
                .await?;
        }
        _ => {}
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn memory_pool() -> (AnyPool, String) {
        connect_sqlite(":memory:").await.expect("memory pool")
    }

    async fn stored_email(pool: &AnyPool) -> String {
        let row = sqlx::query("SELECT email FROM users")
            .fetch_one(pool)
            .await
            .expect("user row");
        row.try_get("email").expect("email column")
    }

    #[test]
    fn rewrites_placeholders_for_postgres_only() {
        assert_eq!(
            rewrite_placeholders("SELECT ?, '?' WHERE x = ?"),
            "SELECT $1, '?' WHERE x = $2"
        );
        assert_eq!(rewrite_placeholders("SELECT ?"), "SELECT $1");
        assert_eq!(list_placeholders("postgres", 3), "$1, $2, $3");
        assert_eq!(list_placeholders("sqlite", 3), "?, ?, ?");
        assert_eq!(values_placeholders("postgres", 2, 2), "($1, $2), ($3, $4)");
        assert_eq!(values_placeholders("mysql", 2, 2), "(?, ?), (?, ?)");
    }

    #[test]
    fn redacts_database_credentials_from_display_strings() {
        assert_eq!(
            redact_url("postgres://user:secret@db.example.org:5432/kotatsu?password=hidden"),
            "postgres://db.example.org:5432/kotatsu"
        );
        assert_eq!(
            redact_url("mysql://user:secret@mysql.example.org/db"),
            "mysql://mysql.example.org/db"
        );
        assert_eq!(redact_url("/tmp/kotatsu.sqlite"), "/tmp/kotatsu.sqlite");
        assert_eq!(
            dialect_from_url("postgresql://user:secret@host/db").expect("postgres url"),
            "postgres"
        );
        let error = dialect_from_url("oracle://user:secret@host/db")
            .expect_err("unknown scheme")
            .to_string();
        assert!(!error.contains("secret"), "error must not leak credentials");
    }

    #[tokio::test]
    async fn migrate_normalizes_stored_email_with_unicode_lowercase() {
        let (pool, dialect) = memory_pool().await;
        migrate(&pool, &dialect).await.expect("initial migrate");
        sqlx::query("INSERT INTO users (email, password_hash) VALUES (?, 'x')")
            .bind("  ÜSER@Example.COM ")
            .execute(&pool)
            .await
            .expect("insert unnormalized user");
        sqlx::query("UPDATE schema_version SET version = 0")
            .execute(&pool)
            .await
            .expect("simulate older schema");
        migrate(&pool, &dialect).await.expect("second migrate");
        assert_eq!(stored_email(&pool).await, "üser@example.com");
    }

    #[test]
    fn placeholder_rewrite_skips_postgres_literal_states() {
        assert_eq!(rewrite_placeholders("SELECT \"?\", ?"), "SELECT \"?\", $1");
        assert_eq!(
            rewrite_placeholders("SELECT -- don't ?\n?"),
            "SELECT -- don't ?\n$1"
        );
        assert_eq!(
            rewrite_placeholders("SELECT /* ? /* nested ? */ still ? */ ?"),
            "SELECT /* ? /* nested ? */ still ? */ $1"
        );
        assert_eq!(
            rewrite_placeholders("SELECT $$?$$, $tag$?$tag$, ?"),
            "SELECT $$?$$, $tag$?$tag$, $1"
        );
        assert_eq!(
            redact_url("postgres://user:secret@[::1"),
            "<unparseable database url>"
        );
        assert!(same_network_database(
            "postgres://u:p@H.example/db",
            "postgresql://other@h.example.:5432/db?sslmode=require"
        ));
        assert!(!same_network_database(
            "mysql://h/db?socket=/a.sock",
            "mysql://h/db?socket=/b.sock"
        ));
        assert!(!same_network_database(
            "postgres://h/db",
            "postgres://h/other"
        ));
        assert!(!same_network_database("/tmp/a.sqlite", "/tmp/b.sqlite"));
    }

    #[tokio::test]
    async fn migrate_refuses_colliding_normalized_emails_without_mutating() {
        let (pool, dialect) = memory_pool().await;
        migrate(&pool, &dialect).await.expect("initial migrate");
        sqlx::query("INSERT INTO users (email, password_hash) VALUES (?, 'x')")
            .bind("Alice@Example.COM")
            .execute(&pool)
            .await
            .expect("insert user");
        sqlx::query("INSERT INTO users (email, password_hash) VALUES (?, 'x')")
            .bind("alice@example.com")
            .execute(&pool)
            .await
            .expect("insert user");
        sqlx::query("UPDATE schema_version SET version = 0")
            .execute(&pool)
            .await
            .expect("simulate older schema");
        let result = migrate(&pool, &dialect).await;
        assert!(
            result.is_err(),
            "colliding normalized emails must be refused"
        );
        assert_eq!(stored_email(&pool).await, "Alice@Example.COM");
    }

    #[tokio::test]
    async fn migrate_refuses_newer_schema_without_mutating() {
        let (pool, dialect) = memory_pool().await;
        migrate(&pool, &dialect).await.expect("initial migrate");
        sqlx::query("INSERT INTO users (email, password_hash) VALUES (?, 'x')")
            .bind("MixedCase@Example.COM")
            .execute(&pool)
            .await
            .expect("insert user");
        sqlx::query("UPDATE schema_version SET version = 99")
            .execute(&pool)
            .await
            .expect("bump stored version");
        let result = migrate(&pool, &dialect).await;
        assert!(result.is_err(), "newer schema version must be refused");
        assert_eq!(stored_email(&pool).await, "MixedCase@Example.COM");
    }
}
