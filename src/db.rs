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
pub(crate) fn rewrite_placeholders(sql: &str) -> String {
    let mut output = String::with_capacity(sql.len() + 8);
    let mut chars = sql.chars().peekable();
    let mut index = 0;
    let mut quoted = false;
    while let Some(ch) = chars.next() {
        if ch == '\'' {
            output.push(ch);
            if quoted && chars.peek() == Some(&'\'') {
                output.push(chars.next().expect("peeked quote"));
            } else {
                quoted = !quoted;
            }
        } else if ch == '?' && !quoted {
            index += 1;
            output.push('$');
            output.push_str(&index.to_string());
        } else {
            output.push(ch);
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
        Err(_) => raw.to_owned(),
    }
}

pub fn dialect_from_url(url: &str) -> Result<String, Box<dyn std::error::Error>> {
    if !url.contains("://") || url.starts_with("sqlite:") {
        Ok("sqlite".into())
    } else if url.starts_with("postgres://") || url.starts_with("postgresql://") {
        Ok("postgres".into())
    } else if url.starts_with("mysql://") {
        Ok("mysql".into())
    } else {
        let scheme = url.split_once(':').map(|(scheme, _)| scheme).unwrap_or("");
        Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("unsupported database URL scheme: {scheme}"),
        )
        .into())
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
    let stored_version: Option<i64> =
        match sqlx::query("SELECT version FROM schema_version LIMIT 1")
            .fetch_optional(pool)
            .await?
        {
            None => None,
            Some(row) => {
                let version: i64 = row.try_get("version")?;
                if version > SCHEMA_VERSION {
                    return Err(sqlx::Error::Configuration(
                    format!(
                        "database schema version {version} is newer than supported {SCHEMA_VERSION}"
                    )
                    .into(),
                ));
                }
                Some(version)
            }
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
        for row in rows {
            let email: String = row.try_get("email")?;
            let normalized = crate::auth::normalize_email(&email);
            if normalized != email {
                let id: i64 = row.try_get("id")?;
                query(dialect, "UPDATE users SET email = ? WHERE id = ?")
                    .bind(&normalized)
                    .bind(id)
                    .execute(pool)
                    .await?;
            }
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
