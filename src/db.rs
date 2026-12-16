use sqlx::{AnyPool, ConnectOptions, Row, any::AnyPoolOptions, sqlite::SqliteConnectOptions};
use std::{env, io, time::Duration};
use url::Url;

pub async fn connect() -> Result<(AnyPool, String), Box<dyn std::error::Error>> {
    let dialect = env::var("DATABASE_DIALECT").unwrap_or_else(|_| "sqlite".into());
    match dialect.as_str() {
        "sqlite" => {
            let path = env::var("DATABASE_PATH").unwrap_or_else(|_| "kotatsu.sqlite".into());
            connect_sqlite(&path).await
        }
        "mysql" => {
            sqlx::any::install_default_drivers();
            let options = AnyPoolOptions::new()
                .acquire_timeout(Duration::from_secs(60))
                .max_lifetime(None)
                .idle_timeout(None)
                .max_connections(16);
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
            let pool = options.connect(url.as_str()).await?;
            Ok((pool, dialect))
        }
        _ => Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "DATABASE_DIALECT must be sqlite or mysql",
        )
        .into()),
    }
}

pub(crate) async fn connect_sqlite(
    path: &str,
) -> Result<(AnyPool, String), Box<dyn std::error::Error>> {
    sqlx::any::install_default_drivers();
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
    let database_url = if path == ":memory:" {
        "sqlite::memory:".to_owned()
    } else {
        SqliteConnectOptions::new()
            .filename(path)
            .create_if_missing(true)
            .to_url_lossy()
            .to_string()
    };
    let pool = options.connect(&database_url).await?;
    Ok((pool, "sqlite".to_owned()))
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
    let users = if dialect == "mysql" {
        "CREATE TABLE IF NOT EXISTS users (\
            id BIGINT NOT NULL AUTO_INCREMENT PRIMARY KEY,\
            email VARCHAR(320) NOT NULL UNIQUE,\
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
    if dialect == "sqlite" {
        sqlx::query("CREATE INDEX IF NOT EXISTS users_reset_hash ON users(reset_hash)")
            .execute(pool)
            .await?;
    }
    // Login normalizes addresses with the same Unicode lowercase, so
    // stored addresses must match it exactly. SQL LOWER/TRIM would only
    // cover ASCII in SQLite. Fails fast on a unique collision between
    // addresses that normalize alike instead of merging accounts.
    let rows = sqlx::query("SELECT id, email FROM users")
        .fetch_all(pool)
        .await?;
    for row in rows {
        let email: String = row.try_get("email")?;
        let normalized = crate::auth::normalize_email(&email);
        if normalized != email {
            let id: i64 = row.try_get("id")?;
            sqlx::query("UPDATE users SET email = ? WHERE id = ?")
                .bind(&normalized)
                .bind(id)
                .execute(pool)
                .await?;
        }
    }
    match stored_version {
        None => {
            sqlx::query("INSERT INTO schema_version (version) VALUES (?)")
                .bind(SCHEMA_VERSION)
                .execute(pool)
                .await?;
        }
        Some(version) if version < SCHEMA_VERSION => {
            // No migrations yet: version 1 is the first tracked shape.
            sqlx::query("UPDATE schema_version SET version = ?")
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

    #[tokio::test]
    async fn migrate_normalizes_stored_email_with_unicode_lowercase() {
        let (pool, dialect) = memory_pool().await;
        migrate(&pool, &dialect).await.expect("initial migrate");
        sqlx::query("INSERT INTO users (email, password_hash) VALUES (?, 'x')")
            .bind("  ÜSER@Example.COM ")
            .execute(&pool)
            .await
            .expect("insert unnormalized user");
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
