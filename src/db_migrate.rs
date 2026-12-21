use std::path::{Path, PathBuf};
use std::str::FromStr;

use sqlx::any::AnyArguments;
use sqlx::query::Query;
use sqlx::sqlite::SqliteConnectOptions;
use sqlx::{Any, AnyPool, AssertSqlSafe, Connection, Row, Transaction};

pub(crate) type Result<T, E = Box<dyn std::error::Error>> = std::result::Result<T, E>;

const BATCH: usize = 200;

pub(crate) enum Param {
    I64(i64),
    Text(String),
    NullI64,
    NullText,
}

fn bind_param<'q>(
    query: Query<'q, Any, AnyArguments>,
    param: &Param,
) -> Query<'q, Any, AnyArguments> {
    match param {
        Param::I64(value) => query.bind(*value),
        Param::Text(value) => query.bind(value.as_str()),
        Param::NullI64 => query.bind(Option::<i64>::None),
        Param::NullText => query.bind(Option::<String>::None),
    }
}

pub(crate) async fn insert_rows(
    tx: &mut Transaction<'_, Any>,
    dialect: &str,
    table: &str,
    columns: &[&str],
    rows: &[Vec<Param>],
) -> Result<()> {
    let width = columns.len();
    for chunk in rows.chunks(BATCH) {
        let sql = format!(
            "INSERT INTO {table} ({}) VALUES {}",
            columns.join(", "),
            crate::db::values_placeholders(dialect, chunk.len(), width)
        );
        let mut query = sqlx::query(AssertSqlSafe(sql));
        for row in chunk {
            debug_assert_eq!(row.len(), width);
            for param in row {
                query = bind_param(query, param);
            }
        }
        query
            .execute(&mut **tx)
            .await
            .map_err(|error| -> Box<dyn std::error::Error> {
                format!("inserting {} rows into {table}: {error}", chunk.len()).into()
            })?;
    }
    Ok(())
}

async fn read_docs(
    tx: &mut Transaction<'_, Any>,
    table: &str,
    id_column: &str,
) -> Result<Vec<Vec<Param>>> {
    let sql = format!("SELECT {id_column}, doc FROM {table} ORDER BY {id_column}");
    let rows = sqlx::query(AssertSqlSafe(sql)).fetch_all(&mut **tx).await?;
    let mut result = Vec::with_capacity(rows.len());
    for row in rows {
        result.push(vec![
            Param::I64(row.try_get(id_column)?),
            Param::Text(row.try_get("doc")?),
        ]);
    }
    Ok(result)
}

async fn read_user_docs(
    tx: &mut Transaction<'_, Any>,
    table: &str,
    id_column: &str,
) -> Result<Vec<Vec<Param>>> {
    let sql =
        format!("SELECT user_id, {id_column}, doc FROM {table} ORDER BY user_id, {id_column}");
    let rows = sqlx::query(AssertSqlSafe(sql)).fetch_all(&mut **tx).await?;
    let mut result = Vec::with_capacity(rows.len());
    for row in rows {
        result.push(vec![
            Param::I64(row.try_get("user_id")?),
            Param::I64(row.try_get(id_column)?),
            Param::Text(row.try_get("doc")?),
        ]);
    }
    Ok(result)
}

fn sqlite_file(raw: &str) -> Option<PathBuf> {
    if raw == ":memory:" || raw.contains(":memory:") {
        return None;
    }
    let options = if raw.starts_with("sqlite:") {
        SqliteConnectOptions::from_str(raw).ok()?
    } else {
        SqliteConnectOptions::new().filename(raw)
    };
    Some(options.get_filename().to_path_buf())
}

fn normalized_path(path: &Path) -> PathBuf {
    if let Ok(canonical) = std::fs::canonicalize(path) {
        return canonical;
    }
    let Some(name) = path.file_name() else {
        return path.to_path_buf();
    };
    let parent = path
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    match std::fs::canonicalize(parent) {
        Ok(base) => base.join(name),
        Err(_) => std::path::absolute(path).unwrap_or_else(|_| path.to_path_buf()),
    }
}

fn same_sqlite_file(source: &str, target: &str) -> bool {
    match (sqlite_file(source), sqlite_file(target)) {
        (Some(source), Some(target)) => {
            if normalized_path(&source) == normalized_path(&target) {
                return true;
            }
            // Hardlink aliases: two names, one inode.
            #[cfg(unix)]
            {
                use std::os::unix::fs::MetadataExt;
                if let (Ok(a), Ok(b)) = (std::fs::metadata(&source), std::fs::metadata(&target)) {
                    return a.dev() == b.dev() && a.ino() == b.ino();
                }
            }
            false
        }
        _ => false,
    }
}

pub(crate) async fn prepare_target<'a>(
    dst: &'a AnyPool,
    replace: bool,
) -> Result<Transaction<'a, Any>> {
    let mut tx = dst.begin().await?;
    if replace {
        for table in [
            "sync_favourites",
            "sync_history",
            "sync_categories",
            "sync_meta",
            "sync_manga_tags",
            "sync_tags",
            "sync_manga",
            "users",
        ] {
            sqlx::query(AssertSqlSafe(format!("DELETE FROM {table}")))
                .execute(&mut *tx)
                .await?;
        }
    } else {
        for table in [
            "users",
            "sync_manga",
            "sync_tags",
            "sync_manga_tags",
            "sync_meta",
            "sync_history",
            "sync_categories",
            "sync_favourites",
        ] {
            if sqlx::query(AssertSqlSafe(format!("SELECT 1 FROM {table} LIMIT 1")))
                .fetch_optional(&mut *tx)
                .await?
                .is_some()
            {
                return Err(format!(
                    "target database is not empty ({table}); pass --replace to overwrite"
                )
                .into());
            }
        }
    }
    Ok(tx)
}

pub(crate) async fn reset_user_sequence(
    tx: &mut Transaction<'_, Any>,
    dialect: &str,
) -> Result<()> {
    if crate::db::is_postgres(dialect) {
        sqlx::query("SELECT setval(pg_get_serial_sequence('users', 'id'), GREATEST(COALESCE((SELECT MAX(id) FROM users), 1), 1), (SELECT COUNT(*) > 0 FROM users))")
            .fetch_one(&mut **tx)
            .await?;
    }
    Ok(())
}

pub async fn run(source: &str, target: &str, replace: bool) -> Result<()> {
    if source == target
        || same_sqlite_file(source, target)
        || crate::db::same_network_database(source, target)
    {
        return Err("source and target database URLs must differ".into());
    }
    let (src, src_dialect) = crate::db::connect_url(source, false).await?;
    let (dst, dst_dialect) = crate::db::connect_url(target, true).await?;

    let mut src_conn = src.acquire().await?;
    if src_dialect == "mysql" {
        // MySQL rejects SET TRANSACTION once a transaction has started.
        sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
            .execute(&mut *src_conn)
            .await?;
    }
    let mut src_tx = src_conn.begin().await?;
    if src_dialect == "postgres" {
        sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
            .execute(&mut *src_tx)
            .await?;
    }
    let source_version: Option<i64> =
        match sqlx::query("SELECT version FROM schema_version LIMIT 1")
            .fetch_optional(&mut *src_tx)
            .await
        {
            Ok(row) => row.map(|row| row.try_get("version")).transpose()?,
            Err(error) => return Err(format!("source database is not initialized: {error}").into()),
        };
    let Some(source_version) = source_version else {
        return Err("source database has no schema_version row".into());
    };
    if source_version > crate::db::SCHEMA_VERSION {
        return Err(format!(
            "source schema version {source_version} is newer than supported {}",
            crate::db::SCHEMA_VERSION
        )
        .into());
    }
    if source_version < crate::db::SCHEMA_VERSION {
        return Err(format!(
            "source schema version {source_version} is older than supported {}; start the current server against the source once to migrate it first",
            crate::db::SCHEMA_VERSION
        )
        .into());
    }

    crate::db::migrate(&dst, &dst_dialect).await?;
    crate::sync::migrate(&dst, &dst_dialect).await?;

    let mut tx = prepare_target(&dst, replace).await?;

    let users_rows = sqlx::query(
        "SELECT id, email, password_hash, reset_hash, reset_expires_at, token_version FROM users ORDER BY id",
    )
    .fetch_all(&mut *src_tx)
    .await?;
    let mut users = Vec::with_capacity(users_rows.len());
    for row in users_rows {
        users.push(vec![
            Param::I64(row.try_get("id")?),
            Param::Text(row.try_get("email")?),
            Param::Text(row.try_get("password_hash")?),
            match row.try_get::<Option<String>, _>("reset_hash")? {
                Some(value) => Param::Text(value),
                None => Param::NullText,
            },
            match row.try_get::<Option<i64>, _>("reset_expires_at")? {
                Some(value) => Param::I64(value),
                None => Param::NullI64,
            },
            Param::I64(row.try_get("token_version")?),
        ]);
    }
    insert_rows(
        &mut tx,
        &dst_dialect,
        "users",
        &[
            "id",
            "email",
            "password_hash",
            "reset_hash",
            "reset_expires_at",
            "token_version",
        ],
        &users,
    )
    .await?;
    println!("users: {}", users.len());
    drop(users);

    let manga = read_docs(&mut src_tx, "sync_manga", "manga_id").await?;
    insert_rows(
        &mut tx,
        &dst_dialect,
        "sync_manga",
        &["manga_id", "doc"],
        &manga,
    )
    .await?;
    println!("sync_manga: {}", manga.len());
    drop(manga);

    let tags = read_docs(&mut src_tx, "sync_tags", "tag_id").await?;
    insert_rows(
        &mut tx,
        &dst_dialect,
        "sync_tags",
        &["tag_id", "doc"],
        &tags,
    )
    .await?;
    println!("sync_tags: {}", tags.len());
    drop(tags);

    let links =
        sqlx::query("SELECT manga_id, tag_id FROM sync_manga_tags ORDER BY manga_id, tag_id")
            .fetch_all(&mut *src_tx)
            .await?;
    let mut manga_tags = Vec::with_capacity(links.len());
    for row in links {
        manga_tags.push(vec![
            Param::I64(row.try_get("manga_id")?),
            Param::I64(row.try_get("tag_id")?),
        ]);
    }
    insert_rows(
        &mut tx,
        &dst_dialect,
        "sync_manga_tags",
        &["manga_id", "tag_id"],
        &manga_tags,
    )
    .await?;
    println!("sync_manga_tags: {}", manga_tags.len());
    drop(manga_tags);

    let meta =
        sqlx::query("SELECT user_id, favourites_ts, history_ts FROM sync_meta ORDER BY user_id")
            .fetch_all(&mut *src_tx)
            .await?;
    let mut meta_rows = Vec::with_capacity(meta.len());
    for row in meta {
        meta_rows.push(vec![
            Param::I64(row.try_get("user_id")?),
            Param::I64(row.try_get("favourites_ts")?),
            Param::I64(row.try_get("history_ts")?),
        ]);
    }
    insert_rows(
        &mut tx,
        &dst_dialect,
        "sync_meta",
        &["user_id", "favourites_ts", "history_ts"],
        &meta_rows,
    )
    .await?;
    println!("sync_meta: {}", meta_rows.len());
    drop(meta_rows);

    let history = read_user_docs(&mut src_tx, "sync_history", "manga_id").await?;
    insert_rows(
        &mut tx,
        &dst_dialect,
        "sync_history",
        &["user_id", "manga_id", "doc"],
        &history,
    )
    .await?;
    println!("sync_history: {}", history.len());
    drop(history);

    let categories = read_user_docs(&mut src_tx, "sync_categories", "category_id").await?;
    insert_rows(
        &mut tx,
        &dst_dialect,
        "sync_categories",
        &["user_id", "category_id", "doc"],
        &categories,
    )
    .await?;
    println!("sync_categories: {}", categories.len());
    drop(categories);

    let favourites_rows = sqlx::query(
        "SELECT user_id, manga_id, category_id, doc FROM sync_favourites ORDER BY user_id, manga_id, category_id",
    )
    .fetch_all(&mut *src_tx)
    .await?;
    let mut favourites = Vec::with_capacity(favourites_rows.len());
    for row in favourites_rows {
        favourites.push(vec![
            Param::I64(row.try_get("user_id")?),
            Param::I64(row.try_get("manga_id")?),
            Param::I64(row.try_get("category_id")?),
            Param::Text(row.try_get("doc")?),
        ]);
    }
    insert_rows(
        &mut tx,
        &dst_dialect,
        "sync_favourites",
        &["user_id", "manga_id", "category_id", "doc"],
        &favourites,
    )
    .await?;
    println!("sync_favourites: {}", favourites.len());
    drop(favourites);

    reset_user_sequence(&mut tx, &dst_dialect).await?;

    src_tx.commit().await?;
    tx.commit().await?;
    println!(
        "migration complete: {} -> {}",
        crate::db::redact_url(source),
        crate::db::redact_url(target)
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::{SystemTime, UNIX_EPOCH};

    fn temp_path(label: &str) -> PathBuf {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("clock")
            .as_nanos();
        std::env::temp_dir().join(format!(
            "kotatsu-sync-migrate-{label}-{}-{nanos}.sqlite",
            std::process::id()
        ))
    }

    async fn seed(path: &Path) -> Result<()> {
        let (pool, dialect) = crate::db::connect_url(&path.to_string_lossy(), true).await?;
        crate::db::migrate(&pool, &dialect).await?;
        crate::sync::migrate(&pool, &dialect).await?;
        crate::db::query(
            &dialect,
            "INSERT INTO users (id, email, password_hash, reset_hash, reset_expires_at, token_version) VALUES (?, ?, ?, ?, ?, ?)",
        )
        .bind(7_i64)
        .bind("user@example.org")
        .bind("hash")
        .bind(Some("reset-digest"))
        .bind(Some(123456_i64))
        .bind(3_i64)
        .execute(&pool)
        .await?;
        crate::db::query(
            &dialect,
            "INSERT INTO sync_meta (user_id, favourites_ts, history_ts) VALUES (?, ?, ?)",
        )
        .bind(7_i64)
        .bind(11_i64)
        .bind(22_i64)
        .execute(&pool)
        .await?;
        crate::db::query(
            &dialect,
            "INSERT INTO sync_manga (manga_id, doc) VALUES (?, ?)",
        )
        .bind(42_i64)
        .bind("{\"manga_id\":42}")
        .execute(&pool)
        .await?;
        crate::db::query(
            &dialect,
            "INSERT INTO sync_tags (tag_id, doc) VALUES (?, ?)",
        )
        .bind(5_i64)
        .bind("{\"tag_id\":5}")
        .execute(&pool)
        .await?;
        crate::db::query(
            &dialect,
            "INSERT INTO sync_manga_tags (manga_id, tag_id) VALUES (?, ?)",
        )
        .bind(42_i64)
        .bind(5_i64)
        .execute(&pool)
        .await?;
        crate::db::query(
            &dialect,
            "INSERT INTO sync_history (user_id, manga_id, doc) VALUES (?, ?, ?)",
        )
        .bind(7_i64)
        .bind(42_i64)
        .bind("{\"page\":1}")
        .execute(&pool)
        .await?;
        crate::db::query(
            &dialect,
            "INSERT INTO sync_categories (user_id, category_id, doc) VALUES (?, ?, ?)",
        )
        .bind(7_i64)
        .bind(3_i64)
        .bind("{\"title\":\"Main\"}")
        .execute(&pool)
        .await?;
        crate::db::query(
            &dialect,
            "INSERT INTO sync_favourites (user_id, manga_id, category_id, doc) VALUES (?, ?, ?, ?)",
        )
        .bind(7_i64)
        .bind(42_i64)
        .bind(3_i64)
        .bind("{\"sort_key\":1}")
        .execute(&pool)
        .await?;
        pool.close().await;
        Ok(())
    }

    async fn count_rows(pool: &sqlx::AnyPool, dialect: &str, table: &str) -> Result<i64> {
        let sql = format!("SELECT COUNT(*) AS total FROM {table}");
        let row = sqlx::query(AssertSqlSafe(sql)).fetch_one(pool).await?;
        let _ = dialect;
        Ok(row.try_get("total")?)
    }

    async fn verify_seeded(pool: &sqlx::AnyPool, dialect: &str, expected_users: i64) -> Result<()> {
        let user = crate::db::query(
            dialect,
            "SELECT email, password_hash, reset_hash, reset_expires_at, token_version FROM users WHERE id = ?",
        )
        .bind(7_i64)
        .fetch_one(pool)
        .await?;
        assert_eq!(user.try_get::<String, _>("email")?, "user@example.org");
        assert_eq!(user.try_get::<String, _>("password_hash")?, "hash");
        assert_eq!(
            user.try_get::<Option<String>, _>("reset_hash")?,
            Some("reset-digest".into())
        );
        assert_eq!(
            user.try_get::<Option<i64>, _>("reset_expires_at")?,
            Some(123456)
        );
        assert_eq!(user.try_get::<i64, _>("token_version")?, 3);
        assert_eq!(count_rows(pool, dialect, "users").await?, expected_users);
        assert_eq!(count_rows(pool, dialect, "sync_meta").await?, 1);
        assert_eq!(count_rows(pool, dialect, "sync_manga").await?, 1);
        assert_eq!(count_rows(pool, dialect, "sync_tags").await?, 1);
        assert_eq!(count_rows(pool, dialect, "sync_manga_tags").await?, 1);
        assert_eq!(count_rows(pool, dialect, "sync_history").await?, 1);
        assert_eq!(count_rows(pool, dialect, "sync_categories").await?, 1);
        assert_eq!(count_rows(pool, dialect, "sync_favourites").await?, 1);
        let meta = crate::db::query(
            dialect,
            "SELECT favourites_ts, history_ts FROM sync_meta WHERE user_id = ?",
        )
        .bind(7_i64)
        .fetch_one(pool)
        .await?;
        assert_eq!(meta.try_get::<i64, _>("favourites_ts")?, 11);
        assert_eq!(meta.try_get::<i64, _>("history_ts")?, 22);
        Ok(())
    }

    #[test]
    fn detects_same_sqlite_path_spellings() {
        let path = temp_path("same");
        let alternate = format!(
            "{}/./{}",
            path.parent().expect("parent").display(),
            path.file_name().expect("file name").to_string_lossy()
        );
        assert!(same_sqlite_file(&path.to_string_lossy(), &alternate));
        assert!(!same_sqlite_file("/tmp/one.sqlite", "/tmp/two.sqlite"));
    }

    #[tokio::test]
    async fn migrates_sqlite_data_and_preserves_sequences() {
        let source = temp_path("source");
        let target = temp_path("target");
        seed(&source).await.expect("seed source");
        run(&source.to_string_lossy(), &target.to_string_lossy(), false)
            .await
            .expect("migrate sqlite to sqlite");

        let (pool, dialect) = crate::db::connect_url(&target.to_string_lossy(), false)
            .await
            .expect("open target");
        verify_seeded(&pool, &dialect, 1)
            .await
            .expect("verify migrated rows");

        crate::db::query(
            &dialect,
            "INSERT INTO users (email, password_hash) VALUES (?, ?)",
        )
        .bind("next@example.org")
        .bind("hash2")
        .execute(&pool)
        .await
        .expect("insert after migration");
        let next = crate::db::query(&dialect, "SELECT id FROM users WHERE email = ?")
            .bind("next@example.org")
            .fetch_one(&pool)
            .await
            .expect("next user");
        assert_eq!(next.try_get::<i64, _>("id").expect("id"), 8);
        pool.close().await;

        let error = run(&source.to_string_lossy(), &target.to_string_lossy(), false)
            .await
            .expect_err("non-empty target must be refused");
        assert!(error.to_string().contains("not empty"));
        run(&source.to_string_lossy(), &target.to_string_lossy(), true)
            .await
            .expect("replace target");

        let _ = std::fs::remove_file(&source);
        let _ = std::fs::remove_file(&target);
    }

    async fn reset_database(url: &str) -> Result<()> {
        let (pool, dialect) = crate::db::connect_url(url, false).await?;
        let cascade = if crate::db::is_postgres(&dialect) {
            " CASCADE"
        } else {
            ""
        };
        for table in [
            "sync_favourites",
            "sync_history",
            "sync_categories",
            "sync_meta",
            "sync_manga_tags",
            "sync_tags",
            "sync_manga",
            "favourites",
            "history",
            "categories",
            "manga_tags",
            "manga",
            "tags",
            "users",
            "schema_version",
        ] {
            sqlx::query(AssertSqlSafe(format!(
                "DROP TABLE IF EXISTS {table}{cascade}"
            )))
            .execute(&pool)
            .await?;
        }
        pool.close().await;
        Ok(())
    }

    #[tokio::test]
    async fn migrates_sqlite_to_postgres_and_back_when_configured() {
        let Ok(postgres_url) = std::env::var("KOTATSU_TEST_POSTGRES_URL") else {
            return;
        };
        let source = temp_path("pg-source");
        let target = temp_path("pg-target");
        seed(&source).await.expect("seed source");
        reset_database(&postgres_url).await.expect("reset postgres");

        run(&source.to_string_lossy(), &postgres_url, false)
            .await
            .expect("sqlite to postgres");
        let (pool, dialect) = crate::db::connect_url(&postgres_url, false)
            .await
            .expect("open postgres");
        assert_eq!(dialect, "postgres");
        verify_seeded(&pool, &dialect, 1)
            .await
            .expect("verify postgres rows");
        crate::db::query(
            &dialect,
            "INSERT INTO users (email, password_hash) VALUES (?, ?)",
        )
        .bind("next@example.org")
        .bind("hash2")
        .execute(&pool)
        .await
        .expect("insert after postgres migration");
        let next = crate::db::query(&dialect, "SELECT id FROM users WHERE email = ?")
            .bind("next@example.org")
            .fetch_one(&pool)
            .await
            .expect("next postgres user");
        assert_eq!(next.try_get::<i64, _>("id").expect("id"), 8);
        pool.close().await;

        run(&postgres_url, &target.to_string_lossy(), false)
            .await
            .expect("postgres to sqlite");
        let (tpool, tdialect) = crate::db::connect_url(&target.to_string_lossy(), false)
            .await
            .expect("open sqlite target");
        assert_eq!(tdialect, "sqlite");
        verify_seeded(&tpool, &tdialect, 2)
            .await
            .expect("verify sqlite rows");
        tpool.close().await;

        let _ = std::fs::remove_file(&source);
        let _ = std::fs::remove_file(&target);
    }

    #[tokio::test]
    async fn migrates_sqlite_to_mysql_and_back_when_configured() {
        let Ok(mysql_url) = std::env::var("KOTATSU_TEST_MYSQL_URL") else {
            return;
        };
        let _guard = crate::MYSQL_TEST_LOCK.lock().await;
        let source = temp_path("mysql-source");
        let target = temp_path("mysql-target");
        seed(&source).await.expect("seed source");
        reset_database(&mysql_url).await.expect("reset mysql");

        run(&source.to_string_lossy(), &mysql_url, false)
            .await
            .expect("sqlite to mysql");
        let (pool, dialect) = crate::db::connect_url(&mysql_url, false)
            .await
            .expect("open mysql");
        assert_eq!(dialect, "mysql");
        verify_seeded(&pool, &dialect, 1)
            .await
            .expect("verify mysql rows");
        crate::db::query(
            &dialect,
            "INSERT INTO users (email, password_hash) VALUES (?, ?)",
        )
        .bind("next@example.org")
        .bind("hash2")
        .execute(&pool)
        .await
        .expect("insert after mysql migration");
        let next = crate::db::query(&dialect, "SELECT id FROM users WHERE email = ?")
            .bind("next@example.org")
            .fetch_one(&pool)
            .await
            .expect("next mysql user");
        assert_eq!(next.try_get::<i64, _>("id").expect("id"), 8);
        pool.close().await;

        run(&mysql_url, &target.to_string_lossy(), false)
            .await
            .expect("mysql to sqlite");
        let (tpool, tdialect) = crate::db::connect_url(&target.to_string_lossy(), false)
            .await
            .expect("open sqlite target");
        assert_eq!(tdialect, "sqlite");
        verify_seeded(&tpool, &tdialect, 2)
            .await
            .expect("verify sqlite rows from mysql");
        tpool.close().await;

        let _ = std::fs::remove_file(&source);
        let _ = std::fs::remove_file(&target);
    }
}
