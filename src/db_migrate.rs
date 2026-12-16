use sqlx::any::AnyArguments;
use sqlx::query::Query;
use sqlx::{Any, AnyPool, AssertSqlSafe, Row, Transaction};

type Result<T, E = Box<dyn std::error::Error>> = std::result::Result<T, E>;

const BATCH: usize = 200;

enum Param {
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

async fn insert_rows(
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
        let mut query = crate::db::query_owned(dialect, sql);
        for row in chunk {
            debug_assert_eq!(row.len(), width);
            for param in row {
                query = bind_param(query, param);
            }
        }
        query.execute(&mut **tx).await?;
    }
    Ok(())
}

async fn read_docs(
    pool: &AnyPool,
    dialect: &str,
    table: &str,
    id_column: &str,
) -> Result<Vec<Vec<Param>>> {
    let sql = format!("SELECT {id_column}, doc FROM {table} ORDER BY {id_column}");
    let rows = crate::db::query_owned(dialect, sql).fetch_all(pool).await?;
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
    pool: &AnyPool,
    dialect: &str,
    table: &str,
    id_column: &str,
) -> Result<Vec<Vec<Param>>> {
    let sql =
        format!("SELECT user_id, {id_column}, doc FROM {table} ORDER BY user_id, {id_column}");
    let rows = crate::db::query_owned(dialect, sql).fetch_all(pool).await?;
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

pub async fn run(source: &str, target: &str, replace: bool) -> Result<()> {
    if source == target {
        return Err("source and target database URLs must differ".into());
    }
    let (src, src_dialect) = crate::db::connect_url(source, false).await?;
    let (dst, dst_dialect) = crate::db::connect_url(target, true).await?;

    let source_version: Option<i64> =
        match crate::db::query(&src_dialect, "SELECT version FROM schema_version LIMIT 1")
            .fetch_optional(&src)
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

    crate::db::migrate(&dst, &dst_dialect).await?;
    crate::sync::migrate(&dst, &dst_dialect).await?;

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

    let users_rows = crate::db::query(
        &src_dialect,
        "SELECT id, email, password_hash, reset_hash, reset_expires_at, token_version FROM users ORDER BY id",
    )
    .fetch_all(&src)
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

    let manga = read_docs(&src, &src_dialect, "sync_manga", "manga_id").await?;
    insert_rows(
        &mut tx,
        &dst_dialect,
        "sync_manga",
        &["manga_id", "doc"],
        &manga,
    )
    .await?;
    println!("sync_manga: {}", manga.len());

    let tags = read_docs(&src, &src_dialect, "sync_tags", "tag_id").await?;
    insert_rows(
        &mut tx,
        &dst_dialect,
        "sync_tags",
        &["tag_id", "doc"],
        &tags,
    )
    .await?;
    println!("sync_tags: {}", tags.len());

    let links = crate::db::query(
        &src_dialect,
        "SELECT manga_id, tag_id FROM sync_manga_tags ORDER BY manga_id, tag_id",
    )
    .fetch_all(&src)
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

    let meta = crate::db::query(
        &src_dialect,
        "SELECT user_id, favourites_ts, history_ts FROM sync_meta ORDER BY user_id",
    )
    .fetch_all(&src)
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

    let history = read_user_docs(&src, &src_dialect, "sync_history", "manga_id").await?;
    insert_rows(
        &mut tx,
        &dst_dialect,
        "sync_history",
        &["user_id", "manga_id", "doc"],
        &history,
    )
    .await?;
    println!("sync_history: {}", history.len());

    let categories = read_user_docs(&src, &src_dialect, "sync_categories", "category_id").await?;
    insert_rows(
        &mut tx,
        &dst_dialect,
        "sync_categories",
        &["user_id", "category_id", "doc"],
        &categories,
    )
    .await?;
    println!("sync_categories: {}", categories.len());

    let favourites_rows = crate::db::query(
        &src_dialect,
        "SELECT user_id, manga_id, category_id, doc FROM sync_favourites ORDER BY user_id, manga_id, category_id",
    )
    .fetch_all(&src)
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

    sqlx::query(AssertSqlSafe("DELETE FROM schema_version".to_owned()))
        .execute(&mut *tx)
        .await?;
    crate::db::query_owned(
        &dst_dialect,
        "INSERT INTO schema_version (version) VALUES (?)".to_owned(),
    )
    .bind(source_version)
    .execute(&mut *tx)
    .await?;

    if crate::db::is_postgres(&dst_dialect) {
        sqlx::query("SELECT setval(pg_get_serial_sequence('users', 'id'), COALESCE((SELECT MAX(id) FROM users), 1), (SELECT COUNT(*) > 0 FROM users))")
            .fetch_one(&mut *tx)
            .await?;
    }

    tx.commit().await?;
    println!("migration complete: {source} -> {target}");
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::{Path, PathBuf};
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
        .bind(Option::<String>::None)
        .bind(Option::<i64>::None)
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
            "INSERT INTO sync_history (user_id, manga_id, doc) VALUES (?, ?, ?)",
        )
        .bind(7_i64)
        .bind(42_i64)
        .bind("{\"page\":1}")
        .execute(&pool)
        .await?;
        pool.close().await;
        Ok(())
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
        let user = crate::db::query(
            &dialect,
            "SELECT email, token_version FROM users WHERE id = ?",
        )
        .bind(7_i64)
        .fetch_one(&pool)
        .await
        .expect("migrated user");
        let email: String = user.try_get("email").expect("email");
        let version: i64 = user.try_get("token_version").expect("version");
        assert_eq!(email, "user@example.org");
        assert_eq!(version, 3);

        let history_count: i64 = crate::db::query(
            &dialect,
            "SELECT COUNT(*) AS total FROM sync_history WHERE user_id = ?",
        )
        .bind(7_i64)
        .fetch_one(&pool)
        .await
        .expect("history count")
        .try_get("total")
        .expect("count value");
        assert_eq!(history_count, 1);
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
}
