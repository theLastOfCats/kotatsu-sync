use std::collections::HashMap;

use sqlx::{Connection, Row};

use crate::db_migrate::{Param, Result, insert_rows, prepare_target, reset_user_sequence};
use crate::sync::model::{Category, FavouriteData, HistoryData, Manga, Tag};

fn same_mysql_database(source: &str, target: &str) -> bool {
    source == target || crate::db::same_network_database(source, target)
}

fn mysql_bool(value: Option<i64>) -> bool {
    value.unwrap_or(0) != 0
}

fn nullable_text(value: Option<String>) -> Param {
    match value {
        Some(value) => Param::Text(value),
        None => Param::NullText,
    }
}

fn nullable_i64(value: Option<i64>) -> Param {
    match value {
        Some(value) => Param::I64(value),
        None => Param::NullI64,
    }
}

pub async fn run(source: &str, target: &str, replace: bool) -> Result<()> {
    if crate::db::dialect_from_url(source)? != "mysql" {
        return Err("migrate-legacy source must be a mysql:// URL (the legacy reference server uses MySQL/MariaDB)".into());
    }
    if same_mysql_database(source, target) {
        return Err("source and target database URLs must differ".into());
    }
    let (src, src_dialect) = crate::db::connect_url(source, false).await?;
    if src_dialect != "mysql" {
        return Err("migrate-legacy source must use the MySQL dialect".into());
    }
    let (dst, dst_dialect) = crate::db::connect_url(target, true).await?;
    crate::db::migrate(&dst, &dst_dialect).await?;
    crate::sync::migrate(&dst, &dst_dialect).await?;
    let mut tx = prepare_target(&dst, replace).await?;

    let mut src_conn = src.acquire().await?;
    sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
        .execute(&mut *src_conn)
        .await?;
    let mut src_tx = src_conn.begin().await?;

    let user_rows = sqlx::query(
        "SELECT id, email, password_hash, nickname, favourites_sync_timestamp, history_sync_timestamp, password_reset_token_hash, password_reset_token_expires_at FROM users ORDER BY id",
    )
    .fetch_all(&mut *src_tx)
    .await
    .map_err(|error| format!("reading legacy users table: {error}"))?;
    let mut users = Vec::with_capacity(user_rows.len());
    let mut meta_rows = Vec::with_capacity(user_rows.len());
    let mut normalized_emails: HashMap<String, i64> = HashMap::new();
    let mut legacy_passwords = 0usize;
    let mut dropped_nicknames = 0usize;
    let mut altered_by_stored = 0usize;
    for row in user_rows {
        let id: i64 = row.try_get("id")?;
        let email: String = row.try_get("email")?;
        let password_hash: String = row.try_get("password_hash")?;
        if !password_hash.starts_with("$argon2id$") {
            legacy_passwords += 1;
        }
        let nickname: Option<String> = row.try_get("nickname")?;
        if nickname.is_some() {
            dropped_nicknames += 1;
        }
        let favourites_ts: Option<i64> = row.try_get("favourites_sync_timestamp")?;
        let history_ts: Option<i64> = row.try_get("history_sync_timestamp")?;
        let reset_hash: Option<String> = row.try_get("password_reset_token_hash")?;
        let reset_expires_at: Option<i64> = row.try_get("password_reset_token_expires_at")?;
        let normalized = crate::auth::normalize_email(&email);
        if let Some(previous) = normalized_emails.insert(normalized.clone(), id) {
            return Err(format!(
                "legacy users {previous} and {id} normalize to the same email; resolve the collision before importing"
            )
            .into());
        }
        users.push(vec![
            Param::I64(id),
            Param::Text(normalized),
            Param::Text(password_hash),
            nullable_text(reset_hash),
            nullable_i64(reset_expires_at),
            Param::I64(0),
        ]);
        meta_rows.push(vec![
            Param::I64(id),
            Param::I64(favourites_ts.unwrap_or(0)),
            Param::I64(history_ts.unwrap_or(0)),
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

    let manga_rows = sqlx::query(
        "SELECT id, title, alt_title, url, public_url, rating, CAST(content_rating AS CHAR) AS content_rating, cover_url, large_cover_url, CAST(state AS CHAR) AS state, author, source, CAST(nsfw AS SIGNED) AS nsfw FROM manga ORDER BY id",
    )
    .fetch_all(&mut *src_tx)
    .await
    .map_err(|error| format!("reading legacy manga table: {error}"))?;
    let mut manga_docs = Vec::with_capacity(manga_rows.len());
    for row in manga_rows {
        let id: i64 = row.try_get("id")?;
        let rating: f32 = row.try_get("rating")?;
        if !rating.is_finite() {
            return Err(format!("legacy manga {id} has non-finite rating").into());
        }
        let alt_title: Option<String> = row.try_get("alt_title")?;
        let content_rating: Option<String> = row.try_get("content_rating")?;
        let large_cover_url: Option<String> = row.try_get("large_cover_url")?;
        let state: Option<String> = row.try_get("state")?;
        let author: Option<String> = row.try_get("author")?;
        let nsfw: Option<i64> = row.try_get("nsfw")?;
        let manga = Manga {
            id,
            title: row.try_get("title")?,
            alt_title,
            url: row.try_get("url")?,
            public_url: row.try_get("public_url")?,
            rating,
            content_rating,
            cover_url: row.try_get("cover_url")?,
            large_cover_url,
            tags: Vec::new(),
            state,
            author,
            source: row.try_get("source")?,
            nsfw: mysql_bool(nsfw),
        };
        let stored = manga.clone().stored();
        if stored != manga {
            altered_by_stored += 1;
        }
        manga_docs.push(vec![
            Param::I64(id),
            Param::Text(serde_json::to_string(&stored)?),
        ]);
    }
    insert_rows(
        &mut tx,
        &dst_dialect,
        "sync_manga",
        &["manga_id", "doc"],
        &manga_docs,
    )
    .await?;
    println!("sync_manga: {}", manga_docs.len());
    drop(manga_docs);

    let tag_rows = sqlx::query(
        r#"SELECT id, title, `key`, source, CAST(pinned AS SIGNED) AS pinned FROM tags ORDER BY id"#,
    )
    .fetch_all(&mut *src_tx)
    .await
    .map_err(|error| format!("reading legacy tags table: {error}"))?;
    let mut tag_docs = Vec::with_capacity(tag_rows.len());
    for row in tag_rows {
        let id: i64 = row.try_get("id")?;
        let pinned: Option<i64> = row.try_get("pinned")?;
        let tag = Tag {
            id,
            title: row.try_get("title")?,
            key: row.try_get("key")?,
            source: row.try_get("source")?,
            pinned: mysql_bool(pinned),
        };
        let stored = tag.clone().stored();
        if stored != tag {
            altered_by_stored += 1;
        }
        tag_docs.push(vec![
            Param::I64(id),
            Param::Text(serde_json::to_string(&stored)?),
        ]);
    }
    insert_rows(
        &mut tx,
        &dst_dialect,
        "sync_tags",
        &["tag_id", "doc"],
        &tag_docs,
    )
    .await?;
    println!("sync_tags: {}", tag_docs.len());
    drop(tag_docs);

    let link_rows =
        sqlx::query("SELECT manga_id, tag_id FROM manga_tags ORDER BY manga_id, tag_id")
            .fetch_all(&mut *src_tx)
            .await
            .map_err(|error| format!("reading legacy manga_tags table: {error}"))?;
    let mut links = Vec::with_capacity(link_rows.len());
    for row in link_rows {
        links.push(vec![
            Param::I64(row.try_get("manga_id")?),
            Param::I64(row.try_get("tag_id")?),
        ]);
    }
    insert_rows(
        &mut tx,
        &dst_dialect,
        "sync_manga_tags",
        &["manga_id", "tag_id"],
        &links,
    )
    .await?;
    println!("sync_manga_tags: {}", links.len());
    drop(links);

    let history_rows = sqlx::query(
        "SELECT user_id, manga_id, created_at, updated_at, chapter_id, page, scroll, percent, chapters, deleted_at FROM history ORDER BY user_id, manga_id",
    )
    .fetch_all(&mut *src_tx)
    .await
    .map_err(|error| format!("reading legacy history table: {error}"))?;
    let mut history_docs = Vec::with_capacity(history_rows.len());
    for row in history_rows {
        let user_id: i64 = row.try_get("user_id")?;
        let manga_id: i64 = row.try_get("manga_id")?;
        let page: i16 = row.try_get("page")?;
        let scroll: f64 = row.try_get("scroll")?;
        let percent: f64 = row.try_get("percent")?;
        let scroll_f32 = scroll as f32;
        let percent_f32 = percent as f32;
        if !scroll.is_finite()
            || !percent.is_finite()
            || !scroll_f32.is_finite()
            || !percent_f32.is_finite()
        {
            return Err(format!(
                "legacy history {user_id}/{manga_id} has non-finite scroll or percent"
            )
            .into());
        }
        let data = HistoryData {
            created_at: row.try_get("created_at")?,
            updated_at: row.try_get("updated_at")?,
            chapter_id: row.try_get("chapter_id")?,
            page: i32::from(page),
            scroll: scroll_f32,
            percent: percent_f32,
            chapters: row.try_get("chapters")?,
            deleted_at: row.try_get("deleted_at")?,
        };
        history_docs.push(vec![
            Param::I64(user_id),
            Param::I64(manga_id),
            Param::Text(serde_json::to_string(&data)?),
        ]);
    }
    insert_rows(
        &mut tx,
        &dst_dialect,
        "sync_history",
        &["user_id", "manga_id", "doc"],
        &history_docs,
    )
    .await?;
    println!("sync_history: {}", history_docs.len());
    drop(history_docs);

    let category_rows = sqlx::query(
        r#"SELECT user_id, id, created_at, sort_key, CAST(track AS SIGNED) AS track, title, `order`, deleted_at, CAST(show_in_lib AS SIGNED) AS show_in_lib FROM categories ORDER BY user_id, id"#,
    )
    .fetch_all(&mut *src_tx)
    .await
    .map_err(|error| format!("reading legacy categories table: {error}"))?;
    let mut categories = Vec::with_capacity(category_rows.len());
    for row in category_rows {
        let user_id: i64 = row.try_get("user_id")?;
        let id: i64 = row.try_get("id")?;
        let id_i32 = i32::try_from(id)
            .map_err(|_| format!("legacy category {id} is outside the i32 range"))?;
        let track: Option<i64> = row.try_get("track")?;
        let show_in_lib: Option<i64> = row.try_get("show_in_lib")?;
        let deleted_at: Option<i64> = row.try_get("deleted_at")?;
        let category = Category {
            id: id_i32,
            created_at: row.try_get("created_at")?,
            sort_key: row.try_get("sort_key")?,
            track: mysql_bool(track),
            title: row.try_get("title")?,
            order: row.try_get("order")?,
            deleted_at: deleted_at.unwrap_or(0),
            show_in_lib: mysql_bool(show_in_lib),
        };
        let stored = category.clone().stored();
        if stored != category {
            altered_by_stored += 1;
        }
        categories.push(vec![
            Param::I64(user_id),
            Param::I64(id),
            Param::Text(serde_json::to_string(&stored)?),
        ]);
    }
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

    let favourite_rows = sqlx::query(
        "SELECT user_id, manga_id, category_id, sort_key, CAST(pinned AS SIGNED) AS pinned, created_at, deleted_at FROM favourites ORDER BY user_id, manga_id, category_id",
    )
    .fetch_all(&mut *src_tx)
    .await
    .map_err(|error| format!("reading legacy favourites table: {error}"))?;
    let mut favourites = Vec::with_capacity(favourite_rows.len());
    for row in favourite_rows {
        let user_id: i64 = row.try_get("user_id")?;
        let manga_id: i64 = row.try_get("manga_id")?;
        let category_id: i64 = row.try_get("category_id")?;
        i32::try_from(category_id).map_err(|_| {
            format!("legacy favourite category {category_id} is outside the i32 range")
        })?;
        let pinned: Option<i64> = row.try_get("pinned")?;
        let data = FavouriteData {
            sort_key: row.try_get("sort_key")?,
            pinned: mysql_bool(pinned),
            created_at: row.try_get("created_at")?,
            deleted_at: row.try_get("deleted_at")?,
        };
        favourites.push(vec![
            Param::I64(user_id),
            Param::I64(manga_id),
            Param::I64(category_id),
            Param::Text(serde_json::to_string(&data)?),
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

    if legacy_passwords > 0 {
        println!(
            "warning: {legacy_passwords} users have non-Argon2id password hashes; they must reset their passwords before signing in"
        );
    }
    if dropped_nicknames > 0 {
        println!(
            "warning: {dropped_nicknames} user nicknames were not migrated (the new schema does not store nicknames)"
        );
    }
    if altered_by_stored > 0 {
        println!(
            "warning: {altered_by_stored} legacy records were truncated to server storage limits or had unknown manga states dropped"
        );
    }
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
    use crate::sync::model::{Category, FavouriteData, HistoryData, Manga, Tag};
    use sqlx::{AnyPool, AssertSqlSafe};
    use std::path::{Path, PathBuf};
    use std::time::{SystemTime, UNIX_EPOCH};

    fn temp_path(label: &str) -> PathBuf {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("clock")
            .as_nanos();
        std::env::temp_dir().join(format!(
            "kotatsu-sync-legacy-{label}-{}-{nanos}.sqlite",
            std::process::id()
        ))
    }

    async fn drop_all_tables(pool: &AnyPool) -> Result<()> {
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
            sqlx::query(AssertSqlSafe(format!("DROP TABLE IF EXISTS {table}")))
                .execute(pool)
                .await?;
        }
        Ok(())
    }

    async fn create_legacy_schema(pool: &AnyPool) -> Result<()> {
        let statements = [
            "CREATE TABLE users (id BIGINT AUTO_INCREMENT PRIMARY KEY, email VARCHAR(320) NOT NULL, password_hash VARCHAR(128) NOT NULL, nickname VARCHAR(100), favourites_sync_timestamp BIGINT, history_sync_timestamp BIGINT, password_reset_token_hash CHAR(64), password_reset_token_expires_at BIGINT, UNIQUE KEY uq_users_email (email)) ENGINE=InnoDB",
            "CREATE TABLE manga (id BIGINT PRIMARY KEY, title VARCHAR(255) NOT NULL, alt_title VARCHAR(255), url VARCHAR(255) NOT NULL, public_url VARCHAR(255) NOT NULL, rating FLOAT NOT NULL, content_rating ENUM('SAFE','SUGGESTIVE','ADULT'), cover_url VARCHAR(255) NOT NULL, large_cover_url VARCHAR(255), state ENUM('ONGOING','FINISHED','ABANDONED','PAUSED','UPCOMING','RESTRICTED'), author VARCHAR(64), source VARCHAR(32) NOT NULL, nsfw BOOL) ENGINE=InnoDB",
            r#"CREATE TABLE tags (id BIGINT PRIMARY KEY, title VARCHAR(64) NOT NULL, `key` VARCHAR(120) NOT NULL, source VARCHAR(32) NOT NULL, pinned BOOL) ENGINE=InnoDB"#,
            "CREATE TABLE manga_tags (manga_id BIGINT NOT NULL, tag_id BIGINT NOT NULL, PRIMARY KEY (manga_id, tag_id), CONSTRAINT fk_manga_tags_tag FOREIGN KEY (tag_id) REFERENCES tags(id), CONSTRAINT fk_manga_tags_manga FOREIGN KEY (manga_id) REFERENCES manga(id) ON DELETE CASCADE) ENGINE=InnoDB",
            "CREATE TABLE history (user_id BIGINT NOT NULL, manga_id BIGINT NOT NULL, created_at BIGINT NOT NULL, updated_at BIGINT NOT NULL, chapter_id BIGINT NOT NULL, page SMALLINT NOT NULL, scroll DOUBLE NOT NULL, percent DOUBLE NOT NULL, chapters INT NOT NULL, deleted_at BIGINT NOT NULL, PRIMARY KEY (user_id, manga_id), CONSTRAINT fk_history_manga FOREIGN KEY (manga_id) REFERENCES manga(id), CONSTRAINT fk_history_user FOREIGN KEY (user_id) REFERENCES users(id) ON DELETE CASCADE) ENGINE=InnoDB",
            "CREATE TABLE categories (user_id BIGINT NOT NULL, id BIGINT NOT NULL, created_at BIGINT NOT NULL, sort_key INT NOT NULL, `order` VARCHAR(16) NOT NULL, track TINYINT(1) NOT NULL, show_in_lib TINYINT(1) NOT NULL, title VARCHAR(120) NOT NULL, deleted_at BIGINT, PRIMARY KEY (id, user_id), CONSTRAINT fk_categories_user FOREIGN KEY (user_id) REFERENCES users(id) ON DELETE CASCADE) ENGINE=InnoDB",
            "CREATE TABLE favourites (user_id BIGINT NOT NULL, manga_id BIGINT NOT NULL, category_id BIGINT NOT NULL, sort_key INT NOT NULL, pinned TINYINT(1) NOT NULL, created_at BIGINT NOT NULL, deleted_at BIGINT NOT NULL, PRIMARY KEY (manga_id, category_id, user_id), CONSTRAINT fk_favourites_manga FOREIGN KEY (manga_id) REFERENCES manga(id), CONSTRAINT fk_favourites_user FOREIGN KEY (user_id) REFERENCES users(id) ON DELETE CASCADE, CONSTRAINT fk_favourites_category FOREIGN KEY (category_id, user_id) REFERENCES categories(id, user_id) ON DELETE CASCADE) ENGINE=InnoDB",
        ];
        for statement in statements {
            sqlx::query(AssertSqlSafe(statement)).execute(pool).await?;
        }
        Ok(())
    }

    async fn seed_legacy(pool: &AnyPool) -> Result<()> {
        let hash = "$argon2id$v=19$m=65536,t=3,p=4$c2FsdA$legacy";
        sqlx::query(
            "INSERT INTO users (id, email, password_hash, nickname, favourites_sync_timestamp, history_sync_timestamp, password_reset_token_hash, password_reset_token_expires_at) VALUES (?, ?, ?, ?, ?, NULL, ?, ?)",
        )
        .bind(7_i64)
        .bind(" Legacy@Example.COM ")
        .bind(hash)
        .bind("Nick")
        .bind(11_i64)
        .bind("a".repeat(64))
        .bind(123456_i64)
        .execute(pool)
        .await?;
        sqlx::query(
            "INSERT INTO manga (id, title, alt_title, url, public_url, rating, content_rating, cover_url, large_cover_url, state, author, source, nsfw) VALUES (?, ?, NULL, ?, ?, ?, 'SAFE', ?, NULL, 'RESTRICTED', ?, ?, NULL)",
        )
        .bind(42_i64)
        .bind("Manga")
        .bind("https://example.org/42")
        .bind("")
        .bind(8.5_f32)
        .bind("")
        .bind("Author")
        .bind("test")
        .execute(pool)
        .await?;
        sqlx::query(
            r#"INSERT INTO tags (id, title, `key`, source, pinned) VALUES (?, ?, ?, ?, NULL)"#,
        )
        .bind(5_i64)
        .bind("Action")
        .bind("action")
        .bind("test")
        .execute(pool)
        .await?;
        sqlx::query("INSERT INTO manga_tags (manga_id, tag_id) VALUES (?, ?)")
            .bind(42_i64)
            .bind(5_i64)
            .execute(pool)
            .await?;
        sqlx::query(
            "INSERT INTO history (user_id, manga_id, created_at, updated_at, chapter_id, page, scroll, percent, chapters, deleted_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        )
        .bind(7_i64)
        .bind(42_i64)
        .bind(100_i64)
        .bind(200_i64)
        .bind(5_i64)
        .bind(7_i16)
        .bind(0.5_f64)
        .bind(0.25_f64)
        .bind(10_i32)
        .bind(0_i64)
        .execute(pool)
        .await?;
        sqlx::query(
            r#"INSERT INTO categories (user_id, id, created_at, sort_key, `order`, track, show_in_lib, title, deleted_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, NULL)"#,
        )
        .bind(7_i64)
        .bind(3_i64)
        .bind(100_i64)
        .bind(1_i32)
        .bind("0")
        .bind(1_i64)
        .bind(1_i64)
        .bind("Main")
        .execute(pool)
        .await?;
        sqlx::query(
            "INSERT INTO favourites (user_id, manga_id, category_id, sort_key, pinned, created_at, deleted_at) VALUES (?, ?, ?, ?, ?, ?, ?)",
        )
        .bind(7_i64)
        .bind(42_i64)
        .bind(3_i64)
        .bind(2_i32)
        .bind(1_i64)
        .bind(100_i64)
        .bind(0_i64)
        .execute(pool)
        .await?;
        Ok(())
    }

    #[test]
    fn compares_mysql_database_urls_without_credentials() {
        assert!(same_mysql_database(
            "mysql://user:pass@db.example.org/app",
            "mysql://other:secret@db.example.org:3306/app"
        ));
        assert!(!same_mysql_database(
            "mysql://user:pass@db.example.org/app",
            "mysql://user:pass@db.example.org/other"
        ));
        assert!(!same_mysql_database(
            "mysql://user:pass@db.example.org/app",
            "sqlite:///tmp/app.sqlite"
        ));
    }

    async fn verify_target(target: &Path) -> Result<()> {
        let (pool, dialect) = crate::db::connect_url(&target.to_string_lossy(), false).await?;
        let user = crate::db::query(
            &dialect,
            "SELECT email, password_hash, reset_hash, reset_expires_at, token_version FROM users WHERE id = ?",
        )
        .bind(7_i64)
        .fetch_one(&pool)
        .await?;
        assert_eq!(user.try_get::<String, _>("email")?, "legacy@example.com");
        assert_eq!(
            user.try_get::<String, _>("password_hash")?,
            "$argon2id$v=19$m=65536,t=3,p=4$c2FsdA$legacy"
        );
        assert_eq!(
            user.try_get::<Option<String>, _>("reset_hash")?,
            Some("a".repeat(64))
        );
        assert_eq!(
            user.try_get::<Option<i64>, _>("reset_expires_at")?,
            Some(123456)
        );
        assert_eq!(user.try_get::<i64, _>("token_version")?, 0);

        let meta = crate::db::query(
            &dialect,
            "SELECT favourites_ts, history_ts FROM sync_meta WHERE user_id = ?",
        )
        .bind(7_i64)
        .fetch_one(&pool)
        .await?;
        assert_eq!(meta.try_get::<i64, _>("favourites_ts")?, 11);
        assert_eq!(meta.try_get::<i64, _>("history_ts")?, 0);

        let manga_doc: String =
            crate::db::query(&dialect, "SELECT doc FROM sync_manga WHERE manga_id = ?")
                .bind(42_i64)
                .fetch_one(&pool)
                .await?
                .try_get("doc")?;
        let manga: Manga = serde_json::from_str(&manga_doc)?;
        assert_eq!(manga.title, "Manga");
        assert_eq!(manga.state.as_deref(), Some("RESTRICTED"));
        assert!(!manga.nsfw);
        assert_eq!(manga.content_rating.as_deref(), Some("SAFE"));
        assert_eq!(manga.large_cover_url.as_deref(), Some(""));
        assert!(manga.tags.is_empty());

        let tag_doc: String =
            crate::db::query(&dialect, "SELECT doc FROM sync_tags WHERE tag_id = ?")
                .bind(5_i64)
                .fetch_one(&pool)
                .await?
                .try_get("doc")?;
        let tag: Tag = serde_json::from_str(&tag_doc)?;
        assert_eq!(tag.title, "Action");
        assert!(!tag.pinned);

        let link = crate::db::query(
            &dialect,
            "SELECT manga_id, tag_id FROM sync_manga_tags WHERE manga_id = ? AND tag_id = ?",
        )
        .bind(42_i64)
        .bind(5_i64)
        .fetch_optional(&pool)
        .await?;
        assert!(link.is_some());

        let history_doc: String = crate::db::query(
            &dialect,
            "SELECT doc FROM sync_history WHERE user_id = ? AND manga_id = ?",
        )
        .bind(7_i64)
        .bind(42_i64)
        .fetch_one(&pool)
        .await?
        .try_get("doc")?;
        let history: HistoryData = serde_json::from_str(&history_doc)?;
        assert_eq!(history.page, 7);
        assert_eq!(history.scroll, 0.5);
        assert_eq!(history.percent, 0.25);
        assert_eq!(history.chapters, 10);

        let category_doc: String = crate::db::query(
            &dialect,
            "SELECT doc FROM sync_categories WHERE user_id = ? AND category_id = ?",
        )
        .bind(7_i64)
        .bind(3_i64)
        .fetch_one(&pool)
        .await?
        .try_get("doc")?;
        let category: Category = serde_json::from_str(&category_doc)?;
        assert_eq!(category.id, 3);
        assert!(category.track);
        assert!(category.show_in_lib);
        assert_eq!(category.order, "0");
        assert_eq!(category.deleted_at, 0);

        let favourite_doc: String = crate::db::query(
            &dialect,
            "SELECT doc FROM sync_favourites WHERE user_id = ? AND manga_id = ? AND category_id = ?",
        )
        .bind(7_i64)
        .bind(42_i64)
        .bind(3_i64)
        .fetch_one(&pool)
        .await?
        .try_get("doc")?;
        let favourite: FavouriteData = serde_json::from_str(&favourite_doc)?;
        assert_eq!(favourite.sort_key, 2);
        assert!(favourite.pinned);
        assert_eq!(favourite.created_at, 100);
        assert_eq!(favourite.deleted_at, 0);

        crate::db::query(
            &dialect,
            "INSERT INTO users (email, password_hash) VALUES (?, ?)",
        )
        .bind("next@example.org")
        .bind("hash2")
        .execute(&pool)
        .await?;
        let next = crate::db::query(&dialect, "SELECT id FROM users WHERE email = ?")
            .bind("next@example.org")
            .fetch_one(&pool)
            .await?;
        assert_eq!(next.try_get::<i64, _>("id")?, 8);
        pool.close().await;
        Ok(())
    }

    #[tokio::test]
    async fn imports_legacy_mysql_schema_when_configured() -> Result<()> {
        let Ok(mysql_url) = std::env::var("KOTATSU_TEST_MYSQL_URL") else {
            return Ok(());
        };
        let _guard = crate::MYSQL_TEST_LOCK.lock().await;
        let (pool, dialect) = crate::db::connect_url(&mysql_url, false).await?;
        assert_eq!(dialect, "mysql");
        drop_all_tables(&pool).await.expect("clean mysql");
        create_legacy_schema(&pool).await.expect("legacy schema");
        seed_legacy(&pool).await.expect("legacy data");

        sqlx::query("INSERT INTO users (id, email, password_hash) VALUES (?, ?, ?)")
            .bind(8_i64)
            .bind("legacy@example.com")
            .bind("hash")
            .execute(&pool)
            .await
            .expect("insert colliding legacy email");
        let target = temp_path("target");
        let error = run(&mysql_url, &target.to_string_lossy(), false)
            .await
            .expect_err("normalized email collision must fail");
        assert!(error.to_string().contains("normalize to the same email"));
        sqlx::query("DELETE FROM users WHERE id = ?")
            .bind(8_i64)
            .execute(&pool)
            .await
            .expect("remove collision");

        run(&mysql_url, &target.to_string_lossy(), false)
            .await
            .expect("import legacy schema");
        verify_target(&target)
            .await
            .expect("verify imported target");
        drop_all_tables(&pool).await.expect("cleanup mysql");
        pool.close().await;
        let _ = std::fs::remove_file(&target);
        Ok(())
    }
}
