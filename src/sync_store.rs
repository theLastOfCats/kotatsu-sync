// Canon revisions this storage layer was audited against: wire fixtures in
// kotatsu-syncserver-experiments/contract-tests were recorded from the
// original Ktor server at 700d5c6 (MariaDB 11.8), and the upstream
// Kotatsu-Redo/kotatsu-syncserver clone HEAD at audit time was 0ec77df.
// Routes, payloads, and status codes follow that contract; the merge
// clocks and catalog-save gating below are deliberate refinements over
// upstream's plain upserts (see `wins` and the save_manga call sites).
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::time::{SystemTime, UNIX_EPOCH};

use serde::{Serialize, de::DeserializeOwned};
use sqlx::{Any, AnyPool, AssertSqlSafe, Row, Transaction};

use super::model::{
    Category, Favourite, FavouriteData, FavouritesPackage, History, HistoryData, HistoryPackage,
    Manga, Tag,
};

const BATCH: usize = 200;
type Tx<'a> = Transaction<'a, Any>;

#[derive(Debug)]
pub enum Error {
    Database(sqlx::Error),
    Invalid,
}

impl From<sqlx::Error> for Error {
    fn from(error: sqlx::Error) -> Self {
        Self::Database(error)
    }
}

fn encode<T: Serialize>(value: &T) -> Result<String, Error> {
    serde_json::to_string(value).map_err(|e| Error::Database(sqlx::Error::Encode(Box::new(e))))
}

/// MySQL stores documents in `VARCHAR(10000)`, counted in characters.
const MAX_MYSQL_DOC_CHARS: usize = 10_000;

fn encode_for<T: Serialize>(dialect: &str, value: &T) -> Result<String, Error> {
    let encoded = encode(value)?;
    if mysql(dialect) && encoded.chars().count() > MAX_MYSQL_DOC_CHARS {
        return Err(Error::Invalid);
    }
    Ok(encoded)
}

fn decode<T: DeserializeOwned>(value: &str) -> Result<T, Error> {
    serde_json::from_str(value).map_err(|e| Error::Database(sqlx::Error::Decode(Box::new(e))))
}

fn mysql(dialect: &str) -> bool {
    dialect == "mysql"
}

pub async fn migrate(pool: &AnyPool, dialect: &str) -> Result<(), sqlx::Error> {
    // SQLx Any treats MySQL TEXT as bytes; bounded DTO documents fit in VARCHAR.
    // utf8mb4 is pinned explicitly: a latin1 server default would reject or
    // mangle non-Latin titles, unlike the SQLite/Postgres TEXT columns.
    let text = if mysql(dialect) {
        "VARCHAR(10000) CHARACTER SET utf8mb4"
    } else {
        "TEXT"
    };
    let statements = [
        format!("CREATE TABLE IF NOT EXISTS sync_manga (manga_id BIGINT PRIMARY KEY, doc {text} NOT NULL)"),
        format!("CREATE TABLE IF NOT EXISTS sync_tags (tag_id BIGINT PRIMARY KEY, doc {text} NOT NULL)"),
        "CREATE TABLE IF NOT EXISTS sync_manga_tags (manga_id BIGINT NOT NULL, tag_id BIGINT NOT NULL, PRIMARY KEY (manga_id, tag_id))".to_owned(),
        "CREATE TABLE IF NOT EXISTS sync_meta (user_id BIGINT PRIMARY KEY, favourites_ts BIGINT NOT NULL, history_ts BIGINT NOT NULL, FOREIGN KEY (user_id) REFERENCES users(id) ON DELETE CASCADE)".to_owned(),
        format!("CREATE TABLE IF NOT EXISTS sync_history (user_id BIGINT NOT NULL, manga_id BIGINT NOT NULL, doc {text} NOT NULL, PRIMARY KEY (user_id, manga_id), FOREIGN KEY (user_id) REFERENCES users(id) ON DELETE CASCADE)"),
        format!("CREATE TABLE IF NOT EXISTS sync_categories (user_id BIGINT NOT NULL, category_id BIGINT NOT NULL, doc {text} NOT NULL, PRIMARY KEY (user_id, category_id), FOREIGN KEY (user_id) REFERENCES users(id) ON DELETE CASCADE)"),
        format!("CREATE TABLE IF NOT EXISTS sync_favourites (user_id BIGINT NOT NULL, manga_id BIGINT NOT NULL, category_id BIGINT NOT NULL, doc {text} NOT NULL, PRIMARY KEY (user_id, manga_id, category_id), FOREIGN KEY (user_id) REFERENCES users(id) ON DELETE CASCADE)"),
    ];
    for statement in statements {
        sqlx::query(AssertSqlSafe(statement)).execute(pool).await?;
    }
    Ok(())
}

// Acquiring this row before reading the account snapshot serializes all of an
// account's merges. On SQLite, even an ignored insert obtains the writer lock.
async fn lock_account(tx: &mut Tx<'_>, dialect: &str, user_id: i64) -> Result<(), Error> {
    let sql = if mysql(dialect) {
        "INSERT INTO sync_meta (user_id, favourites_ts, history_ts) VALUES (?, 0, 0) ON DUPLICATE KEY UPDATE user_id = user_id"
    } else {
        "INSERT INTO sync_meta (user_id, favourites_ts, history_ts) VALUES (?, 0, 0) ON CONFLICT(user_id) DO UPDATE SET user_id = excluded.user_id"
    };
    crate::db::query(dialect, sql)
        .bind(user_id)
        .execute(&mut **tx)
        .await?;
    Ok(())
}

async fn timestamps(tx: &mut Tx<'_>, dialect: &str, user_id: i64) -> Result<(i64, i64), Error> {
    let row = crate::db::query(
        dialect,
        "SELECT favourites_ts, history_ts FROM sync_meta WHERE user_id = ?",
    )
    .bind(user_id)
    .fetch_optional(&mut **tx)
    .await?;
    match row {
        Some(row) => Ok((row.try_get("favourites_ts")?, row.try_get("history_ts")?)),
        None => Ok((0, 0)),
    }
}

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
        .min(i64::MAX as u128) as i64
}

async fn update_timestamp(
    tx: &mut Tx<'_>,
    dialect: &str,
    user_id: i64,
    history: bool,
) -> Result<(), Error> {
    let sql = if history {
        "UPDATE sync_meta SET history_ts = ? WHERE user_id = ?"
    } else {
        "UPDATE sync_meta SET favourites_ts = ? WHERE user_id = ?"
    };
    crate::db::query(dialect, sql)
        .bind(now_ms())
        .bind(user_id)
        .execute(&mut **tx)
        .await?;
    Ok(())
}

// Attach tags for the whole result in bounded queries, not once per manga.
async fn attach_tags<'a>(
    tx: &mut Tx<'_>,
    dialect: &str,
    mangas: impl IntoIterator<Item = &'a mut Manga>,
) -> Result<(), Error> {
    let mangas: Vec<&mut Manga> = mangas.into_iter().collect();
    let mut ids: Vec<i64> = mangas.iter().map(|m| m.id).collect();
    ids.sort_unstable();
    ids.dedup();
    let mut tags: HashMap<i64, Vec<Tag>> = HashMap::new();
    for chunk in ids.chunks(BATCH) {
        let sql = format!(
            "SELECT mt.manga_id, t.doc FROM sync_manga_tags mt JOIN sync_tags t ON t.tag_id = mt.tag_id WHERE mt.manga_id IN ({}) ORDER BY mt.manga_id, mt.tag_id",
            crate::db::list_placeholders(dialect, chunk.len())
        );
        let mut query = sqlx::query(AssertSqlSafe(sql));
        for id in chunk {
            query = query.bind(*id);
        }
        for row in query.fetch_all(&mut **tx).await? {
            let id: i64 = row.try_get("manga_id")?;
            let doc: String = row.try_get("doc")?;
            tags.entry(id).or_default().push(decode(&doc)?);
        }
    }
    for manga in mangas {
        manga.tags = tags.get(&manga.id).cloned().unwrap_or_default();
        manga.canonicalize_tags();
    }
    Ok(())
}

async fn load_history(tx: &mut Tx<'_>, dialect: &str, user_id: i64) -> Result<Vec<History>, Error> {
    let rows = crate::db::query(
        dialect,
        "SELECT h.manga_id, h.doc AS row_doc, m.doc AS manga_doc FROM sync_history h JOIN sync_manga m ON m.manga_id = h.manga_id WHERE h.user_id = ? ORDER BY h.manga_id",
    )
        .bind(user_id).fetch_all(&mut **tx).await?;
    let mut history = Vec::with_capacity(rows.len());
    for row in rows {
        let doc: String = row.try_get("row_doc")?;
        let manga_doc: String = row.try_get("manga_doc")?;
        history.push(History {
            manga_id: row.try_get("manga_id")?,
            manga: decode(&manga_doc)?,
            data: decode(&doc)?,
        });
    }
    attach_tags(tx, dialect, history.iter_mut().map(|row| &mut row.manga)).await?;
    Ok(history)
}

async fn load_categories(
    tx: &mut Tx<'_>,
    dialect: &str,
    user_id: i64,
) -> Result<Vec<Category>, Error> {
    let rows = crate::db::query(
        dialect,
        "SELECT doc FROM sync_categories WHERE user_id = ? ORDER BY category_id",
    )
    .bind(user_id)
    .fetch_all(&mut **tx)
    .await?;
    rows.into_iter()
        .map(|row| {
            let doc: String = row.try_get("doc")?;
            decode(&doc)
        })
        .collect()
}

async fn load_favourites(
    tx: &mut Tx<'_>,
    dialect: &str,
    user_id: i64,
) -> Result<Vec<Favourite>, Error> {
    let rows = crate::db::query(
        dialect,
        "SELECT f.manga_id, f.category_id, f.doc AS row_doc, m.doc AS manga_doc FROM sync_favourites f JOIN sync_manga m ON m.manga_id = f.manga_id WHERE f.user_id = ? ORDER BY f.manga_id, f.category_id",
    )
        .bind(user_id).fetch_all(&mut **tx).await?;
    let mut favourites = Vec::with_capacity(rows.len());
    for row in rows {
        let doc: String = row.try_get("row_doc")?;
        let manga_doc: String = row.try_get("manga_doc")?;
        let category_id: i64 = row.try_get("category_id")?;
        favourites.push(Favourite {
            manga_id: row.try_get("manga_id")?,
            category_id: category_id as i32,
            manga: decode(&manga_doc)?,
            data: decode(&doc)?,
        });
    }
    attach_tags(tx, dialect, favourites.iter_mut().map(|row| &mut row.manga)).await?;
    Ok(favourites)
}

fn suffix<'a>(dialect: &str, sqlite: &'a str, mysql_sql: &'a str) -> &'a str {
    if mysql(dialect) { mysql_sql } else { sqlite }
}

// Input is folded by key before writing; sorted keys also give concurrent
// MySQL transactions a consistent lock order for the shared catalog and tags.
async fn save_manga<'a>(
    tx: &mut Tx<'_>,
    dialect: &str,
    uploaded: impl Iterator<Item = &'a Manga>,
    old: impl Iterator<Item = &'a Manga>,
) -> Result<bool, Error> {
    let mut old_manga = HashMap::new();
    let mut old_tags = HashMap::new();
    let mut old_links = HashSet::new();
    for manga in old {
        let mut card = manga.clone();
        for tag in card.tags.drain(..) {
            old_links.insert((card.id, tag.id));
            old_tags.insert(tag.id, tag);
        }
        old_manga.insert(card.id, card);
    }
    let mut cards = BTreeMap::new();
    let mut tags = BTreeMap::new();
    let mut links = BTreeSet::new();
    for manga in uploaded {
        let mut card = manga.clone().stored();
        for tag in card.tags.drain(..) {
            links.insert((card.id, tag.id));
            tags.insert(tag.id, tag.stored());
        }
        cards.insert(card.id, card);
    }
    let mut card_docs = Vec::new();
    for (id, card) in cards {
        if old_manga.get(&id) != Some(&card) {
            card_docs.push((id, encode_for(dialect, &card)?));
        }
    }
    for chunk in card_docs.chunks(BATCH) {
        let sql = format!(
            "INSERT INTO sync_manga (manga_id, doc) VALUES {}{}",
            crate::db::values_placeholders(dialect, chunk.len(), 2),
            suffix(
                dialect,
                " ON CONFLICT(manga_id) DO UPDATE SET doc = excluded.doc",
                " ON DUPLICATE KEY UPDATE doc = VALUES(doc)",
            )
        );
        let mut query = sqlx::query(AssertSqlSafe(sql));
        for (id, doc) in chunk {
            query = query.bind(*id).bind(doc.as_str());
        }
        query.execute(&mut **tx).await?;
    }
    let mut tag_docs = Vec::new();
    for (id, tag) in tags {
        if old_tags.get(&id) != Some(&tag) {
            tag_docs.push((id, encode_for(dialect, &tag)?));
        }
    }
    for chunk in tag_docs.chunks(BATCH) {
        let sql = format!(
            "INSERT INTO sync_tags (tag_id, doc) VALUES {}{}",
            crate::db::values_placeholders(dialect, chunk.len(), 2),
            suffix(
                dialect,
                " ON CONFLICT(tag_id) DO UPDATE SET doc = excluded.doc",
                " ON DUPLICATE KEY UPDATE doc = VALUES(doc)",
            )
        );
        let mut query = sqlx::query(AssertSqlSafe(sql));
        for (id, doc) in chunk {
            query = query.bind(*id).bind(doc.as_str());
        }
        query.execute(&mut **tx).await?;
    }
    // Tag links are append-only, as in the upstream reference
    // (`Database.upsertManga` in Kotatsu-Redo/kotatsu-syncserver inserts
    // each link and skips duplicates): links are never deleted here
    // either, so a snapshot lacking a tag keeps earlier links.
    let new_links: Vec<_> = links
        .into_iter()
        .filter(|link| !old_links.contains(link))
        .collect();
    let changed = !card_docs.is_empty() || !tag_docs.is_empty() || !new_links.is_empty();
    for chunk in new_links.chunks(BATCH) {
        let sql = format!(
            "INSERT INTO sync_manga_tags (manga_id, tag_id) VALUES {}{}",
            crate::db::values_placeholders(dialect, chunk.len(), 2),
            suffix(
                dialect,
                " ON CONFLICT(manga_id, tag_id) DO NOTHING",
                " ON DUPLICATE KEY UPDATE tag_id = VALUES(tag_id)",
            )
        );
        let mut query = sqlx::query(AssertSqlSafe(sql));
        for (manga_id, tag_id) in chunk {
            query = query.bind(*manga_id).bind(*tag_id);
        }
        query.execute(&mut **tx).await?;
    }
    Ok(changed)
}

async fn save_history(
    tx: &mut Tx<'_>,
    dialect: &str,
    user_id: i64,
    rows: &BTreeMap<i64, HistoryData>,
) -> Result<(), Error> {
    let docs: Vec<_> = rows
        .iter()
        .map(|(&id, data)| Ok((id, encode_for(dialect, data)?)))
        .collect::<Result<_, Error>>()?;
    for chunk in docs.chunks(BATCH) {
        let sql = format!(
            "INSERT INTO sync_history (user_id, manga_id, doc) VALUES {}{}",
            crate::db::values_placeholders(dialect, chunk.len(), 3),
            suffix(
                dialect,
                " ON CONFLICT(user_id, manga_id) DO UPDATE SET doc = excluded.doc",
                " ON DUPLICATE KEY UPDATE doc = VALUES(doc)",
            )
        );
        let mut query = sqlx::query(AssertSqlSafe(sql));
        for (id, doc) in chunk {
            query = query.bind(user_id).bind(*id).bind(doc.as_str());
        }
        query.execute(&mut **tx).await?;
    }
    Ok(())
}

async fn save_categories(
    tx: &mut Tx<'_>,
    dialect: &str,
    user_id: i64,
    rows: &BTreeMap<i32, Category>,
) -> Result<(), Error> {
    let docs: Vec<_> = rows
        .iter()
        .map(|(&id, data)| Ok((id, encode_for(dialect, data)?)))
        .collect::<Result<_, Error>>()?;
    for chunk in docs.chunks(BATCH) {
        let sql = format!(
            "INSERT INTO sync_categories (user_id, category_id, doc) VALUES {}{}",
            crate::db::values_placeholders(dialect, chunk.len(), 3),
            suffix(
                dialect,
                " ON CONFLICT(user_id, category_id) DO UPDATE SET doc = excluded.doc",
                " ON DUPLICATE KEY UPDATE doc = VALUES(doc)",
            )
        );
        let mut query = sqlx::query(AssertSqlSafe(sql));
        for (id, doc) in chunk {
            query = query.bind(user_id).bind(i64::from(*id)).bind(doc.as_str());
        }
        query.execute(&mut **tx).await?;
    }
    Ok(())
}

async fn save_favourites(
    tx: &mut Tx<'_>,
    dialect: &str,
    user_id: i64,
    rows: &BTreeMap<(i64, i32), FavouriteData>,
) -> Result<(), Error> {
    let docs: Vec<_> = rows
        .iter()
        .map(|(&(manga, category), data)| Ok((manga, category, encode_for(dialect, data)?)))
        .collect::<Result<_, Error>>()?;
    for chunk in docs.chunks(BATCH) {
        let sql = format!(
            "INSERT INTO sync_favourites (user_id, manga_id, category_id, doc) VALUES {}{}",
            crate::db::values_placeholders(dialect, chunk.len(), 4),
            suffix(
                dialect,
                " ON CONFLICT(user_id, manga_id, category_id) DO UPDATE SET doc = excluded.doc",
                " ON DUPLICATE KEY UPDATE doc = VALUES(doc)",
            )
        );
        let mut query = sqlx::query(AssertSqlSafe(sql));
        for (manga, category, doc) in chunk {
            query = query
                .bind(user_id)
                .bind(*manga)
                .bind(i64::from(*category))
                .bind(doc.as_str());
        }
        query.execute(&mut **tx).await?;
    }
    Ok(())
}

// Existing keys can be updated in the ordered snapshot without reading it
// again. A key left in `changes` is an insert and needs the database readback.
fn patch_snapshot<T, K: Ord, V>(
    snapshot: &mut [T],
    mut changes: BTreeMap<K, V>,
    key: impl Fn(&T) -> K,
    apply: impl Fn(&mut T, V),
) -> bool {
    for row in snapshot {
        if changes.is_empty() {
            return true;
        }
        if let Some(value) = changes.remove(&key(row)) {
            apply(row, value);
        }
    }
    changes.is_empty()
}

// Refined merge clocks, deliberately stricter than the upstream etalon's
// plain upserts: the wire API is unchanged, but tombstones are protected
// from stale overwrites on the server instead of relying on client-side
// arbitration. The deletion timestamp is a real event even when
// updated_at did not change; on equal event times a tombstone wins, and
// a later reading can restore the row.
fn wins(new_changed: i64, new_deleted: i64, old_changed: i64, old_deleted: i64) -> bool {
    // Two tombstones: never move the deletion backwards, mirroring
    // wins_favourite. Without this guard a skewed-clock upload whose
    // updated_at dominates could regress deleted_at (e.g. stored
    // deleted_at=500 replaced by deleted_at=300 at equal event time).
    if new_deleted != 0 && old_deleted != 0 {
        return new_deleted > old_deleted
            || (new_deleted == old_deleted && new_changed >= old_changed);
    }
    let new_time = new_changed.max(new_deleted);
    let old_time = old_changed.max(old_deleted);
    new_time > old_time || (new_time == old_time && (new_deleted != 0 || old_deleted == 0))
}

// Two live copies have no modification clock. Two tombstones must not move
// a deletion backwards, or a stale re-add can beat the weakened tombstone.
fn wins_favourite(new_changed: i64, new_deleted: i64, old_changed: i64, old_deleted: i64) -> bool {
    match (new_deleted, old_deleted) {
        (0, 0) => true,
        (0, _) | (_, 0) => wins(new_changed, new_deleted, old_changed, old_deleted),
        // Equal deletions: the changed clock still decides, so a stale
        // tombstone cannot regress created_at/sort_key (mirrors wins).
        (new, old) => new > old || (new == old && new_changed >= old_changed),
    }
}

pub async fn history(
    pool: &AnyPool,
    dialect: &str,
    user_id: i64,
    request: Option<&HistoryPackage>,
) -> Result<HistoryPackage, Error> {
    if let Some(request) = request
        && request.history.iter().any(|row| {
            row.manga_id != row.manga.id
                || row.manga_id < 0
                || row.data.page < 0
                || i16::try_from(row.data.page).is_err()
                || !row.data.scroll.is_finite()
                || !row.data.percent.is_finite()
                || !row.manga.rating.is_finite()
                || row.data.created_at < 0
                || row.data.updated_at < 0
                || row.data.deleted_at < 0
        })
    {
        return Err(Error::Invalid);
    }
    let mut tx = pool.begin().await?;
    if request.is_some() {
        lock_account(&mut tx, dialect, user_id).await?;
    }
    let (_, timestamp) = timestamps(&mut tx, dialect, user_id).await?;
    let mut old = load_history(&mut tx, dialect, user_id).await?;
    let rows = if let Some(request) = request {
        let mut current: HashMap<i64, HistoryData> = old
            .iter()
            .map(|row| (row.manga_id, row.data.clone()))
            .collect();
        let mut changed = BTreeMap::new();
        let mut winning_mangas: Vec<&Manga> = Vec::new();
        for row in &request.history {
            let replace = current.get(&row.manga_id).is_none_or(|prior| {
                wins(
                    row.data.updated_at,
                    row.data.deleted_at,
                    prior.updated_at,
                    prior.deleted_at,
                )
            });
            if replace {
                winning_mangas.push(&row.manga);
                if current.get(&row.manga_id) != Some(&row.data) {
                    current.insert(row.manga_id, row.data.clone());
                    changed.insert(row.manga_id, row.data.clone());
                }
            }
        }
        // Only manga from rows that won the merge may touch the shared
        // catalog. A winning tombstone is included, so its row keeps a
        // catalog entry for the joins in load_history.
        let manga_changed = save_manga(
            &mut tx,
            dialect,
            winning_mangas.into_iter(),
            old.iter().map(|row| &row.manga),
        )
        .await?;
        save_history(&mut tx, dialect, user_id, &changed).await?;
        // JSON cannot round-trip non-finite floats. Keep the storage readback
        // (and rollback on decode failure) if encoding could have changed one.
        let reuse = !manga_changed
            && patch_snapshot(
                &mut old,
                changed,
                |row| row.manga_id,
                |row, data| row.data = data,
            );
        let rows = if reuse {
            old
        } else {
            load_history(&mut tx, dialect, user_id).await?
        };
        update_timestamp(&mut tx, dialect, user_id, true).await?;
        rows
    } else {
        old
    };
    tx.commit().await?;
    Ok(HistoryPackage {
        history: rows,
        timestamp: Some(timestamp),
    })
}

pub async fn favourites(
    pool: &AnyPool,
    dialect: &str,
    user_id: i64,
    request: Option<&FavouritesPackage>,
) -> Result<FavouritesPackage, Error> {
    if let Some(request) = request
        && (request.favourites.iter().any(|row| {
            row.manga_id != row.manga.id
                || row.manga_id < 0
                || row.category_id < 0
                || !row.manga.rating.is_finite()
                || row.data.created_at < 0
                || row.data.deleted_at < 0
        }) || request.categories.iter().any(|category| {
            category.id < 0
                || category.order.chars().count() > 16
                || category.created_at < 0
                || category.deleted_at < 0
        }))
    {
        return Err(Error::Invalid);
    }
    let mut tx = pool.begin().await?;
    if request.is_some() {
        lock_account(&mut tx, dialect, user_id).await?;
    }
    let (timestamp, _) = timestamps(&mut tx, dialect, user_id).await?;
    let mut old_categories = load_categories(&mut tx, dialect, user_id).await?;
    let mut old_favourites = load_favourites(&mut tx, dialect, user_id).await?;
    let (categories, favourites) = if let Some(request) = request {
        let mut current_categories: HashMap<i32, Category> = old_categories
            .iter()
            .map(|row| (row.id, row.clone()))
            .collect();
        let mut changed_categories = BTreeMap::new();
        for row in &request.categories {
            let row = row.clone().stored();
            let replace = current_categories.get(&row.id).is_none_or(|prior| {
                wins_favourite(
                    row.created_at,
                    row.deleted_at,
                    prior.created_at,
                    prior.deleted_at,
                )
            });
            if replace && current_categories.get(&row.id) != Some(&row) {
                current_categories.insert(row.id, row.clone());
                changed_categories.insert(row.id, row);
            }
        }
        if request
            .favourites
            .iter()
            .any(|row| !current_categories.contains_key(&row.category_id))
        {
            return Err(Error::Invalid);
        }
        let mut current: HashMap<(i64, i32), FavouriteData> = old_favourites
            .iter()
            .map(|row| ((row.manga_id, row.category_id), row.data.clone()))
            .collect();
        let mut changed = BTreeMap::new();
        let mut winning_mangas: Vec<&Manga> = Vec::new();
        for row in &request.favourites {
            let key = (row.manga_id, row.category_id);
            let replace = current.get(&key).is_none_or(|prior| {
                wins_favourite(
                    row.data.created_at,
                    row.data.deleted_at,
                    prior.created_at,
                    prior.deleted_at,
                )
            });
            if replace {
                winning_mangas.push(&row.manga);
                if current.get(&key) != Some(&row.data) {
                    current.insert(key, row.data.clone());
                    changed.insert(key, row.data.clone());
                }
            }
        }
        save_categories(&mut tx, dialect, user_id, &changed_categories).await?;
        // As in history: only winning rows may touch the shared catalog.
        let manga_changed = save_manga(
            &mut tx,
            dialect,
            winning_mangas.into_iter(),
            old_favourites.iter().map(|row| &row.manga),
        )
        .await?;
        save_favourites(&mut tx, dialect, user_id, &changed).await?;
        let categories = if patch_snapshot(
            &mut old_categories,
            changed_categories,
            |row| row.id,
            |row, category| *row = category,
        ) {
            old_categories
        } else {
            load_categories(&mut tx, dialect, user_id).await?
        };
        let favourites = if !manga_changed
            && patch_snapshot(
                &mut old_favourites,
                changed,
                |row| (row.manga_id, row.category_id),
                |row, data| row.data = data,
            ) {
            old_favourites
        } else {
            load_favourites(&mut tx, dialect, user_id).await?
        };
        update_timestamp(&mut tx, dialect, user_id, false).await?;
        (categories, favourites)
    } else {
        (old_categories, old_favourites)
    };
    tx.commit().await?;
    Ok(FavouritesPackage {
        categories,
        favourites,
        timestamp: Some(timestamp),
    })
}

/// Upper bound on catalog page size. The catalog is public by contract:
/// upstream `mangaRoutes` reads it without authentication and the
/// contract checks page by 1 or 50. The cap only guards memory against
/// an unbounded `limit` beyond that range.
const MAX_CATALOG_LIMIT: i64 = 1000;

pub async fn catalog(
    pool: &AnyPool,
    dialect: &str,
    offset: i64,
    limit: i64,
) -> Result<Vec<Manga>, Error> {
    let mut tx = pool.begin().await?;
    let rows = crate::db::query(
        dialect,
        "SELECT doc FROM sync_manga ORDER BY manga_id LIMIT ? OFFSET ?",
    )
    .bind(limit.min(MAX_CATALOG_LIMIT))
    .bind(offset)
    .fetch_all(&mut *tx)
    .await?;
    let mut mangas = Vec::with_capacity(rows.len());
    for row in rows {
        let doc: String = row.try_get("doc")?;
        mangas.push(decode(&doc)?);
    }
    attach_tags(&mut tx, dialect, mangas.iter_mut()).await?;
    tx.commit().await?;
    Ok(mangas)
}

pub async fn manga(pool: &AnyPool, dialect: &str, id: i64) -> Result<Option<Manga>, Error> {
    let mut tx = pool.begin().await?;
    let row = crate::db::query(dialect, "SELECT doc FROM sync_manga WHERE manga_id = ?")
        .bind(id)
        .fetch_optional(&mut *tx)
        .await?;
    let manga = if let Some(row) = row {
        let doc: String = row.try_get("doc")?;
        let mut mangas = vec![decode(&doc)?];
        attach_tags(&mut tx, dialect, mangas.iter_mut()).await?;
        mangas.pop()
    } else {
        None
    };
    tx.commit().await?;
    Ok(manga)
}

#[cfg(test)]
mod tests {
    use super::*;
    use sqlx::Executor;

    async fn test_pool() -> AnyPool {
        let (pool, dialect) = crate::db::connect_sqlite(":memory:")
            .await
            .expect("memory pool");
        assert_eq!(dialect, "sqlite");
        crate::db::migrate(&pool, &dialect)
            .await
            .expect("users schema");
        migrate(&pool, &dialect).await.expect("sync schema");
        pool
    }

    async fn insert_user(pool: &AnyPool, email: &str) -> i64 {
        pool.execute(
            sqlx::query("INSERT INTO users (email, password_hash) VALUES (?, 'x')").bind(email),
        )
        .await
        .expect("insert user")
        .last_insert_id()
        .expect("user id")
    }

    fn card(id: i64, title: &str) -> Manga {
        Manga {
            id,
            title: title.into(),
            alt_title: None,
            url: String::new(),
            public_url: String::new(),
            rating: 0.0,
            content_rating: None,
            cover_url: String::new(),
            large_cover_url: None,
            tags: Vec::new(),
            state: None,
            author: None,
            source: "test".into(),
            nsfw: false,
        }
    }

    fn row(manga: Manga, page: i32, updated_at: i64, deleted_at: i64) -> History {
        History {
            manga_id: manga.id,
            manga,
            data: HistoryData {
                created_at: 0,
                updated_at,
                chapter_id: 0,
                page,
                scroll: 0.0,
                percent: 0.0,
                chapters: -1,
                deleted_at,
            },
        }
    }

    fn package(rows: Vec<History>) -> HistoryPackage {
        HistoryPackage {
            history: rows,
            timestamp: None,
        }
    }

    #[tokio::test]
    async fn history_merge_across_devices_with_tombstone_and_readd() {
        let pool = test_pool().await;
        let a = insert_user(&pool, "a@example.com").await;
        // B is a second device on the same account, not a second user:
        // sync merges per account, so both devices share one user id.
        let b = a;

        let uploaded = history(
            &pool,
            "sqlite",
            a,
            Some(&package(vec![row(card(1, "One"), 1, 100, 0)])),
        )
        .await
        .expect("A uploads");
        assert_eq!(uploaded.history[0].data.page, 1);

        // An empty upload from B receives A's rows instead of nothing.
        let received_b = history(&pool, "sqlite", b, Some(&package(Vec::new())))
            .await
            .expect("B empty upload");
        assert_eq!(received_b.history.len(), 1);
        assert_eq!(received_b.history[0].data.page, 1);

        history(
            &pool,
            "sqlite",
            a,
            Some(&package(vec![row(card(1, "One"), 5, 200, 0)])),
        )
        .await
        .expect("A advances");
        let stale_b = history(
            &pool,
            "sqlite",
            b,
            Some(&package(vec![row(card(1, "One"), 1, 100, 0)])),
        )
        .await
        .expect("stale B upload");
        assert_eq!(stale_b.history[0].data.page, 5);

        let deleted = history(
            &pool,
            "sqlite",
            a,
            Some(&package(vec![row(card(1, "One"), 5, 200, 300)])),
        )
        .await
        .expect("A deletes");
        assert_eq!(deleted.history[0].data.deleted_at, 300);

        // Refined clocks protect the tombstone: a live row whose event
        // time does not pass the deletion time cannot resurrect it.
        let stale_readd = history(
            &pool,
            "sqlite",
            b,
            Some(&package(vec![row(card(1, "One"), 9, 200, 0)])),
        )
        .await
        .expect("stale B re-add attempt");
        assert_eq!(stale_readd.history[0].data.deleted_at, 300);
        assert_eq!(stale_readd.history[0].data.page, 5);

        let readded = history(
            &pool,
            "sqlite",
            b,
            Some(&package(vec![row(card(1, "One"), 2, 400, 0)])),
        )
        .await
        .expect("B re-adds after delete");
        assert_eq!(readded.history[0].data.page, 2);
        assert_eq!(readded.history[0].data.deleted_at, 0);
    }

    #[tokio::test]
    async fn losing_upload_does_not_overwrite_shared_catalog() {
        let pool = test_pool().await;
        let user = insert_user(&pool, "a@example.com").await;
        history(
            &pool,
            "sqlite",
            user,
            Some(&package(vec![row(card(1, "current"), 5, 200, 0)])),
        )
        .await
        .expect("initial upload");
        let stale = history(
            &pool,
            "sqlite",
            user,
            Some(&package(vec![row(card(1, "stale"), 1, 100, 0)])),
        )
        .await
        .expect("stale upload");
        // The refined merge gates the catalog save on the same clock
        // decision: a losing upload changes neither the user row nor
        // the shared catalog card.
        assert_eq!(stale.history[0].data.page, 5);
        let catalog_card = manga(&pool, "sqlite", 1)
            .await
            .expect("catalog read")
            .expect("catalog card");
        assert_eq!(catalog_card.title, "current");

        // A first-seen tombstone still lands a catalog entry, so the
        // history join does not drop the deletion.
        let other = insert_user(&pool, "b@example.com").await;
        history(
            &pool,
            "sqlite",
            other,
            Some(&package(vec![row(card(2, "gone"), 0, 400, 500)])),
        )
        .await
        .expect("tombstone upload");
        let loaded = history(&pool, "sqlite", other, None)
            .await
            .expect("load after tombstone");
        assert!(loaded.history.iter().any(|row| row.manga_id == 2));
    }

    #[tokio::test]
    async fn favourites_and_categories_follow_refined_merge_clocks() {
        let pool = test_pool().await;
        let user = insert_user(&pool, "a@example.com").await;
        let category = |title: &str, created_at: i64, deleted_at: i64| Category {
            id: 1,
            created_at,
            sort_key: 0,
            track: false,
            title: title.into(),
            order: "0".into(),
            deleted_at,
            show_in_lib: true,
        };
        let favourite = |sort_key: i32, deleted_at: i64| Favourite {
            manga_id: 1,
            manga: card(1, "One"),
            category_id: 1,
            data: FavouriteData {
                sort_key,
                pinned: false,
                created_at: 100,
                deleted_at,
            },
        };
        let package = |categories: Vec<Category>, favourites: Vec<Favourite>| FavouritesPackage {
            categories,
            favourites,
            timestamp: None,
        };

        let initial = favourites(
            &pool,
            "sqlite",
            user,
            Some(&package(
                vec![category("Main", 100, 0)],
                vec![favourite(1, 0)],
            )),
        )
        .await
        .expect("initial upload");
        assert_eq!(initial.favourites.len(), 1);

        // Two live copies have no modification clock: a rename applies
        // even with an older created_at.
        let renamed = favourites(
            &pool,
            "sqlite",
            user,
            Some(&package(vec![category("Renamed", 1, 0)], Vec::new())),
        )
        .await
        .expect("rename category");
        assert_eq!(renamed.categories[0].title, "Renamed");

        // A category tombstone applies, and a stale live category with
        // the same created_at cannot resurrect it.
        let category_tombstone = favourites(
            &pool,
            "sqlite",
            user,
            Some(&package(vec![category("Gone", 100, 300)], Vec::new())),
        )
        .await
        .expect("delete category");
        assert_eq!(category_tombstone.categories[0].title, "Gone");
        let stale_category = favourites(
            &pool,
            "sqlite",
            user,
            Some(&package(vec![category("Renamed", 100, 0)], Vec::new())),
        )
        .await
        .expect("stale live category");
        assert_eq!(stale_category.categories[0].title, "Gone");

        let tombstone = favourites(
            &pool,
            "sqlite",
            user,
            Some(&package(Vec::new(), vec![favourite(1, 300)])),
        )
        .await
        .expect("delete favourite");
        assert_eq!(tombstone.favourites[0].data.deleted_at, 300);

        // The refined favourite clock protects the tombstone from a
        // stale live copy with the same created_at.
        let stale = favourites(
            &pool,
            "sqlite",
            user,
            Some(&package(Vec::new(), vec![favourite(9, 0)])),
        )
        .await
        .expect("stale live favourite");
        assert_eq!(stale.favourites[0].data.sort_key, 1);
        assert_eq!(stale.favourites[0].data.deleted_at, 300);
    }

    #[tokio::test]
    async fn non_finite_scroll_is_invalid() {
        let pool = test_pool().await;
        let user = insert_user(&pool, "a@example.com").await;
        let mut bad = row(card(1, "One"), 1, 100, 0);
        bad.data.scroll = f32::INFINITY;
        let result = history(&pool, "sqlite", user, Some(&package(vec![bad]))).await;
        assert!(matches!(result, Err(Error::Invalid)));
    }

    #[test]
    fn wins_favourite_equal_deletion_keeps_newer_clock() {
        // Stored tombstone (created_at=1000, deleted_at=500); a stale
        // device replays the same deletion with an older clock. The
        // deletion must not be weakened and the stale fields must not land.
        assert!(!wins_favourite(100, 500, 1000, 500));
        assert!(wins_favourite(1000, 500, 100, 500));
        assert!(wins_favourite(100, 600, 1000, 500));
        assert!(!wins_favourite(1000, 400, 100, 500));
    }

    #[tokio::test]
    async fn negative_manga_id_is_invalid() {
        let pool = test_pool().await;
        let user = insert_user(&pool, "a@example.com").await;
        let mut bad = row(card(1, "One"), 1, 100, 0);
        bad.manga_id = -5;
        bad.manga.id = -5;
        let result = history(&pool, "sqlite", user, Some(&package(vec![bad]))).await;
        assert!(matches!(result, Err(Error::Invalid)));
    }

    #[test]
    fn wins_never_moves_tombstone_deletion_backwards() {
        // Stored tombstone deleted_at=500; skewed-clock upload has
        // updated_at=500 but an older deletion at 300. Event times tie,
        // so the pre-guard logic let the older deletion replace it.
        assert!(!wins(500, 300, 100, 500));
        assert!(wins(100, 600, 500, 300));
        assert!(wins(500, 500, 100, 500));
        assert!(!wins(100, 500, 500, 500));
        // Live-vs-tombstone arbitration is unchanged.
        assert!(wins(600, 0, 100, 500));
        assert!(!wins(100, 0, 100, 500));
        assert!(wins(100, 500, 100, 0));
    }

    #[tokio::test]
    async fn negative_tombstone_clock_is_invalid() {
        let pool = test_pool().await;
        let user = insert_user(&pool, "a@example.com").await;
        let mut bad = row(card(1, "One"), 1, 100, -1);
        bad.data.deleted_at = -1;
        let result = history(&pool, "sqlite", user, Some(&package(vec![bad]))).await;
        assert!(matches!(result, Err(Error::Invalid)));
    }
}
