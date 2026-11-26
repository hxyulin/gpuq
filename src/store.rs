//! The coordinator's SQLite database: items, events and the GPU inventory.

use std::path::{Path, PathBuf};

use rusqlite::{Connection, OptionalExtension, Row, params};

use crate::config::HostConfig;
use crate::model::{Gpu, Item, ItemId, Kind, LogEntry, State, Stop};

/// A database operation failed.
#[derive(Debug, thiserror::Error)]
pub enum StoreError {
    #[error("database: {0}")]
    Sql(#[from] rusqlite::Error),
    #[error("stored JSON: {0}")]
    Json(#[from] serde_json::Error),
}

/// The coordinator's database.
#[derive(Debug)]
pub struct Store {
    conn: Connection,
}

const SCHEMA: &str = "
CREATE TABLE IF NOT EXISTS items (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    kind TEXT NOT NULL,
    state TEXT NOT NULL,
    label TEXT,
    agent TEXT,
    command TEXT,
    cwd TEXT,
    req TEXT NOT NULL,
    priority INTEGER NOT NULL DEFAULT 0,
    est_secs INTEGER,
    limit_secs INTEGER,
    lease_secs INTEGER,
    lease_id INTEGER,
    submitted_at INTEGER NOT NULL,
    started_at INTEGER,
    ended_at INTEGER,
    expires_at INTEGER,
    host TEXT,
    gpu_index INTEGER,
    gpu_uuid TEXT,
    exit_code INTEGER,
    error TEXT,
    stop TEXT,
    log_path TEXT
);
CREATE INDEX IF NOT EXISTS items_state ON items (state);
CREATE TABLE IF NOT EXISTS events (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    at INTEGER NOT NULL,
    item_id INTEGER,
    text TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS events_item ON events (item_id);
CREATE TABLE IF NOT EXISTS inventory (
    host TEXT PRIMARY KEY,
    gpus TEXT NOT NULL
);
";

const COLUMNS: &str = "id, kind, state, label, agent, command, cwd, req, priority, est_secs, \
    limit_secs, lease_secs, lease_id, submitted_at, started_at, ended_at, expires_at, host, \
    gpu_index, gpu_uuid, exit_code, error, stop";

impl Store {
    /// Opens or creates the database at `path`.
    ///
    /// # Errors
    ///
    /// Returns an error if the file cannot be opened or the schema cannot be created.
    pub fn open(path: &Path) -> Result<Self, StoreError> {
        Self::init(Connection::open(path)?)
    }

    /// Opens a private in-memory database, for tests.
    ///
    /// # Errors
    ///
    /// Returns an error if the schema cannot be created.
    pub fn open_in_memory() -> Result<Self, StoreError> {
        Self::init(Connection::open_in_memory()?)
    }

    fn init(conn: Connection) -> Result<Self, StoreError> {
        conn.pragma_update(None, "journal_mode", "WAL")?;
        conn.execute_batch(SCHEMA)?;
        // Added after the first release; older databases lack the column.
        let has_host_config: bool = conn.query_row(
            "SELECT COUNT(*) > 0 FROM pragma_table_info('items') WHERE name = 'host_config'",
            [],
            |row| row.get(0),
        )?;
        if !has_host_config {
            conn.execute_batch("ALTER TABLE items ADD COLUMN host_config TEXT")?;
        }
        Ok(Self { conn })
    }

    /// Records the host settings an item was launched with.
    ///
    /// # Errors
    ///
    /// Returns an error if the write fails.
    pub fn set_host_config(&self, id: ItemId, host: &HostConfig) -> Result<(), StoreError> {
        self.conn.execute(
            "UPDATE items SET host_config = ?1 WHERE id = ?2",
            params![serde_json::to_string(host)?, id],
        )?;
        Ok(())
    }

    /// Returns the host settings an item was launched with, if recorded.
    ///
    /// # Errors
    ///
    /// Returns an error if the query fails or the stored JSON is malformed.
    pub fn host_config(&self, id: ItemId) -> Result<Option<HostConfig>, StoreError> {
        let json: Option<Option<String>> = self
            .conn
            .query_row("SELECT host_config FROM items WHERE id = ?1", [id], |row| {
                row.get(0)
            })
            .optional()?;
        Ok(match json.flatten() {
            Some(json) => Some(serde_json::from_str(&json)?),
            None => None,
        })
    }

    /// Inserts `item`, ignoring its id, and returns it with the assigned id.
    /// Its log goes in `logs_dir/<id>.log`.
    ///
    /// # Errors
    ///
    /// Returns an error if the insert fails.
    pub fn insert(&self, item: &Item, logs_dir: &Path) -> Result<Item, StoreError> {
        self.conn.execute(
            "INSERT INTO items (kind, state, req, submitted_at) VALUES (?1, ?2, '{}', ?3)",
            params![kind_str(item.kind), item.state.as_str(), item.submitted_at],
        )?;
        let mut item = item.clone();
        item.id = self.conn.last_insert_rowid();
        self.save(&item)?;
        self.conn.execute(
            "UPDATE items SET log_path = ?1 WHERE id = ?2",
            params![
                logs_dir.join(format!("{}.log", item.id)).to_string_lossy(),
                item.id
            ],
        )?;
        Ok(item)
    }

    /// Returns where an item's log is kept on the coordinator.
    ///
    /// # Errors
    ///
    /// Returns an error if the query fails.
    pub fn log_path(&self, id: ItemId) -> Result<Option<PathBuf>, StoreError> {
        let path: Option<Option<String>> = self
            .conn
            .query_row("SELECT log_path FROM items WHERE id = ?1", [id], |row| {
                row.get(0)
            })
            .optional()?;
        Ok(path.flatten().map(PathBuf::from))
    }

    /// Writes every field of `item` to its row.
    ///
    /// # Errors
    ///
    /// Returns an error if the update fails.
    pub fn save(&self, item: &Item) -> Result<(), StoreError> {
        self.conn.execute(
            "UPDATE items SET kind = ?2, state = ?3, label = ?4, agent = ?5, command = ?6, \
             cwd = ?7, req = ?8, priority = ?9, est_secs = ?10, limit_secs = ?11, \
             lease_secs = ?12, lease_id = ?13, submitted_at = ?14, started_at = ?15, \
             ended_at = ?16, expires_at = ?17, host = ?18, gpu_index = ?19, gpu_uuid = ?20, \
             exit_code = ?21, error = ?22, stop = ?23 WHERE id = ?1",
            params![
                item.id,
                kind_str(item.kind),
                item.state.as_str(),
                item.label,
                item.agent,
                item.command,
                item.cwd,
                serde_json::to_string(&item.req)?,
                item.priority,
                to_sql(item.est_secs),
                to_sql(item.limit_secs),
                to_sql(item.lease_secs),
                item.lease_id,
                item.submitted_at,
                item.started_at,
                item.ended_at,
                item.expires_at,
                item.host,
                item.gpu_index,
                item.gpu_uuid,
                item.exit_code,
                item.error,
                item.stop.map(stop_str),
            ],
        )?;
        Ok(())
    }

    /// Looks up an item.
    ///
    /// # Errors
    ///
    /// Returns an error if the query fails or the row is malformed.
    pub fn get(&self, id: ItemId) -> Result<Option<Item>, StoreError> {
        let sql = format!("SELECT {COLUMNS} FROM items WHERE id = ?1");
        let row = self
            .conn
            .query_row(&sql, [id], |row| Ok(read_item(row)))
            .optional()?;
        row.transpose()
    }

    /// Returns the items in any of `states`, oldest first.
    ///
    /// # Errors
    ///
    /// Returns an error if the query fails or a row is malformed.
    pub fn in_states(&self, states: &[State]) -> Result<Vec<Item>, StoreError> {
        let names: Vec<String> = states.iter().map(|s| format!("'{}'", s.as_str())).collect();
        let sql = format!(
            "SELECT {COLUMNS} FROM items WHERE state IN ({}) ORDER BY id",
            names.join(",")
        );
        self.query(&sql, [])
    }

    /// Returns the `limit` most recent items, finished or not, newest first.
    ///
    /// # Errors
    ///
    /// Returns an error if the query fails or a row is malformed.
    pub fn recent(&self, limit: u32, finished_only: bool) -> Result<Vec<Item>, StoreError> {
        let filter = if finished_only {
            "WHERE state NOT IN ('queued', 'starting', 'running')"
        } else {
            ""
        };
        let sql = format!(
            "SELECT {COLUMNS} FROM items {filter} ORDER BY COALESCE(ended_at, submitted_at) DESC, id DESC LIMIT ?1"
        );
        self.query(&sql, [limit])
    }

    fn query(&self, sql: &str, params: impl rusqlite::Params) -> Result<Vec<Item>, StoreError> {
        let mut stmt = self.conn.prepare(sql)?;
        let rows = stmt.query_map(params, |row| Ok(read_item(row)))?;
        let mut items = Vec::new();
        for row in rows {
            items.push(row??);
        }
        Ok(items)
    }

    /// Records an event about an item, or about the coordinator if `item` is `None`.
    ///
    /// # Errors
    ///
    /// Returns an error if the insert fails.
    pub fn event(&self, at: i64, item: Option<ItemId>, text: &str) -> Result<(), StoreError> {
        self.conn.execute(
            "INSERT INTO events (at, item_id, text) VALUES (?1, ?2, ?3)",
            params![at, item, text],
        )?;
        Ok(())
    }

    /// Returns the events of one item, oldest first.
    ///
    /// # Errors
    ///
    /// Returns an error if the query fails.
    pub fn events(&self, item: ItemId) -> Result<Vec<(i64, String)>, StoreError> {
        let mut stmt = self
            .conn
            .prepare("SELECT at, text FROM events WHERE item_id = ?1 ORDER BY id")?;
        let rows = stmt.query_map([item], |row| Ok((row.get(0)?, row.get(1)?)))?;
        Ok(rows.collect::<Result<_, _>>()?)
    }

    /// Returns the `limit` most recent events, newest first.
    ///
    /// # Errors
    ///
    /// Returns an error if the query fails.
    pub fn log(&self, limit: u32) -> Result<Vec<LogEntry>, StoreError> {
        let mut stmt = self
            .conn
            .prepare("SELECT at, item_id, text FROM events ORDER BY id DESC LIMIT ?1")?;
        let rows = stmt.query_map([limit], |row| {
            Ok(LogEntry {
                at: row.get(0)?,
                item: row.get(1)?,
                text: row.get(2)?,
            })
        })?;
        Ok(rows.collect::<Result<_, _>>()?)
    }

    /// Remembers the GPUs last seen on a host, for ranking while it is down.
    ///
    /// # Errors
    ///
    /// Returns an error if the write fails.
    pub fn save_inventory(&self, host: &str, gpus: &[Gpu]) -> Result<(), StoreError> {
        self.conn.execute(
            "INSERT INTO inventory (host, gpus) VALUES (?1, ?2) \
             ON CONFLICT (host) DO UPDATE SET gpus = excluded.gpus",
            params![host, serde_json::to_string(gpus)?],
        )?;
        Ok(())
    }

    /// Returns the GPUs last seen on each host.
    ///
    /// # Errors
    ///
    /// Returns an error if the query fails or a row is malformed.
    pub fn inventory(&self) -> Result<Vec<(String, Vec<Gpu>)>, StoreError> {
        let mut stmt = self.conn.prepare("SELECT host, gpus FROM inventory")?;
        let rows = stmt.query_map([], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
        })?;
        let mut out = Vec::new();
        for row in rows {
            let (host, gpus) = row?;
            out.push((host, serde_json::from_str(&gpus)?));
        }
        Ok(out)
    }
}

fn read_item(row: &Row<'_>) -> Result<Item, StoreError> {
    let kind: String = row.get("kind")?;
    let state: String = row.get("state")?;
    let req: String = row.get("req")?;
    let stop: Option<String> = row.get("stop")?;
    let bad = |what: &str, value: &str| {
        rusqlite::Error::FromSqlConversionFailure(
            0,
            rusqlite::types::Type::Text,
            format!("unknown {what} {value:?}").into(),
        )
    };
    Ok(Item {
        id: row.get("id")?,
        kind: match kind.as_str() {
            "job" => Kind::Job,
            "lease" => Kind::Lease,
            other => return Err(bad("kind", other).into()),
        },
        state: state.parse().map_err(|_| bad("state", &state))?,
        label: row.get("label")?,
        agent: row.get("agent")?,
        command: row.get("command")?,
        cwd: row.get("cwd")?,
        req: serde_json::from_str(&req)?,
        priority: row.get("priority")?,
        est_secs: from_sql(row.get("est_secs")?),
        limit_secs: from_sql(row.get("limit_secs")?),
        lease_secs: from_sql(row.get("lease_secs")?),
        lease_id: row.get("lease_id")?,
        submitted_at: row.get("submitted_at")?,
        started_at: row.get("started_at")?,
        ended_at: row.get("ended_at")?,
        expires_at: row.get("expires_at")?,
        host: row.get("host")?,
        gpu_index: row.get("gpu_index")?,
        gpu_uuid: row.get("gpu_uuid")?,
        exit_code: row.get("exit_code")?,
        error: row.get("error")?,
        stop: match stop.as_deref() {
            None => None,
            Some("cancel") => Some(Stop::Cancel),
            Some("release") => Some(Stop::Release),
            Some(other) => return Err(bad("stop", other).into()),
        },
    })
}

fn kind_str(kind: Kind) -> &'static str {
    match kind {
        Kind::Job => "job",
        Kind::Lease => "lease",
    }
}

fn stop_str(stop: Stop) -> &'static str {
    match stop {
        Stop::Cancel => "cancel",
        Stop::Release => "release",
    }
}

fn to_sql(v: Option<u64>) -> Option<i64> {
    v.map(|v| i64::try_from(v).unwrap_or(i64::MAX))
}

fn from_sql(v: Option<i64>) -> Option<u64> {
    v.map(|v| u64::try_from(v).unwrap_or(0))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::Requirements;

    fn job() -> Item {
        Item {
            id: 0,
            kind: Kind::Job,
            state: State::Queued,
            label: Some("bench".into()),
            agent: None,
            command: Some("nvidia-smi".into()),
            cwd: None,
            req: Requirements {
                caps: vec!["sm_120".into()],
                min_mem_mib: Some(1024),
                hosts: Vec::new(),
            },
            priority: 2,
            est_secs: Some(60),
            limit_secs: None,
            lease_secs: None,
            lease_id: None,
            submitted_at: 100,
            started_at: None,
            ended_at: None,
            expires_at: None,
            host: None,
            gpu_index: None,
            gpu_uuid: None,
            exit_code: None,
            error: None,
            stop: None,
        }
    }

    #[test]
    fn round_trips_items() {
        let store = Store::open_in_memory().expect("open");
        let first = store.insert(&job(), Path::new("/logs")).expect("insert");
        let mut second = store.insert(&job(), Path::new("/logs")).expect("insert");
        assert_eq!(second.id, first.id + 1);
        assert_eq!(store.get(first.id).expect("get"), Some(first.clone()));

        second.state = State::Exited;
        second.exit_code = Some(3);
        second.stop = Some(Stop::Cancel);
        second.ended_at = Some(200);
        store.save(&second).expect("save");
        assert_eq!(store.get(second.id).expect("get"), Some(second.clone()));
        assert_eq!(
            store.in_states(&[State::Queued]).expect("query"),
            std::slice::from_ref(&first)
        );
        assert_eq!(store.recent(10, true).expect("query"), [second]);
        assert_eq!(store.get(99).expect("get"), None);
        assert_eq!(
            store.log_path(first.id).expect("query"),
            Some(PathBuf::from(format!("/logs/{}.log", first.id)))
        );
    }

    #[test]
    fn keeps_the_host_settings_an_item_started_with() {
        let store = Store::open_in_memory().expect("open");
        let item = store.insert(&job(), Path::new("/logs")).expect("insert");
        assert_eq!(store.host_config(item.id).expect("query"), None);
        let host: HostConfig =
            toml::from_str("name = \"a\"\nworkdir = \"~/q\"\nlock = { file = \"/tmp/l\" }")
                .expect("host");
        store.set_host_config(item.id, &host).expect("save");
        assert_eq!(store.host_config(item.id).expect("query"), Some(host));
    }

    #[test]
    fn records_events_and_inventory() {
        let store = Store::open_in_memory().expect("open");
        store.event(5, Some(1), "queued").expect("event");
        store.event(6, Some(1), "started").expect("event");
        store.event(6, None, "coordinator started").expect("event");
        assert_eq!(
            store.events(1).expect("events"),
            [(5, "queued".to_owned()), (6, "started".to_owned())]
        );
        store.save_inventory("orchid", &[]).expect("save");
        store.save_inventory("orchid", &[]).expect("overwrite");
        assert_eq!(
            store.inventory().expect("load"),
            [("orchid".to_owned(), Vec::new())]
        );
    }
}
