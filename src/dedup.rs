use anyhow::{Context, Result};
use rusqlite::{params, Connection};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use tracing::{debug, info};

#[derive(Clone)]
pub struct DedupStore {
    conn: Arc<Mutex<Connection>>,

    pub db_path: PathBuf,
}

impl DedupStore {
    pub fn new(db_path: &Path) -> Result<Self> {
        if let Some(parent) = db_path.parent() {
            std::fs::create_dir_all(parent)
                .with_context(|| format!("Gagal membuat direktori: {:?}", parent))?;
        }

        let conn = Connection::open(db_path)
            .with_context(|| format!("Gagal membuka SQLite di: {:?}", db_path))?;

        conn.execute_batch("PRAGMA journal_mode=WAL;")?;

        conn.execute_batch(
            "CREATE TABLE IF NOT EXISTS processed_events (
                topic        TEXT NOT NULL,
                event_id     TEXT NOT NULL,
                processed_at TEXT NOT NULL,
                PRIMARY KEY (topic, event_id)
            );",
        )?;

        info!("DedupStore siap di: {:?}", db_path);

        Ok(Self {
            conn: Arc::new(Mutex::new(conn)),
            db_path: db_path.to_path_buf(),
        })
    }

    pub fn is_duplicate(&self, topic: &str, event_id: &str) -> Result<bool> {
        let conn = self.conn.lock().expect("Mutex poisoned");

        let count: i64 = conn.query_row(
            "SELECT COUNT(*) FROM processed_events WHERE topic = ?1 AND event_id = ?2",
            params![topic, event_id],
            |row| row.get(0),
        )?;

        debug!("is_duplicate({topic}, {event_id}) = {}", count > 0);
        Ok(count > 0)
    }

    pub fn mark_processed(
        &self,
        topic: &str,
        event_id: &str,
        processed_at: &str,
    ) -> Result<bool> {
        let conn = self.conn.lock().expect("Mutex poisoned");

        let rows_changed = conn.execute(
            "INSERT OR IGNORE INTO processed_events (topic, event_id, processed_at)
             VALUES (?1, ?2, ?3)",
            params![topic, event_id, processed_at],
        )?;

        Ok(rows_changed == 1)
    }

    pub fn get_all_topics(&self) -> Result<Vec<String>> {
        let conn = self.conn.lock().expect("Mutex poisoned");

        let mut stmt =
            conn.prepare("SELECT DISTINCT topic FROM processed_events ORDER BY topic")?;

        let topics = stmt
            .query_map([], |row| row.get(0))?
            .filter_map(|r| r.ok())
            .collect();

        Ok(topics)
    }

    pub fn count_unique(&self) -> Result<u64> {
        let conn = self.conn.lock().expect("Mutex poisoned");

        let count: i64 =
            conn.query_row("SELECT COUNT(*) FROM processed_events", [], |row| {
                row.get(0)
            })?;

        Ok(count as u64)
    }
}
