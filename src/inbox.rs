use std::collections::{HashSet, VecDeque};
use std::path::Path;
use std::time::{SystemTime, UNIX_EPOCH};

use rusqlite::{Connection, OptionalExtension, params};
use serde_json::{Value, json};

pub const DONE_RETENTION_SECS: i64 = 172_800; // 48 hours

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Source {
    Cloud,
    Direct,
}

#[derive(Debug, Clone)]
pub struct PendingEntry {
    pub seq: i64,
    pub key: String,
    pub source: Source,
    pub upstream_id: i64,
    pub event: Value,
}

/// Extract a stable deduplication key for an allowed private event.
/// Matches `gateway.py::key(event)`.
pub fn event_key(event: &Value, allowed: &HashSet<i64>) -> Option<String> {
    if let Some(msg) = event.get("message") {
        let chat = msg.get("chat")?;
        let uid = chat.get("id")?.as_i64()?;
        let chat_type = chat.get("type")?.as_str()?;
        let from_id = msg.get("from").and_then(|f| f.get("id")).and_then(Value::as_i64);
        let mid = msg.get("message_id")?.as_i64()?;
        if allowed.contains(&uid) && chat_type == "private" && from_id == Some(uid) {
            return Some(format!("m:{uid}:{mid}"));
        }
        return None;
    }

    if let Some(q) = event.get("callback_query") {
        let uid = q.get("from")?.get("id")?.as_i64()?;
        let chat_id = q
            .get("message")
            .and_then(|m| m.get("chat"))
            .and_then(|c| c.get("id"))
            .and_then(Value::as_i64);
        let qid = value_to_id_string(q.get("id")?)?;
        if allowed.contains(&uid) && chat_id == Some(uid) {
            return Some(format!("c:{uid}:{qid}"));
        }
        return None;
    }

    if let Some(w) = event.get("widget_query") {
        let uid = w.get("from").and_then(|f| f.get("id")).and_then(Value::as_i64)?;
        if allowed.contains(&uid) {
            let wid = value_to_id_string(w.get("id")?)?;
            return Some(format!("w:{wid}"));
        }
        return None;
    }

    None
}

fn value_to_id_string(v: &Value) -> Option<String> {
    match v {
        Value::String(s) if !s.is_empty() => Some(s.clone()),
        Value::Number(n) => Some(n.to_string()),
        _ => None,
    }
}

fn now_unix_secs() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs() as i64
}

fn now_unix_millis() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64
}

/// Translates independent cloud & direct cursors and persists only acknowledged IDs.
/// Schema is 100% compatible with `gateway.py`'s `cursor.sqlite`.
pub struct Inbox {
    db: Connection,
    seq: i64,
    pending: VecDeque<PendingEntry>,
    cloud_offset: i64,
    direct_offset: i64,
}

impl Inbox {
    pub fn open(path: &Path) -> Result<Self, rusqlite::Error> {
        let db = Connection::open(path)?;
        Self::from_connection(db)
    }

    pub fn open_in_memory() -> Result<Self, rusqlite::Error> {
        let db = Connection::open_in_memory()?;
        Self::from_connection(db)
    }

    fn from_connection(db: Connection) -> Result<Self, rusqlite::Error> {
        db.execute_batch(
            "CREATE TABLE IF NOT EXISTS done (key TEXT PRIMARY KEY,stamp INTEGER);
             CREATE TABLE IF NOT EXISTS cursor (id INTEGER PRIMARY KEY,off INTEGER);
             INSERT OR IGNORE INTO cursor VALUES(1,0);",
        )?;
        let cloud_offset: i64 =
            db.query_row("SELECT off FROM cursor LIMIT 1", [], |row| row.get(0))?;
        Ok(Self {
            db,
            seq: now_unix_millis(),
            pending: VecDeque::new(),
            cloud_offset,
            direct_offset: 0,
        })
    }

    pub fn cloud_offset(&self) -> i64 {
        self.cloud_offset
    }

    pub fn direct_offset(&self) -> i64 {
        self.direct_offset
    }

    pub fn pending_len(&self) -> usize {
        self.pending.len()
    }

    pub fn has_pending(&self) -> bool {
        !self.pending.is_empty()
    }

    pub fn result(&self) -> Vec<Value> {
        self.pending.iter().map(|e| e.event.clone()).collect()
    }

    pub fn ack(&mut self, offset: i64) -> Result<(), rusqlite::Error> {
        self.ack_at(offset, now_unix_secs())
    }

    pub fn ack_at(&mut self, offset: i64, now_secs: i64) -> Result<(), rusqlite::Error> {
        let Some(front) = self.pending.front() else {
            return Ok(());
        };
        if front.seq >= offset {
            return Ok(());
        }

        let tx = self.db.transaction()?;
        while let Some(front) = self.pending.front() {
            if front.seq >= offset {
                break;
            }
            let entry = self.pending.pop_front().unwrap();
            tx.execute(
                "INSERT OR IGNORE INTO done VALUES(?1, ?2)",
                params![entry.key, now_secs],
            )?;
            let next_off = entry.upstream_id + 1;
            match entry.source {
                Source::Cloud => {
                    self.cloud_offset = next_off;
                    tx.execute("UPDATE cursor SET off = ?1", params![next_off])?;
                }
                Source::Direct => {
                    self.direct_offset = next_off;
                }
            }
        }
        tx.execute(
            "DELETE FROM done WHERE stamp < ?1",
            params![now_secs - DONE_RETENTION_SECS],
        )?;
        tx.commit()?;
        Ok(())
    }

    pub fn offer(
        &mut self,
        source: Source,
        events: Vec<Value>,
        allowed: &HashSet<i64>,
    ) -> Result<(), String> {
        if !self.pending.is_empty() {
            return Err("unacknowledged batch".to_string());
        }
        if events.is_empty() {
            return Ok(());
        }

        let tx = self
            .db
            .transaction()
            .map_err(|e| format!("sqlite transaction error: {e}"))?;
        let mut seen = HashSet::new();
        let mut last_upstream_id: Option<i64> = None;

        for mut event in events {
            let upstream_id = event
                .get("update_id")
                .and_then(Value::as_i64)
                .ok_or_else(|| "event missing numeric update_id".to_string())?;
            last_upstream_id = Some(upstream_id);

            let Some(k) = event_key(&event, allowed) else {
                continue;
            };
            if seen.contains(&k) {
                continue;
            }
            let already_done: Option<i64> = tx
                .query_row("SELECT 1 FROM done WHERE key = ?1", params![&k], |r| {
                    r.get(0)
                })
                .optional()
                .map_err(|e| format!("sqlite query error: {e}"))?;
            if already_done.is_some() {
                continue;
            }

            self.seq += 1;
            seen.insert(k.clone());
            if let Some(obj) = event.as_object_mut() {
                obj.insert("update_id".to_string(), json!(self.seq));
            }
            self.pending.push_back(PendingEntry {
                seq: self.seq,
                key: k,
                source,
                upstream_id,
                event,
            });
        }

        if let Some(last_id) = last_upstream_id {
            if self.pending.is_empty() {
                let next_off = last_id + 1;
                match source {
                    Source::Cloud => {
                        self.cloud_offset = next_off;
                        tx.execute("UPDATE cursor SET off = ?1", params![next_off])
                            .map_err(|e| format!("sqlite update error: {e}"))?;
                    }
                    Source::Direct => {
                        self.direct_offset = next_off;
                    }
                }
            }
        }

        tx.commit().map_err(|e| format!("sqlite commit error: {e}"))?;
        Ok(())
    }
}
