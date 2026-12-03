//! Readers for each agent's own session storage. Each turns new records into events.

pub mod agy;
pub mod claude;
pub mod codex;
pub mod opencode;

use rusqlite::{Connection, OpenFlags};
use serde_json::Value;
use std::collections::HashMap;
use std::fs::{self, File};
use std::io::{BufRead, BufReader, Seek, SeekFrom};
use std::path::Path;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

/// A record still in progress this long is treated as finished (its writer likely died).
pub const STALE: Duration = Duration::from_secs(600);

/// Changes when a file's size or modification time does; 0 when it is missing.
pub fn sig_of(path: &Path) -> i64 {
    let Ok(meta) = fs::metadata(path) else { return 0 };
    let mtime = meta
        .modified()
        .ok()
        .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
        .map_or(0, |d| d.as_nanos() as i64);
    (meta.len() as i64).wrapping_mul(0x9E37_79B9_7F4A_7C15_u64 as i64) ^ mtime
}

/// Signature of a SQLite database, counting its write-ahead log.
pub fn db_sig(path: &Path) -> i64 {
    sig_of(path) ^ sig_of(&wal_of(path)).rotate_left(1)
}

/// Time since the database or its write-ahead log last changed.
pub fn db_age(path: &Path) -> Duration {
    [path.to_path_buf(), wal_of(path)]
        .iter()
        .filter_map(|p| fs::metadata(p).ok()?.modified().ok())
        .filter_map(|t| SystemTime::now().duration_since(t).ok())
        .min()
        .unwrap_or(Duration::MAX)
}

fn wal_of(path: &Path) -> std::path::PathBuf {
    let mut wal = path.as_os_str().to_owned();
    wal.push("-wal");
    wal.into()
}

pub fn open_ro(path: &Path) -> rusqlite::Result<Connection> {
    let conn = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX)?;
    conn.busy_timeout(Duration::from_secs(2))?;
    Ok(conn)
}

/// Call `each` for every complete line after byte `cursor`; returns the new cursor. A file
/// shorter than the cursor was replaced, so it is read again from the start.
pub fn read_lines(path: &Path, cursor: i64, mut each: impl FnMut(&str)) -> std::io::Result<i64> {
    let mut file = File::open(path)?;
    let start = if cursor as u64 > file.metadata()?.len() { 0 } else { cursor };
    file.seek(SeekFrom::Start(start as u64))?;
    let mut reader = BufReader::with_capacity(1 << 20, file);
    let mut line = Vec::with_capacity(1 << 16);
    let mut pos = start;
    loop {
        line.clear();
        let n = reader.read_until(b'\n', &mut line)?;
        if n == 0 || line.last() != Some(&b'\n') {
            return Ok(pos); // end of file, or a line still being written
        }
        pos += n as i64;
        each(String::from_utf8_lossy(&line).trim_end());
    }
}

/// Flatten message content (a string, or blocks with `text`) to plain text. Images and
/// attached files become placeholders: their base64 bodies are not memory anyone searches.
pub fn text_of(v: &Value) -> String {
    match v {
        Value::Null => String::new(),
        Value::String(s) => s.clone(),
        Value::Array(items) => items
            .iter()
            .map(|item| {
                if let Some(text) = item["text"].as_str() {
                    return text.to_owned();
                }
                let json = item.to_string();
                let kind = item["type"].as_str().unwrap_or("attachment");
                if !json.contains("base64") && !kind.contains("image") {
                    return json;
                }
                let name = ["name", "filename", "mime", "media_type"]
                    .iter()
                    .find_map(|k| item[*k].as_str())
                    .or_else(|| item.pointer("/source/media_type")?.as_str());
                match name {
                    Some(name) => format!("[{kind} {name}]"),
                    None => format!("[{kind}]"),
                }
            })
            .collect::<Vec<_>>()
            .join("\n"),
        other => other.to_string(),
    }
}

/// Tool calls still waiting for their result, by call id, carried between syncs so results
/// can be labelled with their tool's name.
#[derive(Default)]
pub struct Calls(HashMap<String, String>);

impl Calls {
    pub fn load(state: Option<String>) -> Self {
        Self(state.and_then(|s| serde_json::from_str(&s).ok()).unwrap_or_default())
    }

    pub fn save(self) -> Option<String> {
        (!self.0.is_empty()).then(|| serde_json::to_string(&self.0).unwrap_or_default())
    }

    pub fn open(&mut self, id: &str, tool: &str) {
        if self.0.len() < 256 {
            self.0.insert(id.to_owned(), tool.to_owned());
        }
    }

    pub fn close(&mut self, id: &str) -> Option<String> {
        self.0.remove(id)
    }
}
