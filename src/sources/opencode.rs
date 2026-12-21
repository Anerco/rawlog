//! OpenCode: sessions in $XDG_DATA_HOME/opencode/opencode.db (session_v2, session_message).
//! Messages are rows numbered by `seq`; an assistant row is rewritten while it streams and
//! while its tools run, so a session is read up to its first unfinished row.

use super::{STALE, db_sig, open_ro, text_of};
use crate::store::{Batch, Indexer, Meta, Res, TAIL, data_home, now_ms, utc_ms};
use rusqlite::Connection;
use serde_json::Value;
use std::collections::{BTreeSet, HashMap};

/// Messages created this long before the newest one seen are checked again, in case they
/// were committed late.
const MARGIN_MS: i64 = 120_000;

pub fn sync(ix: &mut Indexer) -> rusqlite::Result<()> {
    let db = data_home().join("opencode").join("opencode.db");
    if !db.exists() {
        return Ok(());
    }
    let key = format!("opencode-db:{}", db.display());
    let sig = db_sig(&db);
    let watermark = match ix.known(&key) {
        Some(k) if k.sig == sig => return Ok(()),
        Some(k) => k.cursor,
        None => 0,
    };
    let src = match open_ro(&db) {
        Ok(src) => src,
        Err(e) => {
            ix.warn(format!("opencode: {e}"));
            return Ok(());
        }
    };
    let (sessions, todo, newest) = match pending(ix, &src, watermark) {
        Ok(found) => found,
        Err(e) => {
            ix.warn(format!("opencode: {e}"));
            return Ok(());
        }
    };
    for id in todo {
        let Some(meta) = sessions.get(&id) else { continue };
        let meta = Meta { project: meta.project.clone(), title: meta.title.clone(), parent: meta.parent.clone(), model: meta.model.clone() };
        ix.ingest(&format!("opencode:{id}"), 0, &id, "opencode", |cursor, _| parse(&src, &id, cursor, meta))?;
        if ix.out_of_time() {
            return Ok(()); // the watermark stays put, so the rest is picked up next time
        }
    }
    ix.mark(&key, sig, newest)
}

/// All sessions, the ones with something new to read, and the newest message time.
fn pending(ix: &Indexer, src: &Connection, watermark: i64) -> rusqlite::Result<(HashMap<String, Meta>, BTreeSet<String>, i64)> {
    let mut sessions = HashMap::new();
    let mut stmt = src.prepare("SELECT id, directory, title, parent_id, model FROM session_v2")?;
    let mut rows = stmt.query([])?;
    while let Some(r) = rows.next()? {
        let mut meta = Meta { project: r.get(1)?, parent: r.get(3)?, ..Meta::default() };
        let title: Option<String> = r.get(2)?;
        meta.title(title.as_deref().filter(|t| !t.starts_with("New session")), 1);
        // session_v2.model is JSON: {"id":"...","providerID":"...","variant":"..."}.
        meta.model = r
            .get::<_, Option<String>>(4)?
            .and_then(|m| serde_json::from_str::<Value>(&m).ok())
            .and_then(|v| v.get("id").and_then(Value::as_str).map(str::to_owned));
        sessions.insert(r.get::<_, String>(0)?, meta);
    }
    let mut todo: BTreeSet<String> = sessions
        .keys()
        .filter(|id| ix.known(&format!("opencode:{id}")).is_none())
        .cloned()
        .collect();
    let mut recent = src.prepare("SELECT DISTINCT session_id FROM session_message WHERE time_created > ?1")?;
    for id in recent.query_map([watermark - MARGIN_MS], |r| r.get::<_, String>(0))? {
        todo.insert(id?);
    }
    for (key, known) in ix.known_all() {
        if let Some(id) = key.strip_prefix("opencode:")
            && known.state.as_deref() == Some(TAIL)
        {
            todo.insert(id.to_owned());
        }
    }
    let newest = src.query_row("SELECT coalesce(max(time_created), 0) FROM session_message", [], |r| r.get(0))?;
    Ok((sessions, todo, newest))
}

fn parse(src: &Connection, id: &str, cursor: i64, meta: Meta) -> Res<Batch> {
    let mut b = Batch { cursor, meta, ..Batch::default() };
    let mut stmt = src.prepare_cached(
        "SELECT id, seq, type, time_created, time_updated, data FROM session_message
         WHERE session_id = ?1 AND seq >= ?2 ORDER BY seq",
    )?;
    let mut rows = stmt.query((id, cursor))?;
    let now = now_ms();
    while let Some(r) = rows.next()? {
        let seq: i64 = r.get(1)?;
        let kind: String = r.get(2)?;
        let ts = Some(utc_ms(r.get(3)?));
        let Ok(mut data) = serde_json::from_str::<Value>(r.get_ref(5)?.as_str()?) else {
            b.cursor = seq + 1;
            continue;
        };
        match kind.as_str() {
            "user" => b.push(&ts, "user", None, text_of(&data["text"])),
            "synthetic" | "system" => b.push(&ts, "system", None, text_of(&data["text"])),
            "compaction" => b.push(&ts, "system", None, text_of(&data["summary"])),
            "assistant" => {
                let parts = match data.get_mut("content").map(Value::take) {
                    Some(Value::Array(parts)) if !parts.is_empty() => parts,
                    // Newer versions keep the parts in their own table.
                    _ => parts_of(src, r.get_ref(0)?.as_str()?)?,
                };
                let updated: i64 = r.get(4)?;
                if !finished(&data, &parts) && now - updated < STALE.as_millis() as i64 {
                    b.state = Some(TAIL.to_owned());
                    break;
                }
                assistant(&data, &parts, &ts, &mut b);
            }
            _ => {} // model, agent and location switches, idle markers
        }
        b.cursor = seq + 1;
    }
    Ok(b)
}

fn parts_of(src: &Connection, message: &str) -> rusqlite::Result<Vec<Value>> {
    let mut stmt = src.prepare_cached("SELECT data FROM session_part WHERE message_id = ?1 ORDER BY ordinal")?;
    let parts = stmt.query_map([message], |r| r.get::<_, String>(0))?;
    Ok(parts.filter_map(|p| serde_json::from_str(&p.ok()?).ok()).collect())
}

/// The model is done with this turn and every tool it called has finished.
fn finished(data: &Value, parts: &[Value]) -> bool {
    if !data["error"].is_null() {
        return true;
    }
    data.pointer("/time/completed").is_some()
        && parts.iter().all(|p| {
            p["type"] != "tool" || matches!(p.pointer("/state/status").and_then(Value::as_str), Some("completed" | "error"))
        })
}

fn assistant(data: &Value, parts: &[Value], ts: &Option<String>, b: &mut Batch) {
    for part in parts {
        match part["type"].as_str() {
            Some("reasoning") => b.push(ts, "reasoning", None, text_of(&part["text"])),
            Some("text") => b.push(ts, "assistant", None, text_of(&part["text"])),
            Some("tool") => {
                let name = part["name"].as_str();
                let state = &part["state"];
                b.push(ts, "tool_call", name, state["input"].to_string());
                let output = match &state["error"] {
                    Value::Null => text_of(&state["content"]),
                    Value::Object(e) => format!("[error] {}", e.get("message").map_or_else(|| state["error"].to_string(), text_of)),
                    e => format!("[error] {}", text_of(e)),
                };
                b.push(ts, "tool_result", name, output);
            }
            _ => {}
        }
    }
    if let Some(err) = data["error"].as_object().filter(|e| e.get("type").and_then(Value::as_str) != Some("aborted")) {
        let msg = err.get("message").map_or_else(|| data["error"].to_string(), text_of);
        b.push(ts, "system", None, format!("[error] {msg}"));
    }
}
