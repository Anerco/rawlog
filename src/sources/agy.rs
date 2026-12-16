//! Antigravity CLI (`agy`) and T3 Code's Antigravity provider: one SQLite file per
//! conversation under `<root>/conversations`, each step a protobuf blob. Titles and
//! workspaces come from `conversation_summaries.db` next to it.

use super::{STALE, db_age, db_sig, open_ro};
use crate::pb;
use crate::store::{Batch, Ev, Indexer, Meta, Res, TAIL, home, utc_secs};
use std::collections::HashMap;
use std::fs;
use std::path::{Path, PathBuf};

pub fn sync(ix: &mut Indexer) -> rusqlite::Result<()> {
    for root in data_dirs() {
        let Ok(entries) = fs::read_dir(root.join("conversations")) else { continue };
        let mut summaries: Option<HashMap<String, Meta>> = None;
        for entry in entries.flatten() {
            let path = entry.path();
            if path.extension().is_none_or(|x| x != "db") {
                continue;
            }
            let Some(id) = path.file_stem().and_then(|s| s.to_str()).map(str::to_owned) else { continue };
            let key = format!("antigravity:{id}");
            let sig = db_sig(&path);
            let stale = db_age(&path) >= STALE;
            // Unchanged, unless it stopped at an unfinished step that has since gone stale.
            if ix.known(&key).is_some_and(|k| k.fresh(sig) || (k.sig == sig && !stale)) {
                continue;
            }
            let meta = summaries
                .get_or_insert_with(|| read_summaries(&root.join("conversation_summaries.db")))
                .remove(&id)
                .unwrap_or_default();
            ix.ingest(&key, sig, &id, "antigravity", |cursor, _| parse(&path, cursor, stale, meta))?;
            if ix.out_of_time() {
                return Ok(());
            }
        }
    }
    Ok(())
}

/// ~/.gemini/antigravity-cli, ~/.gemini/antigravity, T3 Code's isolated Antigravity
/// provider dirs (~/.t3/userdata/providers/antigravity/*/antigravity-acp), and any
/// $RAWLOG_AGY_DIRS.
fn data_dirs() -> Vec<PathBuf> {
    let mut dirs = vec![
        home().join(".gemini").join("antigravity-cli"),
        home().join(".gemini").join("antigravity"),
    ];
    let t3_providers = home().join(".t3").join("userdata").join("providers").join("antigravity");
    if let Ok(entries) = fs::read_dir(t3_providers) {
        for entry in entries.flatten() {
            if entry.file_type().is_ok_and(|t| t.is_dir()) {
                dirs.push(entry.path().join("antigravity-acp"));
            }
        }
    }
    if let Some(extra) = std::env::var_os("RAWLOG_AGY_DIRS") {
        dirs.extend(std::env::split_paths(&extra));
    }
    dirs.sort();
    dirs.dedup();
    dirs
}

fn read_summaries(path: &Path) -> HashMap<String, Meta> {
    let read = || -> rusqlite::Result<HashMap<String, Meta>> {
        let conn = open_ro(path)?;
        let mut stmt = conn.prepare("SELECT conversation_id, title, workspace_uris, parent_conversation_id FROM conversation_summaries")?;
        let rows = stmt.query_map([], |r| {
            let mut meta = Meta::default();
            meta.title(r.get::<_, Option<String>>(1)?.as_deref(), 1);
            let uris: Option<String> = r.get(2)?;
            meta.project = uris
                .and_then(|u| serde_json::from_str::<Vec<String>>(&u).ok())
                .and_then(|u| u.into_iter().next())
                .map(|u| percent_decode(u.strip_prefix("file://").unwrap_or(&u)));
            meta.parent = r.get::<_, Option<String>>(3)?.filter(|p| !p.is_empty());
            Ok((r.get(0)?, meta))
        })?;
        rows.collect()
    };
    read().unwrap_or_default()
}

fn percent_decode(s: &str) -> String {
    let b = s.as_bytes();
    let mut out = Vec::with_capacity(b.len());
    let mut i = 0;
    while i < b.len() {
        let hex = (b[i] == b'%').then(|| s.get(i + 1..i + 3)).flatten();
        match hex.and_then(|h| u8::from_str_radix(h, 16).ok()) {
            Some(byte) => {
                out.push(byte);
                i += 3;
            }
            None => {
                out.push(b[i]);
                i += 1;
            }
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn parse(path: &Path, cursor: i64, stale: bool, meta: Meta) -> Res<Batch> {
    let conn = open_ro(path)?;
    let mut b = Batch { cursor, meta, ..Batch::default() };
    let mut stmt = conn.prepare("SELECT idx, status, step_payload FROM steps WHERE idx >= ?1 ORDER BY idx")?;
    let mut rows = stmt.query([cursor])?;
    while let Some(r) = rows.next()? {
        let idx: i64 = r.get(0)?;
        // Done, invalid, cleared, canceled, error and interrupted are final.
        if !stale && !matches!(r.get::<_, i64>(1)?, 3..=7 | 10) {
            b.state = Some(TAIL.to_owned());
            break;
        }
        if let Some(blob) = r.get_ref(2)?.as_blob_or_null()? {
            step(blob, &mut b.events);
        }
        b.cursor = idx + 1;
    }
    Ok(b)
}

fn step(s: &[u8], out: &mut Vec<Ev>) {
    let ts = pb::int(s, &[5, 1, 1]).map(|secs| utc_secs(secs as i64));
    let mut push = |kind: &'static str, tool: Option<&str>, text: Option<&str>| {
        if let Some(text) = text {
            out.push(Ev { ts: ts.clone(), kind, tool: tool.map(str::to_owned), text: text.to_owned() });
        }
    };
    match pb::int(s, &[1]) {
        // user input
        Some(14) => push("user", None, pb::text(s, &[19, 2])),
        // model response: reasoning, visible text, tool calls
        Some(15) => {
            let Some(r) = pb::bytes(s, &[20]) else { return };
            push("reasoning", None, pb::text(r, &[3]));
            push("assistant", None, pb::text(r, &[1]));
            for call in pb::all(r, 7) {
                push("tool_call", pb::text(call, &[2]), Some(pb::text(call, &[3]).unwrap_or("{}")));
            }
        }
        // tool run: output, or the error that stopped it
        Some(132) => {
            let output = pb::text(s, &[140, 2, 1]).or_else(|| pb::text(s, &[31, 2]));
            push("tool_result", pb::text(s, &[5, 4, 2]), output);
        }
        // model error, compaction summary, system notification
        Some(17) => push("system", None, pb::text(s, &[24, 3, 1])),
        Some(23) => push("system", None, pb::text(s, &[30, 5])),
        Some(101) => push("system", None, pb::text(s, &[114, 1])),
        _ => {}
    }
}
