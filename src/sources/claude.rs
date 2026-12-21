//! Claude Code: one JSONL transcript per session at <config>/projects/<project>/<id>.jsonl,
//! and subagent transcripts at <project>/<id>/subagents/agent-*.jsonl.

use super::{Calls, read_lines, sig_of, text_of};
use crate::store::{Batch, Indexer, Res, home, iso_utc};
use serde::Deserialize;
use serde_json::Value;
use serde_json::value::RawValue;
use std::borrow::Cow;
use std::fs;
use std::path::{Path, PathBuf};

pub fn sync(ix: &mut Indexer) -> rusqlite::Result<()> {
    for dir in config_dirs() {
        let Ok(projects) = fs::read_dir(dir.join("projects")) else { continue };
        for project in projects.flatten() {
            let Ok(entries) = fs::read_dir(project.path()) else { continue };
            for entry in entries.flatten() {
                let path = entry.path();
                if path.extension().is_some_and(|x| x == "jsonl") {
                    if let Some(id) = stem(&path) {
                        transcript(ix, &path, id, None)?;
                    }
                } else if entry.file_type().is_ok_and(|t| t.is_dir())
                    && let Ok(subagents) = fs::read_dir(path.join("subagents"))
                {
                    let parent = path.file_name().unwrap_or_default().to_string_lossy().into_owned();
                    for sub in subagents.flatten() {
                        let sub = sub.path();
                        if sub.extension().is_some_and(|x| x == "jsonl")
                            && let Some(id) = stem(&sub)
                        {
                            transcript(ix, &sub, format!("{parent}/{id}"), Some(parent.clone()))?;
                        }
                    }
                }
                if ix.out_of_time() {
                    return Ok(());
                }
            }
        }
    }
    Ok(())
}

/// ~/.claude, $CLAUDE_CONFIG_DIR and any $RAWLOG_CLAUDE_DIRS.
fn config_dirs() -> Vec<PathBuf> {
    let mut dirs = vec![home().join(".claude")];
    dirs.extend(std::env::var_os("CLAUDE_CONFIG_DIR").map(PathBuf::from));
    if let Some(extra) = std::env::var_os("RAWLOG_CLAUDE_DIRS") {
        dirs.extend(std::env::split_paths(&extra));
    }
    dirs.sort();
    dirs.dedup();
    dirs
}

fn stem(path: &Path) -> Option<String> {
    Some(path.file_stem()?.to_str()?.to_owned())
}

fn transcript(ix: &mut Indexer, path: &Path, id: String, parent: Option<String>) -> rusqlite::Result<()> {
    let sig = sig_of(path);
    let key = format!("claude:{}", path.display());
    if ix.known(&key).is_some_and(|k| k.fresh(sig)) {
        return Ok(());
    }
    ix.ingest(&key, sig, &id, "claude", |cursor, state| parse(path, cursor, state, parent))
}

#[derive(Deserialize)]
struct Line<'a> {
    #[serde(rename = "type", borrow, default)]
    ty: Cow<'a, str>,
    #[serde(borrow, default)]
    timestamp: Option<Cow<'a, str>>,
    #[serde(borrow, default)]
    cwd: Option<Cow<'a, str>>,
    #[serde(borrow, default)]
    message: Option<&'a RawValue>,
    #[serde(rename = "isMeta", default)]
    is_meta: bool,
    #[serde(rename = "isCompactSummary", default)]
    compact_summary: bool,
    #[serde(borrow, default)]
    content: Option<&'a RawValue>,
    #[serde(default)]
    summary: Option<String>,
    #[serde(rename = "aiTitle", default)]
    ai_title: Option<String>,
    #[serde(rename = "customTitle", default)]
    custom_title: Option<String>,
}

#[derive(Deserialize)]
struct Message {
    #[serde(default)]
    content: Value,
    #[serde(default)]
    model: Option<String>,
}

fn parse(path: &Path, cursor: i64, state: Option<String>, parent: Option<String>) -> Res<Batch> {
    let mut b = Batch { cursor, ..Batch::default() };
    b.meta.parent = parent;
    let mut calls = Calls::load(state);
    b.cursor = read_lines(path, cursor, |line| {
        if let Ok(l) = serde_json::from_str::<Line>(line) {
            record(l, &mut b, &mut calls);
        }
    })?;
    b.state = calls.save();
    Ok(b)
}

fn record(l: Line, b: &mut Batch, calls: &mut Calls) {
    let ts = l.timestamp.as_deref().and_then(iso_utc);
    match &*l.ty {
        "user" | "assistant" if !l.is_meta => {
            if b.meta.project.is_none() {
                b.meta.project = l.cwd.map(Cow::into_owned);
            }
            let Some(msg) = l.message.and_then(|m| serde_json::from_str::<Message>(m.get()).ok()) else {
                return;
            };
            if b.meta.model.is_none() {
                b.meta.model = msg.model.clone();
            }
            let said = match (&*l.ty, l.compact_summary) {
                ("assistant", _) => "assistant",
                (_, true) => "system",
                _ => "user",
            };
            blocks(msg.content, said, &ts, b, calls);
        }
        "system" => {
            if let Some(text) = l.content.and_then(|c| serde_json::from_str::<String>(c.get()).ok()) {
                b.push(&ts, "system", None, text);
            }
        }
        "summary" => b.meta.title(l.summary.as_deref(), 1),
        "ai-title" => b.meta.title(l.ai_title.as_deref(), 1),
        "custom-title" => b.meta.title(l.custom_title.as_deref(), 2),
        _ => {}
    }
}

fn blocks(content: Value, said: &'static str, ts: &Option<String>, b: &mut Batch, calls: &mut Calls) {
    let items = match content {
        Value::String(text) => return b.push(ts, said, None, text),
        Value::Array(items) => items,
        _ => return,
    };
    for item in items {
        match item["type"].as_str().unwrap_or_default() {
            "text" => b.push(ts, said, None, text_of(&item["text"])),
            "thinking" => b.push(ts, "reasoning", None, text_of(&item["thinking"])),
            "tool_use" | "server_tool_use" => {
                let name = item["name"].as_str().unwrap_or("?");
                if let Some(id) = item["id"].as_str() {
                    calls.open(id, name);
                }
                b.push(ts, "tool_call", Some(name), item["input"].to_string());
            }
            t if t.ends_with("tool_result") => {
                let name = item["tool_use_id"].as_str().and_then(|id| calls.close(id));
                let mut text = text_of(&item["content"]);
                if item["is_error"] == true {
                    text.insert_str(0, "[error] ");
                }
                b.push(ts, "tool_result", name.as_deref(), text);
            }
            _ => {}
        }
    }
}
