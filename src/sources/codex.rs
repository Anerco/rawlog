//! Codex: one JSONL rollout per thread under $CODEX_HOME/sessions/YYYY/MM/DD (moved to
//! archived_sessions when archived); thread names live in session_index.jsonl.

use super::{Calls, read_lines, sig_of, text_of};
use crate::store::{Batch, Indexer, Res, home, iso_utc};
use serde::Deserialize;
use serde_json::Value;
use serde_json::value::RawValue;
use std::borrow::Cow;
use std::collections::HashMap;
use std::fs;
use std::path::{Path, PathBuf};

const INDEX_KEY: &str = "codex-index";

pub fn sync(ix: &mut Indexer) -> rusqlite::Result<()> {
    let root = std::env::var_os("CODEX_HOME").map_or_else(|| home().join(".codex"), PathBuf::from);
    let mut rollouts = Vec::new();
    walk(&root.join("sessions"), &mut rollouts);
    walk(&root.join("archived_sessions"), &mut rollouts);

    let index = root.join("session_index.jsonl");
    let index_sig = sig_of(&index);
    let index_changed = !ix.known(INDEX_KEY).is_some_and(|k| k.sig == index_sig);
    let mut titles: Option<HashMap<String, String>> = None;

    for path in rollouts {
        let Some(id) = thread_id(&path) else { continue };
        let sig = sig_of(&path);
        // Keyed by thread id, not path: archiving moves the file.
        let key = format!("codex:{id}");
        if ix.known(&key).is_some_and(|k| k.fresh(sig)) {
            continue;
        }
        let title = titles.get_or_insert_with(|| thread_names(&index)).get(id).cloned();
        ix.ingest(&key, sig, id, "codex", |cursor, state| parse(&path, cursor, state, title))?;
        if ix.out_of_time() {
            return Ok(());
        }
    }
    if index_changed {
        ix.retitle(titles.get_or_insert_with(|| thread_names(&index)), 1)?;
        ix.mark(INDEX_KEY, index_sig, 0)?;
    }
    Ok(())
}

fn walk(dir: &Path, out: &mut Vec<PathBuf>) {
    let Ok(entries) = fs::read_dir(dir) else { return };
    for entry in entries.flatten() {
        let path = entry.path();
        if entry.file_type().is_ok_and(|t| t.is_dir()) {
            walk(&path, out);
        } else if path.extension().is_some_and(|x| x == "jsonl")
            && path.file_name().is_some_and(|n| n.to_string_lossy().starts_with("rollout-"))
        {
            out.push(path);
        }
    }
}

/// "rollout-2026-12-02T22-04-08-<uuid>.jsonl" → "<uuid>".
fn thread_id(path: &Path) -> Option<&str> {
    let stem = path.file_stem()?.to_str()?;
    let id = stem.get(stem.len().checked_sub(36)?..)?;
    (id.as_bytes()[8] == b'-' && id.as_bytes()[23] == b'-').then_some(id)
}

fn thread_names(index: &Path) -> HashMap<String, String> {
    #[derive(Deserialize)]
    struct Entry {
        id: String,
        thread_name: Option<String>,
    }
    let mut names = HashMap::new();
    let _ = read_lines(index, 0, |line| {
        if let Ok(Entry { id, thread_name: Some(name) }) = serde_json::from_str(line) {
            names.insert(id, name);
        }
    });
    names
}

#[derive(Deserialize)]
struct Line<'a> {
    #[serde(borrow, default)]
    timestamp: Option<Cow<'a, str>>,
    #[serde(rename = "type", borrow, default)]
    ty: Cow<'a, str>,
    #[serde(borrow, default)]
    payload: Option<&'a RawValue>,
}

#[derive(Deserialize)]
struct SessionMeta {
    cwd: Option<String>,
}

#[derive(Deserialize)]
struct TurnContext {
    model: Option<String>,
}

#[derive(Deserialize)]
struct Compacted {
    #[serde(default)]
    message: String,
}

fn parse(path: &Path, cursor: i64, state: Option<String>, title: Option<String>) -> Res<Batch> {
    let mut b = Batch { cursor, ..Batch::default() };
    b.meta.title(title.as_deref(), 1);
    let mut calls = Calls::load(state);
    b.cursor = read_lines(path, cursor, |line| {
        let Ok(l) = serde_json::from_str::<Line>(line) else { return };
        let Some(payload) = l.payload else { return };
        let ts = l.timestamp.as_deref().and_then(iso_utc);
        match &*l.ty {
            "session_meta" if b.meta.project.is_none() => {
                b.meta.project = serde_json::from_str::<SessionMeta>(payload.get()).ok().and_then(|m| m.cwd);
            }
            "turn_context" if b.meta.model.is_none() => {
                b.meta.model = serde_json::from_str::<TurnContext>(payload.get()).ok().and_then(|t| t.model);
            }
            "response_item" => {
                if let Ok(item) = serde_json::from_str::<Value>(payload.get()) {
                    response_item(&item, &ts, &mut b, &mut calls);
                }
            }
            "compacted" => {
                if let Ok(c) = serde_json::from_str::<Compacted>(payload.get()) {
                    b.push(&ts, "system", None, c.message);
                }
            }
            // event_msg and friends repeat what response_item already carries.
            _ => {}
        }
    })?;
    b.state = calls.save();
    Ok(b)
}

fn response_item(v: &Value, ts: &Option<String>, b: &mut Batch, calls: &mut Calls) {
    let field = |k: &str| v[k].as_str();
    match field("type").unwrap_or_default() {
        "message" => {
            let parts = v["content"].as_array().map(Vec::as_slice).unwrap_or_default();
            match field("role") {
                Some("assistant") => b.push(ts, "assistant", None, text_of(&v["content"])),
                Some("user") => {
                    // Newer rollouts label each part; older ones need the injected context sniffed out.
                    let kinds = v
                        .pointer("/internal_chat_message_metadata_passthrough/content_item_kinds")
                        .and_then(Value::as_array);
                    let text = parts
                        .iter()
                        .enumerate()
                        .filter(|(i, part)| match kinds {
                            Some(kinds) => kinds.get(*i).and_then(Value::as_str).is_some_and(|k| k.starts_with("user")),
                            None => !injected(part["text"].as_str().unwrap_or_default()),
                        })
                        .filter_map(|(_, part)| part["text"].as_str())
                        .collect::<Vec<_>>()
                        .join("\n");
                    b.push(ts, "user", None, text);
                }
                _ => {} // developer and system prompts
            }
        }
        "reasoning" => {
            let mut text = text_of(&v["summary"]);
            let raw = text_of(&v["content"]);
            if !raw.is_empty() {
                text.push_str(if text.is_empty() { "" } else { "\n" });
                text.push_str(&raw);
            }
            b.push(ts, "reasoning", None, text);
        }
        "function_call" | "custom_tool_call" => {
            let name = match (field("namespace"), field("name")) {
                (Some(ns), Some(name)) => format!("{ns}.{name}"),
                (None, Some(name)) => name.to_owned(),
                _ => "?".to_owned(),
            };
            if let Some(id) = field("call_id") {
                calls.open(id, &name);
            }
            let input = match field("arguments").or(field("input")) {
                Some(s) => s.to_owned(),
                None => v["arguments"].to_string(),
            };
            b.push(ts, "tool_call", Some(&name), input);
        }
        "function_call_output" | "custom_tool_call_output" => {
            let name = field("call_id").and_then(|id| calls.close(id));
            let output = match &v["output"] {
                Value::Object(o) => o.get("content").or(o.get("output")).map_or_else(|| v["output"].to_string(), text_of),
                other => text_of(other),
            };
            b.push(ts, "tool_result", name.as_deref(), output);
        }
        "local_shell_call" => {
            let command = match v.pointer("/action/command") {
                Some(Value::Array(argv)) => argv.iter().filter_map(Value::as_str).collect::<Vec<_>>().join(" "),
                other => other.map(Value::to_string).unwrap_or_default(),
            };
            b.push(ts, "tool_call", Some("local_shell"), command);
        }
        "web_search_call" => {
            let query = v.pointer("/action/query").and_then(Value::as_str);
            let text = query.map_or_else(|| v["action"].to_string(), str::to_owned);
            b.push(ts, "tool_call", Some("web_search"), text);
        }
        _ => {}
    }
}

/// Context Codex injects as user messages in rollouts that predate per-part labels.
fn injected(text: &str) -> bool {
    let text = text.trim_start();
    [
        "<environment_context>",
        "<user_instructions>",
        "<permissions instructions>",
        "<INSTRUCTIONS>",
        "# AGENTS.md instructions",
    ]
    .iter()
    .any(|p| text.starts_with(p))
}
