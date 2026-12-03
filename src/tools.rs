//! The tools: the post's sessions_list, sessions_search, sessions_read and sessions_query
//! over the event log (L2), and cache_fact for its L0 hot cache. Session titles and FTS5
//! snippets are the L1 index: scent that points into the log.

use crate::store::{self, MARK, Res, clip};
use rusqlite::types::ValueRef;
use rusqlite::{Connection, params_from_iter};
use serde_json::{Value, json};
use std::fmt::Write as _;
use std::time::{Duration, Instant};

/// Most characters one tool result may carry; the agent's context is the scarce resource.
const BUDGET: usize = 40_000;
const QUERY_TIME_LIMIT: Duration = Duration::from_secs(15);

const GUIDE: &str = "\
rawlog holds your own past sessions on this machine (Claude Code, Codex, OpenCode and Antigravity) as one immutable event log: every user message, reply, reasoning step, tool call and tool result, verbatim, up to the moment of the call.

When a task touches earlier work, decisions, preferences, errors, commands or files, search the log instead of guessing or asking the user to repeat themselves: sessions_search, then sessions_read around the best hits (pass \"id#seq\"), then sessions_query for exact SQL. Snippets are leads: read the events before relying on them, and keep searching until you have what you need.

When you work out a fact that future sessions will need often (a preference, location, convention or decision), save it with cache_fact and cite the events it came from.";

/// The L0 cache, newest first: the facts every session starts with.
fn cached_facts(c: &Connection) -> String {
    let facts = c
        .prepare("SELECT key, value, refs, created FROM cache WHERE superseded IS NULL ORDER BY created DESC LIMIT 60")
        .and_then(|mut stmt| {
            stmt.query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?, r.get::<_, Option<String>>(2)?, r.get::<_, String>(3)?)))?
                .collect::<rusqlite::Result<Vec<_>>>()
        })
        .unwrap_or_default();
    let mut out = String::new();
    for (key, value, refs, created) in facts {
        if out.len() > 6_000 {
            break;
        }
        let _ = write!(out, "\n- {key}: {value}");
        if let Some(refs) = refs {
            let _ = write!(out, " [{refs}]");
        }
        let _ = write!(out, " ({})", clip(&created, 10));
    }
    out
}

/// Server instructions: how to use the log, then the L0 cache. Claude Code and OpenCode
/// put these in context at startup, so cached facts cost no search at all.
pub fn instructions(c: &Connection) -> String {
    let facts = cached_facts(c);
    if facts.is_empty() {
        return GUIDE.to_owned();
    }
    format!("{GUIDE}\n\nCached facts (L0 cache over the log, newest first; refs are session#seq):{facts}")
}

/// The tools. Clients that do not show server instructions to the model (Codex) still show
/// tool descriptions, so the L0 cache rides along in cache_fact's.
pub fn list(c: &Connection) -> Value {
    let facts = cached_facts(c);
    let mut cache_doc = "L0 hot cache: save a short fact derived from the log that future sessions will need often (a preference, location, convention or decision). Every agent sees cached facts at startup, without searching. Cite the events it came from in refs. Saving an existing key supersedes it, keeping the old value as history; an empty value invalidates the key.".to_owned();
    if !facts.is_empty() {
        let _ = write!(cache_doc, "\n\nCached now (newest first; refs are session#seq):{facts}");
    }
    let agent = json!({"type": "string", "enum": ["claude", "codex", "opencode", "antigravity"], "description": "Only this agent's sessions."});
    let since = json!({"type": "string", "description": "UTC date or time, e.g. 2026-11-01 or 2026-11-01 14:00."});
    let project = json!({"type": "string", "description": "Substring of the project directory."});
    let read_only = json!({"readOnlyHint": true, "openWorldHint": false});
    json!([
        {
            "name": "sessions_list",
            "title": "List past sessions",
            "description": "List past agent sessions (Claude Code, Codex, OpenCode, Antigravity), most recent first: id, last activity (UTC), agent, event count, project directory and title.",
            "inputSchema": {"type": "object", "properties": {
                "agent": agent,
                "project": project,
                "title": {"type": "string", "description": "Substring of the title."},
                "since": since,
                "until": since,
                "limit": {"type": "integer", "description": "Default 30, at most 200."},
                "offset": {"type": "integer"}
            }},
            "annotations": read_only
        },
        {
            "name": "sessions_search",
            "title": "Search past sessions",
            "description": "Full-text search (SQLite FTS5, bm25-ranked) over every event of every past session: user messages, replies, reasoning, tool calls and tool results. Returns snippets with session id and event seq. FTS5 syntax works: \"exact phrase\", prefix*, AND/OR/NOT, NEAR(a b, 10). Plain words must all appear; if none match, any may. Follow up with sessions_read.",
            "inputSchema": {"type": "object", "required": ["query"], "properties": {
                "query": {"type": "string"},
                "agent": agent,
                "session": {"type": "string", "description": "Only this session (id or id prefix)."},
                "project": project,
                "kind": {"type": "string", "enum": ["user", "assistant", "reasoning", "tool_call", "tool_result", "system"]},
                "since": since,
                "until": since,
                "sort": {"type": "string", "enum": ["relevance", "newest", "oldest"], "description": "Default relevance."},
                "limit": {"type": "integer", "description": "Default 20, at most 100."}
            }},
            "annotations": read_only
        },
        {
            "name": "sessions_read",
            "title": "Read a past session",
            "description": "Read one session's events verbatim and in order, from from_seq to to_seq inclusive. session may be \"id#seq\" to read around a search hit. A negative from_seq counts from the end (-20 reads the last 20 events). Long events are clipped to max_chars.",
            "inputSchema": {"type": "object", "required": ["session"], "properties": {
                "session": {"type": "string", "description": "Session id, id prefix, or id#seq."},
                "from_seq": {"type": "integer"},
                "to_seq": {"type": "integer"},
                "max_chars": {"type": "integer", "description": "Per event; default 4000."}
            }},
            "annotations": read_only
        },
        {
            "name": "sessions_query",
            "title": "SQL over past sessions",
            "description": "Run one read-only SQLite query over the log. Tables: sessions(id, agent, project, title, started, updated, events, parent); events(id, session_id, seq, ts, kind, tool, text) where kind is user, assistant, reasoning, tool_call, tool_result, system or recall (calls to this server, kept out of search); events_fts, the FTS5 index of events(text, tool) with rowid = events.id (MATCH, bm25(events_fts), snippet(events_fts, 0, '[', ']', '…', 20)); cache(key, value, refs, created, superseded). Times are UTC 'YYYY-MM-DD HH:MM:SS'.",
            "inputSchema": {"type": "object", "required": ["sql"], "properties": {
                "sql": {"type": "string"},
                "max_rows": {"type": "integer", "description": "Default 100, at most 1000."}
            }},
            "annotations": read_only
        },
        {
            "name": "cache_fact",
            "title": "Cache a fact",
            "description": cache_doc,
            "inputSchema": {"type": "object", "required": ["key"], "properties": {
                "key": {"type": "string", "description": "Short and stable, e.g. user.timezone or repo.release_command."},
                "value": {"type": "string"},
                "refs": {"type": "array", "items": {"type": "string"}, "description": "Source events as session#seq."}
            }},
            "annotations": {"readOnlyHint": false, "destructiveHint": false, "idempotentHint": true, "openWorldHint": false}
        }
    ])
}

pub fn call(c: &mut Connection, name: &str, args: &Value) -> Result<String, String> {
    let result = match name {
        "sessions_list" => list_sessions(c, args),
        "sessions_search" => search(c, args),
        "sessions_read" => read(c, args),
        "sessions_query" => query(c, args),
        "cache_fact" => cache_fact(args),
        _ => Err(format!("unknown tool: {name}").into()),
    };
    result.map_err(|e| e.to_string())
}

pub fn cli_call(name: &str, json: &str) -> Res<()> {
    let args: Value = serde_json::from_str(json)?;
    store::sync(&mut store::open(Duration::from_secs(60))?, None, &mut |m| eprintln!("{m}"))?;
    let text = call(&mut store::open_reader()?, name, &args)?;
    println!("{text}");
    Ok(())
}

fn text<'a>(args: &'a Value, key: &str) -> Option<&'a str> {
    args.get(key)?.as_str().map(str::trim).filter(|s| !s.is_empty())
}

fn int(args: &Value, key: &str) -> Option<i64> {
    match args.get(key)? {
        Value::Number(n) => n.as_i64().or_else(|| n.as_f64().map(|f| f as i64)),
        Value::String(s) => s.trim().parse().ok(),
        _ => None,
    }
}

/// A date or time argument in the stored form, so plain string comparison works.
fn when(s: &str, end_of_day: bool) -> String {
    let s = s.trim_end_matches('Z').replacen('T', " ", 1);
    if end_of_day && s.len() == 10 { format!("{s} 23:59:59") } else { s }
}

fn oneline(s: &str, max: usize) -> String {
    let mut out = String::new();
    for word in s.split_whitespace() {
        if out.len() >= max {
            break;
        }
        if !out.is_empty() {
            out.push(' ');
        }
        out.push_str(word);
    }
    clip(&out, max).to_owned()
}

fn basename(path: &str) -> &str {
    path.rsplit(['/', '\\']).find(|s| !s.is_empty()).unwrap_or(path)
}

/// SQL conditions joined with AND, each with one `?` placeholder.
#[derive(Default)]
struct Filter {
    sql: String,
    args: Vec<String>,
}

impl Filter {
    fn add(&mut self, cond: &str, arg: impl Into<String>) {
        self.sql.push_str(" AND ");
        self.sql.push_str(cond);
        self.args.push(arg.into());
    }
}

/// The full id of the one session whose id is `id` or starts with it.
fn resolve(c: &Connection, id: &str) -> Res<String> {
    let ids: Vec<String> = c
        .prepare_cached("SELECT id FROM sessions WHERE id >= ?1 AND id < ?1 || char(1114111) ORDER BY id = ?1 DESC, id LIMIT 2")?
        .query_map([id], |r| r.get(0))?
        .collect::<rusqlite::Result<_>>()?;
    match ids.as_slice() {
        [] => Err(format!("no session id starts with {id:?}").into()),
        [first, ..] if first == id => Ok(first.clone()),
        [only] => Ok(only.clone()),
        _ => Err(format!("{id:?} matches more than one session; give more of the id").into()),
    }
}

fn list_sessions(c: &Connection, a: &Value) -> Res<String> {
    let limit = int(a, "limit").unwrap_or(30).clamp(1, 200);
    let offset = int(a, "offset").unwrap_or(0).max(0);
    let mut f = Filter::default();
    if let Some(v) = text(a, "agent") {
        f.add("agent = ?", v);
    }
    if let Some(v) = text(a, "project") {
        f.add("project LIKE '%' || ? || '%'", v);
    }
    if let Some(v) = text(a, "title") {
        f.add("title LIKE '%' || ? || '%'", v);
    }
    if let Some(v) = text(a, "since") {
        f.add("updated >= ?", when(v, false));
    }
    if let Some(v) = text(a, "until") {
        f.add("started <= ?", when(v, true));
    }
    let total: i64 = c.query_row(
        &format!("SELECT count(*) FROM sessions WHERE events > 0{}", f.sql),
        params_from_iter(&f.args),
        |r| r.get(0),
    )?;
    let mut stmt = c.prepare(&format!(
        "SELECT id, agent, updated, events, project, title FROM sessions
         WHERE events > 0{} ORDER BY updated DESC LIMIT {limit} OFFSET {offset}",
        f.sql
    ))?;
    let mut rows = stmt.query(params_from_iter(&f.args))?;
    let mut body = String::new();
    let mut shown = 0;
    while let Some(r) = rows.next()? {
        let (id, agent, updated, events): (String, String, Option<String>, i64) = (r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?);
        let (project, title): (Option<String>, Option<String>) = (r.get(4)?, r.get(5)?);
        let _ = write!(
            body,
            "\n{id}  {}  {agent}  {events} events  {}  {}",
            clip(updated.as_deref().unwrap_or("?"), 16),
            project.as_deref().unwrap_or("-"),
            oneline(title.as_deref().unwrap_or(""), 100)
        );
        shown += 1;
        if body.len() > BUDGET {
            break;
        }
    }
    Ok(match shown {
        0 => format!("{MARK} no sessions match"),
        n => format!("{MARK} sessions {}-{} of {total}, most recent first{body}", offset + 1, offset + n),
    })
}

struct Hit {
    session: String,
    seq: i64,
    ts: Option<String>,
    kind: String,
    tool: Option<String>,
    agent: String,
    project: Option<String>,
    title: Option<String>,
    snippet: String,
}

fn search(c: &Connection, a: &Value) -> Res<String> {
    let query = text(a, "query").ok_or("query is required")?;
    let limit = int(a, "limit").unwrap_or(20).clamp(1, 100);
    let mut f = Filter::default();
    if let Some(v) = text(a, "agent") {
        f.add("s.agent = ?", v);
    }
    if let Some(v) = text(a, "session") {
        f.add("e.session_id = ?", resolve(c, v.split('#').next().unwrap_or(v))?);
    }
    if let Some(v) = text(a, "project") {
        f.add("s.project LIKE '%' || ? || '%'", v);
    }
    if let Some(v) = text(a, "kind") {
        f.add("e.kind = ?", v);
    }
    if let Some(v) = text(a, "since") {
        f.add("e.ts >= ?", when(v, false));
    }
    if let Some(v) = text(a, "until") {
        f.add("e.ts <= ?", when(v, true));
    }
    let order = match text(a, "sort") {
        Some("newest") => "e.ts DESC",
        Some("oldest") => "e.ts",
        _ => "rank",
    };
    let sql = format!(
        "SELECT e.session_id, e.seq, e.ts, e.kind, e.tool, s.agent, s.project, s.title,
                snippet(events_fts, -1, '[', ']', '…', 24)
         FROM events_fts JOIN events e ON e.id = events_fts.rowid JOIN sessions s ON s.id = e.session_id
         WHERE events_fts MATCH ?{} ORDER BY {order} LIMIT {limit}",
        f.sql
    );
    let run = |q: &str| -> rusqlite::Result<Vec<Hit>> {
        let mut stmt = c.prepare_cached(&sql)?;
        let params = std::iter::once(q).chain(f.args.iter().map(String::as_str));
        stmt.query_map(params_from_iter(params), |r| {
            Ok(Hit {
                session: r.get(0)?,
                seq: r.get(1)?,
                ts: r.get(2)?,
                kind: r.get(3)?,
                tool: r.get(4)?,
                agent: r.get(5)?,
                project: r.get(6)?,
                title: r.get(7)?,
                snippet: r.get(8)?,
            })
        })?
        .collect()
    };
    // As written first; then, if FTS5 rejects it or nothing matches, as quoted words that
    // must all appear; then as words any of which may appear.
    let found = |r: &rusqlite::Result<Vec<Hit>>| r.as_ref().is_ok_and(|h| !h.is_empty());
    let mut hits = run(query);
    let mut rewritten = None;
    let words = words(query);
    if !found(&hits) && !words.is_empty() {
        if hits.is_err() {
            let all = words.join(" ");
            hits = run(&all);
            rewritten = Some(all);
        }
        if !found(&hits) && words.len() > 1 {
            let any = words.join(" OR ");
            hits = run(&any);
            rewritten = Some(any);
        }
    }
    let hits = hits.map_err(|e| format!("search failed ({e}); quote terms with punctuation, e.g. \"src/main.rs\""))?;
    let mut out = format!("{MARK} {} hit{} for {query}", hits.len(), if hits.len() == 1 { "" } else { "s" });
    if let Some(q) = rewritten.filter(|_| !hits.is_empty()) {
        let _ = write!(out, " (searched as: {q})");
    }
    for (i, h) in hits.iter().enumerate() {
        if out.len() > BUDGET {
            let _ = write!(out, "\n(output limit reached after {i} hits; narrow the search to see the rest)");
            break;
        }
        let what = match &h.tool {
            Some(tool) => format!("{} {tool}", h.kind),
            None => h.kind.clone(),
        };
        let _ = write!(
            out,
            "\n{}. {}#{}  {}  {}  {what}  {} · {}\n   {}",
            i + 1,
            h.session,
            h.seq,
            clip(h.ts.as_deref().unwrap_or("?"), 16),
            h.agent,
            basename(h.project.as_deref().unwrap_or("-")),
            oneline(h.title.as_deref().unwrap_or(""), 80),
            oneline(&h.snippet, 500)
        );
    }
    Ok(out)
}

/// The query's words, each quoted so FTS5 takes punctuation (paths, flags, dotted names)
/// literally, keeping a trailing * as a prefix search.
fn words(query: &str) -> Vec<String> {
    query
        .split_whitespace()
        .filter(|w| !matches!(*w, "AND" | "OR" | "NOT" | "NEAR"))
        .filter_map(|w| {
            let core = w.trim_matches(|c: char| !c.is_alphanumeric() && !matches!(c, '_' | '/' | '.' | '-' | '@' | '#' | ':'));
            let core = core.trim_end_matches(['.', ':', '-']);
            core.chars().any(char::is_alphanumeric).then(|| {
                let star = if w.ends_with('*') { "*" } else { "" };
                format!("\"{}\"{star}", core.replace('"', "\"\""))
            })
        })
        .collect()
}

fn read(c: &Connection, a: &Value) -> Res<String> {
    let arg = text(a, "session").ok_or("session is required")?;
    let (id, at) = match arg.split_once('#') {
        Some((id, seq)) => (id, seq.trim().parse::<i64>().ok()),
        None => (arg, None),
    };
    let id = resolve(c, id)?;
    let (agent, project, title, total): (String, Option<String>, Option<String>, i64) = c.query_row(
        "SELECT agent, project, title, events FROM sessions WHERE id = ?1",
        [&id],
        |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
    )?;
    let mut from = int(a, "from_seq").or(at.map(|seq| seq - 5)).unwrap_or(0);
    if from < 0 {
        from = (total + from).max(0);
    }
    let to = int(a, "to_seq").unwrap_or(from + if at.is_some() { 15 } else { 29 }).min(total - 1);
    let max_chars = int(a, "max_chars").unwrap_or(4000).clamp(100, BUDGET as i64) as usize;
    let mut out = format!(
        "{MARK} {agent} session {id} · {} · {} · events {from}-{to} of {total}",
        project.as_deref().unwrap_or("-"),
        oneline(title.as_deref().unwrap_or(""), 100)
    );
    let mut stmt = c.prepare_cached("SELECT seq, ts, kind, tool, text FROM events WHERE session_id = ?1 AND seq BETWEEN ?2 AND ?3 ORDER BY seq")?;
    let mut rows = stmt.query((&id, from, to))?;
    while let Some(r) = rows.next()? {
        let seq: i64 = r.get(0)?;
        let room = BUDGET.saturating_sub(out.len());
        if room < 300 {
            let _ = write!(out, "\n\n(output limit reached; continue with from_seq={seq})");
            return Ok(out);
        }
        let (ts, kind, tool): (Option<String>, String, Option<String>) = (r.get(1)?, r.get(2)?, r.get(3)?);
        let body = r.get_ref(4)?.as_str()?;
        let shown = clip(body, max_chars.min(room - 200));
        let _ = write!(out, "\n\n#{seq} {} {kind}", ts.as_deref().unwrap_or("?"));
        if let Some(tool) = tool {
            let _ = write!(out, " {tool}");
        }
        let _ = write!(out, "\n{shown}");
        if shown.len() < body.len() {
            let _ = write!(out, " … [{} more chars; raise max_chars to see them]", body.len() - shown.len());
        }
    }
    if to + 1 < total {
        let _ = write!(out, "\n\n(more: from_seq={})", to + 1);
    }
    Ok(out)
}

fn query(c: &mut Connection, a: &Value) -> Res<String> {
    let sql = text(a, "sql").ok_or("sql is required")?;
    let max_rows = int(a, "max_rows").unwrap_or(100).clamp(1, 1000) as usize;
    let started = Instant::now();
    c.progress_handler(10_000, Some(move || started.elapsed() > QUERY_TIME_LIMIT))?;
    let out = run_sql(c, sql, max_rows);
    c.progress_handler(0, None::<fn() -> bool>)?;
    out.map_err(|e| match e.downcast_ref::<rusqlite::Error>() {
        Some(rusqlite::Error::SqliteFailure(f, _)) if f.code == rusqlite::ErrorCode::OperationInterrupted => {
            format!("query ran past {}s; narrow it (filter on events_fts MATCH, session_id or ts)", QUERY_TIME_LIMIT.as_secs()).into()
        }
        _ => e,
    })
}

fn run_sql(c: &Connection, sql: &str, max_rows: usize) -> Res<String> {
    let mut stmt = c.prepare(sql)?;
    if !stmt.readonly() {
        return Err("sessions_query only runs read-only statements".into());
    }
    let columns: Vec<String> = stmt.column_names().map(str::to_owned).collect();
    let mut rows = stmt.query([])?;
    let mut table: Vec<Vec<String>> = Vec::new();
    let mut size = 0;
    let mut more = false;
    while let Some(r) = rows.next()? {
        if table.len() == max_rows || size > BUDGET {
            more = true;
            break;
        }
        let row: Vec<String> = (0..columns.len()).map(|i| cell(r.get_ref(i))).collect();
        size += row.iter().map(String::len).sum::<usize>();
        table.push(row);
    }
    if let ([row], [column]) = (table.as_slice(), columns.as_slice()) {
        return Ok(format!("{MARK} {column}\n{}", clip(&row[0], BUDGET)));
    }
    let mut out = format!(
        "{MARK} {} row{}{}\n{}",
        table.len(),
        if table.len() == 1 { "" } else { "s" },
        if more { " shown, more not (use LIMIT/OFFSET or raise max_rows)" } else { "" },
        columns.join("\t")
    );
    for row in &table {
        out.push('\n');
        let cells: Vec<String> = row.iter().map(|v| clip(v, 2000).replace('\t', "\\t").replace('\r', "\\r").replace('\n', "\\n")).collect();
        out.push_str(&cells.join("\t"));
        if out.len() > BUDGET {
            out.push_str("\n(output limit reached)");
            break;
        }
    }
    Ok(out)
}

fn cell(v: rusqlite::Result<ValueRef>) -> String {
    match v {
        Ok(ValueRef::Null) => "NULL".to_owned(),
        Ok(ValueRef::Integer(i)) => i.to_string(),
        Ok(ValueRef::Real(f)) => f.to_string(),
        Ok(ValueRef::Text(t)) => String::from_utf8_lossy(t).into_owned(),
        Ok(ValueRef::Blob(b)) => format!("<{} byte blob>", b.len()),
        Err(e) => e.to_string(),
    }
}

fn cache_fact(a: &Value) -> Res<String> {
    let key = text(a, "key").ok_or("key is required")?;
    let value = text(a, "value").unwrap_or_default();
    if value.len() > 1000 {
        return Err("keep cached facts short (at most 1000 characters) and cite the events in refs instead".into());
    }
    let refs = match a.get("refs") {
        Some(Value::Array(refs)) => refs.iter().filter_map(Value::as_str).collect::<Vec<_>>().join(", "),
        Some(Value::String(refs)) => refs.trim().to_owned(),
        _ => String::new(),
    };
    let mut conn = store::open(Duration::from_secs(10))?;
    let tx = conn.transaction()?;
    let replaced = tx.execute("UPDATE cache SET superseded = datetime('now') WHERE key = ?1 AND superseded IS NULL", [key])?;
    if !value.is_empty() {
        tx.execute(
            "INSERT INTO cache (key, value, refs) VALUES (?1, ?2, ?3)",
            (key, value, Some(&refs).filter(|r| !r.is_empty())),
        )?;
    }
    tx.commit()?;
    Ok(match (value.is_empty(), replaced) {
        (true, 0) => format!("{MARK} nothing cached under {key}"),
        (true, _) => format!("{MARK} invalidated {key}"),
        (false, 0) => format!("{MARK} cached {key}; agents see it from their next session"),
        (false, _) => format!("{MARK} updated {key}; the old value stays in the cache table as history"),
    })
}
