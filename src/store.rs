//! The event log: schema, appends, and incremental sync from each agent's own logs.
//!
//! Events are only ever appended. Each source keeps a cursor (a byte offset, a message
//! number or a step number) and is read from there on, inside one write transaction, so
//! several rawlog processes can share the database without double-indexing anything.
//! Sessions the agents later prune from their own storage stay here.

use crate::sources;
use rusqlite::limits::Limit;
use rusqlite::{Connection, OpenFlags, OptionalExtension, Transaction, TransactionBehavior};
use serde::Deserialize;
use std::collections::HashMap;
use std::path::PathBuf;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

pub type Res<T> = Result<T, Box<dyn std::error::Error + Send + Sync>>;

/// Starts every result this server returns. Agents log those results like any other tool
/// output, and recalling a recall only echoes the log back, so they stay out of search.
pub const MARK: &str = concat!("[[raw", "log]]");
/// This server's tools. Calls to them stay out of search for the same reason.
pub const TOOLS: [&str; 5] = [
    "sessions_list",
    "sessions_search",
    "sessions_read",
    "sessions_query",
    "cache_fact",
];
/// Source state of a session whose newest record was still being written.
pub const TAIL: &str = "tail";

const SCHEMA: &str = "
PRAGMA journal_mode = wal;
PRAGMA synchronous = normal;
PRAGMA journal_size_limit = 67108864;
CREATE TABLE IF NOT EXISTS sessions (
  id TEXT PRIMARY KEY,
  agent TEXT NOT NULL,
  project TEXT,
  title TEXT,
  started TEXT,
  updated TEXT,
  events INTEGER NOT NULL DEFAULT 0,
  parent TEXT,
  model TEXT,
  title_rank INTEGER NOT NULL DEFAULT -1
);
CREATE INDEX IF NOT EXISTS sessions_updated ON sessions (updated);
CREATE INDEX IF NOT EXISTS sessions_parent ON sessions (parent);
CREATE TABLE IF NOT EXISTS events (
  id INTEGER PRIMARY KEY,
  session_id TEXT NOT NULL,
  seq INTEGER NOT NULL,
  ts TEXT,
  kind TEXT NOT NULL,
  tool TEXT,
  text TEXT NOT NULL,
  UNIQUE (session_id, seq)
);
CREATE INDEX IF NOT EXISTS events_ts ON events (ts);
CREATE INDEX IF NOT EXISTS events_kind ON events (kind);
CREATE VIRTUAL TABLE IF NOT EXISTS events_fts USING fts5 (
  text, tool, content = 'events', content_rowid = 'id',
  tokenize = 'porter unicode61 remove_diacritics 2'
);
CREATE TABLE IF NOT EXISTS cache (
  id INTEGER PRIMARY KEY,
  key TEXT NOT NULL,
  value TEXT NOT NULL,
  refs TEXT,
  created TEXT NOT NULL DEFAULT (datetime('now')),
  superseded TEXT
);
CREATE TABLE IF NOT EXISTS sources (
  key TEXT PRIMARY KEY,
  sig INTEGER NOT NULL,
  cursor INTEGER NOT NULL,
  state TEXT
);
";

pub fn home() -> PathBuf {
    std::env::home_dir().unwrap_or_default()
}

pub fn data_home() -> PathBuf {
    std::env::var_os("XDG_DATA_HOME")
        .map(PathBuf::from)
        .filter(|p| p.is_absolute())
        .unwrap_or_else(|| home().join(".local").join("share"))
}

pub fn db_path() -> PathBuf {
    match std::env::var_os("RAWLOG_DB") {
        Some(p) => p.into(),
        None => data_home().join("rawlog").join("rawlog.db"),
    }
}

/// The writable connection, creating the database on first use.
pub fn open(busy: Duration) -> Res<Connection> {
    let path = db_path();
    if let Some(dir) = path.parent() {
        std::fs::create_dir_all(dir)?;
    }
    // It holds everything the agents saw, so only its owner may read it (SQLite gives the
    // -wal and -shm files the same mode).
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        let _ = std::fs::OpenOptions::new().write(true).create_new(true).mode(0o600).open(&path);
    }
    let conn = Connection::open(&path)?;
    conn.busy_timeout(busy)?;
    init_schema(&conn)?;
    Ok(conn)
}

/// Initialize or migrate schema on an open writable connection.
pub fn init_schema(conn: &Connection) -> rusqlite::Result<()> {
    conn.execute_batch(SCHEMA)?;
    // Migrate databases created before the model column existed.
    let has_model: i64 = conn
        .prepare("SELECT count(*) FROM pragma_table_info('sessions') WHERE name = 'model'")?
        .query_row([], |r| r.get(0))?;
    if has_model == 0 {
        conn.execute_batch("ALTER TABLE sessions ADD COLUMN model TEXT")?;
    }
    Ok(())
}

/// Non-blocking WAL checkpoint so long-lived MCP processes don't leave huge -wal files.
pub fn checkpoint_passive(conn: &Connection) {
    let _ = conn.execute_batch("PRAGMA wal_checkpoint(PASSIVE)");
}

/// A connection that cannot write, for agent-supplied SQL.
pub fn open_reader() -> Res<Connection> {
    let flags = OpenFlags::SQLITE_OPEN_READ_ONLY
        | OpenFlags::SQLITE_OPEN_NO_MUTEX
        | OpenFlags::SQLITE_OPEN_URI;
    let conn = Connection::open_with_flags(db_path(), flags)?;
    conn.busy_timeout(Duration::from_secs(5))?;
    conn.pragma_update(None, "query_only", true)?;
    conn.set_limit(Limit::SQLITE_LIMIT_ATTACHED, 0)?;
    Ok(conn)
}

/// One logged event: a user message, reply, reasoning step, tool call, tool result or
/// harness notice, verbatim.
pub struct Ev {
    pub ts: Option<String>,
    pub kind: &'static str,
    pub tool: Option<String>,
    pub text: String,
}

/// Titles generated by harness wrappers or background compaction that should never become
/// (or overwrite) a session's real title.
pub fn is_boilerplate_title(title: &str) -> bool {
    let t = title.trim().to_ascii_lowercase();
    matches!(
        t.as_str(),
        "t3 code (background compaction)"
            | "configure t3 code interaction mode"
            | "t3 code interaction mode"
            | "t3 code interaction mode setup"
            | "t3 code interaction mode guidelines"
            | "t3 code interaction guidelines"
            | "t3 code interaction instructions"
            | "t3 code instructions review"
            | "t3 code instructions analysis"
            | "t3 code instructions overview"
            | "analyze t3 code instructions"
            | "review t3 code instructions"
            | "reviewing t3 code instructions"
            | "<t3_code_instructions>"
    ) || t.starts_with("[t3 code: the agent in t3 thread ")
}

/// Strip harness-injected wrapper blocks (`<t3_code_instructions>`, `<runtime_info>`,
/// `<system-reminder>`) and unwrap `<user_request>` so stored prompts, titles and FTS5
/// stay clean while preserving every real user character.
pub fn strip_injected(s: &str) -> String {
    if !s.contains('<') {
        return s.to_owned();
    }
    let has_t3 = s.contains("<t3_code_instructions>") || s.contains("<user_request>");
    let mut out = strip_tag_blocks(s, "<t3_code_instructions>", "</t3_code_instructions>");
    out = strip_tag_blocks(&out, "<runtime_info>", "</runtime_info>");
    out = strip_tag_blocks(&out, "<system-reminder>", "</system-reminder>");
    if has_t3 {
        out = out.replace("<user_request>", "").replace("</user_request>", "");
        out = out.replace("Use `t3_feedback` only when the user asks you to send T3 feedback.", "");
    }
    out.trim().to_owned()
}

fn strip_tag_blocks(s: &str, open: &str, close: &str) -> String {
    if !s.contains(open) {
        return s.to_owned();
    }
    let mut out = String::with_capacity(s.len());
    let mut rest = s;
    while let Some(start) = rest.find(open) {
        out.push_str(&rest[..start]);
        let after_open = &rest[start + open.len()..];
        if let Some(end) = after_open.find(close) {
            rest = &after_open[end + close.len()..];
        } else {
            // Unclosed tag: keep it verbatim rather than truncating user text.
            out.push_str(&rest[start..]);
            return out;
        }
    }
    out.push_str(rest);
    out
}

/// Session facts learned while reading a source.
#[derive(Default)]
pub struct Meta {
    pub project: Option<String>,
    /// A title and its rank: 0 first prompt, 1 named by the harness, 2 named by the user.
    pub title: Option<(String, i64)>,
    pub parent: Option<String>,
    /// The model that ran the session, when the source records one (Antigravity does not).
    pub model: Option<String>,
}

impl Meta {
    pub fn title(&mut self, title: Option<&str>, rank: i64) {
        let Some(title) = title.map(str::trim).filter(|t| !t.is_empty() && !is_boilerplate_title(t)) else {
            return;
        };
        if self.title.as_ref().is_none_or(|(_, r)| rank >= *r) {
            self.title = Some((clip(title, 200).to_owned(), rank));
        }
    }
}

/// How a session is treated: indexed, queryable-but-not-indexed, or not indexed at all.
#[derive(Clone, Copy, PartialEq, Eq, Default, Debug)]
pub enum Mode {
    #[default]
    Save,
    Readonly,
    Off,
}

fn parse_mode(s: &str) -> Mode {
    match s.trim() {
        "readonly" | "read_only" | "read-only" => Mode::Readonly,
        "off" | "none" | "disabled" => Mode::Off,
        _ => Mode::Save,
    }
}

/// Wildcard glob matcher supporting `*` (matches any sequence of bytes).
pub fn glob_match(pattern: &str, text: &str) -> bool {
    let (p, t) = (pattern.as_bytes(), text.as_bytes());
    let (mut pi, mut ti) = (0, 0);
    let (mut star_p, mut star_t) = (None, 0);
    while ti < t.len() {
        if pi < p.len() && p[pi] == t[ti] {
            pi += 1;
            ti += 1;
        } else if pi < p.len() && p[pi] == b'*' {
            star_p = Some(pi);
            pi += 1;
            star_t = ti;
        } else if let Some(sp) = star_p {
            pi = sp + 1;
            star_t += 1;
            ti = star_t;
        } else {
            return false;
        }
    }
    while pi < p.len() && p[pi] == b'*' {
        pi += 1;
    }
    pi == p.len()
}

/// A substring rule: any session whose model contains `contains` gets `mode`.
#[derive(Deserialize)]
pub struct ModelContains {
    pub contains: String,
    pub mode: String,
}

/// Per-harness and per-model indexing rules, read from `~/.config/rawlog/config.json`
/// (or `$RAWLOG_CONFIG`). A missing or malformed file means everything is saved, so the
/// feature is purely additive. Model keys are `"<agent>:<model>"` and override the
/// agent-level rule; `model_contains` matches a substring of the model name;
/// `exclude_sessions`, `exclude_projects` and `exclude_titles` skip matching sessions
/// (the latter two support `*` wildcards).
#[derive(Deserialize, Default)]
pub struct Config {
    #[serde(default)]
    pub default: String,
    #[serde(default)]
    pub agents: HashMap<String, String>,
    #[serde(default)]
    pub models: HashMap<String, String>,
    #[serde(default)]
    pub model_contains: Vec<ModelContains>,
    #[serde(default)]
    pub exclude_sessions: Vec<String>,
    #[serde(default)]
    pub exclude_projects: Vec<String>,
    #[serde(default)]
    pub exclude_titles: Vec<String>,
}

impl Config {
    pub fn load() -> Config {
        let path = std::env::var_os("RAWLOG_CONFIG")
            .map(PathBuf::from)
            .unwrap_or_else(|| home().join(".config").join("rawlog").join("config.json"));
        std::fs::read_to_string(path)
            .ok()
            .and_then(|s| serde_json::from_str::<Config>(&s).ok())
            .unwrap_or_default()
    }

    /// The mode for one session: exclusions first, then model rule, substring rule, agent rule, default.
    pub fn mode_for(&self, agent: &str, model: Option<&str>, session: &str) -> Mode {
        if self.exclude_sessions.iter().any(|s| s == session) {
            return Mode::Off;
        }
        if let Some(model) = model.filter(|m| !m.is_empty()) {
            if let Some(m) = self.models.get(&format!("{agent}:{model}")) {
                return parse_mode(m);
            }
            for rc in &self.model_contains {
                if !rc.contains.is_empty() && model.contains(rc.contains.as_str()) {
                    return parse_mode(&rc.mode);
                }
            }
        }
        self.agents.get(agent).map_or_else(|| parse_mode(&self.default), |m| parse_mode(m))
    }

    pub fn mode_for_batch(&self, agent: &str, session: &str, meta: &Meta, first_user: Option<&str>) -> Mode {
        if let Some(proj) = meta.project.as_deref()
            && self.exclude_projects.iter().any(|pat| !pat.is_empty() && glob_match(pat, proj))
        {
            return Mode::Off;
        }
        let title_candidates = [
            meta.title.as_ref().map(|(t, _)| t.as_str()),
            first_user,
        ];
        for candidate in title_candidates.into_iter().flatten() {
            if self.exclude_titles.iter().any(|pat| !pat.is_empty() && glob_match(pat, candidate)) {
                return Mode::Off;
            }
        }
        self.mode_for(agent, meta.model.as_deref(), session)
    }
}

/// What reading one source from its cursor produced.
#[derive(Default)]
pub struct Batch {
    pub events: Vec<Ev>,
    pub meta: Meta,
    pub cursor: i64,
    pub state: Option<String>,
}

impl Batch {
    pub fn push(&mut self, ts: &Option<String>, kind: &'static str, tool: Option<&str>, text: String) {
        if !text.trim().is_empty() {
            self.events.push(Ev { ts: ts.clone(), kind, tool: tool.map(str::to_owned), text });
        }
    }
}

/// Sync state of one source as of the last sync.
pub struct Known {
    pub sig: i64,
    pub cursor: i64,
    pub state: Option<String>,
}

impl Known {
    /// Nothing to read: the source is unchanged and was not stopped mid-record.
    pub fn fresh(&self, sig: i64) -> bool {
        self.sig == sig && self.state.as_deref() != Some(TAIL)
    }
}

pub struct Indexer<'a> {
    conn: &'a mut Connection,
    known: HashMap<String, Known>,
    deadline: Option<Instant>,
    log: &'a mut dyn FnMut(String),
    added: HashMap<&'static str, usize>,
    complete: bool,
    config: Config,
}

impl Indexer<'_> {
    pub fn known(&self, key: &str) -> Option<&Known> {
        self.known.get(key)
    }

    pub fn known_all(&self) -> impl Iterator<Item = (&String, &Known)> {
        self.known.iter()
    }

    /// True once the time budget is spent; sources stop and the next sync carries on.
    pub fn out_of_time(&mut self) -> bool {
        if self.deadline.is_some_and(|d| Instant::now() >= d) {
            self.complete = false;
        }
        !self.complete
    }

    pub fn warn(&mut self, msg: String) {
        (self.log)(msg);
    }

    /// Read one session's source from its stored cursor and append what it yields.
    pub fn ingest(
        &mut self,
        key: &str,
        sig: i64,
        session: &str,
        agent: &'static str,
        parse: impl FnOnce(i64, Option<String>) -> Res<Batch>,
    ) -> rusqlite::Result<()> {
        self.ingest_with_lookup(key, sig, session, agent, |cursor, state, _| parse(cursor, state))
    }

    /// Same as `ingest`, also supplying a lookup closure to check whether a session id
    /// already has events in the database (used by Claude's `forkedFrom` deduplication).
    pub fn ingest_with_lookup(
        &mut self,
        key: &str,
        sig: i64,
        session: &str,
        agent: &'static str,
        parse: impl FnOnce(i64, Option<String>, &dyn Fn(&str) -> bool) -> Res<Batch>,
    ) -> rusqlite::Result<()> {
        let tx = self.conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        // Re-read inside the lock: another rawlog process may have just indexed it.
        let prev = known_row(&tx, key)?;
        if sig != 0 && prev.as_ref().is_some_and(|k| k.fresh(sig)) {
            return Ok(());
        }
        let (cursor, state) = prev.map_or((0, None), |k| (k.cursor, k.state));
        let has_session = |id: &str| -> bool {
            tx.prepare_cached("SELECT 1 FROM sessions WHERE id = ?1 AND events > 0")
                .and_then(|mut s| s.query_row([id], |_| Ok(())).optional())
                .ok()
                .flatten()
                .is_some()
        };
        let batch = match parse(cursor, state, &has_session) {
            Ok(batch) => batch,
            Err(e) => {
                (self.log)(format!("{key}: {e}"));
                return Ok(());
            }
        };
        // A session's title is its first prompt. Once it has stored events — or when it is a
        // forked/subagent child of an existing session (e.g. a promoted compaction fork whose
        // first post-fork message is `/compact`) — a user message opening the batch is not its title.
        let first_user = if has_session(session) || batch.meta.parent.is_some() {
            None
        } else {
            batch.events.iter().find(|e| e.kind == "user").map(|e| first_line(&e.text))
        };
        // Config: readonly/off/excluded sessions are not indexed, but the cursor still
        // advances so the source is not re-read on every sync.
        if self.config.mode_for_batch(agent, session, &batch.meta, first_user) != Mode::Save {
            set_known(&tx, key, sig, batch.cursor, batch.state.as_deref())?;
            tx.commit()?;
            return Ok(());
        }
        append(&tx, session, agent, &batch.meta, &batch.events)?;
        set_known(&tx, key, sig, batch.cursor, batch.state.as_deref())?;
        tx.commit()?;
        *self.added.entry(agent).or_default() += batch.events.len();
        Ok(())
    }

    /// Record the state of a source that is not a session (an index file, a watermark).
    pub fn mark(&mut self, key: &str, sig: i64, cursor: i64) -> rusqlite::Result<()> {
        set_known(self.conn, key, sig, cursor, None)
    }

    /// Apply titles the harness assigned after the session was indexed.
    pub fn retitle(&mut self, titles: &HashMap<String, String>, rank: i64) -> rusqlite::Result<()> {
        let tx = self.conn.transaction()?;
        for (id, title) in titles {
            set_title(&tx, id, title, rank)?;
        }
        tx.commit()
    }
}

fn known_row(conn: &Connection, key: &str) -> rusqlite::Result<Option<Known>> {
    conn.prepare_cached("SELECT sig, cursor, state FROM sources WHERE key = ?1")?
        .query_row([key], |r| Ok(Known { sig: r.get(0)?, cursor: r.get(1)?, state: r.get(2)? }))
        .optional()
}

fn set_known(conn: &Connection, key: &str, sig: i64, cursor: i64, state: Option<&str>) -> rusqlite::Result<()> {
    conn.prepare_cached(
        "INSERT INTO sources (key, sig, cursor, state) VALUES (?1, ?2, ?3, ?4)
         ON CONFLICT (key) DO UPDATE SET sig = excluded.sig, cursor = excluded.cursor, state = excluded.state",
    )?
    .execute((key, sig, cursor, state))?;
    Ok(())
}

pub fn is_file_io_tool(tool: &str) -> bool {
    matches!(
        tool,
        "read_file" | "Read" | "read" | "view_file" | "edit_file" | "Edit" | "write_file" | "Write"
    )
}

/// Calls to this server and the results it returned. Calls arrive under the tool's own
/// name, or wrapped in a code-mode or dispatcher tool (OpenCode `execute`, Codex `exec`,
/// Antigravity `call_mcp_tool`) whose input names it.
pub fn is_recall(e: &Ev) -> bool {
    let tool = e.tool.as_deref().unwrap_or_default();
    match e.kind {
        "tool_call" => {
            TOOLS.iter().any(|n| tool.ends_with(n))
                || (tool.ends_with("call_mcp_tool")
                    && (e.text.contains("\"rawlog\"") || TOOLS.iter().any(|n| e.text.contains(n))))
                || (["exec", "execute"].iter().any(|w| tool.ends_with(w))
                    && TOOLS.iter().any(|n| e.text.contains(n)))
        }
        "tool_result" => {
            if TOOLS.iter().any(|n| tool.ends_with(n)) {
                return true; // catches rawlog errors too, even without MARK
            }
            if is_file_io_tool(tool) {
                return false; // never hide read_file/edit_file just because a file mentions [[rawlog]]
            }
            e.text.starts_with(MARK)
                || (["call_mcp_tool", "exec", "execute", "Bash", "shell", "run_command"]
                    .iter()
                    .any(|w| tool.ends_with(w))
                    && e.text.contains(MARK))
        }
        _ => false,
    }
}

/// Whether an event should be indexed in `events_fts` (all non-recall events except pure
/// deferred-schema plumbing like `ToolSearch`).
pub fn is_fts_eligible(kind: &str, tool: Option<&str>) -> bool {
    kind != "recall" && tool != Some("ToolSearch")
}

pub fn append(tx: &Transaction, session: &str, agent: &str, meta: &Meta, events: &[Ev]) -> rusqlite::Result<()> {
    if events.is_empty() {
        // Avoid creating zero-event ghost sessions; only refresh metadata on existing ones.
        tx.prepare_cached(
            "UPDATE sessions SET project = coalesce(project, ?2),
                                 parent = coalesce(parent, ?3),
                                 model = coalesce(model, ?4)
             WHERE id = ?1",
        )?
        .execute((session, &meta.project, &meta.parent, &meta.model))?;
        if let Some((title, rank)) = &meta.title {
            set_title(tx, session, title, *rank)?;
        }
        return Ok(());
    }
    // Skip creating a brand-new session if the batch only contains system startup notices
    // (e.g. plugin deprecation warnings with no user/assistant/tool activity).
    if events.iter().all(|e| e.kind == "system") {
        let exists = tx
            .prepare_cached("SELECT 1 FROM sessions WHERE id = ?1")?
            .query_row([session], |_| Ok(()))
            .optional()?
            .is_some();
        if !exists {
            return Ok(());
        }
    }
    tx.prepare_cached(
        "INSERT INTO sessions (id, agent, project, parent, model) VALUES (?1, ?2, ?3, ?4, ?5)
         ON CONFLICT (id) DO UPDATE SET project = coalesce(project, excluded.project),
                                        parent = coalesce(parent, excluded.parent),
                                        model = coalesce(model, excluded.model)",
    )?
    .execute((session, agent, &meta.project, &meta.parent, &meta.model))?;
    let mut seq: i64 = tx
        .prepare_cached("SELECT events FROM sessions WHERE id = ?1")?
        .query_row([session], |r| r.get(0))?;
    let mut insert = tx.prepare_cached(
        "INSERT INTO events (session_id, seq, ts, kind, tool, text) VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
    )?;
    let mut index = tx.prepare_cached("INSERT INTO events_fts (rowid, text, tool) VALUES (?1, ?2, ?3)")?;
    for e in events {
        let kind = if is_recall(e) { "recall" } else { e.kind };
        insert.execute((session, seq, &e.ts, kind, &e.tool, &e.text))?;
        if is_fts_eligible(kind, e.tool.as_deref()) {
            index.execute((tx.last_insert_rowid(), &e.text, &e.tool))?;
        }
        seq += 1;
    }
    let first = events.iter().find_map(|e| e.ts.as_deref());
    let last = events.iter().rev().find_map(|e| e.ts.as_deref());
    tx.prepare_cached(
        "UPDATE sessions SET events = ?2, started = coalesce(started, ?3),
                updated = CASE WHEN ?4 > coalesce(updated, '') THEN ?4 ELSE updated END
         WHERE id = ?1",
    )?
    .execute((session, seq, first, last))?;
    let prompt = events
        .iter()
        .find(|e| e.kind == "user")
        .map(|e| first_line(&e.text))
        .filter(|p| {
            !p.is_empty()
                && !(meta.parent.is_some()
                    && (p.starts_with("<command-name>") || p.starts_with("<local-command-")))
        });
    match (&meta.title, prompt) {
        (Some((title, rank)), _) => set_title(tx, session, title, *rank)?,
        (None, Some(prompt)) => set_title(tx, session, prompt, 0)?,
        _ => {
            // Inherit parent session's title for promoted forks and subagents without a user prompt.
            if let Some(parent) = &meta.parent {
                let inherited: Option<String> = tx
                    .prepare_cached("SELECT title FROM sessions WHERE id = ?1 AND title IS NOT NULL")?
                    .query_row([parent], |r| r.get(0))
                    .optional()?;
                if let Some(title) = inherited {
                    set_title(tx, session, &title, 0)?;
                }
            }
        }
    }
    Ok(())
}

/// Higher ranks win; among harness or user titles the newest wins; the first prompt sticks.
fn set_title(conn: &Connection, session: &str, title: &str, rank: i64) -> rusqlite::Result<()> {
    if title.trim().is_empty() || is_boilerplate_title(title) {
        return Ok(());
    }
    conn.prepare_cached(
        "UPDATE sessions SET title = ?2, title_rank = ?3
         WHERE id = ?1 AND (title_rank < ?3 OR (title_rank = ?3 AND ?3 > 0))",
    )?
    .execute((session, title, rank))?;
    Ok(())
}

/// Index whatever the agents logged since the last sync. Returns false when the deadline
/// cut it short; the next sync resumes where this one stopped.
pub fn sync(conn: &mut Connection, deadline: Option<Instant>, log: &mut dyn FnMut(String)) -> rusqlite::Result<bool> {
    let known = conn
        .prepare("SELECT key, sig, cursor, state FROM sources")?
        .query_map([], |r| Ok((r.get(0)?, Known { sig: r.get(1)?, cursor: r.get(2)?, state: r.get(3)? })))?
        .collect::<rusqlite::Result<HashMap<String, Known>>>()?;
    let mut ix = Indexer { conn, known, deadline, log, added: HashMap::new(), complete: true, config: Config::load() };
    type Source = fn(&mut Indexer) -> rusqlite::Result<()>;
    let all: [(&str, Source); 4] = [
        ("claude", sources::claude::sync),
        ("codex", sources::codex::sync),
        ("opencode", sources::opencode::sync),
        ("antigravity", sources::agy::sync),
    ];
    for (agent, source) in all {
        if ix.out_of_time() {
            break;
        }
        let started = Instant::now();
        source(&mut ix)?;
        if let Some(n) = ix.added.get(agent).filter(|n| **n > 0) {
            let msg = format!("{agent}: +{n} events in {:.1}s", started.elapsed().as_secs_f64());
            (ix.log)(msg);
        }
    }
    Ok(ix.complete)
}

/// Remove stale `sources` rows whose Claude transcript file was pruned from disk.
pub fn prune_missing_sources(conn: &mut Connection) -> rusqlite::Result<usize> {
    let keys: Vec<String> = conn
        .prepare("SELECT key FROM sources WHERE key LIKE 'claude:%'")?
        .query_map([], |r| r.get(0))?
        .collect::<rusqlite::Result<_>>()?;
    let missing: Vec<&str> = keys
        .iter()
        .filter(|k| k.strip_prefix("claude:").is_some_and(|p| !std::path::Path::new(p).exists()))
        .map(String::as_str)
        .collect();
    if missing.is_empty() {
        return Ok(0);
    }
    let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let mut del = tx.prepare_cached("DELETE FROM sources WHERE key = ?1")?;
    for key in &missing {
        del.execute([key])?;
    }
    drop(del);
    tx.commit()?;
    Ok(missing.len())
}

pub fn cli_sync() -> Res<()> {
    let started = Instant::now();
    let mut conn = open(Duration::from_secs(60))?;
    sync(&mut conn, None, &mut |m| eprintln!("{m}"))?;
    let pruned = prune_missing_sources(&mut conn)?;
    if pruned > 0 {
        eprintln!("pruned {pruned} stale source cursor{}", if pruned == 1 { "" } else { "s" });
    }
    conn.execute_batch("PRAGMA wal_checkpoint(TRUNCATE)")?;
    let (sessions, events): (i64, i64) = conn.query_row(
        "SELECT count(*), coalesce(sum(events), 0) FROM sessions WHERE events > 0",
        [],
        |r| Ok((r.get(0)?, r.get(1)?)),
    )?;
    let path = db_path();
    let mb = std::fs::metadata(&path).map_or(0, |m| m.len()) / 1_000_000;
    eprintln!(
        "{sessions} sessions, {events} events in {} ({mb} MB), {:.1}s",
        path.display(),
        started.elapsed().as_secs_f64()
    );
    Ok(())
}

/// Rebuild `events_fts` cleanly, excluding `kind = 'recall'` and `ToolSearch` noise.
/// (SQLite's built-in `events_fts('rebuild')` re-indexes every row of `events`, including
/// `recall` rows, which breaks recall isolation.)
pub fn rebuild_fts(conn: &mut Connection) -> rusqlite::Result<usize> {
    let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
    tx.execute("INSERT INTO events_fts(events_fts) VALUES('delete-all')", [])?;
    let indexed = tx.execute(
        "INSERT INTO events_fts(rowid, text, tool)
         SELECT id, text, tool FROM events
         WHERE kind != 'recall' AND coalesce(tool, '') != 'ToolSearch'",
        [],
    )?;
    tx.execute("INSERT INTO events_fts(events_fts) VALUES('optimize')", [])?;
    tx.commit()?;
    Ok(indexed)
}

pub fn cli_rebuild_fts() -> Res<()> {
    let started = Instant::now();
    let mut conn = open(Duration::from_secs(60))?;
    let indexed = rebuild_fts(&mut conn)?;
    conn.execute_batch("PRAGMA wal_checkpoint(TRUNCATE)")?;
    eprintln!(
        "rebuilt events_fts ({indexed} indexed events) in {:.1}s",
        started.elapsed().as_secs_f64()
    );
    Ok(())
}

/// The first meaningful non-blank line, clipped; a session's fallback title.
/// Skips T3 Code's delegated-thread routing header so child threads get their actual task title.
pub fn first_line(s: &str) -> &str {
    let mut lines = s.lines().map(str::trim).filter(|l| !l.is_empty());
    let first = lines.next().unwrap_or("");
    if first.starts_with("[T3 Code:")
        && let Some(next) = lines.next()
    {
        return clip(next, 120);
    }
    clip(first, 120)
}

/// At most `max` bytes of `s`, cut at a character boundary.
pub fn clip(s: &str, max: usize) -> &str {
    &s[..s.floor_char_boundary(max)]
}

pub fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as i64)
}

/// Unix seconds as "YYYY-MM-DD HH:MM:SS" UTC, the form SQLite's date functions use.
pub fn utc_secs(secs: i64) -> String {
    let (days, sod) = (secs.div_euclid(86_400), secs.rem_euclid(86_400));
    // Howard Hinnant's civil_from_days.
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = yoe + era * 400 + i64::from(month <= 2);
    format!(
        "{year:04}-{month:02}-{day:02} {:02}:{:02}:{:02}",
        sod / 3600,
        sod % 3600 / 60,
        sod % 60
    )
}

pub fn utc_ms(ms: i64) -> String {
    utc_secs(ms.div_euclid(1000))
}

/// An ISO-8601 timestamp ("2026-11-20T13:12:54.158Z", or with a ±HH:MM offset) as UTC.
pub fn iso_utc(s: &str) -> Option<String> {
    let b = s.as_bytes();
    if b.len() < 19 || b[4] != b'-' || b[7] != b'-' || !matches!(b[10], b'T' | b' ') {
        return None;
    }
    let num = |from: usize, to: usize| s.get(from..to)?.parse::<i64>().ok();
    let (y, mo, d) = (num(0, 4)?, num(5, 7)?, num(8, 10)?);
    let (h, mi, se) = (num(11, 13)?, num(14, 16)?, num(17, 19)?);
    let mut rest = &s[19..];
    if let Some(frac) = rest.strip_prefix('.') {
        rest = frac.trim_start_matches(|c: char| c.is_ascii_digit());
    }
    let offset = match rest.as_bytes().first() {
        None | Some(b'Z' | b'z') => 0,
        Some(sign @ (b'+' | b'-')) => {
            let hm = rest[1..].replace(':', "");
            let secs = hm.get(0..2)?.parse::<i64>().ok()? * 3600 + hm.get(2..4).unwrap_or("0").parse::<i64>().ok()? * 60;
            if *sign == b'+' { secs } else { -secs }
        }
        _ => return None,
    };
    // Howard Hinnant's days_from_civil.
    let y = if mo <= 2 { y - 1 } else { y };
    let era = y.div_euclid(400);
    let yoe = y - era * 400;
    let doy = (153 * ((mo + 9) % 12) + 2) / 5 + d - 1;
    let days = era * 146_097 + yoe * 365 + yoe / 4 - yoe / 100 + doy - 719_468;
    Some(utc_secs(days * 86_400 + h * 3600 + mi * 60 + se - offset))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn strip_injected_removes_t3_wrappers_and_system_reminders() {
        let raw = "<t3_code_instructions>\n## T3 Code interaction mode: Default\nblah\n</t3_code_instructions>\n\n<user_request>\nfix the surf physics\n</user_request><runtime_info>running in T3</runtime_info>\nUse `t3_feedback` only when the user asks you to send T3 feedback.";
        assert_eq!(strip_injected(raw), "fix the surf physics");

        let with_rem = "hello\n<system-reminder>\nsecret injected prompt\n</system-reminder>\nworld";
        assert_eq!(strip_injected(with_rem), "hello\n\nworld");

        let unclosed = "keep <system-reminder> unclosed user text";
        assert_eq!(strip_injected(unclosed), unclosed);
    }

    #[test]
    fn glob_match_wildcards() {
        assert!(glob_match("/tmp/*", "/tmp/cad-test-123"));
        assert!(!glob_match("/tmp/*", "/home/aner/tmp"));
        assert!(glob_match("*/agents/agy", "/home/aner/.outprinted/documents/agents/agy"));
        assert!(glob_match("Generate a title*", "Generate a title that will help"));
        assert!(glob_match("exact", "exact"));
        assert!(!glob_match("exact", "exact2"));
    }

    #[test]
    fn is_recall_catches_errors_and_spares_read_file() {
        let rawlog_err = Ev {
            ts: None,
            kind: "tool_result",
            tool: Some("mcp__rawlog__sessions_read".into()),
            text: "[error] session is required".into(),
        };
        assert!(is_recall(&rawlog_err));

        let read_src = Ev {
            ts: None,
            kind: "tool_result",
            tool: Some("read_file".into()),
            text: format!("pub const MARK: &str = \"{MARK}\";"),
        };
        assert!(!is_recall(&read_src));

        let mcp_hit = Ev {
            ts: None,
            kind: "tool_result",
            tool: Some("call_mcp_tool".into()),
            text: format!("{MARK} 3 hits"),
        };
        assert!(is_recall(&mcp_hit));
    }

    #[test]
    fn empty_batch_does_not_create_ghost_session_and_rebuild_fts_skips_recall() {
        let mut conn = Connection::open_in_memory().unwrap();
        init_schema(&conn).unwrap();
        let meta = Meta { project: Some("/tmp/x".into()), ..Meta::default() };
        let tx = conn.transaction().unwrap();
        append(&tx, "ghost", "antigravity", &meta, &[]).unwrap();
        tx.commit().unwrap();
        let count: i64 = conn.query_row("SELECT count(*) FROM sessions", [], |r| r.get(0)).unwrap();
        assert_eq!(count, 0);

        let tx = conn.transaction().unwrap();
        let evs = vec![
            Ev { ts: Some("2026-12-30 10:00:00".into()), kind: "user", tool: None, text: "real question alpha".into() },
            Ev { ts: Some("2026-12-30 10:00:01".into()), kind: "tool_call", tool: Some("ToolSearch".into()), text: "select:alpha".into() },
            Ev { ts: Some("2026-12-30 10:00:02".into()), kind: "tool_result", tool: Some("mcp__rawlog__sessions_search".into()), text: format!("{MARK} alpha hit") },
        ];
        append(&tx, "real1", "claude", &Meta::default(), &evs).unwrap();
        tx.commit().unwrap();

        let indexed = rebuild_fts(&mut conn).unwrap();
        assert_eq!(indexed, 1);
        let hits: i64 = conn.query_row("SELECT count(*) FROM events_fts WHERE events_fts MATCH 'alpha'", [], |r| r.get(0)).unwrap();
        assert_eq!(hits, 1);
    }

    #[test]
    fn config_excludes_projects_and_titles() {
        let cfg = Config {
            exclude_projects: vec!["/tmp/*".into()],
            exclude_titles: vec!["Generate a title*".into()],
            ..Config::default()
        };
        let meta_tmp = Meta { project: Some("/tmp/e2e".into()), ..Meta::default() };
        assert_eq!(cfg.mode_for_batch("claude", "s1", &meta_tmp, Some("hi")), Mode::Off);
        let meta_ok = Meta { project: Some("/home/aner/app".into()), ..Meta::default() };
        assert_eq!(cfg.mode_for_batch("claude", "s2", &meta_ok, Some("Generate a title for this")), Mode::Off);
        assert_eq!(cfg.mode_for_batch("claude", "s3", &meta_ok, Some("fix the bug")), Mode::Save);
    }

    #[test]
    fn exclude_titles_only_match_the_start_of_a_session() {
        let mut conn = Connection::open_in_memory().unwrap();
        init_schema(&conn).unwrap();
        let mut log = |_: String| {};
        let mut ix = Indexer {
            conn: &mut conn,
            known: HashMap::new(),
            deadline: None,
            log: &mut log,
            added: HashMap::new(),
            complete: true,
            config: Config { exclude_titles: vec!["<command-name>/compact*".into()], ..Config::default() },
        };
        let mut sync = |session: &str, cursor: i64, events: &[(&'static str, &str)]| {
            let events = events
                .iter()
                .map(|&(kind, text)| Ev { ts: None, kind, tool: None, text: text.into() })
                .collect();
            ix.ingest(session, 0, session, "claude", |_, _| Ok(Batch { cursor, events, ..Batch::default() })).unwrap();
        };
        let compact = "<command-name>/compact</command-name>";

        // A real chat keeps everything logged after a mid-session `/compact`.
        sync("real", 1, &[("user", "fix the bug"), ("assistant", "done")]);
        sync("real", 2, &[("user", compact), ("user", "add a feature"), ("assistant", "added")]);
        // A chat that starts with it is skipped, even if its first batch held no messages.
        sync("throwaway", 1, &[("user", compact)]);
        sync("late-throwaway", 1, &[]);
        sync("late-throwaway", 2, &[("user", compact)]);

        // A promoted compaction fork (`meta.parent = Some(...)`) starts its first post-fork
        // batch with `/compact` followed by real turns: it must keep all events and inherit
        // its parent's title instead of being dropped or titled `<command-name>/compact</command-name>`.
        let fork_events = vec![
            Ev { ts: None, kind: "user", tool: None, text: compact.into() },
            Ev { ts: None, kind: "user", tool: None, text: "continue after compaction".into() },
            Ev { ts: None, kind: "assistant", tool: None, text: "continuing".into() },
        ];
        ix.ingest("promoted-fork", 0, "promoted-fork", "claude", |_, _| {
            Ok(Batch {
                cursor: 1,
                events: fork_events,
                meta: Meta { parent: Some("real".into()), ..Meta::default() },
                state: None,
            })
        })
        .unwrap();

        let count = |id: &str| -> i64 {
            conn.query_row("SELECT count(*) FROM events WHERE session_id = ?1", [id], |r| r.get(0)).unwrap()
        };
        assert_eq!(count("real"), 5);
        assert_eq!(count("throwaway"), 0);
        assert_eq!(count("late-throwaway"), 0);
        assert_eq!(count("promoted-fork"), 3);
        let fork_title: String = conn
            .query_row("SELECT title FROM sessions WHERE id = 'promoted-fork'", [], |r| r.get(0))
            .unwrap();
        assert_eq!(fork_title, "fix the bug");
    }

    #[test]
    fn first_line_skips_t3_delegated_header_and_system_only_sessions_skipped() {
        let delegated = "[T3 Code: the agent in T3 thread \"abc\" sent this message, not the user.]\n\nAct as the review sub-agent for PR #42.";
        assert_eq!(first_line(delegated), "Act as the review sub-agent for PR #42.");
        assert!(is_boilerplate_title("T3 Code Instructions Analysis"));
        assert!(is_boilerplate_title("[T3 Code: the agent in T3 thread \"abc\" sent this]"));

        let mut conn = Connection::open_in_memory().unwrap();
        init_schema(&conn).unwrap();
        let tx = conn.transaction().unwrap();
        append(
            &tx,
            "sys-only",
            "claude",
            &Meta::default(),
            &[Ev { ts: None, kind: "system", tool: None, text: "cc-plugin-agents-md notice".into() }],
        )
        .unwrap();
        tx.commit().unwrap();
        let cnt: i64 = conn.query_row("SELECT count(*) FROM sessions", [], |r| r.get(0)).unwrap();
        assert_eq!(cnt, 0);
    }
}
