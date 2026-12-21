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
    conn.execute_batch(SCHEMA)?;
    // Migrate databases created before the model column existed.
    let has_model: i64 = conn
        .prepare("SELECT count(*) FROM pragma_table_info('sessions') WHERE name = 'model'")?
        .query_row([], |r| r.get(0))?;
    if has_model == 0 {
        conn.execute_batch("ALTER TABLE sessions ADD COLUMN model TEXT")?;
    }
    Ok(conn)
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
        let Some(title) = title.map(str::trim).filter(|t| !t.is_empty()) else {
            return;
        };
        if self.title.as_ref().is_none_or(|(_, r)| rank >= *r) {
            self.title = Some((clip(title, 200).to_owned(), rank));
        }
    }
}

/// How a session is treated: indexed, queryable-but-not-indexed, or not indexed at all.
#[derive(Clone, Copy, PartialEq, Eq, Default)]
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
/// `exclude_sessions` names individual session ids to never index.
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

    /// The mode for one session: model rule, then substring rule, then agent rule, then default.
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
    /// `sig` identifies the source's current contents (0 when unknown). Errors reading the
    /// source are logged and skipped; database errors abort the sync.
    pub fn ingest(
        &mut self,
        key: &str,
        sig: i64,
        session: &str,
        agent: &'static str,
        parse: impl FnOnce(i64, Option<String>) -> Res<Batch>,
    ) -> rusqlite::Result<()> {
        let tx = self.conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        // Re-read inside the lock: another rawlog process may have just indexed it.
        let prev = known_row(&tx, key)?;
        if sig != 0 && prev.as_ref().is_some_and(|k| k.fresh(sig)) {
            return Ok(());
        }
        let (cursor, state) = prev.map_or((0, None), |k| (k.cursor, k.state));
        let batch = match parse(cursor, state) {
            Ok(batch) => batch,
            Err(e) => {
                (self.log)(format!("{key}: {e}"));
                return Ok(());
            }
        };
        // Config: readonly/off sessions and excluded ids are not indexed, but the cursor
        // still advances so the source is not re-read on every sync.
        if self.config.mode_for(agent, batch.meta.model.as_deref(), session) != Mode::Save {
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

/// Calls to this server and the results it returned. Calls arrive under the tool's own
/// name, or wrapped in a code-mode or dispatcher tool (OpenCode `execute`, Codex `exec`,
/// Antigravity `call_mcp_tool`) whose input names it.
fn is_recall(e: &Ev) -> bool {
    match e.kind {
        "tool_call" => {
            let tool = e.tool.as_deref().unwrap_or_default();
            TOOLS.iter().any(|n| tool.ends_with(n))
                || (["exec", "execute", "call_mcp_tool"].iter().any(|w| tool.ends_with(w))
                    && TOOLS.iter().any(|n| e.text.contains(n)))
        }
        "tool_result" => e.text.contains(MARK),
        _ => false,
    }
}

fn append(tx: &Transaction, session: &str, agent: &str, meta: &Meta, events: &[Ev]) -> rusqlite::Result<()> {
    tx.prepare_cached(
        "INSERT INTO sessions (id, agent, project, parent, model) VALUES (?1, ?2, ?3, ?4, ?5)
         ON CONFLICT (id) DO UPDATE SET project = coalesce(project, excluded.project),
                                        parent = coalesce(parent, excluded.parent),
                                        model = coalesce(model, excluded.model)",
    )?
    .execute((session, agent, &meta.project, &meta.parent, &meta.model))?;
    if !events.is_empty() {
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
            if kind != "recall" {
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
    }
    let prompt = events.iter().find(|e| e.kind == "user").map(|e| first_line(&e.text));
    match (&meta.title, prompt) {
        (Some((title, rank)), _) => set_title(tx, session, title, *rank),
        (None, Some(prompt)) => set_title(tx, session, prompt, 0),
        (None, None) => Ok(()),
    }
}

/// Higher ranks win; among harness or user titles the newest wins; the first prompt sticks.
fn set_title(conn: &Connection, session: &str, title: &str, rank: i64) -> rusqlite::Result<()> {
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

pub fn cli_sync() -> Res<()> {
    let started = Instant::now();
    let mut conn = open(Duration::from_secs(60))?;
    sync(&mut conn, None, &mut |m| eprintln!("{m}"))?;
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

/// The first non-blank line, clipped; a session's fallback title.
pub fn first_line(s: &str) -> &str {
    clip(s.lines().map(str::trim).find(|l| !l.is_empty()).unwrap_or(""), 120)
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
