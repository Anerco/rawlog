//! MCP over stdio: newline-delimited JSON-RPC 2.0, tools only.

use crate::store::{self, Res};
use crate::tools;
use rusqlite::Connection;
use serde_json::{Value, json};
use std::io::{BufRead, Write};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::{Arc, Mutex, TryLockError};
use std::time::{Duration, Instant};

const PROTOCOLS: [&str; 4] = ["2025-11-25", "2025-06-18", "2025-03-26", "2024-11-05"];
/// Freshness: before a tool call, index what the agents logged since the last call...
const SYNC_EVERY: Duration = Duration::from_secs(2);
/// ...spending at most this long on it.
const SYNC_BUDGET: Duration = Duration::from_secs(3);

struct Server {
    writer: Arc<Mutex<Connection>>,
    reader: Connection,
    last_sync: Option<Instant>,
}

pub fn serve() -> Res<()> {
    let writer = Arc::new(Mutex::new(store::open(Duration::from_secs(2))?));
    let reader = store::open_reader()?;
    // Catch up in the background so the client's handshake is answered at once.
    let background = Arc::clone(&writer);
    std::thread::spawn(move || {
        let mut conn = background.lock().unwrap_or_else(|p| p.into_inner());
        if let Err(e) = store::sync(&mut conn, None, &mut |m| eprintln!("rawlog: {m}")) {
            eprintln!("rawlog: sync: {e}");
        }
    });
    let mut server = Server { writer, reader, last_sync: None };
    let mut out = std::io::stdout().lock();
    for line in std::io::stdin().lock().lines() {
        let line = line?;
        if line.trim().is_empty() {
            continue;
        }
        let reply = match serde_json::from_str::<Value>(&line) {
            Ok(msg) => server.handle(&msg),
            Err(e) => Some(json!({"jsonrpc": "2.0", "id": null, "error": {"code": -32700, "message": e.to_string()}})),
        };
        if let Some(reply) = reply {
            serde_json::to_writer(&mut out, &reply)?;
            out.write_all(b"\n")?;
            out.flush()?;
        }
    }
    Ok(())
}

impl Server {
    fn handle(&mut self, msg: &Value) -> Option<Value> {
        // Notifications and replies to us need no answer.
        let id = msg.get("id")?.clone();
        let method = msg["method"].as_str()?;
        let params = &msg["params"];
        let result = match method {
            "initialize" => {
                let asked = params["protocolVersion"].as_str().unwrap_or_default();
                let version = PROTOCOLS.into_iter().find(|v| *v == asked).unwrap_or(PROTOCOLS[0]);
                json!({
                    "protocolVersion": version,
                    "capabilities": {"tools": {}},
                    "serverInfo": {"name": "rawlog", "version": env!("CARGO_PKG_VERSION")},
                    "instructions": tools::instructions(&self.reader),
                })
            }
            "ping" => json!({}),
            "tools/list" => json!({"tools": tools::list(&self.reader)}),
            "tools/call" => self.call(params),
            "resources/list" => json!({"resources": []}),
            "resources/templates/list" => json!({"resourceTemplates": []}),
            "prompts/list" => json!({"prompts": []}),
            _ => {
                let error = json!({"code": -32601, "message": format!("method not found: {method}")});
                return Some(json!({"jsonrpc": "2.0", "id": id, "error": error}));
            }
        };
        Some(json!({"jsonrpc": "2.0", "id": id, "result": result}))
    }

    fn call(&mut self, params: &Value) -> Value {
        let name = params["name"].as_str().unwrap_or_default();
        let args = params.get("arguments").filter(|a| a.is_object()).cloned().unwrap_or_else(|| json!({}));
        let note = self.refresh();
        let reader = &mut self.reader;
        let result = catch_unwind(AssertUnwindSafe(|| tools::call(reader, name, &args)))
            .unwrap_or_else(|_| Err(format!("{name} failed unexpectedly")));
        let (mut text, is_error) = match result {
            Ok(text) => (text, false),
            Err(text) => (text, true),
        };
        if let Some(note) = note {
            text.push_str(note);
        }
        json!({"content": [{"type": "text", "text": text}], "isError": is_error})
    }

    /// Index what the agents logged since the last call (this one included), so a search
    /// sees the conversation it is part of. Returns a note when coverage is incomplete.
    fn refresh(&mut self) -> Option<&'static str> {
        let mut conn = match self.writer.try_lock() {
            Ok(conn) => conn,
            Err(TryLockError::Poisoned(p)) => p.into_inner(),
            Err(TryLockError::WouldBlock) => {
                return Some("\n(rawlog is still indexing your logs in the background; results may be incomplete until it finishes)");
            }
        };
        if self.last_sync.is_some_and(|t| t.elapsed() < SYNC_EVERY) {
            return None;
        }
        let synced = store::sync(&mut conn, Some(Instant::now() + SYNC_BUDGET), &mut |m| eprintln!("rawlog: {m}"));
        self.last_sync = Some(Instant::now());
        match synced {
            Ok(true) => None,
            Ok(false) => Some("\n(rawlog has not indexed every new log entry yet; repeat the call for full coverage)"),
            Err(e) => {
                eprintln!("rawlog: sync: {e}");
                Some("\n(rawlog could not index the newest log entries; results may miss the last few minutes)")
            }
        }
    }
}
