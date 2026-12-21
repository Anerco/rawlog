//! rawlog: an MCP server that lets coding agents search their own session logs.
//!
//! It implements "The bitter lesson for agent memory" (hatchery.build, December 2026):
//! no extraction or consolidation step, just an immutable event log of every session
//! from Claude Code, Codex, OpenCode and Antigravity, which the agent searches itself
//! with SQLite FTS5 and read-only SQL, deferring compression until query time.

mod mcp;
mod pb;
mod sources;
mod store;
mod tools;

use std::process::ExitCode;

const USAGE: &str = "\
rawlog: your coding agents' own session logs as one searchable event log (MCP server)

Usage:
  rawlog                     serve MCP over stdio (agents launch this)
  rawlog sync                index everything new now and print a summary
  rawlog call <tool> [json]  run one tool from the shell, e.g.
                             rawlog call sessions_search '{\"query\": \"deploy\"}'

Reads Claude Code (~/.claude), Codex (~/.codex), OpenCode (~/.local/share/opencode)
and Antigravity (~/.gemini/antigravity-cli, T3 Code providers) logs.
Config (~/.config/rawlog/config.json, or $RAWLOG_CONFIG) decides which sessions are
indexed: 'default', per-'agents' and per-'models' ('agent:model') rules with modes
save/readonly/off, 'model_contains' substring rules, plus 'exclude_sessions' for
individual ids.
Environment: RAWLOG_DB (index file), RAWLOG_CLAUDE_DIRS (extra Claude config dirs),
RAWLOG_AGY_DIRS (extra Antigravity data dirs), CLAUDE_CONFIG_DIR, CODEX_HOME, XDG_DATA_HOME.
";

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let args: Vec<&str> = args.iter().map(String::as_str).collect();
    let result = match args.as_slice() {
        [] | ["serve"] => mcp::serve(),
        ["sync"] => store::cli_sync(),
        ["call", tool] => tools::cli_call(tool, "{}"),
        ["call", tool, json] => tools::cli_call(tool, json),
        ["-V" | "--version"] => {
            println!("rawlog {}", env!("CARGO_PKG_VERSION"));
            Ok(())
        }
        ["-h" | "--help" | "help"] => {
            print!("{USAGE}");
            Ok(())
        }
        _ => {
            eprint!("{USAGE}");
            return ExitCode::from(2);
        }
    };
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("rawlog: {e}");
            ExitCode::FAILURE
        }
    }
}
