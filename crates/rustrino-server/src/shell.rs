//! Interactive SQL shell and single-query runner.
//!
//! Invoked when `rustrino` is run with a TTY (interactive) or `-c SQL`
//! (single query). Uses the same DataFusion `SessionContext` as the server.
//!
//! Metacommands:
//!   \connectors   — list loaded catalogs + table counts
//!   \d            — list all tables (information_schema)
//!   \q / \quit    — exit
//!   \help         — show this list

use std::sync::Arc;
use std::time::Instant;

use anyhow::Result;

use crate::sql_normalize::normalize_grafana_sql;
use datafusion::prelude::SessionContext;
use rustyline::error::ReadlineError;
use rustyline::DefaultEditor;

/// History file path: $HOME/.rustrino_history (silent fail if unavailable).
fn history_path() -> Option<std::path::PathBuf> {
    std::env::var("HOME")
        .ok()
        .map(|h| std::path::PathBuf::from(h).join(".rustrino_history"))
}

/// Run an interactive REPL until EOF or `\q`.
pub async fn run_interactive(ctx: Arc<SessionContext>) -> Result<()> {
    println!(
        "rustrino {} · DataFusion SQL · \\help for commands, \\q to quit",
        env!("CARGO_PKG_VERSION")
    );

    let mut rl = DefaultEditor::new()?;
    if let Some(p) = history_path() {
        let _ = rl.load_history(&p);
    }

    let mut buf = String::new();

    loop {
        let prompt = if buf.is_empty() {
            "rustrino> "
        } else {
            "      ... "
        };

        match rl.readline(prompt) {
            Ok(line) => {
                let trimmed = line.trim();
                if trimmed.is_empty() {
                    continue;
                }
                // Metacommands
                if trimmed.starts_with('\\') {
                    let _ = rl.add_history_entry(trimmed);
                    buf.clear();
                    handle_meta(trimmed, &ctx).await;
                    continue;
                }
                buf.push_str(trimmed);
                buf.push(' ');
                // Execute on semicolon
                if trimmed.ends_with(';') {
                    let sql = buf.trim().trim_end_matches(';').trim().to_string();
                    buf.clear();
                    if !sql.is_empty() {
                        let _ = rl.add_history_entry(&sql);
                        execute_and_print(&ctx, &sql).await;
                    }
                }
            }
            Err(ReadlineError::Interrupted) => {
                buf.clear();
                println!("^C  (Ctrl-D to exit)");
            }
            Err(ReadlineError::Eof) => break,
            Err(e) => {
                eprintln!("readline error: {e}");
                break;
            }
        }
    }

    if let Some(p) = history_path() {
        let _ = rl.save_history(&p);
    }
    Ok(())
}

/// Execute a single SQL string, print results, then exit.
pub async fn run_single_query(ctx: Arc<SessionContext>, sql: &str) -> Result<()> {
    // Strip trailing semicolon like psql does
    let sql = sql.trim().trim_end_matches(';').trim();
    execute_and_print(&ctx, sql).await;
    Ok(())
}

async fn execute_and_print(ctx: &SessionContext, sql: &str) {
    // D-16: rewrite empty Grafana multi-value `IN (-)` artifacts before parse.
    let normalized = normalize_grafana_sql(sql);
    let sql = normalized.as_ref();
    let plan_start = Instant::now();
    match ctx.sql(sql).await {
        Err(e) => eprintln!("Error: {e}"),
        Ok(df) => {
            let plan_ms = plan_start.elapsed().as_millis();
            let exec_start = Instant::now();
            match df.collect().await {
                Err(e) => eprintln!("Error: {e}"),
                Ok(batches) => {
                    let exec_ms = exec_start.elapsed().as_millis();
                    let rows: usize = batches.iter().map(|b| b.num_rows()).sum();
                    if let Err(e) = datafusion::arrow::util::pretty::print_batches(&batches) {
                        eprintln!("display error: {e}");
                    }
                    println!(
                        "({} row{} · plan: {}ms · exec: {}ms)",
                        rows,
                        if rows == 1 { "" } else { "s" },
                        plan_ms,
                        exec_ms,
                    );
                }
            }
        }
    }
}

async fn handle_meta(cmd: &str, ctx: &SessionContext) {
    match cmd.trim() {
        "\\q" | "\\quit" => std::process::exit(0),
        "\\help" => {
            println!("  \\connectors   list loaded catalogs and tables");
            println!("  \\d            list all tables (information_schema)");
            println!("  \\q / \\quit    exit");
            println!("  \\help         this message");
            println!();
            println!("  SQL queries end with ';'.  Ctrl-C clears the buffer.  Ctrl-D exits.");
        }
        "\\connectors" | "\\c" => {
            let catalogs = ctx.catalog_names();
            let mut total = 0usize;
            for cat in &catalogs {
                if let Some(c) = ctx.catalog(cat) {
                    let mut tables = 0usize;
                    for schema in c.schema_names() {
                        if let Some(s) = c.schema(&schema) {
                            tables += s.table_names().len();
                        }
                    }
                    println!("  {cat}  ({tables} tables)");
                    total += tables;
                }
            }
            println!(
                "  — {} catalog{}, {} table{} total",
                catalogs.len(),
                if catalogs.len() == 1 { "" } else { "s" },
                total,
                if total == 1 { "" } else { "s" }
            );
        }
        "\\d" => {
            execute_and_print(
                ctx,
                "SELECT table_catalog, table_schema, table_name \
                 FROM information_schema.tables \
                 WHERE table_schema NOT IN ('information_schema') \
                 ORDER BY 1, 2, 3",
            )
            .await;
        }
        other => eprintln!("Unknown command: {other}  (try \\help)"),
    }
}
