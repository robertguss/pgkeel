use crate::error::PgkeelError;
use crate::migrate::{MigrationReport, VerifyReport};
use crate::schema::MigrationPlan;
use clap::ValueEnum;
use owo_colors::OwoColorize;
use std::io::IsTerminal;

#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum OutputFormat {
    Auto,
    Human,
    Agent,
    Json,
}

impl OutputFormat {
    pub fn resolve(self) -> ResolvedFormat {
        match self {
            Self::Auto => {
                if std::io::stdout().is_terminal() {
                    ResolvedFormat::Human
                } else {
                    ResolvedFormat::Agent
                }
            }
            Self::Human => ResolvedFormat::Human,
            Self::Agent => ResolvedFormat::Agent,
            Self::Json => ResolvedFormat::Json,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ResolvedFormat {
    Human,
    Agent,
    Json,
}

pub fn print_error(err: &PgkeelError, fmt: ResolvedFormat) {
    match fmt {
        ResolvedFormat::Json => {
            println!(
                "{}",
                serde_json::to_string_pretty(&err.to_envelope())
                    .unwrap_or_else(|_| "{}".to_string())
            );
        }
        ResolvedFormat::Agent => {
            let env = err.to_envelope();
            println!("status: ERROR");
            println!("code: {}", env.code);
            println!("message: {}", env.message);
            println!("fix_hint: {}", env.fix_hint);
            println!("retryable: {}", env.retryable);
        }
        ResolvedFormat::Human => {
            eprintln!("{} [{}] {}", "error:".red().bold(), err.code(), err);
            eprintln!("{} {}", "hint:".cyan().bold(), err.fix_hint());
        }
    }
}

pub fn print_plan(p: &MigrationPlan, fmt: ResolvedFormat) {
    match fmt {
        ResolvedFormat::Json => {
            println!(
                "{}",
                serde_json::to_string_pretty(p).unwrap_or_else(|_| "{}".to_string())
            );
        }
        ResolvedFormat::Agent => {
            println!(
                "status: PLAN | source: {:?} ({}) -> schema: {} | tables: {} | rows: {} | indexes: {} | fks: {} | sequences: {}",
                p.source_kind,
                p.source_label,
                p.target_schema,
                p.table_count,
                p.total_source_rows,
                p.index_count,
                p.fk_count,
                p.identity_sequence_count
            );
            println!("tables:");
            for t in &p.tables {
                let cols: Vec<String> = t
                    .columns
                    .iter()
                    .take(8)
                    .map(|c| format!("{}:{}->{}", c.name, c.source_type, c.pg_type))
                    .collect();
                let more = if t.columns.len() > 8 {
                    format!(", +{}", t.columns.len() - 8)
                } else {
                    String::new()
                };
                println!(
                    "  - {} -> {}.{} ({} rows) pk=[{}] cols=[{}{more}]",
                    t.source_name,
                    p.target_schema,
                    t.pg_name,
                    t.row_count,
                    t.primary_key.join(","),
                    cols.join(", ")
                );
            }
            if !p.warnings.is_empty() {
                println!("warnings ({}):", p.warnings.len());
                for w in &p.warnings {
                    let col = w
                        .column
                        .as_deref()
                        .map(|c| format!(".{c}"))
                        .unwrap_or_default();
                    println!("  - {}{col}: {}", w.table, w.message);
                }
            }
        }
        ResolvedFormat::Human => {
            println!(
                "{} {:?} ({})  ──▶  Postgres schema `{}`",
                "⚓ pgkeel plan".cyan().bold(),
                p.source_kind,
                p.source_label.bold(),
                p.target_schema.green().bold()
            );
            println!(
                "   Tables: {}  |  Rows: {}  |  Indexes: {}  |  FKs: {}  |  Identity Sequences: {}",
                p.table_count.to_string().bold(),
                p.total_source_rows,
                p.index_count,
                p.fk_count,
                p.identity_sequence_count
            );
            println!("\n{}", "Tables & Type Mapping:".bold());
            for t in &p.tables {
                println!(
                    "  {} → {}.{} ({} rows, {} cols, PK: [{}])",
                    t.source_name,
                    p.target_schema,
                    t.pg_name.bold(),
                    t.row_count,
                    t.columns.len(),
                    t.primary_key.join(", ")
                );
            }
            if !p.warnings.is_empty() {
                println!("\n{}", "Migration Warnings:".yellow().bold());
                for w in &p.warnings {
                    println!("  ⚠ {}: {}", w.table, w.message);
                }
            }
        }
    }
}

pub fn print_migration(r: &MigrationReport, fmt: ResolvedFormat) {
    match fmt {
        ResolvedFormat::Json => {
            println!(
                "{}",
                serde_json::to_string_pretty(r).unwrap_or_else(|_| "{}".to_string())
            );
        }
        ResolvedFormat::Agent => {
            println!(
                "status: {} | tables: {} | rows_copied: {} | indexes: {} | fks: {} | sequences_reset: {} | elapsed_ms: {}",
                if r.ok { "PASS" } else { "FAIL" },
                r.tables_migrated,
                r.total_rows_copied,
                r.indexes_created,
                r.fks_created,
                r.sequences_reset,
                r.elapsed_ms
            );
            for t in &r.tables {
                let v = match t.verified {
                    Some(true) => "verified=ok",
                    Some(false) => "verified=MISMATCH",
                    None => "verified=skipped",
                };
                println!(
                    "  - {}: copied={} target={} {} ({}ms, {} rows/s)",
                    t.table,
                    t.copied_rows,
                    t.target_rows
                        .map(|n| n.to_string())
                        .unwrap_or_else(|| "n/a".to_string()),
                    v,
                    t.elapsed_ms,
                    t.rows_per_sec
                );
            }
            for f in &r.verification_failures {
                println!("verification_failure: {f}");
            }
        }
        ResolvedFormat::Human => {
            let badge = if r.ok {
                "PASS".green().bold().to_string()
            } else {
                "FAIL".red().bold().to_string()
            };
            println!(
                "{} [{}]  {} → schema `{}` in {}ms",
                "⚓ pgkeel migrate".cyan().bold(),
                badge,
                r.source_label.bold(),
                r.target_schema.green(),
                r.elapsed_ms
            );
            println!(
                "   Tables: {}  |  Rows Copied: {}  |  Indexes: {}  |  FKs: {}  |  Sequences Reset: {}",
                r.tables_migrated,
                r.total_rows_copied.to_string().bold(),
                r.indexes_created,
                r.fks_created,
                r.sequences_reset
            );
            for t in &r.tables {
                let status = match t.verified {
                    Some(true) => "✓".green().to_string(),
                    Some(false) => "✖".red().to_string(),
                    None => "•".dimmed().to_string(),
                };
                println!(
                    "  {status} {:<26} {:>9} rows  ({:>5}ms · {:>7} rows/s)",
                    t.table.bold(),
                    t.copied_rows,
                    t.elapsed_ms,
                    t.rows_per_sec
                );
            }
            for f in &r.verification_failures {
                println!("  {} {f}", "VERIFY FAIL:".red().bold());
            }
        }
    }
}

pub fn print_verify(r: &VerifyReport, fmt: ResolvedFormat) {
    match fmt {
        ResolvedFormat::Json => {
            println!(
                "{}",
                serde_json::to_string_pretty(r).unwrap_or_else(|_| "{}".to_string())
            );
        }
        ResolvedFormat::Agent => {
            println!(
                "status: {} | checked: {} | matched: {} | mismatched: {}",
                if r.ok { "PASS" } else { "FAIL" },
                r.tables_checked,
                r.tables_matched,
                r.tables_mismatched
            );
            for t in &r.tables {
                let note = t
                    .note
                    .as_deref()
                    .map(|n| format!(" ({n})"))
                    .unwrap_or_default();
                println!(
                    "  - {}: source={} target={} matched={}{note}",
                    t.table,
                    t.source_rows,
                    t.target_rows
                        .map(|n| n.to_string())
                        .unwrap_or_else(|| "MISSING".to_string()),
                    t.matched
                );
            }
        }
        ResolvedFormat::Human => {
            let badge = if r.ok {
                "PASS".green().bold().to_string()
            } else {
                "FAIL".red().bold().to_string()
            };
            println!(
                "{} [{}]  {} ↔ schema `{}` ({}/{} matched)",
                "⚓ pgkeel verify".cyan().bold(),
                badge,
                r.source_label.bold(),
                r.target_schema.green(),
                r.tables_matched,
                r.tables_checked
            );
            for t in &r.tables {
                let icon = if t.matched {
                    "✓".green().to_string()
                } else {
                    "✖".red().to_string()
                };
                println!(
                    "  {icon} {:<26} source={:<8} target={:<8} {}",
                    t.table,
                    t.source_rows,
                    t.target_rows
                        .map(|n| n.to_string())
                        .unwrap_or_else(|| "MISSING".to_string()),
                    t.note.as_deref().unwrap_or("")
                );
            }
        }
    }
}
