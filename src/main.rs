mod error;
mod migrate;
mod output;
mod readers;
mod schema;
mod skill;

use crate::error::{PgkeelError, Result};
use crate::migrate::{MigrateOptions, OnExists, run_migration, verify_migration};
use crate::output::{
    OutputFormat, ResolvedFormat, print_error, print_migration, print_plan, print_verify,
};
use crate::readers::{ReadOptions, introspect_source};
use crate::schema::{build_migration_plan, render_plan_sql};
use clap::{Parser, Subcommand};
use std::path::PathBuf;
use std::process::ExitCode;

#[derive(Debug, Parser)]
#[command(
    name = "pgkeel",
    version,
    about = "Blazing-fast, zero-Lisp Rust pgloader replacement: migrate SQLite, MySQL/MariaDB, CSV, JSONL, and Parquet into PostgreSQL."
)]
struct Cli {
    /// Output format: auto (human on TTY, agent when piped), human, agent, or json.
    #[arg(long, global = true, value_enum, default_value_t = OutputFormat::Auto)]
    format: OutputFormat,

    #[command(subcommand)]
    command: Commands,
}

#[derive(Debug, Subcommand)]
enum Commands {
    /// Inspect source schema, preview PostgreSQL type mappings & DDL without touching Postgres.
    Plan {
        /// Source: `sqlite:///path.db`, `mysql://user:pass@host:3306/db`, a .csv/.jsonl/.parquet file, or a folder.
        source: String,
        /// Target PostgreSQL schema name (default `public`).
        #[arg(long, default_value = "public")]
        target_schema: String,
        /// Comma-separated table names to include.
        #[arg(long)]
        include: Option<String>,
        /// Comma-separated table names to exclude.
        #[arg(long)]
        exclude: Option<String>,
        /// Preserve original uppercase/mixed-case identifiers instead of lowercasing.
        #[arg(long)]
        preserve_case: bool,
        /// Omit secondary index DDL from the plan.
        #[arg(long)]
        no_indexes: bool,
        /// Omit foreign key DDL from the plan.
        #[arg(long)]
        no_fks: bool,
        /// Write the full generated PostgreSQL DDL script to this path (or `-` for stdout).
        #[arg(long)]
        emit_sql: Option<String>,
    },

    /// Migrate a database or data files into PostgreSQL (DDL -> parallel COPY -> indexes -> FKs -> sequence reset -> verify).
    Migrate {
        /// Source: `sqlite:///path.db`, `mysql://user:pass@host:3306/db`, a .csv/.jsonl/.parquet file, or a folder.
        source: String,
        /// Target PostgreSQL URL (`postgres://user:pass@host:5432/db`).
        #[arg(env = "DATABASE_URL")]
        target: String,
        /// Target PostgreSQL schema name (default `public`).
        #[arg(long, default_value = "public")]
        target_schema: String,
        /// Policy when a target table already exists: fail (safe default), truncate, or drop.
        #[arg(long, value_enum, default_value_t = OnExists::Fail)]
        on_exists: OnExists,
        /// Parallel worker threads for multi-table streaming COPY (default 4).
        #[arg(long, default_value_t = 4)]
        workers: usize,
        /// Comma-separated table names to include.
        #[arg(long)]
        include: Option<String>,
        /// Comma-separated table names to exclude.
        #[arg(long)]
        exclude: Option<String>,
        /// Preserve original identifier casing instead of lowercasing.
        #[arg(long)]
        preserve_case: bool,
        /// Skip creating post-load secondary indexes.
        #[arg(long)]
        no_indexes: bool,
        /// Skip creating post-load foreign key constraints.
        #[arg(long)]
        no_fks: bool,
        /// Skip automatic post-load row-count verification.
        #[arg(long)]
        no_verify: bool,
        /// Preview the full migration plan without connecting or writing to PostgreSQL.
        #[arg(long)]
        dry_run: bool,
    },

    /// Verify that migrated PostgreSQL tables match source row counts.
    Verify {
        /// Source database or data file/directory.
        source: String,
        /// Target PostgreSQL URL.
        #[arg(env = "DATABASE_URL")]
        target: String,
        /// Target PostgreSQL schema name (default `public`).
        #[arg(long, default_value = "public")]
        target_schema: String,
        /// Comma-separated table names to include.
        #[arg(long)]
        include: Option<String>,
        /// Comma-separated table names to exclude.
        #[arg(long)]
        exclude: Option<String>,
        /// Preserve original identifier casing.
        #[arg(long)]
        preserve_case: bool,
    },

    /// Print or install the bundled SKILL.md manual for AI coding & data agents.
    Skill {
        /// Install SKILL.md into `<dir>/pgkeel/SKILL.md`.
        #[arg(long)]
        install: Option<PathBuf>,
    },
}

fn main() -> ExitCode {
    let cli = Cli::parse();
    let fmt = cli.format.resolve();

    match run(cli.command, fmt) {
        Ok(code) => code,
        Err(err) => {
            let code = err.exit_code();
            print_error(&err, fmt);
            ExitCode::from(code)
        }
    }
}

fn split_csv(opt: Option<String>) -> Vec<String> {
    opt.unwrap_or_default()
        .split(',')
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .collect()
}

fn run(cmd: Commands, fmt: ResolvedFormat) -> Result<ExitCode> {
    match cmd {
        Commands::Plan {
            source,
            target_schema,
            include,
            exclude,
            preserve_case,
            no_indexes,
            no_fks,
            emit_sql,
        } => {
            let ropts = ReadOptions {
                include_tables: split_csv(include),
                exclude_tables: split_csv(exclude),
                preserve_case,
            };
            let schema = introspect_source(&source, &ropts)?;
            let plan = build_migration_plan(&schema, &target_schema, !no_indexes, !no_fks);

            if let Some(sql_target) = emit_sql {
                let sql = render_plan_sql(&plan);
                if sql_target == "-" {
                    print!("{sql}");
                    return Ok(ExitCode::SUCCESS);
                }
                std::fs::write(&sql_target, sql).map_err(|e| PgkeelError::io(e, &sql_target))?;
                eprintln!("Wrote migration SQL plan to {sql_target}");
            }

            print_plan(&plan, fmt);
            Ok(ExitCode::SUCCESS)
        }

        Commands::Migrate {
            source,
            target,
            target_schema,
            on_exists,
            workers,
            include,
            exclude,
            preserve_case,
            no_indexes,
            no_fks,
            no_verify,
            dry_run,
        } => {
            let mopts = MigrateOptions {
                target_schema,
                on_exists,
                workers,
                include_indexes: !no_indexes,
                include_fks: !no_fks,
                verify: !no_verify,
                dry_run,
                read_opts: ReadOptions {
                    include_tables: split_csv(include),
                    exclude_tables: split_csv(exclude),
                    preserve_case,
                },
            };
            let (plan, report_opt) = run_migration(&source, &target, &mopts)?;
            if let Some(report) = report_opt {
                print_migration(&report, fmt);
                Ok(if report.ok {
                    ExitCode::SUCCESS
                } else {
                    ExitCode::from(1)
                })
            } else {
                print_plan(&plan, fmt);
                Ok(ExitCode::SUCCESS)
            }
        }

        Commands::Verify {
            source,
            target,
            target_schema,
            include,
            exclude,
            preserve_case,
        } => {
            let ropts = ReadOptions {
                include_tables: split_csv(include),
                exclude_tables: split_csv(exclude),
                preserve_case,
            };
            let report = verify_migration(&source, &target, &target_schema, &ropts)?;
            print_verify(&report, fmt);
            Ok(if report.ok {
                ExitCode::SUCCESS
            } else {
                ExitCode::from(1)
            })
        }

        Commands::Skill { install } => {
            if let Some(dir) = install {
                let path = skill::install_skill(&dir)?;
                match fmt {
                    ResolvedFormat::Json => {
                        println!(
                            "{}",
                            serde_json::to_string_pretty(&serde_json::json!({
                                "ok": true,
                                "installed": path
                            }))
                            .unwrap_or_else(|_| "{}".to_string())
                        );
                    }
                    _ => println!("Installed pgkeel SKILL.md -> {path}"),
                }
            } else {
                print!("{}", skill::SKILL_MD);
            }
            Ok(ExitCode::SUCCESS)
        }
    }
}
