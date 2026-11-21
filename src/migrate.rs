use crate::error::{PgkeelError, Result};
use crate::readers::{ReadOptions, introspect_source, stream_table_to_copy};
use crate::schema::{MigrationPlan, TableSpec, build_migration_plan, quote_pg};
use clap::ValueEnum;
use native_tls::TlsConnector;
use postgres::{Client as PgClient, NoTls};
use postgres_native_tls::MakeTlsConnector;
use serde::Serialize;
use std::io::BufWriter;
use std::sync::{Arc, Mutex};
use std::time::Instant;
use url::Url;

#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum OnExists {
    Fail,
    Truncate,
    Drop,
}

#[derive(Debug, Clone)]
pub struct MigrateOptions {
    pub target_schema: String,
    pub on_exists: OnExists,
    pub workers: usize,
    pub include_indexes: bool,
    pub include_fks: bool,
    pub verify: bool,
    pub dry_run: bool,
    pub read_opts: ReadOptions,
}

#[derive(Debug, Clone, Serialize)]
pub struct TableMigrateResult {
    pub table: String,
    pub source_rows: i64,
    pub copied_rows: u64,
    pub target_rows: Option<i64>,
    pub verified: Option<bool>,
    pub elapsed_ms: u128,
    pub rows_per_sec: u64,
}

#[derive(Debug, Clone, Serialize)]
pub struct MigrationReport {
    pub ok: bool,
    pub dry_run: bool,
    pub source_label: String,
    pub target_schema: String,
    pub tables_migrated: usize,
    pub total_rows_copied: u64,
    pub indexes_created: usize,
    pub fks_created: usize,
    pub sequences_reset: usize,
    pub elapsed_ms: u128,
    pub warnings: Vec<crate::schema::MigrationWarning>,
    pub tables: Vec<TableMigrateResult>,
    pub verification_failures: Vec<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct TableVerifyResult {
    pub table: String,
    pub source_rows: i64,
    pub target_rows: Option<i64>,
    pub matched: bool,
    pub note: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct VerifyReport {
    pub ok: bool,
    pub source_label: String,
    pub target_schema: String,
    pub tables_checked: usize,
    pub tables_matched: usize,
    pub tables_mismatched: usize,
    pub tables: Vec<TableVerifyResult>,
}

pub fn connect_postgres(db_url: &str) -> Result<PgClient> {
    let parsed = Url::parse(db_url).map_err(|e| {
        PgkeelError::config(
            format!("Invalid target PostgreSQL URL: {e}"),
            "Pass a URL like `postgres://user:pass@localhost:5432/dbname`.",
        )
    })?;
    let sslmode = parsed
        .query_pairs()
        .find(|(k, _)| k.eq_ignore_ascii_case("sslmode"))
        .map(|(_, v)| v.to_string())
        .unwrap_or_default();
    let host = parsed.host_str().unwrap_or("localhost");
    let is_local = host == "localhost" || host == "127.0.0.1" || host == "::1";

    let use_tls = match sslmode.as_str() {
        "disable" => false,
        "require" | "verify-ca" | "verify-full" => true,
        _ => !is_local,
    };

    if use_tls {
        let mut builder = TlsConnector::builder();
        if sslmode == "require" || sslmode.is_empty() {
            builder.danger_accept_invalid_certs(true);
        }
        let connector = builder.build().map_err(|e| {
            PgkeelError::target(
                format!("Failed initializing TLS connector: {e}"),
                "Check TLS certs or pass `?sslmode=disable` for local Postgres.",
                false,
            )
        })?;
        let tls = MakeTlsConnector::new(connector);
        PgClient::connect(db_url, tls).map_err(|e| {
            PgkeelError::target(
                format!("PostgreSQL TLS connection failed: {e}"),
                "Verify host, port, credentials, and sslmode.",
                true,
            )
        })
    } else {
        PgClient::connect(db_url, NoTls).map_err(|e| {
            PgkeelError::target(
                format!("PostgreSQL connection failed: {e}"),
                "Verify PostgreSQL is running and credentials/port are correct.",
                true,
            )
        })
    }
}

pub fn run_migration(
    source: &str,
    target_pg: &str,
    opts: &MigrateOptions,
) -> Result<(MigrationPlan, Option<MigrationReport>)> {
    let start_all = Instant::now();
    let src_schema = introspect_source(source, &opts.read_opts)?;
    let plan = build_migration_plan(
        &src_schema,
        &opts.target_schema,
        opts.include_indexes,
        opts.include_fks,
    );

    if opts.dry_run {
        return Ok((plan, None));
    }

    let mut client = connect_postgres(target_pg)?;
    let q_schema = quote_pg(&opts.target_schema);

    // Phase 1: Schema + Existing-Table Handling + CREATE TABLEs
    client
        .batch_execute(&format!("CREATE SCHEMA IF NOT EXISTS {q_schema};"))
        .map_err(|e| {
            PgkeelError::target(
                format!("CREATE SCHEMA failed: {e}"),
                "Ensure target user has CREATE privilege on database.",
                false,
            )
        })?;

    for tbl in &plan.tables {
        let exists: bool = client
            .query_one(
                "SELECT EXISTS(SELECT 1 FROM information_schema.tables WHERE table_schema = $1 AND table_name = $2)",
                &[&opts.target_schema, &tbl.pg_name],
            )
            .map_err(|e| PgkeelError::target(format!("Table existence check failed: {e}"), "", false))?
            .get(0);

        let q_tbl = format!("{q_schema}.{}", quote_pg(&tbl.pg_name));
        if exists {
            match opts.on_exists {
                OnExists::Fail => {
                    return Err(PgkeelError::SchemaConflict {
                        message: format!(
                            "Target table `{}.{}` already exists",
                            opts.target_schema, tbl.pg_name
                        ),
                        fix_hint: "Pass `--on-exists truncate` (keep schema, reload rows) or `--on-exists drop` (recreate tables).".to_string(),
                    });
                }
                OnExists::Drop => {
                    client
                        .batch_execute(&format!("DROP TABLE IF EXISTS {q_tbl} CASCADE;"))
                        .map_err(|e| {
                            PgkeelError::target(
                                format!("DROP TABLE {q_tbl} failed: {e}"),
                                "",
                                false,
                            )
                        })?;
                }
                OnExists::Truncate => {
                    client
                        .batch_execute(&format!("TRUNCATE TABLE {q_tbl} CASCADE;"))
                        .map_err(|e| {
                            PgkeelError::target(
                                format!("TRUNCATE TABLE {q_tbl} failed: {e}"),
                                "",
                                false,
                            )
                        })?;
                }
            }
        }
    }

    // Create tables (skip CREATE if on_exists == Truncate and table already exists)
    for (idx, tbl) in plan.tables.iter().enumerate() {
        let ddl = &plan.pre_load_ddl[idx + 1]; // index 0 is CREATE SCHEMA
        if opts.on_exists == OnExists::Truncate {
            let exists: bool = client
                .query_one(
                    "SELECT EXISTS(SELECT 1 FROM information_schema.tables WHERE table_schema = $1 AND table_name = $2)",
                    &[&opts.target_schema, &tbl.pg_name],
                )
                .map_err(|e| PgkeelError::target(format!("Table check failed: {e}"), "", false))?
                .get(0);
            if exists {
                continue;
            }
        }
        client.batch_execute(ddl).map_err(|e| {
            PgkeelError::target(
                format!("CREATE TABLE `{}` failed: {e}", tbl.pg_name),
                "Run `pgkeel plan <source> --emit-sql plan.sql` to inspect the generated DDL.",
                false,
            )
        })?;
    }

    // Phase 2: Streaming COPY (parallel worker pool across tables!)
    let workers = opts.workers.max(1).min(plan.tables.len().max(1));
    let queue: Arc<Mutex<Vec<TableSpec>>> = Arc::new(Mutex::new(plan.tables.clone()));
    let results: Arc<Mutex<Vec<TableMigrateResult>>> = Arc::new(Mutex::new(Vec::new()));
    let first_err: Arc<Mutex<Option<PgkeelError>>> = Arc::new(Mutex::new(None));
    let src_kind = plan.source_kind;

    std::thread::scope(|s| {
        for _ in 0..workers {
            let q = Arc::clone(&queue);
            let res = Arc::clone(&results);
            let err_slot = Arc::clone(&first_err);
            let target_schema = opts.target_schema.clone();
            s.spawn(move || {
                let mut pg = match connect_postgres(target_pg) {
                    Ok(c) => c,
                    Err(e) => {
                        let mut guard = err_slot.lock().unwrap();
                        if guard.is_none() {
                            *guard = Some(e);
                        }
                        return;
                    }
                };
                loop {
                    if err_slot.lock().unwrap().is_some() {
                        break;
                    }
                    let next_tbl = {
                        let mut g = q.lock().unwrap();
                        if g.is_empty() {
                            None
                        } else {
                            Some(g.remove(0))
                        }
                    };
                    let Some(tbl) = next_tbl else { break };

                    match copy_one_table(&mut pg, source, src_kind, &target_schema, &tbl) {
                        Ok(r) => res.lock().unwrap().push(r),
                        Err(e) => {
                            let mut guard = err_slot.lock().unwrap();
                            if guard.is_none() {
                                *guard = Some(e);
                            }
                            break;
                        }
                    }
                }
            });
        }
    });

    if let Some(e) = first_err.lock().unwrap().take() {
        return Err(e);
    }

    let mut table_results = Arc::try_unwrap(results).unwrap().into_inner().unwrap();
    table_results.sort_by(|a, b| a.table.cmp(&b.table));

    // Phase 3: Post-load secondary indexes
    let mut indexes_created = 0usize;
    for stmt in &plan.post_load_indexes {
        client.batch_execute(stmt).map_err(|e| {
            PgkeelError::target(
                format!("Post-load index creation failed ({stmt}): {e}"),
                "Use `--no-indexes` to load data first and inspect duplicate keys.",
                false,
            )
        })?;
        indexes_created += 1;
    }

    // Phase 4: Post-load foreign keys
    let mut fks_created = 0usize;
    for stmt in &plan.post_load_fks {
        if opts.on_exists == OnExists::Truncate {
            // Skip if constraint already exists from prior run
            if client.batch_execute(stmt).is_ok() {
                fks_created += 1;
            }
        } else {
            client.batch_execute(stmt).map_err(|e| {
                PgkeelError::target(
                    format!("Post-load FK creation failed ({stmt}): {e}"),
                    "Source database may have orphan FK rows; pass `--no-fks` and audit with `statkeel join`.",
                    false,
                )
            })?;
            fks_created += 1;
        }
    }

    // Phase 5: Identity sequence resets (`setval`)
    let mut sequences_reset = 0usize;
    for stmt in &plan.sequence_resets {
        if client.query(stmt, &[]).is_ok() {
            sequences_reset += 1;
        }
    }

    // Phase 6: Automatic post-load row-count verification
    let mut verification_failures = Vec::new();
    if opts.verify {
        for tr in &mut table_results {
            let q_tbl = format!("{q_schema}.{}", quote_pg(&tr.table));
            let tgt_cnt: i64 = client
                .query_one(&format!("SELECT COUNT(*) FROM {q_tbl}"), &[])
                .map_err(|e| {
                    PgkeelError::target(format!("Verify COUNT(*) failed: {e}"), "", false)
                })?
                .get(0);
            let matched = tgt_cnt == tr.source_rows;
            tr.target_rows = Some(tgt_cnt);
            tr.verified = Some(matched);
            if !matched {
                verification_failures.push(format!(
                    "`{}` row-count mismatch: source={}, target={tgt_cnt}",
                    tr.table, tr.source_rows
                ));
            }
        }
    }

    let total_rows_copied: u64 = table_results.iter().map(|t| t.copied_rows).sum();
    let report = MigrationReport {
        ok: verification_failures.is_empty(),
        dry_run: false,
        source_label: plan.source_label.clone(),
        target_schema: opts.target_schema.clone(),
        tables_migrated: table_results.len(),
        total_rows_copied,
        indexes_created,
        fks_created,
        sequences_reset,
        elapsed_ms: start_all.elapsed().as_millis(),
        warnings: plan.warnings.clone(),
        tables: table_results,
        verification_failures,
    };

    Ok((plan, Some(report)))
}

fn copy_one_table(
    pg: &mut PgClient,
    source: &str,
    source_kind: crate::schema::SourceKind,
    target_schema: &str,
    tbl: &TableSpec,
) -> Result<TableMigrateResult> {
    let t0 = Instant::now();
    let cols: Vec<String> = tbl.columns.iter().map(|c| quote_pg(&c.pg_name)).collect();
    let copy_sql = format!(
        "COPY {}.{} ({}) FROM STDIN WITH (FORMAT csv, NULL '\\N', QUOTE '\"', ESCAPE '\"')",
        quote_pg(target_schema),
        quote_pg(&tbl.pg_name),
        cols.join(", ")
    );

    let copy_writer = pg.copy_in(&copy_sql).map_err(|e| PgkeelError::Copy {
        message: format!("COPY start failed on `{}`: {e}", tbl.pg_name),
        fix_hint: "Check column types and permissions on the target table.".to_string(),
    })?;
    let mut buf = BufWriter::with_capacity(256 * 1024, copy_writer);
    let copied = stream_table_to_copy(source, source_kind, tbl, &mut buf)?;
    let inner = buf.into_inner().map_err(|e| PgkeelError::Copy {
        message: format!(
            "COPY buffer flush failed on `{}`: {}",
            tbl.pg_name,
            e.error()
        ),
        fix_hint: "Check source data formatting against target Postgres column types.".to_string(),
    })?;
    inner.finish().map_err(|e| PgkeelError::Copy {
        message: format!("COPY finish failed on `{}`: {e}", tbl.pg_name),
        fix_hint: "Check source values for invalid dates, encoding, or constraint violations."
            .to_string(),
    })?;

    let elapsed_ms = t0.elapsed().as_millis();
    let rows_per_sec = if elapsed_ms == 0 {
        copied * 1000
    } else {
        (copied as f64 / (elapsed_ms as f64 / 1000.0)).round() as u64
    };

    Ok(TableMigrateResult {
        table: tbl.pg_name.clone(),
        source_rows: tbl.row_count,
        copied_rows: copied,
        target_rows: None,
        verified: None,
        elapsed_ms,
        rows_per_sec,
    })
}

pub fn verify_migration(
    source: &str,
    target_pg: &str,
    target_schema: &str,
    read_opts: &ReadOptions,
) -> Result<VerifyReport> {
    let src = introspect_source(source, read_opts)?;
    let mut pg = connect_postgres(target_pg)?;
    let q_schema = quote_pg(target_schema);

    let mut results = Vec::with_capacity(src.tables.len());
    let mut matched_count = 0usize;
    let mut mismatched_count = 0usize;

    for tbl in &src.tables {
        let exists: bool = pg
            .query_one(
                "SELECT EXISTS(SELECT 1 FROM information_schema.tables WHERE table_schema = $1 AND table_name = $2)",
                &[&target_schema, &tbl.pg_name],
            )
            .map_err(|e| PgkeelError::target(format!("Verify table check failed: {e}"), "", false))?
            .get(0);

        if !exists {
            mismatched_count += 1;
            results.push(TableVerifyResult {
                table: tbl.pg_name.clone(),
                source_rows: tbl.row_count,
                target_rows: None,
                matched: false,
                note: Some("Table missing in target PostgreSQL schema".to_string()),
            });
            continue;
        }

        let q_tbl = format!("{q_schema}.{}", quote_pg(&tbl.pg_name));
        let tgt_rows: i64 = pg
            .query_one(&format!("SELECT COUNT(*) FROM {q_tbl}"), &[])
            .map_err(|e| PgkeelError::target(format!("Verify COUNT(*) failed: {e}"), "", false))?
            .get(0);
        let ok = tgt_rows == tbl.row_count;
        if ok {
            matched_count += 1;
        } else {
            mismatched_count += 1;
        }
        results.push(TableVerifyResult {
            table: tbl.pg_name.clone(),
            source_rows: tbl.row_count,
            target_rows: Some(tgt_rows),
            matched: ok,
            note: if ok {
                None
            } else {
                Some(format!("Delta: {:+}", tgt_rows - tbl.row_count))
            },
        });
    }

    Ok(VerifyReport {
        ok: mismatched_count == 0,
        source_label: src.source_label,
        target_schema: target_schema.to_string(),
        tables_checked: results.len(),
        tables_matched: matched_count,
        tables_mismatched: mismatched_count,
        tables: results,
    })
}
