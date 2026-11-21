use crate::error::{PgkeelError, Result};
use crate::schema::{
    ColumnSpec, FkSpec, IndexSpec, SourceKind, SourceSchema, TableSpec, map_mysql_type,
    map_sqlite_type, normalize_ident, translate_default,
};
use indexmap::IndexSet;
use mysql::prelude::*;
use mysql::{Conn as MysqlConn, Opts as MysqlOpts, Value as MysqlValue};
use parquet::file::reader::{FileReader, SerializedFileReader};
use parquet::record::Field as ParquetField;
use rusqlite::{Connection as SqliteConn, OpenFlags, types::ValueRef};
use std::collections::{BTreeMap, HashMap};
use std::fs::File;
use std::io::{BufRead, BufReader, Write};
use std::path::Path;

#[derive(Debug, Clone, Default)]
pub struct ReadOptions {
    pub include_tables: Vec<String>,
    pub exclude_tables: Vec<String>,
    pub preserve_case: bool,
}

impl ReadOptions {
    pub fn table_allowed(&self, name: &str) -> bool {
        if self
            .exclude_tables
            .iter()
            .any(|t| t.eq_ignore_ascii_case(name))
        {
            return false;
        }
        if self.include_tables.is_empty() {
            true
        } else {
            self.include_tables
                .iter()
                .any(|t| t.eq_ignore_ascii_case(name))
        }
    }
}

pub fn detect_source_kind(source: &str) -> Result<SourceKind> {
    if source.starts_with("mysql://") || source.starts_with("mariadb://") {
        return Ok(SourceKind::Mysql);
    }
    if source.starts_with("sqlite://") {
        return Ok(SourceKind::Sqlite);
    }
    let p = Path::new(source);
    if p.is_dir() {
        return Ok(SourceKind::Directory);
    }
    let lower = source.to_ascii_lowercase();
    if lower.ends_with(".db") || lower.ends_with(".sqlite") || lower.ends_with(".sqlite3") {
        Ok(SourceKind::Sqlite)
    } else if lower.ends_with(".csv") || lower.ends_with(".tsv") {
        Ok(SourceKind::Csv)
    } else if lower.ends_with(".jsonl") || lower.ends_with(".ndjson") {
        Ok(SourceKind::Jsonl)
    } else if lower.ends_with(".parquet") || lower.ends_with(".pq") {
        Ok(SourceKind::Parquet)
    } else {
        Err(PgkeelError::config(
            format!("Unsupported migration source `{source}`"),
            "Pass sqlite:///path.db, mysql://user:pass@host:3306/db, a .csv/.jsonl/.parquet file, or a directory of data files.",
        ))
    }
}

pub fn introspect_source(source: &str, opts: &ReadOptions) -> Result<SourceSchema> {
    match detect_source_kind(source)? {
        SourceKind::Sqlite => introspect_sqlite(source, opts),
        SourceKind::Mysql => introspect_mysql(source, opts),
        SourceKind::Csv => introspect_single_file(source, SourceKind::Csv, opts),
        SourceKind::Jsonl => introspect_single_file(source, SourceKind::Jsonl, opts),
        SourceKind::Parquet => introspect_single_file(source, SourceKind::Parquet, opts),
        SourceKind::Directory => introspect_directory(source, opts),
    }
}

// ── SQLite Introspection & Streaming ──────────────────────────────────────────

fn sqlite_path(source: &str) -> &str {
    source.strip_prefix("sqlite://").unwrap_or(source)
}

fn introspect_sqlite(source: &str, opts: &ReadOptions) -> Result<SourceSchema> {
    let path = sqlite_path(source);
    let conn =
        SqliteConn::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY).map_err(|e| {
            PgkeelError::source(
                format!("Failed opening SQLite database `{path}`: {e}"),
                "Verify the SQLite file exists and is readable.",
                false,
            )
        })?;

    let mut stmt = conn
        .prepare("SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%' ORDER BY name")
        .map_err(|e| PgkeelError::source(format!("SQLite catalog query failed: {e}"), "", false))?;
    let names: Vec<String> = stmt
        .query_map([], |r| r.get::<_, String>(0))
        .map_err(|e| PgkeelError::source(format!("SQLite scan failed: {e}"), "", false))?
        .filter_map(|r| r.ok())
        .collect();

    let mut tables = Vec::new();
    let mut warnings = Vec::new();

    for tname in names {
        if !opts.table_allowed(&tname) {
            continue;
        }
        let qname = tname.replace('"', "\"\"");
        let row_count: i64 = conn
            .query_row(&format!("SELECT COUNT(*) FROM \"{qname}\""), [], |r| {
                r.get(0)
            })
            .unwrap_or(0);

        let mut col_stmt = conn
            .prepare(&format!("PRAGMA table_info(\"{qname}\")"))
            .map_err(|e| {
                PgkeelError::source(format!("PRAGMA table_info failed: {e}"), "", false)
            })?;
        let raw_cols: Vec<(String, String, i64, Option<String>, i64)> = col_stmt
            .query_map([], |r| {
                Ok((
                    r.get::<_, String>(1)?,
                    r.get::<_, String>(2)?,
                    r.get::<_, i64>(3)?,
                    r.get::<_, Option<String>>(4)?,
                    r.get::<_, i64>(5)?,
                ))
            })
            .map_err(|e| {
                PgkeelError::source(format!("PRAGMA table_info read failed: {e}"), "", false)
            })?
            .filter_map(|r| r.ok())
            .collect();

        let mut pk_pairs: Vec<(i64, String)> = raw_cols
            .iter()
            .filter(|(_, _, _, _, pk)| *pk > 0)
            .map(|(n, _, _, _, pk)| (*pk, normalize_ident(n, opts.preserve_case)))
            .collect();
        pk_pairs.sort_by_key(|(o, _)| *o);
        let primary_key: Vec<String> = pk_pairs.into_iter().map(|(_, n)| n).collect();

        let pg_tname = normalize_ident(&tname, opts.preserve_case);
        let mut columns = Vec::with_capacity(raw_cols.len());
        for (cname, ctype, notnull, dflt, pk_ord) in raw_cols {
            let pg_cname = normalize_ident(&cname, opts.preserve_case);
            let is_single_pk = pk_ord == 1 && primary_key.len() == 1;
            let (pg_type, auto_inc) =
                map_sqlite_type(&ctype, is_single_pk, &mut warnings, &tname, &cname);
            let default_sql = translate_default(dflt.as_deref(), &pg_type, auto_inc);
            columns.push(ColumnSpec {
                name: cname,
                pg_name: pg_cname,
                source_type: if ctype.is_empty() {
                    "TEXT".to_string()
                } else {
                    ctype
                },
                pg_type,
                nullable: notnull == 0 && pk_ord == 0,
                auto_increment: auto_inc,
                default_sql,
            });
        }

        // Secondary indexes
        let mut indexes = Vec::new();
        if let Ok(mut is) = conn.prepare(&format!("PRAGMA index_list(\"{qname}\")"))
            && let Ok(rows) = is.query_map([], |r| {
                Ok((
                    r.get::<_, String>(1)?,
                    r.get::<_, i64>(2)?,
                    r.get::<_, String>(3)?,
                ))
            })
        {
            for (iname, uniq, origin) in rows.flatten() {
                if origin == "pk" {
                    continue;
                }
                let iq = iname.replace('"', "\"\"");
                let mut icols = Vec::new();
                if let Ok(mut ii) = conn.prepare(&format!("PRAGMA index_info(\"{iq}\")"))
                    && let Ok(irows) = ii.query_map([], |r| r.get::<_, Option<String>>(2))
                {
                    for c in irows.flatten().flatten() {
                        icols.push(normalize_ident(&c, opts.preserve_case));
                    }
                }
                if !icols.is_empty() {
                    indexes.push(IndexSpec {
                        name: iname,
                        columns: icols,
                        unique: uniq != 0,
                    });
                }
            }
        }

        // Foreign keys grouped by FK id
        let mut fk_groups: BTreeMap<i64, FkSpec> = BTreeMap::new();
        if let Ok(mut fs) = conn.prepare(&format!("PRAGMA foreign_key_list(\"{qname}\")"))
            && let Ok(rows) = fs.query_map([], |r| {
                Ok((
                    r.get::<_, i64>(0)?,
                    r.get::<_, String>(2)?,
                    r.get::<_, String>(3)?,
                    r.get::<_, Option<String>>(4)?,
                    r.get::<_, Option<String>>(5)?,
                    r.get::<_, Option<String>>(6)?,
                ))
            })
        {
            for (fid, ref_tbl, from_c, to_c, on_upd, on_del) in rows.flatten() {
                let entry = fk_groups.entry(fid).or_insert_with(|| FkSpec {
                    name: format!("fk_{fid}"),
                    columns: Vec::new(),
                    ref_table: normalize_ident(&ref_tbl, opts.preserve_case),
                    ref_columns: Vec::new(),
                    on_delete: on_del.filter(|s| !s.eq_ignore_ascii_case("NO ACTION")),
                    on_update: on_upd.filter(|s| !s.eq_ignore_ascii_case("NO ACTION")),
                });
                entry
                    .columns
                    .push(normalize_ident(&from_c, opts.preserve_case));
                entry.ref_columns.push(normalize_ident(
                    to_c.as_deref().unwrap_or("id"),
                    opts.preserve_case,
                ));
            }
        }

        tables.push(TableSpec {
            source_name: tname,
            pg_name: pg_tname,
            source_path: None,
            row_count,
            columns,
            primary_key,
            indexes,
            foreign_keys: fk_groups.into_values().collect(),
        });
    }

    Ok(SourceSchema {
        source_kind: SourceKind::Sqlite,
        source_label: path.to_string(),
        tables,
        warnings,
    })
}

// ── MySQL / MariaDB Introspection & Streaming ─────────────────────────────────

fn open_mysql(url_str: &str) -> Result<(MysqlConn, String)> {
    let normalized = url_str.replacen("mariadb://", "mysql://", 1);
    let parsed = url::Url::parse(&normalized).map_err(|e| {
        PgkeelError::config(
            format!("Invalid MySQL URL: {e}"),
            "Use `mysql://user:pass@host:3306/database`.",
        )
    })?;
    let db_name = parsed.path().trim_start_matches('/').to_string();
    if db_name.is_empty() {
        return Err(PgkeelError::config(
            "MySQL URL must include a database name in the path",
            "Example: `mysql://root:pass@127.0.0.1:3306/mydb`",
        ));
    }
    let opts = MysqlOpts::from_url(&normalized).map_err(|e| {
        PgkeelError::config(
            format!("Failed parsing MySQL connection URL: {e}"),
            "Verify host, port, user, password, and database name.",
        )
    })?;
    let conn = MysqlConn::new(opts).map_err(|e| {
        PgkeelError::source(
            format!("MySQL connection failed: {e}"),
            "Verify MySQL/MariaDB is reachable and credentials are correct.",
            true,
        )
    })?;
    Ok((conn, db_name))
}

fn introspect_mysql(source: &str, opts: &ReadOptions) -> Result<SourceSchema> {
    let (mut conn, db_name) = open_mysql(source)?;
    let mut warnings = Vec::new();

    let table_names: Vec<String> = conn
        .exec(
            "SELECT TABLE_NAME FROM information_schema.TABLES WHERE TABLE_SCHEMA = ? AND TABLE_TYPE = 'BASE TABLE' ORDER BY TABLE_NAME",
            (&db_name,),
        )
        .map_err(|e| PgkeelError::source(format!("MySQL TABLES query failed: {e}"), "", false))?;

    let mut tables = Vec::new();
    for tname in table_names {
        if !opts.table_allowed(&tname) {
            continue;
        }
        let bt = tname.replace('`', "``");
        let row_count: i64 = conn
            .query_first(format!("SELECT COUNT(*) FROM `{bt}`"))
            .map_err(|e| {
                PgkeelError::source(
                    format!("MySQL COUNT(*) failed on `{tname}`: {e}"),
                    "",
                    false,
                )
            })?
            .unwrap_or(0);

        // Columns
        let col_rows: Vec<(String, String, String, Option<String>, String)> = conn
            .exec(
                "SELECT COLUMN_NAME, COLUMN_TYPE, IS_NULLABLE, COLUMN_DEFAULT, EXTRA
                 FROM information_schema.COLUMNS
                 WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ?
                 ORDER BY ORDINAL_POSITION",
                (&db_name, &tname),
            )
            .map_err(|e| {
                PgkeelError::source(format!("MySQL COLUMNS query failed: {e}"), "", false)
            })?;

        let pg_tname = normalize_ident(&tname, opts.preserve_case);
        let mut columns = Vec::with_capacity(col_rows.len());
        for (cname, ctype, is_null, dflt, extra) in col_rows {
            let pg_cname = normalize_ident(&cname, opts.preserve_case);
            let (pg_type, auto_inc) = map_mysql_type(&ctype, &extra, &mut warnings, &tname, &cname);
            let default_sql = translate_default(dflt.as_deref(), &pg_type, auto_inc);
            columns.push(ColumnSpec {
                name: cname,
                pg_name: pg_cname,
                source_type: ctype,
                pg_type,
                nullable: is_null.eq_ignore_ascii_case("YES"),
                auto_increment: auto_inc,
                default_sql,
            });
        }

        // Primary key + secondary indexes from STATISTICS
        let stat_rows: Vec<(String, i64, String)> = conn
            .exec(
                "SELECT INDEX_NAME, NON_UNIQUE, COLUMN_NAME
                 FROM information_schema.STATISTICS
                 WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ?
                 ORDER BY INDEX_NAME, SEQ_IN_INDEX",
                (&db_name, &tname),
            )
            .map_err(|e| {
                PgkeelError::source(format!("MySQL STATISTICS query failed: {e}"), "", false)
            })?;

        let mut primary_key = Vec::new();
        let mut idx_map: BTreeMap<String, (bool, Vec<String>)> = BTreeMap::new();
        for (iname, non_uniq, cname) in stat_rows {
            let pg_c = normalize_ident(&cname, opts.preserve_case);
            if iname == "PRIMARY" {
                primary_key.push(pg_c);
            } else {
                let entry = idx_map
                    .entry(iname)
                    .or_insert_with(|| (non_uniq == 0, Vec::new()));
                entry.1.push(pg_c);
            }
        }
        let indexes: Vec<IndexSpec> = idx_map
            .into_iter()
            .map(|(name, (unique, cols))| IndexSpec {
                name,
                columns: cols,
                unique,
            })
            .collect();

        // Foreign keys from KEY_COLUMN_USAGE + REFERENTIAL_CONSTRAINTS
        type MysqlFkRow = (
            String,
            String,
            String,
            String,
            Option<String>,
            Option<String>,
        );
        let fk_rows: Vec<MysqlFkRow> = conn
            .exec(
                "SELECT k.CONSTRAINT_NAME, k.COLUMN_NAME, k.REFERENCED_TABLE_NAME, k.REFERENCED_COLUMN_NAME,
                        r.DELETE_RULE, r.UPDATE_RULE
                 FROM information_schema.KEY_COLUMN_USAGE k
                 JOIN information_schema.REFERENTIAL_CONSTRAINTS r
                   ON r.CONSTRAINT_SCHEMA = k.CONSTRAINT_SCHEMA AND r.CONSTRAINT_NAME = k.CONSTRAINT_NAME AND r.TABLE_NAME = k.TABLE_NAME
                 WHERE k.TABLE_SCHEMA = ? AND k.TABLE_NAME = ? AND k.REFERENCED_TABLE_NAME IS NOT NULL
                 ORDER BY k.CONSTRAINT_NAME, k.ORDINAL_POSITION",
                (&db_name, &tname),
            )
            .unwrap_or_default();

        let mut fk_map: BTreeMap<String, FkSpec> = BTreeMap::new();
        for (cname, col, rtbl, rcol, del_rule, upd_rule) in fk_rows {
            let entry = fk_map.entry(cname.clone()).or_insert_with(|| FkSpec {
                name: cname,
                columns: Vec::new(),
                ref_table: normalize_ident(&rtbl, opts.preserve_case),
                ref_columns: Vec::new(),
                on_delete: del_rule.filter(|s| !s.eq_ignore_ascii_case("NO ACTION")),
                on_update: upd_rule.filter(|s| !s.eq_ignore_ascii_case("NO ACTION")),
            });
            entry
                .columns
                .push(normalize_ident(&col, opts.preserve_case));
            entry
                .ref_columns
                .push(normalize_ident(&rcol, opts.preserve_case));
        }

        tables.push(TableSpec {
            source_name: tname,
            pg_name: pg_tname,
            source_path: None,
            row_count,
            columns,
            primary_key,
            indexes,
            foreign_keys: fk_map.into_values().collect(),
        });
    }

    Ok(SourceSchema {
        source_kind: SourceKind::Mysql,
        source_label: db_name,
        tables,
        warnings,
    })
}

// ── File / Directory Introspection (CSV / JSONL / Parquet) ────────────────────

fn introspect_directory(dir: &str, opts: &ReadOptions) -> Result<SourceSchema> {
    let mut entries: Vec<std::path::PathBuf> = std::fs::read_dir(dir)
        .map_err(|e| PgkeelError::io(e, dir))?
        .filter_map(|e| e.ok().map(|x| x.path()))
        .filter(|p| p.is_file())
        .collect();
    entries.sort();

    let mut tables = Vec::new();
    let mut warnings = Vec::new();
    for p in entries {
        let p_str = p.to_string_lossy().to_string();
        if let Ok(kind) = detect_source_kind(&p_str)
            && matches!(
                kind,
                SourceKind::Csv | SourceKind::Jsonl | SourceKind::Parquet
            )
        {
            let sub = introspect_single_file(&p_str, kind, opts)?;
            tables.extend(sub.tables);
            warnings.extend(sub.warnings);
        }
    }
    Ok(SourceSchema {
        source_kind: SourceKind::Directory,
        source_label: dir.to_string(),
        tables,
        warnings,
    })
}

fn introspect_single_file(
    path: &str,
    kind: SourceKind,
    opts: &ReadOptions,
) -> Result<SourceSchema> {
    let stem = Path::new(path)
        .file_stem()
        .and_then(|s| s.to_str())
        .unwrap_or("imported_table");
    if !opts.table_allowed(stem) {
        return Ok(SourceSchema {
            source_kind: kind,
            source_label: path.to_string(),
            tables: Vec::new(),
            warnings: Vec::new(),
        });
    }

    let (columns, row_count) = match kind {
        SourceKind::Csv => infer_csv_schema(path, opts.preserve_case)?,
        SourceKind::Jsonl => infer_jsonl_schema(path, opts.preserve_case)?,
        SourceKind::Parquet => infer_parquet_schema(path, opts.preserve_case)?,
        _ => unreachable!(),
    };

    Ok(SourceSchema {
        source_kind: kind,
        source_label: path.to_string(),
        tables: vec![TableSpec {
            source_name: stem.to_string(),
            pg_name: normalize_ident(stem, opts.preserve_case),
            source_path: Some(path.to_string()),
            row_count,
            columns,
            primary_key: Vec::new(),
            indexes: Vec::new(),
            foreign_keys: Vec::new(),
        }],
        warnings: Vec::new(),
    })
}

#[derive(Clone, Copy)]
struct TypeTrack {
    seen_non_null: bool,
    seen_null: bool,
    all_bool: bool,
    all_int: bool,
    all_float: bool,
}

impl Default for TypeTrack {
    fn default() -> Self {
        Self::new()
    }
}

impl TypeTrack {
    fn new() -> Self {
        Self {
            seen_non_null: false,
            seen_null: false,
            all_bool: true,
            all_int: true,
            all_float: true,
        }
    }

    fn observe_str(&mut self, s: &str) {
        let t = s.trim();
        if t.is_empty() || t.eq_ignore_ascii_case("null") {
            self.seen_null = true;
            return;
        }
        self.seen_non_null = true;
        if !(t.eq_ignore_ascii_case("true") || t.eq_ignore_ascii_case("false")) {
            self.all_bool = false;
        }
        // Leading-zero numeric IDs ("001234") stay TEXT!
        let uns = t.strip_prefix('-').unwrap_or(t);
        let leading_zero =
            uns.len() > 1 && uns.starts_with('0') && uns.bytes().all(|b| b.is_ascii_digit());
        if leading_zero || t.parse::<i64>().is_err() {
            self.all_int = false;
        }
        if leading_zero || t.parse::<f64>().map(|f| !f.is_finite()).unwrap_or(true) {
            self.all_float = false;
        }
    }

    fn pg_type(&self) -> &'static str {
        if !self.seen_non_null {
            "TEXT"
        } else if self.all_bool {
            "BOOLEAN"
        } else if self.all_int {
            "BIGINT"
        } else if self.all_float {
            "DOUBLE PRECISION"
        } else {
            "TEXT"
        }
    }
}

fn infer_csv_schema(path: &str, preserve_case: bool) -> Result<(Vec<ColumnSpec>, i64)> {
    let delim = if path.to_ascii_lowercase().ends_with(".tsv") {
        b'\t'
    } else {
        b','
    };
    let mut rdr = csv::ReaderBuilder::new()
        .delimiter(delim)
        .flexible(true)
        .from_path(path)
        .map_err(|e| PgkeelError::io(e, path))?;
    let headers: Vec<String> = rdr
        .headers()
        .map_err(|e| PgkeelError::source(format!("CSV header error in `{path}`: {e}"), "", false))?
        .iter()
        .map(|s| s.to_string())
        .collect();
    let mut tracks = vec![TypeTrack::new(); headers.len()];
    let mut rows = 0i64;
    for rec in rdr.records() {
        let rec = rec.map_err(|e| {
            PgkeelError::source(format!("CSV read error in `{path}`: {e}"), "", false)
        })?;
        rows += 1;
        for (i, tr) in tracks.iter_mut().enumerate() {
            tr.observe_str(rec.get(i).unwrap_or(""));
        }
    }
    let cols = headers
        .into_iter()
        .zip(tracks)
        .map(|(h, tr)| {
            let pg_t = tr.pg_type().to_string();
            ColumnSpec {
                pg_name: normalize_ident(&h, preserve_case),
                name: h,
                source_type: pg_t.clone(),
                pg_type: pg_t,
                nullable: tr.seen_null || rows == 0,
                auto_increment: false,
                default_sql: None,
            }
        })
        .collect();
    Ok((cols, rows))
}

fn infer_jsonl_schema(path: &str, preserve_case: bool) -> Result<(Vec<ColumnSpec>, i64)> {
    let file = File::open(path).map_err(|e| PgkeelError::io(e, path))?;
    let reader = BufReader::new(file);
    let mut col_order: IndexSet<String> = IndexSet::new();
    let mut tracks: HashMap<String, TypeTrack> = HashMap::new();
    let mut rows = 0i64;

    for line in reader.lines() {
        let line = line.map_err(|e| PgkeelError::io(e, path))?;
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let val: serde_json::Value = serde_json::from_str(trimmed).map_err(|e| {
            PgkeelError::source(format!("JSONL parse error in `{path}`: {e}"), "", false)
        })?;
        let obj = val.as_object().ok_or_else(|| {
            PgkeelError::source(
                format!("JSONL line in `{path}` is not an object"),
                "Ensure each line is a JSON object.",
                false,
            )
        })?;
        rows += 1;
        for (k, v) in obj {
            col_order.insert(k.clone());
            let tr = tracks.entry(k.clone()).or_default();
            match v {
                serde_json::Value::Null => tr.seen_null = true,
                serde_json::Value::Bool(b) => tr.observe_str(&b.to_string()),
                serde_json::Value::Number(n) => tr.observe_str(&n.to_string()),
                serde_json::Value::String(s) => {
                    tr.seen_non_null = true;
                    tr.all_bool = false;
                    tr.all_int = false;
                    tr.all_float = false;
                    if s.is_empty() {
                        tr.seen_null = true;
                    }
                }
                _ => {
                    tr.seen_non_null = true;
                    tr.all_bool = false;
                    tr.all_int = false;
                    tr.all_float = false;
                }
            }
        }
    }

    let cols = col_order
        .into_iter()
        .map(|k| {
            let tr = tracks.get(&k).copied().unwrap_or_else(TypeTrack::new);
            let pg_t = tr.pg_type().to_string();
            ColumnSpec {
                pg_name: normalize_ident(&k, preserve_case),
                name: k,
                source_type: pg_t.clone(),
                pg_type: pg_t,
                nullable: true,
                auto_increment: false,
                default_sql: None,
            }
        })
        .collect();
    Ok((cols, rows))
}

fn infer_parquet_schema(path: &str, preserve_case: bool) -> Result<(Vec<ColumnSpec>, i64)> {
    let file = File::open(path).map_err(|e| PgkeelError::io(e, path))?;
    let reader = SerializedFileReader::new(file).map_err(|e| {
        PgkeelError::source(format!("Parquet read error in `{path}`: {e}"), "", false)
    })?;
    let meta = reader.metadata().file_metadata();
    let rows = meta.num_rows();
    let cols = meta
        .schema_descr()
        .root_schema()
        .get_fields()
        .iter()
        .map(|f| {
            let src_t = format!("{:?}", f.get_physical_type());
            let pg_t = match f.get_physical_type() {
                parquet::basic::Type::BOOLEAN => "BOOLEAN",
                parquet::basic::Type::INT32 => "INTEGER",
                parquet::basic::Type::INT64 => "BIGINT",
                parquet::basic::Type::FLOAT => "REAL",
                parquet::basic::Type::DOUBLE => "DOUBLE PRECISION",
                _ => "TEXT",
            }
            .to_string();
            ColumnSpec {
                pg_name: normalize_ident(f.name(), preserve_case),
                name: f.name().to_string(),
                source_type: src_t,
                pg_type: pg_t,
                nullable: true,
                auto_increment: false,
                default_sql: None,
            }
        })
        .collect();
    Ok((cols, rows))
}

// ── Streaming Rows Directly into Postgres COPY CSV Writer ─────────────────────

pub fn stream_table_to_copy<W: Write>(
    source: &str,
    source_kind: SourceKind,
    table: &TableSpec,
    writer: &mut W,
) -> Result<u64> {
    match source_kind {
        SourceKind::Sqlite => stream_sqlite_table(source, table, writer),
        SourceKind::Mysql => stream_mysql_table(source, table, writer),
        SourceKind::Csv => stream_csv_file(table, writer),
        SourceKind::Jsonl => stream_jsonl_file(table, writer),
        SourceKind::Parquet => stream_parquet_file(table, writer),
        SourceKind::Directory => {
            let p = table.source_path.as_deref().unwrap_or(source);
            let k = detect_source_kind(p)?;
            stream_table_to_copy(p, k, table, writer)
        }
    }
}

fn write_csv_field<W: Write>(w: &mut W, val: Option<&str>, is_first: bool) -> Result<()> {
    let map_copy_err = |e: std::io::Error| PgkeelError::Copy {
        message: e.to_string(),
        fix_hint: "Postgres COPY stream write failed.".to_string(),
    };
    if !is_first {
        w.write_all(b",").map_err(map_copy_err)?;
    }
    match val {
        None => w.write_all(b"\\N").map_err(map_copy_err),
        Some(s) => {
            let needs_quote = s.contains(',')
                || s.contains('"')
                || s.contains('\n')
                || s.contains('\r')
                || s == "\\N";
            if !needs_quote {
                w.write_all(s.as_bytes()).map_err(map_copy_err)
            } else {
                w.write_all(b"\"").map_err(map_copy_err)?;
                for ch in s.chars() {
                    if ch == '"' {
                        w.write_all(b"\"\"").map_err(map_copy_err)?;
                    } else {
                        let mut buf = [0u8; 4];
                        w.write_all(ch.encode_utf8(&mut buf).as_bytes())
                            .map_err(map_copy_err)?;
                    }
                }
                w.write_all(b"\"").map_err(map_copy_err)
            }
        }
    }
}

fn hex_encode_pg_bytea(bytes: &[u8]) -> String {
    let mut s = String::with_capacity(2 + bytes.len() * 2);
    s.push_str("\\x");
    for b in bytes {
        s.push_str(&format!("{b:02x}"));
    }
    s
}

fn stream_sqlite_table<W: Write>(source: &str, table: &TableSpec, writer: &mut W) -> Result<u64> {
    let path = sqlite_path(source);
    let conn =
        SqliteConn::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY).map_err(|e| {
            PgkeelError::source(format!("Failed opening SQLite `{path}`: {e}"), "", false)
        })?;
    let cols_sql: Vec<String> = table
        .columns
        .iter()
        .map(|c| format!("\"{}\"", c.name.replace('"', "\"\"")))
        .collect();
    let sql = format!(
        "SELECT {} FROM \"{}\"",
        cols_sql.join(", "),
        table.source_name.replace('"', "\"\"")
    );
    let mut stmt = conn
        .prepare(&sql)
        .map_err(|e| PgkeelError::source(format!("SQLite SELECT failed: {e}"), "", false))?;
    let mut rows = stmt
        .query([])
        .map_err(|e| PgkeelError::source(format!("SQLite query failed: {e}"), "", false))?;
    let mut count = 0u64;
    while let Some(r) = rows
        .next()
        .map_err(|e| PgkeelError::source(format!("SQLite row read failed: {e}"), "", false))?
    {
        for (i, col) in table.columns.iter().enumerate() {
            let val: Option<String> = match r.get_ref_unwrap(i) {
                ValueRef::Null => None,
                ValueRef::Integer(v) => {
                    if col.pg_type == "BOOLEAN" {
                        Some(if v != 0 { "true" } else { "false" }.to_string())
                    } else {
                        Some(v.to_string())
                    }
                }
                ValueRef::Real(v) => {
                    if v.is_finite() {
                        Some(v.to_string())
                    } else {
                        None
                    }
                }
                ValueRef::Text(b) => {
                    let s = String::from_utf8_lossy(b).to_string();
                    if col.pg_type == "BOOLEAN" {
                        match s.trim().to_ascii_lowercase().as_str() {
                            "1" | "t" | "true" | "yes" => Some("true".to_string()),
                            "0" | "f" | "false" | "no" => Some("false".to_string()),
                            "" => None,
                            _ => Some(s),
                        }
                    } else {
                        Some(s)
                    }
                }
                ValueRef::Blob(b) => Some(hex_encode_pg_bytea(b)),
            };
            write_csv_field(writer, val.as_deref(), i == 0)?;
        }
        writer.write_all(b"\n").map_err(|e| PgkeelError::Copy {
            message: e.to_string(),
            fix_hint: "".to_string(),
        })?;
        count += 1;
    }
    Ok(count)
}

fn stream_mysql_table<W: Write>(source: &str, table: &TableSpec, writer: &mut W) -> Result<u64> {
    let (mut conn, _) = open_mysql(source)?;
    let cols_sql: Vec<String> = table
        .columns
        .iter()
        .map(|c| format!("`{}`", c.name.replace('`', "``")))
        .collect();
    let sql = format!(
        "SELECT {} FROM `{}`",
        cols_sql.join(", "),
        table.source_name.replace('`', "``")
    );

    let mut result = conn
        .query_iter(&sql)
        .map_err(|e| PgkeelError::source(format!("MySQL SELECT failed: {e}"), "", true))?;

    let mut count = 0u64;
    for row_res in result.by_ref() {
        let row =
            row_res.map_err(|e| PgkeelError::source(format!("MySQL row error: {e}"), "", true))?;
        let vals = row.unwrap();
        for (i, (v, col)) in vals.into_iter().zip(table.columns.iter()).enumerate() {
            let formatted = mysql_val_to_pg_str(v, &col.pg_type);
            write_csv_field(writer, formatted.as_deref(), i == 0)?;
        }
        writer.write_all(b"\n").map_err(|e| PgkeelError::Copy {
            message: e.to_string(),
            fix_hint: "".to_string(),
        })?;
        count += 1;
    }
    Ok(count)
}

fn mysql_val_to_pg_str(v: MysqlValue, pg_type: &str) -> Option<String> {
    match v {
        MysqlValue::NULL => None,
        MysqlValue::Int(i) => {
            if pg_type == "BOOLEAN" {
                Some(if i != 0 { "true" } else { "false" }.to_string())
            } else {
                Some(i.to_string())
            }
        }
        MysqlValue::UInt(u) => {
            if pg_type == "BOOLEAN" {
                Some(if u != 0 { "true" } else { "false" }.to_string())
            } else {
                Some(u.to_string())
            }
        }
        MysqlValue::Float(f) => f.is_finite().then(|| f.to_string()),
        MysqlValue::Double(f) => f.is_finite().then(|| f.to_string()),
        MysqlValue::Bytes(b) => {
            if pg_type == "BYTEA" {
                Some(hex_encode_pg_bytea(&b))
            } else if pg_type == "BOOLEAN" {
                if b.len() == 1 && (b[0] == 0 || b[0] == 1) {
                    Some(if b[0] == 1 { "true" } else { "false" }.to_string())
                } else {
                    let s = String::from_utf8_lossy(&b);
                    match s.trim() {
                        "1" | "true" | "TRUE" => Some("true".to_string()),
                        "0" | "false" | "FALSE" => Some("false".to_string()),
                        _ => Some(s.to_string()),
                    }
                }
            } else {
                let s = String::from_utf8_lossy(&b).to_string();
                // Sanitize infamous MySQL zero dates ("0000-00-00" / "0000-00-00 00:00:00") -> NULL!
                if (pg_type == "DATE" || pg_type == "TIMESTAMP" || pg_type == "TIMESTAMPTZ")
                    && s.starts_with("0000-00-00")
                {
                    None
                } else {
                    Some(s)
                }
            }
        }
        MysqlValue::Date(y, m, d, h, min, sec, micro) => {
            if y == 0 || m == 0 || d == 0 {
                None
            } else if pg_type == "DATE" {
                Some(format!("{y:04}-{m:02}-{d:02}"))
            } else if micro > 0 {
                Some(format!(
                    "{y:04}-{m:02}-{d:02} {h:02}:{min:02}:{sec:02}.{micro:06}"
                ))
            } else {
                Some(format!("{y:04}-{m:02}-{d:02} {h:02}:{min:02}:{sec:02}"))
            }
        }
        MysqlValue::Time(neg, days, h, min, sec, micro) => {
            let total_h = days * 24 + u32::from(h);
            let sign = if neg { "-" } else { "" };
            if micro > 0 {
                Some(format!("{sign}{total_h:02}:{min:02}:{sec:02}.{micro:06}"))
            } else {
                Some(format!("{sign}{total_h:02}:{min:02}:{sec:02}"))
            }
        }
    }
}

fn stream_csv_file<W: Write>(table: &TableSpec, writer: &mut W) -> Result<u64> {
    let path = table.source_path.as_deref().unwrap_or(&table.source_name);
    let delim = if path.to_ascii_lowercase().ends_with(".tsv") {
        b'\t'
    } else {
        b','
    };
    let mut rdr = csv::ReaderBuilder::new()
        .delimiter(delim)
        .flexible(true)
        .from_path(path)
        .map_err(|e| PgkeelError::io(e, path))?;
    let mut count = 0u64;
    for rec in rdr.records() {
        let rec = rec.map_err(|e| PgkeelError::source(format!("CSV error: {e}"), "", false))?;
        for i in 0..table.columns.len() {
            let raw = rec.get(i).unwrap_or("");
            let val = if raw.is_empty() || raw.eq_ignore_ascii_case("null") {
                None
            } else {
                Some(raw)
            };
            write_csv_field(writer, val, i == 0)?;
        }
        writer.write_all(b"\n").map_err(|e| PgkeelError::Copy {
            message: e.to_string(),
            fix_hint: "".to_string(),
        })?;
        count += 1;
    }
    Ok(count)
}

fn stream_jsonl_file<W: Write>(table: &TableSpec, writer: &mut W) -> Result<u64> {
    let path = table.source_path.as_deref().unwrap_or(&table.source_name);
    let file = File::open(path).map_err(|e| PgkeelError::io(e, path))?;
    let reader = BufReader::new(file);
    let mut count = 0u64;
    for line in reader.lines() {
        let line = line.map_err(|e| PgkeelError::io(e, path))?;
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let val: serde_json::Value = serde_json::from_str(trimmed)
            .map_err(|e| PgkeelError::source(format!("JSONL error: {e}"), "", false))?;
        let obj = val.as_object();
        for (i, col) in table.columns.iter().enumerate() {
            let cell = obj.and_then(|m| m.get(&col.name)).and_then(|v| match v {
                serde_json::Value::Null => None,
                serde_json::Value::String(s) => Some(s.clone()),
                other => Some(other.to_string()),
            });
            write_csv_field(writer, cell.as_deref(), i == 0)?;
        }
        writer.write_all(b"\n").map_err(|e| PgkeelError::Copy {
            message: e.to_string(),
            fix_hint: "".to_string(),
        })?;
        count += 1;
    }
    Ok(count)
}

fn stream_parquet_file<W: Write>(table: &TableSpec, writer: &mut W) -> Result<u64> {
    let path = table.source_path.as_deref().unwrap_or(&table.source_name);
    let file = File::open(path).map_err(|e| PgkeelError::io(e, path))?;
    let reader = SerializedFileReader::new(file)
        .map_err(|e| PgkeelError::source(format!("Parquet error: {e}"), "", false))?;
    let iter = reader
        .get_row_iter(None)
        .map_err(|e| PgkeelError::source(format!("Parquet iter error: {e}"), "", false))?;
    let mut count = 0u64;
    for row_res in iter {
        let rec = row_res
            .map_err(|e| PgkeelError::source(format!("Parquet row error: {e}"), "", false))?;
        for (i, (_, field)) in rec.get_column_iter().enumerate() {
            let cell = match field {
                ParquetField::Null => None,
                ParquetField::Bool(b) => Some(b.to_string()),
                ParquetField::Byte(v) => Some(v.to_string()),
                ParquetField::Short(v) => Some(v.to_string()),
                ParquetField::Int(v) => Some(v.to_string()),
                ParquetField::Long(v) => Some(v.to_string()),
                ParquetField::UByte(v) => Some(v.to_string()),
                ParquetField::UShort(v) => Some(v.to_string()),
                ParquetField::UInt(v) => Some(v.to_string()),
                ParquetField::ULong(v) => Some(v.to_string()),
                ParquetField::Float(v) => v.is_finite().then(|| v.to_string()),
                ParquetField::Double(v) => v.is_finite().then(|| v.to_string()),
                ParquetField::Str(s) => Some(s.clone()),
                other => Some(other.to_string()),
            };
            write_csv_field(writer, cell.as_deref(), i == 0)?;
        }
        writer.write_all(b"\n").map_err(|e| PgkeelError::Copy {
            message: e.to_string(),
            fix_hint: "".to_string(),
        })?;
        count += 1;
    }
    Ok(count)
}
