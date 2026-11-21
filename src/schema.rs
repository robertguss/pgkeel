use serde::Serialize;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum SourceKind {
    Sqlite,
    Mysql,
    Csv,
    Jsonl,
    Parquet,
    Directory,
}

#[derive(Debug, Clone, Serialize)]
pub struct ColumnSpec {
    pub name: String,
    pub pg_name: String,
    pub source_type: String,
    pub pg_type: String,
    pub nullable: bool,
    pub auto_increment: bool,
    pub default_sql: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct IndexSpec {
    pub name: String,
    pub columns: Vec<String>,
    pub unique: bool,
}

#[derive(Debug, Clone, Serialize)]
pub struct FkSpec {
    pub name: String,
    pub columns: Vec<String>,
    pub ref_table: String,
    pub ref_columns: Vec<String>,
    pub on_delete: Option<String>,
    pub on_update: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct TableSpec {
    pub source_name: String,
    pub pg_name: String,
    pub source_path: Option<String>, // Used for file/directory sources
    pub row_count: i64,
    pub columns: Vec<ColumnSpec>,
    pub primary_key: Vec<String>,
    pub indexes: Vec<IndexSpec>,
    pub foreign_keys: Vec<FkSpec>,
}

#[derive(Debug, Clone, Serialize)]
pub struct MigrationWarning {
    pub table: String,
    pub column: Option<String>,
    pub message: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct SourceSchema {
    pub source_kind: SourceKind,
    pub source_label: String,
    pub tables: Vec<TableSpec>,
    pub warnings: Vec<MigrationWarning>,
}

#[derive(Debug, Clone, Serialize)]
pub struct MigrationPlan {
    pub source_kind: SourceKind,
    pub source_label: String,
    pub target_schema: String,
    pub table_count: usize,
    pub total_source_rows: i64,
    pub index_count: usize,
    pub fk_count: usize,
    pub identity_sequence_count: usize,
    pub warnings: Vec<MigrationWarning>,
    pub tables: Vec<TableSpec>,
    pub pre_load_ddl: Vec<String>,
    pub post_load_indexes: Vec<String>,
    pub post_load_fks: Vec<String>,
    pub sequence_resets: Vec<String>,
}

pub fn normalize_ident(name: &str, preserve_case: bool) -> String {
    let trimmed = name.trim();
    if preserve_case {
        trimmed.to_string()
    } else {
        trimmed.to_ascii_lowercase()
    }
}

pub fn quote_pg(ident: &str) -> String {
    format!("\"{}\"", ident.replace('"', "\"\""))
}

/// Map a SQLite column declaration to a safe PostgreSQL type.
pub fn map_sqlite_type(
    raw: &str,
    is_single_int_pk: bool,
    warnings: &mut Vec<MigrationWarning>,
    table: &str,
    col: &str,
) -> (String, bool) {
    let up = raw.trim().to_ascii_uppercase();
    if is_single_int_pk && (up == "INTEGER" || up == "INT" || up == "BIGINT" || up.is_empty()) {
        return ("BIGINT".to_string(), true);
    }
    if up.contains("BOOL") {
        return ("BOOLEAN".to_string(), false);
    }
    if up.contains("INT") {
        // SQLite stores up to 64-bit signed ints in any INT column — map to BIGINT to avoid overflow.
        return ("BIGINT".to_string(), false);
    }
    if up.contains("BLOB") || up.contains("BINARY") {
        return ("BYTEA".to_string(), false);
    }
    if up.contains("REAL") || up.contains("FLOA") || up.contains("DOUB") {
        return ("DOUBLE PRECISION".to_string(), false);
    }
    if up.contains("DEC") || up.contains("NUM") {
        return ("NUMERIC".to_string(), false);
    }
    if up == "DATE" {
        return ("DATE".to_string(), false);
    }
    if up.contains("DATETIME") || up.contains("TIMESTAMP") {
        return ("TIMESTAMP".to_string(), false);
    }
    if up.contains("JSON") {
        return ("JSONB".to_string(), false);
    }
    if up.is_empty() || up.contains("CHAR") || up.contains("CLOB") || up.contains("TEXT") {
        return ("TEXT".to_string(), false);
    }
    warnings.push(MigrationWarning {
        table: table.to_string(),
        column: Some(col.to_string()),
        message: format!("Unrecognized SQLite type `{raw}` mapped safely to TEXT."),
    });
    ("TEXT".to_string(), false)
}

/// Map a MySQL / MariaDB column type (`COLUMN_TYPE` + `EXTRA`) to PostgreSQL.
pub fn map_mysql_type(
    column_type: &str,
    extra: &str,
    warnings: &mut Vec<MigrationWarning>,
    table: &str,
    col: &str,
) -> (String, bool) {
    let raw = column_type.trim();
    let lower = raw.to_ascii_lowercase();
    let unsigned = lower.contains("unsigned");
    let auto_inc = extra.to_ascii_lowercase().contains("auto_increment");

    let base = lower
        .split(|c: char| c == '(' || c.is_whitespace())
        .next()
        .unwrap_or("");

    let pg = match base {
        "tinyint" => {
            if lower.starts_with("tinyint(1)") {
                "BOOLEAN".to_string()
            } else {
                "SMALLINT".to_string()
            }
        }
        "bit" => {
            if lower.starts_with("bit(1)") {
                "BOOLEAN".to_string()
            } else {
                "BYTEA".to_string()
            }
        }
        "bool" | "boolean" => "BOOLEAN".to_string(),
        "smallint" => {
            if unsigned {
                "INTEGER".to_string()
            } else {
                "SMALLINT".to_string()
            }
        }
        "mediumint" => "INTEGER".to_string(),
        "int" | "integer" => {
            if unsigned {
                "BIGINT".to_string()
            } else {
                "INTEGER".to_string()
            }
        }
        "bigint" => {
            if unsigned && !auto_inc {
                "NUMERIC(20,0)".to_string()
            } else {
                "BIGINT".to_string()
            }
        }
        "float" => "REAL".to_string(),
        "double" | "real" => "DOUBLE PRECISION".to_string(),
        "decimal" | "numeric" => {
            if let Some(params) = extract_parens(&lower) {
                format!("NUMERIC({params})")
            } else {
                "NUMERIC".to_string()
            }
        }
        "char" => {
            if let Some(params) = extract_parens(&lower) {
                format!("CHAR({params})")
            } else {
                "TEXT".to_string()
            }
        }
        "varchar" => {
            if let Some(params) = extract_parens(&lower) {
                format!("VARCHAR({params})")
            } else {
                "TEXT".to_string()
            }
        }
        "tinytext" | "text" | "mediumtext" | "longtext" => "TEXT".to_string(),
        "json" => "JSONB".to_string(),
        "binary" | "varbinary" | "tinyblob" | "blob" | "mediumblob" | "longblob" => {
            "BYTEA".to_string()
        }
        "date" => "DATE".to_string(),
        "time" => "TIME".to_string(),
        "datetime" => "TIMESTAMP".to_string(),
        "timestamp" => "TIMESTAMPTZ".to_string(),
        "year" => "SMALLINT".to_string(),
        "enum" | "set" => {
            warnings.push(MigrationWarning {
                table: table.to_string(),
                column: Some(col.to_string()),
                message: format!(
                    "MySQL `{raw}` mapped to TEXT (consider adding a CHECK constraint)."
                ),
            });
            "TEXT".to_string()
        }
        _ => {
            warnings.push(MigrationWarning {
                table: table.to_string(),
                column: Some(col.to_string()),
                message: format!("Unrecognized MySQL type `{raw}` mapped safely to TEXT."),
            });
            "TEXT".to_string()
        }
    };

    if extra.to_ascii_lowercase().contains("on update") {
        warnings.push(MigrationWarning {
            table: table.to_string(),
            column: Some(col.to_string()),
            message: "MySQL `ON UPDATE CURRENT_TIMESTAMP` omitted; add a Postgres trigger if auto-touching timestamps is needed.".to_string(),
        });
    }

    (pg, auto_inc)
}

/// Translate common SQLite/MySQL default expressions into valid PostgreSQL defaults.
pub fn translate_default(
    raw_default: Option<&str>,
    pg_type: &str,
    auto_increment: bool,
) -> Option<String> {
    if auto_increment {
        return None;
    }
    let d = raw_default?.trim();
    if d.is_empty() || d.eq_ignore_ascii_case("null") {
        return None;
    }
    let up = d.to_ascii_uppercase();
    if up == "CURRENT_TIMESTAMP"
        || up == "CURRENT_TIMESTAMP()"
        || up == "NOW()"
        || up.contains("DATETIME('NOW')")
        || up == "0000-00-00 00:00:00"
    {
        if up == "0000-00-00 00:00:00" {
            return None;
        }
        return Some("CURRENT_TIMESTAMP".to_string());
    }
    if up == "CURRENT_DATE" || up.contains("DATE('NOW')") {
        return Some("CURRENT_DATE".to_string());
    }
    if pg_type == "BOOLEAN" {
        let stripped = d.trim_matches('\'');
        if stripped == "0" || stripped.eq_ignore_ascii_case("false") || stripped == "b'0'" {
            return Some("FALSE".to_string());
        }
        if stripped == "1" || stripped.eq_ignore_ascii_case("true") || stripped == "b'1'" {
            return Some("TRUE".to_string());
        }
    }
    // Numeric literal
    if d.parse::<f64>().is_ok() {
        return Some(d.to_string());
    }
    // Already single-quoted literal
    if d.starts_with('\'') && d.ends_with('\'') && d.len() >= 2 {
        return Some(d.to_string());
    }
    // Simple plain string default from MySQL information_schema.COLUMN_DEFAULT
    if !d.contains('(') && !d.contains(')') && !d.contains(';') {
        return Some(format!("'{}'", d.replace('\'', "''")));
    }
    None
}

fn extract_parens(s: &str) -> Option<String> {
    let start = s.find('(')?;
    let end = s[start + 1..].find(')')? + start + 1;
    let inner = s[start + 1..end].trim();
    if inner
        .chars()
        .all(|c| c.is_ascii_digit() || c == ',' || c == ' ')
        && !inner.is_empty()
    {
        Some(inner.to_string())
    } else {
        None
    }
}

pub fn build_migration_plan(
    schema: &SourceSchema,
    target_schema: &str,
    include_indexes: bool,
    include_fks: bool,
) -> MigrationPlan {
    let q_schema = quote_pg(target_schema);
    let mut pre_load_ddl = Vec::new();
    let mut post_load_indexes = Vec::new();
    let mut post_load_fks = Vec::new();
    let mut sequence_resets = Vec::new();

    pre_load_ddl.push(format!("CREATE SCHEMA IF NOT EXISTS {q_schema};"));

    let mut total_source_rows = 0i64;
    let migrated_table_names: std::collections::HashSet<&str> =
        schema.tables.iter().map(|t| t.pg_name.as_str()).collect();

    for tbl in &schema.tables {
        total_source_rows += tbl.row_count;
        let q_tbl = format!("{q_schema}.{}", quote_pg(&tbl.pg_name));

        let mut col_defs = Vec::with_capacity(tbl.columns.len() + 1);
        for c in &tbl.columns {
            let mut def = format!("  {} {}", quote_pg(&c.pg_name), c.pg_type);
            if c.auto_increment && matches!(c.pg_type.as_str(), "SMALLINT" | "INTEGER" | "BIGINT") {
                def.push_str(" GENERATED BY DEFAULT AS IDENTITY");
                sequence_resets.push(format!(
                    "SELECT setval(pg_get_serial_sequence('{}.{}', '{}'), COALESCE((SELECT MAX({}) FROM {}), 1), (SELECT MAX({}) IS NOT NULL FROM {}));",
                    target_schema.replace('\'', "''"),
                    tbl.pg_name.replace('\'', "''"),
                    c.pg_name.replace('\'', "''"),
                    quote_pg(&c.pg_name),
                    q_tbl,
                    quote_pg(&c.pg_name),
                    q_tbl
                ));
            }
            if !c.nullable {
                def.push_str(" NOT NULL");
            }
            if let Some(d) = &c.default_sql {
                def.push_str(&format!(" DEFAULT {d}"));
            }
            col_defs.push(def);
        }

        if !tbl.primary_key.is_empty() {
            let pk_cols: Vec<String> = tbl.primary_key.iter().map(|c| quote_pg(c)).collect();
            col_defs.push(format!("  PRIMARY KEY ({})", pk_cols.join(", ")));
        }

        pre_load_ddl.push(format!(
            "CREATE TABLE {q_tbl} (\n{}\n);",
            col_defs.join(",\n")
        ));

        if include_indexes {
            for (idx_i, idx) in tbl.indexes.iter().enumerate() {
                if idx.columns.is_empty() || idx.columns == tbl.primary_key {
                    continue;
                }
                let uniq = if idx.unique { "UNIQUE " } else { "" };
                let safe_idx_name = format!(
                    "idx_{}_{}_{}",
                    tbl.pg_name,
                    idx.name
                        .replace(|c: char| !c.is_ascii_alphanumeric() && c != '_', "_"),
                    idx_i
                );
                let cols: Vec<String> = idx.columns.iter().map(|c| quote_pg(c)).collect();
                post_load_indexes.push(format!(
                    "CREATE {uniq}INDEX IF NOT EXISTS {} ON {q_tbl} ({});",
                    quote_pg(&safe_idx_name),
                    cols.join(", ")
                ));
            }
        }

        if include_fks {
            for (fk_i, fk) in tbl.foreign_keys.iter().enumerate() {
                if !migrated_table_names.contains(fk.ref_table.as_str()) {
                    continue;
                }
                let cname = format!(
                    "fk_{}_{}_{}",
                    tbl.pg_name,
                    fk.name
                        .replace(|c: char| !c.is_ascii_alphanumeric() && c != '_', "_"),
                    fk_i
                );
                let cols: Vec<String> = fk.columns.iter().map(|c| quote_pg(c)).collect();
                let rcols: Vec<String> = fk.ref_columns.iter().map(|c| quote_pg(c)).collect();
                let mut stmt = format!(
                    "ALTER TABLE {q_tbl} ADD CONSTRAINT {} FOREIGN KEY ({}) REFERENCES {q_schema}.{} ({})",
                    quote_pg(&cname),
                    cols.join(", "),
                    quote_pg(&fk.ref_table),
                    rcols.join(", ")
                );
                if let Some(od) = &fk.on_delete
                    && is_valid_fk_action(od)
                {
                    stmt.push_str(&format!(" ON DELETE {od}"));
                }
                if let Some(ou) = &fk.on_update
                    && is_valid_fk_action(ou)
                {
                    stmt.push_str(&format!(" ON UPDATE {ou}"));
                }
                stmt.push(';');
                post_load_fks.push(stmt);
            }
        }
    }

    MigrationPlan {
        source_kind: schema.source_kind,
        source_label: schema.source_label.clone(),
        target_schema: target_schema.to_string(),
        table_count: schema.tables.len(),
        total_source_rows,
        index_count: post_load_indexes.len(),
        fk_count: post_load_fks.len(),
        identity_sequence_count: sequence_resets.len(),
        warnings: schema.warnings.clone(),
        tables: schema.tables.clone(),
        pre_load_ddl,
        post_load_indexes,
        post_load_fks,
        sequence_resets,
    }
}

pub fn render_plan_sql(plan: &MigrationPlan) -> String {
    let mut out = String::new();
    out.push_str(&format!(
        "-- Generated by pgkeel ({:?}: {})\n-- Target schema: {}\n\n",
        plan.source_kind, plan.source_label, plan.target_schema
    ));
    out.push_str("-- Phase 1: Schema & Tables (without secondary indexes/FKs for fast COPY)\n");
    for s in &plan.pre_load_ddl {
        out.push_str(s);
        out.push_str("\n\n");
    }
    if !plan.post_load_indexes.is_empty() {
        out.push_str("-- Phase 3: Post-Load Indexes\n");
        for s in &plan.post_load_indexes {
            out.push_str(s);
            out.push('\n');
        }
        out.push('\n');
    }
    if !plan.post_load_fks.is_empty() {
        out.push_str("-- Phase 4: Post-Load Foreign Keys\n");
        for s in &plan.post_load_fks {
            out.push_str(s);
            out.push('\n');
        }
        out.push('\n');
    }
    if !plan.sequence_resets.is_empty() {
        out.push_str("-- Phase 5: Identity Sequence Resets\n");
        for s in &plan.sequence_resets {
            out.push_str(s);
            out.push('\n');
        }
    }
    out
}

fn is_valid_fk_action(a: &str) -> bool {
    matches!(
        a.to_ascii_uppercase().as_str(),
        "NO ACTION" | "RESTRICT" | "CASCADE" | "SET NULL" | "SET DEFAULT"
    )
}
