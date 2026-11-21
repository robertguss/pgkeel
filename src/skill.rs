use crate::error::{PgkeelError, Result};
use std::path::Path;

pub const SKILL_MD: &str = r#"---
name: pgkeel
description: Zero-Lisp, single-binary Rust pgloader replacement for migrating SQLite, MySQL/MariaDB, CSV, JSONL, and Parquet into PostgreSQL with DDL translation, parallel streaming COPY, post-load indexes & FKs, sequence reset, and row-count verification (DX + AX).
---

# pgkeel — Database-to-PostgreSQL Migration Agent Skill

## Identity & Safety Guarantees
- **Safe by default:** `--on-exists fail` refuses to overwrite existing PostgreSQL tables unless you explicitly pass `--on-exists truncate` or `--on-exists drop`.
- **Plan before migrating:** Always run `pgkeel plan <source> --format agent` (or `pgkeel migrate ... --dry-run`) first to review type mappings, warnings, and generated DDL.
- **Zero-Lisp / zero system drivers:** Native SQLite, MySQL/MariaDB, CSV, JSONL, Parquet, and PostgreSQL clients compiled into one binary.
- **Exit codes:** `0` = pass · `1` = verification mismatch or existing-table conflict · `2` = connection, I/O, or config error.

## Recommended Agent Workflow
1. **Preview DDL and type translations (zero writes):**
   ```bash
   pgkeel plan sqlite:///legacy.db --target-schema legacy --emit-sql plan.sql --format agent
   pgkeel plan mysql://user:pass@host:3306/app --target-schema app --format agent
   ```
2. **Run the phased migration (CREATE TABLE → parallel COPY → indexes → FKs → sequence reset → verify):**
   ```bash
   pgkeel migrate sqlite:///legacy.db "$DATABASE_URL" \
     --target-schema legacy \
     --workers 4 \
     --format agent
   ```
3. **Independently re-verify source vs. target row counts anytime:**
   ```bash
   pgkeel verify sqlite:///legacy.db "$DATABASE_URL" --target-schema legacy --format agent
   ```

## Command Matrix
| Command | Purpose | Key Flags |
|---|---|---|
| `pgkeel plan <source>` | Introspect source, map types/defaults, preview DDL & warnings | `--target-schema`, `--include`, `--exclude`, `--emit-sql`, `--preserve-case`, `--no-indexes`, `--no-fks` |
| `pgkeel migrate <source> <pg_url>` | Full phased migration into PostgreSQL + post-load verification | `--target-schema`, `--on-exists fail\|truncate\|drop`, `--workers`, `--dry-run`, `--no-indexes`, `--no-fks`, `--no-verify` |
| `pgkeel verify <source> <pg_url>` | Compare source vs. target PostgreSQL row counts per table | `--target-schema`, `--include`, `--exclude` |
| `pgkeel skill` | Print or install this `SKILL.md` | `--install <dir>` |
"#;

pub fn install_skill(dir: &Path) -> Result<String> {
    let target_dir = dir.join("pgkeel");
    std::fs::create_dir_all(&target_dir)
        .map_err(|e| PgkeelError::io(e, &target_dir.display().to_string()))?;
    let target_file = target_dir.join("SKILL.md");
    std::fs::write(&target_file, SKILL_MD)
        .map_err(|e| PgkeelError::io(e, &target_file.display().to_string()))?;
    Ok(target_file.display().to_string())
}
