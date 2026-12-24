use std::collections::{BTreeMap, HashSet};
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use async_trait::async_trait;
use datafusion::sql::sqlparser::ast::{
    AlterTableOperation, ColumnOption, ObjectType, Statement,
};
use datafusion::sql::sqlparser::dialect::GenericDialect;
use datafusion::sql::sqlparser::parser::Parser;
use serde::{Deserialize, Serialize};
use slfdb_core::{Key, KeyPrefix, KeyPrefixFilter, PeerId, RecordValue, ValueOrTombstone};
use slfdb_store::KvStore;

use crate::catalog::{
    eval_literal_default_expr, map_sql_data_type, normalize_ident, normalize_object_name,
    parse_create_table_options,
};
use crate::engine::SlfdbSqlEngine;
use crate::error::{SqlError, SqlResult};

/// Node-local key prefix storing applied migration ledger records.
/// Strictly `locl:` so every peer runs its own `local_ddl` and never syncs migration history over the wire.
pub const LOCAL_MIGRATIONS_PREFIX: &str = "locl:sql/migrations/";

const MIGRATOR_PARSER_RECURSION_LIMIT: usize = 64;

/// Async idempotent data-migration / backfill hook executed after a migration's DDL & local DDL succeed.
#[async_trait]
pub trait MigrationHook<P: PeerId>: Send + Sync {
    async fn run(&self, engine: &SlfdbSqlEngine<P>) -> SqlResult<()>;
}

struct ClosureHook<F>(F);

#[async_trait]
impl<P, F, Fut> MigrationHook<P> for ClosureHook<F>
where
    P: PeerId,
    F: Fn(&SlfdbSqlEngine<P>) -> Fut + Send + Sync,
    Fut: Future<Output = SqlResult<()>> + Send,
{
    async fn run(&self, engine: &SlfdbSqlEngine<P>) -> SqlResult<()> {
        (self.0)(engine).await
    }
}

/// Persisted node-local ledger entry for a single applied migration.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AppliedMigration {
    pub version: u64,
    pub name: String,
    pub checksum_blake3: String,
    pub applied_at_ms: u64,
}

/// Structured result returned by [`SlfdbMigrator::run`].
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct MigrationReport {
    /// Versions newly applied during this run (in ascending order).
    pub applied: Vec<u64>,
    /// Versions already recorded in the node-local ledger and skipped after checksum verification.
    pub skipped: Vec<u64>,
    /// Highest migration version currently applied on this node (0 if none applied).
    pub current_version: u64,
}

/// Definition of a single schema & optional data migration step.
pub struct Migration<P: PeerId> {
    pub version: u64,
    pub name: String,
    pub ddl: Vec<String>,
    pub local_ddl: Vec<String>,
    pub allow_destructive: bool,
    pub backfill: Option<Arc<dyn MigrationHook<P>>>,
}

impl<P: PeerId> Clone for Migration<P> {
    fn clone(&self) -> Self {
        Self {
            version: self.version,
            name: self.name.clone(),
            ddl: self.ddl.clone(),
            local_ddl: self.local_ddl.clone(),
            allow_destructive: self.allow_destructive,
            backfill: self.backfill.clone(),
        }
    }
}

impl<P: PeerId> std::fmt::Debug for Migration<P> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Migration")
            .field("version", &self.version)
            .field("name", &self.name)
            .field("ddl", &self.ddl)
            .field("local_ddl", &self.local_ddl)
            .field("allow_destructive", &self.allow_destructive)
            .field("has_backfill", &self.backfill.is_some())
            .finish()
    }
}

impl<P: PeerId> Migration<P> {
    /// Start building a migration with a strictly positive version and human-readable name.
    pub fn new(version: u64, name: impl Into<String>) -> Self {
        Self {
            version,
            name: name.into(),
            ddl: Vec::new(),
            local_ddl: Vec::new(),
            allow_destructive: false,
            backfill: None,
        }
    }

    /// Append a single synced/shared DDL statement (must be idempotent).
    pub fn ddl(mut self, sql: impl Into<String>) -> Self {
        self.ddl.push(sql.into());
        self
    }

    /// Append multiple synced/shared DDL statements.
    pub fn ddls<I, S>(mut self, stmts: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.ddl.extend(stmts.into_iter().map(Into::into));
        self
    }

    /// Append a single node-local DDL statement (secondary indexes or `LOCL`/`MEMO` tables).
    pub fn local_ddl(mut self, sql: impl Into<String>) -> Self {
        self.local_ddl.push(sql.into());
        self
    }

    /// Append multiple node-local DDL statements.
    pub fn local_ddls<I, S>(mut self, stmts: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.local_ddl.extend(stmts.into_iter().map(Into::into));
        self
    }

    /// Explicitly opt in to destructive DDL (`DROP TABLE`, `DROP COLUMN`, `RENAME`) for this
    /// migration only; the engine's destructive DDL setting is restored immediately afterward.
    pub fn allow_destructive(mut self, allow: bool) -> Self {
        self.allow_destructive = allow;
        self
    }

    /// Attach an async closure as an idempotent data backfill / transition hook.
    pub fn backfill<F, Fut>(mut self, f: F) -> Self
    where
        F: Fn(&SlfdbSqlEngine<P>) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = SqlResult<()>> + Send + 'static,
    {
        self.backfill = Some(Arc::new(ClosureHook(f)));
        self
    }

    /// Attach a boxed-future closure as an idempotent data backfill hook (ergonomic when borrowing `engine`).
    pub fn backfill_fn<F>(mut self, f: F) -> Self
    where
        F: for<'a> Fn(&'a SlfdbSqlEngine<P>) -> Pin<Box<dyn Future<Output = SqlResult<()>> + Send + 'a>>
            + Send
            + Sync
            + 'static,
    {
        struct BoxedClosureHook<F>(F);
        #[async_trait]
        impl<P, F> MigrationHook<P> for BoxedClosureHook<F>
        where
            P: PeerId,
            F: for<'a> Fn(
                    &'a SlfdbSqlEngine<P>,
                ) -> Pin<Box<dyn Future<Output = SqlResult<()>> + Send + 'a>>
                + Send
                + Sync,
        {
            async fn run(&self, engine: &SlfdbSqlEngine<P>) -> SqlResult<()> {
                (self.0)(engine).await
            }
        }
        self.backfill = Some(Arc::new(BoxedClosureHook(f)));
        self
    }

    /// Attach a custom [`MigrationHook`] implementation.
    pub fn backfill_hook(mut self, hook: Arc<dyn MigrationHook<P>>) -> Self {
        self.backfill = Some(hook);
        self
    }

    /// Deterministic BLAKE3 hex checksum over canonical `(version, name, ddl, local_ddl, allow_destructive)`.
    pub fn checksum_blake3(&self) -> String {
        compute_migration_checksum(
            self.version,
            &self.name,
            &self.ddl,
            &self.local_ddl,
            self.allow_destructive,
        )
    }
}

/// Canonical BLAKE3 checksum for tamper detection across runs and restarts.
pub fn compute_migration_checksum(
    version: u64,
    name: &str,
    ddl: &[String],
    local_ddl: &[String],
    allow_destructive: bool,
) -> String {
    let mut hasher = blake3::Hasher::new();
    hasher.update(b"slfdb-sql-migration-v1:");
    hasher.update(&version.to_be_bytes());
    hash_len_prefixed(&mut hasher, name.as_bytes());
    hasher.update(&(ddl.len() as u64).to_be_bytes());
    for stmt in ddl {
        hash_len_prefixed(&mut hasher, stmt.trim().as_bytes());
    }
    hasher.update(&(local_ddl.len() as u64).to_be_bytes());
    for stmt in local_ddl {
        hash_len_prefixed(&mut hasher, stmt.trim().as_bytes());
    }
    hasher.update(&[u8::from(allow_destructive)]);
    hasher.finalize().to_hex().to_string()
}

fn hash_len_prefixed(hasher: &mut blake3::Hasher, bytes: &[u8]) {
    hasher.update(&(bytes.len() as u64).to_be_bytes());
    hasher.update(bytes);
}

/// Deterministic node-local ledger key `locl:sql/migrations/<16-char-hex-version>`.
pub fn migration_ledger_key(version: u64) -> Key {
    Key::new(KeyPrefix::Locl, format!("sql/migrations/{version:016x}"))
        .expect("valid migration ledger key")
}

/// P2P-safe idempotent schema & data migration engine backed by a node-local `locl:` ledger.
pub struct SlfdbMigrator<P: PeerId> {
    migrations: Vec<Migration<P>>,
}

impl<P: PeerId> Default for SlfdbMigrator<P> {
    fn default() -> Self {
        Self::new()
    }
}

impl<P: PeerId> Clone for SlfdbMigrator<P> {
    fn clone(&self) -> Self {
        Self {
            migrations: self.migrations.clone(),
        }
    }
}

impl<P: PeerId> std::fmt::Debug for SlfdbMigrator<P> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SlfdbMigrator")
            .field("migrations", &self.migrations)
            .finish()
    }
}

impl<P: PeerId> SlfdbMigrator<P> {
    pub fn new() -> Self {
        Self {
            migrations: Vec::new(),
        }
    }

    /// Register a [`Migration`].
    pub fn add(mut self, migration: Migration<P>) -> Self {
        self.migrations.push(migration);
        self
    }

    /// Register a [`Migration`], overriding or setting its `version` to `version`.
    pub fn migration(mut self, version: u64, mut migration: Migration<P>) -> Self {
        migration.version = version;
        self.migrations.push(migration);
        self
    }

    /// Access registered migrations in registration order.
    pub fn migrations(&self) -> &[Migration<P>] {
        &self.migrations
    }

    /// Static pre-flight validation of all registered migrations.
    ///
    /// Enforces:
    /// - Strictly positive, unique, strictly increasing versions (in registration order).
    /// - Non-empty migration name.
    /// - Every SQL string in `ddl` and `local_ddl` parses cleanly via `sqlparser` and contains
    ///   only allowed DDL statements (no DML like `INSERT`/`UPDATE`/`DELETE`/`SELECT`).
    /// - `ddl` statements target synced/shared tables, are idempotent (`IF NOT EXISTS` / `IF EXISTS`),
    ///   `ADD COLUMN` is nullable or provides a valid literal `DEFAULT`, and destructive DDL
    ///   requires `allow_destructive == true`.
    /// - `local_ddl` statements target only local objects (`CREATE INDEX IF NOT EXISTS`,
    ///   `DROP INDEX IF EXISTS`, or `LOCL`/`MEMO` tables).
    pub fn validate(&self) -> SqlResult<()> {
        let mut seen_versions = HashSet::with_capacity(self.migrations.len());
        let mut prev_version: u64 = 0;
        let mut known_local_tables: HashSet<String> = HashSet::new();
        let mut known_synced_tables: HashSet<String> = HashSet::new();

        for m in &self.migrations {
            if m.version == 0 {
                return Err(SqlError::InvalidMigration(format!(
                    "migration '{}' has invalid version 0 (versions must be >= 1)",
                    m.name
                )));
            }
            if !seen_versions.insert(m.version) {
                return Err(SqlError::InvalidMigration(format!(
                    "duplicate migration version {}",
                    m.version
                )));
            }
            if m.version <= prev_version {
                return Err(SqlError::InvalidMigration(format!(
                    "migrations must be registered in strictly increasing version order: v{} followed v{}",
                    m.version, prev_version
                )));
            }
            prev_version = m.version;

            if m.name.trim().is_empty() {
                return Err(SqlError::InvalidMigration(format!(
                    "migration v{} must have a non-empty name",
                    m.version
                )));
            }

            for raw_sql in &m.ddl {
                let stmts = parse_migration_sql(m.version, &m.name, "ddl", raw_sql)?;
                for stmt in &stmts {
                    validate_synced_ddl_stmt(
                        m.version,
                        &m.name,
                        m.allow_destructive,
                        stmt,
                        &mut known_synced_tables,
                        &known_local_tables,
                    )?;
                }
            }

            for raw_sql in &m.local_ddl {
                let stmts = parse_migration_sql(m.version, &m.name, "local_ddl", raw_sql)?;
                for stmt in &stmts {
                    validate_local_ddl_stmt(
                        m.version,
                        &m.name,
                        stmt,
                        &mut known_local_tables,
                        &known_synced_tables,
                    )?;
                }
            }
        }

        Ok(())
    }

    /// Inspect all applied migrations recorded in this node's `locl:` ledger, sorted by ascending version.
    pub fn status(&self, engine: &SlfdbSqlEngine<P>) -> SqlResult<Vec<AppliedMigration>> {
        load_applied_migrations(engine.store())
    }

    /// Validate all migrations, verify checksums of every previously applied migration, and execute
    /// pending migrations in ascending version order.
    pub async fn run(&self, engine: &SlfdbSqlEngine<P>) -> SqlResult<MigrationReport> {
        self.validate()?;

        let applied_list = load_applied_migrations(engine.store())?;
        let applied_map: BTreeMap<u64, AppliedMigration> = applied_list
            .into_iter()
            .map(|rec| (rec.version, rec))
            .collect();

        // Fail fast on any checksum tamper BEFORE executing any new migration.
        for m in &self.migrations {
            if let Some(existing) = applied_map.get(&m.version) {
                let actual = m.checksum_blake3();
                if existing.checksum_blake3 != actual {
                    return Err(SqlError::MigrationChecksumMismatch {
                        version: m.version,
                        name: m.name.clone(),
                        expected: existing.checksum_blake3.clone(),
                        actual,
                    });
                }
            }
        }

        let mut report = MigrationReport {
            applied: Vec::new(),
            skipped: Vec::new(),
            current_version: applied_map.keys().next_back().copied().unwrap_or(0),
        };

        for m in &self.migrations {
            if applied_map.contains_key(&m.version) {
                report.skipped.push(m.version);
                continue;
            }

            let checksum = m.checksum_blake3();
            execute_single_migration(engine, m).await?;

            // Record in node-local ledger ONLY after ddl, local_ddl, and backfill all succeed.
            let applied_at_ms = engine.store().clock().local_now_ms();
            let entry = AppliedMigration {
                version: m.version,
                name: m.name.clone(),
                checksum_blake3: checksum,
                applied_at_ms,
            };
            persist_applied_migration(engine.store(), &entry).await?;

            report.applied.push(m.version);
            if m.version > report.current_version {
                report.current_version = m.version;
            }
        }

        Ok(report)
    }
}

async fn execute_single_migration<P: PeerId>(
    engine: &SlfdbSqlEngine<P>,
    m: &Migration<P>,
) -> SqlResult<()> {
    // Execute DDL & local_ddl in a dedicated session so allow_destructive is strictly scoped
    // to this migration and cannot leak to concurrent sessions or persist on failure.
    let mut sess = engine.session();
    if m.allow_destructive {
        sess.set_allow_destructive_ddl(true);
    }

    for sql in &m.ddl {
        sess.execute(sql).await?;
    }

    for sql in &m.local_ddl {
        sess.execute(sql).await?;
    }

    // Drop the DDL session before running the backfill hook so no session override lingers.
    drop(sess);

    if let Some(ref hook) = m.backfill {
        hook.run(engine).await?;
    }

    Ok(())
}

fn parse_migration_sql(
    version: u64,
    name: &str,
    section: &str,
    raw_sql: &str,
) -> SqlResult<Vec<Statement>> {
    let trimmed = raw_sql.trim();
    if trimmed.is_empty() {
        return Err(SqlError::InvalidMigration(format!(
            "migration v{version} ('{name}') contains an empty SQL entry in {section}"
        )));
    }
    let dialect = GenericDialect {};
    let stmts = Parser::new(&dialect)
        .with_recursion_limit(MIGRATOR_PARSER_RECURSION_LIMIT)
        .try_with_sql(trimmed)
        .map_err(|e| {
            SqlError::InvalidMigration(format!(
                "migration v{version} ('{name}') failed to parse {section} SQL '{trimmed}': {e}"
            ))
        })?
        .parse_statements()
        .map_err(|e| {
            SqlError::InvalidMigration(format!(
                "migration v{version} ('{name}') failed to parse {section} SQL '{trimmed}': {e}"
            ))
        })?;
    if stmts.is_empty() {
        return Err(SqlError::InvalidMigration(format!(
            "migration v{version} ('{name}') has no SQL statements in {section}: '{trimmed}'"
        )));
    }
    Ok(stmts)
}

fn validate_synced_ddl_stmt(
    version: u64,
    name: &str,
    allow_destructive: bool,
    stmt: &Statement,
    known_synced_tables: &mut HashSet<String>,
    known_local_tables: &HashSet<String>,
) -> SqlResult<()> {
    match stmt {
        Statement::CreateTable(ct) => {
            if !ct.if_not_exists {
                return Err(SqlError::InvalidMigration(format!(
                    "migration v{version} ('{name}') synced ddl CREATE TABLE must use IF NOT EXISTS"
                )));
            }
            let (table_type, _) = parse_create_table_options(&ct.table_options).map_err(|e| {
                SqlError::InvalidMigration(format!(
                    "migration v{version} ('{name}') invalid CREATE TABLE options: {e}"
                ))
            })?;
            if !table_type.is_synced() {
                return Err(SqlError::InvalidMigration(format!(
                    "migration v{version} ('{name}') places {table_type} table in synced ddl; move LOCL/MEMO tables to local_ddl"
                )));
            }
            let tbl = normalize_object_name(&ct.name).map_err(|e| {
                SqlError::InvalidMigration(format!(
                    "migration v{version} ('{name}') invalid table name: {e}"
                ))
            })?;
            known_synced_tables.insert(tbl);
            Ok(())
        }
        Statement::AlterTable(at) => {
            let tbl = normalize_object_name(&at.name).map_err(|e| {
                SqlError::InvalidMigration(format!(
                    "migration v{version} ('{name}') invalid ALTER TABLE name: {e}"
                ))
            })?;
            if known_local_tables.contains(&tbl) {
                return Err(SqlError::InvalidMigration(format!(
                    "migration v{version} ('{name}') alters local table '{tbl}' in synced ddl; move it to local_ddl"
                )));
            }
            for op in &at.operations {
                match op {
                    AlterTableOperation::AddColumn {
                        if_not_exists,
                        column_def,
                        ..
                    } => {
                        if !*if_not_exists {
                            return Err(SqlError::InvalidMigration(format!(
                                "migration v{version} ('{name}') ALTER TABLE ADD COLUMN must use IF NOT EXISTS"
                            )));
                        }
                        validate_add_column_p2p_safe(version, name, column_def)?;
                    }
                    AlterTableOperation::DropColumn { if_exists, .. } => {
                        if !allow_destructive {
                            return Err(SqlError::InvalidMigration(format!(
                                "migration v{version} ('{name}') contains destructive ALTER TABLE DROP COLUMN without allow_destructive(true)"
                            )));
                        }
                        if !*if_exists {
                            return Err(SqlError::InvalidMigration(format!(
                                "migration v{version} ('{name}') ALTER TABLE DROP COLUMN must use IF EXISTS for idempotency"
                            )));
                        }
                    }
                    AlterTableOperation::RenameColumn { .. } => {
                        if !allow_destructive {
                            return Err(SqlError::InvalidMigration(format!(
                                "migration v{version} ('{name}') contains destructive ALTER TABLE RENAME COLUMN without allow_destructive(true)"
                            )));
                        }
                    }
                    AlterTableOperation::RenameTable { .. } => {
                        if !allow_destructive {
                            return Err(SqlError::InvalidMigration(format!(
                                "migration v{version} ('{name}') contains destructive ALTER TABLE RENAME TO without allow_destructive(true)"
                            )));
                        }
                    }
                    other => {
                        return Err(SqlError::InvalidMigration(format!(
                            "migration v{version} ('{name}') unsupported ALTER TABLE operation in ddl: {other}"
                        )));
                    }
                }
            }
            Ok(())
        }
        Statement::Drop {
            object_type,
            if_exists,
            ..
        } => match object_type {
            ObjectType::Table => {
                if !allow_destructive {
                    return Err(SqlError::InvalidMigration(format!(
                        "migration v{version} ('{name}') contains destructive DROP TABLE without allow_destructive(true)"
                    )));
                }
                if !*if_exists {
                    return Err(SqlError::InvalidMigration(format!(
                        "migration v{version} ('{name}') DROP TABLE must use IF EXISTS for idempotency"
                    )));
                }
                Ok(())
            }
            ObjectType::Index => Err(SqlError::InvalidMigration(format!(
                "migration v{version} ('{name}') places DROP INDEX in synced ddl; move index DDL to local_ddl"
            ))),
            other => Err(SqlError::InvalidMigration(format!(
                "migration v{version} ('{name}') unsupported DROP {other} in synced ddl"
            ))),
        },
        Statement::CreateIndex(_) => Err(SqlError::InvalidMigration(format!(
            "migration v{version} ('{name}') places CREATE INDEX in synced ddl; move local secondary indexes to local_ddl"
        ))),
        Statement::Insert(_) | Statement::Update(_) | Statement::Delete(_) | Statement::Truncate(_) => {
            Err(SqlError::InvalidMigration(format!(
                "migration v{version} ('{name}') DML statement is not allowed in ddl; use Migration::backfill for data transitions"
            )))
        }
        other => Err(SqlError::InvalidMigration(format!(
            "migration v{version} ('{name}') only DDL statements are allowed in ddl, got: {other}"
        ))),
    }
}

fn validate_local_ddl_stmt(
    version: u64,
    name: &str,
    stmt: &Statement,
    known_local_tables: &mut HashSet<String>,
    known_synced_tables: &HashSet<String>,
) -> SqlResult<()> {
    match stmt {
        Statement::CreateIndex(ci) => {
            if !ci.if_not_exists {
                return Err(SqlError::InvalidMigration(format!(
                    "migration v{version} ('{name}') local_ddl CREATE INDEX must use IF NOT EXISTS"
                )));
            }
            Ok(())
        }
        Statement::Drop {
            object_type,
            if_exists,
            names,
            ..
        } => match object_type {
            ObjectType::Index => {
                if !*if_exists {
                    return Err(SqlError::InvalidMigration(format!(
                        "migration v{version} ('{name}') local_ddl DROP INDEX must use IF EXISTS"
                    )));
                }
                Ok(())
            }
            ObjectType::Table => {
                if !*if_exists {
                    return Err(SqlError::InvalidMigration(format!(
                        "migration v{version} ('{name}') local_ddl DROP TABLE must use IF EXISTS"
                    )));
                }
                for obj in names {
                    let tbl = normalize_object_name(obj).map_err(|e| {
                        SqlError::InvalidMigration(format!(
                            "migration v{version} ('{name}') invalid table name: {e}"
                        ))
                    })?;
                    if known_synced_tables.contains(&tbl) {
                        return Err(SqlError::InvalidMigration(format!(
                            "migration v{version} ('{name}') cannot DROP synced table '{tbl}' in local_ddl"
                        )));
                    }
                    if !known_local_tables.contains(&tbl) {
                        return Err(SqlError::InvalidMigration(format!(
                            "migration v{version} ('{name}') local_ddl DROP TABLE '{tbl}' only allowed for LOCL/MEMO tables declared in local_ddl"
                        )));
                    }
                }
                Ok(())
            }
            other => Err(SqlError::InvalidMigration(format!(
                "migration v{version} ('{name}') unsupported DROP {other} in local_ddl"
            ))),
        },
        Statement::CreateTable(ct) => {
            if !ct.if_not_exists {
                return Err(SqlError::InvalidMigration(format!(
                    "migration v{version} ('{name}') local_ddl CREATE TABLE must use IF NOT EXISTS"
                )));
            }
            let (table_type, _) = parse_create_table_options(&ct.table_options).map_err(|e| {
                SqlError::InvalidMigration(format!(
                    "migration v{version} ('{name}') invalid local_ddl CREATE TABLE options: {e}"
                ))
            })?;
            if table_type.is_synced() {
                return Err(SqlError::InvalidMigration(format!(
                    "migration v{version} ('{name}') cannot create synced {table_type} table in local_ddl; move it to ddl or specify WITH (type = 'LOCL' | 'MEMO')"
                )));
            }
            let tbl = normalize_object_name(&ct.name).map_err(|e| {
                SqlError::InvalidMigration(format!(
                    "migration v{version} ('{name}') invalid local_ddl table name: {e}"
                ))
            })?;
            known_local_tables.insert(tbl);
            Ok(())
        }
        Statement::AlterTable(at) => {
            let tbl = normalize_object_name(&at.name).map_err(|e| {
                SqlError::InvalidMigration(format!(
                    "migration v{version} ('{name}') invalid local_ddl ALTER TABLE name: {e}"
                ))
            })?;
            if known_synced_tables.contains(&tbl) || !known_local_tables.contains(&tbl) {
                return Err(SqlError::InvalidMigration(format!(
                    "migration v{version} ('{name}') local_ddl ALTER TABLE '{tbl}' is only permitted for LOCL/MEMO tables created in local_ddl"
                )));
            }
            for op in &at.operations {
                match op {
                    AlterTableOperation::AddColumn {
                        if_not_exists,
                        column_def,
                        ..
                    } => {
                        if !*if_not_exists {
                            return Err(SqlError::InvalidMigration(format!(
                                "migration v{version} ('{name}') local_ddl ADD COLUMN must use IF NOT EXISTS"
                            )));
                        }
                        validate_add_column_p2p_safe(version, name, column_def)?;
                    }
                    AlterTableOperation::DropColumn { if_exists, .. } => {
                        if !*if_exists {
                            return Err(SqlError::InvalidMigration(format!(
                                "migration v{version} ('{name}') local_ddl DROP COLUMN must use IF EXISTS"
                            )));
                        }
                    }
                    other => {
                        return Err(SqlError::InvalidMigration(format!(
                            "migration v{version} ('{name}') unsupported local_ddl ALTER TABLE op: {other}"
                        )));
                    }
                }
            }
            Ok(())
        }
        Statement::Insert(_) | Statement::Update(_) | Statement::Delete(_) | Statement::Truncate(_) => {
            Err(SqlError::InvalidMigration(format!(
                "migration v{version} ('{name}') DML statement is not allowed in local_ddl; use Migration::backfill for data transitions"
            )))
        }
        other => Err(SqlError::InvalidMigration(format!(
            "migration v{version} ('{name}') only local DDL statements (CREATE/DROP INDEX or LOCL/MEMO tables) are allowed in local_ddl, got: {other}"
        ))),
    }
}

fn validate_add_column_p2p_safe(
    version: u64,
    name: &str,
    column_def: &datafusion::sql::sqlparser::ast::ColumnDef,
) -> SqlResult<()> {
    let col_name = normalize_ident(&column_def.name);
    let sql_type = map_sql_data_type(&column_def.data_type).map_err(|e| {
        SqlError::InvalidMigration(format!(
            "migration v{version} ('{name}') invalid column '{col_name}' type: {e}"
        ))
    })?;
    let mut nullable = true;
    let mut default_expr: Option<String> = None;
    for opt_def in &column_def.options {
        match &opt_def.option {
            ColumnOption::NotNull => nullable = false,
            ColumnOption::Null => nullable = true,
            ColumnOption::PrimaryKey(_) => {
                return Err(SqlError::InvalidMigration(format!(
                    "migration v{version} ('{name}') cannot add PRIMARY KEY column '{col_name}' via ALTER TABLE"
                )));
            }
            ColumnOption::Default(expr) => {
                let s = expr.to_string();
                eval_literal_default_expr(&s, sql_type).map_err(|e| {
                    SqlError::InvalidMigration(format!(
                        "migration v{version} ('{name}') invalid DEFAULT on column '{col_name}': {e}"
                    ))
                })?;
                default_expr = Some(s);
            }
            _ => {}
        }
    }
    if !nullable && default_expr.is_none() {
        return Err(SqlError::InvalidMigration(format!(
            "migration v{version} ('{name}') ADD COLUMN '{col_name}' is NOT NULL without a DEFAULT value"
        )));
    }
    Ok(())
}

fn load_applied_migrations<P: PeerId>(store: &KvStore<P>) -> SqlResult<Vec<AppliedMigration>> {
    let rt = store.begin_read()?;
    let prefix = KeyPrefixFilter::parse(LOCAL_MIGRATIONS_PREFIX)?;
    let records = rt.scan_live_prefix(&prefix)?;
    let mut out = Vec::with_capacity(records.len());
    for rec in records {
        if let RecordValue::Scalar(ValueOrTombstone::Value(bytes)) = &rec.value {
            let entry: AppliedMigration = postcard::from_bytes(bytes).map_err(|e| {
                SqlError::SqlCodec(format!(
                    "migration ledger decode error for '{}': {e}",
                    rec.key
                ))
            })?;
            out.push(entry);
        }
    }
    out.sort_by_key(|m| m.version);
    Ok(out)
}

async fn persist_applied_migration<P: PeerId>(
    store: &KvStore<P>,
    entry: &AppliedMigration,
) -> SqlResult<()> {
    let key = migration_ledger_key(entry.version);
    let bytes = postcard::to_allocvec(entry)
        .map_err(|e| SqlError::SqlCodec(format!("migration ledger encode error: {e}")))?;
    let mut txn = store.begin_optimistic();
    txn.put_local(key, bytes)?;
    txn.commit().await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use slfdb_core::{HlcClock, PeerIdDecodeError, SystemTimeSource};

    #[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
    struct UnitPeer(u64, [u8; 8]);
    impl UnitPeer {
        fn new(v: u64) -> Self {
            Self(v, v.to_be_bytes())
        }
    }
    impl PeerId for UnitPeer {
        fn as_canonical_bytes(&self) -> &[u8] {
            &self.1
        }
        fn from_canonical_bytes(bytes: &[u8]) -> Result<Self, PeerIdDecodeError> {
            let arr: [u8; 8] = bytes.try_into().map_err(|_| PeerIdDecodeError::InvalidLength {
                expected: 8,
                actual: bytes.len(),
            })?;
            Ok(Self(u64::from_be_bytes(arr), arr))
        }
    }

    #[test]
    fn checksum_is_deterministic_and_sensitive_to_changes() {
        let m1: Migration<UnitPeer> = Migration::new(1, "init")
            .ddl("CREATE TABLE IF NOT EXISTS t (id BIGINT PRIMARY KEY) WITH (type = 'CRDT')")
            .local_ddl("CREATE INDEX IF NOT EXISTS idx_t_id ON t (id)");
        let m1_same: Migration<UnitPeer> = Migration::new(1, "init")
            .ddl("  CREATE TABLE IF NOT EXISTS t (id BIGINT PRIMARY KEY) WITH (type = 'CRDT')  ")
            .local_ddl("CREATE INDEX IF NOT EXISTS idx_t_id ON t (id)");
        let m1_diff: Migration<UnitPeer> = Migration::new(1, "init")
            .ddl("CREATE TABLE IF NOT EXISTS t (id BIGINT PRIMARY KEY, x TEXT) WITH (type = 'CRDT')")
            .local_ddl("CREATE INDEX IF NOT EXISTS idx_t_id ON t (id)");
        assert_eq!(m1.checksum_blake3(), m1_same.checksum_blake3());
        assert_ne!(m1.checksum_blake3(), m1_diff.checksum_blake3());
        assert_eq!(m1.checksum_blake3().len(), 64);
    }

    #[tokio::test]
    async fn ledger_key_uses_locl_prefix_only() {
        let clock = Arc::new(HlcClock::new(UnitPeer::new(1), Arc::new(SystemTimeSource)));
        let store = KvStore::open_in_memory(clock).unwrap();
        let entry = AppliedMigration {
            version: 1,
            name: "init".into(),
            checksum_blake3: "abc".into(),
            applied_at_ms: 1234,
        };
        persist_applied_migration(&store, &entry).await.unwrap();
        assert!(store.all_synced_records().unwrap().is_empty());
        let loaded = load_applied_migrations(&store).unwrap();
        assert_eq!(loaded, vec![entry]);
    }
}
