//! SQL layer over slfdb powered by Apache DataFusion.

pub mod catalog;
pub mod codec;
pub mod engine;
pub mod error;
pub mod migrator;
pub mod provider;
pub mod txn;

pub use catalog::{
    CURRENT_SQL_READER_VERSION, CatalogSnapshot, IndexDef, SchemaConflictInfo, SqlColumn,
    TableSchema, derive_column_id, merge_table_schemas,
};
pub use codec::{ColumnId, IndexId, SqlType, SqlValue, TableId, TableType};
pub use engine::{QueryResult, SlfdbSession, SlfdbSqlEngine};
pub use error::{SYNC_OFFLINE_HINT, SqlError, SqlResult};
pub use migrator::{
    AppliedMigration, LOCAL_MIGRATIONS_PREFIX, Migration, MigrationHook, MigrationReport,
    SlfdbMigrator,
};
pub use txn::{DEFAULT_LOCK_TTL, LocalSyncCoordinator, SyncCoordinator, SyncEngineCoordinator, TxnMode};
