//! Unified entry-point crate for `slfdb`, a local-first, peer-to-peer
//! replicated key-value and CRDT/document database.
//!
//! Re-exports the core crates (`core`, `store`, `watch`, `sync`), the `iroh`
//! network adapter (`net_iroh`, enabled by default), and the SQL layer + P2P-safe
//! migration engine (`sql`, enabled via the `sql` feature).

pub use slfdb_core as core;
pub use slfdb_store as store;
pub use slfdb_sync as sync;
pub use slfdb_watch as watch;

#[cfg(feature = "iroh")]
pub use slfdb_net_iroh as net_iroh;

#[cfg(feature = "sql")]
pub use slfdb_sql as sql;

#[cfg(all(test, feature = "sql"))]
mod sql_reexport_tests {
    #[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
    struct DummyPeer([u8; 8]);
    impl crate::core::PeerId for DummyPeer {
        fn as_canonical_bytes(&self) -> &[u8] {
            &self.0
        }
        fn from_canonical_bytes(bytes: &[u8]) -> Result<Self, crate::core::PeerIdDecodeError> {
            let arr: [u8; 8] = bytes.try_into().map_err(|_| {
                crate::core::PeerIdDecodeError::InvalidLength {
                    expected: 8,
                    actual: bytes.len(),
                }
            })?;
            Ok(Self(arr))
        }
    }

    #[test]
    fn migrator_types_reexported_under_slfdb_sql() {
        let _m: Option<crate::sql::SlfdbMigrator<DummyPeer>> = None;
        let _mig: Option<crate::sql::Migration<DummyPeer>> = None;
        let _rep: crate::sql::MigrationReport = crate::sql::MigrationReport::default();
        let _applied: Option<crate::sql::AppliedMigration> = None;
        assert_eq!(crate::sql::LOCAL_MIGRATIONS_PREFIX, "locl:sql/migrations/");
    }
}
