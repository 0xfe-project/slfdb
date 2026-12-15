//! Unified entry-point crate for `slfdb`, a local-first, peer-to-peer
//! replicated key-value and CRDT/document database.
//!
//! Re-exports the core crates (`core`, `store`, `watch`, `sync`) and, when the
//! default `iroh` feature is enabled, the `iroh` network adapter (`net_iroh`).

pub use slfdb_core as core;
pub use slfdb_store as store;
pub use slfdb_sync as sync;
pub use slfdb_watch as watch;

#[cfg(feature = "iroh")]
pub use slfdb_net_iroh as net_iroh;

#[cfg(feature = "sql")]
pub use slfdb_sql as sql;
