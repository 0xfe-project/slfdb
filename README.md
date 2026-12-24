# slfdb

**Local-first, peer-to-peer SQL database in Rust.**

Embedded like SQLite. Synced across your devices over QUIC with no central server. Powered by [Apache DataFusion](https://datafusion.apache.org/), [redb](https://github.com/cberner/redb), [y-octo](https://github.com/toeverything/y-octo), and [iroh](https://github.com/n0-computer/iroh).

[Quick Start](#quick-start) · [Table Types](#choosing-a-table-type) · [P2P Sync](#syncing-across-devices) · [Transactions](#transactions--indexes) · [Networking](#networking--relays) · [Architecture](#architecture--development)

---

## Why slfdb?

- **Standard SQL, embedded in your app.** Run `JOIN`s, aggregations, subqueries, parameterized queries, and secondary indexes directly in-process with zero external database daemon.
- **Per-table consistency in SQL.** Pick strong consistency (`SYNC`), offline-writable CRDT tables (`CRDT`), collaborative JSON/rich-text documents (`DOCS`), device-local storage (`LOCL`), or volatile in-memory tables (`MEMO`) right in `CREATE TABLE`.
- **Serverless P2P sync for 2–20 devices.** Join devices with a copy-pasteable invite ticket. Works automatically on LAN via mDNS and across NATs via configurable relays.
- **Built for 7×24 continuous operation.** Dedicated single-writer group commit, lock-free snapshot reads, bounded memory, automatic tombstone GC, and document compaction.

## A Quick Taste of SQL

```sql
-- Strong consistency (default): requires online majority quorum
CREATE TABLE orders (
    id      BIGINT PRIMARY KEY,
    user_id BIGINT,
    amount  BIGINT
);

-- Offline-first structured data: concurrent edits merge per column
CREATE TABLE tasks (
    id    BIGINT PRIMARY KEY,
    title TEXT,
    done  BOOLEAN
) WITH (type = 'CRDT');

-- Collaborative documents / rich text: JSON diffs merge automatically via Yjs (y-octo)
CREATE TABLE notes (
    id  TEXT PRIMARY KEY,
    doc JSON
) WITH (type = 'DOCS');

-- Device-local persistent data (never synced)
CREATE TABLE settings (
    key   TEXT PRIMARY KEY,
    value TEXT
) WITH (type = 'LOCL');

-- Volatile in-memory scratchpad (never written to disk, works even if disk is full)
CREATE TABLE scratch (
    id  BIGINT PRIMARY KEY,
    val TEXT
) WITH (type = 'MEMO');
```

Query across any combination of table types on a consistent snapshot:

```sql
BEGIN READ ONLY;
SELECT o.id, t.title, o.amount
FROM orders o
JOIN tasks t ON t.id = o.user_id
WHERE o.amount > 100
ORDER BY o.id;
COMMIT;
```

## Quick Start

### 1. Add `slfdb` to `Cargo.toml`

```toml
[dependencies]
slfdb = { git = "https://github.com/0xfe-project/slfdb", features = ["iroh", "sql"] }
tokio = { version = "1", features = ["full"] }
```

### 2. Run SQL locally

```rust
use std::sync::Arc;

use slfdb::core::{HlcClock, SystemTimeSource};
use slfdb::net_iroh::{IrohConfig, IrohTransport};
use slfdb::sql::{SlfdbSqlEngine, SqlValue};
use slfdb::store::KvStore;
use slfdb::sync::Transport;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Open an embedded database on disk (or KvStore::open_in_memory for tests)
    let transport = IrohTransport::bind(IrohConfig::offline_local()).await?;
    let clock = Arc::new(HlcClock::new(*transport.local_peer(), Arc::new(SystemTimeSource)));
    let store = KvStore::open_file("app.redb", clock)?;
    let db = SlfdbSqlEngine::new(store);

    // Create tables and insert data
    db.execute("
        CREATE TABLE tasks (
            id    BIGINT PRIMARY KEY,
            title TEXT,
            done  BOOLEAN
        ) WITH (type = 'CRDT');
    ").await?;

    db.execute_params(
        "INSERT INTO tasks (id, title, done) VALUES ($1, $2, $3)",
        &[SqlValue::Int64(1), SqlValue::Text("Ship v0.1".into()), SqlValue::Bool(false)],
    ).await?;

    // Query rows back
    let res = db.execute("SELECT id, title, done FROM tasks WHERE done = false").await?;
    for row in res.rows()? {
        println!("{row:?}");
    }

    transport.close().await;
    Ok(())
}
```

## Syncing Across Devices

Pair two devices using an **invite ticket**—no accounts, no central database server, and unknown peers are rejected at the QUIC handshake.

```rust
use std::sync::Arc;

use slfdb::core::{HlcClock, SystemTimeSource};
use slfdb::net_iroh::{InviteTicket, IrohConfig, IrohTransport};
use slfdb::sql::SlfdbSqlEngine;
use slfdb::store::KvStore;
use slfdb::sync::{SyncConfig, SyncEngine, Transport};
use slfdb::watch::WatchBus;

// --- Device A: start a cluster and generate an invite ticket ---
let t_a = IrohTransport::bind(IrohConfig::default()).await?;
let ticket: String = t_a.create_invite_ticket().encode()?;
// Share `ticket` (e.g. QR code or copy-paste) with Device B

let store_a = KvStore::open_file(
    "device_a.redb",
    Arc::new(HlcClock::new(*t_a.local_peer(), Arc::new(SystemTimeSource))),
)?;
let sync_a = SyncEngine::with_broadcast(
    store_a.clone(), WatchBus::new(128),
    Arc::clone(&t_a), Arc::clone(&t_a), Arc::clone(&t_a),
    SyncConfig::default(),
);
let _handle_a = sync_a.start();
let db_a = SlfdbSqlEngine::with_sync_engine(sync_a.clone());

// --- Device B: redeem the ticket and join automatically ---
let decoded = InviteTicket::decode(&ticket)?;
let t_b = IrohTransport::bind_and_join_ticket(IrohConfig::default(), &decoded).await?;

let store_b = KvStore::open_file(
    "device_b.redb",
    Arc::new(HlcClock::new(*t_b.local_peer(), Arc::new(SystemTimeSource))),
)?;
let sync_b = SyncEngine::with_broadcast(
    store_b.clone(), WatchBus::new(128),
    Arc::clone(&t_b), Arc::clone(&t_b), Arc::clone(&t_b),
    SyncConfig::default(),
);
let _handle_b = sync_b.start();
let db_b = SlfdbSqlEngine::with_sync_engine(sync_b.clone());

// Both devices can now run SQL; CRDT and DOCS writes sync automatically over gossip + QUIC.
// For SYNC tables, wait until peers catch up and go online:
sync_a.catch_up_and_go_online().await?;
sync_b.catch_up_and_go_online().await?;
```

## Choosing a Table Type

Every table declares its storage and sync behavior via `WITH (type = '...')`. Omitting `WITH` defaults to `SYNC`.

| Table Type | Synced | Offline Writes | Conflict Resolution | Best For |
| --- | --- | --- | --- | --- |
| **`SYNC`** *(default)* | Yes (P2P quorum) | No *(returns error with hint)* | Pessimistic lock + monotonic fencing token | Orders, balances, inventory, strict invariants |
| **`CRDT`** | Yes | Yes | Column-level LWW *(default)* or MV-Register (`policy = 'MV'`) | Tasks, contacts, user profiles, offline forms |
| **`DOCS`** | Yes | Yes | Automatic JSON-to-Yjs (`y-octo`) recursive diff + HLC tombstones | Notes, rich-text editors, block canvases |
| **`LOCL`** | No | Yes | Single-device only | UI settings, local caches, auth tokens |
| **`MEMO`** | No *(RAM LRU)* | Yes *(even on disk full)* | Single-device only | Ephemeral session state, scratchpads |

### Column-level merging on `CRDT` tables

When two offline devices update **different columns** of the same row, both edits survive after reconnect:

```sql
CREATE TABLE users (
    id   BIGINT PRIMARY KEY,
    name TEXT,
    age  BIGINT
) WITH (type = 'CRDT', policy = 'LWW');

-- Device A (offline): UPDATE users SET name = 'Alice' WHERE id = 1;
-- Device B (offline): UPDATE users SET age = 30 WHERE id = 1;
-- After sync on both devices: (1, 'Alice', 30)
```

Use `WITH (type = 'CRDT', policy = 'MV')` if you want concurrent edits to the **same** column to retain multi-value siblings underneath while returning a deterministic value in SQL.

### Collaborative JSON & rich text on `DOCS` tables

`DOCS` tables hold a primary key plus a single `JSON` column. On `UPDATE`, `slfdb` recursively diffs the new JSON against the existing `y-octo` document—merging object fields, character-level string edits, and block arrays (aligned by `id` or LCS) without clobbering concurrent offline edits:

```sql
CREATE TABLE notes (
    id  TEXT PRIMARY KEY,
    doc JSON
) WITH (type = 'DOCS');

INSERT INTO notes VALUES ('n1', '{"title":"Draft","body":"hello world","blocks":[{"id":"b1","text":"first"}]}');

-- Device A edits body prefix and block b1; Device B edits body suffix and appends block b2.
-- After sync, both edits are preserved in the merged JSON document.
```

Deleting a `DOCS` row records an HLC tombstone so stale out-of-order updates cannot resurrect deleted rows, while a newer `INSERT` cleanly recreates the document.

## Transactions & Indexes

### Interactive transactions & `SAVEPOINT`

Use `db.session()` for multi-statement transactions with read-your-own-writes and savepoints:

```rust
let mut session = db.session();
session.execute("BEGIN").await?;
session.execute("INSERT INTO tasks VALUES (10, 'Draft spec', false)").await?;
session.execute("SAVEPOINT sp1").await?;
session.execute("UPDATE tasks SET done = true WHERE id = 10").await?;
session.execute("ROLLBACK TO SAVEPOINT sp1").await?;
session.execute("COMMIT").await?;
```

### Transaction rules to know

- **One table type per write transaction.** A write transaction binds to the `TableType` of the first table it writes. Mixing table types in the same write transaction (for example, writing a `SYNC` table and a `CRDT` table together) returns `SqlError::TxnTableTypeMismatch`, aborts the transaction so a later `COMMIT` cannot silently succeed, and releases any locks.
- **Cross-type reads use `BEGIN READ ONLY`.** Read-only transactions take a consistent snapshot across all five table types and allow arbitrary `JOIN`s while rejecting writes.
- **Checked arithmetic.** Integer overflow (`+`, `-`, `*`) returns an explicit `SqlError::Arithmetic` instead of wrapping.

### Local secondary indexes

```sql
CREATE INDEX idx_tasks_title ON tasks (title);
```

Secondary indexes are derived and stored locally on each device (never replicated over the network) and used automatically by the query planner alongside primary-key range pushdown.

## Networking & Relays

`slfdb` discovers peers over LAN mDNS and cluster gossip—external DNS/Pkarr lookup is never used. Relays are individually toggleable so you can run over the public internet, use your own relay, or stay completely air-gapped:

```rust
use slfdb::net_iroh::{IrohConfig, RelaySettings};

// Default: LAN mDNS + official relays (for NAT traversal)
let default_cfg = IrohConfig::default();

// Pure LAN / air-gapped intranet: no external relays
let lan_only = IrohConfig::offline_local();

// Self-hosted relay only
let custom_cfg = IrohConfig::default()
    .with_relay(RelaySettings::custom_only(["https://relay.example.com"]));
```

### Persistent Cluster Identity & 7×24 Auto-Reconnect

Use `IrohTransport::bind_with_store` (backed by `ClusterStateStore` in the device-local `locl:_slfdb/cluster_state` key) so a node keeps its `SecretKey`, `TopicId`, `allowlist`, and known peer addresses across restarts and reconnects automatically without re-pairing:

```rust
use slfdb::net_iroh::{ClusterStateStore, IrohConfig, IrohTransport};

// Restore prior SecretKey/TopicId/allowlist/known_addrs from locl: (or initialize on first boot)
let transport = IrohTransport::bind_with_store(IrohConfig::default(), store.clone()).await?;
// Background tasks handle exponential-backoff reconnect, gossip self-healing,
// local address change broadcasts, and liveness TTL eviction for stale peers.
// Call transport.close().await on shutdown for clean task exit.
```

## Architecture & Development

<details>
<summary>Workspace crates, feature flags, and low-level details</summary>

### Feature flags

- `iroh` *(enabled by default)*: P2P QUIC transport, gossip, mDNS, and invite-ticket auth (`slfdb::net_iroh`).
- `sql`: DataFusion SQL engine (`slfdb::sql`, without `parquet`).
- Minimal embedded/custom-transport build: `default-features = false`.

### Workspace layout

| Crate | Role |
| --- | --- |
| `crates/slfdb` | Unified facade crate re-exporting core modules plus optional `iroh` and `sql` features. |
| `crates/slfdb-sql` | DataFusion-powered SQL engine, order-preserving key codec, JSON↔`y-octo` diffing, and local secondary indexes. |
| `crates/slfdb-core` | Key namespaces (`sync:`, `crdt:`, `docs:`, `locl:`, `memo:`), generic `PeerId`, HLC clock, CRDT & `y-octo` primitives, wire protocol. |
| `crates/slfdb-store` | `KvStore` wrapping `redb` with a dedicated OS-thread group-commit writer, lock-free snapshot reads, and 7×24 tombstone/doc GC. |
| `crates/slfdb-watch` | In-process `WatchBus` for key/prefix subscriptions with per-key coalescing. |
| `crates/slfdb-sync` | 3-tier auto-sync driver (gossip push/hint, reconnect catch-up, periodic XOR-BLAKE3 anti-entropy), `zstd` resumable batches, and pessimistic prefix locking. |
| `crates/slfdb-net-iroh` | Multi-protocol `iroh` adapter (`Router` + `iroh-gossip` + `SLFDB_ALPN` + `INVITE_ALPN`), allowlist hooks, and relay config. |

Core crates (`slfdb-core`, `slfdb-store`, `slfdb-watch`, `slfdb-sync`) have zero `iroh`, `datafusion`, `arrow`, or `sqlparser` dependencies and remain generic over `P: PeerId`.

### Split-brain healing for `SYNC` tables

If a network partition heals after conflicting `SYNC` commits on separate partitions, remote reconciliation converges deterministically across all nodes: higher `fencing_token` wins, and equal tokens break ties by HLC timestamp then canonical `author_id`.

</details>

### Building & Testing

Detailed test specifications live in [测试.md](./测试.md) (storage/sync deterministic simulation) and [SQL测试.md](./SQL测试.md) (SQL layer, 5×5 cross-table-type transaction matrix, `DOCS` CRDT merge, fault injection, and SQLite differential oracle).

```bash
# Build and check all feature combinations
cargo check --workspace --all-targets
cargo check -p slfdb --no-default-features --features sql

# Run the full test suite
cargo test --workspace

# Replay deterministic sync or SQLite differential oracle tests with a fixed seed
SLFDB_TEST_SEED=0x123456789abcdef0 cargo test -p slfdb-sync
SLFDB_TEST_SEED=0x123456789abcdef0 cargo test -p slfdb-sql --test oracle_slt_and_fuzz
```
