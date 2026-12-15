# slfdb

`slfdb` (sync local-first db) is a local-first, peer-to-peer replicated key-value and CRDT/document database in pure Rust, with deterministic simulation testing.

## Architecture Layers

The workspace is organized into decoupled crates under `crates/` so the four core database crates carry **zero `iroh` dependencies**:

| Crate | Responsibility |
| --- | --- |
| `crates/slfdb` | Unified facade crate re-exporting `core`, `store`, `watch`, `sync`, and optional `net_iroh` (default feature `iroh`). |
| `crates/slfdb-core` | Core types, key prefixes, generic `PeerId` trait, HLC clock, CRDT merge primitives (LWW / MVRegister), `y-octo` document codec, and wire protocol frames. |
| `crates/slfdb-store` | Local storage engine encapsulating `redb` behind a single-writer actor, lock-free snapshot reads, prefix-isolated transaction APIs, and remote reconciliation/pessimistic commit staging. |
| `crates/slfdb-watch` | In-process change notification bus (`WatchBus`) forwarding local and remote store mutations. |
| `crates/slfdb-sync` | P2P synchronization engine (`SyncEngine`), generic `Transport<P>`, `PeerPresence<P>`, and `TopicBroadcast<P>` traits, 3-tier auto-sync driver, range-fingerprint reconciler, and pessimistic lock coordinator. |
| `crates/slfdb-net-iroh` | Concrete `iroh`-backed network adapter implementing `slfdb-sync` traits, isolated from the four core crates. |

## Key Prefix Semantics

Every key in `slfdb` belongs to one of five namespaces with enforced storage and replication boundaries:

| Prefix | Persisted to Disk | Synced over Network | Write & Conflict Semantics |
| --- | --- | --- | --- |
| `crdt:` | Yes | Yes | Optimistic local writes; merged via LWW scalar or MVRegister CRDT rules. |
| `docs:` | Yes | Yes | Optimistic local writes; merged via `y-octo` CRDT document state/delta sync. |
| `sync:` | Yes | Yes (P2P only) | Pessimistic quorum-locked changesets with monotonic `fencing_token` and durable Ack; never transmitted over gossip broadcast. |
| `locl:` | Yes | No | Node-local durable state; strictly excluded from wire replication. |
| `memo:` | No (in-memory only) | No | Ephemeral volatile state; never persisted to `redb` and never synced. |

## 3-Tier Automatic Synchronization Driver

When `SyncEngine::with_broadcast` is used (or `SyncConfig::auto_sync_enabled = true`), `slfdb-sync` drives convergence automatically across three tiers:

1. **Debounced Gossip Push & Hint (`TopicBroadcast<P>`)**: Subscribes to local `KvStore` change events, coalesces rapid writes over `broadcast_debounce`, pushes small `crdt:`/`docs:` records (`<= gossip_inline_max_bytes`, default 8 KiB) inline via `SyncMessage::GossipPush`, and emits a lightweight `SyncMessage::GossipHint` (`state_hash` + keys) for oversized updates so peers pull over point-to-point `Transport<P>`. Local `sync:` mutations emit only a `state_hash` hint—never `sync:` payloads—while lock voting, changeset commits, and durable Acks stay strictly on point-to-point `Transport<P>`.
2. **Online / Reconnect Catch-Up**: When a node comes online or reconnects (`notify_network_reconnected()` or detected peer-presence recovery), the driver automatically runs `catch_up_and_go_online()`.
3. **Periodic Anti-Entropy Patrol**: Every `anti_entropy_interval`, the engine broadcasts a lightweight `state_hash` heartbeat, skips peers whose cached `state_hash` already matches local state, reconciles 1–2 differing/unknown peers via P2P `reconcile_with_peer`, and invokes `reclaim_now()` to keep reassembly buffers, locks, and resume states bounded.

## Deterministic Symmetric Split-Brain Healing (`sync:` Keys)

During a network partition (e.g., `{A, B}` vs `{C}` or `{A, B}` vs `{C, D}`), independent partitions may commit conflicting writes to the same `sync:` key. `slfdb-store` distinguishes two paths:

- **Local Pessimistic Commit (`stage_apply_pessimistic`)**: Preserves strict same-`fencing_token` fork protection and rejects conflicting writes carrying the same `fencing_token` with `StoreError::PessimisticDivergence`.
- **Remote Reconciliation / Split-Brain Healing (`stage_apply_remote`)**: When reconciling remote `sync:` records after partition healing, conflicts are resolved deterministically without raising split-brain alert events:
  1. **Higher `fencing_token` wins.**
  2. **Equal `fencing_token` tie-break**: If both records carry the same `fencing_token`, the winner is chosen deterministically by comparing **HLC timestamp** first, and then **canonical `author_id`** (`compare_lww_order`).

Because the comparison is total, commutative, and associative, all nodes converge to the exact same `sync:` state regardless of message arrival order.

## Verification & Deterministic Simulation

```bash
# Compile all targets (including slfdb without the default iroh feature)
cargo check --workspace --all-targets
cargo check -p slfdb --no-default-features

# Run the full workspace test suite
cargo test --workspace

# Replay deterministic simulations with a fixed seed
SLFDB_TEST_SEED=0x123456789abcdef0 cargo test -p slfdb-sync

# Verify zero iroh dependency in the four core crates
cargo tree -p slfdb-core -p slfdb-store -p slfdb-sync -p slfdb-watch
```
