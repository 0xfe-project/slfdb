use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use slfdb_core::{
    Changeset, Key, KeyPrefix, KeyPrefixFilter, LockProposal, PeerId, RecordMeta, RecordValue,
    StoredRecord, diff_doc_update, encode_doc_state_vector,
};
use slfdb_store::{KvStore, ListenerId, PessimisticTxn, RangeFingerprint, StoreError, StoreMetrics};
use slfdb_watch::{WatchBus, WatchChange, WatchMetrics};
use tokio::sync::{Notify, Semaphore, oneshot};
use tracing::{debug, warn};

use crate::error::SyncError;
use crate::lock::{
    DEFAULT_COMMITTED_LOCK_TTL_MS, DEFAULT_MAX_COMMITTED_LOCKS, DEFAULT_MAX_PEER_STATUSES,
    DEFAULT_PEER_STATUS_TTL_MS, LockCoordinator, LockLease,
};
use crate::net::{NoopBroadcast, PeerPresence, PeerStatus, TopicBroadcast, Transport};
use crate::reconcile::{PeerResumeState, ReconcileSummary, Reconciler};
use crate::wire::{
    DEFAULT_MAX_DECOMPRESSED_BYTES, RangeReplyKind, ReassemblyBuffer, SyncMessage, WireChangeset,
    WireLockProposal, WireRecord, encode_to_frames,
};

/// Default maximum concurrent inbound `handle_request` executions.
pub const DEFAULT_MAX_INBOUND_CONCURRENCY: usize = 64;
/// Default maximum peers retained in `resume_states`.
pub const DEFAULT_MAX_RESUME_PEERS: usize = 256;
/// Default maximum converged/cursor entries per peer in `resume_states`.
pub const DEFAULT_MAX_RESUME_ENTRIES_PER_PEER: usize = 512;
/// Default maximum serialized size (8 KiB) for inline `GossipPush` broadcast payloads.
pub const DEFAULT_GOSSIP_INLINE_MAX_BYTES: usize = 8 * 1024;
/// Default debounce/coalescing window for local store changes before broadcasting.
pub const DEFAULT_BROADCAST_DEBOUNCE: Duration = Duration::from_millis(50);
/// Default interval for periodic anti-entropy patrol rounds.
pub const DEFAULT_ANTI_ENTROPY_INTERVAL: Duration = Duration::from_secs(5);
/// Default number of differing peers reconciled per anti-entropy patrol round (1-2).
pub const DEFAULT_ANTI_ENTROPY_FANOUT: usize = 2;
/// Default cap on pending coalesced broadcast keys before falling back to a state-hash hint.
const DEFAULT_MAX_PENDING_BROADCAST_KEYS: usize = 1024;

/// Configuration for `SyncEngine`.
#[derive(Debug, Clone)]
pub struct SyncConfig {
    /// Maximum payload chunk size per `FramePayload`.
    pub chunk_size: usize,
    /// Timeout before stale half-packets in `ReassemblyBuffer` are reclaimed.
    pub reassembly_timeout: Duration,
    /// Maximum concurrent in-flight half-packets retained in `ReassemblyBuffer`.
    pub reassembly_max_entries: usize,
    /// Maximum decompressed bytes accepted from a single zstd wire frame.
    pub max_decompressed_bytes: usize,
    /// Maximum concurrent inbound `handle_request` tasks enforced via `tokio::sync::Semaphore`.
    pub max_inbound_concurrency: usize,
    /// Per-attempt RPC timeout before retry.
    pub request_timeout: Duration,
    /// Maximum retry attempts for a single RPC under packet loss / N4 drop-after-header.
    pub max_retries: usize,
    /// Range split threshold for XOR BLAKE3 reconciliation.
    pub reconcile_split_threshold: usize,
    /// Maximum records per reconciliation / push batch.
    pub reconcile_batch_size: usize,
    /// Background interval for reclaiming expired half-packets, locks, and resume states.
    pub reclaim_interval: Duration,
    /// Maximum committed lock IDs retained in `LockCoordinator`.
    pub max_committed_locks: usize,
    /// TTL for committed lock IDs in `LockCoordinator`.
    pub committed_lock_ttl: Duration,
    /// Maximum peer status entries retained in `LockCoordinator`.
    pub max_peer_statuses: usize,
    /// TTL for inactive peer status entries in `LockCoordinator`.
    pub peer_status_ttl: Duration,
    /// Maximum peers retained in `resume_states`.
    pub max_resume_peers: usize,
    /// Maximum converged ranges / cursors retained per peer.
    pub max_resume_entries_per_peer: usize,
    /// TTL for idle `resume_states` entries.
    pub resume_state_ttl: Duration,
    /// Enable the 3-tier automatic sync driver (debounced gossip push/hint, online/reconnect
    /// auto catch-up, and periodic anti-entropy patrol). Automatically enabled by
    /// `SyncEngine::with_broadcast`; opt-in for `SyncEngine::new`.
    pub auto_sync_enabled: bool,
    /// Debounce/coalescing window for local `KvStore` changes before broadcasting.
    pub broadcast_debounce: Duration,
    /// Maximum serialized size (bytes) for inline `crdt:`/`docs:` `GossipPush` payloads;
    /// larger updates send a lightweight `GossipHint` (state_hash + keys) for P2P pull.
    pub gossip_inline_max_bytes: usize,
    /// Periodic anti-entropy patrol interval.
    pub anti_entropy_interval: Duration,
    /// Maximum differing peers reconciled per anti-entropy round (clamped to 1..=2).
    pub anti_entropy_fanout: usize,
}

impl Default for SyncConfig {
    fn default() -> Self {
        Self {
            chunk_size: 4096,
            reassembly_timeout: Duration::from_secs(5),
            reassembly_max_entries: 256,
            max_decompressed_bytes: DEFAULT_MAX_DECOMPRESSED_BYTES,
            max_inbound_concurrency: DEFAULT_MAX_INBOUND_CONCURRENCY,
            request_timeout: Duration::from_secs(2),
            max_retries: 5,
            reconcile_split_threshold: 16,
            reconcile_batch_size: 32,
            reclaim_interval: Duration::from_secs(1),
            max_committed_locks: DEFAULT_MAX_COMMITTED_LOCKS,
            committed_lock_ttl: Duration::from_millis(DEFAULT_COMMITTED_LOCK_TTL_MS),
            max_peer_statuses: DEFAULT_MAX_PEER_STATUSES,
            peer_status_ttl: Duration::from_millis(DEFAULT_PEER_STATUS_TTL_MS),
            max_resume_peers: DEFAULT_MAX_RESUME_PEERS,
            max_resume_entries_per_peer: DEFAULT_MAX_RESUME_ENTRIES_PER_PEER,
            resume_state_ttl: Duration::from_secs(600),
            auto_sync_enabled: false,
            broadcast_debounce: DEFAULT_BROADCAST_DEBOUNCE,
            gossip_inline_max_bytes: DEFAULT_GOSSIP_INLINE_MAX_BYTES,
            anti_entropy_interval: DEFAULT_ANTI_ENTROPY_INTERVAL,
            anti_entropy_fanout: DEFAULT_ANTI_ENTROPY_FANOUT,
        }
    }
}

/// Outcome returned by `SyncEngine::shutdown_graceful`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ShutdownReport {
    pub drained_in_flight: bool,
    pub locks_released: usize,
    pub store_flushed: bool,
}

/// 7x24 runtime health and operational metrics snapshot across store, watch, and sync.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct SyncMetrics {
    pub store: StoreMetrics,
    pub watch: WatchMetrics,
    pub reassembly_in_flight: usize,
    pub pending_rpcs: usize,
    pub active_locks: usize,
    pub committed_locks: usize,
    pub peer_statuses: usize,
    pub resume_peers: usize,
    pub active_inbound_requests: usize,
    pub in_flight_inbound_requests: usize,
    pub peak_inbound_concurrency: usize,
    pub invalid_frames_dropped: u64,
    pub decompression_limit_rejections: u64,
    pub gossip_pushes_sent: u64,
    pub gossip_pushes_received: u64,
    pub gossip_hints_sent: u64,
    pub gossip_hints_received: u64,
    pub hint_pulls_triggered: u64,
    pub anti_entropy_rounds: u64,
    pub anti_entropy_reconciles: u64,
    pub anti_entropy_skips: u64,
    pub auto_catchups: u64,
}

struct BoundedResumeStates<P: PeerId> {
    peers: HashMap<P, (PeerResumeState, u64)>,
    max_peers: usize,
    max_entries_per_peer: usize,
    ttl_ms: u64,
}

impl<P: PeerId> BoundedResumeStates<P> {
    fn new(max_peers: usize, max_entries_per_peer: usize, ttl_ms: u64) -> Self {
        Self {
            peers: HashMap::new(),
            max_peers: max_peers.max(1),
            max_entries_per_peer: max_entries_per_peer.max(1),
            ttl_ms,
        }
    }

    fn peer_count(&self) -> usize {
        self.peers.len()
    }

    fn ensure_peer_mut(&mut self, peer: P, now_ms: u64) -> &mut PeerResumeState {
        if !self.peers.contains_key(&peer) && self.peers.len() >= self.max_peers {
            if let Some(oldest) = self
                .peers
                .iter()
                .min_by_key(|(_, (_, ts))| *ts)
                .map(|(p, _)| p.clone())
            {
                self.peers.remove(&oldest);
            }
        }
        let entry = self
            .peers
            .entry(peer)
            .or_insert_with(|| (PeerResumeState::default(), now_ms));
        entry.1 = now_ms;
        &mut entry.0
    }

    fn get_converged(
        &self,
        peer: &P,
        range_key: &(Option<String>, Option<String>),
    ) -> Option<RangeFingerprint> {
        self.peers
            .get(peer)
            .and_then(|(s, _)| s.converged.get(range_key).copied())
    }

    fn get_cursor(&self, peer: &P, range_key: &(Option<String>, Option<String>)) -> u32 {
        self.peers
            .get(peer)
            .and_then(|(s, _)| s.pull_cursors.get(range_key).copied())
            .unwrap_or(0)
    }

    fn mark_converged(
        &mut self,
        peer: P,
        range_key: (Option<String>, Option<String>),
        fp: RangeFingerprint,
        now_ms: u64,
    ) {
        let max_entries = self.max_entries_per_peer;
        let ps = self.ensure_peer_mut(peer, now_ms);
        ps.pull_cursors.remove(&range_key);
        if !ps.converged.contains_key(&range_key) && ps.converged.len() >= max_entries {
            if let Some(victim) = ps.converged.keys().next().cloned() {
                ps.converged.remove(&victim);
            }
        }
        ps.converged.insert(range_key, fp);
    }

    fn clear_cursor(&mut self, peer: P, range_key: &(Option<String>, Option<String>), now_ms: u64) {
        let ps = self.ensure_peer_mut(peer, now_ms);
        ps.pull_cursors.remove(range_key);
    }

    fn clear_converged(&mut self, peer: &P, range_key: &(Option<String>, Option<String>)) {
        if let Some((ps, _)) = self.peers.get_mut(peer) {
            ps.converged.remove(range_key);
        }
    }

    fn set_cursor(
        &mut self,
        peer: P,
        range_key: (Option<String>, Option<String>),
        cursor: u32,
        now_ms: u64,
    ) {
        let max_entries = self.max_entries_per_peer;
        let ps = self.ensure_peer_mut(peer, now_ms);
        if !ps.pull_cursors.contains_key(&range_key) && ps.pull_cursors.len() >= max_entries {
            if let Some(victim) = ps.pull_cursors.keys().next().cloned() {
                ps.pull_cursors.remove(&victim);
            }
        }
        ps.pull_cursors.insert(range_key, cursor);
    }

    fn remove(&mut self, peer: &P) -> bool {
        self.peers.remove(peer).is_some()
    }

    fn reclaim_expired(&mut self, now_ms: u64) -> usize {
        if self.ttl_ms == 0 {
            return 0;
        }
        let before = self.peers.len();
        self.peers
            .retain(|_, (_, ts)| *ts == 0 || now_ms.saturating_sub(*ts) < self.ttl_ms);
        before.saturating_sub(self.peers.len())
    }
}

struct PendingBroadcast<P: PeerId> {
    records: BTreeMap<Key, StoredRecord<P>>,
    force_hint: bool,
}

impl<P: PeerId> Default for PendingBroadcast<P> {
    fn default() -> Self {
        Self {
            records: BTreeMap::new(),
            force_hint: false,
        }
    }
}

struct EngineInner<P, T, PR, B = NoopBroadcast>
where
    P: PeerId,
    T: Transport<P>,
    PR: PeerPresence<P>,
    B: TopicBroadcast<P>,
{
    store: KvStore<P>,
    watch: WatchBus<P>,
    transport: Arc<T>,
    presence: Arc<PR>,
    broadcast: Arc<B>,
    config: SyncConfig,
    reconciler: Reconciler<P>,
    reassembly: Mutex<ReassemblyBuffer<P>>,
    broadcast_reassembly: Mutex<ReassemblyBuffer<P>>,
    lock_coord: Mutex<LockCoordinator<P>>,
    resume_states: Mutex<BoundedResumeStates<P>>,
    pending_rpcs: Mutex<HashMap<u64, oneshot::Sender<SyncMessage>>>,
    pending_broadcast: Arc<Mutex<PendingBroadcast<P>>>,
    broadcast_notify: Arc<Notify>,
    remote_state_hashes: Mutex<HashMap<P, ([u8; 32], u64)>>,
    in_flight_hint_pulls: Mutex<HashSet<P>>,
    anti_entropy_cursor: AtomicUsize,
    reconnect_requested: AtomicBool,
    reconnect_notify: Notify,
    inbound_semaphore: Arc<Semaphore>,
    in_flight_inbound: Arc<AtomicUsize>,
    active_inbound: Arc<AtomicUsize>,
    peak_inbound: Arc<AtomicUsize>,
    inbound_drained: Arc<Notify>,
    listener_id: Mutex<Option<ListenerId>>,
    invalid_frames_dropped: AtomicU64,
    decompression_limit_rejections: AtomicU64,
    gossip_pushes_sent: AtomicU64,
    gossip_pushes_received: AtomicU64,
    gossip_hints_sent: AtomicU64,
    gossip_hints_received: AtomicU64,
    hint_pulls_triggered: AtomicU64,
    anti_entropy_rounds: AtomicU64,
    anti_entropy_reconciles: AtomicU64,
    anti_entropy_skips: AtomicU64,
    auto_catchups: AtomicU64,
    next_msg_id: AtomicU64,
    next_req_id: AtomicU64,
    next_lock_id: AtomicU64,
    shutdown: AtomicBool,
    shutdown_notify: Notify,
}

/// Full P2P synchronization engine parameterized over generic `P: PeerId`,
/// `T: Transport<P>`, `PR: PeerPresence<P>`, and optional `B: TopicBroadcast<P>`.
pub struct SyncEngine<P, T, PR, B = NoopBroadcast>
where
    P: PeerId,
    T: Transport<P>,
    PR: PeerPresence<P>,
    B: TopicBroadcast<P>,
{
    inner: Arc<EngineInner<P, T, PR, B>>,
}

impl<P, T, PR, B> Clone for SyncEngine<P, T, PR, B>
where
    P: PeerId,
    T: Transport<P>,
    PR: PeerPresence<P>,
    B: TopicBroadcast<P>,
{
    fn clone(&self) -> Self {
        Self {
            inner: Arc::clone(&self.inner),
        }
    }
}

impl<P, T, PR> SyncEngine<P, T, PR, NoopBroadcast>
where
    P: PeerId,
    T: Transport<P>,
    PR: PeerPresence<P>,
{
    pub fn new(
        store: KvStore<P>,
        watch: WatchBus<P>,
        transport: Arc<T>,
        presence: Arc<PR>,
        config: SyncConfig,
    ) -> Self {
        Self::build(store, watch, transport, presence, Arc::new(NoopBroadcast), config)
    }
}

impl<P, T, PR, B> SyncEngine<P, T, PR, B>
where
    P: PeerId,
    T: Transport<P>,
    PR: PeerPresence<P>,
    B: TopicBroadcast<P>,
{
    /// Construct a `SyncEngine` wired with a `TopicBroadcast<P>` channel and enable
    /// the 3-tier automatic synchronization driver.
    pub fn with_broadcast(
        store: KvStore<P>,
        watch: WatchBus<P>,
        transport: Arc<T>,
        presence: Arc<PR>,
        broadcast: Arc<B>,
        mut config: SyncConfig,
    ) -> Self {
        config.auto_sync_enabled = true;
        Self::build(store, watch, transport, presence, broadcast, config)
    }

    fn build(
        store: KvStore<P>,
        watch: WatchBus<P>,
        transport: Arc<T>,
        presence: Arc<PR>,
        broadcast: Arc<B>,
        config: SyncConfig,
    ) -> Self {
        let pending_broadcast = Arc::new(Mutex::new(PendingBroadcast::<P>::default()));
        let broadcast_notify = Arc::new(Notify::new());
        let auto_sync_enabled = config.auto_sync_enabled;

        // Forward all committed KvStore changes to the local WatchBus and enqueue
        // local synced mutations for debounced gossip broadcast when auto-sync is enabled.
        let watch_clone = watch.clone();
        let pending_clone = Arc::clone(&pending_broadcast);
        let notify_clone = Arc::clone(&broadcast_notify);
        let listener_id = store.add_change_listener(Arc::new(move |changes| {
            let mut notify_needed = false;
            for ch in changes {
                watch_clone.publish(WatchChange {
                    key: ch.key.clone(),
                    record: ch.record.clone(),
                    is_remote: ch.is_remote,
                });
                if auto_sync_enabled && !ch.is_remote && ch.key.is_synced() {
                    let mut pb = pending_clone.lock().unwrap_or_else(|e| e.into_inner());
                    match ch.key.prefix() {
                        KeyPrefix::Crdt | KeyPrefix::Docs => {
                            if pb.records.contains_key(&ch.key)
                                || pb.records.len() < DEFAULT_MAX_PENDING_BROADCAST_KEYS
                            {
                                pb.records.insert(ch.key.clone(), ch.record.clone());
                            } else {
                                pb.force_hint = true;
                            }
                            notify_needed = true;
                        }
                        KeyPrefix::Sync => {
                            // sync: payloads never travel over gossip; emit only a state_hash hint.
                            pb.force_hint = true;
                            notify_needed = true;
                        }
                        KeyPrefix::Locl | KeyPrefix::Memo => {}
                    }
                }
            }
            if notify_needed {
                notify_clone.notify_one();
            }
        }));

        let init_token = store.max_fencing_token().unwrap_or(0);
        let local_peer = transport.local_peer().clone();
        let reconciler = Reconciler::new(
            config.reconcile_split_threshold,
            config.reconcile_batch_size,
        );
        let reassembly = ReassemblyBuffer::with_limits(
            config.reassembly_max_entries,
            config.max_decompressed_bytes,
        );
        let broadcast_reassembly = ReassemblyBuffer::with_limits(
            config.reassembly_max_entries,
            config.max_decompressed_bytes,
        );
        let lock_coord = LockCoordinator::with_limits(
            local_peer,
            init_token,
            config.max_committed_locks,
            config.committed_lock_ttl.as_millis() as u64,
            config.max_peer_statuses,
            config.peer_status_ttl.as_millis() as u64,
        );
        let resume_states = BoundedResumeStates::new(
            config.max_resume_peers,
            config.max_resume_entries_per_peer,
            config.resume_state_ttl.as_millis() as u64,
        );
        let inbound_semaphore = Arc::new(Semaphore::new(config.max_inbound_concurrency.max(1)));

        Self {
            inner: Arc::new(EngineInner {
                store,
                watch,
                transport,
                presence,
                broadcast,
                config,
                reconciler,
                reassembly: Mutex::new(reassembly),
                broadcast_reassembly: Mutex::new(broadcast_reassembly),
                lock_coord: Mutex::new(lock_coord),
                resume_states: Mutex::new(resume_states),
                pending_rpcs: Mutex::new(HashMap::new()),
                pending_broadcast,
                broadcast_notify,
                remote_state_hashes: Mutex::new(HashMap::new()),
                in_flight_hint_pulls: Mutex::new(HashSet::new()),
                anti_entropy_cursor: AtomicUsize::new(0),
                reconnect_requested: AtomicBool::new(false),
                reconnect_notify: Notify::new(),
                inbound_semaphore,
                in_flight_inbound: Arc::new(AtomicUsize::new(0)),
                active_inbound: Arc::new(AtomicUsize::new(0)),
                peak_inbound: Arc::new(AtomicUsize::new(0)),
                inbound_drained: Arc::new(Notify::new()),
                listener_id: Mutex::new(Some(listener_id)),
                invalid_frames_dropped: AtomicU64::new(0),
                decompression_limit_rejections: AtomicU64::new(0),
                gossip_pushes_sent: AtomicU64::new(0),
                gossip_pushes_received: AtomicU64::new(0),
                gossip_hints_sent: AtomicU64::new(0),
                gossip_hints_received: AtomicU64::new(0),
                hint_pulls_triggered: AtomicU64::new(0),
                anti_entropy_rounds: AtomicU64::new(0),
                anti_entropy_reconciles: AtomicU64::new(0),
                anti_entropy_skips: AtomicU64::new(0),
                auto_catchups: AtomicU64::new(0),
                next_msg_id: AtomicU64::new(1),
                next_req_id: AtomicU64::new(1),
                next_lock_id: AtomicU64::new(1),
                shutdown: AtomicBool::new(false),
                shutdown_notify: Notify::new(),
            }),
        }
    }

    pub fn store(&self) -> &KvStore<P> {
        &self.inner.store
    }

    pub fn watch(&self) -> &WatchBus<P> {
        &self.inner.watch
    }

    pub fn local_peer(&self) -> &P {
        self.inner.transport.local_peer()
    }

    pub fn now_ms(&self) -> u64 {
        self.inner.store.clock().local_now_ms()
    }

    pub fn status(&self) -> PeerStatus {
        self.inner
            .lock_coord
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .local_status()
    }

    pub fn peer_status(&self, peer: &P) -> PeerStatus {
        self.inner
            .lock_coord
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .peer_status(peer)
    }

    pub fn set_peer_status_local(&self, peer: P, status: PeerStatus) {
        let now_ms = self.now_ms();
        self.inner
            .lock_coord
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .set_peer_status_at(peer, status, now_ms);
    }

    /// Update local participation status and broadcast `StatusAnnounce` to online peers.
    pub async fn set_status(&self, status: PeerStatus) {
        let max_token = {
            let mut lc = self.inner.lock_coord.lock().unwrap_or_else(|e| e.into_inner());
            lc.set_local_status(status);
            lc.max_committed_token()
        };
        let msg = SyncMessage::StatusAnnounce {
            status,
            max_fencing_token: max_token,
        };
        for peer in self.inner.presence.online_peers() {
            let _ = self.send_message(&peer, &msg).await;
        }
    }

    pub fn reassembly_in_flight(&self) -> usize {
        self.inner
            .reassembly
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .in_flight_count()
    }

    pub fn pending_request_count(&self) -> usize {
        self.inner
            .pending_rpcs
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .len()
    }

    pub fn active_lock_count(&self) -> usize {
        self.inner
            .lock_coord
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .active_lock_count()
    }

    /// Snapshot of 7x24 operational and health metrics across store, watch, and sync engine.
    pub fn metrics(&self) -> SyncMetrics {
        let lc = self.inner.lock_coord.lock().unwrap_or_else(|e| e.into_inner());
        let active_locks = lc.active_lock_count();
        let committed_locks = lc.committed_lock_count();
        let peer_statuses = lc.peer_status_count();
        drop(lc);
        SyncMetrics {
            store: self.inner.store.metrics(),
            watch: self.inner.watch.metrics(),
            reassembly_in_flight: self.reassembly_in_flight(),
            pending_rpcs: self.pending_request_count(),
            active_locks,
            committed_locks,
            peer_statuses,
            resume_peers: self
                .inner
                .resume_states
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .peer_count(),
            active_inbound_requests: self.inner.active_inbound.load(Ordering::Relaxed),
            in_flight_inbound_requests: self.inner.in_flight_inbound.load(Ordering::Relaxed),
            peak_inbound_concurrency: self.inner.peak_inbound.load(Ordering::Relaxed),
            invalid_frames_dropped: self.inner.invalid_frames_dropped.load(Ordering::Relaxed),
            decompression_limit_rejections: self
                .inner
                .decompression_limit_rejections
                .load(Ordering::Relaxed),
            gossip_pushes_sent: self.inner.gossip_pushes_sent.load(Ordering::Relaxed),
            gossip_pushes_received: self.inner.gossip_pushes_received.load(Ordering::Relaxed),
            gossip_hints_sent: self.inner.gossip_hints_sent.load(Ordering::Relaxed),
            gossip_hints_received: self.inner.gossip_hints_received.load(Ordering::Relaxed),
            hint_pulls_triggered: self.inner.hint_pulls_triggered.load(Ordering::Relaxed),
            anti_entropy_rounds: self.inner.anti_entropy_rounds.load(Ordering::Relaxed),
            anti_entropy_reconciles: self.inner.anti_entropy_reconciles.load(Ordering::Relaxed),
            anti_entropy_skips: self.inner.anti_entropy_skips.load(Ordering::Relaxed),
            auto_catchups: self.inner.auto_catchups.load(Ordering::Relaxed),
        }
    }

    /// Reclaim expired half-packets, expired locks/statuses, stale remote hashes, and resume states right now.
    pub fn reclaim_now(&self) -> usize {
        let now_ms = self.now_ms();
        let timeout_ms = self.inner.config.reassembly_timeout.as_millis() as u64;
        let dropped_frames = self
            .inner
            .reassembly
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .reclaim_expired(now_ms, timeout_ms);
        let dropped_bcast_frames = self
            .inner
            .broadcast_reassembly
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .reclaim_expired(now_ms, timeout_ms);
        let dropped_locks = self
            .inner
            .lock_coord
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .purge_expired(now_ms);
        let dropped_resume = self
            .inner
            .resume_states
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .reclaim_expired(now_ms);
        let hash_ttl_ms = self.inner.config.peer_status_ttl.as_millis() as u64;
        let dropped_hashes = if hash_ttl_ms > 0 {
            let mut hashes = self
                .inner
                .remote_state_hashes
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            let before = hashes.len();
            hashes.retain(|_, (_, ts)| *ts == 0 || now_ms.saturating_sub(*ts) < hash_ttl_ms);
            before.saturating_sub(hashes.len())
        } else {
            0
        };
        dropped_frames + dropped_bcast_frames + dropped_locks + dropped_resume + dropped_hashes
    }

    /// Notify engine that a peer disconnected so its in-flight half-packets are dropped immediately.
    pub fn on_peer_disconnected(&self, peer: &P) -> usize {
        self.inner
            .lock_coord
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove_peer_status(peer);
        self.inner
            .remote_state_hashes
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(peer);
        let p2p = self
            .inner
            .reassembly
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .drop_peer(peer);
        let bcast = self
            .inner
            .broadcast_reassembly
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .drop_peer(peer);
        p2p + bcast
    }

    /// Notify the auto-sync driver that the local node has come online or reconnected
    /// so it executes `catch_up_and_go_online()`.
    pub fn notify_network_reconnected(&self) {
        self.inner.reconnect_requested.store(true, Ordering::SeqCst);
        self.inner.reconnect_notify.notify_one();
    }

    /// Inspect the last cached remote `state_hash` observed for `peer` via gossip or reconciliation.
    pub fn cached_peer_state_hash(&self, peer: &P) -> Option<[u8; 32]> {
        self.inner
            .remote_state_hashes
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(peer)
            .map(|(h, _)| *h)
    }

    fn record_remote_state_hash(&self, peer: P, state_hash: [u8; 32]) {
        let now_ms = self.now_ms();
        let max_entries = self.inner.config.max_peer_statuses.max(1);
        let mut hashes = self
            .inner
            .remote_state_hashes
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if !hashes.contains_key(&peer) && hashes.len() >= max_entries {
            if let Some(oldest) = hashes
                .iter()
                .min_by_key(|(_, (_, ts))| *ts)
                .map(|(p, _)| p.clone())
            {
                hashes.remove(&oldest);
            }
        }
        hashes.insert(peer, (state_hash, now_ms));
    }

    /// Clear cached resume state for a peer.
    pub fn reset_resume_state(&self, peer: &P) {
        self.inner
            .resume_states
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(peer);
    }

    /// Stop accepting new frames and unregister the store change listener.
    pub fn shutdown(&self) {
        self.inner.shutdown.store(true, Ordering::SeqCst);
        self.inner.shutdown_notify.notify_waiters();
        if let Some(id) = self
            .inner
            .listener_id
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take()
        {
            self.inner.store.remove_change_listener(id);
        }
    }

    /// Graceful shutdown: stop accepting new frames, wait for in-flight inbound requests to drain
    /// (bounded by `timeout`), release locally held pessimistic locks to online peers, and flush
    /// the local `KvStore` write queue to disk.
    pub async fn shutdown_graceful(&self, timeout: Duration) -> ShutdownReport {
        self.shutdown();

        // 1. Drain in-flight inbound handle_request tasks within timeout.
        let drained_in_flight = if self.inner.in_flight_inbound.load(Ordering::SeqCst) == 0 {
            true
        } else {
            let drain_fut = async {
                loop {
                    let notified = self.inner.inbound_drained.notified();
                    if self.inner.in_flight_inbound.load(Ordering::SeqCst) == 0 {
                        return;
                    }
                    notified.await;
                }
            };
            tokio::time::timeout(timeout, drain_fut).await.is_ok()
        };

        // 2. Release all locally held pessimistic locks and notify online peers.
        let held_locks = self
            .inner
            .lock_coord
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take_local_held_locks();
        let locks_released = held_locks.len();
        let online_peers = self.inner.presence.online_peers();
        for prop in held_locks {
            let msg = SyncMessage::LockRelease {
                lock_id: prop.lock_id,
                prefix: prop.prefix.as_str().to_string(),
                proposer_bytes: prop.proposer.as_canonical_bytes().to_vec(),
                fencing_token: prop.fencing_token,
            };
            for peer in &online_peers {
                let _ = self.send_message(peer, &msg).await;
            }
        }

        // 3. Flush local KvStore write queue.
        let store_flushed = tokio::time::timeout(timeout, self.inner.store.flush())
            .await
            .is_ok_and(|r| r.is_ok());

        // 4. Cancel any lingering pending RPCs.
        self.inner
            .pending_rpcs
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clear();

        ShutdownReport {
            drained_in_flight,
            locks_released,
            store_flushed,
        }
    }

    /// Start background frame receive (P2P + TopicBroadcast), message dispatch, periodic
    /// reclaim, and (when `auto_sync_enabled`) the 3-tier automatic sync driver.
    pub fn start(&self) -> tokio::task::JoinHandle<()> {
        if self.inner.config.auto_sync_enabled {
            self.spawn_debounced_broadcast_driver();
            self.spawn_auto_sync_patrol_driver();
        }

        let engine = self.clone();
        tokio::spawn(async move {
            let mut reclaim_tick = tokio::time::interval(engine.inner.config.reclaim_interval);
            reclaim_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            let mut broadcast_closed = false;

            loop {
                if engine.inner.shutdown.load(Ordering::SeqCst) {
                    break;
                }
                tokio::select! {
                    _ = engine.inner.shutdown_notify.notified() => {
                        break;
                    }
                    _ = reclaim_tick.tick() => {
                        let _ = engine.reclaim_now();
                    }
                    incoming = engine.inner.transport.recv_frame() => {
                        let Some((from, frame)) = incoming else {
                            break;
                        };
                        let now_ms = engine.now_ms();
                        let decoded = {
                            let mut buf = engine.inner.reassembly.lock().unwrap_or_else(|e| e.into_inner());
                            buf.push_frame(from.clone(), frame, now_ms)
                        };
                        match decoded {
                            Ok(Some(msg)) => {
                                engine.dispatch_message(from, msg);
                            }
                            Ok(None) => {}
                            Err(e) => {
                                engine.inner.invalid_frames_dropped.fetch_add(1, Ordering::Relaxed);
                                let msg = e.to_string();
                                if msg.contains("decompressed payload exceeds") || msg.contains("payload_len") {
                                    engine.inner.decompression_limit_rejections.fetch_add(1, Ordering::Relaxed);
                                }
                                debug!(peer = ?from, error = %e, "dropped invalid incoming frame");
                            }
                        }
                    }
                    bcast = engine.inner.broadcast.recv_broadcast(), if !broadcast_closed => {
                        let Some((from, frame)) = bcast else {
                            broadcast_closed = true;
                            continue;
                        };
                        if &from == engine.local_peer() {
                            continue;
                        }
                        let now_ms = engine.now_ms();
                        let decoded = {
                            let mut buf = engine.inner.broadcast_reassembly.lock().unwrap_or_else(|e| e.into_inner());
                            buf.push_frame(from.clone(), frame, now_ms)
                        };
                        match decoded {
                            Ok(Some(msg)) => {
                                engine.dispatch_broadcast_message(from, msg);
                            }
                            Ok(None) => {}
                            Err(e) => {
                                engine.inner.invalid_frames_dropped.fetch_add(1, Ordering::Relaxed);
                                let msg = e.to_string();
                                if msg.contains("decompressed payload exceeds") || msg.contains("payload_len") {
                                    engine.inner.decompression_limit_rejections.fetch_add(1, Ordering::Relaxed);
                                }
                                debug!(peer = ?from, error = %e, "dropped invalid broadcast frame");
                            }
                        }
                    }
                }
            }
        })
    }

    fn spawn_debounced_broadcast_driver(&self) {
        let engine = self.clone();
        tokio::spawn(async move {
            loop {
                if engine.inner.shutdown.load(Ordering::SeqCst) {
                    break;
                }
                tokio::select! {
                    _ = engine.inner.shutdown_notify.notified() => break,
                    _ = engine.inner.broadcast_notify.notified() => {}
                }
                if engine.inner.shutdown.load(Ordering::SeqCst) {
                    break;
                }
                let debounce = engine.inner.config.broadcast_debounce;
                if !debounce.is_zero() {
                    tokio::select! {
                        _ = engine.inner.shutdown_notify.notified() => break,
                        _ = tokio::time::sleep(debounce) => {}
                    }
                }
                if engine.inner.shutdown.load(Ordering::SeqCst) {
                    break;
                }
                let _ = engine.flush_pending_broadcast().await;
            }
        });
    }

    fn spawn_auto_sync_patrol_driver(&self) {
        let engine = self.clone();
        tokio::spawn(async move {
            let interval = engine.inner.config.anti_entropy_interval.max(Duration::from_millis(10));
            let mut patrol_tick = tokio::time::interval(interval);
            patrol_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

            let mut prev_online: HashSet<P> = HashSet::new();
            let mut initialized = false;

            loop {
                if engine.inner.shutdown.load(Ordering::SeqCst) {
                    break;
                }
                tokio::select! {
                    _ = engine.inner.shutdown_notify.notified() => break,
                    _ = engine.inner.reconnect_notify.notified() => {
                        if engine.inner.shutdown.load(Ordering::SeqCst) {
                            break;
                        }
                        let current: HashSet<P> = engine.inner.presence.online_peers().into_iter().collect();
                        if initialized {
                            for departed in prev_online.difference(&current) {
                                engine.on_peer_disconnected(departed);
                            }
                        }
                        if !current.is_empty() {
                            engine.inner.reconnect_requested.store(false, Ordering::SeqCst);
                            engine.inner.auto_catchups.fetch_add(1, Ordering::Relaxed);
                            if engine.catch_up_and_go_online().await.is_err() {
                                engine.inner.reconnect_requested.store(true, Ordering::SeqCst);
                            }
                        }
                        prev_online = current;
                        initialized = true;
                    }
                    _ = patrol_tick.tick() => {
                        if engine.inner.shutdown.load(Ordering::SeqCst) {
                            break;
                        }
                        let current_vec = engine.inner.presence.online_peers();
                        let current: HashSet<P> = current_vec.iter().cloned().collect();
                        if initialized {
                            for departed in prev_online.difference(&current) {
                                engine.on_peer_disconnected(departed);
                            }
                        }
                        let forced = engine.inner.reconnect_requested.swap(false, Ordering::SeqCst);
                        let newly_connected = if initialized {
                            current.iter().any(|p| !prev_online.contains(p))
                        } else {
                            false
                        };
                        let came_online_from_offline = initialized && prev_online.is_empty() && !current.is_empty();
                        if (forced || came_online_from_offline || newly_connected) && !current.is_empty() {
                            engine.inner.auto_catchups.fetch_add(1, Ordering::Relaxed);
                            if engine.catch_up_and_go_online().await.is_err() {
                                engine.inner.reconnect_requested.store(true, Ordering::SeqCst);
                            }
                        }
                        prev_online = current;
                        initialized = true;

                        let _ = engine.run_anti_entropy_round().await;
                    }
                }
            }
        });
    }

    /// Flush coalesced local changes over `TopicBroadcast`:
    /// - Small `crdt:`/`docs:` updates (<= `gossip_inline_max_bytes`) go via `GossipPush`.
    /// - Oversized `crdt:`/`docs:` updates send a lightweight `GossipHint` (state_hash + keys).
    /// - Local `sync:` updates emit only a `GossipHint` (never `sync:` payloads).
    pub async fn flush_pending_broadcast(&self) -> Result<(), SyncError> {
        let (records, force_hint) = {
            let mut pb = self
                .inner
                .pending_broadcast
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            let recs = std::mem::take(&mut pb.records);
            let fh = pb.force_hint;
            pb.force_hint = false;
            (recs, fh)
        };
        if records.is_empty() && !force_hint {
            return Ok(());
        }

        let state_hash = self.inner.store.state_hash()?;
        let max_fencing_token = self
            .inner
            .lock_coord
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .max_committed_token();
        let max_inline = self.inner.config.gossip_inline_max_bytes.max(1);

        let mut small_batches: Vec<Vec<WireRecord>> = Vec::new();
        let mut cur_batch: Vec<WireRecord> = Vec::new();
        let mut cur_bytes: usize = 0;
        let mut hint_keys: Vec<String> = Vec::new();

        for (key, rec) in records {
            if !matches!(key.prefix(), KeyPrefix::Crdt | KeyPrefix::Docs) {
                continue;
            }
            let wr = WireRecord::from_stored(&rec);
            let est_bytes = postcard::to_allocvec(&wr).map(|v| v.len()).unwrap_or(usize::MAX);
            if est_bytes <= max_inline {
                if !cur_batch.is_empty() && cur_bytes.saturating_add(est_bytes) > max_inline {
                    small_batches.push(std::mem::take(&mut cur_batch));
                    cur_bytes = 0;
                }
                cur_bytes = cur_bytes.saturating_add(est_bytes);
                cur_batch.push(wr);
            } else {
                hint_keys.push(key.as_str().to_string());
            }
        }
        if !cur_batch.is_empty() {
            small_batches.push(cur_batch);
        }

        for batch in small_batches {
            let msg = SyncMessage::GossipPush {
                records: batch,
                state_hash,
                max_fencing_token,
            };
            self.broadcast_message(&msg).await?;
            self.inner.gossip_pushes_sent.fetch_add(1, Ordering::Relaxed);
        }

        if !hint_keys.is_empty() || force_hint {
            let msg = SyncMessage::GossipHint {
                state_hash,
                max_fencing_token,
                keys: hint_keys,
            };
            self.broadcast_message(&msg).await?;
            self.inner.gossip_hints_sent.fetch_add(1, Ordering::Relaxed);
        }

        Ok(())
    }

    /// Broadcast a lightweight heartbeat carrying local `state_hash` and `max_fencing_token`.
    pub async fn broadcast_heartbeat(&self) -> Result<(), SyncError> {
        let state_hash = self.inner.store.state_hash()?;
        let max_fencing_token = self
            .inner
            .lock_coord
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .max_committed_token();
        let msg = SyncMessage::GossipHint {
            state_hash,
            max_fencing_token,
            keys: Vec::new(),
        };
        self.broadcast_message(&msg).await?;
        self.inner.gossip_hints_sent.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }

    /// Execute one anti-entropy patrol round: reclaim expired state, broadcast a lightweight
    /// `state_hash` heartbeat, skip peers whose cached `state_hash` matches local state, and
    /// reconcile with 1-2 differing or unknown peers via P2P `reconcile_with_peer`.
    /// Returns the number of peers reconciled in this round.
    pub async fn run_anti_entropy_round(&self) -> usize {
        self.inner.anti_entropy_rounds.fetch_add(1, Ordering::Relaxed);
        let _ = self.reclaim_now();
        let _ = self.broadcast_heartbeat().await;

        let Ok(local_hash) = self.inner.store.state_hash() else {
            return 0;
        };
        let mut peers = self.inner.presence.online_peers();
        peers.sort();
        if peers.is_empty() {
            return 0;
        }

        let mut candidates = Vec::new();
        {
            let hashes = self
                .inner
                .remote_state_hashes
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            for peer in peers {
                if let Some((remote_hash, _)) = hashes.get(&peer) {
                    if *remote_hash == local_hash {
                        self.inner.anti_entropy_skips.fetch_add(1, Ordering::Relaxed);
                        continue;
                    }
                }
                candidates.push(peer);
            }
        }

        if candidates.is_empty() {
            return 0;
        }

        let fanout = self.inner.config.anti_entropy_fanout.clamp(1, 2);
        let start = self
            .inner
            .anti_entropy_cursor
            .fetch_add(fanout, Ordering::Relaxed)
            % candidates.len();

        let mut reconciled = 0usize;
        for i in 0..fanout.min(candidates.len()) {
            let peer = &candidates[(start + i) % candidates.len()];
            if self.reconcile_with_peer(peer).await.is_ok() {
                reconciled += 1;
                self.inner
                    .anti_entropy_reconciles
                    .fetch_add(1, Ordering::Relaxed);
            }
        }
        reconciled
    }

    async fn broadcast_message(&self, msg: &SyncMessage) -> Result<usize, SyncError> {
        let msg_id = self.inner.next_msg_id.fetch_add(1, Ordering::Relaxed);
        let frames = encode_to_frames(msg_id, msg, self.inner.config.chunk_size)?;
        let mut bytes = 0usize;
        for frame in frames {
            if let slfdb_core::WireFrame::Payload(ref p) = frame {
                bytes += p.data.len();
            }
            self.inner.broadcast.broadcast_frame(frame).await?;
        }
        Ok(bytes)
    }

    fn dispatch_broadcast_message(&self, from: P, msg: SyncMessage) {
        if self.inner.shutdown.load(Ordering::SeqCst) {
            return;
        }
        match msg {
            SyncMessage::GossipPush { .. } | SyncMessage::GossipHint { .. } => {
                self.inner.in_flight_inbound.fetch_add(1, Ordering::SeqCst);
                let engine = self.clone();
                tokio::spawn(async move {
                    struct InFlightDrop {
                        counter: Arc<AtomicUsize>,
                        notify: Arc<Notify>,
                    }
                    impl Drop for InFlightDrop {
                        fn drop(&mut self) {
                            if self.counter.fetch_sub(1, Ordering::SeqCst) == 1 {
                                self.notify.notify_waiters();
                            }
                        }
                    }
                    let _in_flight_guard = InFlightDrop {
                        counter: Arc::clone(&engine.inner.in_flight_inbound),
                        notify: Arc::clone(&engine.inner.inbound_drained),
                    };
                    let Ok(_permit) = Arc::clone(&engine.inner.inbound_semaphore).acquire_owned().await else {
                        return;
                    };
                    let cur = engine.inner.active_inbound.fetch_add(1, Ordering::SeqCst) + 1;
                    engine.inner.peak_inbound.fetch_max(cur, Ordering::Relaxed);
                    struct ActiveDrop(Arc<AtomicUsize>);
                    impl Drop for ActiveDrop {
                        fn drop(&mut self) {
                            self.0.fetch_sub(1, Ordering::SeqCst);
                        }
                    }
                    let _active_guard = ActiveDrop(Arc::clone(&engine.inner.active_inbound));
                    engine.handle_broadcast_message(from, msg).await;
                });
            }
            _ => {
                // Strictly reject non-gossip protocol messages (e.g. LockVoteReq / ChangesetCommitReq)
                // on the broadcast channel.
                self.inner.invalid_frames_dropped.fetch_add(1, Ordering::Relaxed);
                debug!(peer = ?from, "dropped non-gossip message on broadcast channel");
            }
        }
    }

    async fn handle_broadcast_message(&self, from: P, msg: SyncMessage) {
        match msg {
            SyncMessage::GossipPush {
                records,
                state_hash,
                max_fencing_token,
            } => {
                self.inner.gossip_pushes_received.fetch_add(1, Ordering::Relaxed);
                self.record_remote_state_hash(from.clone(), state_hash);
                self.inner
                    .lock_coord
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .observe_token(max_fencing_token);

                if records.is_empty() {
                    return;
                }
                let Ok(decoded) = self.inner.reconciler.decode_wire_records(&records) else {
                    self.inner.invalid_frames_dropped.fetch_add(1, Ordering::Relaxed);
                    return;
                };
                // Strictly allow only crdt: and docs: records via GossipPush.
                let allowed: Vec<StoredRecord<P>> = decoded
                    .into_iter()
                    .filter(|r| matches!(r.key.prefix(), KeyPrefix::Crdt | KeyPrefix::Docs))
                    .collect();
                if !allowed.is_empty() {
                    let _ = self.inner.store.apply_remote_records(allowed).await;
                }
            }
            SyncMessage::GossipHint {
                state_hash,
                max_fencing_token,
                keys,
            } => {
                self.inner.gossip_hints_received.fetch_add(1, Ordering::Relaxed);
                self.record_remote_state_hash(from.clone(), state_hash);
                self.inner
                    .lock_coord
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .observe_token(max_fencing_token);

                if keys.is_empty() {
                    return;
                }
                if self.inner.store.state_hash().ok() == Some(state_hash) {
                    return;
                }
                if !self.inner.presence.is_peer_online(&from) {
                    return;
                }
                let inserted = self
                    .inner
                    .in_flight_hint_pulls
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .insert(from.clone());
                if !inserted {
                    return;
                }
                self.inner.hint_pulls_triggered.fetch_add(1, Ordering::Relaxed);

                let mut parsed_docs = Vec::new();
                let mut need_full_reconcile = false;
                for k in &keys {
                    if let Ok(parsed) = Key::parse(k) {
                        match parsed.prefix() {
                            KeyPrefix::Docs => parsed_docs.push(parsed),
                            KeyPrefix::Crdt | KeyPrefix::Sync => need_full_reconcile = true,
                            KeyPrefix::Locl | KeyPrefix::Memo => {}
                        }
                    }
                }

                if !need_full_reconcile && !parsed_docs.is_empty() {
                    for doc_key in &parsed_docs {
                        if self.sync_doc_delta(&from, doc_key).await.is_err() {
                            need_full_reconcile = true;
                            break;
                        }
                    }
                }
                if need_full_reconcile {
                    let _ = self.reconcile_with_peer(&from).await;
                }

                self.inner
                    .in_flight_hint_pulls
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .remove(&from);
            }
            _ => {}
        }
    }

    fn dispatch_message(&self, from: P, msg: SyncMessage) {
        // Fast-path responses to pending RPCs without spawning.
        match &msg {
            SyncMessage::RangeCheckResp { req_id, .. }
            | SyncMessage::DocDeltaResp { req_id, .. }
            | SyncMessage::LockVoteResp { req_id, .. }
            | SyncMessage::ChangesetCommitAck { req_id, .. } => {
                let req_id = *req_id;
                let tx = self
                    .inner
                    .pending_rpcs
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .remove(&req_id);
                if let Some(tx) = tx {
                    let _ = tx.send(msg);
                }
                return;
            }
            SyncMessage::PushBatchAck { batch_id, .. } => {
                let batch_id = *batch_id;
                let tx = self
                    .inner
                    .pending_rpcs
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .remove(&batch_id);
                if let Some(tx) = tx {
                    let _ = tx.send(msg);
                }
                return;
            }
            SyncMessage::StatusAnnounce {
                status,
                max_fencing_token,
            } => {
                let now_ms = self.now_ms();
                let mut lc = self.inner.lock_coord.lock().unwrap_or_else(|e| e.into_inner());
                lc.set_peer_status_at(from, *status, now_ms);
                lc.observe_token(*max_fencing_token);
                return;
            }
            _ => {}
        }

        if self.inner.shutdown.load(Ordering::SeqCst) {
            return;
        }

        // Spawn bounded handler for inbound requests so receive loop never blocks while
        // capping concurrent request execution via Semaphore.
        self.inner.in_flight_inbound.fetch_add(1, Ordering::SeqCst);
        let engine = self.clone();
        tokio::spawn(async move {
            struct InFlightDrop {
                counter: Arc<AtomicUsize>,
                notify: Arc<Notify>,
            }
            impl Drop for InFlightDrop {
                fn drop(&mut self) {
                    if self.counter.fetch_sub(1, Ordering::SeqCst) == 1 {
                        self.notify.notify_waiters();
                    }
                }
            }
            let _in_flight_guard = InFlightDrop {
                counter: Arc::clone(&engine.inner.in_flight_inbound),
                notify: Arc::clone(&engine.inner.inbound_drained),
            };
            let Ok(_permit) = Arc::clone(&engine.inner.inbound_semaphore).acquire_owned().await else {
                return;
            };
            let cur = engine.inner.active_inbound.fetch_add(1, Ordering::SeqCst) + 1;
            engine.inner.peak_inbound.fetch_max(cur, Ordering::Relaxed);
            struct ActiveDrop(Arc<AtomicUsize>);
            impl Drop for ActiveDrop {
                fn drop(&mut self) {
                    self.0.fetch_sub(1, Ordering::SeqCst);
                }
            }
            let _active_guard = ActiveDrop(Arc::clone(&engine.inner.active_inbound));
            engine.handle_request(from, msg).await;
        });
    }

    async fn handle_request(&self, from: P, msg: SyncMessage) {
        match msg {
            SyncMessage::RangeCheckReq {
                req_id,
                start,
                end,
                fingerprint,
                resume_cursor,
            } => {
                let batch_id = self.inner.next_req_id.fetch_add(1, Ordering::Relaxed);
                let reply = match self.inner.reconciler.handle_range_check(
                    &self.inner.store,
                    start.as_deref(),
                    end.as_deref(),
                    fingerprint,
                    resume_cursor,
                    batch_id,
                ) {
                    Ok(r) => r,
                    Err(e) => {
                        warn!(peer = ?from, error = %e, "handle_range_check failed");
                        return;
                    }
                };
                let resp = SyncMessage::RangeCheckResp {
                    req_id,
                    start,
                    end,
                    reply,
                };
                let _ = self.send_message(&from, &resp).await;
            }
            SyncMessage::PushBatchReq {
                batch_id,
                cursor,
                total_batches: _,
                records,
            } => {
                let (ok, storage_full, error) = match self
                    .inner
                    .reconciler
                    .decode_wire_records(&records)
                {
                    Ok(decoded) => match self.inner.store.apply_remote_records(decoded).await {
                        Ok(_report) => {
                            if let Ok(tok) = self.inner.store.max_fencing_token() {
                                self.inner
                                    .lock_coord
                                    .lock()
                                    .unwrap_or_else(|e| e.into_inner())
                                    .record_committed_token(tok);
                            }
                            (true, false, None)
                        }
                        Err(e) => {
                            let full = e.is_storage_full();
                            (false, full, Some(e.to_string()))
                        }
                    },
                    Err(e) => (false, false, Some(e.to_string())),
                };
                let ack = SyncMessage::PushBatchAck {
                    batch_id,
                    cursor,
                    ok,
                    storage_full,
                    error,
                };
                let _ = self.send_message(&from, &ack).await;
            }
            SyncMessage::DocStateVectorReq {
                req_id,
                key,
                state_vector,
            } => {
                let Ok(parsed_key) = Key::parse(&key) else {
                    return;
                };
                if parsed_key.prefix() != KeyPrefix::Docs {
                    return;
                }
                let Ok(Some(rec)) = self.inner.store.get(&parsed_key) else {
                    return;
                };
                let (delta, is_tombstone) = match &rec.value {
                    RecordValue::Doc(doc_bytes) => {
                        let delta = if state_vector.is_empty() {
                            doc_bytes.to_vec()
                        } else {
                            match diff_doc_update(doc_bytes, &state_vector) {
                                Ok(d) => d,
                                Err(_) => doc_bytes.to_vec(),
                            }
                        };
                        (delta, false)
                    }
                    RecordValue::DocTombstone => (Vec::new(), true),
                    _ => return,
                };
                let resp = SyncMessage::DocDeltaResp {
                    req_id,
                    key,
                    delta,
                    is_tombstone,
                    hlc: rec.meta.hlc,
                    author_bytes: rec.meta.author_id.as_canonical_bytes().to_vec(),
                };
                let _ = self.send_message(&from, &resp).await;
            }
            SyncMessage::LockVoteReq { req_id, proposal } => {
                let Ok(prop) = proposal.to_proposal::<P>() else {
                    return;
                };
                let now_ms = self.now_ms();
                let decision = {
                    let mut lc = self.inner.lock_coord.lock().unwrap_or_else(|e| e.into_inner());
                    lc.evaluate_vote(&prop, now_ms)
                };
                let resp = SyncMessage::LockVoteResp {
                    req_id,
                    lock_id: prop.lock_id,
                    granted: decision.granted,
                    current_fencing_token: decision.current_fencing_token,
                    reason: decision.reason,
                };
                let _ = self.send_message(&from, &resp).await;
            }
            SyncMessage::LockRelease {
                lock_id,
                prefix: _,
                proposer_bytes,
                fencing_token: _,
            } => {
                if let Ok(proposer) = P::from_canonical_bytes(&proposer_bytes) {
                    self.inner
                        .lock_coord
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .release_lock(lock_id, &proposer);
                }
            }
            SyncMessage::ChangesetCommitReq { req_id, changeset } => {
                let (ok, storage_full, error, lock_id) = match changeset.to_changeset::<P>() {
                    Ok(cs) => {
                        let lid = cs.lock_id;
                        let now_ms = self.now_ms();
                        let validation = {
                            let mut lc = self.inner.lock_coord.lock().unwrap_or_else(|e| e.into_inner());
                            lc.validate_changeset_commit(&cs, now_ms)
                        };
                        match validation {
                            Ok(()) => match self.inner.store.apply_pessimistic_changeset(&cs).await {
                                Ok(_) => {
                                    self.inner
                                        .lock_coord
                                        .lock()
                                        .unwrap_or_else(|e| e.into_inner())
                                        .mark_committed_at(cs.lock_id, cs.fencing_token, now_ms);
                                    (true, false, None, lid)
                                }
                                Err(e) => {
                                    let full = e.is_storage_full();
                                    (false, full, Some(e.to_string()), lid)
                                }
                            },
                            Err(e) => (false, false, Some(e.to_string()), lid),
                        }
                    }
                    Err(e) => (false, false, Some(e.to_string()), 0),
                };
                let ack = SyncMessage::ChangesetCommitAck {
                    req_id,
                    lock_id,
                    ok,
                    storage_full,
                    error,
                };
                let _ = self.send_message(&from, &ack).await;
            }
            _ => {}
        }
    }

    async fn send_message(&self, to: &P, msg: &SyncMessage) -> Result<usize, SyncError> {
        let msg_id = self.inner.next_msg_id.fetch_add(1, Ordering::Relaxed);
        let frames = encode_to_frames(msg_id, msg, self.inner.config.chunk_size)?;
        let mut bytes = 0usize;
        for frame in frames {
            if let slfdb_core::WireFrame::Payload(ref p) = frame {
                bytes += p.data.len();
            }
            self.inner.transport.send_frame(to, frame).await?;
        }
        Ok(bytes)
    }

    async fn rpc_with_retry<F>(&self, to: &P, mut build_msg: F) -> Result<(SyncMessage, usize), SyncError>
    where
        F: FnMut(u64) -> SyncMessage,
    {
        let mut total_bytes = 0usize;
        for attempt in 0..=self.inner.config.max_retries {
            if !self.inner.presence.is_peer_online(to) {
                return Err(SyncError::Disconnected(format!("peer {to:?} offline")));
            }
            let req_id = self.inner.next_req_id.fetch_add(1, Ordering::Relaxed);
            let msg = build_msg(req_id);
            let (tx, rx) = oneshot::channel();
            self.inner
                .pending_rpcs
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .insert(req_id, tx);

            match self.send_message(to, &msg).await {
                Ok(b) => total_bytes += b,
                Err(e) => {
                    self.inner
                        .pending_rpcs
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .remove(&req_id);
                    if attempt == self.inner.config.max_retries {
                        return Err(e);
                    }
                    continue;
                }
            }

            match tokio::time::timeout(self.inner.config.request_timeout, rx).await {
                Ok(Ok(resp)) => return Ok((resp, total_bytes)),
                Ok(Err(_)) => {
                    return Err(SyncError::Disconnected("rpc channel closed".into()));
                }
                Err(_elapsed) => {
                    self.inner
                        .pending_rpcs
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .remove(&req_id);
                    if attempt == self.inner.config.max_retries {
                        return Err(SyncError::Timeout(format!(
                            "rpc to {to:?} timed out after {} attempts",
                            attempt + 1
                        )));
                    }
                }
            }
        }
        Err(SyncError::Timeout(format!("rpc to {to:?} exhausted retries")))
    }

    /// Run XOR BLAKE3 range-based set reconciliation with `peer`, with resumable cursors.
    pub async fn reconcile_with_peer(&self, peer: &P) -> Result<ReconcileSummary, SyncError> {
        let mut summary = ReconcileSummary::default();
        let mut queue: VecDeque<(Option<String>, Option<String>)> = VecDeque::new();
        queue.push_back((None, None));

        while let Some((start, end)) = queue.pop_front() {
            let local_fp = self
                .inner
                .store
                .range_fingerprint(start.as_deref(), end.as_deref())?;

            let range_key = (start.clone(), end.clone());
            // Skip sub-range if previously converged and local fingerprint unchanged (resumable).
            let already_converged = {
                let states = self.inner.resume_states.lock().unwrap_or_else(|e| e.into_inner());
                states
                    .get_converged(peer, &range_key)
                    .is_some_and(|fp| fp == local_fp && (start.is_some() || end.is_some()))
            };
            if already_converged {
                continue;
            }

            let mut resume_cursor = {
                let states = self.inner.resume_states.lock().unwrap_or_else(|e| e.into_inner());
                states.get_cursor(peer, &range_key)
            };

            let mut remote_seen: HashMap<Key, WireRecord> = HashMap::new();
            loop {
                summary.rounds += 1;
                let s_clone = start.clone();
                let e_clone = end.clone();
                let (resp, bytes) = self
                    .rpc_with_retry(peer, |req_id| SyncMessage::RangeCheckReq {
                        req_id,
                        start: s_clone.clone(),
                        end: e_clone.clone(),
                        fingerprint: local_fp,
                        resume_cursor,
                    })
                    .await?;
                summary.bytes_sent += bytes;

                let SyncMessage::RangeCheckResp { reply, .. } = resp else {
                    return Err(SyncError::InvalidFrame("unexpected reply to RangeCheckReq".into()));
                };

                match reply {
                    RangeReplyKind::Match => {
                        let now_ms = self.now_ms();
                        let mut states = self
                            .inner
                            .resume_states
                            .lock()
                            .unwrap_or_else(|e| e.into_inner());
                        if start.is_some() || end.is_some() {
                            states.mark_converged(peer.clone(), range_key.clone(), local_fp, now_ms);
                        } else {
                            states.clear_cursor(peer.clone(), &range_key, now_ms);
                        }
                        break;
                    }
                    RangeReplyKind::Split(sub_fps) => {
                        let now_ms = self.now_ms();
                        for sub in sub_fps {
                            let my_sub_fp = self
                                .inner
                                .store
                                .range_fingerprint(sub.start.as_deref(), sub.end.as_deref())?;
                            if my_sub_fp != sub.fingerprint {
                                let sub_key = (sub.start.clone(), sub.end.clone());
                                self.inner
                                    .resume_states
                                    .lock()
                                    .unwrap_or_else(|e| e.into_inner())
                                    .clear_converged(peer, &sub_key);
                                queue.push_back(sub_key);
                            } else {
                                let mut states = self
                                    .inner
                                    .resume_states
                                    .lock()
                                    .unwrap_or_else(|e| e.into_inner());
                                states.mark_converged(
                                    peer.clone(),
                                    (sub.start, sub.end),
                                    my_sub_fp,
                                    now_ms,
                                );
                            }
                        }
                        break;
                    }
                    RangeReplyKind::Records {
                        batch_id: _,
                        cursor,
                        total_batches,
                        records,
                    } => {
                        summary.batches_received += 1;
                        summary.records_received += records.len();
                        for wr in &records {
                            if let Ok(k) = Key::parse(&wr.key) {
                                remote_seen.insert(k, wr.clone());
                            }
                        }
                        if !records.is_empty() {
                            let decoded = self.inner.reconciler.decode_wire_records(&records)?;
                            self.inner.store.apply_remote_records(decoded).await?;
                            if let Ok(tok) = self.inner.store.max_fencing_token() {
                                self.inner
                                    .lock_coord
                                    .lock()
                                    .unwrap_or_else(|e| e.into_inner())
                                    .record_committed_token(tok);
                            }
                        }

                        if cursor + 1 < total_batches {
                            resume_cursor = cursor + 1;
                            let now_ms = self.now_ms();
                            let mut states = self
                                .inner
                                .resume_states
                                .lock()
                                .unwrap_or_else(|e| e.into_inner());
                            states.set_cursor(peer.clone(), range_key.clone(), resume_cursor, now_ms);
                            continue;
                        }

                        // All remote batches for this range have been pulled. Push our missing/newer diffs.
                        let local_recs = self.inner.reconciler.local_records_in_range(
                            &self.inner.store,
                            start.as_deref(),
                            end.as_deref(),
                        )?;
                        let to_push = self
                            .inner
                            .reconciler
                            .compute_push_diff(&local_recs, &remote_seen);
                        let batches = self.inner.reconciler.chunk_wire_records(&to_push);
                        let total_push = batches.len() as u32;
                        for (idx, batch) in batches.into_iter().enumerate() {
                            let count = batch.len();
                            let (ack_msg, pbytes) = self
                                .rpc_with_retry(peer, |batch_id| SyncMessage::PushBatchReq {
                                    batch_id,
                                    cursor: idx as u32,
                                    total_batches: total_push,
                                    records: batch.clone(),
                                })
                                .await?;
                            summary.bytes_sent += pbytes;
                            let SyncMessage::PushBatchAck {
                                ok,
                                storage_full,
                                error,
                                ..
                            } = ack_msg
                            else {
                                return Err(SyncError::InvalidFrame(
                                    "unexpected reply to PushBatchReq".into(),
                                ));
                            };
                            if !ok {
                                if storage_full {
                                    return Err(SyncError::StorageFull(
                                        error.unwrap_or_else(|| "remote storage full".into()),
                                    ));
                                }
                                return Err(SyncError::Transport(
                                    error.unwrap_or_else(|| "remote rejected batch".into()),
                                ));
                            }
                            summary.batches_sent += 1;
                            summary.records_sent += count;
                        }

                        let final_fp = self
                            .inner
                            .store
                            .range_fingerprint(start.as_deref(), end.as_deref())?;
                        let now_ms = self.now_ms();
                        let mut states = self
                            .inner
                            .resume_states
                            .lock()
                            .unwrap_or_else(|e| e.into_inner());
                        if start.is_some() || end.is_some() {
                            states.mark_converged(peer.clone(), range_key.clone(), final_fp, now_ms);
                        } else {
                            states.clear_cursor(peer.clone(), &range_key, now_ms);
                        }
                        break;
                    }
                }
            }
        }

        if let Ok(local_hash) = self.inner.store.state_hash() {
            self.record_remote_state_hash(peer.clone(), local_hash);
        }
        Ok(summary)
    }

    /// Reconcile with all currently connected peers.
    pub async fn reconcile_all_online(&self) -> Vec<(P, Result<ReconcileSummary, SyncError>)> {
        let peers = self.inner.presence.online_peers();
        let mut results = Vec::with_capacity(peers.len());
        for peer in peers {
            let res = self.reconcile_with_peer(&peer).await;
            results.push((peer, res));
        }
        results
    }

    /// Enter `CatchingUp`, reconcile with all online peers, and only transition to `Online` once caught up.
    pub async fn catch_up_and_go_online(&self) -> Result<(), SyncError> {
        self.set_status(PeerStatus::CatchingUp).await;
        let peers = self.inner.presence.online_peers();
        for peer in &peers {
            self.reconcile_with_peer(peer).await?;
        }
        self.set_status(PeerStatus::Online).await;
        Ok(())
    }

    /// Pull minimal Yjs V1 delta for a `docs:` key from `peer` using `DocStateVectorReq`.
    /// Returns the number of delta bytes received.
    pub async fn sync_doc_delta(&self, peer: &P, key: &Key) -> Result<usize, SyncError> {
        if key.prefix() != KeyPrefix::Docs {
            return Err(SyncError::InvalidFrame(
                "sync_doc_delta requires docs: prefix".into(),
            ));
        }
        let local_sv = match self.inner.store.get(key)? {
            Some(rec) => match rec.value.as_doc() {
                Some(bytes) => encode_doc_state_vector(bytes)?,
                None => Vec::new(),
            },
            None => Vec::new(),
        };

        let key_str = key.as_str().to_string();
        let (resp, _bytes) = self
            .rpc_with_retry(peer, |req_id| SyncMessage::DocStateVectorReq {
                req_id,
                key: key_str.clone(),
                state_vector: local_sv.clone(),
            })
            .await?;

        let SyncMessage::DocDeltaResp {
            delta,
            is_tombstone,
            hlc,
            author_bytes,
            ..
        } = resp
        else {
            return Err(SyncError::InvalidFrame(
                "unexpected reply to DocStateVectorReq".into(),
            ));
        };

        let delta_len = delta.len();
        if is_tombstone {
            let author_id = P::from_canonical_bytes(&author_bytes)?;
            let rec = StoredRecord {
                key: key.clone(),
                value: RecordValue::DocTombstone,
                meta: RecordMeta {
                    hlc,
                    author_id,
                    updated_at_local_ms: self.now_ms(),
                    fencing_token: None,
                },
            };
            self.inner.store.apply_remote_records(vec![rec]).await?;
        } else if !delta.is_empty() {
            let author_id = P::from_canonical_bytes(&author_bytes)?;
            let rec = StoredRecord {
                key: key.clone(),
                value: RecordValue::Doc(delta),
                meta: RecordMeta {
                    hlc,
                    author_id,
                    updated_at_local_ms: self.now_ms(),
                    fencing_token: None,
                },
            };
            self.inner.store.apply_remote_records(vec![rec]).await?;
        }
        Ok(delta_len)
    }

    /// Acquire a pessimistic timed prefix lock on `sync:<prefix>` across the online majority.
    pub async fn acquire_pessimistic_lock(
        &self,
        prefix: KeyPrefixFilter,
        ttl: Duration,
    ) -> Result<LockLease<P>, SyncError> {
        LockCoordinator::<P>::validate_lock_prefix(&prefix)?;

        let now_ms = self.now_ms();
        let ttl_ms = ttl.as_millis().max(1) as u64;
        let connected = self.inner.presence.online_peers();

        let (proposal, remote_voters, total_online, needed) = {
            let mut lc = self.inner.lock_coord.lock().unwrap_or_else(|e| e.into_inner());
            if lc.local_status() != PeerStatus::Online {
                return Err(SyncError::CatchingUp);
            }
            let lock_id = self.inner.next_lock_id.fetch_add(1, Ordering::Relaxed);
            // Mix local peer bytes into lock_id uniqueness while keeping deterministic sequence.
            let token = lc.next_fencing_token();
            let proposal = LockProposal::new(
                lock_id,
                prefix.clone(),
                self.local_peer().clone(),
                token,
                ttl_ms,
            );
            let local_vote = lc.evaluate_vote(&proposal, now_ms);
            if !local_vote.granted {
                return Err(SyncError::LockContention {
                    prefix: prefix.as_str().to_string(),
                    reason: local_vote.reason,
                });
            }
            let (voters, total, needed) = lc.online_quorum(&connected);
            (proposal, voters, total, needed)
        };

        let lease = LockLease {
            proposal: proposal.clone(),
            expires_at_ms: now_ms.saturating_add(ttl_ms),
        };

        // Single-node online (M10): quorum = 1, granted immediately!
        if 1 >= needed {
            return Ok(lease);
        }

        let wire_prop = WireLockProposal::from_proposal(&proposal);
        let mut handles = Vec::with_capacity(remote_voters.len());
        for voter in remote_voters.iter().cloned() {
            let eng = self.clone();
            let wp = wire_prop.clone();
            handles.push(tokio::spawn(async move {
                let res = eng
                    .rpc_with_retry(&voter, |req_id| SyncMessage::LockVoteReq {
                        req_id,
                        proposal: wp.clone(),
                    })
                    .await;
                (voter, res)
            }));
        }

        let mut granted_count = 1usize; // local self vote
        let mut saw_contention = false;
        let mut contention_reason = String::new();

        for handle in handles {
            let Ok((_voter, res)) = handle.await else {
                continue;
            };
            if let Ok((SyncMessage::LockVoteResp {
                granted,
                current_fencing_token,
                reason,
                ..
            }, _)) = res
            {
                self.inner
                    .lock_coord
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .observe_token(current_fencing_token);
                if granted {
                    granted_count += 1;
                } else if reason.contains("contention") || reason.contains("stale") {
                    saw_contention = true;
                    contention_reason = reason;
                }
            }
        }

        // Verify we still hold the local lease (not preempted or expired while collecting votes).
        let still_valid = {
            let mut lc = self.inner.lock_coord.lock().unwrap_or_else(|e| e.into_inner());
            lc.check_local_lease(&lease, self.now_ms())
        };

        if granted_count >= needed && still_valid.is_ok() {
            return Ok(lease);
        }

        // Quorum failed or preempted: release lock everywhere.
        self.release_pessimistic_lock(&lease).await;
        if let Err(e) = still_valid {
            return Err(e);
        }
        if saw_contention {
            return Err(SyncError::LockContention {
                prefix: prefix.as_str().to_string(),
                reason: contention_reason,
            });
        }
        Err(SyncError::NoQuorum {
            needed,
            granted: granted_count,
            online_total: total_online,
        })
    }

    /// Release a previously acquired pessimistic lock across online peers.
    pub async fn release_pessimistic_lock(&self, lease: &LockLease<P>) {
        self.inner
            .lock_coord
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .release_lock(lease.proposal.lock_id, &lease.proposal.proposer);
        let msg = SyncMessage::LockRelease {
            lock_id: lease.proposal.lock_id,
            prefix: lease.proposal.prefix.as_str().to_string(),
            proposer_bytes: lease.proposal.proposer.as_canonical_bytes().to_vec(),
            fencing_token: lease.proposal.fencing_token,
        };
        for peer in self.inner.presence.online_peers() {
            let _ = self.send_message(&peer, &msg).await;
        }
    }

    /// Commit an atomic `PessimisticTxn<P>` bound to `lease`, requiring online majority persistence.
    pub async fn commit_pessimistic(
        &self,
        lease: LockLease<P>,
        txn: PessimisticTxn<P>,
    ) -> Result<Changeset<P>, SyncError> {
        let now_ms = self.now_ms();
        let connected = self.inner.presence.online_peers();
        let (remote_voters, total_online, needed) = {
            let mut lc = self.inner.lock_coord.lock().unwrap_or_else(|e| e.into_inner());
            if lc.local_status() != PeerStatus::Online {
                return Err(SyncError::CatchingUp);
            }
            lc.check_local_lease(&lease, now_ms)?;
            lc.online_quorum(&connected)
        };

        let cs = txn.into_changeset();

        // Single-node online: commit directly to local store.
        if 1 >= needed {
            self.inner.store.apply_pessimistic_changeset(&cs).await?;
            self.inner
                .lock_coord
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .mark_committed_at(cs.lock_id, cs.fencing_token, now_ms);
            return Ok(cs);
        }

        // Replicate Changeset to all online voters and require majority persistence BEFORE local commit
        // so that a 2-node cluster never unilaterally commits when the remote peer fails/ENOSPC.
        let wire_cs = WireChangeset::from_changeset(&cs);
        let mut handles = Vec::with_capacity(remote_voters.len());
        for voter in remote_voters.iter().cloned() {
            let eng = self.clone();
            let wcs = wire_cs.clone();
            handles.push(tokio::spawn(async move {
                let res = eng
                    .rpc_with_retry(&voter, |req_id| SyncMessage::ChangesetCommitReq {
                        req_id,
                        changeset: wcs.clone(),
                    })
                    .await;
                (voter, res)
            }));
        }

        let mut remote_acks = 0usize;
        for handle in handles {
            let Ok((_voter, res)) = handle.await else {
                continue;
            };
            if let Ok((SyncMessage::ChangesetCommitAck { ok: true, .. }, _)) = res {
                remote_acks += 1;
            }
        }

        // Check expiry again before finalizing local commit.
        if self.now_ms() >= lease.expires_at_ms {
            self.release_pessimistic_lock(&lease).await;
            return Err(SyncError::LockExpired);
        }

        if remote_acks + 1 < needed {
            self.release_pessimistic_lock(&lease).await;
            return Err(SyncError::NoQuorum {
                needed,
                granted: remote_acks + 1,
                online_total: total_online,
            });
        }

        let commit_ms = self.now_ms();
        match self.inner.store.apply_pessimistic_changeset(&cs).await {
            Ok(_) => {
                self.inner
                    .lock_coord
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .mark_committed_at(cs.lock_id, cs.fencing_token, commit_ms);
                Ok(cs)
            }
            Err(e) => {
                if remote_acks >= needed {
                    self.inner
                        .lock_coord
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .mark_committed_at(cs.lock_id, cs.fencing_token, commit_ms);
                } else {
                    self.release_pessimistic_lock(&lease).await;
                }
                Err(SyncError::Store(e))
            }
        }
    }

    /// Convenience helper: acquire lock, build pessimistic txn, commit across online majority.
    pub async fn run_pessimistic_txn<F>(
        &self,
        prefix: KeyPrefixFilter,
        ttl: Duration,
        build: F,
    ) -> Result<Changeset<P>, SyncError>
    where
        F: FnOnce(&mut PessimisticTxn<P>) -> Result<(), StoreError>,
    {
        let lease = self.acquire_pessimistic_lock(prefix.clone(), ttl).await?;
        let mut txn = self.inner.store.begin_pessimistic(
            lease.proposal.lock_id,
            prefix,
            lease.proposal.fencing_token,
        )?;
        if let Err(e) = build(&mut txn) {
            self.release_pessimistic_lock(&lease).await;
            return Err(SyncError::Store(e));
        }
        self.commit_pessimistic(lease, txn).await
    }
}
