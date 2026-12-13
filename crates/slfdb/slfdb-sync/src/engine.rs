use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use slfdb_core::{
    Changeset, Key, KeyPrefix, KeyPrefixFilter, LockProposal, PeerId, RecordMeta, RecordValue,
    StoredRecord, diff_doc_update, encode_doc_state_vector,
};
use slfdb_store::{KvStore, PessimisticTxn, StoreError};
use slfdb_watch::{WatchBus, WatchChange};
use tokio::sync::{Notify, oneshot};
use tracing::{debug, warn};

use crate::error::SyncError;
use crate::lock::{LockCoordinator, LockLease};
use crate::net::{PeerPresence, PeerStatus, Transport};
use crate::reconcile::{PeerResumeState, ReconcileSummary, Reconciler};
use crate::wire::{
    RangeReplyKind, ReassemblyBuffer, SyncMessage, WireChangeset, WireLockProposal, WireRecord,
    encode_to_frames,
};

/// Configuration for `SyncEngine`.
#[derive(Debug, Clone)]
pub struct SyncConfig {
    /// Maximum payload chunk size per `FramePayload`.
    pub chunk_size: usize,
    /// Timeout before stale half-packets in `ReassemblyBuffer` are reclaimed.
    pub reassembly_timeout: Duration,
    /// Maximum concurrent in-flight half-packets retained in `ReassemblyBuffer`.
    pub reassembly_max_entries: usize,
    /// Per-attempt RPC timeout before retry.
    pub request_timeout: Duration,
    /// Maximum retry attempts for a single RPC under packet loss / N4 drop-after-header.
    pub max_retries: usize,
    /// Range split threshold for XOR BLAKE3 reconciliation.
    pub reconcile_split_threshold: usize,
    /// Maximum records per reconciliation / push batch.
    pub reconcile_batch_size: usize,
    /// Background interval for reclaiming expired half-packets and locks.
    pub reclaim_interval: Duration,
}

impl Default for SyncConfig {
    fn default() -> Self {
        Self {
            chunk_size: 4096,
            reassembly_timeout: Duration::from_secs(5),
            reassembly_max_entries: 256,
            request_timeout: Duration::from_secs(2),
            max_retries: 5,
            reconcile_split_threshold: 16,
            reconcile_batch_size: 32,
            reclaim_interval: Duration::from_secs(1),
        }
    }
}

struct EngineInner<P, T, PR>
where
    P: PeerId,
    T: Transport<P>,
    PR: PeerPresence<P>,
{
    store: KvStore<P>,
    watch: WatchBus<P>,
    transport: Arc<T>,
    presence: Arc<PR>,
    config: SyncConfig,
    reconciler: Reconciler<P>,
    reassembly: Mutex<ReassemblyBuffer<P>>,
    lock_coord: Mutex<LockCoordinator<P>>,
    resume_states: Mutex<HashMap<P, PeerResumeState>>,
    pending_rpcs: Mutex<HashMap<u64, oneshot::Sender<SyncMessage>>>,
    next_msg_id: AtomicU64,
    next_req_id: AtomicU64,
    next_lock_id: AtomicU64,
    shutdown: AtomicBool,
    shutdown_notify: Notify,
}

/// Full P2P synchronization engine parameterized over generic `P: PeerId`,
/// `T: Transport<P>`, and `PR: PeerPresence<P>`.
pub struct SyncEngine<P, T, PR>
where
    P: PeerId,
    T: Transport<P>,
    PR: PeerPresence<P>,
{
    inner: Arc<EngineInner<P, T, PR>>,
}

impl<P, T, PR> Clone for SyncEngine<P, T, PR>
where
    P: PeerId,
    T: Transport<P>,
    PR: PeerPresence<P>,
{
    fn clone(&self) -> Self {
        Self {
            inner: Arc::clone(&self.inner),
        }
    }
}

impl<P, T, PR> SyncEngine<P, T, PR>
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
        // Forward all committed KvStore changes to the local WatchBus.
        let watch_clone = watch.clone();
        store.add_change_listener(Arc::new(move |changes| {
            for ch in changes {
                watch_clone.publish(WatchChange {
                    key: ch.key.clone(),
                    record: ch.record.clone(),
                    is_remote: ch.is_remote,
                });
            }
        }));

        let init_token = store.max_fencing_token().unwrap_or(0);
        let local_peer = transport.local_peer().clone();
        let reconciler = Reconciler::new(
            config.reconcile_split_threshold,
            config.reconcile_batch_size,
        );
        let reassembly = ReassemblyBuffer::new(config.reassembly_max_entries);
        let lock_coord = LockCoordinator::new(local_peer, init_token);

        Self {
            inner: Arc::new(EngineInner {
                store,
                watch,
                transport,
                presence,
                config,
                reconciler,
                reassembly: Mutex::new(reassembly),
                lock_coord: Mutex::new(lock_coord),
                resume_states: Mutex::new(HashMap::new()),
                pending_rpcs: Mutex::new(HashMap::new()),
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
            .expect("lock_coord poisoned")
            .local_status()
    }

    pub fn peer_status(&self, peer: &P) -> PeerStatus {
        self.inner
            .lock_coord
            .lock()
            .expect("lock_coord poisoned")
            .peer_status(peer)
    }

    pub fn set_peer_status_local(&self, peer: P, status: PeerStatus) {
        self.inner
            .lock_coord
            .lock()
            .expect("lock_coord poisoned")
            .set_peer_status(peer, status);
    }

    /// Update local participation status and broadcast `StatusAnnounce` to online peers.
    pub async fn set_status(&self, status: PeerStatus) {
        let max_token = {
            let mut lc = self.inner.lock_coord.lock().expect("lock_coord poisoned");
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
            .expect("reassembly poisoned")
            .in_flight_count()
    }

    pub fn pending_request_count(&self) -> usize {
        self.inner
            .pending_rpcs
            .lock()
            .expect("pending_rpcs poisoned")
            .len()
    }

    pub fn active_lock_count(&self) -> usize {
        self.inner
            .lock_coord
            .lock()
            .expect("lock_coord poisoned")
            .active_lock_count()
    }

    /// Reclaim expired half-packets and expired pessimistic locks right now.
    pub fn reclaim_now(&self) -> usize {
        let now_ms = self.now_ms();
        let timeout_ms = self.inner.config.reassembly_timeout.as_millis() as u64;
        let dropped_frames = self
            .inner
            .reassembly
            .lock()
            .expect("reassembly poisoned")
            .reclaim_expired(now_ms, timeout_ms);
        let dropped_locks = self
            .inner
            .lock_coord
            .lock()
            .expect("lock_coord poisoned")
            .purge_expired(now_ms);
        dropped_frames + dropped_locks
    }

    /// Notify engine that a peer disconnected so its in-flight half-packets are dropped immediately.
    pub fn on_peer_disconnected(&self, peer: &P) -> usize {
        self.inner
            .reassembly
            .lock()
            .expect("reassembly poisoned")
            .drop_peer(peer)
    }

    /// Clear cached resume state for a peer.
    pub fn reset_resume_state(&self, peer: &P) {
        self.inner
            .resume_states
            .lock()
            .expect("resume_states poisoned")
            .remove(peer);
    }

    pub fn shutdown(&self) {
        self.inner.shutdown.store(true, Ordering::SeqCst);
        self.inner.shutdown_notify.notify_waiters();
    }

    /// Start background frame receive, message dispatch, and periodic reclaim loop.
    pub fn start(&self) -> tokio::task::JoinHandle<()> {
        let engine = self.clone();
        tokio::spawn(async move {
            let mut reclaim_tick = tokio::time::interval(engine.inner.config.reclaim_interval);
            reclaim_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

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
                            let mut buf = engine.inner.reassembly.lock().expect("reassembly poisoned");
                            buf.push_frame(from.clone(), frame, now_ms)
                        };
                        match decoded {
                            Ok(Some(msg)) => {
                                engine.dispatch_message(from, msg);
                            }
                            Ok(None) => {}
                            Err(e) => {
                                debug!(peer = ?from, error = %e, "dropped invalid incoming frame");
                            }
                        }
                    }
                }
            }
        })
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
                    .expect("pending_rpcs poisoned")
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
                    .expect("pending_rpcs poisoned")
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
                let mut lc = self.inner.lock_coord.lock().expect("lock_coord poisoned");
                lc.set_peer_status(from, *status);
                lc.observe_token(*max_fencing_token);
                return;
            }
            _ => {}
        }

        // Spawn handler for inbound requests so receive loop never blocks.
        let engine = self.clone();
        tokio::spawn(async move {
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
                                    .expect("lock_coord poisoned")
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
                let Some(doc_bytes) = rec.value.as_doc() else {
                    return;
                };
                let delta = if state_vector.is_empty() {
                    doc_bytes.to_vec()
                } else {
                    match diff_doc_update(doc_bytes, &state_vector) {
                        Ok(d) => d,
                        Err(_) => doc_bytes.to_vec(),
                    }
                };
                let resp = SyncMessage::DocDeltaResp {
                    req_id,
                    key,
                    delta,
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
                    let mut lc = self.inner.lock_coord.lock().expect("lock_coord poisoned");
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
                        .expect("lock_coord poisoned")
                        .release_lock(lock_id, &proposer);
                }
            }
            SyncMessage::ChangesetCommitReq { req_id, changeset } => {
                let (ok, storage_full, error, lock_id) = match changeset.to_changeset::<P>() {
                    Ok(cs) => {
                        let lid = cs.lock_id;
                        let now_ms = self.now_ms();
                        let validation = {
                            let mut lc = self.inner.lock_coord.lock().expect("lock_coord poisoned");
                            lc.validate_changeset_commit(&cs, now_ms)
                        };
                        match validation {
                            Ok(()) => match self.inner.store.apply_pessimistic_changeset(&cs).await {
                                Ok(_) => {
                                    self.inner
                                        .lock_coord
                                        .lock()
                                        .expect("lock_coord poisoned")
                                        .mark_committed(cs.lock_id, cs.fencing_token);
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
                .expect("pending_rpcs poisoned")
                .insert(req_id, tx);

            match self.send_message(to, &msg).await {
                Ok(b) => total_bytes += b,
                Err(e) => {
                    self.inner
                        .pending_rpcs
                        .lock()
                        .expect("pending_rpcs poisoned")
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
                        .expect("pending_rpcs poisoned")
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
                let states = self.inner.resume_states.lock().expect("resume_states poisoned");
                states
                    .get(peer)
                    .and_then(|s| s.converged.get(&range_key))
                    .is_some_and(|fp| *fp == local_fp && (start.is_some() || end.is_some()))
            };
            if already_converged {
                continue;
            }

            let mut resume_cursor = {
                let states = self.inner.resume_states.lock().expect("resume_states poisoned");
                states
                    .get(peer)
                    .and_then(|s| s.pull_cursors.get(&range_key))
                    .copied()
                    .unwrap_or(0)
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
                        let mut states = self
                            .inner
                            .resume_states
                            .lock()
                            .expect("resume_states poisoned");
                        let ps = states.entry(peer.clone()).or_default();
                        ps.pull_cursors.remove(&range_key);
                        if start.is_some() || end.is_some() {
                            ps.converged.insert(range_key.clone(), local_fp);
                        }
                        break;
                    }
                    RangeReplyKind::Split(sub_fps) => {
                        for sub in sub_fps {
                            let my_sub_fp = self
                                .inner
                                .store
                                .range_fingerprint(sub.start.as_deref(), sub.end.as_deref())?;
                            if my_sub_fp != sub.fingerprint {
                                queue.push_back((sub.start, sub.end));
                            } else {
                                let mut states = self
                                    .inner
                                    .resume_states
                                    .lock()
                                    .expect("resume_states poisoned");
                                states
                                    .entry(peer.clone())
                                    .or_default()
                                    .converged
                                    .insert((sub.start, sub.end), my_sub_fp);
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
                                    .expect("lock_coord poisoned")
                                    .record_committed_token(tok);
                            }
                        }

                        if cursor + 1 < total_batches {
                            resume_cursor = cursor + 1;
                            let mut states = self
                                .inner
                                .resume_states
                                .lock()
                                .expect("resume_states poisoned");
                            states
                                .entry(peer.clone())
                                .or_default()
                                .pull_cursors
                                .insert(range_key.clone(), resume_cursor);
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
                        let mut states = self
                            .inner
                            .resume_states
                            .lock()
                            .expect("resume_states poisoned");
                        let ps = states.entry(peer.clone()).or_default();
                        ps.pull_cursors.remove(&range_key);
                        if start.is_some() || end.is_some() {
                            ps.converged.insert(range_key.clone(), final_fp);
                        }
                        break;
                    }
                }
            }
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
        if !delta.is_empty() {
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
            let mut lc = self.inner.lock_coord.lock().expect("lock_coord poisoned");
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
                    .expect("lock_coord poisoned")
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
            let mut lc = self.inner.lock_coord.lock().expect("lock_coord poisoned");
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
            .expect("lock_coord poisoned")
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
            let mut lc = self.inner.lock_coord.lock().expect("lock_coord poisoned");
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
                .expect("lock_coord poisoned")
                .mark_committed(cs.lock_id, cs.fencing_token);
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

        match self.inner.store.apply_pessimistic_changeset(&cs).await {
            Ok(_) => {
                self.inner
                    .lock_coord
                    .lock()
                    .expect("lock_coord poisoned")
                    .mark_committed(cs.lock_id, cs.fencing_token);
                Ok(cs)
            }
            Err(e) => {
                if remote_acks >= needed {
                    self.inner
                        .lock_coord
                        .lock()
                        .expect("lock_coord poisoned")
                        .mark_committed(cs.lock_id, cs.fencing_token);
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
