use std::collections::HashMap;
use std::io::Cursor;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use slfdb_core::{
    FrameHeader, FramePayload, HlcClock, Key, KeyPrefixFilter, LockProposal, OffsetTimeSource,
    PeerId, PeerIdDecodeError, SystemTimeSource, TimeSource, WIRE_PROTOCOL_VERSION, WireFrame,
};
use slfdb_store::{KvStore, RangeFingerprint, record_fingerprint};
use slfdb_sync::{
    LockCoordinator, PeerPresence, PeerStatus, ReassemblyBuffer, SyncConfig, SyncEngine,
    SyncError, SyncMessage, Transport, decode_from_compressed_with_limit, encode_to_frames,
};
use slfdb_watch::{WatchBus, WatchEvent, WatchFilter};
use tokio::sync::mpsc;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
struct TestPeer(u64, [u8; 8]);

impl TestPeer {
    fn new(id: u64) -> Self {
        Self(id, [invalid URL]_be_bytes())
    }
}

impl PeerId for TestPeer {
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

#[derive(Debug)]
struct FixedTime(u64);
impl TimeSource for FixedTime {
    fn now_duration(&self) -> Duration {
        Duration::from_millis(self.0)
    }
}

/// Minimal in-memory mesh transport with optional per-send delay to test concurrency & shutdown.
struct LocalMesh {
    inboxes: Mutex<HashMap<TestPeer, mpsc::UnboundedSender<(TestPeer, WireFrame)>>>,
    send_delay: Duration,
}

impl LocalMesh {
    fn new(send_delay: Duration) -> Arc<Self> {
        Arc::new(Self {
            inboxes: Mutex::new(HashMap::new()),
            send_delay,
        })
    }

    fn register(self: &Arc<Self>, peer: TestPeer) -> Arc<LocalNodeTransport> {
        let (tx, rx) = mpsc::unbounded_channel();
        self.inboxes.lock().unwrap().insert(peer, tx);
        Arc::new(LocalNodeTransport {
            peer,
            mesh: Arc::clone(self),
            rx: tokio::sync::Mutex::new(rx),
        })
    }

    fn inject(&self, from: TestPeer, to: TestPeer, frame: WireFrame) {
        if let Some(tx) = self.inboxes.lock().unwrap().get(&to) {
            let _ = tx.send((from, frame));
        }
    }
}

struct LocalNodeTransport {
    peer: TestPeer,
    mesh: Arc<LocalMesh>,
    rx: tokio::sync::Mutex<mpsc::UnboundedReceiver<(TestPeer, WireFrame)>>,
}

impl Transport<TestPeer> for LocalNodeTransport {
    fn local_peer(&self) -> &TestPeer {
        &self.peer
    }

    async fn send_frame(&self, to: &TestPeer, frame: WireFrame) -> Result<(), SyncError> {
        if !self.mesh.send_delay.is_zero() {
            tokio::time::sleep(self.mesh.send_delay).await;
        }
        let tx = self.mesh.inboxes.lock().unwrap().get(to).cloned();
        if let Some(tx) = tx {
            let _ = tx.send((self.peer, frame));
            Ok(())
        } else {
            Err(SyncError::Disconnected(format!("peer {to:?} not found")))
        }
    }

    async fn recv_frame(&self) -> Option<(TestPeer, WireFrame)> {
        self.rx.lock().await.recv().await
    }
}

impl PeerPresence<TestPeer> for LocalNodeTransport {
    fn online_peers(&self) -> Vec<TestPeer> {
        self.mesh
            .inboxes
            .lock()
            .unwrap()
            .keys()
            .copied()
            .filter(|p| *p != self.peer)
            .collect()
    }

    fn is_peer_online(&self, peer: &TestPeer) -> bool {
        self.mesh.inboxes.lock().unwrap().contains_key(peer)
    }
}

#[test]
fn zstd_decompression_bomb_rejected_by_decoder_and_reassembly() {
    // 4 MiB of zeros compresses to < 1 KiB with zstd
    let huge_zeros = vec![0u8; 4 * 1024 * 1024];
    let compressed = zstd::stream::encode_all(Cursor::new(&huge_zeros), 3).unwrap();
    assert!(compressed.len() < 4096, "bomb should be tiny when compressed");

    // 1. Direct decoder limit rejects bomb without OOM
    let err = decode_from_compressed_with_limit(&compressed, 64 * 1024).unwrap_err();
    assert!(
        matches!(err, SyncError::InvalidFrame(ref s) if s.contains("exceeds max limit")),
        "expected decompression limit error, got {err:?}"
    );

    // 2. ReassemblyBuffer with limit also rejects the bomb
    let mut buf = ReassemblyBuffer::<TestPeer>::with_limits(16, 64 * 1024);
    let checksum = *blake3::hash(&compressed).as_bytes();
    let peer = TestPeer::new(9);
    let hdr = WireFrame::Header(FrameHeader {
        msg_id: 1,
        version: WIRE_PROTOCOL_VERSION,
        msg_kind: 1,
        total_chunks: 1,
        payload_len: compressed.len() as u32,
        checksum,
    });
    assert!(buf.push_frame(peer, hdr, 1000).unwrap().is_none());
    let payload = WireFrame::Payload(FramePayload {
        msg_id: 1,
        chunk_index: 0,
        total_chunks: 1,
        [invalid URL] compressed,
    });
    let err2 = buf.push_frame(peer, payload, 1001).unwrap_err();
    assert!(matches!(err2, SyncError::InvalidFrame(_)));
}

#[test]
fn committed_locks_and_peer_statuses_bounded_eviction_and_ttl() {
    let local = TestPeer::new(1);
    let mut lc = LockCoordinator::with_limits(local, 0, 5, 1_000, 4, 1_000);

    for i in 1..=20u64 {
        lc.mark_committed_at(i, i, 10_000 + i);
    }
    assert_eq!(lc.committed_lock_count(), 5);

    for p in 10..20u64 {
        lc.set_peer_status_at(TestPeer::new(p), PeerStatus::CatchingUp, 10_000 + p);
    }
    assert_eq!(lc.peer_status_count(), 4);

    // After TTL passes, purge_expired clears both bounded tables
    lc.purge_expired(20_000);
    assert_eq!(lc.committed_lock_count(), 0);
    assert_eq!(lc.peer_status_count(), 0);

    // Also verify take_local_held_locks extracts only local proposals
    let p_local = LockProposal::new(
        99,
        KeyPrefixFilter::parse("sync:a_").unwrap(),
        local,
        100,
        5_000,
    );
    assert!(lc.evaluate_vote(&p_local, 20_000).granted);
    assert_eq!(lc.active_lock_count(), 1);
    let taken = lc.take_local_held_locks();
    assert_eq!(taken.len(), 1);
    assert_eq!(taken[0].lock_id, 99);
    assert_eq!(lc.active_lock_count(), 0);
}

#[tokio::test]
async fn docs_compaction_preserves_content_and_precomputed_fingerprint() {
    let clock = Arc::new(HlcClock::new(TestPeer::new(1), Arc::new(SystemTimeSource)));
    let store = KvStore::open_in_memory(clock).unwrap();
    let key = Key::parse("docs:compact_note").unwrap();

    // Build a document with many edits + deletions
    let doc = y_octo::Doc::with_client(1);
    {
        let mut txt = doc.get_or_create_text("body").unwrap();
        for i in 0..40 {
            txt.insert(0, &format!("chunk_{i}_data_")).unwrap();
        }
        txt.remove(0, 120).unwrap();
    }
    let expected_text = doc.get_or_create_text("body").unwrap().to_string();
    let update = doc.encode_update_v1().unwrap();

    let mut txn = store.begin_optimistic();
    txn.apply_doc_update(key.clone(), update).unwrap();
    txn.commit().await.unwrap();

    let fp_before = store.range_fingerprint(None, None).unwrap();
    let rep = store.compact_docs().await.unwrap();
    assert_eq!(rep.scanned, 1);
    assert!(rep.bytes_after <= rep.bytes_before);

    let fp_after = store.range_fingerprint(None, None).unwrap();
    assert_eq!(fp_before, fp_after, "compaction must preserve canonical doc fingerprint");

    // Verify precomputed fingerprint matches real-time record_fingerprint
    let rec = store.get(&key).unwrap().unwrap();
    let mut manual_fp = RangeFingerprint::default();
    manual_fp.xor_in(record_fingerprint(&rec));
    assert_eq!(fp_after, manual_fp);

    let restored = y_octo::Doc::try_from_binary_v1([invalid URL]_doc().unwrap()).unwrap();
    assert_eq!(restored.get_or_create_text("body").unwrap().to_string(), expected_text);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn inbound_semaphore_caps_concurrent_handle_request() {
    let mesh = LocalMesh::new(Duration::from_millis(30));
    let p1 = TestPeer::new(1);
    let p2 = TestPeer::new(2);
    let t1 = mesh.register(p1);
    let t2 = mesh.register(p2);

    let store1 = KvStore::open_in_memory(Arc::new(HlcClock::new(p1, Arc::new(SystemTimeSource)))).unwrap();
    let mut cfg = SyncConfig::default();
    cfg.max_inbound_concurrency = 2;
    let eng1 = SyncEngine::new(store1, WatchBus::new(64), Arc::clone(&t1), Arc::clone(&t1), cfg);
    let handle = eng1.start();

    // Inject 8 concurrent RangeCheckReq messages from p2 -> p1
    for req_id in 1..=8u64 {
        let msg = SyncMessage::RangeCheckReq {
            req_id,
            start: None,
            end: None,
            fingerprint: RangeFingerprint::default(),
            resume_cursor: 0,
        };
        for frame in encode_to_frames(req_id, &msg, 4096).unwrap() {
            mesh.inject(p2, p1, frame);
        }
    }

    // Collect all 8 RangeCheckResp replies on p2 (each is 2 frames: Header + Payload)
    let mut replies = 0usize;
    let mut reasm = ReassemblyBuffer::<TestPeer>::new(64);
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while replies < 8 && tokio::time::Instant::now() < deadline {
        if let Ok(Some((from, frame))) =
            tokio::time::timeout(Duration::from_millis(200), t2.recv_frame()).await
        {
            if let Ok(Some(SyncMessage::RangeCheckResp { .. })) = reasm.push_frame(from, frame, 1000) {
                replies += 1;
            }
        }
    }
    assert_eq!(replies, 8, "all 8 inbound requests should complete");
    let metrics = eng1.metrics();
    assert!(
        metrics.peak_inbound_concurrency >= 1 && metrics.peak_inbound_concurrency <= 2,
        "peak inbound concurrency must respect Semaphore limit of 2, got {}",
        metrics.peak_inbound_concurrency
    );

    let _ = eng1.shutdown_graceful(Duration::from_secs(1)).await;
    let _ = handle.await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn resume_states_bounded_and_expired_by_ttl() {
    let mesh = LocalMesh::new(Duration::ZERO);
    let base_ms = 1_700_000_000_000u64;
    let ts = Arc::new(OffsetTimeSource::new(Arc::new(FixedTime(base_ms)), 0));

    let p1 = TestPeer::new(1);
    let t1 = mesh.register(p1);
    let s1 = KvStore::open_in_memory(Arc::new(HlcClock::new(
        p1,
        Arc::clone(&ts) as Arc<dyn TimeSource>,
    )))
    .unwrap();
    let mut cfg = SyncConfig::default();
    cfg.max_resume_peers = 2;
    cfg.resume_state_ttl = Duration::from_secs(10);
    cfg.reconcile_split_threshold = 2;
    let eng1 = SyncEngine::new(s1, WatchBus::new(64), Arc::clone(&t1), Arc::clone(&t1), cfg);
    let h1 = eng1.start();

    let mut other_handles = Vec::new();
    let mut other_engines = Vec::new();
    for id in 2..=5u64 {
        let pid = TestPeer::new(id);
        let t = mesh.register(pid);
        let s = KvStore::open_in_memory(Arc::new(HlcClock::new(
            pid,
            Arc::clone(&ts) as Arc<dyn TimeSource>,
        )))
        .unwrap();
        let mut txn = s.begin_optimistic();
        for k in 0..4 {
            txn.put_crdt_lww(
                Key::parse(format!("crdt:p{id}_{k}")).unwrap(),
                vec![id as u8, k as u8],
            )
            .unwrap();
        }
        txn.commit().await.unwrap();
        let eng = SyncEngine::new(s, WatchBus::new(64), Arc::clone(&t), Arc::clone(&t), SyncConfig::default());
        other_handles.push(eng.start());
        other_engines.push((pid, eng));
    }

    for (pid, _) in &other_engines {
        eng1.reconcile_with_peer(pid).await.unwrap();
    }
    assert!(
        eng1.metrics().resume_peers <= 2,
        "resume_states must be bounded to max_resume_peers=2, got {}",
        eng1.metrics().resume_peers
    );

    // Advance time beyond resume_state_ttl and reclaim
    ts.set_offset_ms(30_000);
    let reclaimed = eng1.reclaim_now();
    assert!(reclaimed >= 1);
    assert_eq!(eng1.metrics().resume_peers, 0);

    eng1.shutdown_graceful(Duration::from_secs(1)).await;
    let _ = h1.await;
    for (_, e) in other_engines {
        e.shutdown();
    }
    for h in other_handles {
        let _ = h.await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn graceful_shutdown_releases_locks_flushes_store_and_reports_metrics() {
    let mesh = LocalMesh::new(Duration::ZERO);
    let p1 = TestPeer::new(1);
    let p2 = TestPeer::new(2);
    let t1 = mesh.register(p1);
    let t2 = mesh.register(p2);

    let s1 = KvStore::open_in_memory(Arc::new(HlcClock::new(p1, Arc::new(SystemTimeSource)))).unwrap();
    let s2 = KvStore::open_in_memory(Arc::new(HlcClock::new(p2, Arc::new(SystemTimeSource)))).unwrap();
    let w1 = WatchBus::new(4);
    let w2 = WatchBus::new(64);

    let eng1 = SyncEngine::new(s1.clone(), w1.clone(), Arc::clone(&t1), Arc::clone(&t1), SyncConfig::default());
    let eng2 = SyncEngine::new(s2.clone(), w2, Arc::clone(&t2), Arc::clone(&t2), SyncConfig::default());
    let h1 = eng1.start();
    let h2 = eng2.start();

    // Create a slow watch subscriber on w1 to exercise WatchMetrics.lagged_events
    let mut slow_watch = w1.subscribe(WatchFilter::All, Duration::ZERO);
    for i in 0..10u8 {
        let mut txn = s1.begin_optimistic();
        txn.put_crdt_lww(Key::parse(format!("crdt:m_{i}")).unwrap(), vec![i]).unwrap();
        txn.commit().await.unwrap();
    }
    let ev = slow_watch.recv().await;
    assert!(matches!(ev, WatchEvent::Lagged { skipped } if skipped >= 1));

    // Acquire a pessimistic lock on p1 across cluster {p1, p2}
    let _lease = eng1
        .acquire_pessimistic_lock(KeyPrefixFilter::parse("sync:ord_").unwrap(), Duration::from_secs(30))
        .await
        .unwrap();
    assert_eq!(eng1.active_lock_count(), 1);
    assert_eq!(eng2.active_lock_count(), 1);

    // Check runtime health metrics before shutdown
    let m = eng1.metrics();
    assert!(m.store.writer_alive);
    assert!(m.store.commands_committed >= 10);
    assert_eq!(m.store.listener_count, 1);
    assert_eq!(m.active_locks, 1);
    assert!(m.watch.lagged_events >= 1);
    assert!(m.watch.lagged_skipped_total >= 1);

    // Graceful shutdown must drain, release lock on both p1 and p2, flush store, and detach listener
    let report = eng1.shutdown_graceful(Duration::from_secs(2)).await;
    assert!(report.drained_in_flight);
    assert_eq!(report.locks_released, 1);
    assert!([invalid URL]_flushed);
    assert_eq!(eng1.active_lock_count(), 0);
    assert_eq!(eng1.metrics().store.listener_count, 0);

    // Give p2 a brief moment to process LockRelease
    for _ in 0..20 {
        if eng2.active_lock_count() == 0 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(eng2.active_lock_count(), 0, "peer p2 must release lock upon p1 graceful shutdown");

    eng2.shutdown();
    let _ = h1.await;
    let _ = h2.await;
}
