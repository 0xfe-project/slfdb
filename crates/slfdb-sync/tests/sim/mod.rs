//! Deterministic simulation framework for slfdb harsh-environment testing.
//!
//! Provides:
//! - SimClock: virtual clock backed by tokio::time::Instant (for start_paused = true).
//! - Seed & SimRng: BLAKE3-derived deterministic PRNG substreams via SLFDB_TEST_SEED.
//! - Three generic PeerId implementations: TestPeerU64, TestPeerBytes, TestPeerVar.
//! - 4x4x3 fault profiles: NetProfile (N1..N4), LinkProfile (B1..B4), DiskProfile (D1..D3).
//! - SimNetwork<P>: in-memory Transport<P> + PeerPresence<P> with link flapping,
//!   token-bucket bandwidth limiting, N3/N4 frame dropping (preserving FrameHeader under N4),
//!   latency + reorder queue, and wire-level locl:/memo: leak inspection.
//! - SimCluster<P>: multi-node harness with restart, quota expansion, convergence, and
//!   7 global invariant checkers with structured failure diagnostics.

#![allow(dead_code)]

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use slfdb_core::{
    Changeset, HlcClock, Key, KeyPrefix, OffsetTimeSource, PeerId, PeerIdDecodeError,
    RecordValue, StoredRecord, TimeSource, ValueOrTombstone, WireFrame, doc_canonical_fingerprint,
};
use slfdb_store::{KvStore, QuotaStorageBackend};
use slfdb_sync::{
    PeerPresence, PeerStatus, ReassemblyBuffer, SyncConfig, SyncEngine, SyncError,
    SyncMessage, TopicBroadcast, Transport,
};
use slfdb_watch::WatchBus;
use tokio::sync::mpsc;

// ============================================================================
// 1. Deterministic Seed & BLAKE3-derived Substream PRNG
// ============================================================================

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Seed(pub u64);

impl Seed {
    /// Read SLFDB_TEST_SEED from the environment (hex with optional 0x prefix, or decimal).
    /// Falls back to default_seed when unset so CI runs are deterministic by default while
    /// SLFDB_TEST_SEED=<hex> overrides and replays any run 100% identically.
    pub fn from_env_or(default_seed: u64) -> Self {
        if let Ok(raw) = std::env::var("SLFDB_TEST_SEED") {
            let trimmed = raw.trim();
            if let Some(hex) = trimmed.strip_prefix("0x").or_else(|| trimmed.strip_prefix("0X")) {
                if let Ok(v) = u64::from_str_radix(hex, 16) {
                    return Self(v);
                }
            }
            if let Ok(v) = trimmed.parse::<u64>() {
                return Self(v);
            }
            if let Ok(v) = u64::from_str_radix(trimmed, 16) {
                return Self(v);
            }
            let h = blake3::hash(trimmed.as_bytes());
            let arr: [u8; 8] = h.as_bytes()[..8].try_into().unwrap();
            return Self(u64::from_be_bytes(arr));
        }
        Self(default_seed)
    }

    pub fn to_hex(self) -> String {
        format!("0x{:016x}", self.0)
    }

    /// Derive an independent deterministic PRNG substream via BLAKE3(seed || label).
    pub fn stream(self, label: &str) -> SimRng {
        let mut hasher = blake3::Hasher::new();
        hasher.update(&self.0.to_be_bytes());
        hasher.update(b"::");
        hasher.update(label.as_bytes());
        let hash = hasher.finalize();
        let bytes = hash.as_bytes();
        let s0 = u64::from_le_bytes(bytes[0..8].try_into().unwrap());
        let s1 = u64::from_le_bytes(bytes[8..16].try_into().unwrap());
        let s2 = u64::from_le_bytes(bytes[16..24].try_into().unwrap());
        let s3 = u64::from_le_bytes(bytes[24..32].try_into().unwrap());
        SimRng::from_state([s0, s1, s2, s3])
    }
}

/// Deterministic xoshiro256++ PRNG seeded by BLAKE3.
#[derive(Debug, Clone)]
pub struct SimRng {
    s: [u64; 4],
}

impl SimRng {
    fn from_state(mut s: [u64; 4]) -> Self {
        if s == [0, 0, 0, 0] {
            s[0] = 0x9e37_79b9_7f4a_7c15;
        }
        Self { s }
    }

    pub fn next_u64(&mut self) -> u64 {
        let result = self.s[0]
            .wrapping_add(self.s[3])
            .rotate_left(23)
            .wrapping_add(self.s[0]);
        let t = self.s[1] << 17;
        self.s[2] ^= self.s[0];
        self.s[3] ^= self.s[1];
        self.s[1] ^= self.s[2];
        self.s[0] ^= self.s[3];
        self.s[2] ^= t;
        self.s[3] = self.s[3].rotate_left(45);
        result
    }

    /// Inclusive uniform range [min, max].
    pub fn gen_range_u64(&mut self, min: u64, max: u64) -> u64 {
        if min >= max {
            return min;
        }
        let span = max - min + 1;
        min + (self.next_u64() % span)
    }

    pub fn gen_range_usize(&mut self, min: usize, max: usize) -> usize {
        self.gen_range_u64(min as u64, max as u64) as usize
    }

    /// Uniform float in [0.0, 1.0).
    pub fn gen_f64(&mut self) -> f64 {
        const SCALE: f64 = 1.0 / ((1u64 << 53) as f64);
        ((self.next_u64() >> 11) as f64) * SCALE
    }

    pub fn gen_bool(&mut self, probability: f64) -> bool {
        if probability <= 0.0 {
            return false;
        }
        if probability >= 1.0 {
            return true;
        }
        self.gen_f64() < probability
    }
}

// ============================================================================
// 2. Virtual Clock (SimClock)
// ============================================================================

/// Fixed deterministic virtual epoch (2024-01-01T00:00:00Z in ms).
pub const SIM_EPOCH_MS: u64 = 1_704_067_200_000;

/// Virtual clock anchored to tokio::time::Instant::now() (works with tokio::time::pause()).
#[derive(Debug)]
pub struct SimClock {
    rt_handle: tokio::runtime::Handle,
    origin: tokio::time::Instant,
    base_ms: u64,
}

impl SimClock {
    pub fn new() -> Arc<Self> {
        let rt_handle = tokio::runtime::Handle::current();
        Arc::new(Self {
            rt_handle,
            origin: tokio::time::Instant::now(),
            base_ms: SIM_EPOCH_MS,
        })
    }

    pub fn elapsed_ms(&self) -> u64 {
        let _guard = self.rt_handle.enter();
        tokio::time::Instant::now()
            .saturating_duration_since(self.origin)
            .as_millis() as u64
    }
}

impl TimeSource for SimClock {
    fn now_duration(&self) -> Duration {
        Duration::from_millis(self.base_ms.saturating_add(self.elapsed_ms()))
    }
}

// ============================================================================
// 3. Three Generic PeerId Implementations
// ============================================================================

/// Helper trait for generic test parameterization over all 3 required PeerId types.
pub trait SimPeer: PeerId {
    fn from_index(index: usize) -> Self;
    fn type_name() -> &'static str;
}

/// 1) Short fixed-length u64 peer ID (8-byte big-endian canonical encoding).
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct TestPeerU64(pub u64, [u8; 8]);

impl TestPeerU64 {
    pub fn new(id: u64) -> Self {
        Self(id, id.to_be_bytes())
    }
}

impl PeerId for TestPeerU64 {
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

impl SimPeer for TestPeerU64 {
    fn from_index(index: usize) -> Self {
        Self::new((index as u64) + 1)
    }

    fn type_name() -> &'static str {
        "TestPeerU64"
    }
}

/// 2) 32-byte fixed-length peer ID (simulating public key hash).
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct TestPeerBytes(pub [u8; 32]);

impl TestPeerBytes {
    pub fn new(bytes: [u8; 32]) -> Self {
        Self(bytes)
    }
}

impl PeerId for TestPeerBytes {
    fn as_canonical_bytes(&self) -> &[u8] {
        &self.0
    }

    fn from_canonical_bytes(bytes: &[u8]) -> Result<Self, PeerIdDecodeError> {
        let arr: [u8; 32] = bytes.try_into().map_err(|_| PeerIdDecodeError::InvalidLength {
            expected: 32,
            actual: bytes.len(),
        })?;
        Ok(Self(arr))
    }
}

impl SimPeer for TestPeerBytes {
    fn from_index(index: usize) -> Self {
        let h = blake3::hash(format!("peer-bytes-{index}").as_bytes());
        Self(*h.as_bytes())
    }

    fn type_name() -> &'static str {
        "TestPeerBytes"
    }
}

/// 3) Variable-length UTF-8 peer ID (verifies variable-length encoding & boundary handling).
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct TestPeerVar(pub String);

impl TestPeerVar {
    pub fn new(id: impl Into<String>) -> Self {
        Self(id.into())
    }
}

impl PeerId for TestPeerVar {
    fn as_canonical_bytes(&self) -> &[u8] {
        self.0.as_bytes()
    }

    fn from_canonical_bytes(bytes: &[u8]) -> Result<Self, PeerIdDecodeError> {
        if bytes.is_empty() {
            return Err(PeerIdDecodeError::InvalidEncoding("empty variable peer id".into()));
        }
        let s = String::from_utf8(bytes.to_vec())
            .map_err(|e| PeerIdDecodeError::InvalidEncoding(e.to_string()))?;
        Ok(Self(s))
    }
}

impl SimPeer for TestPeerVar {
    fn from_index(index: usize) -> Self {
        let suffix = "x".repeat((index % 5) + 1);
        Self::new(format!("node-{index}-{suffix}"))
    }

    fn type_name() -> &'static str {
        "TestPeerVar"
    }
}

// ============================================================================
// 4. 4x4x3 Harsh-Environment Fault Profiles
// ============================================================================

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum NetProfile {
    /// 10-100ms, 0% drop, 0% reorder
    N1,
    /// 100-300ms, 0% drop, 0% reorder
    N2,
    /// 300-500ms, 5-15% whole-frame drop (default 10%), 5-10% reorder (default 8%)
    N3,
    /// 300-1500ms, Header preserved & 15-30% payload drop (default 22%), 30-50% reorder (default 40%)
    N4,
}

impl NetProfile {
    pub const ALL: [NetProfile; 4] = [NetProfile::N1, NetProfile::N2, NetProfile::N3, NetProfile::N4];

    pub fn severity(self) -> u8 {
        match self {
            NetProfile::N1 => 1,
            NetProfile::N2 => 2,
            NetProfile::N3 => 3,
            NetProfile::N4 => 4,
        }
    }

    pub fn worst(self, other: Self) -> Self {
        if self.severity() >= other.severity() { self } else { other }
    }

    pub fn latency_range_ms(self) -> (u64, u64) {
        match self {
            NetProfile::N1 => (10, 100),
            NetProfile::N2 => (100, 300),
            NetProfile::N3 => (300, 500),
            NetProfile::N4 => (300, 1500),
        }
    }

    pub fn drop_rate(self) -> f64 {
        match self {
            NetProfile::N1 | NetProfile::N2 => 0.0,
            NetProfile::N3 => 0.10,
            NetProfile::N4 => 0.22,
        }
    }

    pub fn reorder_rate(self) -> f64 {
        match self {
            NetProfile::N1 | NetProfile::N2 => 0.0,
            NetProfile::N3 => 0.08,
            NetProfile::N4 => 0.40,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum LinkProfile {
    /// 100 Mbps, no disconnects
    B1,
    /// 10 Mbps, no disconnects
    B2,
    /// 1 Mbps, disconnect within Uniform(0, 180s], recover within Uniform(0, 200ms]
    B3,
    /// 1 Mbps, disconnect within Uniform(0, 60s], recover within Uniform(60s, 180s]
    B4,
}

impl LinkProfile {
    pub const ALL: [LinkProfile; 4] = [LinkProfile::B1, LinkProfile::B2, LinkProfile::B3, LinkProfile::B4];

    pub fn severity(self) -> u8 {
        match self {
            LinkProfile::B1 => 1,
            LinkProfile::B2 => 2,
            LinkProfile::B3 => 3,
            LinkProfile::B4 => 4,
        }
    }

    pub fn worst(self, other: Self) -> Self {
        if self.severity() >= other.severity() { self } else { other }
    }

    pub fn bandwidth_bps(self) -> u64 {
        match self {
            LinkProfile::B1 => 100_000_000,
            LinkProfile::B2 => 10_000_000,
            LinkProfile::B3 | LinkProfile::B4 => 1_000_000,
        }
    }

    /// Sample time-until-next-disconnect in ms (None for B1/B2).
    pub fn sample_uptime_ms(self, rng: &mut SimRng) -> Option<u64> {
        match self {
            LinkProfile::B1 | LinkProfile::B2 => None,
            LinkProfile::B3 => Some(rng.gen_range_u64(1_000, 180_000)),
            LinkProfile::B4 => Some(rng.gen_range_u64(1_000, 60_000)),
        }
    }

    /// Sample disconnect outage duration in ms (None for B1/B2).
    pub fn sample_downtime_ms(self, rng: &mut SimRng) -> Option<u64> {
        match self {
            LinkProfile::B1 | LinkProfile::B2 => None,
            LinkProfile::B3 => Some(rng.gen_range_u64(1, 200)),
            LinkProfile::B4 => Some(rng.gen_range_u64(60_000, 180_000)),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum DiskProfile {
    /// Unlimited quota
    D1,
    /// 10 MB write quota
    D2,
    /// 10 KB write quota
    D3,
}

impl DiskProfile {
    pub const ALL: [DiskProfile; 3] = [DiskProfile::D1, DiskProfile::D2, DiskProfile::D3];

    pub fn quota_bytes(self) -> Option<u64> {
        match self {
            DiskProfile::D1 => None,
            DiskProfile::D2 => Some(10 * 1024 * 1024),
            DiskProfile::D3 => Some(10 * 1024),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct EnvProfile {
    pub net: NetProfile,
    pub link: LinkProfile,
    pub disk: DiskProfile,
}

impl EnvProfile {
    pub const fn new(net: NetProfile, link: LinkProfile, disk: DiskProfile) -> Self {
        Self { net, link, disk }
    }

    pub fn all_48() -> Vec<EnvProfile> {
        let mut out = Vec::with_capacity(48);
        for net in NetProfile::ALL {
            for link in LinkProfile::ALL {
                for disk in DiskProfile::ALL {
                    out.push(EnvProfile::new(net, link, disk));
                }
            }
        }
        out
    }
}

impl fmt::Display for EnvProfile {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{:?}/{:?}/{:?}", self.net, self.link, self.disk)
    }
}

// ============================================================================
// 5. In-Memory Network Simulator: SimNetwork<P>
// ============================================================================

#[derive(Debug, Clone, Default)]
pub struct NetworkStats {
    pub frames_sent: u64,
    pub headers_sent: u64,
    pub payloads_sent: u64,
    pub frames_dropped_n3: u64,
    pub payloads_dropped_n4: u64,
    pub frames_dropped_offline: u64,
    pub frames_reordered: u64,
    pub payload_bytes_sent: u64,
    pub broadcast_frames_sent: u64,
    pub broadcast_frames_delivered: u64,
    pub broadcast_frames_dropped: u64,
    pub broadcast_frames_reordered: u64,
    pub leaked_non_synced_keys: Vec<String>,
    pub leaked_sync_on_broadcast: Vec<String>,
}

struct NodeNetState<P: PeerId> {
    net: NetProfile,
    link: LinkProfile,
    manual_offline: bool,
    flap_offline: bool,
    next_flap_ms: Option<u64>,
    tx: mpsc::UnboundedSender<(P, WireFrame)>,
    bcast_tx: mpsc::UnboundedSender<(P, WireFrame)>,
}

struct SimNetworkInner<P: PeerId> {
    clock: Arc<SimClock>,
    faults_enabled: AtomicBool,
    nodes: Mutex<BTreeMap<P, NodeNetState<P>>>,
    partitions: Mutex<BTreeSet<(P, P)>>,
    broadcast_relay_pairs: Mutex<BTreeSet<(P, P)>>,
    broadcast_drop_rate_override: Mutex<Option<f64>>,
    link_ready_ms: Mutex<BTreeMap<(P, P), u64>>,
    last_deliver_ms: Mutex<BTreeMap<(P, P), u64>>,
    bcast_last_deliver_ms: Mutex<BTreeMap<(P, P), u64>>,
    rng_delay: Mutex<SimRng>,
    rng_drop: Mutex<SimRng>,
    rng_flap: Mutex<SimRng>,
    rng_bcast_delay: Mutex<SimRng>,
    rng_bcast_drop: Mutex<SimRng>,
    forced_payload_drops: AtomicUsize,
    wire_inspector: Mutex<ReassemblyBuffer<P>>,
    bcast_inspector: Mutex<ReassemblyBuffer<P>>,
    stats: Mutex<NetworkStats>,
}

pub struct SimNetwork<P: PeerId> {
    inner: Arc<SimNetworkInner<P>>,
}

impl<P: PeerId> Clone for SimNetwork<P> {
    fn clone(&self) -> Self {
        Self {
            inner: Arc::clone(&self.inner),
        }
    }
}

impl<P: PeerId> SimNetwork<P> {
    pub fn new(seed: Seed, clock: Arc<SimClock>) -> Self {
        Self {
            inner: Arc::new(SimNetworkInner {
                clock,
                faults_enabled: AtomicBool::new(true),
                nodes: Mutex::new(BTreeMap::new()),
                partitions: Mutex::new(BTreeSet::new()),
                broadcast_relay_pairs: Mutex::new(BTreeSet::new()),
                broadcast_drop_rate_override: Mutex::new(None),
                link_ready_ms: Mutex::new(BTreeMap::new()),
                last_deliver_ms: Mutex::new(BTreeMap::new()),
                bcast_last_deliver_ms: Mutex::new(BTreeMap::new()),
                rng_delay: Mutex::new(seed.stream("net_delay")),
                rng_drop: Mutex::new(seed.stream("net_drop")),
                rng_flap: Mutex::new(seed.stream("net_flap")),
                rng_bcast_delay: Mutex::new(seed.stream("bcast_delay")),
                rng_bcast_drop: Mutex::new(seed.stream("bcast_drop")),
                forced_payload_drops: AtomicUsize::new(0),
                wire_inspector: Mutex::new(ReassemblyBuffer::new(4096)),
                bcast_inspector: Mutex::new(ReassemblyBuffer::new(4096)),
                stats: Mutex::new(NetworkStats::default()),
            }),
        }
    }

    pub fn register_node(
        &self,
        peer: P,
        net: NetProfile,
        link: LinkProfile,
    ) -> Arc<SimTransportHandle<P>> {
        let (tx, rx) = mpsc::unbounded_channel();
        let (bcast_tx, bcast_rx) = mpsc::unbounded_channel();
        let now_ms = self.inner.clock.now_unix_ms();
        let next_flap_ms = {
            let mut rng = self.inner.rng_flap.lock().unwrap();
            link.sample_uptime_ms(&mut rng).map(|d| now_ms.saturating_add(d))
        };
        self.inner.nodes.lock().unwrap().insert(
            peer.clone(),
            NodeNetState {
                net,
                link,
                manual_offline: false,
                flap_offline: false,
                next_flap_ms,
                tx,
                bcast_tx,
            },
        );
        Arc::new(SimTransportHandle {
            peer,
            net: self.clone(),
            rx: tokio::sync::Mutex::new(rx),
            bcast_rx: tokio::sync::Mutex::new(bcast_rx),
        })
    }

    /// Rebind a restarted node to a fresh receiver channel while keeping its profiles.
    pub fn rebind_node(&self, peer: &P) -> Arc<SimTransportHandle<P>> {
        let (tx, rx) = mpsc::unbounded_channel();
        let (bcast_tx, bcast_rx) = mpsc::unbounded_channel();
        if let Some(st) = self.inner.nodes.lock().unwrap().get_mut(peer) {
            st.tx = tx;
            st.bcast_tx = bcast_tx;
        }
        Arc::new(SimTransportHandle {
            peer: peer.clone(),
            net: self.clone(),
            rx: tokio::sync::Mutex::new(rx),
            bcast_rx: tokio::sync::Mutex::new(bcast_rx),
        })
    }

    pub fn set_node_offline(&self, peer: &P, offline: bool) {
        if let Some(st) = self.inner.nodes.lock().unwrap().get_mut(peer) {
            st.manual_offline = offline;
        }
    }

    pub fn is_node_effectively_online(&self, peer: &P) -> bool {
        self.poll_flapping();
        self.inner
            .nodes
            .lock()
            .unwrap()
            .get(peer)
            .is_some_and(|st| !st.manual_offline && !st.flap_offline)
    }

    pub fn partition_pair(&self, a: &P, b: &P) {
        let mut p = self.inner.partitions.lock().unwrap();
        p.insert((a.clone(), b.clone()));
        p.insert((b.clone(), a.clone()));
    }

    /// Partition two peer groups symmetrically (cuts P2P and direct broadcast links between them).
    pub fn partition(&self, group_a: &[P], group_b: &[P]) {
        let mut p = self.inner.partitions.lock().unwrap();
        for a in group_a {
            for b in group_b {
                if a != b {
                    p.insert((a.clone(), b.clone()));
                    p.insert((b.clone(), a.clone()));
                }
            }
        }
    }

    pub fn heal_partitions(&self) {
        self.inner.partitions.lock().unwrap().clear();
    }

    /// Heal all network partitions and clear asymmetric broadcast relay overrides.
    pub fn heal(&self) {
        self.inner.partitions.lock().unwrap().clear();
        self.inner.broadcast_relay_pairs.lock().unwrap().clear();
    }

    /// Allow TopicBroadcast frames to traverse between `a` and `b` via relay even when their
    /// direct P2P Transport link is partitioned (models asymmetric gossip-via-relay topologies).
    pub fn allow_broadcast_relay_pair(&self, a: &P, b: &P) {
        let mut relays = self.inner.broadcast_relay_pairs.lock().unwrap();
        relays.insert((a.clone(), b.clone()));
        relays.insert((b.clone(), a.clone()));
    }

    /// Override the TopicBroadcast frame drop rate (e.g. Some(1.0) for 100% broadcast loss).
    pub fn set_broadcast_drop_rate(&self, rate: Option<f64>) {
        *self.inner.broadcast_drop_rate_override.lock().unwrap() = rate;
    }

    pub fn set_faults_enabled(&self, enabled: bool) {
        self.inner.faults_enabled.store(enabled, Ordering::SeqCst);
        if !enabled {
            let mut nodes = self.inner.nodes.lock().unwrap();
            for st in nodes.values_mut() {
                st.flap_offline = false;
            }
        }
    }

    /// Force-drop the next count non-header payload frames (useful for deterministic N4 verification).
    pub fn force_drop_next_payloads(&self, count: usize) {
        self.inner.forced_payload_drops.store(count, Ordering::SeqCst);
    }

    pub fn stats(&self) -> NetworkStats {
        self.inner.stats.lock().unwrap().clone()
    }

    pub fn reset_stats(&self) {
        *self.inner.stats.lock().unwrap() = NetworkStats::default();
    }

    /// Advance B3/B4 link flapping state machines against SimClock.
    pub fn poll_flapping(&self) {
        if !self.inner.faults_enabled.load(Ordering::SeqCst) {
            return;
        }
        let now_ms = self.inner.clock.now_unix_ms();
        let mut nodes = self.inner.nodes.lock().unwrap();
        let mut rng = self.inner.rng_flap.lock().unwrap();
        for st in nodes.values_mut() {
            while let Some(target_ms) = st.next_flap_ms {
                if now_ms < target_ms {
                    break;
                }
                if st.flap_offline {
                    st.flap_offline = false;
                    st.next_flap_ms = st
                        .link
                        .sample_uptime_ms(&mut rng)
                        .map(|d| target_ms.saturating_add(d));
                } else {
                    st.flap_offline = true;
                    st.next_flap_ms = st
                        .link
                        .sample_downtime_ms(&mut rng)
                        .map(|d| target_ms.saturating_add(d));
                }
            }
        }
    }

    fn is_link_up(&self, src: &P, dst: &P) -> bool {
        self.poll_flapping();
        if self
            .inner
            .partitions
            .lock()
            .unwrap()
            .contains(&(src.clone(), dst.clone()))
        {
            return false;
        }
        let nodes = self.inner.nodes.lock().unwrap();
        let src_ok = nodes
            .get(src)
            .is_some_and(|s| !s.manual_offline && !s.flap_offline);
        let dst_ok = nodes
            .get(dst)
            .is_some_and(|s| !s.manual_offline && !s.flap_offline);
        src_ok && dst_ok
    }

    fn inspect_wire_frame(&self, src: &P, frame: &WireFrame) {
        let now_ms = self.inner.clock.now_unix_ms();
        let mut insp = self.inner.wire_inspector.lock().unwrap();
        if let Ok(Some(msg)) = insp.push_frame(src.clone(), frame.clone(), now_ms) {
            let mut leaked = Vec::new();
            match &msg {
                SyncMessage::PushBatchReq { records, .. } => {
                    for r in records {
                        if r.key.starts_with("locl:") || r.key.starts_with("memo:") {
                            leaked.push(r.key.clone());
                        }
                    }
                }
                SyncMessage::RangeCheckResp {
                    reply: slfdb_sync::RangeReplyKind::Records { records, .. },
                    ..
                } => {
                    for r in records {
                        if r.key.starts_with("locl:") || r.key.starts_with("memo:") {
                            leaked.push(r.key.clone());
                        }
                    }
                }
                SyncMessage::ChangesetCommitReq { changeset, .. } => {
                    for op in &changeset.ops {
                        if !op.key().is_synced() {
                            leaked.push(op.key().as_str().to_string());
                        }
                    }
                }
                _ => {}
            }
            if !leaked.is_empty() {
                self.inner
                    .stats
                    .lock()
                    .unwrap()
                    .leaked_non_synced_keys
                    .extend(leaked);
            }
        }
        if insp.in_flight_count() > 2048 {
            insp.reclaim_expired(now_ms, 5_000);
        }
    }

    async fn send_frame_internal(&self, src: &P, dst: &P, frame: WireFrame) -> Result<(), SyncError> {
        self.inspect_wire_frame(src, &frame);

        let is_header = frame.is_header();
        let frame_bytes: usize = match &frame {
            WireFrame::Header(_) => 64,
            WireFrame::Payload(p) => p.data.len() + 24,
        };

        {
            let mut st = self.inner.stats.lock().unwrap();
            st.frames_sent += 1;
            if is_header {
                st.headers_sent += 1;
            } else {
                st.payloads_sent += 1;
                if let WireFrame::Payload(ref p) = frame {
                    st.payload_bytes_sent += p.data.len() as u64;
                }
            }
        }

        if !self.is_link_up(src, dst) {
            self.inner.stats.lock().unwrap().frames_dropped_offline += 1;
            return Err(SyncError::Disconnected(format!("{src:?} -> {dst:?} offline")));
        }

        let (eff_net, eff_link, dst_tx) = {
            let nodes = self.inner.nodes.lock().unwrap();
            let s = nodes
                .get(src)
                .ok_or_else(|| SyncError::Disconnected("unknown src peer".into()))?;
            let d = nodes
                .get(dst)
                .ok_or_else(|| SyncError::Disconnected("unknown dst peer".into()))?;
            (s.net.worst(d.net), s.link.worst(d.link), d.tx.clone())
        };

        let faults = self.inner.faults_enabled.load(Ordering::SeqCst);

        // Forced payload drop hook (never drops headers).
        if !is_header {
            let prev = self.inner.forced_payload_drops.load(Ordering::SeqCst);
            if prev > 0
                && self
                    .inner
                    .forced_payload_drops
                    .compare_exchange(prev, prev - 1, Ordering::SeqCst, Ordering::SeqCst)
                    .is_ok()
            {
                self.inner.stats.lock().unwrap().payloads_dropped_n4 += 1;
                return Ok(());
            }
        }

        // FrameDropper: N3 drops whole frames; N4 preserves FrameHeader and drops FramePayload.
        if faults {
            let drop_rate = eff_net.drop_rate();
            if drop_rate > 0.0 {
                let should_drop = {
                    let mut rng = self.inner.rng_drop.lock().unwrap();
                    rng.gen_bool(drop_rate)
                };
                match eff_net {
                    NetProfile::N3 if should_drop => {
                        self.inner.stats.lock().unwrap().frames_dropped_n3 += 1;
                        return Ok(());
                    }
                    NetProfile::N4 if !is_header && should_drop => {
                        self.inner.stats.lock().unwrap().payloads_dropped_n4 += 1;
                        return Ok(());
                    }
                    _ => {}
                }
            }
        }

        // Token-bucket serialization delay + one-way propagation latency + reorder jitter.
        let now_ms = self.inner.clock.now_unix_ms();
        let bps = eff_link.bandwidth_bps();
        let serial_ms = ((frame_bytes as u64).saturating_mul(8).saturating_mul(1000))
            .div_ceil(bps.max(1));

        let send_finish_ms = {
            let mut ready_map = self.inner.link_ready_ms.lock().unwrap();
            let entry = ready_map.entry((src.clone(), dst.clone())).or_insert(now_ms);
            let start = (*entry).max(now_ms);
            let finish = start.saturating_add(serial_ms);
            *entry = finish;
            finish
        };

        let (min_lat, max_lat) = if faults {
            eff_net.latency_range_ms()
        } else {
            (5, 15)
        };
        let (base_delay_ms, do_reorder, reorder_extra_ms) = {
            let mut rng = self.inner.rng_delay.lock().unwrap();
            let d = rng.gen_range_u64(min_lat, max_lat);
            let reorder = faults && rng.gen_bool(eff_net.reorder_rate());
            let jitter = if reorder {
                rng.gen_range_u64(20, 250)
            } else {
                0
            };
            (d, reorder, jitter)
        };

        let mut deliver_ms = send_finish_ms.saturating_add(base_delay_ms);
        {
            let mut last_map = self.inner.last_deliver_ms.lock().unwrap();
            let last = last_map.entry((src.clone(), dst.clone())).or_insert(0);
            if do_reorder && *last > now_ms + 5 {
                let earlier = (*last).saturating_sub(reorder_extra_ms).max(now_ms + 1);
                deliver_ms = earlier;
                self.inner.stats.lock().unwrap().frames_reordered += 1;
            } else if !faults || eff_net.reorder_rate() == 0.0 {
                if deliver_ms < *last {
                    deliver_ms = *last;
                }
                *last = deliver_ms;
            } else if deliver_ms > *last {
                *last = deliver_ms;
            }
        }

        let wait_ms = deliver_ms.saturating_sub(now_ms);
        let net_clone = self.clone();
        let src_clone = src.clone();
        let dst_clone = dst.clone();

        tokio::spawn(async move {
            if wait_ms > 0 {
                tokio::time::sleep(Duration::from_millis(wait_ms)).await;
            }
            if !net_clone.is_link_up(&src_clone, &dst_clone) {
                net_clone.inner.stats.lock().unwrap().frames_dropped_offline += 1;
                return;
            }
            let _ = dst_tx.send((src_clone, frame));
        });

        Ok(())
    }

    fn is_broadcast_reachable(&self, src: &P, dst: &P) -> bool {
        self.poll_flapping();
        let nodes = self.inner.nodes.lock().unwrap();
        let src_ok = nodes
            .get(src)
            .is_some_and(|s| !s.manual_offline && !s.flap_offline);
        let dst_ok = nodes
            .get(dst)
            .is_some_and(|s| !s.manual_offline && !s.flap_offline);
        if !src_ok || !dst_ok {
            return false;
        }
        let partitioned = self
            .inner
            .partitions
            .lock()
            .unwrap()
            .contains(&(src.clone(), dst.clone()));
        if !partitioned {
            return true;
        }
        self.inner
            .broadcast_relay_pairs
            .lock()
            .unwrap()
            .contains(&(src.clone(), dst.clone()))
    }

    fn inspect_broadcast_frame(&self, src: &P, frame: &WireFrame) {
        let now_ms = self.inner.clock.now_unix_ms();
        let mut insp = self.inner.bcast_inspector.lock().unwrap();
        if let Ok(Some(msg)) = insp.push_frame(src.clone(), frame.clone(), now_ms) {
            let mut leaked_non_synced = Vec::new();
            let mut leaked_sync = Vec::new();
            match &msg {
                SyncMessage::GossipPush { records, .. } => {
                    for r in records {
                        if r.key.starts_with("locl:") || r.key.starts_with("memo:") {
                            leaked_non_synced.push(r.key.clone());
                        } else if r.key.starts_with("sync:") {
                            leaked_sync.push(r.key.clone());
                        }
                    }
                }
                SyncMessage::GossipHint { keys, .. } => {
                    for k in keys {
                        if k.starts_with("locl:") || k.starts_with("memo:") {
                            leaked_non_synced.push(k.clone());
                        }
                    }
                }
                SyncMessage::LockVoteReq { .. }
                | SyncMessage::LockVoteResp { .. }
                | SyncMessage::ChangesetCommitReq { .. }
                | SyncMessage::ChangesetCommitAck { .. } => {
                    leaked_sync.push(format!("pessimistic_msg:{msg:?}"));
                }
                _ => {}
            }
            if !leaked_non_synced.is_empty() || !leaked_sync.is_empty() {
                let mut st = self.inner.stats.lock().unwrap();
                st.leaked_non_synced_keys.extend(leaked_non_synced);
                st.leaked_sync_on_broadcast.extend(leaked_sync);
            }
        }
        if insp.in_flight_count() > 2048 {
            insp.reclaim_expired(now_ms, 5_000);
        }
    }

    async fn broadcast_frame_internal(&self, src: &P, frame: WireFrame) -> Result<(), SyncError> {
        self.inspect_broadcast_frame(src, &frame);
        self.poll_flapping();
        self.inner.stats.lock().unwrap().broadcast_frames_sent += 1;

        let (src_net, targets) = {
            let nodes = self.inner.nodes.lock().unwrap();
            let Some(src_state) = nodes.get(src) else {
                return Err(SyncError::Disconnected("unknown src peer".into()));
            };
            if src_state.manual_offline || src_state.flap_offline {
                return Ok(());
            }
            let targets: Vec<(P, NetProfile, mpsc::UnboundedSender<(P, WireFrame)>)> = nodes
                .iter()
                .filter(|(p, _)| *p != src)
                .map(|(p, st)| (p.clone(), st.net, st.bcast_tx.clone()))
                .collect();
            (src_state.net, targets)
        };

        let faults = self.inner.faults_enabled.load(Ordering::SeqCst);
        let drop_override = *self.inner.broadcast_drop_rate_override.lock().unwrap();
        let now_ms = self.inner.clock.now_unix_ms();

        for (dst, dst_net, dst_tx) in targets {
            if !self.is_broadcast_reachable(src, &dst) {
                self.inner.stats.lock().unwrap().broadcast_frames_dropped += 1;
                continue;
            }
            let eff_net = src_net.worst(dst_net);
            let drop_rate = drop_override.unwrap_or_else(|| if faults { eff_net.drop_rate() } else { 0.0 });
            if drop_rate >= 1.0 {
                self.inner.stats.lock().unwrap().broadcast_frames_dropped += 1;
                continue;
            }
            if drop_rate > 0.0 {
                let dropped = self.inner.rng_bcast_drop.lock().unwrap().gen_bool(drop_rate);
                if dropped {
                    self.inner.stats.lock().unwrap().broadcast_frames_dropped += 1;
                    continue;
                }
            }

            let (min_lat, max_lat) = if faults { eff_net.latency_range_ms() } else { (5, 15) };
            let (delay_ms, do_reorder, reorder_extra_ms) = {
                let mut rng = self.inner.rng_bcast_delay.lock().unwrap();
                let d = rng.gen_range_u64(min_lat, max_lat);
                let reorder = faults && rng.gen_bool(eff_net.reorder_rate());
                let jitter = if reorder { rng.gen_range_u64(15, 200) } else { 0 };
                (d, reorder, jitter)
            };
            let mut deliver_ms = now_ms.saturating_add(delay_ms);
            {
                let mut last_map = self.inner.bcast_last_deliver_ms.lock().unwrap();
                let last = last_map.entry((src.clone(), dst.clone())).or_insert(0);
                if do_reorder && *last > now_ms + 5 {
                    deliver_ms = (*last).saturating_sub(reorder_extra_ms).max(now_ms + 1);
                    self.inner.stats.lock().unwrap().broadcast_frames_reordered += 1;
                } else if !faults || eff_net.reorder_rate() == 0.0 {
                    if deliver_ms < *last {
                        deliver_ms = *last;
                    }
                    *last = deliver_ms;
                } else if deliver_ms > *last {
                    *last = deliver_ms;
                }
            }

            let wait_ms = deliver_ms.saturating_sub(now_ms);
            let net_clone = self.clone();
            let src_clone = src.clone();
            let dst_clone = dst.clone();
            let frame_clone = frame.clone();
            tokio::spawn(async move {
                if wait_ms > 0 {
                    tokio::time::sleep(Duration::from_millis(wait_ms)).await;
                }
                if !net_clone.is_broadcast_reachable(&src_clone, &dst_clone) {
                    net_clone.inner.stats.lock().unwrap().broadcast_frames_dropped += 1;
                    return;
                }
                net_clone.inner.stats.lock().unwrap().broadcast_frames_delivered += 1;
                let _ = dst_tx.send((src_clone, frame_clone));
            });
        }
        Ok(())
    }
}

pub struct SimTransportHandle<P: PeerId> {
    peer: P,
    net: SimNetwork<P>,
    rx: tokio::sync::Mutex<mpsc::UnboundedReceiver<(P, WireFrame)>>,
    bcast_rx: tokio::sync::Mutex<mpsc::UnboundedReceiver<(P, WireFrame)>>,
}

impl<P: PeerId> Transport<P> for SimTransportHandle<P> {
    fn local_peer(&self) -> &P {
        &self.peer
    }

    async fn send_frame(&self, to: &P, frame: WireFrame) -> Result<(), SyncError> {
        self.net.send_frame_internal(&self.peer, to, frame).await
    }

    async fn recv_frame(&self) -> Option<(P, WireFrame)> {
        self.rx.lock().await.recv().await
    }
}

impl<P: PeerId> PeerPresence<P> for SimTransportHandle<P> {
    fn online_peers(&self) -> Vec<P> {
        self.net.poll_flapping();
        let nodes = self.net.inner.nodes.lock().unwrap();
        let partitions = self.net.inner.partitions.lock().unwrap();
        let self_online = nodes
            .get(&self.peer)
            .is_some_and(|s| !s.manual_offline && !s.flap_offline);
        if !self_online {
            return Vec::new();
        }
        let mut peers: Vec<P> = nodes
            .iter()
            .filter(|(p, st)| {
                *p != &self.peer
                    && !st.manual_offline
                    && !st.flap_offline
                    && !partitions.contains(&(self.peer.clone(), (*p).clone()))
            })
            .map(|(p, _)| p.clone())
            .collect();
        peers.sort();
        peers
    }

    fn is_peer_online(&self, peer: &P) -> bool {
        self.net.is_link_up(&self.peer, peer)
    }
}

impl<P: PeerId> TopicBroadcast<P> for SimTransportHandle<P> {
    async fn broadcast_frame(&self, frame: WireFrame) -> Result<(), SyncError> {
        self.net.broadcast_frame_internal(&self.peer, frame).await
    }

    async fn recv_broadcast(&self) -> Option<(P, WireFrame)> {
        self.bcast_rx.lock().await.recv().await
    }
}

// ============================================================================
// 6. Multi-Node Simulation Cluster & Global Invariant Verification
// ============================================================================

pub struct SimNode<P: PeerId> {
    pub peer: P,
    pub profile: EnvProfile,
    pub backend: QuotaStorageBackend,
    pub offset_time: Arc<OffsetTimeSource>,
    pub clock: Arc<HlcClock<P>>,
    pub store: KvStore<P>,
    pub watch: WatchBus<P>,
    pub transport: Arc<SimTransportHandle<P>>,
    pub engine: SyncEngine<P, SimTransportHandle<P>, SimTransportHandle<P>>,
    bg_handle: tokio::task::JoinHandle<()>,
    writer_guard: tokio::task::JoinHandle<()>,
}

impl<P: PeerId> SimNode<P> {
    pub fn arm_disk_profile(&self) {
        if let Some(quota) = self.profile.disk.quota_bytes() {
            self.backend.arm_remaining_quota(quota);
        } else {
            self.backend.expand_quota(None);
        }
    }

    pub fn expand_disk_unlimited(&self) {
        self.backend.expand_quota(None);
    }

    pub fn shutdown(&self) {
        self.engine.shutdown();
        self.bg_handle.abort();
        self.writer_guard.abort();
    }
}

pub struct SimCluster<P: PeerId> {
    pub seed: Seed,
    pub clock: Arc<SimClock>,
    pub net: SimNetwork<P>,
    pub nodes: Vec<SimNode<P>>,
    pub sync_config: SyncConfig,
    pub committed_changesets: Vec<Changeset<P>>,
}

impl<P: SimPeer> SimCluster<P> {
    pub fn new(seed: Seed, profiles: &[EnvProfile], config: SyncConfig) -> Self {
        let clock = SimClock::new();
        let net = SimNetwork::new(seed, Arc::clone(&clock));
        let mut nodes = Vec::with_capacity(profiles.len());

        for (idx, &profile) in profiles.iter().enumerate() {
            let peer = P::from_index(idx);
            let backend = QuotaStorageBackend::new_unlimited();
            let offset_time = Arc::new(OffsetTimeSource::new(
                Arc::clone(&clock) as Arc<dyn TimeSource>,
                0,
            ));
            let hlc_clock = Arc::new(HlcClock::new(
                peer.clone(),
                Arc::clone(&offset_time) as Arc<dyn TimeSource>,
            ));
            let store = KvStore::open_with_backend(backend.clone(), Arc::clone(&hlc_clock))
                .expect("open KvStore with QuotaStorageBackend");
            if let Some(q) = profile.disk.quota_bytes() {
                backend.arm_remaining_quota(q);
            }
            let watch = WatchBus::new(4096);
            let transport = net.register_node(peer.clone(), profile.net, profile.link);
            let engine = SyncEngine::new(
                store.clone(),
                watch.clone(),
                Arc::clone(&transport),
                Arc::clone(&transport),
                config.clone(),
            );
            let bg_handle = engine.start();
            let store_for_guard = store.clone();
            let writer_guard = tokio::spawn(async move {
                loop {
                    if store_for_guard.in_flight_writes() == 0 {
                        store_for_guard.wait_write_started().await;
                    }
                    while store_for_guard.in_flight_writes() > 0 {
                        std::thread::yield_now();
                        tokio::task::yield_now().await;
                    }
                }
            });
            nodes.push(SimNode {
                peer,
                profile,
                backend,
                offset_time,
                clock: hlc_clock,
                store,
                watch,
                transport,
                engine,
                bg_handle,
                writer_guard,
            });
        }

        Self {
            seed,
            clock,
            net,
            nodes,
            sync_config: config,
            committed_changesets: Vec::new(),
        }
    }

    pub fn node(&self, idx: usize) -> &SimNode<P> {
        &self.nodes[idx]
    }

    pub fn node_mut(&mut self, idx: usize) -> &mut SimNode<P> {
        &mut self.nodes[idx]
    }

    pub fn set_offline(&self, idx: usize, offline: bool) {
        let peer = self.nodes[idx].peer.clone();
        self.net.set_node_offline(&peer, offline);
        if offline {
            for (i, n) in self.nodes.iter().enumerate() {
                if i != idx {
                    n.engine.on_peer_disconnected(&peer);
                }
            }
        }
    }

    /// Restart node idx, reopening KvStore on the exact same QuotaStorageBackend.
    pub fn restart_node(&mut self, idx: usize) {
        let old = &self.nodes[idx];
        old.shutdown();
        let peer = old.peer.clone();
        let profile = old.profile;
        let backend = old.backend.clone();
        let offset_time = Arc::clone(&old.offset_time);
        let clock = Arc::clone(&old.clock);
        let config = self.sync_config.clone();

        let store = KvStore::open_with_backend(backend.clone(), Arc::clone(&clock))
            .expect("reopen KvStore on restart");
        let watch = WatchBus::new(4096);
        let transport = self.net.rebind_node(&peer);
        let engine = SyncEngine::new(
            store.clone(),
            watch.clone(),
            Arc::clone(&transport),
            Arc::clone(&transport),
            config,
        );
        let bg_handle = engine.start();
        let store_for_guard = store.clone();
        let writer_guard = tokio::spawn(async move {
            loop {
                if store_for_guard.in_flight_writes() == 0 {
                    store_for_guard.wait_write_started().await;
                }
                while store_for_guard.in_flight_writes() > 0 {
                    std::thread::yield_now();
                    tokio::task::yield_now().await;
                }
            }
        });
        self.nodes[idx] = SimNode {
            peer,
            profile,
            backend,
            offset_time,
            clock,
            store,
            watch,
            transport,
            engine,
            bg_handle,
            writer_guard,
        };
    }

    /// Heal partitions, disable flapping, expand full disks, and converge all online nodes.
    pub async fn heal_and_converge(&self, max_rounds: usize) -> Result<[u8; 32], String> {
        self.net.heal_partitions();
        self.net.set_faults_enabled(false);
        for n in &self.nodes {
            self.net.set_node_offline(&n.peer, false);
            n.expand_disk_unlimited();
        }
        for n in &self.nodes {
            n.engine.set_status(PeerStatus::Online).await;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;

        for _round in 0..max_rounds {
            for n in &self.nodes {
                for other in &self.nodes {
                    if other.peer != n.peer {
                        n.engine.reset_resume_state(&other.peer);
                    }
                }
                let _ = n.engine.reconcile_all_online().await;
            }
            if let Ok(hash) = self.check_converged_hash() {
                return Ok(hash);
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }

        Err(self.format_diagnostics("INV-1 (SEC)", "nodes failed to converge within max_rounds"))
    }

    /// Compute canonical convergence state hash across all nodes, failing if any node differs.
    pub fn check_converged_hash(&self) -> Result<[u8; 32], String> {
        let mut hashes = Vec::with_capacity(self.nodes.len());
        for n in &self.nodes {
            let h = compute_canonical_synced_hash(&n.store)
                .map_err(|e| format!("hash error on {:?}: {e}", n.peer))?;
            hashes.push(h);
        }
        let first = hashes[0];
        if hashes.iter().all(|h| *h == first) {
            Ok(first)
        } else {
            Err(self.format_diagnostics("INV-1 (SEC)", "state hash mismatch across nodes"))
        }
    }

    /// Verify global invariants 1..6 and return canonical convergence hash (for Invariant 7).
    pub async fn verify_global_invariants(&self) -> Result<[u8; 32], String> {
        // Invariant 1: Strong Eventual Consistency (SEC)
        let converged_hash = self.check_converged_hash()?;

        // Invariant 2: Prefix boundary (locl:/memo: never on wire; memo: never on disk)
        let net_stats = self.net.stats();
        if !net_stats.leaked_non_synced_keys.is_empty() {
            return Err(self.format_diagnostics(
                "INV-2 (Prefix Boundary)",
                &format!(
                    "non-synced keys observed on wire: {:?}",
                    net_stats.leaked_non_synced_keys
                ),
            ));
        }
        for n in &self.nodes {
            let rtxn = n.store.begin_read().map_err(|e| e.to_string())?;
            let persisted = rtxn.all_persistent_records().map_err(|e| e.to_string())?;
            for rec in persisted {
                if rec.key.prefix() == KeyPrefix::Memo {
                    return Err(self.format_diagnostics(
                        "INV-2 (Prefix Boundary)",
                        &format!(
                            "memo: key '{}' found in persistent storage on {:?}",
                            rec.key, n.peer
                        ),
                    ));
                }
            }
            let synced = n.store.all_synced_records().map_err(|e| e.to_string())?;
            for rec in synced {
                if !rec.key.is_synced() {
                    return Err(self.format_diagnostics(
                        "INV-2 (Prefix Boundary)",
                        &format!(
                            "non-synced key '{}' found in synced table on {:?}",
                            rec.key, n.peer
                        ),
                    ));
                }
            }
        }

        // Invariant 3: Pessimistic no-fork & monotonic fencing_token
        let mut seen_tokens: BTreeMap<u64, &Changeset<P>> = BTreeMap::new();
        for cs in &self.committed_changesets {
            if let Some(prev) = seen_tokens.get(&cs.fencing_token) {
                if prev.ops != cs.ops || prev.proposer != cs.proposer {
                    return Err(self.format_diagnostics(
                        "INV-3 (Pessimistic No-Fork)",
                        &format!("forked changeset detected at fencing_token={}", cs.fencing_token),
                    ));
                }
            } else {
                seen_tokens.insert(cs.fencing_token, cs);
            }
        }

        // Invariant 4: Sync atomicity across all nodes
        if self.nodes.len() >= 2 {
            let base_sync = scan_sync_records(&self.nodes[0].store);
            for n in &self.nodes[1..] {
                let other_sync = scan_sync_records(&n.store);
                if base_sync != other_sync {
                    return Err(self.format_diagnostics(
                        "INV-3/4 (Sync Atomicity)",
                        &format!(
                            "sync: records differ between {:?} and {:?}",
                            self.nodes[0].peer, n.peer
                        ),
                    ));
                }
            }
        }

        // Invariant 6: Bounded resources after timeout reclaim
        tokio::time::advance(self.sync_config.reassembly_timeout + Duration::from_secs(2)).await;
        for n in &self.nodes {
            n.engine.reclaim_now();
            let inflight = n.engine.reassembly_in_flight();
            let pending = n.engine.pending_request_count();
            if inflight > 0 || pending > 0 {
                return Err(self.format_diagnostics(
                    "INV-6 (Bounded Resources)",
                    &format!(
                        "node {:?} leaked resources after reclaim: reassembly_in_flight={inflight}, pending_rpcs={pending}",
                        n.peer
                    ),
                ));
            }
        }

        Ok(converged_hash)
    }

    pub fn format_diagnostics(&self, invariant: &str, detail: &str) -> String {
        let mut lines = Vec::new();
        lines.push("=== SLFDB SIMULATION FAILURE ===".to_string());
        lines.push(format!("SLFDB_TEST_SEED={}", self.seed.to_hex()));
        lines.push(format!(
            "SimClock={}ms (elapsed={}ms)",
            self.clock.now_unix_ms(),
            self.clock.elapsed_ms()
        ));
        lines.push(format!("Violated Invariant: {invariant}"));
        lines.push(format!("Detail: {detail}"));
        for (i, n) in self.nodes.iter().enumerate() {
            lines.push(format!(
                "  Node[{i}] peer={:?} profile={} status={:?} net_online={} disk_full={} written={}B inflight={} active_locks={}",
                n.peer,
                n.profile,
                n.engine.status(),
                self.net.is_node_effectively_online(&n.peer),
                n.backend.is_full(),
                n.backend.written_since_arm(),
                n.engine.reassembly_in_flight(),
                n.engine.active_lock_count(),
            ));
        }
        if self.nodes.len() >= 2 {
            let base = snapshot_synced_map(&self.nodes[0].store);
            let mut diff_keys = Vec::new();
            for n in &self.nodes[1..] {
                let other = snapshot_synced_map(&n.store);
                for k in base.keys().chain(other.keys()) {
                    if base.get(k) != other.get(k) && !diff_keys.contains(k) {
                        diff_keys.push(k.clone());
                    }
                }
            }
            if !diff_keys.is_empty() {
                diff_keys.sort();
                diff_keys.truncate(16);
                lines.push(format!("Minimal differing keys (up to 16): {:?}", diff_keys));
            }
        }
        lines.join("\n")
    }

    pub fn shutdown_all(&self) {
        for n in &self.nodes {
            n.shutdown();
        }
    }
}

impl<P: PeerId> Drop for SimCluster<P> {
    fn drop(&mut self) {
        for n in &self.nodes {
            n.shutdown();
        }
    }
}

/// Node handle for `AutoSimCluster` wired with `TopicBroadcast<P>` and 3-tier auto-sync.
pub struct AutoSimNode<P: PeerId> {
    pub peer: P,
    pub profile: EnvProfile,
    pub backend: QuotaStorageBackend,
    pub offset_time: Arc<OffsetTimeSource>,
    pub clock: Arc<HlcClock<P>>,
    pub store: KvStore<P>,
    pub watch: WatchBus<P>,
    pub transport: Arc<SimTransportHandle<P>>,
    pub engine: SyncEngine<P, SimTransportHandle<P>, SimTransportHandle<P>, SimTransportHandle<P>>,
    bg_handle: tokio::task::JoinHandle<()>,
    writer_guard: tokio::task::JoinHandle<()>,
}

impl<P: PeerId> AutoSimNode<P> {
    pub fn shutdown(&self) {
        self.engine.shutdown();
        self.bg_handle.abort();
        self.writer_guard.abort();
    }
}

/// Multi-node simulation cluster with `TopicBroadcast` and 3-tier automatic sync enabled.
pub struct AutoSimCluster<P: PeerId> {
    pub seed: Seed,
    pub clock: Arc<SimClock>,
    pub net: SimNetwork<P>,
    pub nodes: Vec<AutoSimNode<P>>,
    pub sync_config: SyncConfig,
}

impl<P: SimPeer> AutoSimCluster<P> {
    pub fn new(seed: Seed, profiles: &[EnvProfile], config: SyncConfig) -> Self {
        let clock = SimClock::new();
        let net = SimNetwork::new(seed, Arc::clone(&clock));
        let mut nodes = Vec::with_capacity(profiles.len());

        for (idx, &profile) in profiles.iter().enumerate() {
            let peer = P::from_index(idx);
            let backend = QuotaStorageBackend::new_unlimited();
            let offset_time = Arc::new(OffsetTimeSource::new(
                Arc::clone(&clock) as Arc<dyn TimeSource>,
                0,
            ));
            let hlc_clock = Arc::new(HlcClock::new(
                peer.clone(),
                Arc::clone(&offset_time) as Arc<dyn TimeSource>,
            ));
            let store = KvStore::open_with_backend(backend.clone(), Arc::clone(&hlc_clock))
                .expect("open KvStore with QuotaStorageBackend");
            if let Some(q) = profile.disk.quota_bytes() {
                backend.arm_remaining_quota(q);
            }
            let watch = WatchBus::new(4096);
            let transport = net.register_node(peer.clone(), profile.net, profile.link);
            let engine = SyncEngine::with_broadcast(
                store.clone(),
                watch.clone(),
                Arc::clone(&transport),
                Arc::clone(&transport),
                Arc::clone(&transport),
                config.clone(),
            );
            let bg_handle = engine.start();
            let store_for_guard = store.clone();
            let writer_guard = tokio::spawn(async move {
                loop {
                    if store_for_guard.in_flight_writes() == 0 {
                        store_for_guard.wait_write_started().await;
                    }
                    while store_for_guard.in_flight_writes() > 0 {
                        std::thread::yield_now();
                        tokio::task::yield_now().await;
                    }
                }
            });
            nodes.push(AutoSimNode {
                peer,
                profile,
                backend,
                offset_time,
                clock: hlc_clock,
                store,
                watch,
                transport,
                engine,
                bg_handle,
                writer_guard,
            });
        }

        Self {
            seed,
            clock,
            net,
            nodes,
            sync_config: config,
        }
    }

    pub fn node(&self, idx: usize) -> &AutoSimNode<P> {
        &self.nodes[idx]
    }

    pub fn partition_indices(&self, a: &[usize], b: &[usize]) {
        let pa: Vec<P> = a.iter().map(|&i| self.nodes[i].peer.clone()).collect();
        let pb: Vec<P> = b.iter().map(|&i| self.nodes[i].peer.clone()).collect();
        self.net.partition(&pa, &pb);
    }

    pub fn heal(&self) {
        self.net.heal();
    }

    pub async fn advance_and_settle(&self, total: Duration, step: Duration) {
        let step_ms = step.as_millis().max(1) as u64;
        let total_ms = total.as_millis() as u64;
        let mut elapsed = 0u64;
        while elapsed < total_ms {
            let delta = (total_ms - elapsed).min(step_ms);
            tokio::time::advance(Duration::from_millis(delta)).await;
            for _ in 0..8 {
                tokio::task::yield_now().await;
            }
            elapsed += delta;
        }
    }

    pub fn all_converged_hash(&self) -> Result<[u8; 32], String> {
        let first = compute_canonical_synced_hash(&self.nodes[0].store).map_err(|e| e.to_string())?;
        for n in &self.nodes[1..] {
            let h = compute_canonical_synced_hash(&n.store).map_err(|e| e.to_string())?;
            if h != first {
                return Err(format!(
                    "SEC divergence: node {:?} ({}) != node {:?} ({})",
                    self.nodes[0].peer, hex_hash(&first), n.peer, hex_hash(&h)
                ));
            }
        }
        Ok(first)
    }
}

impl<P: PeerId> Drop for AutoSimCluster<P> {
    fn drop(&mut self) {
        for n in &self.nodes {
            n.shutdown();
        }
    }
}

// ============================================================================
// 7. Canonical Hashing & Snapshot Helpers
// ============================================================================

pub fn compute_canonical_synced_hash<P: PeerId>(
    store: &KvStore<P>,
) -> Result<[u8; 32], slfdb_store::StoreError> {
    let recs = store.all_synced_records()?;
    let mut hasher = blake3::Hasher::new();
    for rec in recs {
        hasher.update(rec.key.as_str().as_bytes());
        hasher.update(&[0]);
        match &rec.value {
            RecordValue::Scalar(ValueOrTombstone::Value(v)) => {
                hasher.update(&[1]);
                hasher.update(&(v.len() as u32).to_be_bytes());
                hasher.update(v);
                hasher.update(&rec.meta.hlc.ntp64.to_be_bytes());
                hasher.update(rec.meta.author_id.as_canonical_bytes());
            }
            RecordValue::Scalar(ValueOrTombstone::Tombstone) => {
                hasher.update(&[2]);
                hasher.update(&rec.meta.hlc.ntp64.to_be_bytes());
                hasher.update(rec.meta.author_id.as_canonical_bytes());
            }
            RecordValue::MvRegister(mv) => {
                hasher.update(&[3]);
                let mut sorted = mv.clone();
                sorted.canonicalize();
                for s in &sorted.siblings {
                    match &s.value {
                        ValueOrTombstone::Value(v) => {
                            hasher.update(&[1]);
                            hasher.update(v);
                        }
                        ValueOrTombstone::Tombstone => { hasher.update(&[2]); }
                    }
                    hasher.update(&s.hlc.ntp64.to_be_bytes());
                    hasher.update(s.author_id.as_canonical_bytes());
                    hasher.update(&s.version.to_be_bytes());
                }
            }
            RecordValue::Doc(bytes) => {
                hasher.update(&[4]);
                let fp = doc_canonical_fingerprint(bytes);
                hasher.update(&fp);
            }
            RecordValue::DocTombstone => {
                hasher.update(&[5]);
                hasher.update(&rec.meta.hlc.ntp64.to_be_bytes());
                hasher.update(rec.meta.author_id.as_canonical_bytes());
            }
        }
        if let Some(tok) = rec.meta.fencing_token {
            hasher.update(&[9]);
            hasher.update(&tok.to_be_bytes());
        }
    }
    Ok(*hasher.finalize().as_bytes())
}

fn snapshot_synced_map<P: PeerId>(store: &KvStore<P>) -> BTreeMap<String, [u8; 32]> {
    let mut map = BTreeMap::new();
    if let Ok(recs) = store.all_synced_records() {
        for rec in recs {
            let mut h = blake3::Hasher::new();
            match &rec.value {
                RecordValue::Doc(b) => {
                    h.update(&doc_canonical_fingerprint(b));
                }
                RecordValue::DocTombstone => {
                    h.update(&[5]);
                    h.update(&rec.meta.hlc.ntp64.to_be_bytes());
                    h.update(rec.meta.author_id.as_canonical_bytes());
                }
                RecordValue::Scalar(v) => {
                    h.update(format!("{v:?}").as_bytes());
                    h.update(&rec.meta.hlc.ntp64.to_be_bytes());
                }
                RecordValue::MvRegister(mv) => {
                    let mut c = mv.clone();
                    c.canonicalize();
                    h.update(format!("{c:?}").as_bytes());
                }
            }
            map.insert(rec.key.as_str().to_string(), *h.finalize().as_bytes());
        }
    }
    map
}

fn scan_sync_records<P: PeerId>(
    store: &KvStore<P>,
) -> BTreeMap<String, (RecordValue<P>, Option<u64>)> {
    let mut map = BTreeMap::new();
    if let Ok(recs) = store.all_synced_records() {
        for rec in recs {
            if rec.key.prefix() == KeyPrefix::Sync {
                map.insert(rec.key.as_str().to_string(), (rec.value, rec.meta.fencing_token));
            }
        }
    }
    map
}

pub fn fast_sim_config() -> SyncConfig {
    SyncConfig {
        chunk_size: 256,
        reassembly_timeout: Duration::from_secs(4),
        reassembly_max_entries: 512,
        request_timeout: Duration::from_secs(3),
        max_retries: 6,
        reconcile_split_threshold: 8,
        reconcile_batch_size: 16,
        reclaim_interval: Duration::from_secs(1),
        ..SyncConfig::default()
    }
}

pub fn hex_hash(h: &[u8; 32]) -> String {
    let mut s = String::with_capacity(64);
    for b in h {
        use std::fmt::Write;
        let _ = write!(&mut s, "{b:02x}");
    }
    s
}

pub fn make_yocto_doc_update(
    client_id: u64,
    text_append: &str,
    map_kv: Option<(&str, &str)>,
) -> Vec<u8> {
    let doc = y_octo::Doc::with_client(client_id);
    {
        let mut text = doc.get_or_create_text("content").unwrap();
        text.insert(0, text_append).unwrap();
    }
    if let Some((k, v)) = map_kv {
        let mut map = doc.get_or_create_map("meta").unwrap();
        map.insert(k.to_string(), v.to_string()).unwrap();
    }
    doc.encode_update_v1().unwrap()
}

pub fn read_yocto_snapshot(doc_bytes: &[u8]) -> (String, BTreeMap<String, String>) {
    let doc = y_octo::Doc::try_from_binary_v1(doc_bytes).unwrap();
    let text = doc
        .get_or_create_text("content")
        .map(|t| t.to_string())
        .unwrap_or_default();
    let mut map_out = BTreeMap::new();
    if let Ok(map) = doc.get_or_create_map("meta") {
        for (k, v) in map.iter() {
            let val_s = v.to_string();
            let clean = val_s.strip_prefix('"').and_then(|s| s.strip_suffix('"')).unwrap_or(&val_s).to_string();
            map_out.insert(k.to_string(), clean);
        }
    }
    (text, map_out)
}

pub fn live_bytes<P: PeerId>(rec: &StoredRecord<P>) -> Option<&[u8]> {
    match &rec.value {
        RecordValue::Scalar(ValueOrTombstone::Value(v)) => Some(v.as_slice()),
        _ => None,
    }
}

pub async fn put_crdt<P: PeerId>(
    store: &KvStore<P>,
    key: &str,
    val: &[u8],
) -> Result<(), slfdb_store::StoreError> {
    let mut txn = store.begin_optimistic();
    txn.put_crdt_lww(Key::parse(key).unwrap(), val.to_vec())?;
    txn.commit().await?;
    Ok(())
}
