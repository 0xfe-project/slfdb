//! Local watch subscription bus for `slfdb`, built on `tokio::sync::broadcast` with
//! key/prefix filtering, short-window per-key event coalescing, and explicit `Lagged` recovery.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use slfdb_core::{Key, KeyPrefixFilter, PeerId, StoredRecord};
use tokio::sync::broadcast;
use tokio::sync::broadcast::error::RecvError;

/// Filter selecting which keys a watch subscriber observes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WatchFilter {
    All,
    Exact(Key),
    Prefix(KeyPrefixFilter),
}

impl WatchFilter {
    pub fn matches(&self, key: &Key) -> bool {
        match self {
            WatchFilter::All => true,
            WatchFilter::Exact(target) => target == key,
            WatchFilter::Prefix(prefix) => prefix.matches(key),
        }
    }
}

/// Single effective committed change published to the watch bus.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WatchChange<P: PeerId> {
    pub key: Key,
    pub record: StoredRecord<P>,
    pub is_remote: bool,
}

/// Event delivered to a watch subscriber.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WatchEvent<P: PeerId> {
    /// One or more coalesced effective changes (at most one latest entry per key per batch).
    Changed(Vec<WatchChange<P>>),
    /// Subscriber fell behind the broadcast ring buffer and missed `skipped` events;
    /// caller should rescan via `ReadTxn` snapshot to restore consistency.
    Lagged { skipped: u64 },
    /// The underlying watch bus was closed.
    Closed,
}

/// 7x24 runtime metrics snapshot for `WatchBus`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct WatchMetrics {
    pub published_total: u64,
    pub receiver_count: usize,
    pub lagged_events: u64,
    pub lagged_skipped_total: u64,
}

#[derive(Debug, Default)]
struct WatchMetricsInner {
    published_total: AtomicU64,
    lagged_events: AtomicU64,
    lagged_skipped_total: AtomicU64,
}

/// Local broadcast watch bus.
#[derive(Debug)]
pub struct WatchBus<P: PeerId> {
    tx: broadcast::Sender<WatchChange<P>>,
    metrics: Arc<WatchMetricsInner>,
}

impl<P: PeerId> Clone for WatchBus<P> {
    fn clone(&self) -> Self {
        Self {
            tx: self.tx.clone(),
            metrics: Arc::clone(&self.metrics),
        }
    }
}

impl<P: PeerId> WatchBus<P> {
    pub fn new(capacity: usize) -> Self {
        let cap = capacity.max(1);
        let (tx, _) = broadcast::channel(cap);
        Self {
            tx,
            metrics: Arc::new(WatchMetricsInner::default()),
        }
    }

    /// Publish one effective change. Non-blocking; slow subscribers will observe `Lagged`.
    pub fn publish(&self, change: WatchChange<P>) {
        self.metrics.published_total.fetch_add(1, Ordering::Relaxed);
        let _ = self.tx.send(change);
    }

    /// Publish a slice of effective changes in order.
    pub fn publish_batch(&self, changes: impl IntoIterator<Item = WatchChange<P>>) {
        for change in changes {
            self.metrics.published_total.fetch_add(1, Ordering::Relaxed);
            let _ = self.tx.send(change);
        }
    }

    /// Number of active subscribers.
    pub fn receiver_count(&self) -> usize {
        self.tx.receiver_count()
    }

    /// Snapshot of watch bus metrics (including `Lagged` observations across subscribers).
    pub fn metrics(&self) -> WatchMetrics {
        WatchMetrics {
            published_total: self.metrics.published_total.load(Ordering::Relaxed),
            receiver_count: self.tx.receiver_count(),
            lagged_events: self.metrics.lagged_events.load(Ordering::Relaxed),
            lagged_skipped_total: self.metrics.lagged_skipped_total.load(Ordering::Relaxed),
        }
    }

    /// Subscribe with an explicit filter and coalescing window.
    /// A `Duration::ZERO` window disables coalescing and delivers each matching change immediately.
    pub fn subscribe(&self, filter: WatchFilter, coalesce_window: Duration) -> WatchStream<P> {
        WatchStream {
            rx: self.tx.subscribe(),
            filter,
            coalesce_window,
            pending_lagged: None,
            metrics: Arc::clone(&self.metrics),
        }
    }
}

/// Filtered and coalesced subscriber stream over a `WatchBus`.
pub struct WatchStream<P: PeerId> {
    rx: broadcast::Receiver<WatchChange<P>>,
    filter: WatchFilter,
    coalesce_window: Duration,
    pending_lagged: Option<u64>,
    metrics: Arc<WatchMetricsInner>,
}

impl<P: PeerId> WatchStream<P> {
    pub fn filter(&self) -> &WatchFilter {
        &self.filter
    }

    pub fn coalesce_window(&self) -> Duration {
        self.coalesce_window
    }

    /// Receive the next filtered, coalesced watch event.
    pub async fn recv(&mut self) -> WatchEvent<P> {
        if let Some(skipped) = self.pending_lagged.take() {
            return WatchEvent::Lagged { skipped };
        }

        // Wait for the first matching item (or Lagged / Closed).
        let first = loop {
            match self.rx.recv().await {
                Ok(change) => {
                    if self.filter.matches(&change.key) {
                        break change;
                    }
                }
                Err(RecvError::Lagged(skipped)) => {
                    self.metrics.lagged_events.fetch_add(1, Ordering::Relaxed);
                    self.metrics.lagged_skipped_total.fetch_add(skipped, Ordering::Relaxed);
                    return WatchEvent::Lagged { skipped };
                }
                Err(RecvError::Closed) => {
                    return WatchEvent::Closed;
                }
            }
        };

        if self.coalesce_window.is_zero() {
            return WatchEvent::Changed(vec![first]);
        }

        // Short-window per-key Coalescer: keep only the latest change per key within the window.
        let mut merged: BTreeMap<Key, WatchChange<P>> = BTreeMap::new();
        merged.insert(first.key.clone(), first);

        let deadline = tokio::time::Instant::now() + self.coalesce_window;
        loop {
            let now = tokio::time::Instant::now();
            if now >= deadline {
                break;
            }
            let remaining = deadline - now;
            match tokio::time::timeout(remaining, self.rx.recv()).await {
                Ok(Ok(change)) => {
                    if self.filter.matches(&change.key) {
                        merged.insert(change.key.clone(), change);
                    }
                }
                Ok(Err(RecvError::Lagged(skipped))) => {
                    self.metrics.lagged_events.fetch_add(1, Ordering::Relaxed);
                    self.metrics.lagged_skipped_total.fetch_add(skipped, Ordering::Relaxed);
                    self.pending_lagged = Some(self.pending_lagged.unwrap_or(0).saturating_add(skipped));
                    break;
                }
                Ok(Err(RecvError::Closed)) => {
                    break;
                }
                Err(_elapsed) => {
                    break;
                }
            }
        }

        WatchEvent::Changed(merged.into_values().collect())
    }

    /// Drain any immediately buffered events without waiting for a full coalescing window.
    pub fn try_recv_coalesced(&mut self) -> Option<WatchEvent<P>> {
        if let Some(skipped) = self.pending_lagged.take() {
            return Some(WatchEvent::Lagged { skipped });
        }
        let mut merged: BTreeMap<Key, WatchChange<P>> = BTreeMap::new();
        loop {
            match self.rx.try_recv() {
                Ok(change) => {
                    if self.filter.matches(&change.key) {
                        merged.insert(change.key.clone(), change);
                    }
                }
                Err(broadcast::error::TryRecvError::Lagged(skipped)) => {
                    self.metrics.lagged_events.fetch_add(1, Ordering::Relaxed);
                    self.metrics.lagged_skipped_total.fetch_add(skipped, Ordering::Relaxed);
                    if merged.is_empty() {
                        return Some(WatchEvent::Lagged { skipped });
                    } else {
                        self.pending_lagged = Some(skipped);
                        break;
                    }
                }
                Err(broadcast::error::TryRecvError::Empty) => break,
                Err(broadcast::error::TryRecvError::Closed) => {
                    if merged.is_empty() {
                        return Some(WatchEvent::Closed);
                    } else {
                        break;
                    }
                }
            }
        }
        if merged.is_empty() {
            None
        } else {
            Some(WatchEvent::Changed(merged.into_values().collect()))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use slfdb_core::{
        HlcTimestamp, PeerIdDecodeError, RecordMeta, RecordValue, ValueOrTombstone,
    };

    #[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
    struct TestPeer(u64, [u8; 8]);
    impl TestPeer {
        fn new(v: u64) -> Self {
            Self(v, v.to_be_bytes())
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

    fn make_change(key: &str, val: &[u8], ts: u64) -> WatchChange<TestPeer> {
        let k = Key::parse(key).unwrap();
        WatchChange {
            key: k.clone(),
            record: StoredRecord {
                key: k,
                value: RecordValue::Scalar(ValueOrTombstone::Value(val.to_vec())),
                meta: RecordMeta {
                    hlc: HlcTimestamp::from_unix_ms(ts),
                    author_id: TestPeer::new(1),
                    updated_at_local_ms: ts,
                    fencing_token: None,
                },
            },
            is_remote: true,
        }
    }

    #[tokio::test(start_paused = true)]
    async fn prefix_filter_and_coalescer_anti_storm() {
        let bus = WatchBus::<TestPeer>::new(4096);
        let mut stream = bus.subscribe(
            WatchFilter::Prefix(KeyPrefixFilter::parse("crdt:user_").unwrap()),
            Duration::from_millis(50),
        );

        // Publish 2,000 events across 40 keys (50 updates per key) plus noise on another prefix.
        for round in 0..50u64 {
            for k in 0..40u64 {
                bus.publish(make_change(
                    &format!("crdt:user_{k:02}"),
                    format!("v_{round}").as_bytes(),
                    1000 + round,
                ));
            }
            bus.publish(make_change("sync:other", b"ignored", 1000 + round));
        }

        let ev = stream.recv().await;
        match ev {
            WatchEvent::Changed(batch) => {
                assert_eq!(batch.len(), 40, "2000 events across 40 keys must coalesce to 40");
                for item in batch {
                    assert_eq!(
                        item.record.value,
                        RecordValue::Scalar(ValueOrTombstone::Value(b"v_49".to_vec()))
                    );
                }
            }
            other => panic!("expected Changed batch, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn slow_consumer_receives_lagged_without_blocking_fast_consumer() {
        let bus = WatchBus::<TestPeer>::new(8);
        let mut slow = bus.subscribe(WatchFilter::All, Duration::ZERO);
        let mut fast = bus.subscribe(WatchFilter::All, Duration::ZERO);

        for i in 0..20u64 {
            bus.publish(make_change(&format!("crdt:k_{i}"), &[i as u8], i));
            // Fast consumer keeps up
            let ev = fast.recv().await;
            assert!(matches!(ev, WatchEvent::Changed(ref v) if v.len() == 1));
        }

        // Slow consumer must receive Lagged rather than blocking the bus
        let slow_ev = slow.recv().await;
        assert!(matches!(slow_ev, WatchEvent::Lagged { skipped } if skipped >= 12));
    }
}
