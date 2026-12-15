use std::fmt::Debug;
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};
use tracing::warn;
use uhlc::{ID, NTP64, Timestamp};

use crate::error::ClockError;
use crate::peer::{PeerId, peer_to_uhlc_id};

/// Default maximum tolerated future clock skew (10 minutes).
pub const DEFAULT_MAX_FUTURE_DRIFT: Duration = Duration::from_secs(600);

/// Injectable physical time source for deterministic testing and clock-skew simulation.
pub trait TimeSource: Send + Sync + Debug {
    fn now_duration(&self) -> Duration;

    fn now_unix_ms(&self) -> u64 {
        self.now_duration().as_millis() as u64
    }
}

/// Production time source backed by `SystemTime::now()`.
#[derive(Debug, Default)]
pub struct SystemTimeSource;

impl TimeSource for SystemTimeSource {
    fn now_duration(&self) -> Duration {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
    }
}

/// Wraps another time source with a mutable signed millisecond offset (for bad-clock tests).
#[derive(Debug)]
pub struct OffsetTimeSource {
    inner: Arc<dyn TimeSource>,
    offset_ms: AtomicI64,
}

impl OffsetTimeSource {
    pub fn new(inner: Arc<dyn TimeSource>, offset_ms: i64) -> Self {
        Self {
            inner,
            offset_ms: AtomicI64::new(offset_ms),
        }
    }

    pub fn set_offset_ms(&self, offset_ms: i64) {
        self.offset_ms.store(offset_ms, Ordering::SeqCst);
    }

    pub fn offset_ms(&self) -> i64 {
        self.offset_ms.load(Ordering::SeqCst)
    }
}

impl TimeSource for OffsetTimeSource {
    fn now_duration(&self) -> Duration {
        let base_ms = self.inner.now_unix_ms() as i128;
        let offset = self.offset_ms.load(Ordering::SeqCst) as i128;
        let adjusted = (base_ms + offset).max(0) as u64;
        Duration::from_millis(adjusted)
    }
}

/// Serializable Hybrid Logical Clock timestamp wrapping `uhlc::NTP64`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default, Serialize, Deserialize)]
pub struct HlcTimestamp {
    pub ntp64: u64,
}

impl HlcTimestamp {
    pub const ZERO: Self = Self { ntp64: 0 };

    pub fn from_ntp64(ntp: NTP64) -> Self {
        Self { ntp64: ntp.as_u64() }
    }

    pub fn to_ntp64(self) -> NTP64 {
        NTP64(self.ntp64)
    }

    pub fn from_duration(d: Duration) -> Self {
        Self::from_ntp64(NTP64::from(d))
    }

    pub fn from_unix_ms(ms: u64) -> Self {
        Self::from_duration(Duration::from_millis(ms))
    }

    /// Construct a timestamp from explicit physical milliseconds and logical counter (useful for tie-break tests).
    pub fn from_parts(physical_ms: u64, logical: u16) -> Self {
        let base = NTP64::from(Duration::from_millis(physical_ms)).as_u64();
        let masked = (base & !0xFFFF) | (logical as u64);
        Self { ntp64: masked }
    }

    pub fn to_unix_ms(self) -> u64 {
        self.to_ntp64().to_duration().as_millis() as u64
    }

    pub fn to_uhlc_timestamp(self, id: ID) -> Timestamp {
        Timestamp::new(self.to_ntp64(), id)
    }
}

/// Per-node HLC generator with injectable `TimeSource` and 10-minute future-clock protection.
#[derive(Debug)]
pub struct HlcClock<P: PeerId> {
    peer_id: P,
    uhlc_id: ID,
    time_source: Arc<dyn TimeSource>,
    max_future_drift: Duration,
    last_ntp64: Mutex<u64>,
}

impl<P: PeerId> HlcClock<P> {
    pub fn new(peer_id: P, time_source: Arc<dyn TimeSource>) -> Self {
        Self::with_max_future_drift(peer_id, time_source, DEFAULT_MAX_FUTURE_DRIFT)
    }

    pub fn with_max_future_drift(
        peer_id: P,
        time_source: Arc<dyn TimeSource>,
        max_future_drift: Duration,
    ) -> Self {
        Self::with_initial_hlc(peer_id, time_source, max_future_drift, HlcTimestamp::ZERO)
    }

    /// Construct an HLC clock pre-seeded with a persisted monotonic HLC watermark.
    pub fn with_initial_hlc(
        peer_id: P,
        time_source: Arc<dyn TimeSource>,
        max_future_drift: Duration,
        initial_hlc: HlcTimestamp,
    ) -> Self {
        let uhlc_id = peer_to_uhlc_id(&peer_id);
        Self {
            peer_id,
            uhlc_id,
            time_source,
            max_future_drift,
            last_ntp64: Mutex::new(initial_hlc.ntp64),
        }
    }

    /// Monotonically advance the internal HLC watermark (e.g., on restart recovery from disk).
    pub fn seed_watermark(&self, watermark: HlcTimestamp) -> HlcTimestamp {
        let mut last = self.last_ntp64.lock().unwrap_or_else(|e| e.into_inner());
        if watermark.ntp64 > *last {
            *last = watermark.ntp64;
        }
        HlcTimestamp { ntp64: *last }
    }

    /// Read the highest HLC timestamp generated or observed by this clock.
    pub fn last_hlc(&self) -> HlcTimestamp {
        let last = self.last_ntp64.lock().unwrap_or_else(|e| e.into_inner());
        HlcTimestamp { ntp64: *last }
    }

    pub fn peer_id(&self) -> &P {
        &self.peer_id
    }

    pub fn uhlc_id(&self) -> ID {
        self.uhlc_id
    }

    pub fn time_source(&self) -> &Arc<dyn TimeSource> {
        &self.time_source
    }

    pub fn max_future_drift(&self) -> Duration {
        self.max_future_drift
    }

    pub fn local_now_ms(&self) -> u64 {
        self.time_source.now_unix_ms()
    }

    /// Generate a strictly monotonic local HLC timestamp.
    pub fn now(&self) -> HlcTimestamp {
        let phys = NTP64::from(self.time_source.now_duration()).as_u64();
        let mut last = self.last_ntp64.lock().unwrap_or_else(|e| e.into_inner());
        let next = if phys > *last { phys } else { last.saturating_add(1) };
        *last = next;
        HlcTimestamp { ntp64: next }
    }

    /// Validate whether an incoming remote timestamp is within the allowed future drift.
    pub fn check_future_drift(&self, incoming: HlcTimestamp) -> Result<(), ClockError> {
        let local_dur = self.time_source.now_duration();
        let incoming_dur = incoming.to_ntp64().to_duration();
        let max_allowed = local_dur.saturating_add(self.max_future_drift);
        if incoming_dur > max_allowed {
            let incoming_ms = incoming_dur.as_millis() as u64;
            let local_ms = local_dur.as_millis() as u64;
            let max_drift_ms = self.max_future_drift.as_millis() as u64;
            warn!(
                peer = ?self.peer_id,
                incoming_ms,
                local_ms,
                max_drift_ms,
                "rejected incoming HLC timestamp exceeding future drift guard"
            );
            return Err(ClockError::FutureDriftExceeded {
                incoming_ms,
                local_ms,
                max_drift_ms,
            });
        }
        Ok(())
    }

    /// Validate and advance the local HLC using a remote timestamp.
    pub fn update_with_remote(&self, incoming: HlcTimestamp) -> Result<HlcTimestamp, ClockError> {
        self.check_future_drift(incoming)?;
        let phys = NTP64::from(self.time_source.now_duration()).as_u64();
        let mut last = self.last_ntp64.lock().unwrap_or_else(|e| e.into_inner());
        let candidate = phys.max(incoming.ntp64);
        let next = if candidate > *last {
            candidate
        } else {
            last.saturating_add(1)
        };
        *last = next;
        Ok(HlcTimestamp { ntp64: next })
    }
}
