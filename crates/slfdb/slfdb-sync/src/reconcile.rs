use std::collections::HashMap;

use slfdb_core::{Key, PeerId, StoredRecord};
use slfdb_store::{KvStore, RangeFingerprint};

use crate::error::SyncError;
use crate::wire::{RangeReplyKind, RangeSubFp, WireRecord};

/// Summary of a reconciliation run with one peer.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ReconcileSummary {
    pub rounds: usize,
    pub records_sent: usize,
    pub records_received: usize,
    pub batches_sent: usize,
    pub batches_received: usize,
    pub bytes_sent: usize,
}

/// Tracks resumable progress for a peer across transient disconnects (B3/B4).
#[derive(Debug, Default, Clone)]
pub struct PeerResumeState {
    /// Sub-ranges already confirmed converged with their local fingerprint at convergence time.
    pub converged: HashMap<(Option<String>, Option<String>), RangeFingerprint>,
    /// Next unconfirmed pull cursor for a given range.
    pub pull_cursors: HashMap<(Option<String>, Option<String>), u32>,
}

/// Pure range-based XOR BLAKE3 set reconciler parameterized over generic `P: PeerId`.
#[derive(Debug, Clone)]
pub struct Reconciler<P: PeerId> {
    split_threshold: usize,
    split_fanout: usize,
    batch_size: usize,
    _marker: std::marker::PhantomData<P>,
}

impl<P: PeerId> Reconciler<P> {
    pub fn new(split_threshold: usize, batch_size: usize) -> Self {
        Self {
            split_threshold: split_threshold.max(2),
            split_fanout: 2,
            batch_size: batch_size.max(1),
            _marker: std::marker::PhantomData,
        }
    }

    pub fn split_threshold(&self) -> usize {
        self.split_threshold
    }

    pub fn batch_size(&self) -> usize {
        self.batch_size
    }

    /// Handle an incoming `RangeCheckReq` against local `KvStore`.
    pub fn handle_range_check(
        &self,
        store: &KvStore<P>,
        start: Option<&str>,
        end: Option<&str>,
        remote_fp: RangeFingerprint,
        resume_cursor: u32,
        batch_id: u64,
    ) -> Result<RangeReplyKind, SyncError> {
        let rtxn = store.begin_read()?;
        let local_fp = rtxn.range_fingerprint(start, end)?;
        if local_fp == remote_fp {
            return Ok(RangeReplyKind::Match);
        }

        let keys = rtxn.synced_keys_in_range(start, end)?;
        if keys.len() <= self.split_threshold || keys.len() < 2 {
            let records = rtxn.scan_synced_range(start, end)?;
            return Ok(self.slice_records_batch(batch_id, resume_cursor, &records));
        }

        // Partition keys into `split_fanout` contiguous sub-ranges.
        let fanout = self.split_fanout.min(keys.len());
        let mut boundaries: Vec<Option<String>> = Vec::with_capacity(fanout + 1);
        boundaries.push(start.map(|s| s.to_string()));
        for i in 1..fanout {
            let idx = (keys.len() * i) / fanout;
            boundaries.push(Some(keys[idx].clone()));
        }
        boundaries.push(end.map(|s| s.to_string()));

        let mut sub_fps = Vec::with_capacity(fanout);
        for w in boundaries.windows(2) {
            let s = w[0].as_deref();
            let e = w[1].as_deref();
            let fp = rtxn.range_fingerprint(s, e)?;
            sub_fps.push(RangeSubFp {
                start: w[0].clone(),
                end: w[1].clone(),
                fingerprint: fp,
            });
        }
        Ok(RangeReplyKind::Split(sub_fps))
    }

    /// Slice a set of records into a resumable batch reply at `cursor`.
    pub fn slice_records_batch(
        &self,
        batch_id: u64,
        cursor: u32,
        records: &[StoredRecord<P>],
    ) -> RangeReplyKind {
        if records.is_empty() {
            return RangeReplyKind::Records {
                batch_id,
                cursor: 0,
                total_batches: 1,
                records: Vec::new(),
            };
        }
        let total_batches = ((records.len() + self.batch_size - 1) / self.batch_size) as u32;
        let start_idx = (cursor as usize).saturating_mul(self.batch_size);
        let slice = if start_idx >= records.len() {
            &[]
        } else {
            let end_idx = (start_idx + self.batch_size).min(records.len());
            &records[start_idx..end_idx]
        };
        RangeReplyKind::Records {
            batch_id,
            cursor,
            total_batches,
            records: slice.iter().map(WireRecord::from_stored).collect(),
        }
    }

    /// Filter out non-synced records and return local records in `(start, end)`.
    pub fn local_records_in_range(
        &self,
        store: &KvStore<P>,
        start: Option<&str>,
        end: Option<&str>,
    ) -> Result<Vec<StoredRecord<P>>, SyncError> {
        let rtxn = store.begin_read()?;
        let recs = rtxn.scan_synced_range(start, end)?;
        debug_assert!(recs.iter().all(|r| r.key.is_synced()));
        Ok(recs)
    }

    /// Convert a slice of local `StoredRecord`s into `WireRecord` batches.
    pub fn chunk_wire_records(&self, records: &[StoredRecord<P>]) -> Vec<Vec<WireRecord>> {
        if records.is_empty() {
            return Vec::new();
        }
        records
            .chunks(self.batch_size)
            .map(|c| c.iter().map(WireRecord::from_stored).collect())
            .collect()
    }

    /// Decode wire records into `StoredRecord<P>`, rejecting non-synced keys.
    pub fn decode_wire_records(
        &self,
        records: &[WireRecord],
    ) -> Result<Vec<StoredRecord<P>>, SyncError> {
        let mut out = Vec::with_capacity(records.len());
        for wr in records {
            let rec = wr.to_stored::<P>()?;
            if !rec.key.is_synced() {
                return Err(SyncError::InvalidFrame(format!(
                    "received non-synced key '{}' over wire",
                    rec.key
                )));
            }
            out.push(rec);
        }
        Ok(out)
    }

    /// Compute which local keys in `range` differ from what remote sent (so we only push diffs).
    pub fn compute_push_diff(
        &self,
        local: &[StoredRecord<P>],
        remote_seen: &HashMap<Key, WireRecord>,
    ) -> Vec<StoredRecord<P>> {
        let mut to_push = Vec::new();
        for rec in local {
            let wire_local = WireRecord::from_stored(rec);
            match remote_seen.get(&rec.key) {
                Some(remote_wr) if remote_wr == &wire_local => {}
                _ => to_push.push(rec.clone()),
            }
        }
        to_push
    }
}
