use std::collections::{HashMap, VecDeque};

use slfdb_core::{Changeset, KeyPrefix, KeyPrefixFilter, LockProposal, PeerId};
use tracing::debug;

use crate::error::SyncError;
use crate::net::PeerStatus;

/// Default maximum number of committed lock IDs retained for idempotent replay.
pub const DEFAULT_MAX_COMMITTED_LOCKS: usize = 4096;
/// Default TTL (ms) for committed lock IDs before eviction (5 minutes).
pub const DEFAULT_COMMITTED_LOCK_TTL_MS: u64 = 300_000;
/// Default maximum number of tracked peer statuses.
pub const DEFAULT_MAX_PEER_STATUSES: usize = 1024;
/// Default TTL (ms) for inactive peer status entries (1 hour).
pub const DEFAULT_PEER_STATUS_TTL_MS: u64 = 3_600_000;

/// Active lock lease held by a proposer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LockLease<P: PeerId> {
    pub proposal: LockProposal<P>,
    pub expires_at_ms: u64,
}

#[derive(Debug, Clone)]
struct HeldLock<P: PeerId> {
    proposal: LockProposal<P>,
    expires_at_ms: u64,
}

/// Decision returned by `LockCoordinator::evaluate_vote`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VoteDecision {
    pub granted: bool,
    pub current_fencing_token: u64,
    pub reason: String,
}

/// Pure state machine managing pessimistic prefix locks, online quorum math,
/// hash-based tie-breaking, TTL expiration, monotonic fencing tokens, and CatchingUp gating.
#[derive(Debug)]
pub struct LockCoordinator<P: PeerId> {
    local_peer: P,
    local_status: PeerStatus,
    /// Tracked peer statuses with last-updated timestamp (bounded by capacity & TTL).
    peer_statuses: HashMap<P, (PeerStatus, u64)>,
    max_peer_statuses: usize,
    peer_status_ttl_ms: u64,
    /// Highest committed or promised fencing token observed.
    max_committed_token: u64,
    max_seen_token: u64,
    /// Active tentative locks granted on this node keyed by `lock_id`.
    active_locks: HashMap<u64, HeldLock<P>>,
    /// Bounded set of lock IDs already committed (lock_id -> committed_at_ms) for idempotent replay.
    committed_locks: HashMap<u64, u64>,
    committed_order: VecDeque<u64>,
    max_committed_locks: usize,
    committed_lock_ttl_ms: u64,
}

impl<P: PeerId> LockCoordinator<P> {
    pub fn new(local_peer: P, initial_fencing_token: u64) -> Self {
        Self::with_limits(
            local_peer,
            initial_fencing_token,
            DEFAULT_MAX_COMMITTED_LOCKS,
            DEFAULT_COMMITTED_LOCK_TTL_MS,
            DEFAULT_MAX_PEER_STATUSES,
            DEFAULT_PEER_STATUS_TTL_MS,
        )
    }

    pub fn with_limits(
        local_peer: P,
        initial_fencing_token: u64,
        max_committed_locks: usize,
        committed_lock_ttl_ms: u64,
        max_peer_statuses: usize,
        peer_status_ttl_ms: u64,
    ) -> Self {
        Self {
            local_peer,
            local_status: PeerStatus::Online,
            peer_statuses: HashMap::new(),
            max_peer_statuses: max_peer_statuses.max(1),
            peer_status_ttl_ms,
            max_committed_token: initial_fencing_token,
            max_seen_token: initial_fencing_token,
            active_locks: HashMap::new(),
            committed_locks: HashMap::new(),
            committed_order: VecDeque::new(),
            max_committed_locks: max_committed_locks.max(1),
            committed_lock_ttl_ms,
        }
    }

    pub fn local_status(&self) -> PeerStatus {
        self.local_status
    }

    pub fn set_local_status(&mut self, status: PeerStatus) {
        self.local_status = status;
        if status != PeerStatus::Online {
            self.active_locks.clear();
        }
    }

    pub fn set_peer_status(&mut self, peer: P, status: PeerStatus) {
        self.set_peer_status_at(peer, status, 0);
    }

    pub fn set_peer_status_at(&mut self, peer: P, status: PeerStatus, now_ms: u64) {
        if !self.peer_statuses.contains_key(&peer) && self.peer_statuses.len() >= self.max_peer_statuses {
            if let Some(oldest_peer) = self
                .peer_statuses
                .iter()
                .min_by_key(|(_, (_, ts))| *ts)
                .map(|(p, _)| p.clone())
            {
                self.peer_statuses.remove(&oldest_peer);
            }
        }
        self.peer_statuses.insert(peer, (status, now_ms));
    }

    pub fn remove_peer_status(&mut self, peer: &P) -> bool {
        self.peer_statuses.remove(peer).is_some()
    }

    pub fn peer_status(&self, peer: &P) -> PeerStatus {
        if peer == &self.local_peer {
            return self.local_status;
        }
        self.peer_statuses
            .get(peer)
            .map(|(st, _)| *st)
            .unwrap_or(PeerStatus::Online)
    }

    pub fn peer_status_count(&self) -> usize {
        self.peer_statuses.len()
    }

    pub fn committed_lock_count(&self) -> usize {
        self.committed_locks.len()
    }

    pub fn max_committed_token(&self) -> u64 {
        self.max_committed_token
    }

    pub fn max_seen_token(&self) -> u64 {
        self.max_seen_token
    }

    pub fn observe_token(&mut self, token: u64) {
        if token > self.max_seen_token {
            self.max_seen_token = token;
        }
    }

    pub fn record_committed_token(&mut self, token: u64) {
        if token > self.max_committed_token {
            self.max_committed_token = token;
        }
        if token > self.max_seen_token {
            self.max_seen_token = token;
        }
    }

    /// Allocate the next strictly monotonic fencing token.
    pub fn next_fencing_token(&mut self) -> u64 {
        let next = self.max_seen_token.max(self.max_committed_token).saturating_add(1);
        self.max_seen_token = next;
        next
    }

    pub fn active_lock_count(&self) -> usize {
        self.active_locks.len()
    }

    /// Remove and return all active locks proposed by the local peer (used during graceful shutdown).
    pub fn take_local_held_locks(&mut self) -> Vec<LockProposal<P>> {
        let local_ids: Vec<u64> = self
            .active_locks
            .iter()
            .filter(|(_, h)| h.proposal.proposer == self.local_peer)
            .map(|(&id, _)| id)
            .collect();
        let mut proposals = Vec::with_capacity(local_ids.len());
        for id in local_ids {
            if let Some(held) = self.active_locks.remove(&id) {
                proposals.push(held.proposal);
            }
        }
        proposals
    }

    /// Purge expired active locks, expired committed lock IDs, and stale peer statuses as of `now_ms`.
    pub fn purge_expired(&mut self, now_ms: u64) -> usize {
        let before_active = self.active_locks.len();
        self.active_locks.retain(|_, h| h.expires_at_ms > now_ms);
        let dropped_active = before_active.saturating_sub(self.active_locks.len());

        if self.committed_lock_ttl_ms > 0 {
            self.committed_locks.retain(|_, ts| {
                *ts == 0 || now_ms.saturating_sub(*ts) < self.committed_lock_ttl_ms
            });
            while let Some(&front) = self.committed_order.front() {
                if !self.committed_locks.contains_key(&front) {
                    self.committed_order.pop_front();
                } else {
                    break;
                }
            }
        }

        if self.peer_status_ttl_ms > 0 {
            self.peer_statuses.retain(|_, (_, ts)| {
                *ts == 0 || now_ms.saturating_sub(*ts) < self.peer_status_ttl_ms
            });
        }

        dropped_active
    }

    /// Compute online voting peers (excluding `CatchingUp` and `Offline`) and required majority.
    /// Returns `(remote_voters, total_online_voters, quorum_needed)`.
    pub fn online_quorum(&self, connected_peers: &[P]) -> (Vec<P>, usize, usize) {
        let mut remote_voters = Vec::new();
        for p in connected_peers {
            if p == &self.local_peer {
                continue;
            }
            if self.peer_status(p) == PeerStatus::Online {
                remote_voters.push(p.clone());
            }
        }
        let local_count = usize::from(self.local_status == PeerStatus::Online);
        let total = local_count + remote_voters.len();
        let needed = (total / 2) + 1;
        (remote_voters, total, needed)
    }

    /// Evaluate an incoming (or local) `LockProposal<P>`.
    pub fn evaluate_vote(&mut self, proposal: &LockProposal<P>, now_ms: u64) -> VoteDecision {
        self.purge_expired(now_ms);

        if self.local_status != PeerStatus::Online {
            return VoteDecision {
                granted: false,
                current_fencing_token: self.max_seen_token,
                reason: "catching_up".into(),
            };
        }

        if proposal.prefix.prefix() != KeyPrefix::Sync {
            return VoteDecision {
                granted: false,
                current_fencing_token: self.max_seen_token,
                reason: "invalid_prefix".into(),
            };
        }

        if proposal.fencing_token <= self.max_committed_token {
            return VoteDecision {
                granted: false,
                current_fencing_token: self.max_committed_token,
                reason: format!(
                    "stale_fencing_token: {} <= {}",
                    proposal.fencing_token, self.max_committed_token
                ),
            };
        }

        // Check for overlapping active locks.
        let mut to_preempt = Vec::new();
        for (&existing_id, held) in &self.active_locks {
            if existing_id == proposal.lock_id && held.proposal.proposer == proposal.proposer {
                return VoteDecision {
                    granted: true,
                    current_fencing_token: self.max_seen_token,
                    reason: "already_granted".into(),
                };
            }
            if held.proposal.prefix.overlaps(&proposal.prefix) {
                let incoming_wins = proposal.fencing_token > held.proposal.fencing_token
                    || (proposal.fencing_token == held.proposal.fencing_token
                        && proposal.request_hash > held.proposal.request_hash);
                if incoming_wins {
                    to_preempt.push(existing_id);
                } else {
                    return VoteDecision {
                        granted: false,
                        current_fencing_token: self.max_seen_token.max(held.proposal.fencing_token),
                        reason: "lock_contention_lost_hash".into(),
                    };
                }
            }
        }

        for id in to_preempt {
            debug!(preempted_lock_id = id, winner_lock_id = proposal.lock_id, "preempting lower-priority overlapping lock");
            self.active_locks.remove(&id);
        }

        self.observe_token(proposal.fencing_token);
        let expires_at_ms = now_ms.saturating_add(proposal.ttl_ms);
        self.active_locks.insert(
            proposal.lock_id,
            HeldLock {
                proposal: proposal.clone(),
                expires_at_ms,
            },
        );

        VoteDecision {
            granted: true,
            current_fencing_token: self.max_seen_token,
            reason: "granted".into(),
        }
    }

    /// Validate whether a `Changeset<P>` is authorized to commit on this node at `now_ms`.
    pub fn validate_changeset_commit(
        &mut self,
        changeset: &Changeset<P>,
        now_ms: u64,
    ) -> Result<(), SyncError> {
        self.purge_expired(now_ms);

        if self.local_status != PeerStatus::Online {
            return Err(SyncError::CatchingUp);
        }

        if self.committed_locks.contains_key(&changeset.lock_id) {
            return Ok(());
        }

        if changeset.fencing_token <= self.max_committed_token {
            return Err(SyncError::LockContention {
                prefix: changeset.prefix.as_str().to_string(),
                reason: format!(
                    "stale fencing token {} <= {}",
                    changeset.fencing_token, self.max_committed_token
                ),
            });
        }

        if let Some(held) = self.active_locks.get(&changeset.lock_id) {
            if held.proposal.proposer != changeset.proposer
                || held.proposal.fencing_token != changeset.fencing_token
            {
                return Err(SyncError::LockContention {
                    prefix: changeset.prefix.as_str().to_string(),
                    reason: "lock identity mismatch".into(),
                });
            }
            if held.expires_at_ms <= now_ms {
                return Err(SyncError::LockExpired);
            }
            return Ok(());
        }

        for held in self.active_locks.values() {
            if held.proposal.prefix.overlaps(&changeset.prefix) {
                return Err(SyncError::LockContention {
                    prefix: changeset.prefix.as_str().to_string(),
                    reason: "overlapping active lock held by another proposer".into(),
                });
            }
        }

        Ok(())
    }

    /// Mark a lock as committed and release it (without timestamp; bounded by capacity).
    pub fn mark_committed(&mut self, lock_id: u64, fencing_token: u64) {
        self.mark_committed_at(lock_id, fencing_token, 0);
    }

    /// Mark a lock as committed at `now_ms` and enforce bounded capacity.
    pub fn mark_committed_at(&mut self, lock_id: u64, fencing_token: u64, now_ms: u64) {
        self.active_locks.remove(&lock_id);
        if self.committed_locks.insert(lock_id, now_ms).is_none() {
            self.committed_order.push_back(lock_id);
        }
        while self.committed_locks.len() > self.max_committed_locks {
            if let Some(oldest) = self.committed_order.pop_front() {
                self.committed_locks.remove(&oldest);
            } else {
                break;
            }
        }
        self.record_committed_token(fencing_token);
    }

    /// Release a lock explicitly (on abort or completion).
    pub fn release_lock(&mut self, lock_id: u64, proposer: &P) {
        if let Some(held) = self.active_locks.get(&lock_id) {
            if &held.proposal.proposer == proposer {
                self.active_locks.remove(&lock_id);
            }
        }
    }

    /// Verify that the local node still holds an unexpired local vote for `lease`.
    pub fn check_local_lease(&mut self, lease: &LockLease<P>, now_ms: u64) -> Result<(), SyncError> {
        self.purge_expired(now_ms);
        if now_ms >= lease.expires_at_ms {
            return Err(SyncError::LockExpired);
        }
        match self.active_locks.get(&lease.proposal.lock_id) {
            Some(held) if held.proposal.proposer == lease.proposal.proposer => Ok(()),
            _ => Err(SyncError::LockContention {
                prefix: lease.proposal.prefix.as_str().to_string(),
                reason: "local lease was preempted or expired".into(),
            }),
        }
    }

    /// Helper to validate that a prefix filter is eligible for pessimistic locking.
    pub fn validate_lock_prefix(prefix: &KeyPrefixFilter) -> Result<(), SyncError> {
        if prefix.prefix() != KeyPrefix::Sync {
            return Err(SyncError::LockContention {
                prefix: prefix.as_str().to_string(),
                reason: "pessimistic lock requires sync: prefix".into(),
            });
        }
        Ok(())
    }
}
