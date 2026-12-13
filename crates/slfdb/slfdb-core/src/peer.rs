use std::cmp::Ordering;
use std::fmt::Debug;
use std::hash::Hash;

use crate::error::PeerIdDecodeError;

/// Generic peer identifier decoupled from any concrete networking stack (e.g. iroh).
pub trait PeerId: Clone + Eq + Ord + Hash + Debug + Send + Sync + 'static {
    /// Deterministic byte representation used for HLC tie-breaking, lock hash ordering, and wire encoding.
    fn as_canonical_bytes(&self) -> &[u8];

    /// Reconstruct a peer identifier from its canonical byte representation.
    fn from_canonical_bytes(bytes: &[u8]) -> Result<Self, PeerIdDecodeError>;
}

/// Deterministic comparison using canonical bytes.
pub fn compare_peer_canonical<P: PeerId>(a: &P, b: &P) -> Ordering {
    a.as_canonical_bytes().cmp(b.as_canonical_bytes())
}

/// Derive a non-zero 16-byte `uhlc::ID` deterministically from any `PeerId`.
pub fn peer_to_uhlc_id<P: PeerId>(peer: &P) -> uhlc::ID {
    let hash = blake3::hash(peer.as_canonical_bytes());
    let mut bytes = [0u8; 16];
    bytes.copy_from_slice(&hash.as_bytes()[..16]);
    if bytes.iter().all(|&b| b == 0) {
        bytes[0] = 1;
    }
    uhlc::ID::try_from(bytes.as_slice()).expect("non-zero 16-byte slice is always a valid uhlc::ID")
}
