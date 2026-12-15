use std::fmt;

use serde::{Deserialize, Deserializer, Serialize, Serializer};

use crate::error::KeyError;

/// The five semantic key namespaces supported by slfdb.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum KeyPrefix {
    /// Collaborative Yjs-like CRDT document backed by y-octo.
    Docs,
    /// Optimistic CRDT KV entry (LWW / MV-Register).
    Crdt,
    /// Pessimistic atomic transaction KV entry (prefix-locked, conflict-free).
    Sync,
    /// Local-only persistent cache stored in redb, never synced.
    Locl,
    /// Local-only in-memory cache, never persisted or synced.
    Memo,
}

impl KeyPrefix {
    pub const ALL: [KeyPrefix; 5] = [
        KeyPrefix::Docs,
        KeyPrefix::Crdt,
        KeyPrefix::Sync,
        KeyPrefix::Locl,
        KeyPrefix::Memo,
    ];

    pub fn as_str(&self) -> &'static str {
        match self {
            KeyPrefix::Docs => "docs:",
            KeyPrefix::Crdt => "crdt:",
            KeyPrefix::Sync => "sync:",
            KeyPrefix::Locl => "locl:",
            KeyPrefix::Memo => "memo:",
        }
    }

    pub fn from_key_str(raw: &str) -> Option<Self> {
        if raw.starts_with("docs:") {
            Some(KeyPrefix::Docs)
        } else if raw.starts_with("crdt:") {
            Some(KeyPrefix::Crdt)
        } else if raw.starts_with("sync:") {
            Some(KeyPrefix::Sync)
        } else if raw.starts_with("locl:") {
            Some(KeyPrefix::Locl)
        } else if raw.starts_with("memo:") {
            Some(KeyPrefix::Memo)
        } else {
            None
        }
    }

    /// Whether entries with this prefix participate in network reconciliation and sync.
    pub fn is_synced(&self) -> bool {
        matches!(self, KeyPrefix::Docs | KeyPrefix::Crdt | KeyPrefix::Sync)
    }

    /// Whether entries with this prefix are persisted to redb.
    pub fn is_persistent(&self) -> bool {
        !matches!(self, KeyPrefix::Memo)
    }

    /// Whether entries with this prefix live exclusively in memory.
    pub fn is_memory_only(&self) -> bool {
        matches!(self, KeyPrefix::Memo)
    }
}

impl fmt::Display for KeyPrefix {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// A validated slfdb key carrying one of the five mandatory prefixes.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Key {
    raw: String,
    prefix: KeyPrefix,
}

impl Key {
    pub fn parse(raw: impl Into<String>) -> Result<Self, KeyError> {
        let raw = raw.into();
        let Some(prefix) = KeyPrefix::from_key_str(&raw) else {
            return Err(KeyError::InvalidPrefix(raw));
        };
        if raw.len() == prefix.as_str().len() {
            return Err(KeyError::EmptySuffix(raw));
        }
        Ok(Self { raw, prefix })
    }

    pub fn new(prefix: KeyPrefix, suffix: impl AsRef<str>) -> Result<Self, KeyError> {
        let suffix = suffix.as_ref();
        if suffix.is_empty() {
            return Err(KeyError::EmptySuffix(prefix.as_str().to_string()));
        }
        let mut raw = String::with_capacity(prefix.as_str().len() + suffix.len());
        raw.push_str(prefix.as_str());
        raw.push_str(suffix);
        Ok(Self { raw, prefix })
    }

    pub fn prefix(&self) -> KeyPrefix {
        self.prefix
    }

    pub fn as_str(&self) -> &str {
        &self.raw
    }

    pub fn suffix(&self) -> &str {
        &self.raw[self.prefix.as_str().len()..]
    }

    pub fn as_bytes(&self) -> &[u8] {
        self.raw.as_bytes()
    }

    pub fn is_synced(&self) -> bool {
        self.prefix.is_synced()
    }

    pub fn is_persistent(&self) -> bool {
        self.prefix.is_persistent()
    }

    pub fn is_memory_only(&self) -> bool {
        self.prefix.is_memory_only()
    }
}

impl fmt::Display for Key {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.raw)
    }
}

impl TryFrom<&str> for Key {
    type Error = KeyError;
    fn try_from(value: &str) -> Result<Self, Self::Error> {
        Key::parse(value)
    }
}

impl TryFrom<String> for Key {
    type Error = KeyError;
    fn try_from(value: String) -> Result<Self, Self::Error> {
        Key::parse(value)
    }
}

impl Serialize for Key {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&self.raw)
    }
}

impl<'de> Deserialize<'de> for Key {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let s = String::deserialize(deserializer)?;
        Key::parse(s).map_err(serde::de::Error::custom)
    }
}

/// Validated prefix filter used for watches and pessimistic prefix locks.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct KeyPrefixFilter {
    raw: String,
    prefix: KeyPrefix,
}

impl KeyPrefixFilter {
    pub fn parse(raw: impl Into<String>) -> Result<Self, KeyError> {
        let raw = raw.into();
        let Some(prefix) = KeyPrefix::from_key_str(&raw) else {
            return Err(KeyError::InvalidPrefixFilter(raw));
        };
        Ok(Self { raw, prefix })
    }

    pub fn as_str(&self) -> &str {
        &self.raw
    }

    pub fn prefix(&self) -> KeyPrefix {
        self.prefix
    }

    pub fn matches(&self, key: &Key) -> bool {
        key.as_str().starts_with(&self.raw)
    }

    /// Two key prefixes overlap iff one is a prefix of the other.
    pub fn overlaps(&self, other: &KeyPrefixFilter) -> bool {
        self.raw.starts_with(&other.raw) || other.raw.starts_with(&self.raw)
    }
}
