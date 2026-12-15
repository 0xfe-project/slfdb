use serde::{Deserialize, Serialize};
use slfdb_core::{
    CodecError, HlcTimestamp, Key, MvRegisterState, MvSibling, PeerId, RecordMeta, RecordValue,
    StoredRecord, ValueOrTombstone, VersionVector, doc_canonical_fingerprint,
};

use crate::error::StoreError;

#[derive(Debug, Clone, Serialize, Deserialize)]
struct PersistedMvSibling {
    value: ValueOrTombstone,
    hlc: HlcTimestamp,
    author_bytes: Vec<u8>,
    version: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct PersistedMvRegister {
    siblings: Vec<PersistedMvSibling>,
    context: VersionVector,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
enum PersistedValue {
    Scalar(ValueOrTombstone),
    MvRegister(PersistedMvRegister),
    Doc(Vec<u8>),
    DocTombstone,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct PersistedRecord {
    value: PersistedValue,
    hlc: HlcTimestamp,
    author_bytes: Vec<u8>,
    updated_at_local_ms: u64,
    fencing_token: Option<u64>,
}

pub(crate) fn encode_record<P: PeerId>(record: &StoredRecord<P>) -> Result<Vec<u8>, StoreError> {
    let value = match &record.value {
        RecordValue::Scalar(v) => PersistedValue::Scalar(v.clone()),
        RecordValue::Doc(bytes) => PersistedValue::Doc(bytes.clone()),
        RecordValue::DocTombstone => PersistedValue::DocTombstone,
        RecordValue::MvRegister(mv) => PersistedValue::MvRegister(PersistedMvRegister {
            siblings: mv
                .siblings
                .iter()
                .map(|s| PersistedMvSibling {
                    value: s.value.clone(),
                    hlc: s.hlc,
                    author_bytes: s.author_id.as_canonical_bytes().to_vec(),
                    version: s.version,
                })
                .collect(),
            context: mv.context.clone(),
        }),
    };
    let persisted = PersistedRecord {
        value,
        hlc: record.meta.hlc,
        author_bytes: record.meta.author_id.as_canonical_bytes().to_vec(),
        updated_at_local_ms: record.meta.updated_at_local_ms,
        fencing_token: record.meta.fencing_token,
    };
    postcard::to_allocvec(&persisted)
        .map_err(|e| StoreError::Codec(CodecError::Serialization(e.to_string())))
}

pub(crate) fn decode_record<P: PeerId>(key_str: &str, bytes: &[u8]) -> Result<StoredRecord<P>, StoreError> {
    let key = Key::parse(key_str)?;
    let persisted: PersistedRecord = postcard::from_bytes(bytes)
        .map_err(|e| StoreError::Codec(CodecError::Serialization(e.to_string())))?;
    let author_id = P::from_canonical_bytes(&persisted.author_bytes)?;
    let value = match persisted.value {
        PersistedValue::Scalar(v) => RecordValue::Scalar(v),
        PersistedValue::Doc(b) => RecordValue::Doc(b),
        PersistedValue::DocTombstone => RecordValue::DocTombstone,
        PersistedValue::MvRegister(mv) => {
            let mut siblings = Vec::with_capacity(mv.siblings.len());
            for s in mv.siblings {
                siblings.push(MvSibling {
                    value: s.value,
                    hlc: s.hlc,
                    author_id: P::from_canonical_bytes(&s.author_bytes)?,
                    version: s.version,
                });
            }
            RecordValue::MvRegister(MvRegisterState {
                siblings,
                context: mv.context,
            })
        }
    };
    Ok(StoredRecord {
        key,
        value,
        meta: RecordMeta {
            hlc: persisted.hlc,
            author_id,
            updated_at_local_ms: persisted.updated_at_local_ms,
            fencing_token: persisted.fencing_token,
        },
    })
}

/// Compute a deterministic BLAKE3 fingerprint for one synced record.
/// For `docs:` entries, uses the canonical Yjs StateVector + delete state so merge order never alters the hash.
pub fn record_fingerprint<P: PeerId>(record: &StoredRecord<P>) -> [u8; 32] {
    let mut hasher = blake3::Hasher::new();
    hasher.update(record.key.as_bytes());
    hasher.update(&[0]);
    match &record.value {
        RecordValue::Scalar(ValueOrTombstone::Value(v)) => {
            hasher.update(&[1]);
            hasher.update(v);
            hasher.update(&record.meta.hlc.ntp64.to_be_bytes());
            hasher.update(record.meta.author_id.as_canonical_bytes());
            if let Some(tok) = record.meta.fencing_token {
                hasher.update(&tok.to_be_bytes());
            }
        }
        RecordValue::Scalar(ValueOrTombstone::Tombstone) => {
            hasher.update(&[2]);
            hasher.update(&record.meta.hlc.ntp64.to_be_bytes());
            hasher.update(record.meta.author_id.as_canonical_bytes());
            if let Some(tok) = record.meta.fencing_token {
                hasher.update(&tok.to_be_bytes());
            }
        }
        RecordValue::MvRegister(mv) => {
            hasher.update(&[3]);
            let mut canon = mv.clone();
            canon.canonicalize();
            for s in &canon.siblings {
                hasher.update(&s.hlc.ntp64.to_be_bytes());
                hasher.update(s.author_id.as_canonical_bytes());
                hasher.update(&s.version.to_be_bytes());
                match &s.value {
                    ValueOrTombstone::Value(v) => {
                        hasher.update(&[1]);
                        hasher.update(v);
                    }
                    ValueOrTombstone::Tombstone => {
                        hasher.update(&[2]);
                    }
                }
            }
            for (k, v) in &canon.context.clocks {
                hasher.update(&(k.len() as u32).to_be_bytes());
                hasher.update(k);
                hasher.update(&v.to_be_bytes());
            }
        }
        RecordValue::Doc(bytes) => {
            hasher.update(&[4]);
            hasher.update(&doc_canonical_fingerprint(bytes));
        }
        RecordValue::DocTombstone => {
            hasher.update(&[5]);
            hasher.update(&record.meta.hlc.ntp64.to_be_bytes());
            hasher.update(record.meta.author_id.as_canonical_bytes());
        }
    }
    *hasher.finalize().as_bytes()
}
