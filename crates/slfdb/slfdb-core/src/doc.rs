use crate::error::CodecError;

/// Validate a Yjs V1 binary update without mutating any local document.
pub fn validate_doc_update(bytes: &[u8]) -> Result<(), CodecError> {
    if bytes.is_empty() {
        return Err(CodecError::YOcto("empty y-octo update".into()));
    }
    y_octo::validate_update_v1(bytes).map_err(|e| CodecError::YOcto(e.to_string()))
}

/// Merge an incoming Yjs V1 update into an optional existing Yjs V1 document state.
/// Rejects malformed/truncated updates cleanly without panicking.
pub fn merge_doc_updates(base: Option<&[u8]>, incoming: &[u8]) -> Result<(Vec<u8>, bool), CodecError> {
    validate_doc_update(incoming)?;

    let mut doc = match base {
        Some(existing) if !existing.is_empty() => {
            y_octo::Doc::try_from_binary_v1(existing)
                .map_err(|e| CodecError::YOcto(format!("corrupt local doc: {e}")))?
        }
        _ => y_octo::Doc::new(),
    };

    let sv_before = doc.get_state_vector();
    let ds_before = doc.get_delete_sets();
    let had_base = base.is_some_and(|b| !b.is_empty());

    doc.apply_update_from_binary_v1(incoming)
        .map_err(|e| CodecError::YOcto(e.to_string()))?;

    let sv_after = doc.get_state_vector();
    let ds_after = doc.get_delete_sets();
    let changed = !had_base || sv_before != sv_after || ds_before != ds_after;

    let merged = doc
        .encode_update_v1()
        .map_err(|e| CodecError::YOcto(e.to_string()))?;
    Ok((merged, changed))
}

/// Extract the encoded Yjs V1 StateVector from a Yjs V1 document update.
pub fn encode_doc_state_vector(doc_bytes: &[u8]) -> Result<Vec<u8>, CodecError> {
    validate_doc_update(doc_bytes)?;
    y_octo::encode_state_vector_from_update_v1(doc_bytes)
        .map_err(|e| CodecError::YOcto(e.to_string()))
}

/// Compute a minimal Yjs V1 delta update given a local document state and a remote StateVector.
pub fn diff_doc_update(doc_bytes: &[u8], remote_sv: &[u8]) -> Result<Vec<u8>, CodecError> {
    validate_doc_update(doc_bytes)?;
    y_octo::diff_update_v1(doc_bytes, remote_sv).map_err(|e| CodecError::YOcto(e.to_string()))
}

/// Run GC and compact a Yjs V1 document into a clean snapshot update.
pub fn compact_doc_snapshot(doc_bytes: &[u8]) -> Result<Vec<u8>, CodecError> {
    validate_doc_update(doc_bytes)?;
    let doc = y_octo::Doc::try_from_binary_v1(doc_bytes)
        .map_err(|e| CodecError::YOcto(e.to_string()))?;
    doc.gc().map_err(|e| CodecError::YOcto(e.to_string()))?;
    doc.encode_update_v1()
        .map_err(|e| CodecError::YOcto(e.to_string()))
}

/// Compute a canonical BLAKE3 fingerprint for a Yjs V1 document based on its StateVector and DeleteSet
/// so that identical merged documents produce the same hash regardless of update arrival order.
pub fn doc_canonical_fingerprint(doc_bytes: &[u8]) -> [u8; 32] {
    let mut hasher = blake3::Hasher::new();
    if let Ok(sv) = encode_doc_state_vector(doc_bytes) {
        hasher.update(&(sv.len() as u32).to_be_bytes());
        hasher.update(&sv);
    }
    if let Ok(doc) = y_octo::Doc::try_from_binary_v1(doc_bytes) {
        let ds = doc.get_delete_sets();
        hasher.update(format!("{ds:?}").as_bytes());
    } else {
        hasher.update(doc_bytes);
    }
    *hasher.finalize().as_bytes()
}
