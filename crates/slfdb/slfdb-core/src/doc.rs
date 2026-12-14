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

/// Compute a canonical, version-stable BLAKE3 fingerprint for a Yjs V1 document based on its
/// sorted StateVector and sorted DeleteSet clock ranges (never relying on Rust `Debug` output),
/// so identical merged documents produce the same hash regardless of update arrival order or
/// `HashMap` iteration order.
pub fn doc_canonical_fingerprint(doc_bytes: &[u8]) -> [u8; 32] {
    let mut hasher = blake3::Hasher::new();
    if let Ok(doc) = y_octo::Doc::try_from_binary_v1(doc_bytes) {
        hasher.update(b"slfdb-doc-fp-v1");

        // Deterministic StateVector encoding: sorted by client id ascending.
        let sv = doc.get_state_vector();
        let mut sv_entries: Vec<(u64, u64)> = sv.iter().map(|(&c, &clk)| (c, clk)).collect();
        sv_entries.sort_unstable_by_key(|(c, _)| *c);
        hasher.update(&(sv_entries.len() as u64).to_be_bytes());
        for (client, clock) in sv_entries {
            hasher.update(&client.to_be_bytes());
            hasher.update(&clock.to_be_bytes());
        }

        // Deterministic DeleteSet encoding: sorted by client id ascending, then canonical ranges.
        let ds = doc.get_delete_sets();
        let mut ds_entries: Vec<(u64, Vec<(u64, u64)>)> = ds
            .iter()
            .filter(|(_, ranges)| !ranges.is_empty())
            .map(|(&client, ranges)| {
                let mut rs: Vec<(u64, u64)> = ranges.into_iter().map(|r| (r.start, r.end)).collect();
                rs.sort_unstable();
                (client, rs)
            })
            .collect();
        ds_entries.sort_unstable_by_key(|(c, _)| *c);
        hasher.update(&(ds_entries.len() as u64).to_be_bytes());
        for (client, ranges) in ds_entries {
            hasher.update(&client.to_be_bytes());
            hasher.update(&(ranges.len() as u64).to_be_bytes());
            for (start, end) in ranges {
                hasher.update(&start.to_be_bytes());
                hasher.update(&end.to_be_bytes());
            }
        }
    } else {
        hasher.update(b"slfdb-doc-raw-v1");
        hasher.update(doc_bytes);
    }
    *hasher.finalize().as_bytes()
}
