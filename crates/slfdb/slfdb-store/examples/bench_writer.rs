use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use slfdb_core::{HlcClock, Key, PeerId, PeerIdDecodeError, SystemTimeSource};
use slfdb_store::KvStore;
use tokio::sync::Barrier;

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
struct BenchPeer(u64, [u8; 8]);

impl BenchPeer {
    fn new(v: u64) -> Self {
        Self(v, v.to_be_bytes())
    }
}

impl PeerId for BenchPeer {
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

struct TempDbFile(PathBuf);

impl TempDbFile {
    fn new(tag: &str) -> Self {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let path = std::env::temp_dir().join(format!(
            "slfdb_bench_{}_{}_{}.redb",
            tag,
            std::process::id(),
            nanos
        ));
        Self(path)
    }
}

impl Drop for TempDbFile {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

fn percentile(sorted: &[Duration], p: f64) -> Duration {
    if sorted.is_empty() {
        return Duration::ZERO;
    }
    let idx = ((sorted.len() as f64 - 1.0) * p).round() as usize;
    sorted[idx.min(sorted.len() - 1)]
}

async fn run_case(concurrency: usize, ops_per_task: usize) {
    let total_ops = concurrency * ops_per_task;
    let tmp = TempDbFile::new(&format!("c{concurrency}"));
    let clock = Arc::new(HlcClock::new(BenchPeer::new(1), Arc::new(SystemTimeSource)));
    let store = KvStore::open_file(&tmp.0, clock).expect("open_file failed");

    // Warmup 1 write
    {
        let mut txn = store.begin_optimistic();
        txn.put_crdt_lww(Key::parse("crdt:warmup").unwrap(), b"ok".to_vec())
            .unwrap();
        txn.commit().await.unwrap();
    }

    let stats_before = store.writer_stats();
    let barrier = Arc::new(Barrier::new(concurrency));
    let start_all = Instant::now();

    let mut handles = Vec::with_capacity(concurrency);
    for worker_id in 0..concurrency {
        let store = store.clone();
        let barrier = Arc::clone(&barrier);
        handles.push(tokio::spawn(async move {
            let mut latencies = Vec::with_capacity(ops_per_task);
            let payload = vec![0x5Au8; 128];
            barrier.wait().await;
            for seq in 0..ops_per_task {
                let key = Key::parse(format!("crdt:w{worker_id}_k{seq}")).unwrap();
                let t0 = Instant::now();
                let mut txn = store.begin_optimistic();
                txn.put_crdt_lww(key, payload.clone()).unwrap();
                txn.commit().await.unwrap();
                latencies.push(t0.elapsed());
            }
            latencies
        }));
    }

    let mut all_latencies = Vec::with_capacity(total_ops);
    for h in handles {
        all_latencies.extend(h.await.unwrap());
    }
    let total_elapsed = start_all.elapsed();

    all_latencies.sort_unstable();
    let sum_ns: u128 = all_latencies.iter().map(|d| d.as_nanos()).sum();
    let avg_ms = (sum_ns as f64 / all_latencies.len() as f64) / 1_000_000.0;
    let p50_ms = percentile(&all_latencies, 0.50).as_secs_f64() * 1000.0;
    let p99_ms = percentile(&all_latencies, 0.99).as_secs_f64() * 1000.0;
    let ops_per_sec = total_ops as f64 / total_elapsed.as_secs_f64();
    let stats_after = store.writer_stats();
    let batches = stats_after.batches_committed.saturating_sub(stats_before.batches_committed);
    let cmds = stats_after.commands_committed.saturating_sub(stats_before.commands_committed);
    let avg_batch = if batches == 0 { 0.0 } else { cmds as f64 / batches as f64 };

    println!(
        "concurrency={concurrency:<3} total_ops={total_ops:<4} total_ms={:<8.2} throughput_ops_s={:<9.1} avg_ms={:<7.3} p50_ms={:<7.3} p99_ms={:<7.3} avg_batch={:<6.2} batches={batches} max_batch={}",
        total_elapsed.as_secs_f64() * 1000.0,
        ops_per_sec,
        avg_ms,
        p50_ms,
        p99_ms,
        avg_batch,
        stats_after.max_batch_size,
    );
}

#[tokio::main(flavor = "multi_thread", worker_threads = 4)]
async fn main() {
    println!("=== slfdb-store file-backed concurrent write benchmark ===");
    for (concurrency, ops_per_task) in [(1, 100), (8, 40), (32, 20), (128, 10)] {
        run_case(concurrency, ops_per_task).await;
    }
}
