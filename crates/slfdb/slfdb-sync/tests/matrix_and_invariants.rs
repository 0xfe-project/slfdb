//! Matrix scenarios (M01..M10), full 4x4x3 (48-cell) Cartesian matrix, and
//! Section 7 global invariants (1..7) for slfdb.

mod sim;

use std::collections::BTreeMap;
use std::time::Duration;

use sim::{
    DiskProfile, EnvProfile, LinkProfile, NetProfile, Seed, SimCluster, SimPeer, TestPeerBytes,
    TestPeerU64, TestPeerVar, fast_sim_config, hex_hash, live_bytes, make_yocto_doc_update,
    put_crdt,
};
use slfdb_core::{Key, KeyPrefixFilter, RecordValue};
use slfdb_sync::PeerStatus;
use slfdb_watch::{WatchEvent, WatchFilter};

/// Run a standardized multi-prefix workload (docs:, crdt:, sync:, locl:, memo:) on a cluster,
/// exercise watch consistency (INV-5), heal faults, and verify all global invariants (INV-1..6).
async fn run_matrix_scenario<P: SimPeer>(
    label: &str,
    seed: Seed,
    profiles: &[EnvProfile],
    include_pessimistic: bool,
) -> [u8; 32] {
    let mut cfg = fast_sim_config();
    cfg.max_retries = 8;
    let mut cluster = SimCluster::<P>::new(seed, profiles, cfg);
    let mut rng = seed.stream(label);

    // Attach active Watch subscriber on node 0 for INV-5 (Watch final-state consistency).
    let mut watch0 = cluster.node(0).watch.subscribe(
        WatchFilter::Prefix(KeyPrefixFilter::parse("crdt:m_").unwrap()),
        Duration::from_millis(20),
    );

    // 1. Write locl: and memo: on every node (must never leak over wire; memo: never on disk).
    for i in 0..profiles.len() {
        let _ = cluster.node(i).store.put_memo_sync(
            Key::parse(format!("memo:n{i}")).unwrap(),
            format!("ephemeral_{i}").into_bytes(),
        );
        let mut locl = cluster.node(i).store.begin_optimistic();
        let _ = locl.put_local(
            Key::parse(format!("locl:n{i}")).unwrap(),
            format!("local_only_{i}").into_bytes(),
        );
        let _ = locl.commit().await;
    }

    // 2. Write docs: and crdt: records across nodes under active fault profiles.
    for round in 0..3usize {
        for i in 0..profiles.len() {
            let key_idx = rng.gen_range_usize(0, 3);
            let val = format!("{label}_r{round}_n{i}");
            let _ = put_crdt(
                &cluster.node(i).store,
                &format!("crdt:m_{key_idx}"),
                val.as_bytes(),
            )
            .await;

            let doc_upd = make_yocto_doc_update(
                ((i * 10 + round + 1) as u64),
                &format!("d{i}_{round} "),
                Some((&format!("k{i}_{round}"), &format!("v{round}"))),
            );
            let mut opt = cluster.node(i).store.begin_optimistic();
            let _ = opt.apply_doc_update(Key::parse("docs:shared").unwrap(), doc_upd);
            let _ = opt.commit().await;
        }
        tokio::time::sleep(Duration::from_millis(60)).await;
    }

    // 3. Partial reconciliation while faults (N1..N4, B1..B4, D1..D3) are active.
    if profiles.len() >= 2 {
        let _ = cluster.node(0).engine.reconcile_all_online().await;
        tokio::time::sleep(Duration::from_millis(120)).await;
    }

    // 4. Exercise pessimistic lock + atomic Changeset when requested.
    if include_pessimistic {
        let p_res = cluster
            .node(0)
            .engine
            .run_pessimistic_txn(
                KeyPrefixFilter::parse("sync:m_").unwrap(),
                Duration::from_secs(15),
                |txn| {
                    txn.set(Key::parse("sync:m_1").unwrap(), b"pess_ok_1".to_vec())?;
                    txn.set(Key::parse("sync:m_2").unwrap(), b"pess_ok_2".to_vec())?;
                    Ok(())
                },
            )
            .await;
        if let Ok(cs) = p_res {
            cluster.committed_changesets.push(cs);
        }
    }

    // 5. Heal faults (lift partitions/flapping, expand full disks) and converge.
    let hash = cluster
        .heal_and_converge(10)
        .await
        .unwrap_or_else(|diag| panic!("scenario {label} failed to converge:
{diag}"));

    // 6. Verify INV-5: drain watch0 and compare final view against ReadTxn snapshot.
    let mut watch_view: BTreeMap<String, Vec<u8>> = BTreeMap::new();
    let mut lagged = false;
    loop {
        match tokio::time::timeout(Duration::from_millis(50), watch0.recv()).await {
            Ok(WatchEvent::Changed(batch)) => {
                for ch in batch {
                    if let Some(v) = live_bytes(&ch.record) {
                        watch_view.insert(ch.key.as_str().to_string(), v.to_vec());
                    }
                }
            }
            Ok(WatchEvent::Lagged { .. }) => {
                lagged = true;
            }
            _ => break,
        }
    }
    if !lagged {
        let snap = cluster
            .node(0)
            .store
            .begin_read()
            .unwrap()
            .scan_prefix(&KeyPrefixFilter::parse("crdt:m_").unwrap())
            .unwrap();
        let mut snap_view: BTreeMap<String, Vec<u8>> = BTreeMap::new();
        for rec in snap {
            if let Some(v) = live_bytes(&rec) {
                snap_view.insert(rec.key.as_str().to_string(), v.to_vec());
            }
        }
        assert_eq!(
            watch_view, snap_view,
            "INV-5 (Watch Final-State Consistency) violated in {label}"
        );
    }

    // 7. Verify INV-1..4 and INV-6.
    let verified_hash = cluster
        .verify_global_invariants()
        .await
        .unwrap_or_else(|diag| panic!("scenario {label} violated invariant:
{diag}"));
    assert_eq!(hash, verified_hash);

    verified_hash
}

// ============================================================================
// Section 4: Core Matrix Scenarios M01..M10
// ============================================================================

#[tokio::test(start_paused = true)]
async fn m01_baseline_clear() {
    let p = EnvProfile::new(NetProfile::N1, LinkProfile::B1, DiskProfile::D1);
    run_matrix_scenario::<TestPeerU64>("M01", Seed::from_env_or(0x4001), &[p, p, p], true).await;
}

#[tokio::test(start_paused = true)]
async fn m02_normal_mobile_net() {
    let p = EnvProfile::new(NetProfile::N2, LinkProfile::B2, DiskProfile::D1);
    run_matrix_scenario::<TestPeerBytes>("M02", Seed::from_env_or(0x4002), &[p, p, p], true).await;
}

#[tokio::test(start_paused = true)]
async fn m03_elevator_flap() {
    let p = EnvProfile::new(NetProfile::N3, LinkProfile::B3, DiskProfile::D1);
    run_matrix_scenario::<TestPeerVar>("M03", Seed::from_env_or(0x4003), &[p, p, p], true).await;
}

#[tokio::test(start_paused = true)]
async fn m04_hell_weak_net() {
    let p = EnvProfile::new(NetProfile::N4, LinkProfile::B4, DiskProfile::D1);
    run_matrix_scenario::<TestPeerU64>("M04", Seed::from_env_or(0x4004), &[p, p, p], true).await;
}

#[tokio::test(start_paused = true)]
async fn m05_10mb_disk_exhaustion() {
    let p = EnvProfile::new(NetProfile::N2, LinkProfile::B2, DiskProfile::D2);
    let cluster = SimCluster::<TestPeerU64>::new(Seed::from_env_or(0x4005), &[p, p], fast_sim_config());

    // Write baseline then push >10MB to trigger D2 ENOSPC, then heal and converge.
    put_crdt(&cluster.node(0).store, "crdt:m05_base", b"safe").await.unwrap();
    let mut big = cluster.node(0).store.begin_optimistic();
    for i in 0..24usize {
        big.put_crdt_lww(Key::parse(format!("crdt:m05_big_{i}")).unwrap(), vec![0xAA; 512 * 1024])
            .unwrap();
    }
    assert!(big.commit().await.unwrap_err().is_storage_full());

    cluster.heal_and_converge(8).await.unwrap();
    cluster.verify_global_invariants().await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn m06_10kb_extreme_exhaustion() {
    let p = EnvProfile::new(NetProfile::N1, LinkProfile::B1, DiskProfile::D3);
    let mut cluster = SimCluster::<TestPeerU64>::new(Seed::from_env_or(0x4006), &[p, p], fast_sim_config());

    // Fill node 0's 10KB disk, verify memo: still works, restart node 0 cleanly, then heal.
    let mut big = cluster.node(0).store.begin_optimistic();
    for i in 0..16usize {
        big.put_crdt_lww(Key::parse(format!("crdt:m06_{i}")).unwrap(), vec![0xBB; 2048]).unwrap();
    }
    assert!(big.commit().await.unwrap_err().is_storage_full());
    cluster.node(0).store.put_memo_sync(Key::parse("memo:alive").unwrap(), b"yes".to_vec()).unwrap();
    cluster.restart_node(0);
    assert_eq!(cluster.node(0).store.begin_read().unwrap().get(&Key::parse("memo:alive").unwrap()).unwrap(), None);

    cluster.heal_and_converge(8).await.unwrap();
    cluster.verify_global_invariants().await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn m07_weak_net_plus_10kb_double_extreme() {
    let p = EnvProfile::new(NetProfile::N4, LinkProfile::B4, DiskProfile::D3);
    run_matrix_scenario::<TestPeerBytes>("M07", Seed::from_env_or(0x4007), &[p, p, p], true).await;
}

#[tokio::test(start_paused = true)]
async fn m08_heterogeneous_two_node_pc_plus_weak_phone() {
    let pc = EnvProfile::new(NetProfile::N1, LinkProfile::B1, DiskProfile::D1);
    let phone = EnvProfile::new(NetProfile::N4, LinkProfile::B4, DiskProfile::D2);
    let mut cluster = SimCluster::<TestPeerU64>::new(Seed::from_env_or(0x4008), &[pc, phone], fast_sim_config());

    // Phone goes offline for long disconnect -> PC commits solo (1 online = quorum 1).
    cluster.set_offline(1, true);
    tokio::time::advance(Duration::from_secs(70)).await;
    let cs = cluster
        .node(0)
        .engine
        .run_pessimistic_txn(
            KeyPrefixFilter::parse("sync:m08_").unwrap(),
            Duration::from_secs(15),
            |txn| {
                txn.set(Key::parse("sync:m08_1").unwrap(), b"pc_commit".to_vec())?;
                Ok(())
            },
        )
        .await
        .unwrap();
    cluster.committed_changesets.push(cs);

    // Phone returns via CatchingUp gate -> catches up -> goes Online.
    cluster.set_offline(1, false);
    cluster.net.set_faults_enabled(false);
    cluster.node(1).engine.catch_up_and_go_online().await.unwrap();
    assert_eq!(cluster.node(1).engine.status(), PeerStatus::Online);
    assert_eq!(
        cluster.node(1).store.begin_read().unwrap().get_live_value(&Key::parse("sync:m08_1").unwrap()).unwrap(),
        Some(b"pc_commit".to_vec())
    );

    cluster.heal_and_converge(8).await.unwrap();
    cluster.verify_global_invariants().await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn m09_heterogeneous_five_nodes_1_bad_disk_2_weak_2_good() {
    let good = EnvProfile::new(NetProfile::N1, LinkProfile::B1, DiskProfile::D1);
    let weak = EnvProfile::new(NetProfile::N4, LinkProfile::B4, DiskProfile::D1);
    let bad_disk = EnvProfile::new(NetProfile::N3, LinkProfile::B3, DiskProfile::D3);
    let profiles = [good, good, weak, weak, bad_disk];
    run_matrix_scenario::<TestPeerVar>("M09", Seed::from_env_or(0x4009), &profiles, true).await;
}

#[tokio::test(start_paused = true)]
async fn m10_single_node_island_then_rejoin() {
    let island = EnvProfile::new(NetProfile::N4, LinkProfile::B4, DiskProfile::D2);
    let peer_good = EnvProfile::new(NetProfile::N1, LinkProfile::B1, DiskProfile::D1);
    let mut cluster = SimCluster::<TestPeerU64>::new(
        Seed::from_env_or(0x4010),
        &[island, peer_good, peer_good],
        fast_sim_config(),
    );

    // Isolate node 0 completely (peers 1 and 2 offline).
    cluster.set_offline(1, true);
    cluster.set_offline(2, true);

    // Single online node acquires pessimistic lock directly and accumulates offline writes.
    let cs = cluster
        .node(0)
        .engine
        .run_pessimistic_txn(
            KeyPrefixFilter::parse("sync:m10_").unwrap(),
            Duration::from_secs(15),
            |txn| {
                txn.set(Key::parse("sync:m10_solo").unwrap(), b"island_commit".to_vec())?;
                Ok(())
            },
        )
        .await
        .expect("solo online node should commit immediately");
    cluster.committed_changesets.push(cs);
    put_crdt(&cluster.node(0).store, "crdt:m10_offline", b"accumulated").await.unwrap();

    // Rejoin peers and verify full convergence & invariants.
    cluster.heal_and_converge(8).await.unwrap();
    for i in 0..3 {
        assert_eq!(
            cluster.node(i).store.begin_read().unwrap().get_live_value(&Key::parse("sync:m10_solo").unwrap()).unwrap(),
            Some(b"island_commit".to_vec())
        );
    }
    cluster.verify_global_invariants().await.unwrap();
}

// ============================================================================
// Section 3 & 4: Full 4x4x3 = 48 Cartesian Product Matrix (rotating all 3 PeerIds)
// ============================================================================

#[tokio::test(start_paused = true)]
async fn full_48_cell_cartesian_matrix_all_invariants() {
    let base_seed = Seed::from_env_or(0x4848_0000);
    let all_48 = EnvProfile::all_48();
    assert_eq!(all_48.len(), 48);

    for (idx, profile) in all_48.into_iter().enumerate() {
        let cell_seed = Seed(base_seed.0.wrapping_add(idx as u64 + 1));
        let label = format!("CELL_{idx:02}_{profile}");
        let profiles = [profile, profile];
        match idx % 3 {
            0 => { run_matrix_scenario::<TestPeerU64>(&label, cell_seed, &profiles, true).await; }
            1 => { run_matrix_scenario::<TestPeerBytes>(&label, cell_seed, &profiles, true).await; }
            _ => { run_matrix_scenario::<TestPeerVar>(&label, cell_seed, &profiles, true).await; }
        }
    }
}

// ============================================================================
// Section 7 Invariant 7: Deterministic Reproducibility under fixed SLFDB_TEST_SEED
// ============================================================================

async fn run_deterministic_sim(seed: Seed) -> [u8; 32] {
    let profiles = [
        EnvProfile::new(NetProfile::N4, LinkProfile::B3, DiskProfile::D1),
        EnvProfile::new(NetProfile::N3, LinkProfile::B4, DiskProfile::D2),
        EnvProfile::new(NetProfile::N2, LinkProfile::B2, DiskProfile::D1),
    ];
    let mut cluster = SimCluster::<TestPeerU64>::new(seed, &profiles, fast_sim_config());
    let mut rng = seed.stream("deterministic_workload");

    for step in 0..8usize {
        let node_idx = rng.gen_range_usize(0, 2);
        let key_idx = rng.gen_range_usize(0, 5);
        let payload = format!("s{step}_n{node_idx}_v{}", rng.next_u64() % 1000);
        put_crdt(
            &cluster.node(node_idx).store,
            &format!("crdt:det_{key_idx}"),
            payload.as_bytes(),
        )
        .await
        .unwrap();

        let doc_upd = make_yocto_doc_update(
            (node_idx as u64) + 1,
            &format!("w{step} "),
            Some((&format!("f{step}"), &format!("v{node_idx}"))),
        );
        let mut opt = cluster.node(node_idx).store.begin_optimistic();
        opt.apply_doc_update(Key::parse("docs:det_doc").unwrap(), doc_upd).unwrap();
        opt.commit().await.unwrap();

        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    // Deterministic pessimistic txn after healing
    cluster.heal_and_converge(10).await.unwrap();
    let cs = cluster
        .node(0)
        .engine
        .run_pessimistic_txn(
            KeyPrefixFilter::parse("sync:det_").unwrap(),
            Duration::from_secs(15),
            |txn| {
                txn.set(Key::parse("sync:det_final").unwrap(), b"deterministic_ok".to_vec())?;
                Ok(())
            },
        )
        .await
        .unwrap();
    cluster.committed_changesets.push(cs);

    let hash = cluster.heal_and_converge(10).await.unwrap();
    let verified = cluster.verify_global_invariants().await.unwrap();
    assert_eq!(hash, verified);

    // Verify docs:det_doc exists and is valid on all nodes
    for i in 0..3 {
        let rec = cluster.node(i).store.get(&Key::parse("docs:det_doc").unwrap()).unwrap().unwrap();
        assert!(matches!(rec.value, RecordValue::Doc(_)));
    }
    verified
}

#[tokio::test(start_paused = true)]
async fn invariant_07_deterministic_reproducibility_double_run() {
    let seed = Seed::from_env_or(0xdead_beef_cafe_0012);
    let h1 = run_deterministic_sim(seed).await;
    let h2 = run_deterministic_sim(seed).await;
    let hex1 = hex_hash(&h1);
    let hex2 = hex_hash(&h2);
    println!("SLFDB_TEST_SEED={} SLFDB_CONVERGENCE_HASH={}", seed.to_hex(), hex1);
    assert_eq!(
        hex1, hex2,
        "INV-7 (Deterministic Reproducibility) failed for seed {}: {} != {}",
        seed.to_hex(),
        hex1,
        hex2
    );
}
