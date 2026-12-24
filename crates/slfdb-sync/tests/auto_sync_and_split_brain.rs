//! Deterministic simulation tests for 3-tier automatic sync (TopicBroadcast + anti-entropy),
//! symmetric split-brain healing for `sync:` keys, and asymmetric half-connected topologies.

mod sim;

use std::time::Duration;

use slfdb_core::{Key, KeyPrefixFilter, RecordValue, ValueOrTombstone};
use slfdb_sync::{PeerStatus, SyncConfig};

use sim::{
    AutoSimCluster, DiskProfile, EnvProfile, LinkProfile, NetProfile, Seed, TestPeerU64,
    fast_sim_config, make_yocto_doc_update, put_crdt,
};

fn auto_sim_config() -> SyncConfig {
    SyncConfig {
        auto_sync_enabled: true,
        broadcast_debounce: Duration::from_millis(50),
        gossip_inline_max_bytes: 512,
        anti_entropy_interval: Duration::from_millis(500),
        anti_entropy_fanout: 2,
        ..fast_sim_config()
    }
}

fn clean_profile() -> EnvProfile {
    EnvProfile::new(NetProfile::N1, LinkProfile::B1, DiskProfile::D1)
}

#[tokio::test(start_paused = true)]
async fn split_brain_2v1_symmetric_healing_all_prefixes() {
    let seed = Seed::from_env_or(0x2026_0001_0000_0001);
    let profiles = [clean_profile(); 3];
    let cluster = AutoSimCluster::<TestPeerU64>::new(seed, &profiles, auto_sim_config());
    cluster.net.set_faults_enabled(false);

    // Baseline sync: write before partition so all nodes observe fencing_token = 1.
    let cs_base = cluster
        .node(0)
        .engine
        .run_pessimistic_txn(
            KeyPrefixFilter::parse("sync:").unwrap(),
            Duration::from_secs(5),
            |txn| {
                txn.set(Key::parse("sync:baseline").unwrap(), b"init".to_vec())?;
                Ok(())
            },
        )
        .await
        .expect("baseline pessimistic commit");
    assert_eq!(cs_base.fencing_token, 1);
    cluster
        .advance_and_settle(Duration::from_secs(2), Duration::from_millis(50))
        .await;
    cluster
        .all_converged_hash()
        .expect("baseline convergence before partition");

    // Partition {0, 1} vs {2}
    cluster.partition_indices(&[0, 1], &[2]);

    // Side A ({0, 1}): concurrent crdt: (LWW + MVRegister), docs:, and sync: writes
    put_crdt(&cluster.node(0).store, "crdt:shared", b"from_ab")
        .await
        .unwrap();
    {
        let mut txn = cluster.node(1).store.begin_optimistic();
        txn.put_crdt_mv(
            Key::parse("crdt:mv").unwrap(),
            ValueOrTombstone::Value(b"ab_val".to_vec()),
        )
        .unwrap();
        txn.commit().await.unwrap();
    }
    {
        let mut txn = cluster.node(0).store.begin_optimistic();
        txn.apply_doc_update(
            Key::parse("docs:note").unwrap(),
            make_yocto_doc_update(1, "part_ab", None),
        )
        .unwrap();
        txn.commit().await.unwrap();
    }
    // Majority side {0, 1} commits sync:same_token at token 2 and sync:higher_wins at token 3.
    let cs_ab_tok2 = cluster
        .node(0)
        .engine
        .run_pessimistic_txn(
            KeyPrefixFilter::parse("sync:").unwrap(),
            Duration::from_secs(5),
            |txn| {
                txn.set(Key::parse("sync:same_token").unwrap(), b"ab_tok2".to_vec())?;
                Ok(())
            },
        )
        .await
        .expect("majority commit tok 2");
    assert_eq!(cs_ab_tok2.fencing_token, 2);

    let cs_ab_tok3 = cluster
        .node(1)
        .engine
        .run_pessimistic_txn(
            KeyPrefixFilter::parse("sync:").unwrap(),
            Duration::from_secs(5),
            |txn| {
                txn.set(
                    Key::parse("sync:higher_wins").unwrap(),
                    b"majority_tok3".to_vec(),
                )?;
                Ok(())
            },
        )
        .await
        .expect("majority commit tok 3");
    assert_eq!(cs_ab_tok3.fencing_token, 3);

    // Advance clock so isolated node 2 writes a later HLC on the exact same fencing_token = 2.
    cluster
        .advance_and_settle(Duration::from_millis(200), Duration::from_millis(50))
        .await;

    // Side B ({2}): concurrent crdt:, docs:, and sync: writes
    put_crdt(&cluster.node(2).store, "crdt:shared", b"from_c")
        .await
        .unwrap();
    {
        let mut txn = cluster.node(2).store.begin_optimistic();
        txn.put_crdt_mv(
            Key::parse("crdt:mv").unwrap(),
            ValueOrTombstone::Value(b"c_val".to_vec()),
        )
        .unwrap();
        txn.commit().await.unwrap();
    }
    {
        let mut txn = cluster.node(2).store.begin_optimistic();
        txn.apply_doc_update(
            Key::parse("docs:note").unwrap(),
            make_yocto_doc_update(2, "part_c", None),
        )
        .unwrap();
        txn.commit().await.unwrap();
    }
    // Isolated node 2 commits both sync:same_token and sync:higher_wins at fencing_token = 2.
    let cs_c_tok2 = cluster
        .node(2)
        .engine
        .run_pessimistic_txn(
            KeyPrefixFilter::parse("sync:").unwrap(),
            Duration::from_secs(5),
            |txn| {
                txn.set(
                    Key::parse("sync:same_token").unwrap(),
                    b"c_tok2_newer_hlc".to_vec(),
                )?;
                txn.set(
                    Key::parse("sync:higher_wins").unwrap(),
                    b"minority_tok2".to_vec(),
                )?;
                Ok(())
            },
        )
        .await
        .expect("isolated node 2 commit tok 2");
    assert_eq!(cs_c_tok2.fencing_token, 2);

    // Heal partition and let 3-tier auto-sync + anti-entropy converge all 3 nodes.
    cluster.heal();
    cluster
        .advance_and_settle(Duration::from_secs(5), Duration::from_millis(50))
        .await;

    cluster
        .all_converged_hash()
        .expect("2v1 split-brain must converge deterministically");

    for i in 0..3 {
        let rtxn = cluster.node(i).store.begin_read().unwrap();

        // Higher fencing_token (3 > 2) must win on sync:higher_wins.
        let rec = rtxn
            .get(&Key::parse("sync:higher_wins").unwrap())
            .unwrap()
            .expect("sync:higher_wins present");
        assert_eq!(rec.meta.fencing_token, Some(3));
        assert_eq!(
            rec.value,
            RecordValue::Scalar(ValueOrTombstone::Value(b"majority_tok3".to_vec()))
        );

        // Same fencing_token (2 == 2): later HLC from node 2 must win deterministically.
        let tie = rtxn
            .get(&Key::parse("sync:same_token").unwrap())
            .unwrap()
            .expect("sync:same_token present");
        assert_eq!(tie.meta.fencing_token, Some(2));
        assert_eq!(
            tie.value,
            RecordValue::Scalar(ValueOrTombstone::Value(b"c_tok2_newer_hlc".to_vec()))
        );

        // MVRegister must preserve both concurrent siblings.
        let mv = rtxn
            .get(&Key::parse("crdt:mv").unwrap())
            .unwrap()
            .expect("crdt:mv present");
        match mv.value {
            RecordValue::MvRegister(reg) => {
                assert_eq!(
                    reg.live_values().len(),
                    2,
                    "both concurrent MV siblings must be preserved"
                );
            }
            other => panic!("expected MvRegister, got {other:?}"),
        }
    }

    let stats = cluster.net.stats();
    assert!(stats.leaked_non_synced_keys.is_empty());
    assert!(stats.leaked_sync_on_broadcast.is_empty());
}

#[tokio::test(start_paused = true)]
async fn split_brain_2v2_symmetric_healing_same_fencing_token() {
    let seed = Seed::from_env_or(0x2026_0002_0000_0002);
    let profiles = [clean_profile(); 4];
    let cluster = AutoSimCluster::<TestPeerU64>::new(seed, &profiles, auto_sim_config());
    cluster.net.set_faults_enabled(false);

    // Partition {0, 1} vs {2, 3}
    cluster.partition_indices(&[0, 1], &[2, 3]);

    // Both halves write crdt:, docs:, and commit sync: keys at the exact same fencing_token = 1.
    put_crdt(&cluster.node(0).store, "crdt:k", b"left")
        .await
        .unwrap();
    {
        let mut txn = cluster.node(0).store.begin_optimistic();
        txn.apply_doc_update(
            Key::parse("docs:d").unwrap(),
            make_yocto_doc_update(10, "left_doc", None),
        )
        .unwrap();
        txn.commit().await.unwrap();
    }
    let cs_left = cluster
        .node(0)
        .engine
        .run_pessimistic_txn(
            KeyPrefixFilter::parse("sync:").unwrap(),
            Duration::from_secs(5),
            |txn| {
                txn.set(Key::parse("sync:tie").unwrap(), b"left_tok1".to_vec())?;
                txn.set(
                    Key::parse("sync:token_wins").unwrap(),
                    b"left_tok1".to_vec(),
                )?;
                Ok(())
            },
        )
        .await
        .expect("left half commit tok 1");

    let cs_right = cluster
        .node(2)
        .engine
        .run_pessimistic_txn(
            KeyPrefixFilter::parse("sync:").unwrap(),
            Duration::from_secs(5),
            |txn| {
                txn.set(Key::parse("sync:tie").unwrap(), b"right_tok1".to_vec())?;
                Ok(())
            },
        )
        .await
        .expect("right half commit tok 1");
    assert_eq!(cs_left.fencing_token, cs_right.fencing_token);

    put_crdt(&cluster.node(3).store, "crdt:k", b"right")
        .await
        .unwrap();
    {
        let mut txn = cluster.node(3).store.begin_optimistic();
        txn.apply_doc_update(
            Key::parse("docs:d").unwrap(),
            make_yocto_doc_update(20, "right_doc", None),
        )
        .unwrap();
        txn.commit().await.unwrap();
    }

    // Right half also commits a higher token = 2 on sync:token_wins.
    let cs_right2 = cluster
        .node(2)
        .engine
        .run_pessimistic_txn(
            KeyPrefixFilter::parse("sync:").unwrap(),
            Duration::from_secs(5),
            |txn| {
                txn.set(
                    Key::parse("sync:token_wins").unwrap(),
                    b"right_tok2".to_vec(),
                )?;
                Ok(())
            },
        )
        .await
        .expect("right half commit tok 2");
    assert_eq!(cs_right2.fencing_token, 2);

    cluster.heal();
    cluster
        .advance_and_settle(Duration::from_secs(6), Duration::from_millis(50))
        .await;

    cluster
        .all_converged_hash()
        .expect("2v2 split-brain must heal deterministically across all 4 nodes");

    let expected_tie = cluster
        .node(0)
        .store
        .begin_read()
        .unwrap()
        .get(&Key::parse("sync:tie").unwrap())
        .unwrap()
        .expect("sync:tie present");
    assert_eq!(expected_tie.meta.fencing_token, Some(1));
    for i in 1..4 {
        let got = cluster
            .node(i)
            .store
            .begin_read()
            .unwrap()
            .get(&Key::parse("sync:tie").unwrap())
            .unwrap()
            .expect("sync:tie present");
        assert_eq!(got.value, expected_tie.value);
        assert_eq!(got.meta.author_id, expected_tie.meta.author_id);
    }
    for i in 0..4 {
        let got = cluster
            .node(i)
            .store
            .begin_read()
            .unwrap()
            .get(&Key::parse("sync:token_wins").unwrap())
            .unwrap()
            .expect("sync:token_wins present");
        assert_eq!(got.meta.fencing_token, Some(2));
        assert_eq!(
            got.value,
            RecordValue::Scalar(ValueOrTombstone::Value(b"right_tok2".to_vec()))
        );
    }
}

#[tokio::test(start_paused = true)]
async fn asymmetric_half_connected_topology_with_broadcast_relay() {
    let seed = Seed::from_env_or(0x2026_0003_0000_0003);
    let profiles = [clean_profile(); 3];
    let cluster = AutoSimCluster::<TestPeerU64>::new(seed, &profiles, auto_sim_config());
    cluster.net.set_faults_enabled(false);

    // Half-connected topology: A(0) <-> B(1) <-> C(2), direct P2P A <-> C is partitioned,
    // while TopicBroadcast between A and C is reachable via relay.
    let peer_a = cluster.node(0).peer.clone();
    let peer_c = cluster.node(2).peer.clone();
    cluster.net.partition_pair(&peer_a, &peer_c);
    cluster.net.allow_broadcast_relay_pair(&peer_a, &peer_c);

    // Small update on A reaches C directly via broadcast relay.
    put_crdt(&cluster.node(0).store, "crdt:small_relay", b"via_gossip")
        .await
        .unwrap();
    // Oversized update on A (> 512 B) sends GossipHint; B pulls via P2P from A, then C pulls from B.
    let big_payload = vec![0xABu8; 2048];
    put_crdt(&cluster.node(0).store, "crdt:large_hop", &big_payload)
        .await
        .unwrap();
    // Update on C propagates back to A through B + relay.
    {
        let mut txn = cluster.node(2).store.begin_optimistic();
        txn.apply_doc_update(
            Key::parse("docs:from_c").unwrap(),
            make_yocto_doc_update(3, "hello_from_c", None),
        )
        .unwrap();
        txn.commit().await.unwrap();
    }

    cluster
        .advance_and_settle(Duration::from_secs(6), Duration::from_millis(50))
        .await;

    cluster
        .all_converged_hash()
        .expect("asymmetric A<->B<->C topology with broadcast relay must converge");
    assert_eq!(
        cluster
            .node(2)
            .store
            .begin_read()
            .unwrap()
            .get(&Key::parse("crdt:large_hop").unwrap())
            .unwrap()
            .unwrap()
            .value,
        RecordValue::Scalar(ValueOrTombstone::Value(big_payload))
    );
}

#[tokio::test(start_paused = true)]
async fn small_gossip_push_vs_large_gossip_hint_and_sync_p2p_isolation() {
    let seed = Seed::from_env_or(0x2026_0004_0000_0004);
    let profiles = [clean_profile(); 3];
    // Long anti-entropy interval so convergence in this test comes purely from Layer 1
    // (GossipPush for small updates, GossipHint + P2P pull for large updates).
    let cfg = SyncConfig {
        anti_entropy_interval: Duration::from_secs(600),
        gossip_inline_max_bytes: 512,
        broadcast_debounce: Duration::from_millis(40),
        ..auto_sim_config()
    };
    let cluster = AutoSimCluster::<TestPeerU64>::new(seed, &profiles, cfg);
    cluster.net.set_faults_enabled(false);

    // 1) Small crdt: and docs: writes -> inline GossipPush
    put_crdt(&cluster.node(0).store, "crdt:tiny", b"small")
        .await
        .unwrap();
    {
        let mut txn = cluster.node(0).store.begin_optimistic();
        txn.apply_doc_update(
            Key::parse("docs:tiny").unwrap(),
            make_yocto_doc_update(1, "hi", None),
        )
        .unwrap();
        txn.commit().await.unwrap();
    }
    cluster
        .advance_and_settle(Duration::from_millis(400), Duration::from_millis(20))
        .await;

    cluster
        .all_converged_hash()
        .expect("small updates must converge via GossipPush alone");
    let m0 = cluster.node(0).engine.metrics();
    let m1 = cluster.node(1).engine.metrics();
    assert!(m0.gossip_pushes_sent >= 1, "expected GossipPush sent");
    assert!(m1.gossip_pushes_received >= 1, "expected GossipPush received");

    // 2) Oversized crdt: write (> 512 B) -> GossipHint + P2P pull
    let large_val = vec![0x5Au8; 4096];
    put_crdt(&cluster.node(0).store, "crdt:huge", &large_val)
        .await
        .unwrap();
    cluster
        .advance_and_settle(Duration::from_secs(2), Duration::from_millis(25))
        .await;

    cluster
        .all_converged_hash()
        .expect("oversized update must converge via GossipHint + P2P pull");
    let m0_after = cluster.node(0).engine.metrics();
    let m1_after = cluster.node(1).engine.metrics();
    assert!(m0_after.gossip_hints_sent >= 1, "expected GossipHint sent");
    assert!(m1_after.gossip_hints_received >= 1, "expected GossipHint received");
    assert!(m1_after.hint_pulls_triggered >= 1, "expected P2P pull triggered by hint");

    // 3) Pessimistic sync: commit -> strictly P2P, never leaked on broadcast
    cluster
        .node(1)
        .engine
        .run_pessimistic_txn(
            KeyPrefixFilter::parse("sync:").unwrap(),
            Duration::from_secs(5),
            |txn| {
                txn.set(
                    Key::parse("sync:secret_lock").unwrap(),
                    b"strict_p2p".to_vec(),
                )?;
                Ok(())
            },
        )
        .await
        .expect("pessimistic sync commit");
    cluster
        .advance_and_settle(Duration::from_millis(500), Duration::from_millis(25))
        .await;

    cluster.all_converged_hash().expect("sync: commit converged");
    let stats = cluster.net.stats();
    assert!(
        stats.leaked_sync_on_broadcast.is_empty(),
        "sync: payload or lock message leaked on broadcast: {:?}",
        stats.leaked_sync_on_broadcast
    );
}

#[tokio::test(start_paused = true)]
async fn total_broadcast_drop_anti_entropy_fallback_and_hash_skip() {
    let seed = Seed::from_env_or(0x2026_0005_0000_0005);
    let profiles = [clean_profile(); 3];
    let cfg = SyncConfig {
        anti_entropy_interval: Duration::from_millis(300),
        ..auto_sim_config()
    };
    let cluster = AutoSimCluster::<TestPeerU64>::new(seed, &profiles, cfg);
    cluster.net.set_faults_enabled(false);
    // Drop 100% of TopicBroadcast traffic.
    cluster.net.set_broadcast_drop_rate(Some(1.0));

    for i in 0..8 {
        put_crdt(
            &cluster.node(0).store,
            &format!("crdt:ae_{i}"),
            format!("v{i}").as_bytes(),
        )
        .await
        .unwrap();
    }
    {
        let mut txn = cluster.node(1).store.begin_optimistic();
        txn.apply_doc_update(
            Key::parse("docs:ae_doc").unwrap(),
            make_yocto_doc_update(7, "anti_entropy_body", None),
        )
        .unwrap();
        txn.commit().await.unwrap();
    }

    cluster
        .advance_and_settle(Duration::from_secs(4), Duration::from_millis(50))
        .await;

    cluster
        .all_converged_hash()
        .expect("anti-entropy patrol must converge cluster even under 100% broadcast drop");
    assert_eq!(
        cluster.net.stats().broadcast_frames_delivered,
        0,
        "expected zero broadcast frames delivered under 100% drop"
    );
    let total_reconciles: u64 = cluster
        .nodes
        .iter()
        .map(|n| n.engine.metrics().anti_entropy_reconciles)
        .sum();
    assert!(total_reconciles >= 1, "expected anti-entropy reconciles");

    // Further patrol rounds with no new writes: cached matching state_hash must skip peers.
    cluster
        .advance_and_settle(Duration::from_secs(2), Duration::from_millis(50))
        .await;
    let total_skips: u64 = cluster
        .nodes
        .iter()
        .map(|n| n.engine.metrics().anti_entropy_skips)
        .sum();
    assert!(
        total_skips >= 1,
        "expected anti-entropy to skip converged peers with matching cached state_hash"
    );
}

#[tokio::test(start_paused = true)]
async fn node_reconnect_triggers_auto_catch_up_and_go_online() {
    let seed = Seed::from_env_or(0x2026_0006_0000_0006);
    let profiles = [clean_profile(); 3];
    let cluster = AutoSimCluster::<TestPeerU64>::new(seed, &profiles, auto_sim_config());
    cluster.net.set_faults_enabled(false);

    // Take node 2 offline.
    let peer2 = cluster.node(2).peer.clone();
    cluster.net.set_node_offline(&peer2, true);
    cluster
        .advance_and_settle(Duration::from_secs(1), Duration::from_millis(50))
        .await;

    // Nodes 0 and 1 write crdt:, docs:, and sync: while node 2 is offline.
    put_crdt(&cluster.node(0).store, "crdt:offline_write", b"missed")
        .await
        .unwrap();
    {
        let mut txn = cluster.node(1).store.begin_optimistic();
        txn.apply_doc_update(
            Key::parse("docs:offline_doc").unwrap(),
            make_yocto_doc_update(9, "while_offline", None),
        )
        .unwrap();
        txn.commit().await.unwrap();
    }
    cluster
        .node(0)
        .engine
        .run_pessimistic_txn(
            KeyPrefixFilter::parse("sync:").unwrap(),
            Duration::from_secs(5),
            |txn| {
                txn.set(
                    Key::parse("sync:offline_sync").unwrap(),
                    b"committed".to_vec(),
                )?;
                Ok(())
            },
        )
        .await
        .expect("online majority commit");

    // Bring node 2 back online and trigger reconnect notification.
    cluster.net.set_node_offline(&peer2, false);
    cluster.node(2).engine.notify_network_reconnected();
    cluster
        .advance_and_settle(Duration::from_secs(4), Duration::from_millis(50))
        .await;

    assert_eq!(cluster.node(2).engine.status(), PeerStatus::Online);
    assert!(
        cluster.node(2).engine.metrics().auto_catchups >= 1,
        "expected auto_catchups >= 1 on reconnect"
    );
    cluster
        .all_converged_hash()
        .expect("reconnected node 2 must catch up and converge");
}

#[tokio::test(start_paused = true)]
async fn n3_harsh_network_auto_sync_deterministic_replay() {
    let seed = Seed::from_env_or(0x1234_5678_9abc_def0);
    let harsh = EnvProfile::new(NetProfile::N3, LinkProfile::B1, DiskProfile::D1);
    let profiles = [harsh; 3];
    let cluster = AutoSimCluster::<TestPeerU64>::new(seed, &profiles, auto_sim_config());

    for i in 0..6 {
        let node_idx = i % 3;
        put_crdt(
            &cluster.node(node_idx).store,
            &format!("crdt:n3_{i}"),
            format!("val_{i}").as_bytes(),
        )
        .await
        .unwrap();
    }
    cluster
        .advance_and_settle(Duration::from_secs(2), Duration::from_millis(50))
        .await;

    // Brief partition under N3 faults, then heal.
    cluster.partition_indices(&[0], &[1, 2]);
    put_crdt(&cluster.node(0).store, "crdt:partition_a", b"a")
        .await
        .unwrap();
    put_crdt(&cluster.node(2).store, "crdt:partition_bc", b"bc")
        .await
        .unwrap();
    cluster
        .advance_and_settle(Duration::from_secs(1), Duration::from_millis(50))
        .await;
    cluster.heal();

    // Let N3 retries + anti-entropy settle, then disable faults for final quiescence check.
    cluster
        .advance_and_settle(Duration::from_secs(8), Duration::from_millis(50))
        .await;
    cluster.net.set_faults_enabled(false);
    cluster
        .advance_and_settle(Duration::from_secs(4), Duration::from_millis(50))
        .await;

    cluster
        .all_converged_hash()
        .expect("N3 harsh network auto-sync must converge deterministically");

    // Reclaim expired half-packets and verify bounded resources.
    tokio::time::advance(cluster.sync_config.reassembly_timeout + Duration::from_secs(2)).await;
    for n in &cluster.nodes {
        let _ = n.engine.reclaim_now();
        assert_eq!(n.engine.reassembly_in_flight(), 0);
        assert_eq!(n.engine.pending_request_count(), 0);
    }
}

#[tokio::test]
async fn patrol_auto_cleans_up_departed_peer_state_and_reassembly() {
    let seed = Seed::from_env_or(0x2026_0007_0000_0007);
    let profiles = [clean_profile(); 2];
    let mut cfg = auto_sim_config();
    cfg.anti_entropy_interval = Duration::from_millis(80);
    cfg.reassembly_timeout = Duration::from_secs(60);
    let cluster = AutoSimCluster::<TestPeerU64>::new(seed, &profiles, cfg);
    cluster.net.set_faults_enabled(false);

    let peer1 = cluster.node(1).peer.clone();

    // Populate cached remote_state_hash and peer_statuses on node 0 via normal catch-up & gossip.
    cluster.node(1).engine.catch_up_and_go_online().await.unwrap();
    put_crdt(&cluster.node(1).store, "crdt:hello_patrol", b"v1")
        .await
        .unwrap();

    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while std::time::Instant::now() < deadline {
        if cluster.node(0).engine.cached_peer_state_hash(&peer1).is_some()
            && cluster.node(0).engine.metrics().peer_statuses >= 1
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(
        cluster.node(0).engine.cached_peer_state_hash(&peer1).is_some(),
        "node 0 did not cache remote state_hash for peer 1"
    );
    assert!(
        cluster.node(0).engine.metrics().peer_statuses >= 1,
        "node 0 did not record peer 1 status"
    );

    // Take peer 1 offline WITHOUT manually calling on_peer_disconnected().
    cluster.net.set_node_offline(&peer1, true);

    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while std::time::Instant::now() < deadline {
        if cluster.node(0).engine.cached_peer_state_hash(&peer1).is_none()
            && cluster.node(0).engine.metrics().peer_statuses == 0
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(
        cluster.node(0).engine.cached_peer_state_hash(&peer1).is_none(),
        "patrol driver did not automatically clear departed peer state_hash"
    );
    assert_eq!(
        cluster.node(0).engine.metrics().peer_statuses,
        0,
        "patrol driver did not purge departed peer from LockCoordinator peer_statuses"
    );
}
