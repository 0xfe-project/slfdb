use std::collections::BTreeSet;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::sync::Arc;
use std::time::{Duration, Instant};

use iroh::{EndpointAddr, SecretKey, TransportAddr};
use slfdb_core::{HlcClock, Key, KeyPrefixFilter, SystemTimeSource};
use slfdb_net_iroh::{
    CLUSTER_STATE_SCHEMA_VERSION, ClusterStateStore, IrohConfig, IrohPeerId, IrohTransport,
    PersistedClusterState,
};
use slfdb_store::KvStore;
use slfdb_sync::{PeerPresence, PeerStatus, SyncConfig, SyncEngine, Transport};
use slfdb_watch::WatchBus;

async fn wait_until(timeout: Duration, mut pred: impl FnMut() -> bool) -> bool {
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        if pred() {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    pred()
}

fn make_mem_store(peer: IrohPeerId) -> KvStore<IrohPeerId> {
    KvStore::open_in_memory(Arc::new(HlcClock::new(peer, Arc::new(SystemTimeSource)))).unwrap()
}

fn make_doc_update(client: u64, text: &str) -> Vec<u8> {
    let doc = y_octo::Doc::with_client(client);
    {
        let mut t = doc.get_or_create_text("body").unwrap();
        t.insert(0, text).unwrap();
    }
    doc.encode_update_v1().unwrap()
}

fn fast_sync_config() -> SyncConfig {
    SyncConfig {
        auto_sync_enabled: true,
        broadcast_debounce: Duration::from_millis(20),
        anti_entropy_interval: Duration::from_millis(120),
        reclaim_interval: Duration::from_millis(100),
        request_timeout: Duration::from_secs(2),
        ..SyncConfig::default()
    }
}

/// Criterion 1: Node disconnects/closes, both sides write crdt:/docs:/sync: data while partitioned,
/// then the offline node restarts with the same SecretKey (and its known bootstrap addr for A)
/// WITHOUT calling connect_peer() or join_via_ticket(). Both sides automatically reconnect via
/// the background reconnect driver and bidirectionally converge all data.
#[tokio::test]
async fn t_7x24_01_auto_reconnect_backoff_and_bidirectional_convergence() {
    let topic = IrohConfig::random_topic_id();
    let sk_a = SecretKey::generate();
    let sk_b = SecretKey::generate();

    let cfg_a = IrohConfig::offline_local()
        .with_secret_key(sk_a.clone())
        .with_topic_id(topic)
        .with_mdns(false)
        .with_heartbeat_interval(Duration::from_millis(120))
        .with_peer_liveness_ttl(Duration::from_millis(360))
        .with_reconnect_initial_backoff(Duration::from_millis(80))
        .with_reconnect_max_backoff(Duration::from_millis(400))
        .with_reconnect_dial_timeout(Duration::from_millis(500));

    let cfg_b1 = IrohConfig::offline_local()
        .with_secret_key(sk_b.clone())
        .with_topic_id(topic)
        .with_mdns(false)
        .with_heartbeat_interval(Duration::from_millis(120))
        .with_peer_liveness_ttl(Duration::from_millis(360))
        .with_reconnect_initial_backoff(Duration::from_millis(80))
        .with_reconnect_max_backoff(Duration::from_millis(400))
        .with_reconnect_dial_timeout(Duration::from_millis(500));

    let t_a = IrohTransport::bind(cfg_a).await.unwrap();
    let t_b1 = IrohTransport::bind(cfg_b1).await.unwrap();
    let peer_a = *t_a.local_peer();
    let peer_b = *t_b1.local_peer();
    let addr_a = t_a.addr();

    // Initial pairing via invite ticket.
    let ticket = t_a.create_invite_ticket();
    t_b1.join_via_ticket(&ticket).await.unwrap();

    let store_a = make_mem_store(peer_a);
    let store_b = make_mem_store(peer_b);

    let eng_a = SyncEngine::with_broadcast(
        store_a.clone(),
        WatchBus::new(128),
        Arc::clone(&t_a),
        Arc::clone(&t_a),
        Arc::clone(&t_a),
        fast_sync_config(),
    );
    let eng_b1 = SyncEngine::with_broadcast(
        store_b.clone(),
        WatchBus::new(128),
        Arc::clone(&t_b1),
        Arc::clone(&t_b1),
        Arc::clone(&t_b1),
        fast_sync_config(),
    );
    let _ha = eng_a.start();
    let _hb1 = eng_b1.start();

    assert!(
        wait_until(Duration::from_secs(5), || {
            t_a.is_peer_online(&peer_b) && t_b1.is_peer_online(&peer_a)
        })
        .await,
        "initial pairing did not come online"
    );

    // Establish initial Online status and commit a baseline sync: key while both nodes are up.
    eng_a.catch_up_and_go_online().await.unwrap();
    eng_b1.catch_up_and_go_online().await.unwrap();
    assert!(
        wait_until(Duration::from_secs(5), || {
            eng_a.peer_status(&peer_b) == PeerStatus::Online
                && eng_b1.peer_status(&peer_a) == PeerStatus::Online
        })
        .await
    );
    eng_a
        .run_pessimistic_txn(
            KeyPrefixFilter::parse("sync:ord_").unwrap(),
            Duration::from_secs(5),
            |pess| {
                pess.set(Key::parse("sync:ord_1").unwrap(), b"initial".to_vec())?;
                Ok(())
            },
        )
        .await
        .unwrap();

    let attempts_start = t_a.metrics().reconnect_attempts;
    let catchups_a_before = eng_a.metrics().auto_catchups;

    // Shut down node B completely.
    eng_b1.shutdown();
    t_b1.close().await;

    // Wait for A to detect B offline and begin exponential backoff reconnect attempts.
    assert!(
        wait_until(Duration::from_secs(5), || !t_a.is_peer_online(&peer_b)).await,
        "node A did not mark node B offline after B closed"
    );

    // Wait for A to make at least one failed reconnect attempt so backoff is engaged.
    assert!(
        wait_until(Duration::from_secs(4), || {
            t_a.metrics().reconnect_attempts > attempts_start && t_a.peer_backoff_failures(&peer_b) >= 1
        })
        .await,
        "node A did not attempt background reconnect with backoff"
    );

    // Verify backoff prevents tight-loop storm: in 300ms with initial=80ms..400ms, attempts must be bounded.
    let before_window = t_a.metrics().reconnect_attempts;
    tokio::time::sleep(Duration::from_millis(300)).await;
    let delta_attempts = t_a.metrics().reconnect_attempts - before_window;
    assert!(
        delta_attempts <= 6,
        "reconnect driver spun too tightly while peer was offline: {delta_attempts} attempts in 300ms"
    );

    // While B is offline, both A and B write crdt: and docs: records independently; A also writes a
    // sync: record locally (simulating a committed sync record before B returns).
    {
        let mut txn = store_a.begin_optimistic();
        txn.put_crdt_lww(Key::parse("crdt:from_a_offline").unwrap(), b"a_val".to_vec())
            .unwrap();
        txn.apply_doc_update(
            Key::parse("docs:doc_a").unwrap(),
            make_doc_update(10, "written on A during outage"),
        )
        .unwrap();
        txn.commit().await.unwrap();
    }
    {
        let mut txn = store_b.begin_optimistic();
        txn.put_crdt_lww(Key::parse("crdt:from_b_offline").unwrap(), b"b_val".to_vec())
            .unwrap();
        txn.apply_doc_update(
            Key::parse("docs:doc_b").unwrap(),
            make_doc_update(20, "written on B during outage"),
        )
        .unwrap();
        txn.commit().await.unwrap();
    }

    // Restart node B with the SAME SecretKey and bootstrap addr of A (no manual connect_peer or join_via_ticket).
    let cfg_b2 = IrohConfig::offline_local()
        .with_secret_key(sk_b)
        .with_topic_id(topic)
        .with_mdns(false)
        .with_allowlist([peer_a])
        .with_bootstrap_addrs([addr_a])
        .with_heartbeat_interval(Duration::from_millis(120))
        .with_peer_liveness_ttl(Duration::from_millis(360))
        .with_reconnect_initial_backoff(Duration::from_millis(80))
        .with_reconnect_max_backoff(Duration::from_millis(400))
        .with_reconnect_dial_timeout(Duration::from_millis(500));
    let t_b2 = IrohTransport::bind(cfg_b2).await.unwrap();
    let eng_b2 = SyncEngine::with_broadcast(
        store_b.clone(),
        WatchBus::new(128),
        Arc::clone(&t_b2),
        Arc::clone(&t_b2),
        Arc::clone(&t_b2),
        fast_sync_config(),
    );
    let _hb2 = eng_b2.start();

    // Background reconnect driver automatically restores connectivity without manual connect_peer.
    assert!(
        wait_until(Duration::from_secs(8), || {
            t_a.is_peer_online(&peer_b) && t_b2.is_peer_online(&peer_a)
        })
        .await,
        "nodes failed to automatically reconnect"
    );

    // Backoff counter on A resets to 0 once B is back online, and reconnect_successes incremented.
    assert!(
        wait_until(Duration::from_secs(3), || {
            t_a.peer_backoff_failures(&peer_b) == 0
                && (t_a.metrics().reconnect_successes > 0 || t_b2.metrics().reconnect_successes > 0)
        })
        .await,
        "backoff did not reset or reconnect_successes did not increment"
    );

    // Bidirectional convergence of crdt:, docs:, and sync: keys happens automatically.
    assert!(
        wait_until(Duration::from_secs(8), || {
            store_a.state_hash().ok() == store_b.state_hash().ok()
                && store_a
                    .begin_read()
                    .ok()
                    .and_then(|r| {
                        r.get_live_value(&Key::parse("crdt:from_b_offline").unwrap())
                            .ok()
                            .flatten()
                    })
                    == Some(b"b_val".to_vec())
                && store_b
                    .begin_read()
                    .ok()
                    .and_then(|r| {
                        r.get_live_value(&Key::parse("crdt:from_a_offline").unwrap())
                            .ok()
                            .flatten()
                    })
                    == Some(b"a_val".to_vec())
                && store_a
                    .get(&Key::parse("docs:doc_b").unwrap())
                    .ok()
                    .flatten()
                    .is_some()
                && store_b
                    .get(&Key::parse("docs:doc_a").unwrap())
                    .ok()
                    .flatten()
                    .is_some()
                && store_b
                    .begin_read()
                    .ok()
                    .and_then(|r| {
                        r.get_live_value(&Key::parse("sync:ord_1").unwrap())
                            .ok()
                            .flatten()
                    })
                    == Some(b"initial".to_vec())
        })
        .await,
        "stores did not converge automatically after reconnect"
    );

    // After auto reconnect, wait for auto catch-up to complete so both nodes are stably Online.
    assert!(
        wait_until(Duration::from_secs(8), || {
            eng_a.metrics().auto_catchups > catchups_a_before
                && eng_a.status() == PeerStatus::Online
                && eng_b2.status() == PeerStatus::Online
                && eng_a.peer_status(&peer_b) == PeerStatus::Online
                && eng_b2.peer_status(&peer_a) == PeerStatus::Online
        })
        .await,
        "both nodes did not mutually reach Online after auto reconnect"
    );
    eng_b2
        .run_pessimistic_txn(
            KeyPrefixFilter::parse("sync:ord_").unwrap(),
            Duration::from_secs(5),
            |pess2| {
                pess2.set(
                    Key::parse("sync:ord_2").unwrap(),
                    b"after_reconnect".to_vec(),
                )?;
                Ok(())
            },
        )
        .await
        .unwrap();

    assert_eq!(
        store_a
            .begin_read()
            .unwrap()
            .get_live_value(&Key::parse("sync:ord_2").unwrap())
            .unwrap(),
        Some(b"after_reconnect".to_vec())
    );

    eng_a.shutdown();
    eng_b2.shutdown();
    t_a.close().await;
    t_b2.close().await;
}

/// Criterion 1 (all-peers-offline recovery + auto_catchups):
/// A 3-node cluster loses all remote peers of A, then peers return; A's backoff reconnect driver
/// restores the cluster automatically and triggers SyncEngine auto_catchups.
#[tokio::test]
async fn t_7x24_02_all_peers_offline_recovery_triggers_auto_catchups() {
    let topic = IrohConfig::random_topic_id();
    let sk_a = SecretKey::generate();
    let sk_b = SecretKey::generate();
    let sk_c = SecretKey::generate();

    let mk_cfg = |sk: SecretKey| {
        IrohConfig::offline_local()
            .with_secret_key(sk)
            .with_topic_id(topic)
            .with_mdns(false)
            .with_heartbeat_interval(Duration::from_millis(100))
            .with_peer_liveness_ttl(Duration::from_millis(300))
            .with_reconnect_initial_backoff(Duration::from_millis(75))
            .with_reconnect_max_backoff(Duration::from_millis(300))
            .with_reconnect_dial_timeout(Duration::from_millis(400))
            .with_max_concurrent_dials(2)
    };

    let t_a = IrohTransport::bind(mk_cfg(sk_a)).await.unwrap();
    let t_b1 = IrohTransport::bind(mk_cfg(sk_b.clone())).await.unwrap();
    let t_c1 = IrohTransport::bind(mk_cfg(sk_c.clone())).await.unwrap();

    let peer_a = *t_a.local_peer();
    let peer_b = *t_b1.local_peer();
    let peer_c = *t_c1.local_peer();
    let addr_a = t_a.addr();

    let ticket = t_a.create_invite_ticket();
    t_b1.join_via_ticket(&ticket).await.unwrap();
    t_c1.join_via_ticket(&ticket).await.unwrap();

    let store_a = make_mem_store(peer_a);
    let store_b = make_mem_store(peer_b);
    let store_c = make_mem_store(peer_c);

    let eng_a = SyncEngine::with_broadcast(
        store_a.clone(),
        WatchBus::new(128),
        Arc::clone(&t_a),
        Arc::clone(&t_a),
        Arc::clone(&t_a),
        fast_sync_config(),
    );
    let eng_b1 = SyncEngine::with_broadcast(
        store_b.clone(),
        WatchBus::new(128),
        Arc::clone(&t_b1),
        Arc::clone(&t_b1),
        Arc::clone(&t_b1),
        fast_sync_config(),
    );
    let eng_c1 = SyncEngine::with_broadcast(
        store_c.clone(),
        WatchBus::new(128),
        Arc::clone(&t_c1),
        Arc::clone(&t_c1),
        Arc::clone(&t_c1),
        fast_sync_config(),
    );
    let _ha = eng_a.start();
    let _hb1 = eng_b1.start();
    let _hc1 = eng_c1.start();

    assert!(
        wait_until(Duration::from_secs(5), || {
            t_a.is_peer_online(&peer_b) && t_a.is_peer_online(&peer_c)
        })
        .await
    );

    // Take BOTH B and C offline so A has zero online peers.
    eng_b1.shutdown();
    eng_c1.shutdown();
    t_b1.close().await;
    t_c1.close().await;

    assert!(
        wait_until(Duration::from_secs(5), || t_a.online_peers().is_empty()).await,
        "A did not observe all peers going offline"
    );
    // Let SyncEngine's patrol loop observe the empty-online state before peers return.
    let rounds_at_offline = eng_a.metrics().anti_entropy_rounds;
    assert!(
        wait_until(Duration::from_secs(3), || {
            eng_a.metrics().anti_entropy_rounds > rounds_at_offline
        })
        .await,
        "patrol loop did not tick while all peers were offline"
    );

    let catchups_before = eng_a.metrics().auto_catchups;

    // Write distinct keys on B and C while disconnected.
    {
        let mut txn = store_b.begin_optimistic();
        txn.put_crdt_lww(Key::parse("crdt:only_on_b").unwrap(), b"b_data".to_vec())
            .unwrap();
        txn.commit().await.unwrap();
    }
    {
        let mut txn = store_c.begin_optimistic();
        txn.put_crdt_lww(Key::parse("crdt:only_on_c").unwrap(), b"c_data".to_vec())
            .unwrap();
        txn.commit().await.unwrap();
    }

    // Bring B and C back online knowing only A's address.
    let t_b2 = IrohTransport::bind(mk_cfg(sk_b).with_bootstrap_addrs([addr_a.clone()]))
        .await
        .unwrap();
    let t_c2 = IrohTransport::bind(mk_cfg(sk_c).with_bootstrap_addrs([addr_a]))
        .await
        .unwrap();

    let eng_b2 = SyncEngine::with_broadcast(
        store_b.clone(),
        WatchBus::new(128),
        Arc::clone(&t_b2),
        Arc::clone(&t_b2),
        Arc::clone(&t_b2),
        fast_sync_config(),
    );
    let eng_c2 = SyncEngine::with_broadcast(
        store_c.clone(),
        WatchBus::new(128),
        Arc::clone(&t_c2),
        Arc::clone(&t_c2),
        Arc::clone(&t_c2),
        fast_sync_config(),
    );
    let _hb2 = eng_b2.start();
    let _hc2 = eng_c2.start();

    let ok = wait_until(Duration::from_secs(8), || {
        t_a.is_peer_online(&peer_b)
            && t_a.is_peer_online(&peer_c)
            && eng_a.metrics().auto_catchups > catchups_before
            && store_a.state_hash().ok() == store_b.state_hash().ok()
            && store_a.state_hash().ok() == store_c.state_hash().ok()
    })
    .await;
    assert!(
        ok,
        "A did not recover cluster and auto_catchups after all peers returned: a_online={:?}, b_online={:?}, c_online={:?}, catchups_before={}, catchups_now={}, hashes_ab={}, hashes_ac={}, metrics_a={:?}, metrics_b={:?}, metrics_c={:?}",
        t_a.online_peers(),
        t_b2.online_peers(),
        t_c2.online_peers(),
        catchups_before,
        eng_a.metrics().auto_catchups,
        store_a.state_hash().ok() == store_b.state_hash().ok(),
        store_a.state_hash().ok() == store_c.state_hash().ok(),
        t_a.metrics(),
        t_b2.metrics(),
        t_c2.metrics(),
    );

    eng_a.shutdown();
    eng_b2.shutdown();
    eng_c2.shutdown();
    t_a.close().await;
    t_b2.close().await;
    t_c2.close().await;
}

/// Criterion 2: Gossip receiver stream supervisor recovers automatically after stream failure,
/// increments gossip_resubscribes, restores gossip broadcast delivery, and close() exits cleanly.
#[tokio::test]
async fn t_7x24_03_gossip_supervisor_self_heals_and_closes_cleanly() {
    let topic = IrohConfig::random_topic_id();
    let cfg_a = IrohConfig::offline_local()
        .with_topic_id(topic)
        .with_mdns(false)
        .with_heartbeat_interval(Duration::from_millis(120))
        .with_reconnect_initial_backoff(Duration::from_millis(50))
        .with_reconnect_max_backoff(Duration::from_millis(200));
    let cfg_b = IrohConfig::offline_local()
        .with_topic_id(topic)
        .with_mdns(false)
        .with_heartbeat_interval(Duration::from_millis(120))
        .with_reconnect_initial_backoff(Duration::from_millis(50))
        .with_reconnect_max_backoff(Duration::from_millis(200));

    let t_a = IrohTransport::bind(cfg_a).await.unwrap();
    let t_b = IrohTransport::bind(cfg_b).await.unwrap();
    let peer_a = *t_a.local_peer();
    let peer_b = *t_b.local_peer();

    t_b.register_peer(t_a.addr());
    t_a.connect_peer(t_b.addr()).await.unwrap();

    let store_a = make_mem_store(peer_a);
    let store_b = make_mem_store(peer_b);

    let eng_a = SyncEngine::with_broadcast(
        store_a.clone(),
        WatchBus::new(128),
        Arc::clone(&t_a),
        Arc::clone(&t_a),
        Arc::clone(&t_a),
        fast_sync_config(),
    );
    let eng_b = SyncEngine::with_broadcast(
        store_b.clone(),
        WatchBus::new(128),
        Arc::clone(&t_b),
        Arc::clone(&t_b),
        Arc::clone(&t_b),
        fast_sync_config(),
    );
    let _ha = eng_a.start();
    let _hb = eng_b.start();

    assert!(
        wait_until(Duration::from_secs(5), || {
            t_a.is_peer_online(&peer_b)
                && t_b.is_peer_online(&peer_a)
                && t_b.metrics().heartbeats_received > 0
        })
        .await
    );

    // Inject an unexpected gossip receiver stream failure on node B.
    let resub_before = t_b.metrics().gossip_resubscribes;
    t_b.simulate_gossip_stream_failure();

    // Supervisor must automatically back off, re-subscribe to topic_id, and increment gossip_resubscribes.
    assert!(
        wait_until(Duration::from_secs(5), || {
            t_b.metrics().gossip_resubscribes > resub_before
        })
        .await,
        "gossip supervisor did not auto-resubscribe after stream failure"
    );

    // After self-heal, fresh gossip broadcasts from A must still arrive on B via gossip!
    let gossip_rx_before = t_b.metrics().gossip_frames_received;
    let key = Key::parse("crdt:after_gossip_heal").unwrap();
    {
        let mut txn = store_a.begin_optimistic();
        txn.put_crdt_lww(key.clone(), b"healed_payload".to_vec())
            .unwrap();
        txn.commit().await.unwrap();
    }

    assert!(
        wait_until(Duration::from_secs(5), || {
            store_b
                .begin_read()
                .ok()
                .and_then(|r| r.get_live_value(&key).ok().flatten())
                == Some(b"healed_payload".to_vec())
                && t_b.metrics().gossip_frames_received > gossip_rx_before
        })
        .await,
        "gossip broadcast did not resume after supervisor self-heal"
    );

    // Graceful close must terminate all background tasks cleanly within timeout.
    eng_a.shutdown();
    eng_b.shutdown();
    tokio::time::timeout(Duration::from_secs(5), async {
        t_a.close().await;
        t_b.close().await;
    })
    .await
    .expect("IrohTransport::close hung instead of exiting cleanly");
}

/// Criterion 3: Liveness TTL evicts stale gossip-only peers (no direct conn & no heartbeat past TTL),
/// increments liveness_expirations, and SyncEngine patrol automatically calls on_peer_disconnected()
/// to clear stale remote state hash / peer status so SYNC lock quorum is not blocked by ghosts.
#[tokio::test]
async fn t_7x24_04_liveness_ttl_evicts_stale_peer_and_sync_engine_cleans_up() {
    let topic = IrohConfig::random_topic_id();

    // Node A has short liveness TTL (250ms).
    let t_a = IrohTransport::bind(
        IrohConfig::offline_local()
            .with_topic_id(topic)
            .with_mdns(false)
            .with_heartbeat_interval(Duration::from_millis(100))
            .with_peer_liveness_ttl(Duration::from_millis(250))
            .with_reconnect_initial_backoff(Duration::from_secs(30))
            .with_reconnect_max_backoff(Duration::from_secs(30)),
    )
    .await
    .unwrap();

    // Node B has a very long heartbeat interval (60s) so after initial heartbeat it goes silent.
    let t_b = IrohTransport::bind(
        IrohConfig::offline_local()
            .with_topic_id(topic)
            .with_mdns(false)
            .with_heartbeat_interval(Duration::from_secs(60))
            .with_peer_liveness_ttl(Duration::from_secs(180))
            .with_reconnect_initial_backoff(Duration::from_secs(30))
            .with_reconnect_max_backoff(Duration::from_secs(30)),
    )
    .await
    .unwrap();

    let peer_a = *t_a.local_peer();
    let peer_b = *t_b.local_peer();

    t_b.register_peer(t_a.addr());
    t_a.connect_peer(t_b.addr()).await.unwrap();

    let store_a = make_mem_store(peer_a);
    let store_b = make_mem_store(peer_b);

    let eng_a = SyncEngine::with_broadcast(
        store_a.clone(),
        WatchBus::new(128),
        Arc::clone(&t_a),
        Arc::clone(&t_a),
        Arc::clone(&t_a),
        fast_sync_config(),
    );
    let eng_b = SyncEngine::with_broadcast(
        store_b.clone(),
        WatchBus::new(128),
        Arc::clone(&t_b),
        Arc::clone(&t_b),
        Arc::clone(&t_b),
        fast_sync_config(),
    );
    let _ha = eng_a.start();
    let _hb = eng_b.start();

    // Ensure both gossip heartbeat and cached remote state_hash are populated on A.
    t_b.broadcast_heartbeat().await;
    eng_b.broadcast_heartbeat().await.unwrap();
    assert!(
        wait_until(Duration::from_secs(5), || {
            t_a.is_peer_online(&peer_b)
                && t_a.metrics().heartbeats_received > 0
                && eng_a.cached_peer_state_hash(&peer_b).is_some()
        })
        .await,
        "A did not observe B heartbeat and remote state_hash"
    );

    // Stop B's sync engine (so B stops sending gossip hints) and sever direct connection on both sides,
    // leaving B as a "false-online" gossip-only ghost with no heartbeats for 60s.
    eng_b.shutdown();
    t_a.disconnect_direct_peer(&peer_b).await;
    t_b.disconnect_direct_peer(&peer_a).await;

    // Wait for liveness TTL (250ms) to expire and evict B from gossip_neighbors & online_peers.
    assert!(
        wait_until(Duration::from_secs(4), || {
            !t_a.is_peer_online(&peer_b) && t_a.metrics().liveness_expirations >= 1
        })
        .await,
        "stale gossip-only peer B was not evicted after peer_liveness_ttl"
    );

    // SyncEngine's patrol loop must detect prev_online -> current departure and call on_peer_disconnected(&peer_b),
    // clearing cached_peer_state_hash(&peer_b).
    assert!(
        wait_until(Duration::from_secs(4), || {
            eng_a.cached_peer_state_hash(&peer_b).is_none()
        })
        .await,
        "SyncEngine patrol did not clean up disconnected peer B's cached state_hash"
    );

    // With ghost peer evicted, A alone can acquire a SYNC lock without being blocked by ghost B.
    eng_a.catch_up_and_go_online().await.unwrap();
    let lease = eng_a
        .acquire_pessimistic_lock(
            KeyPrefixFilter::parse("sync:solo_").unwrap(),
            Duration::from_secs(5),
        )
        .await
        .expect("SYNC lock should succeed once ghost peer is evicted");
    eng_a.release_pessimistic_lock(&lease).await;

    eng_a.shutdown();
    t_a.close().await;
    t_b.close().await;
}

/// Criterion 4: Cluster identity & membership persisted to locl: survive full restart
/// (reopening on-disk redb KvStore + IrohTransport + SyncEngine), preserving IrohPeerId,
/// automatically reconnecting to original cluster peers and converging data.
/// Calling remove_peer persists the removal so after restart the removed peer is never re-admitted
/// or reconnected.
#[tokio::test]
async fn t_7x24_05_locl_cluster_state_persistence_full_restart_and_remove_peer() {
    let dir_a = tempfile::tempdir().unwrap();
    let dir_b = tempfile::tempdir().unwrap();
    let db_a_path = dir_a.path().join("node_a.redb");
    let db_b_path = dir_b.path().join("node_b.redb");

    let topic = IrohConfig::random_topic_id();

    // First boot: generate identities and open persistent file-backed KvStores.
    let sk_a = SecretKey::generate();
    let sk_b = SecretKey::generate();
    let peer_a = IrohPeerId(sk_a.public());
    let peer_b = IrohPeerId(sk_b.public());

    let store_a1 = KvStore::open_file(
        &db_a_path,
        Arc::new(HlcClock::new(peer_a, Arc::new(SystemTimeSource))),
    )
    .unwrap();
    let store_b1 = KvStore::open_file(
        &db_b_path,
        Arc::new(HlcClock::new(peer_b, Arc::new(SystemTimeSource))),
    )
    .unwrap();

    let base_cfg = || {
        IrohConfig::offline_local()
            .with_mdns(false)
            .with_heartbeat_interval(Duration::from_millis(120))
            .with_peer_liveness_ttl(Duration::from_millis(360))
            .with_reconnect_initial_backoff(Duration::from_millis(80))
            .with_reconnect_max_backoff(Duration::from_millis(350))
            .with_reconnect_dial_timeout(Duration::from_millis(500))
            .with_persist_min_interval(Duration::from_millis(50))
    };

    let t_a1 = IrohTransport::bind_with_store(
        base_cfg().with_secret_key(sk_a).with_topic_id(topic),
        store_a1.clone(),
    )
    .await
    .unwrap();
    let t_b1 = IrohTransport::bind_with_store(
        base_cfg().with_secret_key(sk_b),
        store_b1.clone(),
    )
    .await
    .unwrap();

    // Join B to A via invite ticket; both sides auto-persist cluster state to locl:.
    let ticket = t_a1.create_invite_ticket();
    t_b1.join_via_ticket(&ticket).await.unwrap();

    assert!(
        wait_until(Duration::from_secs(5), || {
            let cs_a = ClusterStateStore::new(store_a1.clone()).load().ok().flatten();
            let cs_b = ClusterStateStore::new(store_b1.clone()).load().ok().flatten();
            match (cs_a, cs_b) {
                (Some(sa), Some(sb)) => {
                    sa.schema_version == CLUSTER_STATE_SCHEMA_VERSION
                        && sb.schema_version == CLUSTER_STATE_SCHEMA_VERSION
                        && sa.allowlist_peers().unwrap().contains(&peer_b)
                        && sb.allowlist_peers().unwrap().contains(&peer_a)
                        && sb.topic_id() == topic
                }
                _ => false,
            }
        })
        .await,
        "cluster state was not persisted to locl: on both nodes"
    );

    // Confirm locl: cluster state is never included in synced records.
    assert!(store_a1.all_synced_records().unwrap().is_empty());
    assert!(store_b1.all_synced_records().unwrap().is_empty());

    // Write a key on A while B is being shut down for full restart.
    let eng_a1 = SyncEngine::with_broadcast(
        store_a1.clone(),
        WatchBus::new(128),
        Arc::clone(&t_a1),
        Arc::clone(&t_a1),
        Arc::clone(&t_a1),
        fast_sync_config(),
    );
    let _ha1 = eng_a1.start();

    // Full shutdown of B (transport + store dropped).
    t_b1.close().await;
    store_b1.flush().await.unwrap();
    drop(t_b1);
    drop(store_b1);

    // While B is completely down, A writes new data.
    {
        let mut txn = store_a1.begin_optimistic();
        txn.put_crdt_lww(Key::parse("crdt:written_before_b_reboot").unwrap(), b"persisted_sync".to_vec())
            .unwrap();
        txn.commit().await.unwrap();
    }

    // Simulate full process restart of B: reopen redb file from disk, restore SecretKey & config
    // purely from locl:_slfdb/cluster_state without passing topic_id, secret_key, or peer addrs.
    let dummy_peer = IrohPeerId(SecretKey::generate().public());
    let probe_store = KvStore::open_file(
        &db_b_path,
        Arc::new(HlcClock::new(dummy_peer, Arc::new(SystemTimeSource))),
    )
    .unwrap();
    let restored_sk_b = ClusterStateStore::new(probe_store.clone())
        .load_or_generate_secret_key()
        .unwrap();
    assert_eq!(IrohPeerId(restored_sk_b.public()), peer_b);
    drop(probe_store);

    let store_b2 = KvStore::open_file(
        &db_b_path,
        Arc::new(HlcClock::new(
            IrohPeerId(restored_sk_b.public()),
            Arc::new(SystemTimeSource),
        )),
    )
    .unwrap();

    let t_b2 = IrohTransport::bind_with_store(base_cfg(), store_b2.clone())
        .await
        .unwrap();
    assert_eq!(*t_b2.local_peer(), peer_b);
    assert_eq!(t_b2.topic_id(), topic);
    assert!(t_b2.allowlist().is_allowed(&peer_a));

    let eng_b2 = SyncEngine::with_broadcast(
        store_b2.clone(),
        WatchBus::new(128),
        Arc::clone(&t_b2),
        Arc::clone(&t_b2),
        Arc::clone(&t_b2),
        fast_sync_config(),
    );
    let _hb2 = eng_b2.start();

    // B must automatically reconnect to A and catch up the missed data without manual connect_peer.
    assert!(
        wait_until(Duration::from_secs(8), || {
            t_b2.is_peer_online(&peer_a)
                && t_a1.is_peer_online(&peer_b)
                && store_b2
                    .begin_read()
                    .ok()
                    .and_then(|r| {
                        r.get_live_value(&Key::parse("crdt:written_before_b_reboot").unwrap())
                            .ok()
                            .flatten()
                    })
                    == Some(b"persisted_sync".to_vec())
        })
        .await,
        "restarted node B did not automatically reconnect and sync from persisted locl: state"
    );

    // Now test remove_peer persistence: A removes B, restarts from disk, and must NOT re-allow or reconnect B.
    assert!(t_a1.remove_peer(&peer_b).await);
    let persisted_after_remove = ClusterStateStore::new(store_a1.clone())
        .load()
        .unwrap()
        .unwrap();
    assert!(
        !persisted_after_remove
            .allowlist_peers()
            .unwrap()
            .contains(&peer_b)
    );
    assert!(
        persisted_after_remove
            .known_addrs
            .iter()
            .all(|a| IrohPeerId(a.id) != peer_b)
    );

    let _ = eng_a1.shutdown_graceful(Duration::from_secs(3)).await;
    t_a1.close().await;
    let _ = _ha1.await;
    drop(eng_a1);
    drop(t_a1);
    store_a1.flush().await.unwrap();
    drop(store_a1);

    // Reopen A from disk.
    let store_a2 = KvStore::open_file(
        &db_a_path,
        Arc::new(HlcClock::new(peer_a, Arc::new(SystemTimeSource))),
    )
    .unwrap();
    let t_a2 = IrohTransport::bind_with_store(base_cfg(), store_a2.clone())
        .await
        .unwrap();
    assert_eq!(*t_a2.local_peer(), peer_a);
    assert!(!t_a2.allowlist().is_allowed(&peer_b));
    assert!(t_a2.known_peer_addr(&peer_b).is_none());

    // Wait briefly and verify A2 never reconnects to removed peer B.
    tokio::time::sleep(Duration::from_millis(400)).await;
    assert!(!t_a2.is_peer_online(&peer_b));
    assert_eq!(t_a2.metrics().reconnect_attempts, 0);

    eng_b2.shutdown();
    t_b2.close().await;
    t_a2.close().await;
}

/// Verify deduplication and throttling of persisted state writes, plus schema roundtrip.
#[tokio::test]
async fn t_7x24_06_persistence_dedup_and_clean_close() {
    let sk = SecretKey::generate();
    let peer = IrohPeerId(sk.public());
    let store = make_mem_store(peer);
    let topic = IrohConfig::random_topic_id();

    let t = IrohTransport::bind_with_store(
        IrohConfig::offline_local()
            .with_secret_key(sk)
            .with_topic_id(topic)
            .with_mdns(false)
            .with_persist_min_interval(Duration::from_millis(100)),
        store.clone(),
    )
    .await
    .unwrap();

    let peer_other = SecretKey::generate().public();
    let mut addrs = BTreeSet::new();
    addrs.insert(TransportAddr::Ip(SocketAddr::new(
        IpAddr::V4(Ipv4Addr::LOCALHOST),
        5555,
    )));
    let ep = EndpointAddr {
        id: peer_other,
        addrs,
    };

    t.register_peer(ep.clone());
    assert!(
        wait_until(Duration::from_secs(2), || {
            ClusterStateStore::new(store.clone())
                .load()
                .ok()
                .flatten()
                .is_some_and(|s| s.allowlist_peers().unwrap().contains(&IrohPeerId(peer_other)))
        })
        .await
    );

    // Calling persist_cluster_state_now repeatedly with unchanged state is a deduplicated no-op.
    let commits_before = store.metrics().commands_committed;
    t.persist_cluster_state_now().await.unwrap();
    t.persist_cluster_state_now().await.unwrap();
    assert_eq!(store.metrics().commands_committed, commits_before);

    // Clean close exits promptly without leaking tasks.
    let snapshot: PersistedClusterState = t.snapshot_cluster_state();
    assert_eq!(snapshot.topic_id(), topic);
    tokio::time::timeout(Duration::from_secs(5), t.close())
        .await
        .expect("transport close timed out");
}
