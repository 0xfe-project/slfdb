use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::{Duration, Instant};

use iroh::{EndpointAddr, SecretKey, TransportAddr};
use slfdb_core::{HlcClock, Key, KeyPrefixFilter, SystemTimeSource};
use slfdb_net_iroh::{
    ETA_OFFICIAL_RELAY_URL, InviteTicket, IrohConfig, IrohNetError, IrohPeerId, IrohTransport,
    RelaySettings,
};
use slfdb_store::KvStore;
use slfdb_sync::{
    PeerPresence, PeerStatus, SyncConfig, SyncEngine, SyncMessage, TopicBroadcast, Transport,
    WireRecord, encode_to_frames,
};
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

fn make_store(peer: IrohPeerId) -> KvStore<IrohPeerId> {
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

#[tokio::test]
async fn t_iroh_01_loopback_two_node_reconciliation() {
    let t_a = IrohTransport::bind_minimal().await.unwrap();
    let t_b = IrohTransport::bind_minimal().await.unwrap();

    t_b.register_peer(t_a.addr());
    let peer_b = t_a.connect_peer(t_b.addr()).await.unwrap();

    let store_a = make_store(*t_a.local_peer());
    let store_b = make_store(*t_b.local_peer());

    let mut opt_a = store_a.begin_optimistic();
    opt_a
        .put_crdt_lww(Key::parse("crdt:hello").unwrap(), b"from_a".to_vec())
        .unwrap();
    opt_a.commit().await.unwrap();

    let mut opt_b = store_b.begin_optimistic();
    opt_b
        .put_crdt_lww(Key::parse("crdt:world").unwrap(), b"from_b".to_vec())
        .unwrap();
    opt_b.commit().await.unwrap();

    let eng_a = SyncEngine::new(
        store_a.clone(),
        WatchBus::new(128),
        Arc::clone(&t_a),
        Arc::clone(&t_a),
        SyncConfig::default(),
    );
    let eng_b = SyncEngine::new(
        store_b.clone(),
        WatchBus::new(128),
        Arc::clone(&t_b),
        Arc::clone(&t_b),
        SyncConfig::default(),
    );
    let _ha = eng_a.start();
    let _hb = eng_b.start();

    assert!(
        wait_until(Duration::from_secs(3), || {
            t_a.is_peer_online(&peer_b) && t_b.is_peer_online(t_a.local_peer())
        })
        .await
    );

    let summary = eng_a.reconcile_with_peer(&peer_b).await.unwrap();
    assert!(summary.records_received >= 1 || summary.records_sent >= 1);

    assert_eq!(store_a.state_hash().unwrap(), store_b.state_hash().unwrap());
    assert_eq!(
        store_a
            .begin_read()
            .unwrap()
            .get_live_value(&Key::parse("crdt:world").unwrap())
            .unwrap(),
        Some(b"from_b".to_vec())
    );
    assert_eq!(
        store_b
            .begin_read()
            .unwrap()
            .get_live_value(&Key::parse("crdt:hello").unwrap())
            .unwrap(),
        Some(b"from_a".to_vec())
    );

    eng_a.shutdown();
    eng_b.shutdown();
    t_a.close().await;
    t_b.close().await;
}

#[tokio::test]
async fn t_iroh_02_router_multiprotocol_gossip_and_slfdb_alpn() {
    let topic = IrohConfig::random_topic_id();
    let cfg_a = IrohConfig::offline_local()
        .with_topic_id(topic)
        .with_heartbeat_interval(Duration::from_millis(200));
    let cfg_b = IrohConfig::offline_local()
        .with_topic_id(topic)
        .with_heartbeat_interval(Duration::from_millis(200));

    let t_a = IrohTransport::bind(cfg_a).await.unwrap();
    let t_b = IrohTransport::bind(cfg_b).await.unwrap();

    t_b.register_peer(t_a.addr());
    let peer_b = t_a.connect_peer(t_b.addr()).await.unwrap();

    let store_a = make_store(*t_a.local_peer());
    let store_b = make_store(*t_b.local_peer());

    let eng_a = SyncEngine::new(
        store_a.clone(),
        WatchBus::new(128),
        Arc::clone(&t_a),
        Arc::clone(&t_a),
        SyncConfig::default(),
    );
    let eng_b = SyncEngine::new(
        store_b.clone(),
        WatchBus::new(128),
        Arc::clone(&t_b),
        Arc::clone(&t_b),
        SyncConfig::default(),
    );
    let _ha = eng_a.start();
    let _hb = eng_b.start();

    // Wait until gossip neighbors and heartbeats are established across the Router.
    assert!(
        wait_until(Duration::from_secs(5), || {
            t_a.is_peer_online(&peer_b)
                && t_b.is_peer_online(t_a.local_peer())
                && t_b.metrics().heartbeats_received > 0
        })
        .await,
        "gossip mesh did not establish in time"
    );

    // 1. Small crdt: and docs: updates travel over iroh-gossip via TopicBroadcast.
    let small_crdt_key = Key::parse("crdt:small_note").unwrap();
    let small_doc_key = Key::parse("docs:note1").unwrap();
    let doc_update = make_doc_update(1, "hello via gossip");
    {
        let mut txn = store_a.begin_optimistic();
        txn.put_crdt_lww(small_crdt_key.clone(), b"tiny-payload".to_vec())
            .unwrap();
        txn.apply_doc_update(small_doc_key.clone(), doc_update)
            .unwrap();
        txn.commit().await.unwrap();
    }
    let rec_crdt = store_a.get(&small_crdt_key).unwrap().unwrap();
    let rec_doc = store_a.get(&small_doc_key).unwrap().unwrap();
    let push_msg = SyncMessage::PushBatchReq {
        batch_id: 9001,
        cursor: 0,
        total_batches: 1,
        records: vec![
            WireRecord::from_stored(&rec_crdt),
            WireRecord::from_stored(&rec_doc),
        ],
    };
    let frames = encode_to_frames(9001, &push_msg, 4096).unwrap();
    for frame in frames {
        t_a.broadcast_frame(frame).await.unwrap();
    }

    assert!(
        wait_until(Duration::from_secs(5), || {
            store_b
                .begin_read()
                .ok()
                .and_then(|r| r.get_live_value(&small_crdt_key).ok().flatten())
                == Some(b"tiny-payload".to_vec())
                && store_b.get(&small_doc_key).ok().flatten().is_some()
        })
        .await,
        "small crdt:/docs: gossip broadcast was not applied on peer B"
    );
    assert!(t_a.metrics().gossip_frames_sent >= 2);
    assert!(t_b.metrics().gossip_frames_received >= 2);

    // 2. Large payload (96 KiB > 64 KiB gossip limit) travels over SLFDB_ALPN reconciliation.
    let large_key = Key::parse("crdt:large_blob").unwrap();
    let large_val = vec![0x5Au8; 96 * 1024];
    {
        let mut txn = store_a.begin_optimistic();
        txn.put_crdt_lww(large_key.clone(), large_val.clone())
            .unwrap();
        txn.commit().await.unwrap();
    }
    let direct_sent_before = t_a.metrics().direct_frames_sent;
    let summary = eng_a.reconcile_with_peer(&peer_b).await.unwrap();
    assert!(summary.records_sent >= 1 || summary.records_received >= 1);
    assert_eq!(
        store_b
            .begin_read()
            .unwrap()
            .get_live_value(&large_key)
            .unwrap(),
        Some(large_val)
    );
    assert!(t_a.metrics().direct_frames_sent > direct_sent_before);
    assert!(t_b.metrics().direct_frames_received > 0);

    // 3. Pessimistic lock + sync: commit travels over SLFDB_ALPN.
    eng_a.catch_up_and_go_online().await.unwrap();
    eng_b.catch_up_and_go_online().await.unwrap();
    assert!(
        wait_until(Duration::from_secs(3), || {
            eng_a.peer_status(&peer_b) == PeerStatus::Online
                && eng_b.peer_status(t_a.local_peer()) == PeerStatus::Online
        })
        .await
    );

    let sync_key = Key::parse("sync:order_42").unwrap();
    let prefix = KeyPrefixFilter::parse("sync:order_").unwrap();
    let cs = eng_a
        .run_pessimistic_txn(prefix, Duration::from_secs(5), |txn| {
            txn.set(sync_key.clone(), b"committed-over-slfdb-alpn".to_vec())?;
            Ok(())
        })
        .await
        .unwrap();
    assert_eq!(cs.ops.len(), 1);
    assert_eq!(
        store_b
            .begin_read()
            .unwrap()
            .get_live_value(&sync_key)
            .unwrap(),
        Some(b"committed-over-slfdb-alpn".to_vec())
    );
    assert_eq!(store_a.state_hash().unwrap(), store_b.state_hash().unwrap());

    eng_a.shutdown();
    eng_b.shutdown();
    t_a.close().await;
    t_b.close().await;
}

#[tokio::test]
async fn t_iroh_03_invite_ticket_join_and_allowlist_rejection() {
    let topic = IrohConfig::random_topic_id();
    let t_a = IrohTransport::bind(
        IrohConfig::offline_local()
            .with_topic_id(topic)
            .with_mdns(false)
            .with_heartbeat_interval(Duration::from_millis(200)),
    )
    .await
    .unwrap();

    let store_a = make_store(*t_a.local_peer());
    let eng_a = SyncEngine::new(
        store_a.clone(),
        WatchBus::new(128),
        Arc::clone(&t_a),
        Arc::clone(&t_a),
        SyncConfig::default(),
    );
    let _ha = eng_a.start();

    // Issue an invite ticket, round-trip through string encoding, and join node B.
    let ticket_str = t_a.create_invite_ticket().encode().unwrap();
    let decoded_ticket = InviteTicket::decode(&ticket_str).unwrap();

    let t_b = IrohTransport::bind_and_join_ticket(
        IrohConfig::offline_local()
            .with_mdns(false)
            .with_heartbeat_interval(Duration::from_millis(200)),
        &decoded_ticket,
    )
    .await
    .unwrap();
    let peer_b = *t_b.local_peer();

    assert!(t_a.allowlist().is_allowed(&peer_b));
    assert!(t_b.allowlist().is_allowed(t_a.local_peer()));
    assert!(
        wait_until(Duration::from_secs(3), || {
            t_a.is_peer_online(&peer_b) && t_b.is_peer_online(t_a.local_peer())
        })
        .await
    );
    assert!(t_a.known_peer_addr(&peer_b).is_some());

    // Stranger C is NOT in A's allowlist.
    let t_c = IrohTransport::bind(IrohConfig::offline_local().with_mdns(false))
        .await
        .unwrap();
    let peer_c = *t_c.local_peer();

    // 1. Forged ticket with wrong secret is rejected.
    let mut forged = decoded_ticket.clone();
    forged.invite_secret = [0xFF; 32];
    let join_err = t_c.join_via_ticket(&forged).await.unwrap_err();
    assert!(matches!(join_err, IrohNetError::InviteRejected(_)));
    assert!(!t_a.allowlist().is_allowed(&peer_c));

    // 2. Direct SLFDB_ALPN connect from stranger C to A is rejected by AllowlistHook.
    let rejected_before = t_a.metrics().rejected_connections;
    let connect_res = t_c.connect_peer(t_a.addr()).await;
    // Either handshake fails immediately on C or A closes the connection immediately with 403.
    if connect_res.is_ok() {
        let rogue_store = make_store(peer_c);
        let mut opt = rogue_store.begin_optimistic();
        opt.put_crdt_lww(Key::parse("crdt:evil").unwrap(), b"pwned".to_vec())
            .unwrap();
        opt.commit().await.unwrap();
        let rec = rogue_store.get(&Key::parse("crdt:evil").unwrap()).unwrap().unwrap();
        let frames = encode_to_frames(
            77,
            &SyncMessage::PushBatchReq {
                batch_id: 77,
                cursor: 0,
                total_batches: 1,
                records: vec![WireRecord::from_stored(&rec)],
            },
            4096,
        )
        .unwrap();
        for f in frames {
            let _ = t_c.send_frame(t_a.local_peer(), f).await;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    assert!(!t_a.is_peer_online(&peer_c));
    assert!(!t_a.allowlist().is_allowed(&peer_c));
    assert!(t_a.metrics().rejected_connections > rejected_before);
    assert!(store_a.get(&Key::parse("crdt:evil").unwrap()).unwrap().is_none());

    // 3. Removing B from A's allowlist severs B's online presence and blocks future writes.
    assert!(t_a.remove_peer(&peer_b).await);
    assert!(!t_a.allowlist().is_allowed(&peer_b));
    assert!(!t_a.is_peer_online(&peer_b));

    let store_b = make_store(peer_b);
    let mut opt_b = store_b.begin_optimistic();
    opt_b
        .put_crdt_lww(Key::parse("crdt:after_kick").unwrap(), b"denied".to_vec())
        .unwrap();
    opt_b.commit().await.unwrap();
    let rec_kick = store_b
        .get(&Key::parse("crdt:after_kick").unwrap())
        .unwrap()
        .unwrap();
    let frames = encode_to_frames(
        88,
        &SyncMessage::PushBatchReq {
            batch_id: 88,
            cursor: 0,
            total_batches: 1,
            records: vec![WireRecord::from_stored(&rec_kick)],
        },
        4096,
    )
    .unwrap();
    for f in frames {
        let _ = t_b.send_frame(t_a.local_peer(), f).await;
    }
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(!t_a.is_peer_online(&peer_b));
    assert!(store_a.get(&Key::parse("crdt:after_kick").unwrap()).unwrap().is_none());

    eng_a.shutdown();
    t_a.close().await;
    t_b.close().await;
    t_c.close().await;
}

#[tokio::test]
async fn t_iroh_04_node_restart_offline_presence_and_catch_up() {
    let topic = IrohConfig::random_topic_id();
    let sk_b = SecretKey::generate();
    let peer_b = IrohPeerId(sk_b.public());

    let t_a = IrohTransport::bind(
        IrohConfig::offline_local()
            .with_topic_id(topic)
            .with_mdns(false)
            .with_heartbeat_interval(Duration::from_millis(200)),
    )
    .await
    .unwrap();
    let t_b1 = IrohTransport::bind(
        IrohConfig::offline_local()
            .with_topic_id(topic)
            .with_secret_key(sk_b.clone())
            .with_mdns(false)
            .with_heartbeat_interval(Duration::from_millis(200)),
    )
    .await
    .unwrap();

    t_b1.register_peer(t_a.addr());
    t_a.connect_peer(t_b1.addr()).await.unwrap();

    let store_a = make_store(*t_a.local_peer());
    let store_b = make_store(peer_b);

    let eng_a = SyncEngine::new(
        store_a.clone(),
        WatchBus::new(128),
        Arc::clone(&t_a),
        Arc::clone(&t_a),
        SyncConfig::default(),
    );
    let eng_b1 = SyncEngine::new(
        store_b.clone(),
        WatchBus::new(128),
        Arc::clone(&t_b1),
        Arc::clone(&t_b1),
        SyncConfig::default(),
    );
    let _ha = eng_a.start();
    let _hb1 = eng_b1.start();

    assert!(
        wait_until(Duration::from_secs(3), || {
            t_a.is_peer_online(&peer_b) && t_b1.is_peer_online(t_a.local_peer())
        })
        .await
    );

    // Initial write & sync.
    {
        let mut txn = store_a.begin_optimistic();
        txn.put_crdt_lww(Key::parse("crdt:initial").unwrap(), b"v1".to_vec())
            .unwrap();
        txn.commit().await.unwrap();
    }
    eng_b1.catch_up_and_go_online().await.unwrap();
    assert_eq!(store_a.state_hash().unwrap(), store_b.state_hash().unwrap());

    // Shut down node B and verify node A detects B going offline.
    eng_b1.shutdown();
    t_b1.close().await;
    assert!(
        wait_until(Duration::from_secs(5), || !t_a.is_peer_online(&peer_b)).await,
        "node A did not detect node B going offline"
    );
    eng_a.on_peer_disconnected(&peer_b);

    // While B is offline, A writes new crdt: and docs: records.
    {
        let mut txn = store_a.begin_optimistic();
        txn.put_crdt_lww(Key::parse("crdt:missed_while_offline").unwrap(), b"v2".to_vec())
            .unwrap();
        txn.apply_doc_update(
            Key::parse("docs:offline_doc").unwrap(),
            make_doc_update(2, "written while B was down"),
        )
        .unwrap();
        txn.commit().await.unwrap();
    }

    // Restart node B with the same SecretKey and reconnect to A.
    let t_b2 = IrohTransport::bind(
        IrohConfig::offline_local()
            .with_topic_id(topic)
            .with_secret_key(sk_b)
            .with_mdns(false)
            .with_heartbeat_interval(Duration::from_millis(200)),
    )
    .await
    .unwrap();
    t_b2.connect_peer(t_a.addr()).await.unwrap();

    let eng_b2 = SyncEngine::new(
        store_b.clone(),
        WatchBus::new(128),
        Arc::clone(&t_b2),
        Arc::clone(&t_b2),
        SyncConfig::default(),
    );
    let _hb2 = eng_b2.start();

    assert!(
        wait_until(Duration::from_secs(5), || {
            t_a.is_peer_online(&peer_b) && t_b2.is_peer_online(t_a.local_peer())
        })
        .await
    );

    // Automatic catch-up brings B back to Online with full state convergence.
    eng_b2.catch_up_and_go_online().await.unwrap();
    assert_eq!(eng_b2.status(), PeerStatus::Online);
    assert_eq!(store_a.state_hash().unwrap(), store_b.state_hash().unwrap());
    assert_eq!(
        store_b
            .begin_read()
            .unwrap()
            .get_live_value(&Key::parse("crdt:missed_while_offline").unwrap())
            .unwrap(),
        Some(b"v2".to_vec())
    );
    assert!(store_b.get(&Key::parse("docs:offline_doc").unwrap()).unwrap().is_some());

    eng_a.shutdown();
    eng_b2.shutdown();
    t_a.close().await;
    t_b2.close().await;
}

/// Live network smoke test forcing traffic through the self-hosted eta-network official relay
/// (`https://relay.eta.0xfe.tech`). Run manually with:
/// `cargo test -p slfdb-net-iroh -- --ignored --nocapture`
#[tokio::test]
#[ignore]
async fn t_relay_smoke_eta_official_sync_and_pessimistic_lock() {
    let topic = IrohConfig::random_topic_id();
    let t_a = IrohTransport::bind(
        IrohConfig::default()
            .with_topic_id(topic)
            .with_relay(RelaySettings::eta_only())
            .with_mdns(false),
    )
    .await
    .unwrap();
    let t_b = IrohTransport::bind(
        IrohConfig::default()
            .with_topic_id(topic)
            .with_relay(RelaySettings::eta_only())
            .with_mdns(false),
    )
    .await
    .unwrap();

    tokio::time::timeout(Duration::from_secs(15), t_a.endpoint().online())
        .await
        .expect("endpoint A failed to connect to https://relay.eta.0xfe.tech");
    tokio::time::timeout(Duration::from_secs(15), t_b.endpoint().online())
        .await
        .expect("endpoint B failed to connect to https://relay.eta.0xfe.tech");

    // Strip all direct IP addresses from A's EndpointAddr so B must connect strictly via the relay.
    let a_addr_full = t_a.addr();
    let relay_only_addrs: BTreeSet<TransportAddr> = a_addr_full
        .addrs
        .into_iter()
        .filter(|addr| addr.is_relay())
        .collect();
    assert!(
        !relay_only_addrs.is_empty(),
        "expected home relay address from {ETA_OFFICIAL_RELAY_URL}"
    );
    let a_relay_only = EndpointAddr {
        id: a_addr_full.id,
        addrs: relay_only_addrs,
    };

    let ticket = t_a.create_invite_ticket_with_addrs(vec![a_relay_only]);
    let joined = t_b.join_via_ticket(&ticket).await.unwrap();
    assert_eq!(joined, vec![*t_a.local_peer()]);

    let store_a = make_store(*t_a.local_peer());
    let store_b = make_store(*t_b.local_peer());
    let eng_a = SyncEngine::new(
        store_a.clone(),
        WatchBus::new(128),
        Arc::clone(&t_a),
        Arc::clone(&t_a),
        SyncConfig::default(),
    );
    let eng_b = SyncEngine::new(
        store_b.clone(),
        WatchBus::new(128),
        Arc::clone(&t_b),
        Arc::clone(&t_b),
        SyncConfig::default(),
    );
    let _ha = eng_a.start();
    let _hb = eng_b.start();

    assert!(
        wait_until(Duration::from_secs(10), || {
            t_a.is_peer_online(t_b.local_peer()) && t_b.is_peer_online(t_a.local_peer())
        })
        .await
    );

    // Sync a CRDT key across the self-hosted relay.
    {
        let mut txn = store_a.begin_optimistic();
        txn.put_crdt_lww(Key::parse("crdt:relay_hello").unwrap(), b"via-eta-relay".to_vec())
            .unwrap();
        txn.commit().await.unwrap();
    }
    eng_a.catch_up_and_go_online().await.unwrap();
    eng_b.catch_up_and_go_online().await.unwrap();

    assert!(
        wait_until(Duration::from_secs(10), || {
            eng_a.peer_status(t_b.local_peer()) == PeerStatus::Online
                && eng_b.peer_status(t_a.local_peer()) == PeerStatus::Online
        })
        .await
    );

    // Commit a pessimistic lock transaction across the self-hosted relay.
    let sync_key = Key::parse("sync:relay_txn_1").unwrap();
    eng_a
        .run_pessimistic_txn(
            KeyPrefixFilter::parse("sync:relay_").unwrap(),
            Duration::from_secs(10),
            |txn| {
                txn.set(sync_key.clone(), b"locked-over-relay".to_vec())?;
                Ok(())
            },
        )
        .await
        .unwrap();

    assert_eq!(
        store_b
            .begin_read()
            .unwrap()
            .get_live_value(&sync_key)
            .unwrap(),
        Some(b"locked-over-relay".to_vec())
    );
    assert_eq!(store_a.state_hash().unwrap(), store_b.state_hash().unwrap());

    eng_a.shutdown();
    eng_b.shutdown();
    t_a.close().await;
    t_b.close().await;
}
