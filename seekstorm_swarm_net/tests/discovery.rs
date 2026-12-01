//! Discovery invariants. No sockets and no public DHT.

use seekstorm_swarm_net::{
    Announcement, Envelope, MemoryDht, NetError, NodeIdentity, NodeMailbox, ServerReply,
    ShardClaim, ShardRole, SwarmSecret, SwarmSettings, SwarmView, open, open_client,
    payload_hides_index, seal, serve,
};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

fn settings() -> SwarmSettings {
    SwarmSettings {
        suite: "pq1".into(),
        shard_count: 2,
        indexes: vec!["notes".into()],
        port: 7400,
    }
}

fn claim(role: ShardRole, fencing: u64) -> ShardClaim {
    ShardClaim {
        index: "notes".into(),
        shard_id: 0,
        role,
        seq: 1,
        generation: 1,
        fencing,
    }
}

fn announcement(
    node_id: [u8; 32],
    expires_unix: u64,
    role: ShardRole,
    fencing: u64,
) -> Announcement {
    Announcement {
        node_id,
        addresses: vec!["127.0.0.1:1".into()],
        expires_unix,
        shards: vec![claim(role, fencing)],
    }
}

#[test]
fn same_seed_same_swarm_id() {
    let seed = [7u8; 32];
    let left = SwarmSecret::from_seed(seed);
    let right = SwarmSecret::from_seed(seed);
    let settings = settings();
    assert_eq!(
        left.swarm_id(&settings).unwrap(),
        right.swarm_id(&settings).unwrap()
    );
}

#[test]
fn different_secret_cannot_decrypt() {
    let settings = settings();
    let owner = SwarmSecret::from_seed([1u8; 32]);
    let other = SwarmSecret::from_seed([2u8; 32]);
    let identity = NodeIdentity::generate();
    let envelope = seal(
        &announcement(identity.node_id(), 1_700_000_000, ShardRole::Active, 1),
        &owner,
        &settings,
        &identity,
    )
    .unwrap();
    assert!(open(&envelope, &other, &settings).is_err());
    let opened = open(&envelope, &owner, &settings).unwrap();
    assert_eq!(opened.shards[0].role, ShardRole::Active);
    assert_eq!(opened.node_id, identity.node_id());
}

#[test]
fn expired_envelope_leaves_the_view() {
    let mut view = SwarmView::default();
    let node = [9u8; 32];
    view.observe(announcement(node, 100, ShardRole::Active, 1), 50);
    assert_eq!(view.len(), 1);
    view.expire(100);
    assert!(view.is_empty());

    view.observe(announcement(node, 100, ShardRole::Active, 1), 100);
    assert!(view.is_empty());
}

#[test]
fn higher_fencing_token_keeps_the_active_role() {
    let mut view = SwarmView::default();
    let low = [1u8; 32];
    let high = [2u8; 32];
    let now = 10;
    view.observe(announcement(low, 100, ShardRole::Active, 3), now);
    view.observe(announcement(high, 100, ShardRole::Active, 8), now);
    assert_eq!(view.role("notes", 0, &high), Some(ShardRole::Active));
    assert_eq!(view.role("notes", 0, &low), Some(ShardRole::Backup));
}

#[test]
fn gossip_delivers_an_envelope_not_heard_on_multicast() {
    let identity = NodeIdentity::generate();
    let missed = seal(
        &announcement(identity.node_id(), 1_700_000_000, ShardRole::Backup, 1),
        &SwarmSecret::from_seed([9u8; 32]),
        &settings(),
        &identity,
    )
    .unwrap();
    let mut sender = NodeMailbox::default();
    sender.hear_multicast(missed.clone());

    let mut receiver = NodeMailbox::default();
    assert!(!receiver.heard_on_multicast(&missed));
    let delivered = receiver.gossip_from(&sender);
    assert_eq!(delivered.len(), 1);
    assert_eq!(delivered[0].id(), missed.id());
    assert!(!receiver.heard_on_multicast(&missed));
}

#[test]
fn dht_topic_is_the_swarm_id_and_hides_shards() {
    let settings = settings();
    let secret = SwarmSecret::from_seed([5u8; 32]);
    let swarm_id = secret.swarm_id(&settings).unwrap();
    assert_eq!(MemoryDht::topic(&swarm_id), swarm_id);

    let index_name = "index-name-not-on-the-wire-7c2e9a";
    let identity = NodeIdentity::generate();
    let mut announcement = announcement(identity.node_id(), 1_700_000_000, ShardRole::Active, 2);
    announcement.shards[0].index = index_name.into();
    let envelope = seal(&announcement, &secret, &settings, &identity).unwrap();
    let payload = envelope.to_bytes();
    assert!(payload_hides_index(&payload, index_name));

    let mut dht = MemoryDht::default();
    dht.publish(&swarm_id, payload.clone());
    let stored = dht.fetch(&swarm_id);
    assert_eq!(stored.len(), 1);
    assert!(payload_hides_index(&stored[0], index_name));
    assert!(dht.fetch(&[0u8; 32]).is_empty());

    let opened = open(
        &Envelope::from_bytes(&stored[0]).unwrap(),
        &secret,
        &settings,
    )
    .unwrap();
    assert_eq!(opened.shards[0].index, index_name);
}

#[tokio::test]
async fn session_stays_closed_without_mlkem() {
    let server_id = NodeIdentity::generate();
    let client_id = NodeIdentity::generate();
    let called = Arc::new(AtomicBool::new(false));
    let flag = called.clone();
    let (client, server) = tokio::io::duplex(1 << 20);
    let server_task = tokio::spawn(async move {
        serve(server, &server_id, move |_request| {
            flag.store(true, Ordering::SeqCst);
            Box::pin(async { ServerReply::Oplog { records: vec![] } })
        })
        .await
    });
    match open_client(client, &client_id, false).await {
        Err(NetError::ChannelClosed) => {}
        Err(err) => panic!("client error: {err}"),
        Ok(_) => panic!("channel opened without ml-kem"),
    }
    match server_task.await.unwrap() {
        Err(NetError::ChannelClosed) => {}
        Err(err) => panic!("server error: {err}"),
        Ok(()) => panic!("server accepted a session without ml-kem"),
    }
    assert!(!called.load(Ordering::SeqCst));
}

#[tokio::test]
async fn session_pulls_oplog_after_seq() {
    let server_id = NodeIdentity::generate();
    let client_id = NodeIdentity::generate();
    let (client, server) = tokio::io::duplex(1 << 20);
    let server_task = tokio::spawn(async move {
        let records = vec![seekstorm_swarm_net::OplogFrame {
            seq: 4,
            body: b"index".to_vec(),
        }];
        serve(server, &server_id, move |request| {
            let records = records.clone();
            Box::pin(async move {
                match request {
                    seekstorm_swarm_net::ClientRequest::OplogPull { after, .. } => {
                        ServerReply::Oplog {
                            records: records
                                .into_iter()
                                .filter(|record| record.seq > after)
                                .collect(),
                        }
                    }
                    seekstorm_swarm_net::ClientRequest::ShardSearch { .. } => {
                        panic!("active was not asked to search");
                    }
                }
            })
        })
        .await
    });

    let mut session = open_client(client, &client_id, true).await.unwrap();
    let tail = session.pull_oplog(0, 0).await.unwrap();
    assert_eq!(tail.len(), 1);
    assert_eq!(tail[0].seq, 4);
    assert_eq!(tail[0].body, b"index");
    let later = session.pull_oplog(0, 4).await.unwrap();
    assert!(later.is_empty());
    session.shutdown().await.unwrap();
    server_task.await.unwrap().unwrap();
}
