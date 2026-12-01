//! Expired or badly signed envelopes stay out of the cache, and uncommitted
//! search is not answered by a backup.

use seekstorm::oplog::ManifestQuery;
use seekstorm::remote_fanout::{
    FanoutSource, RemoteShardResult, ShardCandidate, committed_summary, plan_fanout,
};
use seekstorm_swarm_net::{
    Announcement, MembershipCache, NodeIdentity, NodeMailbox, ServerReply, SessionPool,
    SessionTable, ShardClaim, ShardRole, SwarmSecret, SwarmSettings, listen_loopback, seal, serve,
};

fn settings() -> SwarmSettings {
    SwarmSettings {
        suite: "pq1".into(),
        shard_count: 2,
        indexes: vec!["notes".into()],
        port: 7400,
    }
}

fn announcement(node_id: [u8; 32], expires_unix: u64, fencing: u64) -> Announcement {
    Announcement {
        node_id,
        addresses: vec!["127.0.0.1:1".into()],
        expires_unix,
        shards: vec![ShardClaim {
            index: "notes".into(),
            shard_id: 0,
            role: ShardRole::Active,
            seq: 4,
            generation: 4,
            fencing,
        }],
    }
}

#[test]
fn expired_or_bad_envelope_is_not_served_and_uncommitted_stays_on_the_active() {
    let settings = settings();
    let secret = SwarmSecret::from_seed([3u8; 32]);
    let other = SwarmSecret::from_seed([4u8; 32]);
    let identity = NodeIdentity::generate();
    let node_id = identity.node_id();
    let envelope = seal(
        &announcement(node_id, 1_000, 8),
        &secret,
        &settings,
        &identity,
    )
    .unwrap();

    let mut cache = MembershipCache::default();
    cache
        .insert(&envelope, &secret, &settings, 900, 10_000)
        .unwrap();
    let deadline = cache.valid_until(&node_id, 900).unwrap();
    assert!(deadline <= 1_000, "cache ttl passed the envelope expiry");
    assert_eq!(cache.published_active("notes", 0, 900), Some(node_id));
    assert!(
        cache.published_active("notes", 0, 1_000).is_none(),
        "expired envelope was served from the cache"
    );
    assert!(cache.get(&node_id, 900).is_some());
    assert!(
        cache.get(&node_id, 1_000).is_none(),
        "expired envelope was served from the cache"
    );
    assert!(cache.snapshot(1_000).is_empty());

    let mut bad = envelope.clone();
    bad.ed25519_sig[0] ^= 0x5a;
    let mut rejected = MembershipCache::default();
    assert!(
        rejected
            .insert(&bad, &secret, &settings, 900, 10_000)
            .is_err(),
        "a badly signed envelope was accepted"
    );
    assert!(rejected.get(&node_id, 900).is_none());
    let mut sender = NodeMailbox::default();
    sender.hear_multicast(bad);
    let mut receiver = NodeMailbox::default();
    assert!(
        receiver.gossip_from(&sender).is_empty(),
        "gossip delivered a badly signed envelope"
    );

    assert!(
        cache
            .insert(&envelope, &other, &settings, 900, 10_000)
            .is_err(),
        "a different secret decrypted the envelope"
    );

    let later = NodeIdentity::generate();
    let higher = seal(
        &announcement(later.node_id(), 1_000, 20),
        &secret,
        &settings,
        &later,
    )
    .unwrap();
    let mut racing = MembershipCache::default();
    racing
        .insert(&envelope, &secret, &settings, 100, 10_000)
        .unwrap();
    racing
        .insert(&higher, &secret, &settings, 100, 10_000)
        .unwrap();
    assert_eq!(racing.active_node("notes", 0, 100), Some(later.node_id()));
    assert_eq!(
        racing.published_active("notes", 0, 100),
        Some(later.node_id())
    );
    racing
        .insert(&envelope, &secret, &settings, 101, 10_000)
        .unwrap();
    assert_eq!(
        racing.active_node("notes", 0, 101),
        Some(later.node_id()),
        "a stale cached active won because it was already stored"
    );

    let same = NodeIdentity::generate();
    let fresh = seal(
        &announcement(same.node_id(), 1_000, 9),
        &secret,
        &settings,
        &same,
    )
    .unwrap();
    let stale = seal(
        &announcement(same.node_id(), 1_000, 2),
        &secret,
        &settings,
        &same,
    )
    .unwrap();
    let mut one = MembershipCache::default();
    one.insert(&fresh, &secret, &settings, 100, 10_000).unwrap();
    one.insert(&stale, &secret, &settings, 101, 10_000).unwrap();
    let stored = one.get(&same.node_id(), 101).unwrap();
    assert_eq!(stored.shards[0].fencing, 9);
    assert_eq!(stored.shards[0].role, ShardRole::Active);

    let caught_up = ShardCandidate {
        shard_id: 0,
        generation: Some(committed_summary(4, &["alpha"], Vec::new(), None)),
        local_backup_seq: Some(4),
        active_local: false,
    };
    let uncommitted = plan_fanout(
        &[caught_up],
        &ManifestQuery::And {
            terms: vec!["not-in-the-bloom".into()],
        },
        true,
    );
    assert!(uncommitted.skipped.is_empty());
    assert_eq!(uncommitted.calls, vec![(0, FanoutSource::Active)]);
    assert!(
        uncommitted
            .calls
            .iter()
            .all(|(_, source)| *source != FanoutSource::LocalBackup),
        "include_uncommitted selected a backup"
    );

    let missing = ShardCandidate {
        shard_id: 1,
        generation: None,
        local_backup_seq: Some(4),
        active_local: false,
    };
    let blind = plan_fanout(
        &[missing],
        &ManifestQuery::And {
            terms: vec!["alpha".into()],
        },
        false,
    );
    assert!(
        blind.skipped.is_empty(),
        "a shard was skipped without a committed summary"
    );

    let mut sessions = SessionTable::default();
    sessions.remember(node_id);
    assert_eq!(sessions.reuse(&node_id), Some(node_id));
    assert!(sessions.reuse(&later.node_id()).is_none());

    let wire = RemoteShardResult {
        seq: 4,
        hits: Vec::new(),
        document_frequency: Vec::new(),
        sum_doc_length: 8,
        doc_count: 2,
        facets: Vec::new(),
        closed: false,
    };
    let text = format!("{wire:?}");
    assert!(!text.contains("posting"));
    assert!(!text.contains("epoch"));
    assert!(!text.contains("secret"));
}

#[tokio::test]
async fn session_reuse_stays_on_the_authenticated_peer() {
    let server_id = NodeIdentity::generate();
    let server_node = server_id.node_id();
    let client_id = NodeIdentity::generate();
    let other = NodeIdentity::generate();
    let (listener, addr) = listen_loopback().await.unwrap();
    let server = tokio::spawn(async move {
        for _ in 0..2 {
            let Ok((socket, _)) = listener.accept().await else {
                return;
            };
            let _ = serve(socket, &server_id, |_request| {
                Box::pin(async {
                    ServerReply::Oplog {
                        records: Vec::new(),
                    }
                })
            })
            .await;
        }
    });

    let pool = SessionPool::new();
    assert!(
        pool.connect(other.node_id(), addr, &client_id)
            .await
            .is_err()
    );
    assert!(pool.cached(&other.node_id()).is_none());
    assert!(pool.cached(&server_node).is_none());

    let first = pool.connect(server_node, addr, &client_id).await.unwrap();
    assert_eq!(pool.dials(), 2);
    let second = pool.connect(server_node, addr, &client_id).await.unwrap();
    assert_eq!(pool.dials(), 2);
    assert!(pool.cached(&other.node_id()).is_none());
    first.shutdown().await.unwrap();
    second.shutdown().await.unwrap();
    server.await.unwrap();
}
