//! Fan-out without a session, and addresses that are not loopback.

use std::future::ready;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use seekstorm::remote_fanout::{
    FanoutPlan, FanoutSource, RemoteShardResult, ShardCandidate, ShardSearchRequest,
};
use seekstorm_swarm_net::{
    Announcement, Envelope, FanoutArgs, MembershipCache, NetError, NodeIdentity, SessionPool,
    ShardClaim, ShardRole, SwarmSecret, SwarmSettings, connect_loopback, open, push_envelope, seal,
};

fn settings() -> SwarmSettings {
    SwarmSettings {
        suite: "pq1".into(),
        shard_count: 2,
        indexes: vec!["notes".into()],
        port: 7400,
    }
}

fn remote_active() -> ShardCandidate {
    ShardCandidate {
        shard_id: 0,
        generation: None,
        local_backup_seq: None,
        active_local: false,
    }
}

fn active_plan() -> FanoutPlan {
    FanoutPlan {
        calls: vec![(0, FanoutSource::Active)],
        skipped: Vec::new(),
    }
}

fn request() -> ShardSearchRequest {
    ShardSearchRequest {
        query: "alpha".into(),
        include_uncommitted: false,
        k: 1,
        threshold: 0.0,
    }
}

fn stopped() -> RemoteShardResult {
    RemoteShardResult {
        seq: 0,
        hits: Vec::new(),
        document_frequency: Vec::new(),
        sum_doc_length: 0,
        doc_count: 0,
        facets: Vec::new(),
        closed: true,
    }
}

async fn search_remote(
    pool: &SessionPool,
    membership: &MembershipCache,
) -> (
    Result<seekstorm::remote_fanout::FanoutMerge, NetError>,
    bool,
) {
    let saw_local = Arc::new(AtomicBool::new(false));
    let flag = Arc::clone(&saw_local);
    let candidates = [remote_active()];
    let plan = active_plan();
    let result = pool
        .search_fanout(
            FanoutArgs {
                membership,
                index: "notes",
                now: 100,
                candidates: &candidates,
                plan: &plan,
                request: request(),
                k: 1,
                shard_number: 1,
            },
            |_| 1.0,
            move |_shard, _source, _threshold| {
                flag.store(true, Ordering::SeqCst);
                ready(stopped())
            },
        )
        .await;
    (result, saw_local.load(Ordering::SeqCst))
}

fn expect_channel_closed(result: Result<seekstorm::remote_fanout::FanoutMerge, NetError>) {
    match result {
        Err(NetError::ChannelClosed) => {}
        Err(err) => panic!("expected ChannelClosed, got {err}"),
        Ok(_) => panic!("fan-out searched without a session"),
    }
}

#[tokio::test]
async fn search_fanout_without_a_published_active_returns_channel_closed() {
    let pool = SessionPool::new();
    let membership = MembershipCache::default();
    let (result, saw_local) = search_remote(&pool, &membership).await;
    expect_channel_closed(result);
    assert!(!saw_local, "a missing active was searched locally");
    assert_eq!(pool.dials(), 0);
}

#[tokio::test]
async fn search_fanout_without_a_cached_session_returns_channel_closed() {
    let settings = settings();
    let secret = SwarmSecret::from_seed([3u8; 32]);
    let identity = NodeIdentity::generate();
    let announcement = Announcement {
        node_id: identity.node_id(),
        addresses: vec!["127.0.0.1:1".into()],
        expires_unix: 1_000,
        shards: vec![ShardClaim {
            index: "notes".into(),
            shard_id: 0,
            role: ShardRole::Active,
            seq: 4,
            generation: 4,
            fencing: 8,
        }],
    };
    let envelope = seal(&announcement, &secret, &settings, &identity).unwrap();
    let mut membership = MembershipCache::default();
    membership
        .insert(&envelope, &secret, &settings, 100, 10_000)
        .unwrap();
    assert_eq!(
        membership.published_active("notes", 0, 100),
        Some(identity.node_id())
    );

    let pool = SessionPool::new();
    assert!(pool.cached(&identity.node_id()).is_none());
    let (result, saw_local) = search_remote(&pool, &membership).await;
    expect_channel_closed(result);
    assert!(
        !saw_local,
        "a published active with no session was searched locally"
    );
    assert_eq!(pool.dials(), 0);

    let mut forged = envelope;
    forged.ed25519_sig[0] ^= 0x5a;
    match open(&forged, &secret, &settings) {
        Err(NetError::Crypto) => {}
        Err(err) => panic!("expected Crypto, got {err}"),
        Ok(_) => panic!("a forged envelope opened"),
    }

    let remote: SocketAddr = "1.2.3.4:9".parse().unwrap();
    match connect_loopback(remote, &identity).await {
        Err(NetError::NotLoopback) => {}
        Err(err) => panic!("expected NotLoopback, got {err}"),
        Ok(_) => panic!("connected outside loopback"),
    }
}

#[tokio::test]
async fn push_envelope_rejects_a_non_loopback_address() {
    let remote: SocketAddr = "1.2.3.4:9".parse().unwrap();
    let envelope = Envelope {
        nonce: [0u8; 12],
        ciphertext: Vec::new(),
        ed25519_vk: [0u8; 32],
        ed25519_sig: [0u8; 64],
        mldsa_vk: Vec::new(),
        mldsa_sig: Vec::new(),
    };
    match push_envelope(remote, &envelope).await {
        Err(NetError::NotLoopback) => {}
        Err(err) => panic!("expected NotLoopback, got {err}"),
        Ok(()) => panic!("pushed an envelope outside loopback"),
    }
}
