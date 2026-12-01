//! Two loopback sockets exchange an announcement, open a pq1 session, and pull one oplog record.
//! The public DHT is not used.

use seekstorm::index::Document;
use seekstorm::oplog::ShardRecord;
use seekstorm::remote_fanout::RemoteShardResult;
use seekstorm_swarm_net::{
    Announcement, ClientRequest, NodeIdentity, OplogFrame, ServerReply, ShardClaim, ShardRole,
    SwarmSecret, SwarmSettings, connect_loopback, listen_loopback, open, push_envelope,
    recv_envelope, seal, serve,
};

#[tokio::test]
async fn loopback_session_pulls_one_oplog_record() {
    let settings = SwarmSettings {
        suite: "pq1".into(),
        shard_count: 2,
        indexes: vec!["notes".into()],
        port: 1,
    };
    let secret = SwarmSecret::from_seed([11u8; 32]);
    let active = NodeIdentity::generate();
    let backup = NodeIdentity::generate();

    let document: Document = serde_json::from_str(r#"{"body":"alpha"}"#).unwrap();
    let record = ShardRecord::Index {
        seq: 1,
        docid: 6,
        epoch: 1,
        document,
        file: None,
        hmac: String::new(),
    };
    let stored = vec![OplogFrame {
        seq: 1,
        body: serde_json::to_vec(&record).unwrap(),
    }];

    let (session_listener, session_addr) = listen_loopback().await.unwrap();
    let (envelope_listener, envelope_addr) = listen_loopback().await.unwrap();
    assert!(session_addr.ip().is_loopback());
    assert!(envelope_addr.ip().is_loopback());

    let envelope = seal(
        &Announcement {
            node_id: [0u8; 32],
            addresses: vec![session_addr.to_string()],
            expires_unix: 4_000_000_000,
            shards: vec![ShardClaim {
                index: "notes".into(),
                shard_id: 0,
                role: ShardRole::Active,
                seq: 1,
                generation: 1,
                fencing: 1,
            }],
        },
        &secret,
        &settings,
        &active,
    )
    .unwrap();

    let records = stored.clone();
    let server = tokio::spawn(async move {
        let (socket, peer) = session_listener.accept().await.unwrap();
        assert!(peer.ip().is_loopback());
        serve(socket, &active, move |request| {
            let records = records.clone();
            Box::pin(async move {
                match request {
                    ClientRequest::OplogPull { after, .. } => ServerReply::Oplog {
                        records: records
                            .into_iter()
                            .filter(|record| record.seq > after)
                            .collect(),
                    },
                    ClientRequest::ShardSearch { .. } => ServerReply::Search {
                        result: RemoteShardResult {
                            seq: 0,
                            hits: vec![],
                            document_frequency: vec![],
                            sum_doc_length: 0,
                            doc_count: 0,
                            facets: vec![],
                            closed: false,
                        },
                    },
                }
            })
        })
        .await
    });

    push_envelope(envelope_addr, &envelope).await.unwrap();
    let received = recv_envelope(&envelope_listener).await.unwrap();
    let opened = open(&received, &secret, &settings).unwrap();
    assert_eq!(opened.shards[0].role, ShardRole::Active);
    let dial: std::net::SocketAddr = opened.addresses[0].parse().unwrap();
    assert!(dial.ip().is_loopback());

    let mut session = connect_loopback(dial, &backup).await.unwrap();
    let pulled = session.pull_oplog(0, 0).await.unwrap();
    assert_eq!(pulled.len(), 1);
    let decoded: ShardRecord = serde_json::from_slice(&pulled[0].body).unwrap();
    assert_eq!(decoded.seq(), 1);
    match decoded {
        ShardRecord::Index { docid, .. } => assert_eq!(docid, 6),
        ShardRecord::Delete { .. } | ShardRecord::Commit { .. } => {
            panic!("expected an index record")
        }
    }
    let rest = session.pull_oplog(0, 1).await.unwrap();
    assert!(rest.is_empty());
    session.shutdown().await.unwrap();
    server.await.unwrap().unwrap();
}
