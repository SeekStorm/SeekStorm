//! Shard search carried by a pq1 session. No postings on the wire.

use seekstorm::remote_fanout::{
    PartialFacet, RankedHit, RemoteShardResult, ShardSearchRequest, TermDf,
};
use seekstorm_swarm_net::{ClientRequest, NodeIdentity, ServerReply, open_client, serve};

#[tokio::test]
async fn session_search_returns_stats_without_postings() {
    let server_id = NodeIdentity::generate();
    let client_id = NodeIdentity::generate();
    let (client, server) = tokio::io::duplex(1 << 20);
    let expected = RemoteShardResult {
        seq: 12,
        hits: vec![RankedHit {
            local_id: 3,
            score: 2.0,
        }],
        document_frequency: vec![TermDf {
            term: "sharedtoken".into(),
            df: 1,
        }],
        sum_doc_length: 18,
        doc_count: 2,
        facets: vec![PartialFacet {
            field: "kind".into(),
            value: "note".into(),
            count: 1,
        }],
        closed: false,
    };
    let answer = expected.clone();
    let server_task = tokio::spawn(async move {
        serve(server, &server_id, move |request| {
            let answer = answer.clone();
            Box::pin(async move {
                match request {
                    ClientRequest::ShardSearch { request } => {
                        assert_eq!(request.query, "sharedtoken");
                        assert!(!format!("{request:?}").contains("posting"));
                        ServerReply::Search { result: answer }
                    }
                    ClientRequest::OplogPull { .. } => ServerReply::Oplog { records: vec![] },
                }
            })
        })
        .await
    });

    let mut session = open_client(client, &client_id, true).await.unwrap();
    let got = session
        .shard_search(ShardSearchRequest {
            query: "sharedtoken".into(),
            include_uncommitted: false,
            k: 10,
            threshold: 0.0,
        })
        .await
        .unwrap();
    assert_eq!(got.seq, 12);
    assert_eq!(got.hits[0].local_id, 3);
    assert_eq!(got.document_frequency[0].df, 1);
    assert!((got.avgdl() - 9.0).abs() < f64::EPSILON);
    assert_eq!(got.facets[0].count, 1);
    let bytes = serde_json::to_vec(&got).unwrap();
    assert!(!bytes.windows(8).any(|window| window == b"postings"));
    session.shutdown().await.unwrap();
    server_task.await.unwrap().unwrap();
}
