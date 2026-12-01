//! Shard 0 is local. Shard 1 is the other loopback session, with a caught-up local copy.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use seekstorm::index::Close;
use seekstorm::oplog::ManifestQuery;
use seekstorm::prelude::*;
use seekstorm::remote_fanout::{
    FanoutSource, PartialFacet, RankedHit, RemoteShardResult, ShardCandidate, ShardSearchRequest,
    TermDf, committed_summary, global_doc_id, plan_fanout,
};
use seekstorm_swarm_net::{
    ClientRequest, NodeIdentity, ServerReply, connect_loopback, listen_loopback, serve,
};

fn and_query(term: &str) -> ManifestQuery {
    ManifestQuery::And {
        terms: vec![term.to_string()],
    }
}

fn candidates(include_backup: bool) -> Vec<ShardCandidate> {
    vec![
        ShardCandidate {
            shard_id: 0,
            generation: Some(committed_summary(
                5,
                &["sharedtoken", "onlyzero"],
                vec![],
                None,
            )),
            local_backup_seq: Some(5),
            active_local: true,
        },
        ShardCandidate {
            shard_id: 1,
            generation: Some(committed_summary(
                5,
                &["sharedtoken", "onlyone"],
                vec![],
                None,
            )),
            local_backup_seq: include_backup.then_some(5),
            active_local: false,
        },
    ]
}

async fn make_index(dir: &std::path::Path, body: &str) -> IndexArc {
    let schema = vec![SchemaField::new("body")];
    let index = create_index(
        dir,
        IndexConfig {
            name: dir.file_name().unwrap().to_string_lossy().into(),
            stop_words: StopwordType::None,
            frequent_words: FrequentwordType::None,
            ngram_indexing: 0,
            ..Default::default()
        },
        &schema,
        &[],
    )
    .mute(true)
    .force_shard_number(1)
    .await
    .unwrap();
    let document: Document = serde_json::from_str(&format!(r#"{{"body":"{body}"}}"#)).unwrap();
    index
        .index_document(document, FileType::None)
        .await
        .unwrap();
    index.commit().await.unwrap();
    index
}

async fn local_hits(index: &IndexArc, query: &str) -> RemoteShardResult {
    let result = index
        .search(
            SearchRequest::new(query)
                .include_uncommitted(false)
                .return_documents(Some(DocumentOption::default()))
                .length(10)
                .result_type(ResultType::Topk),
        )
        .await;
    RemoteShardResult {
        seq: 5,
        hits: result
            .results
            .iter()
            .map(|hit| RankedHit {
                local_id: hit.doc_id as u64,
                score: hit.score,
            })
            .collect(),
        document_frequency: vec![TermDf {
            term: query.to_string(),
            df: result.count as u64,
        }],
        sum_doc_length: result.count as u64,
        doc_count: 1,
        facets: vec![PartialFacet {
            field: "body".into(),
            value: query.to_string(),
            count: result.count as u64,
        }],
        closed: false,
    }
}

#[tokio::test]
async fn both_shards_then_skip_and_local_backup() {
    let root = std::env::temp_dir().join(format!(
        "seekstorm-remote-shard-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir_all(&root).unwrap();

    let shard0 = make_index(&root.join("shard0"), "sharedtoken onlyzero").await;
    let shard1_remote = make_index(&root.join("shard1-active"), "sharedtoken onlyone").await;
    let shard1_local = make_index(&root.join("shard1-backup"), "sharedtoken onlyone").await;

    let calls = Arc::new(AtomicUsize::new(0));
    let (listener, addr) = listen_loopback().await.unwrap();
    assert!(addr.ip().is_loopback());
    let calls_srv = calls.clone();
    let remote = shard1_remote.clone();
    let server_id = NodeIdentity::generate();
    let client_id = NodeIdentity::generate();
    let server = tokio::spawn(async move {
        let (socket, peer) = listener.accept().await.unwrap();
        assert!(peer.ip().is_loopback());
        serve(socket, &server_id, move |request| {
            let calls_srv = calls_srv.clone();
            let remote = remote.clone();
            Box::pin(async move {
                match request {
                    ClientRequest::ShardSearch { request } => {
                        calls_srv.fetch_add(1, Ordering::SeqCst);
                        let mut result = local_hits(&remote, &request.query).await;
                        result.seq = 5;
                        ServerReply::Search { result }
                    }
                    ClientRequest::OplogPull { .. } => ServerReply::Oplog { records: vec![] },
                }
            })
        })
        .await
    });
    let mut session = connect_loopback(addr, &client_id).await.unwrap();

    let uncommitted = plan_fanout(&candidates(true), &and_query("sharedtoken"), true);
    assert!(uncommitted.calls.contains(&(0, FanoutSource::Active)));
    assert!(uncommitted.calls.contains(&(1, FanoutSource::Active)));
    let both = collect(
        &shard0,
        &shard1_local,
        &mut session,
        &uncommitted.calls,
        "sharedtoken",
    )
    .await;
    assert_eq!(calls.load(Ordering::SeqCst), 1, "hits {both:?}");
    assert_eq!(both.len(), 2, "hits {both:?}");
    assert!(both.iter().any(|id| id % 2 == 0));
    assert!(both.iter().any(|id| id % 2 == 1));
    let remote_only = shard1_remote
        .search(SearchRequest::new("onlyone").result_type(ResultType::Count))
        .await;
    assert_eq!(remote_only.count_total, 1);
    let remote_other = shard1_remote
        .search(SearchRequest::new("onlyzero").result_type(ResultType::Count))
        .await;
    assert_eq!(remote_other.count_total, 0);
    let local_only = shard0
        .search(SearchRequest::new("onlyzero").result_type(ResultType::Count))
        .await;
    assert_eq!(local_only.count_total, 1);

    let only_zero = plan_fanout(&candidates(true), &and_query("onlyzero"), false);
    assert_eq!(only_zero.skipped, vec![1]);
    assert!(only_zero.calls.iter().all(|(shard, _)| *shard == 0));
    let before = calls.load(Ordering::SeqCst);
    let hits = collect(
        &shard0,
        &shard1_local,
        &mut session,
        &only_zero.calls,
        "onlyzero",
    )
    .await;
    assert_eq!(calls.load(Ordering::SeqCst), before);
    assert_eq!(hits.len(), 1);
    assert_eq!(hits[0] % 2, 0);

    let committed = plan_fanout(&candidates(true), &and_query("sharedtoken"), false);
    assert!(committed.calls.contains(&(1, FanoutSource::LocalBackup)));
    assert!(!committed.calls.contains(&(1, FanoutSource::Active)));
    let before = calls.load(Ordering::SeqCst);
    let hits = collect(
        &shard0,
        &shard1_local,
        &mut session,
        &committed.calls,
        "sharedtoken",
    )
    .await;
    assert_eq!(calls.load(Ordering::SeqCst), before);
    assert_eq!(hits.len(), 2);
    let backup_body = shard1_local
        .search(
            SearchRequest::new("onlyone")
                .return_documents(Some(DocumentOption::default()))
                .result_type(ResultType::Topk),
        )
        .await;
    assert_eq!(backup_body.results.len(), 1);

    session.shutdown().await.unwrap();
    server.await.unwrap().unwrap();
    shard0.close().await;
    shard1_remote.close().await;
    shard1_local.close().await;
    let _ = std::fs::remove_dir_all(&root);
}

async fn collect(
    shard0: &IndexArc,
    shard1_local: &IndexArc,
    session: &mut seekstorm_swarm_net::Pq1Session<tokio::net::TcpStream>,
    calls: &[(usize, FanoutSource)],
    query: &str,
) -> Vec<u64> {
    let mut ids = Vec::new();
    for (shard, source) in calls {
        let result = match (*shard, *source) {
            (0, _) => local_hits(shard0, query).await,
            (1, FanoutSource::LocalBackup) => local_hits(shard1_local, query).await,
            (1, FanoutSource::Active) => session
                .shard_search(ShardSearchRequest {
                    query: query.to_string(),
                    include_uncommitted: true,
                    k: 10,
                    threshold: 0.0,
                })
                .await
                .unwrap(),
            _ => panic!("unexpected shard {shard}"),
        };
        for hit in result.hits {
            ids.push(global_doc_id(hit.local_id, 2, *shard as u64));
        }
    }
    ids
}
