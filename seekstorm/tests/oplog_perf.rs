//! Standalone index+search must not pay oplog fsyncs or replication locks.
//! An active batch fsyncs once and HMACs each record. Index records are not ML-DSA signed.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Instant;
use std::{fs, path::PathBuf};

use seekstorm::index::WaitForIndexing;
use seekstorm::oplog::{self, IndexRole, OplogHooks, ShardRecord};
use seekstorm::prelude::*;

fn test_mac(key: &[u8], data: &[u8]) -> Vec<u8> {
    let mut acc = 0u64;
    for (i, byte) in key.iter().chain(data.iter()).enumerate() {
        acc = acc
            .wrapping_mul(131)
            .wrapping_add(*byte as u64)
            .wrapping_add(i as u64);
    }
    acc.to_le_bytes().to_vec()
}

fn scratch(name: &str) -> PathBuf {
    let path = std::env::temp_dir().join(format!(
        "seekstorm-oplog-perf-{}-{}",
        std::process::id(),
        name
    ));
    let _ = fs::remove_dir_all(&path);
    path
}

fn schema() -> Vec<SchemaField> {
    serde_json::from_str(
        r#"[{"field":"body","field_type":"Text","store":true,"index_lexical":true}]"#,
    )
    .unwrap()
}

fn config() -> IndexConfig {
    IndexConfig {
        name: "oplog_perf".into(),
        lexical_similarity: LexicalSimilarity::Bm25f,
        tokenizer: TokenizerType::UnicodeAlphanumeric,
        frequent_words: FrequentwordType::None,
        ngram_indexing: 0,
        ..Default::default()
    }
}

fn documents(n: usize) -> Vec<Document> {
    (0..n)
        .map(|i| {
            serde_json::from_str::<Document>(&format!(r#"{{"body":"alpha token{i}"}}"#)).unwrap()
        })
        .collect()
}

async fn index_and_search(path: &std::path::Path, role: IndexRole, docs: usize) -> u128 {
    let schema = schema();
    let index = create_index(path, config(), &schema, &[])
        .mute(true)
        .force_shard_number(1)
        .role(role)
        .await
        .unwrap();
    oplog::reset_oplog_io();
    let started = Instant::now();
    index.index_documents(documents(docs)).await.unwrap();
    index.wait_for_indexing().await;
    let found = index
        .search(SearchRequest {
            query_string: "alpha".into(),
            query_type_default: QueryType::Union,
            length: 10,
            result_type: ResultType::TopkCount,
            include_uncommitted: true,
            ..Default::default()
        })
        .await;
    let elapsed = started.elapsed().as_micros();
    assert!(
        found.count > 0 || !found.results.is_empty(),
        "search returned no hits"
    );
    let io = oplog::oplog_io();
    println!(
        "oplog_perf role={role:?} index_search_us={elapsed} fsyncs={} bytes={} replication_locks={}",
        io.fsyncs, io.bytes, io.replication_locks
    );
    assert_eq!(io.fsyncs, 0, "standalone indexing fsynced the oplog");
    assert_eq!(io.bytes, 0, "standalone indexing wrote an oplog");
    assert_eq!(
        io.replication_locks, 0,
        "standalone indexing took a replication lock"
    );
    assert!(
        !oplog::oplog_exists(path, 1),
        "standalone create allocated an oplog"
    );
    index.close().await;
    assert!(!oplog::oplog_exists(path, 1));
    let reopened = open_index(path).await.unwrap();
    assert!(!oplog::oplog_exists(path, 1));
    assert_eq!(reopened.read().await.role(), IndexRole::Standalone);
    reopened.close().await;
    elapsed
}

#[tokio::test]
async fn standalone_index_search_matches_replication_disabled() {
    let warm = scratch("warm");
    let _ = index_and_search(&warm, IndexRole::Standalone, 16).await;
    let _ = fs::remove_dir_all(&warm);

    let plain = scratch("plain");
    let explicit = scratch("explicit");
    let plain_us = index_and_search(&plain, IndexRole::Standalone, 128).await;
    let explicit_us = index_and_search(&explicit, IndexRole::Standalone, 128).await;
    let (lo, hi) = if plain_us < explicit_us {
        (plain_us, explicit_us)
    } else {
        (explicit_us, plain_us)
    };
    println!("oplog_perf standalone_ratio_hi_us={hi} lo_us={lo}");
    assert!(
        hi <= lo.saturating_mul(4).saturating_add(80_000),
        "standalone index+search diverged from the replication-disabled path: {lo}us vs {hi}us"
    );
    let _ = fs::remove_dir_all(&plain);
    let _ = fs::remove_dir_all(&explicit);
}

#[tokio::test]
async fn active_batch_fsyncs_once_and_skips_mldsa() {
    let path = scratch("active");
    let schema = schema();
    let index = create_index(&path, config(), &schema, &[])
        .mute(true)
        .force_shard_number(1)
        .role(IndexRole::Active)
        .await
        .unwrap();

    let macs = Arc::new(AtomicU64::new(0));
    let signs = Arc::new(AtomicU64::new(0));
    let macs_hook = Arc::clone(&macs);
    let signs_hook = Arc::clone(&signs);
    let key = b"epoch-key-0123456789abcdef01234567".to_vec();
    index.read().await.set_oplog_hooks(OplogHooks {
        epoch_key: key.clone(),
        mac: Some(Arc::new(move |key, data| {
            macs_hook.fetch_add(1, Ordering::Relaxed);
            test_mac(key, data)
        })),
        verify_mac: Some(Arc::new(|key, data, got| test_mac(key, data) == got)),
        sign_commit: Some(Arc::new(move |_| {
            signs_hook.fetch_add(1, Ordering::Relaxed);
            (vec![9], vec![8])
        })),
        ..OplogHooks::default()
    });

    oplog::reset_oplog_io();
    const BATCH: usize = 8;
    index.index_documents(documents(BATCH)).await.unwrap();
    let io = oplog::oplog_io();
    println!(
        "oplog_perf active_batch_bytes={} active_batch_fsyncs={} active_batch_records={BATCH} macs={} mldsa_signs={}",
        io.bytes,
        io.fsyncs,
        macs.load(Ordering::Relaxed),
        signs.load(Ordering::Relaxed)
    );
    assert_eq!(io.fsyncs, 1, "batch append fsynced once per record");
    assert!(io.bytes > 0, "batch append reported no bytes");
    assert_eq!(macs.load(Ordering::Relaxed), BATCH as u64);
    assert_eq!(
        signs.load(Ordering::Relaxed),
        0,
        "Index records were ML-DSA signed"
    );

    let log_path = oplog::shard_log_path(&path, 0);
    let raw = fs::read_to_string(&log_path).unwrap();
    assert!(
        !raw.contains("sig_mldsa"),
        "Index record carries an ML-DSA field"
    );
    assert_eq!(raw.len() as u64, io.bytes);
    let lines = raw.lines().filter(|line| !line.is_empty()).count();
    assert_eq!(lines, BATCH);

    let checker = oplog::Replication::open(IndexRole::Active, 1, path.clone());
    checker.set_hooks(OplogHooks {
        epoch_key: key,
        verify_mac: Some(Arc::new(|key, data, got| test_mac(key, data) == got)),
        ..OplogHooks::default()
    });
    let records = oplog::read_shard_log(&path, 0).unwrap();
    assert_eq!(records.len(), BATCH);
    for record in &records {
        oplog::verify_shard_record(&checker, record).unwrap();
        match record {
            ShardRecord::Index { hmac, document, .. } => {
                assert!(!hmac.is_empty());
                assert!(document.get("body").is_some());
            }
            other => panic!("expected Index records, got {other:?}"),
        }
    }

    index.wait_for_indexing().await;
    index.close().await;
    let _ = fs::remove_dir_all(&path);
}
