//! Smoke: an active index, a copied generation, and a backup that applies the tail.

use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use seekstorm::commit::Commit;
use seekstorm::index::{
    AccessType, FileType, FrequentwordType, IndexArc, IndexConfig, IndexDocument, SchemaField,
    StopwordType, TokenizerType, WaitForIndexing, create_index, open_index,
};
use seekstorm::oplog::{self, IndexRole, OplogHooks};
use seekstorm::search::{ResultType, Search, SearchRequest};

fn scratch(name: &str) -> PathBuf {
    let path = std::env::temp_dir()
        .join(format!("seekstorm-oplog-phase1-{}", std::process::id()))
        .join(name);
    let _ = fs::remove_dir_all(&path);
    fs::create_dir_all(&path).unwrap();
    path
}

fn schema() -> Vec<SchemaField> {
    serde_json::from_str(
        r#"[{"field":"body","field_type":"Text","store":true,"index_lexical":true,"longest":true}]"#,
    )
    .unwrap()
}

fn config() -> IndexConfig {
    IndexConfig {
        name: "smoke-oplog".into(),
        tokenizer: TokenizerType::UnicodeAlphanumeric,
        frequent_words: FrequentwordType::None,
        stop_words: StopwordType::None,
        ngram_indexing: 0,
        access_type: AccessType::Ram,
        ..Default::default()
    }
}

fn document(body: &str) -> seekstorm::index::Document {
    serde_json::from_str(&format!(r#"{{"body":"{body}"}}"#)).unwrap()
}

fn mac_hooks() -> OplogHooks {
    OplogHooks {
        epoch_key: b"epoch-key-0123456789abcdef01234567".to_vec(),
        mac: Some(Arc::new(|key, data| {
            let mut out = key.to_vec();
            out.extend_from_slice(data);
            out
        })),
        verify_mac: Some(Arc::new(|key, data, got| {
            let mut out = key.to_vec();
            out.extend_from_slice(data);
            got == out
        })),
        ..OplogHooks::default()
    }
}

fn copy_tree(src: &Path, dst: &Path) {
    fs::create_dir_all(dst).unwrap();
    for entry in fs::read_dir(src).unwrap() {
        let entry = entry.unwrap();
        let to = dst.join(entry.file_name());
        if entry.file_type().unwrap().is_dir() {
            copy_tree(&entry.path(), &to);
        } else {
            fs::copy(entry.path(), &to).unwrap();
        }
    }
}

async fn hits(index: &IndexArc, query: &str) -> Vec<usize> {
    let result = index
        .search(SearchRequest {
            query_string: query,
            length: 10,
            result_type: ResultType::Topk,
            include_uncommitted: true,
            return_documents: None,
            ..Default::default()
        })
        .await;
    let mut ids: Vec<usize> = result.results.iter().map(|hit| hit.doc_id).collect();
    ids.sort_unstable();
    ids
}

#[tokio::test]
async fn backup_copies_generation_and_applies_tail() {
    let active_path = scratch("smoke-active");
    let backup_path = scratch("smoke-backup");
    let active = create_index(&active_path, config(), &schema(), &[])
        .force_shard_number(1)
        .mute(true)
        .role(IndexRole::Active)
        .await
        .unwrap();
    active.read().await.set_oplog_hooks(mac_hooks());

    for body in ["alphaunique", "betaunique", "gammaunique"] {
        active
            .index_document(document(body), FileType::None)
            .await
            .unwrap();
    }
    active.commit().await.unwrap();
    let generation = active_path.join("shards").join("0").join("generation.json");
    assert!(generation.is_file(), "commit publishes a generation");
    assert!(
        oplog::accept_generation(
            &active_path.join("shards").join("0"),
            &oplog::read_generation(&active_path.join("shards").join("0")).unwrap(),
        )
        .is_ok()
    );

    active
        .index_document(document("deltaunique"), FileType::None)
        .await
        .unwrap();
    active.wait_for_indexing().await;

    copy_tree(&active_path, &backup_path);
    let backup = open_index(&backup_path)
        .role(IndexRole::Backup)
        .hooks(mac_hooks())
        .await
        .expect("backup opens the copied generation and applies the tail");

    for term in ["alphaunique", "betaunique", "gammaunique", "deltaunique"] {
        assert_eq!(
            hits(&active, term).await,
            hits(&backup, term).await,
            "{term}"
        );
    }

    let err = backup
        .index_document(document("rejected"), FileType::None)
        .await
        .unwrap_err();
    assert!(err.contains("backup"), "{err}");
}
