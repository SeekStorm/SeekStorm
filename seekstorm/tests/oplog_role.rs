//! Oplog and role invariants. No network.

use std::collections::HashSet;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use seekstorm::commit::Commit;
use seekstorm::highlighter::Highlighter;
use seekstorm::index::{
    AccessType, ApplyOplog, Close, DeleteDocument, DeleteDocumentsByQuery, DistanceField, Document,
    FileType, FrequentwordType, IndexArc, IndexConfig, IndexDocument, IndexDocumentAt,
    ROARING_BLOCK_SIZE, SchemaField, StopwordType, Synonym, TokenizerType, UpdateDocument,
    WaitForIndexing, create_index, open_index,
};
use seekstorm::oplog::{self, IndexRole, OplogHooks, ShardRecord};
use seekstorm::search::{ResultType, Search, SearchRequest};

fn scratch(name: &str) -> PathBuf {
    let path = std::env::temp_dir()
        .join(format!("seekstorm-oplog-phase1-{}", std::process::id()))
        .join(name);
    let _ = fs::remove_dir_all(&path);
    fs::create_dir_all(&path).unwrap();
    path
}

fn schema(store: bool) -> Vec<SchemaField> {
    let store = if store { "true" } else { "false" };
    serde_json::from_str(&format!(
        r#"[{{"field":"body","field_type":"Text","store":{store},"index_lexical":true,"longest":true}}]"#
    ))
    .unwrap()
}

fn config() -> IndexConfig {
    IndexConfig {
        name: "oplog".into(),
        tokenizer: TokenizerType::UnicodeAlphanumeric,
        frequent_words: FrequentwordType::None,
        stop_words: StopwordType::None,
        ngram_indexing: 0,
        access_type: AccessType::Ram,
        ..Default::default()
    }
}

fn document(body: &str) -> Document {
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

async fn create(path: &Path, role: IndexRole, store: bool) -> IndexArc {
    let index = create_index(path, config(), &schema(store), &[])
        .force_shard_number(1)
        .mute(true)
        .role(role)
        .await
        .unwrap();
    index.read().await.set_oplog_hooks(mac_hooks());
    index
}

async fn count(index: &IndexArc, query: &str, uncommitted: bool) -> usize {
    let result = index
        .search(SearchRequest {
            query_string: query,
            length: 10,
            result_type: ResultType::Count,
            include_uncommitted: uncommitted,
            return_documents: None,
            ..Default::default()
        })
        .await;
    result.count_total
}

async fn hit_ids(index: &IndexArc, query: &str, uncommitted: bool) -> Vec<usize> {
    let result = index
        .search(SearchRequest {
            query_string: query,
            length: 20,
            result_type: ResultType::Topk,
            include_uncommitted: uncommitted,
            return_documents: None,
            ..Default::default()
        })
        .await;
    let mut ids: Vec<usize> = result.results.iter().map(|hit| hit.doc_id).collect();
    ids.sort_unstable();
    ids
}

async fn load_doc(index: &IndexArc, id: usize) -> Result<Document, String> {
    let highlighter: Option<Highlighter> = None;
    let fields = HashSet::new();
    let distances: [DistanceField; 0] = [];
    index
        .read()
        .await
        .get_document(id, true, &highlighter, &fields, &distances)
        .await
}

fn copy_logs(src: &Path, dst: &Path) {
    let index_log = oplog::index_log_path(src);
    if index_log.exists() {
        fs::copy(&index_log, oplog::index_log_path(dst)).unwrap();
    }
    let from = oplog::shard_log_path(src, 0);
    let to = oplog::shard_log_path(dst, 0);
    fs::create_dir_all(to.parent().unwrap()).unwrap();
    fs::copy(&from, &to).unwrap();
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

#[tokio::test]
async fn replay_matches_active_hits() {
    let active_path = scratch("hits-active");
    let backup_path = scratch("hits-backup");
    let active = create(&active_path, IndexRole::Active, true).await;
    for body in ["apple", "banana", "cherry"] {
        active
            .index_document(document(body), FileType::None)
            .await
            .unwrap();
    }
    active.commit().await.unwrap();

    let backup = create(&backup_path, IndexRole::Backup, true).await;
    copy_logs(&active_path, &backup_path);
    backup.apply_oplog().await.unwrap();

    for term in ["apple", "banana", "cherry"] {
        assert_eq!(
            hit_ids(&active, term, false).await,
            hit_ids(&backup, term, false).await,
            "{term}"
        );
    }
}

#[tokio::test]
async fn delete_is_kept_when_docid_is_not_allocated_at_read() {
    let active_path = scratch("del-active");
    let backup_path = scratch("del-backup");
    let active = create(&active_path, IndexRole::Active, true).await;
    active
        .index_document(document("vanishme"), FileType::None)
        .await
        .unwrap();
    active.wait_for_indexing().await;
    active
        .delete_documents_by_query(SearchRequest {
            query_string: "vanishme",
            length: 10,
            result_type: ResultType::Topk,
            include_uncommitted: true,
            return_documents: None,
            ..Default::default()
        })
        .await
        .unwrap();

    let replay = oplog::read_replay(&active_path, 1).unwrap();
    let docids = replay.iter().find_map(|item| match item {
        oplog::Replay::Shard(_, ShardRecord::Delete { docids, .. }) => Some(docids.clone()),
        _ => None,
    });
    assert_eq!(docids, Some(vec![0]));
    let delete_line = fs::read_to_string(oplog::shard_log_path(&active_path, 0))
        .unwrap()
        .lines()
        .find(|line| line.contains("\"Delete\""))
        .unwrap()
        .to_string();
    assert!(!delete_line.contains("vanishme"));
    assert!(!delete_line.contains("query"));

    let backup = create(&backup_path, IndexRole::Backup, true).await;
    assert_eq!(
        backup.read().await.indexed_doc_count().await,
        0,
        "backup has not allocated a docid at read time"
    );
    copy_logs(&active_path, &backup_path);
    backup.apply_oplog().await.unwrap();
    assert_eq!(count(&backup, "vanishme", true).await, 0);
}

#[tokio::test]
async fn generation_copied_during_truncate_is_rejected() {
    let path = scratch("trunc-active");
    let index = create(&path, IndexRole::Active, true).await;
    index
        .index_document(document("stableterm"), FileType::None)
        .await
        .unwrap();
    index.commit().await.unwrap();
    let shard = path.join("shards").join("0");
    let generation = oplog::read_generation(&shard).unwrap();
    assert!(generation.stable);
    assert!(!shard.join("generation.json.tmp").exists());
    assert!(oplog::accept_generation(&shard, &generation).is_ok());

    let copied = scratch("trunc-copy");
    copy_tree(&shard, &copied);
    let index_bin = copied.join("index.bin");
    let mut bytes = fs::read(&index_bin).unwrap();
    bytes.push(0);
    fs::write(&index_bin, &bytes).unwrap();
    let copied_generation = oplog::read_generation(&copied).unwrap();
    let err = oplog::accept_generation(&copied, &copied_generation).unwrap_err();
    assert!(
        err.contains("truncat"),
        "length mismatch from a mid-truncate copy: {err}"
    );
    assert!(oplog::bootstrap_seq(&copied).is_err());

    let unstable_dir = scratch("trunc-unstable");
    copy_tree(&shard, &unstable_dir);
    let mut unstable = generation;
    unstable.stable = false;
    fs::write(
        oplog::generation_path(&unstable_dir),
        serde_json::to_vec_pretty(&unstable).unwrap(),
    )
    .unwrap();
    let err = oplog::accept_generation(&unstable_dir, &unstable).unwrap_err();
    assert!(
        err.contains("truncat"),
        "unstable manifest is the mid-truncate copy: {err}"
    );
}

#[tokio::test]
async fn open_index_default_does_not_create_oplog() {
    let path = scratch("standalone");
    let index = create_index(&path, config(), &schema(true), &[])
        .force_shard_number(1)
        .mute(true)
        .await
        .unwrap();
    index.close().await;
    assert!(!oplog::oplog_exists(&path, 4));
    assert!(!oplog::index_log_path(&path).exists());

    let reopened = open_index(&path).await.unwrap();
    assert_eq!(reopened.read().await.role(), IndexRole::Standalone);
    assert!(!oplog::oplog_exists(&path, 4));
    assert!(!oplog::index_log_path(&path).exists());
    reopened.close().await;
    assert!(!oplog::oplog_exists(&path, 4));
}

#[tokio::test]
async fn backup_rejects_writes() {
    let path = scratch("backup-reject");
    let backup = create(&path, IndexRole::Backup, true).await;
    let doc = document("nope");
    let err = backup
        .index_document(doc.clone(), FileType::None)
        .await
        .unwrap_err();
    assert!(err.contains("backup"), "{err}");
    let err = backup.delete_document(0).await.unwrap_err();
    assert!(err.contains("backup"), "{err}");
    let err = backup
        .delete_documents_by_query(SearchRequest {
            query_string: "nope",
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert!(err.contains("backup"), "{err}");
    let err = backup.update_document((0, doc)).await.unwrap_err();
    assert!(err.contains("backup"), "{err}");
    let synonyms = vec![Synonym {
        terms: vec!["street".into(), "road".into()],
        multiway: true,
    }];
    let err = backup.write().await.set_synonyms(&synonyms).unwrap_err();
    assert!(err.contains("backup"), "{err}");
    let err = backup.write().await.add_synonyms(&synonyms).unwrap_err();
    assert!(err.contains("backup"), "{err}");
    let err = backup.write().await.clear_index().await.unwrap_err();
    assert!(err.contains("backup"), "{err}");
    assert!(!oplog::oplog_exists(&path, 1));
}

#[tokio::test]
async fn index_document_at_keeps_prescribed_docid() {
    let path = scratch("prescribed");
    let index = create(&path, IndexRole::Active, true).await;
    index
        .index_document_at(4, document("keptid"), FileType::None)
        .await
        .unwrap();
    index.wait_for_indexing().await;
    index.commit().await.unwrap();
    assert_eq!(hit_ids(&index, "keptid", false).await, vec![4]);

    let records = oplog::read_shard_log(&path, 0).unwrap();
    let docid = records.iter().find_map(|record| match record {
        ShardRecord::Index { docid, .. } => Some(*docid),
        _ => None,
    });
    assert_eq!(docid, Some(4));
}

#[tokio::test]
async fn auto_and_manual_commit_are_replayed() {
    let active_path = scratch("commit64-active");
    let backup_path = scratch("commit64-backup");
    let active = create(&active_path, IndexRole::Active, false).await;
    let doc = document("quarkzz");
    let total = ROARING_BLOCK_SIZE + 1;
    for _ in 0..total {
        active
            .index_document(doc.clone(), FileType::None)
            .await
            .unwrap();
    }
    active.commit().await.unwrap();

    let records = oplog::read_shard_log(&active_path, 0).unwrap();
    let autos = records
        .iter()
        .filter(|record| matches!(record, ShardRecord::Commit { auto: true, .. }))
        .count();
    let manuals = records
        .iter()
        .filter(|record| matches!(record, ShardRecord::Commit { auto: false, .. }))
        .count();
    assert_eq!(autos, 1);
    assert_eq!(manuals, 1);
    assert_eq!(active.read().await.level_count().await, 2);
    assert_eq!(active.read().await.committed_doc_count().await, total);
    assert_eq!(count(&active, "quarkzz", false).await, total);

    let backup = create(&backup_path, IndexRole::Backup, false).await;
    copy_logs(&active_path, &backup_path);
    backup.apply_oplog().await.unwrap();
    assert_eq!(backup.read().await.level_count().await, 2);
    assert_eq!(backup.read().await.committed_doc_count().await, total);
    assert_eq!(count(&backup, "quarkzz", false).await, total);
}

#[tokio::test]
async fn clear_invalidates_old_docids() {
    let active_path = scratch("clear-active");
    let backup_path = scratch("clear-backup");
    let active = create(&active_path, IndexRole::Active, true).await;
    active
        .index_document(document("oldtoken"), FileType::None)
        .await
        .unwrap();
    active.commit().await.unwrap();
    let old = load_doc(&active, 0).await.unwrap();
    assert_eq!(
        old.get("body").and_then(|value| value.as_str()),
        Some("oldtoken")
    );

    active.write().await.clear_index().await.unwrap();
    assert!(load_doc(&active, 0).await.is_err());
    active
        .index_document(document("newtoken"), FileType::None)
        .await
        .unwrap();
    active.commit().await.unwrap();
    let new_doc = load_doc(&active, 0).await.unwrap();
    assert_eq!(
        new_doc.get("body").and_then(|value| value.as_str()),
        Some("newtoken")
    );
    assert_eq!(count(&active, "oldtoken", true).await, 0);
    assert_eq!(count(&active, "newtoken", false).await, 1);

    let backup = create(&backup_path, IndexRole::Backup, true).await;
    copy_logs(&active_path, &backup_path);
    backup.apply_oplog().await.unwrap();
    let replayed = load_doc(&backup, 0).await.unwrap();
    assert_eq!(
        replayed.get("body").and_then(|value| value.as_str()),
        Some("newtoken")
    );
    assert_eq!(count(&backup, "oldtoken", true).await, 0);
    assert_eq!(count(&backup, "newtoken", false).await, 1);
}

#[tokio::test]
async fn replication_rejects_missing_or_empty_mac() {
    let missing = scratch("mac-missing");
    let index = create_index(&missing, config(), &schema(true), &[])
        .force_shard_number(1)
        .mute(true)
        .role(IndexRole::Active)
        .await
        .unwrap();
    let err = index
        .index_document(document("nomac"), FileType::None)
        .await
        .unwrap_err();
    assert!(err.contains("hmac"), "{err}");
    let raw = fs::read_to_string(oplog::shard_log_path(&missing, 0)).unwrap_or_default();
    assert!(
        !raw.contains("\"hmac\":\"\""),
        "missing hook was acked with an empty hmac: {raw}"
    );
    assert!(oplog::read_shard_log(&missing, 0).unwrap().is_empty());
    index.close().await;

    let empty = scratch("mac-empty");
    let index = create_index(&empty, config(), &schema(true), &[])
        .force_shard_number(1)
        .mute(true)
        .role(IndexRole::Active)
        .await
        .unwrap();
    index.read().await.set_oplog_hooks(OplogHooks {
        epoch_key: b"epoch-key-0123456789abcdef01234567".to_vec(),
        mac: Some(Arc::new(|_, _| Vec::new())),
        ..OplogHooks::default()
    });
    let err = index
        .index_document(document("emptymac"), FileType::None)
        .await
        .unwrap_err();
    assert!(err.contains("hmac"), "{err}");
    let raw = fs::read_to_string(oplog::shard_log_path(&empty, 0)).unwrap_or_default();
    assert!(!raw.contains("\"hmac\":\"\""), "empty mac was acked: {raw}");
    assert!(oplog::read_shard_log(&empty, 0).unwrap().is_empty());
    index.close().await;
}

async fn assert_backup_rejects(backup: &IndexArc) {
    let doc = document("nope");
    let err = backup
        .index_document(doc.clone(), FileType::None)
        .await
        .unwrap_err();
    assert!(err.contains("backup"), "{err}");
    let err = backup.delete_document(0).await.unwrap_err();
    assert!(err.contains("backup"), "{err}");
    let err = backup
        .delete_documents_by_query(SearchRequest {
            query_string: "nope",
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert!(err.contains("backup"), "{err}");
    let err = backup.update_document((0, doc)).await.unwrap_err();
    assert!(err.contains("backup"), "{err}");
    let synonyms = vec![Synonym {
        terms: vec!["street".into(), "road".into()],
        multiway: true,
    }];
    let err = backup.write().await.set_synonyms(&synonyms).unwrap_err();
    assert!(err.contains("backup"), "{err}");
    let err = backup.write().await.add_synonyms(&synonyms).unwrap_err();
    assert!(err.contains("backup"), "{err}");
    let err = backup.write().await.clear_index().await.unwrap_err();
    assert!(err.contains("backup"), "{err}");
}

#[tokio::test]
async fn backup_cannot_promote_itself() {
    let path = scratch("promote");
    let backup = create_index(&path, config(), &schema(true), &[])
        .force_shard_number(2)
        .mute(true)
        .role(IndexRole::Backup)
        .await
        .unwrap();

    {
        let index = backup.read().await;
        let err = index.promote_shard(0, 1).unwrap_err();
        assert!(err.contains("promotion"), "{err}");
        assert_eq!(index.role(), IndexRole::Backup);
        assert_eq!(index.shard_role(0), IndexRole::Backup);
        assert_eq!(index.shard_role(1), IndexRole::Backup);
        assert_eq!(index.fencing_token(0), 0);
        assert_eq!(index.fencing_token(1), 0);
    }
    assert_backup_rejects(&backup).await;

    backup.read().await.grant_shard_write(0);
    let shard = path.join("shards").join("0");
    let ahead = oplog::Generation {
        seq: 4,
        committed_docs: 0,
        lengths: oplog::measure_lengths(&shard).unwrap(),
        bloom: String::new(),
        facet_bounds: Vec::new(),
        medoid_bound: None,
        fencing_token: 0,
        hash: "aa".into(),
        stable: true,
    };
    fs::write(
        oplog::generation_path(&shard),
        serde_json::to_vec_pretty(&ahead).unwrap(),
    )
    .unwrap();
    {
        let index = backup.read().await;
        let err = index.promote_shard(0, 1).unwrap_err();
        assert!(err.contains("promotion"), "{err}");
        assert_eq!(index.shard_role(0), IndexRole::Backup);
        assert_eq!(index.fencing_token(0), 0);
        assert_eq!(index.shard_role(1), IndexRole::Backup);
        assert_eq!(index.fencing_token(1), 0);
    }
    fs::remove_file(oplog::generation_path(&shard)).unwrap();

    {
        let index = backup.read().await;
        let err = index.promote_shard(1, 1).unwrap_err();
        assert!(err.contains("promotion"), "{err}");
        assert_eq!(index.promote_shard(0, 1).unwrap(), 1);
        assert_eq!(index.shard_role(0), IndexRole::Active);
        assert_eq!(index.fencing_token(0), 1);
        assert_eq!(index.shard_role(1), IndexRole::Backup);
        assert_eq!(index.fencing_token(1), 0);
        assert!(index.promote_shard(0, 1).is_err());
        assert_eq!(index.fencing_token(0), 1);
        assert!(index.promote_shard(0, 3).is_err());
        assert_eq!(index.fencing_token(0), 1);
        assert_eq!(index.promote_shard(0, 2).unwrap(), 2);
        assert_eq!(index.shard_role(0), IndexRole::Active);
        assert_eq!(index.fencing_token(0), 2);
        assert!(index.promote_shard(1, 1).is_err());
        assert_eq!(index.shard_role(1), IndexRole::Backup);
        assert_eq!(index.fencing_token(1), 0);
        assert_eq!(index.role(), IndexRole::Backup);
    }
    assert_backup_rejects(&backup).await;
    backup.close().await;
}
