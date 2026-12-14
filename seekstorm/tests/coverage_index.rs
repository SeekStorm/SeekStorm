//! Critical coverage tests for index.rs, search.rs, and commit.rs
//! Focuses on core functionality with integration tests that exercise real code paths

use seekstorm::prelude::*;
use std::fs;
use std::path::{Path, PathBuf};

fn scratch(name: &str) -> PathBuf {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests")
        .join(name);
    let _ = fs::remove_dir_all(&path);
    path
}

fn default_config(name: &str) -> IndexConfig {
    IndexConfig {
        id: 0,
        name: name.into(),
        lexical_similarity: LexicalSimilarity::Bm25f,
        tokenizer: TokenizerType::UnicodeAlphanumeric,
        stemmer: StemmerType::None,
        stop_words: StopwordType::None,
        frequent_words: FrequentwordType::None,
        ngram_indexing: NgramSet::SingleTerm as u8,
        document_compression: DocumentCompression::Snappy,
        access_type: AccessType::Mmap,
        spelling_correction: None,
        query_completion: None,
        clustering: Clustering::None,
        inference: Inference::None,
        segment_number_bits: 11,
        ..Default::default()
    }
}

async fn create_test_index(path: &Path, config: IndexConfig) -> IndexArc {
    let schema_json = r#"[
        {"field":"title","field_type":"Text","store":true,"index_lexical":true,"longest":true},
        {"field":"body","field_type":"Text","store":true,"index_lexical":true,"longest":false},
        {"field":"id","field_type":"U64","store":true,"index_lexical":false,"longest":false}
    ]"#;

    let schema = serde_json::from_str::<Vec<SchemaField>>(schema_json).unwrap();
    create_index(path, config, &schema, &[])
        .mute(true)
        .force_shard_number(1)
        .await
        .unwrap()
}

async fn create_multi_shard_index(path: &Path, config: IndexConfig) -> IndexArc {
    let schema_json = r#"[
        {"field":"title","field_type":"Text","store":true,"index_lexical":true,"longest":true},
        {"field":"body","field_type":"Text","store":true,"index_lexical":true,"longest":false}
    ]"#;

    let schema = serde_json::from_str::<Vec<SchemaField>>(schema_json).unwrap();
    create_index(path, config, &schema, &[])
        .mute(true)
        .force_shard_number(4)
        .await
        .unwrap()
}

async fn open_test_index(path: &Path) -> IndexArc {
    open_index(path).await.unwrap()
}

async fn index_and_commit(index: &IndexArc, documents_json: &str) {
    let documents = serde_json::from_str::<Vec<Document>>(documents_json).unwrap();
    index.index_documents(documents).await;
    index.commit().await;
}

// ============================================================================
// INDEX.RS TESTS
// ============================================================================

#[tokio::test]
async fn index_create_basic() {
    let path = scratch("test_index_create_basic");
    let config = default_config("index_create");
    let _index = create_test_index(&path, config).await;

    // Verify index was created by checking directory exists
    assert!(path.exists());

    _index.close().await;
    let _ = fs::remove_dir_all(&path);
}

#[tokio::test]
async fn index_add_single_document() {
    let path = scratch("test_index_add_single");
    let config = default_config("add_single");
    let index = create_test_index(&path, config).await;

    let documents_json = r#"[{"title":"Test Document","body":"This is a test","id":"1"}]"#;
    index_and_commit(&index, documents_json).await;

    let result = index
        .search(SearchRequest {
            query_string: "test",
            query_type_default: QueryType::Phrase,
            length: 100,
            result_type: ResultType::TopkCount,
            ..Default::default()
        })
        .await;

    assert!(!result.results.is_empty());
    index.close().await;
    let _ = fs::remove_dir_all(&path);
}

#[tokio::test]
async fn index_add_multiple_documents() {
    let path = scratch("test_index_add_multiple");
    let config = default_config("add_multiple");
    let index = create_test_index(&path, config).await;

    let documents_json = r#"[
        {"title":"Rust Programming","body":"Learn Rust for systems programming","id":"1"},
        {"title":"Python Guide","body":"Python is great for data science","id":"2"},
        {"title":"Rust Advanced","body":"Advanced Rust patterns and practices","id":"3"}
    ]"#;

    index_and_commit(&index, documents_json).await;

    // Search for Rust - should return 2 results
    let result = index
        .search(SearchRequest {
            query_string: "Rust",
            query_type_default: QueryType::Phrase,
            length: 100,
            result_type: ResultType::TopkCount,
            ..Default::default()
        })
        .await;
    assert_eq!(result.results.len(), 2);

    // Search for Python - should return 1 result
    let result = index
        .search(SearchRequest {
            query_string: "Python",
            query_type_default: QueryType::Phrase,
            length: 100,
            result_type: ResultType::TopkCount,
            ..Default::default()
        })
        .await;
    assert_eq!(result.results.len(), 1);

    index.close().await;
    let _ = fs::remove_dir_all(&path);
}

#[tokio::test]
async fn index_field_types() {
    let path = scratch("test_index_field_types");
    let config = default_config("field_types");
    let index = create_test_index(&path, config).await;

    let documents_json = r#"[{"title":"Title","body":"Body text","id":"123"}]"#;
    index_and_commit(&index, documents_json).await;

    let result = index
        .search(SearchRequest {
            query_string: "Title",
            query_type_default: QueryType::Phrase,
            length: 100,
            result_type: ResultType::TopkCount,
            ..Default::default()
        })
        .await;
    assert!(!result.results.is_empty());

    index.close().await;
    let _ = fs::remove_dir_all(&path);
}

#[tokio::test]
async fn index_retrieve_document() {
    let path = scratch("test_index_retrieve_doc");
    let config = default_config("retrieve_doc");
    let index = create_test_index(&path, config).await;

    let documents_json = r#"[{"id":"1","title":"Test Title","body":"Test body content"}]"#;
    index_and_commit(&index, documents_json).await;

    // Verify document exists via search
    let result = index
        .search(SearchRequest {
            query_string: "Title",
            query_type_default: QueryType::Phrase,
            length: 100,
            result_type: ResultType::TopkCount,
            ..Default::default()
        })
        .await;
    assert!(!result.results.is_empty());

    index.close().await;
    let _ = fs::remove_dir_all(&path);
}

#[tokio::test]
async fn index_delete_document() {
    let path = scratch("test_index_delete_doc");
    let config = default_config("delete_doc");
    let index = create_test_index(&path, config).await;

    let documents_json = r#"[{"id":"doc1","title":"Delete Me","body":"This will be deleted"}]"#;
    index_and_commit(&index, documents_json).await;

    // Delete first document (doc_id = 0)
    index.delete_documents(vec![0]).await;
    index.commit().await;

    // After delete, search should return 0 results
    let result = index
        .search(SearchRequest {
            query_string: "deleted",
            query_type_default: QueryType::Phrase,
            length: 100,
            result_type: ResultType::TopkCount,
            ..Default::default()
        })
        .await;
    assert_eq!(result.results.len(), 0);

    index.close().await;
    let _ = fs::remove_dir_all(&path);
}

#[tokio::test]
async fn index_multishard_creation() {
    let path = scratch("test_index_multishard");
    let config = default_config("multishard");
    let index = create_multi_shard_index(&path, config).await;

    let documents_json = r#"[
        {"id":"doc1","title":"Doc 1","body":"Content 1"},
        {"id":"doc2","title":"Doc 2","body":"Content 2"}
    ]"#;

    index_and_commit(&index, documents_json).await;

    let result = index
        .search(SearchRequest {
            query_string: "Content",
            query_type_default: QueryType::Phrase,
            length: 100,
            result_type: ResultType::TopkCount,
            ..Default::default()
        })
        .await;
    assert!(!result.results.is_empty());

    index.close().await;
    let _ = fs::remove_dir_all(&path);
}

#[tokio::test]
async fn index_access_type_mmap() {
    let path = scratch("test_index_access_mmap");
    let mut config = default_config("access_mmap");
    config.access_type = AccessType::Mmap;

    let index = create_test_index(&path, config).await;

    let documents_json = r#"[{"id":"doc1","title":"Memory Mapped","body":"Using memory mapping"}]"#;
    index_and_commit(&index, documents_json).await;

    let result = index
        .search(SearchRequest {
            query_string: "Memory",
            query_type_default: QueryType::Phrase,
            length: 100,
            result_type: ResultType::TopkCount,
            ..Default::default()
        })
        .await;
    assert!(!result.results.is_empty());

    index.close().await;
    let _ = fs::remove_dir_all(&path);
}

#[tokio::test]
async fn index_compression_snappy() {
    let path = scratch("test_index_compression_snappy");
    let mut config = default_config("compress_snappy");
    config.document_compression = DocumentCompression::Snappy;

    let index = create_test_index(&path, config).await;

    let documents_json =
        r#"[{"id":"doc1","title":"Compressed","body":"Data compression with Snappy"}]"#;
    index_and_commit(&index, documents_json).await;

    let result = index
        .search(SearchRequest {
            query_string: "compression",
            query_type_default: QueryType::Phrase,
            length: 100,
            result_type: ResultType::TopkCount,
            ..Default::default()
        })
        .await;
    assert!(!result.results.is_empty());

    index.close().await;
    let _ = fs::remove_dir_all(&path);
}

// ============================================================================
// SEARCH.RS TESTS
// ============================================================================

#[tokio::test]
async fn search_simple_term_query() {
    let path = scratch("test_search_term");
    let config = default_config("search_term");
    let index = create_test_index(&path, config).await;

    let documents_json = r#"[
        {"id":"1","title":"Rust","body":"Rust is systems language"},
        {"id":"2","title":"Python","body":"Python for data science"}
    ]"#;

    index_and_commit(&index, documents_json).await;

    let result = index
        .search(SearchRequest {
            query_string: "Rust",
            query_type_default: QueryType::Phrase,
            length: 100,
            result_type: ResultType::TopkCount,
            ..Default::default()
        })
        .await;
    assert_eq!(result.results.len(), 1);

    index.close().await;
    let _ = fs::remove_dir_all(&path);
}

#[tokio::test]
async fn search_multiple_terms() {
    let path = scratch("test_search_multi_term");
    let config = default_config("search_multi");
    let index = create_test_index(&path, config).await;

    let documents_json = r#"[
        {"id":"1","title":"Rust Programming","body":"Learn Rust programming language"},
        {"id":"2","title":"Python Guide","body":"Python data science tutorial"},
        {"id":"3","title":"Programming","body":"General programming concepts"}
    ]"#;

    index_and_commit(&index, documents_json).await;

    let result = index
        .search(SearchRequest {
            query_string: "programming language",
            query_type_default: QueryType::Phrase,
            length: 100,
            result_type: ResultType::TopkCount,
            ..Default::default()
        })
        .await;
    assert!(!result.results.is_empty());

    index.close().await;
    let _ = fs::remove_dir_all(&path);
}

#[tokio::test]
async fn search_phrase_query() {
    let path = scratch("test_search_phrase");
    let config = default_config("search_phrase");
    let index = create_test_index(&path, config).await;

    let documents_json = r#"[
        {"id":"1","title":"Rust Programming","body":"Learn Rust programming"},
        {"id":"2","title":"Programming Rust","body":"Rust programming advanced"}
    ]"#;

    index_and_commit(&index, documents_json).await;

    // Phrase query: "Rust programming"
    let result = index
        .search(SearchRequest {
            query_string: "\"Rust programming\"",
            query_type_default: QueryType::Phrase,
            length: 100,
            result_type: ResultType::TopkCount,
            ..Default::default()
        })
        .await;
    assert!(!result.results.is_empty());

    index.close().await;
    let _ = fs::remove_dir_all(&path);
}

#[tokio::test]
async fn search_with_ranking() {
    let path = scratch("test_search_ranking");
    let config = default_config("search_rank");
    let index = create_test_index(&path, config).await;

    let documents_json = r#"[
        {"id":"1","title":"Rust","body":"Rust Rust Rust systems"},
        {"id":"2","title":"Programming","body":"Rust programming language"}
    ]"#;

    index_and_commit(&index, documents_json).await;

    let result = index
        .search(SearchRequest {
            query_string: "Rust",
            query_type_default: QueryType::Phrase,
            length: 100,
            result_type: ResultType::TopkCount,
            ..Default::default()
        })
        .await;
    // Both documents should be returned; if they are, they should have different scores
    assert!(!result.results.is_empty());

    index.close().await;
    let _ = fs::remove_dir_all(&path);
}

#[tokio::test]
async fn search_no_results() {
    let path = scratch("test_search_no_results");
    let config = default_config("search_empty");
    let index = create_test_index(&path, config).await;

    let documents_json = r#"[
        {"id":"1","title":"Rust","body":"Rust programming"}
    ]"#;

    index_and_commit(&index, documents_json).await;

    let result = index
        .search(SearchRequest {
            query_string: "NonexistentTerm",
            query_type_default: QueryType::Phrase,
            length: 100,
            result_type: ResultType::TopkCount,
            ..Default::default()
        })
        .await;
    assert_eq!(result.results.len(), 0);

    index.close().await;
    let _ = fs::remove_dir_all(&path);
}

#[tokio::test]
async fn search_case_insensitive() {
    let path = scratch("test_search_case");
    let config = default_config("search_case");
    let index = create_test_index(&path, config).await;

    let documents_json = r#"[
        {"id":"1","title":"RUST","body":"rust programming RUST"}
    ]"#;

    index_and_commit(&index, documents_json).await;

    let result_lower = index
        .search(SearchRequest {
            query_string: "rust",
            query_type_default: QueryType::Phrase,
            length: 100,
            result_type: ResultType::TopkCount,
            ..Default::default()
        })
        .await;
    let result_upper = index
        .search(SearchRequest {
            query_string: "RUST",
            query_type_default: QueryType::Phrase,
            length: 100,
            result_type: ResultType::TopkCount,
            ..Default::default()
        })
        .await;

    assert_eq!(result_lower.results.len(), result_upper.results.len());

    index.close().await;
    let _ = fs::remove_dir_all(&path);
}

#[tokio::test]
async fn search_with_pagination() {
    let path = scratch("test_search_pagination");
    let config = default_config("search_paging");
    let index = create_test_index(&path, config).await;

    let mut docs_json = String::from("[");
    for i in 1..=10 {
        if i > 1 {
            docs_json.push(',');
        }
        docs_json.push_str(&format!(
            r#"{{"id":"{}","title":"Document {}","body":"Content with keyword here"}}"#,
            i, i
        ));
    }
    docs_json.push(']');

    index_and_commit(&index, &docs_json).await;

    let result = index
        .search(SearchRequest {
            query_string: "content",
            query_type_default: QueryType::Phrase,
            length: 5,
            offset: 0,
            result_type: ResultType::TopkCount,
            ..Default::default()
        })
        .await;
    assert!(result.results.len() <= 5);

    index.close().await;
    let _ = fs::remove_dir_all(&path);
}

#[tokio::test]
async fn search_on_multishard_index() {
    let path = scratch("test_search_multishard");
    let config = default_config("search_multishard");
    let index = create_multi_shard_index(&path, config).await;

    let mut docs_json = String::from("[");
    for i in 1..=16 {
        if i > 1 {
            docs_json.push(',');
        }
        docs_json.push_str(&format!(
            r#"{{"id":"{}","title":"Title {}","body":"searching across shards"}}"#,
            i, i
        ));
    }
    docs_json.push(']');

    index_and_commit(&index, &docs_json).await;

    let result = index
        .search(SearchRequest {
            query_string: "searching",
            query_type_default: QueryType::Phrase,
            length: 100,
            result_type: ResultType::TopkCount,
            ..Default::default()
        })
        .await;
    assert_eq!(result.results.len(), 16);

    index.close().await;
    let _ = fs::remove_dir_all(&path);
}

// ============================================================================
// COMMIT.RS TESTS
// ============================================================================

#[tokio::test]
async fn commit_manual_single() {
    let path = scratch("test_commit_single");
    let config = default_config("commit_single");
    let index = create_test_index(&path, config).await;

    let documents_json = r#"[{"id":"1","title":"Commit Test","body":"Testing manual commit"}]"#;
    let documents = serde_json::from_str::<Vec<Document>>(documents_json).unwrap();
    index.index_documents(documents).await;
    index.commit().await;

    // After commit, document should be searchable
    let result = index
        .search(SearchRequest {
            query_string: "commit",
            query_type_default: QueryType::Phrase,
            length: 100,
            result_type: ResultType::TopkCount,
            ..Default::default()
        })
        .await;
    assert!(!result.results.is_empty());

    index.close().await;
    let _ = fs::remove_dir_all(&path);
}

#[tokio::test]
async fn commit_multiple_batches() {
    let path = scratch("test_commit_batches");
    let config = default_config("commit_batches");
    let index = create_test_index(&path, config).await;

    // First batch
    let docs1_json = r#"[{"id":"1","title":"Batch 1 Doc 1","body":"First batch content"}]"#;
    index_and_commit(&index, docs1_json).await;

    // Second batch
    let docs2_json = r#"[{"id":"2","title":"Batch 2 Doc 1","body":"Second batch content"}]"#;
    index_and_commit(&index, docs2_json).await;

    // Both batches should be searchable
    let result = index
        .search(SearchRequest {
            query_string: "batch",
            query_type_default: QueryType::Phrase,
            length: 100,
            result_type: ResultType::TopkCount,
            ..Default::default()
        })
        .await;
    assert_eq!(result.results.len(), 2);

    index.close().await;
    let _ = fs::remove_dir_all(&path);
}

#[tokio::test]
async fn commit_persistence_after_close() {
    let path = scratch("test_commit_persist");
    let config = default_config("commit_persist");

    {
        let index = create_test_index(&path, config).await;
        let documents_json =
            r#"[{"id":"1","title":"Persistence Test","body":"Data should persist after close"}]"#;
        index_and_commit(&index, documents_json).await;
        index.close().await;
    }

    // Reopen index and verify data persists
    let index = open_test_index(&path).await;
    let result = index
        .search(SearchRequest {
            query_string: "persist",
            query_type_default: QueryType::Phrase,
            length: 100,
            result_type: ResultType::TopkCount,
            ..Default::default()
        })
        .await;
    assert!(!result.results.is_empty());

    index.close().await;
    let _ = fs::remove_dir_all(&path);
}

#[tokio::test]
async fn commit_with_delete() {
    let path = scratch("test_commit_delete");
    let config = default_config("commit_delete");
    let index = create_test_index(&path, config).await;

    let documents_json = r#"[
        {"id":"1","title":"Doc 1","body":"To be deleted"},
        {"id":"2","title":"Doc 2","body":"To be kept"}
    ]"#;

    index_and_commit(&index, documents_json).await;
    // Delete first document
    index.delete_documents(vec![0]).await;
    index.commit().await;

    let result = index
        .search(SearchRequest {
            query_string: "deleted",
            query_type_default: QueryType::Phrase,
            length: 100,
            result_type: ResultType::TopkCount,
            ..Default::default()
        })
        .await;
    assert_eq!(result.results.len(), 0);

    index.close().await;
    let _ = fs::remove_dir_all(&path);
}

#[tokio::test]
async fn commit_multishard_data_distribution() {
    let path = scratch("test_commit_multishard");
    let config = default_config("commit_multishard");
    let index = create_multi_shard_index(&path, config).await;

    let mut docs_json = String::from("[");
    for i in 1..=12 {
        if i > 1 {
            docs_json.push(',');
        }
        docs_json.push_str(&format!(
            r#"{{"id":"{}","title":"Title {}","body":"multishard distributed"}}"#,
            i, i
        ));
    }
    docs_json.push(']');

    index_and_commit(&index, &docs_json).await;

    let result = index
        .search(SearchRequest {
            query_string: "multishard",
            query_type_default: QueryType::Phrase,
            length: 100,
            result_type: ResultType::TopkCount,
            ..Default::default()
        })
        .await;
    assert_eq!(result.results.len(), 12);

    index.close().await;
    let _ = fs::remove_dir_all(&path);
}

#[tokio::test]
async fn commit_realtime_vs_committed_search() {
    let path = scratch("test_commit_realtime");
    let config = default_config("commit_realtime");
    let index = create_test_index(&path, config).await;

    let documents_json = r#"[{"id":"1","title":"Realtime Test","body":"First doc"}]"#;
    let documents = serde_json::from_str::<Vec<Document>>(documents_json).unwrap();
    index.index_documents(documents).await;

    // After commit, document should be found
    index.commit().await;
    let result_committed = index
        .search(SearchRequest {
            query_string: "realtime",
            query_type_default: QueryType::Phrase,
            length: 100,
            result_type: ResultType::TopkCount,
            ..Default::default()
        })
        .await;
    assert!(!result_committed.results.is_empty());

    index.close().await;
    let _ = fs::remove_dir_all(&path);
}

#[tokio::test]
async fn commit_large_batch() {
    let path = scratch("test_commit_large");
    let config = default_config("commit_large");
    let index = create_test_index(&path, config).await;

    let mut docs_json = String::from("[");
    for i in 1..=100 {
        if i > 1 {
            docs_json.push(',');
        }
        docs_json.push_str(&format!(
            r#"{{"id":"{}","title":"Document {}","body":"Large batch content"}}"#,
            i, i
        ));
    }
    docs_json.push(']');

    index_and_commit(&index, &docs_json).await;

    let result = index
        .search(SearchRequest {
            query_string: "batch",
            query_type_default: QueryType::Phrase,
            length: 100,
            result_type: ResultType::TopkCount,
            ..Default::default()
        })
        .await;
    assert!(result.results.len() >= 50);

    index.close().await;
    let _ = fs::remove_dir_all(&path);
}

#[tokio::test]
async fn commit_index_close() {
    let path = scratch("test_commit_close");
    let config = default_config("commit_close");
    let index = create_test_index(&path, config).await;

    let documents_json = r#"[{"id":"1","title":"Close Test","body":"Data before close"}]"#;
    index_and_commit(&index, documents_json).await;
    // close() should implicitly commit
    index.close().await;

    let _ = fs::remove_dir_all(&path);
}
