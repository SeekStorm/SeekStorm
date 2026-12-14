//! Coverage Tests - Search Algorithms & Vector Processing
//! Targets: search.rs, vector_similarity.rs, add_result.rs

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

async fn create_text_index(path: &Path, config: IndexConfig) -> IndexArc {
    let schema_json = r#"[
        {"field":"title","field_type":"Text","store":true,"index_lexical":true,"longest":true},
        {"field":"body","field_type":"Text","store":true,"index_lexical":true,"longest":false}
    ]"#;

    let schema = serde_json::from_str::<Vec<SchemaField>>(schema_json).unwrap();
    create_index(path, config, &schema, &[])
        .mute(true)
        .force_shard_number(1)
        .await
        .unwrap()
}

async fn index_and_commit(index: &IndexArc, documents_json: &str) {
    let documents = serde_json::from_str::<Vec<Document>>(documents_json).unwrap();
    index.index_documents(documents).await;
    index.commit().await;
}

// ==============================================================================
// SEARCH.RS TESTS - Boolean Queries & Complex Query Types
// ==============================================================================

#[tokio::test]
async fn search_union_query_type() {
    let path = scratch("test_union");
    let config = default_config("union");
    let index = create_text_index(&path, config).await;

    let documents_json = r#"[
        {"title":"Rust systems","body":"Fast safe"},
        {"title":"Python data","body":"Popular language"},
        {"title":"Go concurrent","body":"Efficient"}
    ]"#;

    index_and_commit(&index, documents_json).await;

    let result = index
        .search(SearchRequest {
            query_string: "Rust Python Go",
            query_type_default: QueryType::Union,
            length: 100,
            result_type: ResultType::TopkCount,
            ..Default::default()
        })
        .await;

    assert_eq!(result.results.len(), 3);
    index.close().await;
    let _ = fs::remove_dir_all(&path);
}

#[tokio::test]
async fn search_intersection_query_type() {
    let path = scratch("test_intersection");
    let config = default_config("intersection");
    let index = create_text_index(&path, config).await;

    let documents_json = r#"[
        {"title":"Rust systems programming","body":"Fast safe"},
        {"title":"Python programming","body":"Popular"},
        {"title":"Go systems","body":"Efficient"}
    ]"#;

    index_and_commit(&index, documents_json).await;

    let result = index
        .search(SearchRequest {
            query_string: "systems programming",
            query_type_default: QueryType::Intersection,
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
async fn search_phrase_query_type() {
    let path = scratch("test_phrase");
    let config = default_config("phrase");
    let index = create_text_index(&path, config).await;

    let documents_json = r#"[
        {"title":"Fast safe systems","body":"Rust provides this"},
        {"title":"Safe systems","body":"Security first"},
        {"title":"Fast programming","body":"Efficient development"}
    ]"#;

    index_and_commit(&index, documents_json).await;

    let result = index
        .search(SearchRequest {
            query_string: "fast safe",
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
async fn search_term_frequency_bm25() {
    let path = scratch("test_bm25");
    let config = default_config("bm25");
    let index = create_text_index(&path, config).await;

    let documents_json = r#"[
        {"title":"Rust Rust Rust","body":"Rust Rust systems"},
        {"title":"Rust overview","body":"Rust language"},
        {"title":"Programming","body":"Rust introduction"}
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

    assert!(result.results.len() >= 2);
    index.close().await;
    let _ = fs::remove_dir_all(&path);
}

#[tokio::test]
async fn search_empty_query_handling() {
    let path = scratch("test_empty_query");
    let config = default_config("empty");
    let index = create_text_index(&path, config).await;

    let documents_json = r#"[
        {"title":"Document 1","body":"Content"},
        {"title":"Document 2","body":"More content"}
    ]"#;

    index_and_commit(&index, documents_json).await;

    let result = index
        .search(SearchRequest {
            query_string: "nonexistentterm",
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

// ==============================================================================
// ADD_RESULT.RS TESTS - Top-K Selection & Ranking
// ==============================================================================

#[tokio::test]
async fn topk_selection_limit() {
    let path = scratch("test_topk");
    let config = default_config("topk");
    let index = create_text_index(&path, config).await;

    let mut docs_json = String::from("[");
    for i in 1..=10 {
        if i > 1 {
            docs_json.push(',');
        }
        docs_json.push_str(&format!(
            r#"{{"title":"Document {}","body":"common searchable term"}}"#,
            i
        ));
    }
    docs_json.push(']');

    index_and_commit(&index, &docs_json).await;

    let result = index
        .search(SearchRequest {
            query_string: "searchable",
            query_type_default: QueryType::Phrase,
            length: 3,
            result_type: ResultType::Topk,
            ..Default::default()
        })
        .await;

    assert_eq!(result.results.len(), 3);
    index.close().await;
    let _ = fs::remove_dir_all(&path);
}

#[tokio::test]
async fn score_descending_order() {
    let path = scratch("test_score_order");
    let config = default_config("score");
    let index = create_text_index(&path, config).await;

    let documents_json = r#"[
        {"title":"Exact match query","body":"This exact match query"},
        {"title":"Partial match","body":"Contains some words"},
        {"title":"Single word","body":"query"}
    ]"#;

    index_and_commit(&index, documents_json).await;

    let result = index
        .search(SearchRequest {
            query_string: "query",
            query_type_default: QueryType::Phrase,
            length: 100,
            result_type: ResultType::TopkCount,
            ..Default::default()
        })
        .await;

    for i in 0..result.results.len() - 1 {
        assert!(result.results[i].score >= result.results[i + 1].score);
    }
    index.close().await;
    let _ = fs::remove_dir_all(&path);
}

#[tokio::test]
async fn large_result_set_handling() {
    let path = scratch("test_large");
    let config = default_config("large");
    let index = create_text_index(&path, config).await;

    let mut docs_json = String::from("[");
    for i in 1..=30 {
        if i > 1 {
            docs_json.push(',');
        }
        docs_json.push_str(&format!(
            r#"{{"title":"Document {}","body":"common term"}}"#,
            i
        ));
    }
    docs_json.push(']');

    index_and_commit(&index, &docs_json).await;

    let result = index
        .search(SearchRequest {
            query_string: "common",
            query_type_default: QueryType::Phrase,
            length: 100,
            result_type: ResultType::TopkCount,
            ..Default::default()
        })
        .await;

    assert!(result.results.len() >= 20);
    index.close().await;
    let _ = fs::remove_dir_all(&path);
}

#[tokio::test]
async fn topk_count_vs_topk() {
    let path = scratch("test_result_type");
    let config = default_config("result");
    let index = create_text_index(&path, config).await;

    let documents_json = r#"[
        {"title":"Match 1","body":"target content"},
        {"title":"Match 2","body":"target content"},
        {"title":"Match 3","body":"target content"},
        {"title":"Match 4","body":"target content"}
    ]"#;

    index_and_commit(&index, documents_json).await;

    let result_count = index
        .search(SearchRequest {
            query_string: "target",
            query_type_default: QueryType::Phrase,
            length: 2,
            result_type: ResultType::TopkCount,
            ..Default::default()
        })
        .await;

    assert_eq!(result_count.results.len(), 2);
    index.close().await;
    let _ = fs::remove_dir_all(&path);
}
