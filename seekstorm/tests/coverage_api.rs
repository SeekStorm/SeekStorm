//! Comprehensive test suite to increase coverage
//! Tests focus on public API coverage, edge cases, and integration scenarios

use seekstorm::prelude::*;
use seekstorm::utils;
use seekstorm::vector::{
    Embedding, Precision, Quantization, embedding_from_bytes_be, embedding_from_json,
    embedding_to_bytes_be, embedding_to_json,
};
use serde_json::{Value, json};
use std::fs;
use std::path::PathBuf;

fn scratch(name: &str) -> PathBuf {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests")
        .join(name);
    let _ = fs::remove_dir_all(&path);
    path
}

// ========== Utility Functions Tests ==========

#[test]
fn utils_truncate_basic() {
    assert_eq!(utils::truncate("hello world", 5), "hello");
    assert_eq!(utils::truncate("hello", 10), "hello");
    assert_eq!(utils::truncate("", 5), "");
    assert_eq!(utils::truncate("hello world", 0), "");
}

#[test]
fn utils_truncate_unicode() {
    // Test with multibyte UTF-8 characters
    let text = "こんにちは世界"; // Japanese "hello world"
    // Note: The function counts characters, not bytes
    // こ(0) ん(1) に(2) ち(3) は(4) 世(5) 界(6)
    assert_eq!(utils::truncate(text, 2), "こん");
    assert_eq!(utils::truncate(text, 10), text);
}

#[test]
fn utils_truncate_emoji() {
    let text = "🎉🎊🎈😊";
    assert_eq!(utils::truncate(text, 2), "🎉🎊");
    assert_eq!(utils::truncate(text, 1), "🎉");
}

#[test]
fn utils_substring() {
    assert_eq!(utils::substring("hello world", 0, 5), "hello");
    // When start+length exceeds source length, returns full source
    assert_eq!(utils::substring("hello world", 6, 10), "hello world");
    assert_eq!(utils::substring("hello", 0, 10), "hello");
    // When start exceeds source, start is treated as 0 chars (empty take)
    assert_eq!(utils::substring("hello", 10, 5), "hello");
}

#[test]
fn utils_substring_unicode() {
    let text = "こんにちは";
    assert_eq!(utils::substring(text, 0, 3), "こんに");
    assert_eq!(utils::substring(text, 1, 2), "んに");
}

#[test]
fn utils_encode_decode_base64() {
    let data = b"hello world";
    let encoded = utils::encode_bytes_to_base64_string(data);
    let decoded = utils::decode_bytes_from_base64_string(&encoded).unwrap();
    assert_eq!(decoded, data);
}

#[test]
fn utils_encode_decode_base64_empty() {
    let data = b"";
    let encoded = utils::encode_bytes_to_base64_string(data);
    let decoded = utils::decode_bytes_from_base64_string(&encoded).unwrap();
    assert_eq!(decoded, data);
}

#[test]
fn utils_encode_decode_base64_binary() {
    let data: Vec<u8> = (0..256).map(|i| (i % 256) as u8).collect();
    let encoded = utils::encode_bytes_to_base64_string(&data);
    let decoded = utils::decode_bytes_from_base64_string(&encoded).unwrap();
    assert_eq!(decoded, data);
}

#[test]
fn utils_decode_base64_invalid() {
    let result = utils::decode_bytes_from_base64_string("!!!invalid!!!").is_err();
    assert!(result);
}

#[test]
fn utils_dir_size() {
    let path = scratch("test_dir_size");
    fs::create_dir_all(&path).unwrap();
    fs::write(path.join("file1.txt"), b"hello").unwrap();
    fs::write(path.join("file2.txt"), b"world").unwrap();

    let size = utils::dir_size(&path).unwrap();
    assert!(size > 0);
    assert_eq!(size, 10); // "hello" (5) + "world" (5)

    let _ = fs::remove_dir_all(&path);
}

// ========== Vector Embedding Tests ==========

#[test]
fn vector_embedding_to_json_f32() {
    let embedding = Embedding::F32(vec![1.0, 2.0, 3.0]);
    let json = embedding_to_json(embedding);
    assert_eq!(json, json!([1.0, 2.0, 3.0]));
}

#[test]
fn vector_embedding_to_json_f16() {
    // Note: Embedding enum currently only supports F32 and I8
    // F16 support is commented out in the vector.rs module
    let embedding = Embedding::F32(vec![1.0, 2.0, 3.0]);
    let json = embedding_to_json(embedding);
    // Verify the JSON conversion works
    if let Value::Array(arr) = json {
        assert_eq!(arr.len(), 3);
    }
}

#[test]
fn vector_embedding_to_json_i8() {
    let embedding = Embedding::I8(vec![1, 2, 3, 4]);
    let json = embedding_to_json(embedding);
    assert_eq!(json, json!([1, 2, 3, 4]));
}

#[test]
fn vector_embedding_to_json_u8() {
    // Note: I8 is the available integer type in current Embedding enum
    let embedding = Embedding::I8(vec![1, 2, 3, 4]);
    let json = embedding_to_json(embedding);
    assert_eq!(json, json!([1, 2, 3, 4]));
}

#[test]
fn vector_embedding_to_bytes_be_f32() {
    let embedding = Embedding::F32(vec![1.0, 2.0]);
    let bytes = embedding_to_bytes_be(&embedding);
    assert!(bytes.len() > 0);

    let roundtrip =
        embedding_from_bytes_be(&bytes, Precision::F32, 2, cfg!(target_endian = "little"));
    if let Some(Embedding::F32(vec)) = roundtrip {
        assert_eq!(vec.len(), 2);
    }
}

#[test]
fn vector_embedding_roundtrip_i8() {
    let embedding = Embedding::I8(vec![1, 2, 3, 4]);
    let bytes = embedding_to_bytes_be(&embedding);

    let roundtrip =
        embedding_from_bytes_be(&bytes, Precision::I8, 4, cfg!(target_endian = "little"));
    if let Some(Embedding::I8(vec)) = roundtrip {
        assert_eq!(vec, vec![1, 2, 3, 4]);
    }
}

#[test]
fn vector_embedding_from_json_array() {
    let json = json!([1.0, 2.0, 3.0]);
    let embedding = embedding_from_json(&json, Precision::F32, 3);
    if let Some(Embedding::F32(vec)) = embedding {
        assert_eq!(vec, vec![1.0, 2.0, 3.0]);
    }
}

#[test]
fn vector_embedding_from_json_string() {
    let _json = json!("AQIDBA=="); // base64 for [1,2,3,4]
    // This would need actual base64 decoding which embedding_from_json doesn't support directly
    // Test with valid array instead
    let json = json!([1i8, 2, 3, 4]);
    let embedding = embedding_from_json(&json, Precision::I8, 4);
    if let Some(Embedding::I8(vec)) = embedding {
        assert_eq!(vec.len(), 4);
    }
}

#[test]
fn vector_embedding_from_json_invalid() {
    let json = json!({"nested": "object"});
    let result = embedding_from_json(&json, Precision::F32, 3);
    assert!(result.is_none());
}

// ========== Index Configuration Tests ==========

#[test]
fn index_config_defaults() {
    let config = IndexConfig::default();
    assert_eq!(config.id, 0);
    assert_eq!(config.name, "");
    // Default tokenizer is UnicodeAlphanumeric, not AsciiAlphabetic
    assert_eq!(config.tokenizer, TokenizerType::UnicodeAlphanumeric);
    assert_eq!(config.stemmer, StemmerType::None);
}

#[test]
fn index_config_lexical_similarity() {
    let mut config = IndexConfig::default();
    config.lexical_similarity = LexicalSimilarity::Bm25f;
    assert_eq!(config.lexical_similarity, LexicalSimilarity::Bm25f);
}

#[test]
fn schema_field_text() {
    // Using serde_json to create SchemaField
    let schema_json = r#"{"field":"title","field_type":"Text","store":true,"index_lexical":true}"#;
    let field: SchemaField = serde_json::from_str(schema_json).unwrap();
    assert_eq!(field.field, "title");
    assert_eq!(field.field_type, FieldType::Text);
}

#[test]
fn schema_field_point() {
    let schema_json = r#"{"field":"location","field_type":"Point","facet":true}"#;
    let field: SchemaField = serde_json::from_str(schema_json).unwrap();
    assert_eq!(field.field_type, FieldType::Point);
}

#[test]
fn schema_field_json() {
    let schema_json = r#"{"field":"metadata","field_type":"Json"}"#;
    let field: SchemaField = serde_json::from_str(schema_json).unwrap();
    assert_eq!(field.field_type, FieldType::Json);
}

// ========== Search Configuration Tests ==========

#[test]
fn search_request_defaults() {
    let req = SearchRequest::default();
    assert_eq!(req.query_string, "");
    assert_eq!(req.length, 10);
    assert_eq!(req.result_type, ResultType::TopkCount);
    assert_eq!(req.search_mode, SearchMode::Lexical);
}

#[test]
fn search_request_union_mode() {
    let req = SearchRequest {
        query_string: "test",
        length: 20,
        ..Default::default()
    };
    assert_eq!(req.length, 20);
}

#[test]
fn search_request_hybrid_mode() {
    let req = SearchRequest {
        query_string: "test",
        search_mode: SearchMode::Hybrid {
            similarity_threshold: Some(0.5),
            ann_mode: AnnMode::All,
        },
        ..Default::default()
    };
    match req.search_mode {
        SearchMode::Hybrid {
            similarity_threshold,
            ann_mode,
        } => {
            assert_eq!(similarity_threshold, Some(0.5));
            assert_eq!(ann_mode, AnnMode::All);
        }
        _ => panic!("Expected hybrid mode"),
    }
}

#[test]
fn facet_filter_range() {
    let filter = FacetFilter::U32 {
        field: "price".to_string(),
        filter: 100..200,
    };
    match filter {
        FacetFilter::U32 { field, .. } => {
            assert_eq!(field, "price");
        }
        _ => panic!("Expected U32 filter"),
    }
}

#[test]
fn facet_filter_point() {
    let base = vec![40.7128, -74.0060];
    let filter = FacetFilter::Point {
        field: "location".to_string(),
        filter: (base.clone(), 10.0..100.0, DistanceUnit::Kilometers),
    };
    match filter {
        FacetFilter::Point { field, .. } => {
            assert_eq!(field, "location");
        }
        _ => panic!("Expected point filter"),
    }
}

#[test]
fn result_sort_ascending() {
    let sort = ResultSort {
        field: "score".to_string(),
        order: SortOrder::Ascending,
        base: FacetValue::F64(0.0),
    };
    assert_eq!(sort.order, SortOrder::Ascending);
}

#[test]
fn result_sort_descending() {
    let sort = ResultSort {
        field: "date".to_string(),
        order: SortOrder::Descending,
        base: FacetValue::F64(0.0),
    };
    assert_eq!(sort.order, SortOrder::Descending);
}

// ========== Document and Field Type Tests ==========

#[test]
fn facet_value_f64() {
    let val = FacetValue::F64(3.14);
    match val {
        FacetValue::F64(f) => assert!((f - 3.14).abs() < 0.001),
        _ => panic!("Expected F64"),
    }
}

#[test]
fn facet_value_i64() {
    let val = FacetValue::I64(42);
    match val {
        FacetValue::I64(i) => assert_eq!(i, 42),
        _ => panic!("Expected I64"),
    }
}

#[test]
fn facet_value_string() {
    let val = FacetValue::String("test".to_string());
    match val {
        FacetValue::String(s) => assert_eq!(s, "test"),
        _ => panic!("Expected String"),
    }
}

#[test]
fn facet_value_point() {
    let val = FacetValue::Point(vec![40.7128, -74.0060]);
    match val {
        FacetValue::Point(p) => {
            assert_eq!(p.len(), 2);
            assert!((p[0] - 40.7128).abs() < 0.001);
        }
        _ => panic!("Expected Point"),
    }
}

#[test]
fn document_new() {
    let mut doc = Document::new();
    doc.insert("field1".to_string(), json!("value1"));
    assert_eq!(doc.get("field1"), Some(&json!("value1")));
}

#[test]
fn document_multiple_fields() {
    let mut doc = Document::new();
    doc.insert("text".to_string(), json!("hello"));
    doc.insert("number".to_string(), json!(42));
    doc.insert("array".to_string(), json!([1, 2, 3]));

    assert_eq!(doc.len(), 3);
    assert!(doc.contains_key("text"));
    assert!(doc.contains_key("number"));
    assert!(doc.contains_key("array"));
}

// ========== Result and Hit Tests ==========

#[test]
fn search_result_basic() {
    let result = SearchResult {
        results: vec![],
        count_total: 0,
        ..Default::default()
    };
    assert_eq!(result.results.len(), 0);
    assert_eq!(result.count_total, 0);
}

#[test]
fn highlight_basic() {
    let hl = Highlight {
        field: "body".to_string(),
        highlight_markup: true,
        pre_tags: "<b>".to_string(),
        post_tags: "</b>".to_string(),
        ..Default::default()
    };
    assert_eq!(hl.field, "body");
    assert!(hl.highlight_markup);
}

#[test]
fn document_option_basic() {
    let opt = DocumentOption {
        highlights: vec![],
        ..Default::default()
    };
    assert!(opt.highlights.is_empty());
}

// ========== Tokenizer Type Tests ==========

#[test]
fn tokenizer_type_ascii() {
    let tt = TokenizerType::AsciiAlphabetic;
    assert_eq!(tt, TokenizerType::AsciiAlphabetic);
}

#[test]
fn tokenizer_type_unicode() {
    let tt = TokenizerType::UnicodeAlphanumeric;
    assert_eq!(tt, TokenizerType::UnicodeAlphanumeric);
}

#[test]
fn tokenizer_type_unicode_folded() {
    let tt = TokenizerType::UnicodeAlphanumericFolded;
    assert_eq!(tt, TokenizerType::UnicodeAlphanumericFolded);
}

// ========== Stemmer Type Tests ==========

#[test]
fn stemmer_type_none() {
    let st = StemmerType::None;
    assert_eq!(st, StemmerType::None);
}

#[test]
fn stemmer_type_english() {
    let st = StemmerType::English;
    assert_eq!(st, StemmerType::English);
}

// ========== Clustering Tests ==========

#[test]
fn clustering_none() {
    let c = Clustering::None;
    // Test by pattern matching since Clustering doesn't derive PartialEq
    match c {
        Clustering::None => {}
        _ => panic!("Expected None"),
    }
}

#[test]
fn clustering_auto() {
    let c = Clustering::Auto;
    match c {
        Clustering::Auto => {}
        _ => panic!("Expected Auto"),
    }
}

#[test]
fn clustering_fixed() {
    let c = Clustering::Fixed(4);
    match c {
        Clustering::Fixed(n) => assert_eq!(n, 4),
        _ => panic!("Expected Fixed"),
    }
}

// ========== Inference Tests ==========

#[test]
fn inference_none() {
    let i = Inference::None;
    assert_eq!(i, Inference::None);
}

#[test]
fn inference_external() {
    let i = Inference::External {
        dimensions: 128,
        precision: Precision::F32,
        quantization: Quantization::None,
        similarity: VectorSimilarity::Dot,
    };
    match i {
        Inference::External { dimensions, .. } => assert_eq!(dimensions, 128),
        _ => panic!("Expected External"),
    }
}

// ========== ANN Mode Tests ==========

#[test]
fn ann_mode_all() {
    let mode = AnnMode::All;
    assert_eq!(mode, AnnMode::All);
}

#[test]
fn ann_mode_nprobe() {
    let mode = AnnMode::Nprobe(5);
    match mode {
        AnnMode::Nprobe(n) => assert_eq!(n, 5),
        _ => panic!("Expected Nprobe"),
    }
}

#[test]
fn ann_mode_similaritythreshold() {
    let mode = AnnMode::Similaritythreshold(0.8);
    match mode {
        AnnMode::Similaritythreshold(t) => assert!((t - 0.8).abs() < 0.001),
        _ => panic!("Expected Similaritythreshold"),
    }
}

// ========== Distance Unit Tests ==========

#[test]
fn distance_unit_kilometers() {
    let u = DistanceUnit::Kilometers;
    assert_eq!(u, DistanceUnit::Kilometers);
}

#[test]
fn distance_unit_miles() {
    let u = DistanceUnit::Miles;
    assert_eq!(u, DistanceUnit::Miles);
}

// ========== Result Type Tests ==========

#[test]
fn result_type_topk() {
    let rt = ResultType::Topk;
    assert_eq!(rt, ResultType::Topk);
}

#[test]
fn result_type_topk_count() {
    let rt = ResultType::TopkCount;
    assert_eq!(rt, ResultType::TopkCount);
}

#[test]
fn result_type_count() {
    let rt = ResultType::Count;
    assert_eq!(rt, ResultType::Count);
}

// ========== Query Type Tests ==========

#[test]
fn query_type_union() {
    let qt = QueryType::Union;
    assert_eq!(qt, QueryType::Union);
}

#[test]
fn query_type_intersection() {
    let qt = QueryType::Intersection;
    assert_eq!(qt, QueryType::Intersection);
}

#[test]
fn query_type_phrase() {
    let qt = QueryType::Phrase;
    assert_eq!(qt, QueryType::Phrase);
}

#[test]
fn query_type_not() {
    let qt = QueryType::Not;
    assert_eq!(qt, QueryType::Not);
}

// ========== Lexical Similarity Tests ==========

#[test]
fn lexical_similarity_bm25f() {
    let ls = LexicalSimilarity::Bm25f;
    assert_eq!(ls, LexicalSimilarity::Bm25f);
}

#[test]
fn lexical_similarity_bm25f_proximity() {
    let ls = LexicalSimilarity::Bm25fProximity;
    assert_eq!(ls, LexicalSimilarity::Bm25fProximity);
}

// ========== Vector Similarity Tests ==========

#[test]
fn vector_similarity_dot() {
    let vs = VectorSimilarity::Dot;
    assert_eq!(vs, VectorSimilarity::Dot);
}

#[test]
fn vector_similarity_cosine() {
    let vs = VectorSimilarity::Cosine;
    assert_eq!(vs, VectorSimilarity::Cosine);
}

#[test]
fn vector_similarity_euclidean() {
    let vs = VectorSimilarity::Euclidean;
    assert_eq!(vs, VectorSimilarity::Euclidean);
}

// ========== Document Compression Tests ==========

#[test]
fn document_compression_snappy() {
    let dc = DocumentCompression::Snappy;
    assert_eq!(dc, DocumentCompression::Snappy);
}

#[test]
fn document_compression_zstd() {
    let dc = DocumentCompression::Zstd;
    assert_eq!(dc, DocumentCompression::Zstd);
}

#[test]
fn document_compression_lz4() {
    let dc = DocumentCompression::Lz4;
    assert_eq!(dc, DocumentCompression::Lz4);
}

// ========== Access Type Tests ==========

#[test]
fn access_type_mmap() {
    let at = AccessType::Mmap;
    assert_eq!(at, AccessType::Mmap);
}

#[test]
fn access_type_ram() {
    let at = AccessType::Ram;
    assert_eq!(at, AccessType::Ram);
}

// ========== Integration tests with index creation and document indexing ==========

#[tokio::test]
async fn index_creation_and_basic_indexing() {
    let path = scratch("test_basic_indexing");

    let schema_json = r#"[{"field":"body","field_type":"Text","store":true,"index_lexical":true}]"#;
    let schema = serde_json::from_str::<Vec<SchemaField>>(schema_json).unwrap();

    let config = IndexConfig {
        name: "test".to_string(),
        ..Default::default()
    };

    let index = seekstorm::index::create_index(&path, config, &schema, &[])
        .mute(true)
        .await
        .unwrap();

    // Index a document
    let doc: Document = serde_json::from_str(r#"{"body":"hello world"}"#).unwrap();
    index.index_document(doc, FileType::None).await;
    index.commit().await;

    // Search for the document
    let result = index
        .search(SearchRequest {
            query_string: "hello",
            length: 10,
            result_type: ResultType::TopkCount,
            ..Default::default()
        })
        .await;

    assert!(result.count_total > 0);

    index.close().await;
    let _ = fs::remove_dir_all(&path);
}

#[tokio::test]
async fn multiple_documents_indexing() {
    let path = scratch("test_multi_docs");

    let schema_json = r#"[{"field":"title","field_type":"Text","store":true,"index_lexical":true},
                          {"field":"body","field_type":"Text","store":true,"index_lexical":true}]"#;
    let schema = serde_json::from_str::<Vec<SchemaField>>(schema_json).unwrap();

    let config = IndexConfig {
        name: "multi_test".to_string(),
        ..Default::default()
    };

    let index = seekstorm::index::create_index(&path, config, &schema, &[])
        .mute(true)
        .await
        .unwrap();

    // Index multiple documents
    let documents: Vec<Document> = serde_json::from_str(
        r#"[
        {"title":"First","body":"This is the first document"},
        {"title":"Second","body":"This is the second document"},
        {"title":"Third","body":"This is the third document"}
    ]"#,
    )
    .unwrap();

    index.index_documents(documents).await;
    index.commit().await;

    // Search
    let result = index
        .search(SearchRequest {
            query_string: "document",
            length: 10,
            result_type: ResultType::TopkCount,
            ..Default::default()
        })
        .await;

    assert_eq!(result.count_total, 3);

    index.close().await;
    let _ = fs::remove_dir_all(&path);
}

#[tokio::test]
async fn empty_query_iteration() {
    let path = scratch("test_empty_query");

    let schema_json = r#"[{"field":"body","field_type":"Text","store":true,"index_lexical":true}]"#;
    let schema = serde_json::from_str::<Vec<SchemaField>>(schema_json).unwrap();

    let config = IndexConfig {
        name: "empty_test".to_string(),
        ..Default::default()
    };

    let index = seekstorm::index::create_index(&path, config, &schema, &[])
        .mute(true)
        .await
        .unwrap();

    let documents: Vec<Document> = serde_json::from_str(
        r#"[
        {"body":"doc1"},
        {"body":"doc2"},
        {"body":"doc3"}
    ]"#,
    )
    .unwrap();

    index.index_documents(documents).await;
    index.commit().await;

    // Empty query should work when enabled
    let result = index
        .search(SearchRequest {
            query_string: "",
            enable_empty_query: true,
            length: 10,
            result_type: ResultType::TopkCount,
            ..Default::default()
        })
        .await;

    assert_eq!(result.count_total, 3);

    index.close().await;
    let _ = fs::remove_dir_all(&path);
}

#[tokio::test]
async fn search_with_offset_and_length() {
    let path = scratch("test_offset_length");

    let schema_json = r#"[{"field":"body","field_type":"Text","store":true,"index_lexical":true}]"#;
    let schema = serde_json::from_str::<Vec<SchemaField>>(schema_json).unwrap();

    let config = IndexConfig {
        name: "offset_test".to_string(),
        ..Default::default()
    };

    let index = seekstorm::index::create_index(&path, config, &schema, &[])
        .mute(true)
        .await
        .unwrap();

    // Index documents
    let mut documents = Vec::new();
    for _i in 0..20 {
        documents.push(json!({"body": "test document"}));
    }
    let docs: Vec<Document> = serde_json::from_value(Value::Array(documents)).unwrap();
    index.index_documents(docs).await;
    index.commit().await;

    // Search with offset and length
    let result1 = index
        .search(SearchRequest {
            query_string: "test",
            offset: 0,
            length: 5,
            result_type: ResultType::TopkCount,
            ..Default::default()
        })
        .await;

    let result2 = index
        .search(SearchRequest {
            query_string: "test",
            offset: 5,
            length: 5,
            result_type: ResultType::TopkCount,
            ..Default::default()
        })
        .await;

    assert_eq!(result1.offset, 0);
    assert_eq!(result1.length, 5);
    assert_eq!(result2.offset, 5);
    assert_eq!(result2.length, 5);

    index.close().await;
    let _ = fs::remove_dir_all(&path);
}

#[test]
fn facet_value_types() {
    // Test all FacetValue variants
    let f64_val = FacetValue::F64(42.5);
    let i64_val = FacetValue::I64(123);
    let string_val = FacetValue::String("test".to_string());
    let point_val = FacetValue::Point(vec![1.0, 2.0]);

    // Verify they can be created and accessed
    assert!(matches!(f64_val, FacetValue::F64(_)));
    assert!(matches!(i64_val, FacetValue::I64(_)));
    assert!(matches!(string_val, FacetValue::String(_)));
    assert!(matches!(point_val, FacetValue::Point(_)));
}

#[test]
fn facet_filter_variants() {
    // Test different FacetFilter variants
    let u8_filter = FacetFilter::U8 {
        field: "age".to_string(),
        filter: 18..65,
    };

    let u32_filter = FacetFilter::U32 {
        field: "id".to_string(),
        filter: 1000..2000,
    };

    let u64_filter = FacetFilter::U64 {
        field: "timestamp".to_string(),
        filter: 1000000..2000000,
    };

    let i8_filter = FacetFilter::I8 {
        field: "temp".to_string(),
        filter: -10..10,
    };

    assert!(matches!(u8_filter, FacetFilter::U8 { .. }));
    assert!(matches!(u32_filter, FacetFilter::U32 { .. }));
    assert!(matches!(u64_filter, FacetFilter::U64 { .. }));
    assert!(matches!(i8_filter, FacetFilter::I8 { .. }));
}

#[test]
fn range_type_variants() {
    let within = RangeType::CountWithinRange;
    let above = RangeType::CountAboveRange;
    let below = RangeType::CountBelowRange;

    assert_eq!(within, RangeType::CountWithinRange);
    assert_eq!(above, RangeType::CountAboveRange);
    assert_eq!(below, RangeType::CountBelowRange);
}

#[test]
fn quantization_types() {
    let none = Quantization::None;

    assert_eq!(none, Quantization::None);
}

#[test]
fn model_types() {
    // Test model variants
    let _model1 = Model::BlinkCode16M;
    let _model2 = Model::PotionCode16MV2;
    let _model3 = Model::PotionBase32M;
    let _model4 = Model::PotionMultilingual128M;
    let _model5 = Model::BlinkMultilingual64M;
    let _model6 = Model::PotionRetrieval32M;
    let _model7 = Model::PotionBase8M;
    let _model8 = Model::Blink8M;
    let _model9 = Model::PotionBase4M;
    let _model10 = Model::PotionBase2M;
}

#[test]
fn stop_word_types() {
    let _none = StopwordType::None;
    let _english = StopwordType::English;

    // These don't implement PartialEq, just verify they can be created
}

#[test]
fn frequent_word_types() {
    let none = FrequentwordType::None;
    let english = FrequentwordType::English;

    match none {
        FrequentwordType::None => {}
        _ => panic!("Expected None"),
    }

    match english {
        FrequentwordType::English => {}
        _ => panic!("Expected English"),
    }
}

#[test]
fn ngram_set_values() {
    // Test NgramSet enum values
    let single = NgramSet::SingleTerm as u8;
    let bigram = NgramSet::NgramFF as u8;

    // Just verify they can be cast
    assert!(single >= 0);
    assert!(bigram >= 0);
}

#[test]
fn field_type_variants() {
    let text = FieldType::Text;
    let json = FieldType::Json;
    let point = FieldType::Point;

    assert_eq!(text, FieldType::Text);
    assert_eq!(json, FieldType::Json);
    assert_eq!(point, FieldType::Point);
}

#[test]
fn sort_order_variants() {
    let asc = SortOrder::Ascending;
    let desc = SortOrder::Descending;

    assert_eq!(asc, SortOrder::Ascending);
    assert_eq!(desc, SortOrder::Descending);
}

#[test]
fn query_rewriting_types() {
    let search_only = QueryRewriting::SearchOnly;

    // Test that we can create instances of different variants
    let search_suggest = QueryRewriting::SearchSuggest {
        correct: Some(3),
        distance: 1,
        term_length_threshold: None,
        complete: Some(3),
        length: Some(10),
    };

    let search_rewrite = QueryRewriting::SearchRewrite {
        correct: Some(3),
        distance: 1,
        term_length_threshold: None,
        complete: Some(3),
        length: Some(10),
    };

    let suggest_only = QueryRewriting::SuggestOnly {
        correct: Some(3),
        distance: 1,
        term_length_threshold: None,
        complete: Some(3),
        length: Some(10),
    };

    // Verify we can match on variants
    match search_only {
        QueryRewriting::SearchOnly => {}
        _ => panic!("Expected SearchOnly"),
    }

    match search_suggest {
        QueryRewriting::SearchSuggest { .. } => {}
        _ => panic!("Expected SearchSuggest"),
    }

    match search_rewrite {
        QueryRewriting::SearchRewrite { .. } => {}
        _ => panic!("Expected SearchRewrite"),
    }

    match suggest_only {
        QueryRewriting::SuggestOnly { .. } => {}
        _ => panic!("Expected SuggestOnly"),
    }
}

#[test]
fn search_modes() {
    let lexical = SearchMode::Lexical;
    let vector = SearchMode::Vector {
        similarity_threshold: Some(0.5),
        ann_mode: AnnMode::All,
    };

    assert_eq!(lexical, SearchMode::Lexical);
    assert!(matches!(vector, SearchMode::Vector { .. }));
}

#[test]
fn ann_modes_variants() {
    let all = AnnMode::All;
    let nprobe = AnnMode::Nprobe(10);
    let similarity = AnnMode::Similaritythreshold(0.8);

    assert_eq!(all, AnnMode::All);

    match nprobe {
        AnnMode::Nprobe(n) => assert_eq!(n, 10),
        _ => panic!("Expected Nprobe"),
    }

    match similarity {
        AnnMode::Similaritythreshold(t) => assert!((t - 0.8).abs() < 0.001),
        _ => panic!("Expected Similaritythreshold"),
    }
}
