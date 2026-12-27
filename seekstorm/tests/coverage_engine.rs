//! Public-API coverage for hybrid RRF, phrase/NOT, geo, highlighter, n-grams, and ANN nprobe.
//! Each test owns its index directory and does not use tests/index_test.

use seekstorm::geo_search::{
    decode_morton_2_d, encode_morton_2_d, euclidian_distance, morton_ranges_contain_morton_code,
    point_distance_to_morton_ranges,
};
use seekstorm::index::DistanceField;
use seekstorm::prelude::*;
use std::collections::HashSet;
use std::fs;
use std::path::{Path, PathBuf};

fn scratch(name: &str) -> PathBuf {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests")
        .join(name);
    let _ = fs::remove_dir_all(&path);
    path
}

fn lexical_config(name: &str, ngram: u8, frequent: FrequentwordType) -> IndexConfig {
    IndexConfig {
        id: 0,
        name: name.into(),
        lexical_similarity: LexicalSimilarity::Bm25f,
        tokenizer: TokenizerType::UnicodeAlphanumeric,
        stemmer: StemmerType::None,
        stop_words: StopwordType::None,
        frequent_words: frequent,
        ngram_indexing: ngram,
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

async fn open_index_at(
    path: &Path,
    config: IndexConfig,
    schema_json: &str,
    shards: usize,
) -> IndexArc {
    let schema = serde_json::from_str::<Vec<SchemaField>>(schema_json).unwrap();
    create_index(path, config, &schema, &[])
        .mute(true)
        .force_shard_number(shards)
        .await
        .unwrap()
}

async fn index_and_commit(index: &IndexArc, documents_json: &str) {
    let documents = serde_json::from_str::<Vec<Document>>(documents_json).unwrap();
    index.index_documents(documents).await;
    index.commit().await;
}

async fn finish(index: IndexArc, path: &Path) {
    index.close().await;
    let _ = fs::remove_dir_all(path);
}

fn sorted_ids(result: &SearchResult) -> Vec<usize> {
    let mut ids: Vec<usize> = result.results.iter().map(|hit| hit.doc_id).collect();
    ids.sort_unstable();
    ids
}

fn external_inference(dimensions: usize, similarity: VectorSimilarity) -> Inference {
    Inference::External {
        dimensions,
        precision: Precision::F32,
        quantization: Quantization::None,
        similarity,
    }
}

const TEXT_SCHEMA: &str =
    r#"[{"field":"body","field_type":"Text","store":true,"index_lexical":true,"longest":true}]"#;

/// A document strong on both lexical and vector ranks outranks either side alone.
/// RRF uses k = 0.6 and 0-based ranks (see SearchMode::Hybrid in search.rs).
#[tokio::test]
async fn hybrid_rrf_both_sides_outrank_single_side() {
    let path = scratch("index_engine_hybrid");
    let mut config = lexical_config("hybrid", NgramSet::SingleTerm as u8, FrequentwordType::None);
    config.inference = external_inference(8, VectorSimilarity::Dot);
    let schema = r#"
    [{"field":"body","field_type":"Text","store":true,"index_lexical":true,"longest":true},
     {"field":"vector","field_type":"Json","store":false,"index_lexical":false,"index_vector":true}]"#;
    let index = open_index_at(&path, config, schema, 1).await;

    let quantum = "quantum ".repeat(15);
    let documents = format!(
        r#"[
        {{"body":"{quantum}","vector":[1.0,0.0,0.0,0.0,0.0,0.0,0.0,0.0]}},
        {{"body":"quantum","vector":[0.0,1.0,0.0,0.0,0.0,0.0,0.0,0.0]}},
        {{"body":"marigold","vector":[0.5,0.0,0.0,0.0,0.0,0.0,0.0,0.0]}}
        ]"#
    );
    index_and_commit(&index, &documents).await;

    let result = index
        .search(SearchRequest {
            query_string: "quantum",
            query_vector: Some(QueryVector::VecF32(vec![
                1.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0,
            ])),
            length: 10,
            result_type: ResultType::TopkCount,
            search_mode: SearchMode::Hybrid {
                similarity_threshold: None,
                ann_mode: AnnMode::All,
            },
            return_documents: None,
            ..Default::default()
        })
        .await;

    let ids: Vec<usize> = result.results.iter().map(|hit| hit.doc_id).collect();
    let scores: Vec<f32> = result.results.iter().map(|hit| hit.score).collect();
    assert_eq!(
        ids,
        vec![0, 1, 2],
        "fused order, scores={scores:?} observed_vectors={}",
        result.observed_vector_count
    );

    let k = 0.6f32;
    let both = 1.0 / k + 1.0 / k;
    let lexical_only = 1.0 / (k + 1.0) + 1.0 / (k + 2.0);
    let vector_only = 1.0 / (k + 1.0);
    let expect = [both, lexical_only, vector_only];
    for (score, expected) in scores.iter().zip(expect) {
        assert!(
            (score - expected).abs() < 1e-4,
            "score {score} expected {expected}"
        );
    }
    assert!(scores[0] > scores[1] && scores[1] > scores[2]);
    assert!(result.results.iter().all(|hit| hit.score.is_finite()));

    finish(index, &path).await;
}

/// Phrase matches adjacent ordered terms. NOT drops documents that contain the negated term.
#[tokio::test]
async fn phrase_and_not_match_doc_ids() {
    let path = scratch("index_engine_phrase");
    let index = open_index_at(
        &path,
        lexical_config("phrase", NgramSet::SingleTerm as u8, FrequentwordType::None),
        TEXT_SCHEMA,
        1,
    )
    .await;
    index_and_commit(
        &index,
        r#"[
        {"body":"alpha beta gamma"},
        {"body":"alpha gamma extra"},
        {"body":"beta gamma extra"}
        ]"#,
    )
    .await;

    async fn search(index: &IndexArc, query: &str, query_type: QueryType) -> SearchResult {
        index
            .search(SearchRequest {
                query_string: query,
                query_type_default: query_type,
                length: 10,
                result_type: ResultType::TopkCount,
                return_documents: None,
                ..Default::default()
            })
            .await
    }

    assert_eq!(
        sorted_ids(&search(&index, "alpha beta", QueryType::Phrase).await),
        vec![0]
    );
    assert_eq!(
        sorted_ids(&search(&index, "alpha gamma", QueryType::Phrase).await),
        vec![1]
    );
    assert!(
        search(&index, "gamma alpha", QueryType::Phrase)
            .await
            .results
            .is_empty()
    );
    assert_eq!(
        sorted_ids(&search(&index, "alpha", QueryType::Union).await),
        vec![0, 1]
    );

    // A bare term under QueryType::Not is itself negated, so the kept term is marked '+'.
    let not_hits = search(&index, "+alpha -beta", QueryType::Not).await;
    assert_eq!(sorted_ids(&not_hits), vec![1]);
    assert!(!not_hits.results.iter().any(|hit| hit.doc_id == 0));
    assert!(!not_hits.results.iter().any(|hit| hit.doc_id == 2));

    finish(index, &path).await;
}

fn approx(left: f64, right: f64) -> bool {
    (left - right).abs() < 1e-6
}

/// Morton encode/decode roundtrips and equirectangular distance orders known cities.
#[test]
fn geo_morton_roundtrip_and_distance() {
    let samples = [
        vec![0.0, 0.0],
        vec![38.8951, -77.0364],
        vec![48.8566, 2.3522],
        vec![-33.8688, 151.2093],
        vec![90.0, 180.0],
        vec![-90.0, -180.0],
    ];
    for point in samples {
        let decoded = decode_morton_2_d(encode_morton_2_d(&point));
        assert!(
            approx(decoded[0], point[0]) && approx(decoded[1], point[1]),
            "point {point:?} decoded {decoded:?}"
        );
    }

    let dc = vec![38.8951, -77.0364];
    let nyc = vec![40.7128, -74.0060];
    let la = vec![34.0522, -118.2437];
    let same = euclidian_distance(&dc, &dc, &DistanceUnit::Kilometers);
    let nyc_km = euclidian_distance(&dc, &nyc, &DistanceUnit::Kilometers);
    let la_km = euclidian_distance(&dc, &la, &DistanceUnit::Kilometers);
    let nyc_mi = euclidian_distance(&dc, &nyc, &DistanceUnit::Miles);
    assert!(same.abs() < 1e-9);
    assert!(nyc_km > 200.0 && nyc_km < 500.0);
    assert!(la_km > nyc_km);
    assert!(nyc_mi < nyc_km);

    let ranges = point_distance_to_morton_ranges(&dc, 50.0, &DistanceUnit::Kilometers);
    assert!(
        morton_ranges_contain_morton_code(&ranges, encode_morton_2_d(&dc)),
        "base morton should fall inside its own radius range {ranges:?}"
    );
}

/// Radius filter and distance sort use the public facet API on FieldType::Point.
#[tokio::test]
async fn geo_radius_filter_and_distance_sort() {
    let path = scratch("index_engine_geo");
    let index = open_index_at(
        &path,
        lexical_config("geo", NgramSet::SingleTerm as u8, FrequentwordType::None),
        r#"[{"field":"name","field_type":"Text","store":true,"index_lexical":true},
            {"field":"location","field_type":"Point","store":true,"index_lexical":false,"facet":true}]"#,
        1,
    )
    .await;
    index_and_commit(
        &index,
        r#"[
        {"name":"place near","location":[38.8951,-77.0364]},
        {"name":"place mid","location":[40.7128,-74.0060]},
        {"name":"place far","location":[34.0522,-118.2437]}
        ]"#,
    )
    .await;

    let base = vec![38.8951, -77.0364];
    let sorted = index
        .search(SearchRequest {
            query_string: "place",
            query_type_default: QueryType::Union,
            length: 10,
            result_type: ResultType::TopkCount,
            result_sort: vec![ResultSort {
                field: "location".into(),
                order: SortOrder::Ascending,
                base: FacetValue::Point(base.clone()),
            }],
            return_documents: None,
            ..Default::default()
        })
        .await;

    let ids: Vec<usize> = sorted.results.iter().map(|hit| hit.doc_id).collect();
    assert_eq!(ids, vec![0, 1, 2]);
    // Single-shard lexical search returns ids only. Distance fields come from get_document.
    let distance = [DistanceField {
        field: "location".into(),
        distance: "km".into(),
        base: base.clone(),
        unit: DistanceUnit::Kilometers,
    }];
    let index_ref = index.read().await;
    let mut previous = -1.0;
    for id in &ids {
        let doc = index_ref
            .get_document(*id, false, &None, &HashSet::new(), &distance)
            .await
            .unwrap();
        let km = doc.get("km").unwrap().as_f64().unwrap();
        assert!(km + 1e-6 >= previous, "doc {id} km {km} decreased");
        previous = km;
        let name = doc.get("name").unwrap().as_str().unwrap();
        if *id == 0 {
            assert!(name.contains("near"));
            assert!(km < 1.0);
        }
    }
    drop(index_ref);
    assert!(previous > 2000.0, "farthest reported km was {previous}");

    let filtered = index
        .search(SearchRequest {
            query_string: "place",
            query_type_default: QueryType::Union,
            length: 10,
            result_type: ResultType::TopkCount,
            facet_filter: vec![FacetFilter::Point {
                field: "location".into(),
                filter: (base.clone(), 0.0..1000.0, DistanceUnit::Kilometers),
            }],
            return_documents: None,
            ..Default::default()
        })
        .await;
    assert_eq!(sorted_ids(&filtered), vec![0, 1]);

    let tight = index
        .search(SearchRequest {
            query_string: "place",
            length: 10,
            result_type: ResultType::TopkCount,
            facet_filter: vec![FacetFilter::Point {
                field: "location".into(),
                filter: (base, 0.0..1.0, DistanceUnit::Kilometers),
            }],
            return_documents: None,
            ..Default::default()
        })
        .await;
    assert_eq!(sorted_ids(&tight), vec![0]);

    finish(index, &path).await;
}

/// highlighter() and search highlights wrap the query term in the configured markup.
#[tokio::test]
async fn highlighter_marks_query_term() {
    let path = scratch("index_engine_highlight");
    let index = open_index_at(
        &path,
        lexical_config(
            "highlight",
            NgramSet::SingleTerm as u8,
            FrequentwordType::None,
        ),
        TEXT_SCHEMA,
        2,
    )
    .await;
    index_and_commit(&index, r#"[{"body":"the quick brown fox jumps"}]"#).await;

    // More than one shard takes the path that hydrates highlights inside search.
    let searched = index
        .search(SearchRequest {
            query_string: "brown",
            query_type_default: QueryType::Union,
            length: 10,
            result_type: ResultType::Topk,
            return_documents: Some(DocumentOption {
                highlights: vec![Highlight {
                    field: "body".into(),
                    highlight_markup: true,
                    ..Default::default()
                }],
                ..Default::default()
            }),
            ..Default::default()
        })
        .await;
    assert_eq!(searched.results.len(), 1);
    assert_eq!(searched.results[0].doc_id, 0);
    let snippet = searched.documents[0].get("body").unwrap().as_str().unwrap();
    assert!(snippet.contains("<b>brown</b>"), "search snippet {snippet}");

    let markup = highlighter(
        &index,
        vec![Highlight {
            field: "body".into(),
            highlight_markup: true,
            pre_tags: "<em>".into(),
            post_tags: "</em>".into(),
            ..Default::default()
        }],
        vec!["brown".into()],
    )
    .await;
    let doc = index
        .read()
        .await
        .get_document(0, false, &Some(markup), &HashSet::new(), &[])
        .await
        .unwrap();
    let body = doc.get("body").unwrap().as_str().unwrap();
    assert!(body.contains("<em>brown</em>"), "get_document body {body}");
    assert!(body.contains("fox"));

    finish(index, &path).await;
}

/// A late query match stays inside the fragment window, including complete UTF-8 words.
#[tokio::test]
async fn highlighter_keeps_match_inside_truncated_window() {
    for (name, text, query, size, expected) in [
        (
            "middle",
            "one two three four needle five six seven eight nine",
            "needle",
            15,
            "...three four <b>needle</b>...",
        ),
        (
            "utf8",
            "été été été needle fin fin fin fin fin",
            "needle",
            10,
            "...été <b>needle</b>...",
        ),
        (
            "long_word",
            "prefix needleword tail tail z",
            "needleword",
            4,
            "...<b>needleword</b>...",
        ),
        (
            "first_word",
            "needleword tail tail z",
            "needleword",
            4,
            "<b>needleword</b>...",
        ),
    ] {
        let path = scratch(&format!("index_highlight_window_{name}"));
        let index = open_index_at(
            &path,
            lexical_config(name, NgramSet::SingleTerm as u8, FrequentwordType::None),
            TEXT_SCHEMA,
            2,
        )
        .await;
        index_and_commit(&index, &serde_json::json!([{"body": text}]).to_string()).await;
        let highlight = Highlight {
            field: "body".into(),
            fragment_size: size,
            ..Default::default()
        };
        let result = index
            .search(SearchRequest {
                query_string: query,
                return_documents: Some(DocumentOption {
                    highlights: vec![highlight.clone()],
                    ..Default::default()
                }),
                ..Default::default()
            })
            .await;
        assert_eq!(result.count_total, 1);
        assert_eq!(result.documents[0]["body"], expected);

        let markup = highlighter(&index, vec![highlight], vec![query.into()]).await;
        let doc = index
            .read()
            .await
            .get_document(0, false, &Some(markup), &HashSet::new(), &[])
            .await
            .unwrap();
        assert_eq!(doc["body"], expected);
        finish(index, &path).await;
    }
}

/// NgramFF is queried: the frequent bigram phrase hits only the document where those terms are adjacent.
#[tokio::test]
async fn ngram_ff_phrase_finds_bigram_doc() {
    let path = scratch("index_engine_ngram");
    let index = open_index_at(
        &path,
        lexical_config(
            "ngram",
            NgramSet::NgramFF as u8,
            FrequentwordType::Custom {
                terms: vec!["quick".into(), "brown".into()],
            },
        ),
        TEXT_SCHEMA,
        1,
    )
    .await;
    index_and_commit(
        &index,
        r#"[
        {"body":"quick brown fox"},
        {"body":"brown quick fox"},
        {"body":"quick green brown"}
        ]"#,
    )
    .await;

    let phrase = index
        .search(SearchRequest {
            query_string: "quick brown",
            query_type_default: QueryType::Phrase,
            length: 10,
            result_type: ResultType::TopkCount,
            return_documents: None,
            ..Default::default()
        })
        .await;
    assert_eq!(sorted_ids(&phrase), vec![0]);
    assert_eq!(phrase.count_total, 1);

    let reversed = index
        .search(SearchRequest {
            query_string: "brown quick",
            query_type_default: QueryType::Phrase,
            length: 10,
            result_type: ResultType::TopkCount,
            return_documents: None,
            ..Default::default()
        })
        .await;
    assert_eq!(sorted_ids(&reversed), vec![1]);

    let split = index
        .search(SearchRequest {
            query_string: "quick brown",
            query_type_default: QueryType::Intersection,
            length: 10,
            result_type: ResultType::TopkCount,
            return_documents: None,
            ..Default::default()
        })
        .await;
    assert_eq!(sorted_ids(&split), vec![0, 1, 2]);

    finish(index, &path).await;
}

/// Clustering requires at least 100 vectors (commit_vector_shard). Nprobe then returns the nearest doc.
#[tokio::test]
async fn ann_nprobe_returns_nearest_vector() {
    let path = scratch("index_engine_nprobe");
    let mut config = lexical_config("nprobe", NgramSet::SingleTerm as u8, FrequentwordType::None);
    config.clustering = Clustering::Fixed(2);
    config.inference = external_inference(8, VectorSimilarity::Euclidean);
    let schema = r#"
    [{"field":"vector","field_type":"Json","store":false,"index_lexical":false,"index_vector":true},
     {"field":"label","field_type":"Text","store":true,"index_lexical":false}]"#;
    let index = open_index_at(&path, config, schema, 1).await;

    let mut documents = Vec::new();
    for i in 0..100 {
        let vector = if i == 7 {
            vec![1.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0]
        } else if i < 50 {
            vec![0.0, 1.0, i as f32 * 0.001, 0.0, 0.0, 0.0, 0.0, 0.0]
        } else {
            vec![0.0, 0.0, 1.0, (i - 50) as f32 * 0.001, 0.0, 0.0, 0.0, 0.0]
        };
        documents.push(serde_json::json!({"vector": vector, "label": i.to_string()}));
    }
    let documents =
        serde_json::from_value::<Vec<Document>>(serde_json::Value::Array(documents)).unwrap();
    index.index_documents(documents).await;
    index.commit().await;

    let clusters = index.read().await.indexed_cluster_count().await;
    assert_eq!(
        clusters, 2,
        "Fixed(2) on 100 vectors should build two clusters, got {clusters}"
    );

    let query = vec![1.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0];
    let nearest = index
        .search(SearchRequest {
            query_string: "",
            query_vector: Some(QueryVector::VecF32(query.clone())),
            length: 5,
            result_type: ResultType::Topk,
            search_mode: SearchMode::Vector {
                similarity_threshold: None,
                ann_mode: AnnMode::Nprobe(1),
            },
            return_documents: None,
            ..Default::default()
        })
        .await;
    assert!(
        !nearest.results.is_empty(),
        "nprobe returned no hits, clusters observed {}",
        nearest.observed_cluster_count
    );
    assert_eq!(nearest.results[0].doc_id, 7);
    assert!(nearest.results[0].score.abs() < 1e-4);
    assert!(nearest.observed_cluster_count >= 1);
    if nearest.results.len() > 1 {
        assert!(nearest.results[0].score >= nearest.results[1].score);
    }

    // Euclidean Similaritythreshold is a distance. A large radius keeps every cluster.
    let wide = index
        .search(SearchRequest {
            query_string: "",
            query_vector: Some(QueryVector::VecF32(query)),
            length: 5,
            result_type: ResultType::Topk,
            search_mode: SearchMode::Vector {
                similarity_threshold: None,
                ann_mode: AnnMode::Similaritythreshold(1.0e6),
            },
            return_documents: None,
            ..Default::default()
        })
        .await;
    assert_eq!(wide.results.first().map(|hit| hit.doc_id), Some(7));
    assert!(wide.observed_cluster_count >= 1);

    finish(index, &path).await;
}
