//! Regression test for phrase queries containing repeated terms.

use seekstorm::prelude::*;
use std::fs;
use std::time::{SystemTime, UNIX_EPOCH};

const RESULT_TYPES: [ResultType; 3] = [ResultType::Topk, ResultType::TopkCount, ResultType::Count];

/// Compares a search result with the expected doc IDs, returns a description of every mismatch.
/// - Topk: only the returned doc IDs are checked, as `count_total` is not accurate for this result type
/// - TopkCount: both the returned doc IDs and `count_total` are checked
/// - Count: `count_total` is checked, and that no results are returned
fn check_result(
    name: &str,
    result_type: &ResultType,
    result: &SearchResult,
    expected_ids: &[usize],
) -> Vec<String> {
    let mut mismatches = Vec::new();

    let mut ids: Vec<usize> = result.results.iter().map(|hit| hit.doc_id).collect();
    ids.sort_unstable();
    let expected_result_ids = if result_type == &ResultType::Count {
        &[]
    } else {
        expected_ids
    };
    if ids != expected_result_ids {
        mismatches.push(format!(
            "{result_type:?}, {name}: doc IDs {ids:?}, expected {expected_result_ids:?}"
        ));
    }

    if result_type != &ResultType::Topk && result.count_total != expected_ids.len() {
        mismatches.push(format!(
            "{result_type:?}, {name}: count_total {}, expected {}",
            result.count_total,
            expected_ids.len()
        ));
    }

    mismatches
}

#[tokio::test]
async fn repeated_term_phrase_requires_adjacent_occurrences() {
    let unique = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let path = std::env::temp_dir().join(format!(
        "seekstorm-repeated-phrase-{}-{unique}",
        std::process::id()
    ));
    fs::create_dir(&path).unwrap();

    let config = IndexConfig {
        id: 0,
        name: "repeated_phrase".into(),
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
    };
    let schema = serde_json::from_str::<Vec<SchemaField>>(
        r#"[{"field":"body","field_type":"Text","store":true,"index_lexical":true,"longest":true}]"#,
    )
    .unwrap();
    let index = create_index(&path, config, &schema, &[])
        .mute(true)
        .force_shard_number(1)
        .await
        .unwrap();

    let documents = serde_json::from_str::<Vec<Document>>(
        r#"[
            {"body":"alpha alpha"},
            {"body":"alpha"},
            {"body":"alpha bravo alpha"},
            {"body":"bravo alpha alpha bravo"},
            {"body":"bravo"}
        ]"#,
    )
    .unwrap();
    index.index_documents(documents).await;
    index.commit().await;

    let mut mismatches = Vec::new();
    for result_type in RESULT_TYPES {
        let result = index
            .search(SearchRequest {
                query_string: "\"alpha alpha\"",
                //query_string:"\"bravo alpha alpha\"",
                query_type_default: QueryType::Intersection,
                length: 10,
                result_type: result_type.clone(),
                ..Default::default()
            })
            .await;
        mismatches.extend(check_result("single field", &result_type, &result, &[0, 3]));
    }

    index.close().await;
    fs::remove_dir_all(&path).unwrap();

    assert!(
        mismatches.is_empty(),
        "only adjacent repeated terms should match:\n{}",
        mismatches.join("\n")
    );
}

#[tokio::test]
async fn repeated_term_phrase_requires_adjacent_occurrences_multi_field() {
    let unique = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let path = std::env::temp_dir().join(format!(
        "seekstorm-repeated-phrase-multi-field-{}-{unique}",
        std::process::id()
    ));
    fs::create_dir(&path).unwrap();

    let config = IndexConfig {
        id: 0,
        name: "repeated_phrase_multi_field".into(),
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
    };
    let schema = serde_json::from_str::<Vec<SchemaField>>(
        r#"[
            {"field":"title","field_type":"Text","store":true,"index_lexical":true},
            {"field":"body","field_type":"Text","store":true,"index_lexical":true,"longest":true}
        ]"#,
    )
    .unwrap();
    let index = create_index(&path, config, &schema, &[])
        .mute(true)
        .force_shard_number(1)
        .await
        .unwrap();

    let documents = serde_json::from_str::<Vec<Document>>(
        r#"[
            {"title":"alpha alpha","body":"bravo"},
            {"title":"bravo","body":"alpha alpha"},
            {"title":"alpha","body":"alpha"},
            {"title":"alpha bravo alpha","body":"bravo"},
            {"title":"bravo","body":"alpha bravo alpha"},
            {"title":"bravo alpha","body":"alpha bravo"},
            {"title":"alpha alpha","body":"alpha alpha"},
            {"title":"alpha bravo alpha","body":"alpha"},
            {"title":"alpha","body":"alpha bravo alpha"}
        ]"#,
    )
    .unwrap();
    index.index_documents(documents).await;
    index.commit().await;

    let mut mismatches = Vec::new();
    for result_type in RESULT_TYPES {
        for (filter_name, field_filter, expected_ids) in [
            ("all fields", vec![], vec![0, 1, 6]),
            ("title", vec!["title".to_string()], vec![0, 6]),
            ("body", vec!["body".to_string()], vec![1, 6]),
        ] {
            let result = index
                .search(SearchRequest {
                    query_string: "\"alpha alpha\"",
                    query_type_default: QueryType::Intersection,
                    field_filter,
                    length: 10,
                    result_type: result_type.clone(),
                    ..Default::default()
                })
                .await;
            mismatches.extend(check_result(
                filter_name,
                &result_type,
                &result,
                &expected_ids,
            ));
        }
    }

    index.close().await;
    fs::remove_dir_all(&path).unwrap();

    assert!(
        mismatches.is_empty(),
        "phrase must match within an indexed field:\n{}",
        mismatches.join("\n")
    );
}

/// Multi-term phrase with repeated occurrences in several fields, combined with a field filter.
/// Positions of fields excluded by the field filter must be skipped exactly once, otherwise
/// the positions of the following fields are read from the wrong offset.
/// Verified for both uncommitted (realtime search) and committed documents.
#[tokio::test]
async fn multi_term_phrase_field_filter_uncommitted_and_committed() {
    let unique = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let path = std::env::temp_dir().join(format!(
        "seekstorm-phrase-field-filter-{}-{unique}",
        std::process::id()
    ));
    fs::create_dir(&path).unwrap();

    let config = IndexConfig {
        name: "phrase_field_filter".into(),
        lexical_similarity: LexicalSimilarity::Bm25f,
        tokenizer: TokenizerType::UnicodeAlphanumeric,
        frequent_words: FrequentwordType::None,
        ngram_indexing: NgramSet::SingleTerm as u8,
        ..Default::default()
    };
    let schema = serde_json::from_str::<Vec<SchemaField>>(
        r#"[
            {"field":"title","field_type":"Text","store":true,"index_lexical":true},
            {"field":"body","field_type":"Text","store":true,"index_lexical":true,"longest":true}
        ]"#,
    )
    .unwrap();
    let index = create_index(&path, config, &schema, &[])
        .mute(true)
        .force_shard_number(1)
        .await
        .unwrap();

    let documents = serde_json::from_str::<Vec<Document>>(
        r#"[
            {"title":"alpha bravo alpha bravo","body":"alpha bravo alpha bravo"},
            {"title":"alpha bravo alpha bravo","body":"bravo charlie alpha charlie bravo alpha"},
            {"title":"bravo charlie alpha charlie bravo alpha","body":"alpha bravo alpha bravo"},
            {"title":"bravo charlie alpha charlie bravo alpha","body":"bravo charlie alpha charlie bravo alpha"}
        ]"#,
    )
    .unwrap();
    let document_count = documents.len();
    index.index_documents(documents).await;

    let search = |query: &str,
                  field_filter: Vec<String>,
                  include_uncommitted: bool,
                  result_type: ResultType| {
        let query_string = query.to_string();
        let index = &index;
        async move {
            index
                .search(SearchRequest {
                    query_string: &query_string,
                    query_type_default: QueryType::Intersection,
                    field_filter,
                    include_uncommitted,
                    length: 10,
                    result_type,
                    ..Default::default()
                })
                .await
        }
    };

    // indexing is asynchronous: wait (bounded) until all documents are visible in realtime search
    let mut visible = 0;
    for _ in 0..200 {
        visible = search("alpha", vec![], true, ResultType::TopkCount)
            .await
            .count_total;
        if visible == document_count {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(25)).await;
    }
    assert_eq!(visible, document_count, "documents not visible in time");
    assert_eq!(
        search("alpha", vec![], false, ResultType::TopkCount)
            .await
            .count_total,
        0,
        "documents must still be uncommitted"
    );

    let mut mismatches = Vec::new();
    for uncommitted in [true, false] {
        if !uncommitted {
            index.commit().await;
        }
        for result_type in RESULT_TYPES {
            for (field_filter, expected_ids) in [
                (vec![], vec![0, 1, 2]),
                (vec!["title".to_string()], vec![0, 1]),
                (vec!["body".to_string()], vec![0, 2]),
            ] {
                let name = format!("uncommitted {uncommitted}, field_filter {field_filter:?}");
                let result = search(
                    "\"alpha bravo\"",
                    field_filter,
                    uncommitted,
                    result_type.clone(),
                )
                .await;
                mismatches.extend(check_result(&name, &result_type, &result, &expected_ids));
            }
        }
    }

    index.close().await;
    fs::remove_dir_all(&path).unwrap();

    assert!(
        mismatches.is_empty(),
        "phrase must match within the filtered fields:\n{}",
        mismatches.join("\n")
    );
}

/// Creates and commits an index with a single shard, runs all queries for all result types,
/// and returns a description of every mismatch.
async fn run_committed_queries(
    name: &str,
    schema_json: &str,
    documents: Vec<Document>,
    length: usize,
    frequent_words: FrequentwordType,
    ngram_indexing: u8,
    // query, field_filter, expected doc IDs (Topk, TopkCount), expected count_total (TopkCount, Count)
    queries: &[(&str, &[&str], &[usize], usize)],
) -> Vec<String> {
    let unique = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let path =
        std::env::temp_dir().join(format!("seekstorm-{name}-{}-{unique}", std::process::id()));
    fs::create_dir(&path).unwrap();

    let config = IndexConfig {
        name: name.into(),
        lexical_similarity: LexicalSimilarity::Bm25f,
        tokenizer: TokenizerType::UnicodeAlphanumeric,
        frequent_words,
        ngram_indexing,
        ..Default::default()
    };
    let schema = serde_json::from_str::<Vec<SchemaField>>(schema_json).unwrap();
    let index = create_index(&path, config, &schema, &[])
        .mute(true)
        .force_shard_number(1)
        .await
        .unwrap();
    index.index_documents(documents).await;
    index.commit().await;

    let mut mismatches = Vec::new();
    for result_type in RESULT_TYPES {
        for (query, field_filter, expected_ids, expected_count) in queries {
            let result = index
                .search(SearchRequest {
                    query_string: query,
                    query_type_default: QueryType::Intersection,
                    field_filter: field_filter.iter().map(|field| field.to_string()).collect(),
                    length,
                    result_type: result_type.clone(),
                    ..Default::default()
                })
                .await;

            let mut ids: Vec<usize> = result.results.iter().map(|hit| hit.doc_id).collect();
            ids.sort_unstable();
            if result_type != ResultType::Count && ids != *expected_ids {
                mismatches.push(format!(
                    "{result_type:?}, {name}, {query}, {field_filter:?}: doc IDs {ids:?}, expected {expected_ids:?}"
                ));
            }
            if result_type != ResultType::Topk && result.count_total != *expected_count {
                mismatches.push(format!(
                    "{result_type:?}, {name}, {query}, {field_filter:?}: count_total {}, expected {expected_count}",
                    result.count_total
                ));
            }
            if result_type != ResultType::Count && result.results.iter().any(|hit| hit.score <= 0.0)
            {
                mismatches.push(format!(
                    "{result_type:?}, {name}, {query}, {field_filter:?}: results without BM25 score"
                ));
            }
        }
    }

    index.close().await;
    fs::remove_dir_all(&path).unwrap();
    mismatches
}

const SCHEMA_SINGLE_FIELD: &str =
    r#"[{"field":"body","field_type":"Text","store":true,"index_lexical":true,"longest":true}]"#;
const SCHEMA_MULTI_FIELD: &str = r#"[
    {"field":"title","field_type":"Text","store":true,"index_lexical":true},
    {"field":"body","field_type":"Text","store":true,"index_lexical":true,"longest":true}
]"#;

/// Up to 4 positions per posting are embedded in the rank position pointer, more positions are stored separately.
#[tokio::test]
async fn repeated_term_phrase_many_positions_single_field() {
    let documents = serde_json::from_str::<Vec<Document>>(
        r#"[
            {"body":"alpha bravo alpha bravo alpha bravo alpha bravo alpha bravo alpha"},
            {"body":"alpha bravo alpha bravo alpha bravo alpha bravo alpha alpha"},
            {"body":"alpha bravo alpha bravo alpha alpha bravo alpha alpha alpha"},
            {"body":"alpha bravo alpha"}
        ]"#,
    )
    .unwrap();
    let mismatches = run_committed_queries(
        "phrase-many-positions-single-field",
        SCHEMA_SINGLE_FIELD,
        documents,
        10,
        FrequentwordType::None,
        NgramSet::SingleTerm as u8,
        &[
            ("\"alpha alpha\"", &[], &[1, 2], 2),
            ("\"alpha alpha alpha\"", &[], &[2], 1),
        ],
    )
    .await;
    assert!(mismatches.is_empty(), "{}", mismatches.join("\n"));
}

#[tokio::test]
async fn repeated_term_phrase_many_positions_multi_field() {
    let documents = serde_json::from_str::<Vec<Document>>(
        r#"[
            {"title":"alpha bravo alpha bravo alpha bravo alpha bravo alpha","body":"alpha bravo alpha bravo alpha bravo alpha bravo alpha"},
            {"title":"alpha bravo alpha bravo alpha bravo alpha bravo alpha","body":"alpha bravo alpha bravo alpha bravo alpha bravo alpha alpha"},
            {"title":"alpha bravo alpha bravo alpha alpha bravo alpha alpha alpha","body":"alpha bravo alpha bravo alpha bravo alpha bravo alpha"},
            {"title":"alpha","body":"alpha alpha bravo alpha alpha bravo alpha alpha alpha"}
        ]"#,
    )
    .unwrap();
    let mismatches = run_committed_queries(
        "phrase-many-positions-multi-field",
        SCHEMA_MULTI_FIELD,
        documents,
        10,
        FrequentwordType::None,
        NgramSet::SingleTerm as u8,
        &[
            ("\"alpha alpha\"", &[], &[1, 2, 3], 3),
            ("\"alpha alpha\"", &["title"], &[2], 1),
            ("\"alpha alpha\"", &["body"], &[1, 3], 2),
            ("\"alpha alpha alpha\"", &[], &[2, 3], 2),
            ("\"alpha alpha alpha\"", &["title"], &[2], 1),
            ("\"alpha alpha alpha\"", &["body"], &[3], 1),
        ],
    )
    .await;
    assert!(mismatches.is_empty(), "{}", mismatches.join("\n"));
}

/// More than one block (65,536 documents): the first block fills all top-k results, the second block has a lower
/// maximum score. It may be skipped for Topk, but its phrase matches must be counted for TopkCount and Count.
#[tokio::test]
async fn repeated_term_phrase_counts_all_blocks() {
    for (name, schema_json, field) in [
        ("phrase-blocks-single-field", SCHEMA_SINGLE_FIELD, "body"),
        ("phrase-blocks-multi-field", SCHEMA_MULTI_FIELD, "title"),
    ] {
        let document = |text: &str| -> Document {
            serde_json::from_str(&format!(r#"{{"{field}":"{text}"}}"#)).unwrap()
        };
        let mut documents = Vec::new();
        for i in 0..65_536 + 6 {
            documents.push(document(match i {
                0..3 => "alpha alpha alpha alpha",
                3..5 => "alpha bravo alpha",
                65_536..65_540 => "alpha alpha bravo bravo bravo bravo",
                65_540.. => "alpha bravo alpha bravo bravo bravo",
                _ => "bravo",
            }));
        }
        let mismatches = run_committed_queries(
            name,
            schema_json,
            documents,
            3,
            FrequentwordType::None,
            NgramSet::SingleTerm as u8,
            &[("\"alpha alpha\"", &[], &[0, 1, 2], 7)],
        )
        .await;
        assert!(mismatches.is_empty(), "{}", mismatches.join("\n"));
    }
}

/// The top results of frequent words are precalculated. They must be used only for the single term,
/// but not for a phrase that consists of repetitions of that term.
#[tokio::test]
async fn repeated_term_phrase_frequent_word() {
    let mut mismatches = Vec::new();
    for (schema_name, schema_json, field) in [
        ("single-field", SCHEMA_SINGLE_FIELD, "body"),
        ("multi-field", SCHEMA_MULTI_FIELD, "title"),
    ] {
        for (ngram_name, ngram_indexing) in [
            ("single-term", NgramSet::SingleTerm as u8),
            (
                "ngram-ff-fff",
                NgramSet::SingleTerm as u8 | NgramSet::NgramFF as u8 | NgramSet::NgramFFF as u8,
            ),
        ] {
            let documents = [
                "the the",
                "the",
                "the bravo the",
                "bravo the the the bravo",
                "bravo",
                "the bravo the bravo the bravo the bravo the the",
            ]
            .iter()
            .map(|text| serde_json::from_str(&format!(r#"{{"{field}":"{text}"}}"#)).unwrap())
            .collect();
            mismatches.extend(
                run_committed_queries(
                    &format!("phrase-frequent-{schema_name}-{ngram_name}"),
                    schema_json,
                    documents,
                    10,
                    FrequentwordType::English,
                    ngram_indexing,
                    &[
                        ("the", &[], &[0, 1, 2, 3, 5], 5),
                        ("the the", &[], &[0, 1, 2, 3, 5], 5),
                        ("\"the\"", &[], &[0, 1, 2, 3, 5], 5),
                        ("\"the the\"", &[], &[0, 3, 5], 3),
                        ("\"the the\"", &[field], &[0, 3, 5], 3),
                        ("\"the the the\"", &[], &[3], 1),
                    ],
                )
                .await,
            );
        }
    }
    assert!(mismatches.is_empty(), "{}", mismatches.join("\n"));
}

/// Repeated-term phrases in realtime search: documents are searchable before they are committed.
/// Verified for uncommitted documents, for the same documents after commit, and for a mix of both.
#[tokio::test]
async fn repeated_term_phrase_uncommitted() {
    type Query = (&'static str, &'static [&'static str], &'static [usize]);
    // the phrase occurs in documents with embedded positions (up to 4) and with separately stored positions
    let single_field_documents = r#"[
        {"body":"the the"},
        {"body":"the"},
        {"body":"the bravo the"},
        {"body":"bravo the the the bravo"},
        {"body":"the bravo"},
        {"body":"the bravo the bravo the bravo the bravo the the"},
        {"body":"the bravo the bravo the bravo the bravo the bravo the"}
    ]"#;
    let single_field_queries: &[Query] = &[
        ("the", &[], &[0, 1, 2, 3, 4, 5, 6]),
        ("the the", &[], &[0, 1, 2, 3, 4, 5, 6]),
        ("\"the\"", &[], &[0, 1, 2, 3, 4, 5, 6]),
        ("\"the the\"", &[], &[0, 3, 5]),
        ("\"the the the\"", &[], &[3]),
        ("\"the the the the\"", &[], &[]),
        ("\"the the\" -bravo", &[], &[0]),
    ];
    let multi_field_documents = r#"[
        {"title":"the the","body":"bravo"},
        {"title":"the","body":"the"},
        {"title":"bravo the","body":"the bravo"},
        {"title":"the bravo the","body":"the the"},
        {"title":"bravo the the the","body":"the bravo the"},
        {"title":"the bravo the bravo the bravo the bravo the","body":"the bravo the the"},
        {"title":"the bravo the bravo the bravo the bravo the the","body":"the bravo the"}
    ]"#;
    let multi_field_queries: &[Query] = &[
        ("the", &[], &[0, 1, 2, 3, 4, 5, 6]),
        ("the", &["body"], &[1, 2, 3, 4, 5, 6]),
        ("\"the the\"", &[], &[0, 3, 4, 5, 6]),
        ("\"the the\"", &["title"], &[0, 4, 6]),
        ("\"the the\"", &["body"], &[3, 5]),
        ("\"the the the\"", &[], &[4]),
        ("\"the the the\"", &["title"], &[4]),
        ("\"the the the\"", &["body"], &[]),
    ];

    let mut mismatches = Vec::new();
    for (schema_name, schema_json, documents_json, queries) in [
        (
            "single-field",
            SCHEMA_SINGLE_FIELD,
            single_field_documents,
            single_field_queries,
        ),
        (
            "multi-field",
            SCHEMA_MULTI_FIELD,
            multi_field_documents,
            multi_field_queries,
        ),
    ] {
        for (ngram_name, ngram_indexing) in [
            ("single-term", NgramSet::SingleTerm as u8),
            (
                "ngram-ff-fff",
                NgramSet::SingleTerm as u8 | NgramSet::NgramFF as u8 | NgramSet::NgramFFF as u8,
            ),
        ] {
            let name = format!("phrase-uncommitted-{schema_name}-{ngram_name}");
            let unique = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos();
            let path = std::env::temp_dir()
                .join(format!("seekstorm-{name}-{}-{unique}", std::process::id()));
            fs::create_dir(&path).unwrap();

            let config = IndexConfig {
                name: name.clone(),
                lexical_similarity: LexicalSimilarity::Bm25f,
                tokenizer: TokenizerType::UnicodeAlphanumeric,
                frequent_words: FrequentwordType::English,
                ngram_indexing,
                ..Default::default()
            };
            let schema = serde_json::from_str::<Vec<SchemaField>>(schema_json).unwrap();
            let index = create_index(&path, config, &schema, &[])
                .mute(true)
                .force_shard_number(1)
                .await
                .unwrap();
            let documents = || serde_json::from_str::<Vec<Document>>(documents_json).unwrap();
            let document_count = documents().len();

            let search = |query: &'static str,
                          field_filter: &'static [&'static str],
                          include_uncommitted: bool,
                          result_type: ResultType| {
                let index = &index;
                async move {
                    index
                        .search(SearchRequest {
                            query_string: query,
                            query_type_default: QueryType::Intersection,
                            field_filter: field_filter.iter().map(|f| f.to_string()).collect(),
                            include_uncommitted,
                            length: 100,
                            result_type,
                            ..Default::default()
                        })
                        .await
                }
            };

            // number of times the documents have been indexed, number of times they have been committed
            for (phase, indexed, committed) in
                [("uncommitted", 1, 0), ("committed", 1, 1), ("mixed", 2, 1)]
            {
                if phase == "committed" {
                    index.commit().await;
                } else {
                    index.index_documents(documents()).await;
                }

                // indexing is asynchronous: wait (bounded) until all documents are visible in realtime search
                let mut visible = 0;
                for _ in 0..200 {
                    visible = search("the", &[], true, ResultType::TopkCount)
                        .await
                        .count_total;
                    if visible == document_count * indexed {
                        break;
                    }
                    tokio::time::sleep(std::time::Duration::from_millis(25)).await;
                }
                assert_eq!(visible, document_count * indexed, "{name}, {phase}");
                if committed == 0 {
                    assert_eq!(
                        search("the", &[], false, ResultType::TopkCount)
                            .await
                            .count_total,
                        0,
                        "documents must still be uncommitted"
                    );
                }

                for result_type in RESULT_TYPES {
                    for (query, field_filter, expected_ids) in queries {
                        let expected_ids: Vec<usize> = (0..indexed)
                            .flat_map(|i| {
                                expected_ids.iter().map(move |id| id + i * document_count)
                            })
                            .collect();
                        let result = search(query, field_filter, true, result_type.clone()).await;
                        mismatches.extend(check_result(
                            &format!("{name}, {phase}, {query}, {field_filter:?}"),
                            &result_type,
                            &result,
                            &expected_ids,
                        ));
                    }
                }
            }

            index.close().await;
            fs::remove_dir_all(&path).unwrap();
        }
    }
    assert!(mismatches.is_empty(), "{}", mismatches.join("\n"));
}
