//! Coverage of mixed intersections, realtime queries, and numeric Top-K sorting.

use seekstorm::prelude::*;
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

static NEXT_DIRECTORY: AtomicUsize = AtomicUsize::new(0);

fn scratch() -> PathBuf {
    let path = std::env::temp_dir().join(format!(
        "seekstorm-branch-coverage-{}-{}",
        std::process::id(),
        NEXT_DIRECTORY.fetch_add(1, Ordering::Relaxed)
    ));
    std::fs::create_dir(&path).expect("create isolated test directory");
    path
}

async fn create(path: &PathBuf, schema: &str, shards: usize) -> IndexArc {
    let config = IndexConfig {
        name: "coverage_branch_paths".into(),
        lexical_similarity: LexicalSimilarity::Bm25f,
        tokenizer: TokenizerType::UnicodeAlphanumeric,
        frequent_words: FrequentwordType::None,
        ..Default::default()
    };
    let schema = serde_json::from_str::<Vec<SchemaField>>(schema).unwrap();
    create_index(path, config, &schema, &[])
        .mute(true)
        .force_shard_number(shards)
        .await
        .unwrap()
}

fn documents(json: &str) -> Vec<Document> {
    serde_json::from_str(json).unwrap()
}

async fn finish(index: IndexArc, path: PathBuf) {
    index.close().await;
    std::fs::remove_dir_all(path).expect("remove isolated test directory");
}

fn ids(result: &SearchResult) -> Vec<usize> {
    result.results.iter().map(|result| result.doc_id).collect()
}

#[tokio::test]
async fn intersection_mixed_sparse_dense_and_runs() {
    let path = scratch();
    let index = create(
        &path,
        r#"[{"field":"body","field_type":"Text","index_lexical":true}]"#,
        1,
    )
    .await;
    let bodies: Vec<String> = (0..12_000)
        .map(|i| {
            let mut terms = vec!["common"];
            if i % 2 == 0 {
                terms.push("even");
            }
            if i % 3 == 0 {
                terms.push("third");
            }
            if (2000..8000).contains(&i) {
                terms.push("runword");
            }
            if i % 101 == 0 {
                terms.push("sparse");
            }
            terms.join(" ")
        })
        .collect();
    let docs: Vec<Document> = bodies
        .iter()
        .map(|body| {
            let mut doc = Document::new();
            doc.insert("body".into(), body.clone().into());
            doc
        })
        .collect();
    index.index_documents(docs).await;
    index.commit().await;

    for terms in [
        &["common", "even", "third"][..],
        &["even", "runword"][..],
        &["even", "third", "runword"][..],
        &["even", "sparse", "runword"][..],
    ] {
        let expected: Vec<_> = bodies
            .iter()
            .enumerate()
            .filter(|(_, body)| {
                terms
                    .iter()
                    .all(|term| body.split(' ').any(|word| word == *term))
            })
            .map(|(id, _)| id)
            .collect();
        let query = terms.join(" ");
        for result_type in [ResultType::Count, ResultType::TopkCount] {
            let returns_results = matches!(result_type, ResultType::TopkCount);
            let result = index
                .search(SearchRequest {
                    query_string: &query,
                    query_type_default: QueryType::Intersection,
                    result_type,
                    length: 10,
                    ..Default::default()
                })
                .await;
            assert_eq!(result.count_total, expected.len(), "query {query}");
            if returns_results {
                assert_eq!(
                    result.results.len(),
                    expected.len().min(10),
                    "query {query}"
                );
                assert!(
                    ids(&result).iter().all(|id| expected.contains(id)),
                    "query {query}"
                );
            }
        }
    }
    finish(index, path).await;
}

#[tokio::test]
async fn uncommitted_intersection_phrase_and_field_filters() {
    let path = scratch();
    let index = create(
        &path,
        r#"[
            {"field":"title","field_type":"Text","index_lexical":true},
            {"field":"body","field_type":"Text","index_lexical":true}
        ]"#,
        1,
    )
    .await;
    index
        .index_documents(documents(
            r#"[{"title":"alpha bravo","body":"base"},
                {"title":"alpha","body":"bravo"}]"#,
        ))
        .await;
    index.commit().await;
    index
        .index_documents(documents(
            r#"[{"title":"alpha bravo","body":"new"},
                {"title":"bravo alpha","body":"new"},
                {"title":"alpha","body":"bravo"},
                {"title":"charlie","body":"new"}]"#,
        ))
        .await;

    let mut settled = false;
    for _ in 0..200 {
        let result = index
            .search(SearchRequest {
                query_string: "new",
                include_uncommitted: true,
                result_type: ResultType::Count,
                ..Default::default()
            })
            .await;
        if result.count_total == 3 {
            settled = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(settled, "uncommitted documents did not become searchable");

    for (query, expected) in [
        ("alpha bravo", vec![0, 2, 3]),
        ("\"alpha bravo\"", vec![0, 2]),
    ] {
        for include_uncommitted in [false, true] {
            let result = index
                .search(SearchRequest {
                    query_string: query,
                    query_type_default: QueryType::Intersection,
                    include_uncommitted,
                    field_filter: vec!["title".into()],
                    result_type: ResultType::TopkCount,
                    length: 10,
                    ..Default::default()
                })
                .await;
            let mut actual = ids(&result);
            actual.sort_unstable();
            let expected: Vec<_> = expected
                .iter()
                .copied()
                .filter(|id| include_uncommitted || *id < 2)
                .collect();
            assert_eq!(
                actual, expected,
                "query {query}, realtime {include_uncommitted}"
            );
            assert_eq!(result.count_total, expected.len());
        }
    }
    finish(index, path).await;
}

#[tokio::test]
async fn numeric_facet_topk_sort_across_shards() {
    for shards in [1, 2] {
        let path = scratch();
        let index = create(
            &path,
            r#"[
                {"field":"body","field_type":"Text","index_lexical":true},
                {"field":"unsigned","field_type":"U32","facet":true},
                {"field":"signed","field_type":"I64","facet":true},
                {"field":"decimal","field_type":"F64","facet":true}
            ]"#,
            shards,
        )
        .await;
        index
            .index_documents(documents(
                r#"[{"body":"shared","unsigned":30,"signed":-30,"decimal":3.5},
                    {"body":"shared","unsigned":10,"signed":-10,"decimal":1.5},
                    {"body":"shared","unsigned":40,"signed":-40,"decimal":4.5},
                    {"body":"shared","unsigned":20,"signed":-20,"decimal":2.5}]"#,
            ))
            .await;
        index.commit().await;
        for (field, ascending) in [
            ("unsigned", vec![1, 3, 0, 2]),
            ("signed", vec![2, 0, 3, 1]),
            ("decimal", vec![1, 3, 0, 2]),
        ] {
            for (order, expected) in [
                (SortOrder::Ascending, ascending.clone()),
                (
                    SortOrder::Descending,
                    ascending.iter().rev().copied().collect(),
                ),
            ] {
                let result = index
                    .search(SearchRequest {
                        query_string: "shared",
                        length: 3,
                        result_type: ResultType::TopkCount,
                        result_sort: vec![ResultSort {
                            field: field.into(),
                            order,
                            base: FacetValue::None,
                        }],
                        ..Default::default()
                    })
                    .await;
                assert_eq!(result.count_total, 4);
                assert_eq!(ids(&result), expected[..3], "{field}, {shards} shards");
            }
        }
        finish(index, path).await;
    }
}
