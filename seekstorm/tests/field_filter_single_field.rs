//! Regression test: a field filter on an index with only a single indexed field is redundant,
//! the results must be the same as without a field filter.

use seekstorm::prelude::*;
use std::fs;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

async fn search(
    index: &IndexArc,
    query: &str,
    field_filter: &[&str],
    result_type: ResultType,
) -> (Vec<usize>, usize) {
    let result = index
        .search(SearchRequest {
            query_string: query,
            query_type_default: QueryType::Intersection,
            field_filter: field_filter.iter().map(|field| field.to_string()).collect(),
            include_uncommitted: true,
            length: 10,
            result_type,
            ..Default::default()
        })
        .await;
    let mut ids: Vec<usize> = result.results.iter().map(|hit| hit.doc_id).collect();
    ids.sort_unstable();
    (ids, result.count_total)
}

#[tokio::test]
async fn field_filter_single_indexed_field() {
    let unique = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let path = std::env::temp_dir().join(format!(
        "seekstorm-field-filter-single-field-{}-{unique}",
        std::process::id()
    ));
    fs::create_dir(&path).unwrap();

    let config = IndexConfig {
        name: "field_filter_single_field".into(),
        lexical_similarity: LexicalSimilarity::Bm25f,
        tokenizer: TokenizerType::UnicodeAlphanumeric,
        frequent_words: FrequentwordType::None,
        ngram_indexing: NgramSet::SingleTerm as u8,
        ..Default::default()
    };
    // two fields, but only one of them is indexed
    let schema = serde_json::from_str::<Vec<SchemaField>>(
        r#"[
            {"field":"title","field_type":"Text","store":true,"index_lexical":false},
            {"field":"body","field_type":"Text","store":true,"index_lexical":true,"longest":true}
        ]"#,
    )
    .unwrap();
    let mut index = create_index(&path, config, &schema, &[])
        .mute(true)
        .force_shard_number(1)
        .await
        .unwrap();

    let documents = serde_json::from_str::<Vec<Document>>(
        r#"[
            {"title":"charlie","body":"alpha bravo"},
            {"title":"alpha bravo","body":"alpha"},
            {"title":"charlie","body":"bravo charlie alpha"},
            {"title":"charlie","body":"alpha alpha"},
            {"title":"charlie","body":"bravo"}
        ]"#,
    )
    .unwrap();
    let document_count = documents.len();
    index.index_documents(documents).await;

    // indexing is asynchronous: wait (bounded) until all documents are visible in realtime search
    let mut visible = 0;
    for _ in 0..200 {
        visible = search(&index, "alpha | bravo", &[], ResultType::TopkCount)
            .await
            .1;
        if visible == document_count {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert_eq!(visible, document_count, "documents not visible in time");

    let mut mismatches = Vec::new();
    for phase in ["uncommitted", "committed", "reopened"] {
        match phase {
            "committed" => index.commit().await,
            "reopened" => {
                index.close().await;
                index = open_index(&path).await.unwrap();
            }
            _ => {}
        }
        for field_filter in [&[][..], &["body"][..]] {
            for (query, expected_ids) in [
                ("alpha", vec![0, 1, 2, 3]),
                ("alpha bravo", vec![0, 2]),
                ("\"alpha bravo\"", vec![0]),
                ("\"alpha alpha\"", vec![3]),
                ("alpha -bravo", vec![1, 3]),
            ] {
                for result_type in [ResultType::Topk, ResultType::TopkCount, ResultType::Count] {
                    let (ids, count) =
                        search(&index, query, field_filter, result_type.clone()).await;
                    if result_type != ResultType::Count && ids != expected_ids {
                        mismatches.push(format!(
                            "{phase}, {query}, {field_filter:?}, {result_type:?}: doc IDs {ids:?}, expected {expected_ids:?}"
                        ));
                    }
                    if result_type != ResultType::Topk && count != expected_ids.len() {
                        mismatches.push(format!(
                            "{phase}, {query}, {field_filter:?}, {result_type:?}: count_total {count}, expected {}",
                            expected_ids.len()
                        ));
                    }
                }
            }
        }
    }

    index.close().await;
    fs::remove_dir_all(&path).unwrap();
    assert!(mismatches.is_empty(), "{}", mismatches.join("\n"));
}
