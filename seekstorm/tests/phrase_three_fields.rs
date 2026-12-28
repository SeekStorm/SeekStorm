//! Regression test: phrase search in an index with three indexed fields.
//! The complete phrase must occur within one of the fields.
//!
//! If a term occurs exactly once in each of three fields, then the three positions are embedded in the
//! 3-byte rank position pointer. When checking the third field, the positions of both previous fields must be skipped.

use seekstorm::prelude::*;
use std::fs;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

/// Documents with many positions, that don't contain the phrase.
/// 3-byte pointers are used only after the positions of a term exceed 32 KB per block.
const FILLER_DOCUMENTS: usize = 40;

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
async fn phrase_within_one_of_three_fields() {
    let unique = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let path = std::env::temp_dir().join(format!(
        "seekstorm-phrase-three-fields-{}-{unique}",
        std::process::id()
    ));
    fs::create_dir(&path).unwrap();

    let config = IndexConfig {
        name: "phrase_three_fields".into(),
        lexical_similarity: LexicalSimilarity::Bm25f,
        tokenizer: TokenizerType::UnicodeAlphanumeric,
        frequent_words: FrequentwordType::None,
        ngram_indexing: NgramSet::SingleTerm as u8,
        ..Default::default()
    };
    let schema = serde_json::from_str::<Vec<SchemaField>>(
        r#"[
            {"field":"title","field_type":"Text","store":true,"index_lexical":true},
            {"field":"summary","field_type":"Text","store":true,"index_lexical":true},
            {"field":"body","field_type":"Text","store":true,"index_lexical":true,"longest":true}
        ]"#,
    )
    .unwrap();
    let index = create_index(&path, config, &schema, &[])
        .mute(true)
        .force_shard_number(1)
        .await
        .unwrap();

    let filler = format!(r#"{{"body":"{}"}}"#, "alpha x bravo x ".repeat(1_000));
    let mut documents: Vec<Document> = (0..FILLER_DOCUMENTS)
        .map(|_| serde_json::from_str(&filler).unwrap())
        .collect();
    documents.extend(
        serde_json::from_str::<Vec<Document>>(
            r#"[
                {"title":"alpha x bravo","summary":"x alpha x bravo","body":"x x alpha bravo"},
                {"title":"alpha","summary":"x alpha","body":"x x bravo x x alpha"},
                {"title":"alpha x bravo","summary":"alpha x bravo","body":"alpha x bravo"},
                {"title":"alpha bravo","summary":"alpha x bravo","body":"bravo x alpha"},
                {"title":"alpha x bravo","summary":"x alpha bravo","body":"bravo x alpha"},
                {"title":"alpha","summary":"bravo","body":"x"},
                {"title":"bravo","summary":"x bravo","body":"alpha x x x bravo"}
            ]"#,
        )
        .unwrap(),
    );
    let document_count = documents.len();
    index.index_documents(documents).await;

    // indexing is asynchronous: wait (bounded) until all documents are visible in realtime search
    let mut visible = 0;
    for _ in 0..200 {
        visible = search(&index, "alpha", &[], ResultType::TopkCount).await.1;
        if visible == document_count {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert_eq!(visible, document_count, "documents not visible in time");

    let mut mismatches = Vec::new();
    for phase in ["uncommitted", "committed"] {
        if phase == "committed" {
            index.commit().await;
        }
        for (field_filter, expected_ids) in [
            (&[][..], vec![0, 3, 4]),
            (&["title"][..], vec![3]),
            (&["summary"][..], vec![4]),
            (&["body"][..], vec![0]),
            (&["title", "body"][..], vec![0, 3]),
        ] {
            let expected_ids: Vec<usize> = expected_ids
                .iter()
                .map(|id| id + FILLER_DOCUMENTS)
                .collect();
            for result_type in [ResultType::Topk, ResultType::TopkCount, ResultType::Count] {
                let (ids, count) =
                    search(&index, "\"alpha bravo\"", field_filter, result_type.clone()).await;
                if result_type != ResultType::Count && ids != expected_ids {
                    mismatches.push(format!(
                        "{phase}, {field_filter:?}, {result_type:?}: doc IDs {ids:?}, expected {expected_ids:?}"
                    ));
                }
                if result_type != ResultType::Topk && count != expected_ids.len() {
                    mismatches.push(format!(
                        "{phase}, {field_filter:?}, {result_type:?}: count_total {count}, expected {}",
                        expected_ids.len()
                    ));
                }
            }
        }
    }

    index.close().await;
    fs::remove_dir_all(&path).unwrap();
    assert!(mismatches.is_empty(), "{}", mismatches.join("\n"));
}
