//! intersection.rs coverage via brute-force-verified AND / phrase queries.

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

fn config(name: &str, ngram: u8) -> IndexConfig {
    IndexConfig {
        id: 0,
        name: name.into(),
        lexical_similarity: LexicalSimilarity::Bm25f,
        tokenizer: TokenizerType::UnicodeAlphanumeric,
        stemmer: StemmerType::None,
        stop_words: StopwordType::None,
        frequent_words: FrequentwordType::None,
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

async fn create(path: &Path, cfg: IndexConfig) -> IndexArc {
    let schema_json = r#"[
        {"field":"body","field_type":"Text","store":false,"index_lexical":true}
    ]"#;
    let schema = serde_json::from_str::<Vec<SchemaField>>(schema_json).unwrap();
    create_index(path, cfg, &schema, &[])
        .mute(true)
        .force_shard_number(1)
        .await
        .unwrap()
}

const VOCAB: [&str; 14] = [
    "alpha", "bravo", "charlie", "delta", "echo", "foxtrot", "golf", "hotel", "india", "juliet",
    "kilo", "lima", "mike", "november",
];

/// Deterministic corpus: dense common words plus a few sparse ones.
fn corpus(n: usize) -> Vec<String> {
    let mut state: u64 = 0x2545F4914F6CDD1D;
    let mut next = move || {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        state
    };
    (0..n)
        .map(|i| {
            let len = 6 + (next() % 30) as usize;
            let mut words: Vec<String> = (0..len)
                .map(|_| {
                    let r = next() % 100;
                    // skewed: first words are very frequent
                    let idx = if r < 50 { r % 3 } else { r % 14 };
                    VOCAB[idx as usize].to_string()
                })
                .collect();
            if i % 97 == 0 {
                words.push("rareone".into());
            }
            if i % 389 == 0 {
                words.push("raretwo".into());
            }
            words.join(" ")
        })
        .collect()
}

async fn build(name: &str, ngram: u8, docs: &[String]) -> (IndexArc, PathBuf) {
    let path = scratch(name);
    let index = create(&path, config(name, ngram)).await;
    let documents: Vec<Document> = docs
        .iter()
        .map(|b| {
            let mut d = Document::new();
            d.insert("body".into(), serde_json::Value::String(b.clone()));
            d
        })
        .collect();
    index.index_documents(documents).await;
    index.commit().await;
    (index, path)
}

fn expected_and(docs: &[String], terms: &[&str]) -> usize {
    docs.iter()
        .filter(|d| {
            let w: Vec<&str> = d.split(' ').collect();
            terms.iter().all(|t| w.contains(t))
        })
        .count()
}

fn expected_phrase(docs: &[String], terms: &[&str]) -> usize {
    docs.iter()
        .filter(|d| {
            let w: Vec<&str> = d.split(' ').collect();
            w.windows(terms.len()).any(|win| win == terms)
        })
        .count()
}

async fn count(index: &IndexArc, q: &str, qt: QueryType, rt: ResultType) -> SearchResult {
    index
        .search(SearchRequest {
            query_string: q.into(),
            query_type_default: qt,
            result_type: rt,
            length: 50,
            ..Default::default()
        })
        .await
}

#[tokio::test]
async fn intersection_matches_bruteforce_counts() {
    let docs = corpus(3000);
    let (index, path) = build("p3_and_counts", NgramSet::SingleTerm as u8, &docs).await;

    let queries: Vec<Vec<&str>> = vec![
        vec!["alpha", "bravo"],
        vec!["alpha", "bravo", "charlie"],
        vec!["alpha", "delta"],
        vec!["alpha", "bravo", "charlie", "delta"],
        vec!["alpha", "bravo", "charlie", "delta", "echo"],
        vec!["rareone", "alpha"],
        vec!["raretwo", "alpha", "bravo"],
        vec!["rareone", "raretwo"],
        vec!["november", "mike", "lima"],
        vec!["zzzzmissing", "alpha"],
    ];
    for terms in &queries {
        let q = terms.join(" ");
        let want = expected_and(&docs, terms);
        for (i, rt) in [ResultType::TopkCount, ResultType::Count]
            .into_iter()
            .enumerate()
        {
            let r = count(&index, &q, QueryType::Intersection, rt).await;
            assert_eq!(r.count_total, want, "AND '{q}' variant {i}");
        }
        let r = count(&index, &q, QueryType::Intersection, ResultType::Topk).await;
        assert_eq!(r.results.len(), want.min(50), "AND topk '{q}'");
    }
    index.close().await;
    let _ = fs::remove_dir_all(&path);
}

#[tokio::test]
async fn phrase_matches_bruteforce_counts() {
    let docs = corpus(3000);
    let (index, path) = build("p3_phrase_counts", NgramSet::SingleTerm as u8, &docs).await;

    let queries: Vec<Vec<&str>> = vec![
        vec!["alpha", "bravo"],
        vec!["bravo", "alpha"],
        vec!["alpha", "bravo", "charlie"],
        vec!["charlie", "delta", "echo", "foxtrot"],
        vec!["rareone", "alpha"],
        vec!["delta", "rareone"],
    ];
    for terms in &queries {
        let q = format!("\"{}\"", terms.join(" "));
        let want = expected_phrase(&docs, terms);
        let r = count(&index, &q, QueryType::Intersection, ResultType::TopkCount).await;
        assert_eq!(r.count_total, want, "phrase {q}");
        let r = count(&index, &q, QueryType::Intersection, ResultType::Count).await;
        assert_eq!(r.count_total, want, "phrase count {q}");
    }
    index.close().await;
    let _ = fs::remove_dir_all(&path);
}

#[tokio::test]
async fn phrase_query_type_default_matches_bruteforce() {
    let docs = corpus(1500);
    let (index, path) = build("p3_phrase_default", NgramSet::SingleTerm as u8, &docs).await;
    for terms in [vec!["alpha", "bravo"], vec!["bravo", "charlie", "alpha"]] {
        let want = expected_phrase(&docs, &terms);
        let r = count(
            &index,
            &terms.join(" "),
            QueryType::Phrase,
            ResultType::TopkCount,
        )
        .await;
        assert_eq!(r.count_total, want);
    }
    index.close().await;
    let _ = fs::remove_dir_all(&path);
}

#[tokio::test]
async fn intersection_with_ngram_indexing() {
    let docs = corpus(2000);
    let ngram = NgramSet::SingleTerm as u8
        | NgramSet::NgramFF as u8
        | NgramSet::NgramFR as u8
        | NgramSet::NgramRF as u8;
    let (index, path) = build("p3_ngram", ngram, &docs).await;
    for terms in [
        vec!["alpha", "bravo"],
        vec!["alpha", "bravo", "charlie"],
        vec!["rareone", "alpha"],
    ] {
        let want_and = expected_and(&docs, &terms);
        let r = count(
            &index,
            &terms.join(" "),
            QueryType::Intersection,
            ResultType::TopkCount,
        )
        .await;
        assert_eq!(r.count_total, want_and, "ngram AND {terms:?}");

        let want_ph = expected_phrase(&docs, &terms);
        let r = count(
            &index,
            &format!("\"{}\"", terms.join(" ")),
            QueryType::Intersection,
            ResultType::TopkCount,
        )
        .await;
        assert_eq!(r.count_total, want_ph, "ngram phrase {terms:?}");
    }
    index.close().await;
    let _ = fs::remove_dir_all(&path);
}

#[tokio::test]
async fn intersection_realtime_uncommitted_and_deleted() {
    let docs = corpus(1200);
    let path = scratch("p3_rt_delete");
    let index = create(&path, config("p3_rt_delete", NgramSet::SingleTerm as u8)).await;
    let documents: Vec<Document> = docs
        .iter()
        .map(|b| {
            let mut d = Document::new();
            d.insert("body".into(), serde_json::Value::String(b.clone()));
            d
        })
        .collect();
    index.index_documents(documents).await;
    index.commit().await;

    // delete a slice of documents, then check AND excludes them
    let to_delete: Vec<u64> = (0..docs.len() as u64).filter(|i| i % 7 == 0).collect();
    index.delete_documents(to_delete.clone()).await;

    let terms = ["alpha", "bravo"];
    let want = docs
        .iter()
        .enumerate()
        .filter(|(i, d)| {
            let w: Vec<&str> = d.split(' ').collect();
            i % 7 != 0 && terms.iter().all(|t| w.contains(t))
        })
        .count();
    let r = count(
        &index,
        "alpha bravo",
        QueryType::Intersection,
        ResultType::TopkCount,
    )
    .await;
    assert_eq!(r.count_total, want);

    let want_ph = docs
        .iter()
        .enumerate()
        .filter(|(i, d)| {
            let w: Vec<&str> = d.split(' ').collect();
            i % 7 != 0 && w.windows(2).any(|x| x == terms)
        })
        .count();
    let r = count(
        &index,
        "\"alpha bravo\"",
        QueryType::Intersection,
        ResultType::TopkCount,
    )
    .await;
    assert_eq!(r.count_total, want_ph);

    index.close().await;
    let _ = fs::remove_dir_all(&path);
}

#[tokio::test]
async fn intersection_across_multiple_blocks() {
    // >65536 docs forces several posting-list blocks
    let n = 70_000;
    let docs: Vec<String> = (0..n)
        .map(|i| match i % 5 {
            0 => "alpha bravo charlie".to_string(),
            1 => "alpha bravo".to_string(),
            2 => "bravo charlie alpha".to_string(),
            3 => "delta alpha".to_string(),
            _ => "echo".to_string(),
        })
        .collect();
    let (index, path) = build("p3_blocks", NgramSet::SingleTerm as u8, &docs).await;

    for (q, terms) in [
        ("alpha bravo", vec!["alpha", "bravo"]),
        ("alpha bravo charlie", vec!["alpha", "bravo", "charlie"]),
        ("alpha delta", vec!["alpha", "delta"]),
    ] {
        let r = count(&index, q, QueryType::Intersection, ResultType::TopkCount).await;
        assert_eq!(r.count_total, expected_and(&docs, &terms), "{q}");
        let r = count(&index, q, QueryType::Intersection, ResultType::Count).await;
        assert_eq!(r.count_total, expected_and(&docs, &terms), "{q} count");
    }
    for terms in [
        vec!["alpha", "bravo"],
        vec!["bravo", "charlie"],
        vec!["alpha", "bravo", "charlie"],
    ] {
        let r = count(
            &index,
            &format!("\"{}\"", terms.join(" ")),
            QueryType::Intersection,
            ResultType::TopkCount,
        )
        .await;
        assert_eq!(
            r.count_total,
            expected_phrase(&docs, &terms),
            "phrase {terms:?}"
        );
    }
    index.close().await;
    let _ = fs::remove_dir_all(&path);
}
