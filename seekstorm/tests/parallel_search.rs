//! `ParallelSearch::Adaptive` (global spin pool + Tokio fallback) must return exactly the same
//! results as `ParallelSearch::Tokio`, on a multi-shard index, sequentially and concurrently,
//! also while documents are being indexed and committed.
//!
//! The spin path needs at least 2 physical cores (the pool has `physical cores - 1` workers);
//! on a single-core machine every query silently takes the Tokio path and the tests still pass.
//!
//! Self-contained (own index directories), no sleeps.

use seekstorm::prelude::*;
use std::{fs, path::Path, sync::Arc};

const SHARDS: usize = 4;

fn index_config(name: &str, parallel_search: ParallelSearch) -> IndexConfig {
    IndexConfig::new(name)
        .lexical_similarity(LexicalSimilarity::Bm25f)
        .tokenizer(TokenizerType::UnicodeAlphanumeric)
        .parallel_search(parallel_search)
}

fn schema() -> Vec<SchemaField> {
    serde_json::from_str(
        r#"[{"field":"title","field_type":"Text","store":true,"index_lexical":true}]"#,
    )
    .unwrap()
}

fn doc(i: usize) -> Document {
    let title = format!(
        "common alpha{} beta{} gamma{} item{}",
        i % 7,
        i % 13,
        i % 3,
        i
    );
    serde_json::from_str(&format!(r#"{{"title":"{title}"}}"#)).unwrap()
}

async fn fresh(dir: &str, parallel_search: ParallelSearch) -> IndexArc {
    let path = Path::new(dir);
    let _ = fs::remove_dir_all(path);
    create_index(path, index_config(dir, parallel_search), &schema(), &[])
        .mute(true)
        .force_shard_number(SHARDS)
        .await
        .unwrap()
}

async fn fill(index: &IndexArc, n: usize) {
    index.index_documents((0..n).map(doc).collect()).await;
    index.commit().await;
}

async fn search(
    index: &IndexArc,
    query: &str,
    result_type: ResultType,
    include_uncommitted: bool,
) -> SearchResult {
    index
        .search(SearchRequest {
            query_string: query.into(),
            length: 20,
            result_type,
            include_uncommitted,
            ..Default::default()
        })
        .await
}

/// (count_total, [(doc_id, score bits)]) for exact comparison.
fn key(r: &SearchResult) -> (usize, Vec<(usize, u32)>) {
    (
        r.count_total,
        r.results
            .iter()
            .map(|x| (x.doc_id, x.score.to_bits()))
            .collect(),
    )
}

const QUERIES: [&str; 6] = [
    "common",
    "alpha3",
    "alpha3 beta5",
    "+alpha1 +gamma2",
    "alpha2 | beta11",
    "item77",
];

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn adaptive_equals_tokio_sequential() {
    let tokio_idx = fresh("tests/index_ps_seq_tokio/", ParallelSearch::Tokio).await;
    let adaptive_idx = fresh("tests/index_ps_seq_adaptive/", ParallelSearch::Adaptive).await;
    fill(&tokio_idx, 2000).await;
    fill(&adaptive_idx, 2000).await;

    for rt in [ResultType::Topk, ResultType::TopkCount, ResultType::Count] {
        for q in QUERIES {
            for _ in 0..20 {
                let a = search(&tokio_idx, q, rt.clone(), false).await;
                let b = search(&adaptive_idx, q, rt.clone(), false).await;
                assert_eq!(key(&a), key(&b), "query {q:?} result_type {rt:?}");
            }
        }
    }
    tokio_idx.close().await;
    adaptive_idx.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn adaptive_equals_tokio_concurrent() {
    let tokio_idx = fresh("tests/index_ps_conc_tokio/", ParallelSearch::Tokio).await;
    let adaptive_idx =
        Arc::new(fresh("tests/index_ps_conc_adaptive/", ParallelSearch::Adaptive).await);
    fill(&tokio_idx, 2000).await;
    fill(&adaptive_idx, 2000).await;

    let mut expected = Vec::new();
    for q in QUERIES {
        expected.push(key(
            &search(&tokio_idx, q, ResultType::TopkCount, false).await
        ));
    }
    let expected = Arc::new(expected);

    let mut tasks = Vec::new();
    for t in 0..16 {
        let idx = adaptive_idx.clone();
        let expected = expected.clone();
        tasks.push(tokio::spawn(async move {
            for n in 0..60 {
                let qi = (t + n) % QUERIES.len();
                let r = search(&idx, QUERIES[qi], ResultType::TopkCount, false).await;
                assert_eq!(key(&r), expected[qi], "task {t} query {:?}", QUERIES[qi]);
            }
        }));
    }
    for t in tasks {
        t.await.unwrap();
    }
    tokio_idx.close().await;
    adaptive_idx.close().await;
}

/// Writers (indexing + commit) run while adaptive queries are in flight: no deadlock,
/// no wrong counts. Shards that are write-locked make the query take the Tokio path.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn adaptive_with_concurrent_indexing_and_commit() {
    let index = Arc::new(fresh("tests/index_ps_writer/", ParallelSearch::Adaptive).await);
    fill(&index, 500).await;

    let writer = {
        let index = index.clone();
        tokio::spawn(async move {
            for batch in 0..10 {
                let docs = (500 + batch * 100..500 + (batch + 1) * 100)
                    .map(doc)
                    .collect();
                index.index_documents(docs).await;
                index.commit().await;
            }
        })
    };
    let mut readers = Vec::new();
    for _ in 0..4 {
        let index = index.clone();
        readers.push(tokio::spawn(async move {
            let mut last = 0usize;
            for _ in 0..200 {
                let r = search(&index, "common", ResultType::Count, false).await;
                // committed documents only ever grow
                assert!(r.count_total >= last, "{} < {last}", r.count_total);
                assert!(r.count_total >= 500 && r.count_total <= 1500);
                last = r.count_total;
                let u = search(&index, "common", ResultType::TopkCount, true).await;
                assert!(u.count_total >= r.count_total.min(500));
            }
        }));
    }
    writer.await.unwrap();
    for r in readers {
        r.await.unwrap();
    }
    let r = search(&index, "common", ResultType::Count, false).await;
    assert_eq!(r.count_total, 1500);
    index.close().await;
}

/// More shards than the spin pool can run in parallel (`physical cores - 1 + caller`; logical
/// cores + 2 shards always exceed that) must fall back to Tokio and still be correct.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn adaptive_with_more_shards_than_pool_workers() {
    let path = "tests/index_ps_manyshards/";
    let _ = fs::remove_dir_all(Path::new(path));
    let index = create_index(
        Path::new(path),
        index_config(path, ParallelSearch::Adaptive),
        &schema(),
        &[],
    )
    .mute(true)
    .force_shard_number(std::thread::available_parallelism().map_or(2, |n| n.get()) + 2)
    .await
    .unwrap();
    fill(&index, 1000).await;
    let r = search(&index, "common", ResultType::TopkCount, false).await;
    assert_eq!(r.count_total, 1000);
    assert_eq!(r.results.len(), 20);
    index.close().await;
}

// ---------------------------------------------------------------------------
// vector and hybrid search (external embeddings, no model download)
// ---------------------------------------------------------------------------

const DIM: usize = 128;

fn vector_of(i: usize) -> Vec<f32> {
    (0..DIM)
        .map(|j| ((i * 31 + j * 17) % 97) as f32 / 97.0)
        .collect()
}

fn vector_schema() -> Vec<SchemaField> {
    serde_json::from_str(
        r#"[{"field":"title","field_type":"Text","store":true,"index_lexical":true,"index_vector":false},
            {"field":"vector","field_type":"Json","store":false,"index_lexical":false,"index_vector":true}]"#,
    )
    .unwrap()
}

fn vector_doc(i: usize) -> Document {
    let title = format!("common alpha{} beta{} item{}", i % 7, i % 13, i);
    serde_json::from_str(&format!(
        r#"{{"title":"{title}","vector":{}}}"#,
        serde_json::to_string(&vector_of(i)).unwrap()
    ))
    .unwrap()
}

async fn fresh_vector(dir: &str, parallel_search: ParallelSearch) -> IndexArc {
    let path = Path::new(dir);
    let _ = fs::remove_dir_all(path);
    let config = IndexConfig {
        name: dir.into(),
        clustering: Clustering::None,
        inference: Inference::External {
            dimensions: DIM,
            precision: Precision::F32,
            quantization: Quantization::None,
            similarity: VectorSimilarity::Euclidean,
        },
        parallel_search,
        ..Default::default()
    };
    create_index(path, config, &vector_schema(), &[])
        .mute(true)
        .force_shard_number(SHARDS)
        .await
        .unwrap()
}

async fn fill_vector(index: &IndexArc, from: usize, to: usize, commit: bool) {
    index
        .index_documents((from..to).map(vector_doc).collect())
        .await;
    if commit {
        index.commit().await;
    }
}

/// Like `key`, but documents with equal scores may come in any order, and which of several
/// documents with the score of the last place is returned is not compared. The hybrid fusion
/// orders ties differently from run to run, even on the Tokio path alone.
fn tie_tolerant_key(r: &SearchResult) -> (usize, Vec<u32>, Vec<usize>) {
    let scores: Vec<u32> = r.results.iter().map(|x| x.score.to_bits()).collect();
    let min = r
        .results
        .iter()
        .map(|x| x.score)
        .fold(f32::INFINITY, f32::min);
    let mut ids: Vec<usize> = r
        .results
        .iter()
        .filter(|x| x.score > min)
        .map(|x| x.doc_id)
        .collect();
    ids.sort_unstable();
    (r.count_total, scores, ids)
}

/// Exact for lexical and vector search, tie-tolerant for hybrid.
fn mode_key(mode: &SearchMode, r: &SearchResult) -> (usize, Vec<u32>, Vec<usize>) {
    if matches!(mode, SearchMode::Hybrid { .. }) {
        tie_tolerant_key(r)
    } else {
        let (c, v) = key(r);
        (
            c,
            v.iter().map(|x| x.1).collect(),
            v.iter().map(|x| x.0).collect(),
        )
    }
}

fn modes() -> Vec<SearchMode> {
    vec![
        SearchMode::Lexical,
        SearchMode::Vector {
            similarity_threshold: None,
            ann_mode: AnnMode::All,
        },
        SearchMode::Hybrid {
            similarity_threshold: None,
            ann_mode: AnnMode::All,
        },
    ]
}

async fn vsearch(
    index: &IndexArc,
    query: &str,
    seed: usize,
    mode: SearchMode,
    include_uncommitted: bool,
) -> SearchResult {
    let mut qv = vector_of(seed);
    qv[0] += 0.01;
    index
        .search(SearchRequest {
            query_string: query,
            query_vector: Some(QueryVector::VecF32(qv)),
            length: 10,
            result_type: ResultType::TopkCount,
            search_mode: mode,
            include_uncommitted,
            ..Default::default()
        })
        .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn adaptive_equals_tokio_vector_and_hybrid() {
    let tokio_idx = fresh_vector("tests/index_ps_vec_tokio/", ParallelSearch::Tokio).await;
    let adaptive_idx = fresh_vector("tests/index_ps_vec_adaptive/", ParallelSearch::Adaptive).await;
    fill_vector(&tokio_idx, 0, 600, true).await;
    fill_vector(&adaptive_idx, 0, 600, true).await;

    for mode in modes() {
        for (q, seed) in [("alpha3", 11), ("alpha1 beta5", 222), ("item77", 77)] {
            for _ in 0..10 {
                let a = vsearch(&tokio_idx, q, seed, mode.clone(), false).await;
                let b = vsearch(&adaptive_idx, q, seed, mode.clone(), false).await;
                assert!(!a.results.is_empty(), "{q:?} {mode:?}");
                assert_eq!(
                    mode_key(&mode, &a),
                    mode_key(&mode, &b),
                    "query {q:?} mode {mode:?}"
                );
            }
        }
    }
    tokio_idx.close().await;
    adaptive_idx.close().await;
}

/// Uncommitted documents (vector buffer, `include_uncommitted`) searched on the pool workers.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn adaptive_equals_tokio_vector_uncommitted() {
    let tokio_idx = fresh_vector("tests/index_ps_vunc_tokio/", ParallelSearch::Tokio).await;
    let adaptive_idx =
        fresh_vector("tests/index_ps_vunc_adaptive/", ParallelSearch::Adaptive).await;
    for idx in [&tokio_idx, &adaptive_idx] {
        fill_vector(idx, 0, 400, true).await;
        fill_vector(idx, 400, 500, false).await; // stays uncommitted
    }
    for mode in modes() {
        for seed in [450usize, 3, 480] {
            let a = vsearch(&tokio_idx, "alpha3", seed, mode.clone(), true).await;
            let b = vsearch(&adaptive_idx, "alpha3", seed, mode.clone(), true).await;
            assert_eq!(
                mode_key(&mode, &a),
                mode_key(&mode, &b),
                "seed {seed} mode {mode:?}"
            );
        }
    }
    tokio_idx.close().await;
    adaptive_idx.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn adaptive_concurrent_mixed_modes() {
    let tokio_idx = fresh_vector("tests/index_ps_vmix_tokio/", ParallelSearch::Tokio).await;
    let adaptive_idx =
        Arc::new(fresh_vector("tests/index_ps_vmix_adaptive/", ParallelSearch::Adaptive).await);
    fill_vector(&tokio_idx, 0, 600, true).await;
    fill_vector(&adaptive_idx, 0, 600, true).await;

    let mut expected = Vec::new();
    for mode in modes() {
        expected.push(mode_key(
            &mode,
            &vsearch(&tokio_idx, "alpha2", 9, mode.clone(), false).await,
        ));
    }
    let expected = Arc::new(expected);

    let mut tasks = Vec::new();
    for t in 0..12 {
        let idx = adaptive_idx.clone();
        let expected = expected.clone();
        tasks.push(tokio::spawn(async move {
            for n in 0..30 {
                let m = (t + n) % 3;
                let r = vsearch(&idx, "alpha2", 9, modes()[m].clone(), false).await;
                assert_eq!(mode_key(&modes()[m], &r), expected[m], "task {t} mode {m}");
            }
        }));
    }
    for t in tasks {
        t.await.unwrap();
    }
    tokio_idx.close().await;
    adaptive_idx.close().await;
}
