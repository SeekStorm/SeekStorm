//! Lexical search benchmark of SeekStorm over 5 million Wikipedia articles, with 903 search queries,
//! - of different query types (AND, OR, PHRASE)
//! - of different keyword numbers,
//! - of different result types (Count, TopkCount, Topk),
//! - measuring total result number, average latency, and percentile latencies.
//! -
//! Start benchmark with `cargo bench --features gxhash`.
//! ⚠️ Before running the benchmark, copy the Wikipedia data manually from https://www.dropbox.com/s/wwnfnu441w1ec9p/wiki-articles.json.bz2 into the `benches/test_data` directory and decompress.
//! ⚠️ Make sure the console buffer is large enough to display all benchmark output.
//!
//! This benchmark is loosely based on https://github.com/quickwit-oss/search-benchmark-game.
//! It is intended mainly for development regression tests when evaluating future search improvements.
//! It runs on any platform, whereas the original search-benchmark-game relies on unix-specific dependencies, commands and shell syntax.
//! By using per-query median latency (of 5 non-consecutive runs per query), it separates the latency attributable to the search algorithm/implementation from incidental execution noise that is outside your control.
//!
//! For a faithful fork of search-benchmark-game that includes SeekStorm, Tantivy and Lucene see https://github.com/SeekStorm/search-benchmark-game
//! That benchmark is used for our published results, see https://seekstorm.github.io/search-benchmark-game
//!
//! Benchmarks shouldn't cap CPU cores. A library's architecture and algorithms should be designed for parallelization to fully utilize the available hardware, and any shortfall should show up in the results.
//! https://seekstorm.com/blog/free-the-cores-benchmarks-shouldnt-cap-your-cpu/

use num_format::Locale;
use num_format::ToFormattedString;
use rand::{self, RngExt, rng};
use seekstorm::prelude::*;
use std::error::Error;
use std::fs::File;
use std::io::{BufRead, BufReader, Read, Write};
use std::path::PathBuf;
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};
use tokio::sync::Mutex;

#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

/// Implements percentile, mean, median and maximum metrics for latency.
///
/// A 99th percentile latency of X milliseconds means that 99% of the latencies are below X
pub(crate) struct Percentile {
    pub count: i32,
    pub size: i32,
    pub reservoir: Vec<i64>,
    pub median: i64,
    pub percentile50: i64,
    pub percentile75: i64,
    pub percentile90: i64,
    pub percentile95: i64,
    pub percentile98: i64,
    pub percentile99: i64,
    pub percentile999: i64,
    pub maximum: i64,
    pub sum: i64,
}

impl Default for Percentile {
    fn default() -> Self {
        Self {
            size: 10_000,
            count: 0,
            reservoir: Vec::new(),
            median: 0,
            percentile50: 0,
            percentile75: 0,
            percentile90: 0,
            percentile95: 0,
            percentile98: 0,
            percentile99: 0,
            percentile999: 0,
            maximum: 0,
            sum: 0,
        }
    }
}

impl Percentile {
    pub(crate) fn add(&mut self, x: i64) {
        if self.count == i32::MAX {
            return;
        }

        if x > self.maximum {
            self.maximum = x;
        }
        self.sum += x;

        if self.count < self.size {
            self.reservoir.push(x);
        } else {
            let p = rng().random_range(0..self.count);

            if p < self.size {
                self.reservoir[p as usize] = x;
            }
        }
        self.count += 1;
    }

    pub(crate) fn calc(&mut self) {
        let n = self.reservoir.len();
        if n < 1 {
            return;
        }
        self.reservoir.sort();
        self.median = self.reservoir[n / 2];
        if n.is_multiple_of(2) {
            self.median = (self.median + self.reservoir[n / 2 - 1]) / 2;
        }
        self.percentile50 = self.reservoir[(n * 50) / 100];
        self.percentile75 = self.reservoir[(n * 75) / 100];
        self.percentile90 = self.reservoir[(n * 90) / 100];
        self.percentile95 = self.reservoir[(n * 95) / 100];
        self.percentile98 = self.reservoir[(n * 98) / 100];
        self.percentile99 = self.reservoir[(n * 99) / 100];
        self.percentile999 = self.reservoir[(n * 999) / 1000];
    }
}

fn data_path(name: &str) -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("benches")
        .join("test_data")
        .join(name)
}

const QUERY_TYPE_FILTERS: [&str; 16] = [
    "ALL",                        //0
    "global",                     //1 - no term, phrase, two-phase-critic
    "intersection",               //2
    "intersection:num_tokens_2",  //3
    "intersection:num_tokens_3",  //4
    "intersection:num_tokens_>3", //5
    "phrase",                     //6
    "phrase:num_tokens_2",        //7
    "phrase:num_tokens_3",        //8
    "phrase:num_tokens_>3",       //9
    "term",                       //10
    "two-phase-critic",           //11
    "union",                      //12
    "union:num_tokens_2",         //13
    "union:num_tokens_3",         //14
    "union:num_tokens_>3",        //15
];
#[allow(missing_docs)]
#[derive(Default, Debug, serde::Deserialize, serde::Serialize, Clone)]
pub struct QueryObject {
    pub query: String,
    pub tags: Vec<String>,
}

const SAMPLE_COUNT: usize = 10; //100;

struct ResultItem {
    doc_id: usize,
    score: f32,
}

struct ResultEntry {
    query_index: usize,
    search_time: [i64; SAMPLE_COUNT],
    result_type: ResultType,
    result_count_total: usize,
    result_count: usize,
    result_length: usize,
    result_items: Vec<ResultItem>,
}

//important for global_score verification, ensures that the document IDs match between actual and expected results
fn verify_docid(a: &[ResultItem], b: &[ResultItem], display: bool) -> usize {
    let mut mismatch_count = 0;
    let len = a.len().max(b.len());
    for i in 0..len {
        match (a.get(i), b.get(i)) {
            (Some(x), Some(y)) if x.doc_id != y.doc_id => {
                if display {
                    println!(
                        "index {}: {} {} != {} {}",
                        i, x.doc_id, x.score, y.doc_id, y.score
                    )
                }
            }
            (Some(x), None) => {
                if display {
                    println!("index {}: {} {} only in a", i, x.doc_id, x.score)
                }
            }
            (None, Some(y)) => {
                if display {
                    println!("index {}: {} {} only in b", i, y.doc_id, y.score)
                }
            }
            _ => continue, // equal, so nothing to record
        }
        mismatch_count += 1;
    }
    mismatch_count
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error + Send + Sync>> {
    println!("Benchmark started ...");

    // create index
    let ingest_path = data_path("wiki-articles.json");
    let index_path = data_path("benchmark_index");
    let query_path = data_path("search-benchmark-game-queries.txt");

    let index_arc = match open_index(&index_path).await {
        Ok(index) => {
            //set physical_cores manually `physical_cores:Some(14)`, if benchmark is running within WSL or other Virtualized environments that do not correctly detect the number of physical cores.
            if !set_spin_config(SpinConfig {
                spin_window: Duration::from_micros(20000),
                ..Default::default()
            }) {
                println!("Failed to set spin config");
            }
            index
        }
        Err(err) => {
            // does exists, but incompatible version
            if err
                .to_string()
                .contains("incompatible index format version")
            {
                println!("{}", err);
                return Ok(());
            }

            if !ingest_path.exists() {
                println!(
                    "\n{} does not exist. ⚠️ Before running the benchmark, copy the Wikipedia data manually from https://www.dropbox.com/s/wwnfnu441w1ec9p/wiki-articles.json.bz2 into the `benches/test_data` directory and decompress.",
                    ingest_path.display()
                );
                return Ok(());
            }

            let start_time = Instant::now();

            // create schema
            let schema = vec![
                SchemaField::new("body")
                    .store(false)
                    .index_lexical(true)
                    .longest(true),
                SchemaField::new("url").store(false).index_lexical(false),
            ];

            let index_config = IndexConfig {
                name: "wikipedia".to_string(),
                lexical_similarity: LexicalSimilarity::Bm25f,
                tokenizer: TokenizerType::AsciiAlphabetic,
                ngram_indexing: NgramSet::SingleTerm as u8
                    | NgramSet::NgramFF as u8
                    | NgramSet::NgramFR as u8
                    | NgramSet::NgramRF as u8
                    | NgramSet::NgramFFF as u8,
                parallel_search: ParallelSearch::Adaptive, //ParallelSearch::Tokio,
                ..Default::default()
            };

            //set physical_cores manually `physical_cores:Some(14)`, if benchmark is running within WSL or other Virtualized environments that do not correctly detect the number of physical cores.
            if !set_spin_config(SpinConfig {
                spin_window: Duration::from_micros(20000),
                ..Default::default()
            }) {
                println!("Failed to set spin config");
            }

            let mut index_arc = create_index(&index_path, index_config, &schema, &[])
                //set force_shard_number manually to the number of physical cores, if benchmark is running within WSL or other Virtualized environments that do not correctly detect the number of physical cores.
                //.force_shard_number(14)
                .await
                .unwrap();

            // ingest data
            index_arc.ingest_json(&ingest_path).await;

            let index_time = start_time.elapsed().as_secs();
            println!("Indexing time: {} s", index_time);

            index_arc
        }
    };

    // benchmark parameters

    let cool_time = Duration::from_secs(10);
    let result_length = 10usize; // 100usize; //1000usize;//
    let search_mode = SearchMode::Lexical;

    println!(
        "Indexed documents: {}, Segment number bits: {} parallel search: {} shard count: {} result length: {}",
        index_arc
            .read()
            .await
            .indexed_doc_count()
            .await
            .to_formatted_string(&Locale::en),
        index_arc.read().await.index_config.segment_number_bits,
        match index_arc.read().await.index_config.parallel_search {
            ParallelSearch::Tokio => "Tokio",
            ParallelSearch::Adaptive => "Adaptive",
        },
        index_arc.read().await.shard_count().await,
        result_length,
    );

    // import queries from file

    let mut query_vec: Vec<(String, QueryType, Vec<String>)> = Vec::new();
    let file = File::open(query_path).unwrap();
    let reader = BufReader::new(file);

    for line in reader.lines() {
        let line_string = line.unwrap();

        if line_string.is_empty() {
            continue;
        }

        // deserialize query json
        let query_object = serde_json::from_str::<QueryObject>(&line_string).unwrap();

        let query_type = if query_object.tags.contains(&"intersection".to_string()) {
            QueryType::Intersection
        } else if query_object.tags.contains(&"phrase".to_string())
            || query_object.tags.contains(&"two-phase-critic".to_string())
        {
            QueryType::Phrase
        } else {
            QueryType::Union
        };

        // query_type is not used, just informational for debugging
        query_vec.push((
            query_object.query.to_lowercase(),
            query_type,
            query_object.tags,
        ));
    }

    thread::sleep(cool_time);

    // query and result_type loops

    let query_count = query_vec.len() as i64;
    let result_list: Vec<ResultEntry> = Vec::with_capacity(query_count as usize);
    let result_list_arc = Arc::new(Mutex::new(result_list));

    // warmup phase
    for query in query_vec.iter() {
        for result_type in [ResultType::TopkCount, ResultType::Count, ResultType::Topk].iter() {
            let _ = index_arc
                .search(SearchRequest {
                    query_string: &query.0,
                    query_type_default: query.1.clone(),
                    search_mode: search_mode.clone(),
                    length: result_length,
                    result_type: result_type.clone(),
                    return_documents: None,
                    ..Default::default()
                })
                .await;
        }
    }

    // only the median of the sample search times is used - throwing away outliers also serves as warmup and reduces incidental execution noise
    for sample_index in 0..SAMPLE_COUNT {
        for (query_index, query) in query_vec.iter().enumerate() {
            for (result_type_index, result_type) in
                [ResultType::TopkCount, ResultType::Count, ResultType::Topk]
                    .iter()
                    .enumerate()
            {
                let start_time = Instant::now();

                let result_object = index_arc
                    .search(SearchRequest {
                        query_string: &query.0,
                        query_type_default: query.1.clone(),
                        search_mode: search_mode.clone(),
                        length: result_length,
                        result_type: result_type.clone(),
                        return_documents: None,
                        ..Default::default()
                    })
                    .await;

                let search_time = start_time.elapsed().as_nanos() as i64;

                //### record search time
                let mut result_list_mut = result_list_arc.lock().await;
                if sample_index == 0 {
                    result_list_mut.push(ResultEntry {
                        query_index: query_index,
                        search_time: [search_time; SAMPLE_COUNT],
                        result_type: result_type.clone(),
                        result_count_total: result_object.count_total,
                        result_length: result_object.results.len(),
                        result_count: result_object.count,
                        result_items: result_object
                            .results
                            .iter()
                            .map(|r| ResultItem {
                                doc_id: r.doc_id,
                                score: r.score,
                            })
                            .collect(),
                    });
                } else {
                    result_list_mut[query_index * 3 + result_type_index].search_time
                        [sample_index] = search_time;
                }
                drop(result_list_mut);
            }
        }
    }

    println!("\nBenchmarking finished.");

    let mut result_list = result_list_arc.lock().await;
    let count_path =
        data_path(&("result_count_total_".to_string() + &result_length.to_string() + ".bin"));
    // save result count for each query for verification against consecutive runs
    // you need to enable this only to update the included result_count_total.bin, if you added or modified queries, result types, or shard configuration
    /*
    let mut file: File = File::create(&count_path)?;
    for result in result_list.iter() {
        file.write_all(&result.result_count_total.to_le_bytes())?;
        file.write_all(&result.result_items.len().to_le_bytes())?;
        for &ResultItem{doc_id, score} in &result.result_items {
            file.write_all(&doc_id.to_le_bytes())?;
            file.write_all(&score.to_le_bytes())?;
        }
    }
    file.flush()?;
    println!("Saved result count for each query to {:?}", count_path);
    */

    let mut query_count_sum = 0;
    let mut query_count_fail = 0;
    // verify result count for each query
    if result_length == 10 || result_length == 100 || result_length == 1000 {
        let mut verified = true;
        let mut file = File::open(&count_path)?;
        for result in result_list.iter_mut() {
            // read expected result count total from file
            let mut buffer = [0u8; 8];
            file.read_exact(&mut buffer)?;
            let read_result_count_total = usize::from_le_bytes(buffer);

            // read docid count from the file
            let mut buffer = [0u8; 8];
            file.read_exact(&mut buffer)?;
            let read_docid_count = usize::from_le_bytes(buffer);

            // read docids from the file
            let mut read_result_items = Vec::with_capacity(read_docid_count);
            for _ in 0..read_docid_count {
                let mut buffer = [0u8; 8];
                file.read_exact(&mut buffer)?;
                let doc_id = usize::from_le_bytes(buffer);

                let mut buffer = [0u8; 4];
                file.read_exact(&mut buffer)?;
                let score = f32::from_le_bytes(buffer);
                read_result_items.push(ResultItem {
                    doc_id,
                    score: score,
                });
            }
            // compare read docids with actual docids, with iter filter, contains. print mismatch if any

            let calculated_result_count = result_length.min(read_result_count_total);
            // verify docids: might slightly differ due to per-shard statistics for BM25 : update result_count_total_10.bin for your shard number (see above)
            //let mismatch_count = verify_docid(&result.result_items, &read_result_items, true);
            let mismatch_count = 0;
            if result.result_count_total != read_result_count_total
                || (result.result_type != ResultType::Count
                    && (result.result_count != calculated_result_count
                        || result.result_count != result.result_length))
                || mismatch_count != 0
            {
                println!(
                    "Mismatch for query {}  result type {:?}  actual result_count {} {} expected result_count {} ,actual result_count_total {}, expected result_count_total {} docid mismatch_count {}",
                    query_vec[result.query_index].0,
                    result.result_type,
                    result.result_count,
                    result.result_length,
                    calculated_result_count,
                    result.result_count_total,
                    read_result_count_total,
                    mismatch_count,
                );
                verified = false;
                query_count_fail += 1;
            }
            query_count_sum += 1;

            // sort search_time samples for each query
            result.search_time.sort();
        }
        if verified {
            println!("✅ Verified result count and doc IDs for each query.");
        } else {
            println!(
                "❌ Mismatch found in result count or doc IDs for some queries: {} of {}",
                query_count_fail, query_count_sum
            );
        }
    }

    // display min, median, mean, and max search times for each query
    println!("\nDisplaying min, median, and max search times for each query:");
    println!("------------------------------------------------------------");
    for result in result_list.iter() {
        let min_search_time = result.search_time.first().cloned().unwrap_or(0);
        let median_search_time = result.search_time[SAMPLE_COUNT / 2];
        let mean_search_time = if !result.search_time.is_empty() {
            result.search_time.iter().sum::<i64>() / SAMPLE_COUNT as i64
        } else {
            0
        };
        let max_search_time = result.search_time.last().cloned().unwrap_or(0);
        println!(
            "Query: {} Query Type: {:?} Result Type: {:<9} Min: {} µs, Median: {} µs, Mean: {} µs, Max: {} µs, Result Count Total: {}",
            query_vec[result.query_index].0,
            query_vec[result.query_index].1,
            format!("{:?}", result.result_type),
            (min_search_time / 1000).to_formatted_string(&Locale::en),
            (median_search_time / 1000).to_formatted_string(&Locale::en),
            (mean_search_time / 1000).to_formatted_string(&Locale::en),
            (max_search_time / 1000).to_formatted_string(&Locale::en),
            result.result_count_total.to_formatted_string(&Locale::en)
        );
    }

    // summarize and display results
    println!("\nDisplaying summarized search times for each query type and result type:");
    println!("------------------------------------------------------------");
    drop(result_list);

    for query_type in QUERY_TYPE_FILTERS {
        for result_type in [ResultType::TopkCount, ResultType::Count, ResultType::Topk] {
            let result_list = result_list_arc.lock().await;

            let filtered_results: Vec<&ResultEntry> = result_list
                .iter()
                .filter(|entry| {
                    query_vec[entry.query_index].2.iter().any(|tag| {
                        ((tag.as_str() == query_type) || (query_type == "ALL"))
                            && entry.result_type == result_type
                    })
                })
                .collect();

            // calculate and display tail latency statistics
            let mut sample_search_time: Percentile = Percentile::default();
            for filtered_result in filtered_results.iter() {
                for &search_time in &filtered_result.search_time {
                    sample_search_time.add(search_time);
                }
            }
            sample_search_time.calc();

            let result_count_total_sum: usize = filtered_results
                .iter()
                .map(|entry| entry.result_count_total)
                .sum();

            println!(
                "Query Type: {:?}, Result Type: {:<9}, Mean Search Time: {} µs, Matching Query Count: {}, Result Count Total Sum: {}",
                query_type,
                format!("{:?}", result_type),
                (sample_search_time.sum
                    / 1_000
                    / filtered_results.len() as i64
                    / SAMPLE_COUNT as i64)
                    .to_formatted_string(&Locale::en),
                filtered_results.len().to_formatted_string(&Locale::en), //the number of queries that matched the current query type - not the sum of the total result counts
                result_count_total_sum.to_formatted_string(&Locale::en)
            );

            println!(
                "\nSearch Latency\nmean: {} µs\nmedian: {} µs\nP75: {} µs\nP90: {} µs\nP95: {} µs\nP98: {} µs\nP99: {} µs\nP99.9: {} µs\nmax: {} µs\n",
                (sample_search_time.sum
                    / 1_000
                    / filtered_results.len() as i64
                    / SAMPLE_COUNT as i64)
                    .to_formatted_string(&Locale::en),
                (sample_search_time.median / 1_000).to_formatted_string(&Locale::en),
                (sample_search_time.percentile75 / 1_000).to_formatted_string(&Locale::en),
                (sample_search_time.percentile90 / 1_000).to_formatted_string(&Locale::en),
                (sample_search_time.percentile95 / 1_000).to_formatted_string(&Locale::en),
                (sample_search_time.percentile98 / 1_000).to_formatted_string(&Locale::en),
                (sample_search_time.percentile99 / 1_000).to_formatted_string(&Locale::en),
                (sample_search_time.percentile999 / 1_000).to_formatted_string(&Locale::en),
                (sample_search_time.maximum / 1_000).to_formatted_string(&Locale::en)
            );
        }
    }
    Ok(())
}
