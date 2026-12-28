# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [5.5.0] - 2026-12-27

### Fixed

- Fixed **phrase queries** that consist solely of **repeated terms**, like "alpha alpha" or "the the":
  - Documents where the repeated terms are not adjacent are no longer returned or counted. Fixed for all result types (`Topk`, `TopkCount`, `Count`), for both committed and uncommitted documents (realtime search).
  - Phrases of a repeated frequent word, like "the the", no longer return the unfiltered results of the single word.
  - Fixed incomplete result counts for indexes with more than 65,536 documents per shard.
  - Fixed a crash for indexes with a single indexed field, if a document contains many occurrences of the term.
- Fixed **phrase queries combined with a field filter** in multi-field indexes, where matching documents could be missed or wrong documents returned. Fixed for both committed and uncommitted documents.
- Fixed **phrase queries in indexes with three or more indexed fields**, where matches in the third field could be missed or wrongly reported. Fixed for both committed and uncommitted documents.
- Fixed **multi-term queries with a field filter** returning no results, if the index has only a single indexed field. The redundant field filter is now ignored.

- Keep query matches in truncated highlight fragments. PR #92 by @yqia03

### Added

- Added tests for repeated-term phrases, phrases in multi-field indexes, and field filters, covering all result types, and both committed and uncommitted documents.

### Changed

- ⚠️ **Index format changed** (`INDEX_FORMAT_VERSION_MAJOR` 6 -> 7): existing indexes have to be recreated.
- Upgraded `gxhash` from 3.5.0 to 5.0.0 (faster hashing). `gxhash` 5 generates different hash values than `gxhash` 3.
- The hash function an index was created with is now stored in `index.json`: `hash_type`, `hash_version_major`, and `hash_fingerprint`.
  `open_index` returns an `incompatible index hash` error if they differ from the current build. Previously, such an index opened normally, but searches returned no results.
  This happens e.g. when an index is created with the `gxhash` feature and opened without it, or if the hash values change after an `ahash` update.
- The `gxhash` version is now pinned to 5.0.0, the `ahash` version is pinned to 0.8.17 for improved index compatibility.

- smallvec updated from v1.16.7 to v2.0.0. Signature changes applied. 

## [5.4.1] - 2026-12-21

### Improved

- Faster result aggregation from multi-sharded index, resulting in up to 3× faster query speed, especially for higher `Topk` and `TopkCount` (100, 1000).

### Added

- `cargo bench` now displays mean and median latencies.
- Added verification data sets for `cargo bench` for `result_length=10, 100, 1000`.

- Faster query speed on WSL or other Virtualized environments where physical CPU detection is unreliable. All cores can be now utilized by setting the number of cores manually.
- `SpinConfig.physical_cores: Option<usize>`
  Allows to **manually** set the number of physical CPU cores. If `None` (default), the number of physical CPU cores is detected **automatically**.
  On WSL or other Virtualized environments where physical CPU detection may be unreliable, this can be set manually.
  The number of resulting worker threads to equals to the number of physical CPU cores minus one.
  Usage: set this before the first query is issued, e.g. before create_index or open_index: `set_spin_config(SpinConfig { spin_window: Duration::from_micros(20000),physical_cores:Some(14), ..Default::default()})`
  Set this in combination with manually setting the shard number: `let mut index_arc = create_index(&index_path, index_config, &schema, &[]).force_shard_number(14).await.unwrap();`

### Fixed

- Fixed query_facets, result_sort, return_documents for single shard index.

## [5.4.0] - 2026-12-14

### Added

- perf: improved query and indexing speed by up to 2.67× (167%) by keeping threads hot with a spin pool and using mimalloc as the memory allocator:
  - MS Windows / 14 cores
    - `Count`: 2.42× (142%) faster
    - `TopK`: 1.58× (58%) faster 
    - `TopkCount`: 1.52× (52%) faster 
    - Indexing: 2.67× (167%) faster
  - Linux / WSL 2 / 10 cores
    - `Count`: 1.72× (72%) faster
    - `TopK`: 1.43× (43%) faster
    - `TopkCount`: 1.39× (39%) faster
    - Indexing: 1.33× (33%) faster
- **Spin pool for multi-shard query fan-out (`ParallelSearch::Adaptive`)**: lower query latency for indices with multiple shards, for lexical, vector and hybrid search.
  - A query on a multi-shard index is dispatched to one task per shard. With Tokio, every dispatch and join can require a thread wake-up (~13 µs hot, several 100 µs cold for 14 shards, even with negligible work per shard).
  - The new global spin pool uses persistent worker threads that busy-poll for a short window after each query and then park. Dispatch and join are plain atomic operations (~0.5 µs for 14 shards, hot). The first shard runs on the calling thread.
  - **Adaptive** switches automatically per query between the spin pool and Tokio. Queries fall back to Tokio if the pool queue is full (concurrent queries), under sustained overload (cooldown), if a shard is write-locked, if the index has more shards than the pool can run in parallel (physical cores), or if uncommitted text chunks still have to be embedded.
  - Opt-in per index via the new `IndexConfig::parallel_search` field (`ParallelSearch::Tokio` is the default, with unchanged behavior) and the builder method `IndexConfig::parallel_search()`. The pool is global, shared by all indices, and created on the first adaptive query.
  - Tunable via `set_spin_config(SpinConfig { spin_window, contention_cooldown, queue_limit })`, called before the first adaptive query. Defaults: 200 µs spin window, 500 ms cooldown, queue limit 3.
  - The price is CPU time: spinning workers keep up to one core per shard busy for `spin_window` after each query. It pays off when queries follow each other closely (bursts, high query rates, benchmarks), where the workers are still hot, and for sparse queries with a large work per shard (roughly >= 100 µs). Tokio remains the better choice for high query concurrency and for multi-tenant servers with many mostly idle indices.

- **mimalloc is strongly recommended for `ParallelSearch::Adaptive`** (optional for `ParallelSearch::Tokio`).
  - **What it does:** mimalloc is a general-purpose memory allocator (Microsoft) with per-thread heaps. It replaces the system allocator of the whole process. It is not a SeekStorm feature, and SeekStorm does not set an allocator itself.
  - **Why Adaptive needs it:** all shard searches of a query start at the same moment on the spin pool threads, and a shard search allocates (result lists, heaps, hash maps). With the Windows system allocator, these simultaneous allocations contend with each other. In our measurements (Windows, 14 shards, 5 M documents, query "the") the median latency of the adaptive path dropped from 119 to 19 µs (Count), from 458 to 25 µs (Topk), and from 691 to 133 µs (TopkCount, before an unrelated fix of the cached-result clone), and was lower than Tokio with mimalloc in all cases. Tokio, whose tasks start staggered, benefits much less (Count 67 → 47 µs, Topk 103 → 83 µs).
  - **Tokio:** optional. It can reduce latency and allocator overhead, but the gain is moderate and not measured on all platforms. Linux/WSL results with and without mimalloc have not been measured yet, so measure before relying on it there.
  - **How to add it:** in the `Cargo.toml` of your **binary** (application, server, benchmark; never in a library crate):
    ```toml
    [dependencies]
    mimalloc = "0.1"
    ```
    and once at the top level of your application, e.g. in `main.rs`:
    ```rust
    #[global_allocator]
    static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;
    ```
  - **Notes:** a program can have only one global allocator, so a library must not set it. mimalloc compiles C code, so a C compiler is needed (MSVC on Windows, gcc/clang on Linux). It releases memory to the operating system differently than the system allocator, so observe the RSS of long-running servers.

### Changed

- `IndexConfig` has a new public field `parallel_search`. Code that constructs `IndexConfig` with a struct literal needs to add `parallel_search: Default::default()` or `..Default::default()`.
- Lexical and vector search of a single shard now share one code path for the Tokio and the spin pool fan-out (`search_shard_locked`).

### Improved

- Integrated benchmark improved.
- Test coverage of the SeekStorm library significantly improved. Check the test coverage with:
  - `cargo install cargo-llvm-cov`
  - `cargo llvm-cov -p seekstorm`

### Fixed

- Geo-search
  - Fixed an issue, where the radius filter returns nothing when its bounding box crosses the equator or the prime meridian.
  - Fixed the bounding box calculation that was was too small for large radii at high latitudes, which could have led to missing results.

## [5.3.0] - 2026-11-28

### Added

- Support for **mixed queries**, containing intersection (AND, MUST, conjunction, required, mandatory) **and** union (OR, SHOULD, disjunction, optional): e.g. '+climate policy'.  

- blink-code-16M, a fast static embedding model for code retrieval by Minish, supersedes potion-code-16M-v2.

### Updated

- Updated [queries](seekstorm\benches\test_data\search-benchmark-game-queries.txt) for `cargo bench`, now including negated and mixed intersection_union queries.

### Fixed

- Fix panicking rollback of an incomplete level (RAM access type). PR #89 by @kitalia

## [5.2.1] - 2026-11-23

### Changed

- The [unmaintained chrono crate](https://osv.dev/vulnerability/RUSTSEC-2026-0543) has been replaced with [jiff](https://crates.io/crates/jiff).

## [5.2.0] - 2026-11-23

### Improved

- 7.1x (Wikipedia) ... 14.8x (SIFT1M) faster vector indexing (faster clustering at same recall and query latency).

### Changed

- Updated stemmers to Snowball 3.2.0. Indices using stemming should be rebuilt after this update. 

### Added

- blink-multilingual-64M, a fast multilingual static embedding model by Minish, mostly supersedes potion-multilingual-128M,at half the size.

## [5.1.0] - 2026-11-15

### Added

- **Prelude** added as convenient re-exports for the most common SeekStorm types and traits: `use seekstorm::prelude::*;`.
- An additional query operator is recognized within the `query_string`: `|` (OR,  disjunction,  union). Previously only the query operators `+` `-` `""` had been recognized.
  The `|` query operator within the `query_string` will overwrite any previously set `query_type_default: QueryType::Intersection`.
- blink-8M, a fast English static embedding model by Minish, fully supersedes potion-base-8M, being the same size but better on every task.

### Changed

- The `SearchRequest.return_documents` default is now set also for the library to `Some(DocumentOption {fields: Vec::new(),distance_fields: Vec::new(), highlights: Vec::new(),})`.
  This means that the document with all fields is returned directly as result of a search request.
  Added a doc comment about incurred latency and benchmarking implications: For benchmarking set `SearchRequest.return_documents: None` to allow for a for a fair comparison.
- `SchemaField::new("title")` has now only `name` as obligatory parameter, the `field_type` has become an optional setter with default `FieldType::Text`, 
  and the defaults of `store` and `index_lexical` are set to `true`. 
- `create_index()` has now a builder pattern. The two parameters `mute` and `force_shard_number` have become optional setters.
  This makes the create_index parameters on par with the CreateIndexRequest pattern (apart from index_path, which is set automatically in the REST API).

## [5.0.0] - 2026-11-11

### Breaking changes

- **Improved Developer usability:** simpler, more concise library API, lower entry barrier: 
  - **`search()`** takes a single `SearchRequest` struct** with `..Default::default()` and optional **chainable setters** instead of 14 positional parameters.
  - **`delete_documents_by_query`** takes a single `SearchRequest` struct** with `..Default::default()` and optional **chainable setters** instead of 8 positional parameters. 
  - **`IndexConfig::new(name)`**: formerly `IndexMetaObject`, only the name is required, to create index metadata with **sensible defaults**, and optional **chainable setters**.
  - **`SchemaField::new(field,field_type)`**: only name and field_type required, to create a schema field with **sensible defaults**, and **optional chainable setters**.
  - **More concise syntax**: achieve the same API functionality with less and less verbose lines of code.
- **Improved consistency** between REST and library API
  - The `SearchRequestObject` (REST) and the 14 positional search() parameters (library) are merged into a **single `SearchRequest`** used by both REST and library.
  - `similarity` has been changed to `lexical_similarity`.
  - `SearchResultObject` (REST) and `ResultObject` (library) have been merged into a **single `SearchResult`** used by both REST and library.
  - Previously `SearchResultObject.results` has been Vec<Document> (Json doc wit all fields), and `ResultObject.results` has been `Vec<Result>` (Struct with doc_id and score).  
    Now we have `SearchResult.results`, a `Vec<Result>` (Struct with doc_id and score) and `SearchResult.documents` with `Vec<Document>` (Json doc wit all fields).
  - The result document related `SearchRequest` parameters `fields`, `distance_fields`, `highlights` have been moved into `return_documents=option<DocumentOption>`.
  - This allows now both REST and library to decide via `return_documents=option<DocumentOption>` whether or not to immediately return in `SearchResult.documents` the full result document set, 
    or only selected documents via separate get_document calls.  

- **`search()` takes a single `SearchRequest` struct** instead of 14 positional parameters. The struct implements `Default` and has optional chainable setters.
  - Library and REST API now use the same `SearchRequest` struct.
  - Benefits: better developer experience (IDE autocomplete shows every field with its doc comment), and easy evolution (adding a field doesn't break callers that use `..Default::default()`).
  - REST API (not breaking, old names remain as aliases): `realtime` is renamed to `include_uncommitted` and `query` to `query_string`, for naming parity between library and REST API.
  - `query_string` type changed from `String` to `&str`.
  - `query_vector` type changed from `Option<Embedding>` (old library) and `Option<Value>` (old REST) to `Option<QueryVector>` (new library and REST).
    - REST: `query_vector` still accepts a **base64 encoded string** or an **array of f32 or i8**. REST behavior is unchanged.
    - Library: `QueryVector` has the variants `Base64`, `VecF32` and `Embedding`.
    - Use `encode_bytes_to_base64_string(&embedding_to_bytes_be(&Embedding::F32(fvecs)))` to get a base64 encoded string from an embedding.
  - Usage examples:
    ```rust
    // before
    let result = index_arc.search(
        "rust".to_string(), 
        None, 
        QueryType::Intersection, 
        SearchMode::Lexical, 
        false, 
        0, 
        10, 
        ResultType::TopkCount, 
        false,
        Vec::new(), 
        Vec::new(), 
        Vec::new(), 
        Vec::new(), 
        QueryRewriting::SearchOnly,
    ).await;

    // with default
    let result = index.search(SearchRequest { query_string: "rust", include_uncommitted: true, ..Default::default() }).await;

    // minimal
    let result = index.search(SearchRequest::new("rust")).await;

    // with setter
    let result = index.search(SearchRequest::new("rust").length(20)).await;

    // hybrid
    let result = index.search(SearchRequest::new("rust").length(20).query_vector(vec![0.1, 0.2, 0.3]).search_mode(SearchMode::Hybrid { similarity_threshold: Some(0.7), ann_mode: AnnMode::All })).await;
    ```
- **`delete_documents_by_query`** takes a single `SearchRequest` struct** with `..Default::default()` and optional **chainable setters** instead of 8 positional parameters. 
  - Both library and REST API now also support the parameters `query_vector`, `enable_empty_query`, `search_mode`.

  ```rust
  //before
  let query="test".into();
  let offset=0;
  let length=10;
  let query_type=QueryType::Intersection; 
  let include_uncommitted=false;
  let field_filter=Vec::new();
  let facet_filter=Vec::new();
  let result_sort=Vec::new();
  index_arc.delete_documents_by_query(query, query_type, offset, length, include_uncommitted, field_filter, facet_filter, result_sort).await;

  // with default
  index.delete_documents_by_query(SearchRequest {query_string: "test", length: 10, ..Default::default()}).await;

  // with setter
  index.delete_documents_by_query(SearchRequest::new("test").length(10)).await;
  ```

- **`SchemaField::new` takes only the required arguments**: `SchemaField::new(field, field_type)`.
  All other properties default to `false` (`boost` defaults to `1.0`) and are set via chained setters.
  The previous 10-argument constructor is still available as `SchemaField::new_full` (deprecated).
  Migration:
  ```rust
  // before
  SchemaField::new("body".to_owned(), true, true, false, FieldType::Text, false, false, 1.0, false, false)
  
  // after
  SchemaField::new("body", FieldType::Text).store(true).index_lexical(true)
  ```
- `SchemaField::default()` now returns `boost: 1.0` (the derived `Default` returned `0.0`), consistent with the JSON/serde default.

### Added
- `SchemaField` setters: `store`, `index_lexical`, `index_vector`, `facet`, `longest`, `boost`, `dictionary_source`, `completion_source`.
- JSON schema: `store` and `index_lexical` are now optional in `SchemaField` JSON and default to `false`, e.g. `{"field":"url","field_type":"Text"}`.
- `IndexConfig::new(name)`: creates index metadata with sensible defaults, only the name is required.
- `impl Default for IndexConfig`, so struct update syntax works: `IndexConfig { name: "x".into(), ..Default::default() }`.
  - Defaults: `Bm25f`, `UnicodeAlphanumeric`, no stemmer, no stopwords, English frequent words, `NgramFF + NgramFFF`, `Snappy`, `Mmap`, no spelling correction, no query completion, no clustering, no inference, 11 segment bits.
- `IndexConfig` setters: `id`, `lexical_similarity`, `tokenizer`, `stemmer`, `stop_words`, `frequent_words`, `ngram_indexing`, `document_compression`, `access_type`, `spelling_correction`, `query_completion`, `clustering`, `inference`, `segment_number_bits`.
- `IndexConfig::ngram_indexing` accepts a list of `NgramSet` values and combines them, replacing manual `NgramSet::X as u8 | NgramSet::Y as u8` flag arithmetic.

  ```rust
  // before
  let meta = IndexMetaObject {
      id: 0,
      name: "test_index".to_string(),
      lexical_similarity: LexicalSimilarity::Bm25f,
      tokenizer: TokenizerType::AsciiAlphabetic,
      stemmer: StemmerType::None,
      stop_words: StopwordType::None,
      frequent_words: FrequentwordType::English,
      ngram_indexing: NgramSet::NgramFF as u8,
      document_compression: DocumentCompression::Snappy,
      access_type: AccessType::Mmap,
      spelling_correction: None,
      query_completion: None,
      clustering: Clustering::None,
      inference: Inference::None,
      segment_number_bits: 11,
  };

  // with defaults
  let index_config = IndexConfig {
      name: "test_index".to_string(),
      lexical_similarity: LexicalSimilarity::Bm25f,
      tokenizer: TokenizerType::AsciiAlphabetic,
      ngram_indexing: NgramSet::NgramFF as u8,
      ..Default::default()
  };

  // with setters
  let index_config = IndexConfig::new("test_index")
      .lexical_similarity(LexicalSimilarity::Bm25f)
      .tokenizer(TokenizerType::AsciiAlphabetic)
      .ngram_indexing([NgramSet::NgramFF]);
  ```

### Deprecated
- `SchemaField::new_full` (the former 10-argument `new`): use `SchemaField::new` with setters instead.

### Changed

- The create_index parameter `meta: IndexMetaObject` has been renamed into `index_config: IndexConfig`.
- CreateIndexRequest (REST) and IndexConfig (library) have been unified. A minimal CreateIndexRequest as parent for the REST route, with IndexConfig as CreateIndexRequest child (REST) or create_index parameter (library).
- The ..Default::default() and setters of IndexConfig work now both for the REST and the library route.
- Quickstart, README and examples use the new `SearchRequest`, `SchemaField` and `IndexMetaObject` API.

### Improved

- SeekStorm MCP server updated to full alignment with SeekStorm 5.0.0's enhanced delete_documents_by_query capabilities, enabling users to delete documents using vector embeddings in addition to lexical queries!
- `model2vec-rs` dependency upgraded from 3.0.0 to 4.0.0. Encodes ~2.8 million docs per second (was 116k/s).

### Fixed

- Added seekstorm_client\README.md to the documentation tests
- Enabled documentation tests in seekstorm_client\lib.rs by annotating the code snippets with ```rust ,no_run
- The meta fields _id and _score are now always injected into returned Documents, even if no fields are set as stored in the schema. 
  But you can always disable documents altogether with `return_documents: None`.

## [4.0.1] - 2026-10-31

### Fixed

- Fixed a panic that could occur when committing an empty term while the automatic creation of a spelling correction dictionary during indexing was activated (dictionary_source=true in schema).
  - Fixed panic that occurred with a empty term in create_dictionary_entry().
  - Fixed panic that occurred with a empty input string in lookup().
  - Both problems were fixed in the symspell_complete_rs v0.0.5 upstream dependency.

## [4.0.0] - 2026-10-31

### Changed

- Parameter segment_number_bits1 renamed to segment_number_bits and moved from create_index to IndexMetaObject. 
  - It is now persistent after index reload (via index.json).
  - Backward compatibility: Existing indices (with segment_number_bits1=11) can still be loaded.
  - The segment_number_bits value is clamped in create_index to a safe range (8..=12). 
  - The size of compressed_index_segment_block_buffer and segment HashMap capacity is set inverse proportional to segment_number_bits (fewer segments mean more keys per segment).

## [3.4.5] - 2026-10-27

### Fixed

- Fixed a problem, where search did not return results from a hybrid index (lexical index + external vector index), with `search_mode=SearchMode::Lexical` and `query_vector=None`.

### Changed

- For consistency and latency, for result_type=TopK in vector search no facet_count() is invoked anymore.

## [3.4.4] - 2026-10-26

### Added

- field_filter, facet_filter, query_facets are now also active in vector search.

## [3.4.3] - 2026-10-24

### Fixed

- Fixed panic that occurred, if facet fields and facet filters, but no query facets existed.

## [3.4.2] - 2026-10-23

### Added

- Integrated lexical search benchmark of SeekStorm over 5 million Wikipedia articles, with 903 search queries, 
  - of different query types (AND, OR, PHRASE) 
  - of different keyword numbers, 
  - of different result types (Count, TopkCount, Topk), 
  - measuring total result number, average latency, and percentile latencies.
  - Start benchmark with `cargo bench --features gxhash`. 
  - ⚠️ Before running the benchmark, copy the [Wikipedia data](https://www.dropbox.com/s/wwnfnu441w1ec9p/wiki-articles.json.bz2) manually into the `benches/test_data` directory and decompress.
  - Mainly intended for development regression tests when evaluating future search improvements.
  - See [README.md](https://github.com/SeekStorm/SeekStorm?tab=readme-ov-file#embedded-benchmark) and the [benchmark](https://github.com/SeekStorm/SeekStorm/blob/main/seekstorm/benches/basic.rs) itself for details.

### Changed

- README.md revised.
- search() result_count_total is now set to result_object.result_count for ResultType::Topk.

## [3.4.1] - 2026-10-12

### Changed

- seekstorm_mcp_server SearchParams are now consistent with the seekstorm library search parameters.

### Added

- Added a MCP server startup message to stderr after the MCP stdio service initializes.  
  Command-line users get visible confirmation, while stdout remains reserved for MCP messages.

## [3.4.0] - 2026-10-09

### Added

- Added `seekstorm_mcp_server`, a local MCP server that embeds the SeekStorm library and owns its index; it runs over stdio without a separate `seekstorm_server` process.
  - Supports configurable schemas and index settings, document indexing/updating/deletion, retrieval and iteration, JSON/NDJSON ingestion, and PDF indexing.
  - Supports lexical, vector, and hybrid search, including filters, facets, sorting, and highlighting.
  - Added unit, stdio integration, and MCP contract tests.

### Changed

- utoipa upgraded from 5.5.0 to 6.0.0, now supporting OpenApi 3.2 and HTTP QUERY
- get_iterator and query_index REST API endpoint now support also the HTTP QUERY verb, in addition to HTTP POST.
- model2vec-rs upgraded from  2.1.0 to 3.0.0

## [3.3.13] - 2026-09-12

### Fixed

- Fix union_scan_32 under-filling top-k heap below top_k. PR #86 by @qkun-zh
- Fix union_scan_32 overflows past 32 query terms. PR #85 by @qkun-zh

### Improved

- Finish union_docid_3 subset recursion with a linear fallback at the cap. 
  Early fallback if all terms sparse, both upfront and Per-subtree, resulting in reduced average and tail latencies. PR #87 by @qkun-zh
- Simplify union_count counting; drop seed sort. PR #84 by @qkun-zh

## [3.3.12] - 2026-09-08

### Improved

- Cut temp allocs in Shard::index_posting via SmallVec. PR #83 by @qkun-zh
- Write docstore pointer for empty docs (eliminate walk-back loop). PR #82 by @qkun-zh

## [3.3.11] - 2026-09-08

### Fixed

- Fixed get_document panic on doc following doc(s) with no stored fields. Fix by @qkun-zh in #81
- Fixed empty Topk results for all-frequent multi-term queries. Fix by @qkun-zh in #80
- Fixed remaining request-handler panics (slice bounds, body read). Fix by @qkun-zh in #79
- Fixed server abort on non-UTF8 request bodies. Fix by @qkun-zh in #78
- Fixed range facet query panic on empty/uncovered ranges. Fix by @qkun-zh in #77

### Changed

- Removed unused seekstorm library dependencies.

## [3.3.10] - 2026-09-05

### Fixed

- Fixed union_count cross-block union count jitter. Fix by @qkun-zh in #76
- Fixed Bitmap AND/OR Count ignoring deleted documents. Fix by @qkun-zh in #75
- Fixed realtime totals ignoring deleted documents. Fix by @qkun-zh in #74
- Fixed Union Count ignoring deleted documents. Fix by @qkun-zh in #73
- Fixed get_document panic on documents with no stored fields. Fix by @qkun-zh in #72
- Fixed single-term Count ignoring deleted documents. Fix by @qkun-zh in #71

## [3.3.9] - 2026-09-05

### Fixed

- Fixed delete_document and delete_documents that were silently dropping deletes of uncommitted documents. Fix by @qkun-zh in #70

## [3.3.8] - 2026-09-03

### Added

- Added CORS support. Cross-Origin Resource Sharing (CORS) safely relaxes the same-origin policy, allowing a web page served from one domain to access resources (e.g. a REST API) hosted on a different domain.

### Changed

-  ResultSort base is now optional when deserializing from json, with default=FacetValue::None.

### Fixed

- Fixed search.rs so invalid facet range indices are skipped safely with filter_map.
- An existing demo api key was not re-used for the server console command `ingest` when the -k was parameter not explicitly specified (although -k was documented as having a default), 
  leading to the re-creation of a duplicate API key, while the previous one with any existing index was neglected.

## [3.3.7] - 2026-08-23

### Fixed

- Query facets fixed: the returned facet counts were the counts of all indexed documents instead of the counts within the documents matching the query and the facet filter.
  Index facets were returned whenever the query terms of a shard were empty, which is also the case for a shard that contains none of the query terms of an intersection or phrase query.
  As documents are distributed over the shards, every such shard contributed its index facets to the merged result.
  Now index facets are only returned if no query is executed at all (empty query string and enable_empty_query=false).
- Test suite fixed: `tests/test.rs` was orphaned by the workspace refactoring in v3.2.2 (the workspace root has no `[package]` since then, so the directory belonged to no crate) and was neither compiled nor executed by `cargo test`. Moved into the `seekstorm` package.
- Fixes contributed by @debe in #69

## [3.3.6] - 2026-08-21

### Fixed

- clear_index fixed: global index counts are reset to zero. Fixes issue #68. 

## [3.3.5] - 2026-08-12

### Fixed

- Fixed empty-query result_count_total included deleted documents. Fixes issue #66. 
- Fixed Memory leak: Shard.index_option Arc reference cycle — index never released after close(). Fixes issue #67. 
 
## [3.3.4] - 2026-08-08

### Fixed

- Fixed intermittent indexing of documents with missing vector fields when the index schema has both lexical fields and vector fields (Inference::External).  Fixes issue #65. 
- Fixed intermittent indexing of documents, that was broken since the new deterministic doc ID in v3.2.1.

## [3.3.3] - 2026-08-03

### Fixed

- SeekStorm REST client (Rust): clear_index endpoint fixed.

## [3.3.2] - 2026-07-29

### Fixed

- aarch64 gates for Hasher_32 fixed.

### Changed

- potion-code-16M updated to [potion-code-16M-v2 from MinishLab](https://huggingface.co/minishlab/potion-code-16M-v2) in Inference::Model2Vec. 
  - potion-code-16M-v2 is a fast static code embedding model optimized for code retrieval tasks.
- `method.as_str() == "QUERY"` replaced with native `*method == Method::QUERY`.

## [3.3.1] - 2026-07-28

### Changed

- Re-export all SeekStorm objects required for the seekstorm_client in seekstorm_client\src\lib.rs  
  This allows using the seekstorm_client crate without specifying seekstorm as additional dependency.
- seekstorm_client\tests\test.rs and seekstorm_client\src\lib.rs (documentation comments) changed accordingly.

## [3.3.0] - 2026-07-12

### Added

- Rust Client library/SDK for the SeekStorm server REST API

- Added support for the new `HTTP QUERY` method ([RFC 10008](https://www.rfc-editor.org/info/rfc10008/)) as a more consistent alternative to `HTTP POST`,  
  when only information is requested from the server, but not added or modified on the server,  
  while we need a request body that the `HTTP GET` method neither officially supports nor forbids, e.g. for search queries.  
  Not yet supported in the REST API documentation, that is based on OpenAPI, which does support `HTTP QUERY` only in OpenAPI version 3.2.

### Changed

- Iterator REST API endpoint changed from "/api/v1/index/{}/doc_id" -> "/api/v1/index/{}/iterator"

## [3.2.2] - 2026-06-21

### Changed

- Explicit activation of new `gxhash`-feature for high-performance hashing via `gxhash`, both for `x86_64` and `aarch64`. Enable the `gxhash`-feature:
  1. If compiling for x86_64 AND explicitly targeted AES/SSE2: `#[cfg(all(target_arch = "x86_64", target_feature = "aes", target_feature = "sse2"))]` or
  2. If compiling for ARM64 AND explicitly targeted AES/NEON`#[cfg(all(target_arch = "aarch64", target_feature = "aes", target_feature= "neon"))]`
  3. Otherwise fallback to `ahash`.
  4. The `gxhash`-feature is also propagated to the symspell_complete_rs dependency.
  5. In addition to enabling the `gxhash`-feature you need a processor supporting aes and sse2 or neon and a .cargo/config.toml 
    [build]
    rustflags = ["-C", "target-cpu=native"]
    rustdocflags = ["-C", "target-cpu=native"]
    or
    [build]
    rustflags = ["-C", "target-feature=+aes,+sse2"]
    rustdocflags = ["-C", "target-cpu=+aes,+sse2"]
- Refactored seekstorm and seekstorm_server into separate workspaces.
- operation_id added to OpenAPI definition.

## [3.2.1] - 2026-06-05

### Fixed

- delete_index fixed, both library method and REST API endpoint.
- Intermittent indexing after commits of incomplete levels (< 65_536 documents) fixed.
- In open_index now the shard_number is restored correctly. Previously it was always set to the number of physical cores, not respecting when it was previously set to a lower number via force_shard_number.

### Improved

- Incomplete levels with less than 10_000 vectors per shard are now also clustered, resulting in improved query latency.
  Previously, relatively small indices (e.g. 1 million vectors), depending on the number of cores, sometimes consisted only of 2 levels, with the last level unclustered.
  That caused exhaustive search in the last level, instead of ANN search, leading to excessive overall query latency dominated by the exhaustive search in the last level.
- Indexing is now deterministic. 
  The same documents, in same order are always assigned the same internal doc ID, and the same shard.
  Indexed docs are now distributed in a round-robin manner across the shards, leading to an deterministic and even distribution of docs per shard.
  For vector search, this ensures deterministic clustering and recall. For lexical search this ensures deterministic BM25 statistics.
  Internal doc ID are now stable and deterministic (monotonically increasing by 1 with the indexing order of documents). They can be used for measuring recall, without storing an additional doc ID field.
- 3x faster server REST API for long running tasks, by spawning a separate tasks for every request in a dedicated tokio runtime:
  - index documents
  - commit
  - query
  Previously, the SeekStorm library was fast, while the same operations via the server REST API exhibited significantly higher and inconsistent latencies. 
- Manual commit is now multi-threaded per shard and therefore much faster.

### Added

- The server info now displays the number of logical and physical processor cores. 
- The server command line command "info" now shows current index information. 
  That is useful to get up-to-date information about the index after external document indexing via REST API.
- New RPC interface (in addition to the existing Json based REST API) with efficient rkyv based binary data interchange (currently only for vector benchmark).
- In "commit shard" the number of documents is displayed both as accumulated number and as delta number per shard.

### Changed

- force_shard_number: Option<usize> removed from CreateIndexRequest. Instead of allowing the number of shards per index via REST API we have now an server-wide command line parameter force_shard_number.
  - If not specified then the number of shards is auto-detected from the available_parallelism() (previously from the number physical cores).
  - Container Awareness: Unlike basic hardware counts, available_parallelism respects cgroup CPU quotas and process affinity masks. 
    If your app is restricted to 2 cores inside a Docker container on a 64-core server, it will return 2 instead of 64.
  - `--force_shard_number` can also used with docker: `docker run -ti -p "8000:80" -v "$(pwd)/seekstorm_storage:/seekstorm_index:z" wolfgarbe/seekstorm_server --force_shard_number=20`
- In the embedded HTTP server now TCP_NODELAY is checked and enforced for better performance.
- If in create_index the force_shard_number is set to None, then the number of shards is now auto-detected from the available_parallelism() (previously from the number of physical cores).
- Moved definitions from seekstorm_server to seekstorm library to be shared between seekstorm_server and the upcoming seekstorm_client:
  - SearchRequestObject
  - SearchResultObject
  - ApikeyQuotaObject
  - ApikeyObject
  - CreateIndexRequest
  - GetIteratorRequest
  - GetDocumentRequest
  - IndexResponseObject

## [3.2.0] - 2026-05-12

### Added

- Vector search now with NEON SIMD acceleration for the AArch64 target (Apple Silicon, AWS Graviton).
- The REST API info endpoint /api/v1/live now returns information weather SIMD is enabled or not.
- Server info card 
  - SIMD entry: AVX2/Neon/None
  - Web server (UI, REST API) entry: now has a clickable URL to the embedded web UI.

### Fixed

- Vector search performance regression fixed: #[inline(always)]
- Compile error for the AArch64 target (since v3.0.0) fixed. Fixes issue #61. 

## [3.1.3] - 2026-05-05

### Added

- For Euclidean, ScalarQuantizationI8, new non-affine quantization new_scale_norm_avx2 and new_scale_norm added.
- For Euclidean, ScalarQuantizationI8, new non-affine similarity euclidean_i8_quantized_avx2 and euclidean_i8_quantized added.

### Improved

- For Euclidean, ScalarQuantizationI8 it is now automatically selected between affine and non-affine quantization (displayed in index info card), depending on the data. Always best recall.

## [3.1.2] - 2026-05-03

### Fixed

- TurboQuant quantization fixed for dimensions that are not a power of two (the dimension has to be padded to the next power of two for Fast Walsh-Hadamard Transform).

## [3.1.1] - 2026-05-01

### Fixed

- Support for the AArch64 target fixed.

## [3.1.0] - 2026-04-29

### Added

- [TurboQuant](https://en.wikipedia.org/wiki/TurboQuant) (TQ) quantization for vector search added.  
  TurboQuant reduces the quantization error (rounding errors with different directions might change the ratio between dimensions) with the following benefits:
  - requires no training in contrast to Product Quantization (PQ),
  - provides better recall compared to Product Quantization (PQ), 
  - allows lower nprobe with improved query latency in ANN search, 
  - allows higher vector quantization/compression rates.
- SeekStorm's TurboQuant implementation uses the following techniques:
  - SIMD/AVX2 for acceleration.
  - Fast Walsh-Hadamard Transform (FWHT) instead of Gram-Schmidt orthogonalization.
  - Quantized Johnson-Lindenstrauss (QJL) transformation.
- Examples added to REST API documentation.
- [potion-code-16M from MinishLab](https://huggingface.co/minishlab/potion-code-16M) added to Inference::Model2Vec. 
  - potion-code-16M is a fast static code embedding model optimized for code retrieval tasks.

### Improved

- Norm changed from i32 to f32. More norm calculation moved from search time to index time.
- REST API documentation improved.

### Changed

- REST API url updated.
- README.md updated.

## [3.0.2] - 2026-04-23

### Added

- New vector search example (external vectors and vector query via REST API, Euclidean with I8 quantization) added to test_api.rest.

### Fixed

- I8 quantization for Euclidean distance fixed for range below 1.0.

## [3.0.1] - 2026-04-22

### Changed

- VectorHeader.zero_point changed from i32 to i16
- VectorHeader.padding: u16 removed

### Fixed

- index: removed duplicate use std::sync::LazyLock;

## [3.0.0] - 2026-04-20

### Added

- Introducing native vector search: SeekStorm now uses [**two separate, first-class, native index architectures**](ARCHITECTURE.md#architecture) for **vector search** and **keyword search**.
    * **Multi-Vector indexing**: both from multiple fields and from multiple chunks per field.
    * Generate and index embeddings from any text document field.
    * All **field filters** and **facet filter** are directly active **during vector search**, not just as post-search filtering step.
    * **Per query choice** of lexical search, **vector search**, or **hybrid search**.
    * Configurable **chunker** that respects **sentence boundaries** and **Unicode segmentation** for multilingual text.
    * Sharded and leveled IVF index
  * New `SchemaField.index_vector` property: field will be transformed to chunks, embeddings, quantized, and indexed to the vector index.
    * internal vectors: if `FieldType::Text` 					                                                                        -> internal chunking, embedding, quantizing - derived from text field using the specified model.
		* external vectors: if `FieldType::Binary` (array of floats serialized to bytes and then base64 encoded to Json string)   -> external chunking, embedding, quantizing
    * external vectors: if `FieldType::Json`   (array of floats as Json array)                                                -> external chunking, embedding, quantizing
    * multiple fields can carry different vectors (named vector)  -> ranks of all fields are aggregated/fused per document
  * New optional `query_vector`: 
    * If `None`, then the query vector is derived from `query_string` using the specified model. 
    * If `Some`, then the `query_vector` is used for vector search and `query_string` is only used for lexical search and highlighting.
  * New index methods for vector search
    * index.indexed_vector_count()
    * index.indexed_cluster_count()
  * New `ResultObject` properties for vector search
    * ResultObject.observed_vector_count 
    * ResultObject.observed_cluster_count
  * New `search` parameter `search_mode: SearchMode`
    * SearchMode::Lexical
    * SearchMode::Vector{ similarity_threshold: Option<f32>, ann_mode: AnnMode } 
    * SearchMode::Hybrid{ similarity_threshold: Option<f32>, ann_mode: AnnMode } 
  * New `AnnMode`
    * All
    * Nprobe(usize)
    * Similaritythreshold(f32)
    * NprobeSimilaritythreshold(usize, f32)
  * New (optional) `Result` properties for vector and hybrid search (features = ["vb"])
    - field_id: u32,
    - chunk_id: u32,
    - level_id: u32,
    - shard_id: u32,
    - cluster_id: u32,
    - cluster_score: f32,
    - vector_score: f32,
    - lexical_score: f32,
    - source: ResultSource,
  * New vector search `IndexMetaObject.clustering:Clustering` property
    * None
    * Auto
    * Fixed(usize)
  * New vector search `IndexMetaObject.inference:Inference` property
    * Inference 
      * Model2Vec (from [model2vec-rs](https://github.com/MinishLab/model2vec-rs))
        * PotionBase32M
        * PotionMultilingual128M
        * PotionRetrieval32M
        * PotionBase8M	
        * PotionBase4M	
        * PotionBase2M
      * Model2VecCustom
      * External (model and vectors)
        * Dimensions
        * Precision
          * F32
          * I8
        * Quantization 
          * Scalar Quantization from F32 to I8
          * None
        * Similarity
          * Cosine
          * Dot 
          * Euclidean 
          
- A new index info card is displayed after open index and ingest.
- Rate limiter for REST API implemented.

### Changed

SchemaField.indexed ->  SchemaField.index_lexical
SchemaField.stored  ->  SchemaField.store
similarity: SimilarityType ->  lexical_similarity: LexicalSimilarity

## [2.3.2] - 2026-03-09

### Changed

- stemmer crate renamed

## [2.3.1] - 2026-03-09

### Added

- Stemmers updated to Snowball 3.0.0
- Added stemmer language support for
  - Armenian
  - Basque
  - Catalan
  - Czech
  - DutchPorter
  - Esperanto
  - Estonian
  - Hindi
  - Indonesian
  - Irish
  - Lithuanian
  - Lovins
  - Nepali
  - Persian
  - Polish
  - Porter
  - Serbian
  - Sesotho
  - Ukrainian
  - Yiddish

## [2.3.1] - 2026-03-09

### Added

- Stemmers updated to Snowball 3.0.0
- Added stemmer language support for
  - Armenian
  - Basque
  - Catalan
  - Czech
  - DutchPorter
  - Esperanto
  - Estonian
  - Hindi
  - Indonesian
  - Irish
  - Lithuanian
  - Lovins
  - Nepali
  - Persian
  - Polish
  - Porter
  - Serbian
  - Sesotho
  - Ukrainian
  - Yiddish

## [2.3.0] - 2026-02-08

### Added

- Added `FieldType::Binary` that for storing binary data in base64 format. This field type will not be tokenized and indexed.  
  For embedding binary data, e.g. images, audio, video, pdf, … in JSON or CSV documents. A self-contained alternative to storing URLs to external resources.  
  Using the [Data URI scheme](https://en.wikipedia.org/wiki/Data_URI_scheme) in JavaScript you can create an Image object and put the base64 as its src, including the data:image... part like this:
  ```javascript
  var image = new Image();
  image.src = 'data:image/png;base64,iVBORw0K...';
  document.body.appendChild(image);
  ```
- The embedded Web UI now displays `FieldType::Binary` as an image if the field value starts with "data:image".
- Two utility functions added to the SeekStorm library: 
  - `encode_bytes_to_base64_string` Encodes a byte slice into a base64 string.
  - `decode_bytes_from_base64_string` Decodes a base64 string into a byte vector.

### Changed

- The `gxhash` crate is now an optional default feature.  
  If possible, SeekStorm uses GXHash instead of AHash for faster hash computation. The drawback is that it requires the target_feature "aes" and "sse2", that are not available on all platforms.  
  SeekStorm always checked for the [target_features](https://doc.rust-lang.org/reference/conditional-compilation.html#r-cfg.target_feature) during compilation, before using GXHash, otherwise it automatically falls back to AHash.  
  Now you can also disable GXHash independently from the set target_features by disabling all SeekStorm default features (`"zh", "pfd", "gx"`) and re-enabling only the features you want
  in the .toml-file of your application with:  
  `seekstorm = { version ="2.3.0", default-features = false, features = ["zh","pdf"] }`  
  This fixes issue #56.
- Adapted code to `rand` crate version 0.10.0.

### Fixed

- Fixed exception when ingesting .CSV files.
- ingest_csv now allows ingesting .CSV files with a variable number of fields per row, when parameter `flexible` is set to true.

## [2.2.1] - 2026-02-06

### Fixed

- Fixed update document(s) REST API endpoint document array detection fixed. There was an issue when the document itself contained a `[`-char.
- Fixed issue #57. `index_document`/`index_posting` caused an exception after a previously committed incomplete level due to a wrong posting list `CompressionType` deserialization.   

## [2.2.0] - 2026-01-30

### Added

- Multiple `document_compression` methods: `None`, `Snappy`, `Lz4`, `Zstd`.  
  **Faster search (200% median, 110% mean)** and **50% faster indexing** with Snappy, compared to Zstandard, **if documents are stored and loaded** from the document store.  
  Now **you have control** over the best balance of index size, indexing speed, and query latency **for your use case**.  
  Some search benchmarks measure only pure search performance, but **real-world usage almost always includes loading documents** from the document store as well.

  | Compression | indexing speed | index size | query latency (mean) | query latency (median) |
  | :---------- | -------------: | ---------: | -------------------: | ---------------------: |
  | Snappy      |  24 docs/sec   | 10,535 MB  |              0.45 ms |                0.24 ms |
  | Zstandard   |  16 docs/sec   |  9,026 MB  |              0.95 ms |                0.72 ms |

  *Benchmark: 5 million Wikipedia documents, 3 fields stored and returned, 2 fields indexed and searched*

- Added `FieldType::Json` that supports hierarchical JSON Objects. Fixes issue #55 .
  - The text is extracted from all levels of the JSON object and combined into a single text string (values only, not keys) for indexing and highlighting.  
  - In that respect, it is similar to combined fields in other search engines.  
  - Despite being indexed as a single text string, the hierarchical structure of an JSON object is preserved in the stored document, so that it can be retrieved in the search results.  
  - When using search with highlighting, make sure to use a `name` different from `field`, otherwise the Json `field` in the results will be overwritten with the highlight (snippet) text.

### Changed

- The order of fields in the Json document is now preserved between indexing and query.
  - `Document` has been changed from `HashMap<String, Value>` to `IndexMap<String, Value>`.
  - `utoipa` now uses `features = ["indexmap"]`.
  - `serde_json` now uses `features = ["preserve_order"]`.  

### Fixed

- Fixed issue #57 with word segmentation in `TokenizerType::UnicodeAlphanumericZH`.

## [2.1.0] - 2026-01-28

### Added

- `search` now supports an **empty query**: similar to an iterator across all indexed documents, but **all search parameters** are supported, apart from query and field_filter:
  - result_type: ResultType,
  - include_uncommitted: bool,
  - query_facets: Vec<QueryFacet>, 
  - facet_filter: Vec<FacetFilter>, 
  - result_sort: Vec<ResultSort>,  
    For search **with empty query**, if no sort field is specified, then the search results are sorted by `_id` in `descending` order per default (newest first).  
    For search **with query** the sort default is `_score`.  
    If `result_sort` is used with any other than the special field `_id`, then a min-heap consumes RAM proportional to **offset + length**.  
    Per default or if sort field `_id` is specified, the consumed RAM is proportional to **length**.  
- Added search parameter `enable_empty_query`: if `true`, then for an empty query, the results are returned from the iterator; otherwise, for an empty query, no results are returned.
  - With an empty query, the **embedded Web UI** now allows to browse page-wise through the whole index. Try, e.g., our [Wikipedia Demo](https://github.com/SeekStorm/SeekStorm?tab=readme-ov-file#demo-time).
- Now it is possible to sort results by two special fields _id, and _score, ascending and descending, both for search with query and with empty query.
	- no need to set those field in schema as facet=true, in order to sort them, unlike with other fields.
	- the two special fields are also automatically injected in the result documents.
	- if the one of the two special fields is set in result_sort, all other sort fields after this are ignored for sorting (tie-break after a field where no two elemands are the same just doesnt make sense)
- default sort, if no sort_field ist specified, or sort after last tie-break: 
	- empty query: docid descending
	- with query: score descending
- Iterator adds new `include_deleted` parameter: if true, also deleted document IDs are included in the result.
- Iterator adds new `include_document` parameter: if true, the documents are also returned along with their document IDs.
- Iterator adds a new `fields` parameter: a list of field names that specifies which fields to return, if include_document is true.  
  If the fields parameter is empty or not present, then all stored fields are returned.
- Added unit tests for get_iterator and search with empty query.

### Changed
- Iterator API changed: in addition to document IDs, now optionally the documents themselves are returned. Optionally, a list of field names specifies which document fields to return.
  - method: `get_docid(Option<doc_id:u64>,skip:usize,take:isize)` -> `get_iterator(Option<doc_id:u64>,skip:usize,take:isize,include_doc:bool)` 
  - return object: `tuple (skip,Vec<doc_id>)` -> `IteratorResult {skip:usize, results: Vec<IteratorResultItem>}` and `IteratorResultItem{doc_id:u64, doc: Option<Document>}`
- Iterator REST API changed: Instead of `GET` with `request object` there are now two alternative options:
  - `GET` with `query parameters` (in the URL after the question mark '?').
  - `POST` with `request object`.
- Spelling correction dictionary and completion list are only saved, if the index has been modified AND if auto-creation was enabled  (SchemaField.completion_source=true, SchemaField.dictionary_source=true).
  If auto-creation is disabled then any static completion lists and spelling correction dictionaries are not overwritten.
- Skip any invoked commit if no uncommitted documents (per index and per shard).

## [2.0.0] - 2026-01-22

### Added

- Document ID iterator `get_docid`, both for SeekStorm library and server. 
  The document ID iterator allows to iterate over all document IDs and documents in the entire index, forward or backward. 
  It enables efficient sequential access to every document, even in very large indexes, without running a search. 
  Paging through the index works without collecting document IDs to Min-heap in size-limited RAM first.
  The iterator guarantees that only valid document IDs are returned, even though document IDs are not strictly continuous. 
  Document IDs can also be fetched in batches, reducing round trips and significantly improving performance, especially when using the REST API.
  Typical use cases include index export, conversion, analytics, audits, and inspection.

  Explanation of "eventually continuous" docid:
  In SeekStorm, document IDs become continuous over time. In a multi-sharded index, each shard maintains its own document ID space. 
  Because documents are distributed across shards in a non-deterministic, load-dependent way, shard-local document IDs advance at different rates. 
  When these are mapped to global document IDs, temporary gaps can appear.
  As a result, simply iterating from 0 to the total document count may encounter invalid IDs near the end. 
  The Document ID Iterator abstracts this complexity and reliably returns only valid document IDs.

  - docid=None, take>0: **skip first s document IDs**, then **take next t document IDs** of an index.
  - docid=None, take<0: **skip last s document IDs**, then **take previous t document IDs** of an index.
  - docid=Some, take>0: **skip next s document IDs**, then **take next t document IDs** of an index, relative to a given document ID, with end-of-index indicator.
  - docid=Some, take<0: **skip previous s document IDs**, then **take previous t document IDs**, relative to a given document ID, with start-of-index indicator.

### Changed

- The calculation of the global document ID from the shard document ID during aggregation has been changed from a bit-shift operation to a modulo operation to ensure gapless document IDs 
  (apart from document IDs in the last incomplete index level of each shard), even if the number of shards is not a power of 2.
- Due to sharding document IDs are not guaranteed to be continuous and gapless! Always use `search` or the new iterator `get_docid` first to obtain a valid document IDs! 
  Added a warning hereof to the documentation of get_document and delete_document for both the library API and REST API.
- Index format (`INDEX_FORMAT_VERSION_MAJOR`) changed: different document ID calculation. 
- Query auto-completion implementation simplified.

### Fixed

- Fixed typo in `include_uncommitted` parameter.
- Fixed an issue with query auto-completion if the input contained spaces.
- ReadmeDoctests fixed!
- The changed document ID calculation together with the new Document ID iterator `get_docid` fixes #54 .

## [1.2.5] - 2026-01-17

### Added

- [Early query completion expansion](https://seekstorm.com/blog/query-auto-completion-(QAC)/#sliding-window-completion-expansion): if a query with >=2 terms returns less than max_completion_entries, but a completion with 3 terms is returned, it is expanded with more query terms.  
  Previously, only the last incomplete term of a query was completed, now the completion is expanded early to look one more term ahead. The intended full query is reached earlier, saving even more time.  
  Previously: `united states ol` -> `united states olympic`  
  Now:        `united states ol` -> `united states olympic`, `united states olympic trials`, `united states olympic curling`, `united states olympic basketball`, `united states olympic committee`

## [1.2.4] - 2026-01-15

### Added

- New `SpellingCorrection.count_threshold`: The minimum frequency count per index for dictionary words to be eligible for spelling correction can now be set by the user for more control over the dictionary generation.
  If count_threshold is too high, some correct words might be missed from the dictionary and deemed misspelled, 
  if count_threshold too low, some misspelled words from the corpus might be considered correct and added to the dictionary.
  Dictionary terms eligible for spelling correction (frequency count >= count_threshold) consume much more RAM, than the candidates (frequency count < count_threshold), 
  but the terms below count_threshold will be included in dictionary.csv too. 

### Improved

- Better auto-generated dictionary for spelling correction
  - `SpellingCorrection.max_dictionary_entries` now limits the number of words in the dictionary with a frequency count >= count_threshold (previously including words with a frequency count < count_threshold).  
  - For spelling correction, numbers are now always ignored and not added to the dictionary. The are always deemed correct during spelling correction.
  - For spelling correction, internal count_threshold per level removed, to allow uniform distributed terms to reach the dictionary.
  - For spelling correction, internal count_threshold per doc decreased from 2 to 1, allowing to derive terms when only a single, short field is enabled with `SchemaField.dictionary_source`.

## [1.2.3] - 2026-01-11

### Changed

- Updated [OpenAPI definition](https://github.com/SeekStorm/SeekStorm/tree/main/src/seekstorm_server/openapi) files.

## [1.2.2] - 2026-01-11

### Changed

- Updated [OpenAPI definition](https://github.com/SeekStorm/SeekStorm/tree/main/src/seekstorm_server/openapi) files.

## [1.2.1] - 2026-01-11

### Added

- Completion of spelling corrected query.

### Changed

- Highlighting of completions in dropdown reversed. Now the part the user didn't type will be highlighted, while the part they typed remains plain.
- Font size of input and completion dropdown are now identical.

## [1.2.0] - 2026-01-09

### Added

- Typo-tolerant Query Auto-Completion (QAC) and Instant Search: see [blog post](https://seekstorm.com/blog/query-auto-completion-(QAC)/).
  - The completions are automatically derived in real-time from indexed documents, not from a query log:
    - works, even if no query log is available, especially for domain-specific, newly created indices or few users.
    - works for new or domain-specific terms.
    - allows out-of-the-box domain specific suggestions
    - prevents inconsistencies between completions and index content.  
      Query logs contains invalid queries: because its sourced from a different index or because users don't know the content of your index.
    - Works for the long tail of queries, that never made it to a log.
    - SchemaField.completion_source : if both indexed=true and completion_source=true then the n-grams (unigrams, bigrams, trigrams) from this field are added to the auto-completion list.
    - SchemaField.dictionary_source : if both indexed=true and dictionary_source=true then the terms from this field are added to dictionary to the spelling correction dictionary.
    - create_index QueryCompletion    max_completion_entries: Maximum number of completion entries to generate during indexing
    - create_index SpellingCorrection max_dictionary_entries: Maximum number of dictionary entries to generate during indexing
    - If `SchemaField.completion_source=false` for all fields, then a manually generated completion list can be used: {index_path}/completions.csv
    - If `SchemaField.dictionary_source=false` for all fields, then a manually generated dictionary can be used: {index_path}/dictionary.csv
  - Completion prevents spelling errors and saves time.
  - Language-, content- and domain independent.
  - Additionally allows to use hand crafted completion files.
  - Ghosting: highlighting the suggested text within the search box in the UI
  - QueryRewriting::SearchOnly/SearchSuggest/SearchCorrect/SuggestOnly.complete : enable query completions in addition to spelling corrections
  - The embedded Web UI of the SeekStorm server now supports query auto-correction, query auto-completion, and instant search.
  - Queries with spelling mistakes are marked with a wavy red underline. You get a "did you mean"-like choice to search for the corrected or the original query.
  - For a demo of the Query Auto-Completion (QAC) see [Build a Wikipedia search engine with the SeekStorm server](https://github.com/SeekStorm/SeekStorm?tab=readme-ov-file#build-a-wikipedia-search-engine-with-the-seekstorm-server).

### Fixed

- Fixed paging (offset>0) for search in sharded index.
- When query spelling correction/completion is enabled (`QueryRewriting::SearchSuggest/SearchRewrite/SuggestOnly`) it now supports/preserves phrases "",  
  but query spelling correction/completion is automatically disabled if +- operators are used, or if a opening quote is used after the first term, or if a closing quote is used before the last term.
- In the Web UI query spelling corrected queries were not used when switching to next or previous page. Fixed!
- If in index schema a field is set to "longest"=true, but "indexed"=false, then fallback to auto-detection of longest field.  

### Changed

- QueryRewriting::SearchCorrect changed to QueryRewriting::SearchRewrite 
- Moved index_arc.close() from commit.rs to index.rs
- symspell_rs dependency replaced with symspell_complete_rs

## [1.1.3] - 2025-12-03

### Added

- hello endpoint added to seekstorm server: http://127.0.0.1/api/v1/hello -> returns "SeekStorm server 1.1.3"

### Fixed

- seekstorm server commandline disabled if no terminal/tti (docker parameter -ti) detected. Fixes #39 .

## [1.1.2] - 2025-11-30

### Fixed

- normalisation/folding of ligatures and roman numerals fixed.

## [1.1.1] - 2025-11-30

### Fixed

- If TokenizerType::UnicodeAlphanumericFolded is selected, then diacritics, ligatures, and accents in the query string are now folded prior to spelling correction.
- Examples for query spelling correction added to README.md (in create_index and search).
- Examples for specifying Boolean queries via query operators and query type have been added to README.md.
- Query operators added to library documentation.
- Limit the size of the min-heap per shard to s=cmp::min(offset+length, shard.indexed_doc_count).  
  This prevents an out-of-memory error if the query parameter length is set to usize::MAX, while the actual query results would still fit in memory (see issue #15).

## [1.1.0] - 2025-11-27

### Added

- Added query spelling correction / typo-tolerant search / fuzzy queries by integrating [SymSpell](https://github.com/wolfgarbe/symspell_rs), both to SeekStorm library and SeekStorm server REST API.
  - New `create_index`, `IndexMetaObject` parameter property: `spelling_correction: Option<SpellingCorrection>`: 
    - enables automatic incremental creation of the Symspell dictionary during the indexing of documents.
  - New `search` parameter: `query_rewriting: QueryRewriting`: Enables query rewriting features such as spelling correction and suggestions.
    - `SearchOnly`: Query rewriting disabled, returs query results for query as-is, returns no suggestions for misspelled query terms.
    - `SearchSuggest`: Query rewriting disabled, returns query results for spelling original query string, returns suggestions for misspelled query terms.
    - `SearchCorrect`: Query rewriting enabled, returns query results for spelling corrected query string, returns suggestions for misspelled query terms.
    - `SuggestOnly`: Query rewriting disabled, returns no query results, only suggestions for misspelled query terms.
  - The spelling correction of multi-term query strings handles three cases:
    1. mistakenly inserted space into a correct term led to two incorrect terms: `hels inki` -> `helsinki`
    2. mistakenly omitted space between two correct terms led to one incorrect combined term: `modernart` -> `modern art`
    3. multiple independent input terms with/without spelling errors: `cinese indastrialication` -> `chinese industrialization`

### Changed

- lazy_static! replaced with LazyLock.
- Improvements regarding issue #15 (library documentation):
  - Documentation tests (doctest) enabled and code examples fixed.
  - README.md and FACETED_SEARCH.md included in documentation tests (doctest) to ensure that code examples are always correct and up-to-date.

### Fixed

- PR #52 fixes compile on macOS.

## [1.0.0] - 2025-10-22

### Improved

- 5x faster indexing speed with sharded index: lock-free concurrent indexing with document paritioned index shards (enables 100% processor cores saturation).
- 4x shorter query latency with intra-query concurrency.
- Faster index loading.
- Faster clear_index.
- Benchmarks updated.

### Added

- index.indexed_doc_count()
- index.committed_doc_count()
- index.uncommitted_doc_count()
- SchemaField has now `longest` property. This allows to annotate (manually set) the longest field in schema.  
  Otherwise the longest field will be automatically detected in first index_document.
  Setting/detecting the longest field ensures efficient index encoding.

### Changed

- The index is now organized in document paritioned shards, allowing lock-free, concurrent index_document() threads distributed over shards.
- New create_index parameter `force_shard_number`: allows to set the number of shards. If None, then the number of physical processor cores is used.
- Incompatible index format (INDEX_FORMAT_VERSION_MAJOR changed).
- Errror message in console when loading index with incompatible index format at server start.
- no re-initialization on every commit: strip0.positions_compressed = vec![0; MAX_POSITIONS_PER_TERM * 2];
- segment.segment = AHashMap::with_capacity(500);
- multithreading within index_document() removed.
- Index.index_option references to parent index from shards.
- open_index error handling refactored.

- fn create_index() -> Index changed to async fn create_index() -> IndexArc
- index.close_index (sync) -> index_arc.close().await (async).
- index_arc.close() disconnects index_file_mmap from index_file, otherwise we cannot reuse the file (e.g. with open_index) when the program is still running.
- unit tests fixed for multi-sharded index.
- get_document changed from sync to async.
- clear_index() from sync to async.
- get_file changed from sync to async.
- get_facet_value from sync to async.

## [0.14.1] - 2025-10-12

### Improved

- Faster tokenizer and indexing.

## [0.14.0] - 2025-09-12

### Improved

- Maximum cardinality of distinct string facet values increased from 65_535 (16 bit) to 4_294_967_295 (32 bit). 
  - FieldType::String32 and FieldType::StringSet32 added, that allow a cardinality of 4_294_967_295 (32 bit) distinct string facet values,  
    while FieldType::String and FieldType::StringSet were renamed to FieldType::String16 and FieldType::StringSet16 that allow only a cardinality of 65_535 (16 bit) distinct string facet values, but are space-saving. 
  - QueryFacet::String32 and QueryFacet::StringSet32 added, that allow a cardinality of 4_294_967_295 (32 bit) distinct string facet values,  
    while QueryFacet::String and QueryFacet::StringSet were renamed to QueryFacet::String16 and QueryFacet::StringSet16 that allow only a cardinality of 65_535 (16 bit) distinct string facet values, but are space-saving. 
  - FacetFilter::String32 and FacetFilter::StringSet32 added, FacetFilter::String and FacetFilter::StringSet renamed to FacetFilter::String16 and FacetFilter::StringSet16.  
  - FilterSparse::String32 and FilterSparse::StringSet32 added, FilterSparse::String and FilterSparse::StringSet renamed to FilterSparse::String16 and FilterSparse::StringSet16

### Changed

- Index format changed (INDEX_FORMAT_VERSION_MAJOR changed).

## [0.13.3] - 2025-08-26

### Fixed

- hash32 fixed for platforms without aes or sse2.

## [0.13.2] - 2025-08-25

### Added

- rustdocflags added in config.toml and cargo.toml

## [0.13.1] - 2025-08-23

### Improved

- Faster and complete topk results for union queries > 8 terms by using MAXSCORE.

### Fixed

- Required target_features for using gxhash fixed.

## [0.13.0] - 2025-08-08

### Added

- N-gram indexing: N-grams are indexed in addition to single terms, for faster phrase search, at the cost of higher index size.
  - N-grams not as parts of terms, but as combination of consecutive terms. See [NGRAM_SEARCH.md](https://github.com/SeekStorm/SeekStorm/blob/main/NGRAM_SEARCH.md).  
  - N-Gram indexing improves **phrase** query latency on average by factor **2.14 (114%)**, maximum tail latency by factor **7.51 (651%)**, and some phrase queries up to **3 orders of magnitude**.
  - Allows to enable a combination of different types of N-gram indexing: see NgramSet  
    - SingleTerm 
    - NgramFF  : frequent frequent
    - NgramFR  : frequent rare
    - NgramRF  : rare frequent
    - NgramFFF : frequent frequent frequent
    - NgramRFF : rare frequent frequent
    - NgramFFR : frequent frequent rare
    - NgramFRF : frequent rare frequent
  - Previously N-gram indexing was not configurable, but always set to the equivalent of NgramFF.
  - IndexMetaObject.ngram_indexing property added, used in create_index library method. 
  - CreateIndexRequest ngram_indexing property added, used in create_index REST API endpoint.
  - Ngram indexing only effects phrase search.
  - BM25 scores (SimilarityType::Bm25f) are almost identical for both ngram and single term indexing. There are only small differences for phrase search resulting from  
    normalization (32bit->8bit->32bit lossy logarithmic compression/decompression) that is used for posting_count_ngram1/2/3, but not for single term posting_counts.
  - Default ngram_indexing: NgramSet::NgramFF as u8 | NgramSet::NgramFFF as u8,

### Improved

- MAX_QUERY_TERM_NUMBER increased from 10 to 100.
- 2-term union count latency improved.
- DOCUMENT_LENGTH_COMPRESSION array now pre-calculated algorithmically with byte4_to_int instead of pre-defined values.
- faster document length compression with int_to_byte4 instead of norm_frequency (binary search in DOCUMENT_LENGTH_COMPRESSION table).
- int_to_byte4 is used also for compression of n-gram frequent_term positions_count (previously only for doc/field length compression) 
- 256 limit for the maximum number of frequentwords (FrequentwordType::Custom) removed (because frequentword_index is not stored anymore).

### Changed

- Index format changed (INDEX_FORMAT_VERSION_MAJOR changed).
  - Instead of u8 index to frequentword_posting_counts we now store the u8 compressed posting_count both for frequent and rare Ngram terms.
  - AHash replaced with GxHash, which is faster and provides stable hashes across different dependency versions, platforms and hardware. This improves index persistence and portability.
  - NgramType encoded into hash.
  - Ngrams with 3 terms allowed.

- in compress_postinglist posting_count_ngram1/2 are taken from decode_posting_list_counts instead from precalculated frequentword_posting_counts. 
  - update_frequentword_posting_counts removed.
  - precondition for ngrams with rare terms.

### Fixed

- Error in manual commit during intermittent indexing fixed: "Unable to index_file.set_len in commit".
- Realtime search BM25 scoring fixed: posting_counts are now based on the sum of committed and uncommitted documents (previously only uncommitted).
- Realtime search BM25 scoring fixed: now both terms of the ngram are taken into account.

## [0.12.27] - 2025-05-14

### Fixed

- very rare position compression bug fixed.

## [0.12.26] - 2025-05-13

### Fixed

- Put winapi crate behind conditional compilation #[cfg(target_os = "windows")]

## [0.12.25] - 2025-05-12

### Improved

- Faster index_document, commit, clear_index: 
  Increased SEGMENT_KEY_CAPACITY prevents HashMap resizing during indexing.
  vector/hashmap reuse instead of reinitialization.

### Fixed

- Intersection between RLE-RLE and RLE-Bitmap compressed posting lists fixed.

## [0.12.24] - 2025-05-02

### Fixed

- Fixes a 85% performance drop (Windows 11 24H2/Intel hybrid CPUs only) caused by a faulty Windows 11 24H2 update,  
  that changed the task scheduler behavior into under-utilizing the P-Cores over E-cores of Intel hybrid CPUs.
  This is a workaround until Microsoft fixes the issue in a future update.
  The fix solves the issue for the SeekStorm server, if you embedd the SeekStorm library into your own code you have to apply the fix as well.
  See blog post for details: https://seekstorm.com/blog/80-percent-performance-drop/

## [0.12.23] - 2025-04-28

### Added

- Ingestion of files in [CSV](https://en.wikipedia.org/wiki/Comma-separated_values), SSV, TSV, PSV format with `ingest_csv()` method and seekstorm_server command line `ingest`:  
  configurable header, delimiter char, quoting, number of skipped document, number of indexed documents.
- `stop_words` parameter (predefined languages and custom) added to create_index IndexMetaObject:  
  Stop words are not indexed for compact index and faster queries.
- `frequent_words` parameter (predefined languages and custom) added to create_index IndexMetaObject:  
  consecutive frequent words are indexed as n-gram combinations for short posting lists and fast phrase queries.
- TokenizerType `Whitespace` and `WhitespaceLowercase` added.
- `truncate()` and `substring()` utils.

## [0.12.22] - 2025-04-16

### Fixed

- Problem fixed where an intersection in an very small index didn't return results (all_terms_frequent).
- Early termination fixed in single_blockid: did not guarantee most relevant results for filtered single term queries with result type Topk.

## [0.12.21] - 2025-03-27

### Added

- Stemming for 18 languages added: new property `IndexMetaObject.stemmer: StemmerType` 
- Allow to specify the markup tags to insert **before** and **after** each highlighted term. Default is "<b>" "</b>" (by @DanLLC).

### Changed

- Updated [OpenAPI documents](https://github.com/SeekStorm/SeekStorm/tree/main/src/seekstorm_server) directory.

### Fixed

- Fixed read_f32() in utils.rs

## [0.12.20] - 2025-03-05

### Changed

- PDF ingestion via `pdfium` dependency moved behind a new `pdf` feature flag which is enabled by default.  
  You can disable the SeekStorm default features by using `seekstorm = { version = "0.12.19", default-features = false }` in the cargo.toml of your application.  
  This can be useful to reduce the size of your application or if there are dependency version conflicts.
- feature flags documented in README.md

## [0.12.19] - 2025-03-04

### Fixed

- Backward compatibility to indexes created prior v0.12.18 restored.

## [0.12.18] - 2025-03-03

### Fixed

- Fixes intersection_vector16 for target_arch != "x86_64".
- Fixes issue where multiple indices per API key were not correctly reloaded after server restart (IndexMetaObject.id #[serde(skip)] removed).
- Fixes issue #39 with commandline() in server.rs for docker environment without -ti parameter (run interactively with a tty session).

### Changed

- Updated to Rust edition 2024.
- Changed serde_json::from_str(&value.to_string()).unwrap_or(value.to_string()).to_string() -> serde_json::from_value::<String>(value.clone()).unwrap_or(value.to_string())

## [0.12.17] - 2025-02-15

### Fixed

- Fixed issue in clear_index.

## [0.12.16] - 2025-02-14

### Added

- Basic tests added (issue #33): cargo test
- New method current_doc_count() returns the number of indexed documents - deleted documents.

### Fixed

- Fixed issue #32 in clear_index.

## [0.12.15] - 2025-02-12

### Fixed

- Fixed issue #34 - refactoring of http_server (by @gabriel-v)

## [0.12.14] - 2025-02-10

### Fixed

- Fixed issue #36 panic at realtime search
- Fixed a possible issue in clear_index

## [0.12.13] - 2025-02-08

### Improved

- Intersection speed for ResultType::Count improved.

### Fixed

- Fixes issue #31 for queries with query parameter length=0 and ResultType::TopK or ResultType::TopkCount. 
  - If you specify length=0, resultType::TopkCount will automatically downgraded to resultType::Count and return the number of results only, without returning the results itself.
  - If you don't specify the length in the REST API, a default of 10 will be used.

## [0.12.12] - 2025-02-07

### Fixed

- Fixes an issue in clear_index that prevented the facet.json file from being created in commit after clear_index, causing problems after reloading the index. Fixes issue #27.

## [0.12.11] - 2025-02-03

### Fixed

- clear_index fixed. Fixes issue #26 .

## [0.12.10] - 2025-02-01

### Fixed

- Fixed indexing postings with more than 8_192 positions.
- Fixed an issue with Chinese word segmentation, where a hyphen within a string was interpreted as a NOT ('-') operator in front of one of the resulting segmented words.
- Fixed an issue with NOT query terms that are RLE compressed.
- Fixed an issue for union > 8 terms with custom result sorting.

## [0.12.9] - 2025-01-29

### Fixed

- Automatic resize of postings_buffer in index_posting.
- Fixed a subtract with overflow exception when real time search was enabled.
- Fixed exception if > 10 query terms.
- Fixed stack overflow in some long union queries.
- Fixed endless loop while intersecting RLE-compressed posting lists.
- Updated rand from v0.8.5 to v0.9.0.

## [0.12.8] - 2025-01-24

### Fixed

- Removed unsafe std::slice::from_raw_parts to cast arrays of different element types, which caused unaligned data exceptions.

## [0.12.7] - 2025-01-19

### Fixed

- Endless loop while intersecting multiple RLE-compressed posting lists fixed. Fixes issue #21 .

## [0.12.6] - 2025-01-16

### Fixed

- Exception while intersecting multiple RLE-compressed posting lists fixed. Fixes issue #21 .

## [0.12.5] - 2025-01-14

### Fixed

- Endless loop while intersecting multiple RLE-compressed posting lists fixed. Fixes issue #21 .

## [0.12.4] - 2025-01-12

### Fixed

- Fixed a subtract with overflow exception that occurred in debug mode when committing, and the previous commit was < 64k documents. Fixes issue #22 .
- Changed cast_byte_ushort_slice and cast_byte_ulong_slice to either take mutable references and return mutable ones or take immutable references and return immutable ones.
- Added index_file and docstore_file flush in commit.

## [0.12.3] - 2024-12-21

### Added

- Docker file and container added (#17).
- https://hub.docker.com/r/wolfgarbe/seekstorm_server
- `docker run -ti -p "8000:80" wolfgarbe/seekstorm_server:v0.12.3`
- Added a server welcome web page with instructions how to create an API key and index.

### Fixed

- Exception handling if docker is run without the -ti parameter (run interactively with a tty session).

## [0.12.2] - 2024-12-14

### Changed

- hyper crate upgraded from v0.14.31 to v1.5.1

## [0.12.1] - 2024-12-12

### Added

- Delete Documents(s) REST API endpoint now supports deleting all documents in the index (clear index).

### Changed

- REST API documentation improved.
- Library documentation improved.
- All public methods, structs, enums and properties got document comments. 
- Stricter linting: missing_docs, unused_import_braces, trivial_casts, trivial_numeric_casts, unused_qualifications.

## [0.12.0] - 2024-12-11

### Added

- Code first OpenAPI documentation generation added for SeekStorm server REST API. 
- New console command `openapi` to create `openapi.json` and `openapi.yml`.
- Pregenerated [openapi files](https://github.com/SeekStorm/SeekStorm/tree/main/src/seekstorm_server) directory.
- SeekStorm server [REST API online documentation](https://seekstorm.apidocumentation.com/reference).
- Constructor for SchemaField added.

## [0.11.1] - 2024-12-05

### Changed

- In index_document skip tokenizing fields with !schema_field.indexed.
- New property SchemaField.field_id to indicate the field order in the schema map.
- In master.js, the fields in the schema map are now sorted by field_id to preserve the field order of the schema.json.
- In the Web UI, the preview panel is now always using 100% height, independent from the number of results in the result panel.

## [0.11.0] - 2024-11-28

### Added

- New tokenizer UnicodeAlphanumericZH (enable SeekStorm Cargo feature 'zh')
  - Implements Chinese word segmentation to segment continuous Chinese text into tokens for indexing and search.
  - Supports mixed Latin and Chinese texts
  - Supports Chinese sentence boundary chars for KWIC snippets ahd highlighting.
- get_synonyms, set_synonyms and add_synonyms library methods and REST API endpoints added 
  - Updated synonyms only affect subsequently indexed documents.

### Changed

- Commit now waits until all previously started index_posting have finished (multi-threading).

## [0.10.0] - 2024-11-25

### Added

- One-way and multi-way synonym definition per index added
  - Synonyms parameter added to create_index (both library and REST API).
  - Allows to define term synonyms per index.
  - Supports both one-way and multi-way synonyms.
  - Synonym support for result highlighting.
  - Currently only single term synonyms without spaces are supported.
- New server console command `create` to manually create a demo API key (`delete` to delete the demo API key and asociated indices).

## [0.9.0] - 2024-11-18

### Added

- PDF ingestion: Ingest PDF files and directories including sub-directories.  
- Ingest via console or REST API, search via Web UI or REST API.
- Stores original PDF file in index, served via REST API endpoint.
- Embedded PDF viewer in Web UI. 
- Result sorting in Web UI (Score/Date/Price/Distance acending/descending).  
- Numeric facet filter and histogram in Web UI (Date/Price/Distance...).  
- Min/Max numeric facet aggregation (Date/Price/Distance...).

- Library
  - `create_index` now creates a `files` subdirectory in index, to store copies of ingested PDF files.
  - new public method `ingest_pdf`: ingests a given pdf file or all pdf files in a given path, recursively.
  - new public methods `index_pdf_bytes` and `index_pdf_file`
    - converts pdf to text and indexes it
    - extracts title from metatag, or first line of text, or from filename
    - extracts creation date from metatag, or from file creation date (Unix timestamp: the number of seconds since 1 January 1970)
    - copy_file in index_pdf copies all ingested pdf files to "files" subdirectory in index
  - new public method `get_file`: gets a file from the "files" sub-directory in index
  - new FieldType `Timestamp`, identical to I64, but enables an UI to interpret I64 as timestamp without resorting to a specific field name as indicator.
  - new min/max value detection for numeric facet fields.
  - new public method `get_index_facets_minmax` (min/max aggregation values of numerical facet fields).

- Server
  - new REST API endpoint `index_file`: POST api/v1/index/{index_id}/file/{doc_id} 
    calls index_file_api, index_pdf_bytes and indexes the PDF file in the specified api_key and index_id
  - new REST API endpoint `get_file`:   GET  api/v1/index/{index_id}/file/{doc_id}
    calls get_file_api, get_file and returns the PDF file associated with the doc_id in the specified api_key and index_id with "Content-Type", "application/pdf"
  - REST API error messages added
  - Web UI automatically uses one of three options for result preview: 
    - result links to public web URL (e.g. Wikipedia articles) or
    - fields with path to private PDF documents via REST API (e.g. PDF ingestion) or
    - text fields.
  - WEB UI automatically displays both PDF previews (PDF ingestion) and text previews (JSON ingestion) when hovering with the mouse over the result list.
  - WEB UI now with result sort: score/newest/oldest.
  - seekstorm readme updated ([PDF search demo](https://github.com/SeekStorm/SeekStorm/?tab=readme-ov-file#build-a-pdf-search-engine-with-the-seekstorm-server)). 
  - seekstorm_server readme updated ([Console commands](https://github.com/SeekStorm/SeekStorm/blob/main/src/seekstorm_server/README.md#console-commands)).
  - If the server console command `ingest` is used with a single path parameter only, then default demo API key and index_id=0 are used.
  - New [command line parameter](https://github.com/SeekStorm/SeekStorm/tree/main/src/seekstorm_server#command-line-parameters) `ingest_path` to set the default path for data files to ingest with the console command `ingest`, if entered without absolute path/filename.
  - `get_index_stats_api` returns now `facets_minmax` property from `get_index_facets_minmax` (min/max aggregation values of numerical facet fields).
  - `SearchResultObject.facets` changed from `Vec<Facet>` to `HashMap<String,Facet>` (`HashMap<field_name,Vec<facet_label,facet_count>>`)

## [0.8.0] - 2024-10-30

### Added

- Help for server console commands added
- Added a hint of color to console messages
- Preparation for ingest of local files in PDF format (WIP).

### Changed

- TokenizerType::UnicodeAlphanumeric and TokenizerType::UnicodeAlphanumericFolded now allow '+' '-' '#' in middle or end of a term: c++, c#, block-max, top-k

### Fixed

- query_type_default for server REST API and for library fixed
- multifield decoding case fixed: three embedded fields with each a single position
- Checks if path/file exists for ingest console command

## [0.7.6] - 2024-10-25

### Changed

- Set default query_type to Intersection for REST API, if not specified in SearchRequestObject
- Set default similarity_type to Bm25fProximity for REST API, if not specified in CreateIndexRequest
- Set default tokenizer_type to UnicodeAlphanumeric for REST API, if not specified in CreateIndexRequest

## [0.7.5] - 2024-10-24

### Fixed

- Indexing of documents with > 2 fields fixed

## [0.7.4] - 2024-10-22

### Fixed

- Search with more than 2 indexed fields fixed

## [0.7.3] - 2024-10-18

### Fixed

- Fixed BM25 component precalculation for get_bm25f_multiterm_multifield

## [0.7.2] - 2024-10-18

### Fixed

- Multi-platform build fixed

## [0.7.1] - 2024-10-18

### Fixed

- Parameters of intersection_vector16 method fixed for aarch64 build

## [0.7.0] - 2024-10-11

### Added

- The SeekStorm server now allows to ingest local data files in [JSON](https://en.wikipedia.org/wiki/JSON), [Newline-delimited JSON](https://github.com/ndjson/ndjson-spec) (ndjson), and [Concatenated JSON](https://en.wikipedia.org/wiki/JSON_streaming) format via console `ingest [data_filename] [api_key] [index_id]` command.  
  The document ingestion is streamed without loading the whole document vector into memory to allow for unlimited file size while keeping RAM consumption low.
- ingest_json() is also available as public method in the SeekStorm library.
- The [Embedded web UI](https://github.com/SeekStorm/SeekStorm/blob/main/src/seekstorm_server#open-embedded-web-ui-in-browser) of SeekStorm multi-tenancy server now allows to search and display results from any index in your web browser without coding.  
  The field names to display in the web UI can be automatically detected or pre-defined. 
- seekstorm_server readme updated ([src/seekstorm_server/README.md](https://github.com/SeekStorm/SeekStorm/blob/main/src/seekstorm_server/README.md#command-line-parameters)).
- Optionally specify the default query type (Union/Intersection) via REST API (Intersection is default if not specified).

### Changed

- jQuery v3.3.1 updated to v3.7.1 (used in server web UI).

## [0.6.2] - 2024-10-10

### Fixed

- Exception fixed that occurred when intersecting terms with RLE compressed posting list [(#5)](https://github.com/SeekStorm/SeekStorm/issues/5). 

## [0.6.1] - 2024-10-05

### Fixed

- Exception fixed that occurred when intersecting more than two terms, including two terms with RLE compressed posting list [(#5)](https://github.com/SeekStorm/SeekStorm/issues/5). 
- Exception fixed that occurred when searching terms with 65.536 postings per block. The fix requires reindexing if your index has been affected!

## [0.6.0] - 2024-09-30

### Added

- Range query facets for Point field type added: Calculating the distance between a specified facet field of type Point and a base Point, in kilometers or miles,  
  using Euclidian distance (Pythagoras theorem) with Equirectangular approximation. The distance ranges are equivalent to concentric circles of different radius around the base point.
  The numbers of matching results that fall into the defined range query facet buckets are counted and returned in the ResultObject facets property.

### Changed

- Filtering of facet field type Point changed from distance to distance range, to make behaviour equivalent to the other numerical field types.

### Fixed

- Search query_facets, facets_filter, result_sort parameter documentation fixed.

## [0.5.0] - 2024-09-25

### Added

- **New Unicode character folding/normalization tokenizer** (diacritics, accents, umlauts, bold, italic, full-width ...)  
  **'TokenizerType::UnicodeAlphanumericFolded'** and method **fold_diacritics_accents_zalgo_umlaut()** 
  convert text with **diacritics, accents, zalgo text, umlaut, bold, italic, full-width UTF-8 characters** into its basic representation.  
  Unicode UTF-8 has made life so much easier compared to the old code pages, but its endless possibilities also pose challenges in parsing and indexing.  
  The challenge is that the same basic letter might be represented by different UTF8 characters if they contain diacritics, accents, or are bold, italic, or full-width.  
  Sometimes, users can't search because the keyboard doesn't have these letters or they don't know how to enter, or they even don't know what that letter looks like.  
  Sometimes the document to be ingested is already written without diacritics for the same reasons.  
  We don't want to search for every variant separately, most often we even don't know that they exist in the index.  
  We want to have all results, for every variant, no matter which variant is entered in the query, 
  e.g. for indexing LinkedIn posts that make use of external bold/italic formatters or for indexing documents in accented languages.  
  It is important that the search engine supports the character folding rather than external preprocessing, as we want to have both:  
  **enter the query in any character form**, **receive all results independent from their character form**, but **have them returned in their original, unaltered characters**.
- **New apostroph handling** in **'TokenizerType::UnicodeAlphanumericFolded'** prevents that short meaningless term parts preceding or following the apostroph get indexed (e.g. "s" in "someone's") or become part of the query.

## [0.4.0] - 2024-09-20

### Added

- **Sorting of results by any facet field** stated in the result_sort search parameter, ascending or descending.  
  Multiple sort fields are combined by "sort by, then sort by" ("tie-breaking"-algorithm).  
  After all sort fields are considered, the results are sorted by BM25 score as last clause.  
  If no sort fields are stated, then the results are just sorted by BM25 score.
  Currently, sorting by fields is more expensive, as it prevents WAND search acceleration.

- **Geo proximity search**
  - New field type Point: array of 2 * f64 coordinate values (longitude and latitude) as defined in https://geojson.org.  
    Internally encoded into a single 64 bit Morton code for efficient range queries.  
    get_facet_value decodes Morton code back to Point.  
  - New public methods: encode_morton_2_d(point:&Point)->u64, decode_morton_2_d(code: u64)->Point,  
    euclidian_distance(point1: &Point, point2: &Point, unit: &DistanceUnit)->f64,  
    point_distance_to_morton_range(point: &Point,distance: f64,unit: &DistanceUnit)-> Range<u64>  
  - New property ResultSort.base that allows to specify a query base value (e.g. of type Point for current location coordinate) during search.  
    Then results won't be ordered by the field values but by the distance between the field value and query base value, e.g. for geo proximity search.
  - New parameter distance_fields: &Vec<DistanceField> for the get_document method allows to insert distance fields into result documents,  
    calculating the distance between a specified facet field of type Point and a base Point, in kilometers or miles,  
    using Euclidian distance (Pythagoras theorem) with Equirectangular approximation.
  - SearchRequestObject in query_index_api and GetDocumentRequest in get_document_api (server REST API) have a new property distance_fields: Vec<DistanceField>.

- **get_facet_value()** : Returns value from facet field for a doc_id even if schema stored=false (field not stored in document JSON).  
  Facet fields are more compact than fields stored in document JSON.
  Facet fields are faster because no document loading, decompression and JSON decoding is required.  
  Facet fields are always memory mapped, internally always stored with fixed byte length layout.
  Facet fields are instantly updatable without re-indexing the whole document.

## [0.3.0] - 2024-08-26

### Added

- Multi-value string facets added (FieldType::StringSet)

### Improved

- get_index_string_facets refactored

### Fixed

- facet_filter field not found exception handling

## [0.2.0] - 2024-08-21

### Added

- String & Numeric Range Facets implemented: Counting and filtering of matching results.
- Supports u8, u16, u32, u64, i8, i16, i32, i64, f32, f64, String types for facet.
- Numeric RangeType CountAboveRange/CountBelowRange/CountWithinRange implemented.
- Schema has a new field property: "field_facet":true (default=false).
- Index has a new get_index_string_facets method: returns a list of facet fields, each with field name and a list of unique values and their count (number of times a specific value appears in the whole index).
- The search ResultObject now has a facets property. Returns index facets (value appears in the whole index) if querystring.is_empty, otherwise query facets (values appear in docs that match the query).
- [FACETED_SEARCH.md](https://github.com/SeekStorm/SeekStorm/blob/main/FACETED_SEARCH.md) : Introduction to faceted search

### Improved

- BM25 component precalculation.
- Query performance improved.
- Documentation improved.
- ARCHITECTURE.md updated.

### Fixed

- Result count for unions fixed if the index contained deleted documents.

### Changed

- Schema (breaking change: properties renamed)

## [0.1.18] - 2024-07-30

### Added

- delete_document, delete_documents, delete_documents_by_query, update_document, update_documents implemented, both for library and server REST API (single docid/document and vector of docid/document)
- Query index REST API now returns also _id and _score fields for each result
- Documentation updated
- test_api.rest updated
- SearchRequestObject contains result_type parameter (Count, Topk, TopkCount)

### Fixed

- Fixed count_total for realtime search with field filters

## [0.1.17] - 2024-07-18

### Changed

- "detect longest field id" only if index_mut.indexed_field_vec.len()>1
- ResultListObject.result_count_estimated (count) removed
- ResultListObject.result_count_total i64 -> usize; serde rename countEvaluated removed
- count_evaluated renamed to count_total in master.js and api_endpoints.rs
- early termination invoked earlier in intersection_blockid
- sort_by -> sort_unstable_by
- Normal intersection with galloping when SIMD not supported for the architecture.

## [0.1.16] - 2024-07-16

### Added

- Add support for processor architectures other than x86 (i.e. Apple Silicon) (#1)

## [0.1.15] - 2024-06-14

### Improved

- Query performance improved.
- Documentation improved.
- New mute parameter for open_index and create_index: prevents emitting of status messages, e.g. when using pipes. 

### Changed

- commit changed from Index/sync to IndexArc/async

## [0.1.14] - 2024-06-12

### Fixed

- Fix corruption of a committed document that could occur under specific conditions.

## [0.1.13] - 2024-06-03

### Fixed

- Intermittent indexing with multiple commits of incomplete levels (< 65_536 documents) fixed
- get_document of uncommitted docs with a docid within the 64k range of an already committed incomplete level fixed
- Result count for searches that both include results from uncommitted and committed documents fixed
- Server handles empty index directories (manually deleted files) gracefully

### Improved

- Index compression ratio improved

## [0.1.12] - 2024-03-25

### Fixed

- Indexing (field_indexed:true) and highlighting (field_stored:true, highlights:... ) number fields (e.g. field_type="I64") fixed

### Changed

- REST API examples in test_api.rest updated

## [0.1.11] - 2024-03-24

### Added

- get_document REST API endpoint with highlights and fields parameter implemented

### Changed

- REST API examples in test_api.rest updated
- Increased REST API robustness
- Server documentation for REST API endpoints improved (readme + doc)
- REST API query index via GET now supports alternatively url query parameter (only query,offst,lengh,realtime) or JSON request object (all parameters)

## [0.1.10] - 2024-03-21

### Fixed

- Realtime search fixed
- REST API examples fixed

## [0.1.9] - 2024-03-20

### Added

- Highlighter parameter added to get_document.
highlighter generates fragments (snippets, summaries) from each specified field to provide a "keyword in context" (KWIC) functionality.
With highlight_markup the matching query terms within the fragments can be highlighted with HTML markup.
- Fields parameter added to get_document.
fields allows to specify at query time which stored fields to return 

### Fixed

- Server REST API exception handling fixed
- REST API examples fixed

### Changed

- More verbose REST API status message
- Documentation updated

### Removed
