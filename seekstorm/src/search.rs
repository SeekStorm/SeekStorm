use crate::INDEX_RUNTIME;
use crate::geo_search::{decode_morton_2_d, point_distance_to_morton_range};
use crate::highlighter::{Highlight, highlighter};
pub use crate::index::DistanceUnit;
use crate::index::{
    DOCUMENT_LENGTH_COMPRESSION, DistanceField, Document, Facet, FieldType, IS_SYSTEM_LE,
    NgramType, ResultFacet, Shard, ShardArc,
};
use crate::iterator::{search_iterator_index, search_iterator_shard};
use crate::min_heap::{Result, result_ordering_root};
use crate::oplog::{self, IndexRole, ManifestQuery};
use crate::remote_fanout::{
    FanoutSource, ShardCandidate, decode_bloom, plan_fanout, plan_from_cache,
};
use crate::tokenizer::{tokenizer, tokenizer_lite};
use crate::union::{union_docid_2, union_docid_3};
use crate::utils::{
    decode_bytes_from_base64_string, read_f32, read_f64, read_i8, read_i16, read_i32, read_i64,
    read_u8, read_u16, read_u32, read_u64,
};
#[cfg(feature = "vb")]
use crate::vector::ResultSource;
use crate::vector::{
    Embedding, Inference, Precision, Quantization, SearchVectorShard, embedding_from_bytes_be,
};
use crate::vector_similarity::{
    AnnMode, QuantizedVector, VectorSimilarity, normalize_f32, normalize_f32_simd,
    quantize_f32_to_i8, quantize_f32_to_i8_simd,
};
use crate::{
    index::{
        AccessType, BlockObjectIndex, DUMMY_VEC, DUMMY_VEC_8, Index, IndexArc, LexicalSimilarity,
        MAX_POSITIONS_PER_TERM, NonUniquePostingListObjectQuery, NonUniqueTermObject,
        PostingListObjectIndex, PostingListObjectQuery, QueueObject, SPEEDUP_FLAG, SegmentIndex,
        TermObject, get_max_score,
    },
    intersection::intersection_blockid,
    min_heap::MinHeap,
    single::single_blockid,
    union::union_blockid,
};

use ahash::{AHashMap, AHashSet};
use itertools::Itertools;
use num::FromPrimitive;
use serde::{Deserialize, Serialize};
use smallvec::SmallVec;
use std::collections::HashSet;
use std::mem::discriminant;
use std::ops::Range;
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};
use std::{cmp, mem};
use utoipa::ToSchema;

use symspell_complete_rs::Suggestion;

/// Query vector for semantic search.
/// JSON string = base64-encoded vector, JSON array = numeric values.
/// The element type (f32 or i8) is taken from the index's vector field definition at search time.
#[derive(Clone, Debug, Serialize, Deserialize, ToSchema)]
#[serde(untagged)]
pub enum QueryVector {
    /// Base64-encoded raw vector bytes.
    Base64(String),
    /// Vector as array of numbers.
    VecF32(Vec<f32>),
    /// Already typed embedding F32 or I8 (library only):
    #[serde(skip)]
    #[schema(skip)]
    Embedding(Embedding),
}

impl QueryVector {
    pub(crate) fn into_embedding(
        self,
        precision: Precision,
        dimensions: usize,
    ) -> Option<Embedding> {
        match (self, precision) {
            (QueryVector::VecF32(vector), Precision::F32) if vector.len() == dimensions => {
                Some(Embedding::F32(vector))
            }

            (QueryVector::VecF32(vector), Precision::I8) if vector.len() == dimensions => {
                let mut out = Vec::with_capacity(vector.len());
                for x in vector {
                    out.push(x as i8);
                }
                Some(Embedding::I8(out))
            }

            (QueryVector::Base64(string_base64), _) => {
                if let Ok(bytes) = decode_bytes_from_base64_string(&string_base64) {
                    embedding_from_bytes_be(&bytes, precision, dimensions, *IS_SYSTEM_LE)
                } else {
                    None
                }
            }

            (QueryVector::Embedding(embedding), _) => {
                let valid = match (&embedding, precision) {
                    (Embedding::F32(vector), Precision::F32) => vector.len() == dimensions,
                    (Embedding::I8(vector), Precision::I8) => vector.len() == dimensions,
                    _ => false,
                };
                valid.then_some(embedding)
            }

            _ => None,
        }
    }
}

impl From<Vec<f32>> for QueryVector {
    fn from(v: Vec<f32>) -> Self {
        QueryVector::Embedding(Embedding::F32(v))
    }
}

impl From<Vec<i8>> for QueryVector {
    fn from(v: Vec<i8>) -> Self {
        QueryVector::Embedding(Embedding::I8(v))
    }
}

impl From<String> for QueryVector {
    fn from(s: String) -> Self {
        QueryVector::Base64(s)
    }
}

impl From<&str> for QueryVector {
    fn from(s: &str) -> Self {
        QueryVector::Base64(s.to_owned())
    }
}

impl From<Embedding> for QueryVector {
    fn from(e: Embedding) -> Self {
        QueryVector::Embedding(e)
    }
}

/// Options for document retrieval
#[derive(Deserialize, Serialize, Clone, ToSchema, Debug, Default)]
pub struct DocumentOption {
    /// Specify names of fields to return in the search results, where SchemaField.store is set at index time. If empty then all stored fields are returned.
    #[serde(default)]
    pub fields: Vec<String>,
    /// Specify distance fields to derive at query time and return in the search results.
    #[serde(default)]
    pub distance_fields: Vec<DistanceField>,
    /// Specify field names where to create keyword-in-context fragments and highlight query terms.
    #[serde(default)]
    pub highlights: Vec<Highlight>,
}

/// Search request object
#[derive(Deserialize, Serialize, Clone, ToSchema, Debug)]
#[serde(default)]
pub struct SearchRequest<'a> {
    /// Query string
    ///
    /// The following query operators are recognized and overwrite the `query_type_default` setting:
    /// - **|** (Union, OR, disjunction, SHOULD, optional),
    /// - **+** (Intersection, AND, conjunction, MUST, required, mandatory),
    /// - **""** (Phrase, exact match),
    /// - **-** (Not, MUST_NOT, exclude),
    #[serde(alias = "query")]
    pub query_string: &'a str,
    /// Optional query vector: If None, then the query vector is derived from the query string using the specified model.
    /// If Some, then the query vector is used for semantic search and the query string is only used for lexical search and highlighting.
    pub query_vector: Option<QueryVector>,
    #[schema(default = false, example = false)]
    /// Enable empty query: if true, an empty query string iterates through all indexed documents, supporting the query parameters: offset, length, query_facets, facet_filter, result_sort,
    /// otherwise an empty query string returns no results.
    /// Typical use cases include index browsing, index export, conversion, analytics, audits, and inspection.
    pub enable_empty_query: bool,
    #[schema(minimum = 0, default = 0, example = 0)]
    /// Offset of search results to return.
    pub offset: usize,
    /// Number of search results to return.
    /// With length=0, resultType::TopkCount will be automatically downgraded to resultType::Count, returning the number of results only, without returning the results itself.
    #[schema(minimum = 1, default = 10, example = 10)]
    pub length: usize,
    /// Specify the type of search results to return: Count, Topk, TopkCount.
    /// Facets are only returned for Count and TopkCount, because Topk only returns the top-k results and does no exhaustive counting.
    pub result_type: ResultType,
    /// True real-time search: include indexed, but uncommitted documents into search results.
    #[serde(alias = "realtime")]
    pub include_uncommitted: bool,
    /// Specify field names where to search at query time, whereas SchemaField.indexed is set at index time. If empty then all indexed fields are searched.
    /// Field filters are active *during* vector and lexical search.
    #[schema(example = json!(["title"]))]
    pub field_filter: Vec<String>,
    /// Facets to return with search results: Must be set if facets should be returned in [`SearchResult`]. If empty then no facets are returned.
    /// Facets are only enabled on facet fields that are defined in schema at create_index!
    /// Query facets are active *during* vector and lexical search.
    /// Facet fields are only collected, counted and returned for ResultType::Count and ResultType::TopkCount, but not for ResultType::Topk.
    /// The prefix property of a QueryFacet allows at query time to filter the returned facet values to those matching a given prefix, if there are too many distinct values per facet field.
    /// The length property of a QueryFacet allows at query time limiting the number of returned distinct values per facet field, if there are too many distinct values.  The QueryFacet can be used to improve the usability in an UI.
    /// If the length property of a QueryFacet is set to 0 then no facet values for that facet are collected, counted and returned at query time. That decreases the query latency significantly.
    /// The facet values are sorted by the frequency of the appearance of the value within the indexed documents matching the query in descending order.
    /// Examples:
    /// ```rust ,no_run
    /// use seekstorm::prelude::*;
    /// let query_facets = vec![QueryFacet::String16 {field: "language".into(),prefix: "ger".into(),length: 5},QueryFacet::String16 {field: "brand".into(),prefix: "a".into(),length: 5}];
    /// let query_facets = vec![QueryFacet::U8 {field: "age".into(), range_type: RangeType::CountWithinRange, ranges: vec![("0-20".into(), 0),("20-40".into(), 20), ("40-60".into(), 40),("60-80".into(), 60), ("80-100".into(), 80)]}];
    /// let query_facets = vec![QueryFacet::Point {field: "location".into(),base:vec![38.8951, -77.0364],unit:DistanceUnit::Kilometers,range_type: RangeType::CountWithinRange,ranges: vec![ ("0-200".into(), 0.0),("200-400".into(), 200.0), ("400-600".into(), 400.0), ("600-800".into(), 600.0), ("800-1000".into(), 800.0)]}];
    /// ```
    pub query_facets: Vec<QueryFacet>,
    /// Facet filters to filter search results by facet values: if empty then no facet filters are applied. Facet filters are only enabled on facet fields that are defined in schema at create_index!
    /// Search results are filtered to documents matching specific string values or numerical ranges in the facet fields. If set to Vec::new() then result are not facet filtered.
    /// Facet filters are active *during* vector and lexical search.
    /// The filter parameter filters the returned results to those documents both matching the query AND matching for all (boolean AND) stated facet filter fields at least one (boolean OR) of the stated values.
    /// If the query is changed and/or the facet filter is changed then both search results and facet counts are changed:
    /// the query facets are counted over all documents matching the query and the facet filter.
    ///   Examples:
    /// ```rust ,no_run
    /// use seekstorm::prelude::*;
    /// let facet_filter=vec![FacetFilter::String16{field:"language".into(),filter:vec!["german".into()]},FacetFilter::String16{field:"brand".into(),filter:vec!["apple".into(),"google".into()]}];
    /// let facet_filter=vec![FacetFilter::U8{field:"age".into(),filter: 21..65}];
    /// let facet_filter = vec![FacetFilter::Point {field: "location".into(),filter: (vec![38.8951, -77.0364], 0.0..1000.0, DistanceUnit::Kilometers)}];
    /// ```
    pub facet_filter: Vec<FacetFilter>,
    /// Sort field and order: Search results are sorted by the specified facet field, either in ascending or descending order.
    /// If no sort field is specified, then the search results are sorted by rank in descending order per default.
    /// Multiple sort fields are combined by a "sort by, then sort by"-method ("tie-breaking"-algorithm).
    /// The results are sorted by the first field, and only for those results where the first field value is identical (tie) the results are sub-sorted by the second field,
    /// until the n-th field value is either not equal or the last field is reached.
    /// A special _score field (BM25x), reflecting how relevant the result is for a given search query (phrase match, match in title etc.) can be combined with any of the other sort fields as primary, secondary or n-th search criterium.
    /// Sort is only enabled on facet fields that are defined in schema at create_index!
    /// Examples:
    /// ```rust ,no_run
    /// use seekstorm::prelude::*;
    /// let result_sort = vec![ResultSort {field: "price".into(), order: SortOrder::Descending, base: FacetValue::None},ResultSort {field: "language".into(), order: SortOrder::Ascending, base: FacetValue::None}];
    /// let result_sort = vec![ResultSort {field: "location".into(),order: SortOrder::Ascending, base: FacetValue::Point(vec![38.8951, -77.0364])}];
    /// ```
    #[schema(example = json!([{"field": "date", "order": "Ascending", "base": "None" }]))]
    pub result_sort: Vec<ResultSort>,
    /// Specify default query type: (default=Union).
    /// Set `query_type_default=QueryType::Intersection` for typical web search engine input box behavior.
    /// The `query_type_default` setting can be overwritten by query operators within the query string (`+` `-` `""`).
    /// The interpretation of operator chars within the query string (set `query_type=QueryType::Union`) allows to specify advanced search operations via a simple search box.
    /// | `query_type_default` | query string      | meaning              |
    /// |----------------------|-------------------|----------------------|
    /// | `Union`              | `red apple`       | OR                   |
    /// | `Intersection`       | `red apple`       | AND                  |
    /// | `Union`              | `+red +apple`     | AND via operators    |
    /// | `Phrase`             | `red apple`       | phrase               |
    /// | `Union`              | `\"red apple\"`   | phrase via operators |
    /// | `Union`              | `apple -red`      | NOT                  |
    /// | `Union`              | `+\"the who\" +uk`| phrase + intersection|
    #[schema(example = QueryType::Intersection)]
    pub query_type_default: QueryType,
    /// Specify query rewriting method for search query correction and completion: (default=SearchOnly).
    /// Enables query rewriting features such as spelling correction and query auto-completion (QAC).
    /// The spelling correction of multi-term query strings handles three cases:
    /// 1. mistakenly inserted space into a correct term led to two incorrect terms: `hels inki` -> `helsinki`
    /// 2. mistakenly omitted space between two correct terms led to one incorrect combined term: `modernart` -> `modern art`
    /// 3. multiple independent input terms with/without spelling errors: `cinese indastrialication` -> `chinese industrialization`
    ///
    /// Query correction/completion supports phrases "", but is disabled, if +- operators are used,  or if a opening quote is used after the first term, or if a closing quote is used before the last term.
    /// See QueryRewriting enum for details.
    /// ⚠️ In addition to setting the query_rewriting parameter per query, the incremental creation of the Symspell dictionary during the indexing of documents has to be enabled via the create_index parameter `index_config.spelling_correction`.
    ///  
    /// Facets:
    /// If query_string is empty and enable_empty_query is false, then no query is executed and index facets (collected at index time) are returned.
    /// Otherwise query facets (collected at query time) are returned, counted over the documents matching the query and the facet filter.
    ///
    /// Facets are defined in 3 different places:
    /// - the facet fields are defined in schema at create_index,
    /// - the facet field values are set in index_document at index time,
    /// - the query_facets/facet_filter search parameters are specified at query time.
    ///
    /// Facets are then returned in [`SearchResult`].
    #[schema(example = QueryRewriting::SearchOnly)]
    pub query_rewriting: QueryRewriting,
    /// Specify search mode: (default=Lexical).
    #[schema(example = SearchMode::Lexical)]
    pub search_mode: SearchMode,
    /// Specify options for returning documents in the search results.
    /// If None, no documents are returned.
    /// If Some, the specified options are used to control which fields, distance fields, and highlights are returned.
    /// If you just want to return the full documents with all stored fields, without highlighting or distance fields, you can set this to `return_documents: Some(Default::default()),`
    /// ⚠️ Benchmarking: Usually set `return_document` to `None` when benchmarking.
    /// The document ID and score of the top-k hits, as well as the result counts, are still returned,
    /// but the full documents are not loaded, decompressed, and deserialized.
    /// Returning documents directly from a search request adds latency,
    /// so setting `return_document` to `None` allows for a fair comparison with libraries that don't offer that convenience.
    #[serde(default = "return_documents_default_api")]
    pub return_documents: Option<DocumentOption>,
}

impl Default for SearchRequest<'_> {
    fn default() -> Self {
        Self {
            query_string: "",
            query_vector: None,
            enable_empty_query: false,
            offset: 0,
            length: 10,
            result_type: ResultType::default(),
            include_uncommitted: false,

            field_filter: Vec::new(),
            query_facets: Vec::new(),
            facet_filter: Vec::new(),
            result_sort: Vec::new(),
            query_type_default: QueryType::Union,
            query_rewriting: QueryRewriting::SearchOnly,
            search_mode: SearchMode::Lexical,

            return_documents: Some(DocumentOption {
                fields: Vec::new(),
                distance_fields: Vec::new(),
                highlights: Vec::new(),
            }),
        }
    }
}

fn return_documents_default_api() -> Option<DocumentOption> {
    Some(DocumentOption {
        fields: Vec::new(),
        distance_fields: Vec::new(),
        highlights: Vec::new(),
    })
}

impl<'a> SearchRequest<'a> {
    /// Create a new `SearchRequest` with the given query string.
    #[must_use]
    pub fn new(query_string: &'a str) -> Self {
        Self {
            query_string,
            ..Default::default()
        }
    }
    /// Set the query vector for the search.
    #[must_use]
    pub fn query_vector(mut self, v: impl Into<QueryVector>) -> Self {
        self.query_vector = Some(v.into());
        self
    }
    /// Set the query vector for the search, using an `Option` (e.g. `Option<Embedding>`).
    #[must_use]
    pub fn query_vector_opt(mut self, v: Option<impl Into<QueryVector>>) -> Self {
        self.query_vector = v.map(Into::into);
        self
    }
    /// Set the offset for the search results.
    #[must_use]
    pub fn offset(mut self, n: usize) -> Self {
        self.offset = n;
        self
    }
    /// Set the number of search results to return.
    #[must_use]
    pub fn length(mut self, n: usize) -> Self {
        self.length = n;
        self
    }
    /// Include uncommitted documents in the search results.
    #[must_use]
    pub fn include_uncommitted(mut self, b: bool) -> Self {
        self.include_uncommitted = b;
        self
    }
    /// Set the field filter for the search.
    #[must_use]
    pub fn field_filter(mut self, f: Vec<String>) -> Self {
        self.field_filter = f;
        self
    }
    /// Set the query facets for the search.
    #[must_use]
    pub fn query_facets(mut self, f: Vec<QueryFacet>) -> Self {
        self.query_facets = f;
        self
    }
    /// Set the facet filter for the search.
    #[must_use]
    pub fn facet_filter(mut self, f: Vec<FacetFilter>) -> Self {
        self.facet_filter = f;
        self
    }
    /// Set the result sort order for the search.
    #[must_use]
    pub fn result_sort(mut self, s: Vec<ResultSort>) -> Self {
        self.result_sort = s;
        self
    }
    /// Set the search mode.
    #[must_use]
    pub fn search_mode(mut self, m: SearchMode) -> Self {
        self.search_mode = m;
        self
    }
    /// Set the default query type.
    #[must_use]
    pub fn query_type_default(mut self, qt: QueryType) -> Self {
        self.query_type_default = qt;
        self
    }

    /// Set the result type for the search.
    #[must_use]
    pub fn result_type(mut self, rt: ResultType) -> Self {
        self.result_type = rt;
        self
    }

    /// Set the query rewriting mode.
    #[must_use]
    pub fn query_rewriting(mut self, qr: QueryRewriting) -> Self {
        self.query_rewriting = qr;
        self
    }

    /// Set the return documents option for the search results.
    #[must_use]
    pub fn return_documents(mut self, rd: Option<DocumentOption>) -> Self {
        self.return_documents = rd;
        self
    }
}

/// Specifies the default QueryType: The following query types are supported:
/// - **Union** (|, OR, disjunction, SHOULD),
/// - **Intersection** (+, AND, conjunction, MUST),
/// - **Phrase** (""),
/// - **Not** (-, MUST_NOT).
///
/// The default QueryType is superseded if the query parser detects that a different query type is specified within the query string (+ - "").
#[derive(Default, PartialEq, Clone, Debug, Serialize, Deserialize, ToSchema)]
pub enum QueryType {
    /// Union (|, OR, disjunction, SHOULD)
    #[default]
    Union = 0,
    /// Intersection (+, AND, conjunction, MUST)
    Intersection = 1,
    /// Phrase ("")
    Phrase = 2,
    /// Not (-)
    Not = 3,
}

/// Specifies the default QueryMode: The following query modes are supported:
#[derive(Default, PartialEq, Clone, Debug, Serialize, Deserialize, ToSchema)]
pub enum SearchMode {
    /// Lexical search mode: Search results are retrieved based on exact matches of query terms with the indexed terms.
    #[default]
    Lexical,
    /// Vector search mode: Search results are retrieved based on the similarity of query vectors with the indexed vectors.
    Vector {
        /// Include only vectors with similarity scores above the specified threshold
        /// For dot product similarity, the similarity threshold should be between 0.0 and 1.0, where higher values indicate higher similarity (identical=1.0).
        /// For Euclidean distance similarity, the similarity threshold should be between 0.0 and infinity, where lower values indicate higher similarity (identical=0.0).
        similarity_threshold: Option<f32>,
        /// Specifies in which clusters to search for ANN results.
        ann_mode: AnnMode,
    },
    /// Hybrid search mode: Search results are retrieved based on a combination of lexical and vector search.
    /// The relevance score of search results is calculated based on RRF (Reciprocal Rank Fusion) of the result positions in lexical and vector search.
    Hybrid {
        /// optional threshold to filter out low similarity scores
        /// For dot product similarity, the similarity threshold should be between 0.0 and 1.0, where higher values indicate higher similarity (identical=1.0).
        /// For Euclidean distance similarity, the similarity threshold should be between 0.0 and infinity, where lower values indicate higher similarity (identical=0.0).
        similarity_threshold: Option<f32>,
        /// Specifies in which clusters to search for ANN results.
        ann_mode: AnnMode,
    },
}

/// Specifies whether query rewriting is enabled or disabled
#[derive(Default, PartialEq, Clone, Debug, Serialize, Deserialize, ToSchema)]
pub enum QueryRewriting {
    /// Query rewriting disabled, returns query results for query as-is, returns no suggestions for corrected or completed query.
    /// No performance overhead for spelling correction and suggestions.
    #[default]
    SearchOnly,
    /// Query rewriting disabled, returns query results for original query string, returns suggestions for corrected or completed query.
    /// Additional latency for spelling suggestions.
    SearchSuggest {
        /// Enable query correction, for queries with query string length >= threshold
        /// A minimum length of 2 is advised to prevent irrelevant suggestions and results.
        correct: Option<usize>,
        /// The edit distance thresholds for suggestions: 1..2 recommended; higher values increase latency and memory consumption.
        distance: usize,
        /// Term length thresholds for each edit distance.
        ///   None:    max_dictionary_edit_distance for all terms lengths
        ///   Some(\[4\]):    max_dictionary_edit_distance for all terms lengths >= 4,
        ///   Some(\[2,8\]):    max_dictionary_edit_distance for all terms lengths >=2, max_dictionary_edit_distance +1 for all terms for lengths>=8
        term_length_threshold: Option<Vec<usize>>,
        /// Enable query completions, for queries with query string length >= threshold, in addition to spelling corrections
        /// A minimum length of 2 is advised to prevent irrelevant suggestions and results.
        complete: Option<usize>,
        /// An option to limit maximum number of returned suggestions.
        length: Option<usize>,
    },
    /// Query rewriting enabled, returns query results for spelling corrected or completed query string (=instant search), returns suggestions for corrected or completed query.
    /// Additional latency for spelling correction and suggestions.
    SearchRewrite {
        /// Enable query correction, for queries with query string length >= threshold
        /// A minimum length of 2 is advised to prevent irrelevant suggestions and results.
        correct: Option<usize>,
        /// The edit distance thresholds for suggestions: 1..2 recommended; higher values increase latency and memory consumption.
        distance: usize,
        /// Term length thresholds for each edit distance.
        ///   None:    max_dictionary_edit_distance for all terms lengths
        ///   Some(\[4\]):    max_dictionary_edit_distance for all terms lengths >= 4,
        ///   Some(\[2,8\]):    max_dictionary_edit_distance for all terms lengths >=2, max_dictionary_edit_distance +1 for all terms for lengths>=8
        term_length_threshold: Option<Vec<usize>>,
        /// Enable query completions, for queries with query string length >= threshold, in addition to spelling corrections
        /// A minimum length of 2 is advised to prevent irrelevant suggestions and results.
        complete: Option<usize>,
        /// An option to limit maximum number of returned suggestions.
        length: Option<usize>,
    },
    /// Search disabled, returns no query results, only returns suggestions for corrected or completed query.
    SuggestOnly {
        /// Enable query correction, for queries with query string length >= threshold
        /// A minimum length of 2 is advised to prevent irrelevant suggestions and results.
        correct: Option<usize>,
        /// The edit distance thresholds for suggestions: 1..2 recommended; higher values increase latency and memory consumption.
        distance: usize,
        /// Term length thresholds for each edit distance.
        ///   None:    max_dictionary_edit_distance for all terms lengths
        ///   Some(\[4\]):    max_dictionary_edit_distance for all terms lengths >= 4,
        ///   Some(\[2,8\]):    max_dictionary_edit_distance for all terms lengths >=2, max_dictionary_edit_distance +1 for all terms for lengths>=8
        term_length_threshold: Option<Vec<usize>>,
        /// Enable query completions, for queries with query string length >= threshold, in addition to spelling corrections
        /// A minimum length of 2 is advised to prevent irrelevant suggestions and results.
        complete: Option<usize>,
        /// An option to limit maximum number of returned suggestions.
        length: Option<usize>,
    },
}

/// The following result types are supported:
/// - **Count** (count all results that match the query, but returning top-k results is not required)
/// - **Topk** (returns the top-k results per query, but counting all results that match the query is not required)
/// - **TopkCount** (returns the top-k results per query + count all results that match the query)
#[derive(Default, PartialEq, Clone, Debug, Serialize, Deserialize, ToSchema)]
pub enum ResultType {
    /// Count all results that match the query, without returning top-k results
    Count = 0,
    /// Return the top-k results per query, without counting all results that match the query
    Topk = 1,
    /// Return the top-k results per query and count all results that match the query
    #[default]
    TopkCount = 2,
}

pub(crate) struct SearchResultObject<'a> {
    pub topk_candidates: MinHeap<'a>,
    pub query_facets: Vec<ResultFacet>,
    pub skip_facet_count: bool,
}

/// Contains the results returned when searching the index.
#[derive(Default, Debug, Deserialize, Serialize, Clone, ToSchema)]
pub struct SearchResult {
    /// Search query string
    pub original_query: String,
    /// Search query string after any automatic query correction or completion
    pub query: String,
    /// Vector of search query terms. Can be used e.g. for custom highlighting.
    pub query_terms: Vec<String>,
    /// Offset of the returned search results
    pub offset: usize,
    /// Number of requested search results
    pub length: usize,
    /// Number of returned search results. Identical to results.len()
    pub count: usize,
    /// Total number of search results that match the query
    /// count_total is only accurate if result_type=TopkCount or ResultType=Count, but not for ResultType=Topk (then it is set to count).
    pub count_total: usize,
    ///number of vectors observed during search
    pub observed_vector_count: usize,
    ///number of clusters observed during search
    pub observed_cluster_count: usize,

    /// List of search results: doc ID and BM25 score
    pub results: Vec<Result>,
    #[schema(value_type=Vec<HashMap<String, serde_json::Value>>)]
    /// Vector of search result documents
    pub documents: Vec<Document>,
    /// List of facet fields: field name and vector of unique values and their counts.
    /// Unique values and their counts are only accurate if result_type=TopkCount or ResultType=Count, but not for ResultType=Topk
    #[schema(value_type=HashMap<String, Vec<(String, usize)>>)]
    pub facets: AHashMap<String, Facet>,

    ///Suggestions for auto complete and spelling correction.
    pub suggestions: Vec<String>,
    /// Time taken to execute the search query in nanoseconds
    pub time: u128,
}

/// Create query_list and non_unique_query_list
/// blockwise intersection : if the corresponding blocks with a 65k docid range for each term have at least a single docid,
/// then the intersect_docid within a single block is executed  (=segments?)
/// specifies how to count the frequency of numerical facet field values
#[derive(Debug, Clone, Deserialize, Serialize, Default, PartialEq, ToSchema)]
pub enum RangeType {
    /// within the specified range
    #[default]
    CountWithinRange,
    /// within the range and all ranges above
    CountAboveRange,
    /// within the range and all ranges below
    CountBelowRange,
}

/// Defines the query facets:
/// - string facet field values
/// - range segments for numerical facet field values
#[derive(Debug, Clone, Deserialize, Serialize, Default, PartialEq, ToSchema)]
pub enum QueryFacet {
    /// Range segment definition for numerical facet field values of type u8
    U8 {
        /// field name
        field: String,
        /// range type (CountWithinRange,CountBelowRange,CountAboveRange)
        range_type: RangeType,
        /// range label, range start
        ranges: Vec<(String, u8)>,
    },
    /// Range segment definition for numerical facet field values of type u16
    U16 {
        /// field name
        field: String,
        /// range type (CountWithinRange,CountBelowRange,CountAboveRange)
        range_type: RangeType,
        /// range label, range start
        ranges: Vec<(String, u16)>,
    },
    /// Range segment definition for numerical facet field values of type u32
    U32 {
        /// field name
        field: String,
        /// range type (CountWithinRange,CountBelowRange,CountAboveRange)
        range_type: RangeType,
        /// range label, range start
        ranges: Vec<(String, u32)>,
    },
    /// Range segment definition for numerical facet field values of type u64
    U64 {
        /// field name
        field: String,
        /// range type (CountWithinRange,CountBelowRange,CountAboveRange)
        range_type: RangeType,
        /// range label, range start
        ranges: Vec<(String, u64)>,
    },
    /// Range segment definition for numerical facet field values of type i8
    I8 {
        /// field name
        field: String,
        /// range type (CountWithinRange,CountBelowRange,CountAboveRange)
        range_type: RangeType,
        /// range label, range start
        ranges: Vec<(String, i8)>,
    },
    /// Range segment definition for numerical facet field values of type i16
    I16 {
        /// field name
        field: String,
        /// range type (CountWithinRange,CountBelowRange,CountAboveRange)
        range_type: RangeType,
        /// range label, range start
        ranges: Vec<(String, i16)>,
    },
    /// Range segment definition for numerical facet field values of type i32
    I32 {
        /// field name
        field: String,
        /// range type (CountWithinRange,CountBelowRange,CountAboveRange)
        range_type: RangeType,
        /// range label, range start
        ranges: Vec<(String, i32)>,
    },
    /// Range segment definition for numerical facet field values of type i64
    I64 {
        /// field name
        field: String,
        /// range type (CountWithinRange,CountBelowRange,CountAboveRange)
        range_type: RangeType,
        /// range label, range start
        ranges: Vec<(String, i64)>,
    },
    /// Range segment definition for numerical facet field values of type Unix timestamp
    Timestamp {
        /// field name
        field: String,
        /// range type (CountWithinRange,CountBelowRange,CountAboveRange)
        range_type: RangeType,
        /// range label, range start
        ranges: Vec<(String, i64)>,
    },
    /// Range segment definition for numerical facet field values of type f32
    F32 {
        /// field name
        field: String,
        /// range type (CountWithinRange,CountBelowRange,CountAboveRange)
        range_type: RangeType,
        /// range label, range start
        ranges: Vec<(String, f32)>,
    },
    /// Range segment definition for numerical facet field values of type f64
    F64 {
        /// field name
        field: String,
        /// range type (CountWithinRange,CountBelowRange,CountAboveRange)
        range_type: RangeType,
        /// range label, range start
        ranges: Vec<(String, f64)>,
    },
    /// Facet field values of type string
    String16 {
        /// field name
        field: String,
        /// Prefix filter of facet values to return
        prefix: String,
        /// maximum number of facet values to return
        length: u16,
    },
    /// Facet field values of type string
    String32 {
        /// field name
        field: String,
        /// Prefix filter of facet values to return
        prefix: String,
        /// maximum number of facet values to return
        length: u32,
    },
    /// Facet field values of type string set
    StringSet16 {
        /// field name
        field: String,
        /// Prefix filter of facet values to return
        prefix: String,
        /// maximum number of facet values to return
        length: u16,
    },
    /// Facet field values of type string set
    StringSet32 {
        /// field name
        field: String,
        /// Prefix filter of facet values to return
        prefix: String,
        /// maximum number of facet values to return
        length: u32,
    },
    /// Range segment definition for numerical facet field values of type Point (distance between base of type Point and facet field of type Point)
    Point {
        /// field name
        field: String,
        /// range type (CountWithinRange,CountBelowRange,CountAboveRange)
        range_type: RangeType,
        /// range label, range start
        ranges: Vec<(String, f64)>,
        /// base point (latitude/lat, longitude/lon)
        base: Point,
        /// distance unit (kilometers/miles)
        unit: DistanceUnit,
    },
    /// No query facet
    #[default]
    None,
}

/// Defines the range segments for numerical facet field values
#[derive(Debug, Clone, Deserialize, Serialize, Default, PartialEq)]
pub enum Ranges {
    /// U8 range filter: range type (CountWithinRange,CountBelowRange,CountAboveRange), range label, range start
    U8(RangeType, Vec<(String, u8)>),
    /// U16 range filter: range type (CountWithinRange,CountBelowRange,CountAboveRange), range label, range start
    U16(RangeType, Vec<(String, u16)>),
    /// U32 range filter: range type (CountWithinRange,CountBelowRange,CountAboveRange), range label, range start
    U32(RangeType, Vec<(String, u32)>),
    /// U64 range filter: range type (CountWithinRange,CountBelowRange,CountAboveRange), range label, range start
    U64(RangeType, Vec<(String, u64)>),
    /// I8 range filter: range type (CountWithinRange,CountBelowRange,CountAboveRange), range label, range start
    I8(RangeType, Vec<(String, i8)>),
    /// I16 range filter: range type (CountWithinRange,CountBelowRange,CountAboveRange), range label, range start
    I16(RangeType, Vec<(String, i16)>),
    /// I32 range filter: range type (CountWithinRange,CountBelowRange,CountAboveRange), range label, range start
    I32(RangeType, Vec<(String, i32)>),
    /// I64 range filter: range type (CountWithinRange,CountBelowRange,CountAboveRange), range label, range start
    I64(RangeType, Vec<(String, i64)>),
    /// Unix timestamp (number of seconds since 1 January 1970) range filter: range type (CountWithinRange,CountBelowRange,CountAboveRange), range label, range start
    Timestamp(RangeType, Vec<(String, i64)>),
    /// F32 range filter: range type (CountWithinRange,CountBelowRange,CountAboveRange), range label, range start
    F32(RangeType, Vec<(String, f32)>),
    /// F64 range filter: range type (CountWithinRange,CountBelowRange,CountAboveRange), range label, range start
    F64(RangeType, Vec<(String, f64)>),
    /// Proximity range filter: range type (CountWithinRange,CountBelowRange,CountAboveRange), range label, base point (longitude/lon, latitude/lat), distance unit
    Point(RangeType, Vec<(String, f64)>, Point, DistanceUnit),
    #[default]
    /// No range filter
    None,
}

/// FacetValue: Facet field value types
#[derive(Clone, PartialEq, Serialize, Deserialize, ToSchema, Debug, Default)]
pub enum FacetValue {
    /// Boolean value
    Bool(bool),
    /// Unsigned 8-bit integer
    U8(u8),
    /// Unsigned 16-bit integer
    U16(u16),
    /// Unsigned 32-bit integer
    U32(u32),
    /// Unsigned 64-bit integer
    U64(u64),
    /// Signed 8-bit integer
    I8(i8),
    /// Signed 16-bit integer
    I16(i16),
    /// Signed 32-bit integer
    I32(i32),
    /// Signed 64-bit integer
    I64(i64),
    /// Unix timestamp: the number of seconds since 1 January 1970
    Timestamp(i64),
    /// 32-bit floating point number
    F32(f32),
    /// 64-bit floating point number
    F64(f64),
    /// String value
    String(String),
    /// String set value
    StringSet(Vec<String>),
    /// Point value: latitude/lat, longitude/lon
    Point(Point),
    /// No value
    #[default]
    None,
}

impl Index {
    /// get_facet_value: Returns value from facet field for a doc_id even if schema stored=false (field not stored in document JSON).  
    /// Facet fields are more compact than fields stored in document JSON.
    /// Strings are stored more compact as indices to a unique term dictionary. Numbers are stored binary, not as strings.
    /// Facet fields are faster because no document loading, decompression and JSON decoding is required.  
    /// Facet fields are always memory mapped, internally always stored with fixed byte length layout, regardless of string size.
    #[inline]
    pub async fn get_facet_value(self: &Index, field: &str, doc_id: usize) -> FacetValue {
        let shard_id = doc_id % self.shard_number;
        let doc_id_shard = doc_id / self.shard_number;

        self.shard_vec[shard_id]
            .read()
            .await
            .get_facet_value_shard(field, doc_id_shard)
    }
}

impl Shard {
    #[inline]
    pub(crate) fn get_facet_value_shard(self: &Shard, field: &str, doc_id: usize) -> FacetValue {
        if let Some(field_idx) = self.facets_map.get(field) {
            match &self.facets[*field_idx].field_type {
                FieldType::U8 => {
                    let facet_value = &self.facets_file_mmap
                        [(self.facets_size_sum * doc_id) + self.facets[*field_idx].offset];
                    FacetValue::U8(*facet_value)
                }
                FieldType::U16 => {
                    let facet_value = read_u16(
                        &self.facets_file_mmap,
                        (self.facets_size_sum * doc_id) + self.facets[*field_idx].offset,
                    );
                    FacetValue::U16(facet_value)
                }
                FieldType::U32 => {
                    let facet_value = read_u32(
                        &self.facets_file_mmap,
                        (self.facets_size_sum * doc_id) + self.facets[*field_idx].offset,
                    );
                    FacetValue::U32(facet_value)
                }
                FieldType::U64 => {
                    let facet_value = read_u64(
                        &self.facets_file_mmap,
                        (self.facets_size_sum * doc_id) + self.facets[*field_idx].offset,
                    );
                    FacetValue::U64(facet_value)
                }
                FieldType::I8 => {
                    let facet_value = read_i8(
                        &self.facets_file_mmap,
                        (self.facets_size_sum * doc_id) + self.facets[*field_idx].offset,
                    );
                    FacetValue::I8(facet_value)
                }
                FieldType::I16 => {
                    let facet_value = read_i16(
                        &self.facets_file_mmap,
                        (self.facets_size_sum * doc_id) + self.facets[*field_idx].offset,
                    );
                    FacetValue::I16(facet_value)
                }
                FieldType::I32 => {
                    let facet_value = read_i32(
                        &self.facets_file_mmap,
                        (self.facets_size_sum * doc_id) + self.facets[*field_idx].offset,
                    );
                    FacetValue::I32(facet_value)
                }
                FieldType::I64 => {
                    let facet_value = read_i64(
                        &self.facets_file_mmap,
                        (self.facets_size_sum * doc_id) + self.facets[*field_idx].offset,
                    );
                    FacetValue::I64(facet_value)
                }
                FieldType::Timestamp => {
                    let facet_value = read_i64(
                        &self.facets_file_mmap,
                        (self.facets_size_sum * doc_id) + self.facets[*field_idx].offset,
                    );
                    FacetValue::Timestamp(facet_value)
                }
                FieldType::F32 => {
                    let facet_value = read_f32(
                        &self.facets_file_mmap,
                        (self.facets_size_sum * doc_id) + self.facets[*field_idx].offset,
                    );
                    FacetValue::F32(facet_value)
                }
                FieldType::F64 => {
                    let facet_value = read_f64(
                        &self.facets_file_mmap,
                        (self.facets_size_sum * doc_id) + self.facets[*field_idx].offset,
                    );
                    FacetValue::F64(facet_value)
                }

                FieldType::String16 => {
                    let facet_id = read_u16(
                        &self.facets_file_mmap,
                        (self.facets_size_sum * doc_id) + self.facets[*field_idx].offset,
                    );

                    let facet_value = self.facets[*field_idx]
                        .values
                        .get_index((facet_id).into())
                        .unwrap();

                    FacetValue::String(facet_value.1.0[0].clone())
                }

                FieldType::StringSet16 => {
                    let facet_id = read_u16(
                        &self.facets_file_mmap,
                        (self.facets_size_sum * doc_id) + self.facets[*field_idx].offset,
                    );

                    let facet_value = self.facets[*field_idx]
                        .values
                        .get_index((facet_id).into())
                        .unwrap();

                    FacetValue::StringSet(facet_value.1.0.clone())
                }

                FieldType::String32 => {
                    let facet_id = read_u32(
                        &self.facets_file_mmap,
                        (self.facets_size_sum * doc_id) + self.facets[*field_idx].offset,
                    );

                    let facet_value = self.facets[*field_idx]
                        .values
                        .get_index(facet_id as usize)
                        .unwrap();

                    FacetValue::String(facet_value.1.0[0].clone())
                }

                FieldType::StringSet32 => {
                    let facet_id = read_u32(
                        &self.facets_file_mmap,
                        (self.facets_size_sum * doc_id) + self.facets[*field_idx].offset,
                    );

                    let facet_value = self.facets[*field_idx]
                        .values
                        .get_index(facet_id as usize)
                        .unwrap();

                    FacetValue::StringSet(facet_value.1.0.clone())
                }

                FieldType::Point => {
                    let code = read_u64(
                        &self.facets_file_mmap,
                        (self.facets_size_sum * doc_id) + self.facets[*field_idx].offset,
                    );

                    let x = decode_morton_2_d(code);

                    FacetValue::Point(x.clone())
                }

                _ => FacetValue::None,
            }
        } else {
            FacetValue::None
        }
    }
}

/// U8 range filter
#[allow(dead_code)]
#[derive(ToSchema)]
pub struct RangeU8 {
    /// range start
    pub start: u8,
    /// range end
    pub end: u8,
}

/// U16 range filter
#[allow(dead_code)]
#[derive(ToSchema)]
pub struct RangeU16 {
    /// range start
    pub start: u16,
    /// range end
    pub end: u16,
}

/// U32 range filter
#[allow(dead_code)]
#[derive(ToSchema)]
pub struct RangeU32 {
    /// range start
    pub start: u32,
    /// range end
    pub end: u32,
}

/// U64 range filter
#[allow(dead_code)]
#[derive(ToSchema)]
pub struct RangeU64 {
    /// range start
    pub start: u64,
    /// range end
    pub end: u64,
}

/// I8 range filter
#[allow(dead_code)]
#[derive(ToSchema)]
pub struct RangeI8 {
    /// range start
    pub start: i8,
    /// range end
    pub end: i8,
}

/// I16 range filter
#[allow(dead_code)]
#[derive(ToSchema)]
pub struct RangeI16 {
    /// range start
    pub start: i16,
    /// range end
    pub end: i16,
}

/// I32 range filter
#[allow(dead_code)]
#[derive(ToSchema)]
pub struct RangeI32 {
    /// range start
    pub start: i32,
    /// range end
    pub end: i32,
}

/// I64 range filter
#[allow(dead_code)]
#[derive(ToSchema)]
pub struct RangeI64 {
    /// range start
    pub start: i64,
    /// range end
    pub end: i64,
}

/// F32 range filter
#[allow(dead_code)]
#[derive(ToSchema)]
pub struct RangeF32 {
    /// range start
    pub start: f32,
    /// range end
    pub end: f32,
}

/// F64 range filter
#[allow(dead_code)]
#[derive(ToSchema)]
pub struct RangeF64 {
    /// range start
    pub start: f64,
    /// range end
    pub end: f64,
}

/// FacetFilter:
/// either numerical range facet filter (range start/end) or
/// string facet filter (vector of strings) at least one (boolean OR) must match.
#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, ToSchema)]
pub enum FacetFilter {
    /// U8 range filter
    U8 {
        /// field name
        field: String,
        /// filter: range start, range end
        #[schema(value_type=RangeU8)]
        filter: Range<u8>,
    },
    /// U16 range filter
    U16 {
        /// field name
        field: String,
        /// filter: range start, range end
        #[schema(value_type=RangeU16)]
        filter: Range<u16>,
    },
    /// U32 range filter
    U32 {
        /// field name
        field: String,
        /// filter: range start, range end
        #[schema(value_type=RangeU32)]
        filter: Range<u32>,
    },
    /// U64 range filter
    U64 {
        /// field name
        field: String,
        /// filter: range start, range end
        #[schema(value_type=RangeU64)]
        filter: Range<u64>,
    },
    /// I8 range filter
    I8 {
        /// field name
        field: String,
        /// filter: range start, range end
        #[schema(value_type=RangeI8)]
        filter: Range<i8>,
    },
    /// I16 range filter
    I16 {
        /// field name
        field: String,
        /// filter: range start, range end
        #[schema(value_type=RangeI16)]
        filter: Range<i16>,
    },
    /// I32 range filter
    I32 {
        /// field name
        field: String,
        /// filter: range start, range end
        #[schema(value_type=RangeI32)]
        filter: Range<i32>,
    },
    /// I64 range filter
    I64 {
        /// field name
        field: String,
        /// filter: range start, range end
        #[schema(value_type=RangeI64)]
        filter: Range<i64>,
    },
    /// Timestamp range filter, Unix timestamp: the number of seconds since 1 January 1970
    Timestamp {
        /// field name
        field: String,
        /// filter: range start, range end
        #[schema(value_type=RangeI64)]
        filter: Range<i64>,
    },
    /// F32 range filter
    F32 {
        /// field name
        field: String,
        /// filter: range start, range end
        #[schema(value_type=RangeF32)]
        filter: Range<f32>,
    },
    /// F64 range filter
    F64 {
        /// field name
        field: String,
        /// filter: range start, range end
        #[schema(value_type=RangeF64)]
        filter: Range<f64>,
    },
    /// String16 filter
    String16 {
        /// field name
        field: String,
        /// filter: array of facet string values
        filter: Vec<String>,
    },
    /// StringSet16 filter
    StringSet16 {
        /// field name
        field: String,
        /// filter: array of facet string values
        filter: Vec<String>,
    },
    /// String32 filter
    String32 {
        /// field name
        field: String,
        /// filter: array of facet string values
        filter: Vec<String>,
    },
    /// StringSet32 filter
    StringSet32 {
        /// field name
        field: String,
        /// filter: array of facet string values
        filter: Vec<String>,
    },
    /// Point proximity range filter
    Point {
        /// field name
        field: String,
        /// filter: base point (latitude/lat, longitude/lon), proximity range start, proximity range end, distance unit
        #[schema(value_type=(Point, RangeF64, DistanceUnit))]
        filter: (Point, Range<f64>, DistanceUnit),
    },
}

#[derive(Debug, Clone, Deserialize, Serialize, Default, PartialEq)]
pub(crate) enum FilterSparse {
    U8(Range<u8>),
    U16(Range<u16>),
    U32(Range<u32>),
    U64(Range<u64>),
    I8(Range<i8>),
    I16(Range<i16>),
    I32(Range<i32>),
    I64(Range<i64>),
    /// Unix timestamp: the number of seconds since 1 January 1970
    Timestamp(Range<i64>),
    F32(Range<f32>),
    F64(Range<f64>),
    String16(Vec<u16>),
    String32(Vec<u32>),
    Point(Point, Range<f64>, DistanceUnit, Range<u64>),
    #[default]
    None,
}

/// Specifies the sort order for the search results.
#[derive(Debug, Deserialize, Serialize, Clone, PartialEq, Eq, ToSchema)]
pub enum SortOrder {
    /// Ascending sort order
    Ascending = 0,
    /// Descending sort order
    Descending = 1,
}

/// Specifies the sort order for the search results.
#[derive(Clone, Deserialize, Serialize, ToSchema, Debug)]
pub struct ResultSort {
    /// name of the facet field to sort by
    pub field: String,
    /// Sort order: Ascending or Descending
    pub order: SortOrder,
    /// Base value/point for (geo) proximity sorting
    #[serde(default)]
    pub base: FacetValue,
}

/// Specifies the sort order for the search results.
#[derive(Clone, Serialize)]
pub(crate) struct ResultSortIndex<'a> {
    /// Index/ID of the facet field to sort by
    pub idx: usize,
    /// Sort order: Ascending or Descending
    pub order: SortOrder,
    /// Base value/point for (geo) proximity sorting
    pub base: &'a FacetValue,
}

/// latitude lat
/// longitude lon
pub type Point = Vec<f64>;

/// A stable generation whose file lengths still match, or nothing.
///
/// A missing file, a length mismatch, or a manifest copied mid-truncate is not a summary.
/// An undecodable bloom stays on the generation; the planner does not treat that as a miss.
fn stable_generation(shard_dir: &str) -> Option<oplog::Generation> {
    let dir = std::path::Path::new(shard_dir);
    if !oplog::generation_path(dir).exists() {
        return None;
    }
    let generation = oplog::read_generation(dir).ok()?;
    oplog::accept_generation(dir, &generation).ok()?;
    Some(generation)
}

fn exact_f64_u64(value: u64) -> Option<f64> {
    let converted = value as f64;
    (converted as u64 == value).then_some(converted)
}

fn exact_f64_i64(value: i64) -> Option<f64> {
    let converted = value as f64;
    (converted as i64 == value).then_some(converted)
}

/// First numeric facet range whose bounds survive conversion to `f64`.
///
/// The planner's range is inclusive. These filters are exclusive at the end, so `high`
/// stays at the exclusive end and a shard that only touches that end is not skipped.
fn first_numeric_range(filters: &[FacetFilter]) -> Option<(String, f64, f64)> {
    for filter in filters {
        let range = match filter {
            FacetFilter::U8 { field, filter } => Some((
                field.clone(),
                f64::from(filter.start),
                f64::from(filter.end),
            )),
            FacetFilter::U16 { field, filter } => Some((
                field.clone(),
                f64::from(filter.start),
                f64::from(filter.end),
            )),
            FacetFilter::U32 { field, filter } => Some((
                field.clone(),
                f64::from(filter.start),
                f64::from(filter.end),
            )),
            FacetFilter::U64 { field, filter } => {
                match (exact_f64_u64(filter.start), exact_f64_u64(filter.end)) {
                    (Some(low), Some(high)) => Some((field.clone(), low, high)),
                    _ => None,
                }
            }
            FacetFilter::I8 { field, filter } => Some((
                field.clone(),
                f64::from(filter.start),
                f64::from(filter.end),
            )),
            FacetFilter::I16 { field, filter } => Some((
                field.clone(),
                f64::from(filter.start),
                f64::from(filter.end),
            )),
            FacetFilter::I32 { field, filter } => Some((
                field.clone(),
                f64::from(filter.start),
                f64::from(filter.end),
            )),
            FacetFilter::I64 { field, filter } => {
                match (exact_f64_i64(filter.start), exact_f64_i64(filter.end)) {
                    (Some(low), Some(high)) => Some((field.clone(), low, high)),
                    _ => None,
                }
            }
            FacetFilter::Timestamp { field, filter } => {
                match (exact_f64_i64(filter.start), exact_f64_i64(filter.end)) {
                    (Some(low), Some(high)) => Some((field.clone(), low, high)),
                    _ => None,
                }
            }
            FacetFilter::F32 { field, filter } => Some((
                field.clone(),
                f64::from(filter.start),
                f64::from(filter.end),
            )),
            FacetFilter::F64 { field, filter } => Some((field.clone(), filter.start, filter.end)),
            _ => None,
        };
        if let Some(range) = range {
            return Some(range);
        }
    }
    None
}

/// Query shape the planner may use to skip a shard.
///
/// Count, an empty query, a non-selective sort, a `NOT`, a hybrid or vector query, and a
/// mixed operator query do not prove a miss. A vector query carries no medoid threshold,
/// so a summary without a medoid bound is not a miss. `AND`, `OR`, and phrase skip only
/// from a stable bloom. A single numeric range is used when the query has no terms.
fn manifest_query(
    result_type: &ResultType,
    search_mode: &SearchMode,
    terms: &[(String, QueryType)],
    query_type_default: &QueryType,
    facet_filter: &[FacetFilter],
    result_sort: &[ResultSort],
) -> ManifestQuery {
    if *result_type == ResultType::Count {
        return ManifestQuery::Count;
    }
    if result_sort
        .iter()
        .any(|sort| sort.field != "_score" && sort.field != "_id")
    {
        return ManifestQuery::NonSelectiveSort;
    }
    if matches!(
        search_mode,
        SearchMode::Vector { .. } | SearchMode::Hybrid { .. }
    ) {
        return ManifestQuery::Vector {
            medoid_distance: 0.0,
            worst_topk: f32::MAX,
        };
    }
    let positive: Vec<String> = terms
        .iter()
        .filter(|(_, op)| *op != QueryType::Not)
        .map(|(term, _)| term.clone())
        .collect();
    if terms.iter().any(|(_, op)| *op == QueryType::Not) {
        return ManifestQuery::NonSelectiveSort;
    }
    if positive.is_empty() {
        if let Some((field, low, high)) = first_numeric_range(facet_filter) {
            return ManifestQuery::Range { field, low, high };
        }
        return ManifestQuery::Empty;
    }
    let ops: Vec<&QueryType> = terms.iter().map(|(_, op)| op).collect();
    let uniform = ops.iter().all(|op| *op == ops[0]);
    if !uniform {
        return ManifestQuery::NonSelectiveSort;
    }
    if ops[0] == &QueryType::Intersection {
        return ManifestQuery::And { terms: positive };
    }
    if ops[0] == &QueryType::Phrase {
        return ManifestQuery::Phrase { terms: positive };
    }
    match query_type_default {
        QueryType::Intersection => ManifestQuery::And { terms: positive },
        QueryType::Phrase => ManifestQuery::Phrase { terms: positive },
        QueryType::Union | QueryType::Not => ManifestQuery::Or { terms: positive },
    }
}

/// `include_uncommitted` selects the active. A committed search may use a caught-up backup.
fn planned_include_uncommitted(include_uncommitted: bool, source: FanoutSource) -> bool {
    include_uncommitted && source == FanoutSource::Active
}

/// Active and standalone answer `include_uncommitted`. A backup never does,
/// including when replay left `shard.uncommitted` set.
pub(crate) fn answers_uncommitted(shard: &Shard) -> bool {
    shard.replication.shard_role(shard.index_config.id as usize) != IndexRole::Backup
}

/// Search the index using a [`SearchRequest`].
#[allow(async_fn_in_trait)]
pub trait Search {
    /// Search the index for all indexed documents, both committed and uncommitted.
    /// Searching uncommitted documents (`include_uncommitted`) enables true realtime search:
    /// documents are available for search in exactly the same millisecond they are indexed.
    /// All search parameters (query string, query vector, paging, result type, filters, facets,
    /// sorting, query rewriting, search mode, returned document fields) are specified
    /// in the [`SearchRequest`] object. See its fields for details.
    /// # Arguments
    /// * `search_request`: a [`SearchRequest`]. Unspecified fields take their `Default` values,
    ///   so use struct update syntax (`..Default::default()`) or the builder methods.
    /// # Returns
    /// A [`SearchResult`] with the results, result counts and facets.
    /// # Examples
    /// ```rust ,no_run
    /// # tokio_test::block_on(async {
    /// use std::path::Path;
    /// use seekstorm::prelude::*;
    /// let index_arc = open_index(Path::new("C:/index/")).await.unwrap();
    /// // struct update syntax
    /// let _res = index_arc.search(SearchRequest {
    ///     query_string: "rust",
    ///     include_uncommitted: true,
    ///     return_documents: Some(Default::default()),
    ///     ..Default::default()
    /// }).await;
    /// // builder
    /// let _res = index_arc.search(SearchRequest::new("rust").length(20)).await;
    /// // query operators within the query string (phrase + intersection)
    /// let _res = index_arc.search(SearchRequest::new("+\"the who\" +uk")).await;
    /// // explicit default query type
    /// let _res = index_arc.search(
    ///     SearchRequest::new("red apple").query_type_default(QueryType::Intersection)
    /// ).await;
    /// // hybrid lexical + vector search
    /// let _res = index_arc.search(
    ///     SearchRequest::new("rust")
    ///         .query_vector(vec![0.1, 0.2, 0.3])
    ///         .search_mode(SearchMode::Hybrid {
    ///             similarity_threshold: Some(0.7),
    ///             ann_mode: AnnMode::All,
    ///         })
    /// ).await;
    /// # });
    /// ```
    async fn search(&self, search_request: SearchRequest<'_>) -> SearchResult;
}

impl Search for IndexArc {
    async fn search(&self, search_request: SearchRequest<'_>) -> SearchResult {
        let (precision, dimensions) = {
            let index = self.read().await;
            (index.vector_precision, index.vector_dimensions_original)
        };

        let query_string = search_request.query_string.to_string();
        let query_vector = search_request
            .query_vector
            .and_then(|vector| vector.into_embedding(precision, dimensions));
        let query_type_default = search_request.query_type_default.clone();
        let search_mode = search_request.search_mode.clone();
        let enable_empty_query = search_request.enable_empty_query;
        let offset = search_request.offset;
        let length = search_request.length;
        let result_type = search_request.result_type.clone();
        let include_uncommitted = search_request.include_uncommitted;
        let field_filter = search_request.field_filter.clone();
        let query_facets = search_request.query_facets.clone();
        let facet_filter = search_request.facet_filter.clone();
        let result_sort = search_request.result_sort.clone();
        let query_rewriting = search_request.query_rewriting.clone();

        let index_ref = self.read().await;
        let original_query = query_string.clone();

        let (edit_distance_max, term_length_threshold, correct, complete, suggestion_length) =
            match &query_rewriting {
                QueryRewriting::SearchSuggest {
                    distance,
                    term_length_threshold,
                    correct,
                    complete,
                    length,
                } => (distance, term_length_threshold, correct, complete, length),
                QueryRewriting::SuggestOnly {
                    distance,
                    term_length_threshold,
                    correct,
                    complete,
                    length,
                } => (distance, term_length_threshold, correct, complete, length),
                QueryRewriting::SearchRewrite {
                    distance,
                    term_length_threshold,
                    correct,
                    complete,
                    length,
                } => (distance, term_length_threshold, correct, complete, length),
                _ => (&0, &None, &None, &None, &None),
            };

        let (query_string, suggestions) = if correct.is_some() || complete.is_some() {
            let mut query_string = query_string;
            let mut allow_loop = true;
            let mut previous_qac: Option<(String, Vec<Suggestion>)> = None;
            loop {
                let shard = index_ref.shard_vec[0].read().await;
                let query_terms =
                    tokenizer_lite(&query_string, &index_ref.index_config.tokenizer, &shard);
                drop(shard);

                let qac = if !query_terms.is_empty() {
                    let query_terms_vec: Vec<String> =
                        query_terms.iter().map(|s| s.0.to_string()).collect();

                    let suffix = if query_string.ends_with(" ") { " " } else { "" };
                    let (query_terms_prefix, query_terms_str) = if query_terms.len() + suffix.len()
                        > 3
                    {
                        (
                            query_terms_vec[..query_terms.len() - 3 + suffix.len()].join(" ") + " ",
                            query_terms_vec[query_terms.len() - 3 + suffix.len()..].join(" ")
                                + suffix,
                        )
                    } else {
                        (String::new(), query_terms_vec.join(" ") + suffix)
                    };
                    let is_phrase =
                        !query_terms.is_empty() && query_terms[0].1 == QueryType::Phrase;

                    let qac: Option<(String, Vec<Suggestion>)> = if let Some(completion_option) =
                        index_ref.completion_option.as_ref()
                        && complete.is_some()
                        && query_string.len() >= complete.unwrap()
                        && query_rewriting != QueryRewriting::SearchOnly
                    {
                        let trie = completion_option.read().await;
                        let completions =
                            trie.lookup_completions(&query_terms_str, suggestion_length.to_owned());

                        if completions.is_empty() {
                            previous_qac.clone()
                        } else {
                            let mut suggestions: Vec<Suggestion> = Vec::new();
                            for qc in completions.iter() {
                                suggestions.push(Suggestion {
                                    term: if is_phrase {
                                        ["\"", &query_terms_prefix, &qc.term, "\""].join("")
                                    } else {
                                        [query_terms_prefix.as_str(), &qc.term].join("")
                                    },
                                    distance: qc.term.len() - query_string.len(),
                                    count: *qc.count,
                                });
                            }

                            if let Some(suggestion_length) = suggestion_length.as_ref()
                                && suggestions.len() < *suggestion_length
                                && query_terms.len() >= 2
                            {
                                let mut position = 0;
                                let mut completion_term_vec = Vec::new();
                                for (i, completion) in completions.iter().enumerate() {
                                    completion_term_vec =
                                        completion.term.split(" ").collect::<Vec<_>>();
                                    if completion_term_vec.len() >= 3 {
                                        position = i + 1;
                                        break;
                                    }
                                }

                                if completion_term_vec.len() >= 3 {
                                    let completion_term_str =
                                        completion_term_vec[1..].join(" ") + " ";
                                    let additional_completions = trie.lookup_completions(
                                        &completion_term_str,
                                        Some(suggestion_length - suggestions.len() + 5),
                                    );

                                    let query_terms_prefix = query_terms_vec[..query_terms.len()
                                        - if query_terms.len() == 2 { 1 } else { 2 }]
                                        .join(" ")
                                        + " ";

                                    let mut j = 0;
                                    for qc in additional_completions.iter() {
                                        if let Some(p) = qc.term.rfind(' ')
                                            && p + 1 < qc.term.len()
                                        {
                                            let suffix = qc.term[p + 1..].to_string();
                                            if index_ref.frequent_hashset.contains(&suffix) {
                                                continue;
                                            }
                                        };

                                        suggestions.insert(
                                            position + j,
                                            Suggestion {
                                                term: if is_phrase {
                                                    ["\"", &query_terms_prefix, &qc.term, "\""]
                                                        .join("")
                                                } else {
                                                    [query_terms_prefix.as_str(), &qc.term].join("")
                                                },
                                                distance: qc.term.len() - query_string.len(),
                                                count: *qc.count,
                                            },
                                        );

                                        j += 1;

                                        if suggestions.len() >= *suggestion_length {
                                            break;
                                        }
                                    }
                                }
                            }

                            let completed_query = suggestions[0].term.to_string();

                            Some((completed_query, suggestions))
                        }
                    } else {
                        previous_qac.clone()
                    };

                    let qac: Option<(String, Vec<Suggestion>)> = if let Some(symspell) =
                        &index_ref.symspell_option
                        && correct.is_some()
                        && query_string.len() >= correct.unwrap()
                        && query_rewriting != QueryRewriting::SearchOnly
                        && qac.is_none()
                        && allow_loop
                    {
                        if let Ok(symspell) = symspell.try_read()
                            && (term_length_threshold.is_none()
                                || term_length_threshold.as_ref().unwrap().is_empty()
                                || query_string.len() >= term_length_threshold.as_ref().unwrap()[0])
                        {
                            let mut corrections = symspell.lookup_compound_vec(
                                &query_terms_vec,
                                edit_distance_max.to_owned(),
                                term_length_threshold,
                                false,
                            );

                            if corrections.is_empty() {
                                None
                            } else {
                                if is_phrase {
                                    for suggestion in corrections.iter_mut() {
                                        suggestion.term = ["\"", &suggestion.term, "\""].join("");
                                    }
                                }

                                query_string = corrections[0].term.clone();
                                allow_loop = false;
                                previous_qac = Some((corrections[0].term.clone(), corrections));
                                continue;
                            }
                        } else {
                            None
                        }
                    } else {
                        qac
                    };

                    if let Some((corrected_query, suggestions)) = qac {
                        if discriminant(&query_rewriting)
                            == discriminant(&QueryRewriting::SearchRewrite {
                                distance: 0,
                                term_length_threshold: None,
                                correct: None,
                                complete: None,
                                length: None,
                            })
                        {
                            (corrected_query, Some(suggestions))
                        } else {
                            (query_string, Some(suggestions))
                        }
                    } else {
                        (query_string, None)
                    }
                } else {
                    (query_string, None)
                };

                break qac;
            }
        } else {
            (query_string, None)
        };

        if discriminant(&query_rewriting)
            == discriminant(&QueryRewriting::SuggestOnly {
                distance: 0,
                term_length_threshold: None,
                correct: None,
                complete: None,
                length: None,
            })
        {
            let mut result_object = SearchResult {
                original_query,
                query: query_string.clone(),
                ..Default::default()
            };

            if let Some(suggestions) = suggestions.as_ref() {
                result_object.suggestions = suggestions.iter().map(|s| s.term.clone()).collect();
            }
            return result_object;
        }

        let query_terms = if query_string.is_empty() || index_ref.shard_vec.is_empty() {
            Vec::new()
        } else {
            let shard = index_ref.shard_vec[0].read().await;
            tokenizer_lite(&query_string, &index_ref.index_config.tokenizer, &shard)
        };
        let manifest = manifest_query(
            &result_type,
            &search_mode,
            &query_terms,
            &query_type_default,
            &facet_filter,
            &result_sort,
        );
        let mut candidates = Vec::with_capacity(index_ref.shard_vec.len());
        let mut blooms = Vec::with_capacity(index_ref.shard_vec.len());
        for shard in &index_ref.shard_vec {
            let shard_ref = shard.read().await;
            let shard_id = shard_ref.index_config.id as usize;
            let role = shard_ref.replication.shard_role(shard_id);
            let local_backup_seq = if role == IndexRole::Backup {
                Some(shard_ref.replication.last_commit_seq(shard_id))
            } else {
                None
            };
            let path = shard_ref.index_path_string.clone();
            drop(shard_ref);
            let generation = stable_generation(&path);
            let bloom = match &generation {
                Some(generation) => decode_bloom(generation),
                None => Arc::from(Vec::<u8>::new().into_boxed_slice()),
            };
            candidates.push(ShardCandidate {
                shard_id,
                generation,
                local_backup_seq,
                active_local: role != IndexRole::Backup,
            });
            blooms.push(bloom);
        }
        let has_summary = blooms.iter().any(|bloom| !bloom.is_empty());
        let plan = if has_summary {
            plan_from_cache(&candidates, &blooms, &manifest, include_uncommitted)
        } else {
            plan_fanout(&candidates, &manifest, include_uncommitted)
        };
        let mut selected: AHashMap<usize, FanoutSource> = AHashMap::with_capacity(plan.calls.len());
        for (shard_id, source) in plan.calls {
            selected.insert(shard_id, source);
        }

        if enable_empty_query
            && query_string.is_empty()
            && query_vector.is_none()
            && query_facets.is_empty()
            && facet_filter.is_empty()
            && plan.skipped.is_empty()
            && (result_sort.is_empty()
                || (result_sort.len() == 1
                    && (result_sort.first().unwrap().field == "_id"
                        || result_sort.first().unwrap().field == "_score")))
        {
            return search_iterator_index(
                self,
                offset,
                length,
                result_type,
                include_uncommitted,
                result_sort,
            )
            .await;
        }

        if index_ref.shard_number == 1 && matches!(search_mode, SearchMode::Lexical) {
            let shard_id = index_ref.shard_vec[0].read().await.index_config.id as usize;
            let mut result_object = if let Some(source) = selected.get(&shard_id).copied() {
                index_ref.shard_vec[0]
                    .search_lexical_shard(
                        query_string.clone(),
                        query_type_default,
                        enable_empty_query,
                        offset,
                        length,
                        result_type,
                        planned_include_uncommitted(include_uncommitted, source),
                        field_filter,
                        query_facets,
                        facet_filter,
                        result_sort,
                    )
                    .await
            } else {
                SearchResult::default()
            };
            result_object.original_query = original_query;
            result_object.query = query_string.clone();
            if let Some(suggestions) = suggestions.as_ref() {
                result_object.suggestions = suggestions.iter().map(|s| s.term.clone()).collect();
            }
            return result_object;
        }

        let mut result_object_list = Vec::new();
        let shard_number = index_ref.shard_number;
        let aggregate_results = result_type != ResultType::Count;

        let query_vector = if index_ref.is_vector_indexing && search_mode != SearchMode::Lexical {
            Some(if let Some(mut qv) = query_vector {
                if index_ref.vector_similarity == VectorSimilarity::Cosine
                    && matches!(index_ref.index_config.inference, Inference::External { .. })
                    && let Embedding::F32(ref mut fvecs) = qv
                {
                    if index_ref.is_simd {
                        unsafe {
                            normalize_f32_simd(fvecs);
                        }
                    } else {
                        normalize_f32(fvecs);
                    }
                };

                if (index_ref.quantization == Quantization::ScalarQuantizationI8
                    || index_ref.quantization == Quantization::TurboQuantI8)
                    && let Embedding::F32(ref fvecs) = qv
                {
                    match (
                        index_ref.vector_similarity,
                        index_ref.quantization,
                        index_ref.is_simd,
                    ) {
                        (VectorSimilarity::Cosine, Quantization::ScalarQuantizationI8, true) => {
                            (unsafe { quantize_f32_to_i8_simd(fvecs) }, 1.0, 0.0, 0, 0)
                        }
                        (VectorSimilarity::Cosine, Quantization::ScalarQuantizationI8, false) => {
                            (quantize_f32_to_i8(fvecs), 1.0, 0.0, 0, 0)
                        }

                        (VectorSimilarity::Dot, Quantization::ScalarQuantizationI8, true) => {
                            let quantized_vector = QuantizedVector::new_scale_simd(fvecs);
                            (
                                Embedding::I8(quantized_vector.data),
                                quantized_vector.scale,
                                quantized_vector.norm,
                                0,
                                0,
                            )
                        }
                        (VectorSimilarity::Dot, Quantization::ScalarQuantizationI8, false) => {
                            let quantized_vector = QuantizedVector::new_scale(fvecs);
                            (
                                Embedding::I8(quantized_vector.data),
                                quantized_vector.scale,
                                quantized_vector.norm,
                                0,
                                0,
                            )
                        }
                        (VectorSimilarity::Euclidean, Quantization::ScalarQuantizationI8, true) => {
                            let non_affine =
                                index_ref.shard_vec[0].read().await.max_vector_value == f32::MIN;
                            if non_affine {
                                let quantized_vector = QuantizedVector::new_scale_norm_simd(fvecs);
                                (
                                    Embedding::I8(quantized_vector.data),
                                    quantized_vector.scale,
                                    quantized_vector.norm,
                                    0,
                                    0,
                                )
                            } else {
                                let mut min_vector_value =
                                    index_ref.shard_vec[0].read().await.min_vector_value;
                                let mut max_vector_value =
                                    index_ref.shard_vec[0].read().await.max_vector_value;
                                let quantized_vector = QuantizedVector::new_scale_norm_affine_simd(
                                    &mut min_vector_value,
                                    &mut max_vector_value,
                                    fvecs,
                                );
                                (
                                    Embedding::I8(quantized_vector.data),
                                    quantized_vector.scale,
                                    quantized_vector.norm,
                                    quantized_vector.zero_point,
                                    quantized_vector.sum_q,
                                )
                            }
                        }

                        (_, Quantization::TurboQuantI8, true) => {
                            let quantized_vector =
                                index_ref.turbo_quant.quantize_f32_i8_simd(fvecs);

                            (
                                Embedding::I8(quantized_vector.data),
                                quantized_vector.scale,
                                quantized_vector.norm,
                                quantized_vector.zero_point,
                                quantized_vector.sum_q,
                            )
                        }
                        (
                            VectorSimilarity::Euclidean,
                            Quantization::ScalarQuantizationI8,
                            false,
                        ) => {
                            let non_affine =
                                index_ref.shard_vec[0].read().await.max_vector_value == f32::MIN;
                            if non_affine {
                                let quantized_vector = QuantizedVector::new_scale_norm(fvecs);
                                (
                                    Embedding::I8(quantized_vector.data),
                                    quantized_vector.scale,
                                    quantized_vector.norm,
                                    0,
                                    0,
                                )
                            } else {
                                let mut min_vector_value =
                                    index_ref.shard_vec[0].read().await.min_vector_value;
                                let mut max_vector_value =
                                    index_ref.shard_vec[0].read().await.max_vector_value;
                                let quantized_vector = QuantizedVector::new_scale_norm_affine(
                                    &mut min_vector_value,
                                    &mut max_vector_value,
                                    fvecs,
                                );
                                (
                                    Embedding::I8(quantized_vector.data),
                                    quantized_vector.scale,
                                    quantized_vector.norm,
                                    quantized_vector.zero_point,
                                    quantized_vector.sum_q,
                                )
                            }
                        }

                        (_, Quantization::TurboQuantI8, false) => {
                            let quantized_vector = index_ref.turbo_quant.quantize_f32_i8(fvecs);
                            (
                                Embedding::I8(quantized_vector.data),
                                quantized_vector.scale,
                                quantized_vector.norm,
                                quantized_vector.zero_point,
                                quantized_vector.sum_q,
                            )
                        }
                        (_, Quantization::None, _) => (qv, 0.0, 0.0, 0, 0),
                    }
                } else {
                    (qv, 0.0, 0.0, 0, 0)
                }
            } else if let Some(embedding_model) = index_ref.embedding_model_option.as_ref() {
                let fvecs = embedding_model
                    .encode(std::slice::from_ref(&query_string))
                    .remove(0);
                if index_ref.quantization == Quantization::ScalarQuantizationI8
                    || index_ref.quantization == Quantization::TurboQuantI8
                {
                    (
                        if index_ref.is_simd {
                            unsafe { quantize_f32_to_i8_simd(&fvecs) }
                        } else {
                            quantize_f32_to_i8(&fvecs)
                        },
                        1.0,
                        0.0,
                        0,
                        0,
                    )
                } else {
                    (Embedding::F32(fvecs), 0.0, 0.0, 0, 0)
                }
            } else {
                println!(
                    "No/invalid query_vector specified for vector search in external vector index"
                );
                let result_object: SearchResult = Default::default();
                return result_object;
            })
        } else {
            None
        };

        for shard in index_ref.shard_vec.iter() {
            let query_string_clone = query_string.clone();
            let query_vector_clone = query_vector.clone();
            let shard_clone = shard.clone();
            let query_type_clone = query_type_default.clone();
            let search_mode_clone = search_mode.clone();
            let result_type_clone = result_type.clone();
            let field_filter_clone = field_filter.clone();
            let query_facets_clone = query_facets.clone();
            let facet_filter_clone = facet_filter.clone();
            let result_sort_clone = result_sort.clone();
            let shard_id = shard.read().await.index_config.id;
            let Some(source) = selected.get(&(shard_id as usize)).copied() else {
                continue;
            };
            let shard_uncommitted = planned_include_uncommitted(include_uncommitted, source);

            result_object_list.push(INDEX_RUNTIME.handle().spawn(async move {
                match search_mode_clone {
                    SearchMode::Lexical => {
                        let mut rlo_lexical = shard_clone
                            .search_lexical_shard(
                                query_string_clone,
                                query_type_clone,
                                enable_empty_query,
                                0,
                                offset + length,
                                result_type_clone,
                                shard_uncommitted,
                                field_filter_clone,
                                query_facets_clone,
                                facet_filter_clone,
                                result_sort_clone,
                            )
                            .await;

                        if aggregate_results {
                            for result in rlo_lexical.results.iter_mut() {
                                result.doc_id = (result.doc_id * shard_number) + shard_id as usize;
                            }
                        }
                        (Some(rlo_lexical), None)
                    }
                    SearchMode::Vector {
                        similarity_threshold,
                        ann_mode: cluster_search,
                    } => {
                        let mut rlo_vector = shard_clone
                            .search_vector_shard(
                                query_string_clone,
                                query_vector_clone,
                                offset + length,
                                result_type_clone,
                                shard_uncommitted,
                                similarity_threshold,
                                cluster_search,
                                field_filter_clone,
                                query_facets_clone,
                                facet_filter_clone,
                            )
                            .await;

                        if aggregate_results {
                            for result in rlo_vector.results.iter_mut() {
                                result.doc_id = (result.doc_id * shard_number) + shard_id as usize;
                            }
                        }
                        (None, Some(rlo_vector))
                    }
                    SearchMode::Hybrid {
                        similarity_threshold,
                        ann_mode,
                    } => {
                        let mut rlo_lexical = shard_clone
                            .search_lexical_shard(
                                query_string_clone.clone(),
                                query_type_clone,
                                enable_empty_query,
                                0,
                                offset + length,
                                result_type_clone.clone(),
                                shard_uncommitted,
                                field_filter_clone.clone(),
                                query_facets_clone.clone(),
                                facet_filter_clone.clone(),
                                result_sort_clone,
                            )
                            .await;

                        if aggregate_results {
                            for result in rlo_lexical.results.iter_mut() {
                                result.doc_id = (result.doc_id * shard_number) + shard_id as usize;
                            }
                        }
                        let mut rlo_vector = shard_clone
                            .search_vector_shard(
                                query_string_clone,
                                query_vector_clone,
                                offset + length,
                                result_type_clone,
                                shard_uncommitted,
                                similarity_threshold,
                                ann_mode,
                                field_filter_clone,
                                query_facets_clone,
                                facet_filter_clone,
                            )
                            .await;

                        if aggregate_results {
                            for result in rlo_vector.results.iter_mut() {
                                result.doc_id = (result.doc_id * shard_number) + shard_id as usize;
                            }
                        }
                        (Some(rlo_lexical), Some(rlo_vector))
                    }
                }
            }));
        }

        let mut result_object: SearchResult = Default::default();

        let mut result_facets: AHashMap<String, (AHashMap<String, usize>, u32)> = AHashMap::new();
        if result_type != ResultType::Topk {
            for query_facet in query_facets.iter() {
                match query_facet {
                    QueryFacet::String16 {
                        field,
                        prefix: _,
                        length,
                    } => {
                        result_facets.insert(field.into(), (AHashMap::new(), *length as u32));
                    }
                    QueryFacet::StringSet16 {
                        field,
                        prefix: _,
                        length,
                    } => {
                        result_facets.insert(field.into(), (AHashMap::new(), *length as u32));
                    }
                    QueryFacet::String32 {
                        field,
                        prefix: _,
                        length,
                    } => {
                        result_facets.insert(field.into(), (AHashMap::new(), *length));
                    }
                    QueryFacet::StringSet32 {
                        field,
                        prefix: _,
                        length,
                    } => {
                        result_facets.insert(field.into(), (AHashMap::new(), *length));
                    }
                    QueryFacet::Timestamp {
                        field,
                        range_type: _,
                        ranges: _,
                    } => {
                        result_facets.insert(field.into(), (AHashMap::new(), u16::MAX as u32));
                    }

                    QueryFacet::U8 {
                        field,
                        range_type: _,
                        ranges: _,
                    } => {
                        result_facets.insert(field.into(), (AHashMap::new(), u16::MAX as u32));
                    }
                    QueryFacet::U16 {
                        field,
                        range_type: _,
                        ranges: _,
                    } => {
                        result_facets.insert(field.into(), (AHashMap::new(), u16::MAX as u32));
                    }
                    QueryFacet::U32 {
                        field,
                        range_type: _,
                        ranges: _,
                    } => {
                        result_facets.insert(field.into(), (AHashMap::new(), u16::MAX as u32));
                    }
                    QueryFacet::U64 {
                        field,
                        range_type: _,
                        ranges: _,
                    } => {
                        result_facets.insert(field.into(), (AHashMap::new(), u16::MAX as u32));
                    }
                    QueryFacet::I8 {
                        field,
                        range_type: _,
                        ranges: _,
                    } => {
                        result_facets.insert(field.into(), (AHashMap::new(), u16::MAX as u32));
                    }
                    QueryFacet::I16 {
                        field,
                        range_type: _,
                        ranges: _,
                    } => {
                        result_facets.insert(field.into(), (AHashMap::new(), u16::MAX as u32));
                    }
                    QueryFacet::I32 {
                        field,
                        range_type: _,
                        ranges: _,
                    } => {
                        result_facets.insert(field.into(), (AHashMap::new(), u16::MAX as u32));
                    }
                    QueryFacet::I64 {
                        field,
                        range_type: _,
                        ranges: _,
                    } => {
                        result_facets.insert(field.into(), (AHashMap::new(), u16::MAX as u32));
                    }
                    QueryFacet::F32 {
                        field,
                        range_type: _,
                        ranges: _,
                    } => {
                        result_facets.insert(field.into(), (AHashMap::new(), u16::MAX as u32));
                    }
                    QueryFacet::F64 {
                        field,
                        range_type: _,
                        ranges: _,
                    } => {
                        result_facets.insert(field.into(), (AHashMap::new(), u16::MAX as u32));
                    }
                    QueryFacet::Point {
                        field,
                        range_type: _,
                        ranges: _,
                        base: _,
                        unit: _,
                    } => {
                        result_facets.insert(field.into(), (AHashMap::new(), u16::MAX as u32));
                    }

                    _ => {}
                }
            }
        }

        let mut result_object_results_lexical: Vec<Result> = Vec::new();
        let mut result_object_results_vector: Vec<Result> = Vec::new();

        for result_object_shard in result_object_list {
            let mut rlo_shard_hybrid_options = result_object_shard.await.unwrap();

            match search_mode {
                SearchMode::Lexical => {
                    let rlo_shard_lexical = rlo_shard_hybrid_options.0.as_mut().unwrap();
                    if aggregate_results {
                        result_object_results_lexical.append(&mut rlo_shard_lexical.results)
                    };
                    result_object.count_total += rlo_shard_lexical.count_total;
                    if result_object.query_terms.is_empty() {
                        result_object.query_terms = rlo_shard_lexical.query_terms.clone()
                    };
                }
                SearchMode::Vector {
                    similarity_threshold: _,
                    ann_mode: _,
                } => {
                    let rlo_shard_vector = rlo_shard_hybrid_options.1.as_mut().unwrap();
                    if aggregate_results {
                        result_object_results_vector.append(&mut rlo_shard_vector.results)
                    };
                    result_object.observed_vector_count += rlo_shard_vector.observed_vector_count;
                    result_object.observed_cluster_count += rlo_shard_vector.observed_cluster_count;
                    result_object.count_total += rlo_shard_vector.count_total;
                    if result_object.query_terms.is_empty() {
                        result_object.query_terms = query_string
                            .to_lowercase()
                            .split_whitespace()
                            .map(|s| s.trim_matches(['\"', '+', '-', '|']).to_string())
                            .filter(|s| !s.is_empty())
                            .collect::<Vec<String>>();
                    };
                }
                SearchMode::Hybrid {
                    similarity_threshold: _,
                    ann_mode: _,
                } => {
                    let rlo_shard_lexical = rlo_shard_hybrid_options.0.as_mut().unwrap();
                    let rlo_shard_vector = rlo_shard_hybrid_options.1.as_mut().unwrap();
                    if aggregate_results {
                        result_object_results_lexical.append(&mut rlo_shard_lexical.results);
                        result_object_results_vector.append(&mut rlo_shard_vector.results);
                    }
                    result_object.count_total += rlo_shard_lexical
                        .count_total
                        .max(rlo_shard_vector.count_total);
                    result_object.observed_vector_count += rlo_shard_vector.observed_vector_count;
                    result_object.observed_cluster_count += rlo_shard_vector.observed_cluster_count;
                    if result_object.query_terms.is_empty() {
                        result_object.query_terms = rlo_shard_lexical.query_terms.clone()
                    };
                }
            };
            if let Some(rlo_shard_lexical) = rlo_shard_hybrid_options.0
                && !rlo_shard_lexical.facets.is_empty()
            {
                for facet in rlo_shard_lexical.facets.iter() {
                    if let Some(existing) = result_facets.get_mut(facet.0) {
                        for (key, value) in facet.1.iter() {
                            *existing.0.entry(key.clone()).or_insert(0) += value;
                        }
                    };
                }
            }
            if let Some(rlo_shard_vector) = rlo_shard_hybrid_options.1
                && !rlo_shard_vector.facets.is_empty()
            {
                for facet in rlo_shard_vector.facets.iter() {
                    if let Some(existing) = result_facets.get_mut(facet.0) {
                        for (key, value) in facet.1.iter() {
                            *existing.0.entry(key.clone()).or_insert(0) += value;
                        }
                    };
                }
            }
        }
        if aggregate_results {
            match search_mode {
                SearchMode::Lexical => {
                    #[cfg(feature = "vb")]
                    result_object_results_lexical
                        .iter_mut()
                        .for_each(|r| r.lexical_score = r.score);
                    #[cfg(feature = "vb")]
                    result_object_results_lexical
                        .iter_mut()
                        .for_each(|r| r.source = ResultSource::Lexical);

                    result_object.results = result_object_results_lexical;
                }
                SearchMode::Vector {
                    similarity_threshold: _,
                    ann_mode: _,
                } => {
                    result_object.results = result_object_results_vector;
                }
                SearchMode::Hybrid {
                    similarity_threshold: _,
                    ann_mode: _,
                } => {
                    let k = 0.6;
                    let mut rrf_results: AHashMap<usize, Result> = AHashMap::new();
                    for (i, result) in result_object_results_lexical
                        .iter()
                        .sorted_by(|a, b| b.score.partial_cmp(&a.score).unwrap())
                        .enumerate()
                    {
                        rrf_results.insert(
                            result.doc_id,
                            Result {
                                doc_id: result.doc_id,
                                score: 1.0 / (k + i as f32),
                                #[cfg(feature = "vb")]
                                lexical_score: result.score,
                                #[cfg(feature = "vb")]
                                source: ResultSource::Lexical,
                                ..Default::default()
                            },
                        );
                    }
                    for (i, result) in result_object_results_vector
                        .iter()
                        .sorted_by(|a, b| b.score.partial_cmp(&a.score).unwrap())
                        .enumerate()
                    {
                        let rrf_score = 1.0 / (k + i as f32);

                        #[cfg(feature = "vb")]
                        rrf_results
                            .entry(result.doc_id)
                            .and_modify(|e| {
                                e.score += rrf_score;

                                e.field_id = result.field_id;
                                e.chunk_id = result.chunk_id;
                                e.level_id = result.level_id;
                                e.shard_id = result.shard_id;
                                e.cluster_id = result.cluster_id;
                                e.cluster_score = result.cluster_score;
                                e.vector_score = result.vector_score;
                                e.source = ResultSource::Hybrid;
                            })
                            .or_insert(Result {
                                doc_id: result.doc_id,
                                score: rrf_score,

                                field_id: result.field_id,
                                chunk_id: result.chunk_id,
                                level_id: result.level_id,
                                shard_id: result.shard_id,
                                cluster_id: result.cluster_id,
                                cluster_score: result.cluster_score,
                                vector_score: result.vector_score,
                                lexical_score: 0.0,
                                source: ResultSource::Vector,
                            });

                        #[cfg(not(feature = "vb"))]
                        rrf_results
                            .entry(result.doc_id)
                            .and_modify(|e| {
                                e.score += rrf_score;
                            })
                            .or_insert(Result {
                                doc_id: result.doc_id,
                                score: rrf_score,
                            });
                    }
                    result_object.results = rrf_results.into_values().collect();
                }
            };
        }

        for (key, value) in result_facets.iter_mut() {
            let sum = value
                .0
                .iter()
                .sorted_unstable_by(|a, b| b.1.cmp(a.1))
                .map(|(a, c)| (a.clone(), *c))
                .take(value.1 as usize)
                .collect::<Vec<_>>();
            result_object.facets.insert(key.clone(), sum);
        }

        if aggregate_results {
            let mut result_sort_index: Vec<ResultSortIndex> = Vec::new();
            if !result_sort.is_empty() {
                for rs in result_sort.iter() {
                    if rs.field == "_id" {
                        result_sort_index.push(ResultSortIndex {
                            idx: usize::MAX,
                            order: rs.order.clone(),
                            base: &rs.base,
                        });
                        continue;
                    }
                    if rs.field == "_score" {
                        result_sort_index.push(ResultSortIndex {
                            idx: usize::MAX - 1,
                            order: rs.order.clone(),
                            base: &rs.base,
                        });
                        continue;
                    }

                    if let Some(idx) = index_ref.shard_vec[0]
                        .read()
                        .await
                        .facets_map
                        .get(&rs.field)
                    {
                        result_sort_index.push(ResultSortIndex {
                            idx: *idx,
                            order: rs.order.clone(),
                            base: &rs.base,
                        });
                    }
                }
                let shard_vec =
                    futures::future::join_all(index_ref.shard_vec.iter().map(|s| s.read())).await;
                result_object.results.sort_by(|a, b| {
                    result_ordering_root(
                        &shard_vec,
                        shard_number,
                        query_string.is_empty() && query_vector.is_none(),
                        &result_sort_index,
                        *b,
                        *a,
                    )
                });
            } else {
                if query_string.is_empty() && query_vector.is_none() {
                    result_object
                        .results
                        .sort_by_key(|b| cmp::Reverse(b.doc_id));
                } else {
                    result_object
                        .results
                        .sort_by(|a, b| b.score.partial_cmp(&a.score).unwrap());
                }
            }

            if offset > 0 {
                result_object.results = if offset >= result_object.results.len() {
                    Vec::new()
                } else {
                    result_object.results.split_off(offset)
                };
            }

            if result_object.results.len() > length {
                result_object.results.truncate(length);
            }

            result_object.offset = search_request.offset;
            result_object.length = search_request.length;
            result_object.count = result_object.results.len();

            if result_type == ResultType::Topk {
                result_object.count_total = result_object.count;
            }
        }

        result_object.original_query = original_query;
        result_object.query = query_string.clone();
        if let Some(suggestions) = suggestions {
            result_object.suggestions = suggestions.into_iter().map(|s| s.term.clone()).collect();
        }

        if let Some(return_documents_option) = &search_request.return_documents {
            let mut documents: Vec<Document> = Vec::new();

            let return_fields_filter = HashSet::from_iter(return_documents_option.fields.clone());
            let highlighter_option = if return_documents_option.highlights.is_empty() {
                None
            } else {
                Some(
                    highlighter(
                        self,
                        return_documents_option.highlights.clone(),
                        result_object.query_terms.clone(),
                    )
                    .await,
                )
            };

            for result in result_object.results.iter() {
                let mut doc = if !index_ref.stored_field_names.is_empty()
                    && let Ok(doc) = index_ref
                        .get_document(
                            result.doc_id,
                            search_request.include_uncommitted,
                            &highlighter_option,
                            &return_fields_filter,
                            &return_documents_option.distance_fields,
                        )
                        .await
                {
                    doc
                } else {
                    Document::new()
                };

                doc.insert("_id".to_string(), result.doc_id.into());
                doc.insert("_score".to_string(), result.score.into());
                documents.push(doc);
            }
            result_object.documents = documents;
        }

        result_object
    }
}

/// Non-recursive binary search of non-consecutive u64 values in a slice of bytes
#[inline(never)]
pub(crate) fn binary_search(
    byte_array: &[u8],
    len: usize,
    key_hash: u64,
    key_head_size: usize,
) -> i64 {
    let mut left = 0i64;
    let mut right = len as i64 - 1;
    while left <= right {
        let mid = (left + right) / 2;

        let pivot = read_u64(byte_array, mid as usize * key_head_size);
        match pivot.cmp(&key_hash) {
            cmp::Ordering::Equal => {
                return mid;
            }
            cmp::Ordering::Less => left = mid + 1,
            cmp::Ordering::Greater => right = mid - 1,
        }
    }
    -1
}

/// Decode posting_list_object and blocks on demand from mmap, instead keepping all posting_list_object and blocks for all keys in ram
#[inline(always)]
pub(crate) fn decode_posting_list_count(
    segment: &SegmentIndex,
    index: &Shard,
    key_hash1: u64,
    previous: bool,
) -> Option<u32> {
    let offset = if previous { 1 } else { 0 };

    let mut posting_count_list = 0u32;
    let mut found = false;

    if segment.byte_array_blocks_pointer.len() <= offset {
        return None;
    }

    let block_id_last = segment.byte_array_blocks_pointer.len() - 1 - offset;
    for pointer in segment
        .byte_array_blocks_pointer
        .iter()
        .take(block_id_last + 1)
    {
        let key_count = pointer.2 as usize;

        let byte_array =
            &index.index_file_mmap[pointer.0 - (key_count * index.key_head_size)..pointer.0];
        let key_index = binary_search(byte_array, key_count, key_hash1, index.key_head_size);

        if key_index >= 0 {
            found = true;
            let key_address = key_index as usize * index.key_head_size;
            let posting_count = read_u16(byte_array, key_address + 8);
            posting_count_list += posting_count as u32 + 1;
        }
    }

    if found {
        Some(posting_count_list)
    } else {
        None
    }
}

#[inline(always)]
pub(crate) fn decode_posting_list_counts(
    segment: &SegmentIndex,
    index: &Shard,
    key_hash1: u64,
) -> Option<(u32, u32, u32, u32)> {
    let mut posting_count_list = 0u32;
    let mut posting_count_ngram_1_compressed = 0;
    let mut posting_count_ngram_2_compressed = 0;
    let mut posting_count_ngram_3_compressed = 0;
    let mut posting_count_ngram_1 = 0;
    let mut posting_count_ngram_2 = 0;
    let mut posting_count_ngram_3 = 0;
    let mut found = false;

    let read_flag = key_hash1 & 0b111 > 0;

    if segment.byte_array_blocks_pointer.is_empty() {
        return None;
    }

    for pointer in segment.byte_array_blocks_pointer.iter() {
        let key_count = pointer.2 as usize;

        let byte_array =
            &index.index_file_mmap[pointer.0 - (key_count * index.key_head_size)..pointer.0];
        let key_index = binary_search(byte_array, key_count, key_hash1, index.key_head_size);

        if key_index >= 0 {
            found = true;
            let key_address = key_index as usize * index.key_head_size;
            let posting_count = read_u16(byte_array, key_address + 8);

            match index.key_head_size {
                20 => {}
                22 => {
                    if read_flag {
                        posting_count_ngram_1_compressed = read_u8(byte_array, key_address + 14);
                        posting_count_ngram_2_compressed = read_u8(byte_array, key_address + 15);
                    }
                }
                _ => {
                    if read_flag {
                        posting_count_ngram_1_compressed = read_u8(byte_array, key_address + 14);
                        posting_count_ngram_2_compressed = read_u8(byte_array, key_address + 15);
                        posting_count_ngram_3_compressed = read_u8(byte_array, key_address + 16);
                    }
                }
            }
            posting_count_list += posting_count as u32 + 1;
        }
    }

    if found {
        match index.key_head_size {
            20 => {}
            22 => {
                if read_flag {
                    posting_count_ngram_1 =
                        DOCUMENT_LENGTH_COMPRESSION[posting_count_ngram_1_compressed as usize];
                    posting_count_ngram_2 =
                        DOCUMENT_LENGTH_COMPRESSION[posting_count_ngram_2_compressed as usize];
                }
            }
            _ => {
                if read_flag {
                    posting_count_ngram_1 =
                        DOCUMENT_LENGTH_COMPRESSION[posting_count_ngram_1_compressed as usize];
                    posting_count_ngram_2 =
                        DOCUMENT_LENGTH_COMPRESSION[posting_count_ngram_2_compressed as usize];
                    posting_count_ngram_3 =
                        DOCUMENT_LENGTH_COMPRESSION[posting_count_ngram_3_compressed as usize];
                }
            }
        }

        Some((
            posting_count_list,
            posting_count_ngram_1,
            posting_count_ngram_2,
            posting_count_ngram_3,
        ))
    } else {
        None
    }
}

/// Decode posting_list_object and blocks on demand from mmap, instead keepping all posting_list_object and blocks for all keys in ram
#[inline(always)]
pub(crate) fn decode_posting_list_object(
    segment: &SegmentIndex,
    shard: &Shard,
    key_hash1: u64,
    calculate_score: bool,
) -> Option<PostingListObjectIndex> {
    let mut posting_count_list = 0u32;
    let mut max_list_score = 0.0;
    let mut blocks_owned: Vec<BlockObjectIndex> = Vec::new();
    let mut posting_count_ngram_1_compressed = 0;
    let mut posting_count_ngram_2_compressed = 0;
    let mut posting_count_ngram_3_compressed = 0;
    let mut posting_count_ngram_1 = 0;
    let mut posting_count_ngram_2 = 0;
    let mut posting_count_ngram_3 = 0;

    let read_flag = key_hash1 & 0b111 > 0;

    for (block_id, pointer) in segment.byte_array_blocks_pointer.iter().enumerate() {
        let key_count = pointer.2 as usize;

        let byte_array =
            &shard.index_file_mmap[pointer.0 - (key_count * shard.key_head_size)..pointer.0];
        let key_index = binary_search(byte_array, key_count, key_hash1, shard.key_head_size);

        if key_index >= 0 {
            let key_address = key_index as usize * shard.key_head_size;
            let posting_count = read_u16(byte_array, key_address + 8);

            let max_docid = read_u16(byte_array, key_address + 10);
            let max_p_docid = read_u16(byte_array, key_address + 12);
            match shard.key_head_size {
                20 => {}
                22 => {
                    if read_flag {
                        posting_count_ngram_1_compressed = read_u8(byte_array, key_address + 14);
                        posting_count_ngram_2_compressed = read_u8(byte_array, key_address + 15);
                    }
                }
                _ => {
                    if read_flag {
                        posting_count_ngram_1_compressed = read_u8(byte_array, key_address + 14);
                        posting_count_ngram_2_compressed = read_u8(byte_array, key_address + 15);
                        posting_count_ngram_3_compressed = read_u8(byte_array, key_address + 16);
                    }
                }
            }

            let pointer_pivot_p_docid = read_u16(byte_array, key_address + shard.key_head_size - 6);
            let compression_type_pointer =
                read_u32(byte_array, key_address + shard.key_head_size - 4);

            posting_count_list += posting_count as u32 + 1;

            let block_object_index = BlockObjectIndex {
                max_block_score: 0.0,
                block_id: block_id as u32,
                posting_count,
                max_docid,
                max_p_docid,
                pointer_pivot_p_docid,
                compression_type_pointer,
            };
            blocks_owned.push(block_object_index);
        }
    }

    if !blocks_owned.is_empty() {
        if calculate_score {
            match shard.key_head_size {
                20 => {}
                22 => {
                    if read_flag {
                        posting_count_ngram_1 =
                            DOCUMENT_LENGTH_COMPRESSION[posting_count_ngram_1_compressed as usize];
                        posting_count_ngram_2 =
                            DOCUMENT_LENGTH_COMPRESSION[posting_count_ngram_2_compressed as usize];
                    }
                }
                _ => {
                    if read_flag {
                        posting_count_ngram_1 =
                            DOCUMENT_LENGTH_COMPRESSION[posting_count_ngram_1_compressed as usize];
                        posting_count_ngram_2 =
                            DOCUMENT_LENGTH_COMPRESSION[posting_count_ngram_2_compressed as usize];
                        posting_count_ngram_3 =
                            DOCUMENT_LENGTH_COMPRESSION[posting_count_ngram_3_compressed as usize];
                    }
                }
            }

            let ngram_type =
                FromPrimitive::from_u64(key_hash1 & 0b111).unwrap_or(NgramType::SingleTerm);

            for block in blocks_owned.iter_mut() {
                block.max_block_score = get_max_score(
                    shard,
                    segment,
                    posting_count_ngram_1,
                    posting_count_ngram_2,
                    posting_count_ngram_3,
                    posting_count_list,
                    block.block_id as usize,
                    block.max_docid as usize,
                    block.max_p_docid as usize,
                    block.pointer_pivot_p_docid as usize,
                    block.compression_type_pointer,
                    &ngram_type,
                );

                if block.max_block_score > max_list_score {
                    max_list_score = block.max_block_score
                }
            }
        }

        let posting_list_object_index = PostingListObjectIndex {
            posting_count: posting_count_list,
            posting_count_ngram_1,
            posting_count_ngram_2,
            posting_count_ngram_3,
            max_list_score,
            blocks: blocks_owned,
            position_range_previous: 0,
            ..Default::default()
        };

        Some(posting_list_object_index)
    } else {
        None
    }
}

pub(crate) fn set_facet_filter_sparse(
    shard_ref: &Shard,
    facet_filter: &[FacetFilter],
) -> Vec<FilterSparse> {
    let mut facet_filter_sparse: Vec<FilterSparse> = Vec::new();
    if !facet_filter.is_empty() {
        facet_filter_sparse = vec![FilterSparse::None; shard_ref.facets.len()];
        for facet_filter_item in facet_filter.iter() {
            match &facet_filter_item {
                FacetFilter::U8 { field, filter } => {
                    if let Some(idx) = shard_ref.facets_map.get(field)
                        && shard_ref.facets[*idx].field_type == FieldType::U8
                    {
                        facet_filter_sparse[*idx] = FilterSparse::U8(filter.clone())
                    }
                }
                FacetFilter::U16 { field, filter } => {
                    if let Some(idx) = shard_ref.facets_map.get(field)
                        && shard_ref.facets[*idx].field_type == FieldType::U16
                    {
                        facet_filter_sparse[*idx] = FilterSparse::U16(filter.clone())
                    }
                }
                FacetFilter::U32 { field, filter } => {
                    if let Some(idx) = shard_ref.facets_map.get(field)
                        && shard_ref.facets[*idx].field_type == FieldType::U32
                    {
                        facet_filter_sparse[*idx] = FilterSparse::U32(filter.clone())
                    }
                }
                FacetFilter::U64 { field, filter } => {
                    if let Some(idx) = shard_ref.facets_map.get(field)
                        && shard_ref.facets[*idx].field_type == FieldType::U64
                    {
                        facet_filter_sparse[*idx] = FilterSparse::U64(filter.clone())
                    }
                }
                FacetFilter::I8 { field, filter } => {
                    if let Some(idx) = shard_ref.facets_map.get(field)
                        && shard_ref.facets[*idx].field_type == FieldType::I8
                    {
                        facet_filter_sparse[*idx] = FilterSparse::I8(filter.clone())
                    }
                }
                FacetFilter::I16 { field, filter } => {
                    if let Some(idx) = shard_ref.facets_map.get(field)
                        && shard_ref.facets[*idx].field_type == FieldType::I16
                    {
                        facet_filter_sparse[*idx] = FilterSparse::I16(filter.clone())
                    }
                }
                FacetFilter::I32 { field, filter } => {
                    if let Some(idx) = shard_ref.facets_map.get(field)
                        && shard_ref.facets[*idx].field_type == FieldType::I32
                    {
                        facet_filter_sparse[*idx] = FilterSparse::I32(filter.clone())
                    }
                }
                FacetFilter::I64 { field, filter } => {
                    if let Some(idx) = shard_ref.facets_map.get(field)
                        && shard_ref.facets[*idx].field_type == FieldType::I64
                    {
                        facet_filter_sparse[*idx] = FilterSparse::I64(filter.clone())
                    }
                }
                FacetFilter::Timestamp { field, filter } => {
                    if let Some(idx) = shard_ref.facets_map.get(field)
                        && shard_ref.facets[*idx].field_type == FieldType::Timestamp
                    {
                        facet_filter_sparse[*idx] = FilterSparse::Timestamp(filter.clone())
                    }
                }
                FacetFilter::F32 { field, filter } => {
                    if let Some(idx) = shard_ref.facets_map.get(field)
                        && shard_ref.facets[*idx].field_type == FieldType::F32
                    {
                        facet_filter_sparse[*idx] = FilterSparse::F32(filter.clone())
                    }
                }
                FacetFilter::F64 { field, filter } => {
                    if let Some(idx) = shard_ref.facets_map.get(field)
                        && shard_ref.facets[*idx].field_type == FieldType::F64
                    {
                        facet_filter_sparse[*idx] = FilterSparse::F64(filter.clone())
                    }
                }

                FacetFilter::String16 { field, filter } => {
                    if let Some(idx) = shard_ref.facets_map.get(field) {
                        let facet = &shard_ref.facets[*idx];
                        if shard_ref.facets[*idx].field_type == FieldType::String16 {
                            let mut string_id_vec = Vec::new();
                            for value in filter.iter() {
                                let key = [value.clone()];
                                if let Some(facet_value_id) = facet.values.get_index_of(&key[0]) {
                                    string_id_vec.push(facet_value_id as u16);
                                }
                            }
                            facet_filter_sparse[*idx] = FilterSparse::String16(string_id_vec);
                        }
                    }
                }

                FacetFilter::StringSet16 { field, filter } => {
                    if let Some(idx) = shard_ref.facets_map.get(field) {
                        let facet = &shard_ref.facets[*idx];
                        if shard_ref.facets[*idx].field_type == FieldType::StringSet16 {
                            let mut string_id_vec = Vec::new();
                            for value in filter.iter() {
                                let key = [value.clone()];
                                if let Some(facet_value_id) =
                                    facet.values.get_index_of(&key.join("_"))
                                {
                                    string_id_vec.push(facet_value_id as u16);
                                }
                                if let Some(facet_value_ids) = shard_ref
                                    .string_set_to_single_term_id_vec[*idx]
                                    .get(&value.clone())
                                {
                                    for code in facet_value_ids.iter() {
                                        string_id_vec.push(*code as u16);
                                    }
                                }
                            }
                            facet_filter_sparse[*idx] = FilterSparse::String16(string_id_vec);
                        }
                    }
                }

                FacetFilter::String32 { field, filter } => {
                    if let Some(idx) = shard_ref.facets_map.get(field) {
                        let facet = &shard_ref.facets[*idx];

                        if shard_ref.facets[*idx].field_type == FieldType::String32 {
                            let mut string_id_vec = Vec::new();
                            for value in filter.iter() {
                                let key = [value.clone()];
                                if let Some(facet_value_id) = facet.values.get_index_of(&key[0]) {
                                    string_id_vec.push(facet_value_id as u32);
                                }
                            }
                            facet_filter_sparse[*idx] = FilterSparse::String32(string_id_vec);
                        }
                    }
                }

                FacetFilter::StringSet32 { field, filter } => {
                    if let Some(idx) = shard_ref.facets_map.get(field) {
                        let facet = &shard_ref.facets[*idx];
                        if shard_ref.facets[*idx].field_type == FieldType::StringSet32 {
                            let mut string_id_vec = Vec::new();
                            for value in filter.iter() {
                                let key = [value.clone()];
                                if let Some(facet_value_id) =
                                    facet.values.get_index_of(&key.join("_"))
                                {
                                    string_id_vec.push(facet_value_id as u32);
                                }
                                if let Some(facet_value_ids) = shard_ref
                                    .string_set_to_single_term_id_vec[*idx]
                                    .get(&value.clone())
                                {
                                    for code in facet_value_ids.iter() {
                                        string_id_vec.push(*code);
                                    }
                                }
                            }
                            facet_filter_sparse[*idx] = FilterSparse::String32(string_id_vec);
                        }
                    }
                }

                FacetFilter::Point { field, filter } => {
                    if let Some(idx) = shard_ref.facets_map.get(field)
                        && shard_ref.facets[*idx].field_type == FieldType::Point
                    {
                        facet_filter_sparse[*idx] = FilterSparse::Point(
                            filter.0.clone(),
                            filter.1.clone(),
                            filter.2.clone(),
                            point_distance_to_morton_range(&filter.0, filter.1.end, &filter.2),
                        );
                    }
                }
            }
        }
    }
    facet_filter_sparse
}

pub(crate) fn set_query_facets(
    shard_ref: &Shard,
    search_result: &mut SearchResultObject,
    query_facets: &[QueryFacet],
) -> bool {
    let mut is_range_facet = false;
    if !query_facets.is_empty() {
        search_result.query_facets = vec![ResultFacet::default(); shard_ref.facets.len()];
        for query_facet in query_facets.iter() {
            match &query_facet {
                QueryFacet::U8 {
                    field,
                    range_type,
                    ranges,
                } => {
                    if let Some(idx) = shard_ref.facets_map.get(field)
                        && shard_ref.facets[*idx].field_type == FieldType::U8
                        && !ranges.is_empty()
                    {
                        is_range_facet = true;
                        search_result.query_facets[*idx] = ResultFacet {
                            field: field.clone(),
                            length: u16::MAX as u32,
                            ranges: Ranges::U8(range_type.clone(), ranges.clone()),
                            ..Default::default()
                        };
                    }
                }
                QueryFacet::U16 {
                    field,
                    range_type,
                    ranges,
                } => {
                    if let Some(idx) = shard_ref.facets_map.get(field)
                        && shard_ref.facets[*idx].field_type == FieldType::U16
                        && !ranges.is_empty()
                    {
                        is_range_facet = true;
                        search_result.query_facets[*idx] = ResultFacet {
                            field: field.clone(),
                            length: u16::MAX as u32,
                            ranges: Ranges::U16(range_type.clone(), ranges.clone()),
                            ..Default::default()
                        };
                    }
                }
                QueryFacet::U32 {
                    field,
                    range_type,
                    ranges,
                } => {
                    if let Some(idx) = shard_ref.facets_map.get(field)
                        && shard_ref.facets[*idx].field_type == FieldType::U32
                        && !ranges.is_empty()
                    {
                        is_range_facet = true;
                        search_result.query_facets[*idx] = ResultFacet {
                            field: field.clone(),
                            length: u16::MAX as u32,
                            ranges: Ranges::U32(range_type.clone(), ranges.clone()),
                            ..Default::default()
                        };
                    }
                }
                QueryFacet::U64 {
                    field,
                    range_type,
                    ranges,
                } => {
                    if let Some(idx) = shard_ref.facets_map.get(field)
                        && shard_ref.facets[*idx].field_type == FieldType::U64
                        && !ranges.is_empty()
                    {
                        is_range_facet = true;
                        search_result.query_facets[*idx] = ResultFacet {
                            field: field.clone(),
                            length: u16::MAX as u32,
                            ranges: Ranges::U64(range_type.clone(), ranges.clone()),
                            ..Default::default()
                        };
                    }
                }
                QueryFacet::I8 {
                    field,
                    range_type,
                    ranges,
                } => {
                    if let Some(idx) = shard_ref.facets_map.get(field)
                        && shard_ref.facets[*idx].field_type == FieldType::I8
                        && !ranges.is_empty()
                    {
                        is_range_facet = true;
                        search_result.query_facets[*idx] = ResultFacet {
                            field: field.clone(),
                            length: u16::MAX as u32,
                            ranges: Ranges::I8(range_type.clone(), ranges.clone()),
                            ..Default::default()
                        };
                    }
                }
                QueryFacet::I16 {
                    field,
                    range_type,
                    ranges,
                } => {
                    if let Some(idx) = shard_ref.facets_map.get(field)
                        && shard_ref.facets[*idx].field_type == FieldType::I16
                        && !ranges.is_empty()
                    {
                        is_range_facet = true;
                        search_result.query_facets[*idx] = ResultFacet {
                            field: field.clone(),
                            length: u16::MAX as u32,
                            ranges: Ranges::I16(range_type.clone(), ranges.clone()),
                            ..Default::default()
                        };
                    }
                }
                QueryFacet::I32 {
                    field,
                    range_type,
                    ranges,
                } => {
                    if let Some(idx) = shard_ref.facets_map.get(field)
                        && shard_ref.facets[*idx].field_type == FieldType::I32
                        && !ranges.is_empty()
                    {
                        is_range_facet = true;
                        search_result.query_facets[*idx] = ResultFacet {
                            field: field.clone(),
                            length: u16::MAX as u32,
                            ranges: Ranges::I32(range_type.clone(), ranges.clone()),
                            ..Default::default()
                        };
                    }
                }
                QueryFacet::I64 {
                    field,
                    range_type,
                    ranges,
                } => {
                    if let Some(idx) = shard_ref.facets_map.get(field)
                        && shard_ref.facets[*idx].field_type == FieldType::I64
                        && !ranges.is_empty()
                    {
                        is_range_facet = true;
                        search_result.query_facets[*idx] = ResultFacet {
                            field: field.clone(),
                            length: u16::MAX as u32,
                            ranges: Ranges::I64(range_type.clone(), ranges.clone()),
                            ..Default::default()
                        };
                    }
                }
                QueryFacet::Timestamp {
                    field,
                    range_type,
                    ranges,
                } => {
                    if let Some(idx) = shard_ref.facets_map.get(field)
                        && shard_ref.facets[*idx].field_type == FieldType::Timestamp
                        && !ranges.is_empty()
                    {
                        is_range_facet = true;
                        search_result.query_facets[*idx] = ResultFacet {
                            field: field.clone(),
                            length: u16::MAX as u32,
                            ranges: Ranges::Timestamp(range_type.clone(), ranges.clone()),
                            ..Default::default()
                        };
                    }
                }
                QueryFacet::F32 {
                    field,
                    range_type,
                    ranges,
                } => {
                    if let Some(idx) = shard_ref.facets_map.get(field)
                        && shard_ref.facets[*idx].field_type == FieldType::F32
                        && !ranges.is_empty()
                    {
                        is_range_facet = true;
                        search_result.query_facets[*idx] = ResultFacet {
                            field: field.clone(),
                            length: u16::MAX as u32,
                            ranges: Ranges::F32(range_type.clone(), ranges.clone()),
                            ..Default::default()
                        };
                    }
                }
                QueryFacet::F64 {
                    field,
                    range_type,
                    ranges,
                } => {
                    if let Some(idx) = shard_ref.facets_map.get(field)
                        && shard_ref.facets[*idx].field_type == FieldType::F64
                        && !ranges.is_empty()
                    {
                        is_range_facet = true;
                        search_result.query_facets[*idx] = ResultFacet {
                            field: field.clone(),
                            length: u16::MAX as u32,
                            ranges: Ranges::F64(range_type.clone(), ranges.clone()),
                            ..Default::default()
                        };
                    }
                }
                QueryFacet::String16 {
                    field,
                    prefix,
                    length,
                } => {
                    if let Some(idx) = shard_ref.facets_map.get(field)
                        && shard_ref.facets[*idx].field_type == FieldType::String16
                    {
                        search_result.query_facets[*idx] = ResultFacet {
                            field: field.clone(),
                            prefix: prefix.clone(),
                            length: *length as u32,
                            ..Default::default()
                        }
                    }
                }
                QueryFacet::StringSet16 {
                    field,
                    prefix,
                    length,
                } => {
                    if let Some(idx) = shard_ref.facets_map.get(field)
                        && shard_ref.facets[*idx].field_type == FieldType::StringSet16
                    {
                        search_result.query_facets[*idx] = ResultFacet {
                            field: field.clone(),
                            prefix: prefix.clone(),
                            length: *length as u32,
                            ..Default::default()
                        }
                    }
                }

                QueryFacet::String32 {
                    field,
                    prefix,
                    length,
                } => {
                    if let Some(idx) = shard_ref.facets_map.get(field)
                        && shard_ref.facets[*idx].field_type == FieldType::String32
                    {
                        search_result.query_facets[*idx] = ResultFacet {
                            field: field.clone(),
                            prefix: prefix.clone(),
                            length: *length,
                            ..Default::default()
                        }
                    }
                }
                QueryFacet::StringSet32 {
                    field,
                    prefix,
                    length,
                } => {
                    if let Some(idx) = shard_ref.facets_map.get(field)
                        && shard_ref.facets[*idx].field_type == FieldType::StringSet32
                    {
                        search_result.query_facets[*idx] = ResultFacet {
                            field: field.clone(),
                            prefix: prefix.clone(),
                            length: *length,
                            ..Default::default()
                        }
                    }
                }

                QueryFacet::Point {
                    field,
                    range_type,
                    ranges,
                    base,
                    unit,
                } => {
                    if let Some(idx) = shard_ref.facets_map.get(field)
                        && shard_ref.facets[*idx].field_type == FieldType::Point
                        && !ranges.is_empty()
                    {
                        is_range_facet = true;
                        search_result.query_facets[*idx] = ResultFacet {
                            field: field.clone(),
                            length: u16::MAX as u32,
                            ranges: Ranges::Point(
                                range_type.clone(),
                                ranges.clone(),
                                base.clone(),
                                unit.clone(),
                            ),
                            ..Default::default()
                        };
                    }
                }
                QueryFacet::None => {}
            };
        }
    }
    is_range_facet
}

pub(crate) fn get_query_facets(
    shard_ref: &Shard,
    search_result: &mut SearchResultObject,
    query_string: &str,
    enable_empty_query: bool,
    query_facets: Vec<QueryFacet>,
    result_object: &mut SearchResult,
    facet_cap: u32,
) {
    if !search_result.query_facets.is_empty() {
        result_object.facets = if query_string.is_empty() && !enable_empty_query {
            shard_ref
                .get_index_string_facets_shard(query_facets)
                .unwrap_or_default()
        } else {
            let mut facets: AHashMap<String, Facet> = AHashMap::new();
            for (i, facet) in search_result.query_facets.iter_mut().enumerate() {
                if facet.length == 0 || facet.values.is_empty() {
                    continue;
                }

                let v = if facet.ranges == Ranges::None {
                    if shard_ref.facets[i].values.is_empty() {
                        continue;
                    }
                    if shard_ref.facets[i].field_type == FieldType::StringSet16
                        || shard_ref.facets[i].field_type == FieldType::StringSet32
                    {
                        let mut hash_map: AHashMap<String, usize> = AHashMap::new();
                        for value in facet.values.iter() {
                            let value2 = shard_ref.facets[i]
                                .values
                                .get_index(*value.0 as usize)
                                .unwrap();

                            for term in value2.1.0.iter() {
                                *hash_map.entry(term.clone()).or_insert(0) += value.1;
                            }
                        }

                        hash_map
                            .iter()
                            .sorted_unstable_by(|a, b| b.1.cmp(a.1))
                            .map(|(a, c)| (a.clone(), *c))
                            .filter(|(a, _c)| {
                                facet.prefix.is_empty() || a.starts_with(&facet.prefix)
                            })
                            .take(facet.length.max(facet_cap) as usize)
                            .collect::<Vec<_>>()
                    } else {
                        facet
                            .values
                            .iter()
                            .sorted_unstable_by(|a, b| b.1.cmp(a.1))
                            .map(|(a, c)| {
                                (
                                    shard_ref.facets[i]
                                        .values
                                        .get_index(*a as usize)
                                        .unwrap()
                                        .0
                                        .clone(),
                                    *c,
                                )
                            })
                            .filter(|(a, _c)| {
                                facet.prefix.is_empty() || a.starts_with(&facet.prefix)
                            })
                            .take(facet.length.max(facet_cap) as usize)
                            .collect::<Vec<_>>()
                    }
                } else {
                    let range_type = match &facet.ranges {
                        Ranges::U8(range_type, _ranges) => range_type.clone(),
                        Ranges::U16(range_type, _ranges) => range_type.clone(),
                        Ranges::U32(range_type, _ranges) => range_type.clone(),
                        Ranges::U64(range_type, _ranges) => range_type.clone(),
                        Ranges::I8(range_type, _ranges) => range_type.clone(),
                        Ranges::I16(range_type, _ranges) => range_type.clone(),
                        Ranges::I32(range_type, _ranges) => range_type.clone(),
                        Ranges::I64(range_type, _ranges) => range_type.clone(),
                        Ranges::Timestamp(range_type, _ranges) => range_type.clone(),
                        Ranges::F32(range_type, _ranges) => range_type.clone(),
                        Ranges::F64(range_type, _ranges) => range_type.clone(),
                        Ranges::Point(range_type, _ranges, _base, _unit) => range_type.clone(),
                        _ => RangeType::CountWithinRange,
                    };

                    match range_type {
                        RangeType::CountAboveRange => {
                            let mut sum = 0usize;
                            for value in facet
                                .values
                                .iter_mut()
                                .sorted_unstable_by(|a, b| b.0.cmp(a.0))
                            {
                                sum += *value.1;
                                *value.1 = sum;
                            }
                        }
                        RangeType::CountBelowRange => {
                            let mut sum = 0usize;
                            for value in facet
                                .values
                                .iter_mut()
                                .sorted_unstable_by(|a, b| a.0.cmp(b.0))
                            {
                                sum += *value.1;
                                *value.1 = sum;
                            }
                        }
                        RangeType::CountWithinRange => {}
                    }

                    facet
                        .values
                        .iter()
                        .sorted_unstable_by(|a, b| a.0.cmp(b.0))
                        .filter_map(|(a, c)| {
                            let range_index = *a as usize;
                            let label = match &facet.ranges {
                                Ranges::U8(_range_type, ranges) => {
                                    ranges.get(range_index).map(|value| value.0.clone())
                                }
                                Ranges::U16(_range_type, ranges) => {
                                    ranges.get(range_index).map(|value| value.0.clone())
                                }
                                Ranges::U32(_range_type, ranges) => {
                                    ranges.get(range_index).map(|value| value.0.clone())
                                }
                                Ranges::U64(_range_type, ranges) => {
                                    ranges.get(range_index).map(|value| value.0.clone())
                                }
                                Ranges::I8(_range_type, ranges) => {
                                    ranges.get(range_index).map(|value| value.0.clone())
                                }
                                Ranges::I16(_range_type, ranges) => {
                                    ranges.get(range_index).map(|value| value.0.clone())
                                }
                                Ranges::I32(_range_type, ranges) => {
                                    ranges.get(range_index).map(|value| value.0.clone())
                                }
                                Ranges::I64(_range_type, ranges) => {
                                    ranges.get(range_index).map(|value| value.0.clone())
                                }
                                Ranges::Timestamp(_range_type, ranges) => {
                                    ranges.get(range_index).map(|value| value.0.clone())
                                }
                                Ranges::F32(_range_type, ranges) => {
                                    ranges.get(range_index).map(|value| value.0.clone())
                                }
                                Ranges::F64(_range_type, ranges) => {
                                    ranges.get(range_index).map(|value| value.0.clone())
                                }
                                Ranges::Point(_range_type, ranges, _base, _unit) => {
                                    ranges.get(range_index).map(|value| value.0.clone())
                                }
                                _ => return None,
                            }?;

                            Some((label, *c))
                        })
                        .filter(|(a, _c)| facet.prefix.is_empty() || a.starts_with(&facet.prefix))
                        .collect::<Vec<_>>()
                };
                if !v.is_empty() {
                    facets.insert(facet.field.clone(), v);
                }
            }
            facets
        };
    }
}

#[allow(clippy::too_many_arguments)]
#[allow(async_fn_in_trait)]
pub(crate) trait SearchLexicalShard {
    async fn search_lexical_shard(
        &self,
        query_string: String,
        query_type_default: QueryType,
        enable_empty_query: bool,
        offset: usize,
        length: usize,
        result_type: ResultType,
        include_uncommitted: bool,
        field_filter: Vec<String>,
        query_facets: Vec<QueryFacet>,
        facet_filter: Vec<FacetFilter>,
        result_sort: Vec<ResultSort>,
    ) -> SearchResult;
}

impl SearchLexicalShard for ShardArc {
    async fn search_lexical_shard(
        &self,
        query_string: String,
        query_type_default: QueryType,
        enable_empty_query: bool,
        offset: usize,
        length: usize,
        result_type: ResultType,
        include_uncommitted: bool,
        field_filter: Vec<String>,
        query_facets: Vec<QueryFacet>,
        facet_filter: Vec<FacetFilter>,
        result_sort: Vec<ResultSort>,
    ) -> SearchResult {
        let mut result_object: SearchResult = Default::default();
        let shard_ref = self.read().await;
        if !shard_ref.is_lexical_indexing {
            return result_object;
        }
        let include_uncommitted = include_uncommitted && answers_uncommitted(&shard_ref);

        let mut query_type_mut = query_type_default;
        let facet_cap = if shard_ref.shard_number == 1 {
            0
        } else {
            u32::MAX
        };

        let mut result_type = result_type;
        if length == 0 && result_type != ResultType::Count {
            if result_type == ResultType::Topk {
                return result_object;
            }
            result_type = ResultType::Count;
        }

        if shard_ref.segments_index.is_empty() {
            return result_object;
        }
        let mut field_filter_set: AHashSet<u16> = AHashSet::new();
        for item in field_filter.iter() {
            match shard_ref.schema_map.get(item) {
                Some(value) => {
                    if value.index_lexical {
                        field_filter_set.insert(value.indexed_field_id as u16);
                    }
                }
                None => {
                    println!("field not found: {}", item)
                }
            }
        }

        let mut result_sort_index: Vec<ResultSortIndex> = Vec::new();
        if !result_sort.is_empty() && result_type != ResultType::Count {
            for rs in result_sort.iter() {
                if rs.field == "_id" {
                    result_sort_index.push(ResultSortIndex {
                        idx: usize::MAX,
                        order: rs.order.clone(),
                        base: &rs.base,
                    });
                    continue;
                }
                if rs.field == "_score" {
                    result_sort_index.push(ResultSortIndex {
                        idx: usize::MAX - 1,
                        order: rs.order.clone(),
                        base: &rs.base,
                    });
                    continue;
                }

                if let Some(idx) = shard_ref.facets_map.get(&rs.field) {
                    result_sort_index.push(ResultSortIndex {
                        idx: *idx,
                        order: rs.order.clone(),
                        base: &rs.base,
                    });
                }
            }
        }

        let heap_size = if result_type != ResultType::Count {
            cmp::min(offset + length, shard_ref.indexed_doc_count)
        } else {
            0
        };
        let mut search_result = SearchResultObject {
            topk_candidates: MinHeap::new(
                heap_size,
                &shard_ref,
                query_string.is_empty(),
                &result_sort_index,
            ),
            query_facets: Vec::new(),
            skip_facet_count: false,
        };

        let facet_filter_sparse = set_facet_filter_sparse(&shard_ref, &facet_filter);

        let is_range_facet = set_query_facets(&shard_ref, &mut search_result, &query_facets);

        let result_count_arc = Arc::new(AtomicUsize::new(0));
        let result_count_uncommitted_arc = Arc::new(AtomicUsize::new(0));

        'fallback: loop {
            let mut unique_terms: AHashMap<String, TermObject> = AHashMap::new();
            let mut non_unique_terms: Vec<NonUniqueTermObject> = Vec::new();
            let mut nonunique_terms_count = 0u32;
            tokenizer(
                &shard_ref,
                &query_string,
                &mut unique_terms,
                &mut non_unique_terms,
                shard_ref.index_config.tokenizer,
                shard_ref.segment_number_mask,
                &mut nonunique_terms_count,
                u16::MAX as u32,
                MAX_POSITIONS_PER_TERM,
                true,
                &mut query_type_mut,
                shard_ref.index_config.ngram_indexing,
                0,
                1,
            )
            .await;

            if include_uncommitted && shard_ref.uncommitted {
                shard_ref.search_lexical_shard_uncommitted(
                    &unique_terms,
                    &non_unique_terms,
                    &mut query_type_mut,
                    &result_type,
                    &field_filter_set,
                    &facet_filter_sparse,
                    &mut search_result,
                    &result_count_uncommitted_arc,
                    offset + length,
                );
            }
            let mut query_list_map: AHashMap<u64, PostingListObjectQuery> = AHashMap::new();
            let mut query_list: Vec<PostingListObjectQuery>;

            let mut not_query_list_map: AHashMap<u64, PostingListObjectQuery> = AHashMap::new();
            let mut not_query_list: Vec<PostingListObjectQuery>;

            let mut non_unique_query_list: Vec<NonUniquePostingListObjectQuery> = Vec::new();
            let mut preceding_ngram_count = 0;

            let mut blocks_vec: Vec<Vec<BlockObjectIndex>> = Vec::new();

            let mut not_found_terms_hashset: AHashSet<u64> = AHashSet::new();
            for non_unique_term in non_unique_terms.iter() {
                let term = unique_terms.get(&non_unique_term.term).unwrap();
                let key0: u32 = term.key0;
                let key_hash: u64 = term.key_hash;
                let term_no_diacritics_umlaut_case = &non_unique_term.term;

                let mut idf = 0.0;
                let mut idf_ngram1 = 0.0;
                let mut idf_ngram2 = 0.0;
                let mut idf_ngram3 = 0.0;

                let mut term_index_unique = 0;
                if non_unique_term.op == QueryType::Not {
                    let query_list_map_len = not_query_list_map.len();
                    let not_query_list_option = not_query_list_map.get(&key_hash);
                    if not_query_list_option.is_none()
                        && !not_found_terms_hashset.contains(&key_hash)
                    {
                        let posting_count;
                        let max_list_score;
                        let blocks;
                        let blocks_len;
                        let found_plo = if shard_ref.index_config.access_type == AccessType::Mmap {
                            let posting_list_object_index_option = decode_posting_list_object(
                                &shard_ref.segments_index[key0 as usize],
                                &shard_ref,
                                key_hash,
                                false,
                            );
                            if let Some(plo) = posting_list_object_index_option {
                                posting_count = plo.posting_count;
                                max_list_score = plo.max_list_score;
                                blocks = &DUMMY_VEC;
                                blocks_len = plo.blocks.len();
                                blocks_vec.push(plo.blocks);
                                true
                            } else {
                                posting_count = 0;
                                max_list_score = 0.0;
                                blocks = &DUMMY_VEC;
                                blocks_len = 0;
                                false
                            }
                        } else {
                            let posting_list_object_index_option = shard_ref.segments_index
                                [key0 as usize]
                                .segment
                                .get(&key_hash);
                            if let Some(plo) = posting_list_object_index_option {
                                posting_count = plo.posting_count;
                                max_list_score = plo.max_list_score;
                                blocks_len = plo.blocks.len();
                                blocks = &plo.blocks;
                                true
                            } else {
                                posting_count = 0;
                                max_list_score = 0.0;
                                blocks = &DUMMY_VEC;
                                blocks_len = 0;
                                false
                            }
                        };
                        if found_plo {
                            let value_new = PostingListObjectQuery {
                                posting_count,
                                max_list_score,
                                blocks,
                                blocks_index: blocks_vec.len(),
                                p_block_max: blocks_len as i32,
                                term: term_no_diacritics_umlaut_case.clone(),
                                key0,
                                term_index_unique: query_list_map_len,
                                idf,
                                idf_ngram1,
                                idf_ngram2,
                                idf_ngram3,
                                ngram_type: non_unique_term.ngram_type.clone(),
                                ..Default::default()
                            };
                            not_query_list_map.insert(key_hash, value_new);
                        } else {
                            not_found_terms_hashset.insert(key_hash);
                        }
                    }
                } else {
                    let query_list_map_len = query_list_map.len();
                    let mut found = true;
                    let query_list_option = query_list_map.get(&key_hash);
                    match query_list_option {
                        None => {
                            if !not_found_terms_hashset.contains(&key_hash) {
                                let posting_count;
                                let posting_count_ngram_1;
                                let posting_count_ngram_2;
                                let posting_count_ngram_3;
                                let max_list_score;
                                let blocks;
                                let blocks_len;
                                let found_plo =
                                    if shard_ref.index_config.access_type == AccessType::Mmap {
                                        let posting_list_object_index_option =
                                            decode_posting_list_object(
                                                &shard_ref.segments_index[key0 as usize],
                                                &shard_ref,
                                                key_hash,
                                                true,
                                            );
                                        if let Some(plo) = posting_list_object_index_option {
                                            posting_count = plo.posting_count;
                                            posting_count_ngram_1 = plo.posting_count_ngram_1;
                                            posting_count_ngram_2 = plo.posting_count_ngram_2;
                                            posting_count_ngram_3 = plo.posting_count_ngram_3;
                                            max_list_score = plo.max_list_score;
                                            blocks = &DUMMY_VEC;
                                            blocks_len = plo.blocks.len();
                                            blocks_vec.push(plo.blocks);
                                            true
                                        } else {
                                            posting_count = 0;
                                            posting_count_ngram_1 = 0;
                                            posting_count_ngram_2 = 0;
                                            posting_count_ngram_3 = 0;
                                            max_list_score = 0.0;
                                            blocks = &DUMMY_VEC;
                                            blocks_len = 0;
                                            false
                                        }
                                    } else {
                                        let posting_list_object_index_option =
                                            shard_ref.segments_index[key0 as usize]
                                                .segment
                                                .get(&key_hash);

                                        if let Some(plo) = posting_list_object_index_option {
                                            posting_count = plo.posting_count;
                                            posting_count_ngram_1 = plo.posting_count_ngram_1;
                                            posting_count_ngram_2 = plo.posting_count_ngram_2;
                                            posting_count_ngram_3 = plo.posting_count_ngram_3;
                                            max_list_score = plo.max_list_score;
                                            blocks_len = plo.blocks.len();
                                            blocks = &plo.blocks;
                                            true
                                        } else {
                                            posting_count = 0;
                                            posting_count_ngram_1 = 0;
                                            posting_count_ngram_2 = 0;
                                            posting_count_ngram_3 = 0;
                                            max_list_score = 0.0;
                                            blocks = &DUMMY_VEC;
                                            blocks_len = 0;
                                            false
                                        }
                                    };

                                if found_plo {
                                    if result_type != ResultType::Count {
                                        if non_unique_term.ngram_type == NgramType::SingleTerm
                                            || shard_ref.index_config.lexical_similarity
                                                == LexicalSimilarity::Bm25fProximity
                                        {
                                            idf = (((shard_ref.indexed_doc_count as f32
                                                - posting_count as f32
                                                + 0.5)
                                                / (posting_count as f32 + 0.5))
                                                + 1.0)
                                                .ln();
                                        } else if non_unique_term.ngram_type == NgramType::NgramFF
                                            || non_unique_term.ngram_type == NgramType::NgramRF
                                            || non_unique_term.ngram_type == NgramType::NgramFR
                                        {
                                            idf_ngram1 = (((shard_ref.indexed_doc_count as f32
                                                - posting_count_ngram_1 as f32
                                                + 0.5)
                                                / (posting_count_ngram_1 as f32 + 0.5))
                                                + 1.0)
                                                .ln();

                                            idf_ngram2 = (((shard_ref.indexed_doc_count as f32
                                                - posting_count_ngram_2 as f32
                                                + 0.5)
                                                / (posting_count_ngram_2 as f32 + 0.5))
                                                + 1.0)
                                                .ln();
                                        } else {
                                            idf_ngram1 = (((shard_ref.indexed_doc_count as f32
                                                - posting_count_ngram_1 as f32
                                                + 0.5)
                                                / (posting_count_ngram_1 as f32 + 0.5))
                                                + 1.0)
                                                .ln();

                                            idf_ngram2 = (((shard_ref.indexed_doc_count as f32
                                                - posting_count_ngram_2 as f32
                                                + 0.5)
                                                / (posting_count_ngram_2 as f32 + 0.5))
                                                + 1.0)
                                                .ln();

                                            idf_ngram3 = (((shard_ref.indexed_doc_count as f32
                                                - posting_count_ngram_3 as f32
                                                + 0.5)
                                                / (posting_count_ngram_3 as f32 + 0.5))
                                                + 1.0)
                                                .ln();
                                        }
                                    }
                                    let value_new = PostingListObjectQuery {
                                        posting_count,
                                        max_list_score,
                                        blocks,
                                        blocks_index: blocks_vec.len(),
                                        p_block_max: blocks_len as i32,
                                        term: term_no_diacritics_umlaut_case.clone(),
                                        key0,
                                        term_index_unique: query_list_map_len,
                                        idf,
                                        idf_ngram1,
                                        idf_ngram2,
                                        idf_ngram3,
                                        ngram_type: non_unique_term.ngram_type.clone(),
                                        op: non_unique_term.op.clone(),
                                        ..Default::default()
                                    };
                                    term_index_unique = value_new.term_index_unique;
                                    query_list_map.insert(key_hash, value_new);
                                } else {
                                    if non_unique_term.op == QueryType::Intersection
                                        || non_unique_term.op == QueryType::Phrase
                                    {
                                        break 'fallback;
                                    }
                                    not_found_terms_hashset.insert(key_hash);
                                    found = false;
                                }
                            }
                        }
                        Some(value) => {
                            term_index_unique = value.term_index_unique;
                        }
                    }

                    if found && non_unique_term.op == QueryType::Phrase {
                        let nu_plo = NonUniquePostingListObjectQuery {
                            term_index_unique,
                            term_index_nonunique: non_unique_query_list.len()
                                + preceding_ngram_count,
                            pos: 0,
                            p_pos: 0,
                            positions_pointer: 0,
                            positions_count: 0,
                            byte_array: &DUMMY_VEC_8,
                            field_vec: SmallVec::new(),
                            p_field: 0,
                            key0,
                            is_embedded: false,
                            embedded_positions: [0; 4],
                        };

                        match non_unique_term.ngram_type {
                            NgramType::SingleTerm => {}
                            NgramType::NgramFF | NgramType::NgramRF | NgramType::NgramFR => {
                                preceding_ngram_count += 1
                            }
                            _ => preceding_ngram_count += 2,
                        };

                        non_unique_query_list.push(nu_plo);
                    }
                }
                match term.ngram_type {
                    NgramType::SingleTerm => {}
                    NgramType::NgramFF | NgramType::NgramRF | NgramType::NgramFR => {
                        result_object
                            .query_terms
                            .push(term.term_ngram_1.to_string());
                        result_object
                            .query_terms
                            .push(term.term_ngram_0.to_string());
                    }
                    _ => {
                        result_object
                            .query_terms
                            .push(term.term_ngram_2.to_string());
                        result_object
                            .query_terms
                            .push(term.term_ngram_1.to_string());
                        result_object
                            .query_terms
                            .push(term.term_ngram_0.to_string());
                    }
                };
                {
                    result_object.query_terms.push(term.term.to_string());
                }
            }
            not_query_list = not_query_list_map.into_values().collect();
            query_list = query_list_map.into_values().collect();

            if shard_ref.index_config.access_type == AccessType::Mmap {
                for plo in query_list.iter_mut() {
                    plo.blocks = &blocks_vec[plo.blocks_index - 1]
                }
                for plo in not_query_list.iter_mut() {
                    plo.blocks = &blocks_vec[plo.blocks_index - 1]
                }
            }

            let query_list_len = query_list.len();
            let non_unique_query_list_len = non_unique_query_list.len();
            let mut matching_blocks: i32 = 0;
            let query_term_count = non_unique_terms.len();
            if query_list_len == 0 {
                if enable_empty_query && query_string.is_empty() {
                    search_iterator_shard(
                        &shard_ref,
                        result_type,
                        include_uncommitted,
                        &result_count_arc,
                        &mut search_result,
                        offset + length,
                        &facet_filter_sparse,
                    )
                    .await;
                }
            } else if query_list_len == 1 {
                if !(shard_ref.uncommitted && include_uncommitted)
                    && offset + length <= 1000
                    && not_query_list.is_empty()
                    && field_filter_set.is_empty()
                    && shard_ref.delete_hashset.is_empty()
                    && facet_filter_sparse.is_empty()
                    && !is_range_facet
                    && result_sort_index.is_empty()
                    && let Some(stopword_result_object) = shard_ref
                        .frequentword_results
                        .get(&non_unique_terms[0].term)
                {
                    result_object.query = stopword_result_object.query.clone();
                    result_object
                        .query_terms
                        .clone_from(&stopword_result_object.query_terms);
                    result_object.count = stopword_result_object.count;
                    result_object.count_total = stopword_result_object.count_total;
                    if result_type != ResultType::Count {
                        result_object
                            .results
                            .clone_from(&stopword_result_object.results);
                        if offset > 0 {
                            result_object.results.drain(..offset);
                        }
                        if length < 1000 {
                            result_object.results.truncate(length);
                        }
                    }

                    if !search_result.query_facets.is_empty() && result_type != ResultType::Topk {
                        let mut facets: AHashMap<String, Facet> = AHashMap::new();
                        for facet in search_result.query_facets.iter() {
                            if facet.length == 0
                                || stopword_result_object.facets[&facet.field].is_empty()
                            {
                                continue;
                            }

                            let v = stopword_result_object.facets[&facet.field]
                                .iter()
                                .sorted_unstable_by(|a, b| b.1.cmp(&a.1))
                                .map(|(a, c)| (a.clone(), *c))
                                .filter(|(a, _c)| {
                                    facet.prefix.is_empty() || a.starts_with(&facet.prefix)
                                })
                                .take(facet.length.max(facet_cap) as usize)
                                .collect::<Vec<_>>();
                            if !v.is_empty() {
                                facets.insert(facet.field.clone(), v);
                            }
                        }
                        result_object.facets = facets;
                    };

                    return result_object;
                }

                single_blockid(
                    &shard_ref,
                    &mut non_unique_query_list,
                    &mut query_list,
                    &mut not_query_list,
                    &result_count_arc,
                    &mut search_result,
                    offset + length,
                    &result_type,
                    &field_filter_set,
                    &facet_filter_sparse,
                    &mut matching_blocks,
                )
                .await;
            } else if query_type_mut == QueryType::Union {
                search_result.skip_facet_count = true;
                if result_type == ResultType::Count && query_list_len != 2 {
                    let required_terms = query_list
                        .iter()
                        .filter(|plo| plo.op == QueryType::Intersection)
                        .count();
                    if required_terms == 0 {
                        union_blockid(
                            &shard_ref,
                            &mut non_unique_query_list,
                            &mut query_list,
                            &mut not_query_list,
                            &result_count_arc,
                            &mut search_result,
                            offset + length,
                            &result_type,
                            &field_filter_set,
                            &facet_filter_sparse,
                            0,
                        )
                        .await;
                    } else {
                        let mut query_list_required_terms = query_list
                            .into_iter()
                            .filter(|plo| plo.op == QueryType::Intersection)
                            .collect::<Vec<_>>();
                        if query_list_required_terms.len() == 1
                            && field_filter_set.is_empty()
                            && facet_filter_sparse.is_empty()
                            && shard_ref.delete_hashset.is_empty()
                        {
                            result_count_arc.fetch_add(
                                query_list_required_terms[0].posting_count as usize,
                                Ordering::Relaxed,
                            );
                        } else if query_list_required_terms.len() == 1 {
                            single_blockid(
                                &shard_ref,
                                &mut non_unique_query_list,
                                &mut query_list_required_terms,
                                &mut not_query_list,
                                &result_count_arc,
                                &mut search_result,
                                offset + length,
                                &ResultType::Count,
                                &field_filter_set,
                                &facet_filter_sparse,
                                &mut matching_blocks,
                            )
                            .await;
                        } else {
                            intersection_blockid(
                                &shard_ref,
                                &mut non_unique_query_list,
                                &mut query_list_required_terms,
                                &mut not_query_list,
                                &result_count_arc,
                                &mut search_result,
                                offset + length,
                                &ResultType::Count,
                                &field_filter_set,
                                &facet_filter_sparse,
                                &mut matching_blocks,
                                false,
                                query_term_count,
                            )
                            .await;
                        }
                    }
                } else if SPEEDUP_FLAG
                    && query_list_len == 2
                    && search_result.query_facets.is_empty()
                    && facet_filter_sparse.is_empty()
                    && search_result.topk_candidates.result_sort.is_empty()
                    && shard_ref.delete_hashset.is_empty()
                {
                    if result_type == ResultType::Count
                        && query_list
                            .iter()
                            .filter(|plo| plo.op == QueryType::Intersection)
                            .count()
                            == 1
                    {
                        let query_list_required_terms = query_list
                            .into_iter()
                            .filter(|plo| plo.op == QueryType::Intersection)
                            .collect::<Vec<_>>();
                        result_count_arc.fetch_add(
                            query_list_required_terms[0].posting_count as usize,
                            Ordering::Relaxed,
                        );
                    } else {
                        union_docid_2(
                            &shard_ref,
                            &mut non_unique_query_list,
                            &mut query_list,
                            &mut not_query_list,
                            &result_count_arc,
                            &mut search_result,
                            offset + length,
                            &result_type,
                            &field_filter_set,
                            &facet_filter_sparse,
                            &mut matching_blocks,
                            query_term_count,
                        )
                        .await;
                    }
                } else if SPEEDUP_FLAG
                    && search_result.topk_candidates.result_sort.is_empty()
                    && query_list_len <= 10
                {
                    let required_terms = query_list
                        .iter()
                        .filter(|plo| plo.op == QueryType::Intersection)
                        .count();
                    let mut query_queue = Vec::from([QueueObject {
                        query_list: query_list.clone(),
                        query_index: 0,
                        max_score: f32::MAX,
                    }]);
                    if required_terms == 0 {
                        union_docid_3(
                            &shard_ref,
                            &mut non_unique_query_list,
                            &mut query_queue,
                            &mut not_query_list,
                            &result_count_arc,
                            &mut search_result,
                            offset + length,
                            &result_type,
                            &field_filter_set,
                            &facet_filter_sparse,
                            &mut matching_blocks,
                            0,
                            query_term_count,
                            0,
                            required_terms,
                        )
                        .await;
                    } else {
                        if result_type != ResultType::Count {
                            union_docid_3(
                                &shard_ref,
                                &mut non_unique_query_list,
                                &mut query_queue,
                                &mut not_query_list,
                                &result_count_arc,
                                &mut search_result,
                                offset + length,
                                &ResultType::Topk,
                                &field_filter_set,
                                &facet_filter_sparse,
                                &mut matching_blocks,
                                0,
                                query_term_count,
                                0,
                                required_terms,
                            )
                            .await;
                        }

                        if result_type != ResultType::Topk {
                            result_count_arc.store(0, Ordering::Relaxed);
                            let mut query_list_required_terms = query_list
                                .into_iter()
                                .filter(|plo| plo.op == QueryType::Intersection)
                                .collect::<Vec<_>>();
                            if query_list_required_terms.len() == 1 {
                                if field_filter_set.is_empty()
                                    && facet_filter_sparse.is_empty()
                                    && shard_ref.delete_hashset.is_empty()
                                {
                                    result_count_arc.fetch_add(
                                        query_list_required_terms[0].posting_count as usize,
                                        Ordering::Relaxed,
                                    );
                                } else {
                                    single_blockid(
                                        &shard_ref,
                                        &mut non_unique_query_list,
                                        &mut query_list_required_terms,
                                        &mut not_query_list,
                                        &result_count_arc,
                                        &mut search_result,
                                        offset + length,
                                        &ResultType::Count,
                                        &field_filter_set,
                                        &facet_filter_sparse,
                                        &mut matching_blocks,
                                    )
                                    .await;
                                }
                            } else {
                                intersection_blockid(
                                    &shard_ref,
                                    &mut non_unique_query_list,
                                    &mut query_list_required_terms,
                                    &mut not_query_list,
                                    &result_count_arc,
                                    &mut search_result,
                                    offset + length,
                                    &ResultType::Count,
                                    &field_filter_set,
                                    &facet_filter_sparse,
                                    &mut matching_blocks,
                                    false,
                                    query_term_count,
                                )
                                .await;
                            }
                        }
                    }
                } else {
                    union_blockid(
                        &shard_ref,
                        &mut non_unique_query_list,
                        &mut query_list,
                        &mut not_query_list,
                        &result_count_arc,
                        &mut search_result,
                        offset + length,
                        &result_type,
                        &field_filter_set,
                        &facet_filter_sparse,
                        0,
                    )
                    .await;
                }
            } else {
                intersection_blockid(
                    &shard_ref,
                    &mut non_unique_query_list,
                    &mut query_list,
                    &mut not_query_list,
                    &result_count_arc,
                    &mut search_result,
                    offset + length,
                    &result_type,
                    &field_filter_set,
                    &facet_filter_sparse,
                    &mut matching_blocks,
                    query_type_mut == QueryType::Phrase && non_unique_query_list_len >= 2,
                    query_term_count,
                )
                .await;

                if shard_ref.enable_fallback
                    && (result_count_arc.load(Ordering::Relaxed) < offset + length)
                {
                    continue 'fallback;
                }
            }

            break;
        }

        result_object.count = search_result.topk_candidates.current_heap_size;

        if search_result.topk_candidates.current_heap_size > offset {
            result_object.results = mem::take(&mut search_result.topk_candidates._elements);

            if search_result.topk_candidates.current_heap_size < offset + length {
                result_object
                    .results
                    .truncate(search_result.topk_candidates.current_heap_size);
            }
            if result_sort.is_empty() {
                if query_string.is_empty() {
                    result_object
                        .results
                        .sort_by_key(|b| cmp::Reverse(b.doc_id));
                } else {
                    result_object
                        .results
                        .sort_by(|a, b| b.score.partial_cmp(&a.score).unwrap());
                }
            } else {
                result_object
                    .results
                    .sort_by(|a, b| search_result.topk_candidates.result_ordering_shard(*b, *a));
            }

            if offset > 0 {
                result_object.results.drain(..offset);
            }
        }

        result_object.count_total = result_count_uncommitted_arc.load(Ordering::Relaxed)
            + result_count_arc.load(Ordering::Relaxed);
        get_query_facets(
            &shard_ref,
            &mut search_result,
            &query_string,
            enable_empty_query,
            query_facets,
            &mut result_object,
            facet_cap,
        );

        result_object
    }
}
