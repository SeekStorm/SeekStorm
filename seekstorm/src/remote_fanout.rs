//! Planner for searching shards that may be local or remote.
//!
//! [`Search::search`](crate::search::Search::search) calls [`plan_from_cache`] when a
//! committed summary is already decoded, and [`plan_fanout`] when none is. The planner
//! chooses a source per shard and skips a shard only when its stable committed summary
//! proves it cannot match. Posting lists stay on the shard: a remote response is top-k,
//! document-frequency and average-length contributions, partial facets, and seq.

use std::cell::RefCell;
use std::cmp::Reverse;
use std::collections::{BinaryHeap, HashMap};
use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};

use base64::Engine;
use base64::engine::general_purpose::STANDARD as B64;
use futures::StreamExt;
use serde::{Deserialize, Serialize};
use tokio::sync::Notify;

use crate::oplog::{
    FacetBound, Generation, ManifestQuery, MedoidBound, bloom_contains, bloom_insert,
    close_below_threshold, prefer_local_backup, remap_doc_id,
};

const SUMMARY_BLOOM_BYTES: usize = 4096;

/// Where a shard that was not skipped is searched.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FanoutSource {
    /// Local backup whose seq has reached the committed generation.
    LocalBackup,
    /// Active replica. Used when the backup is behind, absent, or the query includes uncommitted docs.
    Active,
}

/// One shard the planner can see.
#[derive(Clone, Debug)]
pub struct ShardCandidate {
    /// Shard ordinal inside the index.
    pub shard_id: usize,
    /// Committed generation summary. Absent when the shard has not published one.
    pub generation: Option<Generation>,
    /// Seq of a local backup copy. `None` when this process has no local copy.
    pub local_backup_seq: Option<u64>,
    /// The active replica for this shard runs in this process.
    pub active_local: bool,
}

/// Shards to call and shards the summary excluded.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FanoutPlan {
    /// `(shard_id, source)` in input order, excluding skipped shards.
    pub calls: Vec<(usize, FanoutSource)>,
    /// Shard ids the committed summary proved cannot match.
    pub skipped: Vec<usize>,
}

/// One hit inside a shard, before id remapping. No postings.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct RankedHit {
    /// Doc id local to the shard.
    pub local_id: u64,
    /// Rank score. Higher is better.
    pub score: f32,
}

/// Document-frequency contribution of one term. Not a posting list.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TermDf {
    /// Term the contribution belongs to.
    pub term: String,
    /// Documents on this shard that contain the term.
    pub df: u64,
}

/// One facet value counted on this shard.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PartialFacet {
    /// Facet field name.
    pub field: String,
    /// Facet value.
    pub value: String,
    /// Documents on this shard with that value.
    pub count: u64,
}

/// What a shard returns across the session. Posting lists are not included.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct RemoteShardResult {
    /// Seq of the shard log the answer was taken from.
    pub seq: u64,
    /// Top-k hits that beat the threshold. Local ids, not global ids.
    pub hits: Vec<RankedHit>,
    /// Per-term document frequency contributed by this shard.
    pub document_frequency: Vec<TermDf>,
    /// Sum of document lengths, the numerator of average document length.
    pub sum_doc_length: u64,
    /// Documents that contributed to [`Self::sum_doc_length`].
    pub doc_count: u64,
    /// Facet counts collected on this shard.
    pub facets: Vec<PartialFacet>,
    /// The shard stopped because a later hit could not beat the threshold.
    pub closed: bool,
}

/// Query sent to one shard. The threshold is the score a hit must beat.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ShardSearchRequest {
    /// Query text.
    pub query: String,
    /// When set, the active is queried so uncommitted docs are visible.
    pub include_uncommitted: bool,
    /// Maximum hits the caller still wants.
    pub k: usize,
    /// Hits strictly below this score are not returned.
    pub threshold: f32,
}

impl RemoteShardResult {
    /// Average document length, `sum_doc_length / doc_count`.
    pub fn avgdl(&self) -> f64 {
        if self.doc_count == 0 {
            0.0
        } else {
            self.sum_doc_length as f64 / self.doc_count as f64
        }
    }
}

/// Build the committed summary the planner reads.
///
/// Terms are inserted into the generation bloom. Numeric bounds and the medoid bound
/// are the other facts a skip can use.
pub fn committed_summary(
    seq: u64,
    terms: &[&str],
    facet_bounds: Vec<FacetBound>,
    medoid_bound: Option<MedoidBound>,
) -> Generation {
    let mut bloom = vec![0u8; SUMMARY_BLOOM_BYTES];
    for term in terms {
        bloom_insert(&mut bloom, term);
    }
    Generation {
        seq,
        committed_docs: 0,
        lengths: Vec::new(),
        bloom: B64.encode(bloom),
        facet_bounds,
        medoid_bound,
        fencing_token: 0,
        hash: "summary".to_string(),
        stable: true,
    }
}

/// Decode a generation bloom once, when the summary is cached.
///
/// A query then plans from these bytes and does not base64-decode again.
pub fn decode_bloom(generation: &Generation) -> Arc<[u8]> {
    let mut buf = Vec::with_capacity(SUMMARY_BLOOM_BYTES);
    if !decode_into(generation, &mut buf) {
        buf.clear();
    }
    Arc::from(buf.into_boxed_slice())
}

/// Choose a source for every shard the summary does not exclude.
///
/// A caught-up local backup serves committed search. `include_uncommitted` selects the
/// active and does not skip that shard. Count, an empty query, and a non-selective sort
/// are skipped only when the summary itself excludes the shard, which those shapes do not.
///
/// The bloom is decoded into a thread-local buffer. [`plan_from_cache`] skips that decode
/// when the membership cache already holds the bytes.
pub fn plan_fanout(
    shards: &[ShardCandidate],
    query: &ManifestQuery,
    include_uncommitted: bool,
) -> FanoutPlan {
    thread_local! {
        static BLOOM: RefCell<Vec<u8>> = RefCell::new(Vec::with_capacity(SUMMARY_BLOOM_BYTES));
    }
    BLOOM.with(|cell| {
        let mut bloom = cell.borrow_mut();
        assemble(shards, include_uncommitted, |_index, _shard, generation| {
            if term_query(query) {
                let proved = decode_into(generation, &mut bloom);
                summary_excludes(
                    generation,
                    query,
                    include_uncommitted,
                    proved.then_some(bloom.as_slice()),
                )
            } else {
                summary_excludes(generation, query, include_uncommitted, None)
            }
        })
    })
}

/// Plan from blooms decoded when the envelope was cached.
///
/// `blooms` is aligned with `shards`. This is the query path: it does not allocate a
/// decoded filter and it does not touch the network.
pub fn plan_from_cache(
    shards: &[ShardCandidate],
    blooms: &[Arc<[u8]>],
    query: &ManifestQuery,
    include_uncommitted: bool,
) -> FanoutPlan {
    assemble(shards, include_uncommitted, |index, _shard, generation| {
        let bloom = blooms
            .get(index)
            .map(Arc::as_ref)
            .filter(|bytes| !bytes.is_empty());
        summary_excludes(generation, query, include_uncommitted, bloom)
    })
}

fn assemble(
    shards: &[ShardCandidate],
    include_uncommitted: bool,
    mut excludes: impl FnMut(usize, &ShardCandidate, &Generation) -> bool,
) -> FanoutPlan {
    let mut calls = Vec::with_capacity(shards.len());
    let mut skipped = Vec::new();
    for (index, shard) in shards.iter().enumerate() {
        if let Some(generation) = shard.generation.as_ref()
            && excludes(index, shard, generation)
        {
            skipped.push(shard.shard_id);
            continue;
        }
        let caught_up = match (&shard.local_backup_seq, &shard.generation) {
            (Some(local_seq), Some(generation)) => {
                prefer_local_backup(*local_seq, generation.seq, include_uncommitted)
            }
            _ => false,
        };
        // Uncommitted documents are not on a backup, even one that has caught up.
        let source = if include_uncommitted || !caught_up {
            FanoutSource::Active
        } else {
            FanoutSource::LocalBackup
        };
        calls.push((shard.shard_id, source));
    }
    FanoutPlan { calls, skipped }
}

fn term_query(query: &ManifestQuery) -> bool {
    matches!(
        query,
        ManifestQuery::And { .. } | ManifestQuery::Phrase { .. } | ManifestQuery::Or { .. }
    )
}

fn decode_into(generation: &Generation, buf: &mut Vec<u8>) -> bool {
    buf.clear();
    if B64.decode_vec(generation.bloom.as_bytes(), buf).is_err() || buf.is_empty() {
        buf.clear();
        return false;
    }
    true
}

fn summary_excludes(
    generation: &Generation,
    query: &ManifestQuery,
    include_uncommitted: bool,
    bloom: Option<&[u8]>,
) -> bool {
    // A missing, unreadable, or still-truncating summary does not prove a miss.
    // include_uncommitted still contacts every shard the summary would have skipped,
    // including the active, because uncommitted docs are not in the bloom.
    // A vector shard is skipped only when its medoid bound proves a miss:
    // `bound.lower > worst_topk`. A lower of 0 is not a skip. A missing bound is not a skip.
    if include_uncommitted || !generation.stable {
        return false;
    }
    match query {
        ManifestQuery::Count | ManifestQuery::Empty | ManifestQuery::NonSelectiveSort => false,
        ManifestQuery::Vector { worst_topk, .. } => generation
            .medoid_bound
            .as_ref()
            .is_some_and(|bound| bound.lower > *worst_topk),
        ManifestQuery::Range { field, low, high } => generation
            .facet_bounds
            .iter()
            .find(|bound| bound.field == *field)
            .is_some_and(|bound| bound.max < *low || bound.min > *high),
        ManifestQuery::And { terms } | ManifestQuery::Phrase { terms } => {
            let Some(bloom) = bloom.filter(|bytes| !bytes.is_empty()) else {
                return false;
            };
            terms.iter().any(|term| !bloom_contains(bloom, term))
        }
        ManifestQuery::Or { terms } => {
            let Some(bloom) = bloom.filter(|bytes| !bytes.is_empty()) else {
                return false;
            };
            !terms.is_empty() && terms.iter().all(|term| !bloom_contains(bloom, term))
        }
    }
}

/// True when the shard's best possible score is strictly below the threshold.
pub fn cannot_beat(upper_bound: f32, threshold: f32) -> bool {
    upper_bound < threshold
}

/// Raise the threshold to the worst score still inside a full top-k.
///
/// Fewer than `k` scores leave the threshold where it is, so an early shard cannot
/// close the others before the top-k exists.
pub fn raise_threshold(current: f32, scores_desc: &[f32], k: usize) -> f32 {
    if k == 0 || scores_desc.len() < k {
        return current;
    }
    current.max(scores_desc[k - 1])
}

/// Keep the prefix of hits that beat `threshold` and stop the shard after that.
///
/// `upper_bound` is the best score the shard can produce. When it cannot beat the
/// threshold the shard returns nothing. Otherwise hits are ordered by descending
/// score and the first hit below the threshold closes the shard, so the rest of
/// the top-k is not returned.
pub fn select_hits(
    upper_bound: f32,
    hits: Vec<RankedHit>,
    threshold: f32,
) -> (Vec<RankedHit>, bool) {
    if cannot_beat(upper_bound, threshold) {
        return (Vec::new(), true);
    }
    let mut hits = hits;
    hits.sort_by(|left, right| right.score.total_cmp(&left.score));
    close_below_threshold(hits, threshold, |hit| hit.score)
}

/// Global id is `local * shard_number + shard_id`.
pub fn global_doc_id(local: u64, shard_number: u64, shard_id: u64) -> u64 {
    remap_doc_id(local, shard_number, shard_id)
}

/// Empty answer used when a shard is stopped before it is contacted.
///
/// `seq` is [`u64::MAX`] so a merge does not treat the stop as a real log position.
pub fn stopped_shard() -> RemoteShardResult {
    RemoteShardResult {
        seq: u64::MAX,
        hits: Vec::new(),
        document_frequency: Vec::new(),
        sum_doc_length: 0,
        doc_count: 0,
        facets: Vec::new(),
        closed: true,
    }
}

/// Shared score bound. It only rises. A shard whose upper bound falls behind stops.
pub struct RisingThreshold {
    bits: AtomicU32,
    notify: Notify,
}

impl RisingThreshold {
    /// Start below every finite score so the first real top-k can raise it.
    pub fn new(initial: f32) -> Self {
        Self {
            bits: AtomicU32::new(initial.to_bits()),
            notify: Notify::new(),
        }
    }

    /// Current bound. Higher means a hit must score at least this well.
    pub fn get(&self) -> f32 {
        f32::from_bits(self.bits.load(Ordering::Acquire))
    }

    /// Raise the bound to `score` when that is higher. Waiters are woken.
    pub fn raise(&self, score: f32) -> f32 {
        if !score.is_finite() {
            return self.get();
        }
        let mut current = self.bits.load(Ordering::Acquire);
        loop {
            let current_score = f32::from_bits(current);
            if score <= current_score {
                return current_score;
            }
            match self.bits.compare_exchange_weak(
                current,
                score.to_bits(),
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => {
                    self.notify.notify_waiters();
                    return score;
                }
                Err(observed) => current = observed,
            }
        }
    }

    /// Resolves once `upper_bound` cannot beat the current threshold.
    pub async fn wait_until_below(&self, upper_bound: f32) {
        loop {
            let notified = self.notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if cannot_beat(upper_bound, self.get()) {
                return;
            }
            notified.await;
        }
    }
}

/// One global hit after id remapping. No postings.
#[derive(Clone, Debug, PartialEq)]
pub struct MergedHit {
    /// `local * shard_number + shard_id`.
    pub doc_id: u64,
    /// Rank score. Higher is better.
    pub score: f32,
}

/// Top-k plus the statistics a shard is allowed to send.
#[derive(Clone, Debug, PartialEq)]
pub struct FanoutMerge {
    /// Best `k` hits across the shards that answered.
    pub hits: Vec<MergedHit>,
    /// Document frequency summed across shards.
    pub document_frequency: Vec<TermDf>,
    /// `sum(sum_doc_length) / sum(doc_count)`.
    pub average_length: f64,
    /// Facet counts summed across shards.
    pub facets: Vec<PartialFacet>,
    /// Lowest seq among shards that answered. `0` when none did.
    pub seq: u64,
}

#[derive(Copy, Clone)]
struct OrdScore(f32);

impl PartialEq for OrdScore {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other).is_eq()
    }
}

impl Eq for OrdScore {}

impl PartialOrd for OrdScore {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for OrdScore {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.0.total_cmp(&other.0)
    }
}

struct Answered {
    shard_id: usize,
    result: RemoteShardResult,
    answered: bool,
}

/// Run the plan in parallel.
///
/// Each call receives the shared threshold. When a shard's upper bound falls behind,
/// its future is dropped and the query does not wait for it. Results are top-k, summed
/// document frequency, average length, partial facets, and seq. Postings are not merged
/// because [`RemoteShardResult`] does not carry them.
pub async fn execute_fanout<S, Fut>(
    plan: &FanoutPlan,
    upper_bound: impl Fn(usize) -> f32 + Sync,
    k: usize,
    shard_number: u64,
    search: S,
) -> FanoutMerge
where
    S: Fn(usize, FanoutSource, Arc<RisingThreshold>) -> Fut + Sync,
    Fut: Future<Output = RemoteShardResult> + Send,
{
    let threshold = Arc::new(RisingThreshold::new(f32::NEG_INFINITY));
    let mut pending = futures::stream::FuturesUnordered::new();
    for (shard_id, source) in plan.calls.iter().copied() {
        let upper = upper_bound(shard_id);
        let threshold = Arc::clone(&threshold);
        let search = search(shard_id, source, Arc::clone(&threshold));
        pending.push(drive(shard_id, upper, threshold, search));
    }

    let mut parts = Vec::with_capacity(plan.calls.len());
    let mut best: BinaryHeap<Reverse<OrdScore>> = BinaryHeap::new();
    while let Some(part) = pending.next().await {
        if part.answered {
            for hit in &part.result.hits {
                push_score(&mut best, hit.score, k);
            }
            if k > 0
                && best.len() == k
                && let Some(Reverse(score)) = best.peek()
            {
                threshold.raise(score.0);
            }
        }
        parts.push(part);
    }
    merge_parts(parts, k, shard_number)
}

fn push_score(best: &mut BinaryHeap<Reverse<OrdScore>>, score: f32, k: usize) {
    if k == 0 || !score.is_finite() {
        return;
    }
    if best.len() < k {
        best.push(Reverse(OrdScore(score)));
        return;
    }
    if let Some(Reverse(worst)) = best.peek()
        && score > worst.0
    {
        best.pop();
        best.push(Reverse(OrdScore(score)));
    }
}

async fn drive<Fut>(
    shard_id: usize,
    upper_bound: f32,
    threshold: Arc<RisingThreshold>,
    search: Fut,
) -> Answered
where
    Fut: Future<Output = RemoteShardResult>,
{
    if cannot_beat(upper_bound, threshold.get()) {
        return Answered {
            shard_id,
            result: stopped_shard(),
            answered: false,
        };
    }
    let mut search = std::pin::pin!(search);
    let wait = threshold.wait_until_below(upper_bound);
    tokio::pin!(wait);
    tokio::select! {
        biased;
        result = &mut search => {
            let current = threshold.get();
            let mut result = result;
            let (hits, closed) = select_hits(upper_bound, std::mem::take(&mut result.hits), current);
            result.hits = hits;
            result.closed = result.closed || closed;
            Answered {
                shard_id,
                result,
                answered: true,
            }
        }
        _ = &mut wait => Answered {
            shard_id,
            result: stopped_shard(),
            answered: false,
        },
    }
}

fn merge_parts(parts: Vec<Answered>, k: usize, shard_number: u64) -> FanoutMerge {
    let mut hits = Vec::new();
    let mut df: HashMap<String, u64> = HashMap::new();
    let mut facets: HashMap<(String, String), u64> = HashMap::new();
    let mut sum_doc_length = 0u64;
    let mut doc_count = 0u64;
    let mut seq: Option<u64> = None;
    for part in parts {
        if !part.answered || part.result.seq == u64::MAX {
            continue;
        }
        seq = Some(
            seq.map(|cur| cur.min(part.result.seq))
                .unwrap_or(part.result.seq),
        );
        sum_doc_length = sum_doc_length.saturating_add(part.result.sum_doc_length);
        doc_count = doc_count.saturating_add(part.result.doc_count);
        for term in part.result.document_frequency {
            *df.entry(term.term).or_insert(0) += term.df;
        }
        for facet in part.result.facets {
            *facets.entry((facet.field, facet.value)).or_insert(0) += facet.count;
        }
        for hit in part.result.hits {
            hits.push(MergedHit {
                doc_id: global_doc_id(hit.local_id, shard_number, part.shard_id as u64),
                score: hit.score,
            });
        }
    }
    hits.sort_by(|left, right| right.score.total_cmp(&left.score));
    if k < hits.len() {
        hits.truncate(k);
    }
    let mut document_frequency: Vec<TermDf> = df
        .into_iter()
        .map(|(term, df)| TermDf { term, df })
        .collect();
    document_frequency.sort_by(|left, right| left.term.cmp(&right.term));
    let mut facet_rows: Vec<PartialFacet> = facets
        .into_iter()
        .map(|((field, value), count)| PartialFacet {
            field,
            value,
            count,
        })
        .collect();
    facet_rows.sort_by(|left, right| (&left.field, &left.value).cmp(&(&right.field, &right.value)));
    FanoutMerge {
        hits,
        document_frequency,
        average_length: if doc_count == 0 {
            0.0
        } else {
            sum_doc_length as f64 / doc_count as f64
        },
        facets: facet_rows,
        seq: seq.unwrap_or(0),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::oplog::ManifestQuery;
    use std::time::Instant;

    fn candidate(shard_id: usize, terms: &[&str], local_seq: Option<u64>) -> ShardCandidate {
        ShardCandidate {
            shard_id,
            generation: Some(committed_summary(10, terms, Vec::new(), None)),
            local_backup_seq: local_seq,
            active_local: false,
        }
    }

    fn remote_calls_for(plan: &FanoutPlan, shards: &[ShardCandidate], shard_id: usize) -> usize {
        plan.calls
            .iter()
            .filter(|(id, source)| {
                *id == shard_id
                    && *source == FanoutSource::Active
                    && shards
                        .iter()
                        .any(|shard| shard.shard_id == *id && !shard.active_local)
            })
            .count()
    }

    #[test]
    fn timed_and_bloom_miss_skips_remote_and_uncommitted_selects_active() {
        let shards = vec![
            candidate(0, &["alpha", "beta"], Some(10)),
            candidate(1, &["alpha"], Some(10)),
        ];
        let blooms: Vec<Arc<[u8]>> = shards
            .iter()
            .map(|shard| decode_bloom(shard.generation.as_ref().unwrap()))
            .collect();
        let query = ManifestQuery::And {
            terms: vec!["alpha".into(), "beta".into()],
        };

        let committed = plan_from_cache(&shards, &blooms, &query, false);
        let committed_again = plan_fanout(&shards, &query, false);
        assert_eq!(committed, committed_again);
        assert!(committed.skipped.contains(&1));
        assert_eq!(remote_calls_for(&committed, &shards, 1), 0);
        assert!(
            committed
                .calls
                .iter()
                .any(|(id, source)| *id == 0 && *source == FanoutSource::LocalBackup)
        );

        let uncommitted = plan_from_cache(&shards, &blooms, &query, true);
        assert_eq!(
            uncommitted
                .calls
                .iter()
                .find(|(id, _)| *id == 1)
                .map(|(_, source)| *source),
            Some(FanoutSource::Active)
        );

        let iters = 20_000u32;
        let started = Instant::now();
        let mut remote = 0usize;
        let mut selected_active = false;
        for _ in 0..iters {
            let plan = std::hint::black_box(plan_from_cache(&shards, &blooms, &query, false));
            remote = remote_calls_for(&plan, &shards, 1);
            let live = std::hint::black_box(plan_from_cache(&shards, &blooms, &query, true));
            selected_active = live
                .calls
                .iter()
                .any(|(id, source)| *id == 1 && *source == FanoutSource::Active);
        }
        let elapsed = started.elapsed();
        assert_eq!(remote, 0);
        assert!(selected_active);
        let ns = elapsed.as_nanos() as f64 / f64::from(iters);
        assert!(ns < 1_000_000.0, "cached fan-out plan took {ns:.1} ns/pair");
        eprintln!(
            "fanout plan {iters} AND pairs: {elapsed:?} ({ns:.1} ns/pair); bloom-miss remote calls={remote}; include_uncommitted selects active={selected_active}"
        );
    }

    #[tokio::test]
    async fn slow_shard_stops_instead_of_holding_the_query() {
        let plan = FanoutPlan {
            calls: vec![(0, FanoutSource::LocalBackup), (1, FanoutSource::Active)],
            skipped: Vec::new(),
        };
        let started = Instant::now();
        let merged = execute_fanout(
            &plan,
            |shard_id| if shard_id == 1 { 0.5 } else { 100.0 },
            1,
            4,
            |shard_id, _source, _threshold| async move {
                if shard_id == 1 {
                    tokio::time::sleep(std::time::Duration::from_millis(400)).await;
                }
                RemoteShardResult {
                    seq: 6,
                    hits: vec![RankedHit {
                        local_id: 7,
                        score: if shard_id == 0 { 10.0 } else { 0.2 },
                    }],
                    document_frequency: vec![TermDf {
                        term: "alpha".into(),
                        df: 2,
                    }],
                    sum_doc_length: 12,
                    doc_count: 3,
                    facets: vec![PartialFacet {
                        field: "kind".into(),
                        value: "note".into(),
                        count: 1,
                    }],
                    closed: false,
                }
            },
        )
        .await;
        let elapsed = started.elapsed();
        assert!(
            elapsed.as_millis() < 200,
            "slow shard held the query for {elapsed:?}"
        );
        assert_eq!(merged.hits.len(), 1);
        assert_eq!(merged.hits[0].doc_id, 7 * 4);
        assert_eq!(merged.hits[0].score, 10.0);
        assert_eq!(merged.document_frequency[0].df, 2);
        assert!((merged.average_length - 4.0).abs() < f64::EPSILON);
        assert_eq!(merged.facets[0].count, 1);
        assert_eq!(merged.seq, 6);
        let bytes = serde_json::to_vec(&RemoteShardResult {
            seq: merged.seq,
            hits: vec![RankedHit {
                local_id: merged.hits[0].doc_id,
                score: merged.hits[0].score,
            }],
            document_frequency: merged.document_frequency.clone(),
            sum_doc_length: 12,
            doc_count: 3,
            facets: merged.facets.clone(),
            closed: false,
        })
        .unwrap();
        assert!(!bytes.windows(8).any(|window| window == b"postings"));
        eprintln!("slow shard stopped in {elapsed:?}; query was not held for 400ms");
    }
}
