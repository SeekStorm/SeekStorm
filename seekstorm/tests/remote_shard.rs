//! Fan-out planner invariants. No sockets.

use seekstorm::oplog::{FacetBound, ManifestQuery, MedoidBound};
use seekstorm::remote_fanout::{
    FanoutSource, PartialFacet, RankedHit, RemoteShardResult, ShardCandidate, TermDf, cannot_beat,
    committed_summary, global_doc_id, plan_fanout, raise_threshold, select_hits,
};

fn shard(
    shard_id: usize,
    terms: &[&str],
    seq: u64,
    local_backup_seq: Option<u64>,
    bounds: Vec<FacetBound>,
    medoid: Option<MedoidBound>,
) -> ShardCandidate {
    ShardCandidate {
        shard_id,
        generation: Some(committed_summary(seq, terms, bounds, medoid)),
        local_backup_seq,
        active_local: false,
    }
}

#[test]
fn and_skips_a_missing_term_and_or_skips_when_none_match() {
    let shards = vec![shard(0, &["alpha"], 1, Some(1), vec![], None)];

    let and = plan_fanout(
        &shards,
        &ManifestQuery::And {
            terms: vec!["alpha".into(), "beta".into()],
        },
        false,
    );
    assert_eq!(and.skipped, vec![0]);
    assert!(and.calls.is_empty());

    let phrase = plan_fanout(
        &shards,
        &ManifestQuery::Phrase {
            terms: vec!["alpha".into(), "beta".into()],
        },
        false,
    );
    assert_eq!(phrase.skipped, vec![0]);

    let or_miss = plan_fanout(
        &shards,
        &ManifestQuery::Or {
            terms: vec!["beta".into(), "gamma".into()],
        },
        false,
    );
    assert_eq!(or_miss.skipped, vec![0]);

    let or_hit = plan_fanout(
        &shards,
        &ManifestQuery::Or {
            terms: vec!["alpha".into(), "beta".into()],
        },
        false,
    );
    assert!(or_hit.skipped.is_empty());
    assert_eq!(or_hit.calls, vec![(0, FanoutSource::LocalBackup)]);
}

#[test]
fn range_and_medoid_skip_only_when_the_summary_proves_it() {
    let ranged = shard(
        1,
        &[],
        2,
        Some(2),
        vec![FacetBound {
            field: "price".into(),
            min: 0.0,
            max: 10.0,
        }],
        None,
    );
    let outside = plan_fanout(
        &[ranged.clone()],
        &ManifestQuery::Range {
            field: "price".into(),
            low: 20.0,
            high: 30.0,
        },
        false,
    );
    assert_eq!(outside.skipped, vec![1]);

    let overlap = plan_fanout(
        &[ranged],
        &ManifestQuery::Range {
            field: "price".into(),
            low: 5.0,
            high: 15.0,
        },
        false,
    );
    assert!(overlap.skipped.is_empty());

    let vector = shard(
        2,
        &[],
        2,
        Some(2),
        vec![],
        Some(MedoidBound {
            lower: 4.0,
            upper: 9.0,
        }),
    );
    let too_far = plan_fanout(
        &[vector.clone()],
        &ManifestQuery::Vector {
            medoid_distance: 4.0,
            worst_topk: 1.0,
        },
        false,
    );
    assert_eq!(too_far.skipped, vec![2]);

    let inside = plan_fanout(
        &[vector],
        &ManifestQuery::Vector {
            medoid_distance: 4.0,
            worst_topk: 5.0,
        },
        false,
    );
    assert!(inside.skipped.is_empty());
}

#[test]
fn include_uncommitted_contacts_the_active() {
    let shards = vec![shard(0, &["alpha"], 4, Some(4), vec![], None)];
    let plan = plan_fanout(
        &shards,
        &ManifestQuery::And {
            terms: vec!["missing".into()],
        },
        true,
    );
    assert!(plan.skipped.is_empty());
    assert_eq!(plan.calls, vec![(0, FanoutSource::Active)]);
}

#[test]
fn count_empty_and_nonsort_do_not_skip_unexcluded_shards() {
    let shards = vec![shard(3, &["alpha"], 1, Some(1), vec![], None)];
    for query in [
        ManifestQuery::Count,
        ManifestQuery::Empty,
        ManifestQuery::NonSelectiveSort,
    ] {
        let plan = plan_fanout(&shards, &query, false);
        assert!(plan.skipped.is_empty(), "summary did not exclude the shard");
        assert_eq!(plan.calls.len(), 1);
    }
}

#[test]
fn threshold_closes_a_shard_and_drops_the_rest() {
    let threshold = raise_threshold(0.0, &[10.0, 8.0], 2);
    assert_eq!(threshold, 8.0);
    assert!(cannot_beat(7.5, threshold));

    let (kept, closed) = select_hits(
        7.5,
        vec![
            RankedHit {
                local_id: 9,
                score: 7.5,
            },
            RankedHit {
                local_id: 10,
                score: 1.0,
            },
        ],
        threshold,
    );
    assert!(closed);
    assert!(kept.is_empty());

    let (kept, closed) = select_hits(
        10.0,
        vec![
            RankedHit {
                local_id: 1,
                score: 10.0,
            },
            RankedHit {
                local_id: 2,
                score: 8.0,
            },
            RankedHit {
                local_id: 3,
                score: 3.0,
            },
            RankedHit {
                local_id: 4,
                score: 1.0,
            },
        ],
        5.0,
    );
    assert!(closed);
    assert_eq!(
        kept.iter().map(|hit| hit.local_id).collect::<Vec<_>>(),
        vec![1, 2]
    );
}

#[test]
fn global_id_is_local_times_shard_number_plus_shard_id() {
    assert_eq!(global_doc_id(5, 8, 3), 5 * 8 + 3);
    assert_eq!(global_doc_id(0, 2, 1), 1);
}

#[test]
fn committed_search_prefers_a_caught_up_local_backup() {
    let caught_up = shard(1, &["alpha"], 10, Some(10), vec![], None);
    let plan = plan_fanout(
        &[caught_up],
        &ManifestQuery::And {
            terms: vec!["alpha".into()],
        },
        false,
    );
    assert_eq!(plan.calls, vec![(1, FanoutSource::LocalBackup)]);

    let behind = shard(1, &["alpha"], 10, Some(3), vec![], None);
    let plan = plan_fanout(
        &[behind],
        &ManifestQuery::And {
            terms: vec!["alpha".into()],
        },
        false,
    );
    assert_eq!(plan.calls, vec![(1, FanoutSource::Active)]);

    let remote_only = shard(1, &["alpha"], 10, None, vec![], None);
    let plan = plan_fanout(
        &[remote_only],
        &ManifestQuery::And {
            terms: vec!["alpha".into()],
        },
        false,
    );
    assert_eq!(plan.calls, vec![(1, FanoutSource::Active)]);
}

#[test]
fn remote_result_carries_stats_and_no_postings() {
    let result = RemoteShardResult {
        seq: 9,
        hits: vec![RankedHit {
            local_id: 4,
            score: 1.5,
        }],
        document_frequency: vec![TermDf {
            term: "alpha".into(),
            df: 3,
        }],
        sum_doc_length: 20,
        doc_count: 4,
        facets: vec![PartialFacet {
            field: "kind".into(),
            value: "note".into(),
            count: 2,
        }],
        closed: false,
    };
    assert_eq!(result.seq, 9);
    assert_eq!(result.document_frequency[0].df, 3);
    assert!((result.avgdl() - 5.0).abs() < f64::EPSILON);
    assert_eq!(result.facets[0].count, 2);
    let bytes = serde_json::to_vec(&result).unwrap();
    assert!(!bytes.windows(8).any(|window| window == b"postings"));
}
