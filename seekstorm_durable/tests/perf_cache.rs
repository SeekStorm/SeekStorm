//! Timed checks: a warm search stays on the local cache, and a pointer change downloads one level.

mod common;

use std::time::Instant;

use seekstorm_durable::{HydrationStep, Process, Record, StoredDoc};

use common::{INDEX, assert_publish_order, count_body, env, open_shard};

const LEVELS: usize = 4;
const DOCS_PER_LEVEL: usize = 20;
const QUERIES: u32 = 2_000;

#[test]
fn warm_cache_search_reads_nothing_and_pointer_change_fetches_one_level() {
    let env = env();
    open_shard(&env, 0);
    open_shard(&env, 1);

    let cold_gets = env.backend.get_count();
    let cold = env.backend.summary(INDEX, 1).unwrap();
    assert!(env.backend.is_cold(INDEX, 1));
    assert_eq!(
        env.backend.get_count(),
        cold_gets,
        "summary fetched an object"
    );
    assert!(cold.skip_conjunction(&["alpha"]));
    assert!(cold.skip_disjunction(&["alpha", "beta"]));
    assert!(cold.skip_facet(0, 10));
    assert!(cold.skip_medoid(0, 0));

    let mut active = Process::open(env.backend.clone(), env.write_a.clone()).unwrap();
    active.acquire(INDEX, 0, 0).unwrap();
    for level in 0..LEVELS {
        for doc in 0..DOCS_PER_LEVEL {
            active
                .index_document(&format!("alpha level{level} doc{doc}"))
                .unwrap();
        }
        active.commit().unwrap();
    }

    let mut reader = Process::open(env.backend.clone(), env.listen.clone()).unwrap();
    let gets_before_hydrate = env.backend.get_count();
    reader.hydrate(INDEX, 0).unwrap();
    assert_eq!(
        env.backend.get_count() - gets_before_hydrate,
        LEVELS as u64,
        "a cold cache downloads every level once"
    );

    let gets_at_search = env.backend.get_count();
    let kv_at_search = env.backend.kv_read_count();
    let cas_at_search = env.backend.pointer_cas_count();
    env.backend.clear_ops();
    let started = Instant::now();
    let mut hits = 0usize;
    for _ in 0..QUERIES {
        hits += reader.search("alpha").unwrap().len();
    }
    let warm_elapsed = started.elapsed();
    assert_eq!(hits, QUERIES as usize * LEVELS * DOCS_PER_LEVEL);
    assert_eq!(
        env.backend.get_count(),
        gets_at_search,
        "warm search read an object"
    );
    assert_eq!(
        env.backend.kv_read_count(),
        kv_at_search,
        "warm search read the key-value store"
    );
    assert_eq!(
        env.backend.pointer_cas_count(),
        cas_at_search,
        "warm search issued a compare-and-swap"
    );
    assert!(
        env.backend.ops().is_empty(),
        "warm search touched the stores: {:?}",
        env.backend.ops()
    );

    let stale = env.backend.pointer(INDEX, 0).unwrap();
    assert_eq!(stale.objects.len(), LEVELS);
    let tail_body = "fresh-tail alpha";
    let tail_before = env.backend.tail_bytes();
    active.index_document(tail_body).unwrap();
    let tail_delta = env.backend.tail_bytes() - tail_before;
    let log = env.backend.read_log(&env.write_a, INDEX, 0).unwrap();
    let tail_record = log
        .iter()
        .rev()
        .find(|record| matches!(record, Record::Index { doc, .. } if doc.body == tail_body))
        .expect("tail record");
    let tail_encoded = serde_json::to_vec(tail_record).unwrap();
    assert_eq!(tail_delta, tail_encoded.len() as u64);
    assert!(
        !String::from_utf8_lossy(&tail_encoded).contains("index_bin"),
        "tail append stored level bytes"
    );
    assert!(tail_delta < 256, "tail append was {tail_delta} bytes");
    for doc in 1..DOCS_PER_LEVEL {
        active
            .index_document(&format!("fresh doc{doc} alpha"))
            .unwrap();
    }

    let commit_before = env.backend.tail_bytes();
    env.backend.clear_ops();
    let committed = active.commit().unwrap();
    assert_publish_order(&env.backend.ops());
    let commit_kv = env.backend.tail_bytes() - commit_before;
    let new_object = committed.objects.last().expect("new level");
    assert_eq!(committed.objects.len(), LEVELS + 1);
    assert!(
        commit_kv < 256 && commit_kv < new_object.len,
        "commit wrote {commit_kv} key-value bytes for a {} byte level",
        new_object.len
    );
    assert!(new_object.len > tail_delta * 4);

    let gets_before_local = env.backend.get_count();
    let local_fresh = active.search("fresh").unwrap();
    assert_eq!(count_body(&local_fresh, "fresh-tail alpha"), 1);
    assert_eq!(local_fresh.len(), DOCS_PER_LEVEL);
    assert_eq!(reader.search("fresh").unwrap().len(), 0);
    assert_eq!(
        env.backend.get_count(),
        gets_before_local,
        "a pointer change made search download"
    );

    let gets_before_one = env.backend.get_count();
    let hydrate_started = Instant::now();
    reader.hydrate(INDEX, 0).unwrap();
    let hydrate_elapsed = hydrate_started.elapsed();
    let downloaded = env.backend.get_count() - gets_before_one;
    assert_eq!(
        downloaded, 1,
        "pointer change downloaded {downloaded} objects"
    );
    let fetched: Vec<_> = reader
        .trace()
        .iter()
        .filter_map(|step| match step {
            HydrationStep::Object { key } => Some(key.as_str()),
            _ => None,
        })
        .collect();
    assert_eq!(fetched, vec![new_object.key.as_str()]);
    assert_eq!(reader.search("fresh").unwrap().len(), DOCS_PER_LEVEL);
    assert_eq!(
        reader.search("alpha").unwrap().len(),
        (LEVELS + 1) * DOCS_PER_LEVEL
    );
    assert_eq!(env.backend.get_count(), gets_before_one + 1);

    let cas_before = env.backend.pointer_cas_count();
    let mut loser = Process::open(env.backend.clone(), env.write_b.clone()).unwrap();
    let err = loser
        .publish_generation(
            INDEX,
            0,
            &stale,
            &[StoredDoc {
                seq: 9_000,
                docid: 9_000,
                body: "loser".to_owned(),
                facet: 0,
            }],
        )
        .unwrap_err();
    assert_eq!(err, seekstorm_durable::Error::CasConflict);
    assert_eq!(env.backend.pointer_cas_count(), cas_before + 1);
    let cas_after = env.backend.pointer_cas_count();
    let gets_after_cas = env.backend.get_count();
    let kv_after_cas = env.backend.kv_read_count();
    for _ in 0..100 {
        reader.search("alpha").unwrap();
    }
    assert_eq!(env.backend.pointer_cas_count(), cas_after);
    assert_eq!(env.backend.get_count(), gets_after_cas);
    assert_eq!(env.backend.kv_read_count(), kv_after_cas);

    let shard_bytes: u64 = committed.objects.iter().map(|object| object.len).sum();
    active.stop();
    reader.stop();
    loser.stop();
    assert!(env.backend.is_cold(INDEX, 0));
    let gets_before_summary = env.backend.get_count();
    let kv_before_summary = env.backend.kv_read_count();
    let summary = env.backend.summary(INDEX, 0).unwrap();
    assert_eq!(env.backend.get_count(), gets_before_summary);
    assert_eq!(env.backend.kv_read_count(), kv_before_summary + 1);
    assert!(!summary.skip_conjunction(&["alpha"]));
    assert!(summary.skip_conjunction(&["alpha", "no-such-term-zz"]));
    assert!(!summary.skip_disjunction(&["alpha", "no-such-term-zz"]));
    assert!(summary.skip_disjunction(&["no-such-term-zz", "also-missing"]));
    assert!(summary.skip_facet(
        summary.facet_max.saturating_add(10),
        summary.facet_max.saturating_add(20)
    ));
    assert!(!summary.skip_facet(summary.facet_min, summary.facet_max));
    assert!(summary.skip_medoid(summary.medoid_bound.saturating_add(100), 1));
    assert!(!summary.skip_medoid(0, 10));

    let per_query_ns = warm_elapsed.as_nanos() / u128::from(QUERIES);
    println!(
        "PERF warm_search queries={QUERIES} hits_per_query={} elapsed_us={} per_query_ns={per_query_ns} object_reads=0 kv_reads=0 cas=0",
        LEVELS * DOCS_PER_LEVEL,
        warm_elapsed.as_micros(),
    );
    println!(
        "PERF pointer_change levels={} downloaded={downloaded} level_bytes={} shard_bytes={shard_bytes} hydrate_us={} object_reads=1",
        LEVELS + 1,
        new_object.len,
        hydrate_elapsed.as_micros(),
    );
    println!(
        "PERF tail_append_bytes={tail_delta} commit_kv_bytes={commit_kv} level_bytes={}",
        new_object.len
    );
    println!(
        "PERF cold_summary kv_reads=1 object_reads=0 skip_absent_term=true skip_facet=true skip_medoid=true failed_cas_round_trips=1 search_retries=0"
    );
}
