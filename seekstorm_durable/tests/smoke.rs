#![allow(missing_docs)]

mod common;

use seekstorm_durable::{HydrationStep, Process, Record, Role, StoreOp, content_hash};

use common::{INDEX, assert_publish_order, count_body, env, open_shard};

#[test]
fn second_process_hydrates_and_serves_from_cache_without_reading_s3() {
    let env = env();
    open_shard(&env, 0);
    let mut active = Process::open(env.backend.clone(), env.write_a.clone()).unwrap();
    active.acquire(INDEX, 0, 0).unwrap();
    let alpha = active.index_document("alpha").unwrap();
    let beta = active.index_document("beta").unwrap();
    env.backend.clear_ops();
    let pointer = active.commit().unwrap();
    assert_publish_order(&env.backend.ops());
    let gamma = active.index_document("gamma").unwrap();

    assert!(alpha.seq <= pointer.seq);
    assert!(beta.seq <= pointer.seq);
    assert!(gamma.seq > pointer.seq);
    assert_eq!(alpha.docid, seekstorm_durable::doc_id(0, 4, 0));
    assert_eq!(beta.docid, seekstorm_durable::doc_id(1, 4, 0));
    assert_eq!(gamma.docid, seekstorm_durable::doc_id(2, 4, 0));

    let cached = std::fs::read(active.cache_dir().join(&pointer.objects[0].key)).unwrap();
    assert_eq!(content_hash(&cached), pointer.hash);
    assert_eq!(pointer.objects[0].hash, pointer.hash);
    let log = env.backend.read_log(&env.write_a, INDEX, 0).unwrap();
    let commit = log.iter().find_map(|record| match record {
        Record::Commit {
            seq,
            hash,
            fencing_token,
        } => Some((*seq, *hash, *fencing_token)),
        _ => None,
    });
    let (commit_seq, commit_hash, commit_token) = commit.expect("commit record");
    assert_eq!(commit_seq, pointer.seq);
    assert_eq!(commit_hash, pointer.hash);
    assert_eq!(commit_token, pointer.fencing_token);
    assert!(
        !cached
            .windows(b"gamma".len())
            .any(|window| window == b"gamma")
    );

    let served = active.search("").unwrap();
    assert_eq!(count_body(&served, "alpha"), 1);
    assert_eq!(count_body(&served, "beta"), 1);
    assert_eq!(count_body(&served, "gamma"), 1);
    assert_eq!(env.backend.get_count(), 0);
    assert_eq!(active.search("alpha").unwrap().len(), 1);

    let keys = env.backend.object_keys();
    let cache = active.cache_dir().to_path_buf();
    active.stop();
    assert!(!cache.exists());
    assert_eq!(env.backend.object_keys(), keys);
    assert!(env.backend.is_cold(INDEX, 0));
    assert_eq!(env.backend.pointer(INDEX, 0).unwrap(), pointer);

    let mut successor = Process::open(env.backend.clone(), env.write_b.clone()).unwrap();
    let gets_before = env.backend.get_count();
    successor.hydrate(INDEX, 0).unwrap();
    assert!(env.backend.get_count() > gets_before);
    assert_eq!(
        env.backend.get_count() - gets_before,
        pointer.objects.len() as u64
    );
    let trace = successor.trace();
    assert_eq!(trace.first(), Some(&HydrationStep::Pointer));
    assert!(
        trace
            .iter()
            .any(|step| matches!(step, HydrationStep::Object { .. }))
    );
    assert!(
        matches!(trace.last(), Some(HydrationStep::Tail { after_seq }) if *after_seq == pointer.seq)
    );
    assert!(!env.backend.is_cold(INDEX, 0));

    env.backend.clear_ops();
    let gets_at_search = env.backend.get_count();
    env.backend.poison_gets();
    assert_eq!(successor.role(), Role::Backup);
    let again = successor.search("").unwrap();
    assert_eq!(count_body(&again, "alpha"), 1);
    assert_eq!(count_body(&again, "beta"), 1);
    assert_eq!(count_body(&again, "gamma"), 0);
    assert!(again.iter().all(|doc| doc.seq <= pointer.seq));
    let apples = successor.search("alpha").unwrap();
    assert_eq!(apples.len(), 1);
    assert_eq!(apples[0].docid, alpha.docid);
    assert_eq!(env.backend.get_count(), gets_at_search);
    assert!(
        env.backend.ops().iter().all(|op| !matches!(
            op,
            StoreOp::Get { .. } | StoreOp::ReadLength { .. } | StoreOp::Put { .. }
        )),
        "search touched the object store: {:?}",
        env.backend.ops()
    );

    let local = std::fs::read(successor.cache_dir().join(&pointer.objects[0].key)).unwrap();
    assert_eq!(local, cached);
    assert!(
        local
            .windows(b"alpha".len())
            .any(|window| window == b"alpha")
    );
    assert_eq!(env.backend.get_count(), gets_at_search);
}
