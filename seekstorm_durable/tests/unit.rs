#![allow(missing_docs)]

mod common;

use seekstorm_durable::{
    Error, HydrationStep, LevelObject, ObjectRef, Placement, Process, Record, Role, ShardPointer,
    StoreOp, StoredDoc, content_hash, object_key, replay,
};

use common::{Env, INDEX, assert_publish_order, count_body, env, open_shard};

#[test]
fn cas_loser_is_rejected() {
    let env = env();
    open_shard(&env, 0);
    let mut winner = Process::open(env.backend.clone(), env.write_a.clone()).unwrap();
    let mut loser = Process::open(env.backend.clone(), env.write_b.clone()).unwrap();

    winner.acquire(INDEX, 0, 0).unwrap();
    let err = loser.acquire(INDEX, 0, 0).unwrap_err();
    assert_eq!(err, Error::CasConflict);
    assert_eq!(loser.role(), Role::Backup);
    assert_eq!(winner.role(), Role::Active);
    assert_eq!(loser.index_document("nope").unwrap_err(), Error::NotActive);
    assert_eq!(env.backend.fencing_token(INDEX, 0).unwrap(), 1);

    let doc = winner.index_document("yes").unwrap();
    assert_eq!(doc.body, "yes");
    assert_eq!(doc.docid, 0);
}

#[test]
fn pointer_never_names_a_missing_object() {
    let env = env();
    open_shard(&env, 0);
    let expected = env.backend.pointer(INDEX, 0).unwrap();

    let missing = "swarm/docs/0/0/missing".to_owned();
    let err = cas_with_object(&env, &expected, missing.clone(), 4, [1; 32]).unwrap_err();
    assert_eq!(err, Error::MissingObject { key: missing });
    assert!(env.backend.pointer(INDEX, 0).unwrap().objects.is_empty());

    let short_key = "swarm/docs/0/9/short".to_owned();
    env.backend
        .put_object(&env.write_a, 0, &short_key, b"abcd".to_vec())
        .unwrap();
    let err = cas_with_object(&env, &expected, short_key.clone(), 9, [9; 32]).unwrap_err();
    assert_eq!(
        err,
        Error::LengthMismatch {
            key: short_key.clone(),
            expected: 9,
            actual: 4,
        }
    );
    assert!(env.backend.pointer(INDEX, 0).unwrap().objects.is_empty());
    assert!(
        !env.backend
            .pointer(INDEX, 0)
            .unwrap()
            .objects
            .iter()
            .any(|object| object.key == short_key)
    );

    env.backend.clear_ops();
    let mut active = Process::open(env.backend.clone(), env.write_a.clone()).unwrap();
    active.acquire(INDEX, 0, 0).unwrap();
    active.index_document("kept").unwrap();
    let pointer = active.commit().unwrap();
    assert_publish_order(&env.backend.ops());

    assert_eq!(pointer.objects.len(), 1);
    let object = &pointer.objects[0];
    assert_eq!(object.key, object_key("swarm", INDEX, 0, 0, &pointer.hash));
    assert_eq!(object.hash, pointer.hash);
    assert!(env.backend.object_keys().contains(&object.key));
    assert_eq!(
        env.backend
            .read_length(&env.write_a, 0, &object.key)
            .unwrap(),
        object.len
    );
    let stored = env
        .backend
        .inspect_object(&env.write_a, 0, &object.key)
        .unwrap();
    assert_eq!(stored.len() as u64, object.len);
    assert_eq!(content_hash(&stored), pointer.hash);
    assert!(!pointer.objects.iter().any(|object| object.key == short_key));
    for named in &pointer.objects {
        assert!(
            env.backend.object_keys().contains(&named.key),
            "pointer names a missing object {}",
            named.key
        );
    }
}

#[test]
fn tail_is_not_reapplied_on_top_of_the_object() {
    let env = env();
    open_shard(&env, 0);
    let mut active = Process::open(env.backend.clone(), env.write_a.clone()).unwrap();
    active.acquire(INDEX, 0, 0).unwrap();
    active.index_document("red").unwrap();
    active.index_document("blue").unwrap();
    let pointer = active.commit().unwrap();
    active.index_document("green").unwrap();

    let log = env.backend.read_log(&env.write_a, INDEX, 0).unwrap();
    assert!(
        log.iter().any(|record| {
            record.seq() <= pointer.seq && matches!(record, Record::Index { .. })
        })
    );
    assert!(log.iter().any(|record| record.seq() > pointer.seq));

    let levels = levels_from_cache(&active, &pointer);
    let replayed = replay(&levels, pointer.seq, &log);
    assert_eq!(count_body(&replayed, "red"), 1);
    assert_eq!(count_body(&replayed, "blue"), 1);
    assert_eq!(count_body(&replayed, "green"), 1);
    assert_eq!(replayed.len(), 3);

    let served = active.search("").unwrap();
    assert_eq!(served, replayed);
    assert!(green_is_only_in_the_tail(&levels, &log, pointer.seq));
}

#[test]
fn hydrated_backup_search_does_not_return_tail() {
    let env = env();
    open_shard(&env, 0);
    let mut active = Process::open(env.backend.clone(), env.write_a.clone()).unwrap();
    active.acquire(INDEX, 0, 0).unwrap();
    active.index_document("committed").unwrap();
    let pointer = active.commit().unwrap();
    let tail = active.index_document("uncommitted").unwrap();
    assert!(tail.seq > pointer.seq);
    let active_hits = active.search("").unwrap();
    assert_eq!(count_body(&active_hits, "committed"), 1);
    assert_eq!(count_body(&active_hits, "uncommitted"), 1);

    let mut backup = Process::open(env.backend.clone(), env.write_b.clone()).unwrap();
    backup.hydrate(INDEX, 0).unwrap();
    assert_eq!(backup.role(), Role::Backup);
    let served = backup.search("").unwrap();
    assert_eq!(count_body(&served, "committed"), 1);
    assert_eq!(count_body(&served, "uncommitted"), 0);
    assert!(served.iter().all(|doc| doc.seq <= pointer.seq));
    assert_eq!(backup.search("uncommitted").unwrap().len(), 0);
}

#[test]
fn listen_cannot_put() {
    let env = env();
    open_shard(&env, 0);
    let mut writer = Process::open(env.backend.clone(), env.write_a.clone()).unwrap();
    writer.acquire(INDEX, 0, 0).unwrap();
    writer.index_document("visible").unwrap();
    let pointer = writer.commit().unwrap();
    let keys_before = env.backend.object_keys();

    let mut listener = Process::open(env.backend.clone(), env.listen.clone()).unwrap();
    let err = listener.acquire(INDEX, 0, 1).unwrap_err();
    assert_eq!(err, Error::PermissionDenied);
    assert_ne!(listener.role(), Role::Active);

    let err = env
        .backend
        .put_object(&env.listen, 0, "swarm/docs/0/0/nope", vec![1, 2, 3])
        .unwrap_err();
    assert_eq!(err, Error::PermissionDenied);
    assert_eq!(env.backend.object_keys(), keys_before);

    let current = env.backend.pointer(INDEX, 0).unwrap();
    let err = env
        .backend
        .cas_pointer(&env.listen, INDEX, 0, &current, current.clone())
        .unwrap_err();
    assert_eq!(err, Error::PermissionDenied);

    let body = env
        .backend
        .get_object(&env.listen, 0, &pointer.objects[0].key)
        .unwrap();
    assert!(!body.is_empty());
    let log = env.backend.read_log(&env.listen, INDEX, 0).unwrap();
    assert!(
        log.iter()
            .any(|record| matches!(record, Record::Commit { .. }))
    );
}

#[test]
fn orphan_object_is_not_current() {
    let env = env();
    open_shard(&env, 0);
    let mut writer = Process::open(env.backend.clone(), env.write_a.clone()).unwrap();
    writer.acquire(INDEX, 0, 0).unwrap();
    writer.index_document("kept").unwrap();
    let stale = env.backend.pointer(INDEX, 0).unwrap();
    let pointer = writer.commit().unwrap();
    let keys_before = env.backend.object_keys();

    let mut other = Process::open(env.backend.clone(), env.write_b.clone()).unwrap();
    let orphan = StoredDoc {
        seq: 50,
        docid: 50,
        body: "orphan-should-not-serve".to_owned(),
        facet: 0,
    };
    let err = other
        .publish_generation(INDEX, 0, &stale, &[orphan])
        .unwrap_err();
    assert_eq!(err, Error::CasConflict);
    assert_eq!(other.role(), Role::Backup);
    assert_eq!(writer.role(), Role::Active);

    let keys_after = env.backend.object_keys();
    let orphans: Vec<_> = keys_after
        .iter()
        .filter(|key| !keys_before.contains(key))
        .cloned()
        .collect();
    assert_eq!(orphans.len(), 1);
    let current = env.backend.pointer(INDEX, 0).unwrap();
    assert_eq!(current, pointer);
    assert!(
        !current
            .objects
            .iter()
            .any(|object| object.key == orphans[0])
    );
    assert!(env.backend.object_keys().contains(&orphans[0]));

    let mut reader = Process::open(env.backend.clone(), env.listen.clone()).unwrap();
    let gets = env.backend.get_count();
    reader.hydrate(INDEX, 0).unwrap();
    assert_eq!(env.backend.get_count(), gets + current.objects.len() as u64);
    let served = reader.search("").unwrap();
    assert_eq!(count_body(&served, "kept"), 1);
    assert_eq!(count_body(&served, "orphan-should-not-serve"), 0);

    assert_eq!(other.index_document("lost").unwrap_err(), Error::NotActive);
    writer.index_document("still-writer").unwrap();
    let err = other
        .publish_generation(
            INDEX,
            0,
            &stale,
            &[StoredDoc {
                seq: 51,
                docid: 51,
                body: "second-orphan".to_owned(),
                facet: 0,
            }],
        )
        .unwrap_err();
    assert_eq!(err, Error::NotActive);
    assert_eq!(
        env.backend
            .object_keys()
            .iter()
            .filter(|key| !keys_before.contains(key))
            .count(),
        1
    );
}

#[test]
fn virtual_shard_starts_with_no_object() {
    let env = env();
    env.backend.clear_ops();
    open_shard(&env, 2);
    assert!(env.backend.log_prefix_exists(INDEX, 2));
    assert_eq!(env.backend.fencing_token(INDEX, 2).unwrap(), 0);
    let pointer = env.backend.pointer(INDEX, 2).unwrap();
    assert!(pointer.objects.is_empty());
    assert_eq!(pointer.seq, 0);
    assert_eq!(pointer.fencing_token, 0);
    assert!(env.backend.object_keys().is_empty());
    assert!(
        env.backend
            .ops()
            .iter()
            .all(|op| !matches!(op, StoreOp::Put { .. }))
    );
    assert!(env.backend.is_cold(INDEX, 2));
    assert_eq!(
        env.backend
            .open_virtual_shard(&env.listen, INDEX, 2)
            .unwrap_err(),
        Error::PermissionDenied
    );

    let mut writer =
        Process::open(env.backend.clone(), seekstorm_durable::Cert::write("w2", 2)).unwrap();
    writer.acquire(INDEX, 2, 0).unwrap();
    writer.index_document("first").unwrap();
    let pointer = writer.commit().unwrap();
    assert!(
        pointer
            .objects
            .iter()
            .any(|object| object.key.contains("/docs/2/"))
    );
    assert_eq!(env.backend.object_keys().len(), 1);
}

#[test]
fn closing_placement_does_not_delete_objects() {
    let env = env();
    open_shard(&env, 0);
    let mut writer = Process::open(env.backend.clone(), env.write_a.clone()).unwrap();
    writer.acquire(INDEX, 0, 0).unwrap();
    writer.index_document("kept").unwrap();
    let pointer = writer.commit().unwrap();
    let keys = env.backend.object_keys();
    assert!(!keys.is_empty());

    env.backend.close_placement(&env.round, INDEX, 0).unwrap();
    assert_eq!(
        writer.index_document("new").unwrap_err(),
        Error::PlacementClosed
    );
    assert_eq!(
        env.backend.place(&env.round, INDEX, 0, "new").unwrap_err(),
        Error::PlacementClosed
    );
    assert_eq!(env.backend.object_keys(), keys);
    assert_eq!(
        env.backend.pointer(INDEX, 0).unwrap().objects,
        pointer.objects
    );
    let stored = env
        .backend
        .inspect_object(&env.listen, 0, &pointer.objects[0].key)
        .unwrap();
    assert!(!stored.is_empty());

    let mut reader = Process::open(env.backend.clone(), env.listen.clone()).unwrap();
    reader.hydrate(INDEX, 0).unwrap();
    assert_eq!(count_body(&reader.search("").unwrap(), "kept"), 1);
}

#[test]
fn round_robin_does_not_write_objects_or_assign_docids() {
    let env = env();
    open_shard(&env, 0);
    let mut writer = Process::open(env.backend.clone(), env.write_a.clone()).unwrap();
    writer.acquire(INDEX, 0, 0).unwrap();
    env.backend.clear_ops();
    let keys = env.backend.object_keys();

    let placed = env.backend.place(&env.round, INDEX, 0, "hello").unwrap();
    assert_eq!(placed.docid, None);
    assert_eq!(env.backend.object_keys(), keys);
    assert!(
        env.backend
            .ops()
            .iter()
            .all(|op| !matches!(op, StoreOp::Put { .. }))
    );

    let doc = writer.accept(placed).unwrap();
    assert_eq!(doc.docid, seekstorm_durable::doc_id(0, 4, 0));
    assert_eq!(doc.body, "hello");
    let next = writer.index_document("next").unwrap();
    assert_eq!(next.docid, seekstorm_durable::doc_id(1, 4, 0));
}

#[test]
fn only_secret_generation_sets_n_bucket_and_prefix() {
    let backend = seekstorm_durable::Backend::in_memory();
    let secret = seekstorm_durable::Cert::secret("root");
    let write = seekstorm_durable::Cert::write("writer", 0);
    let settings = seekstorm_durable::Settings {
        n: 4,
        bucket: "bucket".to_owned(),
        prefix: "swarm".to_owned(),
    };
    assert_eq!(
        backend.configure(&write, settings.clone()).unwrap_err(),
        Error::PermissionDenied
    );
    assert_eq!(backend.settings().unwrap_err(), Error::NotConfigured);

    backend.configure(&secret, settings).unwrap();
    backend
        .configure(
            &secret,
            seekstorm_durable::Settings {
                n: 4,
                bucket: "other-bucket".to_owned(),
                prefix: "other-swarm".to_owned(),
            },
        )
        .unwrap();
    let stored = backend.settings().unwrap();
    assert_eq!(stored.n, 4);
    assert_eq!(stored.bucket, "other-bucket");
    assert_eq!(stored.prefix, "other-swarm");
    assert_eq!(
        backend
            .configure(
                &write,
                seekstorm_durable::Settings {
                    n: 4,
                    bucket: "nope".to_owned(),
                    prefix: "nope".to_owned(),
                },
            )
            .unwrap_err(),
        Error::PermissionDenied
    );
    assert_eq!(backend.settings().unwrap().bucket, "other-bucket");
}

#[test]
fn n_is_fixed_and_documents_are_not_renumbered() {
    let env = env();
    open_shard(&env, 0);
    let mut shard0 = Process::open(env.backend.clone(), env.write_a.clone()).unwrap();
    shard0.acquire(INDEX, 0, 0).unwrap();
    let first = shard0.index_document("a").unwrap();
    assert_eq!(first.docid, seekstorm_durable::doc_id(0, 4, 0));

    let err = env
        .backend
        .configure(
            &env.secret,
            seekstorm_durable::Settings {
                n: 8,
                bucket: "bucket".to_owned(),
                prefix: "swarm".to_owned(),
            },
        )
        .unwrap_err();
    assert_eq!(
        err,
        Error::NFixed {
            current: 4,
            requested: 8
        }
    );
    assert_eq!(env.backend.settings().unwrap().n, 4);
    assert_eq!(first.docid, 0);

    open_shard(&env, 1);
    let mut shard1 = Process::open(
        env.backend.clone(),
        seekstorm_durable::Cert::write("writer-s1", 1),
    )
    .unwrap();
    shard1.acquire(INDEX, 1, 0).unwrap();
    let on_shard1 = shard1.index_document("b").unwrap();
    assert_eq!(on_shard1.docid, seekstorm_durable::doc_id(0, 4, 1));
    let next = shard0.index_document("c").unwrap();
    assert_eq!(next.docid, seekstorm_durable::doc_id(1, 4, 0));
    assert_eq!(first.docid, 0);
}

#[test]
fn cold_shard_listen_hydrates_and_stop_deletes_only_the_cache() {
    let env = env();
    open_shard(&env, 0);
    let mut active = Process::open(env.backend.clone(), env.write_a.clone()).unwrap();
    active.acquire(INDEX, 0, 0).unwrap();
    active.index_document("red").unwrap();
    let pointer = active.commit().unwrap();
    active.index_document("green").unwrap();
    let served = active.search("").unwrap();
    assert_eq!(count_body(&served, "red"), 1);
    assert_eq!(count_body(&served, "green"), 1);
    let keys = env.backend.object_keys();
    let cache = active.cache_dir().to_path_buf();
    active.stop();
    assert!(!cache.exists());
    assert_eq!(env.backend.object_keys(), keys);
    assert!(env.backend.is_cold(INDEX, 0));

    let mut listener = Process::open(env.backend.clone(), env.listen.clone()).unwrap();
    env.backend.clear_ops();
    listener.hydrate(INDEX, 0).unwrap();
    let trace = listener.trace();
    assert_eq!(trace.first(), Some(&HydrationStep::Pointer));
    assert!(matches!(trace[1], HydrationStep::Object { .. }));
    assert!(matches!(trace.last(), Some(HydrationStep::Tail { .. })));
    assert!(trace_is_pointer_then_objects_then_tail(trace));
    let heard = listener.search("").unwrap();
    assert_eq!(count_body(&heard, "red"), 1);
    assert_eq!(count_body(&heard, "green"), 0);
    assert!(heard.iter().all(|doc| doc.seq <= pointer.seq));
    assert_eq!(listener.role(), Role::Listen);
    let token = env.backend.fencing_token(INDEX, 0).unwrap();
    assert_eq!(
        listener.acquire(INDEX, 0, token).unwrap_err(),
        Error::PermissionDenied
    );
    assert_eq!(listener.role(), Role::Listen);
    assert!(!env.backend.is_cold(INDEX, 0));

    let listen_cache = listener.cache_dir().to_path_buf();
    listener.stop();
    assert!(!listen_cache.exists());
    assert_eq!(env.backend.object_keys(), keys);
    assert!(env.backend.is_cold(INDEX, 0));
    let pointer = env.backend.pointer(INDEX, 0).unwrap();
    assert!(!pointer.objects.is_empty());
}

#[test]
fn replay_delete_drops_the_named_document() {
    let kept = StoredDoc {
        seq: 1,
        docid: 0,
        body: "kept".to_owned(),
        facet: 1,
    };
    let dropped = StoredDoc {
        seq: 2,
        docid: 4,
        body: "dropped".to_owned(),
        facet: 2,
    };
    let level = LevelObject {
        index_bin: Vec::new(),
        docstore: vec![kept.clone(), dropped.clone()],
        facet: Vec::new(),
        vectors: Vec::new(),
    };
    let pointer_seq = dropped.seq;
    let replayed = replay(
        &[level],
        pointer_seq,
        &[Record::Delete {
            seq: pointer_seq + 1,
            docids: vec![dropped.docid],
        }],
    );
    assert_eq!(count_body(&replayed, "kept"), 1);
    assert_eq!(count_body(&replayed, "dropped"), 0);
    assert_eq!(replayed.len(), 1);
    assert_eq!(replayed[0].docid, kept.docid);
}

#[test]
fn poisoned_object_read_returns_poisoned() {
    let env = env();
    open_shard(&env, 0);
    let mut active = Process::open(env.backend.clone(), env.write_a.clone()).unwrap();
    active.acquire(INDEX, 0, 0).unwrap();
    active.index_document("kept").unwrap();
    let pointer = active.commit().unwrap();
    let key = pointer.objects[0].key.clone();

    env.backend.poison_gets();
    assert_eq!(
        env.backend.get_object(&env.write_a, 0, &key).unwrap_err(),
        Error::Poisoned
    );

    let mut reader = Process::open(env.backend.clone(), env.listen.clone()).unwrap();
    assert_eq!(reader.hydrate(INDEX, 0).unwrap_err(), Error::Poisoned);
}

#[test]
fn second_put_of_an_object_is_immutable() {
    let env = env();
    let key = "swarm/docs/0/0/once";
    env.backend
        .put_object(&env.write_a, 0, key, b"abcd".to_vec())
        .unwrap();
    assert_eq!(
        env.backend
            .put_object(&env.write_a, 0, key, b"efgh".to_vec())
            .unwrap_err(),
        Error::Immutable {
            key: key.to_owned(),
        }
    );
    assert_eq!(
        env.backend.inspect_object(&env.write_a, 0, key).unwrap(),
        b"abcd"
    );
}

#[test]
fn missing_object_is_not_found() {
    let env = env();
    let key = "swarm/docs/0/0/missing";
    assert_eq!(
        env.backend.get_object(&env.write_a, 0, key).unwrap_err(),
        Error::NotFound {
            key: key.to_owned(),
        }
    );
    assert_eq!(
        env.backend.read_length(&env.listen, 0, key).unwrap_err(),
        Error::NotFound {
            key: key.to_owned(),
        }
    );
    assert_eq!(
        env.backend
            .inspect_object(&env.write_a, 0, key)
            .unwrap_err(),
        Error::NotFound {
            key: key.to_owned(),
        }
    );
}

#[test]
fn pointer_before_open_is_not_open() {
    let env = env();
    assert_eq!(env.backend.pointer(INDEX, 0).unwrap_err(), Error::NotOpen);
    assert_eq!(env.backend.summary(INDEX, 0).unwrap_err(), Error::NotOpen);
    assert_eq!(
        env.backend.read_log(&env.write_a, INDEX, 0).unwrap_err(),
        Error::NotOpen
    );
    let pointer = ShardPointer {
        objects: Vec::new(),
        seq: 0,
        fencing_token: 0,
        bloom: Vec::new(),
        facet_min: 0,
        facet_max: 0,
        medoid_bound: 0,
        hash: [0; 32],
    };
    assert_eq!(
        env.backend
            .cas_pointer(&env.write_a, INDEX, 0, &pointer, pointer.clone())
            .unwrap_err(),
        Error::NotOpen
    );
}

#[test]
fn shard_outside_fixed_n_is_out_of_range() {
    let env = env();
    let n = env.backend.settings().unwrap().n;
    assert_eq!(
        env.backend
            .open_virtual_shard(&env.secret, INDEX, n)
            .unwrap_err(),
        Error::ShardOutOfRange { shard: n, n }
    );
    assert!(!env.backend.log_prefix_exists(INDEX, n));
}

#[test]
fn accept_rejects_a_docid_assigned_by_placement() {
    let env = env();
    open_shard(&env, 0);
    let mut writer = Process::open(env.backend.clone(), env.write_a.clone()).unwrap();
    writer.acquire(INDEX, 0, 0).unwrap();
    assert_eq!(
        writer
            .accept(Placement {
                index: INDEX.to_owned(),
                shard: 0,
                body: "assigned".to_owned(),
                docid: Some(7),
            })
            .unwrap_err(),
        Error::DocidAssignedByPlacement
    );
    let doc = writer
        .accept(Placement {
            index: INDEX.to_owned(),
            shard: 0,
            body: "kept".to_owned(),
            docid: None,
        })
        .unwrap();
    assert_eq!(doc.body, "kept");
    assert_eq!(doc.docid, seekstorm_durable::doc_id(0, 4, 0));
    assert_eq!(count_body(&writer.search("").unwrap(), "assigned"), 0);
    assert_eq!(count_body(&writer.search("").unwrap(), "kept"), 1);
}

#[test]
fn hydrate_rejects_an_object_hash_that_disagrees_with_the_pointer() {
    let env = env();
    open_shard(&env, 0);
    let bytes = b"level-bytes".to_vec();
    let key = "swarm/docs/0/0/bad-hash".to_owned();
    env.backend
        .put_object(&env.write_a, 0, &key, bytes.clone())
        .unwrap();
    let expected = env.backend.pointer(INDEX, 0).unwrap();
    let mut hash = content_hash(&bytes);
    hash[0] ^= 0xff;
    assert_ne!(hash, content_hash(&bytes));
    let mut pointer = expected.clone();
    pointer.objects.push(ObjectRef {
        key: key.clone(),
        len: bytes.len() as u64,
        hash,
        level: 0,
    });
    pointer.seq = expected.seq + 1;
    pointer.hash = hash;
    env.backend
        .cas_pointer(&env.write_a, INDEX, 0, &expected, pointer)
        .unwrap();

    let mut reader = Process::open(env.backend.clone(), env.listen.clone()).unwrap();
    match reader.hydrate(INDEX, 0).unwrap_err() {
        Error::Corrupt { detail } => {
            assert!(
                detail.contains(&key),
                "hash mismatch was not reported: {detail}"
            );
        }
        other => panic!("hash mismatch was not corrupt: {other:?}"),
    }
}

fn cas_with_object(
    env: &Env,
    expected: &ShardPointer,
    key: String,
    len: u64,
    hash: [u8; 32],
) -> Result<ShardPointer, Error> {
    let mut bogus = expected.clone();
    bogus.objects.push(ObjectRef {
        key,
        len,
        hash,
        level: 0,
    });
    bogus.seq = expected.seq + 1;
    bogus.hash = hash;
    env.backend
        .cas_pointer(&env.write_a, INDEX, 0, expected, bogus)
}

fn levels_from_cache(process: &Process, pointer: &ShardPointer) -> Vec<LevelObject> {
    pointer
        .objects
        .iter()
        .map(|object| {
            let bytes = std::fs::read(process.cache_dir().join(&object.key)).unwrap();
            LevelObject::from_bytes(&bytes).unwrap()
        })
        .collect()
}

fn green_is_only_in_the_tail(levels: &[LevelObject], log: &[Record], pointer_seq: u64) -> bool {
    let in_object = levels
        .iter()
        .any(|level| level.docstore.iter().any(|doc| doc.body == "green"));
    let in_tail = log.iter().any(|record| {
        record.seq() > pointer_seq
            && matches!(record, Record::Index { doc, .. } if doc.body == "green")
    });
    !in_object && in_tail
}

fn trace_is_pointer_then_objects_then_tail(trace: &[HydrationStep]) -> bool {
    let Some(tail_at) = trace
        .iter()
        .rposition(|step| matches!(step, HydrationStep::Tail { .. }))
    else {
        return false;
    };
    if !matches!(trace.first(), Some(HydrationStep::Pointer)) {
        return false;
    }
    trace.iter().enumerate().all(|(index, step)| match step {
        HydrationStep::Pointer => index == 0,
        HydrationStep::Object { .. } => index > 0 && index < tail_at,
        HydrationStep::Tail { .. } => index == tail_at,
    })
}
