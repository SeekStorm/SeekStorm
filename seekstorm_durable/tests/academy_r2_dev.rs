#![allow(missing_docs)]

mod common;

use seekstorm_durable::{LevelObject, Process, Record, doc_id};

use common::{INDEX, count_body, env, open_shard};

/// The successor did not index "kept", but that record is already in the log.
/// Commit moves the pointer past it, so the generation object has to contain it.
/// Before the fix, commit published only this process's pending documents.
#[test]
fn failover_commit_keeps_documents_already_in_the_log() {
    let env = env();
    open_shard(&env, 0);
    let mut first = Process::open(env.backend.clone(), env.write_a.clone()).unwrap();
    let mut second = Process::open(env.backend.clone(), env.write_b.clone()).unwrap();

    let token = first.acquire(INDEX, 0, 0).unwrap();
    let kept = first.index_document("kept").unwrap();
    assert_eq!(kept.docid, doc_id(0, 4, 0));
    assert_eq!(kept.seq, 1);

    second.acquire(INDEX, 0, token).unwrap();
    let continued = second.index_document("continued").unwrap();
    assert_eq!(continued.docid, doc_id(1, 4, 0));
    assert_eq!(continued.seq, kept.seq + 1);

    let pointer = second.commit().unwrap();
    assert!(
        kept.seq <= pointer.seq,
        "pointer did not cover the earlier log record"
    );

    let log = env.backend.read_log(&env.write_b, INDEX, 0).unwrap();
    assert!(
        log.iter().any(|record| {
            matches!(record, Record::Index { doc, .. } if doc.body == "kept" && doc.seq == kept.seq)
        }),
        "log lost the fenced writer's document"
    );

    let stored = env
        .backend
        .inspect_object(&env.listen, 0, &pointer.objects[0].key)
        .unwrap();
    let level = LevelObject::from_bytes(&stored).unwrap();
    assert_eq!(
        count_body(&level.docstore, "kept"),
        1,
        "generation dropped a log document the pointer now covers"
    );
    assert_eq!(count_body(&level.docstore, "continued"), 1);
    assert_eq!(level.docstore.len(), 2);

    let mut listener = Process::open(env.backend.clone(), env.listen.clone()).unwrap();
    listener.hydrate(INDEX, 0).unwrap();
    let served = listener.search("").unwrap();
    assert_eq!(count_body(&served, "kept"), 1);
    assert_eq!(count_body(&served, "continued"), 1);
    assert!(served.iter().all(|doc| doc.seq <= pointer.seq));
}
