#![allow(missing_docs)]

mod common;

use seekstorm_durable::{Error, Process, Record, Role, StoredDoc, doc_id};

use common::{INDEX, env, open_shard};

/// After a successor presents the current fencing token, the previous writer
/// cannot append or publish. The document it already assigned stays in the log
/// with the same id, and the successor's next id continues from that counter.
#[test]
fn fenced_out_writer_cannot_append_or_publish() {
    let env = env();
    open_shard(&env, 0);
    let mut first = Process::open(env.backend.clone(), env.write_a.clone()).unwrap();
    let mut second = Process::open(env.backend.clone(), env.write_b.clone()).unwrap();

    let token = first.acquire(INDEX, 0, 0).unwrap();
    assert_eq!(token, 1);
    let kept = first.index_document("kept").unwrap();
    assert_eq!(kept.docid, doc_id(0, 4, 0));
    assert_eq!(kept.seq, 1);

    let successor = second.acquire(INDEX, 0, token).unwrap();
    assert_eq!(successor, 2);
    assert_eq!(env.backend.fencing_token(INDEX, 0).unwrap(), 2);
    assert_eq!(second.role(), Role::Active);
    let pointer = env.backend.pointer(INDEX, 0).unwrap();
    assert_eq!(pointer.fencing_token, 2);
    assert!(pointer.objects.is_empty());
    assert_eq!(pointer.seq, 0);

    assert_eq!(first.index_document("stale").unwrap_err(), Error::NotActive);
    assert_eq!(first.role(), Role::Backup);

    let planted = StoredDoc {
        seq: 99,
        docid: 99,
        body: "should-not-publish".to_owned(),
        facet: 0,
    };
    assert_eq!(
        first
            .publish_generation(INDEX, 0, &pointer, &[planted])
            .unwrap_err(),
        Error::NotActive
    );
    assert!(env.backend.object_keys().is_empty());
    assert_eq!(env.backend.pointer(INDEX, 0).unwrap(), pointer);

    env.backend.clear_ops();
    let gets = env.backend.get_count();
    let served = first.search("kept").unwrap();
    assert!(
        served.is_empty(),
        "backup answered an uncommitted record: {served:?}"
    );
    assert_eq!(first.search("stale").unwrap().len(), 0);
    assert_eq!(env.backend.get_count(), gets);
    assert!(env.backend.ops().is_empty());

    let continued = second.index_document("continued").unwrap();
    assert_eq!(continued.docid, doc_id(1, 4, 0));
    assert_eq!(continued.seq, kept.seq + 1);
    assert_eq!(second.search("continued").unwrap().len(), 1);
    assert_eq!(env.backend.fencing_token(INDEX, 0).unwrap(), 2);
    assert!(env.backend.object_keys().is_empty());

    let log = env.backend.read_log(&env.write_b, INDEX, 0).unwrap();
    let indexed: Vec<_> = log
        .iter()
        .map(|record| match record {
            Record::Index { doc, .. } => (doc.seq, doc.docid, doc.body.as_str()),
            other => panic!("fence wrote a non-index record: {other:?}"),
        })
        .collect();
    assert_eq!(
        indexed,
        vec![
            (kept.seq, kept.docid, "kept"),
            (continued.seq, continued.docid, "continued"),
        ]
    );
}
