//! Negative check: the install cache does not transfer a certificate to another root.

use seekstorm_swarm::capabilities::{
    Authority, Error, Rights, ShardLog, append_record, verify_certificate,
};
use seekstorm_swarm::pq1::{Root, SwarmSettings};

fn authority() -> (Authority, u64) {
    let mut settings = SwarmSettings::pq1(4, 7070);
    settings.indices = vec!["books".into()];
    settings.schema = "title:text".into();
    settings.bucket_prefix = "seek".into();
    let authority = Authority::generate(settings).unwrap();
    (authority, 1_700_000_000)
}

#[test]
fn a_cached_certificate_is_rejected_for_a_different_root() {
    // Forbidden action: accept a certificate under a root that did not sign it
    // after that certificate was installed under its signing root.
    let (authority, now) = authority();
    let writer = authority.issue(Rights::write_shard(0), now + 1000).unwrap();
    let root = authority.public_key();
    let other_root = Root::generate().public_key();
    let swarm = *authority.swarm_id().as_bytes();
    assert_ne!(root.to_bytes(), other_root.to_bytes());

    verify_certificate(&root, &writer.certificate, &swarm, now).unwrap();

    assert_eq!(
        verify_certificate(&other_root, &writer.certificate, &swarm, now),
        Err(Error::SignatureRejected)
    );

    let mut log = ShardLog::new();
    assert_eq!(
        append_record(
            &other_root,
            &writer.certificate,
            &swarm,
            now,
            0,
            b"foreign-root",
            &mut log
        ),
        Err(Error::SignatureRejected)
    );
    assert!(log.records.is_empty());
    assert_eq!(log.next_docid, 1);
}
