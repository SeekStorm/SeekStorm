//! Negative check: a certificate bound to one swarm is refused by another.

use seekstorm_swarm::capabilities::{
    Authority, Error, Rights, ShardLog, append_record, verify_certificate,
};
use seekstorm_swarm::pq1::SwarmSettings;

fn authority() -> (Authority, u64) {
    let mut settings = SwarmSettings::pq1(4, 7070);
    settings.indices = vec!["books".into()];
    settings.schema = "title:text".into();
    settings.bucket_prefix = "seek".into();
    let authority = Authority::generate(settings).unwrap();
    (authority, 1_700_000_000)
}

#[test]
fn a_certificate_for_another_swarm_is_rejected() {
    // Forbidden action: accept a certificate whose swarm id is not the swarm checking it.
    let (authority, now) = authority();
    let writer = authority.issue(Rights::write_shard(0), now + 1000).unwrap();
    let root = authority.public_key();
    let swarm = *authority.swarm_id().as_bytes();
    let mut other_swarm = swarm;
    other_swarm[0] ^= 0xff;

    assert_eq!(
        verify_certificate(&root, &writer.certificate, &other_swarm, now),
        Err(Error::SwarmMismatch)
    );

    let mut log = ShardLog::new();
    assert_eq!(
        append_record(
            &root,
            &writer.certificate,
            &other_swarm,
            now,
            0,
            b"foreign",
            &mut log
        ),
        Err(Error::SwarmMismatch)
    );
    assert!(log.records.is_empty());
    assert_eq!(log.next_docid, 1);
}
