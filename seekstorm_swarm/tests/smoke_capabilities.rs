//! Smoke for the three rights: one root, three certificates, no network.

use seekstorm_swarm::capabilities::{
    Authority, Error, ListenerLog, Rights, ShardLog, accept_placement, apply_listener, place,
    promote, sign_promote,
};
use seekstorm_swarm::pq1::SwarmSettings;

#[test]
fn placement_reaches_the_active_and_the_listener_cannot_promote() {
    let mut settings = SwarmSettings::pq1(2, 7070);
    settings.indices = vec!["docs".into()];
    settings.schema = "title:text".into();
    settings.bucket_prefix = "b".into();
    let authority = Authority::generate(settings).unwrap();
    let now = 1_700_000_000;
    let expires = now + 3600;
    let active = authority.issue(Rights::write_shard(0), expires).unwrap();
    let placer = authority.issue(Rights::round_robin(), expires).unwrap();
    let listener = authority.issue(Rights::listen(), expires).unwrap();

    assert!(!active.certificate.rights.round_robin);
    assert!(active.certificate.rights.can_write(0));
    assert!(!active.certificate.rights.can_write(1));
    assert!(placer.certificate.rights.round_robin);
    assert!(placer.certificate.rights.write_shards.is_empty());
    assert!(!listener.certificate.rights.generation);
    assert!(listener.certificate.rights.write_shards.is_empty());
    assert!(!listener.certificate.rights.round_robin);
    assert_ne!(
        active.secret.public_key().to_bytes(),
        authority.public_key().to_bytes()
    );

    let root = authority.public_key();
    let swarm = *authority.swarm_id().as_bytes();
    let placement = place(&root, &placer.certificate, &swarm, now, 2, 0, b"doc-1").unwrap();
    assert_eq!(placement.shard, 0);

    let mut log = ShardLog::new();
    let record = accept_placement(
        &root,
        &active.certificate,
        &placer.certificate,
        &swarm,
        now,
        &placement,
        &mut log,
    )
    .unwrap();
    assert_eq!(record.docid, 1);
    assert_eq!(record.body, b"doc-1");
    assert_eq!(log.records.len(), 1);

    let mut applied = ListenerLog::default();
    apply_listener(
        &root,
        &listener.certificate,
        &active.certificate,
        &swarm,
        now,
        &record,
        &mut applied,
    )
    .unwrap();
    assert_eq!(applied.applied.len(), 1);
    assert_eq!(applied.applied[0].docid, 1);
    assert_eq!(applied.applied[0].body, b"doc-1");

    let request = sign_promote(&listener.secret, 0, 1);
    assert_eq!(
        promote(
            &root,
            &listener.certificate,
            &swarm,
            now,
            &request,
            &mut log
        ),
        Err(Error::RightDenied)
    );
    assert_eq!(log.fencing, 0);
}
