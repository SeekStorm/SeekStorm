//! Rights invariants. No network.

use seekstorm_swarm::capabilities::{
    Authority, Error, ListenerLog, Rights, ShardLog, SwarmControl, accept_placement, append_record,
    apply_listener, certificate_from_apikey, place, promote, rotate_transport, set_bucket_prefix,
    set_schema, set_shard_count, sign_promote, spread_targets, verify_certificate,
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
fn without_write_the_record_is_not_appended_and_promotion_is_rejected() {
    let (authority, now) = authority();
    let expires = now + 1000;
    let listener = authority.issue(Rights::listen(), expires).unwrap();
    let writer = authority.issue(Rights::write_shard(0), expires).unwrap();
    let root = authority.public_key();
    let swarm = *authority.swarm_id().as_bytes();
    let mut log = ShardLog::new();

    assert_eq!(
        append_record(
            &root,
            &listener.certificate,
            &swarm,
            now,
            0,
            b"doc",
            &mut log
        ),
        Err(Error::RightDenied)
    );
    assert!(log.records.is_empty());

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

    let writer_request = sign_promote(&writer.secret, 0, 1);
    assert_eq!(
        promote(
            &root,
            &writer.certificate,
            &swarm,
            now,
            &writer_request,
            &mut log
        ),
        Ok(1)
    );
    assert_eq!(log.fencing, 1);
}

#[test]
fn round_robin_without_write_places_and_the_active_assigns_the_docid() {
    let (authority, now) = authority();
    let expires = now + 1000;
    let placer = authority.issue(Rights::round_robin(), expires).unwrap();
    let active = authority.issue(Rights::write_shard(0), expires).unwrap();
    let root = authority.public_key();
    let swarm = *authority.swarm_id().as_bytes();
    assert!(placer.certificate.rights.write_shards.is_empty());
    assert!(!active.certificate.rights.round_robin);

    let placement = place(&root, &placer.certificate, &swarm, now, 4, 0, b"hello").unwrap();
    assert_eq!(placement.shard, 0);
    assert_eq!(placement.body, b"hello");

    let mut log = ShardLog::new();
    assert_eq!(
        append_record(
            &root,
            &placer.certificate,
            &swarm,
            now,
            placement.shard,
            &placement.body,
            &mut log
        ),
        Err(Error::RightDenied)
    );
    assert!(log.records.is_empty());
    assert_eq!(log.next_docid, 1);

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
    assert_eq!(record.body, b"hello");
    assert_eq!(log.records.len(), 1);
    assert_eq!(log.next_docid, 2);
}

#[test]
fn write_without_round_robin_does_not_spread() {
    let (authority, now) = authority();
    let expires = now + 1000;
    let writer = authority.issue(Rights::write_shard(0), expires).unwrap();
    let root = authority.public_key();
    let swarm = *authority.swarm_id().as_bytes();

    let targets = spread_targets(&writer.certificate, 4).unwrap();
    assert_eq!(targets, vec![0]);
    assert!(!targets.contains(&1));
    assert!(!targets.contains(&2));
    assert!(!targets.contains(&3));
    assert_eq!(
        place(&root, &writer.certificate, &swarm, now, 4, 1, b"doc"),
        Err(Error::RightDenied)
    );

    let mut shard0 = ShardLog::new();
    let mut shard1 = ShardLog::new();
    append_record(
        &root,
        &writer.certificate,
        &swarm,
        now,
        0,
        b"local",
        &mut shard0,
    )
    .unwrap();
    assert_eq!(
        append_record(
            &root,
            &writer.certificate,
            &swarm,
            now,
            1,
            b"other",
            &mut shard1
        ),
        Err(Error::RightDenied)
    );
    assert_eq!(shard0.records.len(), 1);
    assert!(shard1.records.is_empty());
}

#[test]
fn rotating_the_secret_or_the_shard_count_requires_generation() {
    let (authority, now) = authority();
    let expires = now + 1000;
    let writer = authority.issue(Rights::write_shard(0), expires).unwrap();
    let generation = authority.issue(Rights::generation(), expires).unwrap();
    let root = authority.public_key();
    let swarm = *authority.swarm_id().as_bytes();
    let mut control = SwarmControl::from_authority(&authority);
    let transport = *control.transport.as_bytes();
    let shard_count = control.shard_count;
    let schema = control.schema.clone();
    let bucket = control.bucket_prefix.clone();

    assert_eq!(
        rotate_transport(&root, &writer.certificate, &swarm, now, &mut control),
        Err(Error::RightDenied)
    );
    assert_eq!(
        set_shard_count(&root, &writer.certificate, &swarm, now, &mut control, 8),
        Err(Error::RightDenied)
    );
    assert_eq!(
        set_schema(
            &root,
            &writer.certificate,
            &swarm,
            now,
            &mut control,
            "body:text"
        ),
        Err(Error::RightDenied)
    );
    assert_eq!(
        set_bucket_prefix(
            &root,
            &writer.certificate,
            &swarm,
            now,
            &mut control,
            "other"
        ),
        Err(Error::RightDenied)
    );
    assert_eq!(control.transport.as_bytes(), &transport);
    assert_eq!(control.shard_count, shard_count);
    assert_eq!(control.schema, schema);
    assert_eq!(control.bucket_prefix, bucket);

    rotate_transport(&root, &generation.certificate, &swarm, now, &mut control).unwrap();
    set_shard_count(&root, &generation.certificate, &swarm, now, &mut control, 8).unwrap();
    set_schema(
        &root,
        &generation.certificate,
        &swarm,
        now,
        &mut control,
        "body:text",
    )
    .unwrap();
    set_bucket_prefix(
        &root,
        &generation.certificate,
        &swarm,
        now,
        &mut control,
        "other",
    )
    .unwrap();
    assert_ne!(control.transport.as_bytes(), &transport);
    assert_eq!(control.shard_count, 8);
    assert_eq!(control.schema, "body:text");
    assert_eq!(control.bucket_prefix, "other");
}

#[test]
fn an_expired_certificate_is_rejected() {
    let (authority, _now) = authority();
    let mut rights = Rights::write_shard(0);
    rights.round_robin = true;
    rights.generation = true;
    let credential = authority.issue(rights, 100).unwrap();
    let root = authority.public_key();
    let swarm = *authority.swarm_id().as_bytes();

    verify_certificate(&root, &credential.certificate, &swarm, 99).unwrap();
    assert_eq!(
        verify_certificate(&root, &credential.certificate, &swarm, 100),
        Err(Error::Expired)
    );

    let mut log = ShardLog::new();
    assert!(
        append_record(
            &root,
            &credential.certificate,
            &swarm,
            100,
            0,
            b"late",
            &mut log
        )
        .is_err()
    );
    assert!(log.records.is_empty());
    assert!(place(&root, &credential.certificate, &swarm, 100, 4, 0, b"late").is_err());
    let mut control = SwarmControl::from_authority(&authority);
    assert!(rotate_transport(&root, &credential.certificate, &swarm, 100, &mut control).is_err());
    let request = sign_promote(&credential.secret, 0, 1);
    assert!(
        promote(
            &root,
            &credential.certificate,
            &swarm,
            100,
            &request,
            &mut log
        )
        .is_err()
    );
    assert_eq!(log.fencing, 0);
}

#[test]
fn a_public_apikey_is_not_a_swarm_certificate() {
    let (authority, now) = authority();
    let credential = authority.issue(Rights::listen(), now + 10).unwrap();
    let root = authority.public_key();
    let swarm = *authority.swarm_id().as_bytes();

    assert_eq!(
        certificate_from_apikey("pk_live_public"),
        Err(Error::NotACertificate)
    );
    assert_eq!(certificate_from_apikey(""), Err(Error::NotACertificate));
    let public_bytes = credential.certificate.node_public.to_bytes();
    let public_text = String::from_utf8_lossy(&public_bytes);
    assert_eq!(
        certificate_from_apikey(&public_text),
        Err(Error::NotACertificate)
    );
    verify_certificate(&root, &credential.certificate, &swarm, now).unwrap();

    let mut log = ListenerLog::default();
    let mut shard = ShardLog::new();
    let writer = authority.issue(Rights::write_shard(0), now + 10).unwrap();
    let record = append_record(
        &root,
        &writer.certificate,
        &swarm,
        now,
        0,
        b"body",
        &mut shard,
    )
    .unwrap();
    let mut one_signature = writer.certificate.clone();
    one_signature.signature.mldsa.clear();
    assert!(
        apply_listener(
            &root,
            &credential.certificate,
            &one_signature,
            &swarm,
            now,
            &record,
            &mut log
        )
        .is_err()
    );
    assert!(log.applied.is_empty());
}

#[test]
fn a_flipped_record_mac_is_rejected() {
    let (authority, now) = authority();
    let expires = now + 1000;
    let listener = authority.issue(Rights::listen(), expires).unwrap();
    let writer = authority.issue(Rights::write_shard(0), expires).unwrap();
    let root = authority.public_key();
    let swarm = *authority.swarm_id().as_bytes();
    let mut shard = ShardLog::new();
    let record = append_record(
        &root,
        &writer.certificate,
        &swarm,
        now,
        0,
        b"body",
        &mut shard,
    )
    .unwrap();

    let mut flipped = record.clone();
    flipped.mac[0] ^= 0xff;
    let mut applied = ListenerLog::default();
    assert_eq!(
        apply_listener(
            &root,
            &listener.certificate,
            &writer.certificate,
            &swarm,
            now,
            &flipped,
            &mut applied
        ),
        Err(Error::MacRejected)
    );
    assert!(applied.applied.is_empty());

    apply_listener(
        &root,
        &listener.certificate,
        &writer.certificate,
        &swarm,
        now,
        &record,
        &mut applied,
    )
    .unwrap();
    assert_eq!(applied.applied.len(), 1);
}

#[test]
fn a_certificate_suite_other_than_pq1_is_rejected() {
    let (authority, now) = authority();
    let writer = authority.issue(Rights::write_shard(0), now + 1000).unwrap();
    let root = authority.public_key();
    let swarm = *authority.swarm_id().as_bytes();
    let mut other = writer.certificate.clone();
    other.suite = "dilithium".into();

    assert_eq!(
        verify_certificate(&root, &other, &swarm, now),
        Err(Error::SuiteRejected)
    );
    let mut log = ShardLog::new();
    assert_eq!(
        append_record(&root, &other, &swarm, now, 0, b"doc", &mut log),
        Err(Error::SuiteRejected)
    );
    assert!(log.records.is_empty());
}

#[test]
fn promote_rejects_a_fencing_gap_and_a_bad_signature() {
    let (authority, now) = authority();
    let writer = authority.issue(Rights::write_shard(0), now + 1000).unwrap();
    let root = authority.public_key();
    let swarm = *authority.swarm_id().as_bytes();
    let mut log = ShardLog::new();

    let skip = sign_promote(&writer.secret, 0, 2);
    assert_eq!(
        promote(&root, &writer.certificate, &swarm, now, &skip, &mut log),
        Err(Error::RightDenied)
    );
    assert_eq!(log.fencing, 0);

    let mut bad = sign_promote(&writer.secret, 0, 1);
    bad.signature.ed25519[0] ^= 0xff;
    assert_eq!(
        promote(&root, &writer.certificate, &swarm, now, &bad, &mut log),
        Err(Error::SignatureRejected)
    );
    assert_eq!(log.fencing, 0);
}
