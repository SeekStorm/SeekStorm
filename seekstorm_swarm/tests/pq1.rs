//! Suite `pq1` invariants. No network.

use seekstorm_swarm::pq1::{
    Accept, Commit, Error, HybridPublic, HybridSecret, Initiator, NodeEnvelope, OperatorSeed,
    Responder, Root, SUITE, SealedEnvelope, SwarmSettings, accept_suite, derive_session_key,
    mac_hook, record_mac, sign_commit, sign_commit_hook, swarm_id, verify_commit,
    verify_commit_hook, verify_dual, verify_mac_hook, verify_record_mac,
};

#[test]
fn a_single_signature_is_rejected() {
    let secret = HybridSecret::generate();
    let public = secret.public_key();
    let signature = secret.sign(b"certificate");
    verify_dual(&public, b"certificate", &signature).unwrap();

    let mut mldsa_only = signature.clone();
    mldsa_only.ed25519.clear();
    assert_eq!(
        verify_dual(&public, b"certificate", &mldsa_only),
        Err(Error::SignatureIncomplete)
    );

    let mut ed25519_only = signature;
    ed25519_only.mldsa.clear();
    assert_eq!(
        verify_dual(&public, b"certificate", &ed25519_only),
        Err(Error::SignatureIncomplete)
    );
}

#[test]
fn handshake_without_ml_kem_does_not_derive_a_session_key() {
    assert_eq!(
        derive_session_key(None, Some(&[7u8; 32])).unwrap_err(),
        Error::HandshakeIncomplete
    );

    let (_initiator, hello) = Initiator::start_without_mlkem();
    assert!(hello.mlkem_encapsulation_key.is_none());
    assert_eq!(Responder::accept(&hello).unwrap_err(), Error::ClassicalOnly);

    let (_initiator, mut hello) = Initiator::start();
    hello.mlkem_encapsulation_key = None;
    assert_eq!(hello.suite.as_deref(), Some(SUITE));
    assert_eq!(
        Responder::accept(&hello).unwrap_err(),
        Error::HandshakeIncomplete
    );
}

#[test]
fn commit_signature_must_cover_the_generation_hash() {
    let secret = HybridSecret::generate();
    let public = secret.public_key();
    let hash_a = [1u8; 32];
    let hash_b = [2u8; 32];
    let commit = sign_commit(&secret, &hash_a, 4, 9);
    verify_commit(&public, &commit).unwrap();

    let mut other_hash = commit.clone();
    other_hash.generation_hash = hash_b.to_vec();
    assert_eq!(
        verify_commit(&public, &other_hash),
        Err(Error::CommitRejected)
    );

    let uncovered = Commit {
        generation_hash: hash_a.to_vec(),
        seq_lo: 4,
        seq_hi: 9,
        signature: secret.sign(b"pq1-commit-without-the-generation-hash"),
    };
    assert_eq!(
        verify_commit(&public, &uncovered),
        Err(Error::CommitRejected)
    );
}

#[test]
fn missing_suite_or_a_name_other_than_pq1_is_rejected() {
    assert_eq!(accept_suite(None), Err(Error::SuiteMissing));
    assert_eq!(accept_suite(Some("")), Err(Error::SuiteEmpty));
    assert_eq!(accept_suite(Some("classical")), Err(Error::ClassicalOnly));
    assert_eq!(accept_suite(Some("ed25519")), Err(Error::ClassicalOnly));
    assert_eq!(accept_suite(Some("x25519")), Err(Error::ClassicalOnly));
    assert_eq!(accept_suite(Some("dilithium")), Err(Error::SuiteRejected));
    assert!(accept_suite(Some(SUITE)).is_ok());
    assert_ne!(accept_suite(Some("")), accept_suite(Some("classical")));

    let (_initiator, mut hello) = Initiator::start();
    hello.suite = None;
    assert_eq!(Responder::accept(&hello).unwrap_err(), Error::SuiteMissing);
    hello.suite = Some(String::new());
    assert_eq!(Responder::accept(&hello).unwrap_err(), Error::SuiteEmpty);

    let mut settings = SwarmSettings::pq1(2, 9);
    assert!(settings.canonical().starts_with("suite=pq1\n"));
    settings.suite.clear();
    let canonical = settings.canonical();
    assert!(canonical.starts_with("suite=\n"));
    assert!(!canonical.contains("classical"));
    assert!(!canonical.contains("ed25519"));
}

#[test]
fn the_same_seed_with_another_suite_is_another_swarm() {
    let seed = OperatorSeed::from_bytes([9u8; 32]);
    let mut pq1 = SwarmSettings::pq1(4, 7070);
    pq1.indices = vec!["docs".into(), "books".into()];
    pq1.schema = "title:text".into();
    pq1.bucket_prefix = "seek".into();
    let mut classical = pq1.clone();
    classical.suite = "classical".into();
    let mut empty = pq1.clone();
    empty.suite.clear();

    let pq1_id = swarm_id(&seed, &pq1);
    assert_ne!(pq1_id, swarm_id(&seed, &classical));
    assert_ne!(pq1_id, swarm_id(&seed, &empty));
    assert_eq!(pq1_id, swarm_id(&seed, &pq1));
}

#[test]
fn hmac_with_the_wrong_epoch_key_is_rejected() {
    let canonical = b"index-record";
    let mac = record_mac(&[1u8; 32], canonical).unwrap();
    verify_record_mac(&[1u8; 32], canonical, &mac).unwrap();
    assert_eq!(
        verify_record_mac(&[2u8; 32], canonical, &mac),
        Err(Error::MacRejected)
    );
}

#[test]
fn a_closed_session_does_not_open_with_the_next_ephemeral() {
    let (initiator, hello) = Initiator::start();
    let (first_responder, accept) = Responder::accept(&hello).unwrap();
    let first_initiator = initiator.finish(&accept).unwrap();
    assert_eq!(first_initiator.as_bytes(), first_responder.as_bytes());
    let ciphertext = first_initiator.seal(b"oplog-tail").unwrap();
    assert_eq!(first_responder.open(&ciphertext).unwrap(), b"oplog-tail");
    let first_key = *first_initiator.as_bytes();
    drop(first_initiator);
    drop(first_responder);

    let (next_initiator, next_hello) = Initiator::start();
    let (next_responder, next_accept) = Responder::accept(&next_hello).unwrap();
    let next_key = next_initiator.finish(&next_accept).unwrap();
    assert_ne!(first_key, *next_responder.as_bytes());
    assert_ne!(first_key, *next_key.as_bytes());
    assert!(next_responder.open(&ciphertext).is_err());
    assert!(next_key.open(&ciphertext).is_err());
}

#[test]
fn the_swarm_seed_is_not_derived_from_the_passphrase() {
    let seed = OperatorSeed::from_os();
    let root = Root::generate();
    let settings = SwarmSettings::pq1(2, 1);
    let id = swarm_id(&seed, &settings);
    let sealed = root.seal("correct horse").unwrap();
    let opened = Root::unseal(&sealed, "correct horse").unwrap();
    assert_eq!(opened.public_key().to_bytes(), root.public_key().to_bytes());
    assert_eq!(
        Root::unseal(&sealed, "wrong passphrase").unwrap_err(),
        Error::PassphraseRejected
    );
    let _other_wrap = root.seal("another passphrase").unwrap();
    assert_eq!(swarm_id(&seed, &settings), id);
    assert_ne!(OperatorSeed::from_os().as_bytes(), seed.as_bytes());
}

#[test]
fn hello_without_x25519_does_not_derive_a_key() {
    let (_initiator, mut hello) = Initiator::start();
    hello.x25519_public = None;
    assert_eq!(
        Responder::accept(&hello).unwrap_err(),
        Error::HandshakeIncomplete
    );
}

#[test]
fn a_present_signature_that_does_not_verify_is_rejected() {
    let secret = HybridSecret::generate();
    let public = secret.public_key();
    let message = b"certificate";
    let signature = secret.sign(message);
    verify_dual(&public, message, &signature).unwrap();

    let mut flipped = signature;
    flipped.mldsa[0] ^= 0xff;
    assert!(!flipped.mldsa.is_empty());
    assert!(!flipped.ed25519.is_empty());
    assert_eq!(
        verify_dual(&public, message, &flipped),
        Err(Error::SignatureRejected)
    );

    let other = HybridSecret::generate();
    let wrong_key = other.sign(message);
    assert_eq!(
        verify_dual(&public, message, &wrong_key),
        Err(Error::SignatureRejected)
    );
}

#[test]
fn a_truncated_or_retagged_session_message_is_rejected() {
    let (initiator, hello) = Initiator::start();
    let (_responder, accept) = Responder::accept(&hello).unwrap();
    let key = initiator.finish(&accept).unwrap();
    let session = key.session(0);
    let sealed = session.seal(b"oplog-tail").unwrap();
    assert_eq!(session.open(&sealed).unwrap(), b"oplog-tail");

    assert_eq!(session.open(&[]), Err(Error::DecryptFailed));
    assert_eq!(session.open(&sealed[..11]), Err(Error::DecryptFailed));
    let mut retagged = sealed;
    let last = retagged.len() - 1;
    retagged[last] ^= 0xff;
    assert_eq!(session.open(&retagged), Err(Error::DecryptFailed));
}

#[test]
fn a_truncated_public_key_or_envelope_is_rejected() {
    assert_eq!(HybridPublic::from_bytes(&[]), Err(Error::KeyRejected));
    assert_eq!(
        HybridPublic::from_bytes(&[0, 0, 0, 1]),
        Err(Error::KeyRejected)
    );

    let seed = OperatorSeed::from_bytes([3u8; 32]);
    let sealed = SealedEnvelope {
        bytes: b"PQ1E1".to_vec(),
    };
    assert_eq!(
        NodeEnvelope::open(&sealed, &seed).unwrap_err(),
        Error::DecryptFailed
    );
}

#[test]
fn initiator_finish_rejects_another_suite_or_an_empty_mlkem_ciphertext() {
    let (initiator, _hello) = Initiator::start();
    let other_suite = Accept {
        suite: "dilithium".into(),
        mlkem_ciphertext: vec![1],
        x25519_public: [0u8; 32],
    };
    assert_eq!(
        initiator.finish(&other_suite).unwrap_err(),
        Error::SuiteRejected
    );

    let (initiator, _hello) = Initiator::start();
    let empty_kem = Accept {
        suite: SUITE.to_string(),
        mlkem_ciphertext: Vec::new(),
        x25519_public: [1u8; 32],
    };
    assert_eq!(
        initiator.finish(&empty_kem).unwrap_err(),
        Error::HandshakeIncomplete
    );
}

#[test]
fn oplog_hooks_fail_closed_on_an_empty_key_or_a_bad_commit() {
    assert_eq!(mac_hook(&[], b"record"), Vec::<u8>::new());
    assert!(!verify_mac_hook(&[], b"record", b""));

    let epoch = [4u8; 32];
    let mac = mac_hook(&epoch, b"record");
    assert_eq!(mac.len(), 48);
    assert!(verify_mac_hook(&epoch, b"record", &mac));
    let mut flipped = mac.clone();
    flipped[0] ^= 0xff;
    assert!(!verify_mac_hook(&epoch, b"record", &flipped));
    assert!(!verify_mac_hook(&[5u8; 32], b"record", &mac));

    let secret = HybridSecret::generate();
    let public = secret.public_key();
    let (mldsa, ed25519) = sign_commit_hook(&secret, b"generation");
    assert!(verify_commit_hook(&public, b"generation", &mldsa, &ed25519));
    assert!(!verify_commit_hook(&public, b"generation", &[], &ed25519));
    assert!(!verify_commit_hook(&public, b"other", &mldsa, &ed25519));
}
