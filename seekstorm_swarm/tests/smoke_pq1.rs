//! Smoke for suite `pq1`: real algorithms, no network, no mocks.

use seekstorm_swarm::pq1::{
    HybridSecret, NodeEnvelope, OperatorSeed, Root, TransportKey, hash_generation, sign_commit,
    verify_commit, verify_dual,
};

#[test]
fn root_envelope_announcement_and_commit() {
    let root = Root::generate();
    let seed = OperatorSeed::from_os();
    let envelope = NodeEnvelope::new(
        &root,
        HybridSecret::generate(),
        TransportKey::generate(),
        b"node-a".to_vec(),
    );
    let sealed = envelope.seal(&seed).unwrap();
    let opened = NodeEnvelope::open(&sealed, &seed).unwrap();
    verify_dual(&root.public_key(), &opened.certificate, &opened.signature).unwrap();
    assert_ne!(
        opened.secret.public_key().to_bytes(),
        root.public_key().to_bytes()
    );
    assert!(NodeEnvelope::open(&sealed, &OperatorSeed::from_os()).is_err());

    let announcement = opened
        .transport
        .seal_announcement(&opened.secret, b"shard 0 seq 3")
        .unwrap();
    let plaintext = opened
        .transport
        .open_announcement(&opened.secret.public_key(), &announcement)
        .unwrap();
    assert_eq!(plaintext, b"shard 0 seq 3");
    assert_eq!(
        opened.transport.open(&announcement.ciphertext).unwrap(),
        b"shard 0 seq 3"
    );
    let mut one_signature = announcement.clone();
    one_signature.signature.mldsa.clear();
    assert!(
        opened
            .transport
            .open_announcement(&opened.secret.public_key(), &one_signature)
            .is_err()
    );

    let generation = hash_generation(b"generation-manifest");
    let commit = sign_commit(&opened.secret, &generation, 1, 4);
    verify_commit(&opened.secret.public_key(), &commit).unwrap();
    assert!(!commit.signature.mldsa.is_empty());
    assert!(!commit.signature.ed25519.is_empty());
    let mut classical_only = commit.clone();
    classical_only.signature.mldsa.clear();
    assert!(verify_commit(&opened.secret.public_key(), &classical_only).is_err());
    let mut pq_only = commit;
    pq_only.signature.ed25519.clear();
    assert!(verify_commit(&opened.secret.public_key(), &pq_only).is_err());
}
