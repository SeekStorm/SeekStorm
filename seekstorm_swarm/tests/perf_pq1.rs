//! HMAC of a 1 KB record versus a dual signature, and one handshake then N seals.
//!
//! Root generation and Argon2id are not on this path.

use std::hint::black_box;
use std::time::Instant;

use seekstorm_swarm::pq1::{
    EpochMac, Error, HybridSecret, Initiator, Responder, Session, derive_session_key, verify_dual,
};

const RECORD_LEN: usize = 1024;
const HMAC_OPS: u32 = 200;
const SIGN_OPS: u32 = 8;
const SEAL_OPS: u32 = 64;

#[test]
fn hmac_is_cheaper_than_a_dual_signature_and_the_session_is_reused() {
    let record = vec![0x5a_u8; RECORD_LEN];
    let epoch = EpochMac::new(&[9u8; 32]).expect("epoch key");
    let secret = HybridSecret::generate();
    let public = secret.public_key();

    let signature = secret.sign(&record);
    verify_dual(&public, &record, &signature).unwrap();
    let mut classical_only = signature.clone();
    classical_only.mldsa.clear();
    assert_eq!(
        verify_dual(&public, &record, &classical_only),
        Err(Error::SignatureIncomplete)
    );
    assert_eq!(
        derive_session_key(None, Some(&[4u8; 32])).unwrap_err(),
        Error::HandshakeIncomplete
    );
    assert_eq!(epoch.tag(&record).len(), 48);
    assert!(signature.mldsa.len() > 3_000);
    assert_eq!(signature.ed25519.len(), 64);

    black_box(epoch.tag(&record));
    black_box(secret.sign(&record));

    let started = Instant::now();
    for _ in 0..HMAC_OPS {
        black_box(epoch.tag(black_box(&record)));
    }
    let hmac_ns = started.elapsed().as_nanos() / u128::from(HMAC_OPS);

    let started = Instant::now();
    for _ in 0..SIGN_OPS {
        black_box(secret.sign(black_box(&record)));
    }
    let sign_ns = started.elapsed().as_nanos() / u128::from(SIGN_OPS);

    let (initiator, hello) = Initiator::start();
    let started = Instant::now();
    let (responder_key, accept) = Responder::accept(&hello).unwrap();
    let initiator_key = initiator.finish(&accept).unwrap();
    let handshake_ns = started.elapsed().as_nanos();
    assert_eq!(initiator_key.as_bytes(), responder_key.as_bytes());

    let send = Session::from_key(&initiator_key, 0);
    let recv = Session::from_key(&responder_key, 1);
    let started = Instant::now();
    let mut sealed = Vec::with_capacity(SEAL_OPS as usize);
    for _ in 0..SEAL_OPS {
        sealed.push(send.seal(black_box(&record)).unwrap());
    }
    let seal_ns = started.elapsed().as_nanos() / u128::from(SEAL_OPS);
    assert_eq!(send.sealed_messages(), u64::from(SEAL_OPS));
    for blob in &sealed {
        assert_eq!(recv.open(blob).unwrap(), record);
    }

    let (next_initiator, next_hello) = Initiator::start();
    let (_next_responder, next_accept) = Responder::accept(&next_hello).unwrap();
    let next_key = next_initiator.finish(&next_accept).unwrap();
    assert_ne!(next_key.as_bytes(), initiator_key.as_bytes());
    let next = Session::from_key(&next_key, 1);
    assert!(next.open(&sealed[0]).is_err());

    let ratio = sign_ns / hmac_ns.max(1);
    println!(
        "PERF hmac_1kib_ns={hmac_ns} dual_sign_1kib_ns={sign_ns} ratio={ratio} handshake_ns={handshake_ns} seal_1kib_ns={seal_ns} n_hmac={HMAC_OPS} n_sign={SIGN_OPS} n_seal={SEAL_OPS}"
    );
    assert!(
        sign_ns > hmac_ns.saturating_mul(20),
        "dual signature {sign_ns} ns was not at least 20x the HMAC {hmac_ns} ns"
    );
}
