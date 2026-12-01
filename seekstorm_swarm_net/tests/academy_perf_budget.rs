//! Latency budget for a reused pq1 session. No sockets.
//!
//! The handshake runs once, with ML-KEM-768 and X25519, and both ML-DSA-65 and
//! Ed25519. The timed work is 64 AES-256-GCM seals on that session. Skipping
//! the handshake is not reuse.

use std::time::{Duration, Instant};

use seekstorm_swarm_net::{
    ClientRequest, NodeIdentity, OplogFrame, ServerReply, open_client, serve,
};

/// AES-256-GCM seals measured after the single handshake.
const SEALS: u32 = 64;

/// Upper bound for [`SEALS`] reused-session seals.
const BUDGET: Duration = Duration::from_millis(100);

const FRAME: usize = 32;

/// Budget: 64 AES-256-GCM session seals after one ML-KEM-768 and X25519 handshake finish in under 100 ms.
///
/// The handshake is outside the timer. A second handshake, an fsync, or a scan on these seals exceeds 100 ms.
#[tokio::test(flavor = "current_thread")]
async fn session_seals_64_after_one_handshake_under_100ms() {
    let server_id = NodeIdentity::generate();
    let client_id = NodeIdentity::generate();
    let (client, server) = tokio::io::duplex(1 << 20);
    let body = vec![0x5Au8; FRAME];
    let stored = body.clone();
    let server_task = tokio::spawn(async move {
        serve(server, &server_id, move |request| {
            let stored = stored.clone();
            Box::pin(async move {
                match request {
                    ClientRequest::OplogPull { .. } => ServerReply::Oplog {
                        records: vec![OplogFrame {
                            seq: 1,
                            body: stored,
                        }],
                    },
                    ClientRequest::ShardSearch { .. } => {
                        panic!("the seal budget pulls an oplog frame");
                    }
                }
            })
        })
        .await
    });

    // ML-KEM-768 and X25519, then ML-DSA-65 and Ed25519 on the hello. One handshake.
    let mut session = open_client(client, &client_id, true)
        .await
        .expect("pq1 handshake");
    let opened = session.pull_oplog(0, 0).await.expect("session seal");
    assert_eq!(
        opened,
        vec![OplogFrame {
            seq: 1,
            body: body.clone()
        }]
    );

    let started = Instant::now();
    for _ in 0..SEALS {
        let records = session.pull_oplog(0, 0).await.expect("reused session seal");
        std::hint::black_box(&records);
        assert_eq!(records, opened);
    }
    let elapsed = started.elapsed();
    println!(
        "64 AES-256-GCM session seals after one ML-KEM-768 and X25519 handshake: {} us (budget 100 ms)",
        elapsed.as_micros()
    );
    assert!(
        elapsed < BUDGET,
        "64 reused session seals took {} us; budget is 100 ms",
        elapsed.as_micros()
    );

    session.shutdown().await.expect("shutdown");
    server_task.await.expect("server task").expect("server");
}
