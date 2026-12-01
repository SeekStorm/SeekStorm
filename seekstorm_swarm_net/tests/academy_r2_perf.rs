//! Latency budget for membership observes that cannot change the active winner.
//!
//! No sockets. ML-DSA-65, Ed25519, ML-KEM-768, and X25519 are not on this path.
//! A backup announcement is stored. It does not become the active, and a higher
//! fencing token on that backup does not either.

use std::time::{Duration, Instant};

use seekstorm_swarm_net::{Announcement, ShardClaim, ShardRole, SwarmView};

/// Backup announcements observed after the active winner is already known.
const BACKUPS: u32 = 32_000;

/// Upper bound for [`BACKUPS`] backup observes.
const BUDGET: Duration = Duration::from_millis(100);

fn node_id(n: u32) -> [u8; 32] {
    let mut id = [0u8; 32];
    id[..4].copy_from_slice(&n.to_le_bytes());
    id
}

fn announcement(node_id: [u8; 32], role: ShardRole, fencing: u64) -> Announcement {
    Announcement {
        node_id,
        addresses: vec!["127.0.0.1:1".into()],
        expires_unix: 1_000,
        shards: vec![ShardClaim {
            index: "notes".into(),
            shard_id: 0,
            role,
            seq: 1,
            generation: 1,
            fencing,
        }],
    }
}

/// Budget: observing 32000 backup announcements keeps the active winner and finishes in under 100 ms.
///
/// The active is recorded before the timer. Each backup is a new node, including one whose
/// fencing token is `u64::MAX`. A scan of every stored node and an active-set rebuild on
/// each of those observes exceeds 100 ms.
#[test]
fn observe_32000_backups_keeps_the_active_under_100ms() {
    let active = node_id(u32::MAX);
    let mut view = SwarmView::default();
    view.observe(announcement(active, ShardRole::Active, 7), 10);
    assert_eq!(view.active_node("notes", 0), Some(active));

    let backups: Vec<_> = (0..BACKUPS)
        .map(|n| {
            let fencing = if n == 0 { u64::MAX } else { 1 };
            announcement(node_id(n), ShardRole::Backup, fencing)
        })
        .collect();

    let started = Instant::now();
    for backup in backups {
        view.observe(backup, 10);
    }
    let elapsed = started.elapsed();

    assert_eq!(view.len(), BACKUPS as usize + 1);
    assert_eq!(view.active_node("notes", 0), Some(active));
    assert_eq!(
        view.role("notes", 0, &node_id(0)),
        Some(ShardRole::Backup),
        "a backup with the highest fencing token became active"
    );
    assert_eq!(view.role("notes", 0, &active), Some(ShardRole::Active));
    println!(
        "observe {BACKUPS} backup announcements: {} us (budget 100 ms)",
        elapsed.as_micros()
    );
    assert!(
        elapsed < BUDGET,
        "observe {BACKUPS} backup announcements took {} us; budget is 100 ms",
        elapsed.as_micros()
    );

    let challenger = node_id(BACKUPS);
    view.observe(announcement(challenger, ShardRole::Active, 8), 10);
    assert_eq!(view.active_node("notes", 0), Some(challenger));
    assert_eq!(view.role("notes", 0, &active), Some(ShardRole::Backup));
    assert_eq!(view.role("notes", 0, &challenger), Some(ShardRole::Active));
}
