//! Latency budget for retiring backup announcements that cannot change the winner.
//!
//! No sockets. ML-DSA-65, Ed25519, ML-KEM-768, and X25519 are not on this path.
//! Each retired announcement is a backup. One backup with fencing `u64::MAX` stays
//! in the view and stays a backup. A later active claim with a higher fencing
//! token still takes the active role.

use std::time::{Duration, Instant};

use seekstorm_swarm_net::{Announcement, ShardClaim, ShardRole, SwarmView};

/// Backup announcements removed after the active winner is already known.
const RETIRED: u32 = 8_000;

/// Upper bound for [`RETIRED`] expired backup observes.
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

fn expired(announcement: &Announcement, now: u64) -> Announcement {
    let mut announcement = announcement.clone();
    announcement.expires_unix = now;
    announcement
}

/// Budget: retiring 8000 expired backup announcements keeps the active winner and finishes in under 100 ms.
///
/// The active and one backup with fencing `u64::MAX` are recorded before the timer. Each
/// retired node is removed by one observe. A full scan and index rebuild on every removal
/// exceeds 100 ms.
#[test]
fn retire_8000_expired_backups_keeps_the_active_under_100ms() {
    let now = 10;
    let active = node_id(u32::MAX);
    let kept_backup = node_id(RETIRED);
    let mut view = SwarmView::default();
    view.observe(announcement(active, ShardRole::Active, 7), now);
    view.observe(announcement(kept_backup, ShardRole::Backup, u64::MAX), now);
    assert_eq!(view.active_node("notes", 0), Some(active));
    assert_eq!(
        view.role("notes", 0, &kept_backup),
        Some(ShardRole::Backup),
        "a backup with the highest fencing token became active"
    );

    let retired: Vec<_> = (0..RETIRED)
        .map(|n| announcement(node_id(n), ShardRole::Backup, 1))
        .collect();
    for backup in &retired {
        view.observe(backup.clone(), now);
    }
    assert_eq!(view.len(), RETIRED as usize + 2);
    assert_eq!(view.active_node("notes", 0), Some(active));

    let due: Vec<_> = retired.iter().map(|backup| expired(backup, now)).collect();

    let started = Instant::now();
    for backup in due {
        view.observe(backup, now);
    }
    let elapsed = started.elapsed();

    assert_eq!(view.len(), 2);
    assert_eq!(view.active_node("notes", 0), Some(active));
    assert_eq!(view.role("notes", 0, &active), Some(ShardRole::Active));
    assert_eq!(
        view.role("notes", 0, &kept_backup),
        Some(ShardRole::Backup),
        "a backup with the highest fencing token became active"
    );
    assert_eq!(view.role("notes", 0, &node_id(0)), None);
    println!(
        "retire {RETIRED} expired backup announcements: {} us (budget 100 ms)",
        elapsed.as_micros()
    );
    assert!(
        elapsed < BUDGET,
        "retire {RETIRED} expired backup announcements took {} us; budget is 100 ms",
        elapsed.as_micros()
    );

    let challenger = node_id(RETIRED + 1);
    view.observe(announcement(challenger, ShardRole::Active, 8), now);
    assert_eq!(view.active_node("notes", 0), Some(challenger));
    assert_eq!(view.role("notes", 0, &active), Some(ShardRole::Backup));
    assert_eq!(view.role("notes", 0, &challenger), Some(ShardRole::Active));
    assert_eq!(
        view.role("notes", 0, &kept_backup),
        Some(ShardRole::Backup),
        "a backup with the highest fencing token became active"
    );

    view.observe(
        expired(&announcement(challenger, ShardRole::Active, 8), now),
        now,
    );
    assert_eq!(view.active_node("notes", 0), None);
    assert_eq!(view.role("notes", 0, &challenger), None);
    assert_eq!(view.role("notes", 0, &kept_backup), Some(ShardRole::Backup));
}
