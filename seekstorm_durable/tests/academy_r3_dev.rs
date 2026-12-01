#![allow(missing_docs)]

mod common;

use seekstorm_durable::{Process, Role};

use common::{INDEX, env, open_shard};

/// The previous writer published a generation. The successor commits the next
/// level without hydrating. Search has to return both: the new pointer names
/// the earlier object, and that object is not in the successor's pending tail.
#[test]
fn successor_commit_serves_the_previous_generation() {
    let env = env();
    open_shard(&env, 0);
    let mut first = Process::open(env.backend.clone(), env.write_a.clone()).unwrap();
    let mut second = Process::open(env.backend.clone(), env.write_b.clone()).unwrap();

    let token = first.acquire(INDEX, 0, 0).unwrap();
    first.index_document("old").unwrap();
    let first_pointer = first.commit().unwrap();
    assert_eq!(first_pointer.objects.len(), 1);
    assert_eq!(
        first
            .search("")
            .unwrap()
            .iter()
            .map(|doc| doc.body.as_str())
            .collect::<Vec<_>>(),
        vec!["old"]
    );

    second.acquire(INDEX, 0, token).unwrap();
    second.index_document("new").unwrap();
    let pointer = second.commit().unwrap();
    assert_eq!(pointer.objects.len(), 2);
    assert!(pointer.seq >= first_pointer.seq);

    let served = second.search("").unwrap_or_default();
    assert_eq!(
        served
            .iter()
            .map(|doc| doc.body.as_str())
            .collect::<Vec<_>>(),
        vec!["old", "new"]
    );
    assert!(served.iter().all(|doc| doc.seq <= pointer.seq));
    assert_eq!(second.role(), Role::Active);

    let mut listener = Process::open(env.backend.clone(), env.listen.clone()).unwrap();
    listener.hydrate(INDEX, 0).unwrap();
    assert_eq!(
        listener
            .search("")
            .unwrap()
            .iter()
            .map(|doc| doc.body.as_str())
            .collect::<Vec<_>>(),
        vec!["old", "new"]
    );
}
