use super::*;
use crate::{
    sync::blocks::tests::{file_with, list_of, noise},
    threads::start_threads,
};

impl RecentLists {
    /// Forgets all lists, as a restart does.
    pub fn clear(&self) {
        self.0.lock().unwrap().clear();
    }
}

impl SyncLists {
    /// Returns the empty lists of a sync that shares them with no other.
    pub fn unshared() -> Self {
        RecentLists::default().of(&Id::random())
    }
}

/// Adds the list of a file with content of its own, which takes up a fifth of the memory, and returns the
/// file's hash.
fn add(lists: &SyncLists, seed: u64) -> ContentId {
    let content = noise(seed, 5_000_000);
    let list = list_of(&content, 8192);
    assert!((MAX_MEMORY / 6..MAX_MEMORY / 5).contains(&list.memory()));

    let id = ContentId::of(&content);
    lists.add(id, list);
    id
}

#[test]
fn the_list_used_longest_ago_goes_first() {
    let lists = SyncLists::unshared();
    let ids = [1, 2, 3, 4, 5].map(|seed| add(&lists, seed));
    assert!(lists.get(&ids[0]).is_some());

    let newest = add(&lists, 6);
    assert!(lists.get(&ids[1]).is_none());
    for id in [ids[0], ids[2], ids[3], ids[4], newest] {
        assert!(lists.get(&id).is_some());
    }
}

/// The servers of two syncs can belong to different people.
#[test]
fn a_sync_has_no_list_of_another_sync() {
    let all = RecentLists::default();
    let [ours, others] = [Id::random(), Id::random()].map(|sync| all.of(&sync));
    let id = add(&others, 1);
    assert!(ours.get(&id).is_none());
    assert!(others.get(&id).is_some());

    // Both stay when both syncs have read the same file.
    add(&ours, 1);
    assert!(ours.get(&id).is_some() && others.get(&id).is_some());
}

/// A file that is read again and again would otherwise push out all others.
#[test]
fn adding_a_list_again_takes_no_more_memory() {
    let lists = SyncLists::unshared();
    let first = add(&lists, 1);
    for _ in 0..10 {
        add(&lists, 2);
    }
    assert!(lists.get(&first).is_some());
}

#[test]
fn a_list_that_is_too_long_is_not_kept() {
    let lists = SyncLists::unshared();
    let list = list_of(&noise(1, 40_000_000), 8192);
    let id = ContentId([1; 32]);
    lists.add(id, list);
    assert!(lists.get(&id).is_none());
}

#[test]
fn reading_a_file_keeps_its_list() {
    let lists = SyncLists::unshared();
    let stop = CancellationToken::new();
    let content = noise(1, 1_000_000);
    let (file, size) = (file_with(&content), content.len() as u64);
    for pool in [None, start_threads()] {
        let id = lists.read(&file, size, pool.as_ref(), &stop).unwrap();
        assert_eq!(id, ContentId::of(&content));
        assert_eq!(*lists.get(&id).unwrap(), list_of(&content, 8192));

        let error = lists.read(&file, size + 1, pool.as_ref(), &stop);
        assert_eq!(error.unwrap_err().kind(), io::ErrorKind::UnexpectedEof);
    }

    stop.cancel();
    assert!(lists.read(&file, size, None, &stop).is_err());
}
