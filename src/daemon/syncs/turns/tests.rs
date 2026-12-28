use super::*;
use crate::{
    daemon::{
        fake::{Network, no_helper},
        servers::{Caller, Servers},
    },
    sync::id::Id,
};

/// Without a limit, the daemon would keep the index of every sync that it ever flushed.
#[tokio::test]
async fn only_the_copies_that_were_flushed_last_keep_their_index() {
    let network = Network::new(&["devbox"]);
    let servers = Servers::new(
        Id::random(),
        network.config_path(),
        network.dial(),
        no_helper(),
    );
    let server: ServerName = "devbox".to_owned().try_into().unwrap();
    let primary = servers
        .primary(&server, Caller::Command)
        .await
        .ok()
        .unwrap();

    let turns = Turns::default();
    let copies: Vec<_> = (0..=MAX_KNOWN)
        .map(|_| turns.of(&Id::random()).copy(&server))
        .collect();
    // The first one is flushed again before there are too many.
    for copy in copies[..MAX_KNOWN]
        .iter()
        .chain([&copies[0], &copies[MAX_KNOWN]])
    {
        let mut known = copy.known.lock().await;
        turns.keep(copy, &mut known, &primary, Default::default(), false);
    }
    let is_known: Vec<_> = copies
        .iter()
        .map(|copy| copy.known.try_lock().unwrap().is_some())
        .collect();
    assert!(!is_known[1]);
    assert_eq!(is_known.iter().filter(|is_known| !**is_known).count(), 1);
}

/// A verification can keep the lock of a copy for long.
#[tokio::test]
async fn a_copy_that_is_in_use_does_not_raise_the_limit() {
    let network = Network::new(&["devbox"]);
    let servers = Servers::new(
        Id::random(),
        network.config_path(),
        network.dial(),
        no_helper(),
    );
    let server: ServerName = "devbox".to_owned().try_into().unwrap();
    let primary = servers.primary(&server, Caller::Command).await;
    let primary = primary.ok().unwrap();
    let turns = Turns::default();
    let copies: Vec<_> = (0..MAX_KNOWN + 5)
        .map(|_| turns.of(&Id::random()).copy(&server))
        .collect();
    let keep = async |copy| {
        let copy: &Arc<ServerCopy> = copy;
        let mut known = copy.known.lock().await;
        turns.keep(copy, &mut known, &primary, Default::default(), false);
    };
    keep(&copies[0]).await;
    let verification = copies[0].known.lock().await;
    for copy in &copies[1..] {
        keep(copy).await;
    }
    drop(verification);
    let known = copies
        .iter()
        .filter(|copy| copy.known.try_lock().unwrap().is_some());
    assert_eq!(known.count(), MAX_KNOWN);
}

/// Without its index, each automatic flush would get it from the server again.
#[tokio::test]
async fn every_copy_of_a_watched_sync_keeps_its_index() {
    let network = Network::new(&["devbox"]);
    let servers = Servers::new(
        Id::random(),
        network.config_path(),
        network.dial(),
        no_helper(),
    );
    let server: ServerName = "devbox".to_owned().try_into().unwrap();
    let primary = servers.primary(&server, Caller::Command).await;
    let primary = primary.ok().unwrap();
    let turns = Turns::default();
    let syncs: Vec<_> = (0..=MAX_KNOWN).map(|_| turns.of(&Id::random())).collect();
    for sync in &syncs {
        let copy = sync.copy(&server);
        let mut known = copy.known.lock().await;
        turns.keep(&copy, &mut known, &primary, Default::default(), true);
    }
    let is_known = |sync: &Arc<SyncTurns>| sync.copy(&server).known.try_lock().unwrap().is_some();
    assert!(syncs.iter().all(is_known));

    syncs[0].forget_automatic();
    assert!(!is_known(&syncs[0]));
}

/// The copy also has the paths that flushes restored.
#[tokio::test]
async fn nothing_is_left_of_a_copy_after_the_deletion_of_its_sync() {
    let network = Network::new(&["devbox"]);
    let server: ServerName = "devbox".to_owned().try_into().unwrap();
    let primary = network.syncs().primary(&server, Caller::Command).await;
    let primary = primary.ok().unwrap();
    let turns = Turns::default();
    let sync = Id::random();
    let copy = turns.of(&sync).copy(&server);
    let mut known = copy.known.lock().await;
    turns.keep(&copy, &mut known, &primary, Default::default(), false);
    drop(known);

    turns.forget(&sync);
    let left = Arc::downgrade(&copy);
    drop(copy);
    assert!(left.upgrade().is_none());
}

#[tokio::test]
async fn an_index_is_known_only_from_the_same_connection() {
    let network = Network::new(&["buildbox", "devbox"]);
    let servers = Servers::new(
        Id::random(),
        network.config_path(),
        network.dial(),
        no_helper(),
    );
    let mut primaries = Vec::new();
    for server in ["buildbox", "devbox"] {
        let server = server.to_owned().try_into().unwrap();
        primaries.push(
            servers
                .primary(&server, Caller::Command)
                .await
                .ok()
                .unwrap(),
        );
    }
    for (primary, is_known) in primaries.iter().zip([true, false]) {
        let known = KnownIndex {
            primary: Arc::downgrade(&primaries[0]),
            index: Default::default(),
        };
        assert_eq!(known.from(primary).is_some(), is_known);
    }
}

/// Nobody may ever look at the result of a flush.
#[test]
fn unseen_paths_have_a_limit() {
    let paths = |range: std::ops::Range<usize>| range.map(|number| format!("{number:06}"));
    let mut unseen = Unseen::default();
    unseen.add(paths(0..MAX_UNSEEN + 5));
    unseen.add(paths(0..1));
    let list = unseen.list();
    assert_eq!((list.paths.len(), list.count), (MAX_UNSEEN, MAX_UNSEEN + 5));

    // Another flush restores something after the command got its list.
    unseen.add(paths(MAX_UNSEEN + 5..MAX_UNSEEN + 6));
    unseen.remove(&list);
    assert_eq!(unseen.list().count, 1);
}
