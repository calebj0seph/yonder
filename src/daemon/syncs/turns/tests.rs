use super::*;
use crate::{
    config::Config,
    daemon::{fake::Network, servers::Servers},
    sync::id::Id,
};

/// Without a limit, the daemon would keep the index of every sync that it ever flushed.
#[tokio::test]
async fn only_the_copies_that_were_flushed_last_keep_their_index() {
    let network = Network::new(&["devbox"]);
    let servers = Servers::new(Id::random(), network.dial());
    let config: Config = network.config();
    let server: ServerName = "devbox".to_owned().try_into().unwrap();
    let primary = servers.primary(&config, &server).await.ok().unwrap();

    let turns = Turns::default();
    let copies: Vec<_> = (0..=MAX_KNOWN)
        .map(|number| {
            let name = format!("sync-{number}").try_into().unwrap();
            turns.of(&name).copy(&server)
        })
        .collect();
    // The first one is flushed again before there are too many.
    for copy in copies[..MAX_KNOWN]
        .iter()
        .chain([&copies[0], &copies[MAX_KNOWN]])
    {
        let mut known = copy.known.lock().await;
        turns.keep(copy, &mut known, &primary, Arc::default());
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
    let servers = Servers::new(Id::random(), network.dial());
    let server: ServerName = "devbox".to_owned().try_into().unwrap();
    let primary = servers.primary(&network.config(), &server).await;
    let primary = primary.ok().unwrap();
    let turns = Turns::default();
    let copies: Vec<_> = (0..MAX_KNOWN + 5)
        .map(|number| {
            let name = format!("sync-{number}").try_into().unwrap();
            turns.of(&name).copy(&server)
        })
        .collect();
    let keep = async |copy| {
        let copy: &Arc<ServerCopy> = copy;
        let mut known = copy.known.lock().await;
        turns.keep(copy, &mut known, &primary, Arc::default());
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

#[tokio::test]
async fn an_index_is_known_only_from_the_same_connection() {
    let network = Network::new(&["buildbox", "devbox"]);
    let servers = Servers::new(Id::random(), network.dial());
    let config = network.config();
    let mut primaries = Vec::new();
    for server in ["buildbox", "devbox"] {
        let server = server.to_owned().try_into().unwrap();
        primaries.push(servers.primary(&config, &server).await.ok().unwrap());
    }
    for (primary, is_known) in primaries.iter().zip([true, false]) {
        let known = KnownIndex {
            primary: Arc::downgrade(&primaries[0]),
            index: Arc::default(),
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
