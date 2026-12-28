use super::*;
use crate::{
    daemon::{local::LocalDirectory, registry::Direction},
    sync::id::Id,
};

fn name() -> SyncName {
    "my-project".to_owned().try_into().unwrap()
}

/// A registry with one sync.
fn registry(id: &Id) -> registry::Syncs {
    let sync = Sync {
        id: id.clone(),
        directory: LocalDirectory::find(&std::env::temp_dir()).unwrap(),
        servers: BTreeSet::new(),
        direction: Direction::ClientToServer,
        state: SyncState::Started,
        has_seen_ignore_file: false,
    };
    registry::Syncs::from([(name(), sync)])
}

/// The answer of a server that has one sync.
fn answers(id: &Id) -> Answers {
    let key = SyncKey {
        name: name(),
        id: id.clone(),
    };
    let state = RecordState::Created;
    let holdings = Holdings {
        root: "/srv/yonder".to_owned(),
        syncs: vec![ServerSync { key, state }],
    };
    Answers::from([("devbox".to_owned().try_into().unwrap(), Ok(holdings))])
}

/// A user may delete what we call an orphan, so a sync that works must never look like one.
mod orphan {
    use super::*;

    #[test]
    fn is_not_a_sync_whose_creation_started_after_the_question() {
        let id = Id::random();
        let (before, after) = (registry::Syncs::new(), registry(&id));
        assert!(orphans(&answers(&id), [&before, &after]).is_empty());
    }

    #[test]
    fn is_not_a_sync_whose_deletion_ended_after_the_answer() {
        let id = Id::random();
        let (before, after) = (registry(&id), registry::Syncs::new());
        assert!(orphans(&answers(&id), [&before, &after]).is_empty());
    }

    #[test]
    fn has_an_id_that_the_client_does_not_know() {
        let ours = registry(&Id::random());
        let orphans = orphans(&answers(&Id::random()), [&ours, &ours]);
        assert_eq!(orphans.len(), 1);
    }
}
