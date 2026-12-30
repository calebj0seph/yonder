use super::*;
use crate::protocol::message::SyncKey;

fn name() -> SyncName {
    "my-project".to_owned().try_into().unwrap()
}

/// A client with one sync.
fn knows(id: &Id) -> KnownCopies {
    KnownCopies {
        synced: BTreeSet::from([id.clone()]),
        ..Default::default()
    }
}

/// Simulated server listing containing one sync with `id`.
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

/// Users may delete reported orphans, so an active sync must never be reported as an orphan.
mod orphan {
    use super::*;

    #[test]
    fn is_not_a_sync_whose_creation_started_after_the_question() {
        let id = Id::random();
        let (before, after) = (KnownCopies::default(), knows(&id));
        assert!(orphans(&answers(&id), [&before, &after]).is_empty());
    }

    #[test]
    fn is_not_a_sync_whose_deletion_ended_after_the_answer() {
        let id = Id::random();
        let (before, after) = (knows(&id), KnownCopies::default());
        assert!(orphans(&answers(&id), [&before, &after]).is_empty());
    }

    #[test]
    fn has_an_id_that_the_client_does_not_know() {
        let ours = knows(&Id::random());
        let orphans = orphans(&answers(&Id::random()), [&ours, &ours]);
        assert_eq!(orphans.len(), 1);
    }
}
