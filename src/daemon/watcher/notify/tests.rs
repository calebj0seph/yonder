use std::fs;

use notify::event::{DataChange, RemoveKind};

use super::*;
use crate::test_directory::TestDirectory;

/// Sequence of `notify` events produced from one combined report, in order.
const COMBINED: [EventKind; 4] = [
    EventKind::Create(CreateKind::File),
    EventKind::Modify(ModifyKind::Name(RenameMode::Any)),
    EventKind::Modify(ModifyKind::Data(DataChange::Content)),
    EventKind::Remove(RemoveKind::File),
];

/// Translates `COMBINED` events for `file` into [`ChangeKind`]s, optionally creating `file` first.
fn kinds(exists: bool, are_combined: bool) -> Vec<ChangeKind> {
    let directory = TestDirectory::new();
    let place = directory.path().join("file");
    if exists {
        fs::write(&place, "").unwrap();
    }

    let notices = COMBINED.into_iter().flat_map(|kind| {
        let event = Event::new(kind).add_path(place.clone());
        notices(directory.path(), Ok(event), are_combined)
    });

    notices
        .map(|notice| match notice {
            Notice::Change(change) => change.kind,
            other => panic!("{other:?}"),
        })
        .collect()
}

const IN_ORDER: [ChangeKind; 4] = [
    ChangeKind::Appeared,
    ChangeKind::Appeared,
    ChangeKind::Modified,
    ChangeKind::Removed,
];

mod combined_reports {
    use super::*;

    #[test]
    fn of_a_file_that_is_gone_say_only_that() {
        assert_eq!(kinds(false, true), [ChangeKind::Removed; 4]);
    }

    #[test]
    fn of_a_file_that_is_back_say_that_it_appeared() {
        assert_eq!(kinds(true, true), IN_ORDER);
    }
}

#[test]
fn separate_reports_say_what_happened_then() {
    assert_eq!(kinds(false, false), IN_ORDER);
}

/// Windows reports a link to a directory as a new folder. A pattern such as `target/` excludes only a
/// directory.
#[cfg(windows)]
#[test]
fn a_new_link_to_a_directory_is_no_new_directory() {
    use crate::test_directory::link_directory;

    let place = TestDirectory::new();
    let [directory, link] = ["directory", "link"].map(|name| place.path().join(name));
    fs::create_dir(&directory).unwrap();
    link_directory(&directory, &link);

    let kind = |path| change_kind(EventKind::Create(CreateKind::Folder), path, true, false);
    assert_eq!(kind(&directory), ChangeKind::NewDirectory);
    assert_eq!(kind(&link), ChangeKind::Appeared);
}
