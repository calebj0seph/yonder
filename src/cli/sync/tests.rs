use super::*;
use crate::{ipc::sync::ServerReport, sync::id::Id};

fn text(state: State, is_new: bool) -> String {
    let server = ServerReport {
        server: "devbox".to_owned().try_into().unwrap(),
        state,
        path: None,
        differences: None,
    };
    let sync = SyncReport {
        name: "my-project".to_owned().try_into().unwrap(),
        id: Id::random(),
        directory: Some("/work/my-project".to_owned()),
        direction: None,
        local_files: None,
        servers: vec![server],
    };
    creation_text(&Creation { sync, is_new })
}

#[test]
fn a_new_sync_has_copied_nothing() {
    let text = text(State::Connected, true);
    assert!(text.starts_with("Created my-project\n"), "{text}");
    assert!(text.contains("Nothing has been copied yet"), "{text}");
}

/// It can have been flushed many times.
#[test]
fn a_sync_that_exists_is_not_called_new() {
    let text = text(State::Connected, false);
    assert!(text.starts_with("This sync exists already"), "{text}");
    assert!(!text.contains("Nothing has been copied"), "{text}");
    assert!(!text.contains("yonder sync start"), "{text}");
}

#[test]
fn a_stopped_sync_has_to_start_before_a_flush() {
    let text = text(State::Stopped, false);
    let start = text.find("`yonder sync start my-project`").unwrap();
    assert!(start < text.find("`yonder flush my-project`").unwrap());
}
