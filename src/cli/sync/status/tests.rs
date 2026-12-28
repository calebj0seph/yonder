use super::*;
use crate::{
    daemon::registry::Direction,
    ipc::sync::{LocalFiles, ServerReport, State, Watching},
    sync::{
        id::Id,
        scan::{LeftOut, Reason},
    },
};

fn report(differences: Option<DifferentPaths>) -> SyncReport {
    let left_out = LeftOut {
        path: "socket".to_owned(),
        reason: Reason::SpecialFile,
        message: "it is a socket".to_owned(),
    };
    SyncReport {
        name: "my-project".to_owned().try_into().unwrap(),
        id: Id::random(),
        directory: Some("/work/my-project".to_owned()),
        direction: Some(Direction::ClientToServer),
        watching: Some(Watching::Off),
        local_files: Some(LocalFiles {
            count: 12,
            size: 1_250_000,
            has_ignore_file: true,
            left_out: vec![left_out],
        }),
        servers: vec![ServerReport {
            server: "devbox".to_owned().try_into().unwrap(),
            state: State::Connected,
            path: Some("/srv/yonder/my-project".to_owned()),
            differences,
            automatic_flushes: None,
        }],
    }
}

#[test]
fn names_some_files_of_each_kind() {
    let new = (10..22).map(|number| format!("new-{number}"));
    let differences = DifferentPaths {
        create: ["directory/".to_owned()].into_iter().chain(new).collect(),
        change: Vec::new(),
        remove: vec!["old\n".to_owned()],
        keep: vec!["ignored".to_owned()],
    };
    let new: Vec<_> = (10..20)
        .map(|number| format!("  create  new-{number}\n"))
        .collect();
    let expected = format!(
        "my-project
  directory    /work/my-project
  watched      no
  files        12 (1.2 MB)
  ignore file  .yonderignore

SERVER  STATE      DIFFERENT              PATH
devbox  connected  13 files, 1 directory  /srv/yonder/my-project

On devbox:
{}  create  (3 more, which --json lists)
  remove  old\\n
  keep    ignored

`yonder flush my-project` makes the servers equal.

Left out on this machine:
  socket: it is a socket",
        new.concat()
    );
    assert_eq!(status_text(&report(Some(differences))), expected);
}

#[test]
fn tells_equal_files_from_files_that_were_not_compared() {
    let row = |differences| {
        let text = status_text(&report(differences));
        assert!(!text.contains("On devbox"), "{text}");
        let row = text.lines().find(|line| line.starts_with("devbox"));
        row.unwrap().split_whitespace().nth(2).unwrap().to_owned()
    };
    assert_eq!(row(Some(DifferentPaths::default())), "0");
    assert_eq!(row(None), "-");
}

/// A flush of a stopped sync fails.
#[test]
fn says_to_start_a_stopped_sync_before_a_flush() {
    let differences = DifferentPaths {
        create: vec!["new".to_owned()],
        ..DifferentPaths::default()
    };
    let mut report = report(Some(differences));
    report.servers[0].state = State::Stopped;
    let text = status_text(&report);
    let start = text.find("`yonder sync start my-project`").unwrap();
    assert!(start < text.find("`yonder flush my-project`").unwrap());
}
