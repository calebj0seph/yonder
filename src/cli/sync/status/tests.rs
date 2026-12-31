use super::*;
use crate::{
    daemon::registry::Direction,
    ipc::sync::{LocalFiles, ServerReport, State, Watching},
    sync::git::Problem,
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
        keeps_remote: Some(true),
        local_files: Some(LocalFiles {
            count: 12,
            size: 1_250_000,
            has_ignore_file: true,
            left_out: vec![left_out],
            executable_problem: None,
        }),
        servers: vec![ServerReport {
            deletion_error: None,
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
    let new_files = (10..22).map(|number| format!("new-{number}"));
    let differences = DifferentPaths {
        create: ["directory/".to_owned()]
            .into_iter()
            .chain(new_files)
            .collect(),
        change: Vec::new(),
        remove: vec!["old\n".to_owned()],
        keep: vec!["ignored".to_owned()],
    };

    let new_lines: Vec<_> = (10..20)
        .map(|number| format!("  create  new-{number}\n"))
        .collect();
    let expected = format!(
        "my-project
  directory    /work/my-project
  watched      no
  keep remote  yes
  files        12 (1.2 MB)
  ignore file  .yonderignore

SERVER  STATE      DIFFERENT              PATH
devbox  connected  13 files, 1 directory  /srv/yonder/my-project

On devbox:
{}  create  (3 more, shown with --json)
  remove  old\\n
  keep    ignored

Run `yonder flush my-project` to bring the servers up to date.

Skipped in the local directory:
  socket: it is a socket",
        new_lines.concat()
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
    assert!(text.contains("`yonder sync start my-project --no-watch`"));
    let start = text.find("`yonder sync start my-project`").unwrap();
    assert!(start < text.find("`yonder flush my-project`").unwrap());
}

#[test]
fn says_why_it_does_not_know_which_files_are_executable() {
    let mut report = report(None);
    assert!(!status_text(&report).contains("executable"));

    let files = report.local_files.as_mut().unwrap();
    files.executable_problem = Some(Problem {
        message: "it is damaged".to_owned(),
        hint: Some("Repair it.".to_owned()),
        hides_bits: true,
    });

    assert!(status_text(&report).ends_with("from the last copy:\n  it is damaged\n  Repair it."));
}
