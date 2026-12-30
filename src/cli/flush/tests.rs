use super::*;
use crate::{
    ipc::flush::FailedPath,
    sync::{
        id::Id,
        scan::{LeftOut, Reason},
    },
};

fn copy(server: &str) -> FlushedCopy {
    FlushedCopy {
        server: server.to_owned().try_into().unwrap(),
        up_to_date: true,
        changes: Some(CopyChanges::default()),
        left_out: Vec::new(),
        failed: Vec::new(),
        error: None,
        connections_error: None,
    }
}

fn paths(paths: impl IntoIterator<Item = String>) -> PathList {
    paths.into_iter().collect::<Vec<_>>().into()
}

fn report(servers: Vec<FlushedCopy>) -> FlushReport {
    FlushReport {
        syncs: vec![FlushedSync {
            name: "my-project".to_owned().try_into().unwrap(),
            id: Id::random(),
            directory: "/work/my-project".to_owned(),
            servers,
        }],
        skipped: Vec::new(),
    }
}

#[test]
fn the_text_names_some_paths_of_each_kind() {
    let changes = CopyChanges {
        copied: paths((10..22).map(|number| format!("new-{number}"))),
        restored: paths(["old\n".to_owned()]),
        ..CopyChanges::default()
    };
    let socket = LeftOut {
        path: "socket".to_owned(),
        reason: Reason::SpecialFile,
        message: "it is a socket".to_owned(),
    };
    let devbox = FlushedCopy {
        changes: Some(changes),
        left_out: vec![socket],
        ..copy("devbox")
    };

    let copied_lines: Vec<_> = (10..20)
        .map(|number| format!("  copied    new-{number}\n"))
        .collect();
    let expected = format!(
        "my-project

SERVER  RESULT      COPIED  CHANGED  REMOVED  RESTORED
devbox  up to date  12      0        0        1

On devbox:
{}  copied    (2 more, shown with --json)
  restored  old\\n

Skipped on this machine:
  socket: it is a socket",
        copied_lines.concat()
    );

    assert_eq!(flush_text(&report(vec![devbox])), expected);
}

/// The daemon forgets restored paths after reporting them, so they cannot be retrieved later with
/// `--json`.
#[test]
fn the_text_names_every_restored_path() {
    let mut restored = paths((10..40).map(|number| format!("file-{number}")));
    restored.count += 5;
    let changes = CopyChanges {
        restored,
        ..CopyChanges::default()
    };
    let devbox = FlushedCopy {
        changes: Some(changes),
        ..copy("devbox")
    };

    let text = flush_text(&report(vec![devbox]));
    assert_eq!(text.matches("\n  restored  file-").count(), 30);
    assert!(text.ends_with("restored  (5 more omitted)"), "{text}");
}

#[test]
fn the_text_says_why_large_files_are_slow() {
    let mut error = CliError::usage("refused".to_owned());
    error.hint = Some("Try the login.".to_owned());
    let devbox = FlushedCopy {
        connections_error: Some(error),
        ..copy("devbox")
    };

    let expected =
        "for large files: refused\n  Try the login. Then run `yonder server check devbox` so";
    let text = flush_text(&report(vec![devbox]));
    assert!(text.contains(expected), "{text}");
}

#[test]
fn the_text_says_why_a_server_failed() {
    let blocked_path = FailedPath {
        path: "a\u{1b}".to_owned(),
        code: "path-blocked".into(),
        message: "something is in the way".to_owned(),
        server_message: Some("do\\nthis \"now\"".to_owned()),
        hint: String::new(),
    };
    let blocked = FlushedCopy {
        up_to_date: false,
        failed: vec![blocked_path],
        error: Some(CliError::usage("not shown twice".to_owned())),
        ..copy("buildbox")
    };

    let lost = FlushedCopy {
        up_to_date: false,
        changes: None,
        error: Some(CliError::usage("the connection ended".to_owned())),
        ..copy("devbox")
    };

    let expected = "my-project

SERVER    RESULT  COPIED  CHANGED  REMOVED  RESTORED
buildbox  failed  0       0        0        0
devbox    failed  -       -        -        -

On buildbox:
  failed    a\\u{1b}: something is in the way. The server says: \"do\\nthis 'now'\"

On devbox:
  the connection ended";

    assert_eq!(flush_text(&report(vec![blocked, lost])), expected);
}

#[test]
fn the_json_has_every_part_of_the_report() {
    let list = |path: &str| paths([path.to_owned()]);
    let changes = CopyChanges {
        copied: list("copied"),
        changed: list("changed"),
        removed: list("removed"),
        restored: list("restored"),
        kept: list("kept"),
    };
    let failed = FailedPath {
        path: "failed".to_owned(),
        code: "path-blocked".into(),
        message: "something is in the way".to_owned(),
        server_message: None,
        hint: "Move it.".to_owned(),
    };
    let skipped = LeftOut {
        path: "socket".to_owned(),
        reason: Reason::SpecialFile,
        message: "it is a socket".to_owned(),
    };
    let devbox = FlushedCopy {
        up_to_date: false,
        changes: Some(changes),
        left_out: vec![skipped],
        failed: vec![failed],
        error: Some(CliError::usage("an error".to_owned())),
        connections_error: Some(CliError::usage("a refused login".to_owned())),
        ..copy("devbox")
    };
    let report = FlushReport {
        skipped: vec!["old".to_owned().try_into().unwrap()],
        ..report(vec![devbox])
    };

    let expected = json!({
        "syncs": [{
            "name": "my-project",
            "directory": "/work/my-project",
            "servers": [{
                "server": "devbox",
                "up_to_date": false,
                "changes": {
                    "copied": { "count": 1, "paths": ["copied"] },
                    "changed": { "count": 1, "paths": ["changed"] },
                    "removed": { "count": 1, "paths": ["removed"] },
                    "restored": { "count": 1, "paths": ["restored"] },
                    "kept": { "count": 1, "paths": ["kept"] },
                },
                "left_out": [{
                    "path": "socket",
                    "reason": "special-file",
                    "message": "it is a socket",
                }],
                "failed": [{
                    "path": "failed",
                    "code": "path-blocked",
                    "message": "something is in the way",
                    "server_message": null,
                    "hint": "Move it.",
                }],
                "error": { "code": "usage", "message": "an error", "hint": null },
                "connections_error": {
                    "code": "usage",
                    "message": "a refused login",
                    "hint": null,
                },
            }],
        }],
        "skipped": ["old"],
    });
    assert_eq!(flush_json(&report), expected);
}

#[test]
fn the_text_names_the_syncs_that_were_skipped() {
    let report = FlushReport {
        syncs: Vec::new(),
        skipped: vec!["old".to_owned().try_into().unwrap()],
    };

    let text = flush_text(&report);
    assert!(text.contains("Nothing to flush"), "{text}");
    assert!(text.ends_with("not started: old"), "{text}");
}

#[test]
fn a_time_can_have_a_unit() {
    let seconds = |text| parse_time(text).map(|time| time.as_secs()).ok();

    assert_eq!(seconds("90"), Some(90));
    assert_eq!(seconds("90s"), Some(90));
    assert_eq!(seconds("5m"), Some(300));
    assert_eq!(seconds("1h"), Some(3600));

    for wrong in ["", "s", "-1", "1.5", "5d", "ä"] {
        assert_eq!(seconds(wrong), None, "{wrong}");
    }
}

mod verification {
    use super::*;
    use crate::ipc::{flush::VerifiedCopy, sync::LocalFiles};

    fn verification(result: VerificationResult, is_stopped: bool) -> Verification {
        Verification {
            name: "my-project".to_owned().try_into().unwrap(),
            directory: "/work/my-project".to_owned(),
            is_stopped,
            local_files: LocalFiles {
                count: 1,
                size: 1,
                has_ignore_file: false,
                left_out: Vec::new(),
                executable_problem: None,
            },
            servers: vec![VerifiedCopy {
                server: "devbox".to_owned().try_into().unwrap(),
                result,
                differences: Some(DifferentPaths::default()),
                changed_on_server: Vec::new(),
                changed_on_both: vec!["a".to_owned()],
                error: None,
            }],
        }
    }

    #[test]
    fn has_every_part_in_the_json() {
        let list = |path: &str| vec![path.to_owned()];
        let mut verification = verification(VerificationResult::Different, false);
        let copy = &mut verification.servers[0];
        copy.differences = Some(DifferentPaths {
            create: list("create"),
            change: list("change"),
            remove: list("remove"),
            keep: list("keep"),
        });
        copy.changed_on_server = list("restore");
        copy.changed_on_both = list("both");
        copy.error = Some(CliError::usage("an error".to_owned()));

        let expected = json!({
            "name": "my-project",
            "directory": "/work/my-project",
            "local_files": {
                "count": 1,
                "size": 1,
                "has_ignore_file": false,
                "left_out": [],
                "executable_problem": null,
            },
            "servers": [{
                "server": "devbox",
                "result": "different",
                "differences": {
                    "create": ["create"],
                    "change": ["change"],
                    "remove": ["remove"],
                    "keep": ["keep"],
                },
                "changed_on_server": ["restore"],
                "changed_on_both": ["both"],
                "error": { "code": "usage", "message": "an error", "hint": null },
            }],
        });
        assert_eq!(verify_json(&verification), expected);
    }

    /// Flushing every server could overwrite edits on a server the user did not ask to verify.
    #[test]
    fn suggests_a_flush_only_to_the_servers_that_it_was_for() {
        let verification = verification(VerificationResult::Different, false);
        let devbox = BTreeSet::from(["devbox".to_owned().try_into().unwrap()]);
        let hint = |servers| verify_error(&verification, servers).unwrap().hint.unwrap();

        assert!(hint(&devbox).contains("`yonder flush my-project --server devbox`"));
        assert!(hint(&BTreeSet::new()).contains("`yonder flush my-project`"));
    }

    #[test]
    fn suggests_to_start_a_stopped_sync_first() {
        let verification = verification(VerificationResult::Different, true);

        let hint = verify_error(&verification, &BTreeSet::new())
            .unwrap()
            .hint
            .unwrap();
        assert!(hint.contains("`yonder sync start my-project --no-watch`"));

        let start = hint.find("`yonder sync start my-project`").unwrap();
        assert!(start < hint.find("`yonder flush my-project`").unwrap());
    }

    #[test]
    fn does_not_say_that_files_differ_when_nobody_can_tell() {
        let verification = verification(VerificationResult::Unclear, false);

        let error = verify_error(&verification, &BTreeSet::new()).unwrap();
        assert_eq!((&*error.code, error.exit_code), ("files-unclear", 6));
        assert!(!error.message.contains("differ"), "{error:?}");

        let text = verify_text(&verification);
        assert!(text.contains("devbox  unclear"), "{text}");
        assert!(text.contains("both     a"), "{text}");
    }
}
