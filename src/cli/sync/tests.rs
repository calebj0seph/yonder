use super::*;
use crate::{
    ipc::sync::{AutomaticFlushes, SentPath, ServerReport, UnavailableServer},
    sync::id::Id,
};

/// Builds a single-server `SyncReport` whose automatic flushes repeatedly sent one file.
pub fn report(state: State, watching: Watching, error: Option<CliError>) -> SyncReport {
    let most_sent = SentPath {
        path: "build/log.txt".to_owned(),
        count: 12,
    };
    let server = ServerReport {
        deletion_error: None,
        server: "devbox".to_owned().try_into().unwrap(),
        state,
        path: None,
        differences: None,
        automatic_flushes: Some(AutomaticFlushes {
            last_seconds_ago: Some(75),
            error,
            flush_count: 14,
            sent_files: 20,
            sent_bytes: 1_250_000,
            most_sent: vec![most_sent],
        }),
    };

    SyncReport {
        name: "my-project".to_owned().try_into().unwrap(),
        id: Id::random(),
        directory: Some("/work/my-project".to_owned()),
        direction: None,
        watching: Some(watching),
        keeps_remote: Some(true),
        local_files: None,
        servers: vec![server],
    }
}

fn error(code: &'static str, exit_code: u8) -> CliError {
    CliError::new(code, exit_code, format!("{code}!"), format!("mend {code}"))
}

mod list {
    use super::*;

    #[test]
    fn shows_whether_a_sync_is_watched_with_its_last_flush() {
        let reports = Reports {
            syncs: vec![report(State::Connected, Watching::On, None)],
            unavailable_servers: Vec::new(),
        };

        let expected = "\
NAME        SERVER  STATE      WATCHED  LAST AUTOMATIC FLUSH  DIRECTORY
my-project  devbox  connected  yes      1 min ago             /work/my-project";
        assert_eq!(list_text(&reports), expected);
    }

    #[test]
    fn has_every_part_in_the_json() {
        let sync = report(State::Connected, Watching::On, None);
        let id = sync.id.clone();
        let reports = Reports {
            syncs: vec![sync],
            unavailable_servers: vec![UnavailableServer {
                server: "buildbox".to_owned().try_into().unwrap(),
                error: error("server-unreachable", 4),
            }],
        };

        let expected = json!({
            "syncs": [{
                "name": "my-project",
                "id": id,
                "directory": "/work/my-project",
                "direction": null,
                "watching": { "state": "on" },
                "keeps_remote": true,
                "local_files": null,
                "servers": [{
                    "server": "devbox",
                    "state": "connected",
                    "path": null,
                    "differences": null,
                    "automatic_flushes": {
                        "last_seconds_ago": 75,
                        "error": null,
                        "flush_count": 14,
                        "sent_files": 20,
                        "sent_bytes": 1_250_000,
                        "most_sent": [{ "path": "build/log.txt", "count": 12 }],
                    },
                    "deletion_error": null,
                }],
            }],
            "unavailable_servers": [{
                "server": "buildbox",
                "code": "server-unreachable",
                "message": "server-unreachable!",
                "hint": "mend server-unreachable",
            }],
        });
        assert_eq!(reports_json(&reports), expected);
    }

    #[test]
    fn says_what_to_do_when_changes_are_not_copied() {
        let watching = Watching::Failed {
            error: error("watch-limit", 6),
        };
        let blocked = Some(error("path-blocked", 6));
        let reports = Reports {
            syncs: vec![report(State::Connected, watching, blocked)],
            unavailable_servers: Vec::new(),
        };

        let expected = "\
NAME        SERVER  STATE      WATCHED  LAST AUTOMATIC FLUSH  DIRECTORY
my-project  devbox  connected  failed   failed 1 min ago      /work/my-project

warning: my-project is not watched: watch-limit!
hint: mend watch-limit

warning: the last automatic flush of my-project to devbox failed: path-blocked!
hint: mend path-blocked";
        assert_eq!(list_text(&reports), expected);

        let document = reports_json(&reports);
        let sync = &document["syncs"][0];
        for (error, code) in [
            (&sync["watching"]["error"], "watch-limit"),
            (
                &sync["servers"][0]["automatic_flushes"]["error"],
                "path-blocked",
            ),
        ] {
            let expected = json!({
                "code": code,
                "message": format!("{code}!"),
                "hint": format!("mend {code}"),
            });
            assert_eq!(*error, expected);
        }
    }

    #[test]
    fn says_that_nobody_has_to_do_anything_about_a_deletion() {
        let mut sync = report(State::Deleting, Watching::Off, None);
        sync.watching = None;
        sync.servers[0].automatic_flushes = None;
        let reports = Reports {
            syncs: vec![sync],
            unavailable_servers: Vec::new(),
        };

        let expected = "\
NAME        SERVER  STATE     WATCHED  LAST AUTOMATIC FLUSH  DIRECTORY
my-project  devbox  deleting  -        -                     /work/my-project

Yonder will delete my-project on devbox automatically as soon as it can, so no action is needed.";
        assert_eq!(list_text(&reports), expected);
    }

    /// The warning about the server names the next step.
    #[test]
    fn does_not_call_a_deletion_on_an_unreachable_server_settled() {
        let mut sync = report(State::Deleting, Watching::Off, None);
        sync.watching = None;
        sync.servers[0].automatic_flushes = None;
        let reports = Reports {
            syncs: vec![sync],
            unavailable_servers: vec![UnavailableServer {
                server: "devbox".to_owned().try_into().unwrap(),
                error: error("server-unreachable", 4),
            }],
        };

        let expected = "\
NAME        SERVER  STATE     WATCHED  LAST AUTOMATIC FLUSH  DIRECTORY
my-project  devbox  deleting  -        -                     /work/my-project

Yonder will delete my-project on devbox automatically as soon as it can.

warning: devbox: server-unreachable!
hint: mend server-unreachable";
        assert_eq!(list_text(&reports), expected);
    }

    #[test]
    fn says_what_a_removal_left() {
        let server = |name: &str| name.to_owned().try_into().unwrap();
        let mut deletion = Deletion {
            deleted: vec![crate::ipc::sync::RemoteDirectory {
                server: server("devbox"),
                path: "/srv/yonder/my-project".to_owned(),
            }],
            skipped: vec![server("backup")],
            owing: vec![server("backup")],
            missing: Vec::new(),
            remaining: vec![server("buildbox")],
        };

        let name = "my-project".to_owned().try_into().unwrap();
        let removed = [server("devbox"), server("backup")].into();

        let text = deletion_text(&name, &removed, &deletion);
        for part in [
            "Removed backup, devbox from my-project, which continues on buildbox",
            "devbox  /srv/yonder/my-project",
            "backup",
            "is reachable again",
        ] {
            assert!(text.contains(part), "{text}");
        }

        deletion.owing.clear();
        assert!(!deletion_text(&name, &removed, &deletion).contains("is reachable again"));

        deletion.deleted.clear();
        deletion.missing.push(server("devbox"));
        let text = deletion_text(&name, &[].into(), &deletion);
        assert!(!text.contains("Deleted"), "{text}");
        assert!(text.contains("devbox did not have"), "{text}");
    }

    /// Yonder does not retry SSH login on its own after authentication fails.
    #[test]
    fn asks_for_a_login_that_a_deletion_waits_for() {
        let refused = error("server-auth-failed", 4);
        for deletion_error in [None, Some(refused.clone())] {
            let mut sync = report(State::Deleting, Watching::Off, None);
            sync.watching = None;
            sync.servers[0].automatic_flushes = None;
            sync.servers[0].deletion_error = deletion_error;

            let reports = Reports {
                syncs: vec![sync],
                unavailable_servers: vec![UnavailableServer {
                    server: "devbox".to_owned().try_into().unwrap(),
                    error: refused.clone(),
                }],
            };

            let text = list_text(&reports);
            assert!(!text.contains("no action is needed"), "{text}");
            assert!(text.contains("until the SSH login works"), "{text}");
            assert_eq!(text.matches("hint: mend server-auth-failed").count(), 1);
        }
    }

    #[test]
    fn says_what_stands_in_the_way_of_a_deletion() {
        let mut sync = report(State::Deleting, Watching::Off, None);
        sync.watching = None;
        sync.servers[0].automatic_flushes = None;
        sync.servers[0].deletion_error = Some(error("server-failed", 1));

        let reports = Reports {
            syncs: vec![sync],
            unavailable_servers: Vec::new(),
        };

        let text = list_text(&reports);
        let warning = "warning: my-project has not been deleted on devbox yet: server-failed!";
        assert!(text.contains(warning), "{text}");
        assert!(!text.contains("no action is needed"), "{text}");

        let document = reports_json(&reports);
        let error = &document["syncs"][0]["servers"][0]["deletion_error"];
        assert_eq!(error["code"], "server-failed");
    }

    /// Without deduplication, every sync using the unreachable server would repeat the warning.
    #[test]
    fn warns_once_about_a_server_that_cannot_be_reached() {
        let unreachable = error("server-unreachable", 4);
        let sync = report(State::Disconnected, Watching::On, Some(unreachable.clone()));
        let reports = Reports {
            syncs: vec![sync],
            unavailable_servers: vec![UnavailableServer {
                server: "devbox".to_owned().try_into().unwrap(),
                error: unreachable,
            }],
        };

        assert_eq!(list_text(&reports).matches("warning").count(), 1);
    }
}

mod creation {
    use super::*;

    fn text(state: State, watching: Watching, is_new: bool) -> String {
        let sync = report(state, watching, None);
        creation_text(
            &Creation {
                sync,
                is_new,
                added: Vec::new(),
                left_out: Vec::new(),
            },
            true,
            false,
        )
    }

    #[test]
    fn says_that_the_files_are_still_on_their_way() {
        let text = text(State::Connected, Watching::On, true);
        assert!(text.starts_with("Created my-project\n"), "{text}");
        assert!(text.contains("No files have been sent yet"), "{text}");
        assert!(
            text.contains("copying the files in the background"),
            "{text}"
        );
    }

    #[test]
    fn names_the_servers_that_it_adds() {
        let created = Creation {
            sync: report(State::Connected, Watching::On, None),
            is_new: false,
            added: vec!["devbox".to_owned().try_into().unwrap()],
            left_out: Vec::new(),
        };

        let text = creation_text(&created, true, false);
        assert!(text.starts_with("Added devbox to this sync:"), "{text}");
    }

    #[test]
    fn names_the_command_that_copies_when_nothing_watches() {
        let text = text(State::Connected, Watching::Off, true);
        assert!(!text.contains("in the background"), "{text}");
        assert!(
            text.contains("Run `yonder flush my-project` to copy"),
            "{text}"
        );
    }

    #[test]
    fn says_why_a_sync_cannot_be_watched() {
        let error = error("watch-limit", 6);
        let text = text(State::Connected, Watching::Failed { error }, true);

        assert!(!text.contains("in the background"), "{text}");
        assert!(text.contains("warning: watch-limit!"), "{text}");
        assert!(text.contains("hint: mend watch-limit"), "{text}");
    }

    /// An existing sync may have been flushed many times, so do not claim no files have been sent yet.
    #[test]
    fn is_not_claimed_for_a_sync_that_exists() {
        let text = text(State::Connected, Watching::On, false);
        assert!(text.starts_with("This sync already exists"), "{text}");
        assert!(!text.contains("No files have been sent"), "{text}");
        assert!(!text.contains("yonder sync start"), "{text}");
    }

    #[test]
    fn says_how_to_start_a_sync_that_is_stopped() {
        let text = text(State::Stopped, Watching::Off, false);
        assert!(text.contains("`yonder sync start my-project`"), "{text}");

        // The user may have stopped a sync that was never watched.
        let without_watch = "`yonder sync start my-project --no-watch`";
        assert!(text.contains(without_watch), "{text}");
        assert!(!text.contains("yonder flush"), "{text}");
    }

    /// Yonder deletes a watched sync's server copies when its local directory is deleted, so do not
    /// suggest starting without `--no-watch`.
    #[test]
    fn names_no_start_with_a_watch_to_a_user_who_wants_none() {
        let sync = report(State::Stopped, Watching::Off, None);
        let created = Creation {
            sync,
            is_new: false,
            added: Vec::new(),
            left_out: Vec::new(),
        };

        let text = creation_text(&created, false, true);
        assert!(
            text.contains("To copy again, delete the sync first"),
            "{text}"
        );
        assert!(
            text.contains("`yonder sync start my-project --no-watch`"),
            "{text}"
        );
        assert!(!text.contains("`yonder sync start my-project`"), "{text}");

        // With `--no-watch`, changes are copied only by commands such as `yonder flush`.
        assert!(text.contains("`yonder flush my-project`"), "{text}");
    }
}

mod start {
    use super::*;

    #[test]
    fn names_a_server_that_cannot_be_reached() {
        let output = started_output(
            &"my-project".to_owned().try_into().unwrap(),
            &Started {
                watching: Watching::On,
                unavailable_servers: vec![UnavailableServer {
                    server: "devbox".to_owned().try_into().unwrap(),
                    error: error("server-unreachable", 4),
                }],
                unfinished_servers: Vec::new(),
            },
        );

        let warning = "\n\nwarning: devbox: server-unreachable!\nhint: mend server-unreachable";
        assert!(output.text.ends_with(warning), "{}", output.text);

        let unavailable = &output.json["unavailable_servers"][0];
        assert_eq!(unavailable["server"], "devbox");
        assert_eq!(unavailable["code"], "server-unreachable");
    }

    /// Watching has stopped, but the last changes are still in flight to the server.
    #[test]
    fn names_a_server_on_which_files_can_still_change() {
        let output = started_output(
            &"my-project".to_owned().try_into().unwrap(),
            &Started {
                watching: Watching::Off,
                unavailable_servers: Vec::new(),
                unfinished_servers: vec!["devbox".to_owned().try_into().unwrap()],
            },
        );

        let warning = "devbox has not confirmed the last changes";
        assert!(output.text.contains(warning), "{}", output.text);
        assert_eq!(output.json["unfinished_servers"], json!(["devbox"]));
    }
}
