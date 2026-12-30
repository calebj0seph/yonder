//! Tests of the `yonder sync` commands that need no server.

use super::*;

/// Creates a user environment with an unreachable `devbox` server and a `my-project` directory.
fn user() -> User {
    let user = User::new();
    let config = "ssh = 'no-such-ssh'\n\
                  [servers.devbox]\ndestination = \"devbox\"\nroot = \"/srv/yonder\"\n";

    let directory = user.0.path().join("config/yonder");
    fs::create_dir_all(&directory).unwrap();
    fs::write(directory.join("config.toml"), config).unwrap();

    fs::create_dir(user.0.path().join("my-project")).unwrap();
    user
}

fn run(user: &User, arguments: &[&str]) -> (i32, Value) {
    let output = user
        .command_of(env!("CARGO_BIN_EXE_yonder").as_ref())
        .args(arguments)
        .arg("--json")
        .current_dir(user.0.path())
        .output()
        .unwrap();
    result(&output)
}

#[track_caller]
fn expect_error(user: &User, arguments: &[&str], code: &str, exit_code: i32) {
    let (actual, document) = run(user, arguments);
    assert_eq!(document["error"]["code"], code, "{document}");
    assert_eq!(actual, exit_code);
}

#[test]
fn lists_nothing_and_says_which_server_is_missing() {
    let (exit_code, document) = run(&user(), &["sync", "list"]);
    assert_eq!(exit_code, 0);
    assert_eq!(document["syncs"], serde_json::json!([]));

    let unavailable = &document["unavailable_servers"][0];
    assert_eq!(unavailable["server"], "devbox");
    assert_eq!(unavailable["code"], "server-unreachable");
}

#[test]
fn passes_on_an_error_from_the_daemon() {
    let user = user();
    let create = ["sync", "create", "my-project", "--server"];
    let on = |server| [&create[..], &[server]].concat();

    expect_error(&user, &on("devbox"), "server-unreachable", 4);
    expect_error(&user, &on("buildbox"), "server-not-found", 3);
    expect_error(&user, &["sync", "stop", "my-project"], "sync-not-found", 3);
}

#[test]
fn asks_for_a_name_when_the_directory_has_an_unsuitable_one() {
    let user = User::new();
    let create = ["sync", "create", "My Project", "--server", "devbox"];
    let (exit_code, document) = run(&user, &create);

    let message = document["error"]["message"].as_str().unwrap();
    assert!(message.contains("--name"), "{message}");
    assert_eq!(exit_code, 2);
}

#[test]
fn does_not_start_with_a_damaged_list_of_syncs() {
    let user = user();
    user.run("status");
    let path = user.state_directory().join("syncs.json");
    fs::write(&path, "{").unwrap();

    expect_error(&user, &["sync", "list"], "daemon-start-failed", 7);
    assert!(user.log().contains("syncs.json"));

    // This is the command that the error suggests.
    let (_, document) = run(&user, &["daemon", "run"]);
    assert!(document["error"]["hint"].is_string(), "{document}");
    assert_eq!(fs::read_to_string(path).unwrap(), "{");
}

mod server_removal {
    use super::*;

    /// Creates a user environment (without starting the daemon) that has a pending deletion on `devbox`.
    fn owing() -> (User, PathBuf) {
        let user = user();
        user.run("status");
        let path = user.state_directory().join("syncs.json");
        let id = "0123456789abcdef0123456789abcdef";
        let registry = serde_json::json!({
            "client": id,
            "syncs": {},
            "owed_deletions": [{
                "key": { "name": "my-project", "id": id },
                "directory": { "path": "/gone", "volume": 1, "file_id": 1, "created": null },
                "server": "devbox",
                "route": {
                    "destination": "devbox",
                    "root": "/srv/yonder",
                    "remote_command": "yonder",
                    "ssh": "no-such-ssh",
                },
            }],
        });

        fs::write(&path, registry.to_string()).unwrap();
        (user, path)
    }

    /// Otherwise the daemon would still delete the copy on `devbox` if the user later adds `devbox` again.
    #[test]
    fn ends_a_deletion_although_no_daemon_runs() {
        let (user, registry_path) = owing();
        let (exit_code, document) = run(&user, &["server", "remove", "devbox"]);
        assert_eq!(exit_code, 0, "{document}");

        let registry: Value = serde_json::from_slice(&fs::read(registry_path).unwrap()).unwrap();
        assert_eq!(registry["owed_deletions"], serde_json::json!([]));
        assert_eq!(document["syncs"], serde_json::json!([]));

        let (_, list) = run(&user, &["server", "list"]);
        assert_eq!(list["servers"], serde_json::json!([]));
    }

    #[test]
    fn says_what_is_not_certain_when_the_daemon_cannot_start() {
        let (user, registry_path) = owing();
        fs::write(registry_path, "{").unwrap();

        let (exit_code, document) = run(&user, &["server", "remove", "devbox"]);
        assert_eq!(exit_code, 0, "{document}");
        assert_eq!(document["syncs"], Value::Null);
        assert!(document["warning"]["code"].is_string(), "{document}");
        let hint = document["warning"]["hint"].as_str().unwrap();
        assert!(hint.contains("Do not add devbox again until"), "{hint}");

        let (_, list) = run(&user, &["server", "list"]);
        assert_eq!(list["servers"], serde_json::json!([]));
    }
}
