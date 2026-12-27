//! Tests of the `yonder sync` commands that need no server.

use super::*;

/// A user who knows a server that cannot be reached, and has a directory called `my-project`.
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
    let mut command = user.command_of(env!("CARGO_BIN_EXE_yonder").as_ref());
    let command = command.args(arguments).arg("--json");
    result(&command.current_dir(user.0.path()).output().unwrap())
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
