//! Tests that changes arrive at a server without a command.

use std::{env::consts::OS, time::Instant};

use super::*;

/// The longest wait for a change. A quiet machine needs about a second.
const LIMIT: Duration = Duration::from_secs(60);

/// Waits until a file on the server has this content.
#[track_caller]
fn expect_on_server(client: &Client, name: &str, path: &str, content: &str) {
    let started = Instant::now();
    let script = format!("cat ~/{name}-{OS}/my-project/{path} 2>/dev/null || true");
    while client.on_server(&script) != content {
        let list = || client.succeed(&["sync", "list"]);
        assert!(started.elapsed() < LIMIT, "{path}: {:#}", list());
        thread::sleep(Duration::from_millis(100));
    }
}

#[test]
#[ignore = "needs tests/ssh/run.sh"]
fn copies_changes_until_the_sync_is_stopped() {
    let client = Client::with_data_root("watched");
    let directory = client.directory.path().join("my-project");
    let write = |path: &str, content: &str| fs::write(directory.join(path), content).unwrap();
    write(".yonderignore", "ignored\n");
    write("ignored", "content");
    write("file", "first");
    let create = ["sync", "create", "my-project", "--server", "devbox"];
    let created = client.succeed(&create);
    assert_eq!(created["sync"]["watching"]["state"], "on", "{created:#}");
    expect_on_server(&client, "watched", "file", "first");

    write("file", "second");
    expect_on_server(&client, "watched", "file", "second");
    fs::create_dir_all(directory.join("new/deep")).unwrap();
    write("new/deep/file", "content");
    expect_on_server(&client, "watched", "new/deep/file", "content");
    assert_eq!(
        client.on_server(&format!("ls ~/watched-{OS}/my-project")),
        "file\nnew\n"
    );

    let sync = client.succeed(&["sync", "list"])["syncs"][0].clone();
    assert_eq!(sync["watching"]["state"], "on", "{sync:#}");
    let flushes = &sync["servers"][0]["automatic_flushes"];
    assert_eq!(flushes["error"], Value::Null, "{sync:#}");
    assert!(flushes["sent_files"].as_u64().unwrap() >= 4, "{sync:#}");

    client.succeed(&["sync", "stop", "my-project"]);
    // Windows does not allow this while the directory is watched.
    let above = client.directory.path().join("above");
    fs::create_dir(&above).unwrap();
    fs::rename(&directory, above.join("my-project")).unwrap();
    fs::rename(&above, client.directory.path().join("renamed")).unwrap();
    let sync = client.succeed(&["sync", "list"])["syncs"][0].clone();
    assert_eq!(sync["watching"]["state"], "off", "{sync:#}");
}

/// The daemon connects by itself only to a server that a command has reached.
#[test]
#[ignore = "needs tests/ssh/run.sh"]
fn goes_on_after_a_restart_of_the_daemon_when_a_command_has_reached_the_server() {
    let client = Client::with_data_root("restarted");
    let file = client.directory.path().join("my-project/file");
    fs::write(&file, "first").unwrap();
    client.succeed(&["sync", "create", "my-project", "--server", "devbox"]);
    expect_on_server(&client, "restarted", "file", "first");
    client.succeed(&["daemon", "stop"]);
    fs::write(&file, "second").unwrap();
    client.succeed(&["sync", "list"]);
    expect_on_server(&client, "restarted", "file", "second");
}

#[cfg(unix)]
#[test]
#[ignore = "needs tests/ssh/run.sh"]
fn copies_a_new_executable_bit() {
    use std::os::unix::fs::PermissionsExt;

    let client = Client::with_data_root("watched-bits");
    let file = client.directory.path().join("my-project/file");
    fs::write(&file, "content").unwrap();
    client.succeed(&["sync", "create", "my-project", "--server", "devbox"]);
    expect_on_server(&client, "watched-bits", "file", "content");
    fs::set_permissions(&file, fs::Permissions::from_mode(0o755)).unwrap();
    client.on_server(&format!(
        "timeout 60 sh -c 'while [ ! -x ~/watched-bits-{OS}/my-project/file ]; do sleep 0.1; done'"
    ));
}

/// The program on the client watches with the real system, and the server deletes in its sandbox.
#[test]
#[ignore = "needs tests/ssh/run.sh"]
fn deletes_the_sync_with_its_directory() {
    let client = Client::with_data_root("deleted-here");
    let directory = client.directory.path().join("my-project");
    fs::write(directory.join("file"), "first").unwrap();
    let create = ["sync", "create", "my-project", "--server", "devbox"];
    client.succeed(&create);
    expect_on_server(&client, "deleted-here", "file", "first");
    client.on_server(&format!("touch ~/deleted-here-{OS}/my-project/output"));

    fs::remove_dir_all(&directory).unwrap();
    fs::create_dir(&directory).unwrap();
    fs::write(directory.join("file"), "second").unwrap();
    let created = client.succeed(&create);
    assert_eq!(created["created"], true, "{created:#}");
    expect_on_server(&client, "deleted-here", "file", "second");
    let left = client.on_server(&format!("ls ~/deleted-here-{OS}/my-project"));
    assert_eq!(left, "file\n");

    fs::remove_dir_all(&directory).unwrap();
    let started = Instant::now();
    while !client
        .on_server(&format!("ls ~/deleted-here-{OS}"))
        .is_empty()
    {
        assert!(started.elapsed() < LIMIT, "the server still has the sync");
        thread::sleep(Duration::from_millis(100));
    }
    let (_, document) = client.json(&["sync", "stop", "my-project"]);
    let message = document["error"]["message"].to_string();
    assert!(message.contains("was deleted"), "{document:#}");
}

/// Without a report, only the end of the daemon can notice the deletion.
#[test]
#[ignore = "needs tests/ssh/run.sh"]
fn deletes_the_sync_with_its_directory_although_the_daemon_stops_at_once() {
    let client = Client::with_data_root("deleted-stop");
    let directory = client.directory.path().join("my-project");
    fs::write(directory.join("file"), "first").unwrap();
    let create = ["sync", "create", "my-project", "--server", "devbox"];
    client.succeed(&create);
    expect_on_server(&client, "deleted-stop", "file", "first");

    fs::remove_dir_all(&directory).unwrap();
    fs::create_dir(&directory).unwrap();
    client.succeed(&["daemon", "stop"]);
    let created = client.succeed(&create);
    assert_eq!(created["created"], true, "{created:#}");
    let left = client.on_server(&format!("ls ~/deleted-stop-{OS}/my-project"));
    assert_eq!(left, "");
}
