//! Tests of automatic copying while watching a synced directory.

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

/// Git still has the file as a symlink, because it cannot see the change from its index.
#[cfg(windows)]
#[test]
#[ignore = "needs tests/ssh/run.sh"]
fn copies_real_content_that_replaces_a_symlink_checked_out_as_text() {
    let client = Client::with_data_root("git-symlink-watched");
    let directory = client.directory.path().join("my-project");
    fs::write(directory.join(".yonderignore"), ".git\n").unwrap();
    fs::write(directory.join("target"), "of the target").unwrap();
    test_git::run(&directory, &["init", "--quiet"]);
    check_out_symlink(&directory, "link", "target");

    client.succeed(&["sync", "create", "my-project", "--server", "devbox"]);
    expect_on_server(&client, "git-symlink-watched", "link", "of the target");

    fs::write(directory.join("link"), "real content\n").unwrap();
    expect_on_server(&client, "git-symlink-watched", "link", "real content\n");
    expect_on_server(&client, "git-symlink-watched", "target", "of the target");

    fs::write(directory.join("link"), "target").unwrap();
    expect_on_server(&client, "git-symlink-watched", "link", "of the target");
}

/// Running a CLI command would reconnect on its own, so wait for the watch to reconnect alone.
#[test]
#[ignore = "needs tests/ssh/run.sh"]
fn connects_again_after_a_cut_although_nothing_was_reported() {
    let client = Client::with_data_root("reconnected");
    let file = client.directory.path().join("my-project/file");
    // Writing through a hard link outside the synced directory triggers no watch event.
    let unwatched = client.directory.path().join("file");
    fs::write(&file, "first").unwrap();
    fs::hard_link(&file, &unwatched).unwrap();

    client.succeed(&["sync", "create", "my-project", "--server", "devbox"]);
    expect_on_server(&client, "reconnected", "file", "first");

    fs::write(&unwatched, "second").unwrap();
    thread::sleep(Duration::from_secs(5));

    let name = format!("reconnected-{OS}");
    let on_server = format!("cat ~/{name}/my-project/file; pkill -f '[s]erve .*{name}'");
    let login_count = client.connection_count();
    assert_eq!(client.on_server(&on_server), "first", "it was reported");

    let started = Instant::now();
    while client.connection_count() == login_count {
        assert!(started.elapsed() < LIMIT, "it does not log in");
        thread::sleep(Duration::from_millis(100));
    }

    // Windows directory listings show the old size for a hard-linked file until it is opened by that path.
    if cfg!(unix) {
        expect_on_server(&client, "reconnected", "file", "second");
    }

    fs::write(&file, "third").unwrap();
    expect_on_server(&client, "reconnected", "file", "third");
    assert_eq!(client.connection_count(), login_count + 1);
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

/// End-to-end test using the real OS file watcher on the client and the sandboxed server.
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

/// If the watcher does not report the deletion before `daemon stop`, daemon shutdown must still notice it.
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

/// Tests that interrupt the daemon or server while files are moved into place. The server records paths in
/// its index before moving them, and automatic flushes rely on that index. On Linux these tests run on the
/// same host as the server.
#[cfg(target_os = "linux")]
mod interruption {
    use super::*;

    /// Enough files to span several protocol messages.
    const FILE_COUNT: usize = 5_000;

    /// Interrupts the upload of many files several times, and checks that the automatic flushes then still
    /// bring every file to the server.
    fn expect_complete_copy_after(name: &str, interrupt: impl Fn(&Client)) {
        let client = Client::with_data_root(name);
        client.succeed(&["sync", "create", "my-project", "--server", "devbox"]);
        let copy = format!("/home/tester/{name}-{OS}/my-project");

        for round in 1..=5 {
            let directory = client.directory.path().join("my-project");

            // Move the populated directory in so all files appear at once.
            let staged = client.directory.path().join("staged");
            fs::create_dir(&staged).unwrap();
            for number in 0..FILE_COUNT {
                fs::write(staged.join(format!("{number:04}")), number.to_string()).unwrap();
            }
            fs::rename(&staged, directory.join(round.to_string())).unwrap();

            // The server puts the files into place in this order.
            let placed = format!("{copy}/{round}/{:04}", (round - 1) * 1_000);
            let started = Instant::now();
            while !Path::new(&placed).exists() {
                assert!(started.elapsed() < LIMIT, "{placed} has not arrived");
            }

            interrupt(&client);

            let expected = FILE_COUNT * round;
            let count_files = format!("find {copy} -type f | wc -l");
            let started = Instant::now();
            loop {
                // A new daemon connects only after a command has reached the server.
                let list = client.succeed(&["sync", "list"]);
                let count: usize = client.on_server(&count_files).trim().parse().unwrap();
                if count == expected {
                    break;
                }

                let is_late = started.elapsed() > LIMIT;
                assert!(!is_late, "{count} of {expected} files arrived, {list:#}");
                thread::sleep(Duration::from_millis(200));
            }
        }
    }

    fn kill(signal: &str, process_id: &str) {
        let killed = Command::new("sh")
            .args(["-c", "kill \"$0\" \"$1\"", signal, process_id])
            .status();
        assert!(killed.unwrap().success());
    }

    #[test]
    #[ignore = "needs tests/ssh/run.sh"]
    fn leaves_no_name_without_a_file_when_the_daemon_is_killed() {
        expect_complete_copy_after("killed", |client| {
            let log = read(&client.directory.path().join("state/yonder/daemon.log"));
            let id = log.split(" as process ").nth(1).unwrap();
            kill("-9", id.lines().next().unwrap());
        });
    }

    /// Returns the server PID recorded in the data root's lock file.
    fn server(name: &str) -> String {
        let lock = format!("/home/tester/{name}-{OS}/.yonder/lock");
        read(Path::new(&lock))
    }

    #[test]
    #[ignore = "needs tests/ssh/run.sh"]
    fn leaves_no_name_without_a_file_when_the_server_is_killed() {
        let name = "server-killed";
        expect_complete_copy_after(name, |_| kill("-9", &server(name)));
    }

    #[test]
    #[ignore = "needs tests/ssh/run.sh"]
    fn leaves_no_name_without_a_file_when_a_signal_ends_the_server() {
        let name = "terminated";
        expect_complete_copy_after(name, |_| {
            let server = server(name);
            kill("-TERM", &server);
            let signalled = Instant::now();
            while Path::new("/proc").join(&server).exists() {
                // The server has 3 seconds to shut down cleanly, plus a short margin to exit.
                let is_late = signalled.elapsed() > Duration::from_secs(4);
                assert!(!is_late, "the server goes on after the signal");
                thread::sleep(Duration::from_millis(5));
            }
        });
    }
}
