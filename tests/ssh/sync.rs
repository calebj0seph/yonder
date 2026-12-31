//! Tests of the `yonder sync` commands, with a daemon and a server.

use std::{env::consts::OS, time::Instant};

use super::*;

impl Client {
    /// Returns a client that knows a server called `devbox`, and has a directory `my-project`. The
    /// data root is `~/<name>-<OS>`, because clients on two systems use the same server at once.
    pub fn with_data_root(name: &str) -> Self {
        Self::with_remote_command(name, "yonder")
    }

    pub fn with_remote_command(name: &str, command: &str) -> Self {
        let client = Self::new();
        let root = format!("~/{name}-{OS}");
        let options = ["--root", &root, "--remote-command", command];
        let (exit_code, document) = client.add("tester@devbox", &options);
        assert_eq!(exit_code, 0, "{document:#}");

        fs::create_dir(client.directory.path().join("my-project")).unwrap();
        client
    }

    pub fn json(&self, arguments: &[&str]) -> (i32, Value) {
        let output = self
            .command(arguments)
            .arg("--json")
            .current_dir(self.directory.path())
            .output()
            .unwrap();
        let document = serde_json::from_slice(&output.stdout)
            .unwrap_or_else(|error| panic!("{error} in {output:?}"));

        (output.status.code().unwrap(), document)
    }

    #[track_caller]
    pub fn succeed(&self, arguments: &[&str]) -> Value {
        let (exit_code, document) = self.json(arguments);
        assert_eq!(exit_code, 0, "{document:#}");
        document
    }

    /// Creates a sync that only a command flushes, so that each test knows what a flush has to do.
    pub fn create(&self) -> (i32, Value) {
        let create = ["sync", "create", "my-project", "--server", "devbox"];
        self.json(&[&create[..], &["--no-watch"]].concat())
    }

    /// Returns the state of the only sync.
    #[track_caller]
    pub fn state(&self) -> Value {
        self.succeed(&["sync", "list"])["syncs"][0]["servers"][0]["state"].clone()
    }

    /// Waits until the daemon has finished a deletion by itself, which it tries again after 15 seconds and
    /// then after 30.
    #[track_caller]
    pub fn expect_deletion(&self) {
        let started = std::time::Instant::now();
        let list = || self.succeed(&["sync", "list"])["syncs"].clone();
        while list() != serde_json::json!([]) {
            assert!(started.elapsed() < Duration::from_secs(60), "{:#}", list());
            thread::sleep(Duration::from_millis(500));
        }
    }

    /// Runs every `yonder` command that a hint names. Each has to work in the state in which the hint
    /// appears, or to ask only for a confirmation.
    #[track_caller]
    pub fn run_commands_in(&self, hint: &str) {
        let quoted = hint.split('`').skip(1).step_by(2);
        for command in quoted.filter_map(|text| text.strip_prefix("yonder ")) {
            let words = command.split('"').enumerate().flat_map(|(index, part)| {
                if index % 2 == 1 {
                    vec![part]
                } else {
                    part.split_whitespace().collect()
                }
            });

            let (exit_code, document) = self.json(&words.collect::<Vec<_>>());
            let asks = document["error"]["code"] == "confirmation-required";
            assert!(exit_code == 0 || asks, "`{command}`: {document:#}");
        }
    }

    /// Runs a script on the server as `tester`, outside Yonder.
    pub fn on_server(&self, script: &str) -> String {
        String::from_utf8(self.read_on_server(script)).unwrap()
    }

    /// Runs a script on the server, and returns the bytes that it prints.
    pub fn read_on_server(&self, script: &str) -> Vec<u8> {
        let ssh = self.ssh(script);
        let output = Command::new(ssh.program)
            .args(ssh.arguments)
            .output()
            .unwrap();
        assert!(output.status.success(), "{script}: {output:?}");
        output.stdout
    }
}

#[test]
#[ignore = "needs tests/ssh/run.sh"]
fn go_from_creation_to_deletion_over_one_connection() {
    let client = Client::with_data_root("syncs");
    let (exit_code, document) = client.create();
    assert_eq!(exit_code, 0, "{document:#}");

    let path = client.succeed(&["path", "my-project"])["path"].clone();
    assert_eq!(path, format!("/home/tester/syncs-{OS}/my-project"));
    assert_eq!(client.state(), "connected");

    client.succeed(&["sync", "stop", "my-project"]);
    assert_eq!(client.state(), "stopped");
    client.succeed(&["sync", "start", "my-project"]);

    // A build can leave all of this in the directory.
    client.on_server(&format!(
        "mkdir ~/outside-{OS} && echo content > ~/outside-{OS}/file && \
         cd ~/syncs-{OS}/my-project && mkdir -p cache/module/nested && \
         touch cache/module/nested/file && \
         ln -s ~/outside-{OS} link && ln -s ~/outside-{OS} cache/module/link && \
         chmod 500 ~/outside-{OS} cache/module/nested cache/module cache",
    ));

    let delete = ["sync", "delete", "my-project"];
    let (exit_code, document) = client.json(&delete);
    assert_eq!(document["error"]["code"], "confirmation-required");
    assert_eq!(exit_code, 2);

    client.succeed(&[&delete[..], &["--yes"]].concat());
    let left = client.on_server(&format!(
        "ls ~/syncs-{OS}; cat ~/outside-{OS}/file; stat -c %a ~/outside-{OS}"
    ));
    assert_eq!(left, "content\n500\n");
    assert_eq!(
        client.succeed(&["sync", "list"])["syncs"],
        serde_json::json!([])
    );

    // The first connection was the check in `yonder server add`.
    assert_eq!(client.connection_count(), 2);
}

/// The server reads and writes its index inside the sandbox.
#[test]
#[ignore = "needs tests/ssh/run.sh"]
fn report_the_files_that_differ_until_the_index_is_lost() {
    let client = Client::with_data_root("compared");
    let directory = client.directory.path().join("my-project");
    fs::create_dir(directory.join("source")).unwrap();
    fs::write(directory.join("source/main.rs"), "content").unwrap();
    fs::write(directory.join("ignored"), "content").unwrap();
    assert_eq!(client.create().0, 0);

    let status = || {
        let document = client.succeed(&["sync", "status", "my-project"]);
        let differences = document["syncs"][0]["servers"][0]["differences"].clone();
        (document, differences)
    };

    let (document, differences) = status();
    let created = serde_json::json!(["ignored", "source/", "source/main.rs"]);
    assert_eq!(differences["create"], created, "{document:#}");

    fs::write(directory.join(".yonderignore"), "*\n").unwrap();
    let (document, differences) = status();
    // Both sides have no files now, so the server answers without its index.
    assert_eq!(differences["create"], serde_json::json!([]), "{document:#}");

    // The server reads the whole index only when it opens it.
    client.run(&["daemon", "stop"]);

    let private = format!("~/compared-{OS}/.yonder");
    let index = format!("{private}/indexes/*.redb");
    for damage in [
        format!("flock {private}/lock truncate -s 5000 {index}"),
        format!("rm {index}"),
    ] {
        client.on_server(&damage);
        let (document, differences) = status();
        let state = &document["syncs"][0]["servers"][0]["state"];
        assert_eq!(state, "index-lost", "{document:#}");
        assert_eq!(differences, Value::Null);
        let code = &document["unavailable_servers"][0]["code"];
        assert_eq!(code, "index-lost", "{document:#}");
    }

    client.succeed(&["sync", "delete", "my-project", "--yes"]);
    assert_eq!(
        client.on_server(&format!("ls ~/compared-{OS}/.yonder/indexes")),
        ""
    );
}

#[test]
#[ignore = "needs tests/ssh/run.sh"]
fn belong_to_the_client_that_created_them() {
    let first = Client::with_data_root("owned");
    // Adding a server doesn't claim the data root.
    let other = Client::with_data_root("owned");
    assert_eq!(first.create().0, 0);
    first.succeed(&["server", "check", "devbox"]);

    let expect_refusals = || {
        let new = Client::new();
        let root = format!("~/owned-{OS}");
        let (_, added) = new.add("tester@devbox", &["--root", &root]);
        assert_eq!(new.server_names(), Vec::<String>::new());
        let hint = added["error"]["hint"].to_string();
        assert!(hint.contains(r#"`--root \"~/yonder-second\"`"#), "{hint}");

        let (_, checked) = other.json(&["server", "check", "devbox"]);
        let (exit_code, created) = other.create();
        assert_eq!(exit_code, 4);
        for document in [added, checked, created] {
            let code = &document["error"]["code"];
            assert_eq!(code, "server-root-of-other-client", "{document:#}");
        }
    };

    expect_refusals();
    first.succeed(&["daemon", "stop"]);
    expect_refusals();

    let removed = first.succeed(&["server", "remove", "devbox"]);
    assert_eq!(removed["syncs"], serde_json::json!(["my-project"]));
}

#[test]
#[ignore = "needs tests/ssh/run.sh"]
fn stay_untouched_after_a_newer_version_has_used_the_data_root() {
    let client = Client::with_data_root("newer");
    fs::write(client.directory.path().join("my-project/file"), "old").unwrap();
    assert_eq!(client.create().0, 0);
    client.succeed(&["flush", "my-project"]);
    client.succeed(&["daemon", "stop"]);

    fs::write(client.directory.path().join("my-project/file"), "new").unwrap();
    client.on_server(&format!("printf 2 > ~/newer-{OS}/.yonder/format"));
    let state =
        format!("cd ~/newer-{OS} && find . | sort && find . -type f -exec cksum {{}} + | sort");
    let before = client.on_server(&state);

    let expect_refusal = |error: &Value| {
        assert_eq!(error["code"], "server-root-unusable", "{error:#}");
        let message = error["message"].to_string();
        assert!(message.contains("newer version of Yonder"), "{message}");
        let hint = error["hint"].to_string();
        assert!(hint.contains("that version or a newer one"), "{hint}");
    };

    for command in [&["server", "check", "devbox"][..], &["flush", "my-project"]] {
        let (exit_code, document) = client.json(command);
        expect_refusal(&document["error"]);
        assert_eq!(exit_code, 4);
    }
    expect_refusal(&client.expect_exec_failure(&["true"]));
    expect_refusal(&client.succeed(&["sync", "list"])["unavailable_servers"][0]);

    assert_eq!(client.on_server(&state), before);
}

/// The `ssh` that connects to the jump host does not get our options, and would ask about the key
/// until the time limit.
#[test]
#[ignore = "needs tests/ssh/run.sh"]
fn never_ask_about_the_key_of_a_jump_host() {
    let client = Client::with_data_root("jump").with_settings(
        "LogLevel INFO\n\
         Match originalhost devbox\nProxyJump tester@jump\n\
         Match originalhost jump\nHostKeyAlias unknown\nMatch all\n"
            .to_owned(),
    );

    let started = Instant::now();
    let document = client.succeed(&["sync", "list"]);
    let message = document["unavailable_servers"][0]["message"].to_string();
    assert!(
        message.contains("Host key verification failed"),
        "{message}"
    );
    assert!(started.elapsed() < Duration::from_secs(10), "{message}");
}

/// Without the check, the daemon would wait 15 seconds after the failure.
#[test]
#[ignore = "needs tests/ssh/run.sh"]
fn work_again_after_a_check_that_reaches_the_server() {
    let is_available = |client: &Client| {
        let document = client.succeed(&["sync", "list"]);
        document["unavailable_servers"] == serde_json::json!([])
    };

    let client = Client::with_data_root("again").with_known_hosts("");
    assert!(!is_available(&client));

    fs::copy(keys().join("known_hosts"), &client.known_hosts).unwrap();
    assert!(!is_available(&client));

    client.succeed(&["server", "check", "devbox"]);
    assert!(is_available(&client));
}

/// The server waits 20 seconds for the lock on the data root, and then gives up.
#[test]
#[ignore = "needs tests/ssh/run.sh"]
fn leave_the_data_root_when_the_user_removes_the_server() {
    let first = Client::with_data_root("removed");
    first.succeed(&["sync", "list"]);
    first.succeed(&["server", "remove", "devbox"]);

    let next = Client::with_data_root("removed");
    let document = next.succeed(&["sync", "list"]);
    assert_eq!(document["unavailable_servers"], serde_json::json!([]));
}

#[test]
#[ignore = "needs tests/ssh/run.sh"]
fn can_be_created_again_after_the_data_root_was_deleted() {
    let client = Client::with_data_root("deleted");
    assert_eq!(client.create().0, 0);

    client.on_server(&format!("rm -r ~/deleted-{OS}"));
    let (exit_code, document) = client.create();
    assert_eq!(exit_code, 0, "{document:#}");
    client.on_server(&format!("test -d ~/deleted-{OS}/my-project"));
}

/// A container running as `root` can leave root-owned files behind. The error names their directory,
/// because the user cannot modify it.
#[cfg(unix)]
#[test]
#[ignore = "needs tests/ssh/run.sh"]
fn say_what_to_delete_by_hand_when_it_belongs_to_another_user() {
    for (name, command) in [
        ("foreign", "yonder"),
        ("bare-foreign", "yonder-without-sandbox"),
    ] {
        let client = Client::with_remote_command(name, command);
        assert_eq!(client.create().0, 0);
        let foreign = format!("/home/tester/{name}-{OS}/my-project/cache/foreign");
        fs::create_dir_all(&foreign).unwrap();
        fs::write(format!("{foreign}/file"), "").unwrap();

        let delete = ["sync", "delete", "my-project", "--yes"];
        let (_, document) = client.json(&delete);
        let message = document["error"]["message"].to_string();
        assert!(message.contains("`my-project/cache/foreign`"), "{message}");
        assert!(message.contains("from the data root manually"), "{message}");

        fs::remove_dir_all(&foreign).unwrap();
        fs::remove_dir_all(Path::new(&foreign).parent().unwrap()).unwrap();
        client.expect_deletion();
    }
}

/// Tests of mounts inside a sync's directory. Only `root` can mount, which is how the container runs
/// these tests.
#[cfg(unix)]
mod mounts {
    use super::*;

    fn succeed(program: &str, arguments: &[&str]) {
        let output = Command::new(program).args(arguments).output().unwrap();
        assert!(output.status.success(), "{output:?}");
    }

    /// Checks that a deletion stops before it changes anything, and works after the unmount.
    /// `options` leads to what is mounted.
    #[track_caller]
    fn expect_untouched(client: &Client, home: &str, options: &[&str], place: &str, kept: &str) {
        assert_eq!(client.create().0, 0);
        client.on_server(&format!(
            "cd {home}/my-project && mkdir -p a z/directory && touch a/file z/file"
        ));

        let mount_point = format!("{home}/my-project{place}");
        succeed("mount", &[options, &[&*mount_point]].concat());
        succeed("touch", &[kept]);

        let delete = ["sync", "delete", "my-project", "--yes"];
        let (_, document) = client.json(&delete);
        let is_kept = Path::new(kept).exists();
        let is_unchanged = place.is_empty() || Path::new(home).join("my-project/a/file").exists();
        succeed("umount", &[&mount_point]);

        let message = document["error"]["message"].to_string();
        assert!(is_kept, "the mounted files are gone: {message}");
        let named = format!("`my-project{place}` is a mount point");
        assert!(message.contains(&named), "{message}");
        assert!(message.contains("Unmount it"), "{message}");
        assert!(is_unchanged, "something was deleted: {message}");

        client.expect_deletion();
    }

    #[track_caller]
    fn expect_untouched_mounts(name: &str, command: &str) {
        let client = Client::with_remote_command(name, command);
        let home = format!("/home/tester/{name}-{OS}");
        let outside = format!("/home/tester/{name}-outside");
        client.on_server(&format!("mkdir {outside} && touch {outside}/file"));
        let file = format!("{outside}/file");

        let mounted = format!("{home}/my-project/z/directory/file");
        let tmpfs = ["-t", "tmpfs", "-o", "mode=0777", "tmpfs"];
        expect_untouched(&client, &home, &tmpfs, "/z/directory", &mounted);

        // A bind mount from the same file system has the same device number.
        let bind = ["--bind", &outside];
        expect_untouched(&client, &home, &bind, "/z/directory", &file);
        expect_untouched(&client, &home, &bind, "", &file);
        expect_untouched(&client, &home, &["--bind", &file], "/z/file", &file);
    }

    #[test]
    #[ignore = "needs tests/ssh/run.sh"]
    fn are_never_entered_in_the_sandbox() {
        expect_untouched_mounts("mounts", "yonder");
    }

    #[test]
    #[ignore = "needs tests/ssh/run.sh"]
    fn are_never_entered_without_a_sandbox() {
        expect_untouched_mounts("bare-mounts", "yonder-without-sandbox");
    }
}
