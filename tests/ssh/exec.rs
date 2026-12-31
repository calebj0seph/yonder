//! Tests that run programs with `yonder exec`.

use std::{
    env::consts::OS,
    io::{BufRead, BufReader},
    process::{Child, ChildStdout, Stdio},
};

use super::*;

const EXEC: [&str; 4] = ["exec", "my-project", "--server", "devbox"];

/// Returns a client with a sync `my-project`, whose data root is `~/<name>-<OS>`.
fn client(name: &str) -> Client {
    with_sync(Client::with_data_root(name))
}

fn with_sync(client: Client) -> Client {
    let (exit_code, document) = client.create();
    assert_eq!(exit_code, 0, "{document:#}");
    client
}

impl Client {
    fn exec(&self, command: &[&str]) -> Output {
        self.run(&[&EXEC[..], &["--"], command].concat())
    }

    /// Sends a script to the standard input of `yonder exec`.
    fn exec_script(&self, script: &str) -> Output {
        let mut child = self
            .command(&EXEC)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();

        let mut stdin = child.stdin.take().unwrap();
        stdin.write_all(script.as_bytes()).unwrap();
        drop(stdin);

        child.wait_with_output().unwrap()
    }

    /// Runs a command expected to fail inside Yonder (exit code 255) and returns its JSON error.
    #[track_caller]
    pub fn expect_exec_failure(&self, command: &[&str]) -> Value {
        let output = self.run(&[&EXEC[..], &["--json", "--"], command].concat());
        assert_eq!(output.stdout, b"");
        exec_error(&output)
    }

    /// Runs a script that prints a line with this number of process IDs and does not end by itself.
    #[track_caller]
    fn start(&self, id_count: usize, script: &str) -> Running {
        let arguments = [&EXEC[..], &["--json", script]].concat();
        let mut child = self
            .command(&arguments)
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();

        let mut output = BufReader::new(child.stdout.take().unwrap());
        let mut ids = String::new();
        output.read_line(&mut ids).unwrap();
        // Without a program, the output ends at once.
        assert_eq!(ids.split_whitespace().count(), id_count, "{ids}");

        Running {
            child,
            output,
            ids: ids.trim().to_owned(),
        }
    }

    /// Checks on the server that processes end within this number of seconds.
    #[track_caller]
    fn expect_gone(&self, ids: &str, seconds: u32) {
        self.on_server(&format!(
            "timeout {seconds} sh -c 'for id in {ids}; do \
             while grep -qs \"^State:.[^ZX]\" /proc/$id/status; do sleep 0.05; done; done'"
        ));
    }
}

/// A `yonder exec` whose program has printed its process IDs.
struct Running {
    child: Child,
    output: BufReader<ChildStdout>,
    ids: String,
}

impl Running {
    /// Waits for the end of `yonder exec`, which the test has caused on the other side.
    fn wait(mut self) -> (String, Output) {
        let mut rest = String::new();
        self.output.read_to_string(&mut rest).unwrap();
        (rest, self.child.wait_with_output().unwrap())
    }
}

#[track_caller]
fn exec_error(output: &Output) -> Value {
    assert_eq!(output.status.code(), Some(255), "{output:?}");

    let errors = String::from_utf8(output.stderr.clone()).unwrap();
    let last = errors.lines().last().unwrap();
    let document: Value = serde_json::from_str(last).unwrap();
    assert_eq!(document["schema"], 1);

    document["error"].clone()
}

/// Ignores `SIGTERM`, and has a child in a group of its own and one in the background.
const STUBBORN: &str = r#"trap "" TERM; timeout 1000 sleep 1000 & a=$!; sleep 1000 >/dev/null 2>&1 &
    echo $$ $a $!; while :; do sleep 1; done"#;

mod run {
    use super::*;

    #[test]
    #[ignore = "needs tests/ssh/run.sh"]
    fn has_the_latest_files() {
        let client = client("exec-files");
        let file = client.directory.path().join("my-project/file");
        for content in ["first", "second"] {
            fs::write(&file, content).unwrap();
            let output = client.exec(&["sh", "-c", "cat file; echo errors >&2; exit 42"]);
            assert_eq!(output.stdout, content.as_bytes());
            assert_eq!(output.stderr, b"errors\n");
            assert_eq!(output.status.code(), Some(42));
        }

        let output = client.exec(&["pwd"]);
        let directory = format!("/home/tester/exec-files-{OS}/my-project\n");
        assert_eq!(String::from_utf8(output.stdout).unwrap(), directory);
    }

    /// The scripts of the server set another login shell.
    #[test]
    #[ignore = "needs tests/ssh/run.sh"]
    fn does_the_same_as_a_script_on_the_server() {
        let script = r#"cd web && echo "it's $PWD"
            for name in 'a b' "$HOME" '*' '\'; do
                printf '%s\n' "$name" | sed 's/$/ $/'
            done
            cat; ps -o args= -p $$ | head -1 | sed 's/ .*//; s/.*\///' >&2; (exit 7)"#;

        // A login shell would have a minus sign before its name.
        for (name, shell) in [
            ("yonder", "bash\n"),
            ("yonder-with-zsh", "zsh\n"),
            ("yonder-with-dash", "dash\n"),
        ] {
            let client = with_sync(Client::with_remote_command(
                &format!("exec-in-{name}"),
                name,
            ));
            fs::create_dir(client.directory.path().join("my-project/web")).unwrap();

            let directory = format!("/home/tester/exec-in-{name}-{OS}/my-project/web");
            let home = "/home/tester";
            let expected = format!("it's {directory}\na b $\n{home} $\n* $\n\\ $\n");

            for script in [script.to_owned(), script.replace('\n', "\r\n")] {
                let output = client.exec_script(&script);
                let printed = String::from_utf8(output.stdout).unwrap();
                assert_eq!(printed, expected, "{name}");
                assert_eq!(String::from_utf8(output.stderr).unwrap(), shell, "{name}");
                assert_eq!(output.status.code(), Some(7), "{name}");
            }

            expect_exact_arguments(&client);
        }
    }

    #[track_caller]
    fn expect_exact_arguments(client: &Client) {
        let arguments = [
            "", " ", "a b", "'", "\"", "a\\", "\\\"", "*", "$HOME", "`id`", "%PATH%", "a\nb",
            "--json", "--", "é😀", ";",
        ];

        let show = client.directory.path().join("my-project/show");
        fs::write(show, r#"printf '%s\0' "$@""#).unwrap();

        // No shell has a builtin with the name of this one.
        let output = client.exec(&[&["sh", "show"], &arguments[..]].concat());
        let expected = arguments.map(|argument| format!("{argument}\0")).concat();
        assert_eq!(String::from_utf8(output.stdout).unwrap(), expected);
    }

    #[test]
    #[ignore = "needs tests/ssh/run.sh"]
    fn has_the_exit_code_of_a_shell() {
        let client = client("exec-codes");
        for (command, expected) in [
            ("exit 3", 3),
            ("set -e; exit 0", 0),
            ("kill -TERM $$", 128 + 15),
            ("sh -c 'kill -9 $$'", 128 + 9),
            ("no-such-program", 127),
            ("echo >script; ./script", 126),
        ] {
            let output = client.run(&[&EXEC[..], &[command]].concat());
            assert_eq!(output.stdout, b"", "{command}");
            assert_eq!(
                output.status.code(),
                Some(expected),
                "{command}: {output:?}"
            );
        }
    }

    /// The next program in a pipeline can stop reading, as `head` does.
    #[test]
    #[ignore = "needs tests/ssh/run.sh"]
    fn ends_like_a_program_in_a_pipeline_when_nobody_reads_the_output() {
        let client = client("exec-no-reader");
        let running = client.start(1, "echo $$; exec yes");
        drop(running.output);
        let output = running.child.wait_with_output().unwrap();
        assert_eq!(output.status.code(), Some(141), "{output:?}");
    }

    #[test]
    #[ignore = "needs tests/ssh/run.sh"]
    fn passes_on_large_input_and_output() {
        let client = client("exec-large");
        let mut sent = vec![0; 8 * 1024 * 1024];
        getrandom::fill(&mut sent).unwrap();

        let mut child = client
            .command(&[&EXEC[..], &["--stdin", "--", "tee", "/dev/stderr"]].concat())
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();

        let mut stdin = child.stdin.take().unwrap();
        let output = thread::scope(|scope| {
            scope.spawn(|| {
                stdin.write_all(&sent).unwrap();
                drop(stdin);
            });
            child.wait_with_output().unwrap()
        });

        assert_eq!(output.status.code(), Some(0));
        assert!(output.stdout == sent, "the output differs");
        assert!(output.stderr == sent, "the errors differ");
    }

    #[cfg(unix)]
    #[test]
    #[ignore = "needs tests/ssh/run.sh"]
    fn leaves_the_input_of_its_caller_alone() {
        let client = client("exec-loop");
        let directory = client.directory.path();
        fs::write(directory.join("list"), "a\nb\nc\n").unwrap();

        let script =
            r#"while read x; do "$0" exec my-project --server devbox "cat; echo $x"; done"#;
        let output = Command::new("sh")
            .args(["-c", script, env!("CARGO_BIN_EXE_yonder")])
            .stdin(fs::File::open(directory.join("list")).unwrap())
            .envs(client.environment())
            .output()
            .unwrap();
        assert_eq!(output.stdout, b"a\nb\nc\n", "{output:?}");
    }

    #[test]
    #[ignore = "needs tests/ssh/run.sh"]
    fn returns_while_a_background_process_goes_on() {
        let client = client("exec-background");
        let output = client.exec(&["sh", "-c", "sleep 1000 >log 2>&1 & echo $!"]);
        assert_eq!(output.status.code(), Some(0));

        let id = String::from_utf8(output.stdout).unwrap();
        // This fails if the process has gone.
        client.on_server(&format!("kill {id}"));
    }

    /// The daemon copies changes by itself while the program runs.
    #[test]
    #[ignore = "needs tests/ssh/run.sh"]
    fn sees_later_changes_and_keeps_its_own_files() {
        let client = client("exec-watched");
        client.succeed(&["sync", "start", "my-project"]);
        let file = client.directory.path().join("my-project/file");
        fs::write(&file, "first").unwrap();

        let script = r#"echo theirs >output; mkdir made; echo theirs >made/output; echo $$
            for i in $(seq 600); do
                [ "$(cat file)" = second ] && break; echo more >>output; sleep 0.05
            done; cat file; echo
            head -1 output; cat made/output"#;
        let running = client.start(1, script);

        fs::write(&file, "second").unwrap();
        let (rest, output) = running.wait();
        assert_eq!(rest, "second\ntheirs\ntheirs\n");
        assert_eq!(output.status.code(), Some(0));

        client.succeed(&["flush", "my-project"]);
        let left = client.on_server(&format!("ls ~/exec-watched-{OS}/my-project"));
        assert_eq!(left, "file\nmade\noutput\n");
    }

    /// The help of `yonder serve` describes such a script.
    #[test]
    #[ignore = "needs tests/ssh/run.sh"]
    fn works_through_a_script_that_turns_off_the_sandbox() {
        let client = Client::with_remote_command("exec-script", "yonder-without-sandbox");
        let output = with_sync(client).exec(&["echo", "content"]);
        assert_eq!(output.stdout, b"content\n", "{output:?}");
    }
}

mod failure {
    use super::*;

    #[test]
    #[ignore = "needs tests/ssh/run.sh"]
    fn says_that_nothing_has_run_when_the_daemon_stops_during_the_login() {
        let client = Client::with_remote_command("exec-login", "yonder-silent-helper");
        let client = with_sync(client);

        let program = ["--json", "--", "touch", "started"];
        let child = client
            .command(&[&EXEC[..], &program].concat())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();

        client.on_server(&format!(
            "timeout 10 sh -c 'while [ ! -e ~/exec-login-{OS}/login ]; do sleep 0.05; done'"
        ));
        client.succeed(&["daemon", "stop"]);

        let error = exec_error(&child.wait_with_output().unwrap());
        assert_eq!(error["code"], "daemon-stopped", "{error:#}");
        let hint = error["hint"].as_str().unwrap();
        assert!(hint.contains("Nothing has run"), "{hint}");
    }

    /// The new directory can even get the inode of the old one.
    #[test]
    #[ignore = "needs tests/ssh/run.sh"]
    fn reports_a_directory_that_was_replaced_since_the_flush() {
        for (name, replace) in [
            ("exec-moved-away", "mv my-project away && mkdir my-project"),
            ("exec-deleted", "rm -r my-project && mkdir my-project"),
        ] {
            let client = with_sync(Client::with_remote_command(name, "yonder-late-helper"));
            let file = client.directory.path().join("my-project/file");
            fs::write(file, "content").unwrap();

            let program = ["--json", "--", "ls", "-a"];
            let child = client
                .command(&[&EXEC[..], &program].concat())
                .stdout(Stdio::piped())
                .stderr(Stdio::piped())
                .spawn()
                .unwrap();

            // The flush ends a moment after the file is there.
            client.on_server(&format!(
                "cd ~/{name}-{OS} && timeout 10 sh -c \
                 'until [ -e my-project/file ] && ls login-*; do sleep 0.05; done' && sleep 1 && \
                 {replace} && touch go"
            ));

            let output = child.wait_with_output().unwrap();
            assert_eq!(output.stdout, b"", "{name}");
            let error = exec_error(&output);
            assert_eq!(error["code"], "server-changed", "{error:#}");
        }
    }

    /// Every helper login is ready and every client command has already been killed when the daemon
    /// resumes.
    #[cfg(unix)]
    #[test]
    #[ignore = "needs tests/ssh/run.sh"]
    fn starts_nothing_for_commands_that_were_killed_while_the_daemon_was_suspended() {
        let client = Client::with_remote_command("exec-killed", "yonder-late-helper");
        let client = with_sync(client);
        let root = format!("~/exec-killed-{OS}");

        let commands = ["1", "2", "3", "4"].map(|number| {
            let program = ["--", "touch", number];
            client
                .command(&[&EXEC[..], &program].concat())
                .stderr(Stdio::null())
                .spawn()
                .unwrap()
        });
        client.on_server(&format!(
            "timeout 10 sh -c 'while [ $(ls {root}/login-* | wc -l) != 4 ]; do sleep 0.05; done'"
        ));

        let id = client.succeed(&["daemon", "status"])["process_id"].to_string();
        let signal = |signal| {
            let sent = Command::new("kill").args(["-s", signal, &id]).status();
            assert!(sent.unwrap().success());
        };

        signal("STOP");
        client.on_server(&format!("touch {root}/go; sleep 1"));
        for mut command in commands {
            command.kill().unwrap();
            command.wait().unwrap();
        }

        signal("CONT");
        client.on_server(
            "timeout 10 sh -c 'while pgrep -f \"[e]xec-helper.*exec-killed\"; do sleep 0.05; done'",
        );

        // The helper creates `.yonder/program-locks` right before starting a command, even if the command would
        // exit before creating a file.
        let programs =
            format!("ls -d {root}/.yonder/program-locks {root}/my-project/* 2>/dev/null || true");
        assert_eq!(client.on_server(&programs), "");
    }

    #[test]
    #[ignore = "needs tests/ssh/run.sh"]
    fn reports_a_login_with_a_forced_command() {
        let client = Client::new();
        let login = format!("keyed-{OS}@devbox");
        let (exit_code, document) = client.add(&login, &["--root", "~/forced"]);
        assert_eq!(exit_code, 0, "{document:#}");

        fs::create_dir(client.directory.path().join("my-project")).unwrap();
        let client = with_sync(client);
        client.succeed(&["flush", "my-project"]);

        let error = client.expect_exec_failure(&["touch", "started"]);
        assert_eq!(error["code"], "exec-unavailable", "{error:#}");
        let hint = error["hint"].as_str().unwrap();
        assert!(hint.contains("SSH login with shell access"), "{hint}");
    }

    /// Changes the SSH configuration, which the daemon does not notice while its connection stays open.
    fn lead_to(client: &mut Client, user: &str) {
        client.settings = format!("User {user}\n");
        client.write_ssh_config();
    }

    #[test]
    #[ignore = "needs tests/ssh/run.sh"]
    fn reports_a_login_that_reaches_another_machine_than_the_flush() {
        let mut client = Client::new();
        lead_to(&mut client, "tester");
        let root = format!("~/exec-moved-{OS}");
        let (exit_code, document) = client.add("devbox", &["--root", &root]);
        assert_eq!(exit_code, 0, "{document:#}");

        let directory = client.directory.path().join("my-project");
        fs::create_dir(&directory).unwrap();
        fs::write(directory.join("file"), "old").unwrap();
        let mut client = with_sync(client);

        // The other machine gets a copy too.
        lead_to(&mut client, "twin");
        client.succeed(&["daemon", "stop"]);
        let mut client = with_sync(client);
        client.succeed(&["flush", "my-project"]);

        lead_to(&mut client, "tester");
        client.succeed(&["daemon", "stop"]);
        fs::write(directory.join("file"), "new").unwrap();
        client.succeed(&["flush", "my-project"]);

        lead_to(&mut client, "twin");
        let error = client.expect_exec_failure(&["cat", "file"]);
        assert_eq!(error["code"], "server-changed", "{error:#}");

        // The daemon connects again, so the next flush reaches the other machine too.
        assert_eq!(client.exec(&["cat", "file"]).stdout, b"new");
    }

    /// The copied data root includes everything from the original, including `.yonder`.
    #[test]
    #[ignore = "needs tests/ssh/run.sh"]
    fn reports_a_data_root_that_has_become_a_copy_since_the_flush() {
        let client = Client::new();
        let root = format!("~/exec-link-{OS}");
        client.on_server(&format!(
            "mkdir --mode 0700 {root}-real && ln -s {root}-real {root}"
        ));

        let options = ["--root", &root, "--remote-command", "yonder-moving-root"];
        let (exit_code, document) = client.add("tester@devbox", &options);
        assert_eq!(exit_code, 0, "{document:#}");

        let directory = client.directory.path().join("my-project");
        fs::create_dir(&directory).unwrap();
        fs::write(directory.join("file"), "old").unwrap();
        let client = with_sync(client);
        client.succeed(&["flush", "my-project"]);
        client.on_server(&format!("cp --archive {root}-real {root}-copy"));

        fs::write(directory.join("file"), "new").unwrap();
        let error = client.expect_exec_failure(&["cat", "file"]);
        assert_eq!(error["code"], "server-changed", "{error:#}");
    }
}

/// Tests in which nobody can know whether the program has run.
mod unknown_outcome {
    use super::*;

    /// Starts a program that writes a file and does not end, and returns when the file is there. The daemon
    /// never learns that the program has started.
    fn start_unnoticed(name: &str) -> (Client, Child) {
        let client = Client::with_remote_command(name, "yonder-mute-helper");
        let client = with_sync(client);

        let program = ["--json", "--", "sh", "-c", "echo >started; exec sleep 1000"];
        let child = client
            .command(&[&EXEC[..], &program].concat())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();

        let file = format!("~/{name}-{OS}/my-project/started");
        client.on_server(&format!(
            "timeout 10 sh -c 'while [ ! -e {file} ]; do sleep 0.05; done'"
        ));

        (client, child)
    }

    #[track_caller]
    fn expect_unknown(child: Child) {
        let error = exec_error(&child.wait_with_output().unwrap());
        assert_eq!(error["code"], "exec-outcome-unknown", "{error:#}");
        let hint = error["hint"].as_str().unwrap();
        assert!(hint.contains("may have run"), "{hint}");
    }

    #[test]
    #[ignore = "needs tests/ssh/run.sh"]
    fn is_reported_when_the_daemon_stops_before_the_server_answers() {
        let (client, child) = start_unnoticed("exec-unnoticed");
        client.succeed(&["daemon", "stop"]);
        expect_unknown(child);
    }

    #[test]
    #[ignore = "needs tests/ssh/run.sh"]
    fn is_reported_when_the_server_never_answers() {
        let (_client, child) = start_unnoticed("exec-unanswered");
        expect_unknown(child);
    }
}

mod early_end {
    use super::*;

    #[test]
    #[ignore = "needs tests/ssh/run.sh"]
    fn puts_the_error_on_a_line_of_its_own() {
        let client = client("exec-line");
        let script = "printf partial >&2; echo $PPID; sleep 1000";
        let mut running = client.start(1, script);

        let mut errors = running.child.stderr.take().unwrap();
        errors.read_exact(&mut [0; "partial".len()]).unwrap();

        client.on_server(&format!("kill -9 {}", running.ids));
        let mut rest = String::new();
        errors.read_to_string(&mut rest).unwrap();
        assert!(rest.starts_with("\n{\"error\""), "{rest}");
        assert_eq!(running.wait().1.status.code(), Some(255));
    }

    /// `flock` simulates an unkillable process holding the sync's program lock.
    #[test]
    #[ignore = "needs tests/ssh/run.sh"]
    fn that_does_not_come_holds_up_a_deletion_until_it_does() {
        let client = client("exec-stuck");
        client.exec(&["true"]);
        let root = format!("~/exec-stuck-{OS}");
        client.on_server(&format!(
            "echo >{root}/my-project/file; \
             flock --shared {root}/.yonder/program-locks/* sh -c 'echo $PPID >{root}/holder; exec sleep 1000' \
             >/dev/null 2>&1 & timeout 60 sh -c 'until [ -s {root}/holder ]; do sleep 0.05; done'"
        ));

        let delete = ["sync", "delete", "my-project", "--yes"];
        let (exit_code, document) = client.json(&delete);
        assert_eq!(document["error"]["code"], "program-running", "{document:#}");
        assert_eq!(exit_code, 6);
        let left = client.on_server(&format!("ls {root}/my-project"));
        assert_eq!(left, "file\n");

        client.on_server(&format!("pkill -P $(cat {root}/holder)"));
        client.expect_deletion();
        assert_eq!(client.on_server(&format!("ls {root}")), "holder\n");
        assert_eq!(
            client.on_server(&format!("ls {root}/.yonder/program-locks")),
            ""
        );
    }

    /// A daemon that crashed cannot tell the next one which programs it has started.
    #[test]
    #[ignore = "needs tests/ssh/run.sh"]
    fn is_over_before_a_new_daemon_has_deleted_the_sync() {
        let client = client("exec-crash");
        let running = client.start(3, STUBBORN);

        let id = client.succeed(&["daemon", "status"])["process_id"].to_string();
        let (program, arguments) = if cfg!(windows) {
            ("taskkill", ["/F", "/PID", &id])
        } else {
            ("kill", ["-s", "KILL", &id])
        };
        let killed = Command::new(program).args(arguments).output().unwrap();
        assert!(killed.status.success(), "{killed:?}");

        client.succeed(&["sync", "delete", "my-project", "--yes"]);
        client.expect_gone(&running.ids, 1);
        running.wait();
    }

    #[test]
    #[ignore = "needs tests/ssh/run.sh"]
    fn ends_the_program_when_something_kills_the_command() {
        let client = client("exec-caller");
        let mut running = client.start(3, STUBBORN);

        running.child.kill().unwrap();
        client.expect_gone(&running.ids, 8);
        running.child.wait().unwrap();
    }

    /// The first `sleep` exits on `SIGTERM`. A shell that continued afterwards would run `touch next`.
    #[test]
    #[ignore = "needs tests/ssh/run.sh"]
    fn starts_nothing_more_of_a_script() {
        for name in ["yonder", "yonder-with-zsh", "yonder-with-dash"] {
            let client = with_sync(Client::with_remote_command(
                &format!("exec-next-{name}"),
                name,
            ));

            let script = "echo $$\nsleep 1000\ntouch next\nsleep 1000";
            let mut running = client.start(1, script);
            running.child.kill().unwrap();
            client.expect_gone(&running.ids, 4);
            running.child.wait().unwrap();

            let left = client.on_server(&format!("ls ~/exec-next-{name}-{OS}/my-project"));
            assert_eq!(left, "", "{name}");
        }
    }

    #[test]
    #[ignore = "needs tests/ssh/run.sh"]
    fn ends_the_program_when_something_kills_ssh() {
        let client = client("exec-ssh");
        let running = client.start(3, STUBBORN);

        signal_ssh(&client, "KILL");
        client.expect_gone(&running.ids, 8);

        let (_, output) = running.wait();
        assert_eq!(exec_error(&output)["code"], "exec-outcome-unknown");
    }

    /// Sends `signal` to the `ssh` process carrying `client`'s `exec-helper`.
    #[cfg(unix)]
    fn signal_ssh(client: &Client, signal: &str) {
        let pattern = format!("{}.*exec-helper", client.ssh_config().display());
        let arguments = [&format!("-{signal}"), "-f", &pattern];
        let status = Command::new("pkill").args(arguments).status().unwrap();
        assert!(status.success());
    }

    #[cfg(windows)]
    fn signal_ssh(client: &Client, _: &str) {
        let script = format!(
            "$ssh = Get-CimInstance Win32_Process -Filter \"Name = 'ssh.exe'\" | Where-Object \
             {{ $_.CommandLine.Contains('{}') -and $_.CommandLine.Contains('exec-helper') }}; \
             Stop-Process -Force -Id $ssh.ProcessId -ErrorAction Stop",
            client.ssh_config().display()
        );
        let arguments = ["-NoProfile", "-Command", &script];
        let output = Command::new("pwsh").args(arguments).output().unwrap();
        assert!(output.status.success(), "{output:?}");
    }

    /// A stopped `ssh` process simulates a blackholed network connection.
    #[cfg(unix)]
    #[test]
    #[ignore = "needs tests/ssh/run.sh"]
    fn ends_the_program_when_the_connection_falls_silent() {
        let client = client("exec-silent");
        let running = client.start(3, STUBBORN);

        signal_ssh(&client, "STOP");
        client.expect_gone(&running.ids, 21);

        let (_, output) = running.wait();
        assert_eq!(exec_error(&output)["code"], "exec-outcome-unknown");
    }

    #[test]
    #[ignore = "needs tests/ssh/run.sh"]
    fn ends_the_program_when_something_kills_the_helper() {
        let client = client("exec-helper");
        let running = client.start(4, &STUBBORN.replace("echo", "echo $PPID"));

        let (helper, _) = running.ids.split_once(' ').unwrap();
        client.on_server(&format!("kill -9 {helper}"));
        client.expect_gone(&running.ids, 20);

        let (_, output) = running.wait();
        assert_eq!(exec_error(&output)["code"], "exec-outcome-unknown");
    }

    #[test]
    #[ignore = "needs tests/ssh/run.sh"]
    fn ends_the_program_when_the_daemon_stops() {
        let client = client("exec-daemon");
        let running = client.start(3, STUBBORN);

        client.succeed(&["daemon", "stop"]);
        client.expect_gone(&running.ids, 8);

        let (_, output) = running.wait();
        assert_eq!(exec_error(&output)["code"], "exec-outcome-unknown");
    }

    #[test]
    #[ignore = "needs tests/ssh/run.sh"]
    fn ends_the_program_before_it_deletes_the_sync() {
        let client = client("exec-delete");
        let running = client.start(3, STUBBORN);

        client.succeed(&["sync", "delete", "my-project", "--yes"]);
        client.expect_gone(&running.ids, 1);
        assert_eq!(client.on_server(&format!("ls ~/exec-delete-{OS}")), "");

        let (_, output) = running.wait();
        assert_eq!(exec_error(&output)["code"], "sync-deleted");
    }
}

mod ready_connections {
    use super::*;

    /// Returns a client that keeps connections ready.
    fn client_with(name: &str, exec_ready: usize) -> Client {
        let client = client(name);

        let path = client.directory.path().join("yonder/config.toml");
        let mut config = fs::read_to_string(&path).unwrap();
        config += &format!("exec_ready = {exec_ready}\n");
        fs::write(path, config).unwrap();

        client
    }

    /// Waits until `count` ready connections are active and returns their server process IDs (two per
    /// connection: guard and helper).
    fn waiting(client: &Client, name: &str, count: usize) -> Vec<String> {
        let script = format!(
            "for process in /proc/[0-9]*; do tr '\\0' ' ' < $process/cmdline 2>/dev/null | \
             grep -q '^[^ ]*yonder [e]xec-helper .*/{name}-{OS} ' && echo ${{process#/proc/}}; done; true"
        );

        for _ in 0..200 {
            let found = client.on_server(&script);
            let ids: Vec<_> = found.lines().map(str::to_owned).collect();
            if ids.len() == 2 * count {
                return ids;
            }
            thread::sleep(Duration::from_millis(50));
        }

        panic!("there are not {count} ready connections");
    }

    #[test]
    #[ignore = "needs tests/ssh/run.sh"]
    fn run_the_next_program_without_another_login() {
        let client = client_with("exec-ready", 2);
        assert_eq!(client.exec(&["true"]).status.code(), Some(0));
        let ready = waiting(&client, "exec-ready", 2);
        // One for the check of the server, one for the sync, and three for programs.
        assert_eq!(client.connection_count(), 5);

        let output = client.exec(&["sh", "-c", "echo $PPID; cat file; exit 3"]);
        assert_eq!(output.status.code(), Some(3));
        let printed = String::from_utf8(output.stdout).unwrap();
        let helper = printed.lines().next().unwrap().to_owned();
        assert!(ready.contains(&helper), "{helper} in {ready:?}");

        let left = waiting(&client, "exec-ready", 2);
        assert!(!left.contains(&helper));
        assert_eq!(client.connection_count(), 6);
    }

    /// An unwaited `ssh` child would remain as a zombie in `/proc`.
    #[cfg(target_os = "linux")]
    #[test]
    #[ignore = "needs tests/ssh/run.sh"]
    fn leave_no_process_when_the_server_ends_them() {
        let client = client_with("exec-ready-ended", 2);
        assert_eq!(client.exec(&["true"]).status.code(), Some(0));
        let ready = waiting(&client, "exec-ready-ended", 2);

        let config = client.ssh_config();
        let is_ours = |id: &String| {
            let command = fs::read(format!("/proc/{id}/cmdline")).unwrap_or_default();
            String::from_utf8_lossy(&command).contains(config.to_str().unwrap())
        };

        // One for the sync, and the two that wait.
        let ours: Vec<_> = fs::read_dir("/proc")
            .unwrap()
            .flatten()
            .map(|process| process.file_name().into_string().unwrap())
            .filter(is_ours)
            .collect();
        assert_eq!(ours.len(), 3);

        client.on_server(&format!("kill -9 {}", ready.join(" ")));
        for _ in 0..100 {
            let is_left = |id: &&String| fs::exists(format!("/proc/{id}")).unwrap();
            if ours.iter().filter(is_left).count() == 1 {
                return;
            }
            thread::sleep(Duration::from_millis(50));
        }

        panic!("an `ssh` is left");
    }

    #[test]
    #[ignore = "needs tests/ssh/run.sh"]
    fn end_with_the_daemon() {
        let client = client_with("exec-ready-end", 2);
        assert_eq!(client.exec(&["true"]).status.code(), Some(0));
        let ready = waiting(&client, "exec-ready-end", 2);

        let started = std::time::Instant::now();
        client.succeed(&["daemon", "stop"]);
        assert!(started.elapsed() < Duration::from_secs(5));
        client.expect_gone(&ready.join(" "), 2);

        // The path of the configuration belongs to this test alone.
        #[cfg(unix)]
        {
            let is_ours = |process: fs::DirEntry| {
                let command = fs::read(process.path().join("cmdline")).unwrap_or_default();
                let config = client.ssh_config();
                String::from_utf8_lossy(&command).contains(config.to_str().unwrap())
            };

            let processes = fs::read_dir("/proc").unwrap();
            assert!(!processes.flatten().any(is_ours), "an `ssh` is left");
        }
    }
}

/// Windows can send Ctrl+C only to every program in a console.
#[cfg(unix)]
mod interrupt {
    use super::*;

    impl Running {
        fn interrupt(&self) {
            let id = self.child.id().to_string();
            let status = Command::new("kill").args(["-INT", &id]).status().unwrap();
            assert!(status.success());
        }
    }

    #[test]
    #[ignore = "needs tests/ssh/run.sh"]
    fn reaches_the_program() {
        let client = client("exec-interrupt");
        let script = "trap 'echo last; exit 42' INT; echo $$; while :; do sleep 0.05; done";
        let running = client.start(1, script);

        running.interrupt();
        let (rest, output) = running.wait();
        assert_eq!(rest, "last\n");
        assert_eq!(output.status.code(), Some(42));
    }

    /// As in a terminal, the shell stops the script when `SIGINT` terminates the foreground command.
    #[test]
    #[ignore = "needs tests/ssh/run.sh"]
    fn ends_a_script_with_its_program() {
        let client = client("exec-interrupt-script");
        let running = client.start(1, "echo $$\nsleep 1000\necho next");

        running.interrupt();
        let (rest, output) = running.wait();
        assert_eq!(rest, "");
        assert_eq!(output.status.code(), Some(130));
    }

    #[test]
    #[ignore = "needs tests/ssh/run.sh"]
    fn ends_the_command_the_second_time() {
        let client = client("exec-interrupts");
        let script = "trap 'echo ignored' INT; echo $$; while :; do sleep 0.05; done";
        let mut running = client.start(1, script);

        running.interrupt();
        let mut line = String::new();
        running.output.read_line(&mut line).unwrap();
        assert_eq!(line, "ignored\n");

        running.interrupt();
        client.expect_gone(&running.ids, 2);

        let (_, output) = running.wait();
        assert_eq!(output.status.code(), Some(130));
    }
}
