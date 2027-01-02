//! Tests of the daemon as a real process. Each test has its own state directory, and stops its
//! daemon at the end, even when it fails.

use std::{
    fs,
    io::{self, BufRead, BufReader},
    path::{Path, PathBuf},
    process::{Child, Command, Output, Stdio},
    sync::mpsc,
    thread,
    time::{Duration, Instant},
};

use serde_json::Value;
use tempfile::TempDir;

#[path = "daemon/sync.rs"]
mod sync;
#[cfg(windows)]
#[path = "daemon/windows.rs"]
mod windows;

/// Isolated user environment with its own state directory and configuration.
struct User(TempDir);

impl User {
    fn new() -> Self {
        Self(tempfile::tempdir().unwrap())
    }

    fn state_directory(&self) -> PathBuf {
        self.0.path().join("yonder")
    }

    fn command_of(&self, program: &Path) -> Command {
        let mut command = Command::new(program);
        command
            .env("APPDATA", self.0.path().join("config"))
            .env("LOCALAPPDATA", self.0.path())
            .env("XDG_CONFIG_HOME", self.0.path().join("config"))
            .env("XDG_STATE_HOME", self.0.path());
        command
    }

    fn command(&self, arguments: &[&str]) -> Command {
        let mut command = self.command_of(env!("CARGO_BIN_EXE_yonder").as_ref());
        command.arg("daemon").args(arguments);
        command
    }

    /// Writes a configuration with a server called `devbox`, which Yonder reaches with the program `ssh`.
    fn configure_server(&self, ssh: &str) {
        let config = format!(
            "ssh = '{ssh}'\n\
             [servers.devbox]\ndestination = \"devbox\"\nroot = \"/srv/yonder\"\n"
        );

        let directory = self.0.path().join("config/yonder");
        fs::create_dir_all(&directory).unwrap();
        fs::write(directory.join("config.toml"), config).unwrap();
    }

    fn log(&self) -> String {
        fs::read_to_string(self.state_directory().join("daemon.log")).unwrap_or_default()
    }

    /// Runs `yonder daemon <argument> --json`, and returns the exit code and the JSON document.
    fn run(&self, argument: &str) -> (i32, Value) {
        result(&self.command(&[argument, "--json"]).output().unwrap())
    }

    /// Runs a command that starts the daemon, and returns the daemon's process ID.
    #[track_caller]
    fn start(&self, argument: &str) -> u64 {
        process_id(&self.run(argument))
    }
}

impl Drop for User {
    fn drop(&mut self) {
        let output = self.command(&["stop"]).output();
        if output.is_ok_and(|output| output.status.success()) {
            // On Windows, an exiting process can briefly hold its state directory open.
            for _ in 0..200 {
                if fs::remove_dir_all(self.0.path()).is_ok() {
                    break;
                }
                thread::sleep(Duration::from_millis(10));
            }
            return;
        }

        // The daemon did not stop cleanly, so kill the process ID recorded in its log.
        let log = self.log();
        let started = log
            .lines()
            .rev()
            .find_map(|line| line.split_once(" as process "));
        if let Some(id) = started.and_then(|(_, id)| id.parse().ok()) {
            kill(id);
        }
    }
}

fn result(output: &Output) -> (i32, Value) {
    let document = serde_json::from_slice(&output.stdout)
        .unwrap_or_else(|error| panic!("{error} in {output:?}"));
    (output.status.code().unwrap(), document)
}

#[track_caller]
fn process_id((exit_code, document): &(i32, Value)) -> u64 {
    assert_eq!(*exit_code, 0, "{document}");
    document["process_id"].as_u64().unwrap()
}

fn kill(process_id: u64) {
    let id = process_id.to_string();
    let mut command = if cfg!(windows) {
        let mut command = Command::new("taskkill");
        command.args(["/F", "/PID", &id]);
        command
    } else {
        let mut command = Command::new("sh");

        // The daemon is not a direct child process, so poll until it exits.
        let script = if cfg!(target_os = "macos") {
            "kill -9 $0; while kill -0 $0; do :; done"
        } else {
            "kill -9 $0; while grep -q '^State:[^Z]*$' /proc/$0/status; do :; done"
        };
        command.args(["-c", script, &id]).stderr(Stdio::null());
        command
    };

    command.output().unwrap();
}

/// Starts a command that runs until `ssh` gives up, which is a script here that only waits. The daemon is
/// running when this returns.
fn start_command_that_keeps_running(user: &User) -> Child {
    let (name, script) = if cfg!(windows) {
        (
            "ssh.cmd",
            "@echo off\r\ntype nul > \"%~f0.started\"\r\nping -n 20 127.0.0.1 > nul\r\n",
        )
    } else {
        ("ssh", "#!/bin/sh\n: > \"$0.started\"\nexec sleep 20\n")
    };
    let ssh = user.0.path().join(name);
    fs::write(&ssh, script).unwrap();
    #[cfg(unix)]
    fs::set_permissions(&ssh, std::os::unix::fs::PermissionsExt::from_mode(0o755)).unwrap();

    let ssh = ssh.to_str().unwrap();
    user.configure_server(ssh);

    let command = user
        .command_of(env!("CARGO_BIN_EXE_yonder").as_ref())
        .args(["sync", "list"])
        .stdout(Stdio::null())
        .spawn()
        .unwrap();

    let started = PathBuf::from(format!("{ssh}.started"));
    let deadline = Instant::now() + Duration::from_secs(10);
    while !started.exists() {
        assert!(
            Instant::now() < deadline,
            "the command has not started `ssh`"
        );
        thread::sleep(Duration::from_millis(10));
    }

    command
}

#[cfg(unix)]
fn parent(process_id: u32) -> u32 {
    let mut command = Command::new("sh");
    let script = if cfg!(target_os = "macos") {
        "ps -o ppid= -p $0"
    } else {
        "sed -n 's/^PPid:\\s*//p' /proc/$0/status"
    };
    let output = command
        .args(["-c", script, &process_id.to_string()])
        .output()
        .unwrap();
    String::from_utf8(output.stdout)
        .unwrap()
        .trim()
        .parse()
        .unwrap()
}

/// Returns a link to the user's directory whose path is too long for a socket.
#[cfg(unix)]
fn long_link(user: &User) -> PathBuf {
    let link = user.0.path().join("x".repeat(100));
    std::os::unix::fs::symlink(user.0.path(), &link).unwrap();
    link
}

mod start {
    use super::*;

    /// The launcher rejects an overlong Unix socket path before starting the daemon.
    #[cfg(unix)]
    #[test]
    fn says_that_a_path_is_too_long_for_a_socket() {
        let user = User::new();
        let mut command = user.command(&["start", "--json"]);
        command.env("XDG_STATE_HOME", long_link(&user));
        let (_, document) = result(&command.output().unwrap());

        assert_eq!(document["error"]["code"], "daemon-start-failed");
        let message = document["error"]["message"].as_str().unwrap();
        assert!(message.contains("xxx"), "{message}");
        assert!(message.contains("XDG_STATE_HOME"), "{message}");
    }

    /// The daemon has its socket at the short path.
    #[cfg(unix)]
    #[test]
    fn leaves_a_daemon_that_is_found_through_a_long_path_too() {
        let user = User::new();
        let id = user.start("start");
        let link = long_link(&user);

        let run = |argument: &str| {
            let mut command = user.command(&[argument, "--json"]);
            result(&command.env("XDG_STATE_HOME", &link).output().unwrap())
        };

        assert_eq!(process_id(&run("status")), id);
        assert_eq!(process_id(&run("start")), id);
        assert_eq!(run("stop").0, 0);
    }

    #[test]
    fn leaves_a_daemon_running() {
        let user = User::new();
        let id = user.start("start");
        assert_eq!(user.start("status"), id);
    }

    /// Some programs end a command together with all its descendants, for example after a time limit.
    #[test]
    fn leaves_a_daemon_running_that_is_no_descendant_of_the_command() {
        let user = User::new();
        let mut command = start_command_that_keeps_running(&user);
        let daemon = user.start("status");

        #[cfg(unix)]
        {
            let mut process = u32::try_from(daemon).unwrap();
            while process > 1 {
                assert_ne!(process, command.id());
                process = parent(process);
            }
            command.kill().unwrap();
        }
        #[cfg(windows)]
        {
            let id = command.id().to_string();
            let arguments = ["/F", "/T", "/PID", &id];
            let ended = Command::new("taskkill").args(arguments).output().unwrap();
            assert!(ended.status.success(), "{ended:?}");
        }

        command.wait().unwrap();
        assert_eq!(user.start("status"), daemon);
    }

    /// The system then keeps no exit code of a child process.
    #[cfg(unix)]
    #[test]
    fn succeeds_for_a_caller_that_ignores_sigchld() {
        let user = User::new();
        let output = user
            .command_of("perl".as_ref())
            // Some shells ignore `SIGCHLD` only for themselves.
            .args(["-e", r#"$SIG{CHLD} = "IGNORE"; exec @ARGV"#])
            .args([env!("CARGO_BIN_EXE_yonder"), "daemon", "start", "--json"])
            .output()
            .unwrap();
        assert_eq!(process_id(&result(&output)), user.start("status"));
    }

    #[test]
    fn ends_the_output_of_the_command() {
        let user = User::new();
        let mut start = user.command(&["start"]);
        let mut command = start.stdout(Stdio::piped()).spawn().unwrap();
        let mut output = command.stdout.take().unwrap();

        let (ended, end) = mpsc::channel();
        thread::spawn(move || ended.send(io::copy(&mut output, &mut io::sink())));

        // The daemon would hold the output open for as long as it runs.
        let read = end.recv_timeout(Duration::from_secs(10));
        assert!(read.expect("the output has not ended").unwrap() > 0);

        assert!(command.wait().unwrap().success());
        assert_eq!(user.run("status").1["running"], true);
    }

    /// Starts the daemon from a script that opens `count` files and returns the file targets the daemon
    /// still holds open.
    #[cfg(target_os = "linux")]
    fn open_files_after_inheriting(count: usize) -> Vec<PathBuf> {
        let user = User::new();
        let script = r#"set -e; ulimit -n 1024; for ((i = 0; i < $2; i++)); do exec {number}>"$1"; done; exec "$0" daemon start --json"#;
        let output = user
            .command_of("bash".as_ref())
            .args(["-c", script, env!("CARGO_BIN_EXE_yonder")])
            .arg(user.0.path().join("inherited"))
            .arg(count.to_string())
            .output()
            .unwrap();
        let id = process_id(&result(&output));

        // The daemon can close a file while we look, but not one that it has inherited.
        fs::read_dir(format!("/proc/{id}/fd"))
            .unwrap()
            .filter_map(|entry| fs::read_link(entry.unwrap().path()).ok())
            .collect()
    }

    /// Inheriting open descriptors would keep pipes open when a parent process waits for EOF.
    #[cfg(target_os = "linux")]
    #[test]
    fn does_not_pass_on_open_files() {
        let open = open_files_after_inheriting(2);
        assert!(!open.iter().any(|file| file.ends_with("inherited")));

        let nothing = open.iter().filter(|file| *file == Path::new("/dev/null"));
        assert_eq!(nothing.count(), 3, "standard streams: {open:?}");
    }

    /// The usual limit is 1,024.
    #[cfg(target_os = "linux")]
    #[test]
    fn succeeds_with_almost_as_many_open_files_as_the_limit_allows() {
        let open = open_files_after_inheriting(1000);
        assert!(!open.iter().any(|file| file.ends_with("inherited")));
    }

    #[test]
    fn starts_one_daemon_for_many_commands_at_once() {
        let user = User::new();
        let start = || {
            let mut command = user.command(&["start", "--json"]);
            command.stdout(Stdio::piped()).stderr(Stdio::piped());
            command.spawn().unwrap()
        };

        let commands: Vec<_> = (0..8).map(|_| start()).collect();
        let mut ids: Vec<_> = commands
            .into_iter()
            .map(|command| process_id(&result(&command.wait_with_output().unwrap())))
            .collect();
        ids.dedup();

        assert_eq!(ids, [user.start("status")]);
    }

    #[test]
    fn replaces_a_daemon_that_crashed() {
        let user = User::new();
        let crashed = user.start("start");
        kill(crashed);

        assert!(user.state_directory().join("daemon.json").exists());
        assert_eq!(user.run("status").1["running"], false);
        assert_ne!(user.start("start"), crashed);
    }

    #[test]
    fn reports_a_daemon_that_cannot_start() {
        let user = User::new();
        user.run("status");
        fs::create_dir(user.state_directory().join("daemon.json")).unwrap();

        let (exit_code, document) = user.run("start");
        assert_eq!(document["error"]["code"], "daemon-start-failed");
        assert_eq!(exit_code, 7);
    }
}

mod stop {
    use super::*;

    #[test]
    fn stops_the_daemon() {
        let user = User::new();
        user.start("start");
        assert_eq!(user.run("stop").1["stopped"], true);
        assert_eq!(user.run("status").1["running"], false);

        let log = user.log();
        assert!(log.trim_end().ends_with("stopped"), "{log}");
    }

    #[test]
    fn succeeds_when_no_daemon_is_running() {
        let (exit_code, document) = User::new().run("stop");
        assert_eq!((exit_code, &document["stopped"]), (0, &Value::Bool(false)));
    }
}

mod restart {
    use super::*;

    #[test]
    fn replaces_the_daemon() {
        let user = User::new();
        let first = user.start("restart");
        let second = user.start("restart");
        assert_ne!(first, second);
        assert_eq!(user.start("status"), second);
    }

    #[test]
    fn replaces_a_daemon_from_another_build() {
        let user = User::new();
        let other_build = other_build(user.0.path());
        let output = user
            .command_of(&other_build)
            .args(["daemon", "start", "--json"])
            .output()
            .unwrap();
        let other = process_id(&result(&output));

        let (exit_code, document) = user.run("status");
        assert_eq!(document["error"]["code"], "daemon-other-build");
        let hint = document["error"]["hint"].as_str().unwrap();
        assert!(hint.contains("yonder daemon restart"), "{hint}");
        assert_eq!(exit_code, 7);

        assert_ne!(user.start("restart"), other);
    }

    /// Copies the `yonder` binary and patches its embedded `BUILD` string so it appears to be another
    /// build.
    fn other_build(directory: &Path) -> PathBuf {
        let mut program = fs::read(env!("CARGO_BIN_EXE_yonder")).unwrap();
        let build = yonder::BUILD.as_bytes();
        let places: Vec<_> = (0..=program.len() - build.len())
            .filter(|&place| program[place..].starts_with(build))
            .collect();
        assert!(!places.is_empty());

        for place in places {
            program[place + build.len() - 1] = b'x';
        }

        let path = directory.join(format!("other{}", std::env::consts::EXE_SUFFIX));
        fs::copy(env!("CARGO_BIN_EXE_yonder"), &path).unwrap();
        fs::write(&path, program).unwrap();

        // Apple silicon Macs refuse to execute a modified binary until it is re-signed.
        #[cfg(target_os = "macos")]
        {
            let mut codesign = Command::new("codesign");
            let signed = codesign.args(["--force", "--sign", "-"]).arg(&path);
            assert!(signed.status().unwrap().success());
        }

        path
    }
}

mod run {
    use super::*;

    #[test]
    fn stays_in_the_foreground_until_a_command_stops_it() {
        let user = User::new();
        let mut command = user.command(&["run"]);
        let mut daemon = command.stderr(Stdio::piped()).spawn().unwrap();
        let mut lines = BufReader::new(daemon.stderr.take().unwrap()).lines();

        let line = lines.next().unwrap().unwrap();
        assert!(line.contains("started"), "{line}");
        assert_eq!(user.start("status"), u64::from(daemon.id()));

        assert_eq!(user.run("run").1["already_running"], true);

        user.run("stop");
        assert!(daemon.wait().unwrap().success());
    }

    /// On Windows, this process can start after the command that wanted the daemon has given up.
    #[test]
    fn starts_nothing_in_the_background_if_no_command_waits_for_it() {
        let user = User::new();
        let ended = user.command(&["run", "--background"]).status().unwrap();
        assert_eq!(ended.code(), Some(1));
        assert_eq!(user.run("status").1["running"], false);
    }
}
