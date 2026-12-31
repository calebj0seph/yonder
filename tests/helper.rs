//! Process-level tests of `yonder exec-helper`, speaking the helper protocol directly. The helper leads
//! its own session, so it cannot run inside the test process.
#![cfg(has_server)]

use std::{
    fs,
    os::unix::fs::{MetadataExt, PermissionsExt, symlink},
    path::PathBuf,
    process::Stdio,
    sync::Mutex,
    time::{Duration, UNIX_EPOCH},
};

use rustix::process::{Pid, Signal, kill_process};
use tempfile::TempDir;
use tokio::{
    process::{Child, ChildStdin, ChildStdout, Command},
    task::JoinHandle,
    time::{Instant, sleep, timeout, timeout_at},
};
use yonder::{
    creation_time,
    protocol::{
        exec::{
            CHUNK_LENGTH, FlushedDirectory, FromHelper, FromProgram, INPUT_WINDOW, NotStarted,
            ShellCommand, Start, ToHelper, ToProgram, frame,
        },
        hello::receive_banner,
        message::{DirectoryId, SyncKey},
    },
    sync::id::Id,
    transport::link::{Link, LinkError, QUEUE_LENGTH, SILENCE_LIMIT, link},
};

/// Login shell used by tests and its startup file. macOS `/bin/sh` reads no startup file even when
/// invoked as a login shell.
const SHELL: &str = if cfg!(target_os = "macos") {
    "/bin/zsh"
} else {
    "/bin/sh"
};
const PROFILE: &str = if cfg!(target_os = "macos") {
    ".zprofile"
} else {
    ".profile"
};

/// The longest wait for processes to end. A program that ignores `SIGTERM` takes 5 seconds.
const TIME_LIMIT: Duration = Duration::from_secs(10);

/// Overall timeout for reading from a single helper, regardless of how much output arrives.
const READING_TIME_LIMIT: Duration = Duration::from_secs(60);

/// More than any test reads from one program, in bytes.
const MAX_OUTPUT: usize = 64 * 1024 * 1024;

/// A data root with the sync `my-project`.
struct Root {
    directory: TempDir,

    /// Isolated home directory for the login shell, so the test runner's own startup files cannot print
    /// output.
    home: TempDir,

    client: Id,
    key: SyncKey,
}

impl Root {
    fn new() -> Self {
        let directory = tempfile::tempdir().unwrap();
        fs::set_permissions(directory.path(), fs::Permissions::from_mode(0o700)).unwrap();

        let root = Self {
            client: Id::random(),
            key: SyncKey {
                name: "my-project".to_owned().try_into().unwrap(),
                id: Id::random(),
            },
            directory,
            home: tempfile::tempdir().unwrap(),
        };

        fs::create_dir_all(root.path(".yonder/syncs")).unwrap();
        fs::create_dir(root.path("my-project")).unwrap();
        let client = serde_json::to_vec(&root.client).unwrap();
        fs::write(root.path(".yonder/client.json"), client).unwrap();
        root.record("created");

        root
    }

    fn path(&self, path: &str) -> PathBuf {
        self.directory.path().join(path)
    }

    fn record(&self, state: &str) {
        let record = serde_json::json!({ "id": self.key.id, "state": state });
        fs::write(
            self.path(".yonder/syncs/my-project.json"),
            record.to_string(),
        )
        .unwrap();
    }

    fn start(&self, command: &[&str]) -> Start {
        let directory = fs::metadata(self.path("my-project")).unwrap();
        let created = creation_time::at(&self.path("my-project"))
            .unwrap()
            .duration_since(UNIX_EPOCH)
            .unwrap();

        let boot_id = if cfg!(target_os = "macos") {
            output_of("sysctl", &["-n", "kern.bootsessionuuid"])
        } else {
            fs::read_to_string("/proc/sys/kernel/random/boot_id").unwrap()
        };

        Start {
            directory: FlushedDirectory {
                boot_id: boot_id.trim_end().to_owned(),
                id: DirectoryId {
                    device: directory.dev(),
                    inode: directory.ino(),
                    created_at: Some((created.as_secs().cast_signed(), created.subsec_nanos())),
                },
            },
            client: self.client.clone(),
            sync: self.key.clone(),
            command: ShellCommand::Words(
                command
                    .iter()
                    .map(|word| word.as_bytes().to_vec())
                    .collect(),
            ),
            has_input: false,
        }
    }

    /// Returns whether the sync's program lock is held, which would block the server from deleting the
    /// sync.
    fn is_locked(&self) -> bool {
        let file = self.path(&format!(".yonder/program-locks/{}", self.key.id.as_str()));
        fs::File::open(file).unwrap().try_lock().is_err()
    }

    /// Starts a helper and sends `start` to launch the command.
    async fn ask(&self, start: Start) -> Helper {
        let helper = self
            .connect(Command::new(env!("CARGO_BIN_EXE_yonder")))
            .await;
        helper.request(ToHelper::Start(start)).await;
        helper
    }

    /// Starts a helper, which waits for a request.
    async fn connect(&self, mut yonder: Command) -> Helper {
        yonder
            .args(["exec-helper", "--root"])
            .arg(self.directory.path())
            .env("SHELL", SHELL)
            .env("HOME", self.home.path())
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .kill_on_drop(true);

        let mut guard = one_at_a_time(|| yonder.spawn()).unwrap();
        let (stdin, stdout) = (guard.stdin.take().unwrap(), guard.stdout.take().unwrap());
        let (link, carried) = connect(stdin, stdout).await;

        Helper {
            guard,
            link,
            carried,
            deadline: Instant::now() + READING_TIME_LIMIT,
            received: 0,
        }
    }

    /// Runs a shell script that prints a line of process IDs and returns them, passing [`OWN_GROUP`] as
    /// `$0`.
    async fn run_script(&self, script: &str) -> (Helper, Vec<Pid>) {
        let mut helper = self.ask(self.start(&["sh", "-c", script, OWN_GROUP])).await;
        helper.expect_start().await;
        let ids = helper.read_ids().await;
        (helper, ids)
    }
}

/// Perl helper that moves the command into its own process group, prints the IDs from its first argument
/// followed by its own PID, and `exec`s the remaining arguments.
const OWN_GROUP: &str = r#"setpgrp; $| = 1; print shift, " $$\n"; exec @ARGV"#;

async fn connect(
    stdin: ChildStdin,
    stdout: ChildStdout,
) -> (
    Link<ToHelper, FromHelper>,
    JoinHandle<Result<(), LinkError>>,
) {
    let reader = Box::pin(tokio_io_timeout::TimeoutReader::new(stdout));
    let greeting = receive_banner(reader).await.unwrap();
    let (link, carry) = link(greeting.frames, stdin, Some(SILENCE_LIMIT), QUEUE_LENGTH);
    (link, tokio::spawn(carry))
}

/// Running `exec-helper` process driven directly by the test.
struct Helper {
    guard: Child,
    link: Link<ToHelper, FromHelper>,
    carried: JoinHandle<Result<(), LinkError>>,
    /// The end of [`READING_TIME_LIMIT`].
    deadline: Instant,
    /// The number of bytes that the program has printed so far.
    received: usize,
}

impl Helper {
    /// Returns the next message from the helper, failing if [`READING_TIME_LIMIT`] or [`MAX_OUTPUT`] is
    /// exceeded.
    async fn receive(&mut self) -> Option<FromHelper> {
        let message = timeout_at(self.deadline, self.link.incoming.recv())
            .await
            .expect("the helper takes too long")?
            .message;

        if let FromHelper::FromProgram(FromProgram::Output(bytes) | FromProgram::Errors(bytes)) =
            &message
        {
            self.received += bytes.len();
            assert!(self.received <= MAX_OUTPUT, "the output has no end");
        }

        Some(message)
    }

    async fn expect_start(&mut self) {
        let started = FromHelper::FromProgram(FromProgram::Started);
        assert_eq!(self.receive().await, Some(started));
    }

    /// Reads and parses the first line of process IDs. Any output after the first newline in the same
    /// chunk is discarded.
    async fn read_ids(&mut self) -> Vec<Pid> {
        let mut output = Vec::new();
        while !output.contains(&b'\n') {
            match self.receive().await {
                Some(FromHelper::FromProgram(FromProgram::Output(bytes))) => output.extend(bytes),
                other => panic!("{other:?}"),
            }
        }

        let line = output.split(|byte| *byte == b'\n').next().unwrap();
        str::from_utf8(line)
            .unwrap()
            .split_whitespace()
            .map(|id| Pid::from_raw(id.parse().unwrap()).unwrap())
            .collect()
    }

    /// Returns the output, the errors and the status.
    async fn finish(&mut self) -> (Vec<u8>, Vec<u8>, u8) {
        let (mut output, mut errors) = (Vec::new(), Vec::new());
        loop {
            match self.receive().await {
                Some(FromHelper::FromProgram(FromProgram::Output(bytes))) => output.extend(bytes),
                Some(FromHelper::FromProgram(FromProgram::Errors(bytes))) => errors.extend(bytes),
                Some(FromHelper::FromProgram(FromProgram::Ended { status })) => {
                    return (output, errors, status);
                }
                other => panic!("{other:?}"),
            }
        }
    }

    async fn send(&self, message: ToProgram) {
        self.request(ToHelper::ToProgram(message)).await;
    }

    async fn request(&self, message: ToHelper) {
        self.link.outgoing.send(frame(message)).await.unwrap();
    }

    /// Drops the connection to the helper, simulating `ssh` exiting.
    fn disconnect(self) -> Child {
        self.carried.abort();
        self.guard
    }
}

/// Serialises process spawning across tests. macOS sets close-on-exec on new pipes in a second step, so a
/// concurrently spawned child could inherit a pipe and stop a helper from seeing EOF.
fn one_at_a_time<T>(start: impl FnOnce() -> T) -> T {
    static STARTS: Mutex<()> = Mutex::new(());
    let _alone = STARTS.lock().unwrap();
    start()
}

fn output_of(program: &str, arguments: &[&str]) -> String {
    let output = one_at_a_time(|| std::process::Command::new(program).args(arguments).output());
    String::from_utf8(output.unwrap().stdout).unwrap()
}

/// Returns whether process `id` is still running. Exited processes can remain as zombies when their
/// parent (such as PID 1 in a container) never reaps them, and macOS briefly reports exiting processes
/// with state `E` after they stop running code.
fn is_running(id: Pid) -> bool {
    if cfg!(target_os = "macos") {
        let state = output_of("ps", &["-o", "stat=", "-p", &id.to_string()]);
        return !state.is_empty() && !state.contains(['E', 'Z']);
    }

    let status = fs::read_to_string(format!("/proc/{id}/stat"));
    status.is_ok_and(|status| !status.contains(") Z ") && !status.contains(") X "))
}

async fn wait_for_end(id: Pid) {
    let ended = async {
        while is_running(id) {
            sleep(Duration::from_millis(1)).await;
        }
    };
    timeout(TIME_LIMIT, ended).await.expect("it still runs");
}

/// Waits for the guard to exit, then asserts that none of `ids` are still running.
async fn expect_gone(guard: &mut Child, ids: &[Pid]) {
    timeout(TIME_LIMIT, guard.wait()).await.unwrap().unwrap();
    for id in ids {
        assert!(!is_running(*id), "process {id} is left");
    }
}

mod start {
    use super::*;

    #[tokio::test]
    async fn passes_arguments_exactly_as_they_are() {
        let root = Root::new();
        let arguments = [
            "", " ", "a b", "'", "\"", "\\", "*", "$HOME", "`id`", "a\nb", "-x", "--", "é😀", ";",
        ];

        let show = root.path("my-project/show");
        fs::write(&show, "#!/bin/sh\nprintf '%s\\0' \"$@\"").unwrap();
        fs::set_permissions(&show, fs::Permissions::from_mode(0o755)).unwrap();

        let words = [&["./show"], &arguments[..]].concat();
        let mut start = root.start(&words);
        if let ShellCommand::Words(words) = &mut start.command {
            words.push(b"\xff".to_vec());
        }

        let mut helper = root.ask(start).await;
        helper.expect_start().await;
        let (output, _, status) = helper.finish().await;

        let mut expected = arguments.join("\0").into_bytes();
        expected.extend(b"\0\xff\0");
        assert_eq!(output, expected);
        assert_eq!(status, 0);
    }

    #[tokio::test]
    async fn runs_in_the_directory_of_the_sync() {
        let root = Root::new();
        let script = root.path("my-project/show.sh");
        fs::write(&script, "#!/bin/sh\npwd -P").unwrap();
        fs::set_permissions(&script, fs::Permissions::from_mode(0o755)).unwrap();

        let mut helper = root.ask(root.start(&["./show.sh"])).await;
        helper.expect_start().await;

        // On macOS, a symlink leads to the directory for temporary files.
        let directory = root.path("my-project").canonicalize().unwrap();
        let directory = directory.display();

        let (output, _, _) = helper.finish().await;
        let output = String::from_utf8(output).unwrap();
        assert_eq!(output, format!("{directory}\n"));
    }

    #[tokio::test]
    async fn names_the_directory_in_the_environment() {
        let root = Root::new();
        let directory = root.path("my-project").canonicalize().unwrap();
        for variable in ["PWD", "YONDER_DIRECTORY"] {
            let mut helper = root.ask(root.start(&["printenv", variable])).await;
            helper.expect_start().await;
            let (output, _, _) = helper.finish().await;
            let output = String::from_utf8(output).unwrap();
            assert_eq!(output, format!("{}\n", directory.display()));
        }
    }

    #[tokio::test]
    async fn gives_an_empty_input() {
        let root = Root::new();
        let mut helper = root.ask(root.start(&["cat"])).await;
        helper.expect_start().await;
        assert_eq!(helper.finish().await, (Vec::new(), Vec::new(), 0));
    }

    /// Runs `text` in a login shell and returns UTF-8 stdout, stderr and exit status.
    async fn run_text(root: &Root, text: &str, yonder: Command) -> (String, String, u8) {
        let mut start = root.start(&[]);
        start.command = ShellCommand::Text(text.into());

        let mut helper = root.connect(yonder).await;
        helper.request(ToHelper::Start(start)).await;
        helper.expect_start().await;
        let (output, errors, status) = helper.finish().await;

        let [output, errors] = [output, errors].map(|text| String::from_utf8(text).unwrap());
        (output, errors, status)
    }

    /// Builds a command that launches Yonder with `variables` set in the environment without
    /// [`Root::connect`] overwriting them.
    fn yonder_with(variables: &str) -> Command {
        let mut yonder = Command::new("sh");
        let script = format!(r#"{variables} exec "$0" "$@""#);
        yonder.args(["-c", &script, env!("CARGO_BIN_EXE_yonder")]);
        yonder
    }

    /// A startup file sets the PATH for many tools.
    #[tokio::test]
    async fn reads_the_startup_files_of_a_login() {
        let root = Root::new();
        let mut profile = "export greeting='it is read'; place=$(pwd -P); cd /\n".to_owned();
        // On macOS, only the path leads to the directory.
        if cfg!(target_os = "linux") {
            profile += r#"mv "$place" "$place-moved"; mkdir "$place""#;
        }

        fs::write(root.home.path().join(PROFILE), profile).unwrap();
        fs::write(root.path("my-project/file"), "here").unwrap();

        let text = "# A comment\necho \"$greeting\"; cat file; exit 3";
        let yonder = Command::new(env!("CARGO_BIN_EXE_yonder"));
        let expected = ("it is read\nhere".to_owned(), String::new(), 3);
        assert_eq!(run_text(&root, text, yonder).await, expected);
    }

    #[tokio::test]
    async fn keeps_the_settings_of_a_startup_file_from_the_command() {
        let root = Root::new();
        let profile = "set -e; set -- one two; pwd() { echo function; }\n";
        fs::write(root.home.path().join(PROFILE), profile).unwrap();

        let text = r#"false; [ "$(pwd)" = "$PWD" ] && echo "$# ${YONDER_COMMAND-none} ${YONDER_SHELL-none}""#;
        let yonder = Command::new(env!("CARGO_BIN_EXE_yonder"));
        let expected = ("0 none none\n".to_owned(), String::new(), 0);
        assert_eq!(run_text(&root, text, yonder).await, expected);
    }

    /// `bash` gives an exported function to every other `bash`.
    #[tokio::test]
    async fn runs_in_the_directory_although_a_startup_file_replaces_pwd() {
        let root = Root::new();
        let profile = "pwd() { echo /; }; export -f pwd; echo profile";
        fs::write(root.home.path().join(".bash_profile"), profile).unwrap();

        let directory = root.path("my-project").canonicalize().unwrap();
        let ran = run_text(&root, "echo \"$PWD\"", yonder_with("SHELL=/bin/bash")).await;
        assert_eq!(
            ran,
            (
                format!("profile\n{}\n", directory.display()),
                String::new(),
                0
            )
        );
    }

    #[tokio::test]
    async fn runs_the_shell_of_the_account_although_a_startup_file_changes_the_variable() {
        let root = Root::new();
        for (profile, shell, status) in [
            ("SHELL=/no-shell", "/no-shell\n", 0),
            ("unset SHELL", "", 1),
        ] {
            fs::write(root.home.path().join(".bash_profile"), profile).unwrap();
            let ran = run_text(&root, "printenv SHELL", yonder_with("SHELL=/bin/bash")).await;
            assert_eq!(ran, (shell.to_owned(), String::new(), status));
        }
    }

    /// Ubuntu's default `.bash_logout` fails without a terminal, which would affect the exit status under
    /// `set -e`.
    #[tokio::test]
    async fn runs_no_logout_file() {
        let root = Root::new();
        fs::write(root.home.path().join(".bash_logout"), "echo logout; false").unwrap();

        for status in [0, 7] {
            let text = format!("set -e; exit {status}");
            let ran = run_text(&root, &text, yonder_with("SHELL=/bin/bash")).await;
            assert_eq!(ran, (String::new(), String::new(), status));
        }
    }

    /// Under `ssh`, `bash` reads `.bashrc` in a top-level shell even without a terminal.
    #[tokio::test]
    async fn reads_no_startup_file_for_a_terminal() {
        let root = Root::new();
        fs::write(root.home.path().join(".bashrc"), "echo bashrc").unwrap();

        let yonder = yonder_with("SHLVL=0 SSH_CLIENT=client SHELL=/bin/bash");
        let ran = run_text(&root, "echo done", yonder).await;
        assert_eq!(ran, ("done\n".to_owned(), String::new(), 0));
    }

    #[tokio::test]
    async fn says_that_there_is_no_login_shell() {
        let root = Root::new();
        let mut helper = root.connect(yonder_with("SHELL=/no-shell")).await;
        helper.request(ToHelper::Start(root.start(&["true"]))).await;

        let Some(FromHelper::NotStarted(NotStarted::Shell(reason))) = helper.receive().await else {
            panic!("it started");
        };
        assert!(reason.0.contains("No such file"), "{reason}");
        assert_eq!(helper.receive().await, None);
    }
}

mod refusal {
    use super::*;

    async fn expect_refusal(root: &Root, start: Start, expected: &str) {
        let Some(FromHelper::NotStarted(NotStarted::Directory(reason))) =
            root.ask(start).await.receive().await
        else {
            panic!("it started");
        };
        assert!(reason.0.contains(expected), "{reason}");
    }

    async fn expect_other_directory(root: &Root, start: Start) {
        let answer = root.ask(start).await.receive().await;
        assert_eq!(
            answer,
            Some(FromHelper::NotStarted(NotStarted::OtherDirectory))
        );
    }

    #[tokio::test]
    async fn refuses_a_copy_of_the_data_root() {
        let root = Root::new();
        let mut copy = Root::new();
        let start = root.start(&["true"]);

        fs::copy(
            root.path(".yonder/client.json"),
            copy.path(".yonder/client.json"),
        )
        .unwrap();
        copy.key = root.key.clone();
        copy.record("created");

        expect_other_directory(&copy, start).await;
    }

    /// The new directory can get the inode of the old one.
    #[tokio::test]
    async fn refuses_a_new_directory_in_the_place_of_the_old_one() {
        let root = Root::new();
        let start = root.start(&["true"]);

        fs::remove_dir(root.path("my-project")).unwrap();
        fs::create_dir(root.path("my-project")).unwrap();
        expect_other_directory(&root, start).await;
    }

    /// Device, inode and creation time can match on another machine.
    #[tokio::test]
    async fn refuses_the_directory_of_another_machine() {
        let root = Root::new();
        let mut start = root.start(&["true"]);
        start.directory.boot_id = "other".to_owned();
        expect_other_directory(&root, start).await;
    }

    #[tokio::test]
    async fn refuses_a_data_root_of_another_client() {
        let root = Root::new();
        let mut start = root.start(&["true"]);
        start.client = Id::random();
        expect_refusal(&root, start, "belongs to another client").await;
    }

    #[tokio::test]
    async fn refuses_a_data_root_of_a_newer_version() {
        let root = Root::new();
        fs::write(root.path(".yonder/format"), "2").unwrap();
        expect_refusal(&root, root.start(&["true"]), "newer version of Yonder").await;
        assert!(!root.path(".yonder/program-locks").exists());
    }

    #[tokio::test]
    async fn refuses_another_sync_with_the_name() {
        let root = Root::new();
        let mut start = root.start(&["true"]);
        start.sync.id = Id::random();
        expect_refusal(&root, start, "does not have this sync").await;
    }

    #[tokio::test]
    async fn refuses_a_sync_that_is_being_deleted() {
        let root = Root::new();
        root.record("deleting");
        expect_refusal(&root, root.start(&["true"]), "does not have this sync").await;
    }

    #[tokio::test]
    async fn refuses_a_link_in_the_place_of_the_directory() {
        let root = Root::new();
        let outside = tempfile::tempdir().unwrap();
        fs::remove_dir(root.path("my-project")).unwrap();
        symlink(outside.path(), root.path("my-project")).unwrap();

        expect_refusal(&root, root.start(&["true"]), "no longer a directory").await;
    }

    #[tokio::test]
    async fn refuses_records_behind_a_link_out_of_the_data_root() {
        let root = Root::new();
        let outside = tempfile::tempdir().unwrap();
        let moved = outside.path().join("records");
        fs::rename(root.path(".yonder"), &moved).unwrap();
        symlink(&moved, root.path(".yonder")).unwrap();

        expect_refusal(&root, root.start(&["true"]), "outside").await;
    }
}

mod output {
    use super::*;

    #[tokio::test]
    async fn arrives_complete() {
        let root = Root::new();
        let script =
            "head -c 8000000 /dev/zero | tr '\\0' e >&2 & head -c 20000000 /dev/zero; wait";
        let mut helper = root.ask(root.start(&["sh", "-c", script])).await;
        helper.expect_start().await;
        let (output, errors, status) = helper.finish().await;

        assert_eq!((output.len(), errors.len()), (20_000_000, 8_000_000));
        assert!(output.iter().all(|byte| *byte == 0));
        assert!(errors.iter().all(|byte| *byte == b'e'));
        assert_eq!(status, 0);
    }

    #[tokio::test]
    async fn has_the_exit_code() {
        let root = Root::new();
        for (script, expected) in [("exit 255", 255), ("kill -9 $$", 128 + 9)] {
            let mut helper = root.ask(root.start(&["sh", "-c", script])).await;
            helper.expect_start().await;
            assert_eq!(helper.finish().await.2, expected);
        }
    }

    #[tokio::test]
    async fn slows_the_program_down_when_nobody_reads() {
        let root = Root::new();
        // The rest of the first piece of output can arrive together with the ID.
        let script = r"printf '%s\nmore' $$; exec tee copied </dev/zero";
        let (helper, ids) = root.run_script(script).await;

        let copied = root.path("my-project/copied");
        let printed = || fs::metadata(&copied).map_or(0, |file| file.len());

        let slowed_down = async {
            let mut last = 0;
            loop {
                sleep(Duration::from_millis(200)).await;
                let now = printed();
                assert!(now < 4 * 1024 * 1024, "{now}");
                if now == last && now > 0 {
                    break;
                }
                last = now;
            }
        };

        timeout(TIME_LIMIT, slowed_down)
            .await
            .expect("the program does not start");

        expect_gone(&mut helper.disconnect(), &ids).await;
    }
}

mod input {
    use super::*;

    #[tokio::test]
    async fn arrives_complete() {
        let root = Root::new();
        let mut start = root.start(&["cat"]);
        start.has_input = true;
        let mut helper = root.ask(start).await;
        helper.expect_start().await;

        let mut window = INPUT_WINDOW;
        let mut unsent_chunks = 200;
        let mut received_bytes = 0;
        while received_bytes < 200 * CHUNK_LENGTH {
            while unsent_chunks > 0 && window > 0 {
                helper.send(ToProgram::Input(vec![7; CHUNK_LENGTH])).await;
                unsent_chunks -= 1;
                window -= 1;
            }

            match helper.receive().await.unwrap() {
                FromHelper::FromProgram(FromProgram::InputTaken) => window += 1,
                FromHelper::FromProgram(FromProgram::Output(bytes)) => {
                    assert!(bytes.iter().all(|byte| *byte == 7));
                    received_bytes += bytes.len();
                }
                other => panic!("{other:?}"),
            }
        }

        helper.send(ToProgram::EndInput).await;
        while let Some(message) = helper.receive().await {
            if message == FromHelper::FromProgram(FromProgram::Ended { status: 0 }) {
                return;
            }
        }

        panic!("the program did not end");
    }

    /// Starts a program that ignores stdin and fills the entire [`INPUT_WINDOW`] with input chunks.
    async fn with_full_window(root: &Root) -> Helper {
        // The shell of macOS loses an interrupt now and then.
        let script = r#"$SIG{INT} = sub { exit 42 }; $| = 1; print "\n"; sleep 1 while 1"#;
        let mut start = root.start(&["perl", "-e", script]);
        start.has_input = true;
        let mut helper = root.ask(start).await;
        helper.expect_start().await;
        helper.read_ids().await;

        for _ in 0..INPUT_WINDOW {
            helper.send(ToProgram::Input(vec![7; CHUNK_LENGTH])).await;
        }

        helper
    }

    #[tokio::test]
    async fn that_nobody_reads_does_not_hold_up_an_interrupt() {
        let root = Root::new();
        let mut helper = with_full_window(&root).await;

        // The pipe of the program takes the first messages.
        helper.send(ToProgram::Interrupt).await;
        loop {
            match helper.receive().await.unwrap() {
                FromHelper::FromProgram(FromProgram::InputTaken) => {}
                message => {
                    let ended = FromHelper::FromProgram(FromProgram::Ended { status: 42 });
                    assert_eq!(message, ended);
                    return;
                }
            }
        }
    }

    #[tokio::test]
    async fn beyond_the_window_ends_the_program() {
        let root = Root::new();
        let mut helper = with_full_window(&root).await;

        // The program's pipe and the write that waits for it make some room.
        for _ in 0..INPUT_WINDOW {
            let message = frame(ToHelper::ToProgram(ToProgram::Input(vec![7; CHUNK_LENGTH])));
            if helper.link.outgoing.send(message).await.is_err() {
                break;
            }
        }

        expect_gone(&mut helper.guard, &[]).await;
    }
}

mod normal_end {
    use super::*;

    #[tokio::test]
    async fn leaves_a_background_process_with_its_own_output() {
        let root = Root::new();
        let script = "sleep 1000 >/dev/null 2>&1 & echo $!";
        let (mut helper, ids) = root.run_script(script).await;
        assert_eq!(helper.finish().await.2, 0);

        timeout(TIME_LIMIT, helper.guard.wait())
            .await
            .unwrap()
            .unwrap();

        assert!(is_running(ids[0]));
        assert!(!root.is_locked(), "the process holds up a deletion");
        kill_process(ids[0], Signal::KILL).unwrap();
    }

    #[tokio::test]
    async fn waits_for_a_background_process_that_holds_the_output() {
        let root = Root::new();
        let script = "(while [ ! -e go ]; do sleep 0.01; done; echo last) & echo $$; exit 3";
        let (mut helper, ids) = root.run_script(script).await;

        wait_for_end(ids[0]).await;
        fs::write(root.path("my-project/go"), "").unwrap();
        assert_eq!(helper.finish().await, (b"last\n".to_vec(), Vec::new(), 3));
    }
}

/// Tests of the lock that keeps the server from deleting the sync.
mod lock {
    use super::*;

    /// Takes a while to end.
    const STUBBORN: &str = "trap '' TERM; echo $PPID $$; while :; do sleep 0.01; done";

    /// Checks that the lock is held for as long as a program runs, and not after its guard has ended.
    async fn expect_locked_until_end(root: &Root, guard: &mut Child, program: Pid) {
        let still_locked = async {
            loop {
                let is_locked = root.is_locked();
                if !is_running(program) {
                    break;
                }

                assert!(is_locked, "the program still runs");
                sleep(Duration::from_millis(1)).await;
            }
        };

        timeout(TIME_LIMIT, still_locked)
            .await
            .expect("the program does not end");

        expect_gone(guard, &[program]).await;
        assert!(!root.is_locked());
    }

    #[tokio::test]
    async fn is_held_until_the_session_has_ended() {
        let root = Root::new();
        let (helper, ids) = root.run_script(STUBBORN).await;
        expect_locked_until_end(&root, &mut helper.disconnect(), ids[1]).await;
    }

    #[tokio::test]
    async fn is_held_after_something_killed_the_helper() {
        let root = Root::new();
        let (mut helper, ids) = root.run_script(STUBBORN).await;
        kill_process(ids[0], Signal::KILL).unwrap();
        expect_locked_until_end(&root, &mut helper.guard, ids[1]).await;
    }

    #[tokio::test]
    async fn is_held_after_something_killed_the_guard() {
        let root = Root::new();
        let (mut helper, ids) = root.run_script(STUBBORN).await;
        helper.guard.kill().await.unwrap();
        assert!(root.is_locked());

        // The end of the connection reaches the helper as well.
        let mut guard = helper.disconnect();

        let still_locked = async {
            while is_running(ids[0]) {
                assert!(root.is_locked() || !is_running(ids[1]));
                sleep(Duration::from_millis(1)).await;
            }
        };

        timeout(TIME_LIMIT, still_locked)
            .await
            .expect("the helper does not end");
        expect_gone(&mut guard, &ids).await;
    }

    #[tokio::test]
    async fn keeps_a_program_from_starting_during_a_deletion() {
        let root = Root::new();
        let file = root.path(&format!(".yonder/program-locks/{}", root.key.id.as_str()));
        fs::create_dir(file.parent().unwrap()).unwrap();
        let deletion = fs::File::create(file).unwrap();
        deletion.lock().unwrap();

        let mut helper = root.ask(root.start(&["true"])).await;
        let answer = helper.receive().await;
        let refused = matches!(
            answer,
            Some(FromHelper::NotStarted(NotStarted::Directory(_)))
        );
        assert!(refused, "{answer:?}");
    }
}

mod early_end {
    use super::*;

    /// The client may already have told the user that nothing ran. If the server froze, the lock and the
    /// client's cancellation can arrive together.
    #[tokio::test]
    async fn starts_nothing_after_a_wait_for_the_lock() {
        for (is_cancelled, is_helper_stopped) in
            [(true, false), (false, false), (true, true), (false, true)]
        {
            let root = Root::new();

            // Ignore `SIGTERM` so the session ending does not kill the program before we observe whether
            // it ran.
            let mut yonder = Command::new("sh");
            let script = r#"trap "" TERM; exec "$0" "$@""#;
            yonder.args(["-c", script, env!("CARGO_BIN_EXE_yonder")]);

            let helper = root.connect(yonder).await;
            let guard_id = Pid::from_raw(helper.guard.id().unwrap().cast_signed()).unwrap();
            let helper_id = child_of(guard_id);

            kill_process(guard_id, Signal::STOP).unwrap();
            let start = root.start(&["touch", "started"]);
            helper.request(ToHelper::Start(start)).await;
            while !root.path(".yonder/program-locks").exists() {
                sleep(Duration::from_millis(1)).await;
            }

            let pause = Duration::from_millis(50);
            sleep(pause).await;
            if is_helper_stopped {
                kill_process(helper_id, Signal::STOP).unwrap();
            }
            if is_cancelled {
                helper.request(ToHelper::End).await;
            }

            sleep(pause).await;
            let mut process = if is_cancelled {
                helper.guard
            } else {
                helper.disconnect()
            };

            sleep(pause).await;
            kill_process(guard_id, Signal::CONT).unwrap();
            sleep(pause).await;
            kill_process(helper_id, Signal::CONT).ok();

            let ended = timeout(TIME_LIMIT, process.wait()).await;
            ended.expect("it still runs").unwrap();

            let has_started = root.path("my-project/started").exists();
            assert!(!has_started, "{is_cancelled} {is_helper_stopped}");
        }
    }

    /// Returns the process ID of the only child of `parent`.
    fn child_of(parent: Pid) -> Pid {
        let child = if cfg!(target_os = "macos") {
            output_of("pgrep", &["-P", &parent.to_string()])
        } else {
            fs::read_to_string(format!("/proc/{parent}/task/{parent}/children")).unwrap()
        };
        Pid::from_raw(child.trim().parse().unwrap()).unwrap()
    }

    #[tokio::test]
    async fn ends_everything_when_the_connection_closes() {
        let root = Root::new();
        // The first program leads a group of its own, and the shell ignores `SIGTERM`.
        let script =
            r#"trap "" TERM; (trap - TERM; exec perl -e "$0" $$ sleep 1000) & wait; sleep 1000"#;
        let (helper, ids) = root.run_script(script).await;
        expect_gone(&mut helper.disconnect(), &ids).await;
    }

    #[tokio::test]
    async fn ends_background_processes_while_it_waits_for_the_output() {
        let root = Root::new();
        let script = "sleep 1000 & a=$!; sleep 1000 >/dev/null 2>&1 & echo $$ $a $!";
        let (helper, ids) = root.run_script(script).await;
        wait_for_end(ids[0]).await;
        assert!(is_running(ids[1]) && is_running(ids[2]));
        expect_gone(&mut helper.disconnect(), &ids).await;
    }

    #[tokio::test]
    async fn lets_the_program_print_while_it_cleans_up() {
        let root = Root::new();
        // This is more than a pipe can hold, even one that `head` enlarges.
        let script = "trap 'head -c 8000000 /dev/zero; echo >done; exit' TERM; echo $$; \
                      while :; do sleep 0.01; done";

        let (helper, ids) = root.run_script(script).await;
        expect_gone(&mut helper.disconnect(), &ids).await;
        assert!(root.path("my-project/done").exists());
    }

    #[tokio::test]
    async fn ends_the_program_when_the_client_asks() {
        let root = Root::new();
        let (mut helper, ids) = root.run_script("echo $$; exec sleep 1000").await;
        helper.request(ToHelper::End).await;
        expect_gone(&mut helper.guard, &ids).await;

        // Closing the connection signals that the program has exited.
        assert_eq!(helper.receive().await, None);
    }

    #[tokio::test]
    async fn ends_everything_when_something_kills_the_helper() {
        let root = Root::new();
        let script = r#"perl -e "$0" "$PPID $$" sleep 1000 & wait"#;
        let (mut helper, ids) = root.run_script(script).await;
        kill_process(ids[0], Signal::KILL).unwrap();
        expect_gone(&mut helper.guard, &ids).await;
    }

    /// The program runs in its own process group, separate from the helper's.
    #[tokio::test]
    async fn survives_a_script_that_ends_its_own_group() {
        let root = Root::new();
        let mut helper = root.ask(root.start(&["sh", "-c", "kill 0"])).await;
        helper.expect_start().await;
        assert_eq!(helper.finish().await.2, 128 + 15);
    }
}

/// A forced command starts `yonder serve` instead of `yonder exec-helper`, so verify the client detects
/// the wrong banner.
#[tokio::test]
async fn is_not_what_yonder_serve_answers_as() {
    let root = Root::new();
    let mut command = Command::new(env!("CARGO_BIN_EXE_yonder"));
    command
        .args(["serve", "--stdio", "--no-sandbox", "--root"])
        .arg(root.directory.path())
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .kill_on_drop(true);

    let mut server = one_at_a_time(|| command.spawn()).unwrap();
    let answer = receive_banner::<_, ToHelper>(server.stdout.take().unwrap()).await;
    assert!(answer.unwrap_err().is_from_server());
}
