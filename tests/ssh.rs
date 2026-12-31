//! Tests of the `yonder` command through a real SSH server. `tests/ssh/run.sh` starts the server
//! and runs them.

#[cfg(unix)]
use std::process::Stdio;
use std::{
    fs,
    io::{Read, Write},
    net::TcpListener,
    path::{Path, PathBuf},
    process::{Command, Output},
    thread,
    time::Duration,
};

use serde_json::Value;
use tempfile::TempDir;
use yonder::transport::remote::SshCommand;

#[cfg(windows)]
#[path = "../src/test_git.rs"]
mod test_git;
#[path = "../src/test_symlink.rs"]
mod test_symlink;
#[cfg(windows)]
#[path = "ssh/windows.rs"]
mod windows;

const WRAPPER: &str = if cfg!(windows) {
    concat!(env!("CARGO_MANIFEST_DIR"), "/tests/ssh/ssh.cmd")
} else {
    concat!(env!("CARGO_MANIFEST_DIR"), "/tests/ssh/ssh.sh")
};

/// A client with its own Yonder and SSH configuration.
struct Client {
    directory: TempDir,
    port: String,
    known_hosts: PathBuf,
    /// The first lines of the SSH configuration, which win over the later ones.
    settings: String,
}

impl Client {
    fn new() -> Self {
        let client = Self {
            directory: tempfile::tempdir().unwrap(),
            port: server_port(),
            known_hosts: keys().join("known_hosts"),
            settings: String::new(),
        };

        client.write_ssh_config();
        client
    }

    fn with_port(mut self, port: &str) -> Self {
        port.clone_into(&mut self.port);
        self.write_ssh_config();
        self
    }

    fn with_known_hosts(mut self, content: &str) -> Self {
        self.known_hosts = self.directory.path().join("known_hosts");
        fs::write(&self.known_hosts, content).unwrap();
        self.write_ssh_config();
        self
    }

    fn with_settings(mut self, settings: String) -> Self {
        self.settings = settings;
        self.write_ssh_config();
        self
    }

    fn ssh_config(&self) -> PathBuf {
        self.directory.path().join("ssh_config")
    }

    /// Writes the SSH configuration. `LogLevel QUIET` hides every message on which Yonder relies,
    /// unless Yonder overrides it.
    fn write_ssh_config(&self) {
        let config = format!(
            "{}HostName 127.0.0.1\n\
             Port {}\n\
             HostKeyAlias yonder-test\n\
             IdentityFile \"{}\"\n\
             IdentitiesOnly yes\n\
             IdentityAgent none\n\
             UserKnownHostsFile \"{}\"\n\
             GlobalKnownHostsFile none\n\
             LogLevel QUIET\n",
            self.settings,
            self.port,
            keys().join("key").display(),
            self.known_hosts.display(),
        );
        fs::write(self.ssh_config(), config).unwrap();
    }

    fn environment(&self) -> [(&str, PathBuf); 6] {
        [
            ("APPDATA", self.directory.path().to_owned()),
            ("LOCALAPPDATA", self.directory.path().join("state")),
            ("XDG_STATE_HOME", self.directory.path().join("state")),
            ("XDG_CONFIG_HOME", self.directory.path().to_owned()),
            ("YONDER_TEST_SSH_CONFIG", self.ssh_config()),
            ("YONDER_TEST_CONNECTIONS", self.connections()),
        ]
    }

    /// Builds an `SshCommand` that runs `remote` as `tester`, for tests calling the library directly. It always
    /// has a connection of its own, because a test can slow down or close a shared one.
    fn ssh(&self, remote: &str) -> SshCommand {
        let program = if cfg!(windows) {
            Path::new(&std::env::var("SystemRoot").unwrap()).join(r"System32\OpenSSH\ssh.exe")
        } else {
            "ssh".into()
        };

        let config = self.ssh_config().to_str().unwrap().to_owned();
        let port = server_port();
        let own = ["-o", "ControlPath=none", "-p", &port];
        let arguments = [&["-F", &config][..], &own, &["-T", "tester@devbox", remote]].concat();

        SshCommand {
            program,
            arguments: arguments.into_iter().map(str::to_owned).collect(),
        }
    }

    fn command(&self, arguments: &[&str]) -> Command {
        let mut command = Command::new(env!("CARGO_BIN_EXE_yonder"));
        command.args(arguments).envs(self.environment());
        command
    }

    fn run(&self, arguments: &[&str]) -> Output {
        self.command(arguments).output().unwrap()
    }

    /// Adds a server called `devbox`, and returns the exit code and the JSON document.
    fn add(&self, destination: &str, options: &[&str]) -> (i32, Value) {
        let add = [
            "server",
            "add",
            "devbox",
            destination,
            "--json",
            "--ssh",
            WRAPPER,
        ];

        let output = self.run(&[&add[..], options].concat());
        let document = serde_json::from_slice(&output.stdout)
            .unwrap_or_else(|error| panic!("{error} in {output:?}"));

        (output.status.code().unwrap(), document)
    }

    /// Checks that adding a server fails, and returns the message.
    fn expect_failure(&self, code: &str, destination: &str, options: &[&str]) -> String {
        let (exit_code, document) = self.add(destination, options);
        assert_eq!(document["error"]["code"], code, "{document:#}");
        assert_eq!(exit_code, 4);
        assert_eq!(
            self.server_names(),
            Vec::<String>::new(),
            "the server was added"
        );

        document["error"]["message"].as_str().unwrap().to_owned()
    }

    /// Checks the server called `devbox`, and returns the text output.
    fn check_text(&self) -> String {
        let output = self.run(&["server", "check", "devbox"]);
        assert!(output.status.success(), "{output:?}");
        String::from_utf8(output.stdout).unwrap()
    }

    fn server_names(&self) -> Vec<String> {
        let output = self.run(&["server", "list", "--json"]);
        let document: Value = serde_json::from_slice(&output.stdout).unwrap();
        let servers = document["servers"].as_array().unwrap();
        servers
            .iter()
            .map(|server| server["name"].as_str().unwrap().to_owned())
            .collect()
    }

    fn connections(&self) -> PathBuf {
        self.directory.path().join("connections")
    }

    fn connection_count(&self) -> usize {
        let connections = fs::read_to_string(self.connections()).unwrap();
        connections.lines().count()
    }
}

impl Drop for Client {
    fn drop(&mut self) {
        let daemon_file = self.directory.path().join("state/yonder/daemon.json");
        if !daemon_file.exists() {
            return;
        }

        self.run(&["daemon", "stop"]);

        // On Windows, an exiting `ssh` process can briefly hold the daemon's directory open.
        for _ in 0..200 {
            if fs::remove_dir_all(self.directory.path()).is_ok() {
                break;
            }
            thread::sleep(Duration::from_millis(10));
        }
    }
}

fn server_port() -> String {
    std::env::var("YONDER_TEST_PORT").expect("run tests/ssh/run.sh")
}

fn keys() -> PathBuf {
    std::env::var_os("YONDER_TEST_KEYS")
        .expect("run tests/ssh/run.sh")
        .into()
}

/// Has git track a symlink at `path`, where it has checked out a text file with the target. This is what git
/// does when `core.symlinks` is `false`.
#[cfg(windows)]
fn check_out_symlink(repository: &Path, path: &str, target: &str) {
    fs::write(repository.join(path), target).unwrap();
    // The object does not have to exist.
    let entry = format!("120000,{},{path}", "1".repeat(40));
    let arguments = ["update-index", "--add", "--cacheinfo", &entry];
    test_git::run(repository, &arguments);
}

fn read(path: &Path) -> String {
    fs::read_to_string(path).unwrap()
}

mod success {
    use super::*;

    #[test]
    #[ignore = "needs tests/ssh/run.sh"]
    fn adds_a_server_that_answers() {
        let client = Client::new();

        let (exit_code, document) = client.add("tester@devbox", &[]);
        assert_eq!(exit_code, 0, "{document:#}");
        assert_eq!(document["server_version"], env!("CARGO_PKG_VERSION"));
        assert!(document["round_trip_ms"].is_number(), "{document:#}");

        assert_eq!(client.server_names(), ["devbox"]);
        assert_eq!(client.connection_count(), 1);
    }

    #[test]
    #[ignore = "needs tests/ssh/run.sh"]
    fn checks_a_server_from_the_configuration() {
        let client = Client::new();
        client.add("tester@devbox", &[]);
        let text = client.check_text();
        assert!(text.starts_with("devbox responded\n"), "{text}");
    }

    #[test]
    #[ignore = "needs tests/ssh/run.sh"]
    fn shows_the_data_root_of_a_sandboxed_server() {
        let client = Client::new();
        let (_, document) = client.add("tester@devbox", &[]);
        assert_eq!(document["server_root"], "/home/tester/yonder");
        assert_eq!(document["sandboxed"], true);

        let text = client.check_text();
        assert!(
            text.contains("data root       /home/tester/yonder\n"),
            "{text}"
        );
        assert!(text.contains("sandbox         active\n"), "{text}");
        assert!(!text.contains("warning"), "{text}");
    }

    #[test]
    #[ignore = "needs tests/ssh/run.sh"]
    fn warns_about_a_server_without_a_sandbox() {
        let client = Client::new();
        let options = ["--remote-command", "yonder-without-sandbox"];
        let (exit_code, document) = client.add("tester@devbox", &options);
        assert_eq!(exit_code, 0, "{document:#}");
        assert_eq!(document["sandboxed"], false);

        let text = client.check_text();
        assert!(text.contains("sandbox         none\n"), "{text}");
        assert!(
            text.contains("\nwarning: Yonder runs without a sandbox"),
            "{text}"
        );
    }

    #[test]
    #[ignore = "needs tests/ssh/run.sh"]
    fn finds_a_remote_command_with_special_characters() {
        let command = r#"/opt/it's a "$HOME" \ copy/yonder"#;
        let (exit_code, document) =
            Client::new().add("tester@devbox", &["--remote-command", command]);
        assert_eq!(exit_code, 0, "{document:#}");
    }

    #[test]
    #[ignore = "needs tests/ssh/run.sh"]
    fn finds_a_remote_command_in_the_home_directory() {
        let options = ["--remote-command", "~/bin/yonder-at-home"];
        let (exit_code, document) = Client::new().add("tester@devbox", &options);
        assert_eq!(exit_code, 0, "{document:#}");
    }

    #[test]
    #[ignore = "needs tests/ssh/run.sh"]
    fn overrides_settings_that_do_not_suit_yonder() {
        // `ssh` fails if it opens this port too, because of `ExitOnForwardFailure`.
        let taken_port = TcpListener::bind("127.0.0.1:0").unwrap();
        let settings = format!(
            "RemoteCommand echo from the configuration\n\
             LocalForward {} 127.0.0.1:1\n\
             ExitOnForwardFailure yes\n\
             ForwardX11 yes\n\
             PermitLocalCommand yes\n\
             LocalCommand echo connected\n",
            taken_port.local_addr().unwrap(),
        );

        let client = Client::new().with_settings(settings);
        let (exit_code, document) = client.add("tester@devbox", &[]);
        assert_eq!(exit_code, 0, "{document:#}");
    }

    #[cfg(unix)]
    #[test]
    #[ignore = "needs tests/ssh/run.sh"]
    fn does_not_forward_the_ssh_agent() {
        let directory = tempfile::tempdir().unwrap();
        let socket = directory.path().join("agent");
        let mut agent = Command::new("ssh-agent")
            .args(["-D", "-a"])
            .arg(&socket)
            .stdout(Stdio::null())
            .spawn()
            .unwrap();
        while !socket.exists() {
            thread::sleep(Duration::from_millis(10));
        }

        let settings = format!("ForwardAgent yes\nIdentityAgent {}\n", socket.display());
        let client = Client::new().with_settings(settings);

        // This command fails when it finds a forwarded agent.
        let options = ["--remote-command", "yonder-without-agent"];
        let (exit_code, document) = client.add("tester@devbox", &options);

        agent.kill().unwrap();
        agent.wait().unwrap();

        assert_eq!(exit_code, 0, "{document:#}");
    }

    /// `script` gives the command a terminal, and types the answer.
    #[cfg(unix)]
    #[test]
    #[ignore = "needs tests/ssh/run.sh"]
    fn asks_on_a_terminal_to_approve_an_unknown_host_key() {
        let client = Client::new().with_known_hosts("");
        let add = format!(
            "{} server add devbox tester@devbox --ssh {WRAPPER}",
            env!("CARGO_BIN_EXE_yonder")
        );

        // `ssh` drops what someone types before it asks.
        let script = r#"
            wait_for() { timeout 60 sh -c 'until grep -q "$0" "$1"; do sleep 0.05; done' "$1" "$2"; }
            touch "$1"
            (wait_for "continue connecting" "$1"; echo yes; wait_for "Added\|error" "$1") |
                script -qfec "$0" "$1""#;

        let printed = client.directory.path().join("printed");
        let output = Command::new("sh")
            .args(["-c", script, &add])
            .arg(printed)
            .envs(client.environment())
            .output()
            .unwrap();

        let text = String::from_utf8_lossy(&output.stdout);
        assert!(text.contains("Added devbox"), "{text}");
        assert!(read(&client.known_hosts).starts_with("yonder-test "));
    }
}

/// Tests of the daemon on a machine that its users reach over SSH.
#[cfg(unix)]
mod daemon {
    use super::*;

    /// Runs a script on the server, in a login with a terminal.
    fn on_server(client: &Client, script: &str) -> String {
        let output = Command::new("ssh")
            .arg("-F")
            .arg(client.ssh_config())
            .args(["-tt", "tester@devbox", script])
            .stdin(Stdio::null())
            .output()
            .unwrap();
        assert!(output.status.success(), "{output:?}");
        String::from_utf8(output.stdout).unwrap()
    }

    #[test]
    #[ignore = "needs tests/ssh/run.sh"]
    fn survives_the_login_that_started_it() {
        let client = Client::new();
        let in_directory = |command: &str| {
            let script = format!("XDG_STATE_HOME=~/survives yonder daemon {command} --json");
            serde_json::from_str::<Value>(&on_server(&client, &script)).unwrap()
        };

        let started = in_directory("start");
        let status = in_directory("status");
        in_directory("stop");

        assert_eq!(started["running"], true);
        assert_eq!(status["process_id"], started["process_id"]);
    }

    /// `ssh-add` connects to any socket, and says whether that worked.
    #[test]
    #[ignore = "needs tests/ssh/run.sh"]
    fn refuses_another_user() {
        use std::os::unix::process::CommandExt;

        let client = Client::new();
        on_server(&client, "XDG_STATE_HOME=~/refuses yonder daemon start");
        // Only the mode of the socket still keeps other users out.
        on_server(&client, "chmod 711 ~ ~/refuses ~/refuses/yonder");

        let connect = |user: &str| {
            let id_output = Command::new("id").args(["-u", user]).output().unwrap();
            let id = String::from_utf8(id_output.stdout)
                .unwrap()
                .trim()
                .parse()
                .unwrap();

            let output = Command::new("ssh-add")
                .arg("-l")
                .env("SSH_AUTH_SOCK", "/home/tester/refuses/yonder/daemon.sock")
                .uid(id)
                .output()
                .unwrap();
            String::from_utf8(output.stderr).unwrap()
        };

        let (ours, theirs) = (connect("tester"), connect("stranger"));
        on_server(&client, "chmod 700 ~/refuses/yonder");
        on_server(&client, "XDG_STATE_HOME=~/refuses yonder daemon stop");

        assert!(!ours.contains("Error connecting"), "{ours}");
        assert!(theirs.contains("Permission denied"), "{theirs}");
    }
}

#[path = "ssh/copy.rs"]
mod copy;
#[path = "ssh/exec.rs"]
mod exec;
#[path = "ssh/line.rs"]
mod line;
#[path = "ssh/sync.rs"]
mod syncs;
#[path = "ssh/watch.rs"]
mod watch;

/// Tests using the library directly, because no CLI command holds a connection open.
mod connection {
    use tokio::time::{Instant, timeout};
    use tokio_util::codec::FramedRead;
    use yonder::{
        protocol::{
            frame::{Frame, FrameCodec},
            hello::{ClientDetails, Role, greet_server},
            message::{Message, Reply, Request},
        },
        sync::id::Id,
        transport::{
            self, Connection,
            process::{Pipes, SshProcess},
            remote::DataRoot,
        },
    };

    use super::*;

    /// Connects to a server with the data root `~/locked`, and asks for the lock on it.
    async fn ask_for_root(client: &Client) -> Connection {
        let ssh = client.ssh("yonder serve --stdio --root ~/locked");
        let root = DataRoot::try_from("~/locked".to_owned()).unwrap();
        let connection = transport::connect(&ssh, &root).await.unwrap();
        assert!(connection.server.is_sandboxed);

        let request = Frame {
            request_id: 1,
            message: Request::OpenRoot {
                client: Id::random(),
            },
        };
        connection.link.outgoing.send(request).await.unwrap();

        connection
    }

    async fn expect_root(connection: &mut Connection) {
        let reply = connection.link.incoming.recv().await.unwrap();
        assert_eq!(reply.message, Reply::RootOpened);
    }

    #[tokio::test]
    #[ignore = "needs tests/ssh/run.sh"]
    async fn locks_the_data_root_until_it_ends() {
        let client = Client::new();
        let mut first = ask_for_root(&client).await;
        expect_root(&mut first).await;

        let (exit_code, document) = client.add("tester@devbox", &["--root", "~/locked"]);
        assert_eq!(exit_code, 0, "a check waits for the lock: {document:#}");

        let mut second = ask_for_root(&client).await;
        let early = timeout(Duration::from_millis(500), second.link.incoming.recv()).await;
        assert!(early.is_err(), "two clients hold the lock: {early:?}");

        drop(first);
        expect_root(&mut second).await;
    }

    #[tokio::test]
    #[ignore = "needs tests/ssh/run.sh"]
    async fn loses_its_server_process_when_the_client_is_frozen() {
        let client = Client::new();
        let ssh = client.ssh("yonder serve --stdio --root ~/frozen");
        let mut process = SshProcess::start(&ssh, Pipes::Ordinary).await.unwrap();
        let details = ClientDetails {
            role: Role::Primary,
        };
        let greeting = greet_server(process.stdout, &mut process.stdin, &details)
            .await
            .unwrap();

        let started = Instant::now();
        // From here the client neither reads nor writes, and `ssh` still runs.
        let _frames: FramedRead<_, FrameCodec<Message<Reply>>> = greeting.frames;

        let status = timeout(Duration::from_secs(20), process.child.wait())
            .await
            .expect("the server process still runs")
            .unwrap();
        assert_eq!(status.code(), Some(1));
        assert!(started.elapsed() > Duration::from_secs(14));

        let output = process.stderr.finish().await.to_string();
        assert!(output.contains("was silent for 15 seconds"), "{output}");
    }
}

/// Tests with an SSH configuration that shares connections. Windows' `ssh.exe` can't do that.
#[cfg(unix)]
mod shared_connection {
    use std::{
        io::{BufRead, BufReader},
        process::Child,
    };

    use super::*;

    /// Lets the `ssh` processes of a client share connections, and returns the path of the socket for that.
    pub fn share(client: Client) -> (Client, PathBuf) {
        let socket = client.directory.path().join("shared");
        let settings = format!("ControlMaster auto\nControlPath {}\n", socket.display());
        (client.with_settings(settings), socket)
    }

    fn create_sync(client: &Client, name: &str) {
        let (exit_code, document) = client.add("tester@devbox", &["--root", &format!("~/{name}")]);
        assert_eq!(exit_code, 0, "{document:#}");
        fs::create_dir(client.directory.path().join("my-project")).unwrap();
        assert_eq!(client.create().0, 0);
    }

    /// Starts an `ssh` of the user.
    fn ssh(client: &Client, arguments: &[&str]) -> Child {
        Command::new("ssh")
            .arg("-F")
            .arg(client.ssh_config())
            .args(arguments)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap()
    }

    /// Opens a connection of the user, which later `ssh` processes share.
    pub fn open(client: &Client, socket: &Path) -> Child {
        let mut opened = ssh(client, &["-N", "tester@devbox"]);
        while !socket.exists() {
            assert_eq!(opened.try_wait().unwrap(), None);
            thread::sleep(Duration::from_millis(20));
        }
        opened
    }

    /// Waits for the first line of output, which shows that the login has succeeded.
    fn wait_for_line(child: &mut Child) {
        let mut line = String::new();
        BufReader::new(child.stdout.as_mut().unwrap())
            .read_line(&mut line)
            .unwrap();
        assert_eq!(line, "started\n");
    }

    #[test]
    #[ignore = "needs tests/ssh/run.sh"]
    fn is_never_opened_by_yonder() {
        let (client, socket) = share(Client::new());
        create_sync(&client, "not-shared");
        let exec = ["exec", "my-project", "--server", "devbox"];
        let mut program = client
            .command(&[&exec[..], &["echo started; sleep 1000"]].concat())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        wait_for_line(&mut program);
        assert!(!socket.exists(), "Yonder shares its connection");

        let mut session = ssh(&client, &["tester@devbox", "echo started; cat"]);
        wait_for_line(&mut session);
        client.run(&["daemon", "stop"]);
        program.wait().unwrap();

        let mut input = session.stdin.take().unwrap();
        input.write_all(b"still here").unwrap();
        drop(input);
        let output = session.wait_with_output().unwrap();
        assert_eq!(output.stdout, b"still here");
        assert!(output.status.success(), "{output:?}");
    }

    /// The user can have logged in with a second factor, which Yonder can't ask for.
    #[test]
    #[ignore = "needs tests/ssh/run.sh"]
    fn is_used_while_the_user_keeps_it_open() {
        let (client, socket) = share(Client::new());
        let mut opened = open(&client, &socket);

        // No other connection can reach the server.
        let port = client.port.clone();
        let client = client.with_port("1");
        create_sync(&client, "shared-by-user");
        client.succeed(&["flush", "my-project"]);

        let client = client.with_port(&port);
        opened.kill().unwrap();
        opened.wait().unwrap();
        fs::write(client.directory.path().join("my-project/file"), "content").unwrap();
        client.succeed(&["flush", "my-project"]);
    }
}

/// Tests of logins for which the SSH server runs its own command, whatever the client asks for.
mod forced_command {
    use super::*;

    /// One login for each way to force a command, with the data root in that command.
    const LOGINS: [(&str, &str); 2] = [
        ("grouped@devbox", "/home/grouped/forced"),
        ("keyed@devbox", "/home/keyed/forced"),
    ];

    #[test]
    #[ignore = "needs tests/ssh/run.sh"]
    fn keeps_the_sandbox_when_the_client_asks_for_none() {
        let options = [
            "--root",
            "~/forced",
            "--remote-command",
            "yonder-without-sandbox",
        ];

        for (login, root) in LOGINS {
            let (exit_code, document) = Client::new().add(login, &options);
            assert_eq!(exit_code, 0, "{document:#}");
            assert_eq!(document["server_root"], root);
            assert_eq!(document["sandboxed"], true);
        }
    }

    #[test]
    #[ignore = "needs tests/ssh/run.sh"]
    fn reports_another_root_than_the_client_asked_for() {
        let options = ["--root", "~/other"];
        for (login, root) in LOGINS {
            let message = Client::new().expect_failure("server-root-mismatch", login, &options);
            assert!(message.contains(root), "{message}");
            assert!(message.contains("~/other"), "{message}");
        }
    }
}

/// Tests of a server whose kernel has no Landlock.
mod without_landlock {
    use super::*;

    #[test]
    #[ignore = "needs tests/ssh/run.sh"]
    fn reports_that_the_server_has_no_sandbox() {
        let (exit_code, document) = Client::new().add("tester@devbox", &[]);
        let error = &document["error"];
        assert_eq!(error["code"], "server-sandbox-unavailable", "{document:#}");
        assert_eq!(exit_code, 4);

        let message = error["message"].as_str().unwrap();
        assert!(message.contains("with Landlock enabled"), "{message}");
        let hint = error["hint"].as_str().unwrap();
        assert!(hint.contains("--no-sandbox"), "{hint}");
    }

    #[test]
    #[ignore = "needs tests/ssh/run.sh"]
    fn connects_when_the_server_turns_off_the_sandbox() {
        let options = ["--remote-command", "yonder-without-sandbox"];
        let (exit_code, document) = Client::new().add("tester@devbox", &options);
        assert_eq!(exit_code, 0, "{document:#}");
        assert_eq!(document["sandboxed"], false);
    }
}

mod failure {
    use super::*;

    #[test]
    #[ignore = "needs tests/ssh/run.sh"]
    fn reports_a_data_root_of_another_user() {
        let options = ["--root", "/srv/of-another-user"];
        let message =
            Client::new().expect_failure("server-root-unusable", "tester@devbox", &options);
        assert!(message.contains("is owned by another user"), "{message}");
    }

    #[test]
    #[ignore = "needs tests/ssh/run.sh"]
    fn reports_a_data_root_that_its_owner_cannot_read() {
        let options = ["--root", "/srv/unreadable"];
        let message =
            Client::new().expect_failure("server-root-unusable", "tester@devbox", &options);
        assert!(message.contains("chmod 700"), "{message}");
    }

    #[test]
    #[ignore = "needs tests/ssh/run.sh"]
    fn reports_another_user_who_controls_the_way_to_the_data_root() {
        for (root, controlled) in [
            ("/srv/of-stranger/link", "`/srv/of-stranger`"),
            ("/srv/links/of-stranger", "`/srv/links/of-stranger`"),
        ] {
            let options = ["--root", root];
            let message =
                Client::new().expect_failure("server-root-unusable", "tester@devbox", &options);
            assert!(message.contains(controlled), "{message}");
            assert!(message.contains("is owned by another user"), "{message}");
        }
    }

    #[test]
    #[ignore = "needs tests/ssh/run.sh"]
    fn reports_a_missing_binary() {
        let options = ["--remote-command", "yonder-absent"];
        let message =
            Client::new().expect_failure("server-binary-missing", "tester@devbox", &options);
        assert!(message.contains("yonder-absent"), "{message}");
    }

    #[test]
    #[ignore = "needs tests/ssh/run.sh"]
    fn reports_a_version_mismatch() {
        let options = ["--remote-command", "yonder-newer"];
        let message =
            Client::new().expect_failure("server-version-mismatch", "tester@devbox", &options);
        assert!(message.contains("Yonder 9.0.0"), "{message}");
    }

    #[test]
    #[ignore = "needs tests/ssh/run.sh"]
    fn reports_a_message_that_the_client_does_not_know() {
        let options = ["--remote-command", "yonder-other-build"];
        let message =
            Client::new().expect_failure("server-version-mismatch", "tester@devbox", &options);
        assert!(message.contains("does not recognise"), "{message}");
    }

    #[test]
    #[ignore = "needs tests/ssh/run.sh"]
    fn reports_a_startup_file_that_prints_text() {
        let message = Client::new().expect_failure("server-output-corrupt", "noisy@devbox", &[]);
        assert!(message.contains("Welcome to the server"), "{message}");
    }

    #[test]
    #[ignore = "needs tests/ssh/run.sh"]
    fn tries_a_refused_login_only_once() {
        let client = Client::new();
        let message = client.expect_failure("server-auth-failed", "stranger@devbox", &[]);
        assert!(
            message.contains("Permission denied (publickey)"),
            "{message}"
        );
        assert_eq!(client.connection_count(), 1);
    }

    #[test]
    #[ignore = "needs tests/ssh/run.sh"]
    fn tries_only_once_when_the_server_ends_the_login() {
        let client = Client::new();
        // Ubuntu's server answers "Too many authentication failures" here. Fedora's newer one does
        // not count a key that it only refuses, so it answers "Permission denied".
        client.expect_failure("server-auth-failed", "limited@devbox", &[]);
        assert_eq!(client.connection_count(), 1);
    }

    #[test]
    #[ignore = "needs tests/ssh/run.sh"]
    fn tries_only_once_when_the_server_drops_the_connection() {
        let server = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = server.local_addr().unwrap().port().to_string();
        thread::spawn(move || {
            for connection in server.incoming() {
                let mut connection = connection.unwrap();
                connection.write_all(b"SSH-2.0-OpenSSH_10.0\r\n").unwrap();
                // Reads the start of the key exchange, so that `ssh` is past its greeting.
                let _ = connection.read(&mut [0; 4096]);
            }
        });

        let client = Client::new().with_port(&port);
        let message = client.expect_failure("server-unreachable", "tester@devbox", &[]);
        assert!(!message.contains("printed nothing"), "{message}");
        assert_eq!(client.connection_count(), 1);
    }

    #[test]
    #[ignore = "needs tests/ssh/run.sh"]
    fn tries_only_once_when_ssh_reports_a_refused_login_without_exiting() {
        let client = Client::new();
        let output = client
            .command(&[
                "server",
                "add",
                "devbox",
                "tester@devbox",
                "--json",
                "--ssh",
                WRAPPER,
            ])
            .env("YONDER_TEST_REFUSE_AND_WAIT", "1")
            .output()
            .unwrap();

        let document: Value = serde_json::from_slice(&output.stdout).unwrap();
        assert_eq!(
            document["error"]["code"], "server-auth-failed",
            "{document:#}"
        );
        assert_eq!(client.connection_count(), 1);
    }

    #[test]
    #[ignore = "needs tests/ssh/run.sh"]
    fn reports_an_unknown_host_key() {
        let client = Client::new().with_known_hosts("");
        let message = client.expect_failure("server-unreachable", "tester@devbox", &[]);
        assert!(message.contains("host key is not in"), "{message}");
        assert_eq!(read(&client.known_hosts), "");
    }

    #[test]
    #[ignore = "needs tests/ssh/run.sh"]
    fn reports_a_changed_host_key() {
        // A well-formed key that no server has.
        let other_key = "yonder-test ssh-ed25519 \
            AAAAC3NzaC1lZDI1NTE5AAAAIAABAgMEBQYHCAkKCwwNDg8QERITFBUWFxgZGhscHR4f\n";
        let client = Client::new().with_known_hosts(other_key);
        let message = client.expect_failure("server-unreachable", "tester@devbox", &[]);
        assert!(message.contains("host key does not match"), "{message}");
    }

    #[test]
    #[ignore = "needs tests/ssh/run.sh"]
    fn reports_a_host_that_refuses_the_connection() {
        // Nothing listens on port 1.
        let client = Client::new().with_port("1");
        let message = client.expect_failure("server-unreachable", "tester@devbox", &[]);
        assert!(message.contains("Connection refused"), "{message}");
        assert_eq!(client.connection_count(), 1);
    }

    /// Without failing here, the daemon would keep using connections that `server check` should have
    /// closed.
    #[cfg(unix)]
    #[test]
    #[ignore = "needs tests/ssh/run.sh"]
    fn reports_a_daemon_that_does_not_hear_of_the_check() {
        let client = Client::new();
        client.add("tester@devbox", &[]);

        let start_output = client.run(&["daemon", "start", "--json"]);
        let started: Value = serde_json::from_slice(&start_output.stdout).unwrap();

        let signal = |name: &str| {
            let id = started["process_id"].to_string();
            let status = Command::new("kill").args(["-s", name, &id]).status();
            assert!(status.unwrap().success());
        };

        signal("STOP");
        let output = client.run(&["server", "check", "devbox", "--json"]);
        signal("CONT");

        let document: Value = serde_json::from_slice(&output.stdout).unwrap();
        assert_eq!(document["error"]["code"], "daemon-not-answering");
        assert_eq!(output.status.code(), Some(7));
    }

    #[test]
    #[ignore = "needs tests/ssh/run.sh"]
    fn stops_waiting_for_a_server_that_never_answers() {
        let options = ["--remote-command", "yonder-silent"];
        let message = Client::new().expect_failure("server-unreachable", "tester@devbox", &options);
        assert!(message.contains("within 15 seconds"), "{message}");
    }

    #[test]
    #[ignore = "needs tests/ssh/run.sh"]
    fn reports_a_server_that_the_input_never_reaches() {
        let options = ["--remote-command", "yonder-deaf"];
        let message = Client::new().expect_failure("server-unreachable", "tester@devbox", &options);
        assert!(
            message.contains("does not receive what the client sends"),
            "{message}"
        );
    }
}
