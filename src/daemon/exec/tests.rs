use std::{fs, future::pending};

use tokio::{
    io::{DuplexStream, duplex, split},
    sync::{Notify, mpsc},
    task::JoinHandle,
    time::timeout,
};
use tokio_io_timeout::TimeoutReader;
use tokio_util::codec::{FramedRead, FramedWrite};

use super::*;
use crate::{
    config::ServerName,
    daemon::{
        fake::{Condition, Network},
        servers::{Caller, DialHelper, MAX_HELPER_LOGINS},
    },
    ipc::sync::{NewSync, SyncRequest},
    protocol::{
        exec::{CHUNK_LENGTH, ShellCommand},
        frame::FrameCodec,
        message::{Failure, Reply, Request},
    },
    sync::chunks::tests::noise,
    transport::{
        error::ConnectError,
        link::{LinkError, QUEUE_LENGTH, SILENCE_LIMIT, link},
    },
};

mod ready_connections;

/// Upper bound so a test fails instead of waiting forever.
const TIME_LIMIT: Duration = Duration::from_secs(10);

/// The helper's side of a connection.
type Helper = Link<FromHelper, ToHelper>;

/// `yonder exec`, as the daemon sees it.
type Command = Frames<DuplexStream, Answer, ToProgram>;

/// A daemon with a sync `my-project` on the server `devbox`. The test takes the helper's side of each
/// connection.
struct Daemon {
    network: Network,
    syncs: Arc<Syncs>,
    helpers: mpsc::UnboundedReceiver<Helper>,
}

impl Daemon {
    async fn new() -> Self {
        let (dial, helpers) = dial();
        Self::with_dial(dial, helpers).await
    }

    async fn with_dial(dial: DialHelper, helpers: mpsc::UnboundedReceiver<Helper>) -> Self {
        let network = Network::new(&["buildbox", "devbox"]);
        fs::create_dir(network.path("my-project")).unwrap();
        fs::write(network.path("my-project/file"), "content").unwrap();

        let syncs = network.syncs_with_helper(dial);
        let daemon = Self {
            network,
            syncs,
            helpers,
        };

        daemon.create().await;
        daemon
    }

    async fn create(&self) {
        self.create_on([server()].into()).await;
    }

    async fn create_on(&self, servers: BTreeSet<ServerName>) {
        self.ask(SyncRequest::Create(NewSync {
            base: None,
            skipped: None,
            name: name(),
            directory: self.network.path("my-project"),
            servers,
            is_watched: false,
            keeps_remote: false,
        }))
        .await;
    }

    async fn ask(&self, request: SyncRequest) {
        let answer = self.syncs.answer(request).await;
        assert!(answer.starts_with(r#"{"Ok""#), "{answer}");
    }

    /// Starts the sync without a watch.
    async fn start(&self) {
        self.ask(SyncRequest::Start {
            name: name(),
            is_watched: false,
            keeps_remote: None,
        })
        .await;
    }

    /// Returns the content of a synced file on the server.
    fn on_server(&self, path: &str) -> Option<String> {
        fs::read_to_string(self.network.path("devbox/my-project").join(path)).ok()
    }

    fn exec(&self) -> (Command, JoinHandle<()>) {
        let (near, far) = duplex(1024);
        let request = ExecRequest {
            sync: name(),
            server: server(),
            command: ShellCommand::Text(b"make".to_vec()),
            has_input: true,
        };

        let syncs = Arc::clone(&self.syncs);
        let run = tokio::spawn(async move { run(request, frames(far), &syncs).await });
        (frames(near), run)
    }

    /// Starts a command and advances it until the remote program has started.
    async fn exec_started(&mut self) -> (Command, JoinHandle<()>, Helper) {
        let (mut command, run) = self.exec();

        // The daemon can wait 15 seconds after an automatic login that failed.
        let mut helper = timeout(3 * TIME_LIMIT, self.helpers.recv())
            .await
            .expect("no login to the helper")
            .unwrap();

        let message = helper.incoming.recv().await.unwrap().message;
        let ToHelper::Start(start) = message else {
            panic!("{message:?}");
        };

        let record_path = self.network.path("devbox/.yonder/syncs/my-project.json");
        let record = fs::read_to_string(record_path).unwrap();
        assert!(record.contains(start.sync.id.as_str()), "{start:?}");

        send(&helper, FromProgram::Started).await;
        assert_eq!(next(&mut command.incoming).await, Some(Answer::Starting));
        assert_eq!(receive(&mut command).await, FromProgram::Started);

        (command, run, helper)
    }
}

/// Returns a helper dial function and the receiver for the helper side of each connection.
fn dial() -> (DialHelper, mpsc::UnboundedReceiver<Helper>) {
    let (connected, helpers) = mpsc::unbounded_channel();
    let dial: DialHelper = Box::new(move |_| {
        let helper = connect(&connected);
        Box::pin(async { Ok(helper) })
    });
    (dial, helpers)
}

/// Creates a connected pair, returning the daemon's side and sending the helper's side to `connected`.
fn connect(connected: &mpsc::UnboundedSender<Helper>) -> HelperConnection {
    let (near, far) = duplex(1024);
    connected.send(join(far).0).unwrap();
    let (link, ended) = join(near);
    HelperConnection {
        link,
        ended,
        ssh: None,
    }
}

fn join<Ours, Theirs>(
    stream: DuplexStream,
) -> (Link<Ours, Theirs>, JoinHandle<Result<(), LinkError>>)
where
    Ours: serde::Serialize + Send + 'static,
    Theirs: serde::de::DeserializeOwned + Send + 'static,
{
    let (reader, writer) = split(stream);
    let reader = Box::pin(TimeoutReader::new(reader));
    let (link, carry) = link(
        FramedRead::new(reader, FrameCodec::new()),
        writer,
        Some(SILENCE_LIMIT),
        QUEUE_LENGTH,
    );
    (link, tokio::spawn(carry))
}

fn frames<Theirs, Ours>(stream: DuplexStream) -> Frames<DuplexStream, Theirs, Ours> {
    let (reader, writer) = split(stream);
    Frames {
        incoming: FramedRead::new(reader, FrameCodec::new()),
        outgoing: FramedWrite::new(writer, FrameCodec::new()),
    }
}

fn name() -> SyncName {
    "my-project".to_owned().try_into().unwrap()
}

fn server() -> ServerName {
    "devbox".to_owned().try_into().unwrap()
}

fn delete() -> SyncRequest {
    delete_on([].into())
}

fn delete_on(servers: BTreeSet<ServerName>) -> SyncRequest {
    SyncRequest::Delete {
        name: name(),
        servers,
        skips_unreachable: false,
        is_confirmed: true,
    }
}

async fn send(helper: &Helper, message: FromProgram) {
    let message = FromHelper::FromProgram(message);
    helper.outgoing.send(frame(message)).await.unwrap();
}

async fn receive(command: &mut Command) -> FromProgram {
    match next(&mut command.incoming).await {
        Some(Answer::FromProgram(message)) => message,
        other => panic!("{other:?}"),
    }
}

/// Waits for the error that ends a command.
async fn error(command: &mut Command) -> CliError {
    loop {
        let answer = timeout(TIME_LIMIT, next(&mut command.incoming)).await;
        match answer.expect("no answer") {
            Some(Answer::Starting) => {}
            Some(Answer::Failed(error)) => return error,
            other => panic!("{other:?}"),
        }
    }
}

/// Asserts that the next message sent to the helper is `ToHelper::End`.
async fn expect_end(helper: &mut Helper) {
    let received = timeout(TIME_LIMIT, helper.incoming.recv())
        .await
        .expect("nothing ends the program")
        .unwrap();
    assert_eq!(received.message, ToHelper::End);
}

mod before_the_start {
    use super::*;

    #[tokio::test]
    async fn flushes_the_sync() {
        let mut daemon = Daemon::new().await;
        let (_command, _run) = daemon.exec();

        let mut helper = daemon.helpers.recv().await.unwrap();
        let message = helper.incoming.recv().await.unwrap().message;
        let ToHelper::Start(start) = message else {
            panic!("{message:?}");
        };

        let copy = daemon.network.path("devbox/my-project/file");
        assert_eq!(fs::read(copy).unwrap(), b"content");
        assert_eq!(start.sync.name, name());
        assert_eq!(start.command, ShellCommand::Text(b"make".to_vec()));
        assert!(start.has_input);
    }

    /// The first upload would mix old and new content, so the client abandons it and sends the file again.
    #[tokio::test]
    async fn sends_a_large_file_again_that_the_user_saves_during_its_upload() {
        let mut daemon = Daemon::new().await;
        let file = daemon.network.path("my-project/large");

        // Larger than the outgoing queue to the server, so the client is still reading the file when it
        // changes.
        let mut content = noise(1, 4_000_000);
        fs::write(&file, &content).unwrap();

        *content.last_mut().unwrap() ^= 1;
        let is_file_start = |request: &Request| matches!(request, Request::StartFile { .. });
        let saved = content.clone();
        daemon.network.before("devbox", is_file_start, move || {
            fs::write(file, saved).unwrap();
        });

        let changes_before = daemon.network.change_count("devbox");
        daemon.exec_started().await;

        let copy = daemon.network.path("devbox/my-project/large");
        assert!(fs::read(copy).unwrap() == content);

        // The small file comes in a message of its own.
        assert_eq!(daemon.network.change_count("devbox"), changes_before + 3);
    }

    #[tokio::test]
    async fn starts_nothing_when_the_flush_fails() {
        let mut daemon = Daemon::new().await;
        let in_the_way = daemon.network.path("devbox/my-project/file");
        fs::write(in_the_way, "someone's").unwrap();

        let (mut command, _run) = daemon.exec();
        assert_eq!(error(&mut command).await.code, "path-blocked");

        let mut helper = daemon.helpers.recv().await.unwrap();
        assert!(helper.incoming.recv().await.is_none());
    }

    #[tokio::test]
    async fn does_not_connect_for_a_stopped_sync() {
        let mut daemon = Daemon::new().await;
        daemon.ask(SyncRequest::Stop { name: name() }).await;

        let (mut command, _run) = daemon.exec();
        assert_eq!(error(&mut command).await.code, "sync-stopped");
        assert!(daemon.helpers.try_recv().is_err());
    }

    /// The hint for an unknown server tells the user to add it again, which would be wrong when the config
    /// file is missing.
    #[tokio::test]
    async fn says_that_the_configuration_file_is_missing() {
        let daemon = Daemon::new().await;
        fs::remove_file(daemon.network.config_path()).unwrap();
        let (mut command, _run) = daemon.exec();
        assert_eq!(error(&mut command).await.code, "config-missing");
    }

    /// An SSH server can block this machine after a few refused logins.
    #[tokio::test]
    async fn does_not_log_in_again_when_the_server_refuses_the_login() {
        let mut daemon = Daemon::new().await;
        daemon.network.set("devbox", Condition::RefusesLogins);
        daemon.network.cut("devbox").await;

        for _ in 0..2 {
            let (mut command, _run) = daemon.exec();
            assert_eq!(error(&mut command).await.code, "server-auth-failed");
        }
        assert!(daemon.helpers.try_recv().is_err());
    }

    /// Returns a daemon whose helper logins wait on the returned `Notify`, along with a channel that reports
    /// each dial.
    pub(super) async fn with_slow_login() -> (Daemon, mpsc::UnboundedReceiver<()>, Arc<Notify>) {
        let (connected, helpers) = mpsc::unbounded_channel();
        let (dialled, dials) = mpsc::unbounded_channel();
        let login = Arc::new(Notify::new());

        let dial: DialHelper = Box::new({
            let login = Arc::clone(&login);
            move |_| {
                dialled.send(()).unwrap();
                let (login, connected) = (Arc::clone(&login), connected.clone());
                Box::pin(async move {
                    login.notified().await;
                    Ok(connect(&connected))
                })
            }
        });

        (Daemon::with_dial(dial, helpers).await, dials, login)
    }

    async fn expect_no_request(daemon: &mut Daemon) {
        let mut helper = daemon.helpers.recv().await.unwrap();
        let request = timeout(TIME_LIMIT, helper.incoming.recv()).await;
        assert!(request.expect("the connection is open").is_none());
    }

    #[tokio::test(start_paused = true)]
    async fn starts_nothing_after_the_command_has_gone_during_the_login() {
        let (mut daemon, mut dials, login) = with_slow_login().await;

        // The daemon could notice the login first by chance.
        for _ in 0..20 {
            let (command, run) = daemon.exec();
            dials.recv().await.unwrap();
            // Wait for the flush to finish so only the helper login is still pending.
            tokio::time::sleep(Duration::from_secs(1)).await;

            // No tasks run between these two lines, simulating the daemon being suspended.
            drop(command);
            login.notify_waiters();
            tokio::time::sleep(Duration::from_secs(1)).await;

            if let Ok(mut helper) = daemon.helpers.try_recv() {
                let request = helper.incoming.recv().await;
                assert!(request.is_none(), "{request:?}");
            }

            run.await.unwrap();
        }
    }

    #[tokio::test]
    async fn starts_nothing_after_the_command_has_gone_right_before_the_request() {
        let mut daemon = Daemon::new().await;

        // Repeat because the daemon could notice the closed command first by chance.
        for _ in 0..20 {
            let (mut command, run) = daemon.exec();
            assert_eq!(next(&mut command.incoming).await, Some(Answer::Starting));

            drop(command);
            run.await.unwrap();
            expect_no_request(&mut daemon).await;
        }
    }

    /// The server can stall while working, or send `Reply::Working` indefinitely on purpose.
    #[tokio::test(start_paused = true)]
    async fn gives_way_to_a_stop_when_the_command_has_gone() {
        let daemon = Daemon::new().await;

        let replies = |request: &Request| match request {
            Request::CompareIndex { .. } => vec![Reply::Working],
            _ => Vec::new(),
        };
        daemon.network.set("devbox", Condition::Answers(replies));
        daemon.network.cut("devbox").await;

        let (command, _run) = daemon.exec();
        tokio::time::sleep(Duration::from_secs(20)).await;
        drop(command);

        let stop = daemon.ask(SyncRequest::Stop { name: name() });
        timeout(Duration::from_secs(180), stop)
            .await
            .expect("the flush did not give way");
    }

    /// Otherwise, in-flight logins for a stopped sync would hold login slots needed by other syncs.
    #[tokio::test(start_paused = true)]
    async fn gives_up_the_login_when_the_sync_is_stopped() {
        let (daemon, commands, mut dials) = with_full_logins().await;

        // Waits for a free login slot.
        let (mut last, _run) = daemon.exec();
        tokio::time::sleep(Duration::from_secs(1)).await;

        daemon.ask(SyncRequest::Stop { name: name() }).await;
        for (mut command, _run) in commands {
            assert_eq!(error(&mut command).await.code, "sync-stopped");
        }

        let error = error(&mut last).await;
        assert_eq!(error.code, "sync-stopped");
        // The flush has ended by then.
        let expected = "`my-project` was stopped, so the program was not started";
        assert_eq!(error.message, expected);
        assert!(dials.try_recv().is_err(), "another login");

        daemon.start().await;
        let (_command, _run) = daemon.exec();
        timeout(TIME_LIMIT, dials.recv())
            .await
            .expect("the places are still taken")
            .unwrap();
    }

    /// The user can edit files between stopping and starting the sync, and the earlier command must not copy
    /// them.
    #[tokio::test(start_paused = true)]
    async fn copies_nothing_after_the_sync_was_stopped_and_started_during_the_connection() {
        let daemon = Daemon::new().await;
        daemon.network.cut("devbox").await;
        // Give the daemon time to notice the closed connection.
        tokio::time::sleep(Duration::from_secs(1)).await;
        daemon.network.set_delay("devbox", Duration::from_secs(5));

        let (mut command, _run) = daemon.exec();
        tokio::time::sleep(Duration::from_secs(1)).await;

        daemon.ask(SyncRequest::Stop { name: name() }).await;
        fs::write(daemon.network.path("my-project/file"), "newer").unwrap();
        daemon.start().await;
        assert_eq!(error(&mut command).await.code, "sync-stopped");

        tokio::time::sleep(Duration::from_secs(600)).await;
        assert_eq!(daemon.on_server("file"), None);
    }

    /// Stop and start queued ahead of `exec`, so they run before its flush gets a turn.
    #[tokio::test(start_paused = true)]
    async fn copies_nothing_after_the_sync_was_stopped_and_started_before_the_turn_of_the_flush() {
        let daemon = Daemon::new().await;
        let turn = daemon.syncs.lone_turn(&name()).await;

        let others = async {
            tokio::join!(
                daemon.ask(SyncRequest::Stop { name: name() }),
                daemon.start()
            )
        };

        let command = async {
            tokio::time::sleep(Duration::from_secs(1)).await;
            let (mut command, _run) = daemon.exec();
            tokio::time::sleep(Duration::from_secs(1)).await;
            drop(turn);
            assert_eq!(error(&mut command).await.code, "sync-stopped");
        };

        tokio::join!(others, command);
        tokio::time::sleep(Duration::from_secs(600)).await;
        assert_eq!(daemon.on_server("file"), None);
    }

    #[tokio::test]
    async fn starts_nothing_in_another_sync_that_got_the_name_during_the_login() {
        let (daemon, mut dials, _login) = with_slow_login().await;

        let (mut command, _run) = daemon.exec();
        dials.recv().await.unwrap();
        while !daemon.network.path("devbox/my-project/file").exists() {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }

        daemon.ask(delete()).await;
        daemon.create().await;
        assert_eq!(error(&mut command).await.code, "sync-not-found");
    }

    /// The primary connection can stay open even after the server's hostname points to another machine.
    #[tokio::test]
    async fn starts_nothing_in_another_directory_than_that_of_the_flush() {
        let mut daemon = Daemon::new().await;
        let (mut command, _run) = daemon.exec();

        let mut helper = daemon.helpers.recv().await.unwrap();
        let ToHelper::Start(start) = helper.incoming.recv().await.unwrap().message else {
            panic!("it asks for something else");
        };

        assert_eq!(start.directory.boot_id, "devbox");
        #[cfg(has_server)]
        {
            use std::os::unix::fs::MetadataExt;
            let copy = fs::metadata(daemon.network.path("devbox/my-project")).unwrap();
            let id = start.directory.id;
            assert_eq!((id.device, id.inode), (copy.dev(), copy.ino()));
        }

        let login_count = daemon.network.login_count("devbox");
        let answer = FromHelper::NotStarted(NotStarted::OtherDirectory);
        helper.outgoing.send(frame(answer)).await.unwrap();
        assert_eq!(error(&mut command).await.code, "server-changed");

        daemon.exec_started().await;
        assert_eq!(daemon.network.login_count("devbox"), login_count + 1);
    }

    #[tokio::test]
    async fn keeps_a_newer_connection_when_the_helper_was_too_late() {
        let mut daemon = Daemon::new().await;
        let (mut command, _run) = daemon.exec();
        let mut helper = daemon.helpers.recv().await.unwrap();
        helper.incoming.recv().await.unwrap();

        daemon.network.set_boot_id("devbox", Some("another"));
        daemon.network.cut("devbox").await;
        daemon.exec_started().await;

        let login_count = daemon.network.login_count("devbox");
        let answer = FromHelper::NotStarted(NotStarted::OtherDirectory);
        helper.outgoing.send(frame(answer)).await.unwrap();
        assert_eq!(error(&mut command).await.code, "server-changed");

        daemon.exec_started().await;
        assert_eq!(daemon.network.login_count("devbox"), login_count);
    }

    /// Without a boot ID, the daemon could not detect that the helper reached a different machine.
    #[tokio::test]
    async fn starts_nothing_on_a_server_that_hides_its_boot_id() {
        let mut daemon = Daemon::new().await;
        daemon.network.set_boot_id("devbox", None);
        daemon.network.cut("devbox").await;

        let (mut command, _run) = daemon.exec();
        assert_eq!(error(&mut command).await.code, "exec-unavailable");
        assert!(daemon.network.path("devbox/my-project/file").exists());
        expect_no_request(&mut daemon).await;
    }

    /// The outgoing queue to the helper rejects the request once the connection is already closed.
    #[tokio::test(start_paused = true)]
    async fn says_that_nothing_has_run_when_the_connection_is_already_lost() {
        let (mut daemon, mut dials, login) = with_slow_login().await;

        let (mut command, _run) = daemon.exec();
        dials.recv().await.unwrap();

        // Wait for the flush to finish so only the helper login is still pending.
        tokio::time::sleep(Duration::from_secs(1)).await;
        let turn = daemon.syncs.lone_turn(&name()).await;
        login.notify_one();

        assert_eq!(next(&mut command.incoming).await, Some(Answer::Starting));
        drop(daemon.helpers.recv().await.unwrap());
        tokio::time::sleep(Duration::from_secs(1)).await;
        drop(turn);

        let error = error(&mut command).await;
        assert_eq!(error.code, "server-connection-lost");
        assert!(error.hint.unwrap().contains("Nothing has run"));
    }

    /// Returns a daemon whose helper logins hang forever, commands filling every login slot, and a channel
    /// that reports each dial.
    async fn with_full_logins() -> (
        Daemon,
        Vec<(Command, JoinHandle<()>)>,
        mpsc::UnboundedReceiver<()>,
    ) {
        let (_, helpers) = mpsc::unbounded_channel();
        let (dialled, mut dials) = mpsc::unbounded_channel();
        let dial: DialHelper = Box::new(move |_| {
            dialled.send(()).unwrap();
            Box::pin(pending())
        });

        let daemon = Daemon::with_dial(dial, helpers).await;
        let commands = (0..MAX_HELPER_LOGINS).map(|_| daemon.exec()).collect();
        for _ in 0..MAX_HELPER_LOGINS {
            dials.recv().await.unwrap();
        }

        (daemon, commands, dials)
    }

    /// An SSH server can block this machine after a few refused logins.
    #[tokio::test(start_paused = true)]
    async fn does_not_log_in_after_a_wait_in_which_the_server_refused_another_login() {
        let (daemon, commands, mut dials) = with_full_logins().await;
        let (mut last, _run) = daemon.exec();
        // Wait for the flush to finish so this command is waiting only for a login slot.
        tokio::time::sleep(Duration::from_secs(1)).await;

        daemon.network.set("devbox", Condition::RefusesLogins);
        daemon.network.cut("devbox").await;
        let refused = daemon
            .syncs
            .servers
            .primary(&server(), Caller::Command)
            .await;
        assert_eq!(refused.err().unwrap().code, "server-auth-failed");

        // Dropping these commands cancels their pending logins and frees the slots.
        drop(commands);
        assert_eq!(error(&mut last).await.code, "server-auth-failed");
        assert!(dials.try_recv().is_err(), "another login");
    }

    #[tokio::test(start_paused = true)]
    async fn logs_in_at_most_four_times_at_once() {
        let (daemon, mut commands, mut dials) = with_full_logins().await;
        let (_last, _run) = daemon.exec();
        let early = timeout(Duration::from_secs(1), dials.recv()).await;
        assert!(early.is_err(), "too many logins");

        // Dropping one command cancels its pending login and frees a slot.
        commands.pop();
        timeout(TIME_LIMIT, dials.recv())
            .await
            .expect("the last command does not log in")
            .unwrap();
    }
}

/// Tests where helper logins fail while the sync's primary connection stays open.
mod failed_login {
    use tokio::time::advance;

    use super::*;

    /// Returns a daemon whose helper logins fail with `fail`, and a channel that records each dial.
    async fn failing(fail: fn() -> ConnectError) -> (Daemon, mpsc::UnboundedReceiver<()>) {
        let (_, helpers) = mpsc::unbounded_channel();
        let (dialled, dials) = mpsc::unbounded_channel();
        let dial: DialHelper = Box::new(move |_| {
            dialled.send(()).unwrap();
            Box::pin(async move { Err(fail()) })
        });

        (Daemon::with_dial(dial, helpers).await, dials)
    }

    async fn expect_error(daemon: &Daemon, code: &str) {
        let (mut command, _run) = daemon.exec();
        assert_eq!(error(&mut command).await.code, code);
    }

    #[tokio::test(start_paused = true)]
    async fn is_not_repeated_before_the_user_has_reached_the_server() {
        let (daemon, mut dials) = failing(|| ConnectError::LoginFailed(Default::default())).await;
        for _ in 0..3 {
            expect_error(&daemon, "server-auth-failed").await;
            advance(Duration::from_secs(24 * 60 * 60)).await;
        }
        assert_eq!(dials.len(), 1);

        dials.recv().await.unwrap();
        daemon
            .ask(SyncRequest::ServerChanged { server: server() })
            .await;
        expect_error(&daemon, "server-auth-failed").await;
        assert_eq!(dials.len(), 1);
    }

    /// Two commands log in concurrently, and only the first login is refused while the second loses its
    /// connection.
    #[tokio::test(start_paused = true)]
    async fn that_was_refused_counts_more_than_a_later_failure() {
        let (_, helpers) = mpsc::unbounded_channel();
        let (dialled, mut dials) = mpsc::unbounded_channel();
        let dial: DialHelper = Box::new(move |_| {
            let (fail, failed) = tokio::sync::oneshot::channel();
            dialled.send(fail).unwrap();
            Box::pin(async { Err(failed.await.unwrap()) })
        });

        let daemon = Daemon::with_dial(dial, helpers).await;
        let (mut first, _run) = daemon.exec();
        let (mut second, _run) = daemon.exec();

        let refused = dials.recv().await.unwrap();
        let lost = dials.recv().await.unwrap();
        let refusal = ConnectError::LoginFailed(Default::default());
        refused.send(refusal).ok().unwrap();

        // Either command can have the login that was refused.
        let error_code = select! {
            error = error(&mut first) => error.code,
            error = error(&mut second) => error.code,
        };
        assert_eq!(error_code, "server-auth-failed");

        lost.send(ConnectError::Closed(Default::default()))
            .ok()
            .unwrap();
        advance(Duration::from_secs(16)).await;
        expect_error(&daemon, "server-auth-failed").await;
    }

    #[tokio::test(start_paused = true)]
    async fn keeps_the_sync_from_logging_in_as_well() {
        let (daemon, _dials) = failing(|| ConnectError::LoginFailed(Default::default())).await;
        expect_error(&daemon, "server-auth-failed").await;

        daemon.network.cut("devbox").await;
        expect_error(&daemon, "server-auth-failed").await;
        assert_eq!(daemon.network.login_count("devbox"), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn is_repeated_after_15_seconds_when_the_connection_failed() {
        let (daemon, dials) = failing(|| ConnectError::Closed(Default::default())).await;
        for _ in 0..2 {
            expect_error(&daemon, "server-unreachable").await;
        }
        assert_eq!(dials.len(), 1);

        advance(Duration::from_secs(15)).await;
        expect_error(&daemon, "server-unreachable").await;
        assert_eq!(dials.len(), 2);
    }
}

mod while_it_runs {
    use super::*;

    #[tokio::test]
    async fn passes_on_the_output_until_the_program_ends() {
        let mut daemon = Daemon::new().await;
        let (mut command, run, helper) = daemon.exec_started().await;

        let messages = || {
            [
                FromProgram::Output(b"\0out".to_vec()),
                FromProgram::Errors(b"\xfferr".to_vec()),
                FromProgram::Ended { status: 42 },
            ]
        };
        for message in messages() {
            send(&helper, message).await;
        }

        for message in messages() {
            let answer = receive(&mut command).await;
            assert_eq!(answer, message);
        }

        drop(command);
        run.await.unwrap();
    }

    #[tokio::test]
    async fn passes_on_what_the_command_sends() {
        let mut daemon = Daemon::new().await;
        let (mut command, _run, mut helper) = daemon.exec_started().await;

        let messages = || {
            [
                ToProgram::Input(b"\0in".to_vec()),
                ToProgram::Interrupt,
                ToProgram::EndInput,
            ]
        };
        for message in messages() {
            command.outgoing.send(frame(message)).await.unwrap();
        }

        for message in messages() {
            let received = helper.incoming.recv().await.unwrap().message;
            assert_eq!(received, ToHelper::ToProgram(message));
        }
    }

    #[tokio::test(start_paused = true)]
    async fn keeps_only_a_little_output_for_a_slow_command() {
        let mut daemon = Daemon::new().await;
        let (mut command, _run, helper) = daemon.exec_started().await;

        let mut sent = 0;
        let chunk = || FromHelper::FromProgram(FromProgram::Output(vec![7; CHUNK_LENGTH]));
        // Long enough for either side to give up a connection that it thinks is dead.
        let patience = Duration::from_secs(60);
        while let Ok(result) = timeout(patience, helper.outgoing.send(frame(chunk()))).await {
            result.unwrap();
            sent += 1;
        }

        // Messages already in flight between the two queues can also fit on top of the queue capacity.
        let queued = 1 + QUEUE_LENGTH;
        assert!((queued..queued + 8).contains(&sent), "{sent}");

        for _ in 0..sent {
            let answer = receive(&mut command).await;
            assert_eq!(answer, FromProgram::Output(vec![7; CHUNK_LENGTH]));
        }
    }

    /// Otherwise a remote program could start after `yonder sync stop` has already returned.
    #[tokio::test(start_paused = true)]
    async fn keeps_the_sync_from_being_stopped_until_the_server_has_answered() {
        let mut daemon = Daemon::new().await;
        let (_command, _run) = daemon.exec();
        let mut helper = daemon.helpers.recv().await.unwrap();
        helper.incoming.recv().await.unwrap();

        let stop = daemon.ask(SyncRequest::Stop { name: name() });
        tokio::pin!(stop);
        let early = timeout(Duration::from_secs(1), &mut stop).await;
        assert!(early.is_err(), "the server has not answered");

        send(&helper, FromProgram::Started).await;
        timeout(TIME_LIMIT, stop)
            .await
            .expect("it waits for the program");
    }

    #[tokio::test]
    async fn goes_on_when_the_sync_is_stopped() {
        let mut daemon = Daemon::new().await;
        let (mut command, _run, helper) = daemon.exec_started().await;

        daemon.ask(SyncRequest::Stop { name: name() }).await;
        send(&helper, FromProgram::Ended { status: 0 }).await;
        let answer = receive(&mut command).await;
        assert_eq!(answer, FromProgram::Ended { status: 0 });
    }
}

mod early_end {
    use super::*;

    #[tokio::test]
    async fn ends_the_program_when_the_command_has_gone() {
        let mut daemon = Daemon::new().await;
        let (command, run, mut helper) = daemon.exec_started().await;

        drop(command);
        expect_end(&mut helper).await;
        assert!(!run.is_finished());

        // The program can print more than all queues hold while it ends.
        for _ in 0..100 {
            send(&helper, FromProgram::Output(vec![7; CHUNK_LENGTH])).await;
        }

        drop(helper);
        run.await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn stops_waiting_for_a_helper_that_does_not_end_the_program() {
        let mut daemon = Daemon::new().await;
        let (command, run, _helper) = daemon.exec_started().await;
        drop(command);
        timeout(Duration::from_secs(11), run)
            .await
            .unwrap()
            .unwrap();
    }

    /// The server itself waits for running programs to exit before deleting the sync.
    #[tokio::test]
    async fn ends_the_program_when_the_sync_is_deleted() {
        let mut daemon = Daemon::new().await;
        let (mut command, _run, mut helper) = daemon.exec_started().await;

        daemon.ask(delete()).await;
        expect_end(&mut helper).await;
        drop(helper);
        assert_eq!(error(&mut command).await.code, "sync-deleted");
    }

    #[tokio::test]
    async fn ends_the_program_only_on_a_server_that_is_removed() {
        let mut daemon = Daemon::new().await;
        let other: ServerName = "buildbox".to_owned().try_into().unwrap();
        daemon.create_on([server(), other.clone()].into()).await;
        let (mut command, _run, mut helper) = daemon.exec_started().await;

        daemon.ask(delete_on([other.clone()].into())).await;
        send(&helper, FromProgram::Started).await;
        assert_eq!(receive(&mut command).await, FromProgram::Started);

        daemon.create_on([server(), other].into()).await;
        daemon.ask(delete_on([server()].into())).await;
        expect_end(&mut helper).await;
    }

    #[tokio::test]
    async fn reports_a_lost_connection() {
        let mut daemon = Daemon::new().await;
        let (mut command, _run, helper) = daemon.exec_started().await;
        drop(helper);
        assert_eq!(error(&mut command).await.code, "exec-outcome-unknown");
    }

    #[tokio::test]
    async fn reports_a_program_that_did_not_start() {
        let mut daemon = Daemon::new().await;
        let (mut command, _run) = daemon.exec();
        let helper = daemon.helpers.recv().await.unwrap();

        let reason = NotStarted::Shell(Failure("no\x1b such file".to_owned()));
        let message = frame(FromHelper::NotStarted(reason));
        helper.outgoing.send(message).await.unwrap();

        let error = error(&mut command).await;
        assert_eq!(error.code, "program-not-started");
        let expected =
            r#"could not start the login shell on devbox. The server says: "no\u{1b} such file""#;
        assert_eq!(error.message, expected);
    }
}

/// Tests of a watched sync that the daemon flushes automatically.
mod watched_sync {
    use tokio::time::{Instant, sleep};

    use super::*;
    use crate::{daemon::watcher::ChangeKind, ipc::sync::FlushedSyncs};

    /// Longer than the pause before an automatic flush and the rest after a quick one.
    const SOON: Duration = Duration::from_secs(3);
    const HOUR: Duration = Duration::from_secs(60 * 60);

    impl Daemon {
        async fn watched() -> Self {
            Self::new().await.watch().await
        }

        async fn watch(self) -> Self {
            self.ask(SyncRequest::Start {
                name: name(),
                is_watched: true,
                keeps_remote: None,
            })
            .await;
            sleep(SOON).await;
            assert_eq!(self.on_server("file").as_deref(), Some("content"));
            self
        }

        fn edit(&self, path: &str, content: &str) {
            fs::write(self.network.path("my-project").join(path), content).unwrap();
            let watchers = &self.network.watchers;
            watchers.report_change(path, ChangeKind::Modified);
        }

        /// Closes the primary connection to `devbox` after setting its simulated condition.
        async fn lose_connection(&self, condition: Condition) {
            self.network.set("devbox", condition);
            self.network.cut("devbox").await;
        }
    }

    /// The daemon opens automatic connections only to servers that a user command has tried to reach.
    #[tokio::test(start_paused = true)]
    async fn is_copied_again_after_a_program_has_used_the_server() {
        let mut daemon = Daemon::watched().await;

        let (dial, helpers) = dial();
        daemon.syncs = daemon.network.syncs_with_helper(dial);
        daemon.helpers = helpers;
        daemon.syncs.watch_all().await;

        daemon.edit("file", "first");
        sleep(HOUR).await;
        assert_eq!(daemon.on_server("file").as_deref(), Some("content"));

        let _running = daemon.exec_started().await;
        assert_eq!(daemon.on_server("file").as_deref(), Some("first"));
        daemon.edit("file", "second");
        sleep(SOON).await;
        assert_eq!(daemon.on_server("file").as_deref(), Some("second"));
    }

    /// The user may still want different servers or ignore patterns for the new sync, so an `exec` from the
    /// older sync must not flush it.
    #[tokio::test(start_paused = true)]
    async fn is_not_copied_for_a_program_of_an_older_one() {
        let daemon = Daemon::watched().await;
        daemon.lose_connection(Condition::Up).await;
        daemon.network.set_delay("devbox", Duration::from_secs(8));

        let (mut command, _run) = daemon.exec();
        // Wait until `exec` is blocked on the login, so the directory replacement and re-creation happen
        // before the flush.
        sleep(Duration::from_secs(1)).await;

        let directory = daemon.network.path("my-project");
        fs::remove_dir_all(&directory).unwrap();
        fs::create_dir(&directory).unwrap();
        fs::write(directory.join("new"), "content").unwrap();
        daemon.create().await;

        daemon.network.set_delay("devbox", Duration::ZERO);
        assert_eq!(error(&mut command).await.code, "sync-not-found");
        assert!(daemon.network.path("devbox/my-project").exists());
        assert_eq!(daemon.on_server("new"), None);
    }

    /// The program would write into a directory that the server deletes a moment later.
    #[tokio::test(start_paused = true)]
    async fn starts_nothing_after_its_directory_was_deleted_during_the_login() {
        let (daemon, mut dials, login) = super::before_the_start::with_slow_login().await;
        let mut daemon = daemon.watch().await;

        let (mut command, _run) = daemon.exec();
        dials.recv().await.unwrap();
        // The flush has ended by then.
        sleep(SOON).await;

        fs::remove_dir_all(daemon.network.path("my-project")).unwrap();
        login.notify_one();
        assert_eq!(error(&mut command).await.code, "sync-not-found");
        let mut helper = daemon.helpers.recv().await.unwrap();
        assert!(helper.incoming.recv().await.is_none());
    }

    /// The server would otherwise wait for the program and then refuse the deletion.
    #[tokio::test(start_paused = true)]
    async fn ends_the_program_with_its_directory() {
        let mut daemon = Daemon::watched().await;
        let (mut command, _run, mut helper) = daemon.exec_started().await;

        fs::remove_dir_all(daemon.network.path("my-project")).unwrap();
        let (mut late_command, _late_run) = daemon.exec();
        let late = error(&mut late_command).await;
        assert_eq!(late.code, "sync-not-found");
        assert!(late.message.contains("was deleted"), "{late:?}");

        expect_end(&mut helper).await;
        drop(helper);
        assert_eq!(error(&mut command).await.code, "sync-deleted");
        sleep(SOON).await;
        assert!(!daemon.network.path("devbox/my-project").exists());
    }

    /// Showing an error from an automatic background login the user did not trigger would be surprising.
    #[tokio::test(start_paused = true)]
    async fn does_not_show_the_failure_of_an_automatic_login() {
        let mut daemon = Daemon::watched().await;

        daemon.lose_connection(Condition::Down).await;
        daemon.edit("file", "new");
        sleep(SOON).await;
        assert_eq!(daemon.network.login_count("devbox"), 2);

        daemon.network.set("devbox", Condition::Up);
        let _running = daemon.exec_started().await;
        assert_eq!(daemon.on_server("file").as_deref(), Some("new"));
    }

    #[tokio::test(start_paused = true)]
    async fn does_not_log_in_after_the_server_refused_the_helper() {
        let (_, helpers) = mpsc::unbounded_channel();
        let dial: DialHelper =
            Box::new(|_| Box::pin(async { Err(ConnectError::LoginFailed(Default::default())) }));
        let daemon = Daemon::with_dial(dial, helpers).await.watch().await;

        let (mut command, _run) = daemon.exec();
        assert_eq!(error(&mut command).await.code, "server-auth-failed");

        daemon.lose_connection(Condition::Up).await;
        daemon.edit("file", "new");
        sleep(HOUR).await;
        assert_eq!(daemon.network.login_count("devbox"), 1);

        let server = server();
        daemon.ask(SyncRequest::ServerChanged { server }).await;
        sleep(SOON).await;
        assert_eq!(daemon.on_server("file").as_deref(), Some("new"));
    }

    #[tokio::test(start_paused = true)]
    async fn starts_nothing_while_the_ignore_file_is_missing() {
        let mut daemon = Daemon::watched().await;
        daemon.edit(".yonderignore", "secret\n");
        daemon.edit("secret", "secret");
        sleep(SOON).await;
        fs::remove_file(daemon.network.path("my-project/.yonderignore")).unwrap();

        let (mut command, _run) = daemon.exec();
        let error = error(&mut command).await;
        assert_eq!(error.code, "ignore-file-gone");
        let hint = error.hint.unwrap();
        assert!(hint.contains("--without-ignore-file"), "{hint}");
        assert_eq!(daemon.on_server("secret"), None);

        let mut helper = daemon.helpers.recv().await.unwrap();
        assert!(helper.incoming.recv().await.is_none());

        daemon
            .ask(SyncRequest::Flush {
                syncs: FlushedSyncs::WithoutIgnoreFile(name()),
                servers: Default::default(),
                time_limit: None,
            })
            .await;
        assert_eq!(daemon.on_server("secret").as_deref(), Some("secret"));
        let _running = daemon.exec_started().await;
    }

    /// Every file has been synced, even though executable bits could not be determined from git.
    #[cfg(windows)]
    #[tokio::test(start_paused = true)]
    async fn starts_the_program_after_a_warning_when_git_cannot_be_read() {
        let mut daemon = Daemon::watched().await;
        crate::test_git::run(&daemon.network.path(""), &["init"]);
        fs::write(daemon.network.path(".git/index"), "broken").unwrap();

        let (mut command, _run) = daemon.exec();
        let warning = match next(&mut command.incoming).await {
            Some(Answer::Warning(warning)) => warning,
            other => panic!("{other:?}"),
        };
        assert_eq!(warning.code, "executable-bits-unclear");

        assert_eq!(next(&mut command.incoming).await, Some(Answer::Starting));
        let mut helper = daemon.helpers.recv().await.unwrap();
        let message = helper.incoming.recv().await.unwrap().message;
        assert!(matches!(message, ToHelper::Start(_)), "{message:?}");
    }

    /// Stopping or deleting the sync waits for in-flight changes, but does not wait for the running program
    /// or hit a timeout.
    #[tokio::test(start_paused = true)]
    async fn can_end_while_a_program_and_an_automatic_flush_run() {
        for is_deleted in [false, true] {
            let mut daemon = Daemon::watched().await;
            let (mut command, _run, mut helper) = daemon.exec_started().await;

            daemon.network.set_delay("devbox", Duration::from_secs(5));
            daemon.edit("file", "new");
            sleep(Duration::from_secs(1)).await;

            let started = Instant::now();
            let request = if is_deleted {
                delete()
            } else {
                SyncRequest::Stop { name: name() }
            };

            // Start another `exec` concurrently while the stop or delete is in progress.
            let (mut late, _late_run) = daemon.exec();
            daemon.ask(request).await;
            assert!(started.elapsed() < Duration::from_secs(30), "{is_deleted}");

            if is_deleted {
                expect_end(&mut helper).await;
                drop(helper);
                assert_eq!(error(&mut command).await.code, "sync-deleted");
                assert_eq!(error(&mut late).await.code, "sync-not-found");
            } else {
                send(&helper, FromProgram::Ended { status: 0 }).await;
                let ended = FromProgram::Ended { status: 0 };
                assert_eq!(receive(&mut command).await, ended);
                assert_eq!(error(&mut late).await.code, "sync-stopped");
            }
        }
    }
}
