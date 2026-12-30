//! Tests of the ready helper connections kept open for subsequent commands.

use futures_util::future::join_all;
use tokio::{
    io::{copy, sink},
    task::JoinSet,
    time::{Instant, sleep},
};

use super::*;

const LOGIN_TIME: Duration = Duration::from_secs(1);
/// Long enough for every helper login triggered by a command to finish.
const SOON: Duration = Duration::from_secs(10);
const HOUR: Duration = Duration::from_secs(60 * 60);

/// Recorded history and behaviour settings for simulated helper logins.
#[derive(Default)]
struct Logins {
    /// Start timestamp of each login attempt.
    starts: Vec<Instant>,
    in_progress: usize,
    most_in_progress: usize,
    failure: Option<fn() -> ConnectError>,
    /// Extra duration added to [`LOGIN_TIME`] for each login, captured when the login starts.
    delay: Duration,
    /// Closes each helper connection this long after its login completes, including silent connections.
    lifetime: Option<Duration>,
    /// Whether a helper stops replying immediately after login, captured when the login starts.
    is_silent: bool,
    /// Notified to make all existing helpers stop replying, simulating a lost network.
    silence: Arc<Notify>,
}

/// Command start time, client frames and task handle for a running `exec`.
type Started = (Instant, Command, JoinHandle<()>);

/// A daemon configured with ready helper connections whose logins take [`LOGIN_TIME`].
struct World {
    daemon: Daemon,
    logins: Arc<Mutex<Logins>>,
}

impl World {
    async fn new(exec_ready: usize) -> Self {
        let logins = Arc::new(Mutex::new(Logins::default()));
        let (connected, helpers) = mpsc::unbounded_channel();
        let dial: DialHelper = Box::new({
            let logins = Arc::clone(&logins);
            move |_| Box::pin(log_in(Arc::clone(&logins), connected.clone()))
        });

        let daemon = Daemon::with_dial(dial, helpers).await;
        let world = Self { daemon, logins };
        world.configure("exec_ready = 0", &format!("exec_ready = {exec_ready}"));
        world
    }

    /// Returns a world after one command has run, with `exec_ready` connections open and ready.
    async fn after_a_command(exec_ready: usize) -> Self {
        let mut world = Self::new(exec_ready).await;
        world.run().await;
        sleep(SOON).await;
        assert_eq!(world.login_count(), 1 + exec_ready);
        world
    }

    /// Replaces `from` with `to` in the configuration file, adding `exec_ready = 0` first if absent.
    fn configure(&self, from: &str, to: &str) {
        let path = self.daemon.network.config_path();
        let mut config = fs::read_to_string(&path).unwrap();
        if !config.contains("exec_ready") {
            config += "exec_ready = 0\n";
        }

        assert!(config.contains(from), "{config}");
        fs::write(path, config.replace(from, to)).unwrap();
    }

    fn login_count(&self) -> usize {
        self.logins.lock().unwrap().starts.len()
    }

    fn logins_in_progress(&self) -> usize {
        self.logins.lock().unwrap().in_progress
    }

    /// Updates the simulated login behaviour for subsequent logins.
    fn change_logins(&self, change: impl FnOnce(&mut Logins)) {
        change(&mut self.logins.lock().unwrap());
    }

    /// Starts `count` commands concurrently and returns how long each remote program took to start.
    async fn run_at_once(&mut self, count: usize) -> Vec<Duration> {
        let commands = (0..count).map(|_| self.exec()).collect();
        self.start_times(commands).await
    }

    fn exec(&self) -> Started {
        let (command, run) = self.daemon.exec();
        (Instant::now(), command, run)
    }

    /// Acknowledges `Started` for every command and returns how long each took from launch to starting.
    async fn start_times(&mut self, mut commands: Vec<Started>) -> Vec<Duration> {
        let started = commands.iter_mut().map(async |(began, command, _)| {
            assert_eq!(next(&mut command.incoming).await, Some(Answer::Starting));
            assert_eq!(receive(command).await, FromProgram::Started);
            began.elapsed()
        });

        let mut helpers = JoinSet::new();
        let start_programs = async {
            while let Some(mut helper) = self.daemon.helpers.recv().await {
                helpers.spawn(async move {
                    if helper.incoming.recv().await.is_some() {
                        send(&helper, FromProgram::Started).await;
                    }
                    pending::<()>().await;
                });
            }
        };

        select! {
            times = join_all(started) => times,
            () = start_programs => unreachable!("the test can log in"),
        }
    }

    /// Runs a command on the oldest unused helper connection and returns how long it took to start.
    async fn run(&mut self) -> Duration {
        let started = Instant::now();
        self.daemon.exec_started().await;
        started.elapsed()
    }

    /// Returns the helper side of every ready connection currently queued, oldest first.
    fn ready(&mut self) -> Vec<Helper> {
        std::iter::from_fn(|| self.daemon.helpers.try_recv().ok()).collect()
    }
}

async fn log_in(
    logins: Arc<Mutex<Logins>>,
    connected: mpsc::UnboundedSender<Helper>,
) -> Result<HelperConnection, ConnectError> {
    /// Decrements `in_progress` when the login finishes or is dropped while still waiting.
    struct InProgress(Arc<Mutex<Logins>>);

    impl Drop for InProgress {
        fn drop(&mut self) {
            self.0.lock().unwrap().in_progress -= 1;
        }
    }

    let (time, failure, is_silent) = {
        let mut logins = logins.lock().unwrap();
        logins.starts.push(Instant::now());
        logins.in_progress += 1;
        logins.most_in_progress = logins.most_in_progress.max(logins.in_progress);
        let time = LOGIN_TIME + logins.delay;
        (time, logins.failure, logins.is_silent)
    };

    let _in_progress = InProgress(Arc::clone(&logins));
    sleep(time).await;

    let logins = logins.lock().unwrap();
    if let Some(failure) = failure {
        return Err(failure());
    }

    let (near, far) = duplex(1024);
    let (reader, mut writer) = split(far);
    let reader = Box::pin(TimeoutReader::new(reader));
    let frames = FramedRead::new(reader, FrameCodec::new());

    let (sender, mut sent) = duplex(1024);
    let (helper, carry) = link(frames, sender, Some(SILENCE_LIMIT), QUEUE_LENGTH);

    // Ignore send errors if the test has already ended.
    let _ = connected.send(helper);

    let silence = Arc::clone(&logins.silence);
    let lifetime = logins.lifetime.unwrap_or(24 * HOUR);
    tokio::spawn(async move {
        // Keep draining incoming bytes on a silent helper so the test can still observe the daemon closing
        // it.
        let pass_on = async {
            if !is_silent {
                select! {
                    _ = copy(&mut sent, &mut writer) => {}
                    () = silence.notified() => {}
                }
            }
            let _ = copy(&mut sent, &mut sink()).await;
            pending().await
        };

        select! {
            _ = carry => {}
            () = sleep(lifetime) => {}
            () = pass_on => {}
        }
    });

    let (link, ended) = join(near);
    Ok(HelperConnection {
        link,
        ended,
        ssh: None,
    })
}

/// Asserts that the daemon closes the helper connection without sending a request.
async fn expect_closed(helper: &mut Helper) {
    // A silent connection would close on its own after a longer wait.
    let received = timeout(LOGIN_TIME, helper.incoming.recv())
        .await
        .expect("the connection is open");
    assert!(received.is_none(), "{received:?}");
}

fn expect_open(helper: &mut Helper) {
    let received = helper.incoming.try_recv();
    assert_eq!(received.err(), Some(mpsc::error::TryRecvError::Empty));
}

fn lost() -> ConnectError {
    ConnectError::Closed(Default::default())
}

fn refused() -> ConnectError {
    ConnectError::LoginFailed(Default::default())
}

#[tokio::test(start_paused = true)]
async fn do_not_exist_without_the_setting() {
    let mut world = World::new(0).await;
    for count in 1..=2 {
        assert!(world.run().await >= LOGIN_TIME);
        sleep(HOUR).await;
        assert_eq!(world.login_count(), count);
    }
}

mod use_by_commands {
    use super::*;

    /// `exec_started` checks that the request arrives on the oldest connection.
    #[tokio::test(start_paused = true)]
    async fn starts_a_program_without_a_login_after_the_first_one() {
        let mut world = World::new(2).await;
        assert!(world.run().await >= LOGIN_TIME);

        for used in 1..5 {
            sleep(SOON).await;
            assert_eq!(world.login_count(), used + 2);
            assert!(world.run().await < LOGIN_TIME);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn replaces_only_what_was_used_after_several_commands_at_once() {
        let mut world = World::after_a_command(1).await;

        let commands: Vec<_> = (0..4).map(|_| world.daemon.exec()).collect();
        sleep(SOON).await;
        // Three logins for the remaining commands and one to replace the used ready connection.
        assert_eq!(world.login_count(), 2 + 4);

        let mut helpers = world.ready();
        let requests = helpers
            .iter_mut()
            .filter_map(|helper| helper.incoming.try_recv().ok());
        assert_eq!(requests.count(), commands.len());

        let most = world.logins.lock().unwrap().most_in_progress;
        assert!(most <= MAX_HELPER_LOGINS + 1, "{most} logins at once");
    }

    /// The network can drop for a few seconds before pings detect it.
    #[tokio::test(start_paused = true)]
    async fn logs_in_after_two_seconds_when_they_are_silent() {
        let mut world = World::after_a_command(3).await;
        let mut silent = world.ready();

        world.change_logins(|logins| logins.silence.notify_waiters());
        let (started, login_count) = (Instant::now(), world.login_count());
        let time = world.run().await;
        assert!(time < LOGIN_TIME + Duration::from_secs(3), "{time:?}");

        let login = world.logins.lock().unwrap().starts[login_count];
        assert_eq!((login - started).as_secs(), 2);

        for helper in &mut silent {
            expect_closed(helper).await;
        }
    }

    /// Ready connections can close while a command is waiting for a reply from an earlier one.
    #[tokio::test(start_paused = true)]
    async fn waits_two_seconds_for_all_of_them_together() {
        let mut world = World::new(3).await;
        world.change_logins(|logins| logins.lifetime = Some(SOON));
        world.run().await;
        // The ready logins finish one second apart, so their connections expire one second apart too.
        sleep(SOON + LOGIN_TIME / 2).await;

        world.change_logins(|logins| {
            logins.silence.notify_waiters();
            logins.lifetime = None;
        });

        let (started, login_count) = (Instant::now(), world.login_count());
        let _command = world.daemon.exec();
        sleep(SOON).await;

        let login = world.logins.lock().unwrap().starts[login_count];
        assert_eq!((login - started).as_millis(), 2000);
    }

    /// Otherwise, commands starting in the meantime would take the login slots ahead of the waiting command.
    #[tokio::test(start_paused = true)]
    async fn loses_no_more_than_two_seconds_to_a_silent_one_when_others_follow() {
        let mut times = Vec::new();
        for exec_ready in [0, 1] {
            let mut world = World::after_a_command(exec_ready).await;
            world.change_logins(|logins| {
                logins.silence.notify_waiters();
                logins.delay = 2 * LOGIN_TIME;
            });

            let mut commands = vec![world.exec()];
            sleep(LOGIN_TIME / 10).await;
            commands.extend((0..MAX_HELPER_LOGINS).map(|_| world.exec()));

            let mut start_times = world.start_times(commands).await;
            // The other commands start concurrently, so any of them can get the last login slot.
            start_times[1..].sort();
            times.push(start_times);
        }

        for (without, with) in times[0].iter().zip(&times[1]) {
            assert!(*with <= *without + Duration::from_secs(2), "{times:?}");
        }
    }

    /// Every login slot is taken when the second ready connection arrives, and frees up before its reply
    /// deadline.
    #[tokio::test(start_paused = true)]
    async fn waits_two_seconds_for_silent_ones_that_become_ready_one_after_another() {
        let mut times = Vec::new();
        for exec_ready in [0, 2] {
            let mut world = World::new(exec_ready).await;
            world.run().await;
            world.change_logins(|logins| logins.delay = LOGIN_TIME * 7 / 2);

            // Fill every login slot before the first ready connection finishes logging in.
            let others: Vec<_> = (0..MAX_HELPER_LOGINS).map(|_| world.exec()).collect();
            sleep(LOGIN_TIME / 2).await;

            world.change_logins(|logins| {
                logins.is_silent = true;
                logins.delay = 2 * LOGIN_TIME;
            });
            sleep(LOGIN_TIME).await;

            world.change_logins(|logins| {
                logins.silence.notify_waiters();
                logins.is_silent = false;
                logins.delay = Duration::ZERO;
            });

            let last = world.exec();
            times.push(world.start_times(vec![last]).await);
            drop(others);
        }

        assert_eq!(times[0], times[1]);
    }

    /// The network is working again by the time the third connection becomes ready.
    #[tokio::test(start_paused = true)]
    async fn keeps_only_those_that_became_ready_while_another_one_was_silent() {
        let mut world = World::new(3).await;
        world.run().await;

        // Wait until the second ready login has started so the delay below applies only to the third. After
        // the next sleep, the first two connections are ready and the third is still logging in.
        sleep(LOGIN_TIME * 3 / 2).await;
        world.change_logins(|logins| logins.delay = LOGIN_TIME);
        sleep(LOGIN_TIME).await;

        world.change_logins(|logins| logins.silence.notify_waiters());
        let _command = world.daemon.exec();
        sleep(LOGIN_TIME * 21 / 10).await;

        let [mut first, mut second, mut new] = world.ready().try_into().ok().unwrap();
        expect_closed(&mut first).await;
        expect_closed(&mut second).await;

        let _next = world.daemon.exec();
        let message = timeout(LOGIN_TIME / 2, new.incoming.recv())
            .await
            .expect("nothing uses it")
            .expect("it is closed")
            .message;
        assert!(matches!(message, ToHelper::Start(_)), "{message:?}");
    }

    /// Returns a world where every login slot is taken. At [`LOGIN_TIME`] from the start, one slot frees up
    /// and a ready connection arrives before a waiting command can run.
    async fn before_a_place_and_a_connection() -> (World, Vec<Started>) {
        let mut world = World::new(1).await;
        world.run().await;

        let mut others = vec![world.exec()];
        sleep(LOGIN_TIME / 10).await;
        world.change_logins(|logins| logins.delay = HOUR);
        others.extend((1..MAX_HELPER_LOGINS).map(|_| world.exec()));
        sleep(LOGIN_TIME / 10).await;
        world.change_logins(|logins| logins.delay = Duration::ZERO);

        // One login per slot for `others`, plus one for the ready connection.
        assert_eq!(world.logins_in_progress(), MAX_HELPER_LOGINS + 1);

        (world, others)
    }

    #[tokio::test(start_paused = true)]
    async fn gives_a_new_one_to_a_command_that_gets_a_place_at_the_same_time() {
        // Repeat because the command could pick the ready connection by chance.
        for _ in 0..20 {
            let (mut world, _others) = before_a_place_and_a_connection().await;
            let command = world.exec();
            let times = world.start_times(vec![command]).await;
            assert_eq!(times, [LOGIN_TIME * 8 / 10]);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn leaves_a_command_its_place_when_another_one_takes_the_new_one() {
        let (mut world, _others) = before_a_place_and_a_connection().await;
        let servers = Arc::clone(&world.daemon.syncs.servers);

        // Takes the ready connection as soon as it arrives, then drops it immediately.
        let other = tokio::spawn(async move {
            sleep(LOGIN_TIME * 8 / 10).await;
            timeout(Duration::ZERO, servers.helper(&server()))
                .await
                .is_err()
        });

        let first = world.exec();
        sleep(LOGIN_TIME / 10).await;
        let commands = vec![first, world.exec()];
        let times = world.start_times(commands).await;

        assert!(other.await.unwrap(), "it kept the connection");
        assert_eq!(times, [LOGIN_TIME * 18 / 10, LOGIN_TIME * 27 / 10]);
    }

    #[tokio::test(start_paused = true)]
    async fn gives_a_new_one_to_a_command_that_waits_for_its_login() {
        let mut world = World::new(1).await;
        world.run().await;
        sleep(LOGIN_TIME / 2).await;

        for time in world.run_at_once(MAX_HELPER_LOGINS + 1).await {
            assert!(time < LOGIN_TIME * 3 / 2, "{time:?}");
        }
    }

    #[tokio::test(start_paused = true)]
    async fn does_not_begin_a_login_again_that_is_under_way() {
        let mut world = World::after_a_command(2).await;
        for _ in 0..2 {
            world.run().await;
            sleep(LOGIN_TIME / 2).await;
        }

        sleep(SOON).await;
        assert_eq!(world.login_count(), 3 + 2);
    }

    #[tokio::test(start_paused = true)]
    async fn logs_in_at_once_when_they_have_ended() {
        let mut world = World::after_a_command(2).await;
        drop(world.ready());
        // Run immediately before the daemon notices that the ready connections closed.
        let time = world.run().await;
        assert!(time < LOGIN_TIME + Duration::from_secs(1), "{time:?}");
    }
}

mod end {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn of_one_leads_to_another_with_the_next_command() {
        let mut world = World::after_a_command(2).await;
        let mut ready = world.ready();
        ready.pop();

        let (_command, _run) = world.daemon.exec();
        sleep(SOON).await;

        assert!(ready[0].incoming.try_recv().is_ok());
        assert_eq!(world.login_count(), 3 + 2);
    }

    #[tokio::test(start_paused = true)]
    async fn comes_ten_minutes_after_the_login() {
        let mut world = World::after_a_command(1).await;
        let mut ready = world.ready();

        sleep(Duration::from_secs(9 * 60)).await;
        expect_open(&mut ready[0]);

        sleep(Duration::from_secs(60)).await;
        expect_closed(&mut ready[0]).await;

        sleep(HOUR).await;
        assert_eq!(world.login_count(), 2);

        // The next command starts a fresh login and refills the ready connection.
        assert!(world.run().await >= LOGIN_TIME);
        sleep(SOON).await;
        assert_eq!(world.login_count(), 4);
    }

    /// The remote account or login environment can have changed since the connection was opened.
    #[tokio::test(start_paused = true)]
    async fn comes_ten_minutes_after_the_login_despite_other_commands() {
        let mut world = World::after_a_command(3).await;
        sleep(Duration::from_secs(9 * 60)).await;
        world.run().await;
        let mut ready = world.ready();

        sleep(Duration::from_secs(60)).await;
        for helper in &mut ready {
            expect_closed(helper).await;
        }
    }

    #[tokio::test(start_paused = true)]
    async fn that_the_server_causes_leads_to_no_login_without_a_command() {
        let mut world = World::after_a_command(2).await;
        drop(world.ready());
        sleep(HOUR).await;
        assert_eq!(world.login_count(), 3);
    }

    #[tokio::test(start_paused = true)]
    async fn comes_with_a_change_of_the_configuration() {
        for (from, to, left) in [
            ("exec_ready = 2", "exec_ready = 1", 1),
            ("exec_ready = 2", "exec_ready = 0", 0),
            ("/srv/yonder", "/srv/other", 0),
            ("[servers.devbox]", "[servers.other]", 0),
        ] {
            let mut world = World::after_a_command(2).await;
            let mut ready = world.ready();

            world.configure(from, to);
            // Listing syncs triggers a configuration reload.
            let _ = world.daemon.syncs.answer(SyncRequest::List).await;

            for helper in &mut ready[left..] {
                expect_closed(helper).await;
            }
            for helper in &mut ready[..left] {
                expect_open(helper);
            }

            sleep(HOUR).await;
            assert_eq!(world.login_count(), 3);
        }
    }

    /// Otherwise a ready-connection login already in progress would continue.
    #[tokio::test(start_paused = true)]
    async fn comes_with_a_lower_number_during_a_login_too() {
        let mut world = World::new(2).await;
        world.run().await;
        sleep(LOGIN_TIME / 2).await;
        assert_eq!(world.logins_in_progress(), 1);

        world.configure("exec_ready = 2", "exec_ready = 0");
        world.daemon.ask(SyncRequest::List).await;
        sleep(LOGIN_TIME / 10).await;
        assert_eq!(world.logins_in_progress(), 0);

        sleep(HOUR).await;
        assert_eq!(world.login_count(), 2);
    }

    #[tokio::test(start_paused = true)]
    async fn right_after_each_login_leads_to_no_more_logins_than_commands_ask_for() {
        let world = World::new(2).await;
        world.change_logins(|logins| logins.lifetime = Some(LOGIN_TIME / 2));

        for count in 1..=2 {
            let (_command, _run) = world.daemon.exec();
            sleep(HOUR).await;
            assert_eq!(world.login_count(), 3 * count);
        }
    }

    /// No request has been sent on the closed connection yet, so opening another cannot start the program
    /// twice.
    #[tokio::test(start_paused = true)]
    async fn during_the_flush_leads_to_another_one_for_the_command() {
        for exec_ready in [0, 1] {
            let mut world = World::after_a_command(exec_ready).await;
            world.daemon.network.set_delay("devbox", SOON);

            let (mut command, _run) = world.daemon.exec();
            sleep(2 * LOGIN_TIME).await;
            assert_eq!(world.login_count(), 2 + exec_ready);

            drop(world.ready());
            let started = timeout(HOUR, next(&mut command.incoming)).await;
            assert_eq!(started.unwrap(), Some(Answer::Starting));

            let mut helper = world.ready().pop().unwrap();
            let message = helper.incoming.recv().await.unwrap().message;
            assert!(matches!(message, ToHelper::Start(_)), "{message:?}");
        }
    }

    /// Subsequent commands then get a fresh login environment.
    #[tokio::test(start_paused = true)]
    async fn comes_after_a_check_of_the_server() {
        let mut world = World::after_a_command(1).await;
        let request = SyncRequest::ServerChanged { server: server() };
        world.daemon.ask(request).await;
        expect_closed(&mut world.ready()[0]).await;
    }

    /// Otherwise subsequent commands using the remaining ready connections would fail the same way.
    #[tokio::test(start_paused = true)]
    async fn comes_when_one_leads_to_another_directory() {
        let mut world = World::after_a_command(2).await;
        let (mut command, _run) = world.daemon.exec();
        let [mut used, mut other] = world.ready().try_into().ok().unwrap();

        used.incoming.recv().await.unwrap();
        let answer = FromHelper::NotStarted(NotStarted::OtherDirectory);
        used.outgoing.send(frame(answer)).await.unwrap();

        assert_eq!(error(&mut command).await.code, "server-changed");
        expect_closed(&mut other).await;
    }
}

/// A stale connection could run the program under the old server configuration, whether the change happens
/// during login or while the connection is waiting.
#[tokio::test(start_paused = true)]
async fn are_not_used_after_the_server_was_configured_in_another_way() {
    for wait in [LOGIN_TIME / 2, SOON] {
        let mut world = World::new(1).await;
        world.run().await;
        sleep(wait).await;

        world.configure("/srv/yonder", "/srv/other");
        sleep(LOGIN_TIME).await;
        let mut old = world.ready();

        // Ask for a helper connection directly, as a command would with its primary connection already open.
        let _helper = world.daemon.syncs.servers.helper(&server()).await;
        assert_eq!(world.login_count(), 3);
        expect_closed(&mut old[0]).await;
    }
}

#[tokio::test(start_paused = true)]
async fn leave_the_rest_alone_when_their_number_changes() {
    let mut world = World::after_a_command(1).await;
    let (mut command, _run, helper) = world.daemon.exec_started().await;
    sleep(SOON).await;
    let login_count = world.daemon.network.login_count("devbox");

    world.configure("exec_ready = 1", "exec_ready = 3");
    world.run().await;
    assert_eq!(world.daemon.network.login_count("devbox"), login_count);

    send(&helper, FromProgram::Ended { status: 7 }).await;
    assert_eq!(
        receive(&mut command).await,
        FromProgram::Ended { status: 7 }
    );

    sleep(SOON).await;
    assert_eq!(world.ready().len(), 3);
}

mod failed_login {
    use super::*;

    /// Returns a world where the ready-connection login after a command has just failed.
    async fn after_a_failure(failure: fn() -> ConnectError) -> World {
        let mut world = World::after_a_command(1).await;
        world.change_logins(|logins| logins.failure = Some(failure));
        world.run().await;
        sleep(2 * LOGIN_TIME).await;
        assert_eq!(world.login_count(), 3);
        world
    }

    #[tokio::test(start_paused = true)]
    async fn means_nothing_to_the_next_command() {
        let mut world = after_a_failure(lost).await;
        world.change_logins(|logins| logins.failure = None);
        let time = world.run().await;
        assert!(time < 2 * LOGIN_TIME, "{time:?}");
    }

    /// Without isolating the failure, commands waiting for a login slot would receive the failed command's
    /// error.
    #[tokio::test(start_paused = true)]
    async fn of_one_command_means_nothing_to_three_others_during_a_login_for_later() {
        let mut world = World::after_a_command(1).await;
        world.change_logins(|logins| logins.delay = HOUR);
        world.run().await;
        assert_eq!(world.logins_in_progress(), 1);

        world.change_logins(|logins| {
            logins.delay = Duration::ZERO;
            logins.failure = Some(lost);
        });
        let (mut failed, _run) = world.daemon.exec();
        sleep(LOGIN_TIME / 10).await;

        world.change_logins(|logins| logins.failure = None);
        for time in world.run_at_once(3).await {
            assert!(time < LOGIN_TIME * 3 / 2, "{time:?}");
        }

        assert_eq!(error(&mut failed).await.code, "server-unreachable");
    }

    #[tokio::test(start_paused = true)]
    async fn is_not_repeated_without_a_command() {
        let world = after_a_failure(lost).await;
        sleep(HOUR).await;
        assert_eq!(world.login_count(), 3);
    }

    /// An SSH server can block this machine after a few refused logins.
    #[tokio::test(start_paused = true)]
    async fn that_the_server_refused_ends_every_login() {
        let world = after_a_failure(refused).await;
        sleep(HOUR).await;
        for _ in 0..2 {
            let (mut command, _run) = world.daemon.exec();
            assert_eq!(error(&mut command).await.code, "server-auth-failed");
        }
        assert_eq!(world.login_count(), 3);
    }

    #[tokio::test(start_paused = true)]
    async fn that_the_server_refused_leaves_the_ready_connections() {
        let mut world = World::after_a_command(2).await;
        world.change_logins(|logins| logins.failure = Some(refused));

        for _ in 0..2 {
            assert!(world.run().await < LOGIN_TIME);
            sleep(SOON).await;
        }
        assert_eq!(world.login_count(), 4);

        let (mut command, _run) = world.daemon.exec();
        assert_eq!(error(&mut command).await.code, "server-auth-failed");
    }
}
