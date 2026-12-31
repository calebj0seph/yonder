use std::sync::Arc;

use tokio::time::sleep;

use super::*;
use crate::{
    daemon::{
        fake::{Condition, ExtraCondition, Network},
        primary::Pending,
        servers::{Caller, Servers},
    },
    protocol::{change::Changes, content::Compressed, message::SyncKey},
    sync::{chunks::tests::noise, id::Id},
};

struct Session {
    network: Network,
    servers: Arc<Servers>,
    primary: Arc<Primary>,
}

impl Session {
    /// Connects to the server `devbox` with `max_connections` set to `maximum`. The server refuses the logins
    /// of `yonder exec`.
    async fn start(maximum: usize, condition: ExtraCondition) -> Self {
        let network = Network::new(&["devbox"]);
        network.set_max_connections(maximum);
        network.set_extra("devbox", condition);
        let mut servers = network.servers();
        servers.dials.helper =
            Box::new(|_| Box::pin(async { Err(ConnectError::LoginFailed(Default::default())) }));
        let servers = Arc::new(servers);
        let primary = servers.primary(&devbox(), Caller::Command).await.unwrap();
        Self {
            network,
            servers,
            primary,
        }
    }

    /// Sends `amount` bytes in each of some seconds, during most of which the server is frozen, so the writer
    /// waits for room. At the end of each second, the server answers all requests.
    async fn send(&self, seconds: usize, amount: usize) {
        for _ in 0..seconds {
            self.network.freeze("devbox");
            let sending = tokio::spawn(send(Arc::clone(&self.primary), amount));
            sleep(Duration::from_millis(800)).await;
            self.network.unfreeze("devbox");
            expect_answers(sending.await.unwrap()).await;
            sleep(Duration::from_millis(200)).await;
        }
    }

    /// Sends until the first extra login starts.
    async fn send_until_login(&self) {
        self.send(4, FAST).await;
        assert_eq!(self.login_count(), 1);
    }

    /// Cuts the primary connection, and connects again.
    async fn reconnect(&mut self) {
        self.network.cut("devbox").await;
        sleep(Duration::from_secs(1)).await;
        let primary = self.servers.primary(&devbox(), Caller::Command).await;
        self.primary = primary.unwrap();
    }

    /// Changes the setting, which the next command reads.
    async fn set_maximum(&self, maximum: usize) {
        self.network.set_max_connections(maximum);
        self.servers.config().await.unwrap();
        sleep(Duration::from_millis(100)).await;
    }

    fn extra_count(&self) -> usize {
        self.network.extra_count("devbox")
    }

    fn login_count(&self) -> usize {
        self.network.extra_login_count("devbox")
    }
}

/// Returns a session after two steps that helped.
async fn session_with_three_extra() -> Session {
    let session = Session::start(8, ExtraCondition::Joins).await;
    session.send_until_login().await;
    session.send(8, FASTER).await;
    // More than four connections hold.
    session.send(4, 2 * FASTER).await;
    assert_eq!(session.extra_count(), 3);
    session
}

fn devbox() -> ServerName {
    "devbox".to_owned().try_into().unwrap()
}

/// Bytes in a second that are more than two connections hold, so the writer has to wait.
const FAST: usize = 6_000_000;
/// Enough more than [`FAST`] that a step helps.
const FASTER: usize = 8_000_000;

/// Sends requests that the server refuses, because it has no such sync.
async fn send(primary: Arc<Primary>, amount: usize) -> Vec<Pending> {
    let content = noise(0, 250_000);
    let key = SyncKey {
        name: "none".to_owned().try_into().unwrap(),
        id: Id::random(),
    };
    let request = Request::Apply {
        key,
        base: None,
        changes: Changes {
            removals: Vec::new(),
            puts: Vec::new(),
            contents: Compressed::new(&content),
        },
    };

    let mut pending = Vec::new();
    for _ in 0..amount / content.len() {
        pending.push(primary.send(request.clone()).await.unwrap());
    }
    pending
}

/// Checks that no request was lost.
async fn expect_answers(pending: Vec<Pending>) {
    for mut pending in pending {
        let (reply, _) = pending.answer().await.unwrap();
        assert!(matches!(reply, Reply::Failed(_)), "{reply:?}");
    }
}

#[tokio::test(start_paused = true)]
async fn opens_none_by_default() {
    let network = Network::new(&["devbox"]);
    let servers = Arc::new(network.servers());
    let primary = servers.primary(&devbox(), Caller::Command).await.unwrap();
    let session = Session {
        network,
        servers,
        primary,
    };
    session.send(10, FAST).await;
    assert_eq!(session.login_count(), 0);
}

#[tokio::test(start_paused = true)]
async fn opens_more_while_they_help() {
    let session = Session::start(8, ExtraCondition::Joins).await;
    session.send_until_login().await;
    assert_eq!(session.extra_count(), 1);

    session.send(8, FASTER).await;
    assert_eq!(session.extra_count(), 3);
    assert_eq!(session.login_count(), 3);
}

#[tokio::test(start_paused = true)]
async fn closes_those_that_do_not_help() {
    let session = Session::start(8, ExtraCondition::Joins).await;
    session.send(16, FAST).await;
    assert_eq!(session.login_count(), 1);
    assert_eq!(session.extra_count(), 0);
}

#[tokio::test(start_paused = true)]
async fn closes_all_when_nothing_is_sent() {
    let session = session_with_three_extra().await;

    sleep(Duration::from_secs(33)).await;
    assert_eq!(session.extra_count(), 0);
    assert_eq!(session.primary.list_syncs().await.unwrap(), []);
}

#[tokio::test(start_paused = true)]
async fn sends_data_over_the_extra_connections_as_well() {
    let session = session_with_three_extra().await;
    let before = session.network.received_over_extra("devbox");
    session.send(1, FASTER).await;
    let received = session.network.received_over_extra("devbox") - before;
    assert!(received > 1_000_000, "{received}");
}

mod changed_maximum {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn closes_the_surplus_at_once() {
        let session = session_with_three_extra().await;

        for maximum in [3, 1] {
            session.set_maximum(maximum).await;
            assert_eq!(session.extra_count(), maximum - 1);
            assert_eq!(session.primary.list_syncs().await.unwrap(), []);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn loses_nothing_during_an_upload() {
        let session = session_with_three_extra().await;

        session.network.freeze("devbox");
        let sending = tokio::spawn(send(Arc::clone(&session.primary), FASTER));
        sleep(Duration::from_millis(500)).await;
        session.set_maximum(2).await;
        assert_eq!(session.extra_count(), 1);

        session.network.unfreeze("devbox");
        expect_answers(sending.await.unwrap()).await;
    }

    #[tokio::test(start_paused = true)]
    async fn ends_running_attempts() {
        for condition in [ExtraCondition::LoginHangs, ExtraCondition::AddingHangs] {
            let session = Session::start(8, condition).await;
            session.send_until_login().await;
            assert_eq!(session.extra_count(), 1, "{condition:?}");

            session.set_maximum(1).await;
            assert_eq!(session.extra_count(), 0, "{condition:?}");
            session.send(4, FAST).await;
            assert_eq!(session.login_count(), 1, "{condition:?}");
        }
    }

    #[tokio::test(start_paused = true)]
    async fn ends_all_attempts_of_a_step_over_it() {
        let session = Session::start(8, ExtraCondition::Joins).await;
        session.send_until_login().await;
        session
            .network
            .set_extra("devbox", ExtraCondition::LoginHangs);
        session.send(8, FASTER).await;
        assert_eq!(session.extra_count(), 3);

        session.set_maximum(3).await;
        sleep(Duration::from_secs(1)).await;
        assert_eq!(session.extra_count(), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn allows_more_in_the_next_step() {
        for maximum in [1, 2] {
            let session = Session::start(maximum, ExtraCondition::Joins).await;
            session.send(4, FAST).await;
            session.send(4, FASTER).await;
            assert_eq!(session.extra_count(), maximum - 1);

            session.set_maximum(8).await;
            session.send(4, 2 * FASTER).await;
            assert!(session.extra_count() > maximum - 1, "raised from {maximum}");
        }
    }
}

/// A server or firewall counts the logins of all connections.
mod reconnecting {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn keeps_the_pace_of_logins() {
        let mut session = session_with_three_extra().await;
        session.reconnect().await;
        session.send(6, FAST).await;
        assert_eq!(session.login_count(), 3);

        // The end of the extra connections was no failure, so there is no longer wait.
        sleep(Duration::from_secs(20)).await;
        session.send(4, FAST).await;
        assert_eq!(session.login_count(), 4);
    }

    /// The attempt fails too when the primary connection ends, but the server has refused nothing.
    #[tokio::test(start_paused = true)]
    async fn during_an_attempt_starts_no_wait() {
        // Several events arrive at once then, in any order.
        for _ in 0..4 {
            let mut session = Session::start(8, ExtraCondition::AddingHangs).await;
            session.send_until_login().await;
            session.reconnect().await;
            session.send(4, FAST).await;
            assert_eq!(session.login_count(), 2);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn keeps_the_wait_after_a_failure() {
        let mut session = Session::start(8, ExtraCondition::RefusedAfter(0)).await;
        session.send_until_login().await;
        session.reconnect().await;
        session.send(6, FAST).await;
        assert_eq!(session.login_count(), 1);
    }
}

mod failure {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn delays_the_next_attempt() {
        for condition in [
            ExtraCondition::RefusedAfter(0),
            ExtraCondition::HasNoPipes,
            ExtraCondition::AddingFails,
        ] {
            let session = Session::start(8, condition).await;
            session.send(9, FAST).await;
            assert_eq!(session.login_count(), 1, "{condition:?}");
            assert_eq!(session.extra_count(), 0, "{condition:?}");
            assert_eq!(session.primary.list_syncs().await.unwrap(), []);

            sleep(Duration::from_secs(10 * 60)).await;
            session.send(4, FAST).await;
            assert_eq!(session.login_count(), 2, "{condition:?}");
        }
    }

    #[tokio::test(start_paused = true)]
    async fn keeps_the_connections_that_have_joined() {
        let session = Session::start(8, ExtraCondition::RefusedAfter(2)).await;
        session.send_until_login().await;
        session.send(8, FASTER).await;
        assert_eq!(session.login_count(), 3);
        assert_eq!(session.extra_count(), 2);
    }
}

/// An SSH server can block this machine after a few refused logins.
mod refused_login {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn of_exec_prevents_extra_logins_until_the_user_clears_it() {
        let session = Session::start(8, ExtraCondition::Joins).await;
        let refused = session.servers.helper(&devbox()).await;
        assert_eq!(refused.err().unwrap().code, "server-auth-failed");
        session.send(10, FAST).await;
        assert_eq!(session.login_count(), 0);

        session.servers.forget_failure(&devbox()).await.unwrap();
        session.send_until_login().await;
    }

    /// A running flush can still use the primary connection from before.
    #[tokio::test(start_paused = true)]
    async fn of_a_new_primary_connection_prevents_extra_logins() {
        let session = Session::start(8, ExtraCondition::Joins).await;
        let old = Arc::downgrade(&session.primary);
        session.servers.disconnect(&devbox(), &old);
        session.network.set("devbox", Condition::RefusesLogins);
        let refused = session.servers.primary(&devbox(), Caller::Command).await;
        assert_eq!(refused.err().unwrap().code, "server-auth-failed");

        session.send(10, FAST).await;
        assert_eq!(session.login_count(), 0);
    }
}

/// No extra connection outlives its session, whichever step it has reached.
mod end_of_the_session {
    use super::*;

    const STEPS: [ExtraCondition; 3] = [
        ExtraCondition::LoginHangs,
        ExtraCondition::AddingHangs,
        ExtraCondition::Joins,
    ];

    async fn session_with_extra(condition: ExtraCondition) -> Session {
        let session = Session::start(8, condition).await;
        session.send_until_login().await;
        assert_eq!(session.extra_count(), 1, "{condition:?}");
        session
    }

    #[tokio::test(start_paused = true)]
    async fn closes_them_when_the_connection_is_lost() {
        for condition in STEPS {
            let session = session_with_extra(condition).await;
            session.network.cut("devbox").await;
            sleep(Duration::from_secs(1)).await;
            assert_eq!(session.extra_count(), 0, "{condition:?}");
        }
    }

    #[tokio::test(start_paused = true)]
    async fn closes_them_when_the_daemon_closes_the_connection() {
        for condition in STEPS {
            let Session {
                network,
                servers,
                primary,
            } = session_with_extra(condition).await;
            servers.disconnect(&devbox(), &Arc::downgrade(&primary));
            drop(primary);
            sleep(Duration::from_secs(1)).await;
            assert_eq!(network.extra_count("devbox"), 0, "{condition:?}");
        }
    }

    #[test]
    fn closes_them_when_the_daemon_stops() {
        for condition in STEPS {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_time()
                .start_paused(true)
                .build()
                .unwrap();
            let session = runtime.block_on(session_with_extra(condition));
            runtime.shutdown_background();
            assert_eq!(session.extra_count(), 0, "{condition:?}");
        }
    }
}
