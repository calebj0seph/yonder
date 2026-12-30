use std::sync::Arc;

use super::*;
use crate::{
    daemon::{
        fake::{ExtraCondition, Network},
        primary::Pending,
        servers::{Caller, Servers},
    },
    protocol::{change::Changes, content::Compressed, message::SyncKey},
    sync::{chunks::tests::noise, id::Id},
};

struct Session {
    network: Network,
    servers: Servers,
    primary: Arc<Primary>,
}

impl Session {
    /// Connects to the server `devbox` with `max_connections` set to `maximum`.
    async fn start(maximum: usize, condition: ExtraCondition) -> Self {
        let network = Network::new(&["devbox"]);
        network.set_max_connections(maximum);
        network.set_extra("devbox", condition);
        let servers = network.servers();
        let primary = servers.primary(&devbox(), Caller::Command).await.unwrap();
        Self {
            network,
            servers,
            primary,
        }
    }

    /// Makes the writer wait for `time`, because it has more to send than the frozen server takes. Then the
    /// server continues, and answers all requests.
    async fn keep_busy(&self, time: Duration) {
        self.network.freeze("devbox");
        let sending = tokio::spawn(send_much(Arc::clone(&self.primary)));
        sleep(time).await;
        self.network.unfreeze("devbox");
        expect_answers(sending.await.unwrap()).await;
    }

    fn extra_count(&self) -> usize {
        self.network.extra_count("devbox")
    }

    fn login_count(&self) -> usize {
        self.network.extra_login_count("devbox")
    }
}

fn devbox() -> ServerName {
    "devbox".to_owned().try_into().unwrap()
}

/// Sends about 7 MB in requests that the server refuses, because it has no such sync.
async fn send_much(primary: Arc<Primary>) -> Vec<Pending> {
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
            contents: Compressed::new(&noise(0, 250_000)),
        },
    };

    let mut pending = Vec::new();
    for _ in 0..28 {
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
async fn opens_none_before_the_line_is_busy() {
    let session = Session::start(4, ExtraCondition::Joins).await;
    sleep(Duration::from_secs(60)).await;
    session.keep_busy(Duration::from_secs(1)).await;
    sleep(Duration::from_secs(60)).await;
    assert_eq!(session.login_count(), 0);
}

#[tokio::test(start_paused = true)]
async fn opens_as_many_as_the_setting_allows() {
    for maximum in [2, 5, 16] {
        let session = Session::start(maximum, ExtraCondition::Joins).await;
        for _ in 0..2 {
            session.keep_busy(Duration::from_secs(5)).await;
            sleep(Duration::from_secs(60)).await;
            assert_eq!(session.extra_count(), maximum - 1);
        }
        assert_eq!(session.login_count(), maximum - 1);
        assert_eq!(session.primary.list_syncs().await.unwrap(), []);
    }
}

#[tokio::test(start_paused = true)]
async fn sends_data_over_the_extra_connections_as_well() {
    let session = Session::start(4, ExtraCondition::Joins).await;
    session.keep_busy(Duration::from_secs(5)).await;
    sleep(Duration::from_secs(10)).await;

    let before = session.network.received_over_extra("devbox");
    session.keep_busy(Duration::from_secs(1)).await;
    sleep(Duration::from_secs(10)).await;
    let received = session.network.received_over_extra("devbox") - before;
    // Each of them only carries a little at first.
    assert!(received > 1_000_000, "{received}");
}

#[tokio::test(start_paused = true)]
async fn opens_none_by_default() {
    let network = Network::new(&["devbox"]);
    let servers = network.servers();
    let primary = servers.primary(&devbox(), Caller::Command).await.unwrap();
    let session = Session {
        network,
        servers,
        primary,
    };
    session.keep_busy(Duration::from_secs(10)).await;
    sleep(Duration::from_secs(60)).await;
    assert_eq!(session.login_count(), 0);
}

#[tokio::test(start_paused = true)]
async fn closes_some_when_the_setting_is_lowered() {
    let session = Session::start(8, ExtraCondition::Joins).await;
    session.keep_busy(Duration::from_secs(5)).await;
    sleep(Duration::from_secs(1)).await;
    assert_eq!(session.extra_count(), 7);

    for maximum in [3, 1] {
        session.network.set_max_connections(maximum);
        session.servers.config().await.unwrap();
        sleep(Duration::from_secs(1)).await;
        assert_eq!(session.extra_count(), maximum - 1);
        assert_eq!(session.primary.list_syncs().await.unwrap(), []);
    }
}

#[tokio::test(start_paused = true)]
async fn loses_nothing_when_connections_close_during_an_upload() {
    let session = Session::start(4, ExtraCondition::Joins).await;
    session.keep_busy(Duration::from_secs(5)).await;
    sleep(Duration::from_secs(10)).await;
    assert_eq!(session.extra_count(), 3);

    session.network.freeze("devbox");
    let sending = tokio::spawn(send_much(Arc::clone(&session.primary)));
    sleep(Duration::from_secs(1)).await;
    session.network.set_max_connections(2);
    session.servers.config().await.unwrap();
    session.network.unfreeze("devbox");

    expect_answers(sending.await.unwrap()).await;
    assert_eq!(session.extra_count(), 1);
}

mod failure {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn ends_the_attempts_of_the_session() {
        for condition in [
            ExtraCondition::RefusedAfter(0),
            ExtraCondition::HasNoPipes,
            ExtraCondition::AddingFails,
        ] {
            let session = Session::start(8, condition).await;
            for _ in 0..2 {
                session.keep_busy(Duration::from_secs(5)).await;
                sleep(Duration::from_secs(60)).await;
            }
            assert_eq!(session.login_count(), 1, "{condition:?}");
            assert_eq!(session.extra_count(), 0, "{condition:?}");
            assert_eq!(session.primary.list_syncs().await.unwrap(), []);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn keeps_the_connections_that_have_joined() {
        let session = Session::start(8, ExtraCondition::RefusedAfter(3)).await;
        session.keep_busy(Duration::from_secs(5)).await;
        sleep(Duration::from_secs(60)).await;
        assert_eq!(session.extra_count(), 3);
        // One alone, then three at once, of which the last is refused.
        assert_eq!(session.login_count(), 4);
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
        let session = Session::start(4, condition).await;
        session.keep_busy(Duration::from_secs(5)).await;
        assert!(session.extra_count() > 0, "{condition:?}");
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
