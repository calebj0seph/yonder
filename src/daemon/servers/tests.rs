use tokio::time::advance;

use super::*;
use crate::daemon::fake::{Condition, Network, no_helper};

const LONG: Duration = Duration::from_secs(24 * 60 * 60);

/// A network with one server, called `devbox`.
fn devbox(condition: Condition) -> (Network, Servers) {
    let network = Network::new(&["devbox"]);
    network.set("devbox", condition);
    let servers = Servers::new(
        Id::random(),
        network.config_path(),
        network.dial(),
        no_helper(),
    );
    (network, servers)
}

fn name() -> ServerName {
    "devbox".to_owned().try_into().unwrap()
}

async fn connect(servers: &Servers) -> Result<Arc<Primary>, String> {
    let primary = servers.primary(&name(), Caller::Command).await;
    primary.map_err(|error| error.code.into_owned())
}

mod connection {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn is_shared_by_commands_that_need_it_at_once() {
        let (network, servers) = devbox(Condition::Up);
        let commands = (0..5).map(|_| connect(&servers));
        for primary in futures_util::future::join_all(commands).await {
            assert!(primary.is_ok());
        }
        assert_eq!(network.login_count("devbox"), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn opens_again_after_it_ended() {
        let (network, servers) = devbox(Condition::Up);
        let primary = connect(&servers).await.ok().unwrap();
        network.cut("devbox").await;
        let lost = primary.list_syncs().await.unwrap_err();
        assert_eq!(lost.code, "server-connection-lost");

        let primary = connect(&servers).await.ok().unwrap();
        assert_eq!(primary.list_syncs().await.unwrap(), []);
        assert_eq!(network.login_count("devbox"), 2);
    }

    #[tokio::test(start_paused = true)]
    async fn is_replaced_after_a_change_in_the_configuration() {
        let (network, servers) = devbox(Condition::Up);
        connect(&servers).await.ok().unwrap();
        change_configuration(&network);
        connect(&servers).await.ok().unwrap();
        assert_eq!(network.login_count("devbox"), 2);
    }
}

#[tokio::test(start_paused = true)]
async fn leave_the_data_root_after_the_user_removed_them() {
    let (network, servers) = devbox(Condition::Up);
    connect(&servers).await.ok().unwrap();
    network.configure(&[]);
    servers.config().unwrap();
    network.configure(&["devbox"]);

    let other = Servers::new(
        Id::random(),
        network.config_path(),
        network.dial(),
        no_helper(),
    );
    let primary = other.primary(&name(), Caller::Command).await;
    assert!(primary.is_ok(), "the data root is still locked");
}

mod failure {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn allows_another_attempt_after_15_seconds() {
        let (network, servers) = devbox(Condition::Down);
        for _ in 0..2 {
            let error = connect(&servers).await.err();
            assert_eq!(error.as_deref(), Some("server-unreachable"));
        }
        assert_eq!(network.login_count("devbox"), 1);

        network.set("devbox", Condition::Up);
        advance(Duration::from_secs(15)).await;
        assert!(connect(&servers).await.is_ok());
    }

    #[tokio::test(start_paused = true)]
    async fn never_repeats_a_refused_login() {
        let (network, servers) = devbox(Condition::RefusesLogins);
        for _ in 0..3 {
            let error = connect(&servers).await.err();
            assert_eq!(error.as_deref(), Some("server-auth-failed"));
            advance(LONG).await;
        }
        assert_eq!(network.login_count("devbox"), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn is_forgotten_when_the_user_has_reached_the_server() {
        let (network, servers) = devbox(Condition::RefusesLogins);
        connect(&servers).await.err().unwrap();
        network.set("devbox", Condition::Up);
        servers.forget_failure(&name()).await.unwrap();
        assert!(connect(&servers).await.is_ok());
    }

    #[tokio::test(start_paused = true)]
    async fn is_forgotten_after_a_change_in_the_configuration() {
        let (network, servers) = devbox(Condition::RefusesLogins);
        connect(&servers).await.err().unwrap();
        network.set("devbox", Condition::Up);
        change_configuration(&network);
        assert!(connect(&servers).await.is_ok());
    }
}

/// Changes how the client reaches the server.
fn change_configuration(network: &Network) {
    let text = "[servers.devbox]\ndestination = \"devbox\"\nroot = \"/srv/other\"\n";
    std::fs::write(network.config_path(), text).unwrap();
}
