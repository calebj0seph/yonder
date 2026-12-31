use tokio::time::advance;

use super::*;
use crate::daemon::fake::{Condition, Network};

const LONG: Duration = Duration::from_secs(24 * 60 * 60);

/// A network with one server, called `devbox`.
fn devbox(condition: Condition) -> (Network, Servers) {
    let network = Network::new(&["devbox"]);
    network.set("devbox", condition);
    let servers = network.servers();
    (network, servers)
}

fn name() -> ServerName {
    "devbox".to_owned().try_into().unwrap()
}

/// Opens a primary connection to `devbox`, panicking on error.
async fn open(servers: &Servers) -> Arc<Primary> {
    match servers.primary(&name(), Caller::Command).await {
        Ok(primary) => primary,
        Err(error) => panic!("{error:?}"),
    }
}

async fn connect(servers: &Servers) -> Result<Arc<Primary>, String> {
    servers
        .primary(&name(), Caller::Command)
        .await
        .map_err(|error| error.code.into_owned())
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
        let primary = open(&servers).await;

        network.cut("devbox").await;
        let lost = primary.list_syncs().await.unwrap_err();
        assert_eq!(lost.code, "server-connection-lost");

        let primary = open(&servers).await;
        assert_eq!(primary.list_syncs().await.unwrap(), []);
        assert_eq!(network.login_count("devbox"), 2);
    }

    #[tokio::test(start_paused = true)]
    async fn is_replaced_after_a_change_in_the_configuration() {
        let (network, servers) = devbox(Condition::Up);
        open(&servers).await;

        change_configuration(&network);
        open(&servers).await;
        assert_eq!(network.login_count("devbox"), 2);
    }
}

#[tokio::test(start_paused = true)]
async fn leave_the_data_root_after_the_user_removed_them() {
    let (network, servers) = devbox(Condition::Up);
    open(&servers).await;

    network.configure(&[]);
    servers.config().await.unwrap();
    network.configure(&["devbox"]);

    let other = network.servers();
    open(&other).await;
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

    /// The daemon repeats the failure for 15 seconds, so running the command again at once would not help.
    #[tokio::test(start_paused = true)]
    async fn suggests_the_check_when_the_connection_ends_before_the_data_root_is_open() {
        let (network, servers) = devbox(Condition::Up);
        network.cut_after("devbox", &[0]);

        let opened = servers.primary(&name(), Caller::Command).await;
        let error = opened.err().unwrap();
        assert_eq!(error.code, "server-connection-lost");

        let hint = error.hint.unwrap();
        assert!(hint.contains("`yonder server check devbox`"), "{hint}");
        assert!(!hint.contains("the command again"), "{hint}");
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

/// Rewrites the configuration file so `devbox` uses a different data root.
fn change_configuration(network: &Network) {
    let text = "[servers.devbox]\ndestination = \"devbox\"\nroot = \"/srv/other\"\n";
    std::fs::write(network.config_path(), text).unwrap();
}
