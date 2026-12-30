use std::fs;

use super::*;
use crate::daemon::syncs::tests;

/// `yonder sync delete` waits for the task, and `yonder sync create` can be quicker with the same deletion.
#[tokio::test(start_paused = true)]
async fn everyone_who_waited_learns_that_somebody_else_has_deleted_the_sync() {
    let network = tests::network(&["devbox"]);
    let syncs = network.syncs();
    let created = tests::create(&network, &syncs, "my-project", &["devbox"]).await;
    created.unwrap();
    let server: ServerName = "devbox".to_owned().try_into().unwrap();
    let local = tests::key(&syncs, "my-project").await.unwrap();
    let sync = syncs.registered(&local).await.unwrap();
    let key = sync.copy(&local.name, &server);
    let record = network.path("devbox/.yonder/syncs/my-project.json");
    let content = fs::read(&record).unwrap();
    fs::write(&record, "{").unwrap();
    syncs
        .delete(key.name.clone(), false, true)
        .await
        .unwrap_err();
    fs::write(&record, content).unwrap();

    let attempt = syncs.attempts.of(&key.id);
    let settle = || syncs.delete_owed(&attempt, &server, &key, Caller::Command);
    let first = settle().await.unwrap();
    assert!(matches!(first, Settled::Deleted(Some(_))), "{first:?}");
    assert_eq!(settle().await.unwrap(), first);
}
