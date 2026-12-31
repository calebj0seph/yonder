use tokio::time::sleep;

use super::*;
use crate::{
    daemon::syncs::watch::{FIRST_RETRY, LAST_RETRY},
    protocol::{change::FailureReason, message::Failure},
};

fn failed() -> PostponedFiles {
    let failed = FailedPath {
        path: "large".to_owned().try_into().unwrap(),
        reason: FailureReason::DiskFull(Failure(String::new())),
    };

    PostponedFiles {
        refused: vec![(failed, Entry::Directory)],
        ..PostponedFiles::default()
    }
}

#[tokio::test(start_paused = true)]
async fn waits_longer_after_each_attempt() {
    let mut postponed = Postponed::default();
    let mut waits = Vec::new();
    for _ in 0..8 {
        postponed.update(failed(), true);
        let wait = postponed.until().unwrap() - Instant::now();
        waits.push(wait);
        assert_eq!(postponed.files(), failed());

        sleep(wait).await;
        assert!(postponed.files().is_empty());
    }

    assert_eq!(waits[..2], [FIRST_RETRY, 2 * FIRST_RETRY]);
    assert_eq!(waits[7], LAST_RETRY);
}

/// Otherwise edits to other files would keep pushing back the next retry forever.
#[tokio::test(start_paused = true)]
async fn does_not_wait_longer_after_a_flush_without_the_files() {
    let mut postponed = Postponed::default();
    postponed.update(failed(), true);
    let until = postponed.until();

    sleep(FIRST_RETRY / 2).await;
    postponed.update(failed(), false);
    assert_eq!(postponed.until(), until);
}
