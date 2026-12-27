use std::pin::pin;

use tokio::time::timeout;

use super::*;
use crate::test_directory::TestDirectory;

#[tokio::test]
async fn takes_the_lock_after_a_command_has_looked_for_a_daemon() {
    let parent = TestDirectory::new();
    let directory = StateDirectory::at(parent.path().join("yonder")).unwrap();
    let command = directory.lock_file().unwrap();
    command.lock_shared().unwrap();
    let mut lock = pin!(directory.lock());
    let early = timeout(Duration::ZERO, &mut lock).await;
    assert!(early.is_err(), "{early:?}");
    drop(command);
    assert!(lock.await.unwrap().is_some());
}

#[cfg(unix)]
mod access {
    use std::os::unix::fs::PermissionsExt;

    use super::*;

    #[test]
    fn creates_a_directory_for_its_user_only() {
        let parent = TestDirectory::new();
        let directory = StateDirectory::at(parent.path().join("state/yonder")).unwrap();
        let mode = fs::metadata(directory.path()).unwrap().permissions().mode();
        assert_eq!(mode & 0o7777, 0o700);
    }

    #[test]
    fn refuses_a_directory_that_other_users_can_access() {
        let parent = TestDirectory::new();
        for mode in [0o750, 0o701] {
            fs::set_permissions(parent.path(), fs::Permissions::from_mode(mode)).unwrap();
            let error = StateDirectory::at(parent.path().to_owned()).err();
            assert!(
                matches!(error, Some(DaemonError::StateDirectory { .. })),
                "{error:?}"
            );
        }
    }
}
