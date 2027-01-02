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

#[tokio::test]
async fn keeps_the_content_of_a_file_that_the_start_lock_is_a_hard_link_to() {
    let parent = TestDirectory::new();
    let directory = StateDirectory::at(parent.path().join("yonder")).unwrap();
    let file = parent.path().join("file");
    fs::write(&file, "content").unwrap();
    fs::hard_link(&file, directory.path().join("start.lock")).unwrap();

    directory.lock_start().await.unwrap();
    assert_eq!(fs::read(&file).unwrap(), b"content");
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

    /// A directory can pass its access control list on to entries created inside it, and the Unix mode does
    /// not restrict that list.
    #[cfg(target_os = "macos")]
    #[test]
    fn removes_the_access_list_that_the_directory_has_inherited() {
        let run = |program: &str, arguments: &[&str], path: &Path| {
            let mut command = std::process::Command::new(program);
            let output = command.args(arguments).arg(path).output().unwrap();
            assert!(output.status.success(), "{output:?}");
            String::from_utf8(output.stdout).unwrap()
        };

        let parent = TestDirectory::new();
        let rule = "everyone allow list,search,file_inherit,directory_inherit";
        run("chmod", &["+a", rule], parent.path());

        for is_there in [false, true] {
            let path = parent.path().join(format!("yonder-{is_there}"));
            if is_there {
                fs::create_dir(&path).unwrap();
                fs::set_permissions(&path, fs::Permissions::from_mode(0o700)).unwrap();
            }

            let directory = StateDirectory::at(path).unwrap();
            fs::write(directory.endpoint(), "key").unwrap();

            for path in [directory.path(), &directory.endpoint()] {
                // Each ACL entry adds a line to `ls -lde`, so one line means no ACL entries remain.
                let shown = run("ls", &["-lde"], path);
                assert_eq!(shown.lines().count(), 1, "{shown}");
            }
        }
    }
}

#[cfg(windows)]
mod access {
    use super::*;
    use crate::{
        test_directory::link_directory,
        windows::security::tests::{self as security, icacls},
    };

    /// Grants full access to the `Users` group.
    const OTHERS: &str = "*S-1-5-32-545:(OI)(CI)F";

    /// Returns the access rules of the target at `path`.
    fn rules(path: &Path) -> String {
        // `icacls` handles long paths and resolves links only when given a canonicalised path.
        security::rules(&fs::canonicalize(path).unwrap())
    }

    /// `P` marks that the directory inherits no rules, and `OW` is the account that owns the file.
    #[track_caller]
    fn assert_private(directory: &Path) {
        assert_eq!(rules(directory), "D:PAI(A;OICI;RC;;;OW)(A;OICI;FA;;;USER)");
    }

    /// Creates a directory accessible to other users inside a parent directory that is also accessible to
    /// them.
    fn open_to_others(name: &str) -> StateDirectory {
        let parent = TestDirectory::new();
        icacls(parent.path(), &["/grant", OTHERS]);

        let directory = StateDirectory::at(parent.path().join(name)).unwrap();
        icacls(
            &fs::canonicalize(directory.path()).unwrap(),
            &["/grant", OTHERS],
        );

        directory
    }

    #[test]
    fn gives_access_to_the_current_user_only() {
        let directory = open_to_others("yonder");
        let files = ["older", "newer"].map(|file| directory.path().join(file));
        fs::write(&files[0], "").unwrap();
        directory.restrict().unwrap();
        fs::write(&files[1], "").unwrap();

        assert_private(directory.path());
        for file in files {
            assert_eq!(rules(&file), "D:AI(A;ID;RC;;;OW)(A;ID;FA;;;USER)");
        }
    }

    #[test]
    fn restricts_the_directory_that_a_link_leads_to() {
        let directory = open_to_others("yonder");
        let link = directory.path().with_file_name("link");
        link_directory(directory.path(), &link);

        StateDirectory::at(link).unwrap().restrict().unwrap();
        assert_private(directory.path());
    }

    #[test]
    fn restricts_a_directory_with_a_long_path_in_unicode() {
        let name = "日本語".repeat(30);
        let directory = open_to_others(&[&*name; 4].join("/"));

        directory.restrict().unwrap();
        assert_private(directory.path());
    }
}
