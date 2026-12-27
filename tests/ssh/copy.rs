//! Tests that copy files to a server in its sandbox, with the driver of the server's own tests.

use std::env::consts::OS;

use tokio::runtime::Runtime;

use super::{
    driver::{Driver, FlushError, Flushed, Wire},
    protocol::{
        hello::{ClientDetails, Role, SessionId},
        message::{FileCheck, Reply, Request, SyncKey},
    },
    sync::id::Id,
    transport::{self, Connection},
    *,
};

/// A sync `my-project` on the server, over a connection that stays open.
struct Copy {
    wire: Wire,
    driver: Driver,
    runtime: Runtime,
    /// The data root on the server.
    root: String,
    /// Dropping it ends `ssh`, and its directory is that of the driver.
    _connection: (Client, Option<tokio::process::Child>),
}

impl Copy {
    /// Creates the sync in the data root `~/<name>-<OS>`, which can exist already.
    fn new(name: &str, command: &str) -> Self {
        let client = Client::new();
        let root = format!("/home/tester/{name}-{OS}");
        let ssh = client.ssh(&format!("{command} serve --stdio --root {root}"));
        let details = ClientDetails {
            role: Role::Primary,
            session: SessionId::random(),
        };
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let data_root = root.clone().try_into().unwrap();
        let connection = runtime.block_on(transport::connect(&ssh, &data_root, &details));
        let Connection { link, ssh, .. } = connection.unwrap();
        let driver = Driver {
            directory: client.directory.path().join("my-project"),
            cache: client.directory.path().join("cache"),
            key: SyncKey {
                name: "my-project".to_owned().try_into().unwrap(),
                id: Id::random(),
            },
        };
        fs::create_dir(&driver.directory).unwrap();
        let mut copy = Self {
            wire: Wire::new(link),
            driver,
            runtime,
            root,
            _connection: (client, ssh),
        };
        let client = Id::random();
        assert_eq!(
            copy.request(Request::OpenRoot { client }),
            Reply::RootOpened
        );
        let create = Request::CreateSync(copy.driver.key.clone());
        assert_eq!(copy.request(create), Reply::SyncCreated);
        copy
    }

    fn request(&mut self, request: Request) -> Reply {
        let replies = self.runtime.block_on(self.wire.request(request));
        replies.unwrap().pop().unwrap()
    }

    fn write(&self, path: &str, content: &[u8]) {
        let path = self.driver.directory.join(path);
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(path, content).unwrap();
    }

    fn flush(&mut self) -> Result<Flushed, FlushError> {
        self.runtime
            .block_on(self.driver.flush(&mut self.wire, FileCheck::Changed))
    }
}

/// Changes files in every way inside the sandbox. The server reads all of them again at the end.
fn expect_copy(name: &str, command: &str) {
    let mut copy = Copy::new(name, command);
    copy.write("source/main.rs", b"old");
    copy.write("removed/file", b"old");
    copy.write("large", &b"content".repeat(100_000));
    copy.flush().unwrap();
    copy.write("source/main.rs", b"new");
    fs::remove_dir_all(copy.driver.directory.join("removed")).unwrap();
    copy.write("removed", b"a file now");
    #[cfg(unix)]
    std::os::unix::fs::symlink("source", copy.driver.directory.join("link")).unwrap();
    copy.flush().unwrap();
    let check = copy.driver.flush(&mut copy.wire, FileCheck::All);
    let again = copy.runtime.block_on(check).unwrap();
    assert_eq!(again.change_count, 0);

    let root = &copy.root;
    let (client, _) = &copy._connection;
    let source = client.on_server(&format!(
        "cd {root}/my-project && cat source/main.rs removed"
    ));
    assert_eq!(source, "newa file now");
    let staged = client.on_server(&format!("find {root}/.yonder/staging -type f"));
    assert_eq!(staged, "");
}

#[test]
#[ignore = "needs tests/ssh/run.sh"]
fn works_in_the_sandbox() {
    expect_copy("copied", "yonder");
}

#[test]
#[ignore = "needs tests/ssh/run.sh"]
fn works_without_a_sandbox() {
    expect_copy("bare-copied", "yonder-without-sandbox");
}

/// Only `root` can mount, which the tests are in a container.
#[cfg(unix)]
mod mounts {
    use super::{
        protocol::change::{FailedPath, FailureReason},
        *,
    };

    fn run(program: &str, arguments: &[&str]) {
        let output = Command::new(program).args(arguments).output().unwrap();
        assert!(output.status.success(), "{output:?}");
    }

    /// Something that is mounted until this is dropped.
    struct Mount(String);

    impl Mount {
        fn new(options: &[&str], place: &str) -> Self {
            run("mount", &[options, &[place]].concat());
            Self(place.to_owned())
        }
    }

    impl Drop for Mount {
        fn drop(&mut self) {
            // A server that has just lost its client can keep a file open for a moment.
            run("umount", &["--lazy", &self.0]);
        }
    }

    #[track_caller]
    fn expect_blocked(flushed: Result<Flushed, FlushError>, expected: &str) {
        let Err(FlushError::Paths(failed)) = flushed else {
            panic!("{flushed:?}");
        };
        for FailedPath { path, reason } in failed {
            assert_eq!(path.as_str(), expected);
            let FailureReason::Blocked(reason) = reason else {
                panic!("{reason:?}");
            };
            assert!(reason.to_string().contains("Unmount it"), "{reason}");
        }
    }

    fn expect_untouched(name: &str, command: &str) {
        let mut copy = Copy::new(name, command);
        let place = format!("{}/my-project", copy.root);
        let outside = format!("/home/tester/{name}-outside");
        fs::create_dir(&outside).unwrap();
        // The name of a file that is ours, below the mount.
        fs::write(format!("{outside}/file"), "someone's").unwrap();
        run("chown", &["-R", "tester", &outside]);
        copy.write("a/file", b"old");
        copy.write("b", b"old");
        copy.flush().unwrap();

        {
            let _mount = Mount::new(&["--bind", &outside], &format!("{place}/a"));
            // The files of the sync are hidden, so both sides are not equal.
            expect_blocked(copy.flush(), "a");
            copy.write("a/file", b"new");
            expect_blocked(copy.flush(), "a");
            fs::remove_dir_all(copy.driver.directory.join("a")).unwrap();
            expect_blocked(copy.flush(), "a");
        }
        copy.flush().unwrap();
        assert!(!Path::new(&place).join("a").exists());

        {
            let file = format!("{outside}/file");
            let _mount = Mount::new(&["--bind", &file], &format!("{place}/b"));
            expect_blocked(copy.flush(), "b");
            fs::remove_file(copy.driver.directory.join("b")).unwrap();
            expect_blocked(copy.flush(), "b");
        }
        copy.flush().unwrap();
        assert!(!Path::new(&place).join("b").exists());
        assert_eq!(
            fs::read_to_string(format!("{outside}/file")).unwrap(),
            "someone's"
        );

        // A mount on an empty directory hides nothing.
        fs::create_dir(copy.driver.directory.join("c")).unwrap();
        copy.flush().unwrap();
        let _mount = Mount::new(&["--bind", &outside], &format!("{place}/c"));
        copy.flush().unwrap();
        fs::remove_dir(copy.driver.directory.join("c")).unwrap();
        copy.flush().unwrap();
        assert_eq!(
            fs::read_to_string(format!("{outside}/file")).unwrap(),
            "someone's"
        );
    }

    #[test]
    #[ignore = "needs tests/ssh/run.sh"]
    fn are_never_changed_in_the_sandbox() {
        expect_untouched("copied-mounts", "yonder");
    }

    #[test]
    #[ignore = "needs tests/ssh/run.sh"]
    fn are_never_changed_without_a_sandbox() {
        expect_untouched("bare-copied-mounts", "yonder-without-sandbox");
    }

    /// Mounts a small disk at the data root of a new sync. `limit` is an option of `tmpfs`.
    fn small_disk(name: &str, limit: &str) -> (Mount, String) {
        let root = format!("/home/tester/{name}-{OS}");
        run("mkdir", &[&root]);
        let options = format!("{limit},mode=0700");
        let mount = Mount::new(&["-t", "tmpfs", "-o", &options, "tmpfs"], &root);
        run("chown", &["tester", &root]);
        (mount, root)
    }

    /// Leaves this number of bytes on a disk, and returns the file that takes up the rest.
    fn fill(root: &str, left: u64) -> PathBuf {
        let path = Path::new(root).join("filler");
        let mut file = fs::File::create(&path).unwrap();
        let block = [7; 4096];
        while file.write_all(&block).is_ok() {}
        let size = file.metadata().unwrap().len();
        file.set_len(size - left).unwrap();
        path
    }

    /// Flushes changes with more and more space, so that the disk is full at one step after another.
    /// `change` makes the changes of a round. Returns the errors.
    fn flush_on_full_disks(name: &str, change: impl Fn(&Copy, u64)) -> String {
        let (_mount, root) = small_disk(name, "size=8m");
        let mut copy = Copy::new(name, "yonder");
        let someones = Path::new(&root).join("my-project/build");
        fs::write(&someones, "someone's").unwrap();
        let mut errors = String::new();
        for round in 0..100 {
            change(&copy, round);
            let filler = fill(&root, round * 4096);
            let flushed = copy.flush();
            fs::remove_file(filler).unwrap();
            if let Err(error) = flushed {
                let error = format!("{error:?}");
                assert!(error.contains("No space left"), "{round}: {error}");
                errors += &error;
                let again = copy.flush();
                again.unwrap_or_else(|error| panic!("{round}: {error:?}"));
            }
            assert_eq!(fs::read_to_string(&someones).unwrap(), "someone's");
        }
        errors
    }

    #[test]
    #[ignore = "needs tests/ssh/run.sh"]
    fn of_a_full_disk_leave_the_sync_in_order_after_files() {
        let errors = flush_on_full_disks("full-files", |copy, round| {
            for file in 0..40 {
                let content = format!("{round} {file}").repeat(100);
                copy.write(&format!("{}/{file}", round % 3), content.as_bytes());
            }
            copy.write("large", round.to_string().repeat(100_000).as_bytes());
            let old = ((round + 1) % 3).to_string();
            let _ = fs::remove_dir_all(copy.driver.directory.join(old));
        });
        assert!(errors.contains("could not change the files"), "{errors}");
        assert!(errors.contains("could not receive a file"), "{errors}");
    }

    /// A directory needs no staged file, so the index is the first to find the disk full.
    #[test]
    #[ignore = "needs tests/ssh/run.sh"]
    fn of_a_full_disk_leave_the_sync_in_order_after_directories() {
        let errors = flush_on_full_disks("full-directories", |copy, round| {
            let long = "directory".repeat(20);
            for number in 0..200 {
                let path = |round| format!("{round}-{number}-{long}");
                fs::create_dir(copy.driver.directory.join(path(round))).unwrap();
                if round > 0 {
                    fs::remove_dir(copy.driver.directory.join(path(round - 1))).unwrap();
                }
            }
        });
        assert!(errors.contains(".yonder/indexes/"), "{errors}");
    }

    /// Creating the index fails at the end of the space that the record still finds.
    #[test]
    #[ignore = "needs tests/ssh/run.sh"]
    fn of_a_full_disk_say_how_to_create_a_sync() {
        let (_mount, root) = small_disk("full-created", "size=8m");
        let mut copy = Copy::new("full-created", "yonder");
        let mut errors = String::new();
        for left in 0..40 {
            let key = SyncKey {
                name: format!("sync-{left}").try_into().unwrap(),
                id: Id::random(),
            };
            let filler = fill(&root, left * 4096);
            let created = copy.request(Request::CreateSync(key.clone()));
            fs::remove_file(filler).unwrap();
            if let Reply::Failed(failure) = created {
                assert!(
                    failure.to_string().contains("Free some space"),
                    "{left}: {failure}"
                );
                errors += &failure.to_string();
            }
            let deleted = copy.request(Request::DeleteSync(key));
            assert!(matches!(deleted, Reply::SyncDeleted { .. }), "{deleted:?}");
        }
        assert!(errors.contains(".yonder/indexes/"), "{errors}");
    }

    /// The disk has space and no room for another file, so the directories are the first to fail.
    #[test]
    #[ignore = "needs tests/ssh/run.sh"]
    fn without_room_for_a_directory_lead_to_a_repair_later() {
        let (_mount, root) = small_disk("few-files", "size=64m,nr_inodes=60");
        let mut copy = Copy::new("few-files", "yonder");
        copy.write("z/file", b"content");
        copy.flush().unwrap();
        // A file is in the place of the directory. Yonder deletes it, and another directory takes its
        // place on the disk first.
        let place = Path::new(&root).join("my-project/z");
        fs::remove_dir_all(&place).unwrap();
        fs::write(&place, "someone's").unwrap();
        for number in 0..100 {
            let name = format!("a-{number}");
            fs::create_dir(copy.driver.directory.join(name)).unwrap();
        }
        let Err(FlushError::Paths(failed)) = copy.flush() else {
            panic!("the disk had enough room");
        };
        assert!(
            failed.iter().any(|failed| failed.path.as_str() == "z"),
            "{failed:?}"
        );
        for FailedPath { path, reason } in failed {
            let FailureReason::Failed(reason) = reason else {
                panic!("{path:?}: {reason:?}");
            };
            assert!(reason.to_string().contains("Free some space"), "{reason}");
        }
        for number in 0..100 {
            let name = format!("a-{number}");
            fs::remove_dir(copy.driver.directory.join(name)).unwrap();
        }
        copy.flush().unwrap();
        assert_eq!(fs::read_to_string(place.join("file")).unwrap(), "content");
    }

    #[test]
    #[ignore = "needs tests/ssh/run.sh"]
    fn of_a_full_disk_do_not_stop_a_deletion() {
        let (_mount, root) = small_disk("full-deleted", "size=8m");
        let mut copy = Copy::new("full-deleted", "yonder");
        copy.write("file", b"content");
        copy.flush().unwrap();
        fill(&root, 0);
        let delete = Request::DeleteSync(copy.driver.key.clone());
        let deleted = Reply::SyncDeleted {
            had_directory: true,
        };
        assert_eq!(copy.request(delete), deleted);
        assert!(!Path::new(&root).join("my-project").exists());
        assert_eq!(copy.request(Request::ListSyncs), Reply::Syncs(Vec::new()));
        for left in ["indexes", "staging", "syncs"] {
            let directory = Path::new(&root).join(".yonder").join(left);
            assert_eq!(fs::read_dir(directory).unwrap().count(), 0, "{left}");
        }
    }
}
