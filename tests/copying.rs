//! Crash, race and stress tests against the real sandboxed `yonder serve`. Requires Linux and a C
//! compiler.
//!
//! Most tests run `yonder` with its real daemon, using a wrapper script in place of `ssh` to start
//! `yonder serve`. The tracer-based tests intercept file-modifying system calls, either iterating
//! through every call or targeting a specific directory creation.
#![cfg(all(has_server, target_os = "linux"))]

use std::{
    collections::BTreeMap,
    fs,
    ops::Range,
    os::unix::fs::{PermissionsExt, symlink},
    path::{Path, PathBuf},
    process::Command,
    sync::{
        LazyLock,
        atomic::{AtomicUsize, Ordering},
    },
    thread,
    time::{Duration, Instant},
};

use serde_json::Value;
use tempfile::TempDir;
use yonder::{
    protocol::{
        frame::Frame,
        message::{FileCheck, Reply, Request, SyncKey},
    },
    sync::{
        id::Id,
        index::{Digest, Index},
    },
    transport::{
        self,
        remote::{DataRoot, SshCommand},
    },
};

/// The compiled tracer.
static TRACER: LazyLock<PathBuf> = LazyLock::new(|| {
    let program = Path::new(env!("CARGO_TARGET_TMPDIR")).join("tracer");
    let source = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/copying/tracer.c");
    let compiler = Command::new("cc")
        .args(["-O1", "-Wall", "-Werror", "-o"])
        .args([program.as_os_str(), source.as_ref()])
        .status()
        .unwrap();
    assert!(compiler.success());
    program
});

const SOMEONES: &str = "someone's";

/// The longest wait for an automatic flush.
const TIME_LIMIT: Duration = Duration::from_secs(30);

/// Wrapper script used in place of `ssh`. The last argument is the server command. The first connection
/// after a test writes a `trace` file runs under the tracer. The server runs with Linux's default open
/// file limit (1,024).
const SSH: &str = r#"#!/bin/sh
for command; do :; done
eval "set -- $command"
cd "$(dirname "$0")"
ulimit -n 1024
if [ -e trace ]; then
  mv trace traced
  { read -r tracer; read -r number; read -r path; } < traced
  exec "$tracer" "$number" "$path" "$@" 2> log
fi
exec "$@"
"#;

/// A synced local directory paired with a data root holding an older copy of the sync.
struct World {
    /// Holds the `ssh` script, configuration, daemon state and data root.
    directory: TempDir,
    source: PathBuf,
}

impl World {
    /// Creates a world whose pending local changes exercise every kind of sync operation.
    fn new() -> Self {
        let directory = tempfile::tempdir().unwrap();
        let source = directory.path().join("my-project");
        fs::create_dir(&source).unwrap();
        let world = Self { directory, source };
        world.configure();

        let (_, server) = world.run(&["server", "check", "devbox"]);
        assert_eq!(server["sandboxed"], true, "{server:#}");

        let write = |path: &str, content: &str| {
            let path = world.source.join(path);
            fs::create_dir_all(path.parent().unwrap()).unwrap();
            fs::write(path, content).unwrap();
        };

        write("changed", "old");
        write("large", &"old".repeat(50_000));
        write("also-changed-in-parts", &large("old"));
        write("changed-in-parts", &large("old"));
        write("removed/file", "old");
        write("left/file", "old");
        write("file-to-directory", "old");
        write("directory-to-file/file", "old");
        write("replaced/file", "old");

        let source = world.source.to_str().unwrap();
        let create = ["sync", "create", source, "--server", "devbox", "--no-watch"];
        let created = world.run(&create);
        assert_eq!(created.0, 0, "{:#}", created.1);
        world.flush().unwrap();

        for path in ["build", "left/build"] {
            fs::write(world.copy().join(path), SOMEONES).unwrap();
        }

        // Replace a synced directory on the server with a file, which the next flush must restore.
        fs::remove_dir_all(world.copy().join("replaced")).unwrap();
        fs::write(world.copy().join("replaced"), "a file").unwrap();

        for path in ["removed", "left", "directory-to-file"] {
            fs::remove_dir_all(world.source.join(path)).unwrap();
        }
        fs::remove_file(world.source.join("file-to-directory")).unwrap();

        write("changed", "new");
        write("large", &"new".repeat(50_000));
        write("also-changed-in-parts", &large("new"));
        write("changed-in-parts", &large("new"));
        write("new/directory/file", "new");
        write("new-file", "new");
        write("file-to-directory/file", "new");
        write("directory-to-file", "new");
        symlink("new-file", world.source.join("link")).unwrap();

        world.run(&["daemon", "stop"]);
        world
    }

    /// Writes the `ssh` wrapper script and a configuration pointing to it.
    fn configure(&self) {
        let ssh = self.path("ssh");
        fs::write(&ssh, SSH).unwrap();
        fs::set_permissions(&ssh, fs::Permissions::from_mode(0o700)).unwrap();

        let config = format!(
            "ssh = '{}'\n[servers.devbox]\ndestination = 'devbox'\nroot = '{}'\n\
             remote_command = '{}'\n",
            ssh.display(),
            self.path("root").display(),
            env!("CARGO_BIN_EXE_yonder"),
        );

        fs::create_dir_all(self.path("yonder")).unwrap();
        fs::write(self.path("yonder/config.toml"), config).unwrap();
    }

    fn path(&self, path: &str) -> PathBuf {
        self.directory.path().join(path)
    }

    fn copy(&self) -> PathBuf {
        self.path("root/my-project")
    }

    /// Clones the server data root and daemon state into a fresh temporary directory.
    fn fork(&self) -> Self {
        let directory = tempfile::tempdir().unwrap();
        let mut copy = Command::new("cp");
        copy.arg("-a")
            .args([&self.path("root"), &self.path("state"), directory.path()]);
        assert!(copy.status().unwrap().success());

        let world = Self {
            directory,
            source: self.source.clone(),
        };
        world.configure();
        world
    }

    /// Runs `yonder`, and returns the exit code and the JSON document.
    fn run(&self, arguments: &[&str]) -> (i32, Value) {
        let output = Command::new(env!("CARGO_BIN_EXE_yonder"))
            .args(arguments)
            .arg("--json")
            .env("XDG_CONFIG_HOME", self.directory.path())
            .env("XDG_STATE_HOME", self.path("state"))
            .output()
            .unwrap();

        let document = serde_json::from_slice(&output.stdout)
            .unwrap_or_else(|error| panic!("{error} in {output:?}"));
        (output.status.code().unwrap(), document)
    }

    /// Flushes, and returns the JSON document when that fails.
    fn flush(&self) -> Result<(), Value> {
        let (exit_code, document) = self.run(&["flush", "my-project"]);
        if exit_code == 0 {
            Ok(())
        } else {
            Err(document)
        }
    }

    /// Runs a flush under the tracer and returns the flush result together with the tracer log.
    fn flush_with_tracer(&self, number: usize, path: &str) -> (Result<(), Value>, String) {
        let trace = format!("{}\n{number}\n{path}\n", TRACER.display());
        fs::write(self.path("trace"), trace).unwrap();
        let flushed = self.flush();
        (flushed, fs::read_to_string(self.path("log")).unwrap())
    }

    /// Verifies that a follow-up flush brings the copy fully up to date.
    fn expect_repair(&self, number: usize) {
        // Run `server check` so the daemon reconnects immediately instead of waiting for backoff.
        assert_eq!(self.run(&["server", "check", "devbox"]).0, 0);

        self.flush()
            .unwrap_or_else(|error| panic!("{number}: {error:#}"));
        self.expect_copy(&["build", "left/build"], number);
    }

    /// Asserts that the server copy matches `self.source`, apart from the untracked files in `others` and
    /// the directory `left` that holds one.
    #[track_caller]
    fn expect_copy(&self, others: &[&str], context: usize) {
        let mut copy = read_tree(&self.copy());
        for path in others {
            let content = copy.remove(Path::new(path)).flatten();
            assert_eq!(
                content.as_deref(),
                Some(SOMEONES.as_bytes()),
                "{context}: {path}"
            );
        }

        copy.remove(Path::new("left"));
        let source = read_tree(&self.source);
        assert!(copy == source, "{context}: {:?}", copy.keys());
    }
}

impl Drop for World {
    fn drop(&mut self) {
        self.run(&["daemon", "stop"]);
    }
}

/// Builds a file large enough to be compared by blocks, of which only the middle differs between versions.
fn large(version: &str) -> String {
    let lines = |numbers: Range<u32>| -> String {
        numbers.map(|number| format!("line {number}\n")).collect()
    };

    lines(0..60_000) + version + &lines(60_000..120_000)
}

/// Map from relative path to file content or symlink target, or `None` for directories.
type Tree = BTreeMap<PathBuf, Option<Vec<u8>>>;

fn read_tree(root: &Path) -> Tree {
    let mut tree = Tree::new();
    let mut directories = vec![root.to_owned()];
    while let Some(directory) = directories.pop() {
        for entry in fs::read_dir(directory).unwrap() {
            let path = entry.unwrap().path();
            let kind = fs::symlink_metadata(&path).unwrap().file_type();
            let content = if kind.is_dir() {
                directories.push(path.clone());
                None
            } else if kind.is_symlink() {
                Some(
                    fs::read_link(&path)
                        .unwrap()
                        .into_os_string()
                        .into_encoded_bytes(),
                )
            } else {
                Some(fs::read(&path).unwrap())
            };

            tree.insert(path.strip_prefix(root).unwrap().to_owned(), content);
        }
    }

    tree
}

/// Runs `test` across worker threads for each file-modifying system call index starting at 1, stopping
/// once `test` reports that no call with that index occurred.
fn for_each_change(test: impl Fn(usize) -> bool + Sync) -> usize {
    let next = AtomicUsize::new(1);
    let end = AtomicUsize::new(usize::MAX);

    thread::scope(|scope| {
        for _ in 0..thread::available_parallelism().unwrap().get().min(8) {
            scope.spawn(|| {
                loop {
                    let number = next.fetch_add(1, Ordering::Relaxed);
                    if number >= end.load(Ordering::Relaxed) {
                        break;
                    }

                    if !test(number) {
                        end.fetch_min(number, Ordering::Relaxed);
                    }
                }
            });
        }
    });

    end.into_inner() - 1
}

/// The daemon reconnects and continues, unless the server was killed before opening the data root.
#[test]
fn a_flush_goes_on_after_the_server_was_killed() {
    let origin = World::new();
    let count = for_each_change(|number| {
        let world = origin.fork();
        let (flushed, log) = world.flush_with_tracer(number, "");

        match flushed {
            Ok(()) => {
                world.expect_copy(&["build", "left/build"], number);
                world.expect_repair(number);
            }
            Err(document) => {
                let code = &document["error"]["code"];
                let is_connecting =
                    code == "server-unreachable" || code == "server-connection-lost";
                assert!(is_connecting, "{number}: {document:#}");

                for path in ["build", "left/build"] {
                    let content = fs::read_to_string(world.copy().join(path));
                    assert_eq!(content.unwrap(), SOMEONES, "{number}: {path}");
                }

                world.expect_repair(number);
            }
        }

        log.contains("killed")
    });

    // A full flush writes staged files, moves them into place and updates the index at least twice.
    assert!(count > 40, "{count}");
}

/// Killing the server loses nothing that the kernel still has to write, so only the order of the calls shows
/// what a power cut would leave.
#[test]
fn a_flush_reaches_the_disk_in_the_order_that_survives_a_power_cut() {
    let world = World::new();
    let (flushed, log) = world.flush_with_tracer(0, "");
    flushed.unwrap();

    let calls: Vec<_> = log.lines().collect();
    let copy = world.copy().display().to_string();
    let is_index_flush =
        |call: &&str| call.starts_with("flush ") && call.contains("/.yonder/indexes/");

    // The index has to name a staged file before the file moves into place.
    let mut moved = Vec::new();
    for (number, call) in calls.iter().enumerate() {
        let Some((staged, path)) = call
            .strip_prefix("move ")
            .and_then(|call| call.split_once(&format!(" to {copy}/")))
        else {
            continue;
        };

        let before = calls[..number]
            .iter()
            .rfind(|call| !call.starts_with("move "));
        assert!(before.is_some_and(is_index_flush), "{call} in {log}");

        // Parts arrive in any order, so a power cut could leave a gap in a file that has its full size.
        if path.ends_with("changed-in-parts") {
            let flush = format!("flush {staged}");
            assert!(calls[..number].contains(&&*flush), "{call} in {log}");
        }
        moved.push(path);
    }
    for path in ["changed-in-parts", "new-file"] {
        assert!(moved.contains(&path), "{path} in {log}");
    }

    // Flushing the index for each large file would take long when there are many.
    let is_together = calls.windows(2).any(|calls| {
        let moves = |call: &str, path| call.starts_with("move ") && call.ends_with(path);
        moves(calls[0], "/also-changed-in-parts") && moves(calls[1], "/changed-in-parts")
    });
    assert!(is_together, "{log}");

    // A deleted file has to be gone from the disk before the index forgets it.
    let mut deleted_count = 0;
    for (number, call) in calls.iter().enumerate() {
        let Some(path) = call.strip_prefix(&format!("delete {copy}/")) else {
            continue;
        };

        let parent = Path::new(&copy).join(path).parent().unwrap().to_owned();
        let parent = parent.display();
        let (flush, deletion) = (format!("flush {parent}"), format!("delete {parent}"));
        let mut before_index = calls[number..]
            .iter()
            .take_while(|call| !is_index_flush(call));
        assert!(
            before_index.any(|call| *call == flush || *call == deletion),
            "{call} in {log}"
        );
        deleted_count += 1;
    }
    assert!(deleted_count > 3, "{deleted_count} in {log}");
}

/// Asks the tracer to create an untracked file at `path` before file-modifying call `number`, or before
/// creating that directory when `number` is 0. If the file was created, verifies Yonder preserves it and
/// reports `path-blocked`, then removes it. Returns the tracer log.
fn create_during_flush(world: &World, path: &str, number: usize) -> String {
    let place = world.copy().join(path);
    let (flushed, log) = world.flush_with_tracer(number, place.to_str().unwrap());

    if log.contains("created") {
        assert_eq!(fs::read_to_string(&place).unwrap(), SOMEONES, "{number}");
        let document = flushed.expect_err("the file is in the way");

        let copy = &document["syncs"][0]["servers"][0];
        let failed: Vec<_> = copy["failed"]
            .as_array()
            .unwrap()
            .iter()
            .map(|one| (&one["path"], &one["code"]))
            .collect();
        assert_eq!(failed.len(), 1, "{number}: {document:#}");
        assert_eq!(*failed[0].0, path, "{number}");
        assert_eq!(*failed[0].1, "path-blocked", "{number}");

        fs::remove_file(&place).unwrap();
    } else {
        // Either the path already existed or call `number` never occurred, so no blocking file was created.
        flushed.unwrap_or_else(|error| panic!("{number}: {error:#}"));
    }

    log
}

#[test]
fn a_file_that_appears_at_a_new_path_is_never_replaced() {
    let origin = World::new();
    let created_count = AtomicUsize::new(0);

    for_each_change(|number| {
        let world = origin.fork();
        let log = create_during_flush(&world, "new-file", number);
        world.expect_repair(number);

        if log.contains("created") {
            created_count.fetch_add(1, Ordering::Relaxed);
        }

        !log.is_empty()
    });

    let count = created_count.into_inner();
    assert!(count > 20, "{count}");
}

/// Yonder has already deleted the conflicting file, and recreates the directory on the next change.
#[test]
fn a_file_that_appears_where_yonder_makes_a_directory_again_is_never_replaced() {
    let world = World::new();
    let log = create_during_flush(&world, "replaced", 0);
    assert!(log.contains("created"), "{log}");

    // An automatic flush skips checking files on disk, whereas an explicit flush checks every file.
    assert_eq!(world.run(&["sync", "start", "my-project"]).0, 0);

    let file = world.copy().join("replaced/file");
    let start = Instant::now();
    while !file.exists() {
        assert!(start.elapsed() < TIME_LIMIT, "the file does not come back");
        thread::sleep(Duration::from_millis(20));
    }

    world.expect_copy(&["build", "left/build"], 0);
}

#[test]
fn a_very_deep_directory_can_be_renamed() {
    let world = World::new();
    let deep = |name: &str| world.source.join(name).join("d/".repeat(900));
    fs::create_dir_all(deep("a")).unwrap();
    fs::write(deep("a").join("file"), "content").unwrap();
    world.flush().unwrap();

    fs::rename(world.source.join("a"), world.source.join("b")).unwrap();
    world.flush().unwrap();
    world.expect_copy(&["build", "left/build"], 0);
}

/// Idle workers must close their syncs so later syncs can open without exhausting open files. Requests
/// are sent directly over the protocol because running 600 CLI commands would take too long.
#[tokio::test]
async fn one_connection_can_use_hundreds_of_syncs() {
    let directory = tempfile::tempdir().unwrap();
    let root = directory.path().join("root").to_str().unwrap().to_owned();
    let script = "ulimit -n 1024; exec \"$0\" serve --stdio --root \"$1\"";
    let arguments = ["-c", script, env!("CARGO_BIN_EXE_yonder"), &root];
    let command = SshCommand {
        program: "sh".into(),
        arguments: arguments.map(str::to_owned).to_vec(),
    };

    let root = DataRoot::try_from(root).unwrap();
    // Dropping `connection` closes stdin and terminates the server.
    let mut connection = transport::connect(&command, &root).await.unwrap();

    let link = &mut connection.link;
    let mut request = async |message| {
        let frame = Frame {
            request_id: 1,
            message,
        };
        link.outgoing.send(frame).await.unwrap();

        loop {
            match link.incoming.recv().await.unwrap().message {
                Reply::Compares(_) => {}
                last => return last,
            }
        }
    };

    let client = Id::random();
    let opened = request(Request::OpenRoot { client }).await;
    assert_eq!(opened, Reply::RootOpened);

    for number in 0..600 {
        let key = SyncKey {
            name: format!("sync-{number}").try_into().unwrap(),
            id: Id::random(),
        };
        let created = request(Request::CreateSync(key.clone())).await;
        assert_eq!(created, Reply::SyncCreated(Vec::new()));

        let compare = Request::CompareIndex {
            key,
            digest: Digest::of(&Index::new()),
            check: FileCheck::Changed,
        };
        assert_eq!(request(compare).await, Reply::IndexEqual, "{number}");
    }
}
