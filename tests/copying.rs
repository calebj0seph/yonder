//! Tests that stop the server at every moment of a flush. They need Linux and a C compiler.
//!
//! They run the real `yonder serve` in its sandbox, under a tracer that acts just before one of the
//! system calls that change a file. Each test tries every such call.
#![cfg(has_server)]

use std::{
    collections::BTreeMap,
    fs,
    os::unix::fs::symlink,
    path::{Path, PathBuf},
    process::Command,
    sync::{
        LazyLock,
        atomic::{AtomicUsize, Ordering},
    },
    thread,
};

use driver::{Driver, FlushError, Wire};
use protocol::{
    hello::{ClientDetails, Role, SessionId},
    message::{FileCheck, Reply, Request, SyncKey},
};
use sync::id::Id;
use tempfile::TempDir;
use tokio::{process::Child, task::JoinHandle};
use transport::{
    error::ConnectError,
    link::LinkError,
    remote::{DataRoot, SshCommand},
};
// The driver finds these at the root of its crate.
use yonder::{protocol, sync, transport};

#[allow(dead_code, reason = "the tests of the library use the rest")]
#[path = "../src/server/tests/driver.rs"]
mod driver;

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

/// A client's directory, and a data root in which the sync has an older version of it.
struct World {
    directory: TempDir,
    client: Id,
    driver: Driver,
}

/// The file or the link at each path. A directory has no content.
type Tree = BTreeMap<PathBuf, Option<Vec<u8>>>;

/// A connection to a server process.
struct Server {
    wire: Wire,
    ended: JoinHandle<Result<(), LinkError>>,
    process: Child,
}

impl Server {
    /// Closes the connection, and waits until the process has ended.
    async fn close(mut self) {
        drop(self.wire);
        let _ = self.ended.await;
        self.process.wait().await.unwrap();
    }
}

impl World {
    /// The change from the old version to the new one needs every kind of operation.
    async fn new() -> Self {
        let directory = tempfile::tempdir().unwrap();
        let source = directory.path().join("source");
        let world = Self {
            client: Id::random(),
            driver: Driver {
                directory: source.clone(),
                cache: directory.path().join("cache"),
                key: SyncKey {
                    name: "my-project".to_owned().try_into().unwrap(),
                    id: Id::random(),
                },
            },
            directory,
        };
        let write = |path: &str, content: &str| {
            let path = source.join(path);
            fs::create_dir_all(path.parent().unwrap()).unwrap();
            fs::write(path, content).unwrap();
        };
        write("changed", "old");
        write("large", &"old".repeat(50_000));
        write("removed/file", "old");
        write("left/file", "old");
        write("file-to-directory", "old");
        write("directory-to-file/file", "old");
        write("replaced/file", "old");
        let mut server = world.connect(&[]).await.unwrap();
        world.open_root(&mut server).await.unwrap();
        let create = Request::CreateSync(world.driver.key.clone());
        assert_eq!(
            server.wire.request(create).await.unwrap(),
            [Reply::SyncCreated]
        );
        world.flush(&mut server).await.unwrap();
        server.close().await;
        for path in ["build", "left/build"] {
            fs::write(world.copy().join(path), SOMEONES).unwrap();
        }
        // Someone put a file in the place of a directory, which a flush has to undo.
        fs::remove_dir_all(world.copy().join("replaced")).unwrap();
        fs::write(world.copy().join("replaced"), "a file").unwrap();

        for path in ["removed", "left", "directory-to-file"] {
            fs::remove_dir_all(source.join(path)).unwrap();
        }
        fs::remove_file(source.join("file-to-directory")).unwrap();
        write("changed", "new");
        write("large", &"new".repeat(50_000));
        write("new/directory/file", "new");
        write("new-file", "new");
        write("file-to-directory/file", "new");
        write("directory-to-file", "new");
        symlink("new-file", source.join("link")).unwrap();
        world
    }

    fn root(&self) -> PathBuf {
        self.directory.path().join("root")
    }

    fn copy(&self) -> PathBuf {
        self.root().join("my-project")
    }

    /// Returns a world with a copy of the data root, in the state in which this one is.
    fn fork(&self) -> Self {
        let directory = tempfile::tempdir().unwrap();
        let mut copy = Command::new("cp");
        copy.arg("-a").args([&self.root(), directory.path()]);
        assert!(copy.status().unwrap().success());
        Self {
            driver: Driver {
                directory: self.driver.directory.clone(),
                cache: directory.path().join("cache"),
                key: self.driver.key.clone(),
            },
            client: self.client.clone(),
            directory,
        }
    }

    /// Connects to a server that runs under the program in `wrapper`.
    async fn connect(&self, wrapper: &[String]) -> Result<Server, ConnectError> {
        let root = self.root().to_str().unwrap().to_owned();
        let serve = [
            env!("CARGO_BIN_EXE_yonder"),
            "serve",
            "--stdio",
            "--root",
            &root,
        ];
        let mut words = wrapper.iter().cloned().chain(serve.map(str::to_owned));
        let command = SshCommand {
            program: words.next().unwrap().into(),
            arguments: words.collect(),
        };
        let details = ClientDetails {
            role: Role::Primary,
            session: SessionId::random(),
        };
        let root = DataRoot::try_from(root).unwrap();
        let connection = transport::connect(&command, &root, &details).await?;
        assert!(connection.server.is_sandboxed);
        Ok(Server {
            wire: Wire::new(connection.link),
            ended: connection.ended,
            process: connection.ssh.unwrap(),
        })
    }

    /// Flushes to a server under the tracer, and also returns what the tracer did.
    async fn flush_with_tracer(
        &self,
        number: usize,
        path: &str,
    ) -> (Result<(), FlushError>, String) {
        let log = self.directory.path().join("log");
        // The connection keeps what the server prints for itself, so a shell writes it to a file.
        let shell = format!("exec \"$0\" \"$@\" 2>{}", log.display());
        let tracer = TRACER.to_str().unwrap().to_owned();
        let wrapper = [
            "sh".to_owned(),
            "-c".to_owned(),
            shell,
            tracer,
            number.to_string(),
            path.to_owned(),
        ];
        let flushed = match self.connect(&wrapper).await {
            Ok(mut server) => {
                let flushed = self.flush(&mut server).await;
                server.close().await;
                flushed
            }
            // The tracer killed the server before it could answer.
            Err(_) => Err(FlushError::Lost),
        };
        (flushed, fs::read_to_string(log).unwrap())
    }

    async fn open_root(&self, server: &mut Server) -> Result<(), FlushError> {
        let client = self.client.clone();
        let opened = server.wire.request(Request::OpenRoot { client }).await?;
        assert_eq!(opened, [Reply::RootOpened]);
        Ok(())
    }

    async fn flush(&self, server: &mut Server) -> Result<(), FlushError> {
        self.open_root(server).await?;
        let flushed = self.driver.flush(&mut server.wire, FileCheck::Changed);
        flushed.await.map(drop)
    }

    /// Checks that a flush makes everything right that happened before.
    async fn expect_repair(&self, number: usize) {
        let mut server = self.connect(&[]).await.unwrap();
        let flushed = self.flush(&mut server).await;
        flushed.unwrap_or_else(|error| panic!("{number}: {error}"));
        server.close().await;
        self.expect_copy(&["build", "left/build"], number);
    }

    /// Checks that the copy has everything that the client has, and besides that only the files of
    /// others and the directories that hold them.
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
        let source = read_tree(&self.driver.directory);
        assert!(copy == source, "{context}: {:?}", copy.keys());
    }
}

/// Limits the server to the number of open files that Linux allows by default.
fn with_few_open_files() -> Vec<String> {
    let script = "ulimit -n 1024; exec \"$0\" \"$@\"";
    ["sh", "-c", script].map(str::to_owned).to_vec()
}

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

/// Runs a test for each system call that changes a file, on several threads. `test` returns whether
/// there is a call with the number.
fn for_each_change(test: impl AsyncFn(usize) -> bool + Sync) -> usize {
    let next = AtomicUsize::new(1);
    let end = AtomicUsize::new(usize::MAX);
    thread::scope(|scope| {
        for _ in 0..thread::available_parallelism().unwrap().get().min(8) {
            scope.spawn(|| {
                let runtime = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build();
                let runtime = runtime.unwrap();
                loop {
                    let number = next.fetch_add(1, Ordering::Relaxed);
                    if number >= end.load(Ordering::Relaxed) {
                        break;
                    }
                    if !runtime.block_on(test(number)) {
                        end.fetch_min(number, Ordering::Relaxed);
                    }
                }
            });
        }
    });
    end.into_inner() - 1
}

fn block_on<T>(future: impl Future<Output = T>) -> T {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build();
    runtime.unwrap().block_on(future)
}

#[test]
fn a_flush_after_the_server_was_killed_repairs_everything() {
    let origin = block_on(World::new());
    let count = for_each_change(async |number| {
        let world = origin.fork();
        let (_, log) = world.flush_with_tracer(number, "").await;
        for path in ["build", "left/build"] {
            let content = fs::read_to_string(world.copy().join(path));
            assert_eq!(content.unwrap(), SOMEONES, "{number}: {path}");
        }
        world.expect_repair(number).await;
        log.contains("killed")
    });
    // It writes the new files, moves them into their places and changes the index twice at least.
    assert!(count > 40, "{count}");
}

/// Another program creates a file at a path that Yonder is about to use. Returns how often it could.
fn count_files_that_appear(path: &str) -> usize {
    let origin = block_on(World::new());
    let created_count = AtomicUsize::new(0);
    for_each_change(async |number| {
        let world = origin.fork();
        let place = world.copy().join(path);
        let (flushed, log) = world
            .flush_with_tracer(number, place.to_str().unwrap())
            .await;
        if log.contains("created") {
            created_count.fetch_add(1, Ordering::Relaxed);
            assert_eq!(fs::read_to_string(&place).unwrap(), SOMEONES, "{number}");
            let Err(FlushError::Paths(failed)) = flushed else {
                panic!("{number}: {flushed:?}");
            };
            let paths: Vec<_> = failed.iter().map(|failed| failed.path.as_str()).collect();
            assert_eq!(paths, [path], "{number}");
            fs::remove_file(&place).unwrap();
        } else {
            // Something was there already.
            flushed.unwrap_or_else(|error| panic!("{number}: {error}"));
        }
        world.expect_repair(number).await;
        !log.is_empty()
    });
    created_count.into_inner()
}

#[test]
fn a_file_that_appears_at_a_new_path_is_never_replaced() {
    let count = count_files_that_appear("new-file");
    assert!(count > 20, "{count}");
}

/// Yonder has deleted what was there, and has not made the directory yet.
#[test]
fn a_file_that_appears_where_yonder_makes_a_directory_again_is_never_replaced() {
    let count = count_files_that_appear("replaced");
    assert!(count > 3, "{count}");
}

#[test]
fn a_very_deep_directory_can_be_renamed() {
    block_on(async {
        let world = World::new().await;
        let deep = |name: &str| {
            let root = world.driver.directory.join(name);
            root.join("d/".repeat(900))
        };
        fs::create_dir_all(deep("a")).unwrap();
        fs::write(deep("a").join("file"), "content").unwrap();
        let mut server = world.connect(&with_few_open_files()).await.unwrap();
        world.flush(&mut server).await.unwrap();
        let [from, to] = ["a", "b"].map(|name| world.driver.directory.join(name));
        fs::rename(from, to).unwrap();
        world.flush(&mut server).await.unwrap();
        server.close().await;
        world.expect_copy(&["build", "left/build"], 0);
    });
}

/// Without an end to idle workers, every sync would keep some files open.
#[test]
fn one_connection_can_use_hundreds_of_syncs() {
    block_on(async {
        let world = World::new().await;
        let mut server = world.connect(&with_few_open_files()).await.unwrap();
        world.open_root(&mut server).await.unwrap();
        let digest = sync::index::Digest::of(&Default::default());
        for number in 0..600 {
            let key = SyncKey {
                name: format!("sync-{number}").try_into().unwrap(),
                id: Id::random(),
            };
            let created = server.wire.request(Request::CreateSync(key.clone())).await;
            assert_eq!(created.unwrap(), [Reply::SyncCreated]);
            let compared = server.wire.compare(&key, digest, FileCheck::Changed).await;
            assert_eq!(compared.unwrap().1, None, "{number}");
        }
        server.close().await;
    });
}
