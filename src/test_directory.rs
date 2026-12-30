//! Temporary directories for tests that run a server in the same process.
//!
//! Windows deletes a directory only after all open handles inside it are closed. Server workers and
//! client scans close their handles on other threads, which finish when the test's async runtime shuts
//! down. We therefore delete a test's directories when its thread exits rather than when `TestDirectory`
//! is dropped.

use std::{
    cell::RefCell,
    fs, io,
    path::{Path, PathBuf},
    sync::Arc,
    thread,
    time::{Duration, Instant},
};

use cap_std::fs::Dir;

use crate::daemon::local::LocalDirectory;

pub struct TestDirectory(PathBuf);

thread_local! {
    static CREATED: RefCell<Created> = const { RefCell::new(Created(Vec::new())) };
}

struct Created(Vec<PathBuf>);

impl TestDirectory {
    pub fn new() -> Self {
        // The tests do not run `cli::run`, which does this for Yonder.
        #[cfg(windows)]
        crate::windows::disable_backup_privileges().unwrap();

        let path = tempfile::tempdir().unwrap().keep();
        CREATED.with_borrow_mut(|created| created.0.push(path.clone()));
        Self(path)
    }

    pub fn path(&self) -> &Path {
        &self.0
    }

    /// Deletes all temporary directories created on this thread. Call only after any runtime using them
    /// has shut down.
    pub fn delete_all() {
        CREATED.with_borrow_mut(Created::delete);
    }
}

impl Drop for TestDirectory {
    fn drop(&mut self) {
        if !thread::panicking() {
            return;
        }

        // The test is already panicking, so ignore cleanup errors that would hide the original failure.
        let _ = CREATED.try_with(|created| {
            for path in created.borrow_mut().0.drain(..) {
                let _ = fs::remove_dir_all(path);
            }
        });
    }
}

impl Created {
    fn delete(&mut self) {
        let started = Instant::now();
        for path in self.0.drain(..) {
            // A virus scanner can briefly hold a handle to a newly created file.
            while let Err(error) = fs::remove_dir_all(&path) {
                // Some tests delete the directory themselves.
                if error.kind() == io::ErrorKind::NotFound {
                    break;
                }

                assert!(
                    started.elapsed() < Duration::from_secs(10),
                    "something still uses `{}`: {error}",
                    path.display()
                );
                thread::sleep(Duration::from_millis(5));
            }
        }
    }
}

/// A panic during thread teardown aborts the test run after printing the path still in use.
impl Drop for Created {
    fn drop(&mut self) {
        self.delete();
    }
}

/// Creates a directory link that any user can create without elevated privileges (a junction on Windows).
#[cfg(windows)]
pub fn link_directory(target: &Path, link: &Path) {
    let output = std::process::Command::new("cmd")
        .args(["/d", "/c", "mklink", "/J"])
        // `mklink` treats `/` as the start of an option.
        .args([link, target].map(|path| path.to_str().unwrap().replace('/', r"\")))
        .output()
        .unwrap();
    assert!(output.status.success());
}

#[cfg(unix)]
pub fn link_directory(target: &Path, link: &Path) {
    std::os::unix::fs::symlink(target, link).unwrap();
}

/// Opens a synced directory as [`LocalDirectory`](crate::daemon::local::LocalDirectory) does.
pub fn open(directory: &Path) -> Arc<Dir> {
    let found = LocalDirectory::find(directory).unwrap();
    let open = found.open().unwrap().unwrap();
    Arc::clone(open.handle())
}
