//! Temporary directories for tests with a server in their own process.
//!
//! Windows deletes a directory only after everyone has closed the files in it. The workers of a server and
//! the scans of a client close theirs on other threads, for which the end of the test's runtime waits. We
//! therefore delete the directories of a test when its thread ends, and not when the test drops them.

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
        let path = tempfile::tempdir().unwrap().keep();
        CREATED.with_borrow_mut(|created| created.0.push(path.clone()));
        Self(path)
    }

    pub fn path(&self) -> &Path {
        &self.0
    }

    /// Deletes the directories of this thread now. No runtime may be left that uses them.
    pub fn delete_all() {
        CREATED.with_borrow_mut(Created::delete);
    }
}

impl Drop for TestDirectory {
    fn drop(&mut self) {
        if thread::panicking() {
            // The test has failed, and another error would only hide the reason.
            let _ = CREATED.try_with(|created| {
                for path in created.borrow_mut().0.drain(..) {
                    let _ = fs::remove_dir_all(path);
                }
            });
        }
    }
}

impl Created {
    fn delete(&mut self) {
        let started = Instant::now();
        for path in self.0.drain(..) {
            // A virus scanner can look at a new file for a moment.
            while let Err(error) = fs::remove_dir_all(&path) {
                // Some tests delete it themselves.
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

/// A panic here ends the whole run of the tests, after it has shown the path.
impl Drop for Created {
    fn drop(&mut self) {
        self.delete();
    }
}

/// Makes a link that every user can make, which is a junction on Windows.
#[cfg(windows)]
pub fn link_directory(target: &Path, link: &Path) {
    let output = std::process::Command::new("cmd")
        .args(["/d", "/c", "mklink", "/J"])
        // It takes a `/` for the start of an option.
        .args([link, target].map(|path| path.to_str().unwrap().replace('/', r"\")))
        .output();
    assert!(output.unwrap().status.success());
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
