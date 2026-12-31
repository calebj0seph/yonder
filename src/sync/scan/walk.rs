//! Visiting everything in a directory tree with several threads.

use std::{
    fs::{self, FileType, Metadata},
    io,
    num::NonZero,
    path::PathBuf,
    thread,
};

use rayon::{Scope, ThreadPool, ThreadPoolBuilder};

#[cfg(test)]
mod tests;

/// Maximum number of threads for one walk. On macOS, more threads hold each other up when they open files.
const MAX_THREADS: usize = 6;

/// Returns `None` if the system refuses the threads.
pub fn start_threads() -> Option<ThreadPool> {
    let cores = thread::available_parallelism().map_or(1, NonZero::get);
    ThreadPoolBuilder::new()
        .num_threads(cores.min(MAX_THREADS))
        .build()
        .ok()
}

/// Calls `visit` with each of `entries`, and then with each entry that `visit` returns, until none is left.
/// `visit` also gets the index of its thread. Without a `pool`, the current thread visits all of them.
pub fn visit_all<T: Send>(
    pool: Option<&ThreadPool>,
    mut entries: Vec<T>,
    visit: impl Fn(T, usize) -> Vec<T> + Sync,
) {
    match pool {
        Some(pool) => pool.in_place_scope(|scope| spawn_visits(scope, entries, &visit)),
        None => {
            while let Some(entry) = entries.pop() {
                entries.extend(visit(entry, 0));
            }
        }
    }
}

fn spawn_visits<'scope, T: Send + 'scope>(
    scope: &Scope<'scope>,
    entries: Vec<T>,
    visit: &'scope (impl Fn(T, usize) -> Vec<T> + Sync),
) {
    for entry in entries {
        scope.spawn(move |scope| {
            let thread = rayon::current_thread_index().expect("the pool runs this");
            spawn_visits(scope, visit(entry, thread), visit);
        });
    }
}

/// An entry of a directory. Unlike [`DirEntry`](fs::DirEntry), it does not keep the directory open.
pub struct ListedEntry {
    pub path: PathBuf,
    pub kind: FileType,
    /// Windows returns it with the listing.
    #[cfg(windows)]
    metadata: Metadata,
}

impl ListedEntry {
    pub fn new(entry: &fs::DirEntry) -> io::Result<Self> {
        Ok(Self {
            path: entry.path(),
            kind: entry.file_type()?,
            #[cfg(windows)]
            metadata: entry.metadata()?,
        })
    }

    #[cfg(windows)]
    pub fn metadata(&self) -> io::Result<Metadata> {
        Ok(self.metadata.clone())
    }

    #[cfg(not(windows))]
    pub fn metadata(&self) -> io::Result<Metadata> {
        fs::symlink_metadata(&self.path)
    }
}
