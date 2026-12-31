//! Working on many things at the same time with several threads.
//!
//! The threads belong to one piece of work and end with it. We don't use the global pool of `rayon`, because
//! it panics if the system refuses a thread, and a system can allow an account only a few.

use std::{num::NonZero, thread};

use rayon::{Scope, ThreadPool, ThreadPoolBuilder, prelude::*};
use tokio::sync::{Mutex, MutexGuard};

#[cfg(test)]
mod tests;

/// Maximum number of threads that list directories, or read or compress small files. On macOS, more threads
/// hold each other up when they open files.
const MAX_FILE_THREADS: usize = 6;

/// Maximum number of threads for the content of large files and for other work with a [`ThreadTurn`].
const MAX_TURN_THREADS: usize = 12;

/// Minimum number of small files or similar items for using several threads, because starting them takes as
/// long as working on a few items.
pub const MIN_PARALLEL: usize = if cfg!(test) { 4 } else { 64 };

/// Held by the only [`ThreadTurn`] of the process.
///
/// We don't use the mutex of the standard library, because a panic would poison it, and nothing would get
/// several threads any more.
static TURN: Mutex<()> = Mutex::const_new(());

/// The turn to use several threads, for work that can run for several syncs at the same time. The others
/// use one thread each until the turn is dropped, because together they keep the cores busy anyway.
///
/// A command's scan and the sender of a flush start threads without a turn. The user waits for both, so they
/// should not take longer because another sync has the turn.
pub struct ThreadTurn {
    pub pool: ThreadPool,
    _turn: MutexGuard<'static, ()>,
}

impl ThreadTurn {
    /// Returns `None` while another piece of work has the turn, or if the system refuses the threads.
    pub fn take() -> Option<Self> {
        let turn = TURN.try_lock().ok()?;
        Some(Self {
            pool: start(MAX_TURN_THREADS)?,
            _turn: turn,
        })
    }
}

/// Returns `None` if the system refuses the threads. The functions below then use the current thread.
pub fn start_threads() -> Option<ThreadPool> {
    start(MAX_FILE_THREADS)
}

fn start(max_count: usize) -> Option<ThreadPool> {
    let cores = thread::available_parallelism().map_or(1, NonZero::get);
    ThreadPoolBuilder::new()
        .num_threads(cores.min(max_count))
        .build()
        .ok()
}

/// Calls `work` with each of `items` and the index of the thread, and collects the results in the same order.
/// If `work` can fail, they can be collected as a [`Result`], and then an error keeps most other items from
/// being started.
///
/// Do not call this from `work`. A thread that waits for others starts another item in the meantime, so such
/// calls could pile up until the stack is full.
pub fn map_all<T: Send, R: Send, C>(
    pool: Option<&ThreadPool>,
    items: Vec<T>,
    work: impl Fn(T, usize) -> R + Sync,
) -> C
where
    C: FromIterator<R> + FromParallelIterator<R> + Send,
{
    match pool {
        Some(pool) => pool.install(|| {
            items
                .into_par_iter()
                .map(|item| {
                    let thread = rayon::current_thread_index().expect("the pool runs this");
                    work(item, thread)
                })
                .collect()
        }),
        None => items.into_iter().map(|item| work(item, 0)).collect(),
    }
}

/// Calls `visit` with each of `items`, and then with each item that `visit` returns, until none is left.
pub fn visit_all<T: Send>(
    pool: Option<&ThreadPool>,
    mut items: Vec<T>,
    visit: impl Fn(T) -> Vec<T> + Sync,
) {
    match pool {
        Some(pool) => pool.in_place_scope(|scope| spawn_visits(scope, items, &visit)),
        None => {
            while let Some(item) = items.pop() {
                items.extend(visit(item));
            }
        }
    }
}

fn spawn_visits<'scope, T: Send + 'scope>(
    scope: &Scope<'scope>,
    items: Vec<T>,
    visit: &'scope (impl Fn(T) -> Vec<T> + Sync),
) {
    for item in items {
        scope.spawn(move |scope| spawn_visits(scope, visit(item), visit));
    }
}
