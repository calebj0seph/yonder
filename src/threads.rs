//! Working on many things at the same time with several threads.
//!
//! The threads belong to one piece of work and end with it. We don't use the global pool of `rayon`, because
//! it panics if the system refuses a thread, and a system can allow an account only a few.

use std::{num::NonZero, thread};

use rayon::{Scope, ThreadPool, ThreadPoolBuilder, prelude::*};

#[cfg(test)]
mod tests;

/// Maximum number of threads that list directories or read small files. On macOS, more threads hold each
/// other up when they open files.
const MAX_FILE_THREADS: usize = 6;

/// Returns `None` if the system refuses the threads. The functions below then use the current thread.
pub fn start_threads() -> Option<ThreadPool> {
    let cores = thread::available_parallelism().map_or(1, NonZero::get);
    ThreadPoolBuilder::new()
        .num_threads(cores.min(MAX_FILE_THREADS))
        .build()
        .ok()
}

/// Calls `work` with each of `items` and the index of the thread, and returns the results in the same order.
///
/// Do not call this from `work`. A thread that waits for others starts another item in the meantime, so such
/// calls could pile up until the stack is full.
pub fn map_all<T: Send, R: Send>(
    pool: Option<&ThreadPool>,
    items: Vec<T>,
    work: impl Fn(T, usize) -> R + Sync,
) -> Vec<R> {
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
