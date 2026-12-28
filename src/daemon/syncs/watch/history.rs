//! What automatic flushes to one server have done since the daemon started.

use std::{collections::HashMap, time::SystemTime};

use crate::{
    error::CliError,
    ipc::sync::{AutomaticFlushes, SentPath},
};

#[cfg(test)]
mod tests;

/// The number of paths that we count.
const MAX_PATHS: usize = 1000;

/// The number of paths that a report names.
const MAX_REPORTED: usize = 10;

#[derive(Default)]
pub struct History {
    last: Option<Last>,
    flush_count: u64,
    sent_files: u64,
    sent_bytes: u64,
    /// How often each path was sent. The number can be too low after there were too many paths.
    paths: HashMap<String, u64>,
}

struct Last {
    at: SystemTime,
    error: Option<CliError>,
}

impl History {
    /// Adds files that were sent. The flush can still have been interrupted.
    pub fn add_sent(&mut self, files: impl IntoIterator<Item = String>, sent_bytes: u64) {
        self.sent_bytes += sent_bytes;
        for path in files {
            self.sent_files += 1;
            self.count(path);
        }
    }

    /// Adds a flush that came to its end.
    pub fn add_flush(&mut self, error: Option<CliError>) {
        self.flush_count += 1;
        self.last = Some(Last {
            at: SystemTime::now(),
            error,
        });
    }

    fn count(&mut self, path: String) {
        if let Some(count) = self.paths.get_mut(&path) {
            *count += 1;
        } else if self.paths.len() < MAX_PATHS {
            self.paths.insert(path, 1);
        } else {
            // A path that is sent again and again outlasts the others.
            self.paths.retain(|_, count| {
                *count -= 1;
                *count > 0
            });
        }
    }

    /// Forgets a failure after which a command has brought the server up to date.
    pub fn forget_failure(&mut self) {
        self.last.take_if(|last| last.error.is_some());
    }

    /// Returns the report, or `None` when there is nothing to report.
    pub fn report(&self) -> Option<AutomaticFlushes> {
        if self.flush_count == 0 {
            return None;
        }
        let paths = self.paths.iter().filter(|(_, count)| **count > 1);
        let mut most_sent: Vec<_> = paths
            .map(|(path, count)| SentPath {
                path: path.clone(),
                count: *count,
            })
            .collect();
        most_sent.sort_by(|a, b| b.count.cmp(&a.count).then_with(|| a.path.cmp(&b.path)));
        most_sent.truncate(MAX_REPORTED);
        let last = self.last.as_ref();
        Some(AutomaticFlushes {
            last_seconds_ago: last.map(|last| last.at.elapsed().unwrap_or_default().as_secs()),
            error: last.and_then(|last| last.error.clone()),
            flush_count: self.flush_count,
            sent_files: self.sent_files,
            sent_bytes: self.sent_bytes,
            most_sent,
        })
    }
}
