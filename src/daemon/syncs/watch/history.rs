//! Summary of automatic flushes to one server copy.

use std::{collections::HashMap, time::SystemTime};

use crate::{
    error::CliError,
    ipc::sync::{AutomaticFlushes, SentPath},
};

#[cfg(test)]
mod tests;

/// Maximum number of distinct paths tracked at once for `most_sent`.
const MAX_PATHS: usize = 1000;

/// Maximum number of repeatedly sent paths included in [`AutomaticFlushes::most_sent`].
const MAX_REPORTED: usize = 10;

#[derive(Default)]
pub struct History {
    last: Option<Last>,
    flush_count: u64,
    sent_files: u64,
    sent_bytes: u64,

    /// Approximate send counts per path. Counts can be lower than the true total once more than
    /// [`MAX_PATHS`] distinct paths have been sent.
    paths: HashMap<String, u64>,
}

struct Last {
    at: SystemTime,
    error: Option<CliError>,
}

impl History {
    /// Records paths and bytes sent during an automatic flush, including flushes that were interrupted.
    pub fn add_sent(&mut self, files: impl IntoIterator<Item = String>, sent_bytes: u64) {
        self.sent_bytes += sent_bytes;
        for path in files {
            self.sent_files += 1;
            self.count(path);
        }
    }

    /// Records a completed automatic flush and its error, if any.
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
            // Decrement every tracked count so paths sent repeatedly outlast one-off paths.
            self.paths.retain(|_, count| {
                *count -= 1;
                *count > 0
            });
        }
    }

    /// Clears the last recorded flush if it failed, leaving successful flushes and totals untouched.
    pub fn forget_failure(&mut self) {
        self.last.take_if(|last| last.error.is_some());
    }

    /// Builds the status report, or returns `None` if no automatic flush has finished yet.
    pub fn report(&self) -> Option<AutomaticFlushes> {
        if self.flush_count == 0 {
            return None;
        }

        let mut most_sent: Vec<_> = self
            .paths
            .iter()
            .filter(|(_, count)| **count > 1)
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
