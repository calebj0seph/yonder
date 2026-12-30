//! Paths that automatic flushes temporarily skip after they fail.

use std::{collections::BTreeSet, time::Duration};

use tokio::time::Instant;

use crate::{
    daemon::syncs::watch::next_retry,
    protocol::change::FailedPath,
    sync::{index::Entry, path::WirePath},
};

#[cfg(test)]
mod tests;

/// Paths that failed during a flush or were skipped because an earlier flush postponed them.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PostponedFiles {
    /// Paths refused by the server, paired with the client's entry at the time. Descendants of these paths
    /// are skipped too, while a different local entry at the path is treated as new and retried.
    pub refused: Vec<(FailedPath, Entry)>,

    /// Large files that changed locally while being sent. Because the writer is likely still modifying them,
    /// they stay skipped even if their content changes.
    pub changing: BTreeSet<WirePath>,
}

impl PostponedFiles {
    pub fn is_empty(&self) -> bool {
        self.refused.is_empty() && self.changing.is_empty()
    }
}

/// Backoff state for paths that failed during a flush. Reading or sending a large file (or many small ones)
/// can take minutes, so edits to other files must not retry failed paths while the cause likely persists.
#[derive(Default)]
pub struct Postponed {
    files: PostponedFiles,
    /// Earliest time the next automatic flush retries these paths, and the delay that led to that deadline.
    retry: Option<(Instant, Duration)>,
}

impl Postponed {
    /// Returns the paths that an automatic flush should currently skip.
    pub fn files(&self) -> PostponedFiles {
        match self.until() {
            Some(_) => self.files.clone(),
            None => PostponedFiles::default(),
        }
    }

    /// Returns when the current backoff ends, or `None` if it has already elapsed.
    pub fn until(&self) -> Option<Instant> {
        let (until, _) = self.retry?;
        (until > Instant::now()).then_some(until)
    }

    /// Records the paths that failed in a flush or were skipped by it. Only a flush that tried the paths
    /// (`has_tried`) starts a new backoff period, backing off via [`next_retry`].
    pub fn update(&mut self, failed: PostponedFiles, has_tried: bool) {
        if failed.is_empty() {
            *self = Self::default();
            return;
        }

        self.files = failed;
        if has_tried {
            let wait = next_retry(self.retry.map(|(_, wait)| wait));
            self.retry = Some((Instant::now() + wait, wait));
        }
    }
}
