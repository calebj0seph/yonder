//! The files that automatic flushes leave out for a while, because one of them has just failed.

use std::{collections::BTreeSet, time::Duration};

use tokio::time::Instant;

use crate::{
    daemon::syncs::watch::next_retry,
    protocol::change::FailedPath,
    sync::{index::Entry, path::WirePath},
};

#[cfg(test)]
mod tests;

/// The files that failed in a flush, or that the flush left out.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PostponedFiles {
    /// The paths that the server refused for whatever reason, with what the client had there. Everything below
    /// them is left out too. Anything else at the path is something new.
    pub refused: Vec<(FailedPath, Entry)>,
    /// The large ones that a program changed while we sent them. It probably does so again, so any later
    /// content at the path counts as the same file.
    pub changing: BTreeSet<WirePath>,
}

impl PostponedFiles {
    pub fn is_empty(&self) -> bool {
        self.refused.is_empty() && self.changing.is_empty()
    }
}

/// Reading a large file can take minutes, and so can sending it or many small ones. A change of another file
/// must not cause that again while the reason of the failure is probably still there.
#[derive(Default)]
pub struct Postponed {
    files: PostponedFiles,
    /// When the next automatic flush tries the files again, and the wait until then.
    retry: Option<(Instant, Duration)>,
}

impl Postponed {
    /// Returns the files that an automatic flush leaves out now.
    pub fn files(&self) -> PostponedFiles {
        match self.until() {
            Some(_) => self.files.clone(),
            None => PostponedFiles::default(),
        }
    }

    /// Returns when the wait ends, unless that is over.
    pub fn until(&self) -> Option<Instant> {
        let (until, _) = self.retry?;
        (until > Instant::now()).then_some(until)
    }

    /// Notes every file that failed in a flush or that the flush left out. Each wait is longer than the
    /// last one, and only a flush that has tried the files starts another.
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
