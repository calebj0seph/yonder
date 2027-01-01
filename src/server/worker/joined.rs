//! Joining consecutive requests that send files, so that the index is written to disk once for all of them.

use crate::protocol::{
    change::{Changes, ContentSource, MAX_CHANGES, MAX_PATHS_LENGTH},
    frame::Frame,
    message::{Request, SyncKey},
};

#[cfg(test)]
mod tests;

/// Maximum uncompressed content of joined requests, in bytes. Until the step is over, the disk needs room for
/// the old and the new version of every file in it.
const MAX_CONTENT_LENGTH: usize = 8 * 1024 * 1024;

/// Requests that a worker answers in one step. The first one can be of any kind, and each one after it is an
/// [`Request::Apply`].
pub struct Joined {
    pub requests: Vec<Frame<Request>>,
    size: Size,
}

#[derive(Clone, Copy, Default)]
struct Size {
    change_count: usize,
    paths_length: usize,
    content_length: usize,
}

impl Joined {
    pub fn new(first: Frame<Request>) -> Self {
        Self {
            size: sent_files(&first.message)
                .map(|(_, changes)| Size::default().with(changes))
                .unwrap_or_default(),
            requests: vec![first],
        }
    }

    /// Adds `next` if the server can apply it in the same step, and returns it otherwise.
    pub fn add(&mut self, next: Frame<Request>) -> Option<Frame<Request>> {
        let last = self.requests.last().expect("there is at least one");
        let (Some((key, last)), Some((next_key, changes))) =
            (sent_files(&last.message), sent_files(&next.message))
        else {
            return Some(next);
        };

        let is_after = match (last.puts.last(), changes.puts.first()) {
            (Some(last), Some(first)) => last.path < first.path,
            _ => false,
        };
        let size = self.size.with(changes);
        if key != next_key || !is_after || !size.is_allowed() {
            return Some(next);
        }

        self.size = size;
        self.requests.push(next);
        None
    }
}

impl Size {
    fn with(self, changes: &Changes) -> Self {
        let paths = changes.puts.iter().map(|put| put.path.as_str().len());
        Self {
            change_count: self.change_count + changes.puts.len(),
            paths_length: self.paths_length + paths.sum::<usize>(),
            content_length: self.content_length + changes.contents.length(),
        }
    }

    /// The limits of a single message apply to the number and the length of the paths, because one reply can
    /// repeat all of them, and because there is only room for the index to grow by as much.
    fn is_allowed(self) -> bool {
        self.change_count <= MAX_CHANGES
            && self.paths_length <= MAX_PATHS_LENGTH
            && self.content_length <= MAX_CONTENT_LENGTH
    }
}

/// Returns the sync and the changes of a request that only sends files, links and directories. Removals or
/// copies could depend on what an earlier request does.
fn sent_files(request: &Request) -> Option<(&SyncKey, &Changes)> {
    let Request::Apply {
        key,
        base: None,
        changes,
    } = request
    else {
        return None;
    };
    let is_sent = |source: &ContentSource| matches!(source, ContentSource::Sent(_));
    let only_sends =
        changes.removals.is_empty() && changes.puts.iter().all(|put| is_sent(&put.source));
    only_sends.then_some((key, changes))
}
