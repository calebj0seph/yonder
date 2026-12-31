//! Block lists of the large files that we read most recently.

use std::{
    collections::VecDeque,
    fs::File,
    io,
    sync::{Arc, Mutex},
};

use rayon::ThreadPool;
use tokio_util::sync::CancellationToken;

use super::{BlockList, block_length};
use crate::sync::{id::Id, index::ContentId};

#[cfg(test)]
mod tests;

/// Maximum memory for all lists, in bytes. This is enough for about 50 versions of a file of 1 GB.
const MAX_MEMORY: usize = if cfg!(test) {
    64 * 1024
} else {
    16 * 1024 * 1024
};

/// The block lists of all syncs, with those used longest ago first. Clones share the lists.
#[derive(Clone, Default)]
pub struct RecentLists(Arc<Mutex<VecDeque<Recent>>>);

struct Recent {
    sync: Id,
    content: ContentId,
    list: Arc<BlockList>,
}

/// The block lists of one sync by the content that they describe. A flush needs those of the version that it
/// sends and of the version that the server has. Without a list, it has to read the file again or ask the
/// server.
///
/// A server can claim to have any content. If we used the list of another sync, the missing question would
/// tell the server that the user has that content there.
#[derive(Clone)]
pub struct SyncLists {
    sync: Id,
    all: RecentLists,
}

impl RecentLists {
    pub fn of(&self, sync: &Id) -> SyncLists {
        SyncLists {
            sync: sync.clone(),
            all: self.clone(),
        }
    }
}

impl SyncLists {
    /// Reads the first `size` bytes of `file`, which are at least [`MIN_COMPARED`](super::MIN_COMPARED),
    /// keeps their block list and returns their hash. Fails with an error once `stop` is cancelled, and
    /// returns [`UnexpectedEof`](io::ErrorKind::UnexpectedEof) if the file is shorter.
    pub fn read(
        &self,
        file: &File,
        size: u64,
        pool: Option<&ThreadPool>,
        stop: &CancellationToken,
    ) -> io::Result<ContentId> {
        let (content, list) = BlockList::read(file, size, block_length(size), pool, || {
            if stop.is_cancelled() {
                return Err(io::Error::other("the scan was stopped"));
            }
            Ok(())
        })?;
        self.add(content, list);
        Ok(content)
    }

    /// Adds a list. Drops those used longest ago if there is not enough memory for the lists of all syncs.
    pub fn add(&self, content: ContentId, list: BlockList) {
        let mut lists = self.all.0.lock().unwrap();
        self.take(&mut lists, &content);
        lists.push_back(Recent {
            sync: self.sync.clone(),
            content,
            list: Arc::new(list),
        });

        let mut memory: usize = lists.iter().map(|recent| recent.list.memory()).sum();
        while memory > MAX_MEMORY {
            let oldest = lists.pop_front().expect("a list uses the memory");
            memory -= oldest.list.memory();
        }
    }

    pub fn get(&self, content: &ContentId) -> Option<Arc<BlockList>> {
        let mut lists = self.all.0.lock().unwrap();
        let recent = self.take(&mut lists, content)?;
        let list = Arc::clone(&recent.list);
        lists.push_back(recent);
        Some(list)
    }

    fn take(&self, lists: &mut VecDeque<Recent>, content: &ContentId) -> Option<Recent> {
        let is_meant = |recent: &Recent| recent.content == *content && recent.sync == self.sync;
        let place = lists.iter().position(is_meant)?;
        lists.remove(place)
    }
}
