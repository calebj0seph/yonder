//! Sending only those blocks of a changed file that the server does not have.

use std::{fs::File, io, sync::Arc};

use super::{Failure, Interrupted, MAX_PART_LENGTH, PlannedPut, Sender, Step};
use crate::{
    daemon::primary::requests::memory::Counted,
    protocol::message::{MAX_FINISHED_FILES, Request},
    sync::{
        blocks::{
            BlockHashes, BlockList, CopiedBlocks, MIN_COMPARED, block_length, find_copied_blocks,
            missing_ranges, turn_for,
        },
        index::Entry,
        positional::read_exact_at,
    },
};

#[cfg(test)]
use crate::test_moments::{self, Moment};

#[cfg(test)]
mod tests;

/// Total size of the large files that fill a group, in bytes.
const FULL_SIZE: u64 = if cfg!(test) {
    1024 * 1024
} else {
    64 * 1024 * 1024
};

/// Blocks of the version that a server has.
pub type ServerBlocks = Counted<Arc<BlockList>>;

/// A version of a file compared with that of the server.
struct Compared {
    ours: Arc<BlockList>,
    copies: Vec<CopiedBlocks>,
}

/// Returns how many of `puts` to send as one group. We ask the server about all large files of a group at
/// once, so that they wait for one round trip together. The server also puts them into place together,
/// because it has to flush its index to disk each time.
pub fn group_length(puts: &[PlannedPut]) -> usize {
    let mut count = 0;
    let mut size = 0;
    for (index, put) in puts.iter().enumerate() {
        if let Some(seen) = put.seen {
            count += 1;
            size += seen.size;
        }
        if count == MAX_FINISHED_FILES || size >= FULL_SIZE {
            return index + 1;
        }
    }
    puts.len()
}

impl Sender {
    /// Finds out which blocks the server has of the changed files in `group`. Asks the server about the
    /// versions that we have not read recently.
    pub(super) fn learn_server_blocks(&mut self, group: &[PlannedPut]) -> Result<(), Interrupted> {
        self.server_blocks.clear();

        let mut asked = Vec::new();
        for put in group {
            let Some(seen) = put.seen.filter(|seen| seen.size >= MIN_COMPARED) else {
                continue;
            };
            let is_sent = put.replaces_file
                && !put.has_content
                && put.copied_from.is_none()
                && self.base.is_none()
                && !self.sends_whole_files
                && matches!(put.entry, Entry::File { .. });
            if !is_sent {
                continue;
            }

            let min_length = block_length(seen.size);
            let known = put
                .server_content
                .and_then(|content| self.recent_lists.get(&content))
                .filter(|list| list.block_length() >= min_length);
            if let Some(list) = known {
                self.server_blocks.insert(put.path.clone(), list.into());
                continue;
            }

            let request = Request::ListBlocks {
                key: self.key.clone(),
                path: put.path.clone(),
                size: seen.size,
            };
            self.queue(request, Step::ListBlocks)?;
            asked.push((put, min_length));
        }

        for (put, min_length) in asked {
            let list = self.answers.blocking_recv().ok_or(Interrupted::Closed)?;
            // Without a usable list, we send the whole file.
            if let Some(list) = list
                && list.is_valid()
                && list.block_length() >= min_length
            {
                self.server_blocks.insert(put.path.clone(), list);
            }
        }
        Ok(())
    }

    /// Sends the blocks of a file that the server's version lacks, whose blocks are `theirs`. Returns the sent
    /// entry, or `None` if the file changed or moved since the scan.
    pub(super) fn send_blocks(
        &mut self,
        put: &PlannedPut,
        file: &File,
        theirs: &BlockList,
    ) -> Result<Option<Entry>, Failure> {
        let Some(compared) = self.compare(put, file, theirs)? else {
            return Ok(None);
        };
        let Compared { ours, copies } = compared;
        let missing = missing_ranges(&copies, ours.size(), ours.block_length())
            .expect("the search returns the copies in order");

        let number = self.start_file(put, ours.size(), ours.block_length(), copies)?;
        let mut hashes = BlockHashes::new(ours.size(), ours.block_length());
        let mut part = Vec::new();
        for mut range in missing {
            while !range.is_empty() {
                if self.is_refused(number) {
                    // An earlier reply already carries the failure reason.
                    return Ok(Some(put.entry));
                }

                let previous_length = part.len();
                let room = (MAX_PART_LENGTH - previous_length) as u64;
                let length = room.min(range.end - range.start);
                part.resize(previous_length + length as usize, 0);
                let content = &mut part[previous_length..];
                match read_exact_at(file, content, range.start) {
                    Err(error) if error.kind() == io::ErrorKind::UnexpectedEof => return Ok(None),
                    read => read?,
                }

                #[cfg(test)]
                test_moments::reach(self.root.path(), Moment::FileRead);

                hashes.add(content, range.start);
                let mut finished = hashes.finished.drain(..);
                if !finished.all(|(number, hash)| ours.has(number, &hash)) {
                    return Ok(None);
                }
                drop(finished);

                range.start += length;
                if part.len() == MAX_PART_LENGTH {
                    if !self.send_data(put, file, &part)? {
                        return Ok(None);
                    }
                    part.clear();
                }
            }
        }

        if !part.is_empty() && !self.send_data(put, file, &part)? {
            return Ok(None);
        }
        if self.is_refused(number) {
            return Ok(Some(put.entry));
        }

        let entry = put.entry_with(&file.metadata()?);
        self.end_file(number, entry)?;
        Ok(Some(entry))
    }

    /// Compares the version that the scan saw with that of the server. Returns `None` if the file has changed
    /// since the scan.
    ///
    /// Run this before announcing the file to the server, because reading can take a long time on a slow
    /// disk.
    fn compare(
        &self,
        put: &PlannedPut,
        file: &File,
        theirs: &BlockList,
    ) -> Result<Option<Compared>, Failure> {
        let (Entry::File { content, .. }, Some(seen)) = (put.entry, put.seen) else {
            return Ok(None);
        };

        let turn = turn_for(seen.size);
        let pool = turn.as_ref().map(|turn| &turn.pool).or(self.pool.as_ref());
        let on_read = || {
            if self.queue.is_closed() {
                return Err(io::Error::other("nobody waits for the file any more"));
            }
            Ok(())
        };

        let block_length = theirs.block_length();
        let compare = || -> io::Result<Option<Compared>> {
            let known = self
                .recent_lists
                .get(&content)
                .filter(|list| list.block_length() == block_length);
            let ours = match known {
                Some(list) => list,
                None => {
                    let (read_content, list) =
                        BlockList::read(file, seen.size, block_length, pool, on_read)?;
                    if read_content != content {
                        return Ok(None);
                    }
                    Arc::new(list)
                }
            };

            let copies = find_copied_blocks(file, &ours, theirs, pool, on_read)?;
            Ok(Some(Compared { ours, copies }))
        };

        match compare() {
            Err(_) if self.queue.is_closed() => Err(Interrupted::Closed.into()),
            Err(error) if error.kind() == io::ErrorKind::UnexpectedEof => Ok(None),
            compared => Ok(compared?),
        }
    }
}
