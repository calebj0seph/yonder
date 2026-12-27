//! A sync that is open for changes, with the files that a client sends for it.

use std::io;

use super::{
    apply::{Applied, New, apply, failed, find_blocked},
    directory::SyncDirectory,
    index::{IndexError, ServerIndex},
    staging::{Incoming, OTHER_CONTENT, Staging},
    system::is_disk_full,
};
use crate::{
    protocol::{
        change::{Changes, FailedPath, Removal},
        content::Compressed,
        message::SyncKey,
    },
    sync::{
        index::{ContentId, Entry},
        path::WirePath,
    },
};

pub struct OpenSync {
    pub key: SyncKey,
    pub index: ServerIndex,
    pub staging: Staging,
    pub incoming: LargeFile,
}

/// The large file that is on its way.
pub enum LargeFile {
    None,
    /// Something is in its way. The client can have sent parts of it before it learns that.
    Refused,
    Accepted(Box<Incoming>),
}

impl OpenSync {
    /// Makes the changes of one message.
    pub fn apply(
        &mut self,
        directory: &SyncDirectory,
        changes: &Changes,
        overwritten: &mut Vec<WirePath>,
    ) -> Result<Applied, IndexError> {
        // The order makes sure that no path comes twice, and that directories come in time.
        let removals = changes.removals.iter().map(Removal::path);
        let puts = changes.puts.iter().map(|put| &put.path);
        if !removals.is_sorted_by(|a, b| a > b) || !puts.is_sorted_by(|a, b| a < b) {
            return Err(io::Error::other("the changes are in the wrong order").into());
        }
        let contents = changes.contents.decompress().map_err(io::Error::other)?;
        let (new, mut refused) = self.stage(changes, &contents)?;
        let mut applied = apply(
            directory,
            &self.index,
            &self.staging,
            &changes.removals,
            new,
            overwritten,
        )?;
        applied.failed.append(&mut refused);
        Ok(applied)
    }

    /// Writes the new files to the staging directory. Returns them, and those that cannot be written.
    fn stage(
        &mut self,
        changes: &Changes,
        contents: &[u8],
    ) -> Result<(Vec<New>, Vec<FailedPath>), IndexError> {
        let mut new = Vec::new();
        let mut refused = Vec::new();
        let mut rest = contents;
        for put in &changes.puts {
            let Some(content) = rest.split_off(..put.length as usize) else {
                return Err(io::Error::other("the contents are too short").into());
            };
            let staged = match put.entry {
                Entry::Directory => Ok(None),
                Entry::File { content: id, .. } | Entry::Symlink(id)
                    if id != ContentId::of(content) =>
                {
                    Err(OTHER_CONTENT.to_owned())
                }
                Entry::File { .. } => Ok(Some(self.staging.add(&put.entry, content)?)),
                // Linux does not accept every text as the target of a link.
                Entry::Symlink(_) => match self.staging.add(&put.entry, content) {
                    Err(error) if is_disk_full(&error) => return Err(error.into()),
                    added => added
                        .map(Some)
                        .map_err(|error| format!("could not create the link: {error}")),
                },
            };
            match staged {
                Ok(staged) => new.push(New {
                    path: put.path.clone(),
                    entry: put.entry,
                    staged,
                }),
                Err(reason) => refused.push(failed(&put.path, reason)),
            }
        }
        if !rest.is_empty() {
            return Err(io::Error::other("the contents are too long").into());
        }
        Ok((new, refused))
    }

    /// Starts to receive a large file, unless something is in its way.
    pub fn start_file(
        &mut self,
        directory: &SyncDirectory,
        path: WirePath,
        size: u64,
    ) -> Result<Applied, IndexError> {
        self.give_up_file();
        let blocked = find_blocked(directory, &self.index, &path, size)?;
        self.incoming = if blocked.is_some() {
            LargeFile::Refused
        } else {
            LargeFile::Accepted(Box::new(self.staging.receive(path, size)?))
        };
        Ok(Applied {
            failed: blocked.into_iter().collect(),
            ..Applied::default()
        })
    }

    pub fn add_to_file(&mut self, content: &Compressed) -> Result<Applied, IndexError> {
        let part = content.decompress().map_err(io::Error::other)?;
        match &mut self.incoming {
            LargeFile::None => return Err(no_file().into()),
            LargeFile::Refused => {}
            LargeFile::Accepted(incoming) => incoming.add(&part)?,
        }
        Ok(Applied::default())
    }

    /// Puts the large file into its place, if it is what the client says.
    pub fn end_file(
        &mut self,
        directory: &SyncDirectory,
        entry: Entry,
        overwritten: &mut Vec<WirePath>,
    ) -> Result<Applied, IndexError> {
        let incoming = match self.take_incoming() {
            LargeFile::None => return Err(no_file().into()),
            LargeFile::Refused => return Ok(Applied::default()),
            LargeFile::Accepted(incoming) => incoming,
        };
        if let Err(reason) = incoming.check(&entry) {
            let failed = failed(&incoming.path, reason.to_owned());
            self.staging.give_up(*incoming);
            return Ok(Applied {
                failed: vec![failed],
                ..Applied::default()
            });
        }
        let (path, staged) = incoming.into_staged();
        let new = New {
            path,
            entry,
            staged: Some(staged),
        };
        apply(
            directory,
            &self.index,
            &self.staging,
            &[],
            vec![new],
            overwritten,
        )
    }

    /// Deletes a large file that did not come to its end.
    pub fn give_up_file(&mut self) {
        if let LargeFile::Accepted(incoming) = self.take_incoming() {
            self.staging.give_up(*incoming);
        }
    }

    fn take_incoming(&mut self) -> LargeFile {
        std::mem::replace(&mut self.incoming, LargeFile::None)
    }
}

fn no_file() -> io::Error {
    io::Error::other("the client has not started a file")
}
