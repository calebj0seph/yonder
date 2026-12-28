//! A sync that is open for changes, with the files that a client sends for it.

use std::{
    io::{self, Read},
    sync::Arc,
};

use tokio::sync::Semaphore;

use super::{
    apply::{Applied, New, apply, failed, find_blocked},
    assembly::{Assembly, Recipe},
    directory::SyncDirectory,
    index::{IndexError, ServerIndex},
    staging::{Incoming, OTHER_CONTENT, Staging},
    system::is_disk_full,
};
use crate::{
    protocol::{
        change::{Changes, FailedPath, FailureReason, Removal},
        content::Compressed,
        message::{SyncKey, Transfer},
        recipe::{Chunk, ChunkSet, MAX_CHUNKS},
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
    /// The number that the client gave the last large file.
    pub file_number: u64,
}

/// The large file that is on its way.
pub enum LargeFile {
    None,
    /// Something is in its way, or there is no room for its recipe. The client can have sent parts of it
    /// before it learns that.
    Refused,
    Whole(Box<Incoming>),
    /// The client is still sending the recipe.
    Recipe(Box<Recipe>),
    /// The client is sending the chunks that were missing here.
    Assembly(Box<Assembly>),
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

    /// Starts to receive a large file, unless something is in its way. `recipe_room` is what the recipes of
    /// all syncs share.
    pub fn start_file(
        &mut self,
        directory: &SyncDirectory,
        path: WirePath,
        size: u64,
        transfer: Transfer,
        recipe_room: &Arc<Semaphore>,
    ) -> Result<Applied, IndexError> {
        self.give_up_file();
        let mut refusal = find_blocked(directory, &self.index, &path, size)?;
        self.incoming = match transfer {
            _ if refusal.is_some() => LargeFile::Refused,
            Transfer::Whole => LargeFile::Whole(Box::new(self.staging.receive(path, size)?)),
            Transfer::Missing { chunk_count } => {
                if chunk_count as usize > MAX_CHUNKS {
                    return Err(io::Error::other("the client announced too many chunks").into());
                }
                match Arc::clone(recipe_room).try_acquire_many_owned(chunk_count) {
                    Ok(room) => LargeFile::Recipe(Box::new(Recipe::new(path, size, room))),
                    Err(_) => {
                        refusal = Some(FailedPath {
                            path,
                            reason: FailureReason::NoRoom,
                        });
                        LargeFile::Refused
                    }
                }
            }
        };
        Ok(Applied {
            failed: refusal.into_iter().collect(),
            ..Applied::default()
        })
    }

    /// Adds chunks to the recipe of the large file. When they complete it, this takes what it can from the
    /// file that Yonder has at the path, and returns the chunks that are missing.
    pub fn add_to_recipe(
        &mut self,
        directory: &SyncDirectory,
        chunks: &[Chunk],
    ) -> Result<ChunkSet, IndexError> {
        let mut recipe = match self.take_incoming() {
            LargeFile::Recipe(recipe) => recipe,
            LargeFile::Refused => {
                self.incoming = LargeFile::Refused;
                return Ok(ChunkSet::default());
            }
            _ => return Err(unexpected().into()),
        };
        recipe.add(chunks)?;
        if !recipe.is_complete() {
            self.incoming = LargeFile::Recipe(recipe);
            return Ok(ChunkSet::default());
        }
        let path = recipe.path.clone();
        // The missing chunks tell the client what a file has, so it must be ours.
        let record = self.index.get(&path)?;
        let is_ours = record.is_some_and(|record| matches!(record.entry, Entry::File { .. }));
        let mut position = directory.position();
        let place = position.find(&path);
        // Without an older version that we can read, everything is missing.
        let old = place
            .as_ref()
            .ok()
            .filter(|_| is_ours)
            .and_then(|place| place.open_file(path.name()).ok()?);
        // Another program can write to the file faster than we read it.
        let old = old.map(|(file, status)| file.take(status.size));
        let steps = &directory.steps;
        let (assembly, missing) = Assembly::start(*recipe, old, &mut self.staging, steps)?;
        self.incoming = LargeFile::Assembly(Box::new(assembly));
        Ok(missing)
    }

    pub fn add_to_file(
        &mut self,
        directory: &SyncDirectory,
        content: &Compressed,
    ) -> Result<Applied, IndexError> {
        let part = content.decompress().map_err(io::Error::other)?;
        match &mut self.incoming {
            LargeFile::None | LargeFile::Recipe(_) => return Err(unexpected().into()),
            LargeFile::Refused => {}
            LargeFile::Whole(incoming) => incoming.add(&part)?,
            LargeFile::Assembly(assembly) => assembly.add(&part, &directory.steps)?,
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
        let (checked, (path, staged)) = match self.take_incoming() {
            LargeFile::None | LargeFile::Recipe(_) => return Err(unexpected().into()),
            LargeFile::Refused => return Ok(Applied::default()),
            LargeFile::Whole(incoming) => (incoming.check(&entry), incoming.into_staged()),
            LargeFile::Assembly(assembly) => (
                assembly.check(&entry, &self.staging, &directory.steps)?,
                assembly.into_staged(),
            ),
        };
        if let Err(reason) = checked {
            self.staging.discard(&staged);
            return Ok(Applied {
                failed: vec![failed(&path, reason.to_owned())],
                ..Applied::default()
            });
        }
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
        let (_, staged) = match self.take_incoming() {
            LargeFile::None | LargeFile::Refused | LargeFile::Recipe(_) => return,
            LargeFile::Whole(incoming) => incoming.into_staged(),
            LargeFile::Assembly(assembly) => assembly.into_staged(),
        };
        self.staging.discard(&staged);
    }

    /// Whether more of a large file can come. Closing the sync would lose the file, or the refusal.
    pub fn is_receiving(&self) -> bool {
        !matches!(self.incoming, LargeFile::None)
    }

    fn take_incoming(&mut self) -> LargeFile {
        std::mem::replace(&mut self.incoming, LargeFile::None)
    }
}

fn unexpected() -> io::Error {
    io::Error::other("the client sent a part of a file that does not come next")
}
