//! A sync that is open for changes, with the files that a client sends for it.

use std::{
    io::{self, Read},
    sync::Arc,
};

use tokio::sync::Semaphore;

use super::{
    apply::{Applied, New, apply, disk_full, failed, find_blocked},
    assembly::{Assembly, Recipe},
    directory::{Position, SyncDirectory},
    index::{IndexError, ServerIndex},
    staging::{Incoming, OTHER_CONTENT, Staged, Staging},
    system::is_disk_full,
};
use crate::{
    protocol::{
        change::{Changes, ContentSource, FailedPath, FailureReason, Put, Removal},
        content::Compressed,
        message::{SyncKey, Transfer},
        recipe::{Chunk, ChunkSet, MAX_CHUNKS},
    },
    sync::{
        index::{ContentId, Entry, Executable},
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
    /// Something is in its way, or there is no room for its recipe or its content. The client can have sent parts of it
    /// before it learns that.
    Refused,
    Whole(Box<Incoming>),
    /// The client is still sending the recipe.
    Recipe(Box<Recipe>),
    /// The client is sending the chunks that were missing here.
    Assembly(Box<Assembly>),
}

impl OpenSync {
    /// Makes the changes of one message. `base` is the directory from which it copies files.
    pub fn apply(
        &mut self,
        directory: &SyncDirectory,
        base: Option<&SyncDirectory>,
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
        let (new, mut refused) = self.stage(directory, base, changes, &contents)?;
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

    /// Writes the new files to the staging directory. Returns them, and those that cannot be written. Files
    /// that the server cannot copy from the base or from another path are in neither list.
    fn stage(
        &mut self,
        directory: &SyncDirectory,
        base: Option<&SyncDirectory>,
        changes: &Changes,
        contents: &[u8],
    ) -> Result<(Vec<New>, Vec<FailedPath>), IndexError> {
        let mut new = Vec::new();
        let mut refused = Vec::new();
        let mut rest = contents;
        let mut base = base.map(SyncDirectory::position);
        let mut target = directory.position();
        for put in &changes.puts {
            let length = match &put.source {
                ContentSource::Sent(length) => *length,
                ContentSource::InPlace => {
                    new.push(New::of(put, None));
                    continue;
                }
                ContentSource::Base(size) => {
                    let Some(base) = &mut base else { continue };
                    // A build knows from the time that a file has changed.
                    let is_replaced = target
                        .find(&put.path)
                        .is_ok_and(|place| place.found.is_some());
                    let staging = &mut self.staging;
                    match copy_file(staging, base, &put.path, put, *size, !is_replaced) {
                        Ok(None) => {}
                        Ok(Some(staged)) => new.push(New::of(put, Some(staged))),
                        Err(error) => refused.push(disk_full(&put.path, &error).ok_or(error)?),
                    }
                    continue;
                }
                ContentSource::Copy { from, size } => {
                    let copied = copy_file(&mut self.staging, &mut target, from, put, *size, false);
                    // The removals can make space for the content.
                    let is_full = copied.as_ref().is_err_and(is_disk_full);
                    if !is_full && let Some(staged) = copied? {
                        new.push(New::of(put, Some(staged)));
                    }
                    continue;
                }
            };
            let Some(content) = rest.split_off(..length as usize) else {
                return Err(io::Error::other("the contents are too short").into());
            };
            let staged = match put.entry {
                Entry::Directory => Ok(None),
                Entry::File { content: id, .. } | Entry::Symlink(id)
                    if id != ContentId::of(content) =>
                {
                    Err(failed(&put.path, OTHER_CONTENT.to_owned()))
                }
                _ => match self.staging.add(&put.entry, content) {
                    Ok(staged) => Ok(Some(staged)),
                    Err(error) => match (disk_full(&put.path, &error), put.entry) {
                        (Some(failure), _) => Err(failure),
                        // Linux does not accept every text as the target of a link.
                        (None, Entry::Symlink(_)) => {
                            let reason = format!("could not create the link: {error}");
                            Err(failed(&put.path, reason))
                        }
                        (None, _) => return Err(error.into()),
                    },
                },
            };
            match staged {
                Ok(staged) => new.push(New::of(put, staged)),
                Err(failure) => refused.push(failure),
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
        let name = match &transfer {
            Transfer::Bulk { name, .. } => Some(name.clone()),
            _ => None,
        };
        self.incoming = match transfer {
            _ if refusal.is_some() => LargeFile::Refused,
            Transfer::Whole => match self.staging.receive(path.clone(), size) {
                Ok(incoming) => LargeFile::Whole(Box::new(incoming)),
                Err(error) => {
                    refusal = Some(disk_full(&path, &error).ok_or(error)?);
                    LargeFile::Refused
                }
            },
            Transfer::Missing { chunk_count } | Transfer::Bulk { chunk_count, .. } => {
                if chunk_count as usize > MAX_CHUNKS {
                    return Err(io::Error::other("the client announced too many chunks").into());
                }
                match Arc::clone(recipe_room).try_acquire_many_owned(chunk_count) {
                    Ok(room) => LargeFile::Recipe(Box::new(Recipe::new(path, size, name, room))),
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
    ) -> Result<(ChunkSet, Applied), IndexError> {
        let mut recipe = match self.take_incoming() {
            LargeFile::Recipe(recipe) => recipe,
            LargeFile::Refused => {
                self.incoming = LargeFile::Refused;
                return Ok(Default::default());
            }
            _ => return Err(unexpected().into()),
        };
        recipe.add(chunks)?;
        if !recipe.is_complete() {
            self.incoming = LargeFile::Recipe(recipe);
            return Ok(Default::default());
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
        match Assembly::start(*recipe, old, &mut self.staging, steps) {
            Ok((assembly, missing)) => {
                self.incoming = LargeFile::Assembly(Box::new(assembly));
                Ok((missing, Applied::default()))
            }
            Err(error) => Ok((ChunkSet::default(), self.refuse(&path, error)?)),
        }
    }

    pub fn add_to_file(
        &mut self,
        directory: &SyncDirectory,
        content: &Compressed,
    ) -> Result<Applied, IndexError> {
        let part = content.decompress().map_err(io::Error::other)?;
        let (path, added) = match &mut self.incoming {
            LargeFile::None | LargeFile::Recipe(_) => return Err(unexpected().into()),
            LargeFile::Refused => return Ok(Applied::default()),
            LargeFile::Whole(incoming) => {
                (incoming.path.clone(), incoming.add(&part, &self.staging))
            }
            LargeFile::Assembly(assembly) => (
                assembly.path.clone(),
                assembly.add(&part, &self.staging, &directory.steps),
            ),
        };
        match added {
            Ok(()) => Ok(Applied::default()),
            Err(error) => self.refuse(&path, error),
        }
    }

    /// Gives up the large file when the disk has no space for it, which frees what it has taken. The client
    /// can have sent more parts of it already. Any other error is one of the disk or of the client.
    fn refuse(&mut self, path: &WirePath, error: io::Error) -> Result<Applied, IndexError> {
        let failure = disk_full(path, &error).ok_or(error)?;
        self.give_up_file();
        self.incoming = LargeFile::Refused;
        Ok(Applied {
            failed: vec![failure],
            ..Applied::default()
        })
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

/// Copies the file at `from`, if it has the content that the client wants for `put`. Something else can have
/// changed it, so only the bytes that were copied count. A program that knows the content of a file can find
/// out in this way whether the server has it there.
fn copy_file(
    staging: &mut Staging,
    source: &mut Position<'_>,
    from: &WirePath,
    put: &Put,
    size: u64,
    keeps_time: bool,
) -> io::Result<Option<Staged>> {
    let Ok(place) = source.find(from) else {
        return Ok(None);
    };
    if place.is_mount_point {
        return Ok(None);
    }
    let Ok(Some((file, status))) = place.open_file(from.name()) else {
        return Ok(None);
    };
    if status.size != size {
        return Ok(None);
    }
    // The client decides about the executable bit if it knows it. In a base, the file at the same path says it, while
    // a file at another path only happens to have the content. Yonder has to read the file later.
    let is_unknown = put.entry.executable() == Executable::NotSpecified;
    let keeps_mode = is_unknown && matches!(put.source, ContentSource::Base(_));
    let mode = status.mode.filter(|_| keeps_mode).map(|mode| mode | 0o400);
    staging.copy(file, &status, &put.entry, mode, keeps_time)
}

fn unexpected() -> io::Error {
    io::Error::other("the client sent a part of a file that does not come next")
}
