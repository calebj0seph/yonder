//! The record of each sync, and the directory that belongs to it.
//!
//! A record is written before its directory is created and removed after its directory is deleted.
//! An interruption therefore never leaves a directory that Yonder created and does not know.
//!
//! The index of a sync is created before the record says [`RecordState::Created`]. When it is missing
//! after that, it is lost.

use std::{
    io::{self, Write},
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::Duration,
};

use cap_std::{
    ambient_authority,
    fs::{Dir, Metadata},
};
use serde::{Deserialize, Serialize};

use super::{
    directory::{Steps, SyncDirectory},
    index::{self, IndexError, ServerIndex},
    open_sync::{LargeFile, OpenSync},
    program_lock::{self, ProgramLock},
    staging::{self, Staging},
    system::{flush_directory, is_disk_full},
    tree, untracked,
};
use crate::{
    protocol::message::{CreationRefusal, RecordState, ServerSync, SyncKey},
    sync::{id::Id, name::SyncName, path::WirePath, scan::LeftOut},
};

#[cfg(test)]
mod tests;

/// The file in `.yonder` that names the client to which the data root belongs.
const CLIENT_FILE: &str = "client";

/// The longest wait for the programs in a directory to end. The helper of `yonder exec` takes a little more
/// than 5 seconds for a program that ignores `SIGTERM`.
const PROGRAM_TIME_LIMIT: Duration = Duration::from_secs(10);

/// The result of [`Records::delete`].
#[derive(Debug, PartialEq, Eq)]
pub enum Deletion {
    Done {
        had_directory: bool,
    },
    /// A program of `yonder exec` still runs in the directory, so everything in it is still there.
    ProgramRuns,
}

/// The content of `.yonder/syncs/<name>.json`.
#[derive(Serialize, Deserialize)]
struct Record {
    id: Id,
    state: RecordState,
}

/// The records and directories in a data root. The caller holds the lock on the data root, except for
/// [`open_for_program`](Self::open_for_program).
pub struct Records {
    path: PathBuf,
    root: Dir,
    /// `<data root>/.yonder`.
    private: Dir,
    /// Held while a sync makes the data root belong to the client, which several can do at once.
    claiming: Mutex<()>,
    /// `<data root>/.yonder/syncs`.
    syncs: Dir,
}

impl Records {
    /// Opens the data root, in which `.yonder` exists.
    pub fn open(path: &Path) -> io::Result<Self> {
        let root = Dir::open_ambient_dir(path, ambient_authority())?;
        let private = root.open_dir(".yonder")?;
        private.create_dir_all("syncs")?;
        Ok(Self {
            path: path.to_owned(),
            syncs: private.open_dir("syncs")?,
            private,
            claiming: Mutex::default(),
            root,
        })
    }

    /// Empties the staging directories of all syncs, so that no file of an earlier connection takes up space.
    pub fn empty_all_staging(&self) -> io::Result<()> {
        for id in staging::syncs(&self.private)? {
            // `open_sync` tries again what fails here, and the client can still delete the sync.
            if let Err(IndexError::Lost(_)) = self.empty_staging(&id) {
                // Without the records, the staged files are of no more use. A failure must not keep other syncs
                // from being used.
                let _ = staging::remove(&self.private, &id);
            }
        }
        Ok(())
    }

    /// Deletes the staged files that an interruption or an error left. Nobody may have the sync open.
    ///
    /// Before that, the index gets back the earlier records of those that did not get to their places. The client
    /// then sends them again. What is at a path plays no part, because someone else can have changed or deleted a
    /// file after it got its place.
    pub fn empty_staging(&self, id: &Id) -> Result<(), IndexError> {
        let staging = Staging::open(&self.private, id)?;
        let names = staging.names()?;
        if names.is_empty() {
            return Ok(());
        }
        let index = ServerIndex::open(&self.private, id)?;
        let unplaced = index.unplaced()?.into_iter();
        let unplaced = unplaced.filter(|unplaced| names.contains(&unplaced.staged));
        let corrections: Vec<_> = unplaced
            .map(|unplaced| (unplaced.path, unplaced.previous))
            .collect();
        index.set_all(&corrections)?;
        Ok(staging.clear()?)
    }

    /// Whether the paths still lead to the directories that we opened. We would otherwise work in
    /// directories that nobody can see.
    #[cfg(unix)]
    pub fn is_in_place(&self) -> bool {
        use std::{fs, os::unix::fs::MetadataExt};

        use cap_std::fs::MetadataExt as _;

        let places = [
            (self.path.clone(), &self.root),
            (self.path.join(".yonder"), &self.private),
            (self.path.join(".yonder/syncs"), &self.syncs),
        ];
        places.iter().all(|(path, opened)| {
            fs::metadata(path).is_ok_and(|now| {
                let opened = opened.dir_metadata();
                opened.is_ok_and(|opened| (opened.dev(), opened.ino()) == (now.dev(), now.ino()))
            })
        })
    }

    /// Windows, where only tests use this, lets nobody replace a directory that we have open.
    #[cfg(not(unix))]
    pub fn is_in_place(&self) -> bool {
        self.path.is_dir()
    }

    /// Returns the client that created the first sync, or `None` when there has not been one.
    pub fn client(&self) -> io::Result<Option<Id>> {
        let advice = "Delete that file, and run `yonder sync create` again for a sync that is here, \
                      so that no other client can take the data root";
        read(&self.private, CLIENT_FILE, advice)
    }

    pub fn list(&self) -> io::Result<Vec<ServerSync>> {
        let mut syncs = Vec::new();
        for entry in self.syncs.entries()? {
            let file = entry?.file_name();
            // An interrupted write leaves a file with another extension.
            let Some(name) = file.to_str().and_then(|file| file.strip_suffix(".json")) else {
                continue;
            };
            let name = SyncName::try_from(name.to_owned()).map_err(io::Error::other)?;
            // The deletion of another sync can finish while we read the list.
            if let Some(Record { id, mut state }) = self.read(&name)? {
                // Someone deleted the directory. The client can create it again.
                if state == RecordState::Created
                    && !self
                        .existing(&name)?
                        .is_some_and(|existing| existing.is_dir())
                {
                    state = RecordState::Creating;
                }
                let key = SyncKey { name, id };
                syncs.push(ServerSync { key, state });
            }
        }
        Ok(syncs)
    }

    /// Creates a sync, or finishes an attempt that was interrupted. The data root then belongs to
    /// `client`.
    ///
    /// With `copy`, a sync that is not created yet gets what something else than Yonder made in the directory of a
    /// base, apart from the paths to skip. Returns what the copy lacks.
    pub fn create(
        &self,
        client: &Id,
        key: &SyncKey,
        copy: Option<(&SyncKey, &[WirePath])>,
    ) -> io::Result<Result<Vec<LeftOut>, CreationRefusal>> {
        let name = &key.name;
        let record = self.read(name)?;
        let existing = self.existing(name)?;
        match &record {
            Some(record) if record.id != key.id => return Ok(Err(CreationRefusal::NameTaken)),
            Some(Record { state, .. }) => match state {
                RecordState::Deleting => return Ok(Err(CreationRefusal::NameTaken)),
                // Someone else can have deleted the directory, or put something in its place.
                RecordState::Created => {
                    self.claim(client)?;
                    return match &existing {
                        None => {
                            // The client would otherwise take the files for copied. This comes first, so
                            // that an interruption leaves a directory that is still missing.
                            index::create(&self.private, &key.id)?;
                            self.root.create_dir(name)?;
                            Ok(Ok(Vec::new()))
                        }
                        Some(existing) if existing.is_dir() => Ok(Ok(Vec::new())),
                        Some(_) => Ok(Err(CreationRefusal::DirectoryExists)),
                    };
                }
                RecordState::Creating => {}
            },
            None => {}
        }

        // An interrupted attempt put nothing into the directory.
        if let Some(metadata) = &existing
            && !(record.is_some()
                && metadata.is_dir()
                && self.root.read_dir(name)?.next().is_none())
        {
            if record.is_some() {
                staging::remove(&self.private, &key.id)?;
                index::remove(&self.private, &key.id)?;
                self.remove(name)?;
            }
            return Ok(Err(CreationRefusal::DirectoryExists));
        }

        self.claim(client)?;
        self.write(key, RecordState::Creating)?;
        if existing.is_none() {
            self.root.create_dir(name)?;
        }
        flush_directory(&self.root)?;
        index::create(&self.private, &key.id)?;
        // A comparison on a full disk could not create it.
        let staging = Staging::open(&self.private, &key.id)?;
        let Some((base, skipped)) = copy else {
            self.write(key, RecordState::Created)?;
            return Ok(Ok(Vec::new()));
        };
        let copied = self.require(base).and_then(|()| {
            let base = SyncDirectory::open(&self.root, &base.name, Arc::default())?;
            let left_out = untracked::copy(&staging, &base.directory, skipped)?;
            self.write(key, RecordState::Created)?;
            Ok(untracked::put_in_place(&staging, &self.root, name.as_str()).unwrap_or(left_out))
        });
        // What is left after a failure would take up space until the next connection.
        let _ = tree::remove(&staging.directory, untracked::COPY.as_ref());
        let left_out = copied?;
        flush_directory(&self.root)?;
        Ok(Ok(left_out))
    }

    /// Notes what Yonder put into a sync, for a copy to the new sync `id`.
    pub fn list_paths(&self, index: &ServerIndex, id: &Id) -> Result<(), IndexError> {
        untracked::write_list(index, &Staging::open(&self.private, id)?)
    }

    /// Whether the server has a sync with this name and this ID.
    pub fn has(&self, key: &SyncKey) -> io::Result<bool> {
        let record = self.read(&key.name)?;
        Ok(record.is_some_and(|record| record.id == key.id))
    }

    /// Deletes a sync, or finishes an attempt that was interrupted. This first waits for the programs in its
    /// directory, which could otherwise write into another sync that gets the name.
    pub fn delete(&self, key: &SyncKey) -> io::Result<Deletion> {
        if !self.has(key)? {
            return Ok(Deletion::Done {
                had_directory: false,
            });
        }
        // No program starts from here on.
        let recorded = self.write(key, RecordState::Deleting);
        let lock = ProgramLock::take(&self.private, &key.id, PROGRAM_TIME_LIMIT)?;
        let Some(_lock) = lock else {
            return Ok(Deletion::ProgramRuns);
        };
        staging::remove(&self.private, &key.id)?;
        match recorded {
            // A user can delete a sync to get space, so this must work without any. A sync that has
            // lost its index is as unusable as one with the state, and the client has to delete it.
            Err(error) if is_disk_full(&error) => index::remove(&self.private, &key.id)?,
            recorded => recorded?,
        }
        let had_directory = tree::remove(&self.root, key.name.as_ref())?;
        // Without its record, a directory that came back after a power cut would look like someone
        // else's.
        flush_directory(&self.root)?;
        index::remove(&self.private, &key.id)?;
        program_lock::remove(&self.private, &key.id)?;
        self.remove(&key.name)?;
        Ok(Deletion::Done { had_directory })
    }

    /// Opens the index and the staging directory of a sync, which is then empty.
    pub fn open_sync(&self, key: &SyncKey) -> Result<OpenSync, IndexError> {
        self.require(key)?;
        self.empty_staging(&key.id)?;
        Ok(OpenSync {
            key: key.clone(),
            staging: Staging::open(&self.private, &key.id)?,
            index: ServerIndex::open(&self.private, &key.id)?,
            incoming: LargeFile::None,
            file_number: 0,
        })
    }

    /// Whether an open sync still has the ID and the index file with which it was opened.
    pub fn is_current(&self, sync: &OpenSync, key: &SyncKey) -> bool {
        sync.key == *key && sync.index.is_in_place(&self.private)
    }

    /// Opens the directory of a sync that the server has.
    pub fn directory(&self, key: &SyncKey, steps: &Arc<Steps>) -> io::Result<SyncDirectory> {
        SyncDirectory::open(&self.root, &key.name, Arc::clone(steps))
    }

    /// As [`directory`](Self::directory), and fails when the server does not have the sync.
    pub fn existing_directory(
        &self,
        key: &SyncKey,
        steps: &Arc<Steps>,
    ) -> io::Result<SyncDirectory> {
        self.require(key)?;
        self.directory(key, steps)
    }

    /// Fails unless the server has a sync with this name and this ID that is not being deleted.
    fn require(&self, key: &SyncKey) -> io::Result<()> {
        match self.read(&key.name)? {
            Some(record) if record.id == key.id && record.state == RecordState::Created => Ok(()),
            _ => Err(io::Error::other("the server does not have the sync")),
        }
    }

    /// Opens the directory of a sync for a program, if both the data root and the sync belong to the client.
    /// The server does not delete the directory while the returned lock exists.
    ///
    /// This works without the lock on the data root, because [`write`] replaces each file in one step.
    #[cfg(has_server)]
    pub fn open_for_program(
        &self,
        client: &Id,
        key: &SyncKey,
    ) -> io::Result<(SyncDirectory, ProgramLock)> {
        if self.client()?.as_ref() != Some(client) {
            return Err(io::Error::other("the data root belongs to another client"));
        }
        // The lock would leave a file behind for a sync that is not there.
        self.require(key)?;
        let lock = self.share_program_lock(&key.id)?;
        // A deletion can have started or finished before we had the lock.
        let directory = self.existing_directory(key, &Arc::default())?;
        Ok((directory, lock))
    }

    #[cfg(has_server)]
    pub fn share_program_lock(&self, id: &Id) -> io::Result<ProgramLock> {
        ProgramLock::share(&self.private, id)
    }

    /// Makes the data root belong to the client, unless it does already.
    fn claim(&self, client: &Id) -> io::Result<()> {
        let _claiming = self.claiming.lock().unwrap();
        if self.client()?.is_none() {
            write(&self.private, CLIENT_FILE, client)?;
        }
        Ok(())
    }

    /// Returns what has the name of a sync in the data root, without following a link.
    fn existing(&self, name: &SyncName) -> io::Result<Option<Metadata>> {
        match self.root.symlink_metadata(name) {
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
            metadata => metadata.map(Some),
        }
    }

    fn read(&self, name: &SyncName) -> io::Result<Option<Record>> {
        let advice = format!(
            "Look at the directory `{name}` next to `.yonder`, and move or delete it by hand. Then \
             delete that file. Without it, Yonder does not touch the directory"
        );
        read(
            &self.private,
            &format!("syncs/{}", file_name(name)),
            &advice,
        )
    }

    fn write(&self, key: &SyncKey, state: RecordState) -> io::Result<()> {
        let id = key.id.clone();
        write(&self.syncs, &file_name(&key.name), &Record { id, state })
    }

    fn remove(&self, name: &SyncName) -> io::Result<()> {
        self.syncs.remove_file(file_name(name))?;
        flush_directory(&self.syncs)
    }
}

fn file_name(name: &SyncName) -> String {
    format!("{name}.json")
}

/// Reads a file in `.yonder`. `advice` says what to do on the server when the file is damaged.
fn read<T: for<'a> Deserialize<'a>>(
    private: &Dir,
    file: &str,
    advice: &str,
) -> io::Result<Option<T>> {
    let bytes = match private.read(file) {
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
        bytes => bytes?,
    };
    serde_json::from_slice(&bytes).map(Some).map_err(|error| {
        let message =
            format!("the file `.yonder/{file}` in the data root is damaged ({error}). {advice}");
        io::Error::other(message)
    })
}

/// Replaces a file in one step, and returns when the change would survive a power cut.
fn write(directory: &Dir, file: &str, value: &impl Serialize) -> io::Result<()> {
    let new = format!("{file}.new");
    let write = || {
        let mut content = directory.create(&new)?;
        content.write_all(&serde_json::to_vec(value)?)?;
        content.sync_all()
    };
    if let Err(error) = write() {
        // Without this, a full disk would leave the file there for good.
        let _ = directory.remove_file(&new);
        return Err(error);
    }
    directory.rename(&new, directory, file)?;
    flush_directory(directory)
}
