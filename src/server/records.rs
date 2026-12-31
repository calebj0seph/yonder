//! Sync records in `.yonder/syncs` and the sync directories they track.
//!
//! Each record is written before its directory is created and removed after its directory is deleted, so
//! an interruption never leaves behind a directory Yonder created without knowing about it.
//!
//! A sync's index is created before its record reaches [`RecordState::Created`]. If the index is missing
//! after that, it is considered lost.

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
    finished::FinishedFiles,
    index::{self, IndexError, ServerIndex},
    open_sync::{LargeFile, OpenSync},
    program_lock::{self, ProgramLock},
    staging::{self, Staging},
    system::{flush_directory, is_disk_full},
    tree, untracked,
};
use crate::{
    protocol::{
        hello::Refusal,
        message::{CreationRefusal, RecordState, ServerSync, SyncKey},
    },
    sync::{id::Id, name::SyncName, path::WirePath, scan::LeftOut},
};

#[cfg(test)]
mod tests;

/// File in `.yonder` recording the ID of the client that owns the data root.
const CLIENT_FILE: &str = "client.json";

/// File in `.yonder` holding the [`FORMAT`] with which the data root was claimed.
const FORMAT_FILE: &str = "format";

/// Version of everything that the server stores in `.yonder`. After the first release, raise it whenever an
/// older version of Yonder would misread or damage the new files.
const FORMAT: u32 = 1;

/// Maximum time to wait for `yonder exec` programs in a sync directory to exit. The `yonder exec` helper
/// takes slightly over 5 seconds to stop a program that ignores `SIGTERM`.
const PROGRAM_TIME_LIMIT: Duration = Duration::from_secs(10);

/// The result of [`Records::delete`].
#[derive(Debug, PartialEq, Eq)]
pub enum Deletion {
    Done {
        had_directory: bool,
    },
    /// A `yonder exec` program is still running in the directory, so nothing was deleted.
    ProgramRuns,
}

/// The content of `.yonder/syncs/<name>.json`.
#[derive(Serialize, Deserialize)]
struct Record {
    id: Id,
    state: RecordState,
}

/// Sync records and directories inside a data root. Callers must hold the data root lock, except for
/// [`open_for_program`](Self::open_for_program) and [`share_program_lock`](Self::share_program_lock).
pub struct Records {
    path: PathBuf,
    root: Dir,
    /// `<data root>/.yonder`.
    pub private: Dir,
    /// Serialises claiming the data root for a client when several sync creations run concurrently.
    claiming: Mutex<()>,
    /// `<data root>/.yonder/syncs`.
    syncs: Dir,
}

/// Opens `.yonder` in the data root at `root`, or returns `None` if it is missing.
fn open_private(root: &Path) -> io::Result<Option<Dir>> {
    match Dir::open_ambient_dir(root, ambient_authority())?.open_dir(".yonder") {
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
        private => private.map(Some),
    }
}

/// Returns the ID of the client that claimed a data root, or `None` if no client has claimed it yet.
/// Needs no lock, because [`write()`] replaces the file atomically.
fn owner(private: &Dir) -> io::Result<Option<Id>> {
    let advice = "Delete that file and run `yonder sync create` again for an existing sync in \
                  this data root, so that no other client can claim it";
    read(private, CLIENT_FILE, advice)
}

/// Returns whether a client other than `client` has claimed the data root at `root`. Needs no lock either.
pub fn belongs_to_other(root: &Path, client: &Id) -> io::Result<bool> {
    let owner = match open_private(root)? {
        Some(private) => owner(&private)?,
        None => None,
    };
    Ok(owner.is_some_and(|owner| owner != *client))
}

/// Refuses a data root whose files have a format that we don't know. Call this before opening or changing
/// anything else in `.yonder`, which can be missing.
pub fn check_format(root: &Path) -> Result<(), Refusal> {
    let read_format = || {
        let Some(private) = open_private(root)? else {
            return Ok(None);
        };
        let advice = "If no newer version of Yonder has used this data root, replace the content of \
                      that file with `1`";
        read(&private, FORMAT_FILE, advice)
    };

    let format = read_format().map_err(|error| Refusal::RootUnusable(error.to_string()))?;
    match format {
        None | Some(FORMAT) => Ok(()),
        Some(_) => Err(Refusal::RootTooNew(format!(
            "a newer version of Yonder has used the data root `{}`",
            root.display()
        ))),
    }
}

impl Records {
    /// Opens a data root whose `.yonder` directory already exists.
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

    /// Empties every sync's staging directory so files left by earlier connections do not take up space.
    pub fn empty_all_staging(&self) -> io::Result<()> {
        for id in staging::syncs(&self.private)? {
            // Any failure here is retried by `open_sync`, and the client can still delete the sync.
            if let Err(IndexError::Lost(_)) = self.empty_staging(&id) {
                // Without the index, these staged files are useless. Ignore removal errors so one broken
                // sync does not block the others.
                let _ = staging::remove(&self.private, &id);
            }
        }
        Ok(())
    }

    /// Deletes leftover staged files from an error or interruption. Nobody may have the sync open.
    ///
    /// First restores the previous index records for any unplaced entries whose staged file is still in
    /// staging, so the client sends them again. What is currently on disk at those paths is ignored, because
    /// another program can have modified or deleted a file after it was moved into place.
    pub fn empty_staging(&self, id: &Id) -> Result<(), IndexError> {
        let staging = Staging::open(&self.private, id)?;
        let names = staging.names()?;
        if names.is_empty() {
            return Ok(());
        }

        let index = ServerIndex::open(&self.private, id)?;
        let corrections: Vec<_> = index
            .unplaced()?
            .into_iter()
            .filter(|unplaced| names.contains(&unplaced.staged))
            .map(|unplaced| (unplaced.path, unplaced.previous))
            .collect();

        index.set_all(&corrections)?;
        Ok(staging.clear()?)
    }

    /// Returns whether the data root and its `.yonder` directories still refer to the directories we opened,
    /// so we do not keep working inside unlinked or replaced directories.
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
                opened
                    .dir_metadata()
                    .is_ok_and(|opened| (opened.dev(), opened.ino()) == (now.dev(), now.ino()))
            })
        })
    }

    /// On Windows (used only by tests), the OS prevents replacing an open directory.
    #[cfg(not(unix))]
    pub fn is_in_place(&self) -> bool {
        self.path.is_dir()
    }

    /// Returns the ID of the client that claimed the data root, or `None` if no client has claimed it yet.
    pub fn client(&self) -> io::Result<Option<Id>> {
        owner(&self.private)
    }

    pub fn list(&self) -> io::Result<Vec<ServerSync>> {
        let mut syncs = Vec::new();
        for entry in self.syncs.entries()? {
            let file = entry?.file_name();
            // Ignore files with other extensions, such as leftovers from an interrupted write.
            let Some(name) = file.to_str().and_then(|file| file.strip_suffix(".json")) else {
                continue;
            };
            let name = SyncName::try_from(name.to_owned()).map_err(io::Error::other)?;

            // Another sync's deletion can finish while we are listing.
            let Some(Record { id, mut state }) = self.read(&name)? else {
                continue;
            };

            if state == RecordState::Created {
                let existing = self.existing(&name)?;
                let has_directory = existing.is_some_and(|existing| existing.is_dir());
                if !has_directory {
                    // The directory was deleted or replaced, so report `Creating` to let the client
                    // recreate it.
                    state = RecordState::Creating;
                }
            }

            let key = SyncKey { name, id };
            syncs.push(ServerSync { key, state });
        }

        Ok(syncs)
    }

    /// Creates a sync, or finishes an interrupted creation, claiming the data root for `client`.
    ///
    /// When `copy` is `Some((base, skipped))` and the sync is not yet created, copies entries from `base`
    /// that are neither in its index nor forgotten, omitting `skipped` paths and their descendants. Returns
    /// any entries that could not be copied.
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
                RecordState::Created => return self.create_again(client, key, existing.as_ref()),
                RecordState::Creating => {}
            },
            None => {}
        }

        // An interrupted creation leaves at most an empty directory, so refuse any other existing entry.
        if let Some(metadata) = &existing {
            let is_recorded_empty_directory =
                record.is_some() && metadata.is_dir() && self.root.read_dir(name)?.next().is_none();
            if !is_recorded_empty_directory {
                if record.is_some() {
                    staging::remove(&self.private, &key.id)?;
                    index::remove(&self.private, &key.id)?;
                    self.remove(name)?;
                }
                return Ok(Err(CreationRefusal::DirectoryExists));
            }
        }

        self.claim(client)?;
        self.write(key, RecordState::Creating)?;

        if existing.is_none() {
            self.root.create_dir(name)?;
        }
        flush_directory(&self.root)?;

        index::create(&self.private, &key.id)?;
        // Create the staging directory now because opening the sync later (such as for a comparison) could
        // not create it on a full disk.
        let staging = Staging::open(&self.private, &key.id)?;

        let Some((base, skipped)) = copy else {
            self.write(key, RecordState::Created)?;
            return Ok(Ok(Vec::new()));
        };

        let copied = self.require(base).and_then(|()| {
            let base_directory = SyncDirectory::open(&self.root, &base.name, Arc::default())?;
            let left_out = untracked::copy(&staging, &base_directory.directory, skipped)?;

            self.write(key, RecordState::Created)?;
            Ok(untracked::put_in_place(&staging, &self.root, name.as_str()).unwrap_or(left_out))
        });

        // Remove any partial copy after a failure so it does not waste space until the next connection.
        let _ = tree::remove(&staging.directory, untracked::COPY.as_ref());

        let left_out = copied?;
        flush_directory(&self.root)?;
        Ok(Ok(left_out))
    }

    /// Finishes [`create`](Self::create) for a sync already recorded as [`RecordState::Created`], creating
    /// its directory again if it is missing. `existing` describes whatever is at its path now.
    fn create_again(
        &self,
        client: &Id,
        key: &SyncKey,
        existing: Option<&Metadata>,
    ) -> io::Result<Result<Vec<LeftOut>, CreationRefusal>> {
        self.claim(client)?;

        // Someone may have deleted the directory or replaced it with something else.
        match existing {
            None => {
                // Reset the index so the client does not treat missing files as synced. Do this before
                // recreating the directory so an interruption still leaves the directory missing.
                index::create(&self.private, &key.id)?;
                self.root.create_dir(&key.name)?;
                Ok(Ok(Vec::new()))
            }
            Some(existing) if existing.is_dir() => Ok(Ok(Vec::new())),
            Some(_) => Ok(Err(CreationRefusal::DirectoryExists)),
        }
    }

    /// Writes the list of paths Yonder recorded in `index` into `id`'s staging directory for a base copy.
    pub fn list_paths(&self, index: &ServerIndex, id: &Id) -> Result<(), IndexError> {
        untracked::write_list(index, &Staging::open(&self.private, id)?)
    }

    /// Returns whether the server has a record for `key` (in any state).
    pub fn has(&self, key: &SyncKey) -> io::Result<bool> {
        let record = self.read(&key.name)?;
        Ok(record.is_some_and(|record| record.id == key.id))
    }

    /// Deletes a sync, or finishes an interrupted deletion. Waits for `yonder exec` programs in the
    /// directory to exit first, because they could otherwise write into a later sync reusing the same name.
    pub fn delete(&self, key: &SyncKey) -> io::Result<Deletion> {
        if !self.has(key)? {
            return Ok(Deletion::Done {
                had_directory: false,
            });
        }

        // Marking the record `Deleting` stops new `yonder exec` programs from starting in this directory.
        let recorded = self.write(key, RecordState::Deleting);

        let Some(_lock) = ProgramLock::take(&self.private, &key.id, PROGRAM_TIME_LIMIT)? else {
            return Ok(Deletion::ProgramRuns);
        };

        staging::remove(&self.private, &key.id)?;
        match recorded {
            // Deletion must work on a full disk so users can free space. Removing the index instead of
            // writing `Deleting` still leaves the sync unusable if interrupted, forcing deletion to be
            // retried.
            Err(error) if is_disk_full(&error) => index::remove(&self.private, &key.id)?,
            recorded => recorded?,
        }

        let had_directory = tree::remove(&self.root, key.name.as_ref())?;
        // Flush the deletion before removing the record so a power cut cannot resurrect the directory
        // without its record and make it look unowned.
        flush_directory(&self.root)?;

        index::remove(&self.private, &key.id)?;
        program_lock::remove(&self.private, &key.id)?;
        self.remove(&key.name)?;

        Ok(Deletion::Done { had_directory })
    }

    /// Opens a sync's index and staging directory, emptying any leftover staged files first.
    pub fn open_sync(&self, key: &SyncKey) -> Result<OpenSync, IndexError> {
        self.require(key)?;
        self.empty_staging(&key.id)?;

        Ok(OpenSync {
            key: key.clone(),
            staging: Staging::open(&self.private, &key.id)?,
            index: ServerIndex::open(&self.private, &key.id)?,
            incoming: LargeFile::None,
            file_number: 0,
            finished: FinishedFiles::default(),
            turn: None,
            confirmed: Vec::new(),
        })
    }

    /// Returns whether `sync` still matches `key` and its index file is still in place.
    pub fn is_current(&self, sync: &OpenSync, key: &SyncKey) -> bool {
        sync.key == *key && sync.index.is_in_place(&self.private)
    }

    /// Opens a sync's directory. The caller must already have verified the sync exists.
    pub fn directory(&self, key: &SyncKey, steps: &Arc<Steps>) -> io::Result<SyncDirectory> {
        SyncDirectory::open(&self.root, &key.name, Arc::clone(steps))
    }

    /// Opens a sync's directory after verifying with [`require`](Self::require) that the sync exists.
    pub fn existing_directory(
        &self,
        key: &SyncKey,
        steps: &Arc<Steps>,
    ) -> io::Result<SyncDirectory> {
        self.require(key)?;
        self.directory(key, steps)
    }

    /// Fails unless the server has a created sync with `key` (in [`RecordState::Created`]).
    fn require(&self, key: &SyncKey) -> io::Result<()> {
        match self.read(&key.name)? {
            Some(record) if record.id == key.id && record.state == RecordState::Created => Ok(()),
            _ => Err(io::Error::other("the server does not have this sync")),
        }
    }

    /// Opens a sync's directory for a `yonder exec` program if the data root belongs to `client` and the
    /// sync exists. The server cannot delete the directory while the returned [`ProgramLock`] is held.
    ///
    /// Safe to call without the data root lock because [`write()`] replaces record files atomically.
    #[cfg(has_server)]
    pub fn open_for_program(
        &self,
        client: &Id,
        key: &SyncKey,
    ) -> io::Result<(SyncDirectory, ProgramLock)> {
        if self.client()?.as_ref() != Some(client) {
            return Err(io::Error::other("the data root belongs to another client"));
        }

        // Check before taking the program lock so we do not create a lock file for a nonexistent sync.
        self.require(key)?;
        let lock = self.share_program_lock(&key.id)?;

        // Recheck after taking the lock in case deletion started or finished before we acquired it.
        let directory = self.existing_directory(key, &Arc::default())?;
        Ok((directory, lock))
    }

    #[cfg(has_server)]
    pub fn share_program_lock(&self, id: &Id) -> io::Result<ProgramLock> {
        ProgramLock::share(&self.private, id)
    }

    /// Claims the data root for `client` if no client has claimed it yet.
    fn claim(&self, client: &Id) -> io::Result<()> {
        let _claiming = self.claiming.lock().unwrap();
        if self.client()?.is_none() {
            // Write the format first, so that no claimed data root lacks it after an interruption.
            write(&self.private, FORMAT_FILE, &FORMAT)?;
            write(&self.private, CLIENT_FILE, client)?;
        }
        Ok(())
    }

    /// Returns metadata for `name` in the data root without following symlinks, or `None` if missing.
    fn existing(&self, name: &SyncName) -> io::Result<Option<Metadata>> {
        match self.root.symlink_metadata(name) {
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
            metadata => metadata.map(Some),
        }
    }

    fn read(&self, name: &SyncName) -> io::Result<Option<Record>> {
        let advice = format!(
            "Move or delete the directory `{name}` beside `.yonder` manually, then delete that \
             file"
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

/// Reads and parses a JSON file in `.yonder`, returning `None` if missing. `advice` is appended to
/// the error message if the file is damaged.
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

/// Atomically writes `value` as JSON to `file` in `directory` and flushes it to disk.
fn write(directory: &Dir, file: &str, value: &impl Serialize) -> io::Result<()> {
    let new = format!("{file}.new");
    let write_new = || {
        let mut content = directory.create(&new)?;
        content.write_all(&serde_json::to_vec(value)?)?;
        content.sync_all()
    };

    if let Err(error) = write_new() {
        // Remove the temporary file on error so a full disk does not leave it behind permanently.
        let _ = directory.remove_file(&new);
        return Err(error);
    }

    directory.rename(&new, directory, file)?;
    flush_directory(directory)
}
