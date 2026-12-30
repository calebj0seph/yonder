//! Copying untracked entries from a base sync into a new sync.
//!
//! The copy is built inside the new sync's staging directory and moved into place atomically at the end.
//! The first flush runs afterwards, so every file that differs from the base has a newer modification
//! time than every copied file, and programs that compare timestamps notice the change.
//!
//! A "unit" is the topmost path at or below which the base sync's index has no entries. Each unit is
//! copied whole (apart from skipped descendants), as it was when the copy started, or not at all.

use std::{
    collections::BTreeSet,
    ffi::OsString,
    io::{self, Read},
    mem::replace,
    thread::sleep,
    time::{Duration, SystemTime},
};

use cap_std::fs::Dir;

use super::{
    index::{IndexError, ServerIndex},
    staging::Staging,
    system::{self, Kind, Status, is_disk_full, open_directory},
    tree,
};
#[cfg(test)]
use crate::test_moments::{self, Moment};
use crate::{
    protocol::change::MAX_PATHS_LENGTH,
    sync::{
        path::WirePath,
        scan::{LeftOut, Reason},
    },
};

/// Staging file holding the paths Yonder recorded in the base sync. Its modification time marks the
/// start of the copy on the file system's clock.
const LIST: &str = "list";

/// Staging subdirectory in which the untracked copy is built.
pub const COPY: &str = "copy";

/// Maximum path depth copied from the base. Each level uses stack space and keeps two directory handles
/// open.
const MAX_DEPTH: usize = 100;

/// Maximum number of left-out units reported in a reply, also capped to [`MAX_PATHS_LENGTH`] bytes of
/// paths and messages.
const MAX_LEFT_OUT: usize = 100;

/// Reason a unit could not be copied.
enum Obstacle {
    LeftOut(LeftOut),
    Failed(io::Error),
}

impl From<LeftOut> for Obstacle {
    fn from(left_out: LeftOut) -> Self {
        Self::LeftOut(left_out)
    }
}

impl From<io::Error> for Obstacle {
    fn from(error: io::Error) -> Self {
        Self::Failed(error)
    }
}

/// Writes the base sync's recorded paths into the new sync's `staging` directory for [`copy`].
pub fn write_list(index: &ServerIndex, staging: &Staging) -> Result<(), IndexError> {
    let list = postcard::to_stdvec(&index.all_paths()?).map_err(io::Error::other)?;
    Ok(staging.directory.write(LIST, list)?)
}

/// Copies untracked units from `base` into [`COPY`] and returns the units that were left out.
///
/// Waits until the second after the copy started before returning, for programs that only compare whole
/// seconds in modification times.
pub fn copy(staging: &Staging, base: &Dir, skipped: &[WirePath]) -> io::Result<Vec<LeftOut>> {
    let list = staging.directory.read(LIST)?;
    let start = system::status(&staging.directory, LIST)?.ok_or(io::ErrorKind::NotFound)?;
    staging.directory.remove_file(LIST)?;

    // Remove any leftover copy that a full disk prevented an earlier connection from deleting.
    tree::remove(&staging.directory, COPY.as_ref())?;
    staging.directory.create_dir(COPY)?;

    let mut copy = Copy {
        staging,
        placed: postcard::from_bytes(&list).map_err(io::Error::other)?,
        start: start.modified,
        mount: system::mount_of(base)?,
        skipped: skipped.iter().cloned().map(WirePath::into_string).collect(),
        target: open_directory(&staging.directory, COPY)?,
        left_out: Vec::new(),
    };

    copy.enter(base, "").map_err(|obstacle| match obstacle {
        Obstacle::Failed(error) => error,
        Obstacle::LeftOut(cause) => io::Error::other(format!("the base {}", cause.message)),
    })?;

    wait_for_next_second(start.modified);

    let (count, mut length) = (copy.left_out.len(), 0);
    copy.left_out.truncate(MAX_LEFT_OUT);
    copy.left_out.retain(|one| {
        length += one.path.len() + one.message.len();
        length < MAX_PATHS_LENGTH
    });

    if copy.left_out.len() < count {
        let message = "more paths were left out than this list can hold";
        let cut = left_out(".", Reason::TooMany, message);
        copy.left_out.insert(0, cut);
    }

    Ok(copy.left_out)
}

/// Moves [`COPY`] into place as the new sync's directory, replacing the empty placeholder. If something
/// has already been written to the new directory, leaves it untouched and returns the reason nothing was
/// copied.
pub fn put_in_place(staging: &Staging, root: &Dir, name: &str) -> Option<Vec<LeftOut>> {
    // On Windows (where only tests run a server), `rename` does not replace an empty directory.
    #[cfg(not(has_server))]
    let _ = root.remove_dir(name);

    let error = staging.directory.rename(COPY, root, name).err()?;
    let message = format!("nothing was copied because the new directory changed ({error})");
    Some(vec![left_out(".", Reason::Changing, &message)])
}

fn wait_for_next_second(start: i128) {
    const SECOND: i128 = 1_000_000_000;

    let now = SystemTime::now().duration_since(SystemTime::UNIX_EPOCH);
    let now = now.map_or(0, |now| now.as_nanos().cast_signed());
    let rest = (start / SECOND + 1) * SECOND - now;

    // Clamp in case the system clock was set backwards.
    sleep(Duration::from_nanos(rest.clamp(0, SECOND) as u64));
}

struct Copy<'a> {
    staging: &'a Staging,
    placed: BTreeSet<String>,
    /// Copy start time in nanoseconds since 1970.
    start: i128,
    mount: u64,
    skipped: BTreeSet<String>,
    target: Dir,
    left_out: Vec<LeftOut>,
}

impl Copy<'_> {
    /// Walks a directory containing Yonder-owned entries and copies each untracked unit inside it.
    fn enter(&mut self, from: &Dir, path: &str) -> Result<(), Obstacle> {
        for name in self.names(from, path)? {
            let path = match &name {
                Ok(name) => join(path, name),
                Err(cause) => cause.path.clone(),
            };

            let name = name.map_err(Obstacle::from);
            match name.and_then(|name| self.visit(from, &name, &path)) {
                Err(Obstacle::LeftOut(cause)) => self.left_out.push(LeftOut {
                    message: format!("`{}` {}", cause.path, cause.message),
                    path,
                    ..cause
                }),
                visited => visited?,
            }
        }
        Ok(())
    }

    /// Lists the entry names in `from`. A recorded or skipped path can differ in spelling from the name on
    /// disk (for example on macOS, where an existing directory keeps its capitalisation), so we also record
    /// any matching on-disk spelling in `placed` or `skipped`.
    fn names(&mut self, from: &Dir, path: &str) -> Result<Names, LeftOut> {
        let names = names(from, path)?;

        let id = |name: &str| {
            let found = system::status(from, name).map_err(|error| unread(path, &error))?;
            Ok(found.map(|found| (found.mount, found.inode)))
        };

        let start = join(path, "");
        for paths in [&mut self.placed, &mut self.skipped] {
            let below = paths.range(start.clone()..);
            let below = below.map_while(|other| other.strip_prefix(&*start)?.split('/').next());
            let (mut unlisted, mut previous) = (Vec::new(), "");
            for name in below {
                if replace(&mut previous, name) != name
                    && !names.contains(&Ok(name.to_owned()))
                    && let id @ Some(_) = id(name)?
                {
                    unlisted.push((join(path, name), id));
                }
            }

            let mut new = Vec::new();
            for name in names.iter().flatten().filter(|_| !unlisted.is_empty()) {
                let id = id(name)?;

                // Match every hard link sharing the same inode, because we cannot tell which link
                // is the recorded or skipped entry.
                for (old, _) in unlisted.iter().filter(|(_, other)| *other == id) {
                    let below = paths.range(old.clone()..);
                    let rests = below.map_while(|other| other.strip_prefix(&**old));
                    let rests = rests.filter(|rest| rest.is_empty() || rest.starts_with('/'));
                    new.extend(rests.map(|rest| join(path, name) + rest));
                }
            }

            paths.extend(new);
        }

        Ok(names)
    }

    fn visit(&mut self, from: &Dir, name: &str, path: &str) -> Result<(), Obstacle> {
        if self.skipped.contains(path) {
            return Ok(());
        }

        let below = format!("{path}/");
        let mut others = self.placed.range(below.clone()..);
        let has_ours = others.next().is_some_and(|other| other.starts_with(&below));
        if !has_ours && !self.placed.contains(path) {
            return self.copy_unit(from, name, path);
        }

        // Skip Yonder-owned files and symlinks here because the first flush transfers them.
        if self.look(from, name, path)?.kind == Kind::Directory {
            self.enter(&self.open(from, name, path)?, path)?;
        }

        Ok(())
    }

    fn copy_unit(&mut self, from: &Dir, name: &str, path: &str) -> Result<(), Obstacle> {
        let way = path.rsplit_once('/').map_or(".", |(way, _)| way);
        self.target.create_dir_all(way)?;
        let to = self.target.open_dir(way)?;

        let copied = self.copy(from, name, &to, path);
        #[cfg(test)]
        test_moments::reach(self.staging.id.as_ref(), Moment::Between);

        let copied = copied.and_then(|()| Ok(self.check(from, name, path)?));
        if copied.is_err() {
            tree::remove(&to, name.as_ref())?;
        }

        copied
    }

    fn copy(&mut self, from: &Dir, name: &str, to: &Dir, path: &str) -> Result<(), Obstacle> {
        match self.look(from, name, path)?.kind {
            Kind::File => self.copy_file(from, name, to, path),
            Kind::Symlink => {
                let text = system::read_link(from, name).map_err(|error| unread(path, &error))?;
                Ok(system::create_symlink(&text, to, name)?)
            }

            Kind::Directory => {
                let from = self.open(from, name, path)?;
                let mut is_complete = true;
                to.create_dir(name)?;
                let to = open_directory(to, name)?;

                for name in self.names(&from, path)? {
                    let name = name?;
                    let path = join(path, &name);
                    if self.skipped.contains(&path) {
                        is_complete = false;
                    } else {
                        self.copy(&from, &name, &to, &path)?;
                    }
                }

                // When entries were skipped, do not preserve the directory's old modification time,
                // or a program caching whole-directory results would mistake them for current.
                let (from, to) = (from.into_std_file(), to.into_std_file());
                Ok(system::copy_attributes(&from, &to, is_complete)?)
            }

            Kind::Special => {
                let message = "is a socket, a named pipe or a device";
                Err(left_out(path, Reason::SpecialFile, message).into())
            }
        }
    }

    fn copy_file(&self, from: &Dir, name: &str, to: &Dir, path: &str) -> Result<(), Obstacle> {
        let original = system::open_file(from, name).map_err(|error| unread(path, &error))?;
        let found = system::status_of_open(&original).map_err(|error| unread(path, &error))?;
        self.check_mount(found.mount, path)?;
        self.staging.check_room(found.size)?;

        let mut new = system::create_file(to, name)?;
        // Cap the copy at the initial size because another program could keep appending indefinitely.
        let copied = io::copy(&mut (&original).take(found.size), &mut new);
        copied.map_err(|error| match is_disk_full(&error) {
            true => Obstacle::Failed(error),
            false => unread(path, &error).into(),
        })?;

        Ok(system::copy_attributes(&original, &new, true)?)
    }

    fn look(&self, from: &Dir, name: &str, path: &str) -> Result<Status, LeftOut> {
        if path.split('/').count() > MAX_DEPTH {
            return Err(left_out(path, Reason::TooDeep, "is nested too deeply"));
        }

        let found = system::status(from, name).map_err(|error| unread(path, &error))?;
        found.ok_or_else(|| changed(path))
    }

    /// Rejects entries on another mount, checking the open handle because a mount can appear at a path
    /// at any time.
    fn check_mount(&self, mount: u64, path: &str) -> Result<(), LeftOut> {
        if mount != self.mount {
            return Err(left_out(path, Reason::Mounted, "is on another file system"));
        }

        Ok(())
    }

    fn open(&self, from: &Dir, name: &str, path: &str) -> Result<Dir, LeftOut> {
        let unread = |error| unread(path, &error);
        let directory = open_directory(from, name).map_err(unread)?;
        self.check_mount(system::mount_of(&directory).map_err(unread)?, path)?;
        Ok(directory)
    }

    /// Checks a unit, ignoring skipped paths, and fails on the first entry whose change or modification time
    /// is at or after `self.start`. No program can set the change time, so earlier change times prove the
    /// copied entries stayed unchanged, and a future modification time could be newer than the first flush.
    fn check(&mut self, from: &Dir, name: &str, path: &str) -> Result<(), LeftOut> {
        if self.skipped.contains(path) {
            return Ok(());
        }

        let found = self.look(from, name, path)?;

        // Check children before the directory itself so we report the specific changed entry.
        if found.kind == Kind::Directory {
            let directory = self.open(from, name, path)?;
            for name in self.names(&directory, path)? {
                let name = name?;
                self.check(&directory, &name, &join(path, &name))?;
            }
        }

        if found.changed >= self.start {
            return Err(changed(path));
        }
        if found.modified >= self.start {
            return Err(left_out(
                path,
                Reason::Changing,
                "has a modification time in the future",
            ));
        }

        Ok(())
    }
}

type Names = BTreeSet<Result<String, LeftOut>>;

/// Lists the entry names in `directory` in sorted order, returning a `LeftOut` error for any name that
/// is not valid Unicode.
fn names(directory: &Dir, path: &str) -> Result<Names, LeftOut> {
    let invalid = |name: OsString| {
        let path = join(path, &name.to_string_lossy());
        left_out(&path, Reason::UnsupportedName, "is not valid Unicode")
    };

    let names = directory.entries().and_then(|entries| {
        let names = entries.map(|entry| Ok(entry?.file_name().into_string().map_err(invalid)));
        names.collect::<io::Result<_>>()
    });
    names.map_err(|error| unread(path, &error))
}

fn join(directory: &str, name: &str) -> String {
    if directory.is_empty() {
        name.to_owned()
    } else {
        format!("{directory}/{name}")
    }
}

fn left_out(path: &str, reason: Reason, message: &str) -> LeftOut {
    LeftOut {
        path: path.to_owned(),
        reason,
        message: message.to_owned(),
    }
}

fn changed(path: &str) -> LeftOut {
    left_out(path, Reason::Changing, "changed during the copy")
}

fn unread(path: &str, error: &io::Error) -> LeftOut {
    match error.kind() {
        // The entry or an ancestor directory was removed or replaced since we listed it.
        io::ErrorKind::NotFound | io::ErrorKind::NotADirectory => changed(path),
        _ => left_out(
            path,
            Reason::Unreadable,
            &format!("cannot be read: {error}"),
        ),
    }
}
