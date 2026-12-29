//! The copy of what something else than Yonder made in the base of a new sync.
//!
//! The copy grows in the staging directory of the new sync, and becomes its directory in one step at the end. The
//! first flush comes after that, so every file that differs from the base is newer than every file of the copy, and
//! a program that compares times notices it.
//!
//! A unit is the topmost path at or below which the base's index has nothing. It comes whole, as it was when the
//! copy started, or not at all.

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

/// The file for the paths that Yonder put into the base. Its modification time is the start of the copy, on the
/// clock of the file system.
const LIST: &str = "list";

/// The directory in which the copy grows.
pub const COPY: &str = "copy";

/// The most names in a path of the copy. Each level takes up a part of the stack, and keeps two directories open.
const MAX_DEPTH: usize = 100;

/// The most units that a reply names. Their paths and messages have [`MAX_PATHS_LENGTH`] bytes at most.
const MAX_LEFT_OUT: usize = 100;

/// The reason that a unit does not come.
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

/// Notes what Yonder put into a base, for [`copy`]. `staging` is that of the new sync.
pub fn write_list(index: &ServerIndex, staging: &Staging) -> Result<(), IndexError> {
    let list = postcard::to_stdvec(&index.all_paths()?).map_err(io::Error::other)?;
    Ok(staging.directory.write(LIST, list)?)
}

/// Copies the units of `base` into [`COPY`], and returns those that stay behind.
///
/// This ends after the second in which the copy started, for programs that compare only whole seconds.
pub fn copy(staging: &Staging, base: &Dir, skipped: &[WirePath]) -> io::Result<Vec<LeftOut>> {
    let list = staging.directory.read(LIST)?;
    let start = system::status(&staging.directory, LIST)?.ok_or(io::ErrorKind::NotFound)?;
    staging.directory.remove_file(LIST)?;
    // A full disk can have kept an earlier connection from deleting its copy.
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
        let message = "more paths stay behind than this list has room for";
        let cut = left_out(".", Reason::TooMany, message);
        copy.left_out.insert(0, cut);
    }
    Ok(copy.left_out)
}

/// Puts the copy in the place of the empty directory of the new sync. If something has come into that, it stays, and
/// this returns why there is no copy.
pub fn put_in_place(staging: &Staging, root: &Dir, name: &str) -> Option<Vec<LeftOut>> {
    // Windows, where only tests run a server, does not replace an empty directory.
    #[cfg(not(has_server))]
    let _ = root.remove_dir(name);
    let error = staging.directory.rename(COPY, root, name).err()?;
    let message = format!("nothing was copied, because the new directory has changed ({error})");
    Some(vec![left_out(".", Reason::Changing, &message)])
}

fn wait_for_next_second(start: i128) {
    const SECOND: i128 = 1_000_000_000;
    let now = SystemTime::now().duration_since(SystemTime::UNIX_EPOCH);
    let now = now.map_or(0, |now| now.as_nanos().cast_signed());
    let rest = (start / SECOND + 1) * SECOND - now;
    // The clock can have been set back.
    sleep(Duration::from_nanos(rest.clamp(0, SECOND) as u64));
}

struct Copy<'a> {
    staging: &'a Staging,
    placed: BTreeSet<String>,
    /// In nanoseconds since 1970.
    start: i128,
    mount: u64,
    skipped: BTreeSet<String>,
    target: Dir,
    left_out: Vec<LeftOut>,
}

impl Copy<'_> {
    /// Copies the units in a directory that has something of Yonder.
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

    /// Returns the names in a directory. A path of Yonder or a skipped one can have another spelling than the disk, for
    /// example on macOS, where a directory keeps its capitalisation. We then add the path in the spelling of the disk.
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
                // Each hard link to a file of Yonder counts, because nothing says which one is the file.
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
        // The first flush brings a file of Yonder.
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
                // With the old time, a program would take its result about the whole directory for current.
                let (from, to) = (from.into_std_file(), to.into_std_file());
                Ok(system::copy_attributes(&from, &to, is_complete)?)
            }
            Kind::Special => {
                let message = "is a socket, a pipe or a device";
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
        // A program can write to the file for ever.
        let copied = io::copy(&mut (&original).take(found.size), &mut new);
        copied.map_err(|error| match is_disk_full(&error) {
            true => Obstacle::Failed(error),
            false => unread(path, &error).into(),
        })?;
        Ok(system::copy_attributes(&original, &new, true)?)
    }

    fn look(&self, from: &Dir, name: &str, path: &str) -> Result<Status, LeftOut> {
        if path.split('/').count() > MAX_DEPTH {
            return Err(left_out(path, Reason::TooDeep, "is too deep"));
        }
        let found = system::status(from, name).map_err(|error| unread(path, &error))?;
        found.ok_or_else(|| changed(path))
    }

    /// Checks the mount of what is open, because something can be mounted at a name at any time.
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

    /// Fails with what has changed in a unit since the start. No program can set the change time, so a unit in
    /// which none is later was the same all the time. A time in the future counts too, because it would be newer
    /// than those of the first flush.
    fn check(&mut self, from: &Dir, name: &str, path: &str) -> Result<(), LeftOut> {
        if self.skipped.contains(path) {
            return Ok(());
        }
        let found = self.look(from, name, path)?;
        // What has changed in a directory says more than the directory.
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
            return Err(left_out(path, Reason::Changing, "has a time in the future"));
        }
        Ok(())
    }
}

type Names = BTreeSet<Result<String, LeftOut>>;

/// Returns the names in a directory in their order, and an error for each one that no path of Yonder can have.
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
        // Something has taken it away since we saw it.
        io::ErrorKind::NotFound | io::ErrorKind::NotADirectory => changed(path),
        _ => left_out(
            path,
            Reason::Unreadable,
            &format!("cannot be read: {error}"),
        ),
    }
}
