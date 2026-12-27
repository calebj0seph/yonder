//! Opening the files of a synced directory, which other programs change at the same time.

use std::{
    fs::{self, File, Metadata},
    io::{self, ErrorKind},
    path::Path,
    time::{Duration, SystemTime},
};

use serde::{Deserialize, Serialize};

/// What shows without reading a file that its content is probably the same.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Stat {
    pub size: u64,
    /// The modification time in nanoseconds since 1970.
    pub modified: i128,
}

impl Stat {
    pub fn of(metadata: &Metadata) -> io::Result<Self> {
        Ok(Self {
            size: metadata.len(),
            modified: nanoseconds(metadata.modified()?),
        })
    }
}

/// What is at the path of a file that we want to read.
pub enum Opened {
    File(File, Stat),
    /// Nothing is there.
    Gone,
    /// Something else is there now, such as a link, which we do not follow.
    OtherKind,
}

/// Opens a file for reading.
pub fn open(path: &Path) -> io::Result<Opened> {
    let mut options = File::options();
    options.read(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;

        use rustix::fs::OFlags;

        // Without `NONBLOCK`, opening a named pipe waits for its other end.
        let flags = OFlags::NOFOLLOW | OFlags::NONBLOCK;
        options.custom_flags(flags.bits().cast_signed());
    }
    let opened = options.open(path).and_then(|file| {
        let metadata = file.metadata()?;
        if !metadata.is_file() {
            return Ok(Opened::OtherKind);
        }
        let stat = Stat::of(&metadata)?;
        Ok(Opened::File(file, stat))
    });
    match opened {
        // The error for something that is not a file differs between the systems.
        Err(error) => match fs::symlink_metadata(path) {
            Ok(metadata) if !metadata.is_file() => Ok(Opened::OtherKind),
            Err(error) if is_gone(&error) => Ok(Opened::Gone),
            _ => Err(error),
        },
        opened => opened,
    }
}

/// Whether an error says that nothing is at a path.
pub fn is_gone(error: &io::Error) -> bool {
    matches!(error.kind(), ErrorKind::NotFound | ErrorKind::NotADirectory)
}

/// Returns the time since 1970, which is negative for an earlier time.
pub fn nanoseconds(time: SystemTime) -> i128 {
    let nanoseconds = |duration: Duration| i128::try_from(duration.as_nanos()).unwrap_or(i128::MAX);
    match time.duration_since(SystemTime::UNIX_EPOCH) {
        Ok(after) => nanoseconds(after),
        Err(before) => -nanoseconds(before.duration()),
    }
}
