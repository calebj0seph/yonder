//! The daemon's log file.

use std::{
    fs::{self, File},
    io::{self, Write},
    panic,
    path::PathBuf,
    sync::Mutex,
};

use tracing_subscriber::fmt::writer::MakeWriterExt;

use super::directory::StateDirectory;

#[cfg(test)]
mod tests;

/// Size threshold at which the log rotates to a new file. The previous log stays as `.old`, so both files
/// together take roughly twice this.
const MAX_SIZE: u64 = 1024 * 1024;

/// Initialises logging to both the daemon log file and standard error (which is discarded when the daemon
/// runs in the background).
pub fn start(directory: &StateDirectory) -> io::Result<()> {
    let log = Mutex::new(LogFile::create(directory.log(), MAX_SIZE)?);
    tracing_subscriber::fmt()
        .with_ansi(false)
        .with_target(false)
        .with_writer(log.and(io::stderr))
        .init();

    panic::set_hook(Box::new(|panic| tracing::error!("{panic}")));
    Ok(())
}

/// Rotating log file that renames itself to `<name>.old` before a write would exceed `max_size`.
struct LogFile {
    path: PathBuf,
    file: File,
    size: u64,
    max_size: u64,
}

impl LogFile {
    /// Renames any existing log file to `<name>.old` and creates a fresh log file.
    fn create(path: PathBuf, max_size: u64) -> io::Result<Self> {
        match fs::rename(&path, path.with_added_extension("old")) {
            Err(error) if error.kind() != io::ErrorKind::NotFound => return Err(error),
            _ => {}
        }

        Ok(Self {
            file: File::create_new(&path)?,
            path,
            size: 0,
            max_size,
        })
    }
}

impl Write for LogFile {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if self.size + bytes.len() as u64 > self.max_size {
            *self = Self::create(self.path.clone(), self.max_size)?;
        }

        let written = self.file.write(bytes)?;
        self.size += written as u64;
        Ok(written)
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}
