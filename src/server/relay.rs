//! Relays, which carry a client's extra connections to the process that serves the client.
//!
//! The first `yonder serve` process of a client answers all its requests. Each extra connection starts a
//! relay, which is the same program. It copies bytes between its connection and two named pipes in
//! `.yonder/pipes`, and the first process opens the other ends when the client asks for it. `<name>.up` leads
//! to the first process, and `<name>.down` to the relay.
//!
//! All reads and writes of the pipes block a thread, because macOS doesn't tell a waiting process that the
//! other end of a named pipe has closed.

use std::{
    fs::File,
    io,
    sync::mpsc,
    thread,
    time::{Duration, Instant},
};

use cap_std::{ambient_authority, fs::Dir};
use rustix::{
    fs::{FileType, Mode, OFlags, fcntl_setfl, mknodat, openat},
    io::Errno,
};
use tokio::{
    io::{AsyncRead, AsyncWrite, AsyncWriteExt, BufReader, copy_buf},
    sync::OwnedSemaphorePermit,
    task::spawn_blocking,
    time::timeout,
};

use super::system;
use crate::{
    sync::id::Id,
    transport::{CONNECT_TIME_LIMIT, stream::Connection},
};

#[cfg(test)]
mod tests;

/// Subdirectory of `.yonder` with the named pipes that aren't open at both ends yet.
const DIRECTORY: &str = "pipes";

/// Maximum time that either process waits for the other to open an end.
pub const OPEN_TIME_LIMIT: Duration = Duration::from_secs(15);

/// Age after which nobody opens a pipe by its name any more.
const USE_TIME_LIMIT: Duration = Duration::from_secs(60);

// A relay waits for the client's hello and then for the first process.
const _: () =
    assert!(CONNECT_TIME_LIMIT.as_secs() + OPEN_TIME_LIMIT.as_secs() < USE_TIME_LIMIT.as_secs());

const RETRY_INTERVAL: Duration = Duration::from_millis(10);

const COPY_LENGTH: usize = 256 * 1024;

/// One process's ends of a relay's two pipes.
pub struct Ends {
    pub reader: File,
    pub writer: File,
}

impl Ends {
    pub fn into_connection(self) -> Connection {
        let [reader, writer] = [self.reader, self.writer].map(tokio::fs::File::from_std);
        Connection::new(Box::new(reader), Box::new(writer))
    }
}

/// Creates the pipes that this process needs if it becomes a relay, and returns their name. Call it before
/// the sandbox starts, because the sandbox forbids creating pipes.
pub fn create_pipes(root: &str) -> io::Result<Id> {
    // A process in the sandbox could have replaced a directory with a symlink. `Dir` follows none that leads
    // out of the root.
    let root = Dir::open_ambient_dir(root, ambient_authority())?;
    let path = format!(".yonder/{DIRECTORY}");
    root.create_dir_all(&path)?;
    let directory = root.open_dir(&path)?;
    // Another process can delete the same pipes at this moment. The next one deletes what is left.
    let _ = remove_old_pipes(&directory);

    let name = Id::random();
    for path in [up(&name), down(&name)] {
        mknodat(&directory, path, FileType::Fifo, Mode::RUSR | Mode::WUSR, 0)?;
    }
    Ok(name)
}

/// Deletes the pipes of processes that ended without becoming a relay.
fn remove_old_pipes(directory: &Dir) -> io::Result<()> {
    for entry in directory.entries()? {
        let entry = entry?;
        let created = entry.metadata()?.modified()?.into_std();
        if created.elapsed().is_ok_and(|age| age > USE_TIME_LIMIT) {
            entry.remove_file()?;
        }
    }
    Ok(())
}

/// Opens the first process's ends of a relay's pipes, waiting up to `limit` for each of the relay's ends.
/// `place` is the relay's place among the connections of the client, and comes back with the ends.
pub fn open_first_ends(
    private: &Dir,
    name: &Id,
    place: OwnedSemaphorePermit,
    limit: Duration,
) -> io::Result<(Ends, OwnedSemaphorePermit)> {
    let directory = private.open_dir(DIRECTORY)?;
    let deadline = Instant::now() + limit;

    // Without waiting, this open succeeds only once the relay is opening the other end.
    let flags = OFlags::WRONLY | OFlags::NONBLOCK | OFlags::NOFOLLOW | OFlags::CLOEXEC;
    let writer = loop {
        match openat(&directory, down(name), flags, Mode::empty()) {
            Err(Errno::NXIO) if Instant::now() < deadline => thread::sleep(RETRY_INTERVAL),
            opened => break opened?,
        }
    };
    fcntl_setfl(&writer, OFlags::empty())?;

    // The relay opens its end of this pipe next, but it can end before that. Nothing cancels this open, so
    // its thread can wait until the process ends. The thread keeps the place, because the number of places
    // then limits the number of such threads.
    let path = up(name);
    let (opened, reader) = mpsc::channel();
    thread::spawn(move || opened.send((directory.open(path), place)));
    let (reader, place) = reader
        .recv_timeout(limit)
        .map_err(|_| io::ErrorKind::TimedOut)?;

    let ends = Ends {
        reader: reader?.into_std(),
        writer: writer.into(),
    };
    Ok((ends, place))
}

/// Opens a relay's ends of its pipes, waiting for the first process, and deletes their names.
fn open_relay_ends(root: &str, name: &Id) -> io::Result<Ends> {
    let root = Dir::open_ambient_dir(root, ambient_authority())?;
    let directory = root.open_dir(format!(".yonder/{DIRECTORY}"))?;

    // Both processes open `down` first, because each open waits for the other process.
    let reader = directory.open(down(name))?.into_std();
    let writer = system::open_for_writing(&directory, &up(name))?;

    directory.remove_file(up(name))?;
    directory.remove_file(down(name))?;
    Ok(Ends { reader, writer })
}

/// Copies bytes between a connection and the first process until either ends. `read_ahead` holds the bytes of
/// the connection that have already been read.
pub async fn relay(
    connection: impl AsyncRead + Unpin,
    mut output: impl AsyncWrite + Unpin,
    read_ahead: &[u8],
    root: String,
    name: Id,
) -> io::Result<()> {
    // A thread that still waits at the limit ends with the process.
    let opening = spawn_blocking(move || open_relay_ends(&root, &name));
    let ends = timeout(OPEN_TIME_LIMIT, opening).await?;
    let Ends { reader, writer } = ends.expect("opening the pipes does not panic")?;

    let from_first = tokio::fs::File::from_std(reader);
    let mut to_first = tokio::fs::File::from_std(writer);
    to_first.write_all(read_ahead).await?;

    let mut connection = BufReader::with_capacity(COPY_LENGTH, connection);
    let mut from_first = BufReader::with_capacity(COPY_LENGTH, from_first);
    tokio::select! {
        copied = copy_buf(&mut connection, &mut to_first) => copied?,
        copied = copy_buf(&mut from_first, &mut output) => copied?,
    };
    Ok(())
}

fn up(name: &Id) -> String {
    format!("{}.up", name.as_str())
}

fn down(name: &Id) -> String {
    format!("{}.down", name.as_str())
}
