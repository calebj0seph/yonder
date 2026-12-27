//! The comparison of a sync's files and directories on the client with those on a server.

use super::{
    index::{Entry, Index},
    path::WirePath,
};

#[cfg(test)]
mod tests;

/// What makes a server's files and directories equal to the client's. Each list is in the order of the
/// paths, in which a directory comes before what is in it.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct Differences {
    pub create: Vec<WirePath>,
    /// Includes a file that is now a directory, and a directory that is now a file. What was in such a
    /// directory is in one of the lists below.
    pub change: Vec<WirePath>,
    pub remove: Vec<WirePath>,
    /// Paths that stay on the server, and that Yonder does not sync any more.
    pub forget: Vec<WirePath>,
    /// Paths about which the server must keep what it has, because we do not know what the client has.
    /// Both sides cannot be equal before we do.
    pub keep: Vec<WirePath>,
}

/// The reason that the client's index lacks a path.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Absence {
    /// It is gone, or something that Yonder cannot sync has taken its place.
    Gone,
    /// The user wants Yonder to leave it out.
    LeftOut,
    /// It could not be read, so it can be there.
    Unread,
}

/// Compares two indexes. `absence` says why the client's index lacks a path of the server's.
pub fn compare(
    client: &Index,
    server: &Index,
    absence: impl Fn(&WirePath, &Entry) -> Absence,
) -> Differences {
    let mut differences = Differences::default();
    for (path, entry) in client {
        match server.get(path) {
            None => differences.create.push(path.clone()),
            Some(old) if old != entry => differences.change.push(path.clone()),
            Some(_) => {}
        }
    }
    for (path, entry) in server {
        if client.contains_key(path) {
            continue;
        }
        let list = match absence(path, entry) {
            Absence::Gone => &mut differences.remove,
            Absence::LeftOut => &mut differences.forget,
            Absence::Unread => &mut differences.keep,
        };
        list.push(path.clone());
    }
    differences
}
