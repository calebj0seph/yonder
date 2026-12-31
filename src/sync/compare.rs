//! Comparing a sync's index on the client with a server's index.

use super::{
    index::{Entry, Index},
    path::WirePath,
};

#[cfg(test)]
mod tests;

/// Changes needed to make a server's index match the client's. Each list is in path order, where a
/// directory comes before its contents.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct Differences {
    pub create: Vec<WirePath>,

    /// Includes kind changes, such as a file replacing a directory or vice versa. Entries that were inside a
    /// replaced directory appear in one of the lists below.
    pub change: Vec<WirePath>,

    pub remove: Vec<WirePath>,

    /// Paths that stay on the server, which Yonder no longer syncs.
    pub forget: Vec<WirePath>,

    /// Paths where the server must keep its current entry, because we do not know what is on the client.
    /// Both sides cannot be equal until we do.
    pub keep: Vec<WirePath>,
}

/// Reason a path from the server's index is absent from the client's index.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Absence {
    /// The entry is gone, or something Yonder cannot sync has replaced it.
    Gone,
    /// The user wants Yonder to leave this path out.
    LeftOut,
    /// The path could not be read, so an entry can still exist there.
    Unread,
}

impl Differences {
    /// Adds a path that only the server's index has.
    fn add_absent(&mut self, path: &WirePath, absence: Absence) {
        let list = match absence {
            Absence::Gone => &mut self.remove,
            Absence::LeftOut => &mut self.forget,
            Absence::Unread => &mut self.keep,
        };
        list.push(path.clone());
    }
}

/// Compares `client` and `server`. `absence` reports why a path present in `server` is missing from
/// `client`.
pub fn compare(
    client: &Index,
    server: &Index,
    absence: impl Fn(&WirePath, &Entry) -> Absence,
) -> Differences {
    let mut differences = Differences::default();
    // Without changes, a flush compares an index with itself.
    if std::ptr::eq(client, server) {
        return differences;
    }

    // Both indexes are sorted, so walk through them side by side.
    let mut server = server.iter().peekable();
    for (path, entry) in client {
        while let Some((gone, old)) = server.next_if(|(other, _)| *other < path) {
            differences.add_absent(gone, absence(gone, old));
        }

        match server.next_if(|(other, _)| *other == path) {
            None => differences.create.push(path.clone()),
            Some((_, old)) if old != entry => differences.change.push(path.clone()),
            Some(_) => {}
        }
    }

    for (gone, old) in server {
        differences.add_absent(gone, absence(gone, old));
    }

    differences
}
