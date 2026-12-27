//! The comparison of a sync's files and directories on the client with those on a server.

use std::collections::HashSet;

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
    /// directory is in [`remove`](Self::remove) or [`keep`](Self::keep).
    pub change: Vec<WirePath>,
    pub remove: Vec<WirePath>,
    /// Paths that only the server has and that stay there, because Yonder does not sync them any more
    /// or cannot tell whether the client still has them. The directories that hold them stay too.
    pub keep: Vec<WirePath>,
}

/// Compares two indexes. `is_left_alone` says whether the client's index can lack a path for another
/// reason than that the path is gone.
pub fn compare(
    client: &Index,
    server: &Index,
    is_left_alone: impl Fn(&WirePath, &Entry) -> bool,
) -> Differences {
    let mut differences = Differences::default();
    for (path, entry) in client {
        match server.get(path) {
            None => differences.create.push(path.clone()),
            Some(old) if old != entry => differences.change.push(path.clone()),
            Some(_) => {}
        }
    }
    let mut occupied = HashSet::new();
    // From the end, what is in a directory comes before the directory.
    for (path, entry) in server.iter().rev() {
        if client.contains_key(path) {
            continue;
        }
        if is_left_alone(path, entry) || occupied.contains(path.as_str()) {
            occupied.extend(path.with_parents());
            differences.keep.push(path.clone());
        } else {
            differences.remove.push(path.clone());
        }
    }
    differences.keep.reverse();
    differences.remove.reverse();
    differences
}
