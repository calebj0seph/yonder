//! Building a flush plan from a local scan and the server's index.

use std::{
    collections::{BTreeMap, BTreeSet, HashMap, HashSet},
    io,
};

use super::outgoing::Unread;
use crate::{
    protocol::{change::Removal, message::SyncKey},
    sync::{
        compare::{Differences, compare},
        index::{ContentId, Entry, Index},
        path::{WirePath, fold},
        scan::Scan,
        source::Stat,
    },
};

#[cfg(test)]
mod tests;

#[derive(Debug, Default)]
pub struct Plan {
    /// In descending order of the paths.
    pub removals: Vec<Removal>,

    /// In ascending order of the paths.
    pub puts: Vec<PlannedPut>,

    /// Paths whose entries the server keeps unchanged, because the client's state at or beneath them is
    /// unknown.
    pub kept: Vec<WirePath>,

    /// Paths that [`hold_removals`](Self::hold_removals) leaves as they are on the server.
    pub held: Vec<WirePath>,

    /// Unread paths found while planning and their reasons, in addition to those recorded by the scan.
    pub unread: Vec<(WirePath, Unread)>,

    /// Base sync on the server to copy files from, avoiding sending file content.
    pub base: Option<SyncKey>,

    /// When the scan started, in nanoseconds since 1970.
    pub scan_started: i128,

    /// Whether the server gets all blocks of a large file, even those that its own version has.
    pub sends_whole_files: bool,

    /// Whether the server puts each large file into place before the next one starts.
    pub sends_files_alone: bool,
}

#[derive(Debug, PartialEq, Eq)]
pub struct PlannedPut {
    pub path: WirePath,
    pub entry: Entry,

    /// Whether the server already has a file or symlink at `path`. Any directory at `path` is removed
    /// first.
    pub replaces_file: bool,

    /// Whether the server already has the file's content at `path`, so only its executable bit differs.
    pub has_content: bool,

    /// Content of the file that the server has at `path` according to its index, or `None` if we don't know
    /// it for sure.
    pub server_content: Option<ContentId>,

    /// File metadata recorded by the scan for a large file that is sent individually.
    pub seen: Option<Stat>,

    /// Another path on the server that already holds this file's content, avoiding sending it again.
    pub copied_from: Option<CopySource>,
}

/// An existing file on the server that supplies content for another path.
#[derive(Debug, PartialEq, Eq)]
pub struct CopySource {
    pub path: WirePath,
    /// Whether the source file is scheduled for deletion and no later copy needs it.
    pub is_last_use: bool,
}

/// Looks up entries in the client's synced directory while a plan is built.
pub trait Client {
    /// Returns `Some(true)` if `path` is a directory, `Some(false)` if something else has this exact name,
    /// or `None` if nothing does. The parent directory of `path` exists. Fails if the lookup cannot tell,
    /// which never means that the entry is gone.
    fn find(&self, path: &WirePath) -> io::Result<Option<bool>>;
}

impl Plan {
    /// Builds a flush plan. `drifted` holds paths that differ, or might differ, from the server's index.
    pub fn new(
        scan: &Scan,
        server: &Index,
        drifted: &BTreeSet<WirePath>,
        client: &impl Client,
    ) -> Self {
        let differences = compare(&scan.index, server, |path, entry| scan.absence(path, entry));
        let is_directory =
            |index: &Index, path: &WirePath| index.get(path) == Some(&Entry::Directory);

        // An entry can appear after the scan, or the scan can have missed it, so leave it for another scan
        // instead of removing it.
        let mut unread = find_missed(scan, &differences, client);

        let mut other_kind = Vec::new();
        for path in &differences.change {
            if is_directory(&scan.index, path) == is_directory(server, path) {
                continue;
            }

            match client.find(path) {
                // What the server has can be back since the scan, so leave it for another scan.
                Ok(Some(is_directory_now)) if is_directory_now == is_directory(server, path) => {
                    unread.push((path.clone(), Unread::Changing));
                }
                Ok(_) => other_kind.push(path),
                Err(error) => unread.push((path.clone(), Unread::Unreadable(error.to_string()))),
            }
        }

        let unread_paths: HashSet<_> = unread.iter().map(|(path, _)| path.as_str()).collect();
        let is_unread = |path: &WirePath| {
            !unread_paths.is_empty() && path.with_parents().any(|part| unread_paths.contains(part))
        };

        let mut removals = BTreeMap::new();
        for path in differences.remove.iter().chain(other_kind) {
            removals.insert(path, Removal::Remove(path.clone()));
        }
        for path in &differences.forget {
            removals.insert(path, Removal::Forget(path.clone()));
        }

        // A directory cannot be removed while anything inside it stays.
        let holds_unread: HashSet<_> = unread
            .iter()
            .filter_map(|(path, _)| path.parent())
            .flat_map(|parent| parent.with_parents().map(str::to_owned).collect::<Vec<_>>())
            .collect();

        let stays = |path: &WirePath| {
            is_unread(path) || removals.contains_key(path) && holds_unread.contains(path.as_str())
        };

        let mut kept = differences.keep;
        kept.extend(server.keys().filter(|path| stays(path)).cloned());
        removals.retain(|path, _| !is_unread(path) && !holds_unread.contains(path.as_str()));

        let mut put_paths: BTreeSet<_> = differences.create.iter().collect();
        put_paths.extend(&differences.change);
        put_paths.extend(drifted.iter().filter(|path| scan.index.contains_key(path)));

        let mut puts: Vec<_> = put_paths
            .into_iter()
            .filter(|path| !is_unread(path))
            .map(|path| {
                let entry = scan.index[path];
                let server_entry = server.get(path);
                PlannedPut {
                    path: path.clone(),
                    entry,
                    replaces_file: server_entry.is_some_and(|known| *known != Entry::Directory),
                    has_content: !drifted.contains(path)
                        && server_entry.is_some_and(|known| known.has_content_of(&entry)),
                    server_content: match server_entry {
                        Some(Entry::File { content, .. }) if !drifted.contains(path) => {
                            Some(*content)
                        }
                        _ => None,
                    },
                    seen: scan.large.get(path).copied(),
                    copied_from: None,
                }
            })
            .collect();
        find_copies(&mut puts, &removals, server, drifted);

        Self {
            puts,
            removals: removals.into_values().rev().collect(),
            kept,
            held: Vec::new(),
            unread,
            base: None,
            scan_started: scan.started,
            sends_whole_files: false,
            sends_files_alone: false,
        }
    }

    /// Forgets a path instead of deleting its file if the server's index has the same path in other capitals
    /// and keeps that one. On a server that ignores capitals, both lead to one file. The index gets both when a
    /// scan misses `x` and the flush sends a new `X`.
    pub fn keep_shared_files(&mut self, server: &Index) {
        if self.removals.is_empty() {
            return;
        }

        let deleted: HashSet<_> = self
            .removals
            .iter()
            .filter(|removal| matches!(removal, Removal::Remove(_)))
            .map(Removal::path)
            .collect();
        let staying: HashSet<_> = server
            .keys()
            .filter(|path| !deleted.contains(path))
            .map(|path| fold(path.as_str()))
            .collect();
        let is_shared = |path: &WirePath| staying.contains(&fold(path.as_str()));

        for removal in &mut self.removals {
            if is_shared(removal.path()) {
                *removal = Removal::Forget(removal.path().clone());
            }
        }

        let sources = self
            .puts
            .iter_mut()
            .filter_map(|put| put.copied_from.as_mut());
        for source in sources {
            source.is_last_use &= !is_shared(&source.path);
        }
    }

    /// Leaves all deletions for a later flush, and everything that has to wait for them.
    ///
    /// A put waits if something that is to be deleted is still at its path or in the place of a parent. The
    /// server cannot forget a directory while something inside it still has to be deleted.
    pub fn hold_removals(&mut self) {
        let deleted: HashSet<_> = self
            .removals
            .iter()
            .filter(|removal| matches!(removal, Removal::Remove(_)))
            .flat_map(|removal| removal.path().with_parents().map(str::to_owned))
            .collect();
        let (removals, forgotten): (Vec<_>, Vec<_>) = std::mem::take(&mut self.removals)
            .into_iter()
            .partition(|removal| deleted.contains(removal.path().as_str()));
        let paths: HashSet<_> = removals
            .iter()
            .map(|removal| fold(removal.path().as_str()))
            .collect();

        let (held, mut puts): (Vec<_>, Vec<_>) =
            std::mem::take(&mut self.puts).into_iter().partition(|put| {
                let mut parts = put.path.with_parents();
                parts.any(|part| paths.contains(&fold(part)))
            });
        for source in puts.iter_mut().filter_map(|put| put.copied_from.as_mut()) {
            source.is_last_use = false;
        }

        self.puts = puts;
        self.removals = forgotten;
        self.held = held.into_iter().map(|put| put.path).collect();
        self.held
            .extend(removals.iter().map(|removal| removal.path().clone()));
    }

    pub fn is_empty(&self) -> bool {
        self.removals.is_empty() && self.puts.is_empty()
    }
}

/// Finds files whose content the server already holds at another path, so the server can copy them
/// locally instead of receiving them again.
///
/// The server copies these files before applying removals, so a file is sent normally if its path or an
/// ancestor matches a path in `removals`, including when the server's file system could treat their names
/// as the same.
fn find_copies(
    puts: &mut [PlannedPut],
    removals: &BTreeMap<&WirePath, Removal>,
    server: &Index,
    drifted: &BTreeSet<WirePath>,
) {
    let empty = ContentId::of(b"");
    let wanted_content = |put: &PlannedPut| match put.entry {
        Entry::File { content, .. } if !put.has_content && content != empty => Some(content),
        _ => None,
    };
    let wanted: HashSet<_> = puts.iter().filter_map(wanted_content).collect();
    if wanted.is_empty() {
        return;
    }

    let mut sources = HashMap::new();
    for (path, entry) in server {
        if let Entry::File { content, .. } = entry
            && wanted.contains(content)
            && !drifted.contains(path)
        {
            sources.insert(*content, path);
        }
    }
    if sources.is_empty() {
        return;
    }

    let removed: HashSet<_> = removals.keys().map(|path| fold(path.as_str())).collect();

    let mut used = HashSet::new();
    // Iterate in reverse so the first time we see a source is its last use in forward order.
    for put in puts.iter_mut().rev() {
        if let Some(content) = wanted_content(put)
            && let Some(&path) = sources.get(&content)
            && !put
                .path
                .with_parents()
                .any(|part| removed.contains(&fold(part)))
        {
            let has_to_go = matches!(removals.get(path), Some(Removal::Remove(_)));
            put.copied_from = Some(CopySource {
                path: path.clone(),
                is_last_use: has_to_go && used.insert(path),
            });
        }
    }
}

/// Returns the entries that a plan would remove although they exist in the local directory and the scan does
/// not leave them out, or although we cannot tell whether they exist. Skips an entry whose parent is not a
/// directory in the scan.
fn find_missed(
    scan: &Scan,
    differences: &Differences,
    client: &impl Client,
) -> Vec<(WirePath, Unread)> {
    let is_in_directory = |path: &WirePath| {
        path.parent()
            .is_none_or(|parent| scan.index.get(&parent) == Some(&Entry::Directory))
    };
    let reason_to_keep = |path: &WirePath| match client.find(path) {
        Ok(None) => None,
        Ok(Some(is_directory)) => {
            (!scan.leaves_out(path, is_directory)).then_some(Unread::Changing)
        }
        Err(error) => Some(Unread::Unreadable(error.to_string())),
    };

    differences
        .remove
        .iter()
        .filter(|path| is_in_directory(path))
        .filter_map(|path| Some((path.clone(), reason_to_keep(path)?)))
        .collect()
}
