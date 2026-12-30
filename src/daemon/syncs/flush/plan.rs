//! What a flush has to send, from a scan and the index of the server.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};

use super::outgoing::Unread;
use crate::{
    protocol::{change::Removal, message::SyncKey},
    sync::{
        compare::{Differences, compare},
        ignore::compose,
        index::{Entry, Index},
        path::WirePath,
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
    /// Paths at which the server keeps what it has, because we do not know what the client has.
    pub kept: Vec<WirePath>,
    /// The reasons for that, apart from those that the scan has.
    pub unread: Vec<(WirePath, Unread)>,
    /// The sync from whose copy the server takes the files, so that no content of a file is sent.
    pub base: Option<SyncKey>,
}

#[derive(Debug, PartialEq, Eq)]
pub struct PlannedPut {
    pub path: WirePath,
    pub entry: Entry,
    /// Whether the server has a file or a link there. A directory is removed before the put.
    pub replaces_file: bool,
    /// Whether the server has the content of the file already, so that only the executable bit differs.
    pub has_content: bool,
    /// How the scan saw a file that is sent on its own.
    pub seen: Option<Stat>,
    /// Where the server has the content of such a file already, so that nobody has to send it.
    pub copied_from: Option<CopySource>,
}

/// A file from which the server copies another one.
#[derive(Debug, PartialEq, Eq)]
pub struct CopySource {
    pub path: WirePath,
    /// Whether the file has to go, and no later copy needs it.
    pub is_last_use: bool,
}

/// What a plan needs to know about the client's directory as it is now.
pub trait Client {
    /// Returns whether a directory is at the path, or `None` when nothing has exactly this name. The
    /// directory that holds the path is there.
    fn find(&self, path: &WirePath) -> Option<bool>;
    /// Whether the path leads to something whose path is spelled in another way, as in a file system that
    /// ignores capitalisation.
    fn has_other_name(&self, path: &WirePath) -> bool;
    /// Returns why a file cannot be read, or `None` when it can.
    fn read_error(&self, path: &WirePath) -> Option<String>;
}

impl Plan {
    /// `drifted` has the paths where the server has something else than its index says.
    pub fn new(
        scan: &Scan,
        server: &Index,
        drifted: &BTreeSet<WirePath>,
        client: &impl Client,
    ) -> Self {
        let differences = compare(&scan.index, server, |path, entry| scan.absence(path, entry));
        let is_directory =
            |index: &Index, path: &WirePath| index.get(path) == Some(&Entry::Directory);
        let mut unread = find_unread_renames(scan, &differences, client);

        // A file can appear after the scan, or the scan can have missed it. Another scan has to look.
        for path in &differences.remove {
            let is_in_directory = path
                .parent()
                .is_none_or(|parent| is_directory(&scan.index, &parent));
            let is_missed = || {
                let found = client.find(path);
                found.is_some_and(|is_directory| !scan.leaves_out(path, is_directory))
            };
            if is_in_directory && is_missed() {
                unread.push((path.clone(), Unread::Changing));
            }
        }
        let mut other_kind = Vec::new();
        for path in &differences.change {
            if is_directory(&scan.index, path) == is_directory(server, path) {
                continue;
            }
            // The server would lose the directory first, and then get nothing in its place.
            if matches!(scan.index[path], Entry::File { .. })
                && let Some(error) = client.read_error(path)
            {
                unread.push((path.clone(), Unread::Unreadable(error)));
            } else {
                other_kind.push(path);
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
        // A directory cannot go while something in it stays.
        let parents = unread.iter().filter_map(|(path, _)| path.parent());
        let holds_unread: HashSet<_> = parents
            .flat_map(|parent| {
                let parts = parent.with_parents().map(str::to_owned);
                parts.collect::<Vec<_>>()
            })
            .collect();
        let stays = |path: &WirePath| {
            is_unread(path) || removals.contains_key(path) && holds_unread.contains(path.as_str())
        };
        let mut kept = differences.keep;
        kept.extend(server.keys().filter(|path| stays(path)).cloned());
        removals.retain(|path, _| !is_unread(path) && !holds_unread.contains(path.as_str()));

        let mut puts: BTreeSet<_> = differences.create.iter().collect();
        puts.extend(&differences.change);
        puts.extend(drifted.iter().filter(|path| scan.index.contains_key(path)));
        let puts = puts.into_iter().filter(|path| !is_unread(path));
        let puts = puts.map(|path| PlannedPut {
            path: path.clone(),
            entry: scan.index[path],
            replaces_file: server
                .get(path)
                .is_some_and(|entry| *entry != Entry::Directory),
            has_content: !drifted.contains(path)
                && server
                    .get(path)
                    .is_some_and(|entry| entry.has_content_of(&scan.index[path])),
            seen: scan.large.get(path).copied(),
            copied_from: None,
        });
        let mut puts: Vec<_> = puts.collect();
        find_copies(&mut puts, &removals, server, drifted);
        Self {
            puts,
            removals: removals.into_values().rev().collect(),
            kept,
            unread,
            base: None,
        }
    }

    pub fn is_empty(&self) -> bool {
        self.removals.is_empty() && self.puts.is_empty()
    }
}

/// Finds the large files whose content the server has at another path.
///
/// The server makes the copies before it deletes the old files. So a file is sent when something that has to go
/// is in its way, also something whose name the server's file system could take for the same.
fn find_copies(
    puts: &mut [PlannedPut],
    removals: &BTreeMap<&WirePath, Removal>,
    server: &Index,
    drifted: &BTreeSet<WirePath>,
) {
    let is_wanted = |put: &&mut PlannedPut| put.seen.is_some() && !put.has_content;
    let wanted: Vec<_> = puts.iter_mut().filter(is_wanted).collect();
    if wanted.is_empty() {
        return;
    }
    let mut sources = HashMap::new();
    for (path, entry) in server {
        if let Entry::File { content, .. } = entry
            && !drifted.contains(path)
        {
            sources.insert(*content, path);
        }
    }
    let folded = |path: &str| compose(path).to_lowercase();
    let removed: HashSet<_> = removals.keys().map(|path| folded(path.as_str())).collect();
    let mut used = HashSet::new();
    // The last use of a source comes first here.
    for put in wanted.into_iter().rev() {
        let mut parts = put.path.with_parents();
        if let Entry::File { content, .. } = put.entry
            && let Some(&path) = sources.get(&content)
            && !parts.any(|part| removed.contains(&folded(part)))
        {
            let has_to_go = matches!(removals.get(path), Some(Removal::Remove(_)));
            put.copied_from = Some(CopySource {
                path: path.clone(),
                is_last_use: has_to_go && used.insert(path),
            });
        }
    }
}

/// Returns the old names of files that the client has renamed only in their capitalisation and that cannot
/// be read. The server would otherwise lose the old one and get nothing in its place.
fn find_unread_renames(
    scan: &Scan,
    differences: &Differences,
    client: &impl Client,
) -> Vec<(WirePath, Unread)> {
    if differences.remove.is_empty() {
        return Vec::new();
    }
    let removed: HashMap<_, _> = differences
        .remove
        .iter()
        .map(|path| (path.as_str().to_lowercase(), path))
        .collect();
    let in_scan = scan.left_out.iter().filter(|one| one.reason.is_unread());
    let in_scan = in_scan.map(|one| (one.path.as_str(), Some(one.message.clone())));
    let created = differences.create.iter();
    let after_scan = created
        .filter(|path| matches!(scan.index[*path], Entry::File { .. }))
        .map(|path| (path.as_str(), None));
    let mut unread = Vec::new();
    for (new, error) in in_scan.chain(after_scan) {
        let old = removed.get(&new.to_lowercase());
        let Some(old) = old.filter(|old| client.has_other_name(old)) else {
            continue;
        };
        let error = error.or_else(|| client.read_error(&new.to_owned().try_into().ok()?));
        if let Some(error) = error {
            unread.push(((*old).clone(), Unread::Unreadable(error)));
        }
    }
    unread
}
