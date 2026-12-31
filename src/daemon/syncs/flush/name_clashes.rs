//! Local names that a server's file system treats as the same.

use std::collections::{HashMap, HashSet};

use crate::{
    config::ServerName,
    error::CliError,
    sync::{name::SyncName, path::fold, scan::Scan},
    transport::escape_controls,
};

#[cfg(test)]
mod tests;

/// Maximum number of pairs that the error names.
const MAX_SHOWN: usize = 3;

/// Fails if `server`, whose file system ignores capitals, could not tell two names in `scan` apart. The two
/// would share files there, so removing one of them would also remove files of the other.
pub fn refuse(scan: &Scan, name: &SyncName, server: &ServerName) -> Result<(), CliError> {
    let clashes = find(scan);
    if clashes.is_empty() {
        return Ok(());
    }

    let shown: Vec<_> = clashes
        .iter()
        .take(MAX_SHOWN)
        .map(|(one, other)| {
            format!(
                "`{}` and `{}`",
                escape_controls(one),
                escape_controls(other)
            )
        })
        .collect();
    let more = match clashes.len() - shown.len() {
        0 => String::new(),
        1 => ", and 1 more pair".to_owned(),
        count => format!(", and {count} more pairs"),
    };

    Err(CliError::new(
        "name-clash",
        6,
        format!(
            "{server} cannot store everything in `{name}`, because its file system treats these names as \
             the same: {}{more}",
            shown.join(", ")
        ),
        "In each pair, rename one of the two in the local directory, then run the command again."
            .to_owned(),
    ))
}

/// Returns the pairs of paths that a file system can treat as the same. Skips what is in the second directory
/// of a pair, because it would repeat the clash.
fn find(scan: &Scan) -> Vec<(&str, &str)> {
    let unread = scan.left_out.iter().filter(|one| one.reason.is_unread());
    let paths = scan
        .index
        .keys()
        .map(|path| path.as_str())
        .chain(unread.map(|one| one.path.as_str()));

    let mut known = HashMap::new();
    let mut clashing = HashSet::new();
    let mut pairs = Vec::new();
    for path in paths {
        let mut parents = path.match_indices('/').map(|(end, _)| &path[..end]);
        if parents.any(|parent| clashing.contains(parent)) {
            continue;
        }

        let first = *known.entry(fold(path)).or_insert(path);
        if first != path {
            clashing.insert(path);
            pairs.push((first, path));
        }
    }

    pairs
}
