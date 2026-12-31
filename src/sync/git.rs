//! Executable bits and symlinks of a synced directory according to git, for clients whose file system does
//! not store the bits and where git usually checks out a symlink as a text file with its target.
//!
//! Git's index records the mode of each tracked file. We read the index ourselves rather than running
//! `git`, because a repository can come from someone else and `git` executes programs named in its
//! configuration. Re-reading the index on each scan takes about as long as checking what has changed, so
//! we do not cache it.
//!
//! Only entries found by the scan count, regardless of what else git's index lists.

use std::{
    collections::{HashMap, HashSet},
    ops::Bound,
    path::{Path, PathBuf},
    time::{Duration, Instant},
};

use serde::{Deserialize, Serialize};

use super::{
    index::{ContentId, Entry, Executable, Index},
    path::WirePath,
    source::is_gone,
};
use crate::transport::escape_controls;
use index_file::{IndexFile, Tracked, Unusable};
use repository::{Refused, Repository, open};

pub mod index_file;
mod repository;
#[cfg(test)]
mod tests;

/// Soft time limit for reading git index files in a synced directory. Checked before starting each working
/// tree, so a read already in progress finishes.
const TIME_LIMIT: Duration = Duration::from_secs(5);

/// Reason some executable bits and symlinks are unknown.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Problem {
    pub message: String,
    pub hint: Option<String>,
    /// Whether git has the executable bits. This is `false` when the referenced repository is missing.
    pub hides_bits: bool,
}

/// Problems found while reading git's index files.
#[derive(Clone, Debug, Default)]
pub struct Findings {
    /// The first problem that hides executable bits, or the first problem overall if none does.
    pub problem: Option<Problem>,

    /// Directories where a problem kept us from reading what git tracks, each with a trailing `/` (or empty
    /// for the root).
    unknown: Vec<String>,
}

impl Findings {
    /// Copies the server's executable bit for any unspecified file in a directory where a problem left
    /// executable bits unknown, because we have no new information about those files. A file stays a symlink
    /// if the server has one and the file contains only a symlink's target, whose hash is in `link_targets`.
    pub fn keep_unknown(
        &self,
        index: &mut Index,
        server: &Index,
        link_targets: &HashSet<ContentId>,
    ) {
        for directory in &self.unknown {
            for (path, ours) in files_in(index, directory) {
                if ours.executable() == Executable::NotSpecified
                    && let Ok(path) = WirePath::try_from(format!("{directory}{path}"))
                    && let Some(theirs) = server.get(&path)
                {
                    match (theirs, *ours) {
                        (Entry::Symlink(_), Entry::File { content, .. })
                            if link_targets.contains(&content) =>
                        {
                            *ours = Entry::Symlink(content);
                        }
                        _ => ours.set_executable(theirs.executable()),
                    }
                }
            }
        }
    }

    /// Returns whether [`keep_unknown`](Self::keep_unknown) can change any entries.
    pub fn has_unknown(&self) -> bool {
        !self.unknown.is_empty()
    }

    fn add(&mut self, problem: Problem, directory: String) {
        self.unknown.push(directory);

        let is_worse = |known: &Problem| !known.hides_bits && problem.hides_bits;
        if self.problem.as_ref().is_none_or(is_worse) {
            self.problem = Some(problem);
        }
    }
}

/// Populates the executable bits and the symlinks of `index` from git for a scan of `root` whose file entries
/// start with unspecified executable bits. `link_targets` holds the hashes of the files that contain only a
/// symlink's target.
pub fn read(root: &Path, index: &mut Index, link_targets: &HashSet<ContentId>) -> Findings {
    let deadline = Instant::now() + TIME_LIMIT;
    let mut findings = Findings::default();

    // Working tree paths relative to `root`, using the same trailing-`/` format as `Findings::unknown`.
    let mut places = vec![String::new()];
    while let Some(place) = places.pop() {
        if files_in(index, &place).next().is_none() {
            continue;
        }

        if Instant::now() > deadline {
            let message = "reading git's index files took too long";
            let hint = "Exclude submodules with `.yonderignore` if the servers do not need them.";
            findings.add(Problem::new(message, hint), place);
            continue;
        }

        let tree = match WorkingTree::read(root, &place) {
            Ok(Some(tree)) => tree,
            Ok(None) => continue,
            Err(problem) => {
                findings.add(problem, place);
                continue;
            }
        };

        tree.index.for_each(|path, tracked| {
            let directory = match tracked {
                Tracked::File(_) | Tracked::Symlink => return,
                // The synced directory itself lies inside the collapsed sparse directory.
                Tracked::Collapsed if strip_directory(&tree.prefix, path).is_some() => {
                    Some(place.clone())
                }
                Tracked::Submodule | Tracked::Collapsed => {
                    strip_directory(path.trim_end_matches('/'), &tree.prefix)
                        .map(|below| format!("{place}{below}/"))
                }
            };
            let Some(directory) = directory else { return };

            if tracked == Tracked::Submodule {
                places.push(directory);
            } else if files_in(index, &directory).next().is_some() {
                findings.add(collapsed(&tree.top, path.trim_end_matches('/')), directory);
            }
        });

        tree.apply(&place, index, link_targets);
    }

    findings
}

/// Returns the files under `directory` in `index`, with each path relative to `directory`.
fn files_in<'a>(index: &'a mut Index, directory: &'a str) -> impl Iterator<Item = FileOnDisk<'a>> {
    let from = match WirePath::try_from(directory.trim_end_matches('/').to_owned()) {
        Ok(directory) => Bound::Excluded(directory),
        // The root.
        Err(_) => Bound::Unbounded,
    };

    index
        .range_mut((from, Bound::Unbounded))
        // Sibling names such as `library-2` sort before entries inside `library/`.
        .skip_while(move |(path, _)| path.as_str() < directory)
        .map_while(move |(path, entry)| Some((path.as_str().strip_prefix(directory)?, entry)))
        .filter(|(_, entry)| matches!(entry, Entry::File { .. }))
}

/// The entry of a scanned file, and its path relative to the working tree.
type FileOnDisk<'a> = (&'a str, &'a mut Entry);

struct WorkingTree {
    top: PathBuf,

    /// Path from `top` to the synced directory, with a trailing `/`. Empty for a submodule or when the synced
    /// directory is `top`.
    prefix: String,

    index: IndexFile,
}

impl WorkingTree {
    /// Reads the git index of the working tree at `place` within `root`. Returns `None` when git tracks
    /// nothing there.
    fn read(root: &Path, place: &str) -> Result<Option<Self>, Problem> {
        let found = Repository::find(&root.join(place), place.is_empty(), root)
            .map_err(|(top, refused)| explain(&top, refused))?;
        let Some(Repository { top, git_directory }) = found else {
            return Ok(None);
        };

        let (git_directory, _) =
            open(&git_directory, root).map_err(|refused| explain(&top, refused))?;

        let path = git_directory.join("index");
        let content = match open(&path, root).and_then(|(_, file)| Ok(index_file::read(file)?)) {
            Ok(content) => content,
            // A new repository has no index file before its first `git add`.
            Err(Refused::Io(error)) if is_gone(&error) => return Ok(None),
            Err(refused) => return Err(explain(&top, refused)),
        };

        let index = IndexFile::new(content).map_err(|error| unusable(&path, error))?;

        let below = if place.is_empty() {
            root.strip_prefix(&top).expect("the top is above")
        } else {
            Path::new("")
        };
        let prefix = below
            .iter()
            .map(|name| name.to_string_lossy() + "/")
            .collect();

        Ok(Some(Self { top, prefix, index }))
    }

    /// Sets the executable bits of the tracked files under `place`, and turns text files that git checked out
    /// in place of a symlink into symlinks.
    fn apply(&self, place: &str, index: &mut Index, link_targets: &HashSet<ContentId>) {
        let files: Vec<_> = files_in(index, place).collect();
        let matches = self.match_files(&files);
        for ((_, entry), tracked) in files.into_iter().zip(matches) {
            match (tracked, *entry) {
                (Some(Tracked::File(executable)), _) => entry.set_executable(executable),
                (Some(Tracked::Symlink), Entry::File { content, .. })
                    if link_targets.contains(&content) =>
                {
                    *entry = Entry::Symlink(content);
                }
                _ => {}
            }
        }
    }

    /// Returns what git's index has for each of `files`, or `None` if git does not track the file.
    fn match_files(&self, files: &[FileOnDisk<'_>]) -> Vec<Option<Tracked>> {
        let mut matches = vec![None; files.len()];
        let mut has_unmatched = false;
        self.for_each_file(files, |found, _, tracked| match found {
            Some(number) => matches[number] = Some(tracked),
            None => has_unmatched = true,
        });
        if !has_unmatched {
            return matches;
        }

        // A file's capitalisation on disk can differ from git's index, for example after a case-only rename.
        // We do not need `core.ignorecase`, because a case-sensitive file system shows both files when both
        // exist.
        let mut names = HashMap::new();
        for (number, (path, _)) in files.iter().enumerate() {
            if matches[number].is_none() {
                names
                    .entry(path.to_lowercase())
                    .and_modify(|(_, is_taken)| *is_taken = true)
                    .or_insert((number, false));
            }
        }
        if names.is_empty() {
            return matches;
        }

        self.for_each_file(files, |found, path, tracked| {
            if found.is_none()
                && let Some(below) = strip_directory(path, &self.prefix)
                && let Some((number, is_taken)) = names.get_mut(&below.to_lowercase())
            {
                // Two names with the same lower case can be different files on Windows, such as `k` and the
                // Kelvin sign, and a symlink would hide the content of the wrong one. So a symlink's name may
                // differ only in the capitals of ASCII letters.
                let file = files[*number].0;
                let is_same_name = tracked != Tracked::Symlink
                    || path.eq_ignore_ascii_case(&format!("{}{file}", self.prefix));
                // Multiple entries differing only in case can have different modes, so leave ambiguous
                // matches out.
                matches[*number] = (is_same_name && !*is_taken).then_some(tracked);
                *is_taken = true;
            }
        });

        matches
    }

    /// Visits every file and symlink tracked by git, passing its index in `files` if an exact path match
    /// exists and its path relative to `top`. Both git's index and `files` are in path order.
    fn for_each_file(
        &self,
        files: &[FileOnDisk<'_>],
        mut visit: impl FnMut(Option<usize>, &str, Tracked),
    ) {
        let mut next = 0;
        self.index.for_each(|path, tracked| {
            if !matches!(tracked, Tracked::File(_) | Tracked::Symlink) {
                return;
            }

            let found = path.strip_prefix(&self.prefix).and_then(|below| {
                while files.get(next).is_some_and(|(other, _)| *other < below) {
                    next += 1;
                }
                let is_found = files.get(next).is_some_and(|(other, _)| *other == below);
                is_found.then_some(next)
            });

            visit(found, path, tracked);
        });
    }
}

/// Strips a leading `directory` prefix from `path`, ignoring capitalisation. `directory` ends with `/`, or
/// is empty for the repository root.
fn strip_directory<'a>(path: &'a str, directory: &str) -> Option<&'a str> {
    let mut rest = path.chars();
    for expected in directory.chars() {
        let found = rest.next()?;
        if found != expected && !found.to_lowercase().eq(expected.to_lowercase()) {
            return None;
        }
    }

    Some(rest.as_str())
}

impl Problem {
    /// Escapes control characters in `message` and `hint`, because they can contain untrusted file names.
    fn new(message: &str, hint: &str) -> Self {
        Self {
            message: escape_controls(message),
            hint: Some(escape_controls(hint)),
            hides_bits: true,
        }
    }
}

fn collapsed(top: &Path, directory: &str) -> Problem {
    let top = top.display();
    Problem::new(
        &format!("git's sparse index does not record which files in `{directory}` are executable"),
        // A directory name can contain characters that a shell interprets specially, so we do not show a
        // full command.
        &format!(
            "Add `{directory}` to the sparse checkout in `{top}`, with `git sparse-checkout add`."
        ),
    )
}

/// Explains why a working tree's repository could not be read.
fn explain(top: &Path, refused: Refused) -> Problem {
    let top = top.display();
    match refused {
        Refused::Share(share) => {
            let share = share.display();
            let message = format!(
                "the repository for `{top}` is on another machine (`{share}`), and Yonder does \
                 not open it to avoid logging in to that machine"
            );
            let hint = "Sync a directory on the same share, or move the repository.";
            Problem::new(&message, hint)
        }
        Refused::Io(error) if is_gone(&error) => Problem {
            message: escape_controls(&format!("the repository for `{top}` is missing")),
            hint: None,
            hides_bits: false,
        },
        Refused::Io(error) => Problem {
            message: escape_controls(&format!(
                "Yonder could not read the repository for `{top}`: {error}"
            )),
            hint: None,
            hides_bits: true,
        },
    }
}

fn unusable(index: &Path, error: Unusable) -> Problem {
    let (reason, hint) = match error {
        Unusable::Damaged => (
            "the file is damaged".to_owned(),
            "Run `git status` in the repository to see whether git can read the index.",
        ),
        Unusable::Split => (
            "git stores part of the index in another file".to_owned(),
            "Run `git update-index --no-split-index` in the repository. If git splits the index \
             again, run `git config core.splitIndex false` as well.",
        ),
        Unusable::Unknown(what) => (
            format!("the index uses {what}, which this version of Yonder does not support"),
            "A newer version of Yonder may support this format.",
        ),
    };

    let index = index.display();
    Problem::new(
        &format!("Yonder could not read git's index `{index}`: {reason}"),
        hint,
    )
}
