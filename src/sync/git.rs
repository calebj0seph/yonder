//! Executable bits of a synced directory according to git, for clients whose file system does not store
//! them.
//!
//! Git's index records the mode of each tracked file. We read the index ourselves rather than running
//! `git`, because a repository can come from someone else and `git` executes programs named in its
//! configuration. Re-reading the index on each scan takes about as long as checking what has changed, so
//! we do not cache it.
//!
//! Only entries found by the scan count, regardless of what else git's index lists.

use std::{
    collections::HashMap,
    ops::Bound,
    path::{Path, PathBuf},
    time::{Duration, Instant},
};

use serde::{Deserialize, Serialize};

use super::{
    index::{Entry, Executable, Index},
    path::WirePath,
};
use crate::transport::escape_controls;
use index_file::{IndexFile, Tracked, Unusable};
use repository::{Refused, Repository, is_missing, open};

pub mod index_file;
mod repository;
#[cfg(test)]
mod tests;

/// Soft time limit for reading git index files in a synced directory. Checked before starting each working
/// tree, so a read already in progress finishes.
const TIME_LIMIT: Duration = Duration::from_secs(5);

/// Reason some executable bits are unknown.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Problem {
    pub message: String,
    pub hint: Option<String>,
    /// Whether git has the executable bits. This is `false` when the referenced repository is missing.
    pub hides_bits: bool,
}

/// Problems and git index paths discovered while reading executable bits.
#[derive(Clone, Debug, Default)]
pub struct Findings {
    /// The first problem that hides executable bits, or the first problem overall if none does.
    pub problem: Option<Problem>,

    /// Directories where a problem prevented reading executable bits, each with a trailing `/` (or empty for
    /// the root).
    unknown: Vec<String>,

    /// Paths of every relevant git index file, for a watcher, including ones git has not created yet.
    ///
    /// Git replaces the index file rather than editing it in place, so watch its parent directory. This list
    /// changes whenever a repository or submodule is added or removed.
    pub index_files: Vec<PathBuf>,
}

impl Findings {
    /// Copies the server's executable bit for any unspecified file in a directory where a problem left
    /// executable bits unknown, because we have no new information about those files.
    pub fn keep_unknown(&self, index: &mut Index, server: &Index) {
        for directory in &self.unknown {
            for (path, bit) in files_in(index, directory) {
                if *bit == Executable::NotSpecified
                    && let Ok(path) = WirePath::try_from(format!("{directory}{path}"))
                    && let Some(entry) = server.get(&path)
                {
                    *bit = entry.executable();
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

/// Populates the executable bits of `index` from git for a scan of `root` whose file entries start with
/// unspecified executable bits.
pub fn read(root: &Path, index: &mut Index) -> Findings {
    let deadline = Instant::now() + TIME_LIMIT;
    let mut findings = Findings::default();
    let mut directories = Directories::default();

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

        let tree = match WorkingTree::read(root, &place, &mut findings.index_files) {
            Ok(Some(tree)) => tree,
            Ok(None) => continue,
            Err(problem) => {
                findings.add(problem, place);
                continue;
            }
        };

        tree.index.for_each(|path, tracked| {
            let directory = match tracked {
                Tracked::File(_) => return,
                // The synced directory itself lies inside the collapsed sparse directory.
                Tracked::Collapsed if strip_directory(&tree.prefix, path).is_some() => {
                    Some(place.clone())
                }
                Tracked::Submodule | Tracked::Collapsed => {
                    let path = strip_directory(path.trim_end_matches('/'), &tree.prefix);
                    path.and_then(|path| directories.find(index, &format!("{place}{path}")))
                }
            };
            let Some(directory) = directory else { return };

            if tracked == Tracked::Submodule {
                places.push(directory);
            } else if files_in(index, &directory).next().is_some() {
                findings.add(collapsed(&tree.top, path.trim_end_matches('/')), directory);
            }
        });

        tree.apply(&place, index);
    }

    findings
}

/// Returns the files under `directory` in `index`, with each path relative to `directory` and a mutable
/// reference to its executable bit.
fn files_in<'a>(index: &'a mut Index, directory: &'a str) -> impl Iterator<Item = FileOnDisk<'a>> {
    let from = match WirePath::try_from(directory.trim_end_matches('/').to_owned()) {
        Ok(directory) => Bound::Excluded(directory),
        // The root.
        Err(_) => Bound::Unbounded,
    };

    let entries = index
        .range_mut((from, Bound::Unbounded))
        // Sibling names such as `library-2` sort before entries inside `library/`.
        .skip_while(move |(path, _)| path.as_str() < directory)
        .map_while(move |(path, entry)| Some((path.as_str().strip_prefix(directory)?, entry)));
    entries.filter_map(|(path, entry)| match entry {
        Entry::File { executable, .. } => Some((path, executable)),
        Entry::Symlink(_) | Entry::Directory => None,
    })
}

/// Scan directories indexed by lower-case path, mapping to `None` when several differ only in case.
#[derive(Default)]
struct Directories(Option<HashMap<String, Option<String>>>);

impl Directories {
    /// Returns the path of a directory as it appears in `index`, with a trailing `/`. Its capitalisation can
    /// differ from the path in git's index.
    fn find(&mut self, index: &Index, path: &str) -> Option<String> {
        let exact = WirePath::try_from(path.to_owned()).ok()?;
        if index.get(&exact) == Some(&Entry::Directory) {
            return Some(format!("{path}/"));
        }

        let names = self.0.get_or_insert_with(|| {
            let mut names = HashMap::new();
            let entries = index.iter();
            for (path, _) in entries.filter(|(_, entry)| **entry == Entry::Directory) {
                names
                    .entry(path.as_str().to_lowercase())
                    .and_modify(|name| *name = None)
                    .or_insert_with(|| Some(format!("{}/", path.as_str())));
            }
            names
        });

        names.get(&path.to_lowercase())?.clone()
    }
}

/// A scanned file paired with its path relative to the working tree and its executable bit.
type FileOnDisk<'a> = (&'a str, &'a mut Executable);

struct WorkingTree {
    top: PathBuf,

    /// Path from `top` to the synced directory, with a trailing `/`. Empty for a submodule or when the synced
    /// directory is `top`.
    prefix: String,

    index: IndexFile,
}

impl WorkingTree {
    /// Reads the git index of the working tree at `place` within `root`, and records its index path in
    /// `index_files`. Returns `None` when git tracks nothing there.
    fn read(
        root: &Path,
        place: &str,
        index_files: &mut Vec<PathBuf>,
    ) -> Result<Option<Self>, Problem> {
        let found = Repository::find(&root.join(place), place.is_empty(), root)
            .map_err(|(top, refused)| explain(&top, refused))?;
        let Some(Repository { top, git_directory }) = found else {
            return Ok(None);
        };

        let (git_directory, _) =
            open(&git_directory, root).map_err(|refused| explain(&top, refused))?;
        let path = git_directory.join("index");
        index_files.push(path.clone());

        let content = open(&path, root).and_then(|(_, file)| Ok(index_file::read(file)?));
        let content = match content {
            // A new repository has no index file before its first `git add`.
            Err(Refused::Io(error)) if is_missing(&error) => return Ok(None),
            content => content.map_err(|refused| explain(&top, refused))?,
        };

        let index = IndexFile::new(content).map_err(|error| unusable(&path, error))?;

        let below = if place.is_empty() {
            root.strip_prefix(&top).expect("the top is above")
        } else {
            Path::new("")
        };
        let names = below.iter().map(|name| name.to_string_lossy() + "/");

        Ok(Some(Self {
            prefix: names.collect(),
            top,
            index,
        }))
    }

    /// Sets the executable bits of the tracked files under `place`.
    fn apply(&self, place: &str, index: &mut Index) {
        let mut files: Vec<_> = files_in(index, place).collect();
        let mut is_one_missing = false;
        self.for_each_file(&mut files, |files, found, _, executable| match found {
            Some(number) => *files[number].1 = executable,
            None => is_one_missing = true,
        });
        if !is_one_missing {
            return;
        }

        // A file's capitalisation on disk can differ from git's index, for example after a case-only rename.
        // We do not need `core.ignorecase`, because a case-sensitive file system shows both files when both
        // exist.
        let mut names = HashMap::new();
        for (number, (path, bit)) in files.iter().enumerate() {
            if **bit == Executable::NotSpecified {
                names
                    .entry(path.to_lowercase())
                    .and_modify(|(_, is_taken)| *is_taken = true)
                    .or_insert((number, false));
            }
        }
        if names.is_empty() {
            return;
        }

        self.for_each_file(&mut files, |files, found, path, executable| {
            if found.is_none()
                && let Some(path) = strip_directory(path, &self.prefix)
                && let Some((number, is_taken)) = names.get_mut(&path.to_lowercase())
            {
                // Multiple entries differing only in case can have different executable bits, so leave
                // ambiguous matches unspecified.
                *files[*number].1 = if *is_taken {
                    Executable::NotSpecified
                } else {
                    executable
                };
                *is_taken = true;
            }
        });
    }

    /// Visits every file tracked by git, passing its path relative to `top` and its index in `files` if an
    /// exact path match exists. Both git's index and `files` are in path order.
    fn for_each_file<'a>(
        &self,
        files: &mut [FileOnDisk<'a>],
        mut visit: impl FnMut(&mut [FileOnDisk<'a>], Option<usize>, &str, Executable),
    ) {
        let mut next = 0;
        self.index.for_each(|path, tracked| {
            if let Tracked::File(executable) = tracked {
                let below = path.strip_prefix(&self.prefix);
                let found = below.and_then(|below| {
                    while files.get(next).is_some_and(|(other, _)| *other < below) {
                        next += 1;
                    }
                    let is_found = files.get(next).is_some_and(|(other, _)| *other == below);
                    is_found.then_some(next)
                });

                visit(files, found, path, executable);
            }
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
        Refused::Io(error) if is_missing(&error) => Problem {
            message: escape_controls(&format!("the repository for `{top}` is missing")),
            hint: None,
            hides_bits: false,
        },
        Refused::Io(error) => Problem::new(
            &format!("Yonder could not read the repository for `{top}`: {error}"),
            "Fix the problem and run the command again.",
        ),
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
