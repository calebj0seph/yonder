//! The executable bits of a synced directory according to git, for a client whose file system has none.
//!
//! Git's index has the mode of each file that git tracks. We read the index ourselves, because a repository can
//! come from someone else, and `git` runs programs that its configuration names. Reading it again for each scan
//! takes about as long as finding out what has changed, so we keep nothing.
//!
//! Only what the scan found counts, whatever else the index names.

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

/// How long the index files of a synced directory can take together.
const TIME_LIMIT: Duration = Duration::from_secs(5);

/// The reason that some bits are unknown.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Problem {
    pub message: String,
    pub hint: Option<String>,
    /// Whether git has the bits. It does not when only a repository is missing to which something points.
    pub hides_bits: bool,
}

/// What reading the bits gave besides the bits themselves.
#[derive(Clone, Debug, Default)]
pub struct Findings {
    /// The first problem, or the first that hides bits.
    pub problem: Option<Problem>,
    /// The directories in which a problem hides bits, with a `/` at the end. The root is an empty path.
    unknown: Vec<String>,
    /// Every index file that counts, for a watcher. One that git has not created yet is among them.
    ///
    /// Git replaces the file, so watch the directory that holds it. The list changes when a repository or a
    /// submodule comes or goes.
    pub index_files: Vec<PathBuf>,
}

impl Findings {
    /// Sets the bits that a problem hides to those that a server has, because we have nothing new to say about
    /// them.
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

    /// Whether [`keep_unknown`](Self::keep_unknown) can change something.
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

/// Sets the bits of all files in the index of a scan of `root`, in which they are not specified.
pub fn read(root: &Path, index: &mut Index) -> Findings {
    let deadline = Instant::now() + TIME_LIMIT;
    let mut findings = Findings::default();
    let mut directories = Directories::default();
    // The working trees by their place in the scan, as in `Findings::unknown`.
    let mut places = vec![String::new()];
    while let Some(place) = places.pop() {
        if files_in(index, &place).next().is_none() {
            continue;
        }
        if Instant::now() > deadline {
            let message = "reading git's index files takes too long";
            let hint = "Leave submodules out with `.yonderignore` if the servers do not need them.";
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
                // The synced directory itself is in the collapsed one.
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

/// Returns the files in a directory of a scan, with their paths from there and their bits.
fn files_in<'a>(index: &'a mut Index, directory: &'a str) -> impl Iterator<Item = FileOnDisk<'a>> {
    let from = match WirePath::try_from(directory.trim_end_matches('/').to_owned()) {
        Ok(directory) => Bound::Excluded(directory),
        // The root.
        Err(_) => Bound::Unbounded,
    };
    let entries = index
        .range_mut((from, Bound::Unbounded))
        // Something like `library-2` comes before what is in `library/`.
        .skip_while(move |(path, _)| path.as_str() < directory)
        .map_while(move |(path, entry)| Some((path.as_str().strip_prefix(directory)?, entry)));
    entries.filter_map(|(path, entry)| match entry {
        Entry::File { executable, .. } => Some((path, executable)),
        Entry::Symlink(_) | Entry::Directory => None,
    })
}

/// The directories of a scan under their paths in lower case, or `None` where several differ only in that.
#[derive(Default)]
struct Directories(Option<HashMap<String, Option<String>>>);

impl Directories {
    /// Returns the path that a directory has in the scan, with a `/` at the end. Its capitalisation can differ
    /// from that in git's index.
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

/// A file of the scan with its path from the working tree and its bit.
type FileOnDisk<'a> = (&'a str, &'a mut Executable);

struct WorkingTree {
    top: PathBuf,
    /// The path of the synced directory from the top, with a `/` at its end. It is empty for a submodule, and
    /// for a directory that is the top.
    prefix: String,
    index: IndexFile,
}

impl WorkingTree {
    /// Reads the index of the working tree at a place in the synced directory, and adds the file to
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
            // As in a repository without a first `git add`.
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

    /// Sets the bits of the files that git tracks.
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

        // The spelling on the disk can differ from the one in git's index, as after a rename that changes only
        // the capitalisation. We do not need `core.ignorecase` for this, because a file system that tells the two
        // apart shows both files when both exist.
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
                // Several files that differ only in this can have different bits.
                *files[*number].1 = if *is_taken {
                    Executable::NotSpecified
                } else {
                    executable
                };
                *is_taken = true;
            }
        });
    }

    /// Visits the files that git tracks, with their paths from the top and the number of the file in `files` that
    /// has exactly the same path. Both have the order of the paths.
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

/// Returns the rest of a path below a directory, whose capitalisation does not matter. The directory ends with a
/// `/`, or is empty for the top.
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
    /// The texts can name files of someone else.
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
        &format!("git's sparse index does not say which files in `{directory}` are executable"),
        // A name can have characters that a shell takes for something else, so we show no complete command.
        &format!(
            "Add `{directory}` to the sparse checkout in `{top}`, with `git sparse-checkout add`."
        ),
    )
}

/// Explains why the repository of a working tree was not read.
fn explain(top: &Path, refused: Refused) -> Problem {
    let top = top.display();
    match refused {
        Refused::Share(share) => {
            let share = share.display();
            let message = format!(
                "the repository of `{top}` is on another machine, at `{share}`, and Yonder does not open it \
                 because that would log in there"
            );
            let hint = "Sync a directory on the same share, or move the repository.";
            Problem::new(&message, hint)
        }
        Refused::Io(error) if is_missing(&error) => Problem {
            message: escape_controls(&format!(
                "the repository to which `{top}` belongs is missing"
            )),
            hint: None,
            hides_bits: false,
        },
        Refused::Io(error) => Problem::new(
            &format!("could not read the repository of `{top}`: {error}"),
            "Correct this, and run the command again.",
        ),
    }
}

fn unusable(index: &Path, error: Unusable) -> Problem {
    let (reason, hint) = match error {
        Unusable::Damaged => (
            "it is damaged".to_owned(),
            "Run `git status` there to see whether git can read it.",
        ),
        Unusable::Split => (
            "git keeps a part of it in another file".to_owned(),
            "Run `git update-index --no-split-index` there. If git splits it again, also run `git config \
             core.splitIndex false`.",
        ),
        Unusable::Unknown(what) => (
            format!("it has {what}, which Yonder does not know"),
            "A newer version of Yonder may know it.",
        ),
    };
    let index = index.display();
    Problem::new(
        &format!("could not read git's index `{index}`: {reason}"),
        hint,
    )
}
