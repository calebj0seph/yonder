//! Parsing and matching `.yonderignore` patterns, which exclude paths from syncing.

use std::{
    borrow::Cow,
    collections::HashMap,
    fs::Metadata,
    io::{self, Read},
    path::Path,
    sync::Arc,
};

use cap_std::fs::Dir;

use regex_automata::{Input, MatchKind, PatternSet, meta, nfa::thompson::WhichCaptures};

use self::pattern::{Paths, PatternError, Rule, compose};
use super::{
    path::WirePath,
    source::{Opened, Opener, Stat, is_not_found},
};

mod pattern;
#[cfg(test)]
mod tests;

/// Ignore file name, recognised only at the root of a synced directory.
pub const IGNORE_FILE: &str = ".yonderignore";

/// Maximum `.yonderignore` file size we read, in bytes.
const MAX_SIZE: u64 = 1024 * 1024;

/// Maximum total count of `*`, `?` and `[` across all non-comment lines. Matching one path can scale with
/// this count up to about a millisecond. With 10,000 lines of ordinary patterns, scanning 100,000 files
/// took 19 s on one thread.
const MAX_WILDCARDS: usize = 10_000;

/// Maximum size of the compiled pattern automaton, in bytes. Building it uses several times this much
/// memory.
const MAX_EXPRESSION: usize = 20 * 1024 * 1024;

/// Per-thread regex DFA cache limit, in bytes. With 2 MiB and 10,000 patterns such as `*.a1`, matching one
/// path took 25 ms instead of a few microseconds.
const MAX_CACHE: usize = 16 * 1024 * 1024;

/// Compiled `.yonderignore` patterns, following the syntax and semantics of a root `.gitignore` file.
///
/// Matching is case-sensitive on every platform so a pattern means the same thing on every client.
/// Precomposed and decomposed Unicode accents are treated as equal, because macOS treats them as the same
/// file name.
pub struct Patterns {
    names: HashMap<Vec<u8>, Vec<Rule>>,
    paths: HashMap<Vec<u8>, Vec<Rule>>,
    /// Regex matching all lines that contain wildcards. Each pattern ID indexes into `rules`.
    expression: meta::Regex,
    rules: Vec<Rule>,
}

impl Default for Patterns {
    fn default() -> Self {
        Self::parse(b"").expect("an empty file is valid")
    }
}

/// Reason `.yonderignore` cannot be used. Without all of its patterns, Yonder could copy files the user
/// wants to exclude.
#[derive(Debug, thiserror::Error)]
pub enum IgnoreFileError {
    #[error("{0}")]
    Io(#[from] io::Error),
    #[error("it is a link, which Yonder does not follow")]
    Link,
    #[error(
        "git tracks it as a symlink, but it has to be a regular file that contains the patterns"
    )]
    LinkInGit,
    #[error("the path is not a regular file")]
    NotAFile,
    #[error("the file is larger than {} MiB", MAX_SIZE / (1024 * 1024))]
    TooLarge,
    #[error("the file is not UTF-8 text")]
    Encoding,
    #[error("line {line}: {error}")]
    Pattern { line: usize, error: PatternError },
    #[error(
        "the file contains more than {MAX_WILDCARDS} `*`, `?` and `[` characters, which would \
         make each scan slow"
    )]
    TooManyWildcards,
    #[error("the patterns using `*`, `?` or `[...]` are too long and would use too much memory")]
    TooLong,
    #[error("the file kept changing while Yonder scanned the directory")]
    Changing,
}

/// Snapshot of `.yonderignore` at a point in time. Two snapshots compare equal only when the file has
/// neither been modified nor replaced in between, even if its contents end up identical.
///
/// If `.yonderignore` still compares equal after a file is read, no pattern excluded that file while it
/// was being read.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct IgnoreFile {
    pub content: Vec<u8>,
    stat: Stat,
    identity: [i128; 2],
}

/// Returns inode and ctime values so edits that preserve file size and modification time still differ.
#[cfg(unix)]
fn identity(metadata: &Metadata) -> [i128; 2] {
    use std::os::unix::fs::MetadataExt;

    let changed = i128::from(metadata.ctime()) * 1_000_000_000 + i128::from(metadata.ctime_nsec());
    [metadata.ino().into(), changed]
}

/// Returns the file's creation time to distinguish a replacement file. Windows has no timestamp that
/// programs cannot modify.
#[cfg(windows)]
fn identity(metadata: &Metadata) -> [i128; 2] {
    use std::os::windows::fs::MetadataExt;

    [metadata.creation_time().into(), 0]
}

/// Reads `.yonderignore` from `root`, or returns `None` if it does not exist. Calls `on_found` first
/// whenever an entry with that name exists, even if it cannot be used.
///
/// Because `root` can come from an untrusted source, we refuse symlinks and non-regular files so we cannot
/// be directed to another file, an endless device or a blocking pipe.
pub fn read<E: From<IgnoreFileError>>(
    root: &Arc<Dir>,
    on_found: impl FnOnce() -> Result<(), E>,
) -> Result<Option<IgnoreFile>, E> {
    match root.symlink_metadata(IGNORE_FILE) {
        Err(error) if is_not_found(&error) => Ok(None),
        Err(error) => Err(IgnoreFileError::from(error).into()),
        Ok(metadata) => {
            on_found()?;
            Ok(read_found(root, &metadata)?)
        }
    }
}

fn read_found(
    root: &Arc<Dir>,
    metadata: &cap_std::fs::Metadata,
) -> Result<Option<IgnoreFile>, IgnoreFileError> {
    if metadata.is_symlink() {
        return Err(IgnoreFileError::Link);
    }
    if !metadata.is_file() {
        return Err(IgnoreFileError::NotAFile);
    }

    // Another entry can have replaced `.yonderignore` since the metadata check.
    let name = WirePath::try_from(IGNORE_FILE.to_owned()).expect("the name is a path");
    let (file, stat) = match Opener::new(root).open(&name)? {
        Opened::File(file, stat) => (file, stat),
        Opened::Gone => return Ok(None),
        Opened::OtherKind => return Err(IgnoreFileError::NotAFile),
    };

    let identity = identity(&file.metadata()?);
    let mut content = Vec::new();
    file.take(MAX_SIZE + 1).read_to_end(&mut content)?;
    if content.len() as u64 > MAX_SIZE {
        return Err(IgnoreFileError::TooLarge);
    }

    Ok(Some(IgnoreFile {
        content,
        stat,
        identity,
    }))
}

impl Patterns {
    /// Parses the contents of a `.yonderignore` file.
    pub fn parse(content: &[u8]) -> Result<Self, IgnoreFileError> {
        let text = str::from_utf8(content).map_err(|_| IgnoreFileError::Encoding)?;

        // Reject NUL bytes, because a UTF-16 file can have them between ASCII characters and silently
        // exclude nothing.
        if text.contains('\0') {
            return Err(IgnoreFileError::Encoding);
        }

        // Some Windows editors put a byte order mark first.
        let text = text.strip_prefix('\u{feff}').unwrap_or(text);

        let mut names = HashMap::<_, Vec<_>>::new();
        let mut paths = HashMap::<_, Vec<_>>::new();
        let mut expressions = Vec::new();
        let mut rules = Vec::new();
        let mut wildcards = 0;
        // Unlike `str::lines`, git also drops a carriage return at the end of the file.
        for (index, line_text) in text.split('\n').enumerate() {
            let line = index + 1;
            let line_text = line_text.strip_suffix('\r').unwrap_or(line_text);
            if line_text.starts_with('#') {
                continue;
            }

            wildcards += line_text.matches(['*', '?', '[']).count();
            if wildcards > MAX_WILDCARDS {
                return Err(IgnoreFileError::TooManyWildcards);
            }

            let parsed = pattern::parse(line, line_text);
            match parsed.map_err(|error| IgnoreFileError::Pattern { line, error })? {
                None => {}
                Some((rule, Paths::Named(name))) => names.entry(name).or_default().push(rule),
                Some((rule, Paths::One(path))) => paths.entry(path).or_default().push(rule),
                Some((rule, Paths::Matching(expression))) => {
                    expressions.push(expression);
                    rules.push(rule);
                }
            }
        }

        let config = meta::Config::new()
            .match_kind(MatchKind::All)
            .utf8_empty(false)
            .which_captures(WhichCaptures::None)
            .nfa_size_limit(Some(MAX_EXPRESSION))
            .hybrid_cache_capacity(MAX_CACHE);
        let expression = meta::Regex::builder()
            .configure(config)
            .build_many_from_hir(&expressions)
            .map_err(|_| IgnoreFileError::TooLong)?;

        Ok(Self {
            names,
            paths,
            expression,
            rules,
        })
    }

    /// Returns whether the patterns exclude `path`, assuming none of its parent directories are excluded.
    /// `path` is relative to the sync root.
    pub fn leaves_out_entry(&self, path: &Path, is_directory: bool) -> bool {
        let mut text = match path.to_str() {
            Some(text) if !text.is_ascii() => Cow::Owned(compose(text).into_bytes()),
            // A name that is not valid Unicode stays as it is.
            _ => Cow::Borrowed(path.as_os_str().as_encoded_bytes()),
        };

        if cfg!(windows) && text.contains(&b'\\') {
            for byte in text.to_mut() {
                if *byte == b'\\' {
                    *byte = b'/';
                }
            }
        }

        let mut found = PatternSet::new(self.rules.len());
        let input = Input::new(&*text);
        self.expression
            .which_overlapping_matches(&input, &mut found);

        let wildcard_rules = found.iter().map(|pattern| &self.rules[pattern.as_usize()]);

        let name = text.rsplit(|byte| *byte == b'/').next().unwrap_or(&text);
        let literal_rules = self
            .names
            .get(name)
            .into_iter()
            .chain(self.paths.get(&*text))
            .flatten();

        let last_rule = wildcard_rules
            .chain(literal_rules)
            .filter(|rule| is_directory || !rule.is_for_directories)
            .max_by_key(|rule| rule.line);
        last_rule.is_some_and(|rule| !rule.is_negative)
    }
}
