//! The patterns in `.yonderignore`, which say what Yonder does not sync.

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

pub use self::pattern::compose;
use self::pattern::{Paths, PatternError, Rule};
use super::{
    path::WirePath,
    source::{Opened, Opener, Stat},
};

mod pattern;
#[cfg(test)]
mod tests;

/// The name of the file, which counts only at the root of a synced directory.
pub const IGNORE_FILE: &str = ".yonderignore";

/// The largest `.yonderignore` that we read, in bytes.
const MAX_SIZE: u64 = 1024 * 1024;

/// The largest number of `*`, `?` and `[` in all patterns. The time for one name can grow with it, up to about a
/// millisecond. With 10,000 lines of ordinary patterns, a scan of 100,000 files took 19 s in one thread.
const MAX_WILDCARDS: usize = 10_000;

/// The largest size of the compiled expression, in bytes. Building it takes a few times as much memory.
const MAX_EXPRESSION: usize = 20 * 1024 * 1024;

/// The memory in which each thread keeps what it has found out about the expression, in bytes. With 2 MiB
/// and 10,000 patterns such as `*.a1`, one name took 25 ms instead of some microseconds.
const MAX_CACHE: usize = 16 * 1024 * 1024;

/// The patterns, with the syntax and the meaning of a `.gitignore` file at the root.
///
/// Upper and lower case differ on every system, so that a pattern means the same for each client. An accent can be a
/// part of its letter or a character after it. Both forms are the same here, because macOS takes them for one name.
pub struct Patterns {
    names: HashMap<Vec<u8>, Vec<Rule>>,
    paths: HashMap<Vec<u8>, Vec<Rule>>,
    /// Matches the lines with a wildcard. The number of each of its patterns is an index into `rules`.
    expression: meta::Regex,
    rules: Vec<Rule>,
}

/// There are none.
impl Default for Patterns {
    fn default() -> Self {
        Self::parse(b"").expect("an empty file is valid")
    }
}

/// The reason that the patterns cannot be used. Without all of them, Yonder could copy files that the
/// user wants to keep on this machine.
#[derive(Debug, thiserror::Error)]
pub enum IgnoreFileError {
    #[error("{0}")]
    Io(#[from] io::Error),
    #[error("it is a link, which Yonder does not follow")]
    Link,
    #[error("it is not a file")]
    NotAFile,
    #[error("it is larger than {} MiB", MAX_SIZE / (1024 * 1024))]
    TooLarge,
    #[error("it is not UTF-8 text")]
    Encoding,
    #[error("line {line}: {error}")]
    Pattern { line: usize, error: PatternError },
    #[error(
        "it has more than {MAX_WILDCARDS} of the characters `*`, `?` and `[`, which would make each scan slow"
    )]
    TooManyWildcards,
    #[error("its patterns with `*`, `?` or `[...]` are too long, and would need too much memory")]
    TooLong,
    #[error("it changed again and again while Yonder scanned the directory")]
    Changing,
}

/// A `.yonderignore` as it was at one moment. Two are equal only if nobody has written the file or put another
/// one into its place in between, even if the content is the same again.
///
/// Whoever reads a file and then finds the `.yonderignore` still equal knows that no pattern left the file
/// out while it was read.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct IgnoreFile {
    pub content: Vec<u8>,
    stat: Stat,
    identity: [i128; 2],
}

/// Returns numbers that differ after a change that leaves the size and the modification time alone.
#[cfg(unix)]
fn identity(metadata: &Metadata) -> [i128; 2] {
    use std::os::unix::fs::MetadataExt;

    let changed = i128::from(metadata.ctime()) * 1_000_000_000 + i128::from(metadata.ctime_nsec());
    [metadata.ino().into(), changed]
}

/// Returns a number that differs for another file. Windows has no time that a program cannot set.
#[cfg(windows)]
fn identity(metadata: &Metadata) -> [i128; 2] {
    use std::os::windows::fs::MetadataExt;

    [metadata.creation_time().into(), 0]
}

/// Reads the `.yonderignore` of a synced directory, or returns `None` when there is none. Calls `on_found`
/// first when there is something with this name, even if nobody can use it.
///
/// The directory can come from someone else, so the file may not lead to another one, to an endless
/// device or to a pipe that nobody writes to.
pub fn read<E: From<IgnoreFileError>>(
    root: &Arc<Dir>,
    on_found: impl FnOnce() -> Result<(), E>,
) -> Result<Option<IgnoreFile>, E> {
    match root.symlink_metadata(IGNORE_FILE) {
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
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
    // Something else can have taken its place since then.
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
    /// Parses the content of a `.yonderignore`.
    pub fn parse(content: &[u8]) -> Result<Self, IgnoreFileError> {
        let text = str::from_utf8(content).map_err(|_| IgnoreFileError::Encoding)?;
        // A file in UTF-16 can have such a character after each letter, and would leave out nothing.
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
        for (index, text) in text.split('\n').enumerate() {
            let line = index + 1;
            let text = text.strip_suffix('\r').unwrap_or(text);
            if text.starts_with('#') {
                continue;
            }
            wildcards += text.matches(['*', '?', '[']).count();
            if wildcards > MAX_WILDCARDS {
                return Err(IgnoreFileError::TooManyWildcards);
            }
            let parsed = pattern::parse(line, text);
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
        let mut builder = meta::Regex::builder();
        let built = builder.configure(config).build_many_from_hir(&expressions);
        Ok(Self {
            names,
            paths,
            expression: built.map_err(|_| IgnoreFileError::TooLong)?,
            rules,
        })
    }

    /// Whether a pattern leaves out a path whose parent directories are not left out. The path is
    /// relative to the root.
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
        let name = text.rsplit(|byte| *byte == b'/').next().unwrap_or(&text);
        let mut found = PatternSet::new(self.rules.len());
        let input = Input::new(&*text);
        self.expression
            .which_overlapping_matches(&input, &mut found);

        let found = found.iter().map(|pattern| &self.rules[pattern.as_usize()]);
        let literal = self
            .names
            .get(name)
            .into_iter()
            .chain(self.paths.get(&*text));
        let rules = found.chain(literal.flatten());
        let last = rules
            .filter(|rule| is_directory || !rule.is_for_directories)
            .max_by_key(|rule| rule.line);
        last.is_some_and(|rule| !rule.is_negative)
    }
}
