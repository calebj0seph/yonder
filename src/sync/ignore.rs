//! The patterns in `.yonderignore`, which say what Yonder does not sync.

use std::{
    fs::Metadata,
    io::{self, Read},
    path::Path,
    sync::Arc,
};

use cap_std::fs::Dir;

use ignore::gitignore::{Gitignore, GitignoreBuilder};
use unicode_normalization::UnicodeNormalization;

use super::{
    path::WirePath,
    source::{Opened, Opener, Stat},
};

#[cfg(test)]
mod tests;

/// The name of the file, which counts only at the root of a synced directory.
pub const IGNORE_FILE: &str = ".yonderignore";

/// The largest `.yonderignore` that we read, in bytes.
const MAX_SIZE: u64 = 1024 * 1024;

/// The patterns, with the syntax and the meaning of a `.gitignore` file at the root.
///
/// Upper and lower case differ on every system, so that a pattern means the same for each client. An accent can be a
/// part of its letter or a character after it. Both forms are the same here, because macOS takes them for one name.
#[derive(Clone)]
pub struct Patterns(Gitignore);

/// There are none.
impl Default for Patterns {
    fn default() -> Self {
        Self(Gitignore::empty())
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
    Pattern { line: usize, error: ignore::Error },
    #[error(
        "line {line}: Yonder cannot read a `\\` inside `[...]` or right after `**`. Put a `-` last in the \
         brackets, as in `[_.-]`, and use `/` between names"
    )]
    Backslash { line: usize },
    #[error(
        "line {line}: Yonder cannot read a character outside of ASCII, such as `é`, inside `[...]`. Write one \
         pattern for each letter"
    )]
    NotAscii { line: usize },
    #[error("the patterns are too complex: {0}")]
    TooComplex(ignore::Error),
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
        // Some Windows editors put a byte order mark first.
        let text = text.strip_prefix('\u{feff}').unwrap_or(text);
        let mut builder = GitignoreBuilder::new("");
        // Git accepts a class without an end and matches nothing with it, which nobody wants.
        builder.allow_unclosed_class(false);
        for (index, pattern) in text.lines().enumerate() {
            let line = index + 1;
            if pattern.starts_with('#') {
                continue;
            }
            let pattern = compose(&as_in_git(pattern, line)?);
            builder
                .add_line(None, &pattern)
                .map_err(|error| IgnoreFileError::Pattern { line, error })?;
        }
        let patterns = builder.build().map_err(IgnoreFileError::TooComplex)?;
        Ok(Self(patterns))
    }

    /// Whether a pattern leaves out a path whose parent directories are not left out. The path is
    /// relative to the root.
    pub fn leaves_out_entry(&self, path: &Path, is_directory: bool) -> bool {
        // Most names are like this, and a scan asks about each one.
        if path.as_os_str().is_ascii() {
            return self.0.matched(path, is_directory).is_ignore();
        }
        // A name that is not valid Unicode stays as it is.
        let composed = path.to_str().map(compose);
        let path = composed.as_ref().map_or(path, Path::new);
        self.0.matched(path, is_directory).is_ignore()
    }
}

/// Makes each accent a part of its letter where Unicode has such a letter (the form NFC).
pub fn compose(text: &str) -> String {
    text.nfc().collect()
}

/// Rewrites a pattern so that the `ignore` crate gives it the meaning that it has in git.
///
/// The crate reads `{a,b}` as a choice, so we put a backslash before each brace that is not literal yet.
/// It does not take a backslash in a class for an escape, nor on Windows one after `**`. A class matches one
/// byte, as in git, so it never matches a character outside of ASCII. We refuse these, because we could
/// otherwise copy a file that the user leaves out.
fn as_in_git(pattern: &str, line: usize) -> Result<String, IgnoreFileError> {
    let mut escaped = String::with_capacity(pattern.len());
    let mut rest = pattern;
    while let Some(first) = rest.chars().next() {
        if rest.starts_with(r"**\") {
            return Err(IgnoreFileError::Backslash { line });
        }
        // What a backslash or a class such as `[{}]` covers is literal already.
        let length = match first {
            '\\' => 1 + rest[1..].chars().next().map_or(0, char::len_utf8),
            // The crate refuses a class without an end, whatever follows.
            '[' => class_length(rest).unwrap_or(rest.len()),
            _ => first.len_utf8(),
        };
        if matches!(first, '{' | '}') {
            escaped.push('\\');
        }
        let (unchanged, after) = rest.split_at(length);
        if first == '[' && unchanged.contains('\\') {
            return Err(IgnoreFileError::Backslash { line });
        }
        if first == '[' && unchanged.contains(']') && !unchanged.is_ascii() {
            return Err(IgnoreFileError::NotAscii { line });
        }
        // Between a letter and its accent, a backslash would keep the two from becoming one character.
        let is_needless = first == '\\' && !unchanged.is_ascii();
        escaped.push_str(&unchanged[usize::from(is_needless)..]);
        rest = after;
    }
    Ok(escaped)
}

/// Returns the length of the class at the start of a pattern, or `None` when it has no end.
fn class_length(pattern: &str) -> Option<usize> {
    let content = &pattern[1..];
    let content = content.strip_prefix(['!', '^']).unwrap_or(content);
    let start = pattern.len() - content.len();
    // A closing bracket at the start of the class is part of its content.
    let mut end = start + usize::from(content.starts_with(']'));
    // In `[[:digit:]_]`, the first `:]` ends only the name of a group of characters.
    while let Some(group) = pattern[end..].find("[:") {
        if pattern[end..end + group].contains(']') {
            break;
        }
        let name = end + group + 2;
        let Some(length) = pattern[name..].find(":]") else {
            break;
        };
        end = name + length + 2;
    }
    Some(end + pattern[end..].find(']')? + 1)
}
