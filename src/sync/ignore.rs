//! The patterns in `.yonderignore`, which say what Yonder does not sync.

use std::{
    fs::{self, File},
    io::{self, Read},
    path::Path,
};

use ignore::gitignore::{Gitignore, GitignoreBuilder};

use super::path::WirePath;

#[cfg(test)]
mod tests;

/// The name of the file, which counts only at the root of a synced directory.
pub const IGNORE_FILE: &str = ".yonderignore";

/// The largest `.yonderignore` that we read, in bytes.
const MAX_SIZE: u64 = 1024 * 1024;

/// The patterns, with the syntax and the meaning of a `.gitignore` file at the root.
///
/// Upper and lower case differ on every system, so that a pattern means the same for each client.
pub struct Patterns(Gitignore);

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
    #[error("the patterns are too complex: {0}")]
    TooComplex(ignore::Error),
    #[error("it changed again and again while Yonder scanned the directory")]
    Changing,
}

/// Reads the `.yonderignore` of a synced directory, or returns `None` when there is none.
///
/// The directory can come from someone else, so the file may not lead to another one, to an endless
/// device or to a pipe that nobody writes to.
pub fn read(root: &Path) -> Result<Option<Vec<u8>>, IgnoreFileError> {
    let path = root.join(IGNORE_FILE);
    let metadata = match fs::symlink_metadata(&path) {
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
        metadata => metadata?,
    };
    if metadata.is_symlink() {
        return Err(IgnoreFileError::Link);
    }
    if !metadata.is_file() {
        return Err(IgnoreFileError::NotAFile);
    }
    // Something else can have taken its place since then.
    let mut options = File::options();
    options.read(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;

        use rustix::fs::OFlags;

        let flags = OFlags::NOFOLLOW | OFlags::NONBLOCK;
        options.custom_flags(flags.bits().cast_signed());
    }
    let file = options.open(&path)?;
    if !file.metadata()?.is_file() {
        return Err(IgnoreFileError::NotAFile);
    }
    let mut content = Vec::new();
    file.take(MAX_SIZE + 1).read_to_end(&mut content)?;
    if content.len() as u64 > MAX_SIZE {
        return Err(IgnoreFileError::TooLarge);
    }
    Ok(Some(content))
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
            let pattern = as_in_git(pattern).ok_or(IgnoreFileError::Backslash { line })?;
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
        self.0.matched(path, is_directory).is_ignore()
    }

    /// Whether a pattern leaves out a path or a directory that holds it. As in git, no later pattern
    /// brings back a file in a directory that is left out.
    pub fn leaves_out(&self, path: &WirePath, is_directory: bool) -> bool {
        path.with_parents().any(|part| {
            let is_directory = is_directory || part.len() < path.as_str().len();
            self.leaves_out_entry(part.as_ref(), is_directory)
        })
    }
}

/// Rewrites a pattern so that the `ignore` crate gives it the meaning that it has in git.
///
/// The crate reads `{a,b}` as a choice, so we put a backslash before each brace that is not literal yet.
/// It does not take a backslash in a class for an escape, nor on Windows one after `**`. We return `None`
/// for these, because we could otherwise copy a file that the user leaves out.
fn as_in_git(pattern: &str) -> Option<String> {
    let mut escaped = String::with_capacity(pattern.len());
    let mut rest = pattern;
    while let Some(first) = rest.chars().next() {
        if rest.starts_with(r"**\") {
            return None;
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
            return None;
        }
        escaped.push_str(unchanged);
        rest = after;
    }
    Some(escaped)
}

/// Returns the length of the class at the start of a pattern, or `None` when it has no end.
fn class_length(pattern: &str) -> Option<usize> {
    let content = &pattern[1..];
    let content = content.strip_prefix(['!', '^']).unwrap_or(content);
    let start = pattern.len() - content.len();
    // A bracket at the start of the class is part of its content.
    let first = content.chars().next()?.len_utf8();
    let end = content[first..].find(']')?;
    Some(start + first + end + 1)
}
