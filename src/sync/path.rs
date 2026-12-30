//! Validated relative paths sent over the connection.

use serde::{Deserialize, Serialize};
use unicode_normalization::UnicodeNormalization;

#[cfg(test)]
mod tests;

/// Maximum path length in bytes. Linux does not accept longer paths in a single system call.
pub const MAX_LENGTH: usize = 4095;

/// Maximum length of a single path component in bytes, matching Linux's limit.
const MAX_NAME_LENGTH: usize = 255;

/// Path relative to the root of a synced directory, with `/` separating its components.
///
/// Every path received from the other side is parsed as a `WirePath`, and deserialising one from a message
/// validates it. No component is empty, `.` or `..`, the path contains no NUL byte, and both the path and
/// each component fit within Linux's byte limits. Paths compare in byte order.
///
/// All other names are allowed because Linux can store them, including names with special meaning on Windows
/// such as `C:` or names containing a backslash.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(try_from = "String")]
pub struct WirePath(String);

impl WirePath {
    pub fn as_str(&self) -> &str {
        &self.0
    }

    pub fn into_string(self) -> String {
        self.0
    }

    /// Yields each ancestor directory from the top down, followed by the path itself.
    pub fn with_parents(&self) -> impl Iterator<Item = &str> {
        let ends = self.0.match_indices('/').map(|(end, _)| end);
        ends.chain([self.0.len()]).map(|end| &self.0[..end])
    }

    /// Returns the parent directory, or `None` if this path is directly under the root.
    pub fn parent(&self) -> Option<Self> {
        let (parent, _) = self.0.rsplit_once('/')?;
        Some(Self(parent.to_owned()))
    }

    /// Returns the last component.
    pub fn name(&self) -> &str {
        self.0.rsplit_once('/').map_or(&self.0, |(_, name)| name)
    }
}

/// Reason a string is not a valid [`WirePath`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum InvalidPath {
    #[error("the path is empty")]
    Empty,
    #[error("the path is absolute")]
    Absolute,
    #[error("the path contains a NUL byte")]
    Nul,
    #[error("the path contains an empty component")]
    EmptyComponent,
    #[error("the path contains a `.` or `..` component")]
    DotComponent,
    #[error(
        "the path is longer than {MAX_LENGTH} bytes, or a name in it is longer than \
         {MAX_NAME_LENGTH} bytes"
    )]
    TooLong,
}

impl TryFrom<String> for WirePath {
    type Error = InvalidPath;

    fn try_from(path: String) -> Result<Self, InvalidPath> {
        if path.is_empty() {
            return Err(InvalidPath::Empty);
        }
        if path.starts_with('/') {
            return Err(InvalidPath::Absolute);
        }
        if path.contains('\0') {
            return Err(InvalidPath::Nul);
        }
        if path.len() > MAX_LENGTH {
            return Err(InvalidPath::TooLong);
        }

        for component in path.split('/') {
            match component {
                "" => return Err(InvalidPath::EmptyComponent),
                "." | ".." => return Err(InvalidPath::DotComponent),
                name if name.len() > MAX_NAME_LENGTH => return Err(InvalidPath::TooLong),
                _ => {}
            }
        }

        Ok(Self(path))
    }
}

/// Returns `name` in a form that is equal for all names that a file system can treat as the same, because
/// they differ only in capitals or in the Unicode form of an accent. It is also equal for some names that
/// most file systems tell apart.
pub fn fold(name: &str) -> String {
    if name.is_ascii() {
        return name.to_ascii_lowercase();
    }

    // Going to capitals and back also joins the characters that share a capital, such as `ς` and `σ`, and
    // `ß` and `ss`. We convert each character on its own, because `str::to_lowercase` depends on the
    // neighbours of a character.
    name.nfd()
        .flat_map(char::to_lowercase)
        .flat_map(char::to_uppercase)
        .flat_map(char::to_lowercase)
        .nfd()
        .collect()
}
