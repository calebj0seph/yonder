//! The type for a path that crosses the connection.

use serde::{Deserialize, Serialize};

#[cfg(test)]
mod tests;

/// The longest path, in bytes. Linux accepts no longer one in a single call.
pub const MAX_LENGTH: usize = 4095;

/// The longest name in a path, in bytes, which is the limit of Linux.
const MAX_NAME_LENGTH: usize = 255;

/// A path relative to the root of a synced directory, with `/` between its components.
///
/// Every path from the other side is parsed by this type, and decoding one from a message
/// validates it. No component is empty, `.` or `..`, the path has no NUL byte, and it is short enough
/// for Linux. Paths have the order of their bytes.
///
/// Every other name is allowed because Linux can store it, including names with a special
/// meaning on Windows, such as `C:` or a name with a backslash.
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

    /// Returns each directory that holds the path, from the top down, and then the path itself.
    pub fn with_parents(&self) -> impl Iterator<Item = &str> {
        let ends = self.0.match_indices('/').map(|(end, _)| end);
        ends.chain([self.0.len()]).map(|end| &self.0[..end])
    }

    /// Returns the directory that holds the path, or `None` when that is the root.
    pub fn parent(&self) -> Option<Self> {
        let (parent, _) = self.0.rsplit_once('/')?;
        Some(Self(parent.to_owned()))
    }

    /// Returns the last component.
    pub fn name(&self) -> &str {
        self.0.rsplit_once('/').map_or(&self.0, |(_, name)| name)
    }
}

/// The reason that a string is not a [`WirePath`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum InvalidPath {
    #[error("the path is empty")]
    Empty,
    #[error("the path is absolute")]
    Absolute,
    #[error("the path contains a NUL byte")]
    Nul,
    #[error("the path has an empty component")]
    EmptyComponent,
    #[error("the path has a `.` or `..` component")]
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
