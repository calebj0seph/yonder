//! The type for a path that crosses the connection.

use serde::{Deserialize, Serialize};

#[cfg(test)]
mod tests;

/// A path relative to the root of a synced directory, with `/` between its components.
///
/// Every path from the other side is parsed by this type, and decoding one from a message
/// validates it. No component is empty, `.` or `..`, and the path has no NUL byte.
///
/// Every other name is allowed because Linux can store it, including names with a special
/// meaning on Windows, such as `C:` or a name with a backslash.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "String")]
pub struct WirePath(String);

impl WirePath {
    pub fn as_str(&self) -> &str {
        &self.0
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
        for component in path.split('/') {
            match component {
                "" => return Err(InvalidPath::EmptyComponent),
                "." | ".." => return Err(InvalidPath::DotComponent),
                _ => {}
            }
        }
        Ok(Self(path))
    }
}
