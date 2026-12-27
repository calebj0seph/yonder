//! The type for the name of a sync.

use std::{fmt, path::Path};

use serde::{Deserialize, Serialize};

#[cfg(test)]
mod tests;

/// Leaves room for an extension within the 255 bytes that a file name can have.
const MAX_LENGTH: usize = 100;

/// The name of a sync, which is also the name of its directory on every server.
///
/// It has only lower-case letters, digits, `.`, `_` and `-`, so it cannot lead out of the data
/// root. It does not start with a dot, so it can never be `.yonder`, nor with `-`, so that no
/// command reads it as an option.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(try_from = "String")]
pub struct SyncName(String);

impl SyncName {
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl AsRef<Path> for SyncName {
    fn as_ref(&self) -> &Path {
        self.0.as_ref()
    }
}

impl fmt::Display for SyncName {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[error(
    "the name of a sync has only lower-case letters, digits, `.`, `_` and `-`, does not start with \
     `.` or `-`, and has at most {MAX_LENGTH} characters"
)]
pub struct InvalidSyncName;

impl TryFrom<String> for SyncName {
    type Error = InvalidSyncName;

    fn try_from(name: String) -> Result<Self, InvalidSyncName> {
        let is_allowed =
            |c: char| c.is_ascii_lowercase() || c.is_ascii_digit() || "._-".contains(c);
        if (1..=MAX_LENGTH).contains(&name.len())
            && !name.starts_with(['.', '-'])
            && name.chars().all(is_allowed)
        {
            Ok(Self(name))
        } else {
            Err(InvalidSyncName)
        }
    }
}
