//! Validated sync names.

use std::{fmt, path::Path};

use serde::{Deserialize, Serialize};

#[cfg(test)]
mod tests;

/// Maximum length in bytes, leaving room for a file extension within the 255-byte file name limit.
const MAX_LENGTH: usize = 100;

/// Name of a sync, also used as its directory name on every server.
///
/// Contains only lower-case ASCII letters, digits, `.`, `_` and `-`, so it cannot escape the data root.
/// Cannot start with `.`, so it never collides with `.yonder`, nor with `-`, so no command parses it as an
/// option.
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
    "a sync name may contain only lower-case letters, digits, `.`, `_` and `-`, must not start \
     with `.` or `-`, and can be at most {MAX_LENGTH} characters long"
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
