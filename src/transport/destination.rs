//! The type for the place that `ssh` connects to.

use std::fmt;

use serde::{Deserialize, Serialize};

#[cfg(test)]
mod tests;

/// An SSH destination, such as `devbox`, `user@host` or `ssh://user@host:2222`.
///
/// Only letters, digits and `. _ - + @ : / [ ] %` are allowed, and neither the user nor the
/// host starts with `-`. The `ssh://` form cannot have `%` or `+`, because `ssh` decodes them
/// there into other characters. `ssh` therefore cannot read a destination as an option, and a
/// `ProxyCommand` in the user's SSH configuration cannot run part of one as a shell command.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "String")]
pub struct Destination(String);

impl Destination {
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for Destination {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0)
    }
}

/// The reason that a string is not a [`Destination`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum InvalidDestination {
    #[error("the user or the host is empty")]
    Empty,
    #[error("the user or the host starts with `-`")]
    LeadingDash,
    #[error(
        "{0:?} is not allowed. Use `user@host`, or a host alias from your SSH configuration file"
    )]
    Character(char),
}

impl TryFrom<String> for Destination {
    type Error = InvalidDestination;

    fn try_from(destination: String) -> Result<Self, InvalidDestination> {
        let uri = destination.strip_prefix("ssh://");
        let is_allowed = |c: char| {
            c.is_ascii_alphanumeric()
                || "._-@:/[]".contains(c)
                || (uri.is_none() && "+%".contains(c))
        };
        if let Some(character) = destination.chars().find(|&c| !is_allowed(c)) {
            return Err(InvalidDestination::Character(character));
        }
        let address = uri.unwrap_or(&destination);
        // A user name may contain `@`, so the host follows the last one.
        let (user, host) = match address.rsplit_once('@') {
            Some((user, host)) => (Some(user), host),
            None => (None, address),
        };
        for part in user.into_iter().chain([host]) {
            if part.is_empty() {
                return Err(InvalidDestination::Empty);
            }
            if part.starts_with('-') {
                return Err(InvalidDestination::LeadingDash);
            }
        }
        Ok(Self(destination))
    }
}
