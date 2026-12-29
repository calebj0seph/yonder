//! The type for the random IDs of clients and syncs.

use serde::{Deserialize, Serialize};

/// A random ID, written as 32 lower-case hexadecimal digits.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(try_from = "String")]
pub struct Id(String);

impl Id {
    /// The number of digits.
    pub const LENGTH: usize = 32;

    pub fn as_str(&self) -> &str {
        &self.0
    }

    pub fn random() -> Self {
        Self(crate::ipc::random_hex().expect("the operating system provides random bytes"))
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[error("an ID has 32 lower-case hexadecimal digits")]
pub struct InvalidId;

impl TryFrom<String> for Id {
    type Error = InvalidId;

    fn try_from(id: String) -> Result<Self, InvalidId> {
        let is_digit = |byte: u8| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte);
        if id.len() == Self::LENGTH && id.bytes().all(is_digit) {
            Ok(Self(id))
        } else {
            Err(InvalidId)
        }
    }
}
