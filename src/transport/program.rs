//! The type for the `ssh` program that Yonder runs.

use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

#[cfg(test)]
mod tests;

/// An absolute path to an `ssh` program, or the name of one in the PATH.
///
/// A relative path is refused, because it would name another program in each directory, such as
/// one inside a project that the user downloaded.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "String")]
pub struct SshProgram(PathBuf);

impl SshProgram {
    pub fn as_path(&self) -> &Path {
        &self.0
    }
}

/// Windows' own `ssh.exe` is named by its path, because Git for Windows can put another `ssh.exe`
/// first in the PATH, and that one cannot reach Windows' SSH agent.
impl Default for SshProgram {
    #[cfg(windows)]
    fn default() -> Self {
        let windows = std::env::var_os("SystemRoot").unwrap_or_else(|| r"C:\Windows".into());
        Self(PathBuf::from(windows).join(r"System32\OpenSSH\ssh.exe"))
    }

    #[cfg(not(windows))]
    fn default() -> Self {
        Self(PathBuf::from("ssh"))
    }
}

/// The reason that a string is not an [`SshProgram`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[error("the `ssh` program must be an absolute path or a program name without a directory")]
pub struct InvalidSshProgram;

impl TryFrom<String> for SshProgram {
    type Error = InvalidSshProgram;

    fn try_from(program: String) -> Result<Self, InvalidSshProgram> {
        let path = PathBuf::from(program);
        let is_bare_name = path.file_name() == Some(path.as_os_str());
        if path.is_absolute() || is_bare_name {
            Ok(Self(path))
        } else {
            Err(InvalidSshProgram)
        }
    }
}
