//! Validated `ssh` executable path or command name.

use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

#[cfg(test)]
mod tests;

/// Absolute path to an `ssh` executable, or a bare program name resolved via `PATH`.
///
/// Relative paths are rejected because they would resolve to different executables depending on the working
/// directory, such as a file inside a downloaded project.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "String")]
pub struct SshProgram(PathBuf);

impl SshProgram {
    pub fn as_path(&self) -> &Path {
        &self.0
    }
}

/// Uses Windows' built-in `ssh.exe` by full path, because Git for Windows can put another `ssh.exe` earlier
/// on `PATH` that cannot talk to Windows' SSH agent.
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

/// Error returned when a string is not a valid [`SshProgram`].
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
