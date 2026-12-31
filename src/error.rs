//! Errors as the command line reports them.

use std::{borrow::Cow, io};

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::{
    config::ConfigError,
    daemon::{DaemonError, registry::OpenError},
    server::ServeError,
    transport::{destination::Destination, error::ConnectError},
};

/// Hint shown when syncs still reference a server that is missing from the configuration.
pub const MISSING_SERVER_ADVICE: &str = "\
Add the server again under this name. If the server is gone for good, remove it from each sync that \
uses it with `yonder sync delete <NAME> --server <SERVER> --skip-unreachable`. If a sync has no \
other servers, leave out `--server` to delete the whole sync.";

/// Error code when a server is missing from the configuration.
pub const SERVER_NOT_FOUND: &str = "server-not-found";

/// Exit code for errors when a server cannot be reached.
pub const UNAVAILABLE: u8 = 4;

/// Error code when the configuration file does not exist.
pub const CONFIG_MISSING: &str = "config-missing";

/// Hint shown when a server's disk is full.
pub const DISK_FULL_HINT: &str = "Free some space on the server's disk and try again. Yonder keeps 16 MiB free for its own file lists.";

/// An error with a stable code for scripts, and a message and a hint for people. The daemon sends
/// its errors to the command in this form.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CliError {
    pub code: Cow<'static, str>,
    pub message: String,
    pub hint: Option<String>,
    pub exit_code: u8,
}

impl CliError {
    pub fn new(code: &'static str, exit_code: u8, message: String, hint: String) -> Self {
        Self {
            code: code.into(),
            message,
            hint: Some(hint),
            exit_code,
        }
    }

    pub fn unexpected(code: &'static str, message: String) -> Self {
        Self {
            code: code.into(),
            message,
            hint: None,
            exit_code: 1,
        }
    }

    /// Returns the JSON object that `--json` prints, without the exit code.
    pub fn json(&self) -> Value {
        json!({ "code": self.code, "message": self.message, "hint": self.hint })
    }

    pub fn usage(message: String) -> Self {
        Self {
            code: "usage".into(),
            message,
            hint: None,
            exit_code: 2,
        }
    }

    pub fn connect(error: &ConnectError, destination: &Destination) -> Self {
        Self::new(
            error.code(),
            UNAVAILABLE,
            error.to_string(),
            error.hint(destination),
        )
    }
}

impl From<ConfigError> for CliError {
    fn from(error: ConfigError) -> Self {
        let message = error.to_string();

        let (code, exit_code, hint) = match error {
            ConfigError::NoHomeDirectory(_) | ConfigError::Io { .. } => {
                return Self::unexpected("config-unavailable", message);
            }
            ConfigError::Invalid { .. } => (
                "config-invalid",
                2,
                "Fix the configuration file manually. Yonder has not changed it.".to_owned(),
            ),
            ConfigError::Missing(_) => (
                CONFIG_MISSING,
                2,
                "Restore the file, because Yonder's list of servers is in it. If you no longer \
                 have any servers, create an empty file at that path."
                    .to_owned(),
            ),
            ConfigError::ServerExists(name) => (
                "server-exists",
                2,
                format!("Choose another name, or run `yonder server remove {name}` first."),
            ),
            ConfigError::ServerNotFound(_) => (
                SERVER_NOT_FOUND,
                3,
                "Run `yonder server list` to see the configured servers.".to_owned(),
            ),
        };

        Self::new(code, exit_code, message, hint)
    }
}

impl From<DaemonError> for CliError {
    fn from(error: DaemonError) -> Self {
        let message = error.to_string();

        let (code, hint) = match error {
            DaemonError::Config(error) => return error.into(),
            DaemonError::Registry {
                source: OpenError::TooNew(_),
                ..
            } => {
                let hint = "Use that version or a newer one, on this machine and on every server.";
                return Self::new("state-unavailable", 1, message, hint.to_owned());
            }
            DaemonError::Registry {
                source: OpenError::Damaged(_),
                ..
            } => {
                let hint = "Fix the file, or restore a backup of it. Do not delete it, because \
                            Yonder would lose its list of syncs, and their servers would then \
                            refuse to sync with this machine.";
                return Self::new("state-unavailable", 1, message, hint.to_owned());
            }
            DaemonError::NoHomeDirectory(_)
            | DaemonError::StateDirectory { .. }
            | DaemonError::Registry { .. } => {
                return Self::unexpected("state-unavailable", message);
            }
            DaemonError::NotAnswering | DaemonError::EndpointFile { .. } => (
                "daemon-not-answering",
                "Terminate the `yonder daemon run` process, then try again.",
            ),
            DaemonError::OtherBuild { .. } => (
                "daemon-other-build",
                "Run `yonder daemon restart`. This also stops running flushes and every program \
                     started by `yonder exec`.",
            ),
            DaemonError::Start(_) => (
                "daemon-start-failed",
                "Run `yonder daemon run` to see the daemon's log output in this terminal.",
            ),
            DaemonError::Stopped => ("daemon-stopped", "Run the command again."),
        };

        Self::new(code, 7, message, hint.to_owned())
    }
}

impl From<ServeError> for CliError {
    fn from(error: ServeError) -> Self {
        Self::unexpected("serve-failed", error.to_string())
    }
}

impl From<io::Error> for CliError {
    fn from(error: io::Error) -> Self {
        Self::unexpected(
            "output-failed",
            format!("could not write the output: {error}"),
        )
    }
}
