//! Errors as the command line reports them.

use std::io;

use serde::Serialize;

use crate::{
    config::ConfigError,
    daemon::DaemonError,
    server::ServeError,
    transport::{destination::Destination, error::ConnectError},
};

/// An error with a stable code for scripts, and a message and a hint for people.
#[derive(Debug, Serialize)]
pub struct CliError {
    pub code: &'static str,
    pub message: String,
    pub hint: Option<String>,
    #[serde(skip)]
    pub exit_code: u8,
}

impl CliError {
    pub fn unexpected(code: &'static str, message: String) -> Self {
        Self {
            code,
            message,
            hint: None,
            exit_code: 1,
        }
    }

    pub fn usage(message: String) -> Self {
        Self {
            code: "usage",
            message,
            hint: None,
            exit_code: 2,
        }
    }

    pub fn connect(error: &ConnectError, destination: &Destination) -> Self {
        Self {
            code: error.code(),
            message: error.to_string(),
            hint: Some(error.hint(destination)),
            exit_code: 4,
        }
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
                "Correct the file by hand. Yonder has not changed it.".to_owned(),
            ),
            ConfigError::ServerExists(name) => (
                "server-exists",
                2,
                format!("Choose another name, or run `yonder server remove {name}` first."),
            ),
            ConfigError::ServerNotFound(_) => (
                "server-not-found",
                3,
                "Run `yonder server list` to see the names.".to_owned(),
            ),
        };
        Self {
            code,
            message,
            hint: Some(hint),
            exit_code,
        }
    }
}

impl From<DaemonError> for CliError {
    fn from(error: DaemonError) -> Self {
        let message = error.to_string();
        let (code, hint) = match error {
            DaemonError::NoHomeDirectory(_) | DaemonError::StateDirectory { .. } => {
                return Self::unexpected("state-unavailable", message);
            }
            DaemonError::NotAnswering | DaemonError::EndpointFile { .. } => (
                "daemon-not-answering",
                "End the `yonder daemon run` process, and try again.",
            ),
            DaemonError::OtherBuild { .. } => {
                ("daemon-other-build", "Run `yonder daemon restart`.")
            }
            DaemonError::Start(_) => (
                "daemon-start-failed",
                "Run `yonder daemon run`, which shows what happens.",
            ),
            DaemonError::Stopped => ("daemon-stopped", "Run the command again."),
        };
        Self {
            code,
            message,
            hint: Some(hint.to_owned()),
            exit_code: 7,
        }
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
            format!("could not print the result: {error}"),
        )
    }
}
