//! Reading and editing the configuration file holding a client's configured servers.

use std::{
    collections::BTreeMap,
    fmt,
    fs::{self, File},
    io,
    path::{Path, PathBuf},
};

use etcetera::BaseStrategy;
use serde::{Deserialize, Serialize, de::Error};
use toml_edit::{DocumentMut, Item, Table};

use crate::{
    replace::replace_and_keep_access,
    transport::{
        destination::Destination,
        program::SshProgram,
        remote::{DataRoot, RemoteCommand, SshCommand},
        stream::MAX_CONNECTIONS,
    },
};

#[cfg(test)]
mod tests;

/// The content of the configuration file.
#[derive(Debug, Default, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    /// Default `ssh` program for servers that do not configure their own.
    pub ssh: Option<SshProgram>,
    #[serde(default)]
    pub max_connections: MaxConnections,
    #[serde(default)]
    pub servers: BTreeMap<ServerName, Server>,
}

/// Maximum number of SSH connections to one server that carry its syncs together, from 1 to
/// [`MAX_CONNECTIONS`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
#[serde(try_from = "i64")]
pub struct MaxConnections(u8);

#[derive(Debug, thiserror::Error)]
#[error("`max_connections` must be a number from 1 to {MAX_CONNECTIONS}")]
pub struct InvalidMaxConnections;

impl TryFrom<i64> for MaxConnections {
    type Error = InvalidMaxConnections;

    fn try_from(count: i64) -> Result<Self, InvalidMaxConnections> {
        u8::try_from(count)
            .ok()
            .filter(|count| (1..=MAX_CONNECTIONS).contains(&usize::from(*count)))
            .map(Self)
            .ok_or(InvalidMaxConnections)
    }
}

impl MaxConnections {
    pub fn get(self) -> usize {
        self.0.into()
    }
}

impl Default for MaxConnections {
    fn default() -> Self {
        Self(1)
    }
}

/// How to reach one server and where it keeps its syncs.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Server {
    pub destination: Destination,
    pub root: DataRoot,
    #[serde(default)]
    pub remote_command: RemoteCommand,

    /// The `ssh` program for this server.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ssh: Option<SshProgram>,

    /// Number of SSH connections the daemon keeps ready for `yonder exec` on this server.
    ///
    /// Because each connection has already logged in, any caller that can reach the daemon can run a
    /// command on the server without another login or touching a key that requires one.
    #[serde(default, skip_serializing_if = "ReadyCount::is_zero")]
    pub exec_ready: ReadyCount,
}

/// Settings that determine which server data root a server name reaches and how it connects. Two routes
/// are equal only when they reach the same data root in the same way.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Route {
    destination: Destination,
    root: DataRoot,
    remote_command: RemoteCommand,
    /// Effective `ssh` program for this server (per-server, global or default).
    ssh: SshProgram,
}

/// Number of idle connections kept ready for `yonder exec`, up to [`MAX_READY`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "i64")]
pub struct ReadyCount(u8);

/// Maximum value of `exec_ready`. Each ready connection holds one local `ssh` process and two processes
/// on the server.
const MAX_READY: u8 = 8;

#[derive(Debug, thiserror::Error)]
#[error("`exec_ready` must be a number from 0 to {MAX_READY}")]
pub struct InvalidReadyCount;

impl TryFrom<i64> for ReadyCount {
    type Error = InvalidReadyCount;

    fn try_from(count: i64) -> Result<Self, InvalidReadyCount> {
        u8::try_from(count)
            .ok()
            .filter(|count| *count <= MAX_READY)
            .map(Self)
            .ok_or(InvalidReadyCount)
    }
}

impl ReadyCount {
    pub fn get(self) -> usize {
        self.0.into()
    }

    fn is_zero(&self) -> bool {
        self.0 == 0
    }
}

/// Validated server name consisting of ASCII lower-case letters, digits, `.`, `_` and `-`, starting with
/// a lower-case letter or digit.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(try_from = "String")]
pub struct ServerName(String);

impl ServerName {
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for ServerName {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.pad(&self.0)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[error(
    "server names may only contain lower-case letters, digits, `.`, `_` and `-`, \
     and must start with a lower-case letter or digit"
)]
pub struct InvalidServerName;

impl TryFrom<String> for ServerName {
    type Error = InvalidServerName;

    fn try_from(name: String) -> Result<Self, InvalidServerName> {
        let is_lowercase_or_digit = |c: char| c.is_ascii_lowercase() || c.is_ascii_digit();
        let is_allowed = |c: char| is_lowercase_or_digit(c) || "._-".contains(c);

        if name.starts_with(is_lowercase_or_digit) && name.chars().all(is_allowed) {
            Ok(Self(name))
        } else {
            Err(InvalidServerName)
        }
    }
}

/// Error returned when reading or updating the configuration fails.
#[derive(Debug, thiserror::Error)]
pub enum ConfigError {
    #[error("could not find your home directory: {0}")]
    NoHomeDirectory(#[from] etcetera::HomeDirError),
    #[error("could not use the configuration file `{}`: {source}", .path.display())]
    Io { path: PathBuf, source: io::Error },
    #[error("the configuration file `{}` is not valid: {source}", .path.display())]
    Invalid {
        path: PathBuf,
        source: toml_edit::de::Error,
    },
    #[error("the configuration file `{}` is missing", .0.display())]
    Missing(PathBuf),
    #[error("there is already a server called `{0}`")]
    ServerExists(ServerName),
    #[error("there is no server called `{0}`")]
    ServerNotFound(ServerName),
}

/// Returns the default configuration file path: `%APPDATA%\yonder\config.toml` on Windows, and
/// `$XDG_CONFIG_HOME/yonder/config.toml` or `~/.config/yonder/config.toml` elsewhere.
pub fn default_path() -> Result<PathBuf, ConfigError> {
    let directory = etcetera::choose_base_strategy()?.config_dir();
    Ok(directory.join("yonder").join("config.toml"))
}

impl Config {
    /// Loads the configuration file, returning an empty [`Config`] if the file does not exist.
    pub fn load(path: &Path) -> Result<Self, ConfigError> {
        Ok(Self::find(path)?.unwrap_or_default())
    }

    /// Reads the configuration file, or returns `None` when it does not exist.
    pub fn find(path: &Path) -> Result<Option<Self>, ConfigError> {
        read(path)?.map(|text| parse(path, &text)).transpose()
    }

    pub fn server(&self, name: &ServerName) -> Result<&Server, ConfigError> {
        self.servers
            .get(name)
            .ok_or_else(|| ConfigError::ServerNotFound(name.clone()))
    }

    /// Returns the `ssh` program to use for a server.
    pub fn ssh_program(&self, server: &Server) -> SshProgram {
        let configured = server.ssh.as_ref().or(self.ssh.as_ref());
        configured.cloned().unwrap_or_default()
    }

    /// Returns the [`Route`] for `name`, or `None` if `name` is not configured.
    pub fn route(&self, name: &ServerName) -> Option<Route> {
        let server = self.servers.get(name)?;

        // Destructure every field so adding a setting forces a decision on whether it affects the route.
        let Server {
            destination,
            root,
            remote_command,
            ssh: _,
            exec_ready: _,
        } = server.clone();

        Some(Route {
            destination,
            root,
            remote_command,
            ssh: self.ssh_program(server),
        })
    }

    /// Returns the command that starts `yonder serve` on a server.
    pub fn serve_command(&self, server: &Server) -> SshCommand {
        SshCommand::serve(
            &self.ssh_program(server),
            &server.destination,
            &server.remote_command,
            &server.root,
        )
    }

    /// Returns the command that starts `yonder exec-helper` on a server.
    pub fn helper_command(&self, server: &Server) -> SshCommand {
        SshCommand::exec_helper(
            &self.ssh_program(server),
            &server.destination,
            &server.remote_command,
            &server.root,
        )
    }
}

/// Adds a server to the configuration file, creating the file if it does not exist.
pub fn add_server(path: &Path, name: &ServerName, server: &Server) -> Result<(), ConfigError> {
    edit(path, |config, document| {
        if config.servers.contains_key(name) {
            return Err(ConfigError::ServerExists(name.clone()));
        }

        let entry = toml_edit::ser::to_document(server).expect("a server is a table of strings");
        document
            .entry("servers")
            .or_insert_with(|| {
                let mut servers = Table::new();
                // Omit the `[servers]` header because it contains only sub-tables.
                servers.set_implicit(true);
                Item::Table(servers)
            })
            .as_table_like_mut()
            .expect("the file has been parsed as a configuration")
            .insert(name.as_str(), Item::Table(entry.as_table().clone()));

        Ok(())
    })
}

/// Removes a server from the configuration file.
pub fn remove_server(path: &Path, name: &ServerName) -> Result<(), ConfigError> {
    edit(path, |config, document| {
        config.server(name)?;

        // The parser attaches comments at the top of the file to the first entry, so removing that entry can
        // remove them too.
        let is_comment_or_blank =
            |line: &&str| line.trim().is_empty() || line.trim_start().starts_with('#');
        let text = document.to_string();
        let top_comments: String = text
            .split_inclusive('\n')
            .take_while(is_comment_or_blank)
            .collect();

        document["servers"]
            .as_table_like_mut()
            .expect("the file has been parsed as a configuration")
            .remove(name.as_str());

        if !document.to_string().starts_with(&top_comments) {
            document.decor_mut().set_prefix(top_comments);
        }

        Ok(())
    })
}

/// Updates the configuration file. Comments and layout stay, but line endings become LF.
///
/// A separate lock file serialises concurrent edits, because the configuration file itself is replaced
/// on save.
fn edit(
    path: &Path,
    change: impl FnOnce(&Config, &mut DocumentMut) -> Result<(), ConfigError>,
) -> Result<(), ConfigError> {
    let _lock = lock(path).map_err(|source| io_error(path, source))?;

    let text = read(path)?.unwrap_or_default();
    let config = parse(path, &text)?;
    let mut document: DocumentMut =
        text.parse()
            .map_err(|source: toml_edit::TomlError| ConfigError::Invalid {
                path: path.to_owned(),
                source: source.into(),
            })?;

    change(&config, &mut document)?;
    replace_and_keep_access(path, document.to_string().as_bytes())
        .map_err(|source| io_error(path, source))
}

fn lock(path: &Path) -> io::Result<File> {
    if let Some(directory) = path.parent() {
        fs::create_dir_all(directory)?;
    }

    let file = File::create(path.with_extension("lock"))?;
    file.lock()?;
    Ok(file)
}

fn read(path: &Path) -> Result<Option<String>, ConfigError> {
    match fs::read_to_string(path) {
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
        // `read_to_string` reports text that is not UTF-8 as `InvalidData`.
        Err(error) if error.kind() == io::ErrorKind::InvalidData => Err(ConfigError::Invalid {
            path: path.to_owned(),
            source: Error::custom("it is not UTF-8 text"),
        }),
        result => result.map(Some).map_err(|source| io_error(path, source)),
    }
}

fn parse(path: &Path, text: &str) -> Result<Config, ConfigError> {
    toml_edit::de::from_str(text).map_err(|source| ConfigError::Invalid {
        path: path.to_owned(),
        source,
    })
}

fn io_error(path: &Path, source: io::Error) -> ConfigError {
    ConfigError::Io {
        path: path.to_owned(),
        source,
    }
}
