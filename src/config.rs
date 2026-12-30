//! The configuration file, which holds the servers that a client knows.

use std::{
    collections::BTreeMap,
    fmt,
    fs::{self, File},
    io,
    path::{Path, PathBuf},
};

use etcetera::BaseStrategy;
use serde::{Deserialize, Deserializer, Serialize, de::Error};
use toml_edit::{DocumentMut, Item, Table};

use crate::{
    replace::replace_and_keep_access,
    transport::{
        destination::Destination,
        program::SshProgram,
        remote::{DataRoot, RemoteCommand, SshCommand},
    },
};

#[cfg(test)]
mod tests;

/// The content of the configuration file.
#[derive(Debug, Default, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    /// The `ssh` program for each server that does not name its own.
    pub ssh: Option<SshProgram>,
    #[serde(default)]
    pub servers: BTreeMap<ServerName, Server>,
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
    /// How many connections the daemon keeps ready for the next `yonder exec` on this server.
    ///
    /// Each one has already logged in, so whoever can use the daemon starts a program there without another
    /// login, and without a touch of a key that asks for one.
    #[serde(default, skip_serializing_if = "ReadyCount::is_zero")]
    pub exec_ready: ReadyCount,
    /// How many connections carry a large file, beside the one for everything else. With 1, that one does it.
    #[serde(
        default = "one",
        deserialize_with = "connection_count",
        skip_serializing_if = "is_one"
    )]
    pub connections: u8,
}

fn one() -> u8 {
    1
}

fn is_one(count: &u8) -> bool {
    *count == 1
}

/// With 16, even a line of 1 Gbps with a round trip of 200 ms is full.
fn connection_count<'de, D: Deserializer<'de>>(deserializer: D) -> Result<u8, D::Error> {
    let count = u8::deserialize(deserializer)?;
    let is_valid = (1..=16).contains(&count);
    let invalid = || D::Error::custom("`connections` has to be a number from 1 to 16");
    is_valid.then_some(count).ok_or_else(invalid)
}

/// What decides which copy of a sync a server name leads to, and how. Two are equal only when both lead to the
/// same data root in the same way.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Route {
    destination: Destination,
    root: DataRoot,
    remote_command: RemoteCommand,
    /// The program that connects, whether the server names its own or not.
    ssh: SshProgram,
}

/// The number of connections that wait for a program, up to [`MAX_READY`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "i64")]
pub struct ReadyCount(u8);

/// Each connection costs a process of `ssh` here and two processes on the server.
const MAX_READY: u8 = 8;

#[derive(Debug, thiserror::Error)]
#[error("`exec_ready` has to be a number from 0 to {MAX_READY}")]
pub struct InvalidReadyCount;

impl TryFrom<i64> for ReadyCount {
    type Error = InvalidReadyCount;

    fn try_from(count: i64) -> Result<Self, InvalidReadyCount> {
        let count = u8::try_from(count).ok().filter(|count| *count <= MAX_READY);
        count.map(Self).ok_or(InvalidReadyCount)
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

/// The name that the user gives a server. It has only lower-case letters, digits, `.`, `_` and
/// `-`, and starts with a letter or a digit.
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
    "a name has only lower-case letters, digits, `.`, `_` and `-`, \
     and starts with a letter or a digit"
)]
pub struct InvalidServerName;

impl TryFrom<String> for ServerName {
    type Error = InvalidServerName;

    fn try_from(name: String) -> Result<Self, InvalidServerName> {
        let is_alphanumeric = |c: char| c.is_ascii_lowercase() || c.is_ascii_digit();
        if name.starts_with(is_alphanumeric)
            && name
                .chars()
                .all(|c| is_alphanumeric(c) || "._-".contains(c))
        {
            Ok(Self(name))
        } else {
            Err(InvalidServerName)
        }
    }
}

/// The reason that the configuration could not be read or changed.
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

/// Returns the place of the configuration file. It is `%APPDATA%\yonder\config.toml` on Windows,
/// and `$XDG_CONFIG_HOME/yonder/config.toml` or `~/.config/yonder/config.toml` elsewhere.
pub fn default_path() -> Result<PathBuf, ConfigError> {
    let directory = etcetera::choose_base_strategy()?.config_dir();
    Ok(directory.join("yonder").join("config.toml"))
}

impl Config {
    /// Reads the configuration file. A file that does not exist holds no servers.
    pub fn load(path: &Path) -> Result<Self, ConfigError> {
        Ok(Self::find(path)?.unwrap_or_default())
    }

    /// Reads the configuration file, or returns `None` when it does not exist.
    pub fn find(path: &Path) -> Result<Option<Self>, ConfigError> {
        let text = read(path)?;
        text.map(|text| parse(path, &text)).transpose()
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

    /// Returns how a name leads to a server.
    pub fn route(&self, name: &ServerName) -> Option<Route> {
        let server = self.servers.get(name)?;
        // This names every field, so whoever adds a setting has to decide whether it leads elsewhere.
        let Server {
            destination,
            root,
            remote_command,
            ssh: _,
            exec_ready: _,
            connections: _,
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

/// Adds a server to the configuration file, which is created when it does not exist.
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
                // Leaves out the header of a table that holds nothing but tables.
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
        // The parser counts the comments at the top of the file as a part of what comes first, so they can go with it.
        let is_comment = |line: &&str| line.trim().is_empty() || line.trim_start().starts_with('#');
        let text = document.to_string();
        let top: String = text.split_inclusive('\n').take_while(is_comment).collect();
        document["servers"]
            .as_table_like_mut()
            .expect("the file has been parsed as a configuration")
            .remove(name.as_str());
        if !document.to_string().starts_with(&top) {
            document.decor_mut().set_prefix(top);
        }
        Ok(())
    })
}

/// Changes the configuration file and keeps the user's comments and layout.
///
/// The lock keeps two commands that run at the same time from losing each other's change. It is
/// on a file of its own, because the configuration file is replaced.
fn edit(
    path: &Path,
    change: impl FnOnce(&Config, &mut DocumentMut) -> Result<(), ConfigError>,
) -> Result<(), ConfigError> {
    let lock = || {
        if let Some(directory) = path.parent() {
            fs::create_dir_all(directory)?;
        }
        let file = File::create(path.with_extension("lock"))?;
        file.lock()?;
        Ok(file)
    };
    let _lock = lock().map_err(|source| io_error(path, source))?;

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

fn read(path: &Path) -> Result<Option<String>, ConfigError> {
    match fs::read_to_string(path) {
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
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
