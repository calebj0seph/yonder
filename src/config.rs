//! The configuration file, which holds the servers that a client knows.

use std::{
    collections::BTreeMap,
    fmt,
    fs::{self, File},
    io::{self, Write},
    path::{Path, PathBuf},
};

use etcetera::BaseStrategy;
use serde::{Deserialize, Serialize};
use toml_edit::{DocumentMut, Item, Table};

use crate::transport::{
    destination::Destination,
    program::SshProgram,
    remote::{DataRoot, RemoteCommand, SshCommand},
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
        parse(path, &read(path)?)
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

    /// Returns the command that starts `yonder serve` on a server.
    pub fn serve_command(&self, server: &Server) -> SshCommand {
        SshCommand::serve(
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
        document["servers"]
            .as_table_like_mut()
            .expect("the file has been parsed as a configuration")
            .remove(name.as_str());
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

    let text = read(path)?;
    let config = parse(path, &text)?;
    let mut document: DocumentMut =
        text.parse()
            .map_err(|source: toml_edit::TomlError| ConfigError::Invalid {
                path: path.to_owned(),
                source: source.into(),
            })?;
    change(&config, &mut document)?;
    replace(path, &document.to_string()).map_err(|source| io_error(path, source))
}

/// Replaces the content of a file in one step, so that an interruption leaves either the old or
/// the new content. A new file keeps the old one's permissions, and a symlink keeps its place.
fn replace(path: &Path, text: &str) -> io::Result<()> {
    let target = match fs::canonicalize(path) {
        Err(error) if error.kind() == io::ErrorKind::NotFound && !path.is_symlink() => {
            path.to_owned()
        }
        target => target?,
    };
    let directory = target.parent().expect("a file has a parent directory");
    let mut temporary =
        tempfile::Builder::new().make_in(directory, |path| File::create_new(path))?;
    if let Ok(metadata) = fs::metadata(&target) {
        temporary
            .as_file()
            .set_permissions(metadata.permissions())?;
    }
    temporary.write_all(text.as_bytes())?;
    temporary.as_file().sync_all()?;
    move_over(&temporary.into_temp_path(), &target)
}

/// Moves a file to the place of another file, which may be open in another program.
fn move_over(new: &Path, old: &Path) -> io::Result<()> {
    // Unlike `rename`, `ReplaceFile` keeps the old file's access rules. It fails when there is no
    // old file, and it can fail after it has removed the old file. Only then is `rename` safe.
    #[cfg(windows)]
    {
        let replaced = match (new.to_str(), old.to_str()) {
            (Some(new), Some(old)) => {
                winsafe::ReplaceFile(old, new, None, winsafe::co::REPLACEFILE::default())
                    .map_err(|error| io::Error::from_raw_os_error(error.raw().cast_signed()))
            }
            _ => Err(io::Error::other("the path is not valid Unicode")),
        };
        match replaced {
            Ok(()) => return Ok(()),
            Err(error) if old.try_exists()? => return Err(error),
            Err(_) => {}
        }
    }
    fs::rename(new, old)
}

/// Reads the configuration file. A file that does not exist is empty.
fn read(path: &Path) -> Result<String, ConfigError> {
    match fs::read_to_string(path) {
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(String::new()),
        result => result.map_err(|source| io_error(path, source)),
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
