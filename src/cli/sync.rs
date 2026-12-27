//! The `yonder sync` commands and `yonder path`.

use std::path::{Path, PathBuf};

use clap::{Args, Subcommand};
use serde::de::DeserializeOwned;
use serde_json::{Value, json};

use status::status_text;

use super::{Output, parse, table::table};
use crate::{
    config::ServerName,
    daemon::{self, Daemon, directory::StateDirectory},
    error::CliError,
    ipc::sync::{Creation, Deletion, Reports, State, SyncReport, SyncRequest},
    sync::name::SyncName,
    transport::escape_controls,
};

mod status;
#[cfg(test)]
mod tests;

const CREATE_EXAMPLES: &str = "\
Examples:
  yonder sync create ./my-project --server devbox
  yonder sync create ./my-project --server devbox --server buildbox
  yonder sync create . --name my-feature --server devbox --json

Error codes:
  directory-unusable       The directory does not exist, or cannot be read (exit code 2)
  directory-taken          Another sync has this directory, one inside it or one around it (2)
  sync-exists              Another sync on this machine has the name (2)
  sync-being-deleted       The deletion of a sync with this name was interrupted (2)
  server-directory-exists  The server has a directory with this name that is not a sync (2)
  server-name-taken        The server has another sync with this name (2)
  server-not-found         The configuration has no server with that name (3)";

const LIST_HELP: &str = "\
The list does not compare files, so `local_files` and `differences` in the JSON document are null.
`yonder sync status` compares them.

States of a sync on a server:
  connected           The server answers and has the sync
  flushing            As connected, and a flush runs or waits for its turn. If it never
                      ends, `yonder daemon restart` ends it with everything else that the daemon does
  disconnected        The server cannot be reached, refuses this client or fails. The warning below
                      the list says why
  not-created         The server does not have the sync or its directory. Run `yonder sync create` again
  stopped             `yonder sync stop` stopped the sync
  deleting            A deletion was interrupted. Run `yonder sync delete` again
  local-root-missing  The directory on this machine is gone, or another one took its place
  orphan              The server has the sync, and this machine does not know it
  index-lost          The server has lost its list of the files that Yonder copied. `yonder sync
                      status` and `yonder flush` find this out, and this list does not

To clean up, look for local-root-missing and orphan.

Examples:
  yonder sync list
  yonder sync list --json";

const STATUS_HELP: &str = "\
What `yonder flush` would do on a server:
  create  Yonder has not copied the file or directory there yet
  change  The file differs there, or it is a file on one side and a directory on the other
  remove  Yonder copied it, and it is gone from this machine, or something is in its place that
          Yonder cannot sync
  keep    Yonder copied it, and now a pattern leaves it out or it cannot be read here. It stays there,
          with the directories that hold it, and does not count as different. A flush fails while
          a file cannot be read

The path of a directory ends with `/`. The text names files before directories.

The command compares with Yonder's list of what it copied to a server, and does not look at the files
there. `yonder verify` does. Files that something else made there, such as build output, do not appear, even at a path that
Yonder would create. Yonder never replaces or deletes them. Only a file that is already the same as the
one here becomes Yonder's, as if Yonder had copied it.

The .yonderignore file:
  Yonder syncs everything except what the file `.yonderignore` at the root of the directory leaves
  out, including `.git` and hidden files. The file has the syntax of `.gitignore`, and upper and
  lower case differ on every system. For example:

    .git
    target/
    *.log

  Yonder reads no other ignore file, neither `.gitignore` nor a `.yonderignore` further down. The
  file cannot be a link or larger than 1 MiB, and cannot have a `\\` inside `[...]` or after `**`.

What else is left out:
  Sockets, named pipes and devices, names that are not valid Unicode or too long for Linux, and files
  that cannot be read or change at that moment. On Windows also symlinks and junctions. The command
  names each of them with the reason.

Examples:
  yonder sync status my-project
  yonder sync status my-project --json

Error codes:
  ignore-file-unusable   `.yonderignore` has a mistake or cannot be read (exit code 6)
  local-root-unreadable  The directory cannot be read (6)";

const STOP_EXAMPLES: &str = "\
Examples:
  yonder sync stop my-project";

const START_EXAMPLES: &str = "\
Examples:
  yonder sync start my-project

Error codes:
  local-root-missing  The directory is gone, or another one took its place (exit code 6)";

const DELETE_EXAMPLES: &str = "\
Examples:
  yonder sync delete my-project          Shows what would be deleted
  yonder sync delete my-project --yes    Deletes it
  yonder sync delete old-project --orphan devbox --yes

Error codes:
  confirmation-required  Nothing was deleted, because `--yes` was missing (exit code 2)";

const PATH_EXAMPLES: &str = "\
Examples:
  yonder path my-project
  yonder path my-project --server devbox

To run a command there, keep the path first. If `yonder path` fails, nothing runs:
  dir=$(yonder path my-project --server devbox) && ssh devbox \"cd '$dir' && make\"

Error codes:
  sync-not-created  The server does not have the sync or its directory (exit code 6)";

#[derive(Debug, Subcommand)]
pub enum SyncCommand {
    /// Create a sync between a directory and one or more servers
    ///
    /// Each server gets a directory with the name of the sync in its data root. The command first
    /// checks that every server answers, and creates nothing if one does not. If a server refuses or
    /// fails after that, the sync can exist on some servers only. The error says what to do.
    ///
    /// The command copies nothing. `yonder flush` does.
    ///
    /// Running the command again for a sync that exists succeeds. It only creates what is missing on the
    /// servers, and does not start a sync that is stopped.
    #[command(after_help = CREATE_EXAMPLES)]
    Create(CreateArguments),
    /// List every sync, with its state on each server
    ///
    /// The command asks every server in the configuration at the same time, and succeeds even when
    /// some do not answer. It says which ones and why.
    #[command(after_help = LIST_HELP)]
    List,
    /// Show which files and directories of a sync differ on each of its servers
    ///
    /// The command names some of them, and all of them with --json. It changes nothing. The first
    /// run reads every file. Later ones read only the files that have a new size or time, or that were
    /// new in the last run.
    ///
    /// The states are those of `yonder sync list`.
    #[command(after_help = STATUS_HELP)]
    Status(NameArgument),
    /// Stop a sync, and keep its files on the servers
    #[command(after_help = STOP_EXAMPLES)]
    Stop(NameArgument),
    /// Start a sync that was stopped
    #[command(after_help = START_EXAMPLES)]
    Start(NameArgument),
    /// Delete a sync with its directory on every server
    ///
    /// The directory on the server is deleted with everything in it, including files that Yonder did
    /// not put there, such as build output. The directory on this machine is never touched.
    ///
    /// Without --yes the command deletes nothing. It fails, and says what it would delete. With --yes
    /// it first checks that every server answers, and deletes nothing if one does not, unless you add
    /// --skip-unreachable. If a server fails after that, or the command is interrupted, run it again.
    ///
    /// Yonder never deletes what is mounted in the directory. It names the mount point, and you can
    /// unmount it and run the command again.
    #[command(after_help = DELETE_EXAMPLES)]
    Delete(DeleteArguments),
}

#[derive(Debug, Args)]
pub struct CreateArguments {
    /// The directory on this machine
    directory: PathBuf,
    /// A server from `yonder server list`. Repeat the option for several servers
    #[arg(long = "server", value_name = "SERVER", required = true, value_parser = parse::<ServerName>)]
    servers: Vec<ServerName>,
    /// The name of the sync, which is the name of the directory if you leave it out
    ///
    /// It has only lower-case letters, digits, `.`, `_` and `-`, and does not start with `.` or `-`.
    #[arg(long, value_parser = parse::<SyncName>)]
    name: Option<SyncName>,
}

#[derive(Debug, Args)]
pub struct NameArgument {
    /// The name of the sync, as `yonder sync list` shows it
    #[arg(value_parser = parse::<SyncName>)]
    name: SyncName,
}

#[derive(Debug, Args)]
pub struct DeleteArguments {
    #[command(flatten)]
    sync: NameArgument,
    /// Delete the directories, and not only show which ones they are
    #[arg(long)]
    yes: bool,
    /// Delete an orphan on this server, which is a sync that this machine does not know
    #[arg(long, value_name = "SERVER", value_parser = parse::<ServerName>)]
    orphan: Option<ServerName>,
    /// Forget the sync even if a server cannot be reached
    ///
    /// The directory on that server stays. If the server comes back, `yonder sync list` shows it as
    /// an orphan.
    #[arg(long, conflicts_with = "orphan")]
    skip_unreachable: bool,
}

#[derive(Debug, Args)]
#[command(after_help = PATH_EXAMPLES)]
pub struct PathArguments {
    #[command(flatten)]
    sync: NameArgument,
    /// The server, which you can leave out if the sync has only one
    #[arg(long, value_parser = parse::<ServerName>)]
    server: Option<ServerName>,
}

pub async fn execute(command: SyncCommand) -> Result<Output, CliError> {
    match command {
        SyncCommand::Create(arguments) => create(arguments).await,
        SyncCommand::List => {
            let reports: Reports = ask(SyncRequest::List).await?;
            Ok(Output {
                text: list_text(&reports),
                json: reports_json(&reports),
            })
        }
        SyncCommand::Status(NameArgument { name }) => {
            let reports: Reports = ask(SyncRequest::Status { name }).await?;
            let syncs = reports.syncs.iter().map(status_text).collect::<Vec<_>>();
            Ok(Output {
                text: with_warnings(syncs.join("\n"), &reports),
                json: reports_json(&reports),
            })
        }
        SyncCommand::Stop(NameArgument { name }) => {
            ask::<()>(SyncRequest::Stop { name: name.clone() }).await?;
            Ok(Output {
                text: format!("Stopped {name}. Its files stay on the servers."),
                json: json!({ "stopped": name }),
            })
        }
        SyncCommand::Start(NameArgument { name }) => {
            ask::<()>(SyncRequest::Start { name: name.clone() }).await?;
            Ok(Output {
                text: format!("Started {name}"),
                json: json!({ "started": name }),
            })
        }
        SyncCommand::Delete(arguments) => delete(arguments).await,
    }
}

pub async fn path(arguments: PathArguments) -> Result<Output, CliError> {
    let PathArguments {
        sync: NameArgument { name },
        server,
    } = arguments;
    let path: String = ask(SyncRequest::Path { name, server }).await?;
    Ok(Output {
        text: escape_controls(&path),
        json: json!({ "path": path }),
    })
}

async fn create(arguments: CreateArguments) -> Result<Output, CliError> {
    let directory = std::path::absolute(&arguments.directory).map_err(|error| {
        let path = arguments.directory.display();
        CliError::usage(format!("could not use the directory `{path}`: {error}"))
    })?;
    if directory.to_str().is_none() {
        let message = "the path of the directory is not valid Unicode";
        return Err(CliError::usage(message.to_owned()));
    }
    let name = match arguments.name {
        Some(name) => name,
        None => name_of(&directory)?,
    };
    let request = SyncRequest::Create {
        name,
        directory,
        servers: arguments.servers.into_iter().collect(),
    };
    let created: Creation = ask(request).await?;
    Ok(Output {
        text: creation_text(&created),
        json: json!({ "sync": created.sync, "created": created.is_new }),
    })
}

fn creation_text(Creation { sync, is_new }: &Creation) -> String {
    let (name, text) = (&sync.name, sync_text(sync));
    if *is_new {
        return format!(
            "Created {text}\n\nNothing has been copied yet. `yonder flush {name}` copies the files."
        );
    }
    let next = if sync.servers.iter().any(|on| on.state == State::Stopped) {
        format!(
            "It is stopped. After `yonder sync start {name}`, `yonder flush {name}` copies what its \
             servers do not have."
        )
    } else {
        format!("`yonder flush {name}` copies what its servers do not have.")
    };
    format!("This sync exists already:\n\n{text}\n\n{next}")
}

fn name_of(directory: &Path) -> Result<SyncName, CliError> {
    let name = directory.file_name().and_then(|name| name.to_str());
    let name = name.unwrap_or_default().to_owned();
    SyncName::try_from(name.clone()).map_err(|error| {
        let name = escape_controls(&name);
        CliError::usage(format!(
            "the directory's name `{name}` cannot be the name of the sync, so choose one with \
             `--name`: {error}"
        ))
    })
}

async fn delete(arguments: DeleteArguments) -> Result<Output, CliError> {
    let name = arguments.sync.name;
    let request = match arguments.orphan {
        Some(server) => SyncRequest::DeleteOrphan {
            name: name.clone(),
            server,
            is_confirmed: arguments.yes,
        },
        None => SyncRequest::Delete {
            name: name.clone(),
            skips_unreachable: arguments.skip_unreachable,
            is_confirmed: arguments.yes,
        },
    };
    let Deletion { deleted, skipped } = ask(request).await?;
    let mut text = format!("Deleted {name}");
    for directory in &deleted {
        let path = escape_controls(&directory.path);
        text += &format!("\n  {}  {path}", directory.server);
    }
    if !skipped.is_empty() {
        let servers: Vec<_> = skipped.iter().map(ServerName::as_str).collect();
        text += &format!(
            "\n\nwarning: could not reach {}, which may still have the directory",
            servers.join(", ")
        );
    }
    Ok(Output {
        text,
        json: json!({ "name": name, "deleted": deleted, "skipped": skipped }),
    })
}

/// Connects to the daemon, which is started if it is not running.
pub async fn connect() -> Result<Daemon, CliError> {
    let daemon = daemon::start(&StateDirectory::prepare()?).await?;
    Ok(daemon.require_our_build()?)
}

pub async fn ask<T: DeserializeOwned>(request: SyncRequest) -> Result<T, CliError> {
    connect().await?.ask(request).await
}

fn list_text(reports: &Reports) -> String {
    let rows: Vec<_> = reports
        .syncs
        .iter()
        .flat_map(|sync| {
            sync.servers.iter().map(|server| {
                [
                    sync.name.to_string(),
                    server.server.to_string(),
                    state_text(server.state),
                    escape_controls(sync.directory.as_deref().unwrap_or("-")),
                ]
            })
        })
        .collect();
    let text = if rows.is_empty() {
        "There are no syncs. Create one with `yonder sync create <DIRECTORY> --server <SERVER>`."
            .to_owned()
    } else {
        table(["NAME", "SERVER", "STATE", "DIRECTORY"], &rows)
    };
    with_warnings(text, reports)
}

fn sync_text(sync: &SyncReport) -> String {
    let directory = sync.directory.as_deref().unwrap_or("-");
    let rows: Vec<_> = sync
        .servers
        .iter()
        .map(|server| {
            [
                server.server.to_string(),
                state_text(server.state),
                escape_controls(server.path.as_deref().unwrap_or("-")),
            ]
        })
        .collect();
    format!(
        "{}\n  directory  {}\n\n{}",
        sync.name,
        escape_controls(directory),
        table(["SERVER", "STATE", "PATH"], &rows),
    )
}

/// Adds a warning for each server that did not answer.
fn with_warnings(mut text: String, reports: &Reports) -> String {
    for unavailable in &reports.unavailable_servers {
        let (server, error) = (&unavailable.server, &unavailable.error);
        text += &format!("\n\nwarning: {server}: {}", error.message);
        if let Some(hint) = &error.hint {
            text += &format!("\nhint: {hint}");
        }
    }
    text
}

/// Returns the name that `--json` prints too.
fn state_text(state: State) -> String {
    let name = json!(state);
    name.as_str().expect("a state is a string").to_owned()
}

fn reports_json(reports: &Reports) -> Value {
    let unavailable: Vec<_> = reports
        .unavailable_servers
        .iter()
        .map(|unavailable| {
            let mut fields = unavailable.error.json();
            fields["server"] = json!(unavailable.server);
            fields
        })
        .collect();
    json!({ "syncs": reports.syncs, "unavailable_servers": unavailable })
}
