//! The `yonder sync` commands and `yonder path`.

use std::{
    io::{self, IsTerminal},
    path::{Path, PathBuf},
};

use clap::{Args, Subcommand};
use serde::de::DeserializeOwned;
use serde_json::{Value, json};

use super::paths::left_out_text;
use status::status_text;
use watching::{
    after_creation, after_start, last_flush_text, unfinished_text, warnings, watched_text,
};

use super::{Output, parse, table::table};
use crate::{
    config::ServerName,
    daemon::{self, Daemon, directory::StateDirectory},
    error::CliError,
    ipc::sync::{
        Creation, Deletion, Reports, ServerReport, Started, State, Stopped, SyncReport,
        SyncRequest, UnavailableServer, Watching,
    },
    sync::{name::SyncName, path::WirePath},
    transport::escape_controls,
};

mod status;
#[cfg(test)]
mod tests;
mod watching;

const CREATE_EXAMPLES: &str = "\
Examples:
  yonder sync create ./my-project --server devbox
  yonder sync create ./my-project --server devbox --server buildbox
  yonder sync create . --name my-feature --server devbox --json
  yonder sync create ./my-project --server devbox --no-watch
  yonder sync create ./my-feature --server devbox --base my-project

Error codes:
  directory-unusable       The directory does not exist, or cannot be read (exit code 2)
  directory-taken          Another sync has this directory, one inside it or one around it (2)
  directory-reserved       Yonder keeps files of its own in the directory or around it (2)
  sync-exists              Another sync on this machine has the name, or this one is watched and the
                           command has --no-watch (2)
  server-directory-exists  The server has a directory with this name that is not a sync (2)
  server-name-taken        The server has another sync with this name (2)
  server-not-found         The configuration has no server with that name (3)
  sync-not-found           There is no sync with the name of the base (3)
  base-not-on-server       A server of the new sync does not have the base (2)";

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
  deleting            The sync is deleted here. Yonder deletes it on the server by itself as soon as it
                      can. If something stands in the way, the warning below the list says what, and
                      otherwise nobody has to do anything
  local-root-missing  The directory on this machine is gone, or another one took its place
  orphan              The server has the sync, and this machine does not know it
  in-use              The server has the copy of a sync that knows it under another name, for example
                      because you renamed the server in the configuration. It is no orphan. Give the server
                      its old name back
  index-lost          The server has lost its list of the files that Yonder copied. `yonder sync
                      status` and `yonder flush` find this out, and this list does not

To clean up, look for local-root-missing and orphan.

WATCHED says whether Yonder notices changes in the directory and copies them by itself:
  yes       It does
  starting  The daemon has just started, and will do so in a moment
  no        The sync is stopped, or it was created or started with --no-watch
  failed    It cannot. The warning below the list says why, and what to do
After its own start, the daemon copies nothing to a server until a command has tried to reach that server,
as this one does. `yonder sync status` and `yonder verify` do not count, because they promise to change no
file.

LAST AUTOMATIC FLUSH says when Yonder last copied something by itself or found nothing new, and whether
that failed. The warning below the list then says why. The flushes of `yonder flush` do not count.

With --json, `watching` has the `state` on, starting, off or failed, and in the last case an `error`.
`automatic_flushes` has the `error` of the last one, or null when it worked. Both have a code, a message
and a hint. In the state deleting, `deletion_error` says in the same way why the last attempt failed.

Error codes in these places, apart from those of `yonder flush` and `yonder server check`:
  executable-bit-not-set
                      Only a new file on the server can get the executable bit, because the one that is there
                      belongs to another user, has another name or cannot be read. An automatic flush does
                      not replace it, and `yonder flush` does
  watch-unsupported   The directory is on a network drive or belongs to another system
  watch-limit         This system does not let you watch more directories
  watch-failed        This system could not watch the directory

Examples:
  yonder sync list
  yonder sync list --json";

const STATUS_HELP: &str = "\
What `yonder flush` would do on a server:
  create  Yonder has not copied the file or directory there yet
  change  The file differs there, or something else has changed or deleted there what Yonder copied, or
          it is a file on one side and a directory on the other
  remove  Yonder copied it, and it is gone from this machine, or something is in its place that
          Yonder cannot sync
  keep    Yonder copied it, and now a pattern leaves it out or it cannot be read here. It stays there,
          with the directories that hold it, and does not count as different. A flush fails while
          a file cannot be read

The path of a directory ends with `/`. The text names files before directories.

The command looks at everything that Yonder copied to a server, and changes nothing there. It reads only the
files that it has not read yet, or whose size, time or inode is new. `yonder verify` reads all of them.

Files that something else made there, such as build output, do not appear, even at a path that Yonder
would create. Yonder never replaces or deletes them. Only a file that is already the same as the one here
becomes Yonder's, as if Yonder had copied it.

The .yonderignore file:
  Yonder syncs everything except what the file `.yonderignore` at the root of the directory leaves
  out, including `.git` and hidden files. The file has the syntax of `.gitignore`, and upper and
  lower case differ on every system. Both ways in which Unicode writes an accent are the same. For
  example:

    .git
    output/
    *.log

  Yonder reads no other ignore file, neither `.gitignore` nor a `.yonderignore` further down. The
  file cannot be a link or larger than 1 MiB, and cannot have a `\\` inside `[...]` or after `**`,
  nor a character outside of ASCII inside `[...]`. If the file goes away, Yonder copies nothing until
  it is back or you say that nobody needs it. `yonder flush --help` has more about that.

What else is left out:
  Sockets, named pipes and devices, names that are not valid Unicode or too long for Linux, and files
  that cannot be read or change at that moment. On Windows also symlinks and junctions. The command
  names each of them with the reason.

Examples:
  yonder sync status my-project
  yonder sync status my-project --json

Error codes:
  ignore-file-unusable   `.yonderignore` has a mistake or cannot be read (exit code 6)
  ignore-file-gone       `.yonderignore` is gone, and a flush would copy what it left out (6)
  local-root-unreadable  The directory cannot be read (6)";

const STOP_EXAMPLES: &str = "\
Examples:
  yonder sync stop my-project";

const START_EXAMPLES: &str = "\
Examples:
  yonder sync start my-project
  yonder sync start my-project --no-watch

Error codes:
  local-root-missing  The directory is gone, or another one took its place (exit code 6)";

const DELETE_EXAMPLES: &str = "\
Examples:
  yonder sync delete my-project          Shows what would be deleted
  yonder sync delete my-project --yes    Deletes it
  yonder sync delete old-project --orphan devbox --yes

Error codes:
  confirmation-required  Nothing was deleted, because `--yes` was missing (exit code 2)
  program-running        A program of `yonder exec` did not end within 10 seconds (6)
  server-changed         The configuration of a server changed meanwhile, so the sync stays there (4)
  sync-in-use            The copy that --orphan names belongs to a sync of this machine (2)";

const PATH_EXAMPLES: &str = "\
Examples:
  yonder path my-project
  yonder path my-project --server devbox

`yonder exec` runs a command there. To do it with `ssh`, keep the path first. If `yonder path` fails,
nothing runs:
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
    /// Yonder then watches the directory. It copies the files in the background, and every later change
    /// about a second after it. The command does not wait for that. `yonder flush` does, and says whether
    /// everything has arrived.
    ///
    /// When you delete the directory while Yonder watches it, Yonder deletes the sync on every server
    /// without asking, as `yonder sync delete` does. That includes files that Yonder did not put there. A
    /// server that is away follows when it is back, and after a restart of the daemon only when a command
    /// has tried to reach it. Moving the directory to another drive counts too, because that deletes the
    /// original. Nothing is deleted when the directory was renamed, moved on the same drive or put in the
    /// recycle bin, or while the sync is stopped or the daemon does not run. With --no-watch, Yonder never
    /// deletes anything by itself.
    ///
    /// This goes on until `yonder sync stop`, as long as the daemon runs. After a restart of this machine,
    /// the next command that needs the daemon starts it again. A server gets changes again when a command
    /// has tried to reach it. After a lost connection, Yonder tries again after 15 seconds, or at once when
    /// something changes here. Each failed attempt doubles the wait, up to 5 minutes. A key that needs a touch
    /// asks for one at each attempt.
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
    /// run reads every file. Later ones read only the files that look changed, or that were new in the
    /// last run.
    ///
    /// For a sync that is watched, the command also says how much automatic flushes have sent, and which
    /// paths most often. A path that changes all the time may be missing in `.yonderignore`. In `most_sent` of
    /// the JSON, `count` can be lower than the real number, because Yonder counts only some paths at a time.
    ///
    /// The states are those of `yonder sync list`.
    #[command(after_help = STATUS_HELP)]
    Status(NameArgument),
    /// Stop a sync, and keep its files on the servers
    ///
    /// Yonder no longer watches the directory, and copies nothing more. A flush that a command started
    /// finishes first. An automatic one ends early, and what it has copied stays.
    ///
    /// The command waits up to a minute until the servers have confirmed the last changes. After a restart
    /// of the daemon, it connects to them for that. It warns when one has not confirmed them, because files
    /// can then still change there. With --json, `unfinished_servers` has
    /// these servers.
    ///
    /// On Windows, the directories above one that is watched cannot be renamed. On Linux, the file system
    /// with a watched directory cannot be unmounted. This command also lets go of them, and so does `yonder
    /// daemon stop` until the next command starts the daemon.
    ///
    /// A program that `yonder exec` runs in the directory of the sync goes on.
    #[command(after_help = STOP_EXAMPLES)]
    Stop(NameArgument),
    /// Start a sync that was stopped, or change whether it is watched
    ///
    /// Yonder watches the directory, and copies what has changed and every later change. With --no-watch,
    /// only `yonder flush` and `yonder exec` copy. The command can change that for a sync that is started
    /// too. If watching has failed, the command tries again at once.
    ///
    /// The command connects to the servers of a sync that it watches, and succeeds even when one does not
    /// answer. It warns about that server, and Yonder copies the files when the server is there again.
    #[command(after_help = START_EXAMPLES)]
    Start(StartArguments),
    /// Delete a sync with its directory on every server
    ///
    /// The directory on the server is deleted with everything in it, including files that Yonder did
    /// not put there, such as build output. The directory on this machine is never touched. Before
    /// that, the server ends the programs that `yonder exec` runs there, which can take 10 seconds.
    ///
    /// Without --yes the command deletes nothing. It fails, and says what it would delete. With --yes
    /// it first checks that every server answers, and deletes nothing if one does not, unless you add
    /// --skip-unreachable. If a server fails after that, Yonder tries again by itself until the sync is
    /// deleted there. `yonder sync list` shows that.
    ///
    /// Yonder never deletes what is mounted in the directory. It names the mount point, and goes on by
    /// itself within a few minutes after you unmount it.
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
    #[command(flatten)]
    watch: WatchArgument,
    /// An existing sync, so that files which are the same in both are not sent again
    ///
    /// Each server copies the files that both syncs have at the same path from its directory of that sync,
    /// which has to be on every server that you name. It checks the content of each file, and never changes
    /// the base. Yonder sends every other file as a whole, also a large one with a small change.
    ///
    /// A file from the base keeps the modification time that it has there, also when it is newer in your
    /// directory. A file that Yonder sends gets the time of its arrival. Where git does not say whether a file
    /// is executable, one from the base is as executable as it is there.
    ///
    /// Once a server has had every file, the two syncs have nothing to do with each other there. A base that is
    /// stopped still serves. If you delete it, Yonder sends the files that are still missing. For a sync that
    /// exists already, this option changes nothing.
    #[arg(long, value_name = "SYNC", value_parser = parse::<SyncName>)]
    base: Option<SyncName>,
    /// Also copy what something else than Yonder made in the base's directory on each server
    ///
    /// This happens once, before the new sync gets its directory on the server. Files and directories keep their
    /// times, and changed files of the new directory come after that. A directory into which Yonder puts files too, or
    /// from which you skip something, gets a new time, which says nothing about the other files in it. Links are
    /// made anew, so they are newer than what they point to. A program that compares times therefore sees the
    /// directory as if the files of the base had been switched in place. What a program wrote about the base's files
    /// comes along unchanged, and what has the path of the base's directory in it still leads there.
    ///
    /// What changes during the copy is left out as a whole, and named. So is what cannot be copied, such as a socket
    /// or what is mounted there. Files that Yonder put there stay behind, also when `.yonderignore` leaves them out
    /// now. The copy takes up the same space again. Yonder never copies into a directory that exists, so delete the
    /// sync and create it again to copy again.
    #[arg(long, requires = "base")]
    with_untracked: bool,
    /// A path that --with-untracked leaves behind, relative to the directory, which you can repeat
    ///
    /// Write `/` between the names. A path is no pattern, and stands for itself and everything in it.
    #[arg(long, value_name = "PATH", requires = "with_untracked",
        value_parser = |path: &str| parse::<WirePath>(path.trim_end_matches('/')))]
    skip_untracked: Vec<WirePath>,
}

#[derive(Debug, Args)]
pub struct StartArguments {
    #[command(flatten)]
    sync: NameArgument,
    #[command(flatten)]
    watch: WatchArgument,
}

#[derive(Debug, Args)]
struct WatchArgument {
    /// Copy only with `yonder flush` and `yonder exec`, and do not watch the directory
    ///
    /// Use this when the files on the server must not change by themselves, for example during a long
    /// test there.
    #[arg(long)]
    no_watch: bool,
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
            let Stopped { unfinished_servers } =
                ask(SyncRequest::Stop { name: name.clone() }).await?;
            Ok(Output {
                text: format!(
                    "Stopped {name}. Its files stay on the servers.{}",
                    unfinished_text(&unfinished_servers)
                ),
                json: json!({ "stopped": name, "unfinished_servers": unfinished_servers }),
            })
        }
        SyncCommand::Start(StartArguments {
            sync: NameArgument { name },
            watch,
        }) => {
            let request = SyncRequest::Start {
                name: name.clone(),
                is_watched: !watch.no_watch,
            };
            let started: Started = ask(request).await?;
            Ok(started_output(&name, &started))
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
        let path = escape_controls(&arguments.directory.display().to_string());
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
    let is_watched = !arguments.watch.no_watch;
    let request = SyncRequest::Create {
        name,
        directory,
        servers: arguments.servers.into_iter().collect(),
        is_watched,
        base: arguments.base.clone(),
        skipped: arguments.with_untracked.then_some(arguments.skip_untracked),
    };
    if arguments.with_untracked && io::stderr().is_terminal() {
        eprintln!("Copying what the base has besides the files of Yonder can take a while.");
    }
    let created: Creation = ask(request).await?;
    let mut text = creation_text(&created, is_watched, arguments.with_untracked);
    // A sync that exists keeps the base that it has got.
    let base = arguments.base.filter(|_| created.is_new);
    if let Some(base) = &base {
        text += &format!(
            "\n\nThe servers take the files that `{base}` has too from their copies of it."
        );
    }
    let mut not_copied = Vec::new();
    for (server, left_out) in &created.left_out {
        text += &left_out_text(server.as_str(), left_out);
        not_copied.push(json!({ "server": server, "left_out": left_out }));
    }
    let json = json!({
        "sync": sync_json(&created.sync),
        "created": created.is_new,
        "base": base,
        "servers": not_copied,
    });
    Ok(Output { text, json })
}

fn started_output(name: &SyncName, started: &Started) -> Output {
    let Started {
        watching,
        unavailable_servers,
        unfinished_servers,
    } = started;
    let text = format!("Started {name}. {}", after_start(name, watching));
    Output {
        text: with_server_warnings(text, unavailable_servers)
            + &unfinished_text(unfinished_servers),
        json: json!({
            "started": name,
            "watching": watching_json(watching),
            "unavailable_servers": unavailable_json(unavailable_servers),
            "unfinished_servers": unfinished_servers,
        }),
    }
}

fn creation_text(created: &Creation, is_watched: bool, with_untracked: bool) -> String {
    let text = sync_text(&created.sync);
    let next = after_creation(created, is_watched);
    if created.is_new {
        format!("Created {text}\n\n{next}")
    } else {
        let copied = if with_untracked {
            "\n\nNothing was copied on a server that had this sync already. To copy again, delete the sync first."
        } else {
            ""
        };
        format!("This sync exists already:\n\n{text}\n\n{next}{copied}")
    }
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
                    watched_text(sync.watching.as_ref()),
                    last_flush_text(server.automatic_flushes.as_ref()),
                    escape_controls(sync.directory.as_deref().unwrap_or("-")),
                ]
            })
        })
        .collect();
    let text = if rows.is_empty() {
        "There are no syncs. Create one with `yonder sync create <DIRECTORY> --server <SERVER>`."
            .to_owned()
    } else {
        let header = [
            "NAME",
            "SERVER",
            "STATE",
            "WATCHED",
            "LAST AUTOMATIC FLUSH",
            "DIRECTORY",
        ];
        table(header, &rows)
    };
    let owed = reports.syncs.iter().map(|sync| owed_text(sync, reports));
    with_warnings(text + &owed.collect::<String>(), reports)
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

/// Returns what follows the list about a sync that Yonder still deletes on servers. A warning says more about
/// each server that needs the user.
fn owed_text(sync: &SyncReport, reports: &Reports) -> String {
    let owing = sync.servers.iter().filter(|on| on.state == State::Deleting);
    let (waiting, others): (Vec<_>, Vec<_>) =
        owing.partition(|on| watching::waits_for_login(on, reports));
    let others: Vec<_> = others
        .into_iter()
        .filter(|on| watching::deletion_error(on, reports).is_none())
        .collect();
    let join = |servers: &[&ServerReport]| {
        let names: Vec<_> = servers.iter().map(|on| on.server.as_str()).collect();
        names.join(", ")
    };
    let mut text = String::new();
    if !others.is_empty() {
        text += &format!(
            "\n\n{} is deleted here. Yonder deletes it on {} by itself as soon as it can, so you do not have \
             to do anything.",
            sync.name,
            join(&others)
        );
    }
    if !waiting.is_empty() {
        text += &format!(
            "\n\n{} is deleted here. Yonder cannot delete it on {} before the login works.",
            sync.name,
            join(&waiting)
        );
    }
    text
}

/// Adds a warning for each server that did not answer, and for everything that keeps changes from being
/// copied.
fn with_warnings(text: String, reports: &Reports) -> String {
    let mut text = with_server_warnings(text, &reports.unavailable_servers);
    for (what, error) in warnings(reports) {
        text += &warning_text(&what, &error);
    }
    text
}

fn with_server_warnings(mut text: String, unavailable: &[UnavailableServer]) -> String {
    for UnavailableServer { server, error } in unavailable {
        text += &warning_text(server.as_str(), error);
    }
    text
}

fn warning_text(what: &str, error: &CliError) -> String {
    let hint = error.hint.iter().map(|hint| format!("\nhint: {hint}"));
    format!(
        "\n\nwarning: {what}: {}{}",
        error.message,
        hint.collect::<String>()
    )
}

/// Returns the name that `--json` prints too.
fn state_text(state: State) -> String {
    let name = json!(state);
    name.as_str().expect("a state is a string").to_owned()
}

fn reports_json(reports: &Reports) -> Value {
    let syncs: Vec<_> = reports.syncs.iter().map(sync_json).collect();
    let unavailable = unavailable_json(&reports.unavailable_servers);
    json!({ "syncs": syncs, "unavailable_servers": unavailable })
}

fn unavailable_json(unavailable: &[UnavailableServer]) -> Vec<Value> {
    let unavailable = unavailable.iter().map(|unavailable| {
        let mut fields = unavailable.error.json();
        fields["server"] = json!(unavailable.server);
        fields
    });
    unavailable.collect()
}

/// Returns the object that `--json` prints, with each error as everywhere else.
fn sync_json(sync: &SyncReport) -> Value {
    let mut document = json!(sync);
    if let Some(watching) = &sync.watching {
        document["watching"] = watching_json(watching);
    }
    for (index, on) in sync.servers.iter().enumerate() {
        let flushes = on.automatic_flushes.as_ref();
        if let Some(error) = flushes.and_then(|flushes| flushes.error.as_ref()) {
            document["servers"][index]["automatic_flushes"]["error"] = error.json();
        }
        if let Some(error) = &on.deletion_error {
            document["servers"][index]["deletion_error"] = error.json();
        }
    }
    document
}

fn watching_json(watching: &Watching) -> Value {
    match watching {
        Watching::Failed { error } => json!({ "state": "failed", "error": error.json() }),
        watching => json!(watching),
    }
}
