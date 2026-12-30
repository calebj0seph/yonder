//! The `yonder sync` commands and `yonder path`.

use std::{
    collections::BTreeSet,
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

use super::{HELP_TEMPLATE, Output, daemon::start, parse, table::table};
use crate::{
    config::ServerName,
    daemon::{Daemon, directory::StateDirectory},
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
  yonder sync create . --name my-feature --server devbox
  yonder sync create ./my-feature --server devbox --base my-project

Everything is copied, also `.git` and hidden files. To leave something out, list
it in a `.yonderignore` file first, as `yonder sync --help` explains.

WARNING: You can lose files on the servers
  Deleting the directory here deletes the sync on every server without asking,
  with files that Yonder did not put there, such as build output.
  - Moving the directory to another drive counts as deleting it.
  - Renaming it, or moving it on the same drive or to the recycle bin, does not
    count.
  - Nothing is deleted with --no-watch, while the sync is stopped, or while the
    daemon (Yonder's background process) does not run.
  - A server that is away deletes its files later.
  Changes to copied files on a server get lost too. Yonder replaces a file there
  when it changes here, and `yonder flush` and `yonder exec` undo all changes.";

const CREATE_HELP: &str = "\
Only `yonder flush` waits for the files.

If a new server does not answer, nothing changes. Run the command again:
  - after a later failure, to finish
  - with all old and new servers, to add one. `yonder sync delete` removes one
  - with the new path, the same --name and servers, after you renamed the
    directory

More about --base:
  Every server needs the base, which never changes. A file from it keeps its
  time, and a sent one gets the time of its arrival.

More about --with-untracked:
  The copy happens once, before the new directory exists. What changes meanwhile
  is left out and named. Files keep their times.

Error codes:
  directory-unusable       The directory does not exist, or cannot be read (exit
                           code 2)
  directory-taken          Another sync has this directory, one inside it or one
                           around it (2)
  directory-reserved       Yonder keeps files of its own in the directory or
                           around it (2)
  sync-exists              Another sync here has the name, or this one has more
                           servers, or is watched and the command has --no-watch
                           (2)
  server-directory-exists  The server has a directory with this name that is not
                           a sync (2)
  server-name-taken        The server has another sync with this name (2)
  server-not-found         The configuration has no server with that name (3)
  sync-not-found           There is no sync with the name of the base (3)
  base-not-on-server       A server of the new sync does not have the base (2)";

/// The help of `yonder sync`, because every command for a sync goes by the file.
pub const IGNORE_FILE_HELP: &str = "\
The .yonderignore file:
  Yonder copies everything, also `.git`, except what this file lists. Put it at
  the root of the directory. It has the syntax of `.gitignore`, which Yonder
  does not read:

    .git
    output/
    *.log

  List what is built or installed on the server. If it exists here too, a flush
  puts back the files from here.
  Case counts, and both Unicode forms of an accent are the same. `[...]` takes
  only ASCII. If the file goes away, nothing is copied until it is back or you
  run `yonder flush <NAME> --without-ignore-file`.";

const LIST_HELP: &str = "\
States in which you do not have to do anything:
  connected  The server answers and has the sync
  flushing   A flush runs or waits for its turn
  stopped    `yonder sync stop` stopped the sync
  deleting   Yonder deletes the sync on this server as soon as it can. If
             something is in the way, a warning says what

States that need you:
  local-root-missing  The directory here is gone, or another one took its place.
                      Put it back, run `yonder sync create` with its new
                      path, or save what you need from the server and run
                      `yonder sync delete`
  orphan              The server has a sync that this machine does not know.
                      `yonder sync delete <NAME> --orphan <SERVER>` deletes it
                      with its files
  disconnected        The server cannot be reached, or refuses. A warning says
                      why
  not-created         The server does not have the sync. Run
                      `yonder sync create` again
  in-use              The server has a new name in the configuration. Give the
                      old name back

WATCHED, whether Yonder copies changes by itself:
  yes       It does
  starting  It will soon, because the daemon has just started
  no        The sync is stopped, or only `yonder flush` and `yonder exec` copy,
            because of --no-watch
  failed    It cannot. A warning says why, and what to do

LAST AUTOMATIC FLUSH is when Yonder copied something by itself, or found nothing
new.

With --json, `local_files` and `differences` are null, because only
`yonder sync status` compares files.

Error codes, apart from those of `yonder flush` and `yonder server check`:
  executable-bit-not-set  Only a new file on the server can get the executable
                          bit. `yonder flush` replaces the file
  watch-unsupported       The directory is on a network drive or belongs to
                          another system
  watch-limit             This system does not let you watch more directories
  watch-failed            This system could not watch the directory";

const STATUS_HELP: &str = "\
What `yonder flush` would do on a server:
  create  Yonder has not copied the file or directory there yet
  change  It changed here, or something changed or deleted it there.
          `yonder verify` tells these apart
  remove  Yonder copied it, and it is gone here, or something is in its place
          that Yonder cannot copy
  keep    Yonder copied it, and `.yonderignore` leaves it out now, or it cannot
          be read here. It stays there. A flush fails while a file cannot be
          read

What the command does not show:
  Files that something else made on the server, such as build output. A flush
  never replaces or deletes them. But one that is the same as the file here
  becomes Yonder's, and a later flush can replace or delete it.

What Yonder cannot copy:
  Sockets, named pipes and devices, names that are not valid Unicode or too long
  for Linux, and on Windows symlinks and junctions. The command names them.

The states are those of `yonder sync list`, and two more:
  not-tried   Nothing is copied there by itself yet. Run `yonder sync list`
  index-lost  The server has lost its list of the files that Yonder copied.
              `yonder flush` says what to do

The command also names what automatic copying has sent most often.

The command reads only files that look changed or that it has not read yet.
`yonder verify` reads all of them.

Error codes:
  ignore-file-unusable   `.yonderignore` has a mistake or cannot be read (exit
                         code 6)
  ignore-file-gone       `.yonderignore` is gone, and a flush would copy what it
                         left out (6)
  local-root-unreadable  The directory cannot be read (6)";

const STATUS_EXAMPLES: &str = "\
Examples:
  yonder sync status my-project";

const STOP_EXAMPLES: &str = "\
Examples:
  yonder sync stop my-project";

const STOP_HELP: &str = "\
If you cannot rename or unmount a directory:
  On Windows, the directories above a watched one cannot be renamed. On Linux,
  its file system cannot be unmounted. This command lets go of them. So does
  `yonder daemon stop`, until the next command starts the daemon.";

const START_EXAMPLES: &str = "\
Examples:
  yonder sync start my-project
  yonder sync start my-project --no-watch";

const START_HELP: &str = "\
Error codes:
  local-root-missing  The directory is gone, or another one took its place (exit
                      code 6)";

const DELETE_EXAMPLES: &str = "\
Examples:
  yonder sync delete my-project
  yonder sync delete my-project --yes
  yonder sync delete my-project --server devbox --yes
  yonder sync delete old-project --orphan devbox --yes";

const DELETE_HELP: &str = "\
If something is in the way:
  If a server is away, nothing is deleted without --skip-unreachable. After a
  later failure, Yonder tries again.
  The server first ends what `yonder exec` runs there, within 10 seconds.
  What is mounted there stays. Yonder waits until you unmount it.

Error codes:
  confirmation-required  Nothing was deleted, because `--yes` was missing (exit
                         code 2)
  program-running        A program of `yonder exec` did not end within 10
                         seconds (6)
  server-changed         The configuration of a server changed meanwhile, so the
                         sync stays there (4)
  sync-in-use            The copy that --orphan names belongs to a sync of this
                         machine (2)";

const PATH_EXAMPLES: &str = "\
Examples:
  yonder path my-project --server devbox

To use the path with `ssh`, store it in a variable first. Nothing runs then if
`yonder path` fails:
  dir=$(yonder path my-project --server devbox) &&
    ssh devbox \"cd '$dir' && make\"";

const PATH_HELP: &str = "\
Error codes:
  sync-not-created  The server does not have the sync or its directory (exit
                    code 6)";

#[derive(Debug, Subcommand)]
pub enum SyncCommand {
    /// Create a sync, which copies a directory to one or more servers
    ///
    /// Yonder copies the directory to each server, and then every change about a
    /// second after it. On a server, the files are in a directory with the name of the
    /// sync, such as `~/yonder/my-project`.
    #[command(
        verbatim_doc_comment,
        help_template = HELP_TEMPLATE,
        before_help = CREATE_EXAMPLES,
        after_long_help = CREATE_HELP
    )]
    Create(CreateArguments),
    /// List every sync, with its state on each server
    ///
    /// The command asks every server in the configuration. It succeeds even when some
    /// do not answer, and says which ones and why.
    #[command(verbatim_doc_comment, after_long_help = LIST_HELP)]
    List,
    /// Show what differs between a directory and its copies
    ///
    /// The command names some of the paths, and all of them with --json. It changes
    /// nothing.
    #[command(
        verbatim_doc_comment,
        help_template = HELP_TEMPLATE,
        before_help = STATUS_EXAMPLES,
        after_long_help = STATUS_HELP
    )]
    Status(NameArgument),
    /// Stop a sync, and keep its files on the servers
    ///
    /// Yonder copies nothing more, and `yonder flush` and `yonder exec` fail until
    /// `yonder sync start`. A program that `yonder exec` runs already goes on.
    ///
    /// The command waits up to a minute for the servers to confirm the last changes. It
    /// warns about a server that has not, because files can still change there.
    #[command(
        verbatim_doc_comment,
        help_template = HELP_TEMPLATE,
        before_help = STOP_EXAMPLES,
        after_long_help = STOP_HELP
    )]
    Stop(NameArgument),
    /// Start a stopped sync, or change whether it is watched
    ///
    /// Yonder watches the directory, and copies what has changed and every later
    /// change. If a server does not answer, the command warns and succeeds, and Yonder
    /// copies the files when the server is there again.
    ///
    /// If watching has failed, this command tries again at once.
    ///
    /// After a lost connection, Yonder tries again by itself, first after 15 seconds
    /// and later every 5 minutes. A key that needs a touch asks for one each time.
    /// With --no-watch, that does not happen.
    #[command(
        verbatim_doc_comment,
        help_template = HELP_TEMPLATE,
        before_help = START_EXAMPLES,
        after_long_help = START_HELP
    )]
    Start(StartArguments),
    /// Delete a sync with its directory on every server
    ///
    /// This deletes everything in the directory there, also files that Yonder did not
    /// put there, such as build output. The directory here is never touched.
    #[command(
        verbatim_doc_comment,
        help_template = HELP_TEMPLATE,
        before_help = DELETE_EXAMPLES,
        after_long_help = DELETE_HELP
    )]
    Delete(DeleteArguments),
}

#[derive(Debug, Args)]
pub struct CreateArguments {
    /// The directory on this machine
    directory: PathBuf,
    /// A server. Repeat this for several
    #[arg(long = "server", value_name = "SERVER", required = true, value_parser = parse::<ServerName>)]
    servers: Vec<ServerName>,
    /// The name of the sync [default: the directory's]
    #[arg(long, value_parser = parse::<SyncName>)]
    name: Option<SyncName>,
    #[command(flatten)]
    watch: WatchArgument,
    /// Copy files that this sync already has from its
    /// directory on the server, and do not send them
    #[arg(long, verbatim_doc_comment, value_name = "SYNC", value_parser = parse::<SyncName>)]
    base: Option<SyncName>,
    /// Also copy what Yonder did not put into the base,
    /// such as build output
    #[arg(long, verbatim_doc_comment, requires = "base")]
    with_untracked: bool,
    /// Leave this path out of --with-untracked. It is no
    /// pattern. Repeat this for several
    #[arg(long, verbatim_doc_comment, value_name = "PATH", requires = "with_untracked",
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
    /// Copy only with `yonder flush` and `yonder exec`,
    /// for example during a long test on the server
    #[arg(long, verbatim_doc_comment)]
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
    /// Delete it. Without this, the command fails and only
    /// says what it would delete
    #[arg(long, verbatim_doc_comment)]
    yes: bool,
    /// Delete only the copy on this server. Repeat this for
    /// several
    #[arg(long = "server", verbatim_doc_comment, value_name = "SERVER", conflicts_with = "orphan",
        value_parser = parse::<ServerName>)]
    servers: Vec<ServerName>,
    /// Delete an orphan, which this machine does not know
    #[arg(long, value_name = "SERVER", value_parser = parse::<ServerName>)]
    orphan: Option<ServerName>,
    /// Go on when a server is away. An orphan stays there,
    /// but with --server, Yonder deletes the copy later
    #[arg(long, verbatim_doc_comment, conflicts_with = "orphan")]
    skip_unreachable: bool,
}

#[derive(Debug, Args)]
#[command(help_template = HELP_TEMPLATE, before_help = PATH_EXAMPLES, after_long_help = PATH_HELP)]
pub struct PathArguments {
    #[command(flatten)]
    sync: NameArgument,
    /// The server. A sync with only one does not need this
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
        "added": created.added,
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
        let what = match &*created.added {
            [] => "This sync exists already".to_owned(),
            added => format!("Added {} to this sync", join(added)),
        };
        format!("{what}:\n\n{text}\n\n{next}{copied}")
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
    let removed = BTreeSet::from_iter(arguments.servers);
    let request = match arguments.orphan {
        Some(server) => SyncRequest::DeleteOrphan {
            name: name.clone(),
            server,
            is_confirmed: arguments.yes,
        },
        None => SyncRequest::Delete {
            name: name.clone(),
            servers: removed.clone(),
            skips_unreachable: arguments.skip_unreachable,
            is_confirmed: arguments.yes,
        },
    };
    let deletion: Deletion = ask(request).await?;
    Ok(Output {
        text: deletion_text(&name, &removed, &deletion),
        json: json!({
            "name": name,
            "removed": removed,
            "deleted": deletion.deleted,
            "skipped": deletion.skipped,
            "owing": deletion.owing,
            "missing": deletion.missing,
            "remaining": deletion.remaining,
        }),
    })
}

fn join<'a>(servers: impl IntoIterator<Item = &'a ServerName>) -> String {
    let names: Vec<_> = servers.into_iter().map(ServerName::as_str).collect();
    names.join(", ")
}

fn deletion_text(name: &SyncName, removed: &BTreeSet<ServerName>, deletion: &Deletion) -> String {
    let mut text = if removed.is_empty() && deletion.missing.is_empty() {
        format!("Deleted {name}")
    } else if removed.is_empty() {
        format!("Yonder does not sync {name} any more")
    } else {
        let (removed, remaining) = (join(removed), join(&deletion.remaining));
        format!("Removed {removed} from {name}, which goes on with {remaining}")
    };
    for directory in &deletion.deleted {
        let path = escape_controls(&directory.path);
        text += &format!("\n  {}  {path}", directory.server);
    }
    if !deletion.missing.is_empty() {
        let missing = join(&deletion.missing);
        text += &format!(
            "\n\nwarning: {missing} did not have the copy, so nothing was deleted there. If `yonder sync list` \
             shows an orphan called {name}, the configuration of a server has changed, and `--orphan` deletes the copy"
        );
    }
    if !deletion.skipped.is_empty() {
        let skipped = join(&deletion.skipped);
        text +=
            &format!("\n\nwarning: could not reach {skipped}, which may still have the directory");
        if !deletion.owing.is_empty() {
            let owing = join(&deletion.owing);
            text += &format!(
                ". Yonder deletes it on {owing} as soon as the server is back. If the server is gone for good, \
                 run `yonder server remove` for it"
            );
        }
    }
    text
}

/// Connects to the daemon, which is started if it is not running.
pub async fn connect() -> Result<Daemon, CliError> {
    let daemon = start(&StateDirectory::prepare()?).await?;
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
            "\n\nYonder deletes {} on {} by itself as soon as it can, so you do not have to do anything.",
            sync.name,
            join(&others)
        );
    }
    if !waiting.is_empty() {
        text += &format!(
            "\n\nYonder cannot delete {} on {} before the login works.",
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
