//! The `yonder sync` commands and `yonder path`.

use std::{
    collections::BTreeSet,
    io::{self, IsTerminal},
    path::{Path, PathBuf},
};

use clap::{Args, Subcommand};
use serde::de::DeserializeOwned;
use serde_json::{Value, json};

use status::status_text;
use watching::{
    after_creation, after_start, last_flush_text, unfinished_text, warnings, watched_text,
};

use super::{HELP_TEMPLATE, Output, daemon::start, parse, paths::left_out_text, table::table};
use crate::{
    config::ServerName,
    daemon::{Daemon, directory::StateDirectory},
    error::CliError,
    ipc::sync::{
        Creation, Deletion, NewSync, Reports, Started, State, Stopped, SyncReport, SyncRequest,
        UnavailableServer, Watching,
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

Yonder copies everything in the directory, including `.git` and hidden files. To
exclude files, list them in `.yonderignore` first (see `yonder sync --help`).

What this changes on the servers:
  Deleting the local directory deletes the sync and its remote copies without
  prompting, including files that Yonder did not put there, such as build
  output:
  - Moving the directory to another drive counts as deleting it.
  - Renaming the directory, moving it on the same drive, or moving it to the
    recycle bin does not count.
  - Nothing is deleted with `--keep-remote` or `--no-watch`, while the sync is
    stopped, or while the daemon (Yonder's background process) is not running.
  - If a server is unreachable, Yonder deletes the remote copy there later.
  If you change a file on a server that Yonder copied there, the change is not
  kept. Yonder replaces the file when it changes locally, and `yonder flush` and
  `yonder exec` undo all changes to files that Yonder copied.";

const CREATE_HELP: &str = "\
This command does not wait for files to finish copying. Run `yonder flush` to
wait for them.

If a new server does not respond, nothing changes. You can run `yonder sync
create` again:
  - after a later failure, to finish creating the sync
  - with all existing and new servers, to add a server (`yonder sync delete`
    removes a server)
  - with the new path, the same `--name` and the same servers, after renaming
    the directory
  - with `--keep-remote`, to turn that on for an existing sync

Using `--base`:
  Every server for the new sync must already have the base sync, which is never
  modified. Files copied from the base keep their modification times, while
  files sent from the client get the time they arrive.

Using `--with-untracked`:
  Yonder copies these files once, before the new sync directory exists on the
  server. Anything that changes meanwhile is skipped and listed. Copied files
  keep their modification times.

Error codes:
  directory-unusable       The directory does not exist or cannot be read (exit
                           code 2)
  directory-taken          Another sync already uses this directory, a
                           subdirectory or a parent directory (2)
  directory-reserved       Yonder stores its own files in this directory, a
                           subdirectory or a parent directory (2)
  sync-exists              Another sync uses this name, this sync has servers
                           not listed here, or it is watched and `--no-watch`
                           was passed (2)
  server-directory-exists  The server already has something else with this name
                           (2)
  server-name-taken        The server already has a different sync with this
                           name (2)
  server-not-found         No server with that name is configured (3)
  sync-not-found           No sync exists with the name given to `--base` (3)
  base-not-on-server       A server for the new sync does not have the base
                           sync (2)
  sync-not-created         The sync has another server that still does not have
                           it (6)";

/// Help text for `yonder sync`, explaining `.yonderignore` for the sync commands.
pub const IGNORE_FILE_HELP: &str = "\
The .yonderignore file:
  Yonder copies everything in the directory, including `.git`, except what
  `.yonderignore` lists. Put `.yonderignore` at the root of the local
  directory. It uses `.gitignore` syntax, though Yonder does not read
  `.gitignore` itself:

    .git
    output/
    *.log

  List everything that is built or installed on the server. Otherwise, if the
  local directory has files at the same paths, a flush replaces the server's
  files that Yonder copied, and fails with `path-blocked` if the server has
  different files of its own there.
  Patterns are case-sensitive, and an accented letter matches whether Unicode
  writes it as one character or as two. Character classes (`[...]`) accept only
  ASCII characters.
  If `.yonderignore` disappears, Yonder stops copying until you restore it or
  run `yonder flush <NAME> --without-ignore-file`.";

const LIST_HELP: &str = "\
States that need no action:
  connected  The server responds and has the sync
  flushing   A flush is running or queued
  stopped    Stopped with `yonder sync stop`
  deleting   Yonder will delete the sync on this server as soon as it can. If
             something is in the way, a warning explains what

States that need your attention:
  local-root-missing  The local directory is gone, or another directory took its
                      place. If you deleted it, save what you need from the
                      server and run `yonder sync delete`. If you renamed it,
                      run `yonder sync create` with the new path and the same
                      `--name` and servers. With another name, Yonder creates a
                      second sync
  orphan              The server has a remote copy that belongs to no sync of
                      this client. Run
                      `yonder sync delete <NAME> --orphan <SERVER>` to delete
                      it
  disconnected        The server is unreachable or refused the connection. A
                      warning explains why
  not-created         The server does not have the sync. Run
                      `yonder sync create` again
  in-use              The server was renamed in the configuration. Restore its
                      old name

WATCHED (whether Yonder copies changes automatically):
  yes       Automatic copying is active
  starting  Automatic copying will start in a moment
  no        The sync is stopped, or uses `--no-watch` (only `yonder flush` and
            `yonder exec` copy changes)
  failed    Automatic copying does not work. A warning explains why and what to
            do

LAST AUTOMATIC FLUSH shows when Yonder last copied changes automatically, or
checked and found nothing new.

With `--json`, `keeps_remote` is true for a sync with `--keep-remote`.
`local_files` and `differences` are null, because only `yonder sync status`
compares files.

Error codes (in addition to those of `yonder flush` and `yonder server check`):
  executable-bit-not-set  Only a new file on the server can get the executable
                          bit. Run `yonder flush` to replace the file
  watch-unsupported       The directory is on a network drive or belongs to
                          another system
  watch-limit             The system will not allow watching more directories
  watch-failed            The system could not watch the directory";

const STATUS_HELP: &str = "\
What `yonder flush` would do on a server:
  create  Not yet copied to the server
  change  Changed locally, or modified or deleted on the server. Run
          `yonder verify` to tell these apart
  remove  Previously copied, but now gone locally or replaced by something
          Yonder cannot copy
  keep    Previously copied, but now excluded by `.yonderignore` or unreadable
          locally. It stays on the server, though a flush fails while a file
          cannot be read

Not shown:
  Files created on the server outside Yonder, such as build output. A flush
  never replaces or deletes them. However, if one matches the local file at the
  same path, Yonder adopts it and a later flush can replace or delete it.

Skipped paths (listed by this command):
  Sockets, named pipes, devices, names that are not valid Unicode or are too
  long for Linux, and (on Windows) junctions and symlinks to absolute paths.

On Windows, git can check out a symlink as a text file that contains the target.
If the target is a relative path, Yonder creates a symlink on the server, and
this command does not show the file as changed.

States are the same as in `yonder sync list`, plus two more:
  not-tried   Automatic copying has not started for this server yet. Run
              `yonder sync list`
  index-lost  The server lost its record of copied files. Run `yonder flush` to
              see what to do

This command also lists the files that automatic copying has sent most often.
It only reads files that appear changed or have not been read yet. Run
`yonder verify` to read every file.

Error codes:
  ignore-file-unusable   `.yonderignore` has an error or cannot be read (exit
                         code 6)
  ignore-file-gone       `.yonderignore` is missing, and a flush would copy
                         paths it excluded (6)
  local-root-unreadable  The local directory cannot be read (6)";

const STATUS_EXAMPLES: &str = "\
Examples:
  yonder sync status my-project";

const STOP_EXAMPLES: &str = "\
Examples:
  yonder sync stop my-project";

const STOP_HELP: &str = "\
Releasing directory handles:
  While a sync is watched, Windows prevents renaming parent directories above
  it, and Linux prevents unmounting its file system. This command releases the
  watch. `yonder daemon stop` does too, until the next command starts the
  daemon.";

const START_EXAMPLES: &str = "\
Examples:
  yonder sync start my-project
  yonder sync start my-project --no-watch
  yonder sync start my-project --keep-remote";

const START_HELP: &str = "\
Error codes:
  local-root-missing  The local directory is gone, or another directory took its
                      place (exit code 6)";

const DELETE_EXAMPLES: &str = "\
Examples:
  yonder sync delete my-project
  yonder sync delete my-project --yes
  yonder sync delete my-project --server devbox --yes
  yonder sync delete old-project --orphan devbox --yes";

const DELETE_HELP: &str = "\
If something is in the way:
  If a server is unreachable, nothing is deleted unless you pass
  `--skip-unreachable`. If a failure happens later, Yonder retries the deletion
  automatically. With `--orphan`, it does not, so run the command again.
  Before deleting, the server terminates any commands started by `yonder exec`,
  waiting up to 10 seconds.
  Anything mounted inside a remote copy stays untouched, and Yonder waits until
  you unmount it.

Error codes:
  confirmation-required  Nothing was deleted, because `--yes` was not passed
                         (exit code 2)
  program-running        A command started by `yonder exec` did not exit within
                         10 seconds (6)
  server-changed         A server's configuration changed during deletion, so
                         the remote copy there was left in place (4)
  sync-in-use            The remote copy named by `--orphan` belongs to a sync
                         of this client, so it is not an orphan (2)";

const PATH_EXAMPLES: &str = "\
Examples:
  yonder path my-project --server devbox

To run something in the remote copy, use `yonder exec`, which starts there:
  yonder exec my-project --server devbox \"make test\"

To reach the remote copy with `ssh` or `scp`, take the server's address from
`yonder server list`. They do not know the names that you gave servers in
Yonder.";

const PATH_HELP: &str = "\
Error codes:
  sync-not-created  The server does not have the sync or its directory (exit
                    code 6)";

#[derive(Debug, Subcommand)]
pub enum SyncCommand {
    /// Create a sync to copy a directory to one or more servers
    ///
    /// Yonder copies the directory to each server, then copies each change about a
    /// second after you save it. On a server, the remote copy is a directory named
    /// after the sync, such as `~/yonder/my-project`.
    #[command(
        verbatim_doc_comment,
        help_template = HELP_TEMPLATE,
        before_help = CREATE_EXAMPLES,
        after_long_help = CREATE_HELP
    )]
    Create(CreateArguments),

    /// List all syncs and their state on each server
    ///
    /// Queries every configured server. The command still succeeds if some servers do
    /// not respond, and reports which ones failed and why.
    #[command(verbatim_doc_comment, after_long_help = LIST_HELP)]
    List,

    /// Show differences between a local directory and its remote copies
    ///
    /// Lists a sample of changed paths, or all of them with `--json`. It modifies no
    /// files.
    #[command(
        verbatim_doc_comment,
        help_template = HELP_TEMPLATE,
        before_help = STATUS_EXAMPLES,
        after_long_help = STATUS_HELP
    )]
    Status(NameArgument),

    /// Stop a sync while keeping its remote copies
    ///
    /// Yonder stops copying changes, and `yonder flush` and `yonder exec` fail until
    /// you run `yonder sync start`. Commands already running under `yonder exec`
    /// continue.
    ///
    /// Waits up to a minute for servers to confirm the last changes, and warns about
    /// any server that does not, because files there may still be changing.
    #[command(
        verbatim_doc_comment,
        help_template = HELP_TEMPLATE,
        before_help = STOP_EXAMPLES,
        after_long_help = STOP_HELP
    )]
    Stop(NameArgument),

    /// Start a stopped sync, or turn automatic copying on or off
    ///
    /// Yonder watches the directory and copies any pending and future changes. If a
    /// server does not respond, this command warns and succeeds, and Yonder copies the
    /// files once the server is reachable again.
    ///
    /// If watching previously failed, this command retries immediately.
    ///
    /// After a lost connection, Yonder reconnects automatically, first after 15 seconds
    /// and later every 5 minutes. An SSH key that requires a touch will prompt each
    /// time, unless the sync runs with `--no-watch`.
    #[command(
        verbatim_doc_comment,
        help_template = HELP_TEMPLATE,
        before_help = START_EXAMPLES,
        after_long_help = START_HELP
    )]
    Start(StartArguments),

    /// Delete a sync and its remote copies
    ///
    /// Removes everything inside the remote copies, including files that Yonder did not
    /// put there, such as build output. The local directory is never touched.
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
    /// Local directory to sync
    directory: PathBuf,

    /// Target server (repeat for multiple servers)
    #[arg(long = "server", value_name = "SERVER", required = true, value_parser = parse::<ServerName>)]
    servers: Vec<ServerName>,

    /// Sync name [default: directory name]
    #[arg(long, value_parser = parse::<SyncName>)]
    name: Option<SyncName>,

    #[command(flatten)]
    watch: WatchArgument,

    /// Keep the remote copies when the local directory is
    /// deleted
    #[arg(long, verbatim_doc_comment)]
    keep_remote: bool,

    /// Reuse matching files from this existing sync on
    /// the server instead of uploading them again
    #[arg(long, verbatim_doc_comment, value_name = "SYNC", value_parser = parse::<SyncName>)]
    base: Option<SyncName>,

    /// Also copy what Yonder did not put into the base,
    /// such as build output
    #[arg(long, verbatim_doc_comment, requires = "base")]
    with_untracked: bool,

    /// Exclude a literal path from `--with-untracked`
    /// (not a pattern, spelled as on the server, repeat
    /// for multiple paths)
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

    /// Keep the remote copies when the local directory is
    /// deleted. With `=false`, they are deleted too.
    /// Without this option, the setting stays as it is
    #[arg(long, verbatim_doc_comment, value_name = "BOOL", num_args = 0..=1, require_equals = true,
        default_missing_value = "true", hide_possible_values = true)]
    keep_remote: Option<bool>,
}

#[derive(Debug, Args)]
struct WatchArgument {
    /// Copy only on `yonder flush` and `yonder exec`,
    /// for example during a long test on the server
    #[arg(long, verbatim_doc_comment)]
    no_watch: bool,
}

#[derive(Debug, Args)]
pub struct NameArgument {
    /// Sync name, as shown by `yonder sync list`
    #[arg(value_parser = parse::<SyncName>)]
    name: SyncName,
}

#[derive(Debug, Args)]
pub struct DeleteArguments {
    #[command(flatten)]
    sync: NameArgument,

    /// Confirm deletion (without this, the command fails
    /// and only lists what would be deleted)
    #[arg(long, verbatim_doc_comment)]
    yes: bool,

    /// Delete only the remote copy on this server
    /// (repeat for multiple servers)
    #[arg(long = "server", verbatim_doc_comment, value_name = "SERVER", conflicts_with = "orphan",
        value_parser = parse::<ServerName>)]
    servers: Vec<ServerName>,

    /// Delete the orphan with this name on this server
    /// (see `yonder sync list --help`)
    #[arg(long, verbatim_doc_comment, value_name = "SERVER", value_parser = parse::<ServerName>)]
    orphan: Option<ServerName>,

    /// Continue if a server is unreachable (an orphan
    /// stays on the server, or with `--server` Yonder
    /// deletes the remote copy later)
    #[arg(long, verbatim_doc_comment, conflicts_with = "orphan")]
    skip_unreachable: bool,
}

#[derive(Debug, Args)]
#[command(help_template = HELP_TEMPLATE, before_help = PATH_EXAMPLES, after_long_help = PATH_HELP)]
pub struct PathArguments {
    #[command(flatten)]
    sync: NameArgument,
    /// Server name (optional if the sync has only one)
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
            let texts: Vec<_> = reports.syncs.iter().map(status_text).collect();
            Ok(Output {
                text: with_warnings(texts.join("\n"), &reports),
                json: reports_json(&reports),
            })
        }

        SyncCommand::Stop(NameArgument { name }) => {
            let Stopped { unfinished_servers } =
                ask(SyncRequest::Stop { name: name.clone() }).await?;
            Ok(Output {
                text: format!(
                    "Stopped {name}. Its remote copies stay on the servers.{}",
                    unfinished_text(&unfinished_servers)
                ),
                json: json!({ "stopped": name, "unfinished_servers": unfinished_servers }),
            })
        }

        SyncCommand::Start(StartArguments {
            sync: NameArgument { name },
            watch,
            keep_remote,
        }) => {
            let request = SyncRequest::Start {
                name: name.clone(),
                is_watched: !watch.no_watch,
                keeps_remote: keep_remote,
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
        let message = "the directory path is not valid Unicode";
        return Err(CliError::usage(message.to_owned()));
    }

    let name = match arguments.name {
        Some(name) => name,
        None => name_of(&directory)?,
    };

    let is_watched = !arguments.watch.no_watch;
    let request = SyncRequest::Create(NewSync {
        name,
        directory,
        servers: arguments.servers.into_iter().collect(),
        is_watched,
        keeps_remote: arguments.keep_remote,
        base: arguments.base.clone(),
        skipped: arguments.with_untracked.then_some(arguments.skip_untracked),
    });

    if arguments.with_untracked && io::stderr().is_terminal() {
        eprintln!("Copying the files that Yonder did not put into the base can take a while.");
    }

    let created: Creation = ask(request).await?;
    let mut text = creation_text(&created, is_watched, arguments.with_untracked);

    // An existing sync keeps whatever base it already had (or none).
    let used_base = arguments.base.filter(|_| created.is_new);
    if let Some(base) = &used_base {
        text += &format!(
            "\n\nEach server will copy matching files from its own remote copy of `{base}`."
        );
    }

    let mut left_out_by_server = Vec::new();
    for (server, left_out) in &created.left_out {
        text += &left_out_text(&format!("on {server}"), left_out);
        left_out_by_server.push(json!({ "server": server, "left_out": left_out }));
    }

    let json = json!({
        "sync": sync_json(&created.sync),
        "created": created.is_new,
        "added": created.added,
        "base": used_base,
        "servers": left_out_by_server,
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
        return format!("Created {text}\n\n{next}");
    }

    let untracked_note = if with_untracked {
        "\n\nNothing was copied on servers that already had this sync. To copy again, delete the sync first."
    } else {
        ""
    };

    let heading = match &*created.added {
        [] => "This sync already exists".to_owned(),
        added => format!("Added {} to this sync", join(added)),
    };

    format!("{heading}:\n\n{text}\n\n{next}{untracked_note}")
}

fn name_of(directory: &Path) -> Result<SyncName, CliError> {
    let name = directory
        .file_name()
        .and_then(|name| name.to_str())
        .unwrap_or_default();
    SyncName::try_from(name.to_owned()).map_err(|error| {
        let name = escape_controls(name);
        CliError::usage(format!(
            "cannot use directory name `{name}` as the sync name (pass `--name` to choose one): \
             {error}"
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
        format!("Yonder no longer syncs {name}")
    } else {
        let (removed, remaining) = (join(removed), join(&deletion.remaining));
        format!("Removed {removed} from {name}, which continues on {remaining}")
    };

    for directory in &deletion.deleted {
        let path = escape_controls(&directory.path);
        text += &format!("\n  {}  {path}", directory.server);
    }

    if !deletion.missing.is_empty() {
        let missing = join(&deletion.missing);
        text += &format!(
            "\n\nwarning: {missing} did not have the remote copy, so nothing was deleted there. If `yonder sync list` \
             shows an orphan named {name}, a server's configuration has changed, and you can delete that \
             orphan with `--orphan`"
        );
    }

    if !deletion.skipped.is_empty() {
        let skipped = join(&deletion.skipped);
        text += &format!(
            "\n\nwarning: could not reach {skipped}, so the remote copy may still exist there"
        );

        if !deletion.owing.is_empty() {
            let owing = join(&deletion.owing);
            text += &format!(
                ". Yonder will delete it on {owing} as soon as the server is reachable again. If the server is \
                 gone for good, run `yonder server remove` for it"
            );
        }
    }

    text
}

/// Connects to the daemon, starting it first if it is not running.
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
        "No syncs configured. Create one with `yonder sync create <DIRECTORY> --server <SERVER>`."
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

    let owed: String = reports
        .syncs
        .iter()
        .map(|sync| owed_text(sync, reports))
        .collect();
    with_warnings(text + &owed, reports)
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

/// Formats the note appended to `yonder sync list` for a sync with pending server deletions. Warnings
/// give the details for servers that need user attention.
fn owed_text(sync: &SyncReport, reports: &Reports) -> String {
    let (waiting_for_login, others): (Vec<_>, Vec<_>) = sync
        .servers
        .iter()
        .filter(|on| on.state == State::Deleting)
        .partition(|on| watching::waits_for_login(on, reports));

    let automatic: Vec<_> = others
        .into_iter()
        .filter(|on| watching::deletion_error(on, reports).is_none())
        .collect();

    let mut text = String::new();
    if !automatic.is_empty() {
        // The warning about an unavailable server can ask the user to do something.
        let is_any_unavailable = automatic.iter().any(|on| {
            let mut unavailable = reports.unavailable_servers.iter();
            unavailable.any(|unavailable| unavailable.server == on.server)
        });
        let no_action = if is_any_unavailable {
            ""
        } else {
            ", so no action is needed"
        };

        text += &format!(
            "\n\nYonder will delete {} on {} automatically as soon as it can{no_action}.",
            sync.name,
            join(automatic.iter().map(|on| &on.server))
        );
    }

    if !waiting_for_login.is_empty() {
        text += &format!(
            "\n\nYonder cannot delete {} on {} until the SSH login works.",
            sync.name,
            join(waiting_for_login.iter().map(|on| &on.server))
        );
    }

    text
}

/// Appends warnings for unreachable servers and for any errors preventing changes from being copied.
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
    let hint: String = error
        .hint
        .iter()
        .map(|hint| format!("\nhint: {hint}"))
        .collect();
    format!("\n\nwarning: {what}: {}{hint}", error.message)
}

/// Returns the JSON string representation of `state` for use in text output as well.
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
    unavailable
        .iter()
        .map(|UnavailableServer { server, error }| {
            let mut fields = error.json();
            fields["server"] = json!(server);
            fields
        })
        .collect()
}

/// Serialises `sync` for `--json`, formatting nested `CliError` fields with [`CliError::json`].
fn sync_json(sync: &SyncReport) -> Value {
    let mut document = json!(sync);
    if let Some(watching) = &sync.watching {
        document["watching"] = watching_json(watching);
    }

    for (index, on) in sync.servers.iter().enumerate() {
        if let Some(flushes) = &on.automatic_flushes
            && let Some(error) = &flushes.error
        {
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
