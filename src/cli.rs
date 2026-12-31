//! Command-line parsing, output formatting and exit codes.

use std::{
    io::{self, Write},
    process::ExitCode,
    sync::OnceLock,
    time::Duration,
};

use clap::{Args, Parser, Subcommand};
use serde_json::{Value, json};
use tokio::runtime;

use crate::{error::CliError, transport::remote::DataRoot};
use daemon::{DAEMON_HELP, DaemonCommand};
use exec::{ExecArguments, HelperArguments};
use flush::{FlushArguments, VerifyArguments};
use server::ServerCommand;
use sync::{IGNORE_FILE_HELP, PathArguments, SyncCommand};

mod daemon;
mod exec;
mod flush;
mod paths;
mod server;
mod sync;
mod table;
#[cfg(test)]
mod tests;

/// Schema version for JSON output. Bump this when a field changes meaning or is removed.
const SCHEMA: u32 = 1;

/// Whether `--json` was passed to Yonder. Recorded after parsing because a command given to
/// `yonder exec` can also contain `--json`.
static IS_JSON: OnceLock<bool> = OnceLock::new();

/// Help template that puts examples and warnings before options, because few readers read further.
const HELP_TEMPLATE: &str = "\
{about-with-newline}
{usage-heading} {usage}

{before-help}{all-args}{after-help}";

const ROOT_EXAMPLES: &str = "\
Examples:
  yonder server add devbox user@devbox.example.com
  yonder sync create ./my-project --server devbox
  yonder exec my-project --server devbox \"make test\"
  yonder sync list

When you delete the local directory of a sync, Yonder also deletes its remote
copies (the sync's directories on the servers), unless automatic copying is off
or the sync has `--keep-remote`. See `yonder sync create --help`.";

const ROOT_HELP: &str = "\
Yonder copies changes automatically in the background. Bringing the servers up
to date is called a flush.

Yonder copies everything in the directory, including `.git`, except what
`.yonderignore` lists. See `yonder sync --help`.

After you restart the client (the computer where you run `yonder`), Yonder
copies nothing until you run a command such as `yonder sync list`.

Exit codes:
  0  Success
  1  Unexpected error
  2  Invalid arguments, an invalid configuration file, or a name or directory
     already in use
  3  No server or sync with that name
  4  The server is not available
  5  Operation timed out
  6  The sync has a problem that needs your attention, such as a file that is in
     the way on the server
  7  The daemon is unavailable or is from a different build than this command
  Errors go to standard error. With --json, Yonder also prints this to
  standard output:
    {\"schema\": 1, \"error\": {\"code\": ..., \"message\": ..., \"hint\": ...}}
  `yonder exec` prints it to standard error, because standard output belongs to
  the command. The values of `error.code` do not change, so scripts can match
  them. `--help` after a command explains most of them.
  `yonder exec` returns the exit code of the command it ran, 2 for invalid
  arguments, or 255 if Yonder failed.";

const CONFIGURATION_HELP: &str = "\
Configuration file (editable by hand):
  Windows  %APPDATA%\\yonder\\config.toml
  Others   ~/.config/yonder/config.toml, or yonder/config.toml in
           $XDG_CONFIG_HOME

To use a different `ssh` program for all servers without an `ssh` of their own,
add this at the top:
  ssh = '/path/to/ssh'

On a fast network with high latency, a single SSH connection often can't use the
full bandwidth. During a large transfer, Yonder therefore tries parallel SSH
connections to the server, up to 8, and closes those that don't make it faster
or are no longer needed. To change the maximum for all servers (1 to 16), add
this at the top:
  max_connections = 1
Set this to 1 if your SSH key requires a touch on each login, or if the server
or a firewall limits the number of logins or sessions.

To make `yonder exec` start faster, keep up to 8 SSH connections open and ready
for a server (off by default):
  [servers.devbox]
  exec_ready = 2
Any program that can use Yonder can then run commands on the server without a
new login. Leave this unset if your SSH key requires a touch on each login.
After changing your SSH configuration, run `yonder server check <NAME>`, or an
existing connection can still be used for up to 10 minutes.";

const RESTRICTED_LOGIN_HELP: &str = "\
Restricted logins:
  An administrator can restrict an SSH login to this command. The login then
  uses the data root specified in the command, regardless of what the client
  requests. Both examples disable port forwarding as well, so the client cannot
  use the login to reach other machines.

  To restrict every member of a group, add this to the end of
  /etc/ssh/sshd_config:

    Match Group yonder-only
        ForceCommand /usr/local/bin/yonder serve --stdio --root ~/yonder
        DisableForwarding yes
        PermitTTY no
        PermitUserRC no

  To restrict a single key, change its line in ~/.ssh/authorized_keys to:

    restrict,command=\"/usr/local/bin/yonder serve --stdio --root ~/yonder\" ssh-ed25519 AAAA...

  Check the configuration with `sshd -t`, then reload the SSH server (for
  example with `systemctl reload ssh`, or `systemctl reload sshd` if the
  service has that name). The restriction does not take effect until you reload
  the server. Test a restricted login before closing your own session.

  AcceptEnv in sshd_config must not accept dynamic loader variables such as
  LD_PRELOAD, because a client could use them to run code before the sandbox
  starts. OpenSSH accepts none by default.";

/// Copies directories to servers over SSH, and runs commands there
///
/// Yonder copies a local directory to your servers, and keeps these remote copies
/// up to date while you edit. Nothing is copied back, so edit the files in the
/// local directory.
#[derive(Debug, Parser)]
#[command(
    version = crate::BUILD,
    verbatim_doc_comment,
    help_template = HELP_TEMPLATE,
    before_help = ROOT_EXAMPLES,
    after_long_help = ROOT_HELP
)]
struct Cli {
    /// Print one JSON document on standard output
    #[arg(long, global = true)]
    json: bool,
    #[command(subcommand)]
    command: Command,
}

#[derive(Debug, Subcommand)]
enum Command {
    /// Add, check, list and remove servers
    #[command(subcommand, after_help = CONFIGURATION_HELP)]
    Server(ServerCommand),

    /// Create, compare, list, stop, start and delete syncs
    #[command(subcommand, after_long_help = IGNORE_FILE_HELP)]
    Sync(SyncCommand),

    /// Copy all changes to the servers and wait for them to arrive
    ///
    /// Run this before working with the files directly on a server (`yonder exec`
    /// flushes automatically). When this command succeeds, every change made before
    /// it started is on the servers.
    #[command(verbatim_doc_comment)]
    Flush(FlushArguments),

    /// Read every file of a sync on both sides and compare them
    ///
    /// A flush only reads a file when its size or modification time has changed. This
    /// command reads every file, so it detects edits that kept both unchanged. It
    /// modifies no files.
    #[command(verbatim_doc_comment)]
    Verify(VerifyArguments),

    /// Copy every change to a server, and run a command there
    Exec(ExecArguments),

    /// Print the path of a sync's remote copy on a server
    Path(PathArguments),

    /// Manage the daemon, Yonder's background process
    #[command(subcommand, after_long_help = DAEMON_HELP)]
    Daemon(DaemonCommand),

    #[command(hide = true, after_long_help = RESTRICTED_LOGIN_HELP)]
    Serve(ServeArguments),
    #[command(hide = true)]
    ExecHelper(HelperArguments),
}

/// Serve one client over standard input and output
///
/// Yonder runs this command on the server over SSH, so you do not need to run it
/// by hand. It exits when standard input closes or if the client is silent for
/// 15 seconds.
///
/// Before reading anything from the client, the server process enters a sandbox.
/// Once sandboxed, it cannot read, write, create, rename or delete anything outside
/// the data root, change the mode, owner or timestamps of a file outside the data
/// root, start programs, open network connections or share memory with other
/// processes. It can still check whether a path outside the data root exists and
/// read where a symlink points, and it can use file descriptors that were already
/// open when it started (though an SSH server does not pass those on).
///
/// On Linux, the sandboxed process can still read the size, owner, mode, timestamps
/// and extended attributes of files outside the data root, change the priority and
/// resource limits of the user's other processes and, before Linux 6.12, send
/// signals to them. The sandbox requires Linux 6.2 or later with Landlock and
/// seccomp filters enabled.
///
/// On macOS, the sandbox matches paths case-insensitively even on a case-sensitive
/// volume, so a sibling directory beside the data root whose name differs only in
/// case is not protected.
#[derive(Debug, Args)]
struct ServeArguments {
    /// Serve the client over standard input and output (only mode)
    #[arg(long, required = true)]
    stdio: bool,

    /// Directory for all syncs (absolute path or `~/...`)
    ///
    /// If the directory does not exist, Yonder creates it with mode 0700. Yonder
    /// refuses a directory owned by another user, accessible to other users, or
    /// without read, write and search permissions for its owner. It also refuses the
    /// home directory and any directory above it, because startup files there could
    /// run programs outside the sandbox.
    ///
    /// Every directory and symlink along the path to the data root must belong to the
    /// user or root. Other users must not be able to write to those directories,
    /// unless the sticky bit is set (as on `/tmp`).
    #[arg(long, value_parser = parse::<DataRoot>)]
    root: DataRoot,

    /// Run without the sandbox, for servers that cannot provide it
    ///
    /// Without the sandbox, a bug in Yonder could access everything the user account
    /// on the server can reach. Clients never pass this option, so it must be set in
    /// a command on the server.
    ///
    /// For a login with a forced command, add `--no-sandbox` to that command. A client
    /// using that login cannot add it on its own, because the SSH server ignores the
    /// command requested by the client.
    ///
    /// For a login with a shell, install a script that runs `yonder "$@" --no-sandbox`
    /// and pass that script to `--remote-command` when adding the server. Any client
    /// with that login can do the same and gains nothing by it, because the shell
    /// already runs any command as the user.
    #[arg(long)]
    no_sandbox: bool,
}

/// Text and JSON output produced by a command.
struct Output {
    text: String,
    json: Value,
}

/// Parses process arguments, runs the requested command and returns its exit code.
pub fn run() -> ExitCode {
    let cli = match Cli::try_parse() {
        Ok(cli) => cli,
        Err(error) => return report_usage(&error),
    };
    IS_JSON.get_or_init(|| cli.json);

    // Must run before anything opens a file or starts a program.
    #[cfg(windows)]
    if let Err(error) = crate::windows::disable_backup_privileges() {
        let message = format!("could not disable the backup privileges of this process: {error}");
        let error = CliError::unexpected("privileges-failed", message);
        return report(&error, cli.json);
    }

    let result = match cli.command {
        Command::Server(command) => block_on(server::execute(command, cli.json)).map(succeeded),
        Command::Sync(command) => block_on(sync::execute(command)).map(succeeded),
        Command::Flush(arguments) => block_on(flush::flush(arguments)),
        Command::Verify(arguments) => block_on(flush::verify(arguments)),
        Command::Path(arguments) => block_on(sync::path(arguments)).map(succeeded),
        Command::Daemon(command) => block_on(daemon::execute(command)).map(succeeded),
        Command::Exec(arguments) => return block_on(exec::exec(arguments, cli.json)),
        Command::Serve(arguments) => match serve(&arguments) {
            Ok(()) => return ExitCode::SUCCESS,
            Err(error) => Err(error),
        },
        Command::ExecHelper(arguments) => match exec::exec_helper(&arguments) {
            Ok(()) => return ExitCode::SUCCESS,
            Err(error) => Err(error),
        },
    };

    let (Output { text, mut json }, error) = match result {
        Ok(result) => result,
        Err(error) => return report(&error, cli.json),
    };

    let printed = if cli.json {
        if let Some(error) = &error {
            json["error"] = error.json();
        }
        print_json(json)
    } else {
        writeln!(io::stdout(), "{text}")
    };

    match (printed, error) {
        (Ok(()), None) => ExitCode::SUCCESS,
        (_, Some(error)) => report(&error, false),
        (Err(error), None) => report(&CliError::from(error), false),
    }
}

fn succeeded(output: Output) -> (Output, Option<CliError>) {
    (output, None)
}

/// Prepares the server before the event loop starts, because the sandbox covers only the calling
/// thread and the threads that start after it.
#[cfg(has_server)]
fn serve(arguments: &ServeArguments) -> Result<(), CliError> {
    let prepared = crate::server::prepare(&arguments.root, !arguments.no_sandbox);
    let (stdin, stdout) = (tokio::io::stdin(), tokio::io::stdout());
    let signalled = crate::server::signalled();
    Ok(block_on(crate::server::serve(
        stdin,
        stdout,
        prepared,
        crate::server::open_relay_pipes(),
        signalled,
    ))?)
}

#[cfg(not(has_server))]
fn serve(_: &ServeArguments) -> Result<(), CliError> {
    Err(CliError::unexpected(
        "serve-unsupported",
        "`yonder serve` only runs on Linux (x86-64 and ARM64) and macOS".to_owned(),
    ))
}

fn block_on<T>(future: impl Future<Output = T>) -> T {
    let runtime = runtime::Builder::new_current_thread()
        .enable_all()
        // If the system refuses a thread, Tokio queues the work for one that it has, and panics if it has none.
        .thread_keep_alive(Duration::MAX)
        .build()
        .expect("the operating system can start an event loop");

    let result = runtime.block_on(future);
    // A read from standard input that is still waiting would keep the process alive.
    runtime.shutdown_background();
    result
}

fn report(error: &CliError, is_json: bool) -> ExitCode {
    print_error(error);
    if is_json {
        let _ = print_json(json!({ "error": error.json() }));
    }
    ExitCode::from(error.exit_code)
}

fn print_error(error: &CliError) {
    // When standard error is closed, only the exit code can report anything.
    let _ = writeln!(io::stderr(), "error: {}", error.message);
    if let Some(hint) = &error.hint {
        let _ = writeln!(io::stderr(), "\nhint: {hint}");
    }
}

/// Prints help text, version output or an argument error from `clap`.
fn report_usage(error: &clap::Error) -> ExitCode {
    // Argument parsing failed, so scan the raw arguments for `--json` directly. Anything after `--`
    // belongs to a remote command.
    let ours: Vec<_> = std::env::args_os()
        .skip(1)
        .take_while(|argument| argument != "--")
        .collect();
    let is_json = error.use_stderr() && ours.iter().any(|argument| argument == "--json");

    // `--json` is the only global option that can appear before the subcommand.
    let command = ours.iter().find(|argument| *argument != "--json");
    let is_exec = command.is_some_and(|command| command == "exec");

    if !(is_json && is_exec) {
        let _ = error.print();
    }

    if is_json {
        let text = error.to_string();
        let message = text
            .strip_prefix("error: ")
            .unwrap_or(&text)
            .trim_end()
            .to_owned();
        let usage_error = CliError::usage(message);
        if is_exec {
            exec::print_json_line(&usage_error);
        } else {
            let _ = print_json(json!({ "error": usage_error.json() }));
        }
    }

    error
        .exit_code()
        .try_into()
        .map_or(ExitCode::FAILURE, u8::into)
}

fn print_json(mut document: Value) -> io::Result<()> {
    document["schema"] = json!(SCHEMA);
    writeln!(io::stdout(), "{document:#}")
}

/// Parses an argument into a type that validates it.
fn parse<T: TryFrom<String>>(argument: &str) -> Result<T, T::Error> {
    T::try_from(argument.to_owned())
}
