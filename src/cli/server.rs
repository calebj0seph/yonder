//! The `yonder server` commands.

use std::{
    io::{self, IsTerminal},
    path::Path,
    process::Stdio,
    time::{Duration, Instant},
};

use clap::{Args, Subcommand};
use serde_json::{Value, json};

use super::{HELP_TEMPLATE, Output, parse, sync::ask, table::table};
use crate::{
    config::{self, Config, Server, ServerName},
    daemon::{
        self, DaemonError,
        directory::StateDirectory,
        primary::{ANOTHER_ROOT, Primary, requests::memory::Budget},
        registry::Registry,
    },
    error::CliError,
    ipc::sync::SyncRequest,
    protocol::hello::{PROTOCOL_VERSION, ServerDetails},
    sync::{id::Id, name::SyncName},
    transport::{
        self,
        destination::Destination,
        error::ConnectError,
        escape_controls,
        program::SshProgram,
        remote::{DataRoot, RemoteCommand, SshCommand},
    },
};

const OUR_VERSION: &str = env!("CARGO_PKG_VERSION");

const NO_SANDBOX_WARNING: &str = "

warning: Yonder runs without a sandbox on this server, because a command on the
server passes `--no-sandbox`. A bug in Yonder could access everything the user
account on the server can reach.";

/// How to choose another data root for a server that is being added.
const ANOTHER_ROOT_OPTION: &str = "Choose a different data root with `--root`, such as \
                                   `--root \"~/yonder-second\"`.";

const ADD_EXAMPLES: &str = "\
Examples:
  yonder server add devbox user@devbox.example.com
  yonder server add devbox devbox --root \"~/yonder-second\"
  yonder server add devbox devbox --remote-command \"~/bin/yonder\"";

const CHECK_EXAMPLES: &str = "\
Examples:
  yonder server check devbox";

const CHECK_HELP: &str = "\
If the server runs without a sandbox, this command prints a warning. The sandbox
prevents Yonder on the server from modifying files outside the data root,
starting programs or opening network connections.

Error codes (exit code 4):
  server-auth-failed           The SSH server refused the login. Do not retry
                               unchanged
  server-binary-missing        The server could not find the `yonder` command
  server-version-mismatch      The client and the server have different
                               versions of Yonder
  server-output-corrupt        Unexpected output, such as from a startup file,
                               appeared before Yonder's first message
  server-kernel-too-old        The server runs a Linux kernel older than 5.8
  server-sandbox-unavailable   The server cannot provide the sandbox
  server-root-unusable         The server cannot use the data root, or refused
                               it
  server-root-mismatch         The server uses a different data root than
                               configured
  server-root-of-other-client  The data root belongs to another client
  server-root-locked           Only from other commands: another connection is
                               using the data root
  server-unreachable           Any other failure, with the last lines printed by
                               `ssh`";

const REMOVE_EXAMPLES: &str = "\
Examples:
  yonder server remove devbox";

#[derive(Debug, Subcommand)]
pub enum ServerCommand {
    /// Check a server and add it to the configuration
    ///
    /// The server needs macOS, or Linux 6.2 or later on x86-64 or ARM64. Older Linux
    /// kernels can be refused if they lack sandbox support, and `yonder serve --help`
    /// on the server explains `--no-sandbox`. Install the same version of `yonder` on
    /// the server, in PATH or at `--remote-command`.
    ///
    /// Each client (one user on one computer) needs its own data root, so the server is
    /// not added if the data root already belongs to another client. In that case, pass
    /// a different `--root`.
    ///
    /// Yonder uses your `ssh` program and its configuration. In a terminal, it prompts
    /// you to approve an unknown host key. If the check fails, the server is not added.
    #[command(verbatim_doc_comment, help_template = HELP_TEMPLATE, before_help = ADD_EXAMPLES)]
    Add(AddArguments),

    /// Connect to a server and report its version and data root
    ///
    /// This creates the data root if it is missing, and fails if it belongs to another
    /// client. Connecting takes at most 15 seconds, or 30 seconds on Windows. If
    /// another command is connecting to the server at the same time, this command then
    /// waits for that connection too.
    ///
    /// After a connection failure, a successful check lets the daemon (Yonder's
    /// background process) reconnect immediately.
    #[command(
        verbatim_doc_comment,
        help_template = HELP_TEMPLATE,
        before_help = CHECK_EXAMPLES,
        after_long_help = CHECK_HELP
    )]
    Check(NameArgument),

    /// List configured servers without connecting to them
    List,

    /// Remove a server from the configuration
    ///
    /// Nothing changes on the server itself. A remote copy that Yonder was still
    /// waiting to delete stays. Yonder can no longer reach the server afterwards, so to
    /// delete the remote copies there, first run `yonder sync delete <NAME> --server
    /// <SERVER>` for each sync. Leave out `--server` only if the sync has no other
    /// server.
    ///
    /// This command warns about syncs that still use the server. With `--json`, `syncs`
    /// lists their names, or is null if the daemon (Yonder's background process) cannot
    /// start.
    #[command(verbatim_doc_comment, help_template = HELP_TEMPLATE, before_help = REMOVE_EXAMPLES)]
    Remove(NameArgument),
}

#[derive(Debug, Args)]
pub struct AddArguments {
    /// Server name using a-z, 0-9, `.`, `_` and `-`
    #[arg(value_parser = parse::<ServerName>)]
    name: ServerName,

    /// `user@host`, `ssh://user@host:port`, or an SSH
    /// host alias
    #[arg(verbatim_doc_comment, value_parser = parse::<Destination>)]
    destination: Destination,

    /// Data root directory on the server for syncs,
    /// starting with `/` or `~/`
    #[arg(long, verbatim_doc_comment, value_name = "PATH", default_value = "~/yonder",
        value_parser = parse::<DataRoot>)]
    root: DataRoot,

    /// Path or name of `yonder` on the server
    #[arg(long, value_name = "COMMAND", default_value = "yonder", value_parser = parse::<RemoteCommand>)]
    remote_command: RemoteCommand,

    /// Alternative `ssh` program (absolute path or
    /// command in PATH)
    #[arg(long, verbatim_doc_comment, value_name = "PROGRAM", value_parser = parse::<SshProgram>)]
    ssh: Option<SshProgram>,
}

#[derive(Debug, Args)]
pub struct NameArgument {
    /// Server name, as shown by `yonder server list`
    #[arg(value_parser = parse::<ServerName>)]
    name: ServerName,
}

pub async fn execute(command: ServerCommand, is_json: bool) -> Result<Output, CliError> {
    let path = config::default_path()?;
    let config = Config::load(&path)?;

    match command {
        ServerCommand::Add(arguments) => add(arguments, &config, &path, is_json).await,

        ServerCommand::Check(NameArgument { name }) => {
            let server = config.server(&name)?;
            let client = client_id()?;
            let check = check(&config, &name, server)
                .await
                .map_err(|error| CliError::connect(&error, &server.destination))?;
            check.primary.check_owner(client, ANOTHER_ROOT).await?;
            server_changed(&name).await?;

            Ok(Output {
                text: format!("{name} responded\n{}", check.text(server)),
                json: check.json(&name, server),
            })
        }

        ServerCommand::List => Ok(list(&config)),
        ServerCommand::Remove(NameArgument { name }) => remove(name, &path).await,
    }
}

async fn add(
    arguments: AddArguments,
    config: &Config,
    path: &Path,
    is_json: bool,
) -> Result<Output, CliError> {
    let AddArguments {
        name,
        destination,
        root,
        remote_command,
        ssh,
    } = arguments;
    if config.servers.contains_key(&name) {
        return Err(config::ConfigError::ServerExists(name).into());
    }

    let server = Server {
        destination,
        root,
        remote_command,
        ssh,
        exec_ready: Default::default(),
    };

    let client = client_id()?;
    let can_ask = !is_json && io::stdin().is_terminal();
    let mut result = check(config, &name, &server).await;
    if can_ask && matches!(result, Err(ConnectError::UnknownHostKey(_))) {
        approve_host_key(config, &server).await;
        result = check(config, &name, &server).await;
    }
    let check = result.map_err(|error| CliError::connect(&error, &server.destination))?;
    check
        .primary
        .check_owner(client, ANOTHER_ROOT_OPTION)
        .await?;

    config::add_server(path, &name, &server)?;
    // The server is already added to the configuration, even if notifying the daemon fails.
    let _ = server_changed(&name).await;

    Ok(Output {
        text: format!("Added {name}\n{}", check.text(&server)),
        json: check.json(&name, &server),
    })
}

async fn remove(name: ServerName, path: &Path) -> Result<Output, CliError> {
    config::remove_server(path, &name)?;

    // Notify the daemon (starting it if needed) so it cancels any pending deletions for this server.
    let server = name.clone();
    let syncs: Result<Vec<SyncName>, _> = ask(SyncRequest::ServerChanged { server })
        .await
        .map_err(|error| not_notified(&name, error));

    let mut text = format!("Removed {name}. Nothing on the server was changed.");
    match &syncs {
        Ok(syncs) if syncs.is_empty() => {}
        Ok(syncs) => {
            let names: Vec<_> = syncs.iter().map(SyncName::as_str).collect();
            text += &format!(
                "\n\nwarning: these syncs still use {name}: {}\nhint: Take {name} out of each one with \
                 `yonder sync delete <NAME> --server {name} --skip-unreachable` (leave out \
                 `--server` if the sync has no other server).",
                names.join(", ")
            );
        }
        Err(warning) => {
            let hint = warning.hint.as_deref().unwrap_or_default();
            text = format!(
                "Removed {name}.\n\nwarning: {}\nhint: {hint}",
                warning.message
            );
        }
    }

    let warning = syncs.as_ref().err().map(CliError::json);
    Ok(Output {
        text,
        json: json!({ "removed": name, "syncs": syncs.ok(), "warning": warning }),
    })
}

/// Returns the warning after the daemon could not learn that server `name` was removed, so it can still have
/// deletions for that name.
fn not_notified(name: &ServerName, error: CliError) -> CliError {
    CliError {
        message: format!(
            "the daemon (Yonder's background process) does not know yet that {name} was removed: {}",
            error.message
        ),
        hint: Some(format!(
            "Do not add {name} again until `yonder sync list` succeeds, because Yonder could still \
             carry out unfinished deletions there."
        )),
        ..error
    }
}

/// Returns the ID by which servers know this client. Call it before connecting, because connecting creates the
/// data root on the server, and we must not do that if a newer version of Yonder has used our own files.
fn client_id() -> Result<Id, CliError> {
    // The daemon owns this file, but it replaces the file as a whole, and stores the ID before a server
    // learns it. So without a file, no data root is ours.
    let path = StateDirectory::prepare()?.registry();
    let registry =
        Registry::open(path.clone()).map_err(|source| DaemonError::Registry { path, source })?;
    Ok(registry.client().clone())
}

/// Details collected from a successful connection to a server.
struct Check {
    server_version: String,
    server: ServerDetails,
    connect_time: Duration,
    round_trip: Duration,
    primary: Primary,
}

async fn check(config: &Config, name: &ServerName, server: &Server) -> Result<Check, ConnectError> {
    let start = Instant::now();
    let ssh = config.serve_command(server);
    let connection = transport::connect(&ssh, &server.root).await?;

    Ok(Check {
        connect_time: start.elapsed(),
        round_trip: connection.round_trip,
        server_version: connection.software_version.clone(),
        server: connection.server.clone(),
        primary: Primary::new(name.to_string(), connection, Budget::default()),
    })
}

impl Check {
    fn text(&self, server: &Server) -> String {
        let (sandbox, warning) = if self.server.is_sandboxed {
            ("active", "")
        } else {
            ("none", NO_SANDBOX_WARNING)
        };

        format!(
            "  destination     {}\n  data root       {}\n  sandbox         {sandbox}\n  \
             server version  {}\n  client version  {OUR_VERSION}\n  connected in    {} ms\n  \
             round trip      {:.1} ms{warning}",
            server.destination,
            escape_controls(&self.server.root),
            escape_controls(&self.server_version),
            self.connect_time.as_millis(),
            milliseconds(self.round_trip),
        )
    }

    fn json(&self, name: &ServerName, server: &Server) -> Value {
        json!({
            "server": server_json(name, server),
            "server_version": self.server_version,
            "server_root": self.server.root,
            "sandboxed": self.server.is_sandboxed,
            "client_version": OUR_VERSION,
            "protocol_version": PROTOCOL_VERSION,
            "connect_ms": u64::try_from(self.connect_time.as_millis()).unwrap_or(u64::MAX),
            "round_trip_ms": milliseconds(self.round_trip),
        })
    }
}

/// Returns `duration` in milliseconds rounded to one decimal place, because nearby servers can answer
/// in under a millisecond.
fn milliseconds(duration: Duration) -> f64 {
    (duration.as_secs_f64() * 10_000.0).round() / 10.0
}

/// Notifies the daemon, if it is running, that `name` responded. The daemon does not retry a refused
/// login on its own.
async fn server_changed(name: &ServerName) -> Result<(), CliError> {
    if let Some(daemon) = daemon::connect(&StateDirectory::prepare()?).await? {
        let server = name.clone();
        let request = SyncRequest::ServerChanged { server };
        let _: Vec<SyncName> = daemon.require_our_build()?.ask(request).await?;
    }

    Ok(())
}

/// Runs `ssh` so it can prompt the user to approve an unknown host key. `ssh` prompts on the terminal
/// regardless of its standard streams. A follow-up check reports the outcome, because `ssh` still exits
/// with a failed login after the user approves the key.
async fn approve_host_key(config: &Config, server: &Server) {
    let ssh = SshCommand::approve_host_key(&config.ssh_program(server), &server.destination);
    let _ = tokio::process::Command::new(&ssh.program)
        .args(&ssh.arguments)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .await;
}

fn list(config: &Config) -> Output {
    let servers: Vec<_> = config
        .servers
        .iter()
        .map(|(name, server)| server_json(name, server))
        .collect();
    Output {
        text: list_text(config),
        json: json!({ "servers": servers }),
    }
}

fn list_text(config: &Config) -> String {
    if config.servers.is_empty() {
        return "No servers configured. Add one with `yonder server add <NAME> <DESTINATION>`."
            .to_owned();
    }

    let rows: Vec<_> = config
        .servers
        .iter()
        .map(|(name, server)| {
            [
                name.to_string(),
                server.destination.to_string(),
                server.root.as_str().to_owned(),
            ]
        })
        .collect();
    table(["NAME", "DESTINATION", "DATA ROOT"], &rows)
}

fn server_json(name: &ServerName, server: &Server) -> Value {
    let mut fields = json!(server);
    fields["name"] = json!(name);
    fields
}
