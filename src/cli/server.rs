//! The `yonder server` commands.

use std::{
    io::{self, IsTerminal},
    process::Stdio,
    time::{Duration, Instant},
};

use clap::{Args, Subcommand};
use serde_json::{Value, json};

use super::{HELP_TEMPLATE, Output, parse, sync::ask, table::table};
use crate::{
    config::{self, Config, Server, ServerName},
    daemon::{self, directory::StateDirectory},
    error::{CliError, MISSING_SERVER_ADVICE},
    ipc::sync::SyncRequest,
    protocol::hello::{ClientDetails, PROTOCOL_VERSION, Role, ServerDetails, SessionId},
    sync::name::SyncName,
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

warning: Yonder runs without a sandbox on this server, because a command there passes
`--no-sandbox`. A flaw in Yonder could reach everything that the server's user can reach.";

const ADD_EXAMPLES: &str = "\
Examples:
  yonder server add devbox user@devbox.example.com
  yonder server add devbox devbox --root \"~/yonder-laptop\"
  yonder server add devbox devbox --remote-command \"~/bin/yonder\"";

const CHECK_EXAMPLES: &str = "\
Examples:
  yonder server check devbox";

const CHECK_HELP: &str = "\
Without the sandbox, the command prints a warning:
  The sandbox keeps Yonder on the server from changing files outside the data
  root, starting programs and opening network connections.

Error codes (exit code 4):
  server-auth-failed          The SSH server refused the login. Do not retry it
                              unchanged
  server-binary-missing       The server has no `yonder` command
  server-version-mismatch     The two sides run different builds of Yonder
  server-output-corrupt       Something else, such as a startup file, printed
                              text first
  server-kernel-too-old       The server runs a Linux before 5.8
  server-sandbox-unavailable  The server's system cannot provide the sandbox
  server-root-unusable        The server cannot use the data root, or refuses to
  server-root-mismatch        The server uses another data root than the
                              configured one
  server-unreachable          Any other failure, with the last lines that `ssh`
                              printed";

const REMOVE_EXAMPLES: &str = "\
Examples:
  yonder server remove devbox";

#[derive(Debug, Subcommand)]
pub enum ServerCommand {
    /// Check a server, and add it to the configuration
    ///
    /// The server needs Linux 6.2 or later on x86-64 or ARM64, or macOS on Apple
    /// silicon. An older Linux is refused, and `yonder serve --help` there explains
    /// --no-sandbox. Install the same build of `yonder` there, in the PATH or at
    /// --remote-command.
    ///
    /// Two machines cannot share a data root. On the second one, use another --root.
    ///
    /// Yonder uses your `ssh` program and its configuration. In a terminal, it asks
    /// about an unknown host key. When the check fails, nothing is added.
    #[command(verbatim_doc_comment, help_template = HELP_TEMPLATE, before_help = ADD_EXAMPLES)]
    Add(AddArguments),
    /// Connect to a server, and report its version and data root
    ///
    /// This also works while another client uses the server. It creates the data root
    /// when it is missing, and waits at most 15 seconds, or 30 on Windows.
    ///
    /// After a failure, a successful check lets the daemon (Yonder's background
    /// process) connect again at once.
    #[command(
        verbatim_doc_comment,
        help_template = HELP_TEMPLATE,
        before_help = CHECK_EXAMPLES,
        after_long_help = CHECK_HELP
    )]
    Check(NameArgument),
    /// List the servers in the configuration, without connecting to them
    List,
    /// Remove a server from the configuration
    ///
    /// Nothing changes on the server itself. If it still had to delete a copy, that
    /// stays. To delete the copies, run `yonder sync delete` for each sync first,
    /// because Yonder cannot reach the server any more after this.
    ///
    /// The command warns about syncs that still use the server. In JSON, "syncs" has
    /// their names, or null if the daemon (Yonder's background process) cannot start.
    #[command(verbatim_doc_comment, help_template = HELP_TEMPLATE, before_help = REMOVE_EXAMPLES)]
    Remove(NameArgument),
}

#[derive(Debug, Args)]
pub struct AddArguments {
    /// A name, with a-z, 0-9, `.`, `_` and `-`
    #[arg(value_parser = parse::<ServerName>)]
    name: ServerName,
    /// `user@host`, `ssh://user@host:port`, or an SSH host
    /// alias
    #[arg(verbatim_doc_comment, value_parser = parse::<Destination>)]
    destination: Destination,
    /// The directory on the server for all syncs, the
    /// data root. Starts with `/` or `~/`
    #[arg(long, verbatim_doc_comment, value_name = "PATH", default_value = "~/yonder",
        value_parser = parse::<DataRoot>)]
    root: DataRoot,
    /// The `yonder` command on the server
    #[arg(long, value_name = "COMMAND", default_value = "yonder", value_parser = parse::<RemoteCommand>)]
    remote_command: RemoteCommand,
    /// Another `ssh` program, as an absolute path or a
    /// name in the PATH
    #[arg(long, verbatim_doc_comment, value_name = "PROGRAM", value_parser = parse::<SshProgram>)]
    ssh: Option<SshProgram>,
    /// How many connections carry a large file, up to 16.
    /// See `yonder server --help`
    #[arg(long, verbatim_doc_comment, value_name = "NUMBER", default_value = "1",
        value_parser = clap::value_parser!(u8).range(1..=16))]
    connections: u8,
}

#[derive(Debug, Args)]
pub struct NameArgument {
    /// The server's name, as `yonder server list` shows it
    #[arg(value_parser = parse::<ServerName>)]
    name: ServerName,
}

pub async fn execute(command: ServerCommand, is_json: bool) -> Result<Output, CliError> {
    let path = config::default_path()?;
    let config = Config::load(&path)?;
    match command {
        ServerCommand::Add(AddArguments {
            name,
            destination,
            root,
            remote_command,
            ssh,
            connections,
        }) => {
            if config.servers.contains_key(&name) {
                return Err(config::ConfigError::ServerExists(name).into());
            }
            let server = Server {
                destination,
                root,
                remote_command,
                ssh,
                exec_ready: Default::default(),
                connections,
            };
            let can_ask = !is_json && io::stdin().is_terminal();
            let check = match check(&config, &server).await {
                Err(ConnectError::UnknownHostKey(_)) if can_ask => {
                    approve_host_key(&config, &server).await;
                    self::check(&config, &server).await
                }
                result => result,
            }
            .map_err(|error| CliError::connect(&error, &server.destination))?;
            config::add_server(&path, &name, &server)?;
            // The server is added, whether the daemon hears of it or not.
            let _ = server_changed(&name).await;
            Ok(Output {
                text: format!("Added {name}\n{}", check.text(&server)),
                json: check.json(&name, &server),
            })
        }
        ServerCommand::Check(NameArgument { name }) => {
            let server = config.server(&name)?;
            let check = check(&config, server)
                .await
                .map_err(|error| CliError::connect(&error, &server.destination))?;
            server_changed(&name).await?;
            Ok(Output {
                text: format!("{name} answered\n{}", check.text(server)),
                json: check.json(&name, server),
            })
        }
        ServerCommand::List => Ok(list(&config)),
        ServerCommand::Remove(NameArgument { name }) => {
            config::remove_server(&path, &name)?;
            // The daemon ends the deletions that the server still owes, so this starts the daemon.
            let server = name.clone();
            let syncs: Result<Vec<SyncName>, _> = ask(SyncRequest::ServerChanged { server }).await;
            let mut text = format!("Removed {name}. What is left on the server stays there.");
            match &syncs {
                Ok(syncs) if syncs.is_empty() => {}
                Ok(syncs) => {
                    let names: Vec<_> = syncs.iter().map(SyncName::as_str).collect();
                    text += &format!(
                        "\n\nwarning: these syncs still use {name}: {}\n{MISSING_SERVER_ADVICE}",
                        names.join(", ")
                    );
                }
                Err(error) => {
                    text = format!(
                        "Removed {name}.\n\nwarning: the daemon does not know that yet: {}\nDo not add {name} again \
                         before `yonder sync list` succeeds. Yonder could otherwise still delete copies there.",
                        error.message
                    );
                }
            }
            let warning = syncs.as_ref().err().map(CliError::json);
            Ok(Output {
                text,
                json: json!({ "removed": name, "syncs": syncs.ok(), "warning": warning }),
            })
        }
    }
}

/// What a successful connection says about a server.
struct Check {
    server_version: String,
    server: ServerDetails,
    connect_time: Duration,
    round_trip: Duration,
}

async fn check(config: &Config, server: &Server) -> Result<Check, ConnectError> {
    let details = ClientDetails {
        role: Role::Primary,
        session: SessionId::random(),
    };
    let start = Instant::now();
    let ssh = config.serve_command(server);
    let connection = transport::connect(&ssh, &server.root, &details).await?;
    Ok(Check {
        connect_time: start.elapsed(),
        round_trip: connection.round_trip,
        server_version: connection.software_version,
        server: connection.server,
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

/// Returns the milliseconds with one decimal, because a server nearby answers within one.
fn milliseconds(duration: Duration) -> f64 {
    (duration.as_secs_f64() * 10_000.0).round() / 10.0
}

/// Tells the daemon that a server answers, if one runs. The daemon does not repeat a refused login by itself.
async fn server_changed(name: &ServerName) -> Result<(), CliError> {
    if let Some(daemon) = daemon::connect(&StateDirectory::prepare()?).await? {
        let server = name.clone();
        let request = SyncRequest::ServerChanged { server };
        let _: Vec<SyncName> = daemon.require_our_build()?.ask(request).await?;
    }
    Ok(())
}

/// Lets `ssh` ask the user to approve the host key. `ssh` asks on the terminal, whatever its
/// standard streams are. The next check reports the result, because `ssh` ends with a failed
/// login even after the user approves.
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
        return "There are no servers. Add one with `yonder server add <NAME> <DESTINATION>`."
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
