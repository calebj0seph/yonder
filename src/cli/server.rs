//! The `yonder server` commands.

use std::{
    io::{self, IsTerminal},
    process::Stdio,
    time::{Duration, Instant},
};

use clap::{Args, Subcommand};
use serde_json::{Value, json};

use super::{Output, parse, table::table};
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
  yonder server add devbox ssh://user@devbox.example.com:2222
  yonder server add devbox devbox --root /srv/yonder
  yonder server add devbox devbox --remote-command \"~/.cargo/bin/yonder\"

Quote a path that starts with `~`, so that your own shell does not expand it.";

const CHECK_EXAMPLES: &str = "\
Examples:
  yonder server check devbox
  yonder server check devbox --json

Error codes (exit code 4):
  server-auth-failed          The SSH server refused the login. Do not retry it unchanged
  server-binary-missing       The server has no `yonder` command
  server-version-mismatch     The two sides run different versions or builds of Yonder
  server-output-corrupt       Something else, such as a startup file, printed text first
  server-sandbox-unavailable  The server's kernel cannot provide the sandbox
  server-root-unusable        The server cannot use the data root, or refuses to
  server-root-mismatch        The server uses another data root than the configured one
  server-unreachable          Any other failure, with the last lines that `ssh` printed";

const LIST_EXAMPLES: &str = "\
Examples:
  yonder server list
  yonder server list --json";

const REMOVE_EXAMPLES: &str = "\
Examples:
  yonder server remove devbox";

#[derive(Debug, Subcommand)]
pub enum ServerCommand {
    /// Check a server, and add it to the configuration
    ///
    /// Yonder connects with your `ssh` program, so your SSH configuration, keys and agent apply.
    /// Install `yonder` on the server first. The check creates the data root there when it is
    /// missing. When the check fails, nothing is added to the configuration.
    ///
    /// If your known hosts file does not have the server's host key, and you run this command in
    /// a terminal without --json, then `ssh` asks you to approve the key. Otherwise the check
    /// fails and the hint says how to approve it.
    #[command(after_help = ADD_EXAMPLES)]
    Add(AddArguments),
    /// Connect to a server, and report its version, data root, sandbox and round trip time
    ///
    /// The check succeeds once the server has answered a ping. It also works while another client uses
    /// the server.
    ///
    /// The sandbox keeps Yonder on the server from opening or changing files outside the data root,
    /// starting programs and opening network connections. The command prints a warning, and
    /// `"sandboxed": false` in JSON, when the server runs without it. The server creates the data
    /// root when it is missing.
    ///
    /// The command waits at most 15 seconds for the server. On Windows it can try twice, which
    /// takes at most 30 seconds.
    ///
    /// If the daemon runs, the command tells it about the check, so that it closes its ready connections and
    /// tries the server again after a failure. When the daemon does not confirm that, the command fails with
    /// exit code 7, although the server has answered.
    #[command(after_help = CHECK_EXAMPLES)]
    Check(NameArgument),
    /// List the servers in the configuration, without connecting to them
    #[command(after_help = LIST_EXAMPLES)]
    List,
    /// Remove a server from the configuration
    ///
    /// Nothing changes on the server itself. If the daemon runs, the command warns about syncs that still
    /// use the server. In JSON, "syncs" has their names, or null without a daemon.
    #[command(after_help = REMOVE_EXAMPLES)]
    Remove(NameArgument),
}

#[derive(Debug, Args)]
pub struct AddArguments {
    /// A name of your choice, with lower-case letters, digits, `.`, `_` and `-`
    #[arg(value_parser = parse::<ServerName>)]
    name: ServerName,
    /// Where `ssh` connects to: `user@host`, `ssh://user@host:port` or a host alias from your SSH
    /// configuration file
    #[arg(value_parser = parse::<Destination>)]
    destination: Destination,
    /// The directory on the server that holds every sync, starting with `/` or `~/`
    #[arg(long, value_name = "PATH", default_value = "~/yonder", value_parser = parse::<DataRoot>)]
    root: DataRoot,
    /// The name or the path of `yonder` on the server
    #[arg(long, value_name = "COMMAND", default_value = "yonder", value_parser = parse::<RemoteCommand>)]
    remote_command: RemoteCommand,
    /// The `ssh` program to run on this machine instead of the default one, as an absolute path or
    /// a name in the PATH
    #[arg(long, value_name = "PROGRAM", value_parser = parse::<SshProgram>)]
    ssh: Option<SshProgram>,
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
            // The server is removed, whether the daemon hears of it or not.
            let syncs = server_changed(&name).await.ok().flatten();
            let mut text = format!("Removed {name}. Nothing changed on the server itself.");
            if let Some(syncs) = &syncs
                && !syncs.is_empty()
            {
                let names: Vec<_> = syncs.iter().map(SyncName::as_str).collect();
                text += &format!(
                    "\n\nwarning: these syncs still use {name}: {}\n{MISSING_SERVER_ADVICE}",
                    names.join(", ")
                );
            }
            Ok(Output {
                text,
                json: json!({ "removed": name, "syncs": syncs }),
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

/// Tells the daemon that a server answers or was removed, and returns the syncs that use the server.
/// The daemon does not repeat a refused login by itself, and keeps the data root of a server locked
/// while it is connected. Returns `None` when no daemon runs.
async fn server_changed(name: &ServerName) -> Result<Option<Vec<SyncName>>, CliError> {
    let Some(daemon) = daemon::connect(&StateDirectory::prepare()?).await? else {
        return Ok(None);
    };
    let server = name.clone();
    let mut daemon = daemon.require_our_build()?;
    let syncs = daemon.ask(SyncRequest::ServerChanged { server }).await?;
    Ok(Some(syncs))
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
