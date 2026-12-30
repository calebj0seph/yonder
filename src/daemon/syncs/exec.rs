//! What `yonder exec` needs of a sync before a program can start.

use std::sync::{Arc, Weak};

use tokio::{sync::OwnedRwLockReadGuard, task::yield_now};

use super::{
    Syncs,
    flush::{Flushed, stopped},
    refuse_other_server,
};
use crate::{
    config::ServerName,
    daemon::{
        exec::End,
        primary::{CONNECTION_LOST, Primary},
        registry::{LocalKey, Sync, SyncState},
        servers::Caller,
    },
    error::CliError,
    ipc::exec::ExecRequest,
    protocol::exec::{FlushedDirectory, Start, ToHelper, frame},
    sync::name::SyncName,
    transport::helper::HelperConnection,
};

/// What a program needs before it can start.
pub struct Prepared {
    /// What the user has to know, although the program can run.
    pub warning: Option<CliError>,
    helper: HelperConnection,
    directory: FlushedDirectory,
    /// The connection of the flush.
    primary: Weak<Primary>,
}

/// A program that the helper has been asked to start.
pub struct Starting {
    pub helper: HelperConnection,
    /// The connection of the flush.
    pub primary: Weak<Primary>,
    /// Keeps the sync from being stopped or deleted. Drop it when the helper has answered, or the program
    /// could start after such a command has returned.
    pub turn: OwnedRwLockReadGuard<()>,
}

impl Syncs {
    /// Finds the sync of a command, and adds the command to it. The result tells of a stop from here on.
    pub async fn add_exec(&self, request: &ExecRequest) -> Result<(LocalKey, End), CliError> {
        let key = self.find(&request.sync).await?;
        let config = self.servers.existing_config().await?;
        config.server(&request.server)?;
        self.started_sync(&key, &request.server).await?;
        let end = self.commands.add(&key.id, &request.server);
        Ok((key, end))
    }

    /// Flushes a sync to a server and connects to the helper there at the same time. Returns when both have
    /// succeeded. The flush goes on when the caller stops waiting, until a command needs the sync alone.
    pub async fn prepare_exec(
        self: &Arc<Self>,
        key: &LocalKey,
        server: &ServerName,
    ) -> Result<Prepared, CliError> {
        self.servers.wait_after_watcher(server).await;
        // Without this, a server that refuses logins would refuse two at once, and can then block this
        // machine.
        self.primary(server, Caller::Command).await?;

        let flush = self.start_flush(key, server);
        let flush = async {
            let (copy, _, flushed) = flush.await;
            let Flushed { directory, primary } = flushed?;
            let directory = directory.ok_or_else(|| machine_unknown(server))?;
            // The server has every file, so this is only about executable bits.
            Ok((copy.error, directory, primary))
        };
        let ((warning, directory, primary), mut helper) =
            tokio::try_join!(flush, self.servers.helper(server))?;
        // The server can end a connection during a long flush. It has not got the request yet, so nothing runs
        // twice.
        if helper.ended.is_finished() {
            helper = self.servers.helper(server).await?;
        }
        Ok(Prepared {
            warning,
            helper,
            directory,
            primary,
        })
    }

    /// Asks the helper to start the program. The caller can still drop this right before the request leaves.
    pub async fn start_program(
        &self,
        request: &ExecRequest,
        key: &LocalKey,
        prepared: Prepared,
    ) -> Result<Starting, CliError> {
        let Prepared {
            warning: _,
            helper,
            directory,
            primary,
        } = prepared;
        let turn = self.turns.of(&key.id).shared().await;
        let sync = self.started_sync(key, &request.server).await?;
        let start = Start {
            directory,
            client: self.registry.lock().await.client().clone(),
            sync: sync.copy(&key.name, &request.server),
            command: request.command.clone(),
            has_input: request.has_input,
        };
        // The runtime learns here what happened to all connections meanwhile, such as while the daemon was
        // suspended. The caller then notices that the command has gone.
        yield_now().await;
        let sent = helper.link.outgoing.send(frame(ToHelper::Start(start)));
        // From here on, nobody knows whether the request has arrived.
        sent.await.map_err(|_| lost_before(&request.server))?;
        Ok(Starting {
            helper,
            primary,
            turn,
        })
    }

    /// Returns the error for a command whose sync was stopped or deleted before its program started.
    pub async fn not_started(&self, key: &LocalKey, server: &ServerName) -> CliError {
        let sync = self.started_sync(key, server).await;
        // The user can have started the sync again already.
        sync.err().unwrap_or_else(|| stopped_before(&key.name))
    }

    async fn started_sync(&self, key: &LocalKey, server: &ServerName) -> Result<Sync, CliError> {
        let sync = self.sync(key).await?;
        refuse_other_server(&key.name, &sync, server)?;
        if sync.state == SyncState::Stopped {
            return Err(stopped_before(&key.name));
        }
        Ok(sync)
    }
}

fn stopped_before(name: &SyncName) -> CliError {
    CliError {
        message: format!("`{name}` was stopped, so the program was not started"),
        ..stopped(name)
    }
}

fn lost_before(server: &ServerName) -> CliError {
    CliError::new(
        CONNECTION_LOST,
        4,
        format!(
            "lost the connection to {server} before the server got the request to start the program"
        ),
        "Nothing has run. Run the command again.".to_owned(),
    )
}

fn machine_unknown(server: &ServerName) -> CliError {
    CliError::new(
        "exec-unavailable",
        4,
        format!(
            "{server} hides its boot ID, without which Yonder cannot make sure that the program runs in the \
             directory to which it copied the files"
        ),
        "Nothing has run. On a Linux server, let the login read \
         `/proc/sys/kernel/random/boot_id`, which a `/proc` with `subset=pid` hides."
            .to_owned(),
    )
}
