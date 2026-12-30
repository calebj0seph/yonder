//! Preparing a sync and starting a remote program for `yonder exec`.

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
    error::{CliError, UNAVAILABLE},
    ipc::exec::ExecRequest,
    protocol::exec::{FlushedDirectory, Start, ToHelper, frame},
    sync::name::SyncName,
    transport::helper::HelperConnection,
};

/// State collected by flushing a sync and connecting to the helper, ready to start a program.
pub struct Prepared {
    /// Non-fatal warning to show the user even though the program can run.
    pub warning: Option<CliError>,
    helper: HelperConnection,
    directory: FlushedDirectory,
    /// Primary connection used by the flush.
    primary: Weak<Primary>,
}

/// Handle to a program that the helper has been asked to start.
pub struct Starting {
    pub helper: HelperConnection,

    /// Primary connection used by the flush.
    pub primary: Weak<Primary>,

    /// Prevents the sync from being stopped or deleted while startup is in flight. Drop once the helper
    /// replies, otherwise the program could start after a stop or delete command has already returned.
    pub turn: OwnedRwLockReadGuard<()>,
}

impl Syncs {
    /// Looks up the sync for an `exec` request and registers the command with it. The returned [`End`]
    /// signals if the sync is stopped or deleted from this point on.
    pub async fn add_exec(&self, request: &ExecRequest) -> Result<(LocalKey, End), CliError> {
        let key = self.find(&request.sync).await?;
        let config = self.servers.existing_config().await?;
        config.server(&request.server)?;
        self.started_sync(&key, &request.server).await?;

        let end = self.commands.add(&key.id, &request.server);
        Ok((key, end))
    }

    /// Flushes a sync to `server` and connects to the helper there concurrently, returning once both
    /// succeed. If the caller drops this future, the flush continues until an exclusive command needs the
    /// sync.
    pub async fn prepare_exec(
        self: &Arc<Self>,
        key: &LocalKey,
        server: &ServerName,
    ) -> Result<Prepared, CliError> {
        self.servers.wait_after_watcher(server).await;
        // Connect once before joining the flush and helper, because a server that refuses logins would
        // otherwise receive two failed logins at once and can then block this machine.
        self.primary(server, Caller::Command).await?;

        let flush = self.start_flush(key, server);
        let finish_flush = async {
            let (copy, _, flushed) = flush.await;
            let Flushed { directory, primary } = flushed?;
            let directory = directory.ok_or_else(|| machine_unknown(server))?;
            // The server has every file, so this is only about executable bits.
            Ok((copy.error, directory, primary))
        };

        let ((warning, directory, primary), mut helper) =
            tokio::try_join!(finish_flush, self.servers.helper(server))?;

        // The server can close the helper connection during a long flush. Because we have not sent the start
        // request yet, reconnecting cannot run the program twice.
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

    /// Asks the helper to start the program. The caller can still cancel this future right before the
    /// request is sent.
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

        // Yield so the runtime processes connection events that happened meanwhile (for example while the
        // daemon was suspended), letting the caller notice if the CLI command has disconnected.
        yield_now().await;

        // From here on, we cannot tell whether the start request reached the helper.
        helper
            .link
            .outgoing
            .send(frame(ToHelper::Start(start)))
            .await
            .map_err(|_| lost_before(&request.server))?;

        Ok(Starting {
            helper,
            primary,
            turn,
        })
    }

    /// Returns the error for a command whose sync was stopped or deleted before its program started.
    pub async fn not_started(&self, key: &LocalKey, server: &ServerName) -> CliError {
        let sync = self.started_sync(key, server).await;
        // The user may have started the sync again already.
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
        UNAVAILABLE,
        format!(
            "lost the connection to {server} before the server received the request to start the \
             program"
        ),
        "Nothing has run. Run the command again.".to_owned(),
    )
}

fn machine_unknown(server: &ServerName) -> CliError {
    CliError::new(
        "exec-unavailable",
        UNAVAILABLE,
        format!(
            "{server} hides its boot ID, so Yonder cannot verify that the program would run in \
             the same directory it flushed to"
        ),
        "Nothing has run. On a Linux server, allow this login to read \
         `/proc/sys/kernel/random/boot_id` (mounting `/proc` with `subset=pid` hides it)."
            .to_owned(),
    )
}
