//! Telling the server to abandon an in-flight large file transfer.

use crate::{
    daemon::primary::{Pending, Primary},
    error::CliError,
    protocol::message::{Request, SyncKey},
};

/// Tracks the large files that a server has not put into place yet. If a flush ends before that for any
/// reason, dropping this sends [`Request::GiveUpFiles`], so that the server does not keep them for the rest
/// of the connection.
pub struct Unfinished<'a> {
    primary: &'a Primary,
    key: SyncKey,
    /// Sequence number of the last file that was started, unless all files are in place.
    number: Option<u64>,
}

impl<'a> Unfinished<'a> {
    pub fn new(primary: &'a Primary, key: SyncKey) -> Self {
        Self {
            primary,
            key,
            number: None,
        }
    }

    /// Sends a flush request and updates which large files are unfinished.
    pub async fn send(&mut self, request: Request) -> Result<Pending, CliError> {
        let number = match &request {
            Request::StartFile { number, .. } => Some(*number),
            Request::PlaceFiles { .. } => None,
            _ => self.number,
        };

        // Update `number` only after the request is sent, because until then the server still holds the
        // previous files.
        let pending = self.primary.send(request).await?;
        self.number = number;
        Ok(pending)
    }
}

impl Drop for Unfinished<'_> {
    fn drop(&mut self) {
        if let Some(number) = self.number {
            self.primary.give_up_files(self.key.clone(), number);
        }
    }
}
