//! Telling the server to abandon an in-flight large file transfer.

use crate::{
    daemon::primary::{Pending, Primary},
    error::CliError,
    protocol::message::{Request, SyncKey},
};

/// Tracks the large file currently being sent to a server. If a flush ends mid-transfer for any reason,
/// dropping this sends [`Request::GiveUpFile`] so the server does not keep the partial file and its recipe
/// room for the rest of the connection.
pub struct Unfinished<'a> {
    primary: &'a Primary,
    key: SyncKey,
    /// Sequence number of the in-flight large file, if any.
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

    /// Sends a flush request and updates which large file is in flight.
    pub async fn send(&mut self, request: Request) -> Result<Pending, CliError> {
        let number = match &request {
            Request::StartFile { number, .. } => Some(*number),
            Request::EndFile { .. } => None,
            request if request.gives_up_file() => None,
            _ => self.number,
        };

        // Update `number` only after the request is sent, because until then the server still holds the
        // previous file.
        let pending = self.primary.send(request).await?;
        self.number = number;
        Ok(pending)
    }
}

impl Drop for Unfinished<'_> {
    fn drop(&mut self) {
        if let Some(number) = self.number {
            self.primary.give_up_file(self.key.clone(), number);
        }
    }
}
