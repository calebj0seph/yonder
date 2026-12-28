//! Telling a server that no more of a large file comes.

use crate::{
    daemon::primary::{Pending, Primary},
    error::CliError,
    protocol::message::{Request, SyncKey},
};

/// Knows which large file is on its way to a server. However a flush ends in the middle of one, dropping this
/// tells the server, which otherwise keeps the file and the room for its recipe as long as the connection
/// lives.
pub struct Unfinished<'a> {
    primary: &'a Primary,
    key: SyncKey,
    /// The number of the file.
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

    /// Sends a request of the flush.
    pub async fn send(&mut self, request: Request) -> Result<Pending, CliError> {
        let number = match &request {
            Request::StartFile { number, .. } => Some(*number),
            Request::EndFile { .. } => None,
            request if request.gives_up_file() => None,
            _ => self.number,
        };
        // Until the request is on its way, the server still has the last file.
        let pending = self.primary.send(request).await?;
        self.number = number;
        Ok(pending)
    }

    /// Says that something else has told the server.
    pub fn forget(&mut self) {
        self.number = None;
    }
}

impl Drop for Unfinished<'_> {
    fn drop(&mut self) {
        if let Some(number) = self.number {
            self.primary.give_up_file(self.key.clone(), number);
        }
    }
}
