//! The control socket as a named pipe.

use std::{io, path::Path, time::Duration};

use interprocess::{
    local_socket::ListenerOptions,
    os::windows::{local_socket::ListenerOptionsExt, security_descriptor::SecurityDescriptor},
};
use tokio::net::windows::named_pipe::{ClientOptions, NamedPipeClient};
use widestring::U16CString;
use winsafe::co;

use crate::windows::current_user;

pub type ClientStream = NamedPipeClient;

/// Returns a random name, because every user can see the names of pipes and create a pipe with a
/// name that they expect.
pub fn address(_state_directory: &Path) -> io::Result<String> {
    Ok(format!(r"\\.\pipe\yonder-{}", super::random_hex()?))
}

/// Gives all access to the current user and none to anyone else. The default would let every user
/// read from the pipe.
pub fn restrict(options: ListenerOptions<'_>) -> io::Result<ListenerOptions<'_>> {
    let user = current_user()?;
    let rules = U16CString::from_str(format!("D:P(A;;GA;;;{user})")).map_err(io::Error::other)?;
    Ok(options.security_descriptor(SecurityDescriptor::deserialize(&rules)?))
}

/// Connects with Tokio's client and not with the one of `interprocess`, because only Tokio's keeps
/// the program at the other end from acting as the current user.
pub async fn connect(address: &str) -> io::Result<ClientStream> {
    loop {
        match ClientOptions::new().open(address) {
            // Another command has just taken the free instance, and the daemon creates a new one.
            Err(error)
                if error.raw_os_error() == Some(co::ERROR::PIPE_BUSY.raw().cast_signed()) =>
            {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            result => return result,
        }
    }
}
