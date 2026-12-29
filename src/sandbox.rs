//! The sandbox around the process that answers a client.

#[cfg(target_os = "linux")]
mod linux;
#[cfg(target_os = "macos")]
mod macos;

#[cfg(target_os = "linux")]
pub use linux::confine;
#[cfg(target_os = "macos")]
pub use macos::confine;
