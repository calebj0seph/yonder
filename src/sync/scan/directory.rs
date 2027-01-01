//! Listing a directory on the client together with the metadata of its entries.
//!
//! An entry can be gone by the time we ask for its kind or metadata, which then fails with
//! [`NotFound`](std::io::ErrorKind::NotFound).

#[cfg(target_os = "linux")]
mod linux;
#[cfg(not(target_os = "linux"))]
mod portable;
#[cfg(test)]
mod tests;

#[cfg(target_os = "linux")]
pub use linux::{Entry, list};
#[cfg(not(target_os = "linux"))]
pub use portable::{Entry, list};
