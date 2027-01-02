//! Safe wrapper for a Windows API for job objects, which our crates do not provide.

#![warn(
    clippy::multiple_unsafe_ops_per_block,
    clippy::undocumented_unsafe_blocks
)]

use std::{io, ptr};

use windows_sys::Win32::System::JobObjects::IsProcessInJob;
use winsafe::HPROCESS;

/// Returns whether this process is in any job object.
pub fn is_in_job() -> io::Result<bool> {
    let mut is_in_job = 0;

    // SAFETY:
    // - The handle of the current process is a constant that is always valid and has all access rights.
    // - Null instead of a job asks about any job.
    // - `is_in_job` is a local variable of the type that Windows writes, so the pointer to it is valid and
    //   aligned.
    #[expect(unsafe_code)]
    let is_read = unsafe {
        IsProcessInJob(
            HPROCESS::GetCurrentProcess().ptr(),
            ptr::null_mut(),
            &raw mut is_in_job,
        )
    };
    if is_read == 0 {
        return Err(io::Error::last_os_error());
    }

    Ok(is_in_job != 0)
}
