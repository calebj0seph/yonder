//! System calls of Unix that our crates do not have in a safe form that fits. This is the only module for Unix
//! with `unsafe` code, and every function here is safe to call in any state.

#[cfg(all(has_server, target_os = "macos"))]
use std::{ffi::CStr, ptr};
use std::{fs, io};

#[cfg(has_server)]
use rustix::process::Pid;

#[cfg(all(test, has_server))]
mod tests;

/// Keeps every file that is open now, apart from the standard streams, from all programs that this process
/// starts from now on. The files stay open here.
pub fn keep_open_files() -> io::Result<()> {
    for entry in fs::read_dir("/dev/fd")? {
        let name = entry?.file_name();
        let number = name.to_str().and_then(|name| name.parse().ok());
        let Some(number @ 3_i32..) = number else {
            continue;
        };
        // SAFETY: `F_SETFD` takes a number and a flag, and neither reads nor writes our memory, so no number is
        // invalid here. For one that is closed, the call only fails. If another thread has closed the file since
        // we listed it, and opened another one with its number, that one gets a flag that the standard library
        // gives every file that it opens.
        #[expect(unsafe_code)]
        let result = unsafe { libc::fcntl(number, libc::F_SETFD, libc::FD_CLOEXEC) };
        if result == -1 {
            let error = io::Error::last_os_error();
            // The file has closed since we listed it.
            if error.raw_os_error() != Some(libc::EBADF) {
                return Err(error);
            }
        }
    }
    Ok(())
}

/// Returns the leader of the session in which a process is, or `None` when the system does not say, as for a
/// process that has gone or a leader that has no ID in our namespace.
///
/// `rustix` makes a [`Pid`] of the 0 that Linux returns for such a leader, which is undefined behaviour.
#[cfg(has_server)]
pub fn session_of(process: Pid) -> Option<Pid> {
    // SAFETY: `getsid` takes a number and returns one, and neither reads nor writes our memory. Every number is
    // valid. For one that no process has, the call only fails.
    #[expect(unsafe_code)]
    let leader = unsafe { libc::getsid(process.as_raw_pid()) };
    // It is -1 for a failure, and 0 for a leader in another namespace.
    (leader > 0).then(|| Pid::from_raw(leader))?
}

/// Returns the IDs of all processes.
#[cfg(all(has_server, target_os = "macos"))]
pub fn process_ids() -> io::Result<Vec<Pid>> {
    let mut ids = vec![0; 4096];
    loop {
        let size = i32::try_from(size_of_val(ids.as_slice())).expect("a system has few processes");
        // SAFETY: `proc_listallpids` writes whole IDs, of at most `size` bytes together, to the buffer. The buffer is
        // valid for writes of `size` bytes and aligned for IDs, and nothing else uses it during the call.
        #[expect(unsafe_code)]
        let count = unsafe { libc::proc_listallpids(ids.as_mut_ptr().cast(), size) };
        let count = usize::try_from(count).unwrap_or(0);
        if count == 0 {
            // This process is always there, so the call has failed.
            return Err(io::Error::last_os_error());
        }
        if count < ids.len() {
            ids.truncate(count);
            return Ok(ids.into_iter().filter_map(Pid::from_raw).collect());
        }
        // Some may have had no room.
        ids.resize(2 * ids.len(), 0);
    }
}

/// Returns the random ID that macOS gives to each of its starts.
#[cfg(all(has_server, target_os = "macos"))]
pub fn boot_session() -> io::Result<String> {
    let name = c"kern.bootsessionuuid";
    // A UUID has 36 characters, and a NUL comes after them. The call fails for a longer value, and a shorter one
    // leaves another NUL, which `from_bytes_with_nul` refuses.
    let mut id = [0_u8; 37];
    let mut length = id.len();
    // SAFETY: `name` ends with a NUL. `id` is valid for writes of `length` bytes, which is all that `sysctlbyname`
    // writes there, and `length` for a read and a write. The new value may be null when its length is 0, and nothing
    // is set then.
    #[expect(unsafe_code)]
    let result = unsafe {
        libc::sysctlbyname(
            name.as_ptr(),
            id.as_mut_ptr().cast(),
            &raw mut length,
            ptr::null_mut(),
            0,
        )
    };
    if result == -1 {
        return Err(io::Error::last_os_error());
    }
    let id = CStr::from_bytes_with_nul(&id).map_err(io::Error::other)?;
    id.to_str().map(str::to_owned).map_err(io::Error::other)
}
