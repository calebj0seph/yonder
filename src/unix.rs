//! Unix system calls that our crates do not expose in a suitable safe form. This is the only Unix module
//! with `unsafe` code, and every function here is safe to call in any state.

#[cfg(all(has_server, target_os = "macos"))]
use std::{
    ffi::{CStr, c_char, c_int},
    ptr,
};
use std::{fs, io};

#[cfg(has_server)]
use rustix::process::Pid;

#[cfg(all(test, has_server))]
mod tests;

/// Marks every currently open file descriptor apart from the standard streams as close-on-exec, so child
/// processes do not inherit them while they stay open in this process.
pub fn keep_open_files() -> io::Result<()> {
    for entry in fs::read_dir("/dev/fd")? {
        let name = entry?.file_name();
        let number = name.to_str().and_then(|name| name.parse().ok());
        let Some(number @ 3_i32..) = number else {
            continue;
        };

        // SAFETY: `F_SETFD` takes a file descriptor and a flag, and neither reads nor writes our memory, so
        // no descriptor number is invalid here. For a closed descriptor, the call only fails. If another
        // thread closed the descriptor since we listed `/dev/fd` and opened a new one with the same number,
        // it receives `FD_CLOEXEC`, which the standard library sets on every file it opens anyway.
        #[expect(unsafe_code)]
        let result = unsafe { libc::fcntl(number, libc::F_SETFD, libc::FD_CLOEXEC) };
        if result == -1 {
            let error = io::Error::last_os_error();
            // The descriptor closed since we listed `/dev/fd`.
            if error.raw_os_error() != Some(libc::EBADF) {
                return Err(error);
            }
        }
    }
    Ok(())
}

#[cfg(target_os = "macos")]
#[expect(unsafe_code)]
unsafe extern "C" {
    fn fsgetpath(
        path: *mut libc::c_char,
        size: libc::size_t,
        volume: *mut libc::fsid_t,
        object: u64,
    ) -> libc::ssize_t;
}

/// Returns whether an open file or directory is no longer on its volume. Returns an error if the volume
/// cannot answer or is gone too.
///
/// Checking `/.vol/<volume>/<object>` asks the same thing without `unsafe` code, but can falsely report
/// `NotFound` while an entry is being renamed.
#[cfg(target_os = "macos")]
pub fn is_gone(file: &fs::File) -> io::Result<bool> {
    use std::os::unix::fs::MetadataExt;

    let object = file.metadata()?.ino();
    let mut volume = rustix::fs::fstatfs(file)?.f_fsid;

    // We never use the path. If it does not fit, the call fails with another error than `NotFound`, so the file
    // is not reported as gone.
    let mut path = [0; 1024];

    // SAFETY: The declaration matches Apple's `sys/fsgetpath.h`. `path` is valid for writes of `path.len()`
    // bytes, which is all `fsgetpath` writes, and `volume` is valid for reads. Any `u64` is a valid object
    // ID.
    #[expect(unsafe_code)]
    let length = unsafe { fsgetpath(path.as_mut_ptr(), path.len(), &raw mut volume, object) };
    if length >= 0 {
        return Ok(false);
    }

    let error = io::Error::last_os_error();
    match error.kind() {
        io::ErrorKind::NotFound => Ok(true),
        _ => Err(error),
    }
}

#[cfg(target_os = "macos")]
#[expect(unsafe_code)]
unsafe extern "C" {
    fn acl_init(count: libc::c_int) -> *mut libc::c_void;
    fn acl_set_fd(file: libc::c_int, list: *mut libc::c_void) -> libc::c_int;
    fn acl_free(list: *mut libc::c_void) -> libc::c_int;
}

/// Removes the access control list of an open file or directory.
#[cfg(target_os = "macos")]
pub fn remove_access_list(file: &fs::File) -> io::Result<()> {
    use std::os::fd::AsRawFd;

    // SAFETY: The declarations match Apple's `sys/acl.h`, where an ACL is a pointer. `acl_set_fd` receives
    // the non-null list created by `acl_init` and an open file descriptor. `acl_free` frees the list once,
    // and nothing uses it afterwards.
    #[expect(unsafe_code)]
    unsafe {
        let empty = acl_init(0);
        if empty.is_null() {
            return Err(io::Error::last_os_error());
        }

        let is_set = acl_set_fd(file.as_raw_fd(), empty) == 0;
        let error = io::Error::last_os_error();
        acl_free(empty);

        if is_set { Ok(()) } else { Err(error) }
    }
}

/// Returns the session leader of `process`, or `None` if the OS does not report one (for example, if the
/// process no longer exists or its leader has no PID in our namespace).
///
/// `rustix` wraps the `0` that Linux returns for a leader outside our namespace as a [`Pid`], which is
/// undefined behaviour.
#[cfg(has_server)]
pub fn session_of(process: Pid) -> Option<Pid> {
    // SAFETY: `getsid` takes and returns an integer without reading or writing our memory. Every integer is
    // valid, and for one with no matching process the call only fails.
    #[expect(unsafe_code)]
    let leader = unsafe { libc::getsid(process.as_raw_pid()) };
    // Returns -1 on failure, and 0 for a leader in another namespace.
    (leader > 0).then(|| Pid::from_raw(leader))?
}

/// Returns the PIDs of all processes.
#[cfg(all(has_server, target_os = "macos"))]
pub fn process_ids() -> io::Result<Vec<Pid>> {
    let mut ids = vec![0; 4096];
    loop {
        let size = i32::try_from(size_of_val(ids.as_slice())).expect("a system has few processes");

        // SAFETY: `proc_listallpids` writes whole PIDs totalling at most `size` bytes into `ids`. The buffer
        // is valid for writes of `size` bytes and aligned for `pid_t`, and nothing else accesses it during
        // the call.
        #[expect(unsafe_code)]
        let count = unsafe { libc::proc_listallpids(ids.as_mut_ptr().cast(), size) };
        let count = usize::try_from(count).unwrap_or(0);
        if count == 0 {
            // This process always exists, so a count of 0 means the call failed.
            return Err(io::Error::last_os_error());
        }

        if count < ids.len() {
            ids.truncate(count);
            return Ok(ids.into_iter().filter_map(Pid::from_raw).collect());
        }

        // The buffer was full, so some PIDs may not have fit.
        ids.resize(2 * ids.len(), 0);
    }
}

/// Returns the random UUID macOS assigns to each boot.
#[cfg(all(has_server, target_os = "macos"))]
pub fn boot_session() -> io::Result<String> {
    let name = c"kern.bootsessionuuid";

    // A UUID has 36 characters followed by a NUL byte. A longer value makes the call fail, and a shorter one
    // leaves an extra NUL byte that `from_bytes_with_nul` rejects.
    let mut id = [0_u8; 37];
    let mut length = id.len();

    // SAFETY: `name` is NUL-terminated. `id` is valid for writes of `length` bytes, which is all
    // `sysctlbyname` writes, and `length` is valid for reading and writing. The new-value pointer may be
    // null when its length is 0, in which case nothing is written to the sysctl.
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

#[cfg(all(has_server, target_os = "macos"))]
#[expect(unsafe_code)]
unsafe extern "C" {
    fn sandbox_init(profile: *const c_char, flags: u64, error: *mut *mut c_char) -> c_int;
    fn sandbox_free_error(error: *mut c_char);
}

/// Confines this process and all of its threads to `profile` for the rest of its life.
#[cfg(all(has_server, target_os = "macos"))]
pub fn confine_to_profile(profile: &CStr) -> io::Result<()> {
    let mut error = ptr::null_mut();

    // SAFETY: The declarations match Apple's `sandbox.h`. `profile` is NUL-terminated and only read, and
    // `error` is valid for writes. The header reserves all flags except `SANDBOX_NAMED` (which treats
    // `profile` as a name). We rely on the form Chromium uses, with flags 0 and `profile` as profile text.
    #[expect(unsafe_code)]
    let result = unsafe { sandbox_init(profile.as_ptr(), 0, &raw mut error) };
    if result == 0 {
        return Ok(());
    }

    if error.is_null() {
        return Err(io::Error::other(
            "macOS refused to apply the sandbox profile without giving a reason",
        ));
    }

    // SAFETY: After a failure, `error` points to a NUL-terminated string owned by us until
    // `sandbox_free_error`. We copy it before freeing and do not use it afterwards.
    #[expect(unsafe_code)]
    let reason = unsafe {
        let reason = CStr::from_ptr(error).to_string_lossy().into_owned();
        sandbox_free_error(error);
        reason
    };

    Err(io::Error::other(reason))
}
