//! The sandbox from a profile of macOS.

use std::{
    ffi::CString,
    fs::{self, File},
    io,
};

use rustix::fs::getpath;

use crate::unix::confine_to_profile;

/// Confines the process to the directory `root` for the rest of its life, with all its threads.
///
/// The process can then no longer read, create, change, rename or delete anything outside `root`, start a program,
/// use the network or a service of the system, or signal another process. Of files outside it can only find out whether
/// they exist and where a symlink leads, because the path to `root` can go through one. Files that were open before
/// stay usable.
///
/// A profile ignores capitalisation, also on a volume that does not. A directory beside `root` whose name differs from
/// it only in that is therefore not protected.
pub fn confine(root: &File) -> io::Result<()> {
    // The profile applies to the path that the kernel has for the directory.
    let root = getpath(root)?;
    let root = root.to_str().map_err(io::Error::other)?;
    let root = root.replace('\\', r"\\").replace('"', r#"\""#);
    // `(deny default)` leaves open what the last two denials name. Those system calls create objects that outlast
    // the process, and the system has only a few IDs for them.
    let profile = format!(
        r#"(version 1)
        (deny default)
        (allow file-read-metadata (vnode-type SYMLINK))
        (allow file-read* file-write* (subpath "{root}"))
        (deny file-write-create (vnode-type FIFO SOCKET BLOCK-DEVICE CHARACTER-DEVICE))
        (deny process-info* nvram* iokit-get-properties)
        (deny syscall-unix (syscall-number SYS_shmget SYS_semget SYS_msgget SYS_shmsys SYS_semsys SYS_msgsys))"#
    );
    confine_to_profile(&CString::new(profile)?)?;
    // Apple does not document that a profile can be a text, so we make sure that it counts.
    match fs::read_dir("/") {
        Err(error) if error.kind() == io::ErrorKind::PermissionDenied => Ok(()),
        _ => Err(io::Error::other("macOS does not apply Yonder's profile")),
    }
}
