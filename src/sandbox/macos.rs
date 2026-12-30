//! macOS sandbox using a sandbox profile.

use std::{
    ffi::CString,
    fs::{self, File},
    io,
};

use rustix::fs::getpath;

use crate::unix::confine_to_profile;

/// Confines the process and all of its threads to `root` for the rest of its life.
///
/// The process can then no longer read, create, change, rename or delete anything outside `root`, start a
/// program, use the network or a system service, or signal another process. Of files outside `root`, it can
/// only find out whether they exist and where a symlink leads, because the path to `root` can pass through a
/// symlink. Files that were already open stay usable.
///
/// A profile ignores capitalisation, even on a case-sensitive volume, so a directory beside `root` whose
/// name differs only in case is not protected.
pub fn confine(root: &File) -> io::Result<()> {
    // The profile applies to the path that the kernel has for the directory.
    let root = getpath(root)?;
    let root = root.to_str().map_err(io::Error::other)?;
    let root = root.replace('\\', r"\\").replace('"', r#"\""#);

    // `(deny default)` still allows what the last two denials block. Those system calls create objects that
    // outlast the process, and the system has only a few IDs for them.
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

    // Apple does not document passing a profile as text, so verify that the sandbox is actually enforced.
    match fs::read_dir("/") {
        Err(error) if error.kind() == io::ErrorKind::PermissionDenied => Ok(()),
        _ => Err(io::Error::other(
            "Yonder could not verify that macOS enforces the sandbox profile",
        )),
    }
}
