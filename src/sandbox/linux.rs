//! Linux sandbox built from Landlock and a seccomp filter.

use std::fs::File;

use landlock::{
    ABI, Access, AccessFs, AccessNet, BitFlags, CompatLevel, Compatible, PathBeneath, Ruleset,
    RulesetAttr, RulesetCreatedAttr, RulesetError, Scope, make_bitflags,
};

mod filter;

/// Minimum Landlock ABI required. Before version 3 (Linux 6.2), a confined process could still truncate files
/// outside the root.
const REQUIRED: ABI = ABI::V3;

/// Newest Landlock ABI supported by the `landlock` crate.
const NEWEST: ABI = ABI::V10;

/// What the process may do inside the root. It cannot start programs or create device files,
/// named pipes or sockets there.
const ALLOWED: BitFlags<AccessFs> = make_bitflags!(AccessFs::{
    ReadFile | ReadDir | WriteFile | Truncate | MakeReg | MakeDir | MakeSym | Refer | RemoveFile
        | RemoveDir
});

/// The reason that the process could not be confined.
#[derive(Debug, thiserror::Error)]
pub enum SandboxError {
    #[error(
        "the server's kernel does not support Landlock version 3, which Yonder's sandbox requires \
         (available since Linux 6.2, if Landlock is enabled)"
    )]
    Unsupported,
    #[error("could not set up the sandbox: {0}")]
    Landlock(#[from] RulesetError),
    #[error("could not set up the sandbox, which requires seccomp filters: {0}")]
    Filter(#[from] seccompiler::Error),
}

/// Confines the process to the directory `root` for the rest of its life.
///
/// Call it before the process starts a thread, because it covers only the calling thread and the
/// threads that start after it.
///
/// The process can then no longer open, create, change, rename or delete anything outside `root`,
/// start a program, or share a socket, memory, messages or semaphores with another process. Newer
/// kernels also deny signals to processes outside the sandbox. We make no exceptions, because the process
/// already has its libraries loaded.
///
/// Inside `root`, a mode, an owner, times and extended attributes can be changed only through an
/// open file, because the filter cannot tell where a path leads.
///
/// The sandbox does not cover everything. `stat`, `readlink` and `getxattr` still work outside
/// `root`, descriptors that are already open, such as the standard streams, stay usable, and the
/// process can change the priority and the limits of the user's other processes.
pub fn confine(root: &File) -> Result<(), SandboxError> {
    Ruleset::default()
        .set_compatibility(CompatLevel::HardRequirement)
        .handle_access(AccessFs::from_all(REQUIRED))
        .map_err(|_| SandboxError::Unsupported)?
        // Deny additional operations on newer kernels where supported, such as TCP from Linux 6.7.
        .set_compatibility(CompatLevel::BestEffort)
        .handle_access(AccessFs::from_all(NEWEST))?
        .handle_access(AccessNet::from_all(NEWEST))?
        .scope(Scope::from_all(NEWEST))?
        .create()?
        .add_rule(PathBeneath::new(root, ALLOWED))?
        .restrict_self()?;

    Ok(filter::install()?)
}
