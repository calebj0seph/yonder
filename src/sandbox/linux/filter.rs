//! The seccomp filter, which denies what Landlock does not cover.

use std::{collections::BTreeMap, env::consts::ARCH};

use seccompiler::{
    BackendError, BpfProgram, SeccompAction, SeccompCmpArgLen, SeccompCmpOp, SeccompCondition,
    SeccompFilter, SeccompRule,
};

// `libc` does not have these numbers, which are the same on every architecture.
const SYS_SETXATTRAT: i64 = 463;
const SYS_REMOVEXATTRAT: i64 = 466;
const SYS_FILE_SETATTR: i64 = 469;

/// System calls that are always denied.
const DENIED: &[i64] = &[
    // They change a file's mode, owner, times or attributes by its path.
    libc::SYS_fchmodat,
    libc::SYS_fchmodat2,
    libc::SYS_fchownat,
    libc::SYS_setxattr,
    libc::SYS_lsetxattr,
    SYS_SETXATTRAT,
    libc::SYS_removexattr,
    libc::SYS_lremovexattr,
    SYS_REMOVEXATTRAT,
    SYS_FILE_SETATTR,
    #[cfg(target_arch = "x86_64")]
    libc::SYS_chmod,
    #[cfg(target_arch = "x86_64")]
    libc::SYS_chown,
    #[cfg(target_arch = "x86_64")]
    libc::SYS_lchown,
    #[cfg(target_arch = "x86_64")]
    libc::SYS_utime,
    #[cfg(target_arch = "x86_64")]
    libc::SYS_utimes,
    #[cfg(target_arch = "x86_64")]
    libc::SYS_futimesat,
    // A seccomp filter cannot inspect the access mode passed to `openat2` (see `install`). `cap-std` falls
    // back to `openat`.
    libc::SYS_openat2,
    libc::SYS_socket,
    // The kernel would run the operations in the ring without this filter.
    libc::SYS_io_uring_setup,
    // The user's other processes can share memory, messages and semaphores through these.
    libc::SYS_shmget,
    libc::SYS_shmat,
    libc::SYS_shmctl,
    libc::SYS_msgget,
    libc::SYS_msgsnd,
    libc::SYS_msgrcv,
    libc::SYS_msgctl,
    libc::SYS_semget,
    libc::SYS_semop,
    libc::SYS_semtimedop,
    libc::SYS_semctl,
    libc::SYS_mq_open,
    libc::SYS_mq_unlink,
];

/// Makes the denied calls fail with `EPERM` in this thread and the threads that start after it.
///
/// Everything else stays allowed, because Rust, the C library and our crates can start to use
/// other calls at any time. A process that makes a 32-bit call on a 64-bit kernel is killed.
pub fn install() -> Result<(), seccompiler::Error> {
    let mut rules: BTreeMap<_, _> = DENIED.iter().map(|&call| (call, Vec::new())).collect();

    // Landlock allows a file outside the root to be opened with access mode 3, which permits
    // neither reading nor writing. `fchmod` accepts such a file.
    // `libc::O_ACCMODE` has more bits than these with musl.
    const WITHOUT_ACCESS: u64 = 3;
    let deny_without_access = |argument| {
        deny_when(
            argument,
            SeccompCmpOp::MaskedEq(WITHOUT_ACCESS),
            WITHOUT_ACCESS,
        )
    };

    #[cfg(target_arch = "x86_64")]
    rules.insert(libc::SYS_open, vec![deny_without_access(1)?]);
    rules.insert(libc::SYS_openat, vec![deny_without_access(2)?]);

    // Without a path, the call changes the times of an open file.
    let deny_with_path = deny_when(1, SeccompCmpOp::Ne, 0)?;
    rules.insert(libc::SYS_utimensat, vec![deny_with_path]);

    // Tokio needs a pair of stream sockets, which can only reach each other. A socket of another
    // type could still send to any Unix socket by its path.
    // The bits above the type are flags, such as `SOCK_CLOEXEC`.
    const TYPE_MASK: u64 = 0xf;
    let deny_type = |kind| deny_when(1, SeccompCmpOp::MaskedEq(TYPE_MASK), kind as u64);
    let denied_pairs = vec![
        deny_when(0, SeccompCmpOp::Ne, libc::AF_UNIX as u64)?,
        deny_type(libc::SOCK_DGRAM)?,
        deny_type(libc::SOCK_RAW)?,
        deny_type(libc::SOCK_SEQPACKET)?,
    ];
    rules.insert(libc::SYS_socketpair, denied_pairs);

    // x86-64 kernels can have a second table, called x32, whose numbers have this bit.
    if cfg!(target_arch = "x86_64") {
        const X32_BIT: i64 = 0x4000_0000;
        let x32: Vec<_> = rules
            .iter()
            .map(|(call, call_rules)| (call | X32_BIT, call_rules.clone()))
            .collect();
        rules.extend(x32);
    }

    let deny = SeccompAction::Errno(libc::EPERM as u32);
    let filter = SeccompFilter::new(rules, SeccompAction::Allow, deny, ARCH.try_into()?)?;
    seccompiler::apply_filter(&BpfProgram::try_from(filter)?)
}

/// Denies a call when one of its arguments, counted from 0, matches.
fn deny_when(
    argument: u8,
    operator: SeccompCmpOp,
    value: u64,
) -> Result<SeccompRule, BackendError> {
    let condition = SeccompCondition::new(argument, SeccompCmpArgLen::Qword, operator, value)?;
    SeccompRule::new(vec![condition])
}
