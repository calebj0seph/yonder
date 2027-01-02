//! Windows API wrappers not provided by the standard library.

use std::io;

use winsafe::{
    DisabPriv, HACCESSTOKEN, HPROCESS, LUID_AND_ATTRIBUTES, LookupPrivilegeValue, SysResult,
    TOKEN_PRIVILEGES, TokenInfo, co,
};

pub mod job;
pub mod security;

/// Disables all privileges in this process and in every program that it starts, except the one that lets
/// every user pass through directories that they cannot list.
///
/// With the backup and restore privileges, Windows ignores access rules and another program's read lock when a
/// file is opened with `BACKUP_SEMANTICS`, which is the only way to open a directory. Most privileges are
/// disabled until a program enables them for itself and everything it starts. Git Bash enables these two for
/// administrators, and WMI, with which we start the daemon, enables all that the user has.
pub fn disable_privileges() -> io::Result<()> {
    let disable = || -> SysResult<()> {
        let pass_through = LookupPrivilegeValue(None, co::SE_PRIV::CHANGE_NOTIFY_NAME)?;
        let token = HACCESSTOKEN::GetCurrentProcessToken();
        let class = co::TOKEN_INFORMATION_CLASS::Privileges;
        let TokenInfo::Privileges(all) = token.GetTokenInformation(class)? else {
            unreachable!("the information has the requested class");
        };

        let disabled: Vec<_> = all
            .Privileges()
            .iter()
            .filter(|one| one.Luid != pass_through && one.Attributes.has(co::SE_PRIV_ATTR::ENABLED))
            .map(|one| LUID_AND_ATTRIBUTES::new(one.Luid, co::SE_PRIV_ATTR::NoValue))
            .collect();
        // A process with a restricted token may not be allowed to change it, and has nothing to disable.
        if disabled.is_empty() {
            return Ok(());
        }

        let disabled = TOKEN_PRIVILEGES::new(&disabled)?;
        HPROCESS::GetCurrentProcess()
            .OpenProcessToken(co::TOKEN::ADJUST_PRIVILEGES)?
            .AdjustTokenPrivileges(DisabPriv::Privs(&disabled))
    };
    disable().map_err(os_error)
}

/// Returns the security identifier (SID) of the user running this process.
pub fn current_user() -> io::Result<String> {
    let token = HACCESSTOKEN::GetCurrentProcessToken();
    match token.GetTokenInformation(co::TOKEN_INFORMATION_CLASS::User) {
        Ok(TokenInfo::User(user)) => {
            let user = user.User.Sid().expect("a token has a user");
            Ok(user.to_string())
        }
        Ok(_) => unreachable!("the information has the requested class"),
        Err(error) => Err(os_error(error)),
    }
}

pub fn os_error(error: co::ERROR) -> io::Error {
    io::Error::from_raw_os_error(error.raw().cast_signed())
}
