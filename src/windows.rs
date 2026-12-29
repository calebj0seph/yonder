//! Parts of the Windows API that the standard library does not have.

use std::io;

use winsafe::{HACCESSTOKEN, TokenInfo, co};

pub mod security;

/// Returns the security identifier of the user who runs this process.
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
