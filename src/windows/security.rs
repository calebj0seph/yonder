//! Safe wrappers for the Windows APIs that control access to files and named pipes, which our crates do
//! not provide.
//!
//! This is the only Windows module with `unsafe` code.

#![warn(
    clippy::multiple_unsafe_ops_per_block,
    clippy::undocumented_unsafe_blocks
)]

use std::{
    ffi::c_void,
    fs::File,
    io,
    marker::PhantomData,
    os::windows::{fs::OpenOptionsExt, io::AsRawHandle},
    path::Path,
    ptr::{self, NonNull},
};

use tokio::net::windows::named_pipe::{NamedPipeServer, ServerOptions};
use windows_sys::Win32::{
    Foundation::{ERROR_SUCCESS, LocalFree},
    Security::{
        ACL,
        Authorization::{
            ConvertStringSecurityDescriptorToSecurityDescriptorW, SDDL_REVISION_1, SE_FILE_OBJECT,
            SetSecurityInfo,
        },
        DACL_SECURITY_INFORMATION, GetSecurityDescriptorDacl, PROTECTED_DACL_SECURITY_INFORMATION,
        SECURITY_ATTRIBUTES,
    },
};
use winsafe::co::{ACCESS_RIGHTS, FILE_FLAG};

#[cfg(test)]
pub mod tests;

/// A self-relative security descriptor allocated by Windows (its access rules live in the same allocation).
///
/// The pointer refers to a valid immutable descriptor that is freed only when this value is dropped.
pub struct SecurityDescriptor(NonNull<c_void>);

/// Access rules (DACL) inside a [`SecurityDescriptor`], always present.
///
/// Points to a valid `ACL` inside the borrowed descriptor.
pub struct Dacl<'descriptor> {
    list: NonNull<ACL>,
    descriptor: PhantomData<&'descriptor SecurityDescriptor>,
}

/// Parses a security descriptor from [Security Descriptor Definition Language (SDDL)].
///
/// [Security Descriptor Definition Language (SDDL)]: https://learn.microsoft.com/en-us/windows/win32/secauthz/security-descriptor-string-format
pub fn convert_string_security_descriptor_to_security_descriptor(
    text: &str,
) -> io::Result<SecurityDescriptor> {
    if text.contains('\0') {
        let message = "the security descriptor contains a NUL byte";
        return Err(io::Error::new(io::ErrorKind::InvalidInput, message));
    }

    let text: Vec<u16> = text.encode_utf16().chain([0]).collect();
    let mut descriptor = ptr::null_mut();

    // SAFETY:
    // - `text` ends with a zero and has no other. It lives until the end of this function, and Windows only
    //   reads it.
    // - `descriptor` is a local variable of the type that Windows writes, so the pointer to it is valid and
    //   aligned.
    // - The size of the descriptor is optional, and null leaves it out.
    #[expect(unsafe_code)]
    let is_converted = unsafe {
        ConvertStringSecurityDescriptorToSecurityDescriptorW(
            text.as_ptr(),
            SDDL_REVISION_1,
            &raw mut descriptor,
            ptr::null_mut(),
        )
    };
    if is_converted == 0 {
        return Err(io::Error::last_os_error());
    }

    let descriptor = NonNull::new(descriptor);
    descriptor
        .map(SecurityDescriptor)
        .ok_or_else(|| io::Error::other("Windows returned no security descriptor"))
}

impl Drop for SecurityDescriptor {
    fn drop(&mut self) {
        // SAFETY: `ConvertStringSecurityDescriptorToSecurityDescriptorW` requires freeing the descriptor with
        // `LocalFree`. Nothing else frees it, and every `Dacl` pointing into it borrows `self`, so nothing
        // can still use it here.
        #[expect(unsafe_code)]
        unsafe {
            LocalFree(self.0.as_ptr())
        };
    }
}

/// Returns the DACL of `descriptor`. Fails if the descriptor has no DACL, because Windows treats a missing
/// or null DACL as granting access to everyone.
pub fn get_security_descriptor_dacl(descriptor: &SecurityDescriptor) -> io::Result<Dacl<'_>> {
    let mut is_present = 0;
    let mut list = ptr::null_mut();
    let mut is_default = 0;

    // SAFETY:
    // - The descriptor is valid while `descriptor` is borrowed.
    // - The other pointers are to local variables of the types that Windows writes, so they are valid and
    //   aligned.
    #[expect(unsafe_code)]
    let is_read = unsafe {
        GetSecurityDescriptorDacl(
            descriptor.0.as_ptr(),
            &raw mut is_present,
            &raw mut list,
            &raw mut is_default,
        )
    };
    if is_read == 0 {
        return Err(io::Error::last_os_error());
    }

    // Windows leaves `list` unset when no DACL is present, and sets it to null for a DACL that allows
    // everything.
    match NonNull::new(list) {
        Some(list) if is_present != 0 => Ok(Dacl {
            list,
            descriptor: PhantomData,
        }),
        _ => Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "the security descriptor has no access rules",
        )),
    }
}

/// Replaces all access rules on a file or directory with `dacl` and disables inheritance. Follows links.
///
/// Entries inside a directory inherit the new rules instead of the rules they previously inherited. Windows
/// skips any entry whose rules we cannot change and still returns success.
pub fn set_security_info(path: &Path, dacl: &Dacl<'_>) -> io::Result<()> {
    // With `MAXIMUM_ALLOWED`, Windows would not update the rules of entries inside a directory.
    let rights = ACCESS_RIGHTS::READ_CONTROL | ACCESS_RIGHTS::WRITE_DAC;
    let file = File::options()
        .access_mode(rights.raw())
        // Windows requires `BACKUP_SEMANTICS` to open a directory.
        .custom_flags(FILE_FLAG::BACKUP_SEMANTICS.raw())
        .open(path)?;

    // SAFETY:
    // - The handle stays open until this function returns and refers to a file or directory, because we
    //   opened it as such.
    // - `dacl` points to a valid `ACL` that lives while `dacl` is borrowed, and Windows only reads it.
    // - The remaining pointers are for owner, group and audit rules, and may be null because the flags
    //   request none of those.
    #[expect(unsafe_code)]
    let error = unsafe {
        SetSecurityInfo(
            file.as_raw_handle(),
            SE_FILE_OBJECT,
            DACL_SECURITY_INFORMATION | PROTECTED_DACL_SECURITY_INFORMATION,
            ptr::null_mut(),
            ptr::null_mut(),
            dacl.list.as_ptr(),
            ptr::null(),
        )
    };
    match error {
        ERROR_SUCCESS => Ok(()),
        error => Err(io::Error::from_raw_os_error(error.cast_signed())),
    }
}

/// Creates the first instance of a named pipe, applying `descriptor`'s access rules to every instance of the
/// pipe. Fails if the pipe already exists or if `descriptor` has no access rules.
pub fn create_first_pipe_instance(
    mut options: ServerOptions,
    name: &str,
    descriptor: &SecurityDescriptor,
) -> io::Result<NamedPipeServer> {
    get_security_descriptor_dacl(descriptor)?;

    let mut attributes = SECURITY_ATTRIBUTES {
        nLength: size_of::<SECURITY_ATTRIBUTES>() as u32,
        lpSecurityDescriptor: descriptor.0.as_ptr(),
        bInheritHandle: 0,
    };
    options.first_pipe_instance(true);

    // SAFETY: `attributes` is a valid `SECURITY_ATTRIBUTES` with its own size. It lives until this function
    // returns, and its descriptor stays valid while `descriptor` is borrowed. Windows only reads both during
    // the call (.NET relies on this too, freeing them before returning the pipe).
    #[expect(unsafe_code)]
    let pipe =
        unsafe { options.create_with_security_attributes_raw(name, (&raw mut attributes).cast()) };
    pipe
}
