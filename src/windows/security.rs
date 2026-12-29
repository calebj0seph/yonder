//! Safe wrappers of the Windows functions that set who can access a file or a pipe. Our crates have none.
//!
//! This is the only module for Windows with unsafe code.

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

/// A security descriptor, which Windows has allocated for us.
///
/// The pointer is to a valid descriptor that nobody changes, and only dropping this frees it. The descriptor is
/// self-relative, which means that its access rules are in the same allocation.
pub struct SecurityDescriptor(NonNull<c_void>);

/// The access rules in a [`SecurityDescriptor`], which are never missing.
///
/// The pointer is to a valid list inside the descriptor, which this borrows.
pub struct Dacl<'descriptor> {
    list: NonNull<ACL>,
    descriptor: PhantomData<&'descriptor SecurityDescriptor>,
}

/// Reads a descriptor in the [security descriptor definition language].
///
/// [security descriptor definition language]: https://learn.microsoft.com/en-us/windows/win32/secauthz/security-descriptor-string-format
pub fn convert_string_security_descriptor_to_security_descriptor(
    text: &str,
) -> io::Result<SecurityDescriptor> {
    if text.contains('\0') {
        let message = "the security descriptor has a zero in its text";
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
        // SAFETY: The function that made the descriptor says to free it with `LocalFree`. Nothing else frees it,
        // and every `Dacl` that points into it borrows it, so nobody uses it any more.
        #[expect(unsafe_code)]
        unsafe {
            LocalFree(self.0.as_ptr())
        };
    }
}

/// Returns the access rules of a descriptor. It fails when the descriptor has none, because Windows would then
/// give access to everybody.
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
    // Windows does not set `list` when there is no list, and sets it to null for a list that allows everything.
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

/// Replaces all access rules of a file or directory by `dacl`, so that it inherits none. A link stands for what it
/// leads to.
///
/// What is in a directory inherits the new rules in place of those that it had inherited. Windows leaves out a
/// file whose rules we may not change, and this then still succeeds.
pub fn set_security_info(path: &Path, dacl: &Dacl<'_>) -> io::Result<()> {
    // With `MAXIMUM_ALLOWED`, Windows would not change the rules of what is in a directory.
    let rights = ACCESS_RIGHTS::READ_CONTROL | ACCESS_RIGHTS::WRITE_DAC;
    let file = File::options()
        .access_mode(rights.raw())
        // Windows opens a directory only with this.
        .custom_flags(FILE_FLAG::BACKUP_SEMANTICS.raw())
        .open(path)?;
    // SAFETY:
    // - The handle is open until the end of this function, and it is one of a file or directory, because we have
    //   opened it as such.
    // - `dacl` points to a valid list, which lives while `dacl` is borrowed. Windows only reads it.
    // - The other pointers are for an owner, a group and audit rules. They may be null, because the flags name
    //   none of these.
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

/// Creates the first instance of a pipe. The access rules of `descriptor` then apply to every instance. It fails
/// when the pipe exists already, or when the descriptor has no access rules.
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
    // SAFETY: `attributes` is a valid `SECURITY_ATTRIBUTES` with its own size. It lives until the end of this
    // function, and its descriptor is valid while `descriptor` is borrowed. Windows only reads both during the
    // call. .NET relies on that too, and frees them before it returns the pipe.
    #[expect(unsafe_code)]
    let pipe =
        unsafe { options.create_with_security_attributes_raw(name, (&raw mut attributes).cast()) };
    pipe
}
