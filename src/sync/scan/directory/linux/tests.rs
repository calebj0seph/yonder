use std::{fs, io::ErrorKind, os::unix::net::UnixListener};

use super::*;
use crate::test_directory::TestDirectory;

/// Returns the kind of `name` in `directory` on a file system that does not store kinds in the directory.
fn unlisted_kind(directory: &TestDirectory, name: &CStr) -> io::Result<Kind> {
    let entry = Entry {
        directory: &fs::File::open(directory.path())?.into(),
        name,
        listed_type: FileType::Unknown,
    };
    entry.kind()
}

#[test]
fn finds_out_a_kind_that_the_listing_lacks() {
    let directory = TestDirectory::new();
    let path = |name| directory.path().join(name);
    fs::write(path("file"), "").unwrap();
    fs::create_dir(path("directory")).unwrap();
    std::os::unix::fs::symlink("file", path("symlink")).unwrap();
    let _socket = UnixListener::bind(path("socket")).unwrap();

    for (name, expected) in [
        (c"file", Kind::File),
        (c"directory", Kind::Directory),
        (c"symlink", Kind::Symlink),
        (c"socket", Kind::Special),
    ] {
        assert_eq!(unlisted_kind(&directory, name).unwrap(), expected);
    }
}

#[test]
fn tells_that_an_entry_has_gone() {
    let error = unlisted_kind(&TestDirectory::new(), c"gone").unwrap_err();
    assert_eq!(error.kind(), ErrorKind::NotFound);
}
