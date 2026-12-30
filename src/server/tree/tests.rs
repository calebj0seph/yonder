use std::{fs, path::PathBuf};

use cap_std::ambient_authority;

use super::*;
use crate::test_directory::TestDirectory;

/// Depth of the nested directory test. Each level holds a file descriptor, and macOS often defaults to a
/// limit of 256.
const DEPTH: usize = if cfg!(target_os = "macos") { 200 } else { 500 };

/// Temporary directory containing `root/tree` (to be deleted) alongside `outside/file` (which must remain
/// intact).
struct Place {
    directory: TestDirectory,
}

impl Place {
    fn new() -> Self {
        let place = Self {
            directory: TestDirectory::new(),
        };

        fs::create_dir_all(place.path("root/tree")).unwrap();
        fs::create_dir(place.path("outside")).unwrap();
        fs::write(place.path("outside/file"), "content").unwrap();

        place
    }

    fn path(&self, path: &str) -> PathBuf {
        self.directory.path().join(path)
    }

    fn remove(&self) -> io::Result<bool> {
        let root = Dir::open_ambient_dir(self.path("root"), ambient_authority()).unwrap();
        remove(&root, "tree".as_ref())
    }

    #[track_caller]
    fn expect_removed(&self) {
        self.remove().unwrap();
        assert_eq!(fs::read_dir(self.path("root")).unwrap().count(), 0);
        let outside = fs::read_to_string(self.path("outside/file"));
        assert_eq!(outside.unwrap(), "content");
    }
}

#[test]
fn succeeds_when_there_is_nothing() {
    let place = Place::new();
    fs::remove_dir(place.path("root/tree")).unwrap();
    place.expect_removed();
}

#[test]
fn removes_nested_directories() {
    let place = Place::new();
    fs::create_dir_all(place.path("root/tree/a/b/c")).unwrap();
    fs::write(place.path("root/tree/a/b/file"), "").unwrap();

    place.expect_removed();
}

#[test]
fn removes_a_tree_hundreds_of_levels_deep() {
    let place = Place::new();
    let deep = "root/tree".to_owned() + &"/d".repeat(DEPTH);
    fs::create_dir_all(place.path(&deep)).unwrap();

    place.expect_removed();
}

#[test]
fn removes_a_file_in_the_place_of_the_directory() {
    let place = Place::new();
    fs::remove_dir(place.path("root/tree")).unwrap();
    fs::write(place.path("root/tree"), "").unwrap();

    place.expect_removed();
}

#[cfg(has_server)]
mod on_a_server {
    use std::{
        ffi::OsStr,
        os::unix::{
            ffi::OsStrExt,
            fs::{MetadataExt, PermissionsExt, symlink},
        },
    };

    use super::*;

    fn set_mode(path: &Path, mode: u32) {
        fs::set_permissions(path, fs::Permissions::from_mode(mode)).unwrap();
    }

    #[test]
    fn removes_links_without_following_them() {
        let place = Place::new();
        symlink(place.path("outside"), place.path("root/tree/absolute")).unwrap();
        symlink("../../outside", place.path("root/tree/relative")).unwrap();
        symlink("../../outside/file", place.path("root/tree/file")).unwrap();
        symlink("missing", place.path("root/tree/broken")).unwrap();
        fs::hard_link(place.path("outside/file"), place.path("root/tree/hard")).unwrap();

        place.expect_removed();
    }

    #[test]
    fn removes_a_link_in_the_place_of_the_directory() {
        let place = Place::new();
        fs::remove_dir(place.path("root/tree")).unwrap();
        symlink(place.path("outside"), place.path("root/tree")).unwrap();

        place.expect_removed();
    }

    #[test]
    fn removes_unusual_names() {
        let place = Place::new();
        let long = [b'x'; 255];
        let names: [&[u8]; 8] = [b"-rf", b" ", b"\n", b"\\", b"a:b", b"*", &long, b"\xff\xfe"];

        // macOS rejects filenames that are not valid UTF-8.
        let count = if cfg!(target_os = "macos") { 7 } else { 8 };
        for name in &names[..count] {
            let directory = place.path("root/tree").join(OsStr::from_bytes(name));
            fs::create_dir(&directory).unwrap();
            fs::write(directory.join(OsStr::from_bytes(name)), "").unwrap();
        }

        place.expect_removed();
    }

    /// `root` bypasses permission checks, so this test verifies read-only directory handling only when run
    /// as a non-root user.
    #[test]
    fn removes_read_only_directories_without_a_change_outside() {
        let place = Place::new();
        let nested = place.path("root/tree/a/b");
        fs::create_dir_all(&nested).unwrap();
        fs::write(nested.join("file"), "").unwrap();
        symlink(place.path("outside"), nested.join("link")).unwrap();

        set_mode(&nested.join("file"), 0o400);
        for (path, mode) in [(&*nested, 0o500), (nested.parent().unwrap(), 0o400)] {
            set_mode(path, mode);
        }
        set_mode(&place.path("root/tree"), 0o500);
        set_mode(&place.path("outside"), 0o500);

        place.expect_removed();

        let mode = fs::metadata(place.path("outside")).unwrap().mode();
        assert_eq!(mode & 0o777, 0o500);

        set_mode(&place.path("outside"), 0o700);
    }

    /// Another process can swap a symlink into a directory's place while we walk the tree.
    #[test]
    fn does_not_open_a_link_in_the_place_of_a_directory() {
        let place = Place::new();
        fs::create_dir(place.path("root/sibling")).unwrap();
        set_mode(&place.path("root/sibling"), 0o500);
        symlink("sibling", place.path("root/link")).unwrap();

        let root = Dir::open_ambient_dir(place.path("root"), ambient_authority()).unwrap();
        let link = Path::new("link");
        assert!(
            walk::Walk::new(&root)
                .unwrap()
                .open(&root, link, link)
                .is_err()
        );

        let mode = fs::metadata(place.path("root/sibling")).unwrap().mode();
        assert_eq!(mode & 0o777, 0o500);
    }

    #[test]
    fn names_a_directory_that_its_owner_cannot_read() {
        if rustix::process::geteuid().is_root() {
            return;
        }

        let place = Place::new();
        fs::create_dir_all(place.path("root/tree/closed/full")).unwrap();
        set_mode(&place.path("root/tree/closed"), 0o300);

        let error = place.remove().unwrap_err().to_string();
        set_mode(&place.path("root/tree/closed"), 0o700);
        assert!(error.contains("`tree/closed`"), "{error}");
    }
}
