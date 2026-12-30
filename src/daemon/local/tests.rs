use std::path::PathBuf;

use super::*;
use crate::test_directory::TestDirectory;

/// Creates `a`, `a/b` and `ab` in a temporary directory.
fn directories() -> (TestDirectory, impl Fn(&str) -> PathBuf) {
    let parent = TestDirectory::new();
    let path = parent.path().to_owned();
    fs::create_dir_all(path.join("a/b")).unwrap();
    fs::create_dir(path.join("ab")).unwrap();
    (parent, move |name| path.join(name))
}

fn find(path: impl AsRef<Path>) -> LocalDirectory {
    LocalDirectory::find(path.as_ref()).unwrap()
}

mod overlap {
    use super::*;

    #[track_caller]
    fn expect(first: impl AsRef<Path>, second: impl AsRef<Path>, expected: bool) {
        let (first, second) = (find(first), find(second));
        assert_eq!(first.overlaps(&second), expected);
        assert_eq!(second.overlaps(&first), expected);
    }

    #[test]
    fn covers_a_directory_and_what_is_inside() {
        let (_parent, path) = directories();
        expect(path("a"), path("a"), true);
        expect(path("a"), path("a/b"), true);
        expect(path("a"), path("ab"), false);
    }

    #[test]
    fn covers_a_directory_that_is_missing_now() {
        let (_parent, path) = directories();
        let (outer, inner) = (find(path("a")), find(path("a/b")));
        fs::remove_dir(path("a/b")).unwrap();
        assert!(inner.overlaps(&outer));
    }

    #[cfg(unix)]
    #[test]
    fn sees_through_a_symlink() {
        let (_parent, path) = directories();
        std::os::unix::fs::symlink(path("a/b"), path("link")).unwrap();
        expect(path("link"), path("a/b"), true);
        expect(path("link"), path("a"), true);
    }

    #[cfg(windows)]
    #[test]
    fn sees_through_a_junction() {
        let (_parent, path) = directories();
        let output = std::process::Command::new("cmd")
            .args(["/d", "/c", "mklink", "/J"])
            .args([path("link"), path("a").join("b")])
            .output()
            .unwrap();
        assert!(output.status.success(), "{output:?}");

        expect(path("link"), path("a/b"), true);
        expect(path("link"), path("a"), true);
    }

    #[cfg(windows)]
    #[test]
    fn ignores_letter_case() {
        let (_parent, path) = directories();
        expect(path("A"), path("a/B"), true);
    }

    /// Volumes can have 8.3 short names disabled, in which case this test skips the check.
    #[cfg(windows)]
    #[test]
    fn sees_through_a_short_name() {
        let (_parent, path) = directories();
        let (long, short) = (path("a long name"), path("ALONGN~1"));
        fs::create_dir(&long).unwrap();

        if short.exists() {
            expect(long, short, true);
        }
    }
}

mod place {
    use super::*;

    #[test]
    fn is_kept_when_the_content_changes() {
        let (_parent, path) = directories();
        let directory = find(path("a"));

        fs::write(path("a/file"), "").unwrap();
        fs::remove_dir(path("a/b")).unwrap();
        assert!(directory.is_in_place());
    }

    #[test]
    fn is_lost_when_the_directory_is_missing() {
        let (_parent, path) = directories();
        let directory = find(path("ab"));
        fs::remove_dir(path("ab")).unwrap();
        assert!(!directory.is_in_place());
    }

    #[test]
    fn is_lost_when_another_directory_replaces_it() {
        let (_parent, path) = directories();
        let directory = find(path("ab"));

        fs::remove_dir(path("ab")).unwrap();
        fs::create_dir(path("ab")).unwrap();
        assert!(!directory.is_in_place());
    }

    #[test]
    fn is_kept_when_the_directory_comes_back() {
        let (_parent, path) = directories();
        let directory = find(path("a"));

        fs::rename(path("a"), path("moved")).unwrap();
        assert!(!directory.is_in_place());

        fs::rename(path("moved"), path("a")).unwrap();
        assert!(directory.is_in_place());
    }

    #[test]
    fn is_found_again_after_a_rename_only_with_the_same_volume_and_creation_time() {
        let (_parent, path) = directories();
        let mut directory = find(path("a"));

        fs::rename(path("a"), path("moved")).unwrap();
        let mut moved = find(path("moved"));
        assert!(directory.was_renamed_to(&moved));

        // Two newly created volumes can assign a directory the same file ID at the same timestamp.
        moved.volume += 1;
        assert!(!directory.was_renamed_to(&moved));

        moved.volume -= 1;
        moved.created = Some(SystemTime::UNIX_EPOCH);
        assert!(!directory.was_renamed_to(&moved));

        (directory.created, moved.created) = (None, None);
        assert!(!directory.was_renamed_to(&moved));
    }
}

#[test]
fn refuses_a_file() {
    let (_parent, path) = directories();
    fs::write(path("file"), "").unwrap();
    let error = LocalDirectory::find(&path("file")).unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::NotADirectory);
}

#[cfg(windows)]
#[test]
fn shows_a_path_without_the_long_path_prefix() {
    let (_parent, path) = directories();
    let shown = find(path("a")).display_path();
    assert!(!shown.starts_with(r"\\"), "{shown}");
    assert!(Path::new(&shown).is_dir());
}

mod an_open_directory {
    use super::*;

    fn open(path: &Path) -> OpenDirectory {
        let found = LocalDirectory::find(path).unwrap();
        found.open().unwrap().unwrap()
    }

    fn names(directory: &OpenDirectory) -> Vec<String> {
        directory
            .handle()
            .entries()
            .unwrap()
            .map(|entry| entry.unwrap().file_name().into_string().unwrap())
            .collect()
    }

    #[test]
    fn stays_the_same_when_another_takes_its_place() {
        let place = TestDirectory::new();
        let [root, moved] = ["root", "moved"].map(|name| place.path().join(name));
        fs::create_dir(&root).unwrap();
        fs::write(root.join("ours"), "").unwrap();

        let directory = open(&root);
        assert!(directory.is_in_place());

        fs::rename(&root, &moved).unwrap();
        fs::create_dir(&root).unwrap();
        fs::write(root.join("theirs"), "").unwrap();
        assert!(!directory.is_in_place());
        assert_eq!(names(&directory), ["ours"]);

        fs::remove_dir_all(&root).unwrap();
        fs::rename(&moved, &root).unwrap();
        assert!(directory.is_in_place());
    }

    #[test]
    fn can_be_deleted() {
        let place = TestDirectory::new();
        let root = place.path().join("root");
        fs::create_dir(&root).unwrap();
        let directory = open(&root);

        fs::remove_dir(&root).unwrap();
        assert!(!directory.is_in_place());
        assert!(directory.is_deleted());

        fs::create_dir(&root).unwrap();
        assert!(!directory.is_in_place());
        assert!(directory.is_deleted());
    }

    /// Creates `parent/root/file` and returns the open `root` directory along with the paths to `parent` and
    /// `root`.
    fn nested() -> (OpenDirectory, TestDirectory, [PathBuf; 2]) {
        let place = TestDirectory::new();
        let parent = place.path().join("parent");
        let root = parent.join("root");
        fs::create_dir_all(&root).unwrap();
        fs::write(root.join("file"), "").unwrap();

        (open(&root), place, [parent, root])
    }

    #[test]
    fn is_deleted_with_its_parent() {
        let (directory, _place, [parent, _]) = nested();
        assert!(!directory.is_deleted());

        fs::remove_dir_all(parent).unwrap();
        assert!(directory.is_deleted());
    }

    #[test]
    fn is_not_deleted_when_only_its_content_is() {
        let (directory, _place, [_, root]) = nested();
        fs::remove_file(root.join("file")).unwrap();
        assert!(!directory.is_deleted());
    }

    #[test]
    fn is_not_deleted_until_what_was_renamed_is() {
        let (directory, place, [_, root]) = nested();
        let moved = place.path().join("moved");

        fs::rename(&root, &moved).unwrap();
        fs::create_dir(&root).unwrap();
        assert!(!directory.is_deleted());

        fs::remove_dir_all(moved).unwrap();
        assert!(directory.is_deleted());
    }

    /// Windows does not allow renaming a parent of an open directory.
    #[cfg(unix)]
    #[test]
    fn is_not_deleted_when_its_parent_is_renamed() {
        let (directory, place, [parent, _]) = nested();
        fs::rename(parent, place.path().join("moved")).unwrap();
        assert!(!directory.is_deleted());
    }
}
