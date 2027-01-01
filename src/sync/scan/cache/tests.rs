use super::*;
use crate::{sync::index::ContentId, test_directory::TestDirectory};

const KNOWN: Known = Known {
    stat: Stat {
        size: 300,
        // Before 1970, as the zero of a Windows file time is.
        modified: -1,
    },
    entry: Entry::file(ContentId([7; 32])),
    is_link_target: true,
};

fn known_file(name: &str) -> CachedFile {
    CachedFile {
        name: name.into(),
        known: KNOWN,
    }
}

/// Creates a temporary cache of `file` and `directory/file`, returning the directory and cache path.
fn cache() -> (TestDirectory, PathBuf) {
    let directory = TestDirectory::new();
    let path = directory.path().join("cache");
    save(&path);
    (directory, path)
}

fn save(path: &Path) {
    let file = known_file("file");
    Cache::open(path)
        .unwrap()
        .save(&[("", vec![&file]), ("directory", vec![&file])])
        .unwrap();
}

/// Checks that the cache has both files as `cache` saves them, or neither.
#[track_caller]
fn expect_saved(path: &Path, is_saved: bool) {
    let cache = Cache::open(path).unwrap();
    for directory in ["", "directory"] {
        let expected = is_saved.then(|| vec![known_file("file")]);
        assert_eq!(cache.files_in(directory), expected.as_deref());
    }
}

#[test]
fn remembers_each_file() {
    let (_directory, path) = cache();
    expect_saved(&path, true);
    assert_eq!(Cache::open(&path).unwrap().files_in("other"), None);
}

/// A file can come back with the size and the time of an earlier version, and another content.
#[test]
fn has_exactly_the_files_that_were_saved_last() {
    let (_directory, path) = cache();
    for directories in [
        &[("", &["a", "c"][..]), ("a", &["a"]), ("a-b", &["a"])][..],
        &[("", &["a", "b", "c", "d"]), ("a-b", &["a", "b"])],
        &[("", &["b"]), ("a", &["b", "c"])],
        &[("", &[]), ("a", &["a", "c"])],
        &[],
    ] {
        // The size tells the versions of a file apart.
        let files: Vec<_> = directories
            .iter()
            .map(|(directory, names)| {
                let files = names.iter().map(|name| {
                    let mut file = known_file(name);
                    file.known.stat.size = directories.len() as u64;
                    file
                });
                (*directory, files.collect::<Vec<_>>())
            })
            .collect();
        let to_save: Vec<_> = files
            .iter()
            .map(|(directory, files)| (*directory, files.iter().collect()))
            .collect();
        Cache::open(&path).unwrap().save(&to_save).unwrap();

        let expected = files
            .into_iter()
            .filter(|(_, files)| !files.is_empty())
            .map(|(directory, files)| (directory.to_owned(), files));
        assert_eq!(Cache::open(&path).unwrap().directories, expected.collect());
    }
}

#[test]
fn makes_the_next_scan_read_only_the_given_files() {
    let (_directory, path) = cache();
    forget_in_cache(&path, &["directory/file".to_owned().try_into().unwrap()]).unwrap();
    let cache = Cache::open(&path).unwrap();
    assert_eq!(cache.files_in(""), Some(&[known_file("file")][..]));
    assert_eq!(cache.files_in("directory"), None);
}

mod an_unchanged_file {
    use super::*;

    const FILE: (&str, bool, Stat) = ("b", false, KNOWN.stat);

    /// Looks for a file among `a`, `b` and `c`.
    fn find((name, is_symlink, stat): (&str, bool, Stat)) -> Option<Known> {
        let files = ["a", "b", "c"].map(known_file);
        find_unchanged(&files, name, is_symlink, stat, Executable::Yes).map(|file| file.known)
    }

    #[test]
    fn has_its_present_executable_bit() {
        assert_eq!(find(FILE), Some(KNOWN.with_executable(Executable::Yes)));
    }

    #[test]
    fn has_the_same_name_and_kind_and_metadata() {
        let (name, is_symlink, stat) = FILE;
        let larger = Stat { size: 301, ..stat };
        let newer = Stat {
            modified: 0,
            ..stat
        };
        for other in [
            ("d", is_symlink, stat),
            (name, true, stat),
            (name, is_symlink, larger),
            (name, is_symlink, newer),
        ] {
            assert_eq!(find(other), None, "{other:?}");
        }
    }
}

/// Another version of Yonder can have written the cache.
#[test]
fn stores_a_file_in_a_fixed_encoding() {
    let expected = [&[172, 2, 1, 0, 32][..], &[7; 32], &[2, 1]].concat();
    assert_eq!(
        postcard::to_stdvec(&KNOWN).unwrap(),
        expected,
        "the encoding has changed, so give the table `known_files` a new name, and then adapt this test"
    );
}

#[test]
fn starts_again_after_damage() {
    let (_directory, path) = cache();
    let content = fs::read(&path).unwrap();
    for damaged in [&b"text"[..], &content[..content.len() / 2]] {
        fs::write(&path, damaged).unwrap();
        expect_saved(&path, false);

        save(&path);
        expect_saved(&path, true);
    }
}

#[test]
fn does_without_a_file_that_cannot_be_written() {
    let directory = TestDirectory::new();
    fs::write(directory.path().join("file"), "").unwrap();
    let path = directory.path().join("file/cache");

    save(&path);
    expect_saved(&path, false);
}

/// Saves a file to a cache at `path` that cannot be written, as on a full disk.
fn save_unwritable(directory: &TestDirectory, path: &Path) -> Result<(), ScanError> {
    const OTHER: TableDefinition<&str, u64> = TableDefinition::new("known_files");

    // Every write to this database fails, because the table in it has another type.
    let database = Database::create(directory.path().join("other")).unwrap();
    let transaction = database.begin_write().unwrap();
    transaction.open_table(OTHER).unwrap();
    transaction.commit().unwrap();

    let unwritable = Cache {
        path: path.to_owned(),
        database: Some(database),
        directories: HashMap::new(),
    };
    unwritable.save(&[("", vec![&known_file("file")])])
}

/// A verification found an edit that kept the size and the modification time.
#[test]
fn is_deleted_when_a_scan_cannot_be_saved() {
    let (directory, path) = cache();
    save_unwritable(&directory, &path).unwrap();
    expect_saved(&path, false);
}

#[test]
fn is_deleted_when_a_file_cannot_be_forgotten() {
    // Only one process or handle can write at a time.
    let (_directory, path) = cache();
    let open = Cache::open(&path).unwrap();
    forget_in_cache(&path, &["file".to_owned().try_into().unwrap()]).unwrap();
    drop(open);
    expect_saved(&path, false);
}

/// Otherwise a later scan would trust the old entries.
#[test]
fn ends_the_scan_when_it_can_be_neither_used_nor_deleted() {
    let directory = TestDirectory::new();
    // Nobody can delete a directory like a file.
    let path = directory.path().join("cache");
    fs::create_dir(&path).unwrap();

    Cache::open(&path).err().unwrap();
    save_unwritable(&directory, &path).unwrap_err();
    forget_in_cache(&path, &["file".to_owned().try_into().unwrap()]).unwrap_err();
}
