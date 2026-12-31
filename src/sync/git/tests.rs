use std::{
    collections::BTreeMap,
    fs::{self, File},
};

use super::*;
use crate::{sync::index::ContentId, test_directory::TestDirectory, test_git};

/// A directory with a repository in `my-project`.
struct Place(TestDirectory);

impl Place {
    /// Creates a repository that tracks `script` as executable and `file` as not.
    fn new() -> Self {
        let place = Self(TestDirectory::new());
        place.create("my-project", &["script", "file"]);
        place
    }

    fn path(&self, path: &str) -> PathBuf {
        self.0.path().join(path)
    }

    fn write(&self, path: &str, content: &str) {
        let path = self.path(path);
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(path, content).unwrap();
    }

    /// Creates a repository containing `files`, marking those ending in `script` as executable.
    fn create(&self, repository: &str, files: &[&str]) {
        fs::create_dir_all(self.path(repository)).unwrap();
        self.git(repository, &["init", "--quiet"]);

        for file in files {
            self.write(&format!("{repository}/{file}"), file);
            let bit = if file.ends_with("script") { "+x" } else { "-x" };
            self.git(repository, &["add", &format!("--chmod={bit}"), file]);
        }

        self.git(repository, &["commit", "--quiet", "--message=first"]);
    }

    fn git(&self, directory: &str, arguments: &[&str]) {
        test_git::run(&self.path(directory), arguments);
    }

    /// Runs `git update-index --index-info` with these entries.
    fn add_entries(&self, directory: &str, options: &[&str], entries: &str) {
        fs::write(self.path("entries"), entries).unwrap();
        let arguments = [options, &["update-index", "--index-info"]].concat();
        let status = test_git::command(&self.path(directory), &arguments)
            .stdin(File::open(self.path("entries")).unwrap())
            .status();
        assert!(status.unwrap().success());
    }

    /// Adds the repository `library` as a submodule at a path.
    fn add_submodule(&self, repository: &str, path: &str) {
        let library = self.path("library");
        let library = library.to_str().unwrap();
        self.git(repository, &["submodule", "--quiet", "add", library, path]);
    }

    /// Reads executable bits for `files` in `directory`, asserting there is no git problem.
    #[track_caller]
    fn bits(&self, directory: &str, files: &[&str]) -> Vec<Executable> {
        let (findings, bits) = self.read(directory, files);
        assert_eq!(findings.problem, None);
        bits
    }

    fn read(&self, directory: &str, files: &[&str]) -> (Findings, Vec<Executable>) {
        let (findings, index) = self.read_index(directory, files);
        let bits = files
            .iter()
            .map(|file| index[&path(file)].executable())
            .collect();
        (findings, bits)
    }

    /// Applies git's index to the index of a scan that found `files`.
    fn read_index(&self, directory: &str, files: &[&str]) -> (Findings, Index) {
        let mut index = Index::new();
        for file in files.iter().map(|file| path(file)) {
            let directories = file
                .with_parents()
                .map(|part| (path(part), Entry::Directory));
            index.extend(directories);
            index.insert(file, FILE);
        }

        let link_targets = HashSet::from([ContentId([0; 32])]);
        let findings = read(&self.path(directory), &mut index, &link_targets);
        (findings, index)
    }
}

fn path(path: &str) -> WirePath {
    path.to_owned().try_into().unwrap()
}

const FILE: Entry = Entry::file(ContentId([0; 32]));

use Executable::{No, NotSpecified, Yes};

mod finds {
    use super::*;

    #[test]
    fn the_bits_of_tracked_files() {
        let place = Place::new();
        let files = ["script", "file", "untracked"];
        assert_eq!(place.bits("my-project", &files), [Yes, No, NotSpecified]);
    }

    #[test]
    fn nothing_without_a_repository() {
        let place = Place::new();
        place.write("other/script", "");

        let (findings, bits) = place.read("other", &["script"]);
        assert_eq!(bits, [NotSpecified]);
        assert_eq!(findings.problem, None);
    }

    #[test]
    fn nothing_in_a_repository_without_an_index() {
        let place = Place::new();
        fs::create_dir(place.path("new")).unwrap();
        place.git("new", &["init", "--quiet"]);

        assert_eq!(place.bits("new", &["script"]), [NotSpecified]);
    }

    #[test]
    fn the_bits_below_a_directory_of_a_repository() {
        let place = Place::new();
        place.create("large", &["script", "tools/script", "tools/deep/file"]);

        let files = ["script", "deep/file", "tools/script"];
        assert_eq!(place.bits("large/tools", &files), [Yes, No, NotSpecified]);
    }

    /// Git skips directories containing an empty `.git` directory too.
    #[test]
    fn the_bits_below_a_directory_that_only_looks_like_a_repository() {
        let place = Place::new();
        place.create("large", &["tools/script"]);
        fs::create_dir(place.path("large/tools/.git")).unwrap();

        assert_eq!(place.bits("large/tools", &["script"]), [Yes]);
    }

    #[test]
    fn the_bits_in_a_linked_worktree() {
        let place = Place::new();
        place.git("my-project", &["worktree", "add", "--quiet", "../linked"]);
        place.git("linked", &["update-index", "--chmod=+x", "file"]);

        let files = ["script", "file"];
        assert_eq!(place.bits("linked", &files), [Yes, Yes]);
        assert_eq!(place.bits("my-project", &files), [Yes, No]);
    }

    #[test]
    fn the_bits_in_nested_submodules() {
        let place = Place::new();
        place.create("library", &["script"]);
        place.create("middle", &["file"]);
        place.add_submodule("middle", "inner");
        place.git("middle", &["commit", "--quiet", "--message=inner"]);

        let middle = place.path("middle");
        let add = [
            "submodule",
            "--quiet",
            "add",
            middle.to_str().unwrap(),
            "libs/outer",
        ];
        place.git("my-project", &add);

        let files = ["script", "libs/outer/file", "libs/outer/inner/script"];
        // Git has not checked out the inner submodule yet.
        assert_eq!(place.bits("my-project", &files), [Yes, No, NotSpecified]);

        let update = ["submodule", "--quiet", "update", "--init", "--recursive"];
        place.git("my-project", &update);
        assert_eq!(place.bits("my-project", &files), [Yes, No, Yes]);

        // A sync can also start below the top, or in the submodule itself.
        let below = ["outer/file", "outer/inner/script"];
        assert_eq!(place.bits("my-project/libs", &below), [No, Yes]);
        assert_eq!(
            place.bits("my-project/libs/outer/inner", &["script"]),
            [Yes]
        );
    }

    #[test]
    fn nothing_in_a_nested_repository_that_is_no_submodule() {
        let place = Place::new();
        place.create("my-project/nested", &["script"]);
        assert_eq!(place.bits("my-project", &["nested/script"]), [NotSpecified]);
    }

    #[test]
    fn our_bit_during_a_merge() {
        let place = Place::new();
        place.git("my-project", &["checkout", "--quiet", "-b", "theirs"]);
        place.write("my-project/script", "theirs");
        place.write("my-project/added", "theirs");
        place.git("my-project", &["add", "--chmod=-x", "script"]);
        place.git("my-project", &["add", "--chmod=+x", "added"]);
        place.git("my-project", &["commit", "--quiet", "--message=theirs"]);

        place.git("my-project", &["checkout", "--quiet", "main"]);
        place.write("my-project/script", "ours");
        place.git("my-project", &["add", "--chmod=+x", "script"]);
        place.git("my-project", &["commit", "--quiet", "--message=ours"]);

        let merged = test_git::command(&place.path("my-project"), &["merge", "theirs"])
            .output()
            .unwrap();
        assert!(!merged.status.success(), "{merged:?}");

        let files = ["script", "added", "file"];
        assert_eq!(place.bits("my-project", &files), [Yes, Yes, No]);
    }
}

mod capitalisation {
    use super::*;

    #[test]
    fn can_differ_between_the_index_and_the_disk() {
        let place = Place::new();
        assert_eq!(place.bits("my-project", &["SCRIPT", "File"]), [Yes, No]);
    }

    /// A case-sensitive file system distinguishes `script` and `Script`, so only the exact match gets the
    /// bit.
    #[test]
    fn tells_apart_two_files_on_the_disk() {
        let place = Place::new();
        let files = ["script", "Script"];
        assert_eq!(place.bits("my-project", &files), [Yes, NotSpecified]);
    }

    /// Git tracks two files, which a checkout on Windows cannot have at the same time.
    #[test]
    fn decides_between_two_files_in_the_index() {
        let place = Place::new();
        // The object does not have to exist.
        let object = "1111111111111111111111111111111111111111";
        for (mode, name) in [("100755", "both"), ("100644", "Both")] {
            let entry = format!("{mode},{object},{name}");
            let arguments = [
                "-c",
                "core.ignorecase=false",
                "update-index",
                "--add",
                "--cacheinfo",
            ];
            place.git("my-project", &[&arguments[..], &[&*entry]].concat());
        }

        assert_eq!(place.bits("my-project", &["both"]), [Yes]);
        assert_eq!(place.bits("my-project", &["Both"]), [No]);
        assert_eq!(place.bits("my-project", &["BOTH"]), [NotSpecified]);
    }

    /// Git records the original casing of a directory, while Windows matches it under any casing.
    #[test]
    fn can_differ_in_the_directory_that_is_synced() {
        let place = Place::new();
        place.create("large", &["Tools/script", "tools-old/file"]);
        // On Linux, this is another directory.
        fs::create_dir_all(place.path("large/tools")).unwrap();

        assert_eq!(
            place.bits("large/tools", &["script", "file"]),
            [Yes, NotSpecified]
        );
    }
}

/// Git checks out a symlink as a text file with its target when `core.symlinks` is `false`.
mod symlinks {
    use super::*;

    /// The entry that `FILE` becomes.
    const SYMLINK: Entry = Entry::Symlink(ContentId([0; 32]));

    impl Place {
        /// Tracks a symlink at `path`.
        fn add_symlink(&self, repository: &str, path: &str) {
            let entry = format!("120000 {}\t{path}", "1".repeat(40));
            self.add_entries(repository, &[], &entry);
        }

        #[track_caller]
        fn entry(&self, directory: &str, file: &str) -> Entry {
            let (findings, index) = self.read_index(directory, &[file]);
            assert_eq!(findings.problem, None);
            index[&path(file)]
        }
    }

    #[test]
    fn come_from_a_file_with_a_target() {
        let place = Place::new();
        place.add_symlink("my-project", "link");
        assert_eq!(place.entry("my-project", "link"), SYMLINK);
    }

    #[test]
    fn do_not_come_from_other_content() {
        let place = Place::new();
        place.add_symlink("my-project", "link");
        let mut index = Index::from([(path("link"), FILE)]);
        read(&place.path("my-project"), &mut index, &HashSet::new());
        assert_eq!(index[&path("link")], FILE);
    }

    #[test]
    fn do_not_come_from_a_file_that_git_does_not_have_as_one() {
        let place = Place::new();
        for file in ["file", "untracked"] {
            let entry = place.entry("my-project", file);
            assert!(matches!(entry, Entry::File { .. }), "{file}");
        }
    }

    #[test]
    fn can_differ_in_capitals_between_the_index_and_the_disk() {
        let place = Place::new();
        place.add_symlink("my-project", "Link");
        assert_eq!(place.entry("my-project", "link"), SYMLINK);
    }

    /// Windows distinguishes `k` from the Kelvin sign, although both have the same lower case. A symlink would
    /// hide the content of the other file.
    #[test]
    fn do_not_come_from_another_file_with_the_same_lower_case() {
        let place = Place::new();
        place.add_symlink("my-project", "k");
        assert_eq!(place.entry("my-project", "\u{212a}"), FILE);
    }

    #[test]
    fn come_from_a_submodule() {
        let place = Place::new();
        place.create("library", &["file"]);
        place.add_submodule("my-project", "library");
        place.add_symlink("my-project/library", "deep/link");
        assert_eq!(place.entry("my-project", "library/deep/link"), SYMLINK);
    }

    /// Otherwise a symlink on the server would turn into a file, and back once the index can be read.
    #[test]
    fn stay_while_the_index_cannot_be_read() {
        let place = Place::new();
        fs::write(place.path("my-project/.git/index"), "damaged").unwrap();
        let (findings, index) = place.read_index("my-project", &["link"]);

        let entry = |on_server, link_targets: &[ContentId]| {
            let (mut index, server) = (index.clone(), Index::from([(path("link"), on_server)]));
            findings.keep_unknown(&mut index, &server, &link_targets.iter().copied().collect());
            index[&path("link")]
        };
        let target = ContentId([0; 32]);
        let other_symlink = Entry::Symlink(ContentId([1; 32]));

        assert_eq!(entry(SYMLINK, &[target]), SYMLINK);
        assert_eq!(entry(other_symlink, &[target]), SYMLINK);
        assert_eq!(entry(FILE, &[target]), FILE);
        // The file has real content now.
        assert_eq!(entry(other_symlink, &[]), FILE);
    }
}

mod reading {
    use super::*;

    #[test]
    fn hides_no_other_repository_when_it_fails_in_a_submodule() {
        let place = Place::new();
        place.create("library", &["script"]);
        place.add_submodule("my-project", "library");
        fs::write(
            place.path("my-project/.git/modules/library/index"),
            "damaged",
        )
        .unwrap();

        let (findings, bits) = place.read("my-project", &["script", "library/script"]);
        assert_eq!(bits, [Yes, NotSpecified]);
        assert!(findings.problem.unwrap().hides_bits);
    }

    #[test]
    fn says_what_to_do_about_a_split_index() {
        let place = Place::new();
        for version in ["2", "4"] {
            place.git(
                "my-project",
                &[
                    "update-index",
                    "--no-split-index",
                    "--index-version",
                    version,
                ],
            );
            place.git("my-project", &["update-index", "--split-index"]);
            place.git("my-project", &["update-index", "--chmod=+x", "file"]);

            let (findings, _) = place.read("my-project", &["file"]);
            let hint = findings.problem.unwrap().hint.unwrap();
            assert!(hint.contains("git update-index --no-split-index"), "{hint}");
        }

        place.git("my-project", &["update-index", "--no-split-index"]);
        assert_eq!(place.bits("my-project", &["file"]), [Yes]);
    }

    /// Git on Linux writes paths into a linked worktree that Windows does not have.
    #[test]
    fn says_that_a_repository_is_missing() {
        let place = Place::new();
        place.write("linked/.git", "gitdir: /no/such/directory\n");

        let (findings, _) = place.read("linked", &["file"]);
        let problem = findings.problem.unwrap();
        assert!(
            problem.message.contains("is missing") && !problem.hides_bits,
            "{problem:?}"
        );
    }

    /// Reading the git index must not block concurrent git commands or deleting the worktree.
    #[test]
    fn stands_in_nobodys_way() {
        let place = Place::new();
        place.git("my-project", &["worktree", "add", "--quiet", "../linked"]);
        let index = place.path("my-project/.git/worktrees/linked/index");
        let open = File::open(&index).unwrap();

        place.git("linked", &["update-index", "--chmod=+x", "file"]);
        assert_eq!(place.bits("linked", &["file"]), [Yes]);

        let open_now = File::open(&index).unwrap();
        place.git("linked", &["commit", "--quiet", "--message=executable"]);
        place.git(
            "my-project",
            &["worktree", "remove", "--force", "../linked"],
        );
        assert!(!place.path("linked").exists());
        drop((open, open_now));
    }
}

#[cfg(windows)]
mod a_repository_of_someone_else {
    use super::*;

    /// Opening a UNC path would attempt to authenticate to that remote server.
    #[test]
    fn cannot_send_us_to_another_machine() {
        let place = Place::new();
        place.write("linked/.git", "gitdir: //no-such-server/share/repository\n");

        let started = Instant::now();
        let (findings, _) = place.read("linked", &["file"]);
        let problem = findings.problem.unwrap();
        assert!(
            problem.message.contains("another machine") && problem.hides_bits,
            "{problem:?}"
        );

        // Looking for the server takes seconds.
        assert!(started.elapsed() < Duration::from_secs(1));
    }
}

/// Compares what we read with what git lists for repositories of each kind.
mod as_git {
    use super::*;

    impl Place {
        #[track_caller]
        fn expect_as_git(&self, directory: &str) -> usize {
            let arguments = ["ls-files", "--stage", "-z", "--recurse-submodules"];
            let output = test_git::run(&self.path(directory), &arguments);
            let listed = String::from_utf8(output.stdout).unwrap();

            let mut expected = BTreeMap::new();
            for line in listed.split_terminator('\0') {
                let (description, path) = line.split_once('\t').unwrap();
                let bit = match description.split(' ').next().unwrap() {
                    "100755" => Yes,
                    "100644" => No,
                    _ => NotSpecified,
                };

                match description.chars().last().unwrap() {
                    '0' | '2' => drop(expected.insert(path.to_owned(), bit)),
                    '3' => drop(expected.entry(path.to_owned()).or_insert(bit)),
                    _ => {}
                }
            }

            let files: Vec<_> = expected.keys().map(String::as_str).collect();
            let bits = self.bits(directory, &files);
            assert_eq!(bits, expected.values().copied().collect::<Vec<_>>());

            expected.len()
        }
    }

    const FILES: [&str; 9] = [
        "script",
        "file",
        "a",
        "a-b/script",
        "a/b/script",
        "a/b/file",
        "a name with an umlaut ä",
        "tools/deep/script",
        "tools/file",
    ];

    #[test]
    fn in_every_version() {
        let place = Place::new();
        let files: Vec<_> = FILES.into_iter().filter(|file| *file != "a").collect();
        place.create("large", &files);

        for version in ["2", "3", "4"] {
            place.git(
                "large",
                &[
                    "update-index",
                    "--force-write-index",
                    "--index-version",
                    version,
                ],
            );

            assert_eq!(place.expect_as_git("large"), 8);
            assert_eq!(place.expect_as_git("large/tools"), 2);
        }

        // This needs version 3, whose entries can be longer.
        place.write("large/new", "");
        place.git("large", &["add", "--intent-to-add", "new"]);
        place.git("large", &["update-index", "--skip-worktree", "file"]);
        place.git(
            "large",
            &[
                "update-index",
                "--index-version",
                "2",
                "--force-write-index",
            ],
        );

        let index = fs::read(place.path("large/.git/index")).unwrap();
        assert_eq!(index[4..8], [0, 0, 0, 3]);

        assert_eq!(place.expect_as_git("large"), 9);
    }

    #[test]
    fn with_sha256() {
        let place = Place::new();
        fs::create_dir(place.path("new")).unwrap();
        place.git("new", &["init", "--quiet", "--object-format=sha256"]);
        assert_eq!(place.expect_as_git("new"), 0);

        for file in ["script", "file", "a/b"] {
            place.write(&format!("new/{file}"), "");
        }
        place.git("new", &["add", "."]);
        place.git("new", &["update-index", "--chmod=+x", "script"]);

        for version in ["2", "4"] {
            place.git(
                "new",
                &[
                    "update-index",
                    "--force-write-index",
                    "--index-version",
                    version,
                ],
            );

            assert_eq!(place.expect_as_git("new"), 3);
        }

        place.git("new", &["rm", "--quiet", "-r", "--cached", "."]);
        assert_eq!(place.expect_as_git("new"), 0);
    }

    #[test]
    fn without_a_hash_at_the_end() {
        let place = Place::new();
        let write = [
            "-c",
            "index.skipHash=true",
            "update-index",
            "--force-write-index",
        ];
        place.git("my-project", &write);

        let index = fs::read(place.path("my-project/.git/index")).unwrap();
        assert!(index.ends_with(&[0; 20]));
        assert_eq!(place.expect_as_git("my-project"), 2);
    }

    /// Syncing a subdirectory that a sparse index collapses into a sparse directory entry.
    #[test]
    fn nothing_below_a_directory_of_a_sparse_index() {
        let place = Place::new();
        place.create("large", &["left/deep/script", "kept/file"]);
        let sparse = ["sparse-checkout", "set", "--sparse-index", "kept"];
        place.git("large", &sparse);
        fs::create_dir_all(place.path("large/left/deep")).unwrap();

        for (directory, file) in [("large/left/deep", "script"), ("large", "left/deep/script")] {
            let (findings, bits) = place.read(directory, &[file]);
            assert_eq!(bits, [NotSpecified]);

            let hint = findings.problem.unwrap().hint.unwrap();
            assert!(hint.contains("Add `left` to the sparse checkout"), "{hint}");
        }
    }

    /// `git ls-files` expands sparse entries that are not on disk, so compare only checked-out files.
    #[test]
    fn for_the_files_on_the_disk_with_a_sparse_index() {
        let place = Place::new();
        place.create("large", &["left/deep/file", "kept/script", "file"]);
        place.git(
            "large",
            &["sparse-checkout", "set", "--sparse-index", "kept"],
        );

        let index = fs::read(place.path("large/.git/index")).unwrap();
        assert!(index.windows(4).any(|name| name == b"sdir"));

        assert_eq!(place.bits("large", &["file", "kept/script"]), [No, Yes]);
    }

    /// Git then writes the index in blocks, and lists them in an extension.
    #[test]
    fn with_many_files_and_extensions() {
        let place = Place::new();
        let entries: String = (0..12_000)
            .map(|number| {
                let mode = if number % 3 == 0 { 755 } else { 644 };
                let object = "1111111111111111111111111111111111111111";
                format!(
                    "100{mode} {object} 0\tdirectory-{}/file-{number}\n",
                    number % 50
                )
            })
            .collect();

        let threads = ["-c", "index.threads=4"];
        place.add_entries("my-project", &threads, &entries);

        for version in ["2", "4"] {
            let write = [
                "-c",
                "index.threads=4",
                "update-index",
                "--untracked-cache",
                "--force-write-index",
                "--index-version",
                version,
            ];
            place.git("my-project", &write);

            let index = fs::read(place.path("my-project/.git/index")).unwrap();
            for extension in [b"IEOT", b"EOIE", b"UNTR"] {
                assert!(index.windows(4).any(|name| name == extension));
            }

            assert_eq!(place.expect_as_git("my-project"), 12_002);
        }
    }

    #[test]
    fn with_submodules_and_a_linked_worktree() {
        let place = Place::new();
        place.create("library", &["script", "a/file"]);
        for path in ["library", "library-2", "a/library"] {
            place.add_submodule("my-project", path);
        }
        place.git("my-project", &["commit", "--quiet", "--message=libraries"]);

        // The two files, `.gitmodules`, and two files in each submodule.
        assert_eq!(place.expect_as_git("my-project"), 9);
        assert_eq!(place.expect_as_git("my-project/a"), 2);

        place.git("my-project", &["worktree", "add", "--quiet", "../linked"]);
        place.git("linked", &["submodule", "--quiet", "update", "--init"]);
        assert_eq!(place.expect_as_git("linked"), 9);
    }

    #[test]
    fn during_a_merge() {
        let place = Place::new();
        let object = "1111111111111111111111111111111111111111";
        let entries = [
            "100644 1\tboth",
            "100755 2\tboth",
            "100644 3\tboth",
            "100644 1\ttheirs",
            "100755 3\ttheirs",
            "100755 2\tours",
            "120000 2\tlink",
            "100755 3\tlink",
            "100755 1\tgone",
        ];
        let entries = entries.map(|entry| entry.replacen(' ', &format!(" {object} "), 1) + "\n");
        place.add_entries("my-project", &[], &entries.concat());

        assert_eq!(place.expect_as_git("my-project"), 6);
    }
}
