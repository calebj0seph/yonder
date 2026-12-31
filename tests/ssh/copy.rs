//! Tests that copy files with `yonder flush` to a server in its sandbox.

use std::{collections::BTreeMap, env::consts::OS, process::Child, sync::Arc};

use super::{test_symlink::symlink, *};

/// Map from relative path to file content or symlink target, or `None` for directories.
type Tree = BTreeMap<String, Option<Vec<u8>>>;

/// A client with a sync `my-project`, whose data root is `~/<name>-<OS>`.
struct Copy {
    client: Client,
    /// The data root on the server.
    root: String,
}

impl Copy {
    fn new(name: &str) -> Self {
        Self::with_remote_command(name, "yonder")
    }

    fn with_remote_command(name: &str, command: &str) -> Self {
        Self::with_client(name, Client::with_remote_command(name, command))
    }

    fn with_client(name: &str, client: Client) -> Self {
        let (exit_code, document) = client.create();
        assert_eq!(exit_code, 0, "{document:#}");

        Self {
            client,
            root: format!("/home/tester/{name}-{OS}"),
        }
    }

    fn path(&self, path: &str) -> PathBuf {
        self.client.directory.path().join("my-project").join(path)
    }

    fn write(&self, path: &str, content: &[u8]) {
        let path = self.path(path);
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(path, content).unwrap();
    }

    fn flush(&self) -> (i32, Value) {
        self.client.json(&["flush", "my-project"])
    }

    /// Flushes `my-project`, asserts success and returns the server's JSON entry.
    #[track_caller]
    fn expect_success(&self) -> Value {
        let (exit_code, document) = self.flush();
        assert_eq!(exit_code, 0, "{document:#}");

        let copy = document["syncs"][0]["servers"][0].clone();
        assert_eq!(copy["up_to_date"], true, "{document:#}");
        copy
    }

    /// Asserts that flushing fails with `code`, `expected_exit_code` and a hint containing `hint`, runs
    /// any commands named in the hint, and returns the JSON document.
    #[track_caller]
    fn expect_failure(&self, code: &str, expected_exit_code: i32, hint: &str) -> Value {
        let (exit_code, document) = self.flush();
        let error = &document["error"];
        assert_eq!(error["code"], code, "{document:#}");
        assert_eq!(exit_code, expected_exit_code);

        let actual = error["hint"].as_str().unwrap();
        assert!(actual.contains(hint), "{actual}");
        self.client.run_commands_in(actual);

        document
    }

    /// Checks that both sides have the same bytes, apart from the files in `others` on the server.
    #[track_caller]
    fn expect_equal(&self, others: &[&str]) {
        let mut copy = self.read_copy();
        for path in others {
            let content = copy.remove(*path).flatten();
            assert_eq!(content.as_deref(), Some(&b"someone's"[..]), "{path}");
        }

        let ours = read_tree(&self.path(""));
        assert!(
            ours.keys().eq(copy.keys()),
            "{:?} and {:?}",
            ours.keys(),
            copy.keys()
        );

        for (path, content) in &ours {
            assert!(copy[path] == *content, "{path} differs");
        }
    }

    /// Reads everything on the server without Yonder.
    fn read_copy(&self) -> Tree {
        let script = format!(
            r"cd {}/my-project && find . -mindepth 1 \
              -type d -printf 'd%P\0' -o \
              -type l -printf 'l%P\0%l\0' -o \
              -type f -printf 'f%P\0%s\0' -exec cat {{}} \;",
            self.root
        );
        let output = self.client.read_on_server(&script);

        let mut rest = output.as_slice();
        let mut tree = Tree::new();
        while !rest.is_empty() {
            let field = next_field(&mut rest);
            let (kind, path) = field.split_at(1);
            let content = match kind {
                "d" => None,
                "l" => Some(next_field(&mut rest).into_bytes()),
                _ => {
                    let size = next_field(&mut rest).parse().unwrap();
                    Some(rest.split_off(..size).unwrap().to_vec())
                }
            };

            tree.insert(path.to_owned(), content);
        }

        tree
    }
}

/// Consumes and returns the next NUL-terminated UTF-8 field from `rest`.
fn next_field(rest: &mut &[u8]) -> String {
    let end = rest.iter().position(|byte| *byte == 0).unwrap();
    let field = String::from_utf8(rest[..end].to_vec()).unwrap();
    *rest = &rest[end + 1..];
    field
}

fn read_tree(root: &Path) -> Tree {
    let mut tree = Tree::new();
    let mut directories = vec![root.to_owned()];
    while let Some(directory) = directories.pop() {
        for entry in fs::read_dir(directory).unwrap() {
            let path = entry.unwrap().path();
            let kind = fs::symlink_metadata(&path).unwrap().file_type();

            let content = if kind.is_dir() {
                directories.push(path.clone());
                None
            } else if kind.is_symlink() {
                let target = fs::read_link(&path).unwrap();
                Some(target.to_str().unwrap().replace('\\', "/").into_bytes())
            } else {
                Some(fs::read(&path).unwrap())
            };

            let name = path.strip_prefix(root).unwrap().to_str().unwrap();
            tree.insert(name.replace('\\', "/"), content);
        }
    }

    tree
}

/// Changes files in every way, and compares both sides after each flush.
fn expect_copy(name: &str, command: &str) {
    let copy = Copy::with_remote_command(name, command);
    let mut noise = vec![0; 3 * 1024 * 1024];
    getrandom::fill(&mut noise).unwrap();

    copy.write("source/main.rs", b"old\r\n");
    copy.write("source/a name with an umlaut ä.txt", b"text");
    copy.write(".hidden/empty", b"");
    copy.write("removed/file", b"old");
    copy.write("large", &noise);
    copy.write("changed-in-parts", &noise);
    copy.write("just-small", &noise[..64 * 1024]);
    copy.write("just-large", &noise[..64 * 1024 + 1]);
    for number in 0..300 {
        let content = format!("content {number}\n").repeat(number);
        copy.write(&format!("many/{number}"), content.as_bytes());
    }
    fs::create_dir(copy.path("empty-directory")).unwrap();

    let first = copy.expect_success();
    let count = read_tree(&copy.path("")).len();
    assert_eq!(first["changes"]["copied"]["count"], count);
    copy.expect_equal(&[]);

    // A file with the same content on both sides needs no message at all.
    assert_eq!(copy.expect_success()["changes"]["copied"]["count"], 0);

    let place = format!("{}/my-project", copy.root);
    copy.client.on_server(&format!(
        "cd {place} && printf \"someone's\" > build && echo changed > many/7 && rm many/8"
    ));

    noise.reverse();
    copy.write("large", &noise);
    noise.reverse();
    noise.splice(1_000_000..1_000_010, *b"an insertion");
    copy.write("changed-in-parts", &noise);
    copy.write("source/main.rs", b"new");

    fs::remove_dir_all(copy.path("removed")).unwrap();
    copy.write("removed", b"a file now");
    #[cfg(unix)]
    std::os::unix::fs::symlink("source", copy.path("link")).unwrap();

    let changes = copy.expect_success()["changes"].clone();
    let restored = serde_json::json!(["many/7", "many/8"]);
    assert_eq!(changes["restored"]["paths"], restored, "{changes:#}");
    let changed = serde_json::json!(["changed-in-parts", "large", "removed", "source/main.rs"]);
    assert_eq!(changes["changed"]["paths"], changed, "{changes:#}");
    copy.expect_equal(&["build"]);
    copy.client.succeed(&["verify", "my-project"]);

    let root = &copy.root;
    let staged = format!("find {root}/.yonder/staging -type f");
    assert_eq!(copy.client.on_server(&staged), "");
}

#[test]
#[ignore = "needs tests/ssh/run.sh"]
fn works_in_the_sandbox() {
    expect_copy("copied", "yonder");
}

#[test]
#[ignore = "needs tests/ssh/run.sh"]
fn works_without_a_sandbox() {
    expect_copy("bare-copied", "yonder-without-sandbox");
}

#[test]
#[ignore = "needs tests/ssh/run.sh"]
fn copies_a_path_that_changes_between_a_file_a_directory_and_a_symlink() {
    let copy = Copy::new("kinds");
    copy.write("target/file", b"content");
    let path = copy.path("path");

    // Every kind follows each of the others once.
    let kinds = [
        "file",
        "symlink",
        "directory",
        "symlink",
        "file",
        "directory",
        "file",
    ];
    for (number, kind) in kinds.into_iter().enumerate() {
        if number > 0 {
            let old = copy.client.directory.path().join(format!("old-{number}"));
            fs::rename(&path, old).unwrap();
        }

        match kind {
            "file" => copy.write("path", b"content"),
            "directory" => copy.write("path/file", b"other content"),
            "symlink" => {
                if !symlink("target", &path) {
                    return;
                }
            }
            _ => unreachable!(),
        }

        copy.expect_success();
        copy.expect_equal(&[]);
    }
}

/// The size and the time of both files stay the same, so only `verify` finds the changes.
#[test]
#[ignore = "needs tests/ssh/run.sh"]
fn finds_a_change_that_does_not_show_only_in_a_verification() {
    let copy = Copy::new("verified");
    let old = std::time::UNIX_EPOCH + Duration::from_secs(1_000_000_000);
    let write = |path: &str, content: &[u8]| {
        copy.write(path, content);
        let file = fs::File::options()
            .write(true)
            .open(copy.path(path))
            .unwrap();
        file.set_modified(old).unwrap();
    };

    write("here", b"old");
    write("there", b"old");

    // The second flush lets the server see the files a while after it wrote them.
    copy.expect_success();
    copy.client.on_server("sleep 3");
    copy.expect_success();

    write("here", b"new");
    copy.client.on_server(&format!(
        "cd {}/my-project && cp -p there /tmp/there-{OS} && printf new > there && \
         touch -r /tmp/there-{OS} there",
        copy.root
    ));
    assert_eq!(copy.expect_success()["changes"]["restored"]["count"], 0);

    let (exit_code, document) = copy.client.json(&["verify", "my-project"]);
    assert_eq!(document["error"]["code"], "files-differ", "{document:#}");
    assert_eq!(exit_code, 6);
    let hint = document["error"]["hint"].as_str().unwrap();
    assert!(hint.contains("`yonder flush my-project`"), "{hint}");

    let one = ["verify", "my-project", "--server", "devbox"];
    let (_, document_of_one) = copy.client.json(&one);
    let hint = document_of_one["error"]["hint"].as_str().unwrap();
    assert!(
        hint.contains("`yonder flush my-project --server devbox`"),
        "{hint}"
    );

    let found = &document["servers"][0];
    let here = serde_json::json!(["here"]);
    let there = serde_json::json!(["there"]);
    assert_eq!(found["differences"]["change"], here, "{document:#}");
    assert_eq!(found["changed_on_server"], there, "{document:#}");

    let changes = copy.expect_success()["changes"].clone();
    assert_eq!(changes["changed"]["paths"], here, "{changes:#}");
    assert_eq!(changes["restored"]["paths"], there, "{changes:#}");
    copy.expect_equal(&[]);
}

/// Yonder can replace a file owned by another user by renaming over it, but cannot `chmod` it.
#[cfg(unix)]
#[test]
#[ignore = "needs tests/ssh/run.sh"]
fn replaces_a_file_that_belongs_to_another_user() {
    use std::os::unix::fs::PermissionsExt;

    let copy = Copy::new("not-ours");
    let place = format!("{}/my-project", copy.root);

    // On the server, the other user can execute both files, while `tester` can execute only `script`.
    for name in ["script", "closed"] {
        copy.write(name, b"#!/bin/sh\necho it runs\n");
    }

    let closed = copy.path("closed");
    fs::set_permissions(closed, fs::Permissions::from_mode(0o755)).unwrap();
    copy.expect_success();

    copy.client
        .on_server(&format!("mv /srv/of-another-user/* {place}"));
    let (_, document) = copy.client.json(&["verify", "my-project"]);
    let both = serde_json::json!(["closed", "script"]);
    let changed = &document["servers"][0]["changed_on_server"];
    assert_eq!(*changed, both, "{document:#}");

    let changes = copy.expect_success()["changes"].clone();
    assert_eq!(changes["restored"]["paths"], both, "{changes:#}");

    let run = format!("{place}/closed && [ ! -x {place}/script ]");
    assert_eq!(copy.client.on_server(&run), "it runs\n");
    copy.client.succeed(&["verify", "my-project"]);
}

/// The server sets timestamps and modes on base-copied files, which the sandbox allows only via an open
/// file descriptor.
#[test]
#[ignore = "needs tests/ssh/run.sh"]
fn makes_a_sync_from_another_one_in_the_sandbox() {
    let copy = Copy::new("base");
    copy.write("shared", b"content");
    copy.write("other", b"old");
    copy.expect_success();
    copy.client
        .on_server(&format!("touch -d @1000 {}/my-project/shared", copy.root));

    let feature = copy.client.directory.path().join("my-feature");
    fs::create_dir(&feature).unwrap();
    fs::write(feature.join("shared"), b"content").unwrap();
    fs::write(feature.join("other"), b"new").unwrap();

    let create = ["sync", "create", "my-feature", "--server", "devbox"];
    let from_base = ["--base", "my-project"];
    let created = copy.client.succeed(&[&create[..], &from_base].concat());
    assert_eq!(created["base"], "my-project", "{created:#}");
    copy.client.succeed(&["flush", "my-feature"]);

    let script = format!(
        "cd {}/my-feature && stat -c %Y shared && cat shared other",
        copy.root
    );
    assert_eq!(copy.client.on_server(&script), "1000\ncontentnew");
    copy.client.succeed(&["verify", "my-feature"]);
}

/// Creates `my-feature` from `my-project` with `--with-untracked`, returning the exit code and JSON
/// document.
fn copy_to_feature(copy: &Copy) -> (i32, Value) {
    let _ = fs::create_dir(copy.client.directory.path().join("my-feature"));

    let create = ["sync", "create", "my-feature", "--server", "devbox"];
    let from_base = [
        "--base",
        "my-project",
        "--with-untracked",
        "--no-watch",
        "--skip-untracked",
        "skipped/",
    ];
    copy.client.json(&[&create[..], &from_base].concat())
}

/// `make` relies on timestamps, so in the new sync it should rebuild only the targets whose inputs
/// changed.
#[test]
#[ignore = "needs tests/ssh/run.sh"]
fn copies_results_that_make_can_go_on_with() {
    let copy = Copy::new("untracked");
    let rules = "all: changed same listing\n\
                 changed: input; cat input > changed; echo changed >> made\n\
                 same: other; cat other > same; echo same >> made\n\
                 listing: data; ls data > listing; echo listing >> made\n";

    let feature = copy.client.directory.path().join("my-feature");
    fs::create_dir(&feature).unwrap();
    for (path, content) in [("Makefile", rules), ("input", "old"), ("other", "same")] {
        copy.write(path, content.as_bytes());
        fs::write(feature.join(path), content).unwrap();
    }
    fs::write(feature.join("input"), "new").unwrap();
    copy.expect_success();

    let root = &copy.root;
    // After the build finishes, remove a file from `data` so its mtime becomes newer than `listing`.
    copy.client.on_server(&format!(
        "cd {root}/my-project && mkdir data skipped && touch data/a data/b && make -s && rm made && sleep 0.1 && \
         rm data/b"
    ));

    let (exit_code, created) = copy_to_feature(&copy);
    assert_eq!(exit_code, 0, "{created:#}");
    copy.client.succeed(&["flush", "my-feature"]);

    let script = format!(
        "cd {root}/my-feature && make -s && cat changed same listing made && ls -d skipped || true"
    );
    let result = copy.client.on_server(&script);
    assert_eq!(result, "newsamea\nchanged\nlisting\n");
}

/// The next connection cleans up the incomplete staging copy so re-running `sync create` succeeds.
#[test]
#[ignore = "needs tests/ssh/run.sh"]
fn copies_again_after_something_has_killed_the_server() {
    let copy = Copy::new("killed-copy");
    let root = &copy.root;
    // Many files, so that the copy takes a while.
    copy.client.on_server(&format!(
        "mkdir {root}/my-project/cache && cd {root}/my-project/cache && seq 20000 | xargs touch"
    ));

    let is_ready = format!("{root}.killer-is-ready");
    let kill = format!(
        "touch {is_ready}; timeout 60 sh -c 'until [ -e {root}/.yonder/staging/*/copy/cache/1000 ]; do sleep 0.005; done' && \
         pkill -9 -f '[s]erve --stdio.*killed-copy-{OS}'; ls -d {root}/.yonder/staging/*/copy/cache | wc -l"
    );

    let (exit_code, failed) = thread::scope(|scope| {
        let killed = scope.spawn(|| copy.client.on_server(&kill));
        // The other thread has to be there before the copy.
        copy.client.on_server(&format!(
            "timeout 60 sh -c 'until [ -e {is_ready} ]; do sleep 0.05; done'"
        ));
        let created = copy_to_feature(&copy);
        assert_eq!(killed.join().unwrap(), "1\n");
        created
    });
    assert_eq!(exit_code, 4, "{failed:#}");

    copy.client.succeed(&["sync", "list"]);
    let left = format!("ls {root}; ls -d {root}/.yonder/staging/*/copy 2>/dev/null | wc -l");
    assert_eq!(copy.client.on_server(&left), "my-feature\nmy-project\n0\n");

    let (exit_code, created) = copy_to_feature(&copy);
    assert_eq!(exit_code, 0, "{created:#}");
    let count = format!("ls {root}/my-feature/cache | wc -l");
    assert_eq!(copy.client.on_server(&count), "20000\n");
}

/// Unix stores the executable bit in the file system, while Windows reads it from git.
#[test]
#[ignore = "needs tests/ssh/run.sh"]
fn makes_a_script_executable_on_the_server() {
    let copy = Copy::new("executable");
    let script = format!("{}/my-project/script", copy.root);

    #[cfg(unix)]
    let set_executable = |is_executable| {
        use std::os::unix::fs::PermissionsExt;

        let mode = if is_executable { 0o755 } else { 0o644 };
        fs::set_permissions(copy.path("script"), fs::Permissions::from_mode(mode)).unwrap();
    };

    #[cfg(windows)]
    let git = |arguments: &[&str]| test_git::run(&copy.path(""), arguments);
    #[cfg(windows)]
    let set_executable = |is_executable| {
        let bit = if is_executable { "+x" } else { "-x" };
        git(&["update-index", "--add", &format!("--chmod={bit}"), "script"]);
    };

    copy.write("script", b"#!/bin/sh\necho it runs\n");
    #[cfg(windows)]
    {
        copy.write(".yonderignore", b".git\n");
        git(&["init", "--quiet"]);
    }

    set_executable(true);
    copy.expect_success();
    assert_eq!(copy.client.on_server(&script), "it runs\n");

    set_executable(false);
    let paths = serde_json::json!(["script"]);
    let changes = copy.expect_success()["changes"].clone();
    assert_eq!(changes["changed"]["paths"], paths, "{changes:#}");
    copy.client.on_server(&format!("[ ! -x {script} ]"));

    copy.client.on_server(&format!("chmod +x {script}"));
    let changes = copy.expect_success()["changes"].clone();
    assert_eq!(changes["restored"]["paths"], paths, "{changes:#}");
    copy.client.on_server(&format!("[ ! -x {script} ]"));

    // Without git, nobody undoes the change on the server.
    #[cfg(windows)]
    {
        git(&["rm", "--quiet", "--cached", "script"]);
        copy.expect_success();
        copy.client.on_server(&format!("chmod +x {script}"));
        let changes = copy.expect_success()["changes"].clone();
        assert_eq!(changes["restored"]["count"], 0, "{changes:#}");
        assert_eq!(copy.client.on_server(&script), "it runs\n");
    }
}

#[cfg(windows)]
mod a_symlink_that_git_checked_out_as_text {
    use super::*;

    fn new(name: &str) -> Copy {
        let copy = Copy::new(name);
        copy.write(".yonderignore", b".git\n");
        copy.write("target/file", b"content");
        test_git::run(&copy.path(""), &["init", "--quiet"]);
        check_out_symlink(&copy.path(""), "link", "target");
        copy
    }

    #[test]
    #[ignore = "needs tests/ssh/run.sh"]
    fn follows_git_index() {
        let copy = new("git-symlink");
        let show = format!("cd {}/my-project && readlink link || cat link", copy.root);

        copy.expect_success();
        assert_eq!(copy.client.on_server(&show), "target\n");
        copy.client.succeed(&["verify", "my-project"]);
        let changes = copy.expect_success()["changes"].clone();
        assert_eq!(changes["changed"]["count"], 0, "{changes:#}");

        test_git::run(
            &copy.path(""),
            &["rm", "--quiet", "--cached", "--force", "link"],
        );
        copy.expect_success();
        assert_eq!(copy.client.on_server(&show), "target");

        check_out_symlink(&copy.path(""), "link", "target");
        copy.expect_success();
        assert_eq!(copy.client.on_server(&show), "target\n");
    }

    #[test]
    #[ignore = "needs tests/ssh/run.sh"]
    fn is_a_symlink_in_a_sync_with_a_base() {
        let copy = new("git-symlink-base");
        copy.expect_success();

        let feature = copy.client.directory.path().join("my-feature");
        fs::create_dir_all(feature.join("target")).unwrap();
        fs::write(feature.join(".yonderignore"), ".git\n").unwrap();
        test_git::run(&feature, &["init", "--quiet"]);
        check_out_symlink(&feature, "link", "target");

        let (exit_code, document) = copy_to_feature(&copy);
        assert_eq!(exit_code, 0, "{document:#}");
        copy.client.succeed(&["flush", "my-feature"]);
        let show = format!("readlink {}/my-feature/link", copy.root);
        assert_eq!(copy.client.on_server(&show), "target\n");
        copy.client.succeed(&["verify", "my-feature"]);
    }

    #[test]
    #[ignore = "needs tests/ssh/run.sh"]
    fn does_not_replace_a_file_of_someone_else() {
        let copy = new("git-symlink-blocked");
        let link = format!("{}/my-project/link", copy.root);
        copy.client
            .on_server(&format!("printf \"someone's\" > {link}"));

        let document = copy.expect_failure("path-blocked", 6, "`yonder path");
        let failed = &document["syncs"][0]["servers"][0]["failed"];
        assert_eq!(failed[0]["path"], "link", "{document:#}");
        assert_eq!(copy.client.on_server(&format!("cat {link}")), "someone's");
    }
}

mod failure {
    use super::*;

    #[test]
    #[ignore = "needs tests/ssh/run.sh"]
    fn names_a_file_that_is_in_the_way() {
        let copy = Copy::new("blocked");
        copy.write("a/file", b"ours");
        copy.write("b", b"ours");

        let place = format!("{}/my-project", copy.root);
        copy.client
            .on_server(&format!("printf \"someone's\" > {place}/a"));

        let document = copy.expect_failure(
            "path-blocked",
            6,
            "`yonder path my-project --server devbox`",
        );
        let copied = &document["syncs"][0]["servers"][0];
        assert_eq!(copied["failed"][0]["path"], "a", "{document:#}");
        assert_eq!(
            copied["changes"]["copied"]["paths"],
            serde_json::json!(["b"])
        );

        copy.client.on_server(&format!("rm {place}/a"));
        copy.expect_success();
        copy.expect_equal(&[]);
    }

    #[test]
    #[ignore = "needs tests/ssh/run.sh"]
    fn says_how_to_create_the_directory_on_the_server_again() {
        let copy = Copy::new("gone");
        copy.write("file", b"content");
        copy.expect_success();

        let place = format!("{}/my-project", copy.root);
        copy.client.on_server(&format!("rm -r {place}"));
        copy.expect_failure("sync-not-created", 6, "`yonder sync create");
        assert_eq!(copy.client.create().0, 0);
        let copied = copy.expect_success();
        assert_eq!(copied["changes"]["copied"]["count"], 1);
        copy.expect_equal(&[]);

        copy.client.on_server(&format!("rm -r {}", copy.root));
        copy.expect_failure("sync-not-created", 6, "`yonder sync create");
        assert_eq!(copy.client.create().0, 0);
        copy.expect_success();
        copy.expect_equal(&[]);
    }

    #[test]
    #[ignore = "needs tests/ssh/run.sh"]
    fn says_what_to_do_about_a_lost_index() {
        let copy = Copy::new("lost");
        copy.write("file", b"content");
        copy.expect_success();

        let index = format!("rm {}/.yonder/indexes/*.redb", copy.root);
        copy.client.on_server(&index);
        copy.expect_failure("index-lost", 6, "Save any files you need");
    }

    /// A stopped process answers no ping, as after a lost network. The daemon tries once more, and the
    /// new server process waits for the lock that the stopped one holds.
    #[test]
    #[ignore = "needs tests/ssh/run.sh"]
    fn ends_when_the_server_goes_silent() {
        let copy = Copy::new("silent");
        copy.write("file", b"content");
        copy.expect_success();

        // The server writes the ID of its process into the lock.
        let read_lock = format!("cat {}/.yonder/lock", copy.root);
        let process = copy.client.on_server(&read_lock);
        copy.client.on_server(&format!("kill -STOP {process}"));

        let (exit_code, document) = copy.flush();
        copy.client.on_server(&format!("kill -KILL {process}"));

        assert_eq!(exit_code, 4, "{document:#}");
        let hint = document["error"]["hint"].as_str().unwrap();
        assert!(hint.contains("yonder server check devbox"), "{hint}");

        copy.client.succeed(&["server", "check", "devbox"]);
        copy.expect_success();
    }

    /// A flush continues when its CLI command times out or is killed, and a subsequent flush waits for it.
    #[test]
    #[ignore = "needs tests/ssh/run.sh"]
    fn goes_on_after_the_time_limit() {
        let copy = Copy::new("limited-time");
        let mut noise = vec![0; 40 * 1024 * 1024];
        getrandom::fill(&mut noise).unwrap();
        copy.write("large", &noise);

        let (exit_code, document) = copy
            .client
            .json(&["flush", "my-project", "--timeout", "0s"]);
        assert_eq!(document["error"]["code"], "flush-timed-out", "{document:#}");
        assert_eq!(exit_code, 5);
        assert_eq!(copy.client.state(), "flushing");

        // A command that is killed does not end the flush either.
        let mut killed: Child = copy
            .client
            .command(&["flush", "my-project"])
            .spawn()
            .unwrap();
        thread::sleep(Duration::from_millis(100));
        killed.kill().unwrap();
        killed.wait().unwrap();

        copy.expect_success();
        copy.expect_equal(&[]);
        assert_eq!(copy.client.state(), "connected");
    }
}

/// Only `root` can mount file systems, which is how the container runs these tests.
#[cfg(unix)]
mod mounts {
    use super::*;

    fn run(program: &str, arguments: &[&str]) {
        let output = Command::new(program).args(arguments).output().unwrap();
        assert!(output.status.success(), "{output:?}");
    }

    /// Mount point that is lazily unmounted when dropped.
    struct Mount(String);

    impl Mount {
        fn new(options: &[&str], place: &str) -> Self {
            run("mount", &[options, &[place]].concat());
            Self(place.to_owned())
        }
    }

    impl Drop for Mount {
        fn drop(&mut self) {
            // A server that has just lost its client can keep a file open for a moment.
            run("umount", &["--lazy", &self.0]);
        }
    }

    #[track_caller]
    fn expect_blocked(copy: &Copy, path: &str) {
        let document = copy.expect_failure("path-blocked", 6, "run the command again");
        let failed = &document["syncs"][0]["servers"][0]["failed"];
        assert_eq!(failed.as_array().unwrap().len(), 1, "{document:#}");
        assert_eq!(failed[0]["path"], path);
        let message = failed[0]["server_message"].as_str().unwrap();
        assert!(message.contains("something is mounted"), "{message}");
    }

    fn expect_untouched(name: &str, command: &str) {
        let copy = Copy::with_remote_command(name, command);
        let place = format!("{}/my-project", copy.root);
        let outside = format!("/home/tester/{name}-outside");
        fs::create_dir(&outside).unwrap();
        // The name of a file that is ours, below the mount.
        fs::write(format!("{outside}/file"), "someone's").unwrap();
        run("chown", &["-R", "tester", &outside]);

        copy.write("a/file", b"old");
        copy.write("b", b"old");
        copy.expect_success();

        {
            let _mount = Mount::new(&["--bind", &outside], &format!("{place}/a"));
            // The files of the sync are hidden, so both sides are not equal.
            expect_blocked(&copy, "a");
            copy.write("a/file", b"new");
            expect_blocked(&copy, "a");
            fs::remove_dir_all(copy.path("a")).unwrap();
            expect_blocked(&copy, "a");
        }
        copy.expect_success();
        assert!(!Path::new(&place).join("a").exists());

        {
            let file = format!("{outside}/file");
            let _mount = Mount::new(&["--bind", &file], &format!("{place}/b"));
            expect_blocked(&copy, "b");
            fs::remove_file(copy.path("b")).unwrap();
            expect_blocked(&copy, "b");
        }
        copy.expect_success();
        assert!(!Path::new(&place).join("b").exists());
        assert_eq!(
            fs::read_to_string(format!("{outside}/file")).unwrap(),
            "someone's"
        );

        // A mount on an empty directory hides nothing.
        fs::create_dir(copy.path("c")).unwrap();
        copy.expect_success();
        let _mount = Mount::new(&["--bind", &outside], &format!("{place}/c"));
        copy.expect_success();
        fs::remove_dir(copy.path("c")).unwrap();
        copy.expect_success();
        assert_eq!(
            fs::read_to_string(format!("{outside}/file")).unwrap(),
            "someone's"
        );
    }

    #[test]
    #[ignore = "needs tests/ssh/run.sh"]
    fn are_never_changed_in_the_sandbox() {
        expect_untouched("copied-mounts", "yonder");
    }

    #[test]
    #[ignore = "needs tests/ssh/run.sh"]
    fn are_never_changed_without_a_sandbox() {
        expect_untouched("bare-copied-mounts", "yonder-without-sandbox");
    }

    #[test]
    #[ignore = "needs tests/ssh/run.sh"]
    fn give_no_files_to_a_sync_with_a_base() {
        let copy = Copy::new("mounts-in-a-base");
        fs::create_dir(copy.path("mounted")).unwrap();
        copy.expect_success();

        let outside = "/home/tester/mounts-in-a-base-outside";
        let mounted = format!("{}/my-project/mounted", copy.root);
        fs::create_dir(outside).unwrap();
        fs::write(format!("{outside}/file"), "content").unwrap();
        run("touch", &["-d", "@1000", &format!("{outside}/file")]);
        run("chown", &["-R", "tester", outside]);
        let _mount = Mount::new(&["--bind", outside], &mounted);

        let feature = copy.client.directory.path().join("my-feature");
        fs::create_dir_all(feature.join("mounted")).unwrap();
        fs::write(feature.join("mounted/file"), "content").unwrap();

        let create = ["sync", "create", "my-feature", "--server", "devbox"];
        let from_base = ["--base", "my-project"];
        copy.client.succeed(&[&create[..], &from_base].concat());
        copy.client.succeed(&["flush", "my-feature"]);

        // A file copied from the base would have preserved mtime 1000.
        let script = format!("stat -c %Y {}/my-feature/mounted/file", copy.root);
        assert_ne!(copy.client.on_server(&script), "1000\n");
    }

    #[test]
    #[ignore = "needs tests/ssh/run.sh"]
    fn keep_a_directory_out_of_a_copy() {
        let copy = Copy::new("mounts-in-a-copy");
        let mounted = format!("{}/my-project/cache/deep/mounted", copy.root);
        copy.client.on_server(&format!(
            "mkdir -p {mounted} && touch {mounted}/../file {}/my-project/file",
            copy.root
        ));
        let _mount = Mount::new(&["-t", "tmpfs", "tmpfs"], &mounted);

        let (exit_code, created) = copy_to_feature(&copy);
        assert_eq!(exit_code, 0, "{created:#}");
        let left_out = &created["servers"][0]["left_out"][0];
        assert_eq!(left_out["path"], "cache");
        assert_eq!(left_out["reason"], "mounted");

        let listed = format!("ls {}/my-feature", copy.root);
        assert_eq!(copy.client.on_server(&listed), "file\n");
    }

    #[test]
    #[ignore = "needs tests/ssh/run.sh"]
    fn over_the_base_give_nothing_to_a_copy() {
        let copy = Copy::new("mounts-over-a-base");
        let place = format!("{}/my-project", copy.root);
        let _mount = Mount::new(&["-t", "tmpfs", "tmpfs"], &place);
        fs::write(format!("{place}/file"), "mounted").unwrap();

        let (exit_code, created) = copy_to_feature(&copy);
        assert_eq!(exit_code, 1, "{created:#}");
        let message = created["error"]["message"].as_str().unwrap();
        assert!(message.contains("something is mounted on"), "{message}");

        let listed = format!("ls {}/my-feature", copy.root);
        assert_eq!(copy.client.on_server(&listed), "");
    }

    /// Mounts a small `tmpfs` with mount option `limit` at the data root for a new sync.
    fn small_disk(name: &str, limit: &str) -> (Mount, String) {
        let root = format!("/home/tester/{name}-{OS}");
        run("mkdir", &[&root]);

        let options = format!("{limit},mode=0700");
        let mount = Mount::new(&["-t", "tmpfs", "-o", &options, "tmpfs"], &root);
        run("chown", &["tester", &root]);

        (mount, root)
    }

    /// Fills `root` leaving `left` bytes free, returning the path to the filler file.
    fn fill(root: &str, left: u64) -> PathBuf {
        let path = Path::new(root).join("filler");
        let mut file = fs::File::create(&path).unwrap();
        let block = [7; 4096];
        while file.write_all(&block).is_ok() {}

        let size = file.metadata().unwrap().len();
        file.set_len(size - left).unwrap();

        path
    }

    fn free_space(root: &str) -> u64 {
        let output = Command::new("df")
            .args(["--block-size=1", "--output=avail", root])
            .output()
            .unwrap();
        let table = String::from_utf8(output.stdout).unwrap();
        table.lines().last().unwrap().trim().parse().unwrap()
    }

    /// Free space reserved for the index when writing new files.
    const RESERVE: u64 = 16 * 1024 * 1024;

    const DISK_FULL_HINT: &str = "Free some space";

    /// Flushes changes produced by `change` across 100 rounds with increasing free space starting at
    /// `left`, hitting disk-full at successive steps, and returns the concatenated error messages.
    fn flush_on_full_disks(name: &str, left: u64, change: impl Fn(&Copy, u64)) -> String {
        let (_mount, root) = small_disk(name, "size=32m");
        let copy = Copy::new(name);
        let someones = Path::new(&root).join("my-project/build");
        fs::write(&someones, "someone's").unwrap();

        let mut errors = String::new();
        for round in 0..100 {
            change(&copy, round);

            let filler = fill(&root, left + round * 4096);
            let (exit_code, document) = copy.flush();
            fs::remove_file(filler).unwrap();

            if exit_code != 0 {
                let error = &document["error"];
                assert_eq!(error["code"], "server-disk-full", "{round}: {document:#}");
                assert_eq!(exit_code, 6);
                let hint = error["hint"].as_str().unwrap();
                assert!(hint.contains(DISK_FULL_HINT), "{hint}");
                errors += error["message"].as_str().unwrap();
                copy.expect_success();
            }

            assert_eq!(fs::read_to_string(&someones).unwrap(), "someone's");
        }

        copy.expect_equal(&["build"]);
        errors
    }

    #[test]
    #[ignore = "needs tests/ssh/run.sh"]
    fn of_a_full_disk_leave_the_sync_in_order_after_files() {
        let errors = flush_on_full_disks("full-files", RESERVE, |copy, round| {
            for file in 0..40 {
                let content = format!("{round} {file}").repeat(100);
                copy.write(&format!("{}/{file}", round % 3), content.as_bytes());
            }

            copy.write("large", round.to_string().repeat(100_000).as_bytes());
            let old = ((round + 1) % 3).to_string();
            let _ = fs::remove_dir_all(copy.path(&old));
        });

        assert!(errors.contains("could not write the entry"), "{errors}");
        assert!(!errors.contains(".yonder/indexes/"), "{errors}");
    }

    /// Files that fit on the disk could leave no space for the index, and then nothing would arrive.
    #[test]
    #[ignore = "needs tests/ssh/run.sh"]
    fn of_an_almost_full_disk_name_the_files_that_do_not_fit() {
        let (_mount, root) = small_disk("almost-full", "size=32m");
        let copy = Copy::new("almost-full");
        copy.write("old", b"content");
        copy.expect_success();

        fs::remove_file(copy.path("old")).unwrap();
        copy.write("a", b"tiny");
        for number in 10..27 {
            copy.write(&format!("b{number}"), &[7; 4096]);
        }

        let theirs = Path::new(&root).join("my-project");
        for (left, arrived) in [(0, 0), (RESERVE, 16)] {
            let filler = fill(&root, left + 64 * 1024);
            let document = copy.expect_failure("server-disk-full", 6, DISK_FULL_HINT);
            fs::remove_file(filler).unwrap();

            let failures = &document["syncs"][0]["servers"][0]["failed"];
            let failed = failures.as_array().unwrap().len();
            assert!(failed.abs_diff(18 - arrived) <= 3, "{left}: {document:#}");
            assert_eq!(theirs.join("a").exists(), left > 0);
            assert!(!theirs.join("old").exists());
        }

        copy.expect_success();
        copy.expect_equal(&[]);
    }

    /// Each file alone would leave enough space.
    #[test]
    #[ignore = "needs tests/ssh/run.sh"]
    fn of_a_disk_that_two_uploads_fill_leave_space_to_the_index() {
        let (_mount, root) = small_disk("two-uploads", "size=80m");
        let copy = Copy::new("two-uploads");

        let other = copy.client.directory.path().join("other");
        fs::create_dir(&other).unwrap();
        let create = [
            "sync",
            "create",
            "other",
            "--server",
            "devbox",
            "--no-watch",
        ];
        copy.client.succeed(&create);
        copy.client.succeed(&["flush", "--all"]);

        let mut content = vec![0; 24 * 1024 * 1024];
        for file in [copy.path("large"), other.join("large")] {
            getrandom::fill(&mut content).unwrap();
            fs::write(file, &content).unwrap();
        }

        let filler = fill(&root, 48 * 1024 * 1024);
        let mut least = u64::MAX;
        let (exit_code, document) = thread::scope(|scope| {
            let flush = scope.spawn(|| copy.client.json(&["flush", "--all"]));
            while !flush.is_finished() {
                least = least.min(free_space(&root));
            }
            flush.join().unwrap()
        });

        assert_eq!(
            document["error"]["code"], "server-disk-full",
            "{document:#}"
        );
        assert_eq!(exit_code, 6);
        // Concurrent writes from both uploads can briefly dip into the reserve.
        assert!(least > RESERVE - 2 * 1024 * 1024, "{least}");

        fs::remove_file(filler).unwrap();
        copy.client.succeed(&["flush", "--all"]);
    }

    /// The new version grows next to the old one, which has most of its content.
    #[test]
    #[ignore = "needs tests/ssh/run.sh"]
    fn of_a_full_disk_keep_the_old_version_of_a_large_file() {
        let (_mount, root) = small_disk("full-large", "size=32m");
        let copy = Copy::new("full-large");

        let mut content = vec![0; 1_500_000];
        getrandom::fill(&mut content).unwrap();
        copy.write("large", &content);
        copy.expect_success();

        let mut failure_count = 0;
        for round in 0.. {
            let old = content.clone();
            content[700_000 + round] ^= 1;
            copy.write("large", &content);

            let filler = fill(&root, RESERVE + round as u64 * 100_000);
            let (exit_code, document) = copy.flush();
            fs::remove_file(filler).unwrap();

            if exit_code == 0 {
                break;
            }

            let code = &document["error"]["code"];
            assert_eq!(code, "server-disk-full", "{round}: {document:#}");
            let theirs = fs::read(Path::new(&root).join("my-project/large")).unwrap();
            assert!(theirs == old, "{round}");

            failure_count += 1;
            copy.expect_success();
        }

        assert!(failure_count > 10, "{failure_count}");
        copy.expect_equal(&[]);
    }

    /// A directory needs no staged file, so the index is the first to find the disk full.
    #[test]
    #[ignore = "needs tests/ssh/run.sh"]
    fn of_a_full_disk_leave_the_sync_in_order_after_directories() {
        let errors = flush_on_full_disks("full-directories", 0, |copy, round| {
            let long = "directory".repeat(20);
            for number in 0..200 {
                let path = |round| format!("{round}-{number}-{long}");
                fs::create_dir(copy.path(&path(round))).unwrap();
                if round > 0 {
                    fs::remove_dir(copy.path(&path(round - 1))).unwrap();
                }
            }
        });

        assert!(errors.contains(".yonder/indexes/"), "{errors}");
    }

    /// Creating the index fails when there is only enough space left to write the sync record.
    #[test]
    #[ignore = "needs tests/ssh/run.sh"]
    fn of_a_full_disk_say_how_to_create_a_sync() {
        let (_mount, root) = small_disk("full-created", "size=8m");
        let client = Client::with_data_root("full-created");

        let filler = fill(&root, 0);
        let (exit_code, document) = client.create();
        fs::remove_file(filler).unwrap();

        // The server could not even lock the data root.
        assert_eq!(
            document["error"]["code"], "server-disk-full",
            "{document:#}"
        );
        assert_eq!(exit_code, 6);

        client.succeed(&["server", "check", "devbox"]);
        client.succeed(&["sync", "list"]);

        let mut errors = String::new();
        for left in 0..40 {
            let filler = fill(&root, left * 4096);
            let (exit_code, document) = client.create();
            fs::remove_file(filler).unwrap();

            if exit_code != 0 {
                let error = &document["error"];
                assert_eq!(error["code"], "server-disk-full", "{left}: {document:#}");
                let hint = error["hint"].as_str().unwrap();
                assert!(hint.contains(DISK_FULL_HINT), "{left}: {hint}");
                errors += error["message"].as_str().unwrap();
            }

            client.succeed(&["sync", "delete", "my-project", "--yes"]);
        }

        assert!(errors.contains(".yonder/indexes/"), "{errors}");
    }

    /// The file system has free bytes but runs out of inodes, so creating directories fails first.
    #[test]
    #[ignore = "needs tests/ssh/run.sh"]
    fn without_room_for_a_directory_lead_to_a_repair_later() {
        let (_mount, root) = small_disk("few-files", "size=64m,nr_inodes=60");
        let copy = Copy::new("few-files");
        copy.write("z/file", b"content");
        copy.expect_success();

        // Replace `z` with a file on the server. After Yonder deletes it, the `a-*` directories consume
        // the freed inode first.
        let place = Path::new(&root).join("my-project/z");
        fs::remove_dir_all(&place).unwrap();
        fs::write(&place, "someone's").unwrap();

        for number in 0..100 {
            fs::create_dir(copy.path(&format!("a-{number}"))).unwrap();
        }

        let document = copy.expect_failure("server-disk-full", 6, DISK_FULL_HINT);
        let failed = &document["syncs"][0]["servers"][0]["failed"];
        for one in failed.as_array().unwrap() {
            assert_eq!(one["code"], "server-disk-full", "{one:#}");
        }

        assert!(!place.join("file").exists());

        for number in 0..100 {
            fs::remove_dir(copy.path(&format!("a-{number}"))).unwrap();
        }

        copy.expect_success();
        copy.expect_equal(&[]);
    }

    /// Deleting the sync frees space, so the server has to respond even when the disk has no free block.
    #[test]
    #[ignore = "needs tests/ssh/run.sh"]
    fn of_a_full_disk_do_not_stop_a_new_connection() {
        let (_mount, root) = small_disk("full-connected", "size=32m");
        let copy = Copy::new("full-connected");
        copy.write("file", b"content");
        copy.expect_success();

        copy.client.succeed(&["daemon", "stop"]);
        // Some file systems do not free the block of the old ID right away.
        fs::write(Path::new(&root).join(".yonder/lock"), "").unwrap();
        fill(&root, 0);

        copy.client
            .succeed(&["sync", "delete", "my-project", "--yes"]);
        assert!(!Path::new(&root).join("my-project").exists());
    }

    #[test]
    #[ignore = "needs tests/ssh/run.sh"]
    fn of_a_full_disk_do_not_stop_a_deletion() {
        let (_mount, root) = small_disk("full-deleted", "size=32m");
        let copy = Copy::new("full-deleted");
        copy.write("file", b"content");
        copy.expect_success();

        fill(&root, 0);
        copy.client
            .succeed(&["sync", "delete", "my-project", "--yes"]);
        assert!(!Path::new(&root).join("my-project").exists());

        assert_eq!(
            copy.client.succeed(&["sync", "list"])["syncs"],
            serde_json::json!([])
        );

        for left in ["indexes", "staging", "syncs"] {
            let directory = Path::new(&root).join(".yonder").join(left);
            assert_eq!(fs::read_dir(directory).unwrap().count(), 0, "{left}");
        }
    }
}

/// Copies over a [`Line`] on which only extra connections are fast. The primary connection goes through one that
/// the user shares, which would leave an extra one without a TCP connection of its own.
mod two_connections {
    use super::{
        super::line::{Line, TcpConnection, wait_until},
        *,
    };

    /// Large enough that an extra connection opens long before the slow one has carried everything.
    const SIZE: usize = 40 * 1024 * 1024;

    /// A part of the file that shows that a connection carries it, and nothing else.
    const PART: usize = 1024 * 1024;

    struct Upload {
        name: &'static str,
        copy: Copy,
        #[cfg(unix)]
        opened_by_user: Child,
        line: Line,
        /// Number of connections since the start of the test, of which only the last two are open.
        connection_count: usize,
        primary: Arc<TcpConnection>,
        extra: Arc<TcpConnection>,
        flushing: Child,
    }

    impl Upload {
        /// Starts to copy a large file, and returns once an extra connection has carried a [`PART`] of it. The
        /// extra connection is cut after `limit` bytes.
        fn start(name: &'static str, limit: usize) -> Self {
            let line = Line::to(&server_port());
            let client = Client::with_data_root(name).with_port(&line.port);
            // Windows' `ssh.exe` can't share connections.
            #[cfg(unix)]
            let (client, socket) = shared_connection::share(client);
            #[cfg(unix)]
            let opened_by_user = shared_connection::open(&client, &socket);

            let copy = Copy::with_client(name, client);
            let config = copy.client.directory.path().join("yonder/config.toml");
            let servers = read(&config);
            fs::write(&config, format!("max_connections = 2\n{servers}")).unwrap();
            copy.write("small", b"content");
            copy.expect_success();

            let count = line.count();
            let primary = line.connection(count - 1);
            primary.set_slow(true);
            line.set_limit(limit);

            let mut content = vec![0; SIZE];
            getrandom::fill(&mut content).unwrap();
            copy.write("large", &content);
            let flush = ["flush", "my-project"];
            let flushing = copy.client.command(&flush).spawn().unwrap();

            let extra = line.connection(count);
            extra.wait_until_sent(PART);
            primary.set_slow(false);
            Self {
                name,
                copy,
                #[cfg(unix)]
                opened_by_user,
                line,
                connection_count: count + 1,
                primary,
                extra,
                flushing,
            }
        }

        /// Checks that the whole file and a later change arrive without another connection, and that nothing is
        /// left after the daemon has stopped.
        fn finish(mut self) {
            assert!(self.flushing.wait().unwrap().success());
            self.copy.expect_equal(&[]);

            self.copy.write("small", b"new content");
            self.copy.expect_success();
            self.copy.expect_equal(&[]);
            assert_eq!(self.line.count(), self.connection_count);

            self.copy.client.run(&["daemon", "stop"]);
            self.extra.wait_until_closed();
            let servers = format!(
                "pgrep -fc '^yonder serve --stdio.*{}-{OS}'; true",
                self.name
            );
            wait_until("the server's processes end", || {
                self.copy.client.on_server(&servers) == "0\n"
            });

            #[cfg(unix)]
            {
                self.opened_by_user.kill().unwrap();
                self.opened_by_user.wait().unwrap();
            }
            self.primary.wait_until_closed();
        }
    }

    #[test]
    #[ignore = "needs tests/ssh/run.sh"]
    fn carry_a_file_together() {
        let upload = Upload::start("several", usize::MAX);
        upload.primary.wait_until_sent(PART);
        upload.finish();
    }

    #[test]
    #[ignore = "needs tests/ssh/run.sh"]
    fn become_one_when_the_extra_one_is_cut() {
        let upload = Upload::start("cut", PART);
        upload.extra.wait_until_closed();
        upload.finish();
    }
}
