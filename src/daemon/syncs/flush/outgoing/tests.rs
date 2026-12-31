use std::path::{Path, PathBuf};
#[cfg(windows)]
use std::{
    thread,
    time::{Duration, Instant},
};

use super::*;
use crate::daemon::{
    local::LocalDirectory,
    registry::{LocalKey, Registry},
};
use crate::protocol::message::MAX_FINISHED_FILES;
use crate::sync::{
    blocks::MIN_COMPARED,
    id::Id,
    ignore::{self, IgnoreFileError},
    source::tests::plain_file,
};
use crate::test_directory::{TestDirectory, link_directory};
use crate::test_symlink::symlink;

/// Temporary synced directory and shared server-refusal state for sender tests.
pub struct Place {
    directory: TestDirectory,
    refused: Arc<AtomicU64>,
    pub recent_lists: SyncLists,
}

/// Receiver for outgoing requests and sender for the answers about blocks, paired with a [`Sender`].
pub struct Queues {
    pub outgoing: mpsc::Receiver<Outgoing>,
    pub answers: mpsc::Sender<Option<ServerBlocks>>,
}

impl Place {
    pub fn new() -> Self {
        let directory = TestDirectory::new();
        fs::create_dir(directory.path().join("my-project")).unwrap();

        Self {
            directory,
            refused: Arc::default(),
            recent_lists: SyncLists::unshared(),
        }
    }

    pub fn root(&self) -> PathBuf {
        self.directory.path().join("my-project")
    }

    pub fn write(&self, path: &str, content: &[u8]) {
        fs::write(self.root().join(path), content).unwrap();
    }

    /// Marks the large file with `number` as refused by the server.
    pub fn refuse(&self, number: u64) {
        self.refused.store(number, Ordering::Relaxed);
    }

    /// Builds a [`Sender`], a [`Plan`] for `paths` (assuming `entry` unless a file is large), and their
    /// [`Queues`] with outgoing capacity `capacity`. `are_known` marks whether the server already has each
    /// path.
    pub fn sender(
        &self,
        entry: Entry,
        paths: &[&str],
        are_known: bool,
        capacity: usize,
    ) -> (Sender, Plan, Queues) {
        let (queue, outgoing) = mpsc::channel(capacity);
        let (answers, awaited) = mpsc::channel(MAX_FINISHED_FILES);

        let key = SyncKey {
            name: "my-project".to_owned().try_into().unwrap(),
            id: Id::random(),
        };

        let directory = LocalDirectory::find(&self.root()).unwrap();
        let root = Arc::new(directory.open().unwrap().unwrap());
        let ignore_file = ignore::read(root.handle(), || Ok::<_, IgnoreFileError>(())).unwrap();

        let registry = Registry::open(self.directory.path().join("syncs.json")).unwrap();
        let seen = Seen {
            registry: Arc::new(tokio::sync::Mutex::new(registry)),
            key: LocalKey {
                name: key.name.clone(),
                id: Id::random(),
            },
        };

        let sender = Sender::new(
            root,
            ignore_file,
            seen,
            key,
            queue,
            Arc::default(),
            Arc::clone(&self.refused),
            self.recent_lists.clone(),
            awaited,
        );

        let puts = paths.iter().map(|one| {
            // Treat any large file on disk as having been scanned with its current content and metadata.
            let content = fs::read(self.root().join(one)).unwrap_or_default();
            let seen = (content.len() as u64 > MAX_SMALL_FILE).then(|| {
                let metadata = fs::metadata(self.root().join(one)).unwrap();
                Stat::of(&metadata).unwrap()
            });

            PlannedPut {
                path: path(one),
                entry: seen.map_or(entry, |_| plain_file(&content)),
                replaces_file: are_known,
                has_content: false,
                server_content: None,
                seen,
                copied_from: None,
            }
        });

        let plan = Plan {
            puts: puts.collect(),
            scan_started: i128::MAX,
            ..Plan::default()
        };

        (sender, plan, Queues { outgoing, answers })
    }

    /// Sends `files` as existing server files whose content differed at scan time, running `change` before
    /// sending.
    fn send(
        &self,
        files: &[&str],
        change: impl FnOnce(),
    ) -> (Result<Sent, Interrupted>, Vec<Outgoing>) {
        self.send_as(CHANGED, files, change)
    }

    /// Sends `paths` as existing server entries that matched `entry` at scan time, running `change` before
    /// sending.
    fn send_as(
        &self,
        entry: Entry,
        paths: &[&str],
        change: impl FnOnce(),
    ) -> (Result<Sent, Interrupted>, Vec<Outgoing>) {
        let (sender, plan, queues) = self.sender(entry, paths, true, 1000);
        change();
        send_all(sender, plan, queues)
    }

    /// Sends a file that the server does not have.
    fn send_new(&self, file: &str) -> (Result<Sent, Interrupted>, Vec<Outgoing>) {
        let (sender, plan, queues) = self.sender(CHANGED, &[file], false, 1000);
        send_all(sender, plan, queues)
    }
}

/// File entry whose content hash does not match any real file in these tests.
pub const CHANGED: Entry = Entry::file(ContentId([0; 32]));

fn send_all(
    sender: Sender,
    plan: Plan,
    mut queues: Queues,
) -> (Result<Sent, Interrupted>, Vec<Outgoing>) {
    let sent = sender.send(plan);
    let messages = std::iter::from_fn(|| queues.outgoing.try_recv().ok());
    (sent, messages.collect())
}

pub fn path(path: &str) -> WirePath {
    path.to_owned().try_into().unwrap()
}

/// Extracts the [`Changes`] payload from each `Request::Apply` message.
fn changes(messages: Vec<Outgoing>) -> Vec<Changes> {
    let changes = messages.into_iter().map(|one| match one.request {
        Request::Apply { changes, .. } => changes,
        request => panic!("{request:?}"),
    });
    changes.collect()
}

/// Otherwise the server would reject the hash mismatch, or store content that does not match its index.
#[test]
fn a_file_that_changed_after_the_scan_is_sent_as_it_is_now() {
    let place = Place::new();
    place.write("file", b"now");

    let (sent, messages) = place.send(&["file"], || {});
    let now = plain_file(b"now");
    assert_eq!(sent.unwrap().newer, [(path("file"), now)]);

    let [changes] = changes(messages).try_into().unwrap();
    assert_eq!(changes.puts[0].entry, now);
    assert_eq!(changes.contents.decompress().unwrap(), b"now");
}

#[test]
fn a_small_file_that_only_grows_is_sent_as_it_was_at_the_start() {
    let place = Place::new();
    place.write("log", b"start");

    let known = LocalDirectory::find(&place.root())
        .unwrap()
        .path()
        .to_owned();

    let log = place.root().join("log");
    let grow = move |moment| {
        if moment == Moment::FileRead {
            let mut log = fs::File::options().append(true).open(&log).unwrap();
            std::io::Write::write_all(&mut log, b" and more").unwrap();
        }
    };

    let (sent, messages) = place.send(&["log"], || {
        test_moments::set(&known, Some(Arc::new(grow)));
    });
    test_moments::set(&known, None);

    assert_eq!(sent.unwrap().unread, []);
    let [changes] = changes(messages).try_into().unwrap();
    assert_eq!(changes.contents.decompress().unwrap(), b"start");
}

/// Several threads compress the files, in more than one message.
#[test]
fn many_files_are_sent_in_order_with_their_content() {
    let place = Place::new();
    let names: Vec<_> = (0..2 * MAX_CHANGES + 100)
        .map(|number| format!("{number:04}"))
        .collect();
    let gone = [&names[5], &names[1500]];
    for name in names.iter().filter(|name| !gone.contains(name)) {
        place.write(name, name.as_bytes());
    }

    let paths: Vec<_> = names.iter().map(String::as_str).collect();
    let (sender, plan, queues) = place.sender(CHANGED, &paths, false, 1000);
    let (sent, messages) = send_all(sender, plan, queues);

    let mut received = Vec::new();
    for changes in changes(messages) {
        let contents = changes.contents.decompress().unwrap();
        let mut rest = &contents[..];
        for put in changes.puts {
            let content = rest.split_off(..put.path.as_str().len()).unwrap();
            assert_eq!(put.entry, plain_file(content));
            assert_eq!(content, put.path.as_str().as_bytes());
            received.push(put.path);
        }
    }

    let sent = sent.unwrap();
    assert_eq!(sent.gone, gone.map(|name| path(name)));
    assert_eq!(sent.newer.len(), received.len());
    let expected = names.iter().filter(|name| !gone.contains(name));
    assert!(received.iter().map(WirePath::as_str).eq(expected));
}

/// Windows filesystems have no executable bit, so the scanned executable flag is preserved.
#[test]
fn a_file_is_sent_with_its_executable_bit() {
    let place = Place::new();
    for size in [10, MAX_SMALL_FILE + 1, MIN_COMPARED] {
        place.write("a", &vec![0; size as usize]);
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let permissions = fs::Permissions::from_mode(0o755);
            fs::set_permissions(place.root().join("a"), permissions).unwrap();
        }

        let scanned = Entry::File {
            content: ContentId([0; 32]),
            executable: if cfg!(unix) {
                Executable::No
            } else {
                Executable::Yes
            },
        };

        let (sender, mut plan, queues) = place.sender(scanned, &["a"], true, 1000);
        if let Entry::File { executable, .. } = &mut plan.puts[0].entry {
            *executable = scanned.executable();
        }

        // The answer about the blocks of a large file.
        queues.answers.try_send(None).unwrap();
        let (sent, messages) = send_all(sender, plan, queues);
        assert_eq!(sent.unwrap().unread, []);

        let mut entries = messages
            .into_iter()
            .filter_map(|message| match message.request {
                Request::Apply { changes, .. } => Some(changes.puts[0].entry),
                Request::EndFile { entry, .. } => Some(entry),
                _ => None,
            });
        let entry = entries.next().unwrap();
        assert_eq!(entry.executable(), Executable::Yes);
    }
}

#[test]
fn a_file_whose_content_the_server_has_is_not_read() {
    let place = Place::new();
    let (sender, mut plan, queues) = place.sender(CHANGED, &["a"], true, 1000);
    plan.puts[0].has_content = true;

    let (sent, messages) = send_all(sender, plan, queues);
    let sent = sent.unwrap();
    assert!(sent.newer.is_empty() && sent.gone.is_empty() && sent.unread.is_empty());

    let [changes] = changes(messages).try_into().unwrap();
    assert_eq!(
        (changes.puts[0].entry, changes.puts[0].source.clone()),
        (CHANGED, ContentSource::InPlace)
    );
}

#[test]
fn a_file_that_is_gone_stays_until_the_next_scan() {
    let place = Place::new();
    place.write("b", b"");

    let (sent, messages) = place.send(&["a", "b"], || {});
    assert_eq!(sent.unwrap().unread, [(path("a"), Unread::Changing)]);

    let [changes] = changes(messages).try_into().unwrap();
    assert_eq!(changes.puts.len(), 1);
    assert_eq!(changes.removals, []);
}

#[test]
fn a_directory_that_is_gone_is_not_sent() {
    let place = Place::new();
    let (sender, plan, queues) = place.sender(Entry::Directory, &["a"], false, 1000);
    let (sent, messages) = send_all(sender, plan, queues);
    assert_eq!(sent.unwrap().gone, [path("a")]);

    let changes = changes(messages);
    assert!(changes.iter().all(|one| one.puts.is_empty()));
}

/// An unmounted drive looks like a missing sync directory.
#[test]
fn nothing_is_removed_when_the_whole_directory_is_gone() {
    let place = Place::new();
    let (sent, messages) = place.send(&["a"], || fs::remove_dir(place.root()).unwrap());
    assert_eq!(sent.unwrap_err(), Interrupted::RootMissing);
    assert!(messages.is_empty());
}

/// The path was replaced rather than deleted, so the server must keep its existing copy until the next scan.
#[test]
fn a_file_with_something_else_in_its_place_is_not_removed() {
    let place = Place::new();
    fs::create_dir(place.root().join("a")).unwrap();

    let (sent, messages) = place.send(&["a"], || {});
    assert_eq!(sent.unwrap().unread, [(path("a"), Unread::Changing)]);
    assert!(messages.is_empty());
}

#[test]
fn a_link_in_the_place_of_a_file_is_not_followed() {
    let place = Place::new();
    fs::write(place.directory.path().join("secret"), "secret").unwrap();
    if !symlink("../secret", &place.root().join("a")) {
        return;
    }

    let (sent, messages) = place.send(&["a"], || {});
    assert_eq!(sent.unwrap().unread, [(path("a"), Unread::Changing)]);
    assert!(messages.is_empty());
}

/// The next scan leaves the symlink out, so this flush must not report a problem with the drive.
#[cfg(windows)]
#[test]
fn a_symlink_whose_target_becomes_absolute_waits_for_another_scan() {
    let place = Place::new();
    if !symlink(r"C:\Windows", &place.root().join("a")) {
        return;
    }

    let scanned = Entry::Symlink(ContentId::of(b"target"));
    let (sent, messages) = place.send_as(scanned, &["a"], || {});
    assert_eq!(sent.unwrap().unread, [(path("a"), Unread::Changing)]);
    assert!(messages.is_empty());
}

/// Windows finds `Z-link` under the name `z-link`, and `.yonderignore` can exclude only one of them.
#[cfg(windows)]
#[test]
fn a_symlink_in_other_capitals_is_not_sent() {
    let place = Place::new();
    if !symlink("ignored", &place.root().join("Z-link")) {
        return;
    }

    let scanned = Entry::Symlink(ContentId::of(b"target"));
    let (sent, messages) = place.send_as(scanned, &["z-link"], || {});
    assert_eq!(sent.unwrap().unread, [(path("z-link"), Unread::Changing)]);
    assert!(messages.is_empty());
}

/// Git can check out a symlink as a text file with its target.
#[cfg(windows)]
mod a_symlink_that_is_a_text_file {
    use super::*;

    #[test]
    fn is_sent_as_a_symlink() {
        let place = Place::new();
        place.write("a", b"target");
        let symlink = Entry::Symlink(ContentId::of(b"target"));

        let (sent, messages) = place.send_as(symlink, &["a"], || {});
        assert_eq!(sent.unwrap().unread, []);

        let [changes] = changes(messages).try_into().unwrap();
        assert_eq!(changes.puts[0].entry, symlink);
        assert_eq!(changes.contents.decompress().unwrap(), b"target");
    }

    /// The new content can be anything, so only another scan can tell whether it is a target.
    #[test]
    fn waits_for_another_scan_after_a_change() {
        let place = Place::new();
        let symlink = Entry::Symlink(ContentId::of(b"target"));

        let (sent, messages) = place.send_as(symlink, &["a"], || place.write("a", b"real content"));
        assert_eq!(sent.unwrap().unread, [(path("a"), Unread::Changing)]);
        assert!(messages.is_empty());
    }
}

/// Windows refuses to rename a directory while a subdirectory inside it is held open.
#[cfg(windows)]
#[test]
fn a_directory_can_be_renamed_while_a_message_waits() {
    let place = Place::new();
    let directory = place.root().join("directory");
    fs::create_dir_all(directory.join("nested")).unwrap();
    place.write("directory/nested/a", b"");
    let rename = || fs::rename(&directory, place.root().join("renamed"));

    let (mut sender, _, queues) = place.sender(CHANGED, &[], true, 1);

    // Fill the single-slot queue so the next `queue` call blocks.
    sender.queue(Request::ListSyncs, Step::Change).unwrap();

    sender.opener.open(&path("directory/nested/a")).unwrap();
    rename().unwrap_err();

    let started = Instant::now();
    thread::scope(|scope| {
        scope.spawn(move || sender.queue(Request::ListSyncs, Step::Change));
        while let Err(error) = rename() {
            assert!(started.elapsed() < Duration::from_secs(30), "{error}");
            thread::yield_now();
        }

        // Drop the receiver so the blocked `queue` call unblocks and exits.
        drop(queues);
    });
}

/// The parent directory handle is still cached open from sending `d/1`.
#[cfg(unix)]
#[test]
fn a_file_in_a_directory_that_was_moved_is_not_sent() {
    let place = Place::new();
    let root = place.root();
    fs::create_dir_all(root.join("d")).unwrap();
    for file in ["d/1", "d/2"] {
        place.write(file, b"content");
    }

    let known = LocalDirectory::find(&root).unwrap().path().to_owned();

    let count = std::sync::atomic::AtomicUsize::new(0);
    let move_away = move |moment| {
        // Move the directory after reading `d/1` and before opening `d/2`.
        if moment == Moment::Between && count.fetch_add(1, Ordering::Relaxed) == 1 {
            fs::rename(root.join("d"), root.join("hidden")).unwrap();
            fs::write(root.join("hidden/2"), "secret").unwrap();
        }
    };

    let (sent, messages) = place.send(&["d/1", "d/2"], || {
        test_moments::set(&known, Some(Arc::new(move_away)));
    });
    test_moments::set(&known, None);

    assert_eq!(sent.unwrap().unread, [(path("d/2"), Unread::Changing)]);

    for changes in changes(messages) {
        let content = changes.contents.decompress().unwrap();
        assert!(!content.ends_with(b"secret"));
    }
}

mod a_directory_that_a_link_replaces {
    use super::*;

    /// Sends `directory/a` after replacing `directory` with a link to `target`, asserting nothing is sent
    /// and the path is marked changing.
    fn expect_unread(place: &Place, entry: Entry, target: &Path) {
        let directory = place.root().join("directory");
        let (sent, messages) = place.send_as(entry, &["directory/a"], || {
            fs::rename(&directory, place.root().join("old")).unwrap();
            link_directory(target, &directory);
        });

        let expected = [(path("directory/a"), Unread::Changing)];
        assert_eq!(sent.unwrap().unread, expected);
        assert!(messages.is_empty());
    }

    /// Creates `directory` inside the sync and a `secret` directory at the path returned by `secret`.
    fn place(secret: fn(&Place) -> PathBuf) -> (Place, PathBuf) {
        let place = Place::new();
        let secret = secret(&place);
        fs::create_dir(place.root().join("directory")).unwrap();
        fs::create_dir(&secret).unwrap();
        (place, secret)
    }

    fn outside(place: &Place) -> PathBuf {
        place.directory.path().join("secret")
    }

    /// The program that created the link may not have permission to read the target file itself.
    #[test]
    fn gives_away_no_file_outside() {
        let (place, secret) = place(outside);
        fs::write(secret.join("a"), "secret").unwrap();
        expect_unread(&place, Entry::file(ContentId::of(b"")), &secret);
    }

    /// `.yonderignore` can exclude the directory that the link points to.
    #[test]
    fn gives_away_no_file_inside() {
        let (place, secret) = place(|place| place.root().join("secret"));
        fs::write(secret.join("a"), "secret").unwrap();
        expect_unread(&place, Entry::file(ContentId::of(b"")), &secret);
    }

    #[test]
    fn gives_away_no_name_of_a_directory() {
        let (place, secret) = place(outside);
        fs::create_dir(secret.join("a")).unwrap();
        expect_unread(&place, Entry::Directory, &secret);
    }

    #[test]
    fn gives_away_no_target_of_a_symlink() {
        let (place, secret) = place(outside);
        if !symlink("secret target", &secret.join("a")) {
            return;
        }

        expect_unread(&place, Entry::Symlink(ContentId::of(b"")), &secret);
    }
}

mod large_file {
    use super::*;

    const SIZE: usize = 2 * MAX_PART_LENGTH + 7;

    #[test]
    fn is_sent_in_parts_until_its_end() {
        let place = Place::new();
        let content: Vec<_> = (0..SIZE).map(|number| number as u8).collect();
        place.write("a", &content);

        let (sent, messages) = place.send_new("a");
        sent.unwrap();

        let mut received = Vec::new();
        let mut steps = Vec::new();
        for Outgoing { request, step } in messages {
            steps.push(step);
            match request {
                Request::StartFile { size, .. } => assert_eq!(size, SIZE as u64),
                Request::FileData { content, .. } => {
                    received.extend(content.decompress().unwrap());
                }
                Request::EndFile { entry, .. } => {
                    assert_eq!(entry, plain_file(&content));
                }
                Request::PlaceFiles { first, .. } => assert_eq!(first, 1),
                request => panic!("{request:?}"),
            }
        }

        assert!(received == content);

        let part = Step::FilePart;
        let end = [Step::EndFile, Step::PlaceFiles];
        assert_eq!(
            steps,
            [&[Step::StartFile(1), part, part, part][..], &end].concat()
        );
    }

    /// Otherwise the client would send the whole file over the connection for nothing.
    #[test]
    fn stops_when_the_server_has_refused_it() {
        let place = Place::new();
        place.write("a", &vec![0; SIZE]);
        place.refuse(1);

        let (_, messages) = place.send_new("a");
        assert_eq!(messages.len(), 1);
        assert_eq!(messages[0].step, Step::StartFile(1));
    }
}

/// Sending the expected size lets the server skip copying a base file of a different size.
#[test]
fn a_file_from_the_base_is_sent_as_its_size() {
    let place = Place::new();
    place.write("a", b"content");
    let (sender, mut plan, queues) = place.sender(CHANGED, &["a", "gone"], false, 1000);
    plan.base = Some(sender.key.clone());

    let (sent, messages) = send_all(sender, plan, queues);
    assert_eq!(sent.unwrap().gone, [path("gone")]);

    let [changes] = changes(messages).try_into().unwrap();
    let puts = changes
        .puts
        .iter()
        .map(|put| (put.entry, put.source.clone()));
    assert!(puts.eq([(CHANGED, ContentSource::Base(7))]));
}

/// The server checks the base file against the content hash from the scan, which can still match even if the
/// local file grew afterwards.
#[test]
fn a_large_file_from_the_base_that_has_grown_is_sent_as_the_scan_saw_it() {
    let place = Place::new();
    let size = MAX_SMALL_FILE as usize + 1;
    place.write("log", &vec![0; size]);

    let (sender, mut plan, queues) = place.sender(CHANGED, &["log"], false, 1000);
    plan.base = Some(sender.key.clone());
    place.write("log", &vec![0; size + 10]);

    let (_, messages) = send_all(sender, plan, queues);

    let [changes] = changes(messages).try_into().unwrap();
    let source = &changes.puts[0].source;
    assert_eq!(*source, ContentSource::Base(size as u64));
}

/// The server would otherwise copy the content that the scan saw.
#[test]
fn a_large_file_from_the_base_that_has_changed_waits_for_another_scan() {
    let place = Place::new();
    let size = MAX_SMALL_FILE as usize + 2;
    place.write("file", &vec![0; size]);

    let (sender, mut plan, queues) = place.sender(CHANGED, &["file"], false, 1000);
    plan.base = Some(sender.key.clone());
    place.write("file", &vec![1; size - 1]);

    let (sent, messages) = send_all(sender, plan, queues);
    assert_eq!(sent.unwrap().unread, [(path("file"), Unread::Changing)]);
    assert!(messages.is_empty());
}

mod copied_files {
    use super::*;

    /// Moves `old/1` and `old/2` with `size` bytes each to other paths, and returns the paths and removals of
    /// each message.
    fn send_copies(size: u64) -> Vec<(Vec<WirePath>, Vec<Removal>)> {
        let place = Place::new();
        let names = ["b", "c", "d"];
        for name in names {
            place.write(name, &vec![0; size as usize]);
        }

        let (sender, mut plan, queues) = place.sender(CHANGED, &names, false, 1000);
        let sources = [("old/1", true), ("old/2", false), ("old/2", true)];
        for (put, (source, is_last_use)) in plan.puts.iter_mut().zip(sources) {
            let path = path(source);
            put.copied_from = Some(CopySource { path, is_last_use });
        }
        plan.removals = ["old/2", "old/1", "old"].map(remove).to_vec();

        let (_, messages) = send_all(sender, plan, queues);
        let messages = changes(messages).into_iter().map(|one| {
            let copies = one.puts.into_iter().map(|put| put.path);
            (copies.collect(), one.removals)
        });
        messages.collect()
    }

    fn remove(source: &str) -> Removal {
        Removal::Remove(path(source))
    }

    /// Otherwise moving a directory would temporarily need twice its disk space on the server.
    #[test]
    fn delete_their_source_in_the_same_message() {
        let expected = [
            (vec![path("b")], vec![remove("old/1")]),
            (vec![path("c")], vec![]),
            (vec![path("d")], vec![remove("old/2")]),
            (vec![], vec![remove("old")]),
        ];
        assert_eq!(send_copies(MAX_SMALL_FILE + 1), expected);
    }

    /// Otherwise a message could have more paths than fit into the server's reply or its index.
    #[test]
    fn with_long_paths_take_as_many_messages_as_they_need() {
        let place = Place::new();
        let names: Vec<_> = (0..200).map(|number| format!("{number:03}")).collect();
        for name in &names {
            place.write(name, name.as_bytes());
        }

        let paths: Vec<_> = names.iter().map(String::as_str).collect();
        let (sender, mut plan, queues) = place.sender(CHANGED, &paths, false, 1000);
        for put in &mut plan.puts {
            put.copied_from = Some(CopySource {
                path: path(&["directory"; 400].join("/")),
                is_last_use: false,
            });
        }

        let (_, messages) = send_all(sender, plan, queues);
        for changes in changes(messages) {
            let lengths = changes.puts.iter().map(|put| match &put.source {
                ContentSource::Copy { from, .. } => put.path.as_str().len() + from.as_str().len(),
                source => panic!("{source:?}"),
            });
            assert!(lengths.sum::<usize>() <= MAX_PATHS_LENGTH);
        }
    }

    /// The server would otherwise copy the content that the scan saw.
    #[test]
    fn are_sent_when_they_changed_after_the_scan() {
        let place = Place::new();
        place.write("b", b"new");

        let (sender, mut plan, queues) = place.sender(plain_file(b"old"), &["b"], false, 1000);
        plan.scan_started = 0;
        plan.puts[0].copied_from = Some(CopySource {
            path: path("old"),
            is_last_use: true,
        });

        let (_, messages) = send_all(sender, plan, queues);
        let [changes] = changes(messages).try_into().unwrap();
        assert_eq!(changes.removals, [remove("old")]);
        assert_eq!(changes.puts[0].source, ContentSource::Sent(3));
        assert_eq!(changes.puts[0].entry, plain_file(b"new"));
    }

    #[test]
    fn share_a_message_if_they_are_small() {
        let removals = ["old/2", "old/1"].map(remove).to_vec();
        let copies = ["b", "c", "d"].map(path).to_vec();
        let expected = [(copies, removals), (vec![], vec![remove("old")])];
        assert_eq!(send_copies(10), expected);
    }
}
