use super::*;
use crate::sync::id::Id;
use crate::test_directory::TestDirectory;

/// A synced directory, and the messages that were sent from it.
struct Place {
    directory: TestDirectory,
    refused: Arc<AtomicU64>,
}

impl Place {
    fn new() -> Self {
        let directory = TestDirectory::new();
        fs::create_dir(directory.path().join("my-project")).unwrap();
        Self {
            directory,
            refused: Arc::default(),
        }
    }

    fn root(&self) -> PathBuf {
        self.directory.path().join("my-project")
    }

    fn write(&self, path: &str, content: &[u8]) {
        fs::write(self.root().join(path), content).unwrap();
    }

    /// Sends files of which the scan has seen another content. The server has all of them. `change`
    /// happens after the scan.
    fn send(
        &self,
        files: &[&str],
        change: impl FnOnce(),
    ) -> (Result<Sent, Interrupted>, Vec<Outgoing>) {
        let (queue, mut outgoing) = mpsc::channel(1000);
        let key = SyncKey {
            name: "my-project".to_owned().try_into().unwrap(),
            id: Id::random(),
        };
        let directory = LocalDirectory::find(&self.root()).unwrap();
        let sender = Sender::new(directory, key, queue, Arc::clone(&self.refused));
        change();
        let puts = files.iter().map(|file| PlannedPut {
            path: path(file),
            entry: Entry::file(ContentId::of(b"as in the scan")),
            replaces_file: true,
        });
        let plan = Plan {
            puts: puts.collect(),
            ..Plan::default()
        };
        let sent = sender.send(plan);
        let messages = std::iter::from_fn(|| outgoing.try_recv().ok());
        (sent, messages.collect())
    }
}

fn path(path: &str) -> WirePath {
    path.to_owned().try_into().unwrap()
}

/// Returns the changes in the messages.
fn changes(messages: Vec<Outgoing>) -> Vec<Changes> {
    let changes = messages.into_iter().map(|one| match one.request {
        Request::Apply { changes, .. } => changes,
        request => panic!("{request:?}"),
    });
    changes.collect()
}

/// The server would otherwise refuse the file, or have a content that it does not know.
#[test]
fn a_file_that_changed_after_the_scan_is_sent_as_it_is_now() {
    let place = Place::new();
    place.write("file", b"now");
    let (sent, messages) = place.send(&["file"], || {});
    let now = Entry::file(ContentId::of(b"now"));
    assert_eq!(sent.unwrap().newer, [(path("file"), now)]);
    let [changes] = changes(messages).try_into().unwrap();
    assert_eq!(changes.puts[0].entry, now);
    assert_eq!(changes.contents.decompress().unwrap(), b"now");
}

#[test]
fn a_file_that_is_gone_is_removed() {
    let place = Place::new();
    place.write("b", b"");
    let (sent, messages) = place.send(&["a", "b"], || {});
    assert_eq!(sent.unwrap().gone, [path("a")]);
    let [first, last] = changes(messages).try_into().unwrap();
    assert_eq!(first.puts.len(), 1);
    assert_eq!(last.removals, [Removal::Remove(path("a"))]);
}

/// An unmounted drive looks like this.
#[test]
fn nothing_is_removed_when_the_whole_directory_is_gone() {
    let place = Place::new();
    let (sent, messages) = place.send(&["a"], || fs::remove_dir(place.root()).unwrap());
    assert_eq!(sent.unwrap_err(), Interrupted::RootMissing);
    assert!(messages.is_empty());
}

/// Its old content was there all the time, so the server must not lose it.
#[test]
fn a_file_with_something_else_in_its_place_is_not_removed() {
    let place = Place::new();
    fs::create_dir(place.root().join("a")).unwrap();
    let (sent, messages) = place.send(&["a"], || {});
    assert_eq!(sent.unwrap().unread, [(path("a"), Unread::Changing)]);
    assert!(messages.is_empty());
}

#[cfg(unix)]
#[test]
fn a_link_in_the_place_of_a_file_is_not_followed() {
    let place = Place::new();
    fs::write(place.directory.path().join("secret"), "secret").unwrap();
    std::os::unix::fs::symlink("../secret", place.root().join("a")).unwrap();
    let (sent, messages) = place.send(&["a"], || {});
    assert_eq!(sent.unwrap().unread, [(path("a"), Unread::Changing)]);
    assert!(messages.is_empty());
}

mod large_file {
    use super::*;

    const SIZE: usize = 2 * MAX_CONTENT_LENGTH + 7;

    #[test]
    fn is_sent_in_parts_until_its_end() {
        let place = Place::new();
        let content: Vec<_> = (0..SIZE).map(|number| number as u8).collect();
        place.write("a", &content);
        let (sent, messages) = place.send(&["a"], || {});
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
                    assert_eq!(entry, Entry::file(ContentId::of(&content)));
                }
                request => panic!("{request:?}"),
            }
        }
        assert!(received == content);
        let part = Step::FilePart;
        assert_eq!(steps, [Step::StartFile(1), part, part, part, Step::Change]);
    }

    /// The whole file would otherwise cross the line for nothing.
    #[test]
    fn stops_when_the_server_has_refused_it() {
        let place = Place::new();
        place.write("a", &vec![0; SIZE]);
        place.refused.store(1, Ordering::Relaxed);
        let (_, messages) = place.send(&["a"], || {});
        assert_eq!(messages.len(), 1);
        assert_eq!(messages[0].step, Step::StartFile(1));
    }
}
