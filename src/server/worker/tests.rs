use tokio::time::{Instant, timeout};

use super::*;
use crate::{
    protocol::{
        change::{Changes, ContentSource, FailureReason, Put},
        content::Compressed,
        message::{MAX_ALL_UNANSWERED, MAX_UNANSWERED},
    },
    server::{
        index::{Record, Unplaced},
        open_root,
        tests::relays,
    },
    sync::{
        id::Id,
        index::{ContentId, Entry, Index},
    },
    test_directory::TestDirectory,
};

mod base;
mod copy;

impl Worker {
    fn answer(&mut self, request: Request, send: &dyn Fn(Reply) -> bool) -> Reply {
        self.answer_all(vec![request], send).pop().unwrap()
    }
}

/// Opens a temporary data root for worker tests.
async fn root() -> (Arc<OpenRoot>, TestDirectory) {
    let directory = TestDirectory::new();
    let root = open_root(
        directory.path(),
        Id::random(),
        &relays(),
        &mpsc::channel(1).0,
    )
    .await
    .unwrap();
    (Arc::new(root), directory)
}

fn key() -> SyncKey {
    named("my-project")
}

fn named(name: &str) -> SyncKey {
    SyncKey {
        name: name.to_owned().try_into().unwrap(),
        id: Id::random(),
    }
}

/// Builds a `CompareIndex` request against an empty index with `FileCheck::None`.
fn compare(key: &SyncKey) -> Request {
    Request::CompareIndex {
        key: key.clone(),
        digest: Digest::of(&Index::new()),
        check: FileCheck::None,
    }
}

fn frame(request_id: u64, message: Request) -> Frame<Request> {
    Frame {
        request_id,
        message,
    }
}

/// Returns 200 KiB of incompressible random bytes wrapped as [`Compressed`].
fn content() -> Compressed {
    let mut content = vec![0; 200 * 1024];
    getrandom::fill(&mut content).unwrap();
    Compressed::new(&content)
}

#[tokio::test]
async fn a_client_cannot_send_without_end_to_many_syncs() {
    let (root, _directory) = root().await;
    let (replies, _received) = mpsc::channel(1);
    let mut workers = Workers::new(root, replies);

    let content = content();
    let numbered_request = |id: u64| {
        let key = named(&format!("sync-{}", id % 100));
        let content = content.clone();
        (key.name.clone(), Request::FileData { key, content })
    };

    let count = (MAX_ALL_UNANSWERED / numbered_request(0).1.weight()) as u64;
    for id in 0..count {
        let (name, request) = numbered_request(id);
        workers.send(&name, frame(id, request)).unwrap();
    }

    let (name, request) = numbered_request(count);
    let refused = workers.send(&name, frame(count, request));
    assert!(matches!(refused, Err(ServeError::TooMuchUnanswered)));
}

/// Without a limit, a client could fill the memory while a slow disk holds up the worker.
#[tokio::test]
async fn a_client_cannot_send_without_end() {
    let (root, _directory) = root().await;
    let (replies, _received) = mpsc::channel(1);
    let mut workers = Workers::new(root, replies);

    let key = key();
    let request = Request::FileData {
        key: key.clone(),
        content: content(),
    };
    let count = MAX_UNANSWERED / request.weight();

    // The spawned worker does not run until this task yields, so all requests remain unanswered.
    for id in 0..count {
        workers
            .send(&key.name, frame(id as u64, request.clone()))
            .unwrap();
    }

    let refused = workers.send(&key.name, frame(0, request));
    assert!(matches!(refused, Err(ServeError::TooMuchUnanswered)));
}

#[tokio::test]
async fn an_answered_request_makes_room_for_another() {
    let (root, _directory) = root().await;
    let (replies, mut received) = mpsc::channel(1);

    let key = key();
    root.records
        .create(&root.client, &key, None)
        .unwrap()
        .unwrap();

    let mut workers = Workers::new(root, replies);
    for id in 0..3 {
        workers.send(&key.name, frame(id, compare(&key))).unwrap();
        assert_eq!(received.recv().await.unwrap().request_id, id);

        let queue = &workers.shared.queues.lock().unwrap()[&key.name];
        assert_eq!(queue.unanswered.load(Ordering::Relaxed), 0);
        assert_eq!(workers.shared.unanswered.load(Ordering::Relaxed), 0);
    }
}

mod joined_requests {
    use super::*;

    /// Returns a request that sends a file with `content`, whose hash the client announces as that of
    /// `announced`.
    fn send(key: &SyncKey, path: &str, content: &str, announced: &str) -> Request {
        let put = Put {
            path: path.to_owned().try_into().unwrap(),
            entry: Entry::file(ContentId::of(announced.as_bytes())),
            source: ContentSource::Sent(content.len() as u32),
        };
        apply(key, put, content)
    }

    fn send_directory(key: &SyncKey, path: &str) -> Request {
        let put = Put {
            path: path.to_owned().try_into().unwrap(),
            entry: Entry::Directory,
            source: ContentSource::Sent(0),
        };
        apply(key, put, "")
    }

    fn apply(key: &SyncKey, put: Put, content: &str) -> Request {
        Request::Apply {
            key: key.clone(),
            base: None,
            changes: Changes {
                removals: Vec::new(),
                puts: vec![put],
                contents: Compressed::new(content.as_bytes()),
            },
        }
    }

    /// Returns the reply to each of `requests`, which all wait when the worker starts.
    async fn replies(root: &Arc<OpenRoot>, key: &SyncKey, requests: Vec<Request>) -> Vec<Reply> {
        let (replies, mut received) = mpsc::channel(8);
        let mut workers = Workers::new(Arc::clone(root), replies);
        let count = requests.len();
        // The worker does not run until this task yields.
        for (id, request) in requests.into_iter().enumerate() {
            workers.send(&key.name, frame(id as u64, request)).unwrap();
        }

        let mut answers = Vec::new();
        while answers.len() < count {
            let reply = received.recv().await.unwrap();
            assert_eq!(reply.request_id, answers.len() as u64);
            if !matches!(reply.message, Reply::IndexPart(_)) {
                answers.push(reply.message);
            }
        }
        assert_eq!(workers.shared.unanswered.load(Ordering::Relaxed), 0);
        answers
    }

    /// Returns the paths that failed, or `None` if the request did not change files.
    fn failed(reply: &Reply) -> Option<Vec<&str>> {
        match reply {
            Reply::Changed { failed, .. } => {
                Some(failed.iter().map(|one| one.path.as_str()).collect())
            }
            _ => None,
        }
    }

    async fn with_sync() -> (Arc<OpenRoot>, TestDirectory, SyncKey) {
        let (root, directory) = root().await;
        let key = key();
        root.records
            .create(&root.client, &key, None)
            .unwrap()
            .unwrap();
        (root, directory, key)
    }

    #[tokio::test]
    async fn get_a_reply_each_about_their_own_files() {
        let (root, directory, key) = with_sync().await;
        let requests = vec![
            send(&key, "a", "one", "one"),
            send(&key, "b", "damaged", "two"),
            send(&key, "c", "three", "three"),
            compare(&key),
            send(&key, "d", "four", "four"),
        ];

        let replies = replies(&root, &key, requests).await;
        let failed: Vec<_> = replies.iter().map(failed).collect();
        let expected = [
            Some(vec![]),
            Some(vec!["b"]),
            Some(vec![]),
            None,
            Some(vec![]),
        ];
        assert_eq!(failed, expected);

        for (name, content) in [("a", "one"), ("c", "three"), ("d", "four")] {
            let file = directory.path().join("my-project").join(name);
            assert_eq!(std::fs::read_to_string(file).unwrap(), content);
        }
    }

    /// The client sends the small files around a large one without waiting, and large files get into place only
    /// at the end of their group.
    #[tokio::test]
    async fn can_come_before_and_after_requests_for_large_files() {
        let (root, directory, key) = with_sync().await;
        let large = |number, path: &str, announced: &str| {
            let start = Request::StartFile {
                key: key.clone(),
                number,
                path: path.to_owned().try_into().unwrap(),
                size: 5,
                block_length: 8192,
                copies: Vec::new(),
            };
            let data = Request::FileData {
                key: key.clone(),
                content: Compressed::new(b"large"),
            };
            let end = Request::EndFile {
                key: key.clone(),
                entry: Entry::file(ContentId::of(announced.as_bytes())),
            };
            [start, data, end]
        };
        let place = Request::PlaceFiles {
            key: key.clone(),
            first: 2,
        };

        let requests = [
            &large(1, "left-over", "large")[..],
            &[send_directory(&key, "a"), send(&key, "a/b", "one", "one")],
            &large(2, "a/c", "large"),
            &[
                send(&key, "d", "damaged", "two"),
                send(&key, "e", "three", "three"),
            ],
            &large(3, "f", "other"),
            &[
                send(&key, "g", "four", "four"),
                place,
                send(&key, "h", "five", "five"),
            ],
        ];
        let replies = replies(&root, &key, requests.concat()).await;
        let failed = replies.iter().filter_map(failed).flatten();
        assert_eq!(failed.collect::<Vec<_>>(), ["d", "f"]);

        let synced = directory.path().join("my-project");
        let read = |name: &str| std::fs::read_to_string(synced.join(name)).ok();
        let contents = ["a/b", "a/c", "d", "e", "f", "g", "h"].map(read);
        let expected = [
            Some("one"),
            Some("large"),
            None,
            Some("three"),
            None,
            Some("four"),
            Some("five"),
        ];
        assert_eq!(contents, expected.map(|content| content.map(str::to_owned)));
        // `PlaceFiles` does not name this one.
        assert!(!synced.join("left-over").exists());
    }

    #[tokio::test]
    async fn name_an_edit_on_the_server_that_they_undid() {
        let (root, directory, key) = with_sync().await;
        let mut worker = Worker::new(root);
        let mut send_all = |content| {
            let requests = ["a", "b"].map(|path| send(&key, path, content, content));
            worker.answer_all(requests.to_vec(), &|_| true)
        };

        send_all("one");
        std::fs::write(directory.path().join("my-project/b"), "someone's").unwrap();
        let replies = send_all("two");
        let overwritten = replies.iter().map(|reply| match reply {
            Reply::Changed { overwritten, .. } => {
                overwritten.iter().map(WirePath::as_str).collect()
            }
            reply => panic!("{reply:?}"),
        });
        assert_eq!(overwritten.collect::<Vec<Vec<_>>>(), [vec![], vec!["b"]]);
    }

    /// The disk can also be full when the index has to lose a file that did not get into its place.
    #[cfg(has_server)]
    #[tokio::test]
    async fn name_an_edit_that_they_undid_although_the_index_cannot_be_corrected() {
        use std::path::Path;

        use crate::test_moments;

        const NAME: &str = "index-not-corrected";

        let (root, directory) = root().await;
        let key = named(NAME);
        root.records
            .create(&root.client, &key, None)
            .unwrap()
            .unwrap();
        let mut worker = Worker::new(root);
        worker.answer(send(&key, "edited", "old", "old"), &|_| true);
        let synced = directory.path().join(NAME);
        std::fs::write(synced.join("edited"), "edited on the server").unwrap();

        let index = format!("indexes/{}.redb", key.id.as_str());
        let fill_disk = {
            let (index, other) = (index.clone(), synced.join("other"));
            move |moment| {
                // The index has the new files by now.
                if moment == Moment::Between && !other.exists() {
                    std::fs::write(&other, "someone's").unwrap();
                    let disk_full = rustix::io::Errno::NOSPC.raw_os_error();
                    test_moments::fail_access(&index, Some(disk_full));
                }
            }
        };
        test_moments::set(Path::new(NAME), Some(Arc::new(fill_disk)));
        let requests = ["edited", "other"].map(|path| send(&key, path, "new", "new"));
        let replies = worker.answer_all(requests.to_vec(), &|_| true);
        test_moments::set(Path::new(NAME), None);
        test_moments::fail_access(&index, None);

        let restored = Reply::Changed {
            failed: Vec::new(),
            overwritten: vec!["edited".to_owned().try_into().unwrap()],
        };
        assert_eq!(replies[0], restored);
        assert!(matches!(&replies[1], Reply::Changed { failed, .. } if failed.len() == 1));

        let sync = worker.open(&key).unwrap();
        let other = "other".to_owned().try_into().unwrap();
        assert_eq!(sync.index.get(&other).unwrap(), None);
    }

    /// Otherwise the client would count the later requests as progress and try again without end.
    #[tokio::test]
    async fn have_all_failed_in_a_directory_that_another_request_could_not_create() {
        let (root, directory, key) = with_sync().await;
        std::fs::write(directory.path().join("my-project/a"), "someone's").unwrap();

        let requests = vec![
            send_directory(&key, "a"),
            send(&key, "a/b", "one", "one"),
            send(&key, "a/c", "two", "two"),
            send(&key, "d", "three", "three"),
        ];
        let replies = replies(&root, &key, requests).await;
        let failed: Vec<_> = replies.iter().map(|reply| failed(reply).unwrap()).collect();
        assert_eq!(failed, [vec!["a"], vec!["a"], vec!["a"], vec![]]);
    }

    #[tokio::test]
    async fn have_all_failed_if_the_step_fails() {
        let (root, _directory, key) = with_sync().await;
        root.records.delete(&key).unwrap();

        let requests = ["a", "b", "c"]
            .map(|path| send(&key, path, "", ""))
            .to_vec();
        let replies = replies(&root, &key, requests).await;
        assert!(!matches!(replies[0], Reply::Changed { .. }));
        assert!(replies.iter().all(|reply| *reply == replies[0]));
    }
}

/// The client can repeat a deletion whose answer was lost, after it has created the next sync.
#[tokio::test]
async fn a_deletion_of_an_older_sync_leaves_a_file_on_its_way_alone() {
    let (root, _directory) = root().await;
    let key = key();
    root.records
        .create(&root.client, &key, None)
        .unwrap()
        .unwrap();

    let mut worker = Worker::new(root);
    let mut answer = |request| worker.answer(request, &|_| true);

    let content = b"content";
    let start = Request::StartFile {
        key: key.clone(),
        number: 1,
        path: "file".to_owned().try_into().unwrap(),
        size: content.len() as u64,
        block_length: 8192,
        copies: Vec::new(),
    };
    let changed = Reply::Changed {
        failed: Vec::new(),
        overwritten: Vec::new(),
    };
    assert_eq!(answer(start), changed);

    let older = SyncKey {
        id: Id::random(),
        ..key.clone()
    };
    let deleted = Reply::SyncDeleted {
        had_directory: false,
    };
    assert_eq!(answer(Request::DeleteSync(older)), deleted);

    let data = Request::FileData {
        key,
        content: Compressed::new(content),
    };
    assert_eq!(answer(data), changed);
}

/// In-progress large files hold all open-sync slots needed by waiting syncs, so `GiveUpFiles` must bypass the
/// unanswered-request limit to unblock them.
#[tokio::test]
async fn files_can_be_given_up_when_waiting_syncs_have_taken_all_room() {
    let (root, _directory) = root().await;
    let keys: Vec<_> = (0..MAX_OPEN_SYNCS + 9)
        .map(|number| named(&format!("sync-{number}")))
        .collect();
    for key in &keys {
        root.records
            .create(&root.client, key, None)
            .unwrap()
            .unwrap();
    }

    let (replies, mut received) = mpsc::channel(1000);
    let mut workers = Workers::new(root, replies);

    let (open, waiting) = keys.split_at(MAX_OPEN_SYNCS);
    for (number, key) in open.iter().enumerate() {
        let start = Request::StartFile {
            key: key.clone(),
            number: number as u64,
            path: "file".to_owned().try_into().unwrap(),
            size: 3,
            block_length: 8192,
            copies: Vec::new(),
        };

        workers.send(&key.name, frame(0, start)).unwrap();
        received.recv().await.unwrap();
    }

    // Fill the unanswered-request budget as full as a compliant client can.
    let mut left = MAX_ALL_UNANSWERED;
    for key in waiting {
        let mut left_for_sync = MAX_UNANSWERED;
        for content in [content(), Compressed::new(b"")] {
            let request = Request::FileData {
                key: key.clone(),
                content,
            };

            while request.weight() <= left.min(left_for_sync) {
                left -= request.weight();
                left_for_sync -= request.weight();
                workers.send(&key.name, frame(1, request.clone())).unwrap();
            }
        }
    }
    assert!(left < 2048, "{left}");

    for (number, key) in open.iter().enumerate() {
        let give_up = Request::GiveUpFiles {
            key: key.clone(),
            number: number as u64,
        };
        workers.send(&key.name, frame(2, give_up)).unwrap();
    }

    let answered = async { while received.recv().await.unwrap().request_id != 1 {} };
    timeout(Duration::from_secs(20), answered).await.unwrap();
}

mod life {
    use super::*;

    /// Creates `count` syncs directly in a temporary data root and returns a [`Workers`] pool.
    async fn with_syncs(count: usize) -> (Workers, Vec<SyncKey>, Received, TestDirectory) {
        let (root, directory) = root().await;
        let keys: Vec<_> = (0..count)
            .map(|number| named(&format!("sync-{number}")))
            .collect();
        for key in &keys {
            root.records
                .create(&root.client, key, None)
                .unwrap()
                .unwrap();
        }

        let (replies, received) = mpsc::channel(4);
        (Workers::new(root, replies), keys, received, directory)
    }

    type Received = mpsc::Receiver<Frame<Reply>>;

    fn count_queues(workers: &Workers) -> usize {
        workers.shared.queues.lock().unwrap().len()
    }

    /// Otherwise a client could exhaust memory by sending requests for arbitrary nonexistent sync names.
    #[tokio::test(start_paused = true)]
    async fn ends_at_once_without_an_open_sync() {
        let (mut workers, keys, mut received, _directory) = with_syncs(1).await;
        let unknown = key();
        for (key, request) in [
            (&unknown, compare(&unknown)),
            (&keys[0], Request::DeleteSync(keys[0].clone())),
        ] {
            workers.send(&key.name, frame(0, request)).unwrap();
            received.recv().await.unwrap();

            let started = Instant::now();
            workers.ended().await.unwrap().unwrap();
            assert!(started.elapsed() < IDLE_LIMIT);
            assert_eq!(count_queues(&workers), 0);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn ends_some_time_after_the_last_request() {
        let (mut workers, keys, mut received, _directory) = with_syncs(1).await;

        workers
            .send(&keys[0].name, frame(0, compare(&keys[0])))
            .unwrap();
        received.recv().await.unwrap();

        let started = Instant::now();
        workers.ended().await.unwrap().unwrap();
        assert_eq!(started.elapsed().as_secs(), IDLE_LIMIT.as_secs());
        assert_eq!(count_queues(&workers), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn ends_early_when_other_syncs_need_the_place() {
        let (mut workers, keys, mut received, _directory) = with_syncs(MAX_OPEN_SYNCS + 8).await;
        let started = Instant::now();
        for key in &keys {
            workers.send(&key.name, frame(0, compare(key))).unwrap();
            assert_eq!(received.recv().await.unwrap().message, Reply::IndexEqual);
        }

        assert!(started.elapsed() < IDLE_LIMIT);
    }

    #[tokio::test(start_paused = true)]
    async fn goes_on_while_a_file_is_on_its_way() {
        let (mut workers, keys, mut received, _directory) = with_syncs(MAX_OPEN_SYNCS + 8).await;

        let start = Request::StartFile {
            key: keys[0].clone(),
            number: 1,
            path: "file".to_owned().try_into().unwrap(),
            size: 3,
            block_length: 8192,
            copies: Vec::new(),
        };
        workers.send(&keys[0].name, frame(0, start)).unwrap();
        received.recv().await.unwrap();

        for key in &keys[1..] {
            workers.send(&key.name, frame(0, compare(key))).unwrap();
            received.recv().await.unwrap();
        }

        let data = Request::FileData {
            key: keys[0].clone(),
            content: Compressed::new(b"new"),
        };
        workers.send(&keys[0].name, frame(0, data)).unwrap();
        let answer = received.recv().await.unwrap().message;
        assert_eq!(
            answer,
            Reply::Changed {
                failed: Vec::new(),
                overwritten: Vec::new()
            }
        );
    }

    /// Large transfers on other syncs can delay the next part of this file on a slow connection.
    #[tokio::test(start_paused = true)]
    async fn goes_on_however_long_the_next_part_of_a_file_takes() {
        let (mut workers, keys, mut received, _directory) = with_syncs(1).await;

        let start = Request::StartFile {
            key: keys[0].clone(),
            number: 1,
            path: "file".to_owned().try_into().unwrap(),
            size: 3,
            block_length: 8192,
            copies: Vec::new(),
        };
        let data = Request::FileData {
            key: keys[0].clone(),
            content: Compressed::new(b"new"),
        };

        for request in [start, data] {
            workers.send(&keys[0].name, frame(0, request)).unwrap();
            let answer = received.recv().await.unwrap().message;
            assert!(matches!(answer, Reply::Changed { .. }), "{answer:?}");
            sleep(5 * IDLE_LIMIT).await;
        }
    }

    /// The client can have sent the rest of the file before learning that `StartFile` was refused.
    #[tokio::test(start_paused = true)]
    async fn goes_on_while_the_rest_of_a_refused_file_is_on_its_way() {
        let (mut workers, keys, mut received, directory) = with_syncs(MAX_OPEN_SYNCS + 8).await;
        std::fs::write(directory.path().join("sync-0/file"), "someone's").unwrap();

        let start = Request::StartFile {
            key: keys[0].clone(),
            number: 1,
            path: "file".to_owned().try_into().unwrap(),
            size: 3,
            block_length: 8192,
            copies: Vec::new(),
        };
        workers.send(&keys[0].name, frame(0, start)).unwrap();
        let refused = received.recv().await.unwrap().message;
        assert!(matches!(refused, Reply::Changed { failed, .. } if failed.len() == 1));

        for key in &keys[1..] {
            workers.send(&key.name, frame(0, compare(key))).unwrap();
            received.recv().await.unwrap();
        }

        let rest = Request::FileData {
            key: keys[0].clone(),
            content: Compressed::new(b"new"),
        };
        workers.send(&keys[0].name, frame(0, rest)).unwrap();
        let answer = received.recv().await.unwrap().message;
        let taken = Reply::Changed {
            failed: Vec::new(),
            overwritten: Vec::new(),
        };
        assert_eq!(answer, taken);
    }

    /// A worker for a nonexistent sync exits once its queue empties. Varying the yield count lets new
    /// requests arrive while the worker is exiting.
    #[tokio::test]
    async fn never_loses_a_request_while_it_ends() {
        let (mut workers, _, mut received, _directory) = with_syncs(0).await;
        let key = key();
        for round in 0..1000 {
            let ids = [2 * round, 2 * round + 1];
            for id in ids {
                workers.send(&key.name, frame(id, compare(&key))).unwrap();
            }

            for id in ids {
                let answer = timeout(Duration::from_secs(10), received.recv())
                    .await
                    .expect("the request got lost")
                    .unwrap();
                assert_eq!(answer.request_id, id);
            }

            for _ in 0..round % 50 {
                tokio::task::yield_now().await;
            }
        }
    }
}

/// The client times out a request if it receives no progress replies.
#[tokio::test(start_paused = true)]
async fn a_client_hears_of_a_long_request_only_while_it_gets_further() {
    let (root, _directory) = root().await;
    let (replies, mut received) = mpsc::channel(10);
    let workers = Workers::new(root, replies);

    let run = Run {
        name: key().name,
        shared: Arc::clone(&workers.shared),
        requests: mpsc::unbounded_channel().1,
        unanswered: Arc::default(),
    };

    let work = sleep(6 * WORKING_INTERVAL - Duration::from_secs(1));
    let mut steps = [true, false, true, false, false].into_iter();
    run.report(7, work, || steps.next().unwrap()).await;

    for _ in 0..2 {
        let reply = received.try_recv().unwrap();
        assert_eq!((reply.request_id, reply.message), (7, Reply::Working));
    }
    assert!(received.is_empty());
}

/// Each of the open syncs can work on one large file for minutes.
#[tokio::test(start_paused = true)]
async fn a_client_whose_sync_waits_for_a_place_hears_of_the_progress_of_the_others() {
    let (root, _directory) = root().await;
    let (replies, mut received) = mpsc::channel(100);
    let workers = Workers::new(Arc::clone(&root), replies);

    let run = |requests| Run {
        name: key().name,
        shared: Arc::clone(&workers.shared),
        requests,
        unanswered: Arc::default(),
    };

    let _open = workers
        .shared
        .may_open
        .acquire_many(MAX_OPEN_SYNCS as u32)
        .await;

    let (waiting, requests) = mpsc::unbounded_channel();
    let _waiting = tokio::spawn(run(requests).work(Worker::new(root)));

    // Advance the progress counter before this sync starts waiting, so it does not count as progress during
    // the wait.
    workers
        .shared
        .progress_count
        .fetch_add(3, Ordering::Relaxed);

    waiting.send(frame(7, compare(&key()))).unwrap();
    sleep(3 * WORKING_INTERVAL).await;
    assert!(received.is_empty());

    let busy = run(mpsc::unbounded_channel().1);
    let steps = Arc::<Steps>::default();
    let work = async {
        for _ in 0..60 {
            steps.add();
            sleep(Duration::from_secs(1)).await;
        }
    };

    busy.report(1, work, busy.follow(Arc::clone(&steps))).await;

    let heard = std::iter::from_fn(|| received.try_recv().ok())
        .filter(|reply| reply.request_id == 7)
        .count();
    assert!(heard >= 4, "{heard}");

    // Sending `Reply::Working` for the waiting sync must not itself count as progress.
    sleep(2 * WORKING_INTERVAL).await;
    while received.try_recv().is_ok() {}
    sleep(3 * WORKING_INTERVAL).await;
    assert!(received.is_empty());
}

/// Pipelined requests for the same sync must still execute in send order.
#[tokio::test]
async fn requests_about_one_sync_run_in_their_order() {
    let (root, directory) = root().await;
    let (replies, mut received) = mpsc::channel(1);
    let mut workers = Workers::new(root, replies);

    let key = key();
    let empty = Request::Apply {
        key: key.clone(),
        base: None,
        changes: Changes {
            removals: Vec::new(),
            puts: Vec::new(),
            contents: Compressed::new(b""),
        },
    };

    let requests = [
        Request::CreateSync(key.clone()),
        empty.clone(),
        Request::DeleteSync(key.clone()),
        empty,
        Request::CreateSync(key.clone()),
    ];
    for request in requests {
        workers.send(&key.name, frame(0, request)).unwrap();
    }

    let mut answers = Vec::new();
    for _ in 0..5 {
        answers.push(received.recv().await.unwrap().message);
    }

    let had_directory = true;
    assert_eq!(answers[0], Reply::SyncCreated(Vec::new()));
    assert_eq!(
        answers[1],
        Reply::Changed {
            failed: Vec::new(),
            overwritten: Vec::new()
        }
    );
    assert_eq!(answers[2], Reply::SyncDeleted { had_directory });
    assert!(matches!(answers[3], Reply::Failed(_)), "{answers:?}");
    assert_eq!(answers[4], Reply::SyncCreated(Vec::new()));
    assert!(directory.path().join("my-project").is_dir());
}

/// A failed commit can still have reached the disk.
#[tokio::test]
async fn after_an_error_a_file_without_its_place_has_no_record() {
    let (root, directory) = root().await;
    let key = key();
    root.records
        .create(&root.client, &key, None)
        .unwrap()
        .unwrap();

    let path: WirePath = "file".to_owned().try_into().unwrap();
    let entry = Entry::file(ContentId::of(b"new"));

    let mut worker = Worker::new(Arc::clone(&root));
    let open = worker.open(&key).unwrap();
    let unplaced = Unplaced {
        staged: open.staging.add(&entry, b"new").unwrap().name,
        path: path.clone(),
        previous: None,
    };

    open.index
        .change(|entries| {
            entries.set(&path, Some(&Record::unread(entry)))?;
            entries.set_unplaced(&[unplaced])
        })
        .unwrap();

    worker.close();
    let staging = directory
        .path()
        .join(".yonder/staging")
        .join(key.id.as_str());
    assert_eq!(std::fs::read_dir(staging).unwrap().count(), 0);

    let index = root.records.open_sync(&key).unwrap().index;
    assert_eq!(index.get(&path).unwrap(), None);
}

/// The disk can be full once the file is in its place. Windows reports no change time, so the server saves
/// no metadata after the move there.
#[cfg(has_server)]
#[tokio::test]
async fn a_restored_large_file_is_reported_although_its_metadata_cannot_be_saved() {
    use std::path::Path;

    use crate::{
        sync::blocks::{MIN_COMPARED, tests::noise},
        test_moments,
    };

    const NAME: &str = "metadata-not-saved";

    let (root, directory) = root().await;
    let key = named(NAME);
    root.records
        .create(&root.client, &key, None)
        .unwrap()
        .unwrap();

    let path: WirePath = "file".to_owned().try_into().unwrap();
    let old = Record::unread(Entry::file(ContentId::of(b"old")));
    let sync = root.records.open_sync(&key).unwrap();
    sync.index.set_all(&[(path.clone(), Some(old))]).unwrap();
    drop(sync);

    let file = directory.path().join(NAME).join("file");
    std::fs::write(&file, "edited on the server").unwrap();

    // The server saves the metadata only of a file that takes long to read again.
    let new = &noise(1, MIN_COMPARED as usize);
    let mut worker = Worker::new(root);
    let mut answer = |request| worker.answer(request, &|_| true);
    answer(Request::StartFile {
        key: key.clone(),
        number: 1,
        path: path.clone(),
        size: new.len() as u64,
        block_length: 8192,
        copies: Vec::new(),
    });
    answer(Request::FileData {
        key: key.clone(),
        content: Compressed::new(new),
    });

    answer(Request::EndFile {
        key: key.clone(),
        entry: Entry::file(ContentId::of(new)),
    });

    // The server trusts the metadata only if the clock has moved on since the last write.
    std::thread::sleep(Duration::from_millis(20));

    let index = format!("indexes/{}.redb", key.id.as_str());
    let fill_disk = {
        let index = index.clone();
        move |moment| {
            // The index has the new file by now.
            if moment == Moment::Between {
                let disk_full = rustix::io::Errno::NOSPC.raw_os_error();
                test_moments::fail_access(&index, Some(disk_full));
            }
        }
    };
    test_moments::set(Path::new(NAME), Some(Arc::new(fill_disk)));
    let placed = answer(Request::PlaceFiles { key, first: 1 });
    test_moments::set(Path::new(NAME), None);
    worker.save_confirmed();
    test_moments::fail_access(&index, None);

    let restored = Reply::Changed {
        failed: Vec::new(),
        overwritten: vec![path],
    };
    assert_eq!(placed, restored);
    assert_eq!(&std::fs::read(file).unwrap(), new);
    // The database refuses every further use after such an error.
    assert!(worker.open.is_none());
}

/// A client that connects again waits only for the lock, and nobody else can open the index before it is
/// closed.
#[tokio::test]
async fn an_index_is_closed_before_the_data_root_is_free() {
    let directory = tempfile::tempdir().unwrap();
    let client = Id::random();
    let key = key();

    for _ in 0..20 {
        let root = open_root(
            directory.path(),
            client.clone(),
            &relays(),
            &mpsc::channel(1).0,
        )
        .await
        .unwrap();
        root.records.create(&client, &key, None).unwrap().unwrap();

        let mut worker = Worker::new(Arc::new(root));
        assert_eq!(worker.answer(compare(&key), &|_| true), Reply::IndexEqual);

        drop(worker);
        let lock = std::fs::File::open(directory.path().join(".yonder/lock")).unwrap();
        while lock.try_lock().is_err() {}

        let private = directory.path().join(".yonder/indexes");
        for index in std::fs::read_dir(private).unwrap() {
            redb::Database::open(index.unwrap().path()).unwrap();
        }

        drop(lock);
    }
}

/// Otherwise the server would keep updating the moved or unlinked index file rather than noticing it is gone.
#[cfg(unix)]
#[tokio::test]
async fn an_index_that_someone_moves_or_replaces_is_lost_at_once() {
    let (root, directory) = root().await;
    let key = key();
    root.records
        .create(&root.client, &key, None)
        .unwrap()
        .unwrap();

    let mut worker = Worker::new(root);
    let compare = compare(&key);
    let index = directory
        .path()
        .join(format!(".yonder/indexes/{}.redb", key.id.as_str()));
    let moved = directory.path().join("moved");

    assert_eq!(worker.answer(compare.clone(), &|_| true), Reply::IndexEqual);

    std::fs::rename(&index, &moved).unwrap();
    let answer = worker.answer(compare.clone(), &|_| true);
    assert!(matches!(answer, Reply::IndexLost(_)), "{answer:?}");

    std::fs::rename(moved, &index).unwrap();
    assert_eq!(worker.answer(compare.clone(), &|_| true), Reply::IndexEqual);

    // Only Unix server builds check whether the index file was replaced by another inode.
    #[cfg(has_server)]
    {
        let other = directory.path().join("other");
        std::fs::write(&other, "").unwrap();
        std::fs::rename(other, index).unwrap();
        let answer = worker.answer(compare, &|_| true);
        assert!(matches!(answer, Reply::IndexLost(_)), "{answer:?}");
    }
}

/// A flush needs the stored index as it is without filling in unspecified modes. `FileCheck::Modes` and
/// `FileCheck::All` fill them in when the server can read the file and its executable bit.
#[cfg(has_server)]
#[tokio::test]
async fn modes_that_the_index_does_not_have_are_shown_when_a_check_asks_for_them() {
    use crate::sync::{
        index::Executable::{self, No, NotSpecified, Yes},
        path::WirePath,
    };
    use std::os::unix::fs::PermissionsExt;

    let (root, directory) = root().await;
    let key = key();
    root.records
        .create(&root.client, &key, None)
        .unwrap()
        .unwrap();

    let content = ContentId::of(b"content");
    let index = |modes: [Executable; 4]| -> Vec<(WirePath, Entry)> {
        ["a", "b", "c", "gone"]
            .into_iter()
            .zip(modes)
            .map(|(name, executable)| {
                let entry = Entry::File {
                    content,
                    executable,
                };
                (name.to_owned().try_into().unwrap(), entry)
            })
            .collect()
    };

    let known = index([NotSpecified, NotSpecified, Yes, NotSpecified]);
    let records: Vec<_> = known
        .iter()
        .map(|(path, entry)| (path.clone(), Some(Record::unread(*entry))))
        .collect();
    let sync = root.records.open_sync(&key).unwrap();
    sync.index.set_all(&records).unwrap();
    drop(sync);

    for (name, mode) in [("a", 0o755), ("b", 0o644), ("c", 0o644)] {
        let file = directory.path().join("my-project").join(name);
        std::fs::write(&file, "content").unwrap();
        std::fs::set_permissions(file, std::fs::Permissions::from_mode(mode)).unwrap();
    }

    let mut worker = Worker::new(root);
    let shown = index([Yes, No, Yes, NotSpecified]);
    for (check, expected) in [
        (FileCheck::None, &known),
        (FileCheck::Changed, &known),
        (FileCheck::Modes, &shown),
        (FileCheck::All, &shown),
    ] {
        let compare = Request::CompareIndex {
            key: key.clone(),
            digest: Digest::of(&Index::new()),
            check,
        };

        let entries = std::cell::RefCell::new(Vec::new());
        let answer = worker.answer(compare, &|reply| {
            if let Reply::IndexPart(part) = reply {
                entries.borrow_mut().extend(part);
            }
            true
        });

        assert_eq!(answer, Reply::IndexEnd);
        assert_eq!(entries.into_inner(), *expected, "{check:?}");
    }
}

#[cfg(has_server)]
#[tokio::test]
async fn only_a_check_of_all_files_tells_other_modes_from_other_content() {
    use crate::sync::index::Executable;
    use std::os::unix::fs::PermissionsExt;

    let (root, directory) = root().await;
    let key = key();
    root.records
        .create(&root.client, &key, None)
        .unwrap()
        .unwrap();

    let [content, mode, both] = ["content", "mode", "both"].map(|name| {
        let text = if name == "mode" { "old" } else { "new" };
        let bits = if name == "content" { 0o755 } else { 0o644 };

        let file = directory.path().join("my-project").join(name);
        std::fs::write(&file, text).unwrap();
        std::fs::set_permissions(file, std::fs::Permissions::from_mode(bits)).unwrap();
        WirePath::try_from(name.to_owned()).unwrap()
    });

    let entry = Entry::File {
        content: ContentId::of(b"old"),
        executable: Executable::Yes,
    };
    let records = [&content, &mode, &both].map(|path| (path.clone(), Some(Record::unread(entry))));
    let sync = root.records.open_sync(&key).unwrap();
    sync.index.set_all(&records).unwrap();
    drop(sync);

    let mut worker = Worker::new(root);
    let all = vec![both.clone(), content.clone(), mode.clone()];
    for (check, expected) in [
        (FileCheck::Changed, vec![Reply::Drifted(all)]),
        (
            FileCheck::All,
            vec![
                Reply::Drifted(vec![both, content]),
                Reply::OtherModes(vec![mode]),
            ],
        ),
    ] {
        let compare = Request::CompareIndex {
            key: key.clone(),
            digest: Digest::of(&Index::new()),
            check,
        };

        let replies = std::cell::RefCell::new(Vec::new());
        worker.answer(compare, &|reply| {
            if matches!(reply, Reply::Drifted(_) | Reply::OtherModes(_)) {
                replies.borrow_mut().push(reply);
            }
            true
        });

        assert_eq!(replies.into_inner(), expected, "{check:?}");
    }
}

/// The slow sync emits more replies than the channel holds and blocks until the receiver drains them.
#[tokio::test]
async fn a_slow_sync_does_not_hold_up_another() {
    let (root, _directory) = root().await;
    let [slow, quick] = ["slow", "quick"].map(named);
    for key in [&slow, &quick] {
        root.records
            .create(&root.client, key, None)
            .unwrap()
            .unwrap();
    }

    let path = "missing".to_owned().try_into().unwrap();
    let entry = Entry::file(ContentId([0; 32]));
    let sync = root.records.open_sync(&slow).unwrap();
    sync.index
        .set_all(&[(path, Some(Record::unread(entry)))])
        .unwrap();
    drop(sync);

    let (replies, mut received) = mpsc::channel(1);
    let mut workers = Workers::new(root, replies);

    let check = Request::CompareIndex {
        key: slow.clone(),
        digest: Digest::of(&Index::new()),
        check: FileCheck::All,
    };

    workers.send(&slow.name, frame(0, check)).unwrap();
    while received.is_empty() {
        sleep(Duration::from_millis(1)).await;
    }
    workers
        .send(&quick.name, frame(1, compare(&quick)))
        .unwrap();

    let unanswered = |key: &SyncKey| {
        let queue = &workers.shared.queues.lock().unwrap()[&key.name];
        queue.unanswered.load(Ordering::Relaxed)
    };

    let quick_answered = async {
        while unanswered(&quick) > 0 {
            sleep(Duration::from_millis(1)).await;
        }
    };
    timeout(Duration::from_secs(60), quick_answered)
        .await
        .expect("the other sync waits for the slow one");
    assert!(unanswered(&slow) > 0);

    let mut reply = received.recv().await.unwrap();
    while reply.request_id == 0 {
        reply = received.recv().await.unwrap();
    }
    assert_eq!(reply.message, Reply::IndexEqual);
}

/// Otherwise every later check would read the file again.
#[tokio::test(start_paused = true)]
async fn what_a_check_confirmed_is_saved_after_the_reply() {
    let (root, directory) = root().await;
    let key = key();
    root.records
        .create(&root.client, &key, None)
        .unwrap()
        .unwrap();

    let file = directory.path().join("my-project/file");
    std::fs::write(&file, "content").unwrap();
    let file = std::fs::File::options().write(true).open(&file).unwrap();
    file.set_modified(std::time::UNIX_EPOCH).unwrap();

    let path: WirePath = "file".to_owned().try_into().unwrap();
    let entry = Entry::file(ContentId::of(b"content"));
    let sync = root.records.open_sync(&key).unwrap();
    let record = (path.clone(), Some(Record::unread(entry)));
    sync.index.set_all(&[record]).unwrap();
    drop(sync);

    let (replies, mut received) = mpsc::channel(4);
    let mut workers = Workers::new(Arc::clone(&root), replies);
    let check = Request::CompareIndex {
        key: key.clone(),
        digest: Digest::of(&Index::from([(path.clone(), entry)])),
        check: FileCheck::Changed,
    };
    workers.send(&key.name, frame(0, check)).unwrap();
    while received.recv().await.unwrap().message != Reply::IndexEqual {}
    workers.ended().await.unwrap().unwrap();

    let sync = root.records.open_sync(&key).unwrap();
    let record = sync.index.get(&path).unwrap().unwrap();
    assert!(record.seen.is_some());
}

/// Someone modified the file and restored its old mtime, so only a full read detects the drift and clears
/// the cached stat.
#[tokio::test]
async fn a_file_that_a_check_disproved_stays_drifted_over_a_new_connection() {
    let (root, directory) = root().await;
    let key = key();
    root.records
        .create(&root.client, &key, None)
        .unwrap()
        .unwrap();

    let file = directory.path().join("my-project/file");
    let write = |content: &str| {
        std::fs::write(&file, content).unwrap();
        let file = std::fs::File::options().write(true).open(&file).unwrap();
        file.set_modified(std::time::UNIX_EPOCH + Duration::from_secs(1))
            .unwrap();
    };

    write("old");
    let entry = Entry::file(ContentId::of(b"old"));
    let path = "file".to_owned().try_into().unwrap();
    let index = Index::from([(path, entry)]);

    let records: Vec<_> = index
        .iter()
        .map(|(path, entry)| (path.clone(), Some(Record::unread(*entry))))
        .collect();
    let sync = root.records.open_sync(&key).unwrap();
    sync.index.set_all(&records).unwrap();
    drop(sync);

    // Each round has a worker of its own, as a new connection does.
    let drifts = |check| {
        let mut worker = Worker::new(Arc::clone(&root));
        let compare = Request::CompareIndex {
            key: key.clone(),
            digest: Digest::of(&index),
            check,
        };

        let has_drifted = std::cell::Cell::new(false);
        let answer = worker.answer(compare, &|part| {
            has_drifted.set(has_drifted.get() || matches!(part, Reply::Drifted(_)));
            true
        });

        assert_eq!(answer, Reply::IndexEqual);

        // Close the index synchronously because the next round reuses the open root and could otherwise
        // reopen the index before the previous worker finishes closing it.
        worker.close();
        has_drifted.get()
    };

    assert!(!drifts(FileCheck::Changed));

    write("new");
    assert!(drifts(FileCheck::All));
    assert!(drifts(FileCheck::Changed));
}

/// A client abandons a large file that changes mid-read and moves on to other requests.
#[tokio::test]
async fn a_large_file_without_an_end_takes_up_no_space_after_the_next_change() {
    let (root, directory) = root().await;
    let key = key();
    root.records
        .create(&root.client, &key, None)
        .unwrap()
        .unwrap();

    let mut worker = Worker::new(root);
    let staging = directory
        .path()
        .join(".yonder/staging")
        .join(key.id.as_str());
    let staged = || std::fs::read_dir(&staging).unwrap().count();

    let start = |worker: &mut Worker| {
        let start = Request::StartFile {
            key: key.clone(),
            number: 1,
            path: "large".to_owned().try_into().unwrap(),
            size: 1_000_000,
            block_length: 8192,
            copies: Vec::new(),
        };
        worker.answer(start, &|_| true);
    };

    start(&mut worker);
    assert_eq!(staged(), 1);

    let digest = Digest::of(&Index::new());
    // `yonder sync status` can ask this in the middle of a flush.
    let status = Request::CompareIndex {
        key: key.clone(),
        digest,
        check: FileCheck::Modes,
    };
    assert_eq!(worker.answer(status, &|_| true), Reply::IndexEqual);
    assert_eq!(staged(), 1);

    let apply = Request::Apply {
        key: key.clone(),
        base: None,
        changes: Changes {
            removals: Vec::new(),
            puts: Vec::new(),
            contents: Compressed::new(b""),
        },
    };
    let flush = Request::CompareIndex {
        key: key.clone(),
        digest,
        check: FileCheck::Changed,
    };

    // The other large files of the same flush get into place without it.
    let place = Request::PlaceFiles {
        key: key.clone(),
        first: 1,
    };

    for next in [apply, flush, place] {
        start(&mut worker);
        worker.answer(next, &|_| true);
        assert_eq!(staged(), 0);
        assert!(!worker.open.as_ref().unwrap().is_receiving());
    }

    // The request for an older file can arrive after another flush has already started a new one.
    start(&mut worker);
    for (number, expected) in [(0, 1), (1, 0)] {
        let key = key.clone();
        let given_up = worker.answer(Request::GiveUpFiles { key, number }, &|_| true);
        assert_eq!(given_up, Reply::FilesGivenUp);
        assert_eq!(staged(), expected);
    }
}
