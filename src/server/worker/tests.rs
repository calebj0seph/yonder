use tokio::time::{Instant, timeout};

use super::*;
use crate::{
    protocol::{change::Changes, content::Compressed},
    server::{index::Record, open_root},
    sync::{
        id::Id,
        index::{ContentId, Entry, Index},
    },
    test_directory::TestDirectory,
};

/// A data root with an opened connection, and the end of the queue that takes the replies.
async fn root() -> (Arc<OpenRoot>, TestDirectory) {
    let directory = TestDirectory::new();
    let root = open_root(directory.path(), Id::random()).await.unwrap();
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

/// Compares the index of a sync with that of an empty directory.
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

/// Returns the content of a part of a file, which does not compress.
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
    let request = |id: u64| {
        let key = named(&format!("sync-{}", id % 100));
        let content = content.clone();
        (key.name.clone(), Request::FileData { key, content })
    };
    let count = (MAX_ALL_UNANSWERED / request(0).1.weight()) as u64;
    for id in 0..count {
        let (name, request) = request(id);
        workers.send(&name, frame(id, request)).unwrap();
    }
    let (name, request) = request(count);
    let error = workers.send(&name, frame(count, request));
    assert!(matches!(error, Err(ServeError::TooMuchUnanswered)));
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
    // The worker does nothing before this task waits for something.
    for id in 0..count {
        let request = frame(id as u64, request.clone());
        workers.send(&key.name, request).unwrap();
    }
    let error = workers.send(&key.name, frame(0, request));
    assert!(matches!(error, Err(ServeError::TooMuchUnanswered)));
}

#[tokio::test]
async fn an_answered_request_makes_room_for_another() {
    let (root, _directory) = root().await;
    let (replies, mut received) = mpsc::channel(1);
    let key = key();
    root.records.create(&root.client, &key).unwrap().unwrap();
    let mut workers = Workers::new(root, replies);
    for id in 0..3 {
        workers.send(&key.name, frame(id, compare(&key))).unwrap();
        assert_eq!(received.recv().await.unwrap().request_id, id);
        let queue = &workers.shared.queues.lock().unwrap()[&key.name];
        assert_eq!(queue.unanswered.load(Ordering::Relaxed), 0);
        assert_eq!(workers.shared.unanswered.load(Ordering::Relaxed), 0);
    }
}

mod life {
    use super::*;

    /// Creates syncs without the help of a worker.
    async fn with_syncs(count: usize) -> (Workers, Vec<SyncKey>, Received, TestDirectory) {
        let (root, directory) = root().await;
        let keys: Vec<_> = (0..count)
            .map(|number| named(&format!("sync-{number}")))
            .collect();
        for key in &keys {
            root.records.create(&root.client, key).unwrap().unwrap();
        }
        let (replies, received) = mpsc::channel(4);
        (Workers::new(root, replies), keys, received, directory)
    }

    type Received = mpsc::Receiver<Frame<Reply>>;

    fn count_queues(workers: &Workers) -> usize {
        workers.shared.queues.lock().unwrap().len()
    }

    /// A client could otherwise fill the memory with names.
    #[tokio::test(start_paused = true)]
    async fn ends_at_once_without_an_open_sync() {
        let (mut workers, keys, mut received, _directory) = with_syncs(1).await;
        let delete = Request::DeleteSync(keys[0].clone());
        for (key, request) in [(key(), None), (keys[0].clone(), Some(delete))] {
            let request = request.unwrap_or_else(|| compare(&key));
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
        let (mut workers, keys, mut received, _directory) = with_syncs(MAX_OPEN + 8).await;
        let started = Instant::now();
        for key in &keys {
            workers.send(&key.name, frame(0, compare(key))).unwrap();
            assert_eq!(received.recv().await.unwrap().message, Reply::IndexEqual);
        }
        assert!(started.elapsed() < IDLE_LIMIT);
    }

    #[tokio::test(start_paused = true)]
    async fn goes_on_while_a_file_is_on_its_way() {
        let (mut workers, keys, mut received, _directory) = with_syncs(MAX_OPEN + 8).await;
        let start = Request::StartFile {
            key: keys[0].clone(),
            path: "file".to_owned().try_into().unwrap(),
            size: 3,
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

    /// A worker ends after requests about a sync that does not exist. The next ones come a little later
    /// each time, so that some arrive while the worker ends.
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
                let answer = timeout(Duration::from_secs(10), received.recv()).await;
                let answer = answer.expect("the request got lost").unwrap();
                assert_eq!(answer.request_id, id);
            }
            for _ in 0..round % 50 {
                tokio::task::yield_now().await;
            }
        }
    }
}

/// A client gives up on a request about which it hears nothing.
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

/// None of the requests waits for the reply to the one before.
#[tokio::test]
async fn requests_about_one_sync_run_in_their_order() {
    let (root, directory) = root().await;
    let (replies, mut received) = mpsc::channel(1);
    let mut workers = Workers::new(root, replies);
    let key = key();
    let empty = Request::Apply {
        key: key.clone(),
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
        let request = frame(0, request);
        workers.send(&key.name, request).unwrap();
    }
    let mut answers = Vec::new();
    for _ in 0..5 {
        answers.push(received.recv().await.unwrap().message);
    }
    let had_directory = true;
    assert_eq!(answers[0], Reply::SyncCreated);
    assert_eq!(
        answers[1],
        Reply::Changed {
            failed: Vec::new(),
            overwritten: Vec::new()
        }
    );
    assert_eq!(answers[2], Reply::SyncDeleted { had_directory });
    assert!(matches!(answers[3], Reply::Failed(_)), "{answers:?}");
    assert_eq!(answers[4], Reply::SyncCreated);
    assert!(directory.path().join("my-project").is_dir());
}

/// The index must not call someone else's file ours, even when a full disk stopped the correction.
#[tokio::test]
async fn a_correction_that_failed_comes_before_the_next_request() {
    let (root, _directory) = root().await;
    let key = key();
    root.records.create(&root.client, &key).unwrap().unwrap();
    let path = "file".to_owned().try_into().unwrap();
    let record = Some(Record::unread(Entry::Directory));
    let sync = root.records.open_sync(&key).unwrap();
    sync.index.set_all(&[(path, record)]).unwrap();
    drop(sync);

    let path = "file".to_owned().try_into().unwrap();
    let mut worker = Worker {
        corrections: vec![(path, None)],
        ..Worker::new(root)
    };
    let compare = compare(&key);
    assert_eq!(worker.answer(compare, &|_| true), Reply::IndexEqual);
    assert!(worker.corrections.is_empty());
}

/// A client that connects again waits only for the lock, and nobody else can open the index before it is
/// closed.
#[tokio::test]
async fn an_index_is_closed_before_the_data_root_is_free() {
    let directory = tempfile::tempdir().unwrap();
    let client = Id::random();
    let key = key();
    for _ in 0..20 {
        let root = open_root(directory.path(), client.clone()).await.unwrap();
        root.records.create(&client, &key).unwrap().unwrap();
        let mut worker = Worker::new(Arc::new(root));
        assert_eq!(worker.answer(compare(&key), &|_| true), Reply::IndexEqual);
        let ending = std::thread::spawn(move || drop(worker));
        let lock = std::fs::File::open(directory.path().join(".yonder/lock")).unwrap();
        while lock.try_lock().is_err() {}
        let private = directory.path().join(".yonder/indexes");
        for index in std::fs::read_dir(private).unwrap() {
            redb::Database::open(index.unwrap().path()).unwrap();
        }
        drop(lock);
        ending.join().unwrap();
    }
}

/// The disk can be full after the server has deleted an edited file.
#[tokio::test]
async fn an_answer_names_what_a_failed_request_overwrote_before() {
    let (root, _directory) = root().await;
    let key = key();
    root.records.create(&root.client, &key).unwrap().unwrap();
    let path = || "file".to_owned().try_into().unwrap();
    let mut worker = Worker {
        overwritten: vec![path()],
        ..Worker::new(root)
    };
    let fails = Request::FileData {
        key: key.clone(),
        content: content(),
    };
    let answer = worker.answer(fails, &|_| true);
    assert!(matches!(answer, Reply::Failed(_)), "{answer:?}");
    assert!(!worker.can_end());
    let start = Request::StartFile {
        key,
        path: "other".to_owned().try_into().unwrap(),
        size: 1,
    };
    let expected = Reply::Changed {
        failed: Vec::new(),
        overwritten: vec![path()],
    };
    assert_eq!(worker.answer(start, &|_| true), expected);
    assert!(worker.can_end());
}

/// Many requests can fail one after the other, and their paths together would not fit into one answer.
#[tokio::test]
async fn what_failed_requests_overwrote_has_a_limit() {
    let (root, _directory) = root().await;
    let key = key();
    root.records.create(&root.client, &key).unwrap().unwrap();
    let paths = (0..100_000).map(|number| format!("file-{number}").try_into().unwrap());
    let mut worker = Worker {
        overwritten: paths.collect(),
        ..Worker::new(root)
    };
    let fails = Request::FileData {
        key: key.clone(),
        content: content(),
    };
    worker.answer(fails, &|_| true);
    let kept = worker.overwritten.iter().map(|path| path.as_str().len());
    let length = kept.sum::<usize>();
    assert!((1..=MAX_OVERWRITTEN_LENGTH).contains(&length), "{length}");
}

/// The server would otherwise go on with a file that is gone when the connection ends.
#[cfg(unix)]
#[tokio::test]
async fn an_index_that_someone_moves_or_replaces_is_lost_at_once() {
    let (root, directory) = root().await;
    let key = key();
    root.records.create(&root.client, &key).unwrap().unwrap();
    let mut worker = Worker::new(root);
    let compare = compare(&key);
    let index = format!(".yonder/indexes/{}.redb", key.id.as_str());
    let [index, moved] = [&index, "moved"].map(|path| directory.path().join(path));
    assert_eq!(worker.answer(compare.clone(), &|_| true), Reply::IndexEqual);
    std::fs::rename(&index, &moved).unwrap();
    let answer = worker.answer(compare.clone(), &|_| true);
    assert!(matches!(answer, Reply::IndexLost(_)), "{answer:?}");

    std::fs::rename(moved, &index).unwrap();
    assert_eq!(worker.answer(compare.clone(), &|_| true), Reply::IndexEqual);
    let other = directory.path().join("other");
    std::fs::write(&other, "").unwrap();
    std::fs::rename(other, index).unwrap();
    let answer = worker.answer(compare, &|_| true);
    assert!(matches!(answer, Reply::IndexLost(_)), "{answer:?}");
}

/// Reading the large file takes many times as long as the other request.
#[tokio::test]
async fn a_slow_sync_does_not_hold_up_another() {
    let (root, directory) = root().await;
    let [slow, quick] = ["slow", "quick"].map(named);
    for key in [&slow, &quick] {
        root.records.create(&root.client, key).unwrap().unwrap();
    }
    let file = std::fs::File::create(directory.path().join("slow/large")).unwrap();
    file.set_len(512 * 1024 * 1024).unwrap();
    let path = "large".to_owned().try_into().unwrap();
    let entry = Entry::file(ContentId([0; 32]));
    let sync = root.records.open_sync(&slow).unwrap();
    sync.index
        .set_all(&[(path, Some(Record::unread(entry)))])
        .unwrap();
    drop(sync);

    let (replies, mut received) = mpsc::channel(4);
    let mut workers = Workers::new(root, replies);
    let checks = [(slow, FileCheck::All), (quick, FileCheck::None)];
    for (id, (key, check)) in checks.into_iter().enumerate() {
        let name = key.name.clone();
        let digest = Digest::of(&Index::new());
        let compare = Request::CompareIndex { key, digest, check };
        let request = frame(id as u64, compare);
        workers.send(&name, request).unwrap();
    }
    let first = received.recv().await.unwrap();
    assert_eq!((first.request_id, first.message), (1, Reply::IndexEqual));
    let second = received.recv().await.unwrap();
    assert!(matches!(second.message, Reply::Drifted(_)));
}

/// Someone changed a file and gave it back its old time. Only reading it shows that.
#[tokio::test]
async fn a_file_that_a_check_disproved_stays_drifted_over_a_new_connection() {
    let (root, directory) = root().await;
    let key = key();
    root.records.create(&root.client, &key).unwrap().unwrap();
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
    let records = index
        .iter()
        .map(|(path, entry)| (path.clone(), Some(Record::unread(*entry))));
    let sync = root.records.open_sync(&key).unwrap();
    sync.index.set_all(&records.collect::<Vec<_>>()).unwrap();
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
        let answer = worker.answer(compare, &|_| {
            has_drifted.set(true);
            true
        });
        assert_eq!(answer, Reply::IndexEqual);
        has_drifted.get()
    };
    assert!(!drifts(FileCheck::Changed));
    write("new");
    assert!(drifts(FileCheck::All));
    assert!(drifts(FileCheck::Changed));
}

/// A client gives up a file that changes while it reads it, and then goes on with others.
#[tokio::test]
async fn a_large_file_without_an_end_takes_up_no_space_after_the_next_change() {
    let (root, directory) = root().await;
    let key = key();
    root.records.create(&root.client, &key).unwrap().unwrap();
    let mut worker = Worker::new(root);
    let staging = directory
        .path()
        .join(".yonder/staging")
        .join(key.id.as_str());
    let staged = || std::fs::read_dir(&staging).unwrap().count();
    let start = |worker: &mut Worker| {
        let path = "large".to_owned().try_into().unwrap();
        let (key, size) = (key.clone(), 1_000_000);
        worker.answer(Request::StartFile { key, path, size }, &|_| true);
    };
    start(&mut worker);
    assert_eq!(staged(), 1);
    // `yonder sync status` can ask this in the middle of a flush.
    worker.answer(compare(&key), &|_| true);
    assert_eq!(staged(), 1);

    let check = FileCheck::Changed;
    let digest = Digest::of(&Index::new());
    let changes = Changes {
        removals: Vec::new(),
        puts: Vec::new(),
        contents: Compressed::new(b""),
    };
    let apply = Request::Apply {
        key: key.clone(),
        changes,
    };
    let flush = Request::CompareIndex {
        key: key.clone(),
        digest,
        check,
    };
    for next in [apply, flush] {
        start(&mut worker);
        worker.answer(next, &|_| true);
        assert_eq!(staged(), 0);
    }
}
