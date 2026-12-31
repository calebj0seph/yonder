use std::sync::LazyLock;

use tokio::time::{advance, sleep};

use super::*;
use crate::{
    protocol::{
        content::Compressed,
        message::{Failure, FileCheck, MAX_ALL_UNANSWERED, MAX_UNANSWERED, SyncKey},
    },
    server::index::tests::many_files,
    sync::{id::Id, index::Digest},
};

/// The client side of a connection together with the outgoing queue to the server.
struct Line {
    requests: Arc<Requests>,
    outgoing: mpsc::Sender<Frame<Request>>,
    sent: mpsc::Receiver<Frame<Request>>,
}

impl Line {
    fn new() -> Self {
        Self::with_capacity(1000)
    }

    fn with_capacity(capacity: usize) -> Self {
        let (outgoing, sent) = mpsc::channel(capacity);
        Self {
            requests: Arc::new(Requests::new(
                "devbox".to_owned(),
                "/srv/yonder".to_owned(),
                Budget::default(),
            )),
            outgoing,
            sent,
        }
    }

    async fn send(&self, request: Request) -> Result<Pending, CliError> {
        self.requests.send(&self.outgoing, request).await
    }

    fn reply(&self, request: &Pending, message: Reply) {
        self.receive(Frame {
            request_id: request.id,
            message,
        });
    }

    fn receive(&self, reply: Frame<Reply>) {
        // Any error returned here is also delivered to every pending request.
        let _ = self.requests.receive(reply);
    }
}

fn key(name: &str) -> SyncKey {
    SyncKey {
        name: name.to_owned().try_into().unwrap(),
        id: Id::random(),
    }
}

fn compare(name: &str) -> Request {
    Request::CompareIndex {
        key: key(name),
        digest: Digest::of(&Default::default()),
        check: FileCheck::Changed,
    }
}

/// Returns paths that take up about 1 MiB.
fn paths() -> Vec<WirePath> {
    many_files(1000).into_keys().collect()
}

/// Returns a `FileData` request that uses at least 200 KiB of the unanswered-request limit.
fn part(name: &str) -> Request {
    static CONTENT: LazyLock<Compressed> = LazyLock::new(|| {
        let mut content = vec![0; 200 * 1024];
        getrandom::fill(&mut content).unwrap();
        Compressed::new(&content)
    });

    Request::FileData {
        key: key(name),
        content: CONTENT.clone(),
    }
}

fn code(answered: Answered) -> String {
    answered.unwrap_err().code.into_owned()
}

mod answer {
    use super::*;

    #[tokio::test]
    async fn has_all_replies() {
        let line = Line::new();
        let mut request = line.send(compare("a")).await.unwrap();
        let files: Vec<_> = many_files(3).into_iter().collect();
        let path = files[0].0.clone();

        line.reply(&request, Reply::Drifted(vec![path.clone()]));
        line.reply(&request, Reply::Working);
        line.reply(&request, Reply::IndexPart(files[..2].to_vec()));
        line.reply(&request, Reply::IndexPart(files[2..].to_vec()));
        line.reply(&request, Reply::IndexEnd);

        let (last, answer) = request.answer().await.unwrap();
        assert_eq!(last, Reply::IndexEnd);

        let drifted = answer.drifted.into_iter().flat_map(|(paths, _)| paths);
        assert!(drifted.eq([path]));
        let index = answer.index.into_iter().flat_map(|(entries, _)| entries);
        assert!(index.eq(files));
    }

    /// Otherwise a misbehaving server could exhaust this machine's memory.
    #[tokio::test]
    async fn with_an_index_that_never_ends_is_refused() {
        let line = Line::new();
        let mut request = line.send(compare("a")).await.unwrap();

        let part: Vec<_> = many_files(1000).into_iter().collect();
        for _ in 0..200 {
            line.reply(&request, Reply::IndexPart(part.clone()));
        }
        assert_eq!(code(request.answer().await), "server-answer-too-large");

        let State::Open(open) = &*line.requests.lock() else {
            panic!("the connection has ended");
        };
        let waiting = open.waiting.first_key_value().unwrap().1;
        assert!(waiting.asker.is_none(), "the parts are still there");
    }

    /// Otherwise a misbehaving server could send empty parts indefinitely.
    #[tokio::test]
    async fn with_an_empty_part_is_refused() {
        for empty in [
            Reply::IndexPart(Vec::new()),
            Reply::Drifted(Vec::new()),
            Reply::Missing(ChunkSet::default()),
        ] {
            let line = Line::new();
            let mut request = line.send(compare("a")).await.unwrap();
            line.reply(&request, empty);
            assert_eq!(code(request.answer().await), "server-failed");
        }
    }

    /// An unexpected multi-part reply would consume memory even though the request did not ask for it.
    #[tokio::test]
    async fn with_a_part_of_another_answer_ends_the_connection() {
        let without_check = Request::CompareIndex {
            key: key("a"),
            digest: Digest::of(&Default::default()),
            check: FileCheck::None,
        };

        let recipe = Request::AddToRecipe {
            key: key("a"),
            chunks: Vec::new(),
        };

        let mut chunks = ChunkSet::default();
        chunks.insert(0);
        let drifted = Reply::Drifted(paths());
        let index = Reply::IndexPart(many_files(1).into_iter().collect());
        let missing = Reply::Missing(chunks);

        for (request, parts) in [
            (without_check, vec![drifted.clone()]),
            (compare("a"), vec![missing.clone()]),
            (recipe.clone(), vec![index.clone()]),
            (recipe, vec![missing.clone(), missing]),
            (part("a"), vec![drifted]),
            (Request::DeleteSync(key("a")), vec![index]),
        ] {
            let line = Line::new();
            let mut pending = line.send(request.clone()).await.unwrap();

            for part in parts {
                assert!(line.requests.is_open(), "{request:?}");
                line.reply(&pending, part);
            }

            assert!(!line.requests.is_open(), "{request:?}");
            assert_eq!(code(pending.answer().await), "server-failed");
        }
    }

    #[tokio::test]
    async fn to_nothing_is_ignored() {
        let line = Line::new();
        let mut request = line.send(compare("a")).await.unwrap();

        line.receive(Frame {
            request_id: request.id + 1,
            message: Reply::IndexEqual,
        });

        line.reply(&request, Reply::IndexEqual);
        assert_eq!(request.answer().await.unwrap().0, Reply::IndexEqual);
    }

    #[tokio::test]
    async fn says_why_the_connection_ended() {
        let line = Line::new();
        let mut request = line.send(compare("a")).await.unwrap();
        line.requests.end("the reason");

        for error in [
            request.answer().await.err().unwrap(),
            line.send(compare("a")).await.err().unwrap(),
        ] {
            assert_eq!(error.code, CONNECTION_LOST);
            assert!(error.message.contains("the reason"), "{error:?}");
        }
    }

    #[tokio::test]
    async fn that_the_root_was_replaced_ends_the_connection() {
        let line = Line::new();
        let mut request = line.send(compare("a")).await.unwrap();

        line.reply(&request, Reply::RootReplaced);
        assert_eq!(code(request.answer().await), ROOT_REPLACED);
        assert!(!line.requests.is_open());
    }
}

mod memory {
    use super::*;

    /// Together all answers exceed the 48 MiB test budget, with each answer taking 4 MiB.
    const REQUEST_COUNT: usize = 16;
    const PARTS_EACH: usize = 4;

    #[tokio::test]
    async fn of_unfinished_answers_is_limited() {
        let line = Line::new();
        let mut requests = Vec::new();
        for _ in 0..REQUEST_COUNT {
            requests.push(line.send(compare("a")).await.unwrap());
        }

        for request in &requests {
            for _ in 0..PARTS_EACH {
                line.reply(request, Reply::Drifted(paths()));
            }
        }

        let error = requests.last_mut().unwrap().answer().await.unwrap_err();
        assert_eq!(error.code, "server-answer-too-large");
        assert!(error.message.contains("devbox"), "{error:?}");
        assert!(error.hint.unwrap().contains("yonder sync stop"));
    }

    #[tokio::test]
    async fn of_answers_that_nobody_takes_is_limited() {
        let line = Line::new();
        let mut requests = Vec::new();
        for _ in 0..REQUEST_COUNT * PARTS_EACH {
            let request = line.send(part("a")).await.unwrap();
            let last = Reply::Changed {
                failed: Vec::new(),
                overwritten: paths(),
            };
            line.reply(&request, last);
            requests.push(request);
        }

        let last = requests.last_mut().unwrap();
        assert_eq!(code(last.answer().await), "server-answer-too-large");
    }

    #[tokio::test]
    async fn that_an_answer_lacks_leaves_the_other_requests_alone() {
        let line = Line::new();
        let mut small = line.send(compare("small")).await.unwrap();
        let mut large = line.send(compare("large")).await.unwrap();

        line.reply(&small, Reply::Drifted(paths()));
        for _ in 0..REQUEST_COUNT * PARTS_EACH {
            line.reply(&large, Reply::Drifted(paths()));
        }
        assert_eq!(code(large.answer().await), "server-answer-too-large");

        // The refused answer's budget is released immediately, even though the server has not finished
        // sending it.
        for _ in 0..REQUEST_COUNT {
            line.reply(&small, Reply::Drifted(paths()));
        }
        line.reply(&small, Reply::IndexEqual);

        let (_, answer) = small.answer().await.unwrap();
        assert_eq!(answer.drifted.len(), 1 + REQUEST_COUNT);
    }

    #[tokio::test]
    async fn is_free_again_when_an_answer_is_taken() {
        let line = Line::new();
        for _ in 0..REQUEST_COUNT * PARTS_EACH {
            let mut request = line.send(compare("a")).await.unwrap();
            line.reply(&request, Reply::Drifted(paths()));
            line.reply(&request, Reply::IndexEqual);
            request.answer().await.unwrap();
        }
    }

    /// The server can abandon an answer midway while keeping the connection open.
    #[tokio::test]
    async fn is_free_again_when_nobody_waits_for_the_rest() {
        let line = Line::new();
        let request = line.send(compare("a")).await.unwrap();

        line.reply(&request, Reply::Drifted(paths()));
        assert!(line.requests.budget.used() > 0);

        drop(request);
        assert_eq!(line.requests.budget.used(), 0);
    }

    /// A cancelled flush drops its pending handles while the server's replies are still in flight.
    #[tokio::test]
    async fn is_not_used_for_an_answer_that_nobody_waits_for() {
        // Two such answers do not fit into the budget together.
        const PART_COUNT: usize = 32;

        let line = Line::new();
        let abandoned = line.send(compare("a")).await.unwrap();
        let request_id = abandoned.id;
        drop(abandoned);
        for _ in 0..PART_COUNT {
            line.receive(Frame {
                request_id,
                message: Reply::Drifted(paths()),
            });
        }

        let mut other = line.send(compare("a")).await.unwrap();
        for _ in 0..PART_COUNT {
            line.reply(&other, Reply::Drifted(paths()));
        }
        line.reply(&other, Reply::IndexEqual);
        other.answer().await.unwrap();
    }
}

/// Tests of the unanswered-request limits, because the server closes the connection if a client exceeds them.
mod room {
    use super::*;

    /// Sends `FileData` requests for `name` until the unanswered-request limit is full.
    async fn fill(line: &Line, name: &str) -> Vec<Pending> {
        let mut requests = Vec::new();
        loop {
            let sent = timeout_at(Instant::now(), line.send(part(name))).await;
            match sent {
                Ok(request) => requests.push(request.unwrap()),
                Err(_) => return requests,
            }
        }
    }

    fn weight(sent: &mut mpsc::Receiver<Frame<Request>>) -> usize {
        std::iter::from_fn(|| sent.try_recv().ok())
            .map(|frame| frame.message.weight())
            .sum()
    }

    #[tokio::test(start_paused = true)]
    async fn is_limited_for_each_sync() {
        let mut line = Line::new();
        let requests = fill(&line, "a").await;

        let sent = weight(&mut line.sent);
        assert!(sent <= MAX_UNANSWERED);
        assert!(sent + part("a").weight() > MAX_UNANSWERED);

        // Another sync still has capacity, and a reply frees capacity for sync `a`.
        line.send(part("b")).await.unwrap();
        line.reply(
            &requests[0],
            Reply::Changed {
                failed: Vec::new(),
                overwritten: Vec::new(),
            },
        );
        line.send(part("a")).await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn is_limited_for_all_syncs_together() {
        let mut line = Line::new();
        for number in 0..10 {
            fill(&line, &format!("sync-{number}")).await;
        }

        let sent = weight(&mut line.sent);
        assert!(sent <= MAX_ALL_UNANSWERED);
        assert!(sent + part("a").weight() > MAX_ALL_UNANSWERED);

        // The server does not count `ListSyncs` against the unanswered-request limit.
        line.send(Request::ListSyncs).await.unwrap();
    }

    /// `GiveUpFile` must bypass the limit because cancelling a file transfer frees capacity for other
    /// requests.
    #[tokio::test(start_paused = true)]
    async fn is_always_there_to_give_up_a_file() {
        let line = Line::with_capacity(10_000);
        let mut waiting = Vec::new();
        for number in 0..10 {
            let sync = format!("sync-{number}");
            waiting.extend(fill(&line, &sync).await);

            // Fill any remaining capacity with smaller requests.
            let smaller = compare(&sync);
            while let Ok(sent) = timeout_at(Instant::now(), line.send(smaller.clone())).await {
                waiting.push(sent.unwrap());
            }
        }

        for sync in ["sync-0", "other"] {
            let give_up = Request::GiveUpFile {
                key: key(sync),
                number: 1,
            };
            let sent = timeout_at(Instant::now(), line.send(give_up)).await;
            assert!(sent.is_ok(), "{sync}");
        }
    }

    /// A request still counts against the limit after the caller stops waiting for its reply.
    #[tokio::test(start_paused = true)]
    async fn stays_taken_when_nobody_waits_for_the_answer() {
        let line = Line::new();
        let requests = fill(&line, "a").await;
        let id = requests[0].id;
        drop(requests);

        let sent = timeout_at(Instant::now(), line.send(part("a"))).await;
        assert!(sent.is_err(), "the server would end the connection");

        let message = Reply::Changed {
            failed: Vec::new(),
            overwritten: Vec::new(),
        };
        line.receive(Frame {
            request_id: id,
            message,
        });
        line.send(part("a")).await.unwrap();
    }
}

/// Tests of the response timeout while the connection stays open, so only a lack of progress ends a wait.
mod time_limit {
    use super::*;

    const ALMOST: Duration = RESPONSE_LIMIT.saturating_sub(Duration::from_secs(1));

    #[tokio::test(start_paused = true)]
    async fn ends_a_request_that_gets_no_further() {
        let line = Line::new();
        let mut request = line.send(compare("a")).await.unwrap();

        let started = Instant::now();
        assert_eq!(code(request.answer().await), "server-not-responding");
        assert_eq!(started.elapsed().as_secs(), RESPONSE_LIMIT.as_secs());
    }

    #[tokio::test(start_paused = true)]
    async fn starts_again_with_each_sign_of_work() {
        let line = Line::new();
        let mut request = line.send(compare("a")).await.unwrap();

        let work = async {
            for _ in 0..10 {
                sleep(ALMOST).await;
                line.receive(Frame {
                    request_id: 1,
                    message: Reply::Working,
                });
            }

            sleep(ALMOST).await;
            line.receive(Frame {
                request_id: 1,
                message: Reply::IndexEqual,
            });
        };

        let (answered, ()) = tokio::join!(request.answer(), work);
        assert_eq!(answered.unwrap().0, Reply::IndexEqual);
    }

    /// A slow connection delivers requests from all syncs in sequence, so the last request can reach the
    /// server long after we sent it.
    #[tokio::test(start_paused = true)]
    async fn does_not_run_while_earlier_requests_are_still_answered() {
        let line = Line::new();
        let mut earlier = Vec::new();
        for _ in 0..5 {
            earlier.push(line.send(part("slow")).await.unwrap());
        }

        let mut last = line.send(compare("a")).await.unwrap();
        let id = last.id;

        let server = async {
            for request in &earlier {
                sleep(ALMOST).await;
                line.reply(
                    request,
                    Reply::Changed {
                        failed: Vec::new(),
                        overwritten: Vec::new(),
                    },
                );
            }

            sleep(ALMOST).await;
            line.receive(Frame {
                request_id: id,
                message: Reply::IndexEqual,
            });
        };

        let (answered, ()) = tokio::join!(last.answer(), server);
        assert_eq!(answered.unwrap().0, Reply::IndexEqual);
    }

    /// Progress on another sync must not keep a stuck request waiting forever.
    #[tokio::test(start_paused = true)]
    async fn runs_while_the_server_answers_only_later_requests() {
        let line = Line::new();
        let mut stuck = line.send(compare("stuck")).await.unwrap();
        let started = Instant::now();

        let others = async {
            loop {
                let request = line.send(compare("other")).await.unwrap();
                sleep(Duration::from_secs(5)).await;
                line.reply(&request, Reply::IndexEqual);
            }
        };

        let answered = tokio::select! {
            answered = stuck.answer() => answered,
            () = others => unreachable!(),
        };

        assert_eq!(code(answered), "server-not-responding");
        assert!(started.elapsed() < 2 * RESPONSE_LIMIT);
    }

    /// The server lists its syncs in a task of its own for each request, so one can hang on a slow disk while
    /// later ones finish.
    #[tokio::test(start_paused = true)]
    async fn runs_while_the_server_answers_only_later_requests_without_a_sync() {
        let line = Line::new();
        let mut stuck = line.send(Request::ListSyncs).await.unwrap();

        let others = async {
            loop {
                let request = line.send(Request::ListSyncs).await.unwrap();
                sleep(Duration::from_secs(5)).await;
                line.reply(&request, Reply::Syncs(Vec::new()));
            }
        };

        let answered = tokio::select! {
            answered = stuck.answer() => answered,
            () = others => unreachable!(),
            () = sleep(2 * RESPONSE_LIMIT) => panic!("the wait has no end"),
        };

        assert_eq!(code(answered), "server-not-responding");
    }

    /// Once the server has sent any reply for a request, it has already received that request, so another
    /// sync's progress no longer extends its timeout.
    #[tokio::test(start_paused = true)]
    async fn is_not_extended_by_a_busy_sync_after_a_first_reply() {
        let line = Line::new();
        let busy = line.send(compare("busy")).await.unwrap();
        let mut stuck = line.send(compare("stuck")).await.unwrap();
        line.reply(&stuck, Reply::Working);
        let started = Instant::now();

        let work = async {
            loop {
                sleep(Duration::from_secs(10)).await;
                line.reply(&busy, Reply::Working);
            }
        };

        let answered = tokio::select! {
            answered = stuck.answer() => answered,
            () = work => unreachable!(),
            () = sleep(5 * RESPONSE_LIMIT) => panic!("the wait has no end"),
        };

        assert_eq!(code(answered), "server-not-responding");
        assert_eq!(started.elapsed().as_secs(), RESPONSE_LIMIT.as_secs());
    }

    #[tokio::test(start_paused = true)]
    async fn ends_the_wait_for_room() {
        let line = Line::new();
        let mut requests = Vec::new();
        let error = loop {
            match line.send(part("a")).await {
                Ok(request) => requests.push(request),
                Err(error) => break error,
            }
        };

        assert_eq!(error.code, "server-not-responding");
    }

    /// Otherwise the server would keep the abandoned staged file, and earlier queued requests can delay
    /// sending `GiveUpFile`.
    #[tokio::test(start_paused = true)]
    async fn does_not_exist_for_a_file_that_is_given_up() {
        let mut line = Line::with_capacity(1);
        let _before = line.send(compare("a")).await.unwrap();

        let give_up = Request::GiveUpFile {
            key: key("a"),
            number: 1,
        };
        let sending = tokio::spawn({
            let (requests, outgoing) = (Arc::clone(&line.requests), line.outgoing.clone());
            let give_up = give_up.clone();
            async move { requests.send(&outgoing, give_up).await.map(drop) }
        });

        sleep(3 * RESPONSE_LIMIT).await;
        line.sent.try_recv().unwrap();

        sending.await.unwrap().unwrap();
        assert_eq!(line.sent.try_recv().unwrap().message, give_up);
    }

    #[tokio::test(start_paused = true)]
    async fn does_not_exist_for_a_deletion() {
        let line = Line::new();
        let request = line.send(Request::DeleteSync(key("a"))).await.unwrap();
        let id = request.id;

        let server = async {
            advance(100 * RESPONSE_LIMIT).await;
            line.receive(Frame {
                request_id: id,
                message: Reply::Failed(Failure(String::new())),
            });
        };

        let (answered, ()) = tokio::join!(request.answer_without_limit(), server);
        assert!(answered.is_ok());
    }
}

/// Until `EndFile` arrives, the server is only staging the large file and has not changed the sync.
#[tokio::test]
async fn only_the_end_of_a_large_file_is_an_unfinished_change() {
    let line = Line::new();
    let sync = key("my-project");

    let start = Request::StartFile {
        key: sync.clone(),
        number: 1,
        path: "file".to_owned().try_into().unwrap(),
        size: 1,
        transfer: crate::protocol::message::Transfer::whole(1),
    };

    let recipe = Request::AddToRecipe {
        key: sync.clone(),
        chunks: Vec::new(),
    };

    let give_up = Request::GiveUpFile {
        key: sync.clone(),
        number: 1,
    };

    for request in [start, recipe, part("my-project"), give_up] {
        line.send(request).await.unwrap();
    }
    assert!(line.requests.finish_changes(&sync).await);

    let end = Request::EndFile {
        key: sync.clone(),
        entry: Entry::file(crate::sync::index::ContentId::of(b"")),
    };
    line.send(end).await.unwrap();
    line.requests.end("reason");

    assert_eq!(line.requests.unfinished_changes(), [sync].into());
}
