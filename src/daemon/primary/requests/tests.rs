use std::sync::LazyLock;

use tokio::time::{advance, sleep};

use super::*;
use crate::{
    protocol::{
        content::Compressed,
        message::{Failure, MAX_ALL_UNANSWERED, MAX_UNANSWERED, SyncKey},
    },
    server::index::tests::many_files,
    sync::{id::Id, index::Digest},
};

/// The client's side of a connection, and the queue that leads to the server.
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
            requests: Arc::new(Requests::new("/srv/yonder".to_owned())),
            outgoing,
            sent,
        }
    }

    async fn send(&self, request: Request) -> Result<Pending, CliError> {
        self.requests.send(&self.outgoing, request).await
    }

    fn reply(&self, request: &Pending, message: Reply) {
        let request_id = request.id;
        self.requests.receive(Frame {
            request_id,
            message,
        });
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
        check: crate::protocol::message::FileCheck::None,
    }
}

/// Returns a part of a file that takes up at least 200 KiB of a limit.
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
        assert_eq!(answer.drifted, [path]);
        assert_eq!(answer.index, files);
    }

    /// A server could otherwise fill the memory of this machine.
    #[tokio::test]
    async fn with_an_index_that_never_ends_is_refused() {
        let line = Line::new();
        let mut request = line.send(compare("a")).await.unwrap();
        let part: Vec<_> = many_files(1000).into_iter().collect();
        for _ in 0..200 {
            line.reply(&request, Reply::IndexPart(part.clone()));
        }
        assert_eq!(code(request.answer().await), "server-index-too-large");
        let State::Open(open) = &*line.requests.lock() else {
            panic!("the connection has ended");
        };
        let waiting = open.waiting.first_key_value().unwrap().1;
        assert!(waiting.answer.index.is_empty(), "the parts are still there");
    }

    /// A server could otherwise send them for ever.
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

    #[tokio::test]
    async fn to_nothing_is_ignored() {
        let line = Line::new();
        let mut request = line.send(compare("a")).await.unwrap();
        line.requests.receive(Frame {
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
        line.requests.end("the reason".to_owned());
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

/// The server ends the connection when a client sends more than this without an answer.
mod room {
    use super::*;

    /// Sends parts of files to a sync until there is no room.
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
        let sent = std::iter::from_fn(|| sent.try_recv().ok());
        sent.map(|frame| frame.message.weight()).sum()
    }

    #[tokio::test(start_paused = true)]
    async fn is_limited_for_each_sync() {
        let mut line = Line::new();
        let requests = fill(&line, "a").await;
        let sent = weight(&mut line.sent);
        assert!(sent <= MAX_UNANSWERED);
        assert!(sent + part("a").weight() > MAX_UNANSWERED);

        // Another sync still has room, and an answer makes some.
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
        // The server does not count these.
        line.send(Request::ListSyncs).await.unwrap();
    }

    /// It makes the room for the others.
    #[tokio::test(start_paused = true)]
    async fn is_always_there_to_give_up_a_file() {
        let line = Line::with_capacity(10_000);
        let mut waiting = Vec::new();
        for number in 0..10 {
            let sync = format!("sync-{number}");
            waiting.extend(fill(&line, &sync).await);
            // Smaller requests take what is left.
            let compare = compare(&sync);
            while let Ok(sent) = timeout_at(Instant::now(), line.send(compare.clone())).await {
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

    /// The server still has the request, whatever happened to the command.
    #[tokio::test(start_paused = true)]
    async fn stays_taken_when_nobody_waits_for_the_answer() {
        let line = Line::new();
        let requests = fill(&line, "a").await;
        let id = requests[0].id;
        drop(requests);
        let send = timeout_at(Instant::now(), line.send(part("a"))).await;
        assert!(send.is_err(), "the server would end the connection");
        let message = Reply::Changed {
            failed: Vec::new(),
            overwritten: Vec::new(),
        };
        line.requests.receive(Frame {
            request_id: id,
            message,
        });
        line.send(part("a")).await.unwrap();
    }
}

/// The line still works in all of these, so only the lack of progress can end a wait.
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
                line.requests.receive(Frame {
                    request_id: 1,
                    message: Reply::Working,
                });
            }
            sleep(ALMOST).await;
            line.requests.receive(Frame {
                request_id: 1,
                message: Reply::IndexEqual,
            });
        };
        let (answered, ()) = tokio::join!(request.answer(), work);
        assert_eq!(answered.unwrap().0, Reply::IndexEqual);
    }

    /// A slow line carries the requests of all syncs one after the other. The last one can arrive long
    /// after we sent it.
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
            line.requests.receive(Frame {
                request_id: id,
                message: Reply::IndexEqual,
            });
        };
        let (answered, ()) = tokio::join!(last.answer(), server);
        assert_eq!(answered.unwrap().0, Reply::IndexEqual);
    }

    /// Another sync that works must not keep a stuck one alive for ever.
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

    /// The server has a request for which it has sent any reply, so the line needs no more time.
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

    /// The server would otherwise keep the file. The line can take long for what is in the queue before.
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
            line.requests.receive(Frame {
                request_id: id,
                message: Reply::Failed(Failure(String::new())),
            });
        };
        let (answered, ()) = tokio::join!(request.answer_without_limit(), server);
        assert!(answered.is_ok());
    }
}

/// The server only prepares a large file until its end arrives.
#[tokio::test]
async fn only_the_end_of_a_large_file_is_an_unfinished_change() {
    let line = Line::new();
    let sync = key("my-project");
    let entry = Entry::file(crate::sync::index::ContentId::of(b""));
    let start = Request::StartFile {
        key: sync.clone(),
        number: 1,
        path: "file".to_owned().try_into().unwrap(),
        size: 1,
        transfer: crate::protocol::message::Transfer::Whole,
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
    assert!(line.requests.finish_changes(&sync.name).await);
    let end = Request::EndFile {
        key: sync.clone(),
        entry,
    };
    line.send(end).await.unwrap();
    line.requests.end("reason".to_owned());
    assert_eq!(line.requests.unfinished_changes(), [sync.name].into());
}
