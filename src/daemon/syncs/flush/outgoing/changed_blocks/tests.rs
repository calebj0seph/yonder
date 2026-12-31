use std::{
    fs::{self, File},
    ops::Range,
    thread,
    time::SystemTime,
};

use super::*;
use crate::{
    daemon::{
        local::LocalDirectory,
        syncs::flush::{
            outgoing::{
                Outgoing, Sent, Unread,
                tests::{CHANGED, Place, path},
            },
            plan::{CopySource, Plan},
            tests::TIME_LIMIT,
        },
    },
    protocol::message::MAX_FINISHED_FILES,
    sync::{
        blocks::tests::{list_of, noise},
        index::ContentId,
        path::WirePath,
        source::{Stat, tests::plain_file},
    },
};

const LENGTH: usize = 8192;

/// What the simulated server has received.
#[derive(Default)]
struct Received {
    /// Path and size of each version that the client asked to compare.
    asked: Vec<(WirePath, u64)>,
    started: Vec<Started>,
    end: Option<Entry>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct Started {
    size: u64,
    block_length: u64,
    copies: Vec<CopiedBlocks>,
    content: Vec<u8>,
}

impl Received {
    /// Returns the only file that was started.
    fn file(&self) -> &Started {
        let [file] = &*self.started else {
            panic!("{} files", self.started.len());
        };
        file
    }
}

/// Sends file `a` to a simulated server that replies to a question about its blocks with `answer`.
fn send(place: &Place, answer: Option<BlockList>) -> (Sent, Received) {
    let (sender, plan, queues) = place.sender(CHANGED, &["a"], true, 1);
    let sending = thread::spawn(move || sender.send(plan).unwrap());

    let mut queues = queues;
    let mut received = Received::default();
    while let Some(Outgoing { request, .. }) = queues.outgoing.blocking_recv() {
        match request {
            Request::ListBlocks { path, size, .. } => {
                received.asked.push((path, size));
                let list = answer.clone().map(|list| Arc::new(list).into());
                queues.answers.blocking_send(list).unwrap();
            }
            Request::StartFile {
                size,
                block_length,
                copies,
                ..
            } => received.started.push(Started {
                size,
                block_length,
                copies,
                content: Vec::new(),
            }),
            Request::FileData { content, .. } => {
                let file = received.started.last_mut().unwrap();
                file.content.extend(content.decompress().unwrap());
            }
            Request::EndFile { entry, .. } => received.end = Some(entry),
            Request::PlaceFiles { first, .. } => assert_eq!(first, 1),
            request => panic!("{request:?}"),
        }
    }

    (sending.join().unwrap(), received)
}

/// Returns the file that a server gets from `file` when it has the version `old`.
fn rebuild(old: &[u8], file: &Started) -> Vec<u8> {
    let mut new = vec![0; file.size as usize];
    let mut sent = &*file.content;
    for range in missing_ranges(&file.copies, file.size, file.block_length).unwrap() {
        let length = (range.end - range.start) as usize;
        new[range.start as usize..][..length].copy_from_slice(sent.split_off(..length).unwrap());
    }
    assert!(sent.is_empty());

    for copy in &file.copies {
        let start = u64::from(copy.first) * file.block_length;
        let end = start + u64::from(copy.count) * file.block_length;
        let range = start as usize..end.min(file.size) as usize;
        new[range.clone()].copy_from_slice(&old[copy.from as usize..][..range.len()]);
    }
    new
}

/// Compares `new` with the server's version `old` through a list with blocks of `block_length`, and expects
/// that the server gets `new` from at most `most` bytes.
#[track_caller]
fn expect_sent(old: &[u8], new: &[u8], block_length: usize, most: Range<usize>) {
    let place = Place::new();
    place.write("a", new);
    // The scan keeps a list of each file that it reads, with the shortest blocks that fit the file.
    let ours = list_of(new, LENGTH as u64);
    place.recent_lists.add(ContentId::of(new), ours);
    let (sent, received) = send(&place, Some(list_of(old, block_length as u64)));

    assert_eq!(sent.newer, []);
    assert_eq!(received.asked, [(path("a"), new.len() as u64)]);
    assert_eq!(received.end, Some(plain_file(new)));

    let file = received.file();
    assert_eq!(file.block_length, block_length as u64);
    assert!(rebuild(old, file) == new);
    assert!(most.contains(&file.content.len()), "{}", file.content.len());
}

#[test]
fn only_the_blocks_that_the_server_lacks_are_sent() {
    let old = noise(1, 1_000_000);
    expect_sent(&old, &old, LENGTH, 0..1);

    let mut new = old.clone();
    new[500_000] ^= 1;
    expect_sent(&old, &new, LENGTH, LENGTH..LENGTH + 1);

    new.splice(200_000..200_000, noise(2, 1000));
    new.drain(800_000..800_100);
    expect_sent(&old, &new, LENGTH, LENGTH..10 * LENGTH);

    expect_sent(&noise(3, 1_000_000), &new, LENGTH, new.len()..new.len() + 1);
}

/// The server has a much larger version, whose blocks are longer. They can also be longer than a message.
#[test]
fn the_server_chooses_longer_blocks_for_a_larger_version() {
    let old = noise(1, 3_000_000);
    let mut new = old[..2_000_000].to_vec();
    new[1_000_000] ^= 1;
    for length in [16_384, 524_288] {
        // The last block is not complete, because the new version is shorter.
        expect_sent(&old, &new, length, length..2 * length);
    }
}

#[test]
fn a_file_is_sent_completely_without_a_usable_list() {
    let content = noise(1, 300_000);
    let mut invalid = list_of(&content, LENGTH as u64);
    invalid.cut();

    for answer in [None, Some(invalid)] {
        let place = Place::new();
        place.write("a", &content);
        let (_, received) = send(&place, answer);

        let file = received.file();
        assert_eq!(file.copies, []);
        assert!(file.content == content);
        assert_eq!(received.end, Some(plain_file(&content)));
    }
}

/// The server would refuse the file, because it would have too many blocks.
#[test]
fn a_list_with_blocks_too_short_for_the_file_is_not_used() {
    let place = Place::new();
    let old = noise(2, 300_000);
    let id = ContentId::of(&old);
    let list = list_of(&old, LENGTH as u64);
    place.recent_lists.add(id, list.clone());

    place.write("a", &noise(1, 300_000));
    let (mut sender, mut plan, queues) = place.sender(CHANGED, &["a"], true, 10);
    let put = &mut plan.puts[0];
    put.server_content = Some(id);
    put.seen.as_mut().unwrap().size = 1_000_000_000;
    queues
        .answers
        .try_send(Some(Arc::new(list).into()))
        .unwrap();

    sender.learn_server_blocks(&plan.puts).unwrap();
    assert!(sender.server_blocks.is_empty());
}

mod the_server_is_not_asked {
    use super::*;

    /// Creates a plan for a changed file, applies `change` to it, and returns whether the client asks.
    fn is_asked(size: usize, change: impl FnOnce(&mut PlannedPut, &Place)) -> bool {
        let place = Place::new();
        place.write("a", &noise(1, size));
        let (mut sender, mut plan, mut queues) = place.sender(CHANGED, &["a"], true, 10);
        change(&mut plan.puts[0], &place);
        queues.answers.try_send(None).unwrap();

        sender.learn_server_blocks(&plan.puts).unwrap();
        queues.outgoing.try_recv().is_ok()
    }

    /// Keeps the list of the version that the server has.
    fn remember(put: &mut PlannedPut, place: &Place, block_length: u64) {
        let old = noise(2, 300_000);
        let id = ContentId::of(&old);
        place.recent_lists.add(id, list_of(&old, block_length));
        put.server_content = Some(id);
    }

    #[test]
    fn about_a_version_that_we_know() {
        assert!(!is_asked(300_000, |put, place| remember(put, place, 8192)));
        // Longer blocks are fine, because the client reads its own version with the same length.
        assert!(!is_asked(300_000, |put, place| remember(
            put, place, 65_536
        )));
    }

    #[test]
    fn about_a_file_that_is_not_compared() {
        let size = MIN_COMPARED as usize;
        assert!(is_asked(size, |_, _| {}));
        assert!(!is_asked(size - 1, |_, _| {}));
        assert!(!is_asked(size, |put, _| put.replaces_file = false));
        assert!(!is_asked(size, |put, _| put.has_content = true));
        assert!(!is_asked(size, |put, _| {
            put.copied_from = Some(CopySource {
                path: path("b"),
                is_last_use: false,
            });
        }));
        assert!(!is_asked(size, |put, _| {
            put.entry = Entry::Symlink(ContentId([0; 32]));
        }));
    }
}

/// Each file would otherwise wait for a round trip of its own.
#[test]
fn the_questions_about_a_group_come_before_its_first_file() {
    let place = Place::new();
    for name in ["a", "b", "c"] {
        place.write(name, &noise(1, 100_000));
    }
    let (sender, plan, queues) = place.sender(CHANGED, &["a", "b", "c"], true, 1);
    let sending = thread::spawn(move || sender.send(plan).unwrap());

    let mut queues = queues;
    let mut steps = Vec::new();
    while let Some(Outgoing { step, .. }) = queues.outgoing.blocking_recv() {
        if step == Step::ListBlocks {
            queues.answers.blocking_send(None).unwrap();
        }
        steps.push(step);
    }
    sending.join().unwrap();

    let file = |number| [Step::StartFile(number), Step::FilePart, Step::EndFile];
    let expected = [
        &[Step::ListBlocks; 3][..],
        &file(1),
        &file(2),
        &file(3),
        &[Step::PlaceFiles],
    ]
    .concat();
    assert_eq!(steps, expected);
}

#[test]
fn a_group_has_a_limited_number_of_large_files_and_bytes() {
    let group = |sizes: &[Option<u64>]| {
        let puts: Vec<_> = sizes
            .iter()
            .map(|size| PlannedPut {
                path: path("a"),
                entry: CHANGED,
                replaces_file: true,
                has_content: false,
                server_content: None,
                seen: size.map(|size| Stat { size, modified: 0 }),
                copied_from: None,
            })
            .collect();
        group_length(&puts)
    };

    assert_eq!(group(&[]), 0);
    assert_eq!(group(&[None; 1000]), 1000);
    assert_eq!(group(&[Some(1); 100]), MAX_FINISHED_FILES);
    assert_eq!(group(&[None, Some(FULL_SIZE - 1), None, Some(1), None]), 4);
    assert_eq!(group(&[Some(FULL_SIZE); 2]), 1);
}

mod a_file_that_changes {
    use super::*;

    /// Changes `a` after the scan found `old` there, and sends it to a server that has `theirs`.
    fn send_changed(theirs: &[u8], old: &[u8], change: impl FnOnce(&Place)) -> (Sent, Received) {
        let place = Place::new();
        place.write("a", old);
        let ours = list_of(old, LENGTH as u64);
        place.recent_lists.add(ContentId::of(old), ours);
        let (sender, plan, queues) = place.sender(CHANGED, &["a"], true, 1000);
        change(&place);

        let list = Arc::new(list_of(theirs, LENGTH as u64));
        queues.answers.try_send(Some(list.into())).unwrap();
        let sent = sender.send(plan).unwrap();

        let mut queues = queues;
        let mut received = Received::default();
        while let Ok(Outgoing { request, .. }) = queues.outgoing.try_recv() {
            match request {
                Request::StartFile { size, .. } => received.started.push(Started {
                    size,
                    block_length: 0,
                    copies: Vec::new(),
                    content: Vec::new(),
                }),
                Request::EndFile { entry, .. } => received.end = Some(entry),
                _ => {}
            }
        }
        (sent, received)
    }

    #[test]
    fn after_the_scan_is_not_announced() {
        let old = noise(1, 300_000);
        // The client still has the only block that this server lacks.
        let mut similar = old.clone();
        similar[0] ^= 1;
        for theirs in [&similar, &noise(5, 100_000)] {
            for new in [noise(2, 300_000), noise(1, 299_999)] {
                let change = |place: &Place| {
                    place.write("a", &new);
                    let file = File::options().write(true).open(place.root().join("a"));
                    file.unwrap().set_modified(SystemTime::UNIX_EPOCH).unwrap();
                };
                let (sent, received) = send_changed(theirs, &old, change);
                assert_eq!(received.started, []);
                assert_eq!(sent.unread, [(path("a"), Unread::Changing)]);
                assert_eq!(sent.given_up, []);
            }
        }
    }

    /// Another program can append to a log all the time.
    #[test]
    fn only_by_growing_arrives_as_the_scan_saw_it() {
        let old = noise(1, 300_000);
        let grown = [&*old, b"more"].concat();
        let (sent, received) = send_changed(&noise(5, 100_000), &old, |place| {
            place.write("a", &grown);
        });
        assert_eq!(received.file().size, 300_000);
        assert_eq!(received.end, Some(plain_file(&old)));
        assert_eq!(sent.unread, []);
    }

    /// Otherwise the server would receive a mix of two versions of the file.
    #[test]
    fn while_it_is_sent_is_given_up() {
        let place = Place::new();
        let content = noise(1, 600_000);
        place.write("a", &content);
        let known = LocalDirectory::find(&place.root()).unwrap();
        let (root, mut other) = (known.path(), content);
        *other.last_mut().unwrap() ^= 1;

        // The list is known, so the first read is that of the first part to send.
        let change = {
            let file = root.join("a");
            move |moment| {
                if moment == Moment::FileRead {
                    fs::write(&file, &other).unwrap();
                }
            }
        };
        test_moments::set(root, Some(Arc::new(change)));
        let (sent, received) = send(&place, Some(list_of(&noise(2, 100_000), LENGTH as u64)));
        test_moments::set(root, None);

        assert_eq!(received.file().size, 600_000);
        assert_eq!(received.end, None);
        assert_eq!(sent.unread, [(path("a"), Unread::Changing)]);
        assert_eq!(sent.given_up, [path("a")]);
    }
}

/// The reply to an earlier part already gives the reason of the refusal, so the rest of the file is not sent.
#[test]
fn the_blocks_end_early_when_the_server_refuses_the_file() {
    let place = Place::new();
    place.write("a", &noise(1, 3_000_000));
    let (sender, plan, queues) = place.sender(CHANGED, &["a"], true, 1);
    let sending = thread::spawn(move || sender.send(plan).unwrap());

    let mut queues = queues;
    let mut part_count = 0;
    while let Some(Outgoing { step, .. }) = queues.outgoing.blocking_recv() {
        match step {
            Step::ListBlocks => {
                let list = Arc::new(list_of(&noise(2, 100_000), LENGTH as u64));
                queues.answers.blocking_send(Some(list.into())).unwrap();
            }
            Step::StartFile(_) => {}
            Step::FilePart => {
                // Up to two extra messages can already be in the queue or waiting to enter it.
                place.refuse(1);
                part_count += 1;
            }
            step => panic!("{step:?}"),
        }
    }

    sending.join().unwrap();
    assert!((1..=3).contains(&part_count), "{part_count}");
}

/// Otherwise the reader thread would hold the file open forever, because a message already queued when the
/// connection breaks can remain buffered.
#[test]
fn a_lost_connection_ends_the_wait_for_an_answer() {
    let place = Place::new();
    place.write("a", &noise(1, 300_000));
    let (sender, plan, queues) = place.sender(CHANGED, &["a"], true, 1000);

    let (ended, end) = std::sync::mpsc::channel();
    thread::spawn(move || ended.send(sender.send(plan)).unwrap());

    drop(queues.answers);
    let sent = end.recv_timeout(TIME_LIMIT).unwrap();
    assert_eq!(sent.unwrap_err(), Interrupted::Closed);

    drop(queues.outgoing);
}

/// A caller can be waiting for the reader thread to exit, for example when stopping the sync.
#[test]
fn a_file_that_nobody_wants_any_more_is_not_compared() {
    let place = Place::new();
    let content = noise(1, 300_000);
    place.write("a", &content);
    let (sender, plan, queues): (_, Plan, _) = place.sender(CHANGED, &["a"], true, 1);
    drop(queues);

    let file = File::open(place.root().join("a")).unwrap();
    let theirs = list_of(&content, LENGTH as u64);
    let compared = sender.compare(&plan.puts[0], &file, &theirs);
    assert!(matches!(
        compared,
        Err(Failure::Interrupted(Interrupted::Closed))
    ));
}
