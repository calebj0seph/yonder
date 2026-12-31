use super::*;
use crate::{
    protocol::{change::MAX_CHANGES, frame::MAX_FRAME_LENGTH},
    sync::{index::ContentId, scan::Reason},
};

#[test]
fn escapes_control_characters_in_the_reason_for_a_failure() {
    let failure = Failure("no space\x1b[2J".to_owned());
    assert_eq!(
        failure.to_string(),
        r#"The server says: "no space\u{1b}[2J""#
    );
}

#[test]
fn shows_only_the_start_of_a_long_reason() {
    let failure = Failure("x".repeat(100_000));
    assert_eq!(failure.text().len(), MAX_EXPLANATION_LENGTH);
}

/// A flush keeps up to 1,000 server failure explanations.
#[test]
fn keeps_only_the_start_of_a_long_reason_from_the_other_side() {
    let sent = Failure("ä".repeat(100_000));
    let received: Failure = postcard::from_bytes(&postcard::to_stdvec(&sent).unwrap()).unwrap();
    assert_eq!(received.0, "ä".repeat(MAX_EXPLANATION_LENGTH));
}

/// A client could otherwise fill the server's memory with recipes that seem small.
#[test]
fn a_recipe_weighs_at_least_what_it_takes_up() {
    let chunk = Chunk {
        content: ContentId([7; 32]),
        length: u32::MAX,
    };
    let recipe = Request::AddToRecipe {
        key: SyncKey {
            name: "my-project".to_owned().try_into().unwrap(),
            id: Id::random(),
        },
        chunks: vec![chunk; 1000],
    };

    let encoded = postcard::to_stdvec(&recipe).unwrap();
    assert!(recipe.weight() >= encoded.len());
}

/// A server keeps the requests that it has not answered in memory.
#[test]
fn the_start_of_a_large_file_weighs_at_least_as_much_as_its_copies() {
    let copy = CopiedBlocks {
        first: 0,
        count: 1,
        from: 0,
    };
    let start = Request::StartFile {
        key: SyncKey {
            name: "my-project".to_owned().try_into().unwrap(),
            id: Id::random(),
        },
        number: 1,
        path: "file".to_owned().try_into().unwrap(),
        size: 1,
        transfer: Transfer::Blocks {
            block_length: 8192,
            copies: vec![copy; 1000],
        },
    };
    assert!(start.weight() >= 1000 * size_of::<CopiedBlocks>());
}

#[test]
fn the_start_of_a_large_file_weighs_at_least_as_much_as_its_path() {
    let long_path: WirePath = "a/"
        .repeat(2000)
        .trim_end_matches('/')
        .to_owned()
        .try_into()
        .unwrap();

    let start = Request::StartFile {
        key: SyncKey {
            name: "my-project".to_owned().try_into().unwrap(),
            id: Id::random(),
        },
        number: 1,
        path: long_path.clone(),
        size: 1,
        transfer: Transfer::whole(1),
    };
    assert!(start.weight() >= long_path.as_str().len());
}

/// A request above the limit could never be sent, and one that weighs less than its frame would let a client
/// fill the server's memory.
#[test]
fn a_full_frame_of_skipped_paths_stays_within_the_limit() {
    let key = SyncKey {
        name: "my-project".to_owned().try_into().unwrap(),
        id: Id::random(),
    };
    for length in [1, 200] {
        let path: WirePath = "a".repeat(length).try_into().unwrap();
        let encoded_length = postcard::to_stdvec(&path).unwrap().len();
        let request = Request::CreateWithCopy {
            key: key.clone(),
            base: key.clone(),
            skipped: vec![path; MAX_FRAME_LENGTH / encoded_length],
        };

        let weight = request.weight();
        assert!(weight <= MAX_UNANSWERED, "{length}: {weight}");
        assert!(weight >= MAX_FRAME_LENGTH, "{length}: {weight}");
    }
}

/// Without this limit, a server could exhaust the client's memory with tiny `LeftOut` entries.
#[test]
fn a_list_of_paths_that_stay_behind_has_a_limit() {
    let left_out = LeftOut {
        path: String::new(),
        reason: Reason::Changing,
        message: String::new(),
    };
    for (count, is_accepted) in [(MAX_CHANGES, true), (MAX_CHANGES + 1, false)] {
        let created = Reply::SyncCreated(vec![left_out.clone(); count]);
        let encoded = postcard::to_stdvec(&created).unwrap();
        let decoded = postcard::from_bytes::<Reply>(&encoded);
        assert_eq!(decoded.is_ok(), is_accepted, "{count}");
    }
}
