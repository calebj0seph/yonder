use super::*;
use crate::{
    protocol::{content::MAX_CONTENT_LENGTH, frame::MAX_FRAME_LENGTH},
    sync::index::ContentId,
};

fn with_removals(count: usize) -> Changes {
    let path = WirePath::try_from("file".to_owned()).unwrap();
    Changes {
        removals: vec![Removal::Remove(path); count],
        puts: Vec::new(),
        contents: Compressed::new(b""),
    }
}

#[test]
fn a_message_can_have_the_largest_number_of_changes() {
    let changes = with_removals(MAX_CHANGES);
    let encoded = postcard::to_stdvec(&changes).unwrap();
    assert_eq!(postcard::from_bytes(&encoded), Ok(changes));
}

/// Otherwise the connection would end at every attempt to send such a message.
#[test]
fn the_largest_message_fits_into_a_frame() {
    let mut contents = vec![0; MAX_CONTENT_LENGTH];
    getrandom::fill(&mut contents).unwrap();
    // No name in a path can be as long as all of it.
    let half = MAX_PATHS_LENGTH / MAX_CHANGES / 2;
    let put = |number| Put {
        path: format!("{number:0half$}/{number:0half$}")
            .try_into()
            .unwrap(),
        entry: Entry::file(ContentId([255; 32])),
        source: ContentSource::Sent(u32::MAX),
    };

    let changes = Changes {
        removals: Vec::new(),
        puts: (0..MAX_CHANGES).map(put).collect(),
        contents: Compressed::new(&contents),
    };
    let length = postcard::to_stdvec(&changes).unwrap().len();
    assert!(length + 1024 < MAX_FRAME_LENGTH, "{length}");
    // A client gives up if nothing arrives for a minute, and some lines carry only 14 kB/s.
    assert!(length / 14_000 < 60, "{length}");
}

#[test]
fn a_message_with_one_change_more_is_refused() {
    let encoded = postcard::to_stdvec(&with_removals(MAX_CHANGES + 1)).unwrap();
    assert!(postcard::from_bytes::<Changes>(&encoded).is_err());
}
