use super::*;
use crate::protocol::frame::MAX_FRAME_LENGTH;

#[test]
fn a_set_has_the_chunks_that_were_added() {
    let mut set = ChunkSet::default();
    let positions = [0, 7, 8, 30];
    for position in positions {
        set.insert(position);
    }

    let found = (0..1000).filter(|position| set.contains(*position));
    assert!(found.eq(positions));
}

#[test]
fn a_set_of_the_longest_recipe_fits_into_a_frame() {
    let mut set = ChunkSet::default();
    set.insert(1024 * 1024 - 1);
    let encoded = postcard::to_stdvec(&set).unwrap();
    assert!(encoded.len() < MAX_FRAME_LENGTH / 2);
}
