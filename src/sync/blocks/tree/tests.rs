use super::*;
use crate::sync::chunks::tests::noise;

fn hash_blocks(content: &[u8], block_length: usize) -> Vec<BlockHash> {
    let size = content.len() as u64;
    let offsets = (0..).step_by(block_length);
    content
        .chunks(block_length)
        .zip(offsets)
        .map(|(block, offset)| BlockHash::of(block, offset, size))
        .collect()
}

#[test]
fn blocks_combine_to_the_hash_of_the_file() {
    for block_length in [1024, 2048, 8192, 65_536] {
        let around_blocks = [1, 2, 3, 4, 5, 6, 7, 8, 9, 15, 16, 17, 31, 33]
            .into_iter()
            .flat_map(|count| [-1, 0, 1].map(|more| (count * block_length as i64 + more) as usize));
        let sizes = [0, 1, 1023, 1024, 1025]
            .into_iter()
            .chain(around_blocks)
            .chain([block_length + 1024, 3 * block_length + 1025]);

        for size in sizes {
            let content = noise(1, size);
            let combined = combine(&hash_blocks(&content, block_length));
            assert_eq!(
                combined.0,
                *blake3::hash(&content).as_bytes(),
                "{size} bytes, {block_length}"
            );
        }
    }
}

#[test]
fn a_block_can_arrive_in_parts() {
    let content = noise(1, 8192);
    for part_length in [1, 1000, 1024, 5000, 8191] {
        let mut hasher = BlockHasher::new(16_384, 100_000);
        for part in content.chunks(part_length) {
            hasher.update(part);
        }
        assert_eq!(hasher.finish(), BlockHash::of(&content, 16_384, 100_000));
    }
}

#[test]
fn the_same_content_has_another_hash_at_another_position() {
    let content = noise(1, 8192);
    let [first, second] = [0, 8192].map(|offset| BlockHash::of(&content, offset, 100_000));
    assert_ne!(first, second);
}
