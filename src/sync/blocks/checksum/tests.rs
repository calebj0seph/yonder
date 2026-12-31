use super::*;
use crate::sync::blocks::tests::noise;

#[test]
fn a_checksum_has_the_sums_that_the_fields_describe() {
    // The largest bytes show whether a sum overflows.
    for content in [noise(1, 10_000), vec![255; 10_000]] {
        for length in [0, 1, 63, 64, 65, 128, 10_000] {
            let block = &content[..length];
            let distances = (1..=length as u32).rev();
            let expected = Checksum {
                sum: block.iter().map(|byte| u32::from(*byte)).sum(),
                weighted: block
                    .iter()
                    .zip(distances)
                    .fold(0, |sum, (byte, distance)| {
                        sum.wrapping_add(distance.wrapping_mul(u32::from(*byte)))
                    }),
            };
            assert_eq!(Checksum::of(block), expected, "{length}");
        }
    }
}

#[test]
fn a_moved_checksum_equals_a_new_one() {
    let content = noise(1, 30_000);
    for length in [1, 63, 64, 65, 8192] {
        let mut checksum = Checksum::of(&content[..length]);
        for start in 1..content.len() - length {
            checksum.roll(
                content[start - 1],
                content[start + length - 1],
                length as u32,
            );
            assert_eq!(checksum, Checksum::of(&content[start..start + length]));
            if start > 1000 {
                break;
            }
        }
    }
}

#[test]
fn a_block_can_arrive_in_parts() {
    let content = noise(1, 10_000);
    let mut checksum = Checksum::default();
    for part in content.chunks(999) {
        checksum.extend(part);
    }
    assert_eq!(checksum, Checksum::of(&content));
}

#[test]
fn the_order_of_the_bytes_counts() {
    assert_ne!(Checksum::of(b"ab").value(), Checksum::of(b"ba").value());
}
