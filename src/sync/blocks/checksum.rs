//! Weak checksum of a block that can move through a file byte by byte.

#[cfg(test)]
mod tests;

/// Number of bytes that [`Checksum::extend`] adds up in one loop.
const STEP: usize = 64;

/// Sums over the bytes of a block, as in `rsync`. Different blocks can have the same checksum, so a match
/// only says which block is worth hashing.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Checksum {
    /// Sum of all bytes.
    sum: u32,
    /// Sum of all bytes, each multiplied by its distance from the end of the block.
    weighted: u32,
}

impl Checksum {
    pub fn of(block: &[u8]) -> Self {
        let mut checksum = Self::default();
        checksum.extend(block);
        checksum
    }

    /// Appends `content` to the block.
    pub fn extend(&mut self, content: &[u8]) {
        let (steps, rest) = content.as_chunks::<STEP>();
        for step in steps {
            // The compiler adds up many bytes at once, because the loop has a fixed length and no sum in it
            // depends on the other. Every scan does this with each large file that it reads.
            let mut sum = 0;
            let mut weighted = 0;
            for (position, byte) in step.iter().enumerate() {
                sum += u32::from(*byte);
                weighted += (STEP - position) as u32 * u32::from(*byte);
            }

            self.weighted = self
                .weighted
                .wrapping_add(self.sum.wrapping_mul(STEP as u32))
                .wrapping_add(weighted);
            self.sum = self.sum.wrapping_add(sum);
        }

        for byte in rest {
            self.sum = self.sum.wrapping_add(u32::from(*byte));
            self.weighted = self.weighted.wrapping_add(self.sum);
        }
    }

    /// Moves the block of `length` bytes forward by one byte, so that it loses `first` and gains `next`.
    pub fn roll(&mut self, first: u8, next: u8, length: u32) {
        let first = u32::from(first);
        self.sum = self.sum.wrapping_sub(first).wrapping_add(next.into());
        self.weighted = self
            .weighted
            .wrapping_sub(length.wrapping_mul(first))
            .wrapping_add(self.sum);
    }

    pub fn value(self) -> u32 {
        self.sum ^ self.weighted.rotate_left(16)
    }
}
