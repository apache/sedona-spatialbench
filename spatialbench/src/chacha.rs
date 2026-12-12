// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

//! A ChaCha12 random number generator that returns exactly the same numbers as
//! `rand::rngs::StdRng` from rand 0.8, but computes each block only when a word
//! in it is first read.
//!
//! The spatial generators seed a new random number generator for every row and
//! read only a few words from it. `StdRng` computes four ChaCha blocks (64
//! words) whenever its buffer is empty, so most of that work is thrown away.
//! Generated rows depend on these exact numbers, so this type keeps the output
//! stream and the buffer behavior of `StdRng` word for word.

use rand::{Error, RngCore, SeedableRng};

/// Words in one ChaCha block.
const BLOCK_WORDS: usize = 16;

/// Words in the buffer. `StdRng` refills four blocks at a time, and the way
/// `next_u64` reads across a refill depends on this size.
const BUFFER_WORDS: usize = 4 * BLOCK_WORDS;

/// ChaCha12 with the same key setup, block counter and output order as
/// `rand_chacha::ChaCha12Rng`, which is what `StdRng` uses in rand 0.8.
#[derive(Debug, Clone)]
pub struct LazyChaCha12Rng {
    key: [u32; 8],
    buffer: [u32; BUFFER_WORDS],
    /// Block counter of `buffer[0]`.
    buffer_block: u64,
    /// Block counter of the first block after the next refill.
    next_block: u64,
    /// Number of blocks of `buffer` computed so far.
    blocks_ready: usize,
    /// Next word to read from `buffer`. `BUFFER_WORDS` means the buffer is used up.
    index: usize,
}

impl LazyChaCha12Rng {
    /// Starts a new buffer at the next block counter. No block is computed yet.
    #[inline]
    fn refill(&mut self) {
        self.buffer_block = self.next_block;
        self.next_block = self.next_block.wrapping_add(4);
        self.blocks_ready = 0;
    }

    /// Computes the blocks of the buffer up to the one holding word `index`.
    #[inline]
    fn ensure(&mut self, index: usize) {
        while self.blocks_ready <= index / BLOCK_WORDS {
            self.compute_block(self.blocks_ready);
            self.blocks_ready += 1;
        }
    }

    /// Computes block `n` of the buffer.
    #[inline]
    fn compute_block(&mut self, n: usize) {
        let counter = self.buffer_block.wrapping_add(n as u64);
        let k = &self.key;
        let input = [
            0x6170_7865,
            0x3320_646e,
            0x7962_2d32,
            0x6b20_6574,
            k[0],
            k[1],
            k[2],
            k[3],
            k[4],
            k[5],
            k[6],
            k[7],
            counter as u32,
            (counter >> 32) as u32,
            0,
            0,
        ];
        let mut s = input;
        // 12 rounds, as 6 double rounds.
        for _ in 0..6 {
            quarter_round(&mut s, 0, 4, 8, 12);
            quarter_round(&mut s, 1, 5, 9, 13);
            quarter_round(&mut s, 2, 6, 10, 14);
            quarter_round(&mut s, 3, 7, 11, 15);
            quarter_round(&mut s, 0, 5, 10, 15);
            quarter_round(&mut s, 1, 6, 11, 12);
            quarter_round(&mut s, 2, 7, 8, 13);
            quarter_round(&mut s, 3, 4, 9, 14);
        }
        let out = &mut self.buffer[n * BLOCK_WORDS..(n + 1) * BLOCK_WORDS];
        for i in 0..BLOCK_WORDS {
            out[i] = s[i].wrapping_add(input[i]);
        }
    }
}

#[inline(always)]
fn quarter_round(s: &mut [u32; 16], a: usize, b: usize, c: usize, d: usize) {
    s[a] = s[a].wrapping_add(s[b]);
    s[d] = (s[d] ^ s[a]).rotate_left(16);
    s[c] = s[c].wrapping_add(s[d]);
    s[b] = (s[b] ^ s[c]).rotate_left(12);
    s[a] = s[a].wrapping_add(s[b]);
    s[d] = (s[d] ^ s[a]).rotate_left(8);
    s[c] = s[c].wrapping_add(s[d]);
    s[b] = (s[b] ^ s[c]).rotate_left(7);
}

impl RngCore for LazyChaCha12Rng {
    #[inline]
    fn next_u32(&mut self) -> u32 {
        if self.index >= BUFFER_WORDS {
            self.refill();
            self.index = 0;
        }
        let i = self.index;
        self.ensure(i);
        self.index += 1;
        self.buffer[i]
    }

    /// Reads two words, including across a refill, the way
    /// `rand_core::block::BlockRng::next_u64` does.
    #[inline]
    fn next_u64(&mut self) -> u64 {
        let i = self.index;
        if i < BUFFER_WORDS - 1 {
            self.ensure(i + 1);
            self.index += 2;
            (u64::from(self.buffer[i + 1]) << 32) | u64::from(self.buffer[i])
        } else if i >= BUFFER_WORDS {
            self.refill();
            self.ensure(1);
            self.index = 2;
            (u64::from(self.buffer[1]) << 32) | u64::from(self.buffer[0])
        } else {
            self.ensure(i);
            let low = u64::from(self.buffer[i]);
            self.refill();
            self.ensure(0);
            self.index = 1;
            (u64::from(self.buffer[0]) << 32) | low
        }
    }

    /// Fills `dest` with whole words, little endian, and drops the unused bytes
    /// of the last word, the way `rand_core::block::BlockRng::fill_bytes` does.
    fn fill_bytes(&mut self, dest: &mut [u8]) {
        for chunk in dest.chunks_mut(4) {
            let bytes = self.next_u32().to_le_bytes();
            chunk.copy_from_slice(&bytes[..chunk.len()]);
        }
    }

    fn try_fill_bytes(&mut self, dest: &mut [u8]) -> Result<(), Error> {
        self.fill_bytes(dest);
        Ok(())
    }
}

impl SeedableRng for LazyChaCha12Rng {
    type Seed = [u8; 32];

    /// Uses the seed as the 256 bit key, like `rand_chacha::ChaCha12Rng`.
    /// `seed_from_u64` keeps the default implementation from `SeedableRng`,
    /// which is also what `StdRng` uses.
    fn from_seed(seed: Self::Seed) -> Self {
        let mut key = [0u32; 8];
        for (word, bytes) in key.iter_mut().zip(seed.chunks_exact(4)) {
            *word = u32::from_le_bytes(bytes.try_into().expect("4 bytes"));
        }
        Self {
            key,
            buffer: [0; BUFFER_WORDS],
            buffer_block: 0,
            next_block: 0,
            blocks_ready: 0,
            index: BUFFER_WORDS,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rand::rngs::StdRng;
    use rand::Rng;

    fn mix(mut z: u64) -> u64 {
        z = z.wrapping_add(0x9E37_79B9_7F4A_7C15);
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    /// Reads a mix of value types, picked from `seed`, and folds them into one
    /// number. Long runs cross the block and buffer boundaries.
    fn read_mixed<R: Rng>(rng: &mut R, seed: u64) -> u64 {
        let mut acc = 0u64;
        for k in 0..mix(seed) % 150 {
            let value = match mix(seed ^ k) % 6 {
                0 => u64::from(rng.next_u32()),
                1 => rng.next_u64(),
                2 => rng.gen::<f64>().to_bits(),
                3 => u64::from(rng.gen_range(0u8..24)),
                4 => rng.gen_range(3usize..=7) as u64,
                _ => {
                    let mut bytes = [0u8; 7];
                    rng.fill_bytes(&mut bytes);
                    u64::from_le_bytes([
                        bytes[0], bytes[1], bytes[2], bytes[3], bytes[4], bytes[5], bytes[6], 0,
                    ])
                }
            };
            acc = acc.wrapping_mul(31).wrapping_add(value);
        }
        acc
    }

    #[test]
    fn same_numbers_as_std_rng_for_many_seeds() {
        for s in 0..20_000 {
            let seed = mix(s);
            let expected = read_mixed(&mut StdRng::seed_from_u64(seed), seed);
            let actual = read_mixed(&mut LazyChaCha12Rng::seed_from_u64(seed), seed);
            assert_eq!(actual, expected, "seed {seed}");
        }
    }

    #[test]
    fn same_numbers_as_std_rng_over_a_long_stream() {
        let mut expected = StdRng::seed_from_u64(42);
        let mut actual = LazyChaCha12Rng::seed_from_u64(42);
        for k in 0..200_000u64 {
            if k % 3 == 0 {
                assert_eq!(actual.next_u64(), expected.next_u64(), "read {k}");
            } else {
                assert_eq!(actual.next_u32(), expected.next_u32(), "read {k}");
            }
        }
    }
}
