//! Compact forms of directions, to compare many of them quickly.
//!
//! A code has 4 bits for each number instead of 32. It gives an estimate of a cosine and how far
//! that can be off, so that only few vectors must then be compared exactly. The method is that of
//! RaBitQ (<https://arxiv.org/abs/2405.12497>): all directions are turned the same random way
//! first. After that no data is special, and the error follows from how well a code fits.
//!
//! Codes are only kept in memory, so all of this can be changed.

use rand::{rngs::StdRng, Rng, SeedableRng};

/// How many numbers are compared at once. Directions are filled up with zeros to a multiple.
const LANES: usize = 64;
const CODE_LANES: usize = LANES / 2;
/// The middle of the numbers 0 to 15.
const MIDDLE: f32 = 7.5;
/// The distance between two of the 16 levels, for numbers with a mean square of 1. This one has
/// the smallest error if they are normally distributed, which they are after turning.
const STEP: f32 = 0.335;
/// How many standard deviations an estimate can be off. The chance of more is below 1 in a
/// million.
const DEVIATIONS: f32 = 5.0;
/// More than what rounding can add up to.
const ROUNDING: f32 = 1e-5;

/// What is needed besides the code for an estimate.
#[derive(Debug, Clone, Copy)]
pub struct Fit {
    /// Turns the product with a code into one with the direction. 0 for all zeros.
    scale: f32,
    /// The standard deviation of the error.
    deviation: f32,
}

/// Turns directions of one length.
pub struct Turn {
    len: usize,
    signs: Vec<f32>,
}

/// With 2, errors were larger than expected if all directions only had a few numbers that aren't 0.
const ROUNDS: usize = 3;

/// How long the code of a direction with this many numbers is.
pub fn code_len(dimensions: usize) -> usize {
    dimensions.next_multiple_of(LANES) / 2
}

impl Turn {
    /// The same for every direction with this many numbers.
    pub fn new(dimensions: usize) -> Turn {
        let len = dimensions.next_multiple_of(LANES);
        let mut rng = StdRng::seed_from_u64(len as u64);
        let signs = (0..len * ROUNDS).map(|_| if rng.gen() { 1.0 } else { -1.0 });
        Turn {
            len,
            signs: signs.collect(),
        }
    }

    /// Changes neither lengths nor the angles between directions.
    #[inline(always)]
    fn apply(&self, direction: &[f32]) -> Vec<f32> {
        let mut turned = direction.to_vec();
        turned.resize(self.len, 0.0);
        let mut other = vec![0.0; self.len];
        // The largest power of two that fits. Together, the first and the last ones are all.
        let block = 1 << self.len.ilog2();
        for signs in self.signs.chunks_exact(self.len) {
            for (number, sign) in turned.iter_mut().zip(signs) {
                *number *= sign;
            }
            mix(&mut turned[..block], &mut other);
            if block < self.len {
                mix(&mut turned[self.len - block..], &mut other);
                // The two can have little in common.
                let half = self.len / 2;
                let (first, last) = turned.split_at_mut(half);
                add_and_subtract(first, last);
                turned.iter_mut().for_each(|n| *n *= 0.5f32.sqrt());
            }
        }
        turned
    }

    /// Appends the code.
    pub fn encode(&self, direction: &[f32], codes: &mut Vec<u8>) -> Fit {
        #[cfg(target_arch = "x86_64")]
        if is_x86_feature_detected!("avx2") {
            // SAFETY: the processor has AVX2.
            return unsafe { self.encode_avx2(direction, codes) };
        }
        self.encode_anywhere(direction, codes)
    }

    /// The same, compiled to instructions that take more numbers at once.
    #[cfg(target_arch = "x86_64")]
    #[target_feature(enable = "avx2")]
    fn encode_avx2(&self, direction: &[f32], codes: &mut Vec<u8>) -> Fit {
        self.encode_anywhere(direction, codes)
    }

    #[inline(always)]
    fn encode_anywhere(&self, direction: &[f32], codes: &mut Vec<u8>) -> Fit {
        let turned = self.apply(direction);
        let per_level = (self.len as f32).sqrt() / STEP;
        // Separate sums, because the processor can only add those at once.
        let (mut products, mut squares) = ([0.0; LANES], [0.0; LANES]);
        for numbers in turned.as_chunks::<LANES>().0 {
            let mut levels = [0; LANES];
            for lane in 0..LANES {
                let level = (numbers[lane] * per_level + 8.0).clamp(0.0, 15.0) as i32;
                let value = level as f32 - MIDDLE;
                products[lane] += numbers[lane] * value;
                squares[lane] += value * value;
                levels[lane] = level as u8;
            }
            let (low, high) = levels.split_at(CODE_LANES);
            codes.extend(low.iter().zip(high).map(|(low, high)| low | high << 4));
        }
        let (product, square) = (products.iter().sum::<f32>(), squares.iter().sum::<f32>());
        if product <= 0.0 {
            return Fit {
                scale: 0.0,
                deviation: 0.0,
            };
        }
        let cosine_square = (product * product / square).min(1.0);
        Fit {
            scale: 1.0 / product,
            deviation: ((1.0 - cosine_square) / cosine_square / (self.len - 1) as f32).sqrt(),
        }
    }

    pub fn query(&self, direction: &[f32]) -> Query {
        let turned = self.apply(direction);
        let most = turned.iter().fold(0.0, |most: f32, n| most.max(n.abs()));
        let step = if most == 0.0 { 1.0 } else { most / 127.0 };
        let numbers: Vec<i8> = turned.iter().map(|n| (n / step).round() as i8).collect();
        let off = |(n, rounded): (&f32, &i8)| (n - f32::from(*rounded) * step).powi(2);
        let error: f32 = turned.iter().zip(&numbers).map(off).sum();
        Query {
            step,
            sum: numbers.iter().map(|n| i32::from(*n)).sum(),
            deviation: (error / self.len as f32).sqrt(),
            numbers,
        }
    }
}

/// A Hadamard transform, which spreads each number over all others. Each step puts the results in
/// another order, so that all steps can use the fast instructions for many numbers at once.
#[inline(always)]
fn mix(numbers: &mut [f32], other: &mut [f32]) {
    let other = &mut other[..numbers.len()];
    let scale = 0.5f32.sqrt();
    let step = |from: &[f32], to: &mut [f32]| {
        let (first, last) = from.split_at(from.len() / 2);
        let pairs = to.as_chunks_mut::<2>().0.iter_mut();
        for ((pair, a), b) in pairs.zip(first).zip(last) {
            *pair = [(a + b) * scale, (a - b) * scale];
        }
    };
    for _ in 0..numbers.len().ilog2() / 2 {
        step(numbers, other);
        step(other, numbers);
    }
    if numbers.len().ilog2() % 2 == 1 {
        step(numbers, other);
        numbers.copy_from_slice(other);
    }
}

#[inline(always)]
fn add_and_subtract(a: &mut [f32], b: &mut [f32]) {
    for (a, b) in a.iter_mut().zip(b) {
        (*a, *b) = (*a + *b, *a - *b);
    }
}

/// A direction to compare codes with.
pub struct Query {
    /// The turned direction in steps of `step`.
    numbers: Vec<i8>,
    step: f32,
    sum: i32,
    /// The standard deviation of the error from rounding to steps.
    deviation: f32,
}

impl Query {
    /// An estimate of the cosine, and how far it can be off.
    pub fn estimate(&self, code: &[u8], fit: Fit) -> (f64, f64) {
        let product = product(&self.numbers, code) as f32 - MIDDLE * self.sum as f32;

        (
            f64::from(product * self.step * fit.scale),
            f64::from(DEVIATIONS * (fit.deviation + self.deviation) + ROUNDING),
        )
    }
}

/// The sum of the products of the numbers with those of the code.
fn product(numbers: &[i8], code: &[u8]) -> i32 {
    #[cfg(target_arch = "x86_64")]
    if is_x86_feature_detected!("avx2") {
        // SAFETY: the processor has AVX2.
        return unsafe { product_avx2(numbers, code) };
    }
    product_anywhere(numbers, code)
}

fn product_anywhere(numbers: &[i8], code: &[u8]) -> i32 {
    let (numbers, codes) = (numbers.as_chunks::<LANES>().0, code.as_chunks().0);
    let mut sum = 0;
    for (numbers, code) in numbers.iter().zip(codes) {
        let code: &[u8; CODE_LANES] = code;
        for lane in 0..CODE_LANES {
            let (low, high) = (i16::from(code[lane] & 15), i16::from(code[lane] >> 4));
            sum += i32::from(i16::from(numbers[lane]) * low);
            sum += i32::from(i16::from(numbers[CODE_LANES + lane]) * high);
        }
    }
    sum
}

/// About 10 times as fast. This is where searches spend most of their time.
#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx2")]
fn product_avx2(numbers: &[i8], code: &[u8]) -> i32 {
    use std::arch::x86_64::*;

    let (numbers, codes) = (numbers.as_chunks::<LANES>().0, code.as_chunks().0);
    let (low_bits, ones) = (_mm256_set1_epi8(15), _mm256_set1_epi16(1));
    let mut sums = _mm256_setzero_si256();
    for (numbers, code) in numbers.iter().zip(codes) {
        let code: &[u8; CODE_LANES] = code;
        let (first, last) = numbers.split_at(CODE_LANES);
        // SAFETY: each of the three has 32 bytes, and they need not be aligned.
        let (first, last, code) = unsafe {
            (
                _mm256_loadu_si256(first.as_ptr().cast()),
                _mm256_loadu_si256(last.as_ptr().cast()),
                _mm256_loadu_si256(code.as_ptr().cast()),
            )
        };
        let low = _mm256_and_si256(code, low_bits);
        let high = _mm256_and_si256(_mm256_srli_epi16::<4>(code), low_bits);
        // Up to 4 * 15 * 128 in 16 bits, so nothing overflows.
        let products = _mm256_add_epi16(
            _mm256_maddubs_epi16(low, first),
            _mm256_maddubs_epi16(high, last),
        );
        sums = _mm256_add_epi32(sums, _mm256_madd_epi16(products, ones));
    }
    let mut lanes = [0; 8];
    // SAFETY: it has 32 bytes, and need not be aligned.
    unsafe { _mm256_storeu_si256(lanes.as_mut_ptr().cast(), sums) };
    lanes.iter().sum()
}

#[cfg(test)]
mod tests {
    use super::super::vector::{cosine, Vector};
    use super::*;

    fn normal(rng: &mut StdRng) -> f32 {
        (0..12).map(|_| rng.gen::<f32>()).sum::<f32>() - 6.0
    }

    fn direction(numbers: Vec<f32>) -> Vec<f32> {
        Vector::new(numbers).unwrap().direction()
    }

    #[test]
    fn turning_keeps_lengths_and_angles() {
        let mut rng = StdRng::seed_from_u64(1);
        for len in [129, 192, 256, 768, 1000, 1536, Vector::MAX_LEN] {
            let mut random = || direction((0..len).map(|_| normal(&mut rng)).collect());
            let (a, b) = (random(), random());
            let turn = Turn::new(len);
            let (turned_a, turned_b) = (turn.apply(&a), turn.apply(&b));
            assert!((cosine(&turned_a, &turned_b) - cosine(&a, &b)).abs() < 1e-5);
            let square: f32 = turned_a.iter().map(|n| n * n).sum();
            assert!((square - 1.0).abs() < 1e-4, "{len}: {square}");
        }
    }

    /// The allowed error is right for ordinary data and for data that is far from random.
    #[test]
    fn estimates_are_as_close_as_they_say() {
        let mut rng = StdRng::seed_from_u64(2);
        type Make = fn(&mut StdRng, usize, usize) -> f32;
        let kinds: [(&str, Make); 6] = [
            ("normal", |rng, _, _| normal(rng)),
            ("few", |rng, _, _| f32::from(rng.gen_bool(0.02)) + 1e-4),
            ("signs", |rng, _, _| if rng.gen() { 1.0 } else { -1.0 }),
            ("similar", |rng, i, _| i as f32 + normal(rng)),
            ("first", |rng, i, _| if i < 20 { normal(rng) } else { 0.0 }),
            ("one", |rng, i, n| {
                f32::from(i == n % 8) + 1e-3 * normal(rng)
            }),
        ];
        for len in [129, 768, 1536] {
            let turn = Turn::new(len);
            for (kind, make) in kinds {
                let mut random = |n| direction((0..len).map(|i| make(&mut rng, i, n)).collect());
                let queries: Vec<_> = (0..10).map(&mut random).collect();
                let coded: Vec<_> = queries.iter().map(|q| turn.query(q)).collect();
                let (mut squares, mut count) = (0.0, 0.0);
                for n in 0..100 {
                    let vector = random(n);
                    let mut code = Vec::new();
                    let fit = turn.encode(&vector, &mut code);
                    assert_eq!(code.len(), code_len(len));
                    for (query, coded) in queries.iter().zip(&coded) {
                        let (estimate, margin) = coded.estimate(&code, fit);
                        let error = (estimate - cosine(query, &vector)) / margin;
                        assert!(error.abs() < 1.0, "{len} {kind}: {error}");
                        squares += error * error;
                        count += 1.0;
                    }
                }
                let deviations = f64::sqrt(squares / count) * f64::from(DEVIATIONS);
                assert!(deviations < 1.2, "{len} {kind}: {deviations}");
            }
        }
    }

    #[test]
    fn zeros_are_similar_to_nothing() {
        let turn = Turn::new(200);
        let (zeros, ones) = (vec![0.0; 200], direction(vec![1.0; 200]));
        let mut code = Vec::new();
        let fit = turn.encode(&zeros, &mut code);
        assert_eq!(turn.query(&ones).estimate(&code, fit).0, 0.0);
        let fit = turn.encode(&ones, &mut code);
        let (estimate, margin) = turn.query(&zeros).estimate(&code[code_len(200)..], fit);
        assert!(estimate.abs() < margin);
    }

    #[test]
    fn every_way_to_multiply_gives_the_same() {
        let mut rng = StdRng::seed_from_u64(3);
        for blocks in [1, 2, 12, Vector::MAX_LEN / LANES] {
            for extreme in [false, true] {
                let numbers: Vec<i8> = (0..blocks * LANES)
                    .map(|_| if extreme { -127 } else { rng.gen() })
                    .collect();
                let code: Vec<u8> = (0..blocks * CODE_LANES)
                    .map(|_| if extreme { 255 } else { rng.gen() })
                    .collect();
                let expected = product_anywhere(&numbers, &code);
                assert_eq!(product(&numbers, &code), expected);
            }
        }
    }
}
