//! A vector and how it is stored.
//!
//! All numbers are little-endian, and the attributes are a JSON object or nothing:
//!
//! ```text
//! "VEC1", count u32, count * f32, attributes
//! ```

use serde_json::{Map, Value as Json};

use crate::datastore::Value;
use crate::error::DatastoreError;
use crate::Result;

/// The digit is the version of this layout.
const MARK: &[u8; 4] = b"VEC1";
pub const NUMBER_LEN: usize = 4;
/// Numbers that are multiplied at once. Dividing by it leaves room for the processor to do so.
const LANES: usize = 16;
/// How far `rough_dot` can be off with `Vector::MAX_LEN` numbers.
pub const ROUGH_ERROR: f64 = 1e-3;

/// At least one number. All are finite.
#[derive(Debug, Clone, PartialEq)]
pub struct Vector(Vec<f32>);

impl Vector {
    /// As in Redis. Enough for every known model.
    pub const MAX_LEN: usize = 32 * 1024;

    pub fn new(numbers: Vec<f32>) -> Result<Vector> {
        let is_valid = (1..=Vector::MAX_LEN).contains(&numbers.len())
            && numbers.iter().all(|number| number.is_finite());
        match is_valid {
            true => Ok(Vector(numbers)),
            false => Err(DatastoreError::InvalidVector),
        }
    }

    pub fn from_bytes(bytes: &[u8]) -> Result<Vector> {
        match bytes.as_chunks::<NUMBER_LEN>() {
            (numbers, []) => Vector::new(numbers.iter().map(|b| f32::from_le_bytes(*b)).collect()),
            _ => Err(DatastoreError::InvalidVector),
        }
    }

    pub fn to_bytes(&self) -> Vec<u8> {
        self.0.iter().flat_map(|n| n.to_le_bytes()).collect()
    }

    pub fn numbers(&self) -> &[f32] {
        &self.0
    }

    /// The same direction with length 1. All zeros stay as they are.
    pub(super) fn direction(&self) -> Vec<f32> {
        let mut direction = Vec::with_capacity(self.0.len());
        add_direction(&self.to_bytes(), &mut direction).expect("all numbers are finite");
        direction
    }
}

/// What is known about a vector besides its numbers: the text of a JSON object, or nothing.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Attributes(String);

impl Attributes {
    /// An empty text means that there are none.
    pub fn new(text: String) -> Result<Attributes> {
        match text.is_empty() || serde_json::from_str::<Map<String, Json>>(&text).is_ok() {
            true => Ok(Attributes(text)),
            false => Err(DatastoreError::InvalidAttributes),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    pub fn len(&self) -> usize {
        self.0.len()
    }

    pub fn into_text(self) -> Option<String> {
        (!self.is_empty()).then_some(self.0)
    }
}

/// What is stored for an element of a set.
#[derive(Debug, Clone, PartialEq)]
pub struct Element {
    pub vector: Vector,
    pub attributes: Attributes,
}

impl Element {
    pub fn to_value(&self) -> Value {
        let mut bytes = MARK.to_vec();
        bytes.extend_from_slice(&(self.vector.0.len() as u32).to_le_bytes());
        bytes.extend_from_slice(&self.vector.to_bytes());
        bytes.extend_from_slice(self.attributes.0.as_bytes());
        bytes.into()
    }

    /// `None` if the value isn't from `to_value`.
    pub fn from_value(value: &Value) -> Option<Element> {
        let (numbers, attributes) = split(value)?;
        Some(Element {
            vector: Vector::from_bytes(numbers).ok()?,
            attributes: Attributes(String::from_utf8(attributes.to_vec()).ok()?),
        })
    }
}

/// The bytes of the numbers and of the attributes in a value, if it holds a vector.
pub(super) fn split(value: &[u8]) -> Option<(&[u8], &[u8])> {
    let rest = value.strip_prefix(MARK)?;
    let (count, rest) = rest.split_first_chunk()?;
    let count = u32::from_le_bytes(*count) as usize;
    rest.split_at_checked(count.checked_mul(NUMBER_LEN)?)
}

fn numbers_in(bytes: &[u8]) -> impl Iterator<Item = f32> + '_ {
    let (numbers, _) = bytes.as_chunks::<NUMBER_LEN>();
    numbers.iter().map(|b| f32::from_le_bytes(*b))
}

/// Appends the numbers as they are. Appends nothing if one isn't finite.
pub(super) fn add_numbers(bytes: &[u8], out: &mut Vec<f32>) -> Option<()> {
    if !numbers_in(bytes).all(f32::is_finite) {
        return None;
    }
    out.extend(numbers_in(bytes));
    Some(())
}

/// Appends the numbers, scaled to length 1, and returns the length that they had. Appends nothing
/// if one isn't finite.
pub(super) fn add_direction(bytes: &[u8], out: &mut Vec<f32>) -> Option<f64> {
    let start = out.len();
    out.extend(numbers_in(bytes));
    let numbers = &mut out[start..];
    let length = dot(numbers, numbers).sqrt();
    // One number that isn't finite makes the length so too.
    if !length.is_finite() {
        out.truncate(start);
        return None;
    }
    let scale = if length == 0.0 { 1.0 } else { 1.0 / length };
    for number in numbers {
        *number = (f64::from(*number) * scale) as f32;
    }
    Some(length)
}

/// Within `ROUGH_ERROR` of `cosine`, and several times as fast. For directions only.
pub(super) fn rough_dot(a: &[f32], b: &[f32]) -> f64 {
    let ((a, a_rest), (b, b_rest)) = (a.as_chunks::<LANES>(), b.as_chunks::<LANES>());
    let mut sums = [0.0; LANES];
    for (a, b) in a.iter().zip(b) {
        for lane in 0..LANES {
            sums[lane] += a[lane] * b[lane];
        }
    }
    let rest: f32 = a_rest.iter().zip(b_rest).map(|(a, b)| a * b).sum();
    f64::from(sums.iter().sum::<f32>() + rest)
}

/// Within `ROUGH_ERROR` of the cosine between the direction and the numbers in the bytes, and much
/// faster than scaling them first. `None` if they are too small or large for that, or not finite.
pub(super) fn rough_cosine(bytes: &[u8], direction: &[f32]) -> Option<f64> {
    let (numbers, _) = bytes.as_chunks::<NUMBER_LEN>();
    let ((a, a_rest), (b, b_rest)) = (numbers.as_chunks::<LANES>(), direction.as_chunks::<LANES>());
    let (mut products, mut squares) = ([0.0; LANES], [0.0; LANES]);
    let mut add = |lane: usize, a: &[u8; NUMBER_LEN], b: f32| {
        let a = f32::from_le_bytes(*a);
        products[lane] += a * b;
        squares[lane] += a * a;
    };
    for (a, b) in a.iter().zip(b) {
        for lane in 0..LANES {
            add(lane, &a[lane], b[lane]);
        }
    }
    for (lane, (a, b)) in a_rest.iter().zip(b_rest).enumerate() {
        add(lane, a, *b);
    }
    let square = squares.iter().sum::<f32>();
    // Outside of this, single squares can get lost or be infinite.
    (1e-20..1e30)
        .contains(&square)
        .then(|| f64::from(products.iter().sum::<f32>()) / f64::from(square).sqrt())
}

/// The cosine of the angle between two directions, or 0 if one is all zeros.
pub(super) fn cosine(a: &[f32], b: &[f32]) -> f64 {
    let (mut product, mut a_square, mut b_square) = (0.0, 0.0, 0.0);
    for (a, b) in a.iter().zip(b) {
        let (a, b) = (f64::from(*a), f64::from(*b));
        product += a * b;
        a_square += a * a;
        b_square += b * b;
    }
    // Directions are rounded, so their length isn't quite 1. Without this, a vector would not be
    // entirely similar to itself.
    let lengths = f64::sqrt(a_square * b_square);
    if lengths == 0.0 {
        return 0.0;
    }
    (product / lengths).clamp(-1.0, 1.0)
}

/// The sum over all pairs of numbers.
#[inline(always)]
fn sum_of(a: &[f32], b: &[f32], term: impl Fn(f64, f64) -> f64) -> f64 {
    let term = |a: &f32, b: &f32| term(f64::from(*a), f64::from(*b));
    let ((a, a_rest), (b, b_rest)) = (a.as_chunks::<LANES>(), b.as_chunks::<LANES>());
    // Separate sums, because the processor can only add those at once.
    let mut sums = [0.0; LANES];
    for (a, b) in a.iter().zip(b) {
        for lane in 0..LANES {
            sums[lane] += term(&a[lane], &b[lane]);
        }
    }
    let rest: f64 = a_rest.iter().zip(b_rest).map(|(a, b)| term(a, b)).sum();
    // Never -0.0, which would come behind 0.0.
    sums.iter().sum::<f64>() + rest + 0.0
}

/// For numbers as they are. Can't overflow, because an f64 has room for far more than the square
/// of an f32.
pub(super) fn dot(a: &[f32], b: &[f32]) -> f64 {
    sum_of(a, b, |a, b| a * b)
}

/// The Euclidean distance between numbers as they are.
pub(super) fn distance(a: &[f32], b: &[f32]) -> f64 {
    sum_of(a, b, |a, b| (a - b) * (a - b)).sqrt()
}

#[cfg(test)]
mod tests {
    use super::*;
    use rand::{rngs::StdRng, Rng, SeedableRng};

    /// Stores hold this, so it must never change.
    #[test]
    fn the_layout_stays_the_same() {
        let element = Element {
            vector: Vector::new(vec![1.0, -0.5]).unwrap(),
            attributes: Attributes::new(r#"{"a":1}"#.to_string()).unwrap(),
        };
        let bytes = b"VEC1\x02\0\0\0\0\0\x80\x3f\0\0\0\xbf{\"a\":1}";
        assert_eq!(element.to_value()[..], bytes[..]);
        assert_eq!(Element::from_value(&element.to_value()), Some(element));
        for damaged in [
            &b""[..],
            b"VEC2\0\0\0\0",
            b"VEC1\x02\0\0",
            b"VEC1\x02\0\0\0\0",
        ] {
            assert_eq!(split(damaged), None);
        }
        assert_eq!(split(b"VEC1\xff\xff\xff\xff1234"), None);
    }

    #[test]
    fn refuses_what_can_not_be_compared() {
        for numbers in [vec![], vec![f32::NAN], vec![1.0, f32::INFINITY]] {
            assert!(Vector::new(numbers).is_err());
        }
        assert!(Vector::new(vec![0.0; Vector::MAX_LEN]).is_ok());
        assert!(Vector::new(vec![0.0; Vector::MAX_LEN + 1]).is_err());
        assert!(Vector::from_bytes(&[0; 5]).is_err());
        for attributes in ["1", "[]", "{", "{}x"] {
            assert!(Attributes::new(attributes.to_string()).is_err());
        }
    }

    #[test]
    fn very_small_and_large_numbers_keep_their_direction() {
        for scale in [f32::MIN_POSITIVE, 1.0, f32::MAX] {
            let direction = Vector::new(vec![scale, -scale]).unwrap().direction();
            assert!((cosine(&direction, &[0.5f32.sqrt(), -(0.5f32.sqrt())]) - 1.0).abs() < 1e-6);
        }
        let zero = Vector::new(vec![0.0; 3]).unwrap();
        assert_eq!(zero.direction(), [0.0; 3]);
    }

    #[test]
    fn a_vector_is_entirely_similar_to_itself() {
        let mut rng = StdRng::seed_from_u64(2);
        for len in 1..100 {
            let numbers = (0..len).map(|_| rng.gen_range(-1.0..1.0)).collect();
            let direction = Vector::new(numbers).unwrap().direction();
            assert!(cosine(&direction, &direction) > 1.0 - 1e-14);
        }
    }

    #[test]
    fn the_rough_result_is_close_enough() {
        let mut rng = StdRng::seed_from_u64(1);
        for len in [1, 15, 16, 17, 768, Vector::MAX_LEN] {
            // All of one sign, because then the errors don't cancel out.
            let mut random = || {
                let numbers = (0..len).map(|_| rng.gen_range(0.1..1.0)).collect();
                Vector::new(numbers).unwrap().direction()
            };
            let (a, b) = (random(), random());
            assert!((rough_dot(&a, &b) - cosine(&a, &b)).abs() < ROUGH_ERROR / 2.0);
            for scale in [1e-6, 1.0, 1e6] {
                let stored: Vec<u8> = a.iter().flat_map(|n| (n * scale).to_le_bytes()).collect();
                let rough = rough_cosine(&stored, &b).unwrap();
                assert!((rough - cosine(&a, &b)).abs() < ROUGH_ERROR / 2.0);
            }
        }
        // What can't be trusted is left to the exact comparison.
        for number in [0.0, 1e-30, 1e30, f32::MAX, f32::INFINITY, f32::NAN] {
            let stored = [number, 1e-30].map(f32::to_le_bytes).concat();
            assert_eq!(rough_cosine(&stored, &[1.0, 0.0]), None, "{number}");
        }
    }
}
