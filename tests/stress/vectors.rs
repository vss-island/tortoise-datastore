//! Sets of vectors in the model. The server keeps them as ordinary records with reserved keys, and
//! so does the model. So merges, refreshes and backups are compared in full, with what is left of
//! sets that were dropped.
//!
//! A set that is made after a drop gets a random generation. Until the server has told it, the
//! model uses a number that is too small for one.

use std::cmp::Ordering;
use std::collections::BTreeMap;

use serde_json::Value as Json;

use crate::api::{Answer, Hit, Item};
use crate::model::{Bytes, Change, Model, Text, Values};

/// The names of a worker's sets end with these.
pub const SETS: [&str; 3] = ["a", "b", "c"];
/// Random generations start here.
const FIRST_RANDOM: u64 = 1 << 32;
/// How far a score can be off, because the server rounds vectors to length 1.
const TOLERANCE: f64 = 1e-5;

#[derive(Debug, Clone)]
pub struct Added {
    pub element: Text,
    pub numbers: Vec<f32>,
    /// `None` keeps those that the element has.
    pub attributes: Option<Text>,
}

#[derive(Debug, Clone)]
pub enum Target {
    Element(Text),
    Numbers(Vec<f32>),
}

#[derive(Debug, Clone)]
pub struct Query {
    /// Words to look for in the attribute `w`. If there is a target too, both results are combined.
    pub words: Option<Text>,
    /// There is always at least one of the two.
    pub target: Option<Target>,
    pub count: usize,
    /// Finds only those whose attribute `n` is below this.
    pub below: Option<u64>,
    /// How different they can be.
    pub epsilon: Option<f64>,
}

/// How a set compares vectors.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Distance {
    Cosine,
    Dot,
    Euclidean,
}

pub const DISTANCES: [Distance; 3] = [Distance::Cosine, Distance::Dot, Distance::Euclidean];

impl Distance {
    pub fn name(self) -> &'static str {
        match self {
            Distance::Cosine => "cosine",
            Distance::Dot => "dot",
            Distance::Euclidean => "euclidean",
        }
    }
}

/// What all vectors of a set have in common.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Shape {
    pub dimensions: usize,
    pub distance: Distance,
}

/// Two numbers of different sets with the same name never mix, whatever a merge has left.
pub struct Set {
    name: String,
    generation: u64,
    pub shape: Shape,
}

pub fn definition_key(set: &str) -> Text {
    format!("\0s{set}").into()
}

fn all_vectors(set: &str) -> String {
    format!("\0v{set}\0")
}

fn definition(generation: u64, shape: Option<Shape>) -> Bytes {
    let shape = shape.map_or(String::new(), |shape| {
        let (dimensions, distance) = (shape.dimensions, shape.distance.name());
        format!(r#","shape":{{"dimensions":{dimensions},"distance":"{distance}"}}"#)
    });
    format!(r#"{{"generation":{generation}{shape}}}"#).into()
}

fn parse_definition(value: &[u8]) -> Option<(u64, Option<Shape>)> {
    let json: Json = serde_json::from_slice(value).ok()?;
    let shape = || {
        let shape = &json["shape"];
        let mut distances = DISTANCES.into_iter();
        Some(Shape {
            dimensions: shape["dimensions"].as_u64()? as usize,
            distance: distances.find(|distance| shape["distance"] == distance.name())?,
        })
    };
    Some((json["generation"].as_u64()?, shape()))
}

/// The name of the set, the generation, the rest of what the set was like, and the element.
fn parse_vector_key(key: &str) -> Option<(&str, u64, &str, &str)> {
    let (set, rest) = key.strip_prefix("\0v")?.split_once('\0')?;
    let (shape, element) = rest.split_once('\0')?;
    let (generation, shape) = shape.split_once(':')?;
    Some((set, generation.parse().ok()?, shape, element))
}

pub fn bytes_of(numbers: &[f32]) -> Vec<u8> {
    numbers.iter().flat_map(|n| n.to_le_bytes()).collect()
}

fn value_of(numbers: &[u8], attributes: &str) -> Bytes {
    let mut value = b"VEC1".to_vec();
    value.extend((numbers.len() as u32 / 4).to_le_bytes());
    value.extend(numbers);
    value.extend(attributes.as_bytes());
    value.into()
}

/// The bytes of the numbers, and the attributes.
fn split(value: &[u8]) -> (&[u8], &str) {
    let count = u32::from_le_bytes(value[4..8].try_into().unwrap()) as usize;
    let (numbers, attributes) = value[8..].split_at(count * 4);
    (numbers, std::str::from_utf8(attributes).unwrap())
}

impl Set {
    fn prefix(&self) -> String {
        let (generation, dimensions) = (self.generation, self.shape.dimensions);
        let (vectors, distance) = (all_vectors(&self.name), self.shape.distance.name());
        format!("{vectors}{generation}:{dimensions}:{distance}\0")
    }

    fn key(&self, element: &str) -> Text {
        (self.prefix() + element).into()
    }

    /// Names, numbers and attributes, in order.
    fn elements<'a>(
        &self,
        values: &'a Values,
    ) -> impl Iterator<Item = (Text, &'a [u8], &'a str)> + use<'a> {
        let prefix = self.prefix();
        values.starting_with(&prefix).map(move |(key, held)| {
            let (numbers, attributes) = split(&held.value);
            (key[prefix.len()..].into(), numbers, attributes)
        })
    }
}

/// `None` if there is no such set, or not any more.
pub fn find(values: &Values, set: &str) -> Option<Set> {
    let held = values.get(&definition_key(set))?;
    let (generation, shape) = parse_definition(&held.value)?;
    Some(Set {
        name: set.to_string(),
        generation,
        shape: shape?,
    })
}

/// `unknown` stands for the generation if the set gets a random one.
fn make(values: &mut Values, set: &str, shape: Shape, unknown: u64) -> Set {
    let generation = if was_defined(values, set) { unknown } else { 1 };
    let value = definition(generation, Some(shape));
    values.set(&definition_key(set), Some(value));
    Set {
        name: set.to_string(),
        generation,
        shape,
    }
}

/// Whether the set would get a random generation if it was made now.
pub fn gets_random(values: &Values, set: &str) -> bool {
    was_defined(values, set) && find(values, set).is_none()
}

/// Makes an empty set.
pub fn create(values: &mut Values, set: &str, shape: Shape, unknown: u64) -> Answer {
    match find(values, set) {
        Some(found) if found.shape == shape => Answer::Flags(vec![false]),
        Some(_) => Answer::OtherShape,
        None => {
            make(values, set, shape, unknown);
            Answer::Flags(vec![true])
        }
    }
}

/// Whether there ever was one, so that it has a definition.
pub fn was_defined(values: &Values, set: &str) -> bool {
    values.get(&definition_key(set)).is_some()
}

/// Makes a set that compares by cosine if there is none.
pub fn add(values: &mut Values, set: &str, added: &[Added], unknown: u64) -> Answer {
    let dimensions = added[0].numbers.len();
    let found = find(values, set).unwrap_or_else(|| {
        let distance = Distance::Cosine;
        let shape = Shape {
            dimensions,
            distance,
        };
        make(values, set, shape, unknown)
    });
    if found.shape.dimensions != dimensions {
        return Answer::WrongDimensions;
    }
    let mut are_new = Vec::new();
    for Added {
        element,
        numbers,
        attributes,
    } in added
    {
        let key = found.key(element);
        let old = values.get(&key).map(|held| held.value.clone());
        let kept = old.as_ref().map_or("", |old| split(old).1);
        let value = value_of(&bytes_of(numbers), attributes.as_deref().unwrap_or(kept));
        are_new.push(old.is_none());
        values.set(&key, Some(value));
    }
    Answer::Flags(are_new)
}

pub fn remove(values: &mut Values, set: &str, element: &str) -> Answer {
    let found = find(values, set);
    let existed = found.is_some_and(|set| values.set(&set.key(element), None));
    Answer::Flags(vec![existed])
}

pub fn set_attributes(values: &mut Values, set: &str, element: &str, attributes: &str) -> Answer {
    let key = find(values, set).map(|set| set.key(element));
    let held = key.as_ref().and_then(|key| values.get(key));
    let value = held.map(|held| value_of(split(&held.value).0, attributes));
    let exists = value.is_some();
    if let (Some(key), Some(value)) = (key, value) {
        values.set(&key, Some(value));
    }
    Answer::Flags(vec![exists])
}

/// The first step of a drop. The vectors are still there, but not in a set.
pub fn drop_definition(values: &mut Values, set: &str) -> Answer {
    let found = find(values, set);
    if let Some(set) = &found {
        let dropped = definition(set.generation, None);
        values.set(&definition_key(&set.name), Some(dropped));
    }
    Answer::Flags(vec![found.is_some()])
}

/// What the second step of a drop deletes.
pub fn left_over(values: &Values, set: &str) -> Vec<Text> {
    if !was_defined(values, set) {
        return Vec::new();
    }
    let current = find(values, set).map(|set| set.prefix());
    values
        .starting_with(&all_vectors(set))
        .map(|(key, _)| key)
        .filter(|key| {
            current
                .as_ref()
                .is_none_or(|current| !key.starts_with(current))
        })
        .cloned()
        .collect()
}

/// Whether the set exists now with some of these vectors.
pub fn are_in_set(values: &Values, set: &str, keys: &[Text]) -> bool {
    let prefix = find(values, set).map(|set| set.prefix());
    prefix.is_some_and(|prefix| keys.iter().any(|key| key.starts_with(&prefix)))
}

pub fn count(values: &Values, set: &str) -> usize {
    find(values, set).map_or(0, |set| set.elements(values).count())
}

/// Elements from `start` on.
pub fn names(values: &Values, set: &str, start: &str, count: usize) -> Vec<Text> {
    let elements = find(values, set).into_iter();
    let names = elements.flat_map(|set| set.elements(values).map(|(name, _, _)| name));
    names.filter(|name| **name >= *start).take(count).collect()
}

/// The sets of a worker, in order.
pub fn sets(values: &Values, prefix: &str) -> Vec<Text> {
    let names = SETS.iter().map(|name| format!("{prefix}{name}"));
    let names = names.filter(|name| find(values, name).is_some());
    names.map(Text::from).collect()
}

/// As a cosine, from 1 for the same direction to 0 for the opposite one.
fn score(distance: Distance, a: &[f32], b: &[f32]) -> f64 {
    let dot = |a: &[f32], b: &[f32]| -> f64 {
        let products = a.iter().zip(b).map(|(a, b)| f64::from(*a) * f64::from(*b));
        products.sum()
    };
    match distance {
        Distance::Cosine => {}
        Distance::Dot => return dot(a, b),
        Distance::Euclidean => {
            let differences = a.iter().zip(b).map(|(a, b)| f64::from(*a) - f64::from(*b));
            return differences.map(|d| d * d).sum::<f64>().sqrt();
        }
    }
    let lengths = (dot(a, a) * dot(b, b)).sqrt();
    let cosine = if lengths == 0.0 {
        0.0
    } else {
        dot(a, b) / lengths
    };
    (1.0 + cosine) / 2.0
}

fn numbers_of(bytes: &[u8]) -> Vec<f32> {
    let (numbers, _) = bytes.as_chunks();
    numbers.iter().map(|n| f32::from_le_bytes(*n)).collect()
}

/// The words of a text in lower case. This only knows what the test uses: of all characters that
/// are words by themselves, these two.
fn words_of(text: &str) -> Vec<String> {
    let mut words = Vec::new();
    let mut word = String::new();
    for c in text.chars().chain([' ']) {
        let is_alone = ['東', '京'].contains(&c);
        if c.is_alphanumeric() && !is_alone {
            word.push(c);
            continue;
        }
        if !word.is_empty() {
            words.push(std::mem::take(&mut word).to_lowercase());
        }
        if is_alone {
            words.push(c.to_string());
        }
    }
    words
}

/// All words in the attribute `w`, sorted, or `None` if it has no text.
fn text_of(attributes: &str) -> Option<Vec<String>> {
    let json = serde_json::from_str::<Json>(attributes).unwrap_or_default();
    let mut words = match &json["w"] {
        Json::String(text) => words_of(text),
        Json::Array(texts) => {
            let texts: Vec<&str> = texts.iter().filter_map(Json::as_str).collect();
            if texts.is_empty() {
                return None;
            }
            texts.into_iter().flat_map(words_of).collect()
        }
        _ => return None,
    };
    words.sort();
    Some(words)
}

/// The elements that a search can find.
type Elements<'a> = BTreeMap<Text, (&'a [u8], &'a str)>;

/// An element with its score. Those with the same `content` have exactly the same score.
struct Scored {
    score: f64,
    content: Vec<u8>,
}

/// How well each text with one of the words fits, by the formula BM25.
fn score_words(elements: &Elements, words: &str) -> BTreeMap<Text, Scored> {
    let texts = elements.iter();
    let texts = texts.filter_map(|(name, (_, attributes))| Some((name, text_of(attributes)?)));
    let texts: Vec<(&Text, Vec<String>)> = texts.collect();
    let count = texts.len() as f64;
    let average = texts.iter().map(|(_, text)| text.len()).sum::<usize>() as f64 / count;
    let mut wanted = words_of(words);
    wanted.sort();
    wanted.dedup();
    let mut scores = BTreeMap::new();
    for word in wanted {
        let having = texts.iter().filter(|(_, text)| text.contains(&word));
        let having = having.count() as f64;
        let weight = (1.0 + (count - having + 0.5) / (having + 0.5)).ln();
        for (name, text) in &texts {
            let times = text.iter().filter(|other| **other == word).count() as f64;
            if times > 0.0 {
                let length = 0.25 + 0.75 * text.len() as f64 / average;
                let score = scores.entry(Text::clone(name)).or_insert_with(|| Scored {
                    score: 0.0,
                    content: text.join(" ").into(),
                });
                score.score += weight * times * 2.2 / (times + 1.2 * length);
            }
        }
    }
    scores
}

/// The first and the last place that each can have when the best is first. Those with exactly the
/// same score come in the order of their names, but the test can't tell scores apart that differ
/// by less than the rounding.
fn places(scores: &BTreeMap<Text, Scored>) -> BTreeMap<&Text, (usize, usize)> {
    let place = |name: &Text, own: &Scored| {
        let (mut first, mut last) = (1, 1);
        for (other_name, other) in scores {
            let (surely, maybe) = if other.content == own.content {
                (other_name < name, other_name < name)
            } else {
                let more = other.score - own.score;
                (more > 2.0 * TOLERANCE, more >= -2.0 * TOLERANCE)
            };
            first += usize::from(surely);
            last += usize::from(maybe);
        }
        (first, last)
    };
    let places = scores.iter();
    places.map(|(name, own)| (name, place(name, own))).collect()
}

/// Checks the answer to a search by words and by a vector. Each gives an element points for its
/// place among the best ones.
fn check_combined(
    elements: &Elements,
    searches: &[BTreeMap<Text, Scored>],
    count: usize,
    hits: &[Hit],
) -> Result<(), String> {
    let deep = (4 * count).max(100);
    let points = |place: usize| match place <= deep {
        true => 1.0 / (60.0 + place as f64),
        false => 0.0,
    };
    // The fewest and the most points.
    let mut expected: BTreeMap<&Text, (f64, f64)> = BTreeMap::new();
    for scores in searches {
        for (name, (first, last)) in places(scores) {
            let sum = expected.entry(name).or_default();
            sum.0 += points(last);
            sum.1 += points(first);
        }
    }
    // Far less than what one place makes.
    let rounding = 1e-9;
    let mut last: Option<(f64, &Text)> = None;
    for hit in hits {
        let score: f64 = (hit.score.parse()).map_err(|_| format!("the score {}", hit.score))?;
        let element = &hit.element;
        // Taken out, so finding it twice is an error too.
        let (least, most) = expected.remove(element).unwrap_or_default();
        if score <= 0.0 || score < least - rounding || score > most + rounding {
            return Err(format!(
                "{element:?} has the score {score}, expected {least} to {most}"
            ));
        }
        check_attributes(hit, elements[element].1)?;
        check_order(last, (score, element))?;
        last = Some((score, element));
    }
    if hits.len() > count {
        return Err(format!("found {}, which are too many", hits.len()));
    }
    let worst = last.filter(|_| hits.len() == count);
    let worst = worst.map_or(0.0, |(score, _)| score);
    match expected.iter().find(|(_, (s, _))| *s > worst + rounding) {
        Some((name, (score, _))) => Err(format!("{name:?} with the score {score} is missing")),
        None => Ok(()),
    }
}

fn check_attributes(hit: &Hit, expected: &str) -> Result<(), String> {
    if hit.attributes.as_deref().unwrap_or("") == expected {
        return Ok(());
    }
    let Hit {
        element,
        attributes,
        ..
    } = hit;
    Err(format!(
        "{element:?} has {attributes:?}, expected {expected:?}"
    ))
}

/// Highest score first, then by name.
fn check_order(last: Option<(f64, &Text)>, next: (f64, &Text)) -> Result<(), String> {
    let in_order = last.is_none_or(|(score, name)| match score.total_cmp(&next.0) {
        Ordering::Greater => true,
        Ordering::Equal => name < next.1,
        Ordering::Less => false,
    });
    match in_order {
        true => Ok(()),
        false => Err(format!("{:?} is not in order", next.1)),
    }
}

/// Checks the answer to a search. Vectors whose scores differ by less than the rounding can come
/// in any order.
pub fn check_search(
    values: &Values,
    set: &str,
    query: &Query,
    answer: &Answer,
) -> Result<(), String> {
    let same = |expected: Answer| match *answer == expected {
        true => Ok(()),
        false => Err(format!("got {answer:.300?}, expected {expected:?}")),
    };
    let Some(set) = find(values, set) else {
        return same(Answer::Hits(Vec::new()));
    };
    let target = match &query.target {
        None => None,
        Some(Target::Numbers(numbers)) => Some(numbers.clone()),
        Some(Target::Element(element)) => match values.get(&set.key(element)) {
            Some(held) => Some(numbers_of(split(&held.value).0)),
            None => return same(Answer::NoElement),
        },
    };
    let distance = set.shape.distance;
    let is_wrong = |target: &Vec<f32>| target.len() != set.shape.dimensions;
    if target.as_ref().is_some_and(is_wrong) {
        return same(Answer::WrongDimensions);
    }
    let least = match (distance, query.epsilon) {
        (_, None) => f64::NEG_INFINITY,
        (Distance::Cosine, Some(epsilon)) => 1.0 - epsilon,
        (Distance::Dot, Some(_)) => return same(Answer::NoEpsilon),
        (Distance::Euclidean, Some(epsilon)) => 0.0 - epsilon,
    };
    // Below, higher is always better.
    let sign = match (&target, distance) {
        (Some(_), Distance::Euclidean) => -1.0,
        _ => 1.0,
    };
    let Answer::Hits(hits) = answer else {
        return Err(format!("got {answer:?}, expected vectors"));
    };
    let elements: Elements = set
        .elements(values)
        .filter(|(_, _, attributes)| {
            query.below.is_none_or(|below| {
                let json = serde_json::from_str::<Json>(attributes).unwrap_or_default();
                json["n"].as_u64().is_some_and(|n| n < below)
            })
        })
        .map(|(name, numbers, attributes)| (name, (numbers, attributes)))
        .collect();
    let similar = target.map(|target| {
        let scored = elements.iter().map(|(name, (numbers, _))| {
            let score = sign * score(distance, &target, &numbers_of(numbers));
            let content = numbers.to_vec();
            (name.clone(), Scored { score, content })
        });
        scored.collect::<BTreeMap<_, _>>()
    });
    let by_words = query.words.as_ref();
    let by_words = by_words.map(|words| score_words(&elements, words));
    let mut searches: Vec<_> = by_words.into_iter().chain(similar).collect();
    if searches.len() > 1 {
        return check_combined(&elements, &searches, query.count, hits);
    }
    let mut expected = searches.pop().expect("there are words or a target");
    let mut last: Option<(f64, &Text)> = None;
    let mut last_content = Vec::new();
    for hit in hits {
        let (element, score) = (&hit.element, &hit.score);
        let found: f64 = score.parse().map_err(|_| format!("the score {score}"))?;
        let found = 0.0 + sign * found;
        // Taken out, so finding it twice is an error too.
        let Some(Scored { score, content }) = expected.remove(element) else {
            return Err(format!("found {element:?}, which should not be there"));
        };
        if (found - score).abs() > TOLERANCE || score < least - TOLERANCE {
            return Err(format!(
                "{element:?} has the score {found}, expected {score}, at least {least}"
            ));
        }
        check_attributes(hit, elements[element].1)?;
        check_order(last, (found, element))?;
        last = Some((found, element));
        last_content = content;
    }
    if hits.len() > query.count {
        return Err(format!("found {}, which are too many", hits.len()));
    }
    // All others are worse than the last one, or not good enough.
    let last = last.filter(|_| hits.len() == query.count);
    let worst = last.map_or(least, |(score, _)| score.max(least));
    let missing = expected.iter().find(|(name, other)| {
        let is_before = last.is_some_and(|(_, last)| *name < last);
        other.score > worst + TOLERANCE || (is_before && other.content == last_content)
    });
    match missing {
        Some((name, Scored { score, .. })) => {
            Err(format!("{name:?} with the score {score} is missing"))
        }
        None => Ok(()),
    }
}

// What the lists of changes and conflicts show instead of the records.

pub fn shown_set(set: &str) -> Text {
    format!("set {set}").into()
}

pub fn shown_vector(set: &str, element: &str) -> Text {
    format!("vector {element:?} in {set}").into()
}

pub fn shown_shape(distance: &str, dimensions: usize) -> Bytes {
    format!("{distance}, {dimensions}").into()
}

pub fn shown_element(numbers: &[u8], attributes: Option<&str>) -> Bytes {
    let mut shown = numbers.to_vec();
    shown.extend(format!("{attributes:?}").as_bytes());
    shown.into()
}

pub fn shown_key(key: &Text) -> Text {
    match (key.strip_prefix("\0s"), parse_vector_key(key)) {
        (Some(set), _) => shown_set(set),
        (_, Some((set, _, _, element))) => shown_vector(set, element),
        _ => key.clone(),
    }
}

pub fn shown_value(key: &str, value: Option<Bytes>) -> Option<Bytes> {
    let value = value?;
    if key.starts_with("\0s") {
        let (_, shape) = parse_definition(&value)?;
        return shape.map(|shape| shown_shape(shape.distance.name(), shape.dimensions));
    }
    if key.starts_with("\0v") {
        let (numbers, attributes) = split(&value);
        let attributes = Some(attributes).filter(|text| !text.is_empty());
        return Some(shown_element(numbers, attributes));
    }
    Some(value)
}

pub fn shown_change(change: Change) -> Change {
    let shown = |value| shown_value(&change.key, value);
    Change {
        before: shown(change.before),
        after: shown(change.after),
        key: shown_key(&change.key),
    }
}

// Generations that only the server knows at first.

/// The record with another generation, if it has this one.
fn with_generation(key: &Text, value: &Bytes, from: u64, to: u64) -> Option<(Text, Bytes)> {
    if key.starts_with("\0s") {
        let (generation, shape) = parse_definition(value)?;
        return (generation == from).then(|| (key.clone(), definition(to, shape)));
    }
    let (set, generation, shape, element) = parse_vector_key(key)?;
    let renamed = || format!("{}{to}:{shape}\0{element}", all_vectors(set)).into();
    (generation == from).then(|| (renamed(), value.clone()))
}

/// The generation in a record, if it has one.
fn generation(key: &str, value: &[u8]) -> Option<u64> {
    match key.starts_with("\0s") {
        true => Some(parse_definition(value)?.0),
        false => Some(parse_vector_key(key)?.1),
    }
}

impl Model {
    /// Finds out the unknown generations from the reserved records of some branches. If one can't
    /// be found, the model won't match what the server has.
    pub fn learn(&mut self, found: &BTreeMap<String, Vec<Item>>) -> Result<(), String> {
        for unknown in std::mem::take(&mut self.unknown) {
            let Some(real) = self.look_up(unknown, found) else {
                // It can also be gone, with its branch.
                if self.has_generation(unknown) {
                    self.unknown.push(unknown);
                }
                continue;
            };
            if real < FIRST_RANDOM {
                return Err(format!("the new generation {real} isn't a random one"));
            }
            if self.has_generation(real) {
                return Err(format!("the generation {real} is not a new one"));
            }
            let names: Vec<_> = self.branches.keys().cloned().collect();
            for name in names {
                let branch = &mut self.branches[&name];
                for values in [&mut branch.values, &mut branch.base] {
                    let records = values.starting_with("\0");
                    let renamed: Vec<_> = records
                        .filter_map(|(key, held)| {
                            let renamed = with_generation(key, &held.value, unknown, real)?;
                            Some((key.clone(), renamed, held.version.clone()))
                        })
                        .collect();
                    for (old, (key, value), version) in renamed {
                        values.set(&old, None);
                        values.set(&key, Some(value));
                        if let Some(version) = version {
                            values.check_version(&key, Some(&version))?;
                        }
                    }
                }
            }
        }
        Ok(())
    }

    fn has_generation(&self, wanted: u64) -> bool {
        self.branches.values().any(|branch| {
            let records = branch.values.starting_with("\0");
            let mut records = records.chain(branch.base.starting_with("\0"));
            records.any(|(key, held)| generation(key, &held.value) == Some(wanted))
        })
    }

    fn look_up(&self, unknown: u64, found: &BTreeMap<String, Vec<Item>>) -> Option<u64> {
        let mut candidates = Vec::new();
        for (name, items) in found {
            let Some(branch) = self.branches.get(name) else {
                continue;
            };
            let items: BTreeMap<&str, &Bytes> = items.iter().map(|i| (&*i.key, &i.value)).collect();
            for (key, held) in branch.values.starting_with("\0") {
                if generation(key, &held.value) != Some(unknown) {
                    continue;
                }
                if key.starts_with("\0s") {
                    // This is certain.
                    return generation(key, items.get(&**key)?);
                }
                // Only a leftover shows it: the same vector in a set that the model doesn't know.
                let (set, _, shape, element) = parse_vector_key(key)?;
                candidates.extend(items.iter().filter_map(|(key, value)| {
                    let (of, generation, like, name) = parse_vector_key(key)?;
                    let fits = (of, like, name) == (set, shape, element) && **value == held.value;
                    let is_known = branch.values.get(key).is_some();
                    (fits && !is_known).then_some(generation)
                }));
            }
        }
        candidates.first().copied()
    }
}
