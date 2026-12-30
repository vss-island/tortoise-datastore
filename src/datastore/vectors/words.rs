//! Finds the elements of a set by the words in one of their attributes, and combines that with
//! what a search for similar vectors found.
//!
//! Nothing has to be stored for it. The words of each part of a data file are counted when the
//! first search needs them, and kept in memory together with the vectors. Data files never change,
//! so that is right in every branch. If there is no room, and for recent records, each search
//! counts the words anew.
//!
//! How well an element fits is worked out as in most search engines, by a formula called BM25: a
//! word counts more if it is in few elements, or several times in this one, and less if the text
//! is long.

use std::borrow::Cow;
use std::cmp::Ordering;
use std::collections::HashMap;
use std::fmt;
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use std::sync::Arc;

use serde::de::{DeserializeSeed, Deserializer, IgnoredAny, MapAccess, SeqAccess, Visitor};

use super::cache::Part;
use super::search::{Hit, Sources};
use super::{Filter, VectorSet};
use crate::error::DatastoreError;
use crate::Result;

/// How much it counts that a word is in a text more than once, and that a text is long. These are
/// the usual numbers.
const REPEATS: f64 = 1.2;
const LENGTH: f64 = 0.75;
/// If a word is there more often, that makes no difference. It hardly would anyway.
const MAX_REPEATS: usize = u8::MAX as usize;
/// How much less the first ranks count than they would by themselves when results are combined.
/// The usual number too.
const RANK_OFFSET: f64 = 60.0;

/// The different words to look for. At least one.
#[derive(Debug, Clone, PartialEq)]
pub struct Words {
    /// In lower case.
    all: Vec<String>,
    /// Those of all of them.
    hashes: Vec<u64>,
    /// For each hash, one more than the number of the word, or 0. A word whose place is taken is
    /// in the next free one.
    slots: Vec<u16>,
}

impl Words {
    pub const MAX: usize = 256;
    /// Mostly empty, so that nearly all other words are ruled out at once.
    const SLOTS: usize = 4 * Words::MAX;

    /// Fails if there is no word in the text, or if there are too many.
    pub fn new(text: &str) -> Result<Words> {
        let mut words = Words {
            all: Vec::new(),
            hashes: Vec::new(),
            slots: vec![0; Words::SLOTS],
        };
        let mut are_too_many = false;
        each_word(text, |word| {
            if let Err(slot) = words.find(&word) {
                if words.all.len() == Words::MAX {
                    are_too_many = true;
                    return;
                }
                words.all.push(word.text.to_lower());
                words.hashes.push(word.hash);
                words.slots[slot] = words.all.len() as u16;
            }
        });
        match words.all.is_empty() || are_too_many {
            true => Err(DatastoreError::InvalidWords),
            false => Ok(words),
        }
    }

    /// The number of the word, or the slot where it belongs.
    fn find(&self, word: &Word) -> std::result::Result<usize, usize> {
        let mut slot = word.hash as usize % Words::SLOTS;
        loop {
            match self.slots[slot] {
                0 => return Err(slot),
                number => {
                    let index = usize::from(number) - 1;
                    if word.text.is(&self.all[index]) {
                        return Ok(index);
                    }
                }
            }
            slot = (slot + 1) % Words::SLOTS;
        }
    }

    /// Roughly what it takes up in memory.
    pub fn bytes(&self) -> usize {
        let words: usize = self.all.iter().map(String::len).sum();
        words + self.all.len() * size_of::<String>() + self.slots.len() * size_of::<u16>()
    }
}

struct Word<'a> {
    hash: u64,
    text: WordText<'a>,
}

/// A word as it is in a text. Upper and lower case are the same.
enum WordText<'a> {
    /// Only has letters and digits.
    Ascii(&'a [u8]),
    /// In lower case.
    Other(String),
}

impl WordText<'_> {
    fn is(&self, lower: &str) -> bool {
        match self {
            WordText::Ascii(word) => word.eq_ignore_ascii_case(lower.as_bytes()),
            WordText::Other(word) => word == lower,
        }
    }

    fn to_lower(&self) -> String {
        match self {
            WordText::Ascii(word) => String::from_utf8_lossy(word).to_ascii_lowercase(),
            WordText::Other(word) => word.clone(),
        }
    }
}

/// Makes a hash of a word, byte by byte.
#[derive(Clone, Copy)]
struct Hash(u64);

impl Hash {
    const START: Hash = Hash(0xcbf2_9ce4_8422_2325);

    fn add(self, byte: u8) -> Hash {
        Hash((self.0 ^ u64::from(byte)).wrapping_mul(0x0000_0100_0000_01b3))
    }

    /// Now every byte has an influence on every bit.
    fn end(self) -> u64 {
        let mixed = (self.0 ^ (self.0 >> 32)).wrapping_mul(0xd6e8_feb8_6659_fd93);
        mixed ^ (mixed >> 32)
    }
}

/// ASCII letters in lower case, digits, and 0 for all other bytes.
const LOWER: [u8; 256] = {
    let mut lower = [0; 256];
    let mut byte = 0;
    while byte < 128 {
        if (byte as u8).is_ascii_alphanumeric() {
            lower[byte] = (byte as u8).to_ascii_lowercase();
        }
        byte += 1;
    }
    lower
};

/// Chinese and Japanese have no spaces between words, so each character counts as one.
fn is_word_alone(c: char) -> bool {
    matches!(c, '\u{3040}'..='\u{30ff}' | '\u{3400}'..='\u{9fff}' | '\u{f900}'..='\u{faff}'
        | '\u{20000}'..='\u{3ffff}')
}

/// Words are letters and digits without anything between them. Going through the texts takes most
/// of the time of a search, so this does as little as possible for each byte.
fn each_word<'a>(text: &'a str, mut found: impl FnMut(Word<'a>)) {
    let bytes = text.as_bytes();
    let mut start = 0;
    while start < bytes.len() {
        let (mut end, mut hash) = (start, Hash::START);
        let next = loop {
            let Some(&byte) = bytes.get(end) else {
                break None;
            };
            let lower = LOWER[usize::from(byte)];
            if lower == 0 {
                break Some(byte);
            }
            hash = hash.add(lower);
            end += 1;
        };
        if next.is_none_or(|byte| byte.is_ascii()) {
            if end > start {
                found(Word {
                    hash: hash.end(),
                    text: WordText::Ascii(&bytes[start..end]),
                });
            }
            // What is there doesn't belong to a word.
            start = end + 1;
            continue;
        }
        let mut chars = text[start..].chars();
        let first = chars.next().expect("a byte is there");
        end = start + first.len_utf8();
        if first.is_alphanumeric() {
            if !is_word_alone(first) {
                let others = chars.take_while(|c| c.is_alphanumeric() && !is_word_alone(*c));
                end += others.map(char::len_utf8).sum::<usize>();
            }
            let word = text[start..end].to_lowercase();
            found(Word {
                hash: word.bytes().fold(Hash::START, Hash::add).end(),
                text: WordText::Other(word),
            });
        }
        start = end;
    }
}

/// What to look for.
#[derive(Debug, Clone, PartialEq)]
pub struct Mentions {
    pub words: Words,
    /// The attribute that has the text, or a list of texts.
    pub field: Arc<str>,
    /// How many to find.
    pub count: usize,
    pub filter: Option<Filter>,
}

/// What one thread has found among the elements that it went through.
#[derive(Default)]
struct Tally {
    /// How many elements have a text.
    texts: u64,
    /// How many words they have together.
    length: u64,
    matches: Vec<Match>,
    /// For each match, which words it has and how often, up to 255 times.
    repeats: Vec<(u8, u8)>,
}

impl Tally {
    fn add(&mut self, element: &str, counted: &Counted) {
        self.texts += 1;
        self.length += u64::from(counted.length);
        if !counted.repeats.is_empty() {
            self.matches.push(Match {
                element: element.into(),
                length: counted.length,
                different: counted.repeats.len() as u16,
            });
            self.repeats.extend_from_slice(&counted.repeats);
        }
    }
}

/// An element with at least one of the words.
struct Match {
    element: Box<str>,
    /// How many words its text has.
    length: u32,
    /// How many of them were looked for.
    different: u16,
}

/// What a single text has.
#[derive(Default)]
struct Counted {
    has_text: bool,
    length: u32,
    repeats: Vec<(u8, u8)>,
}

impl Counted {
    fn clear(&mut self) {
        self.has_text = false;
        self.length = 0;
        self.repeats.clear();
    }

    fn read(&mut self, attributes: &[u8], query: &Mentions) {
        self.clear();
        self.has_text = read_text(attributes, &query.field, &mut |found| match found {
            Reading::Start => self.clear(),
            Reading::Text(text) => self.add(&query.words, text),
        });
        // The same order for the same text, so that the sum of the scores is the same too.
        self.repeats.sort_unstable();
    }

    fn add(&mut self, words: &Words, text: &str) {
        each_word(text, |word| {
            self.length = self.length.saturating_add(1);
            if let Ok(index) = words.find(&word) {
                let index = u8::try_from(index).expect("there are at most 256");
                match self.repeats.iter_mut().find(|(word, _)| *word == index) {
                    Some((_, count)) => *count = count.saturating_add(1),
                    None => self.repeats.push((index, 1)),
                }
            }
        });
    }
}

/// The words in one attribute of the entries of a part.
pub struct PartWords {
    /// How many words the text of each entry has, or `NO_TEXT`.
    lengths: Box<[u32]>,
    /// The first bits of the hash of a word, the number of an entry that has it, and how often,
    /// up to 255 times. Sorted.
    ///
    /// The chance that a word has the same bits as one of a million others is one in a million.
    /// Then an element with that one is found too.
    words: Box<[u64]>,
}

const NO_TEXT: u32 = u32::MAX;
const ENTRY_BITS: u32 = 16;
const COUNT_BITS: u32 = 8;
/// The bits of a hash that are not kept.
const REST: u64 = (1 << (ENTRY_BITS + COUNT_BITS)) - 1;

impl PartWords {
    /// `None` if there are too many entries.
    pub fn count(part: &Part, field: &str) -> Option<PartWords> {
        let entries = part.entries();
        if entries.len() > 1 << ENTRY_BITS {
            return None;
        }
        let mut lengths = Vec::with_capacity(entries.len());
        let mut words = Vec::new();
        let mut hashes = Vec::new();
        for (number, entry) in entries.iter().enumerate() {
            hashes.clear();
            let mut has_text = false;
            if let Some(vector) = part.vector(entry) {
                has_text = read_text(vector.attributes, field, &mut |found| match found {
                    Reading::Start => hashes.clear(),
                    Reading::Text(text) => each_word(text, |word| hashes.push(word.hash & !REST)),
                });
            }
            let length = u32::try_from(hashes.len())
                .unwrap_or(NO_TEXT)
                .min(NO_TEXT - 1);
            lengths.push(if has_text { length } else { NO_TEXT });
            hashes.sort_unstable();
            for same in hashes.chunk_by(|a, b| a == b).filter(|_| has_text) {
                let count = same.len().min(MAX_REPEATS) as u64;
                words.push(same[0] | (number as u64) << COUNT_BITS | count);
            }
        }
        words.sort_unstable();
        Some(PartWords {
            lengths: lengths.into(),
            words: words.into(),
        })
    }

    pub fn bytes(&self) -> usize {
        size_of::<PartWords>() + size_of_val(&*self.lengths) + size_of_val(&*self.words)
    }

    /// The entries with this word, and how often each has it.
    fn with(&self, hash: u64) -> impl Iterator<Item = (usize, u8)> + '_ {
        let hash = hash & !REST;
        let first = self.words.partition_point(|word| *word < hash);
        let same = self.words[first..].iter();
        same.take_while(move |word| **word & !REST == hash)
            .map(|word| (((word & REST) >> COUNT_BITS) as usize, *word as u8))
    }
}

/// Best first, and those that fit equally well by name. The score is above 0, and higher is
/// better. The hits have no attributes. Gives up with an error once `stop` is set.
pub fn search_words(
    sources: &Sources,
    set: &VectorSet,
    query: &Mentions,
    stop: &AtomicBool,
) -> Result<Vec<Hit>> {
    let prefix = set.prefix();
    // Without files there are only recent records.
    let cache = sources.files.first().map(|file| file.table().part_cache());
    let start = || (Tally::default(), Counted::default());
    let results = sources.each_part(
        &prefix,
        stop,
        start,
        |(tally, counted), part, source, id| {
            let words = cache.zip(id).and_then(|(cache, id)| {
                cache.words(id, &query.field, || PartWords::count(part, &query.field))
            });
            // The entry, the word and how often it is there.
            let mut found: Vec<(usize, u8, u8)> = Vec::new();
            if let Some(words) = &words {
                for (index, hash) in query.words.hashes.iter().enumerate() {
                    found.extend(words.with(*hash).map(|(entry, n)| (entry, index as u8, n)));
                }
                found.sort_unstable();
            }
            let mut found = found.into_iter().peekable();
            let filter = query.filter.as_ref();
            let mut filter = filter.map(|filter| filter.on(part.packed()));
            for place in part.places_with(&prefix) {
                // For each one, because a complex filter can take long.
                if stop.load(Relaxed) {
                    return Err(DatastoreError::Stopped);
                }
                let entry = &part.entries()[place];
                let vector = part.vector(entry);
                let Some(vector) = vector.filter(|v| v.dimensions == set.shape.dimensions) else {
                    continue;
                };
                match &words {
                    None => counted.read(vector.attributes, query),
                    Some(words) => {
                        counted.clear();
                        let length = words.lengths[place];
                        if length != NO_TEXT {
                            counted.has_text = true;
                            counted.length = length;
                        }
                        while let Some((of, word, count)) = found.next_if(|(of, ..)| *of <= place) {
                            if of == place {
                                counted.repeats.push((word, count));
                            }
                        }
                    }
                }
                let filter = filter.as_mut();
                if counted.has_text
                    && filter.is_none_or(|filter| filter.accepts(vector.index, vector.attributes))
                    && sources.is_current(entry, source)?
                {
                    tally.add(&entry.key[prefix.len()..], counted);
                }
            }
            Ok(())
        },
    )?;

    let texts: u64 = results.iter().map(|(tally, _)| tally.texts).sum();
    let length: u64 = results.iter().map(|(tally, _)| tally.length).sum();
    let mut having = vec![0u64; query.words.all.len()];
    for (word, _) in results.iter().flat_map(|(tally, _)| &tally.repeats) {
        having[usize::from(*word)] += 1;
    }
    let weights: Vec<f64> = (having.iter())
        .map(|&having| {
            let (having, texts) = (having as f64, texts as f64);
            (1.0 + (texts - having + 0.5) / (having + 0.5)).ln()
        })
        .collect();
    let average = length as f64 / texts as f64;
    let mut ranked = Vec::new();
    for (tally, _) in results {
        let mut repeats = tally.repeats.iter();
        for found in tally.matches {
            let length = 1.0 - LENGTH + LENGTH * f64::from(found.length) / average;
            let words = repeats.by_ref().take(usize::from(found.different));
            let score = words.map(|(word, count)| {
                let count = f64::from(*count);
                weights[usize::from(*word)] * count * (REPEATS + 1.0) / (count + REPEATS * length)
            });
            ranked.push((score.sum::<f64>(), found.element));
        }
    }
    keep_best(&mut ranked, query.count);
    Ok(to_hits(ranked))
}

fn to_hits(ranked: Vec<(f64, Box<str>)>) -> Vec<Hit> {
    let hits = ranked.into_iter().map(|(score, element)| Hit {
        element: element.into(),
        score,
        attributes: String::new(),
    });
    hits.collect()
}

/// Highest score first, then by name.
fn keep_best(ranked: &mut Vec<(f64, Box<str>)>, count: usize) {
    let order = |a: &(f64, Box<str>), b: &(f64, Box<str>)| -> Ordering {
        b.0.total_cmp(&a.0).then_with(|| a.1.cmp(&b.1))
    };
    if count < ranked.len() {
        ranked.select_nth_unstable_by(count, order);
        ranked.truncate(count);
    }
    ranked.sort_unstable_by(order);
}

/// Combines the results of several searches, each with the best first. What counts is the rank in
/// each, because their scores can't be compared. That is called reciprocal rank fusion. The hits
/// have no attributes.
pub fn combine(results: Vec<Vec<Hit>>, count: usize) -> Vec<Hit> {
    let mut scores: HashMap<Box<str>, f64> = HashMap::new();
    for hits in results {
        for (index, hit) in hits.into_iter().enumerate() {
            let score = 1.0 / (RANK_OFFSET + 1.0 + index as f64);
            *scores.entry(hit.element.into()).or_default() += score;
        }
    }
    let ranked = scores.into_iter().map(|(element, score)| (score, element));
    let mut ranked = ranked.collect();
    keep_best(&mut ranked, count);
    to_hits(ranked)
}

/// What `read_text` comes across.
enum Reading<'a> {
    /// The field. If it is there twice, only the last one counts, as for filters.
    Start,
    Text(&'a str),
}

/// Reads the text in a field of the attributes, which are a JSON object or nothing, or the list of
/// texts in it. Returns whether there is one.
fn read_text(attributes: &[u8], field: &str, found: &mut dyn FnMut(Reading)) -> bool {
    if attributes.is_empty() {
        return false;
    }
    let mut json = serde_json::Deserializer::from_slice(attributes);
    json.deserialize_map(FieldReader { field, found })
        .unwrap_or(false)
}

/// Reads only one field, because this runs for many elements.
struct FieldReader<'a, 'f> {
    field: &'a str,
    found: &'a mut (dyn FnMut(Reading) + 'f),
}

impl<'de> Visitor<'de> for FieldReader<'_, '_> {
    type Value = bool;

    fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str("an object")
    }

    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> std::result::Result<bool, A::Error> {
        let mut has_text = false;
        while let Some(is_field) = map.next_key_seed(IsNamed(self.field))? {
            if is_field {
                (self.found)(Reading::Start);
                has_text = map.next_value_seed(TextReader { found: self.found })?;
            } else {
                map.next_value::<IgnoredAny>()?;
            }
        }
        Ok(has_text)
    }
}

struct IsNamed<'a>(&'a str);

impl<'de> DeserializeSeed<'de> for IsNamed<'_> {
    type Value = bool;

    fn deserialize<D: Deserializer<'de>>(self, json: D) -> std::result::Result<bool, D::Error> {
        let name: Cow<str> = serde::Deserialize::deserialize(json)?;
        Ok(name == self.0)
    }
}

/// Finds texts, also in lists. Anything else has none.
struct TextReader<'a, 'f> {
    found: &'a mut (dyn FnMut(Reading) + 'f),
}

impl<'de> DeserializeSeed<'de> for TextReader<'_, '_> {
    type Value = bool;

    fn deserialize<D: Deserializer<'de>>(self, json: D) -> std::result::Result<bool, D::Error> {
        json.deserialize_any(self)
    }
}

impl<'de> Visitor<'de> for TextReader<'_, '_> {
    type Value = bool;

    fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str("any value")
    }

    fn visit_str<E>(self, text: &str) -> std::result::Result<bool, E> {
        (self.found)(Reading::Text(text));
        Ok(true)
    }

    fn visit_unit<E>(self) -> std::result::Result<bool, E> {
        Ok(false)
    }

    fn visit_bool<E>(self, _: bool) -> std::result::Result<bool, E> {
        Ok(false)
    }

    fn visit_i64<E>(self, _: i64) -> std::result::Result<bool, E> {
        Ok(false)
    }

    fn visit_u64<E>(self, _: u64) -> std::result::Result<bool, E> {
        Ok(false)
    }

    fn visit_f64<E>(self, _: f64) -> std::result::Result<bool, E> {
        Ok(false)
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut items: A) -> std::result::Result<bool, A::Error> {
        let mut has_text = false;
        loop {
            let reader = TextReader {
                found: &mut *self.found,
            };
            match items.next_element_seed(reader)? {
                Some(is_text) => has_text |= is_text,
                None => return Ok(has_text),
            }
        }
    }

    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> std::result::Result<bool, A::Error> {
        while map.next_entry::<IgnoredAny, IgnoredAny>()?.is_some() {}
        Ok(false)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn words_in(text: &str) -> Vec<String> {
        let mut words = Vec::new();
        each_word(text, |word| words.push(word.text.to_lower()));
        words
    }

    #[test]
    fn texts_are_split_into_words() {
        for (text, words) in [
            ("", &[][..]),
            (" .,", &[]),
            ("a", &["a"]),
            ("Deploy to eu-west-1!", &["deploy", "to", "eu", "west", "1"]),
            ("error E0382, twice", &["error", "e0382", "twice"]),
            ("snake_case x", &["snake", "case", "x"]),
            ("Über Straße ÉTÉ", &["über", "straße", "été"]),
            ("naïve", &["naïve"]),
            ("a–b “quoted”", &["a", "b", "quoted"]),
            ("ПРИВЕТ мир", &["привет", "мир"]),
            ("我爱Rust语言", &["我", "爱", "rust", "语", "言"]),
            ("v我", &["v", "我"]),
            ("東京 is", &["東", "京", "is"]),
        ] {
            assert_eq!(words_in(text), words, "{text}");
        }
    }

    #[test]
    fn words_are_looked_up_in_any_case() {
        let words = Words::new("Über the THE Rust 1 1").unwrap();
        assert_eq!(words.all, ["über", "the", "rust", "1"]);
        let mut found = Vec::new();
        each_word("RUST über 1 q the 11", |word| {
            found.push(words.find(&word).ok())
        });
        assert_eq!(found, [Some(2), Some(0), Some(3), None, Some(1), None]);

        let many = |count| (0..count).map(|i| format!("w{i} ")).collect::<String>();
        let most = Words::new(&many(Words::MAX)).unwrap();
        let mut index = 0;
        each_word(&many(Words::MAX), |word| {
            assert_eq!(most.find(&word), Ok(index));
            index += 1;
        });
        for invalid in ["", "?!", &many(Words::MAX + 1)] {
            assert!(Words::new(invalid).is_err());
        }
    }

    #[test]
    fn reads_the_text_of_one_field() {
        let query = Mentions {
            words: Words::new("red blue").unwrap(),
            field: "t".into(),
            count: 1,
            filter: None,
        };
        let mut counted = Counted::default();
        for (attributes, expected) in [
            (r#"{"t":"Red red x"}"#, Some((3, &[(0, 2)][..]))),
            (r#"{"a":"red","t":"r\u0065d"}"#, Some((1, &[(0, 1)]))),
            (
                r#"{"t":["blue",1,null,{"red":"red"},["red"]]}"#,
                Some((2, &[(0, 1), (1, 1)])),
            ),
            (r#"{"\u0074":"","a":{"t":"red"}}"#, Some((0, &[]))),
            (r#"{"t":"red","t":"blue"}"#, Some((1, &[(1, 1)]))),
            (r#"{"t":"red","t":5}"#, None),
            (r#"{"t":7}"#, None),
            (r#"{"t":[]}"#, None),
            (r#"{"T":"red"}"#, None),
            ("{}", None),
            ("", None),
        ] {
            counted.read(attributes.as_bytes(), &query);
            let found = (counted.has_text).then_some((counted.length, &counted.repeats[..]));
            assert_eq!(found, expected, "{attributes}");
        }
        let often = format!(r#"{{"t":"{}"}}"#, "red ".repeat(300));
        counted.read(often.as_bytes(), &query);
        assert_eq!(counted.repeats, [(0, 255)]);
        assert_eq!(counted.length, 300);
    }

    #[test]
    fn counts_the_words_of_a_part() {
        let shape = crate::Shape {
            dimensions: 1,
            distance: crate::Distance::Cosine,
        };
        let set = VectorSet::new("s".parse().unwrap(), crate::Definition::next(None, shape));
        let set = set.unwrap();
        let part = |attributes: &[&str]| {
            let records = attributes.iter().enumerate().map(|(i, attributes)| {
                let element = crate::Element {
                    vector: crate::Vector::new(vec![1.0]).unwrap(),
                    attributes: crate::Attributes::new(attributes.to_string()).unwrap(),
                };
                Ok(crate::datastore::Record {
                    key: set.key(&format!("{i:06}")).unwrap().into(),
                    value: Some(element.to_value()),
                    timestamp: 1,
                })
            });
            Part::compact(records).unwrap()
        };
        let often = format!(r#"{{"t":"{}"}}"#, "red ".repeat(300));
        let texts = [
            r#"{"t":"red Blue RED"}"#,
            "",
            r#"{"t":["über","red"]}"#,
            r#"{"t":""}"#,
            r#"{"t":"red","t":5}"#,
            &often,
        ];
        let words = PartWords::count(&part(&texts), "t").unwrap();
        assert_eq!(*words.lengths, [3, NO_TEXT, 2, 0, NO_TEXT, 300]);
        let with = |word: &str| {
            let hash = Words::new(word).unwrap().hashes[0];
            words.with(hash).collect::<Vec<_>>()
        };
        assert_eq!(with("red"), [(0, 2), (2, 1), (5, 255)]);
        assert_eq!(with("blue"), [(0, 1)]);
        assert_eq!(with("ÜBER"), [(2, 1)]);
        assert_eq!(with("green"), []);

        let most = vec![r#"{"t":"red"}"#; 1 << ENTRY_BITS];
        let words = PartWords::count(&part(&most), "t").unwrap();
        let hash = Words::new("red").unwrap().hashes[0];
        assert!(words.with(hash).eq((0..most.len()).map(|entry| (entry, 1))));
        let too_many = [&most[..], &[""]].concat();
        assert!(PartWords::count(&part(&too_many), "t").is_none());
    }

    #[test]
    fn what_several_searches_found_comes_first() {
        let hits = |names: &str| {
            let hit = |name: &str| Hit {
                element: name.to_string(),
                score: 9.0,
                attributes: String::new(),
            };
            names.split(' ').map(hit).collect::<Vec<_>>()
        };
        let combined = combine(vec![hits("a b c"), hits("d c")], 3);
        let names: Vec<_> = combined.iter().map(|hit| &hit.element[..]).collect();
        // The first two have the same rank, so they come by name.
        assert_eq!(names, ["c", "a", "d"]);
        assert_eq!(combined[0].score, 1.0 / 63.0 + 1.0 / 62.0);
        assert!(combine(Vec::new(), 3).is_empty());
    }
}
