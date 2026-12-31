//! Commands for sets of vectors. Except for those with a dot, they are those of Redis.

use std::ops::Bound;
use std::sync::Arc;

use super::arguments::Arguments;
use super::keys::View;
use super::reply::{Failure, Reply};
use crate::blocking::run_blocking;
use crate::datastore::key_range;
use crate::limits::MAX_VALUE_LEN;
use crate::{
    combine, Attributes, Branch, Change, Conflict, Definition, Distance, Edit, Element, Expected,
    Filter, Hit, Mentions, Nearest, PageLimit, ReservedKey, SetName, Shape, Update, Updated, Value,
    Vector, VectorSet, Words,
};

type Answer = Result<Reply, Failure>;

/// The most elements that one command finds or lists.
const MAX_COUNT: usize = PageLimit::MAX.items;
const DEFAULT_COUNT: usize = 10;
/// How many elements each of two searches finds before their results are combined, in relation to
/// how many are wanted, and at least. With more, an element that is far down in both can still
/// come before one that is high up in one of them.
const TO_COMBINE: usize = 4;
const MIN_TO_COMBINE: usize = 100;

#[derive(Debug)]
pub struct VectorCommand {
    set: SetName,
    action: Action,
}

#[derive(Debug)]
enum Action {
    Add {
        element: String,
        vector: Vector,
        /// `None` keeps those that the element has.
        attributes: Option<Attributes>,
    },
    SetAttributes(String, Attributes),
    Remove(String),
    /// Only makes the set disappear. `remove_dropped` then frees the space.
    Drop,
    Create(Shape),
    Search {
        target: Target,
        /// The vector in it is only a placeholder if the target is an element.
        count: usize,
        /// How different they can be, in the terms of the scores that clients see.
        epsilon: Option<f64>,
        filter: Option<Filter>,
        with_scores: bool,
        with_attributes: bool,
    },
    /// Finds elements by the words in an attribute, and by a vector too if there is one.
    SearchWords {
        words: Words,
        field: Arc<str>,
        target: Option<Target>,
        count: usize,
        filter: Option<Filter>,
        with_scores: bool,
        with_attributes: bool,
    },
    Count,
    Describe,
    Dimensions,
    GetVector(String),
    GetAttributes(String),
    Contains(String),
    Range {
        start: Bound<String>,
        end: Bound<String>,
        /// `None` for all, which fails if they are too many.
        count: Option<usize>,
    },
}

#[derive(Debug)]
enum Target {
    Vector(Vector),
    Element(String),
}

impl Target {
    /// Roughly what it takes up in memory.
    fn bytes(&self) -> usize {
        match self {
            Target::Vector(vector) => size_of_val(vector.numbers()),
            Target::Element(element) => element.len(),
        }
    }

    fn vector(&self, view: &mut View, set: &VectorSet) -> Result<Vector, Failure> {
        let vector = match self {
            Target::Vector(vector) => vector.clone(),
            Target::Element(element) => match get(view, set, element)? {
                Some(found) => found.vector,
                None => return Err(Failure::new("element not found in set")),
            },
        };
        check_dimensions(set, &vector)?;
        Ok(vector)
    }
}

impl VectorCommand {
    /// Returns `None` for other commands.
    pub fn parse(name: &str, arguments: &mut Arguments) -> Result<Option<VectorCommand>, Failure> {
        let is_known = [
            "VADD",
            "VCARD",
            "VDIM",
            "VEC.CREATE",
            "VEC.SEARCH",
            "VEMB",
            "VGETATTR",
            "VINFO",
            "VISMEMBER",
            "VRANGE",
            "VREM",
            "VSETATTR",
            "VSIM",
        ]
        .contains(&name);
        if !is_known {
            return Ok(None);
        }
        let set = arguments.text()?.parse()?;
        let action = match name {
            "VADD" => parse_add(arguments)?,
            "VSIM" => parse_search(arguments)?,
            "VEC.CREATE" => Action::Create(parse_shape(arguments)?),
            "VEC.SEARCH" => parse_word_search(arguments)?,
            "VRANGE" => parse_range(arguments)?,
            "VREM" => Action::Remove(arguments.text()?),
            "VSETATTR" => {
                let element = arguments.text()?;
                Action::SetAttributes(element, Attributes::new(arguments.text()?)?)
            }
            "VCARD" => Action::Count,
            "VDIM" => Action::Dimensions,
            "VINFO" => Action::Describe,
            "VGETATTR" => Action::GetAttributes(arguments.text()?),
            "VISMEMBER" => Action::Contains(arguments.text()?),
            _ => {
                let element = arguments.text()?;
                if !arguments.is_empty() {
                    return Err(Failure::new(
                        "VEMB has no option RAW, as nothing is quantized",
                    ));
                }
                Action::GetVector(element)
            }
        };
        arguments.end()?;
        Ok(Some(VectorCommand { set, action }))
    }

    pub fn drop(set: SetName) -> VectorCommand {
        VectorCommand {
            set,
            action: Action::Drop,
        }
    }

    pub fn is_write(&self) -> bool {
        matches!(
            self.action,
            Action::Add { .. }
                | Action::SetAttributes(..)
                | Action::Remove(_)
                | Action::Drop
                | Action::Create(_)
        )
    }

    /// Whether this goes through the whole set, which can take long.
    pub fn is_search(&self) -> bool {
        matches!(
            self.action,
            Action::Search { .. } | Action::SearchWords { .. } | Action::Count | Action::Describe
        )
    }

    /// Whether the answer depends on which elements there are.
    pub fn reads_range(&self) -> bool {
        self.is_search() || matches!(self.action, Action::Range { .. })
    }

    /// Roughly what it takes up in memory.
    pub fn bytes(&self) -> usize {
        let vector_len = |vector: &Vector| size_of_val(vector.numbers());
        let action = match &self.action {
            Action::Add {
                element,
                vector,
                attributes,
            } => {
                element.len()
                    + vector_len(vector)
                    + attributes.as_ref().map_or(0, |attributes| attributes.len())
            }
            Action::SetAttributes(element, attributes) => element.len() + attributes.len(),
            Action::Search { target, filter, .. } => {
                filter.as_ref().map_or(0, Filter::bytes) + target.bytes()
            }
            Action::SearchWords {
                words,
                field,
                target,
                filter,
                ..
            } => {
                let filter = filter.as_ref().map_or(0, Filter::bytes);
                let target = target.as_ref().map_or(0, Target::bytes);
                filter + target + words.bytes() + field.len()
            }
            Action::Remove(element)
            | Action::GetVector(element)
            | Action::GetAttributes(element)
            | Action::Contains(element) => element.len(),
            Action::Range { start, end, .. } => [start, end]
                .into_iter()
                .map(|bound| match bound {
                    Bound::Included(element) | Bound::Excluded(element) => element.len(),
                    Bound::Unbounded => 0,
                })
                .sum(),
            Action::Drop
            | Action::Create(_)
            | Action::Count
            | Action::Describe
            | Action::Dimensions => 0,
        };
        size_of::<VectorCommand>() + String::from(self.set.clone()).len() + action
    }

    pub fn run(&self, view: &mut View) -> Answer {
        let definition = view.get(&self.set.key())?;
        let definition = definition.as_ref().map(Definition::from_value);
        let definition = definition.transpose()?;
        let set = definition.and_then(|definition| VectorSet::new(self.set.clone(), definition));

        if let Action::Add {
            element,
            vector,
            attributes,
        } = &self.action
        {
            let shape = Shape {
                dimensions: vector.numbers().len(),
                distance: Distance::Cosine,
            };
            let set = set.unwrap_or_else(|| self.make_set(view, definition, shape));
            check_dimensions(&set, vector)?;
            return add(view, &set, element, vector, attributes.as_ref());
        }
        if let Action::Create(shape) = &self.action {
            return match set {
                None => {
                    self.make_set(view, definition, *shape);
                    Ok(Reply::Flag(true))
                }
                Some(set) if set.shape == *shape => Ok(Reply::Flag(false)),
                Some(set) => Err(Failure::new(format!(
                    "The set exists, with {} numbers per vector and {} as distance",
                    set.shape.dimensions, set.shape.distance
                ))),
            };
        }
        // As in Redis, a missing set is mostly the same as an empty one.
        let Some(set) = set else {
            return Ok(match self.action {
                Action::SetAttributes(..)
                | Action::Remove(_)
                | Action::Drop
                | Action::Contains(_) => Reply::Flag(false),
                Action::Search { .. } | Action::SearchWords { .. } | Action::Range { .. } => {
                    Reply::List(Vec::new())
                }
                Action::Count => Reply::Number(0),
                Action::Dimensions => return Err(Failure::new("key does not exist")),
                _ => Reply::Null,
            });
        };
        Ok(match &self.action {
            Action::Add { .. } | Action::Create(_) => unreachable!("handled above"),
            Action::SetAttributes(element, attributes) => {
                let Some(found) = get(view, &set, element)? else {
                    return Ok(Reply::Flag(false));
                };
                return add(view, &set, element, &found.vector, Some(attributes))
                    .map(|_| Reply::Flag(true));
            }
            Action::Remove(element) => {
                let exists = get(view, &set, element)?.is_some();
                if exists {
                    view.changes.insert(set.key(element)?, None);
                }
                Reply::Flag(exists)
            }
            Action::Drop => {
                let dropped = definition.map(|definition| definition.dropped().to_value());
                view.changes.insert(self.set.key(), dropped);
                Reply::Flag(true)
            }
            Action::Search {
                target,
                count,
                epsilon,
                filter,
                with_scores,
                with_attributes,
            } => {
                let vector = target.vector(view, &set)?;
                let distance = set.shape.distance;
                let min_score = epsilon.map(|epsilon| min_score(distance, epsilon));
                let query = Nearest {
                    vector,
                    count: *count,
                    min_score: min_score.transpose()?,
                    filter: filter.clone(),
                    with_attributes: *with_attributes,
                };
                let mut hits = view.snapshot.nearest(&set, &query, view.stop)?;
                for hit in &mut hits {
                    hit.score = shown_score(distance, hit.score);
                }
                shown_hits(view, hits, *with_scores, *with_attributes, None)?
            }
            Action::SearchWords {
                words,
                field,
                target,
                count,
                filter,
                with_scores,
                with_attributes,
            } => {
                let vector = target.as_ref().map(|target| target.vector(view, &set));
                let vector = vector.transpose()?;
                let to_find = match vector {
                    Some(_) => (count * TO_COMBINE).max(MIN_TO_COMBINE),
                    None => *count,
                };
                let query = Mentions {
                    words: words.clone(),
                    field: field.clone(),
                    count: to_find,
                    filter: filter.clone(),
                };
                let mut hits = view.snapshot.mentions(&set, &query, view.stop)?;
                if let Some(vector) = vector {
                    let query = Nearest {
                        vector,
                        count: to_find,
                        min_score: None,
                        filter: query.filter,
                        with_attributes: false,
                    };
                    let similar = view.snapshot.nearest(&set, &query, view.stop)?;
                    hits = combine(vec![hits, similar], *count);
                }
                let load = with_attributes.then_some(&set);
                shown_hits(view, hits, *with_scores, *with_attributes, load)?
            }
            Action::Count => Reply::Number(view.snapshot.count_vectors(&set, view.stop)?),
            Action::Describe => {
                let size = view.snapshot.count_vectors(&set, view.stop)?;
                let mut entries = vec![("quant-type", "f32".to_string().into())];
                entries.extend(shape_entries(set.shape));
                entries.push(("size", Reply::Number(size)));
                Reply::Map(entries)
            }
            Action::Dimensions => Reply::Number(set.shape.dimensions as u64),
            Action::GetVector(element) => {
                let Some(found) = get(view, &set, element)? else {
                    return Ok(Reply::Null);
                };
                view.count_bytes(size_of_val(found.vector.numbers()))?;
                let numbers = found.vector.numbers().iter();
                Reply::List(numbers.map(|number| shortest(*number)).collect())
            }
            Action::GetAttributes(element) => {
                let found = get(view, &set, element)?;
                let text = found.and_then(|found| found.attributes.into_text());
                view.count_bytes(text.as_ref().map_or(0, String::len))?;
                text.into()
            }
            Action::Contains(element) => Reply::Flag(get(view, &set, element)?.is_some()),
            Action::Range { start, end, count } => range(view, &set, start, end, *count)?,
        })
    }

    fn make_set(&self, view: &mut View, previous: Option<Definition>, shape: Shape) -> VectorSet {
        let definition = Definition::next(previous, shape);
        let set = VectorSet::new(self.set.clone(), definition);
        let set = set.expect("a new set has a shape");
        let value = Some(definition.to_value());
        view.changes.insert(self.set.key(), value);
        set
    }
}

/// With `load`, the hits don't have their attributes yet, and get those from this set. Attributes
/// can be large, so that is only done for the hits that are shown.
fn shown_hits(
    view: &mut View,
    hits: Vec<Hit>,
    scores: bool,
    attributes: bool,
    load: Option<&VectorSet>,
) -> Answer {
    let mut found = Vec::with_capacity(hits.len());
    for mut hit in hits {
        if let Some(set) = load {
            let element = get(view, set, &hit.element)?;
            let text = element.and_then(|element| element.attributes.into_text());
            hit.attributes = text.unwrap_or_default();
        }
        let mut details = Vec::new();
        let mut bytes = hit.element.len();
        if scores {
            details.push(("score", Reply::Decimal(hit.score)));
        }
        if attributes {
            bytes += hit.attributes.len();
            let attributes = Some(hit.attributes).filter(|text| !text.is_empty());
            details.push(("attributes", attributes.into()));
        }
        view.count_bytes(bytes)?;
        found.push((hit.element, details));
    }
    Ok(Reply::Found(found))
}

/// The score that clients see.
fn shown_score(distance: Distance, score: f64) -> f64 {
    match distance {
        // As in Redis, from 0 to 1.
        Distance::Cosine => (1.0 + score) / 2.0,
        Distance::Dot => score,
        Distance::Euclidean => 0.0 - score,
    }
}

/// What the score of a hit has to be at least, given how different it can be.
fn min_score(distance: Distance, epsilon: f64) -> Result<f64, Failure> {
    match distance {
        Distance::Cosine => Ok(1.0 - 2.0 * epsilon),
        Distance::Euclidean => Ok(0.0 - epsilon),
        Distance::Dot => Err(Failure::new(
            "EPSILON doesn't work for dot products, because they have no highest value",
        )),
    }
}

/// The number as it was sent, and not as the longer one that has the same value as an f64.
fn shortest(number: f32) -> Reply {
    let text = number.to_string();
    Reply::Decimal(text.parse().expect("numbers can be read again"))
}

fn check_dimensions(set: &VectorSet, vector: &Vector) -> crate::Result<()> {
    let (got, expected) = (vector.numbers().len(), set.shape.dimensions);
    match got == expected {
        true => Ok(()),
        false => Err(crate::error::DatastoreError::Dimensions { got, expected }),
    }
}

fn get(view: &mut View, set: &VectorSet, element: &str) -> crate::Result<Option<Element>> {
    let value = view.get(&set.key(element)?)?;
    Ok(value.as_ref().and_then(Element::from_value))
}

/// Answers whether the element is new.
fn add(
    view: &mut View,
    set: &VectorSet,
    element: &str,
    vector: &Vector,
    attributes: Option<&Attributes>,
) -> Answer {
    let key = set.key(element)?;
    let previous = get(view, set, element)?;
    let is_new = previous.is_none();
    let kept = previous.map(|previous| previous.attributes);
    let value = Element {
        vector: vector.clone(),
        attributes: attributes.cloned().or(kept).unwrap_or_default(),
    }
    .to_value();
    if value.len() > MAX_VALUE_LEN {
        return Err(Failure::new(format!(
            "A vector and its attributes can have up to {MAX_VALUE_LEN} bytes"
        )));
    }
    view.changes.insert(key, Some(value));
    Ok(Reply::Flag(is_new))
}

fn range(
    view: &mut View,
    set: &VectorSet,
    start: &Bound<String>,
    end: &Bound<String>,
    count: Option<usize>,
) -> Answer {
    let prefix = set.prefix();
    let (first, last) = key_range(Some(prefix.clone()), None, None);
    let bound = |bound: &Bound<String>, unbounded| match bound {
        Bound::Unbounded => unbounded,
        bound => bound.as_ref().map(|element| prefix.clone() + element),
    };
    let (mut start, end) = (bound(start, first), bound(end, last));
    let mut elements = Vec::new();
    let most = count.unwrap_or(MAX_COUNT);
    while elements.len() < most {
        let limit = PageLimit {
            items: most - elements.len(),
            ..PageLimit::MAX
        };
        let page = view.snapshot.scan_page(start, end.clone(), limit)?;
        for record in page.items {
            view.count_bytes(record.key.len())?;
            elements.push(record.key[prefix.len()..].to_string().into());
        }
        let Some(next) = page.next else {
            return Ok(Reply::List(elements));
        };
        start = Bound::Included(next);
    }
    if count.is_none() {
        return Err(Failure::new(format!(
            "There are more than {MAX_COUNT} elements. Ask for a part of them with a count, and go \
             on behind the last one"
        )));
    }
    Ok(Reply::List(elements))
}

fn parse_vector(arguments: &mut Arguments, kind: &str) -> Result<Vector, Failure> {
    match kind {
        "FP32" => Ok(Vector::from_bytes(&arguments.bytes()?)?),
        "VALUES" => {
            let invalid = || crate::error::DatastoreError::InvalidVector;
            let count: usize = arguments.number()?;
            if count > arguments.len() {
                return Err(invalid().into());
            }
            let mut numbers = Vec::with_capacity(count);
            for _ in 0..count {
                numbers.push(arguments.text()?.parse().map_err(|_| invalid())?);
            }
            Ok(Vector::new(numbers)?)
        }
        _ => Err(Failure::new(
            "The vector must be given as FP32 with bytes or as VALUES with a count and numbers. \
             REDUCE is not supported",
        )),
    }
}

/// Reads options that say how Redis builds or uses its index. Here, all vectors are compared, so
/// the answer is right whatever they are.
fn is_tuning(option: &str, arguments: &mut Arguments) -> Result<bool, Failure> {
    match option {
        "EF" | "M" | "FILTER-EF" => arguments.number::<u64>().map(|_| true),
        "CAS" | "TRUTH" | "NOTHREAD" => Ok(true),
        _ => Ok(false),
    }
}

fn parse_add(arguments: &mut Arguments) -> Result<Action, Failure> {
    let kind = arguments.text()?.to_ascii_uppercase();
    let vector = parse_vector(arguments, &kind)?;
    let element = arguments.text()?;
    let mut attributes = None;
    while let Some(option) = arguments.option()? {
        match option.as_str() {
            "SETATTR" => attributes = Some(Attributes::new(arguments.text()?)?),
            "NOQUANT" => {}
            "Q8" | "BIN" => {
                return Err(Failure::new(
                    "Vectors are always stored as they are, which is NOQUANT",
                ))
            }
            option if is_tuning(option, arguments)? => {}
            _ => return Err(arguments.unknown_option(&option)),
        }
    }
    Ok(Action::Add {
        element,
        vector,
        attributes,
    })
}

fn parse_target(arguments: &mut Arguments, kind: &str) -> Result<Target, Failure> {
    match kind {
        "ELE" => arguments.text().map(Target::Element),
        kind => parse_vector(arguments, kind).map(Target::Vector),
    }
}

fn parse_count(arguments: &mut Arguments) -> Result<usize, Failure> {
    let count = arguments.number()?;
    match (1..=MAX_COUNT).contains(&count) {
        true => Ok(count),
        false => Err(Failure::new(format!(
            "invalid COUNT: it must be between 1 and {MAX_COUNT}"
        ))),
    }
}

fn parse_word_search(arguments: &mut Arguments) -> Result<Action, Failure> {
    let (mut text, mut target) = (None, None);
    let (mut count, mut filter) = (DEFAULT_COUNT, None);
    let (mut with_scores, mut with_attributes) = (false, false);
    while let Some(option) = arguments.option()? {
        match option.as_str() {
            "TEXT" => text = Some((arguments.text()?.into(), Words::new(&arguments.text()?)?)),
            "ELE" | "FP32" | "VALUES" => target = Some(parse_target(arguments, &option)?),
            "WITHSCORES" => with_scores = true,
            "WITHATTRIBS" => with_attributes = true,
            "COUNT" => count = parse_count(arguments)?,
            "FILTER" => filter = Some(arguments.text()?.parse()?),
            _ => return Err(arguments.unknown_option(&option)),
        }
    }
    let Some((field, words)) = text else {
        return Err(Failure::new(
            "VEC.SEARCH needs TEXT with an attribute and the words to look for in it. VSIM only \
             searches by a vector",
        ));
    };
    Ok(Action::SearchWords {
        words,
        field,
        target,
        count,
        filter,
        with_scores,
        with_attributes,
    })
}

fn parse_search(arguments: &mut Arguments) -> Result<Action, Failure> {
    let kind = arguments.text()?.to_ascii_uppercase();
    let target = parse_target(arguments, &kind)?;
    let (mut count, mut epsilon, mut filter) = (DEFAULT_COUNT, None, None);
    let (mut with_scores, mut with_attributes) = (false, false);
    while let Some(option) = arguments.option()? {
        match option.as_str() {
            "WITHSCORES" => with_scores = true,
            "WITHATTRIBS" => with_attributes = true,
            "COUNT" => count = parse_count(arguments)?,
            "EPSILON" => {
                let most: f64 = arguments.number()?;
                if most.is_nan() || most <= 0.0 {
                    return Err(Failure::new("invalid EPSILON: it must be above 0"));
                }
                epsilon = Some(most);
            }
            "FILTER" => filter = Some(arguments.text()?.parse()?),
            option if is_tuning(option, arguments)? => {}
            _ => return Err(arguments.unknown_option(&option)),
        }
    }
    Ok(Action::Search {
        target,
        count,
        epsilon,
        filter,
        with_scores,
        with_attributes,
    })
}

fn parse_shape(arguments: &mut Arguments) -> Result<Shape, Failure> {
    let dimensions = arguments.number()?;
    if !(1..=Vector::MAX_LEN).contains(&dimensions) {
        return Err(Failure::new(format!(
            "A vector has between 1 and {} numbers",
            Vector::MAX_LEN
        )));
    }
    let mut distance = Distance::Cosine;
    while let Some(option) = arguments.option()? {
        match option.as_str() {
            "DISTANCE" => {
                let name = arguments.text()?.to_ascii_lowercase();
                distance = name
                    .parse()
                    .map_err(|()| Failure::new("The distance can be COSINE, DOT or EUCLIDEAN"))?;
            }
            _ => return Err(arguments.unknown_option(&option)),
        }
    }
    Ok(Shape {
        dimensions,
        distance,
    })
}

fn parse_range(arguments: &mut Arguments) -> Result<Action, Failure> {
    let mut bound = |unbounded: &str| {
        let text = arguments.text()?;
        match text.split_at_checked(1) {
            _ if text == unbounded => Ok(Bound::Unbounded),
            Some(("[", element)) => Ok(Bound::Included(element.to_string())),
            Some(("(", element)) => Ok(Bound::Excluded(element.to_string())),
            _ => Err(Failure::new(
                "A range goes from - or [first or (before to + or [last or (behind",
            )),
        }
    };
    let (start, end) = (bound("-")?, bound("+")?);
    let count: Option<i64> = match arguments.is_empty() {
        true => None,
        false => Some(arguments.number()?),
    };
    // As in Redis, a negative one stands for all.
    let count = count.and_then(|count| usize::try_from(count).ok());
    if count.is_some_and(|count| count > MAX_COUNT) {
        return Err(Failure::new(format!("The count can be up to {MAX_COUNT}")));
    }
    Ok(Action::Range { start, end, count })
}

/// Deletes some of what is left of sets with this name that were dropped, from the key `start` on.
/// Nothing finds that any more, so it can be done in several steps. Returns where to go on.
///
/// Nothing is deleted from a set that exists again meanwhile. If it was made anew, its generation
/// is one that no key had before. If a merge brought back the dropped one, it keeps what wasn't
/// deleted yet, because that can't be told apart from what the merge brought.
pub async fn remove_dropped(
    set: &SetName,
    start: Option<String>,
    branch: &Branch,
) -> Result<Option<String>, Failure> {
    loop {
        let (snapshot, set, start) = (branch.snapshot()?, set.clone(), start.clone());
        let page = run_blocking(move |_| {
            let key = set.key();
            let definition = snapshot.get(key.as_str())?;
            let Some((version, value)) =
                definition.and_then(|definition| Some((definition.version()?, definition.value?)))
            else {
                return Ok(None);
            };
            let Definition { generation, shape } = Definition::from_value(&value)?;
            let is_left_over = |key: &str| match ReservedKey::parse(key) {
                Some(ReservedKey::Vector { generation: of, .. }) => {
                    of != generation || shape.is_none()
                }
                _ => false,
            };
            let (start, end) = key_range(Some(set.all_vectors()), start, None);
            let mut page = snapshot.scan_page(start, end, PageLimit::MAX)?;
            page.items.retain(|record| is_left_over(&record.key));
            let unchanged = (String::from(key), Expected::Version(version));
            crate::Result::Ok(Some((page, unchanged)))
        });
        let Some((page, unchanged)) = page.await?? else {
            return Ok(None);
        };
        if page.items.is_empty() {
            return Ok(page.next);
        }
        let deletes = page
            .items
            .into_iter()
            .map(|record| Edit::Delete(record.key));
        // A merge can have brought back the set since the snapshot, together with vectors that
        // have the same keys. Then what is left over has to be looked up again.
        let update = Update::new(vec![unchanged], deletes.collect())?;
        if let Updated::Done { .. } = branch.update(update).await? {
            return Ok(page.next);
        }
    }
}

/// The names of sets, and with which one to go on.
pub fn list(view: &mut View, start: &str, limit: PageLimit) -> Answer {
    let prefix = SetName::DEFINITIONS;
    let from = Some(format!("{prefix}{start}"));
    let (start, end) = key_range(Some(prefix.to_string()), from, None);
    let page = view.snapshot.scan_page(start, end, limit)?;
    let name = |key: &str| key[prefix.len()..].to_string();
    let mut names = Vec::new();
    for record in &page.items {
        let definition = record.value.as_ref().map(Definition::from_value);
        if definition
            .transpose()?
            .is_some_and(|set| set.shape.is_some())
        {
            view.count_bytes(record.key.len())?;
            names.push(name(&record.key).into());
        }
    }
    let next = page.next.as_deref().map(name);
    Ok(Reply::Record(vec![
        ("next", next.into()),
        ("names", Reply::List(names)),
    ]))
}

fn shape_entries(shape: Shape) -> [(&'static str, Reply); 2] {
    [
        ("distance-metric", shape.distance.to_string().into()),
        ("vector-dim", Reply::Number(shape.dimensions as u64)),
    ]
}

/// A key as clients know it. For a set or a vector that has parts: the set, and the element.
pub fn shown_key(key: String) -> Reply {
    let text = |text: &str| Reply::from(text.to_string());
    match ReservedKey::parse(&key) {
        Some(ReservedKey::Set(set)) => Reply::Record(vec![("set", text(set))]),
        Some(ReservedKey::Vector { set, element, .. }) => {
            Reply::Record(vec![("set", text(set)), ("element", text(element))])
        }
        None => key.into(),
    }
}

/// The value of such a key: what a set is like, or the bytes of a vector and its attributes.
fn shown_value(key: &str, value: Option<Value>) -> Reply {
    let Some(value) = value else {
        return Reply::Null;
    };
    let shown = match ReservedKey::parse(key) {
        Some(ReservedKey::Set(_)) => match Definition::from_value(&value) {
            Ok(definition) => Some(definition.shape.map_or(Reply::Null, |shape| {
                Reply::Map(shape_entries(shape).into_iter().collect())
            })),
            Err(_) => None,
        },
        Some(ReservedKey::Vector { .. }) => Element::from_value(&value).map(|element| {
            Reply::Record(vec![
                ("vector", Reply::Bytes(element.vector.to_bytes())),
                ("attributes", element.attributes.into_text().into()),
            ])
        }),
        None => None,
    };
    shown.unwrap_or_else(|| value.into())
}

pub fn shown_change(change: Change) -> Reply {
    let key = &change.key;
    let before = shown_value(key, change.before);
    let after = shown_value(key, change.after);
    let key = shown_key(change.key);
    Reply::Record(vec![("key", key), ("before", before), ("after", after)])
}

pub fn shown_conflict(conflict: Conflict) -> Reply {
    let key = &conflict.key;
    let base = shown_value(key, conflict.base);
    let branch = shown_value(key, conflict.branch);
    let parent = shown_value(key, conflict.parent);
    Reply::Record(vec![
        ("key", shown_key(conflict.key)),
        ("before", base),
        ("branch", branch),
        ("parent", parent),
        ("version", conflict.version.into()),
    ])
}
