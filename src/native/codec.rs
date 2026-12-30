//! Requests and answers as bytes. All numbers are little-endian.

use std::fmt;

use bytes::{Buf, Bytes, BytesMut};
use serde::ser::{Serialize, SerializeMap, Serializer};

use crate::commands::{kept, Reply};
use crate::limits::{MAX_ARGUMENTS, MAX_COMMAND_BYTES, MAX_KEYS};

/// The length of a frame and the number of the request.
pub const FRAME_START: usize = 8;
/// The largest command, and room for the lengths of its parts.
pub const MAX_REQUEST_BYTES: usize = MAX_COMMAND_BYTES + 64 * 1024;
/// More than any answer has. Whoever sends more doesn't speak this protocol.
pub const MAX_ANSWER_BYTES: usize = 64 * 1024 * 1024;
/// Somebody without a token only needs to send that.
const MAX_BYTES_BEFORE_AUTH: usize = 4 * 1024;
/// Up to here, a request that is too large is skipped and gets an answer.
const MAX_SKIPPED_BYTES: usize = 512 * 1024 * 1024;
/// How many lists can be inside each other. No answer comes close.
const MAX_DEPTH: usize = 16;

/// What a client asks for. More than one command take effect together.
#[derive(Debug, PartialEq)]
pub struct Request {
    pub id: u32,
    /// Empty for the branch that the token is limited to, or else `main`.
    pub branch: String,
    /// Never empty, and neither is any of them.
    pub commands: Vec<Vec<Bytes>>,
}

#[derive(Debug, PartialEq)]
pub enum Frame {
    Request(Request),
    /// All of it has been read, but not kept.
    Skipped(u32, Reason),
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Reason {
    TooLarge,
    /// Other clients are sending so much that there is no room for it.
    NoRoom,
}

/// The client doesn't speak the protocol, so nothing that it sends can be trusted any more.
#[derive(Debug, PartialEq)]
pub struct Invalid(pub &'static str);

/// Finds the requests in what a client sends.
#[derive(Default)]
pub struct Reader {
    /// The request that is only read to find the next one, and how much of it is still to come.
    skip: Option<(u32, Reason, usize)>,
}

impl Reader {
    /// Takes the next request off the start of `input`. If it isn't complete, this returns `None`
    /// and must be called again once `input` has more.
    pub fn next(
        &mut self,
        input: &mut BytesMut,
        authenticated: bool,
    ) -> Result<Option<Frame>, Invalid> {
        if self.skip.is_none() {
            let Some((length, id)) = frame_start(input) else {
                return Ok(None);
            };
            if id == 0 {
                return Err(Invalid("a request can't have the number 0"));
            }
            let Some(body) = length.checked_sub(4) else {
                return Err(Invalid("a frame has at least 4 bytes after its length"));
            };
            if length > MAX_BYTES_BEFORE_AUTH && !authenticated {
                return Err(Invalid("too much data before authentication"));
            }
            if length > MAX_SKIPPED_BYTES {
                return Err(Invalid("a frame is far too large"));
            }
            if length <= MAX_REQUEST_BYTES {
                if input.len() < FRAME_START + body {
                    return Ok(None);
                }
                input.advance(FRAME_START);
                return request(id, input.split_to(body)).map(Some);
            }
            self.skip_frame(input, Reason::TooLarge);
        }
        let Some((id, reason, left)) = self.skip.take() else {
            return Ok(None);
        };
        let skipped = left.min(input.len());
        input.advance(skipped);
        if skipped < left {
            self.skip = Some((id, reason, left - skipped));
            return Ok(None);
        }
        Ok(Some(Frame::Skipped(id, reason)))
    }

    /// Doesn't keep the request that is arriving.
    pub fn skip_frame(&mut self, input: &mut BytesMut, reason: Reason) {
        if let Some((length, id)) = frame_start(input) {
            input.advance(FRAME_START);
            self.skip = Some((id, reason, length.saturating_sub(4)));
        }
    }

    /// Whether part of a request has been read.
    pub fn is_inside_request(&self, input: &BytesMut) -> bool {
        self.skip.is_some() || !input.is_empty()
    }

    /// How much room the request takes that is arriving, as far as that is known.
    pub fn request_bytes(&self, input: &BytesMut) -> usize {
        match (&self.skip, frame_start(input)) {
            (None, Some((length, _))) => length,
            _ => 0,
        }
    }
}

fn frame_start(input: &[u8]) -> Option<(usize, u32)> {
    let (length, rest) = input.split_first_chunk()?;
    let id = rest.first_chunk()?;
    Some((
        u32::from_le_bytes(*length) as usize,
        u32::from_le_bytes(*id),
    ))
}

fn request(id: u32, mut body: BytesMut) -> Result<Frame, Invalid> {
    const TOO_SHORT: Invalid = Invalid("a request is longer than its frame");
    let number = |body: &mut BytesMut| {
        body.try_get_u32_le()
            .map(|number| number as usize)
            .map_err(|_| TOO_SHORT)
    };
    let bytes = |body: &mut BytesMut| {
        let length = number(body)?;
        match length <= body.len() {
            true => Ok(body.split_to(length)),
            false => Err(TOO_SHORT),
        }
    };
    let branch = String::from_utf8(bytes(&mut body)?.to_vec())
        .map_err(|_| Invalid("the name of a branch is UTF-8 text"))?;
    let count = number(&mut body)?;
    if count == 0 {
        return Err(Invalid("a request has at least one command"));
    }
    let (mut commands, mut all) = (Vec::new(), 0);
    for _ in 0..count {
        let count = number(&mut body)?;
        if count == 0 {
            return Err(Invalid("a command has at least its name"));
        }
        all += count;
        // Each has a cost beyond its bytes.
        if all > MAX_ARGUMENTS || commands.len() == MAX_KEYS {
            return Ok(Frame::Skipped(id, Reason::TooLarge));
        }
        let mut parts = Vec::new();
        for _ in 0..count {
            parts.push(kept(bytes(&mut body)?));
        }
        commands.push(parts);
    }
    match body.is_empty() {
        true => Ok(Frame::Request(Request {
            id,
            branch,
            commands,
        })),
        false => Err(Invalid("a frame is longer than its request")),
    }
}

/// Writes a frame, whose length is only known once `body` has added its part.
fn frame(out: &mut Vec<u8>, id: u32, body: impl FnOnce(&mut Vec<u8>)) {
    let start = out.len();
    out.extend([0; 4]);
    out.extend(id.to_le_bytes());
    body(out);
    let length = number(out.len() - start - 4);
    out[start..start + 4].copy_from_slice(&length);
}

/// Nothing gets near the limit. If it did, a length that wraps around would let the content of a
/// value pass for the next frame.
fn number(number: usize) -> [u8; 4] {
    u32::try_from(number)
        .expect("every length and count fits into 32 bits")
        .to_le_bytes()
}

fn bytes(out: &mut Vec<u8>, bytes: &[u8]) {
    out.extend(number(bytes.len()));
    out.extend_from_slice(bytes);
}

/// Adds a request to `out`.
pub fn encode_request<C, P>(out: &mut Vec<u8>, id: u32, branch: &str, commands: &[C])
where
    C: AsRef<[P]>,
    P: AsRef<[u8]>,
{
    frame(out, id, |out| {
        bytes(out, branch.as_bytes());
        out.extend(number(commands.len()));
        for parts in commands {
            out.extend(number(parts.as_ref().len()));
            for part in parts.as_ref() {
                bytes(out, part.as_ref());
            }
        }
    });
}

mod kind {
    pub const NULL: u8 = b'N';
    pub const TRUE: u8 = b'T';
    pub const FALSE: u8 = b'F';
    pub const NUMBER: u8 = b'I';
    pub const DECIMAL: u8 = b'D';
    pub const TEXT: u8 = b'S';
    pub const BYTES: u8 = b'B';
    pub const LIST: u8 = b'L';
    pub const MAP: u8 = b'M';
    pub const ERROR: u8 = b'E';
}

/// Adds an answer to `out`. `unchanged` tells of errors whether the command surely did nothing.
pub fn encode_answer(out: &mut Vec<u8>, id: u32, reply: &Reply, unchanged: bool) {
    frame(out, id, |out| value(out, reply, unchanged));
}

fn text(out: &mut Vec<u8>, text: &str) {
    out.push(kind::TEXT);
    bytes(out, text.as_bytes());
}

fn map(out: &mut Vec<u8>, count: usize) {
    out.push(kind::MAP);
    out.extend(number(count));
}

fn value(out: &mut Vec<u8>, reply: &Reply, unchanged: bool) {
    let fields = |out: &mut Vec<u8>, fields: &[(&'static str, Reply)]| {
        for (name, field) in fields {
            bytes(out, name.as_bytes());
            value(out, field, unchanged);
        }
    };
    match reply {
        Reply::Status(status) => text(out, status),
        Reply::Text(string) => text(out, string),
        Reply::Number(number) => {
            out.push(kind::NUMBER);
            out.extend(number.to_le_bytes());
        }
        Reply::Flag(flag) => out.push(if *flag { kind::TRUE } else { kind::FALSE }),
        Reply::Decimal(number) => {
            out.push(kind::DECIMAL);
            out.extend(number.to_le_bytes());
        }
        Reply::Bytes(any) => {
            out.push(kind::BYTES);
            bytes(out, any);
        }
        Reply::Null | Reply::NoList => out.push(kind::NULL),
        Reply::List(items) => {
            out.push(kind::LIST);
            out.extend(number(items.len()));
            items.iter().for_each(|item| value(out, item, unchanged));
        }
        Reply::Map(entries) | Reply::Record(entries) => {
            map(out, entries.len());
            fields(out, entries);
        }
        Reply::Found(found) => {
            out.push(kind::LIST);
            out.extend(number(found.len()));
            for (element, details) in found {
                map(out, 1 + details.len());
                bytes(out, b"element");
                text(out, element);
                fields(out, details);
            }
        }
        Reply::Failure(failure) => {
            out.push(kind::ERROR);
            bytes(out, failure.code.as_bytes());
            bytes(out, failure.message.as_bytes());
            out.push(unchanged.into());
        }
    }
}

/// An answer as a client gets it.
#[derive(Clone, Debug, PartialEq)]
pub enum Answer {
    Null,
    Flag(bool),
    Number(u64),
    Decimal(f64),
    Text(String),
    /// Such as a value, which can be anything.
    Bytes(Vec<u8>),
    List(Vec<Answer>),
    /// In the order in which they were sent.
    Map(Vec<(String, Answer)>),
    Error(Refused),
}

/// Why a command didn't work.
#[derive(Clone, Debug, PartialEq, thiserror::Error)]
#[error("{code} {message}")]
pub struct Refused {
    /// A word by which programs can tell errors apart, such as `BUSY`.
    pub code: String,
    /// For people.
    pub message: String,
    /// The command surely had no effect, so nothing is done twice if it is sent again.
    pub unchanged: bool,
}

impl Answer {
    /// What a map has under this name.
    pub fn get(&self, name: &str) -> Option<&Answer> {
        match self {
            Answer::Map(entries) => {
                let mut entries = entries.iter();
                entries.find(|(n, _)| n == name).map(|(_, value)| value)
            }
            _ => None,
        }
    }
}

/// For people: text and values as they are, and everything else as JSON.
impl fmt::Display for Answer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Answer::Text(text) => f.write_str(text),
            Answer::Bytes(bytes) => f.write_str(&String::from_utf8_lossy(bytes)),
            Answer::Error(refused) => refused.fmt(f),
            other => {
                let short = serde_json::to_string(other).map_err(|_| fmt::Error)?;
                match short.len() <= 100 {
                    true => f.write_str(&short),
                    false => {
                        f.write_str(&serde_json::to_string_pretty(other).map_err(|_| fmt::Error)?)
                    }
                }
            }
        }
    }
}

/// Bytes that aren't text become `{"base64": ...}`.
impl Serialize for Answer {
    fn serialize<S: Serializer>(&self, to: S) -> Result<S::Ok, S::Error> {
        match self {
            Answer::Null => to.serialize_none(),
            Answer::Flag(flag) => to.serialize_bool(*flag),
            Answer::Number(number) => to.serialize_u64(*number),
            Answer::Decimal(number) => to.serialize_f64(*number),
            Answer::Text(text) => to.serialize_str(text),
            Answer::Bytes(bytes) => match std::str::from_utf8(bytes) {
                Ok(text) => to.serialize_str(text),
                Err(_) => {
                    use base64::Engine;
                    let mut map = to.serialize_map(Some(1))?;
                    let text = base64::engine::general_purpose::STANDARD.encode(bytes);
                    map.serialize_entry("base64", &text)?;
                    map.end()
                }
            },
            Answer::List(items) => to.collect_seq(items),
            Answer::Map(entries) => to.collect_map(entries.iter().map(|(n, v)| (n, v))),
            Answer::Error(refused) => {
                let mut map = to.serialize_map(Some(2))?;
                map.serialize_entry("error", &refused.code)?;
                map.serialize_entry("message", &refused.message)?;
                map.end()
            }
        }
    }
}

/// Reads an answer from the bytes of a frame that follow its number. `None` if that isn't one.
pub fn read_answer(mut body: &[u8]) -> Option<Answer> {
    let answer = answer(&mut body, 0)?;
    body.is_empty().then_some(answer)
}

fn take<'a>(body: &mut &'a [u8], length: usize) -> Option<&'a [u8]> {
    let (taken, rest) = body.split_at_checked(length)?;
    *body = rest;
    Some(taken)
}

fn answer(body: &mut &[u8], depth: usize) -> Option<Answer> {
    if depth > MAX_DEPTH {
        return None;
    }
    let length = |body: &mut &[u8]| body.try_get_u32_le().ok().map(|length| length as usize);
    let any = |body: &mut &[u8]| {
        let length = length(body)?;
        take(body, length).map(<[u8]>::to_vec)
    };
    let text = |body: &mut &[u8]| String::from_utf8(any(body)?).ok();
    Some(match body.try_get_u8().ok()? {
        kind::NULL => Answer::Null,
        kind::TRUE => Answer::Flag(true),
        kind::FALSE => Answer::Flag(false),
        kind::NUMBER => Answer::Number(body.try_get_u64_le().ok()?),
        kind::DECIMAL => Answer::Decimal(body.try_get_f64_le().ok()?),
        kind::TEXT => Answer::Text(text(body)?),
        kind::BYTES => Answer::Bytes(any(body)?),
        // The count is not believed before the items are there.
        kind::LIST => {
            let items = (0..length(body)?).map(|_| answer(body, depth + 1));
            Answer::List(items.collect::<Option<_>>()?)
        }
        kind::MAP => {
            let entries = (0..length(body)?).map(|_| Some((text(body)?, answer(body, depth + 1)?)));
            Answer::Map(entries.collect::<Option<_>>()?)
        }
        kind::ERROR => Answer::Error(Refused {
            code: text(body)?,
            message: text(body)?,
            unchanged: match body.try_get_u8().ok()? {
                0 => false,
                1 => true,
                _ => return None,
            },
        }),
        _ => return None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::commands::Failure;

    fn encoded(id: u32, branch: &str, commands: &[&[&str]]) -> Vec<u8> {
        let mut out = Vec::new();
        encode_request(&mut out, id, branch, commands);
        out
    }

    fn frame_of(body: &[u8]) -> Vec<u8> {
        let mut out = Vec::new();
        frame(&mut out, 1, |out| out.extend_from_slice(body));
        out
    }

    /// Everything in `input` that is complete, given to the reader in pieces of `size`.
    fn read(input: &[u8], size: usize, authenticated: bool) -> Result<Vec<Frame>, Invalid> {
        let (mut reader, mut buffer) = (Reader::default(), BytesMut::new());
        let mut frames = Vec::new();
        for piece in input.chunks(size) {
            buffer.extend_from_slice(piece);
            while let Some(frame) = reader.next(&mut buffer, authenticated)? {
                frames.push(frame);
            }
        }
        Ok(frames)
    }

    /// The example in docs/protocol.md.
    #[test]
    fn a_request_looks_as_described() {
        let request = encoded(7, "try-1", &[&["GET", "user:1"]]);
        let expected =
            b"\x26\0\0\0\x07\0\0\0\x05\0\0\0try-1\x01\0\0\0\x02\0\0\0\x03\0\0\0GET\x06\0\0\0user:1";
        assert_eq!(request, expected);
        let mut answer = Vec::new();
        encode_answer(&mut answer, 7, &Reply::Bytes(b"Ada".to_vec()), true);
        assert_eq!(answer, b"\x0c\0\0\0\x07\0\0\0B\x03\0\0\0Ada");
    }

    #[test]
    fn reads_requests_however_they_are_cut() {
        let mut input = encoded(1, "try", &[&["SET", "a", "b"], &["GET", ""]]);
        input.extend(encoded(2, "", &[&["PING"]]));
        input.extend(&encoded(3, "", &[&["PING"]])[..9]);
        let request = |id, branch: &str, commands: &[&[&'static str]]| {
            let parts = |parts: &&[&'static str]| parts.iter().map(|p| Bytes::from(*p)).collect();
            Frame::Request(Request {
                id,
                branch: branch.to_string(),
                commands: commands.iter().map(parts).collect(),
            })
        };
        for size in 1..=input.len() {
            assert_eq!(
                read(&input, size, true).unwrap(),
                [
                    request(1, "try", &[&["SET", "a", "b"], &["GET", ""]]),
                    request(2, "", &[&["PING"]])
                ]
            );
        }
    }

    #[test]
    fn skips_what_is_too_large() {
        let value = "v".repeat(MAX_REQUEST_BYTES);
        let mut input = encoded(1, "", &[&["SET", "a", &value]]);
        input.extend(encoded(2, "", &[&vec!["x"; MAX_ARGUMENTS + 1]]));
        input.extend(encoded(3, "", &vec![&["PING"][..]; MAX_KEYS + 1]));
        input.extend(encoded(4, "", &[&["PING"]]));
        for size in [1000, input.len()] {
            let frames = read(&input, size, true).unwrap();
            assert_eq!(
                frames[..3],
                [1, 2, 3].map(|id| Frame::Skipped(id, Reason::TooLarge))
            );
            assert!(matches!(&frames[3], Frame::Request(request) if request.id == 4));
        }
    }

    #[test]
    fn rejects_what_is_not_the_protocol() {
        let mut no_number = encoded(1, "", &[&["PING"]]);
        no_number[4] = 0;
        let command = |bytes: &[u8]| [&b"\0\0\0\0\x01\0\0\0"[..], bytes].concat();
        for wrong in [
            no_number,
            b"\x03\0\0\0\x01\0\0\0".to_vec(),
            b"\xff\xff\xff\xff\x01\0\0\0".to_vec(),
            frame_of(b""),
            frame_of(b"\xff\xff\xff\xff"),
            frame_of(b"\x01\0\0\0\xff\0\0\0\0"),
            frame_of(b"\0\0\0\0\0\0\0\0"),
            frame_of(&command(b"")),
            frame_of(&command(b"\0\0\0\0")),
            frame_of(&command(b"\x01\0\0\0\x05\0\0\0PING")),
            frame_of(&command(b"\x01\0\0\0\x04\0\0\0PING!")),
            frame_of(&command(b"\x02\0\0\0\x04\0\0\0PING")),
        ] {
            assert!(read(&wrong, 1, true).is_err(), "{wrong:?}");
        }
    }

    #[test]
    fn takes_little_from_clients_without_a_token() {
        let large = "v".repeat(MAX_BYTES_BEFORE_AUTH);
        assert!(read(&encoded(1, "", &[&["AUTH", &large]]), 100, false).is_err());
        assert!(read(&encoded(1, "", &[&["AUTH", "token"]]), 100, false).is_ok());
    }

    #[test]
    fn answers_arrive_as_they_were_sent() {
        let failure = Failure::with_code("BUSY", "later");
        let reply = Reply::List(vec![
            Reply::Null,
            Reply::NoList,
            Reply::Flag(true),
            Reply::Flag(false),
            Reply::Number(u64::MAX),
            Reply::Decimal(-0.5),
            Reply::Status("OK"),
            Reply::Text("é".to_string()),
            Reply::Bytes(vec![0xff, 0]),
            Reply::Map(vec![("a", Reply::Record(vec![("b", Reply::Null)]))]),
            Reply::Found(vec![(
                "e".to_string(),
                vec![("score", Reply::Decimal(1.0))],
            )]),
            Reply::Failure(failure),
        ]);
        let text = |text: &str| Answer::Text(text.to_string());
        let map = |name: &str, value| Answer::Map(vec![(name.to_string(), value)]);
        let found = vec![
            ("element".to_string(), text("e")),
            ("score".to_string(), Answer::Decimal(1.0)),
        ];
        let expected = Answer::List(vec![
            Answer::Null,
            Answer::Null,
            Answer::Flag(true),
            Answer::Flag(false),
            Answer::Number(u64::MAX),
            Answer::Decimal(-0.5),
            text("OK"),
            text("é"),
            Answer::Bytes(vec![0xff, 0]),
            map("a", map("b", Answer::Null)),
            Answer::List(vec![Answer::Map(found)]),
            Answer::Error(Refused {
                code: "BUSY".to_string(),
                message: "later".to_string(),
                unchanged: true,
            }),
        ]);
        let mut out = Vec::new();
        encode_answer(&mut out, 9, &reply, true);
        assert_eq!(frame_start(&out), Some((out.len() - 4, 9)));
        let body = &out[FRAME_START..];
        assert_eq!(read_answer(body), Some(expected));
        for end in 0..body.len() {
            assert_eq!(read_answer(&body[..end]), None);
        }
        // Lists in lists can't use up the stack.
        assert_eq!(read_answer(&b"L\x01\0\0\0".repeat(100_000)), None);
    }
}
