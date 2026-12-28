//! Reads commands, which are lists of byte strings, from what a client sends.

use bytes::{Buf, Bytes, BytesMut};

use crate::limits::MAX_VALUE_LEN;

/// The most that the arguments of one command can take up: the largest value, and some room for
/// its key and options.
pub const MAX_COMMAND_BYTES: usize = MAX_VALUE_LEN + 64 * 1024;
/// Enough for the largest update, in which each of 1,000 conditions and changes has 3 arguments.
const MAX_ARGUMENTS: usize = 8 * 1024;
/// Somebody without a token only needs to send that.
const MAX_BYTES_BEFORE_AUTH: usize = 4 * 1024;
const MAX_ARGUMENTS_BEFORE_AUTH: usize = 10;
/// Up to here, a command that is too large is skipped and gets an answer. This is what Redis
/// accepts at most.
const MAX_SKIPPED_BYTES: usize = 512 * 1024 * 1024;
/// Shorter arguments are copied. Each would otherwise keep the whole buffer that it arrived in,
/// which can be far larger.
const MIN_SHARED: usize = 16 * 1024;
/// What an argument takes up on top of its bytes, roughly.
const ARGUMENT_OVERHEAD: usize = 64;
/// Longer than the line of any valid length.
const MAX_LINE: usize = 32;

#[derive(Debug, PartialEq)]
pub enum Command {
    /// The name of the command and its arguments. Never empty.
    Complete(Vec<Bytes>),
    /// All of it has been read, but not kept.
    Skipped(Reason),
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Reason {
    TooLarge,
    /// Other clients are sending so much that there is no room for it.
    NoRoom,
}

/// The client doesn't speak the protocol, so there is no telling where its next command starts.
#[derive(Debug, PartialEq)]
pub struct Invalid(pub &'static str);

/// Keeps what it has read of a command, so that it never reads anything twice.
#[derive(Default)]
pub struct Parser {
    state: State,
    arguments: Vec<Bytes>,
    /// Arguments of the current command that have not been read in full.
    missing: usize,
    bytes: usize,
    /// Set if the rest of the command is only read to find the next one.
    skip: Option<Reason>,
}

#[derive(Default)]
enum State {
    /// Between two commands, or in the first line of one.
    #[default]
    Start,
    /// In the line with the length of an argument.
    Length,
    /// In an argument that has this many more bytes, without the line break after it.
    Argument(usize),
    /// In the line break after an argument.
    LineBreak,
}

impl Parser {
    /// Takes the next command off the start of `input`. If it isn't complete, this returns
    /// `None` and must be called again once `input` has more.
    pub fn next(
        &mut self,
        input: &mut BytesMut,
        authenticated: bool,
    ) -> Result<Option<Command>, Invalid> {
        loop {
            match self.state {
                State::Start => {
                    let Some(count) = length(input, b'*', "expected '*'")? else {
                        return Ok(None);
                    };
                    if count > MAX_ARGUMENTS_BEFORE_AUTH && !authenticated {
                        return Err(Invalid("too many arguments before authentication"));
                    }
                    if count > 1024 * 1024 {
                        return Err(Invalid("invalid multibulk length"));
                    }
                    // Redis ignores empty commands too.
                    if count > 0 {
                        self.missing = count;
                        self.skip = (count > MAX_ARGUMENTS).then_some(Reason::TooLarge);
                        self.state = State::Length;
                    }
                }
                State::Length => {
                    let Some(length) = length(input, b'$', "expected '$'")? else {
                        return Ok(None);
                    };
                    self.bytes = self.bytes.saturating_add(length);
                    if self.bytes > MAX_BYTES_BEFORE_AUTH && !authenticated {
                        return Err(Invalid("too much data before authentication"));
                    }
                    if self.bytes > MAX_SKIPPED_BYTES {
                        return Err(Invalid("invalid bulk length"));
                    }
                    if self.bytes > MAX_COMMAND_BYTES {
                        self.skip(Reason::TooLarge);
                    }
                    self.state = State::Argument(length);
                }
                State::Argument(length) if self.skip.is_some() => {
                    let skipped = length.min(input.len());
                    input.advance(skipped);
                    if skipped < length {
                        self.state = State::Argument(length - skipped);
                        return Ok(None);
                    }
                    self.state = State::LineBreak;
                }
                State::Argument(length) => {
                    if input.len() < length {
                        return Ok(None);
                    }
                    let argument = input.split_to(length);
                    self.arguments.push(match length < MIN_SHARED {
                        true => Bytes::copy_from_slice(&argument),
                        false => argument.freeze(),
                    });
                    self.state = State::LineBreak;
                }
                State::LineBreak => {
                    if input.len() < 2 {
                        return Ok(None);
                    }
                    if !input.starts_with(b"\r\n") {
                        return Err(Invalid("expected a line break after an argument"));
                    }
                    input.advance(2);
                    self.missing -= 1;
                    if self.missing > 0 {
                        self.state = State::Length;
                        continue;
                    }
                    let command = std::mem::take(self);
                    return Ok(Some(match command.skip {
                        Some(reason) => Command::Skipped(reason),
                        None => Command::Complete(command.arguments),
                    }));
                }
            }
        }
    }

    /// Drops what there is of the current command, and doesn't keep the rest either.
    pub fn skip(&mut self, reason: Reason) {
        self.skip.get_or_insert(reason);
        self.arguments = Vec::new();
    }

    /// Whether part of a command has been read.
    pub fn is_inside_command(&self) -> bool {
        !matches!(self.state, State::Start)
    }

    /// How much room the current command takes, as far as that is known.
    pub fn command_bytes(&self) -> usize {
        if self.skip.is_some() {
            return 0;
        }
        self.bytes + self.arguments.len() * ARGUMENT_OVERHEAD
    }
}

/// Reads a line with a length, like `*3`. A list or text that is null counts as empty.
fn length(
    input: &mut BytesMut,
    kind: u8,
    expected: &'static str,
) -> Result<Option<usize>, Invalid> {
    match input.first() {
        None => return Ok(None),
        Some(first) if *first != kind => return Err(Invalid(expected)),
        Some(_) => {}
    }
    let Some(end) = input.iter().take(MAX_LINE).position(|b| *b == b'\n') else {
        return match input.len() < MAX_LINE {
            true => Ok(None),
            false => Err(Invalid("too long a line for a length")),
        };
    };
    let line = input.split_to(end + 1);
    let number = line[1..end]
        .strip_suffix(b"\r")
        .and_then(|digits| std::str::from_utf8(digits).ok());
    match number {
        Some("-1") if kind == b'*' => Ok(Some(0)),
        Some(digits) if digits.bytes().all(|b| b.is_ascii_digit()) => digits
            .parse()
            .map(Some)
            .map_err(|_| Invalid("invalid length")),
        _ => Err(Invalid("invalid length")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn text(parts: &[&str]) -> Vec<u8> {
        let mut text = format!("*{}\r\n", parts.len()).into_bytes();
        for part in parts {
            text.extend(format!("${}\r\n{part}\r\n", part.len()).bytes());
        }
        text
    }

    fn complete(parts: &[&str]) -> Command {
        Command::Complete(parts.iter().map(|part| part.to_string().into()).collect())
    }

    /// Everything in `input` that is complete, given to the parser in pieces of `size`.
    fn parse(input: &[u8], size: usize, authenticated: bool) -> Result<Vec<Command>, Invalid> {
        let mut parser = Parser::default();
        let mut buffer = BytesMut::new();
        let mut commands = Vec::new();
        for piece in input.chunks(size) {
            buffer.extend_from_slice(piece);
            while let Some(command) = parser.next(&mut buffer, authenticated)? {
                commands.push(command);
            }
        }
        Ok(commands)
    }

    #[test]
    fn reads_commands_however_they_are_cut() {
        let mut input = text(&["SET", "key", "a\r\nb"]);
        input.extend(b"*0\r\n*-1\r\n");
        input.extend(text(&["GET", ""]));
        input.extend(b"*1\r\n$4\r\nPIN");
        for size in 1..=input.len() {
            assert_eq!(
                parse(&input, size, true).unwrap(),
                [complete(&["SET", "key", "a\r\nb"]), complete(&["GET", ""])]
            );
        }
    }

    #[test]
    fn skips_a_command_that_is_too_large() {
        let value = "v".repeat(MAX_COMMAND_BYTES);
        let mut input = text(&["SET", "key", &value]);
        input.extend(text(&vec!["x"; MAX_ARGUMENTS + 1]));
        input.extend(text(&["PING"]));
        for size in [1000, input.len()] {
            assert_eq!(
                parse(&input, size, true).unwrap(),
                [
                    Command::Skipped(Reason::TooLarge),
                    Command::Skipped(Reason::TooLarge),
                    complete(&["PING"])
                ]
            );
        }
    }

    #[test]
    fn rejects_what_is_not_the_protocol() {
        for input in [
            "GET / HTTP/1.1\r\n",
            "PING\r\n",
            "*x\r\n",
            "*+1\r\n",
            "*-2\r\n",
            "*\n",
            "*99999999\r\n",
            "*00000000000000000000000000000000000000001\r\n",
            "*1\r\n+PING\r\n",
            "*1\r\n$-1\r\n",
            "*1\r\n$99999999999\r\n",
            "*1\r\n$99999999999999999999999\r\n",
            "*1\r\n$4\r\nPINGxx",
        ] {
            assert!(parse(input.as_bytes(), 1, true).is_err(), "{input}");
        }
    }

    #[test]
    fn takes_little_from_clients_without_a_token() {
        let large = "v".repeat(MAX_BYTES_BEFORE_AUTH);
        assert!(parse(&text(&["AUTH", &large]), 1000, false).is_err());
        assert!(parse(&text(&["x"; 11]), 1000, false).is_err());
        assert!(parse(&text(&["AUTH", "token"]), 1000, false).is_ok());
    }
}
