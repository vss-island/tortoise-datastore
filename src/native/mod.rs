//! Tortoise's own protocol. docs/protocol.md describes it, and why it is the way it is.
//!
//! A connection remembers nothing but who the client is. Each request says which branch it is
//! for, and has a number that its answer repeats, so the answers can come in any order.

mod codec;
mod connection;

pub use codec::{encode_request, read_answer, Answer, Refused, FRAME_START, MAX_ANSWER_BYTES};
pub use connection::Connection;

/// Both sides start with this line. The number goes up with any change that would mislead
/// somebody who doesn't know of it.
pub const GREETING: &[u8] = b"tortoise/1\n";

/// Splits the input into requests twice, once as a whole and once in pieces, for the fuzzers.
#[cfg(any(test, fuzzing))]
pub fn read_in_pieces(input: &[u8]) {
    let Some((sizes, input)) = input.split_at_checked(2) else {
        return;
    };
    let authenticated = sizes[1] % 2 == 0;
    let read = |size: usize| {
        let mut reader = codec::Reader::default();
        let mut buffer = bytes::BytesMut::new();
        let mut frames = Vec::new();
        for piece in input.chunks(size) {
            buffer.extend_from_slice(piece);
            loop {
                match reader.next(&mut buffer, authenticated) {
                    Ok(Some(frame)) => frames.push(frame),
                    Ok(None) => break,
                    Err(invalid) => return (frames, Some(invalid)),
                }
            }
        }
        (frames, None)
    };
    assert_eq!(read(usize::from(sizes[0]) + 1), read(input.len().max(1)));
}
