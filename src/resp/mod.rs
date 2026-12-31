//! The protocol of Redis (RESP), so that its clients work with Tortoise.
//!
//! Commands that Redis has too do the same here, and anything about them that Tortoise can't do is
//! an error. Only what these clients need besides the commands of the database is in here.

mod connection;
mod parser;
mod reply;
mod session;

pub use connection::Connection;

/// Splits the input into commands twice, once as a whole and once in pieces, for the fuzzers.
#[cfg(any(test, fuzzing))]
pub fn parse_in_pieces(input: &[u8]) {
    let Some((sizes, input)) = input.split_at_checked(2) else {
        return;
    };
    let authenticated = sizes[1] % 2 == 0;
    let read = |size: usize| {
        let mut parser = parser::Parser::default();
        let mut buffer = bytes::BytesMut::new();
        let mut commands = Vec::new();
        for piece in input.chunks(size) {
            buffer.extend_from_slice(piece);
            loop {
                match parser.next(&mut buffer, authenticated) {
                    Ok(Some(command)) => commands.push(command),
                    Ok(None) => break,
                    Err(invalid) => return (commands, Some(invalid)),
                }
            }
            // Nobody may make the server set aside more than was sent.
            assert!(parser.is_inside_command() || buffer.len() < 64);
        }
        (commands, None)
    };
    assert_eq!(read(usize::from(sizes[0]) + 1), read(input.len().max(1)));
}
