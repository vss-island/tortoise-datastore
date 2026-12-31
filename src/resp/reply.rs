//! How answers look in the protocol of Redis.

use crate::commands::Reply;

/// The version of the protocol that a client has asked for.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Protocol {
    Resp2,
    Resp3,
}

/// Writes an answer in the way that the client expects.
pub fn write(reply: &Reply, protocol: Protocol, out: &mut Vec<u8>) {
    match reply {
        Reply::Status(text) => line(out, b'+', text),
        Reply::Number(number) => line(out, b':', &number.to_string()),
        // RESP2 has no type for it and gets 1 or 0.
        Reply::Flag(flag) => match protocol {
            Protocol::Resp2 => line(out, b':', if *flag { "1" } else { "0" }),
            Protocol::Resp3 => line(out, b'#', if *flag { "t" } else { "f" }),
        },
        // The same, so RESP2 gets text.
        Reply::Decimal(number) => match protocol {
            Protocol::Resp2 => bulk(out, number.to_string().as_bytes()),
            Protocol::Resp3 => line(out, b',', &number.to_string()),
        },
        Reply::Text(text) => bulk(out, text.as_bytes()),
        Reply::Bytes(bytes) => bulk(out, bytes),
        // RESP2 has its own null for a missing list.
        Reply::Null | Reply::NoList if protocol == Protocol::Resp3 => line(out, b'_', ""),
        Reply::Null => line(out, b'$', "-1"),
        Reply::NoList => line(out, b'*', "-1"),
        Reply::List(items) => {
            line(out, b'*', &items.len().to_string());
            items.iter().for_each(|item| write(item, protocol, out));
        }
        Reply::Record(fields) => {
            line(out, b'*', &fields.len().to_string());
            (fields.iter()).for_each(|(_, field)| write(field, protocol, out));
        }
        // RESP2 has no maps, so it gets a list in which each name is followed by its value.
        Reply::Map(entries) => {
            match protocol {
                Protocol::Resp2 => line(out, b'*', &(entries.len() * 2).to_string()),
                Protocol::Resp3 => line(out, b'%', &entries.len().to_string()),
            }
            for (name, value) in entries {
                bulk(out, name.as_bytes());
                write(value, protocol, out);
            }
        }
        // Without any details, just a list of names. RESP3 gets a map, in which more than one
        // thing is a list, and RESP2 one flat list.
        Reply::Found(entries) => {
            let details = entries.first().map_or(0, |(_, details)| details.len());
            let is_map = protocol == Protocol::Resp3 && details > 0;
            match is_map {
                true => line(out, b'%', &entries.len().to_string()),
                false => line(out, b'*', &(entries.len() * (1 + details)).to_string()),
            }
            for (name, details) in entries {
                bulk(out, name.as_bytes());
                if is_map && details.len() > 1 {
                    line(out, b'*', &details.len().to_string());
                }
                (details.iter()).for_each(|(_, item)| write(item, protocol, out));
            }
        }
        Reply::Failure(failure) => {
            // The message can quote the client, and a line break would end the answer early.
            let message = failure.message.replace(char::is_control, " ");
            line(out, b'-', &format!("{} {message}", failure.code));
        }
    }
}

fn bulk(out: &mut Vec<u8>, bytes: &[u8]) {
    line(out, b'$', &bytes.len().to_string());
    out.extend_from_slice(bytes);
    out.extend_from_slice(b"\r\n");
}

fn line(out: &mut Vec<u8>, kind: u8, text: &str) {
    out.push(kind);
    out.extend_from_slice(text.as_bytes());
    out.extend_from_slice(b"\r\n");
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::commands::Failure;
    use crate::error::DatastoreError;

    fn written(reply: Reply, protocol: Protocol) -> String {
        let mut out = Vec::new();
        write(&reply, protocol, &mut out);
        String::from_utf8(out).unwrap()
    }

    #[test]
    fn writes_what_each_protocol_expects() {
        let reply = || {
            Reply::Map(vec![
                ("a", Reply::Number(1)),
                ("b", Reply::List(vec![Reply::Null, Reply::NoList])),
            ])
        };
        assert_eq!(
            written(reply(), Protocol::Resp2),
            "*4\r\n$1\r\na\r\n:1\r\n$1\r\nb\r\n*2\r\n$-1\r\n*-1\r\n"
        );
        assert_eq!(
            written(reply(), Protocol::Resp3),
            "%2\r\n$1\r\na\r\n:1\r\n$1\r\nb\r\n*2\r\n_\r\n_\r\n"
        );
    }

    #[test]
    fn a_quoted_key_can_not_end_the_answer_early() {
        let failure = Failure::from(DatastoreError::RepeatedKey("a\r\n+OK\r\n".to_string()));
        let text = written(failure.into(), Protocol::Resp2);
        assert_eq!(text.find('\r'), Some(text.len() - 2));
    }
}
