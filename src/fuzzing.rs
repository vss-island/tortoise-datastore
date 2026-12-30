//! What the fuzzers run. Each function takes any bytes, and panics if Tortoise does something
//! that it must never do. Only in tests and in builds of `cargo fuzz`, see docs/testing.md.

use std::collections::HashSet;
use std::path::Path;

use crate::native::{encode_request, read_answer, FRAME_START, GREETING};
use crate::server::converse;
use crate::LsmEngine;

pub use crate::datastore::fuzzing::{log, table};
pub use crate::native::read_in_pieces as frames;
pub use crate::resp::parse_in_pieces as requests;

/// Runs commands on an empty store in `dir`: one in each line, with spaces between its parts.
/// Every command must get exactly one answer in either protocol, and nothing may break the server.
pub fn commands(dir: &Path, input: &[u8]) {
    let mut lines: Vec<&[u8]> = input
        .split(|byte| *byte == b'\n')
        .filter(|line| !line.is_empty())
        .collect();
    // Backups are refused here, and there would be nothing after QUIT.
    let quit = lines
        .iter()
        .position(|line| line.to_ascii_uppercase().starts_with(b"QUIT"));
    lines.truncate(quit.unwrap_or(lines.len()));
    lines.push(b"PING");

    let mut sent = Vec::new();
    for line in &lines {
        let parts: Vec<&[u8]> = line.split(|byte| *byte == b' ').collect();
        sent.extend(format!("*{}\r\n", parts.len()).bytes());
        for part in parts {
            sent.extend(format!("${}\r\n", part.len()).bytes());
            sent.extend(part);
            sent.extend(b"\r\n");
        }
    }
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        let engine = LsmEngine::open(dir).unwrap();
        let answers = converse(engine.clone(), sent).await;
        let mut rest = &answers[..];
        for line in &lines {
            let line = String::from_utf8_lossy(line);
            rest = after_reply(rest).unwrap_or_else(|| panic!("no whole answer to {line}"));
        }
        assert!(rest.is_empty(), "more answers than commands");

        // It would make a copy of this server out of the client.
        lines.retain(|line| !line.to_ascii_uppercase().starts_with(b"COPY.FOLLOW"));
        let mut sent = GREETING.to_vec();
        for (id, line) in (1..).zip(&lines) {
            let parts: Vec<&[u8]> = line.split(|byte| *byte == b' ').collect();
            encode_request(&mut sent, id, "", &[parts]);
        }
        let answers = converse(engine.clone(), sent).await;
        let mut rest = answers.strip_prefix(GREETING).expect("a greeting");
        let mut waiting: HashSet<u32> = (1..).take(lines.len()).collect();
        while let Some((start, after)) = rest.split_first_chunk::<FRAME_START>() {
            let length = u32::from_le_bytes(start[..4].try_into().unwrap()) as usize - 4;
            let id = u32::from_le_bytes(start[4..].try_into().unwrap());
            assert!(waiting.remove(&id), "no request waits for answer {id}");
            assert!(read_answer(&after[..length]).is_some(), "a garbled answer");
            rest = &after[length..];
        }
        assert!(
            rest.is_empty() && waiting.is_empty(),
            "no answer to {waiting:?}"
        );
        assert!(engine.is_writable(), "the store doesn't work any more");
    });
}

/// What follows the first answer, or `None` if that isn't a whole one.
fn after_reply(bytes: &[u8]) -> Option<&[u8]> {
    let end = bytes.windows(2).position(|pair| pair == b"\r\n")?;
    let (kind, line) = std::str::from_utf8(&bytes[..end])
        .ok()?
        .split_at_checked(1)?;
    let mut rest = &bytes[end + 2..];
    let len = || line.parse::<usize>().ok();
    match kind {
        "+" | "-" | ":" => Some(rest),
        "#" => matches!(line, "t" | "f").then_some(rest),
        "," => line.parse::<f64>().is_ok().then_some(rest),
        "_" => line.is_empty().then_some(rest),
        "$" | "*" if line == "-1" => Some(rest),
        "$" => {
            let len = len()?;
            (rest.get(len..len + 2)? == b"\r\n").then(|| &rest[len + 2..])
        }
        "*" | "%" => {
            let each = if kind == "%" { 2 } else { 1 };
            for _ in 0..len()? * each {
                rest = after_reply(rest)?;
            }
            Some(rest)
        }
        _ => None,
    }
}

/// `cargo test` repeats what the fuzzers have found to be interesting, with a few random changes.
#[cfg(test)]
mod tests {
    use std::fs;
    use std::panic::{catch_unwind, AssertUnwindSafe};
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
    use std::thread;

    use rand::{rngs::StdRng, seq::SliceRandom, Rng, SeedableRng};
    use tempfile::tempdir;

    /// Parts that random bytes would hardly ever hit.
    const WORDS: [&[u8]; 12] = [
        b"0",
        b"-1",
        b"18446744073709551615",
        b"99999999999999999999",
        b"\"",
        b"null",
        b"\r\n",
        b"\n",
        b"\t",
        b" ",
        b"\xff\xff\xff\xff",
        b"\0",
    ];

    fn change(input: &mut Vec<u8>, other: &[u8], rng: &mut StdRng) {
        let at = rng.gen_range(0..=input.len());
        let end = input.len().min(at + rng.gen_range(0..40));
        match rng.gen_range(0..6) {
            0 if at < input.len() => input[at] ^= 1 << rng.gen_range(0..8),
            1 => drop(input.drain(at..end)),
            2 => {
                let copy = input[at..end].to_vec();
                let to = rng.gen_range(0..=input.len());
                input.splice(to..to, copy);
            }
            3 => {
                let start = rng.gen_range(0..=other.len());
                let part = &other[start..other.len().min(start + 100)];
                input.splice(at..at, part.iter().copied());
            }
            4 => {
                let number = input[at..].iter().position(u8::is_ascii_digit);
                let at = at + number.unwrap_or(0);
                let end = input.len().min(at + 1);
                input.splice(at..end, WORDS[rng.gen_range(0..5)].iter().copied());
            }
            _ => drop(input.splice(at..at, WORDS.choose(rng).unwrap().iter().copied())),
        }
    }

    /// Runs `target` with every file in `tests/fuzz/<name>`, and with `changed` changed ones.
    fn repeat(name: &str, changed: usize, target: impl Fn(&[u8]) + Sync) {
        let changed = std::env::var("TORTOISE_FUZZ_RUNS")
            .map_or(changed, |runs| runs.parse().expect("a number of runs"));
        let folder = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("tests/fuzz")
            .join(name);
        let mut paths: Vec<PathBuf> = fs::read_dir(&folder)
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .collect();
        paths.sort();
        let inputs: Vec<Vec<u8>> = paths.iter().map(|path| fs::read(path).unwrap()).collect();
        assert!(!inputs.is_empty(), "{} is empty", folder.display());
        let next = AtomicUsize::new(0);
        let work = || loop {
            let i = next.fetch_add(1, SeqCst);
            if i >= inputs.len() + changed {
                break;
            }
            let mut rng = StdRng::seed_from_u64(i as u64);
            let input = inputs.get(i).cloned().unwrap_or_else(|| {
                let mut input = inputs.choose(&mut rng).unwrap().clone();
                for _ in 0..rng.gen_range(1..5) {
                    change(&mut input, inputs.choose(&mut rng).unwrap(), &mut rng);
                }
                input
            });
            if let Err(panic) = catch_unwind(AssertUnwindSafe(|| target(&input))) {
                let path = std::env::temp_dir().join(format!("tortoise-fuzz-{name}-{i}"));
                fs::write(&path, &input).unwrap();
                eprintln!("Failed with the input in {}", path.display());
                std::panic::resume_unwind(panic);
            }
        };
        thread::scope(|scope| {
            for _ in 0..4 {
                scope.spawn(work);
            }
        });
    }

    #[test]
    fn requests() {
        repeat("requests", 20_000, super::requests);
    }

    #[test]
    fn frames() {
        repeat("frames", 20_000, super::frames);
    }

    #[test]
    fn commands() {
        repeat("commands", 300, |input| {
            let dir = tempdir().unwrap();
            let _disk = crate::datastore::watch_disk(dir.path());
            super::commands(dir.path(), input);
        });
    }

    #[test]
    fn log() {
        repeat("log", 1_000, |input| {
            let dir = tempdir().unwrap();
            let _disk = crate::datastore::watch_disk(dir.path());
            super::log(dir.path(), input);
        });
    }

    #[test]
    fn table() {
        repeat("table", 5_000, |input| {
            let dir = tempdir().unwrap();
            super::table(dir.path(), input);
        });
    }
}
