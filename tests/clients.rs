//! The command line tool, the Python client, and the examples in the documentation, all with a real
//! server. Python is needed in CI, and otherwise these tests do nothing without it.

mod client;

use std::fs;
use std::io::Write;
use std::path::Path;
use std::process::{Command, Output, Stdio};

use client::{Server, ADMIN};

fn tortoise(server: &Server, arguments: &[&str]) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_tortoise"));
    command
        .args(arguments)
        .env("TORTOISE_URL", format!("tortoise://{}", server.address))
        .env_remove("TORTOISE_TOKEN")
        .env_remove("TORTOISE_CA");
    command
}

async fn output(mut command: Command) -> Output {
    let run = tokio::task::spawn_blocking(move || command.output().unwrap());
    run.await.unwrap()
}

/// What it prints, and whether it succeeds.
async fn run(server: &Server, arguments: &[&str]) -> (String, bool) {
    let output = output(tortoise(server, arguments)).await;
    let text = [output.stdout, output.stderr].concat();
    (String::from_utf8(text).unwrap(), output.status.success())
}

#[tokio::test(flavor = "multi_thread")]
async fn the_command_line_tool_prints_answers() {
    let server = Server::start(None).await;
    for (arguments, expected) in [
        (&["SET", "a", "1"][..], "OK\n"),
        (&["GET", "a"], "1"),
        (&["GET", "none"], "null\n"),
        (&["BRANCH.CREATE", "try"], "OK\n"),
        (&["-b", "try", "SET", "a", "2"], "OK\n"),
        (&["GET", "a"], "1"),
        // What looks like an option belongs to the command here.
        (&["SET", "b", "-x"], "OK\n"),
        (&["GET", "b"], "-x"),
        (
            &["BRANCH.CHANGES", "try"],
            "{\"next\":null,\"changes\":[{\"key\":\"a\",\"before\":\"1\",\"after\":\"2\"}]}\n",
        ),
    ] {
        let (text, success) = run(&server, arguments).await;
        assert_eq!((text.as_str(), success), (expected, true), "{arguments:?}");
    }
    for (arguments, expected) in [
        (&["-b", "gone", "GET", "a"][..], "NOBRANCH"),
        (&["NONSENSE"], "unknown command"),
        (&["-u", "redis://a", "GET", "a"], "tortoise://"),
        (&["-u"], "needs a value"),
        (&["--nonsense"], "no option"),
        (&[], "no command"),
    ] {
        let (text, success) = run(&server, arguments).await;
        assert!(text.contains(expected) && !success, "{arguments:?}: {text}");
    }
    let (text, success) = run(&server, &["--help"]).await;
    assert!(text.contains("Usage") && success);
}

#[tokio::test(flavor = "multi_thread")]
async fn the_command_line_tool_takes_any_bytes_and_a_token() {
    let server = Server::start(Some(ADMIN)).await;
    let (text, success) = run(&server, &["GET", "a"]).await;
    assert!(text.starts_with("NOAUTH") && !success, "{text}");
    let bytes = [0, 255, 10, 13];
    let mut set = tortoise(&server, &["-x", "SET", "a"]);
    set.env("TORTOISE_TOKEN", ADMIN).stdin(Stdio::piped());
    let mut set = set.stdout(Stdio::null()).spawn().unwrap();
    set.stdin.take().unwrap().write_all(&bytes).unwrap();
    let ended = tokio::task::spawn_blocking(move || set.wait().unwrap());
    assert!(ended.await.unwrap().success());
    let mut get = tortoise(&server, &["GET", "a"]);
    get.env("TORTOISE_TOKEN", ADMIN);
    assert_eq!(output(get).await.stdout, bytes);
}

/// Runs a script with the Python client, unless there is no Python.
async fn python(script: String) {
    if Command::new("python3").arg("--version").output().is_err() {
        assert!(std::env::var_os("CI").is_none(), "python3 is needed");
        eprintln!("There is no python3, so this tests nothing");
        return;
    }
    let mut command = Command::new("python3");
    let client = concat!(env!("CARGO_MANIFEST_DIR"), "/clients/python");
    command
        .args(["-B", "-c", &script])
        .env("PYTHONPATH", client);
    let output = output(command).await;
    let error = String::from_utf8_lossy(&output.stderr);
    assert!(output.status.success(), "{error}");
}

#[tokio::test(flavor = "multi_thread")]
async fn the_python_client_works() {
    let server = Server::start(Some(ADMIN)).await;
    let script = include_str!("clients/test.py");
    python(format!(
        "URL, TOKEN = 'tortoise://{}', '{ADMIN}'\n{script}",
        server.address
    ))
    .await;
}

/// Each page runs from its start to its end, as if somebody pasted all of it.
#[tokio::test(flavor = "multi_thread")]
async fn the_python_code_in_the_docs_works() {
    let mut tested = 0;
    for page in [
        "README.md",
        "docs/commands.md",
        "docs/connect.md",
        "docs/index.md",
        "docs/quickstart.md",
        "docs/safe-updates.md",
        "docs/vectors.md",
        "docs/walkthrough.md",
        "docs/watching.md",
    ] {
        let path = format!("{}/{page}", env!("CARGO_MANIFEST_DIR"));
        let text = fs::read_to_string(path).unwrap();
        let blocks = text.split("```python\n").skip(1);
        let code: Vec<&str> = blocks.map(|b| b.split("```").next().unwrap()).collect();
        tested += code.len();
        // For what a page expects to be there.
        let server = Server::start(None).await;
        let script = code.join("\n").replace("127.0.0.1:8089", &server.address);
        python(format!("# {page}\n{script}")).await;
    }
    assert!(tested > 10);
}

/// Whether two answers are the same, except for what differs each time, such as versions and
/// times: long words with a digit. `known` has what those in the documentation are here.
fn same_answer(shown: &str, answer: &str, known: &mut Vec<(String, String)>) -> bool {
    let words = |text: &str| -> Vec<String> {
        let mut words = vec![String::new()];
        for c in text.chars().filter(|c| !c.is_whitespace()) {
            if c.is_alphanumeric() || "-_.".contains(c) {
                words.last_mut().unwrap().push(c);
            } else {
                words.extend([c.to_string(), String::new()]);
            }
        }
        words
    };
    let differs = |word: &str| word.len() >= 10 && word.contains(|c: char| c.is_ascii_digit());
    let (shown, answer) = (words(shown), words(answer));
    shown.len() == answer.len()
        && shown.into_iter().zip(answer).all(|(shown, answer)| {
            if differs(&shown) && differs(&answer) {
                known.push((shown, answer));
                return true;
            }
            shown == answer
        })
}

/// Runs the `tortoise` commands of each page in order, and compares the answers with the comments
/// below them.
#[tokio::test(flavor = "multi_thread")]
async fn the_commands_in_the_docs_answer_as_shown() {
    let folder = Path::new(env!("CARGO_BIN_EXE_tortoise")).parent().unwrap();
    let path = std::env::var("PATH").unwrap_or_default();
    let mut tested = 0;
    for page in [
        "branches",
        "commands-branches",
        "commands-keys",
        "commands-server",
        "commands-vectors",
        "conflicts",
        "finding-keys",
        "quickstart",
        "safe-updates",
        "text-search",
        "watching",
    ] {
        let file = format!("{}/docs/{page}.md", env!("CARGO_MANIFEST_DIR"));
        let text = fs::read_to_string(file).unwrap();
        let server = Server::start(Some(ADMIN)).await;
        let mut known: Vec<(String, String)> = Vec::new();
        for block in text.split("```sh\n").skip(1) {
            let lines: Vec<&str> = block.split("```").next().unwrap().lines().collect();
            for (at, line) in lines.iter().enumerate() {
                // These servers have no folder for backups.
                if !line.starts_with("tortoise ") || line.contains("BACKUP.") {
                    continue;
                }
                let shown = lines[at + 1..].iter().map_while(|l| l.strip_prefix('#'));
                let shown = shown.collect::<String>();
                assert!(!shown.is_empty(), "{page}: no answer below {line}");
                let mut script = line.to_string();
                for (shown, here) in &known {
                    script = script.replace(shown, here);
                }
                let mut command = Command::new("sh");
                command
                    .args(["-c", &script])
                    .env("PATH", format!("{}:{path}", folder.display()))
                    .env("TORTOISE_URL", format!("tortoise://{}", server.address))
                    .env("TORTOISE_TOKEN", ADMIN);
                let output = output(command).await;
                let answer = String::from_utf8([output.stdout, output.stderr].concat()).unwrap();
                assert!(
                    same_answer(&shown, &answer, &mut known),
                    "{page}: {line}\nshown: {shown}\nanswer: {answer}"
                );
                tested += 1;
            }
        }
    }
    assert!(tested > 80, "only tested {tested}");
}
