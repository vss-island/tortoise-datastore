//! Sends one command to a server and prints the answer.

use std::env;
use std::ffi::OsString;
use std::io::{self, Read, Write};
use std::path::PathBuf;
use std::process::ExitCode;

use anyhow::{bail, Context, Result};
use tortoise_datastore::{Address, Answer, Client};

const DEFAULT_URL: &str = "tortoise://127.0.0.1:8089";

const USAGE: &str = "\
Sends a command to a Tortoise server and prints the answer.

Usage: tortoise [OPTIONS] COMMAND [ARGUMENT...]

  -u, --url URL        Where the server is, like tortoise://host:8089/branch, or
                       tortoises:// with TLS. Or set TORTOISE_URL
                       [default: tortoise://127.0.0.1:8089]
  -b, --branch BRANCH  The branch to work on, instead of the one in the URL
  -x, --stdin          Add the standard input as the last argument, as it is
  -h, --help           Show this
      --version        Show the version

TORTOISE_TOKEN is the token, if the server needs one. TORTOISE_CA is a file with a certificate
authority to trust besides those of the system.

For example:
  tortoise SET user:1 Ada
  tortoise BRANCH.CREATE try-1
  tortoise -b try-1 SET user:1 'Ada Lovelace'
  tortoise BRANCH.CHANGES try-1";

struct Options {
    url: Option<String>,
    branch: Option<String>,
    stdin: bool,
    command: Vec<Vec<u8>>,
}

/// `None` if there is nothing to do but show the text.
fn parse(
    arguments: impl Iterator<Item = OsString>,
) -> Result<std::result::Result<Options, String>> {
    let mut arguments = arguments;
    let mut options = Options {
        url: None,
        branch: None,
        stdin: false,
        command: Vec::new(),
    };
    while let Some(argument) = arguments.next() {
        let mut value = || {
            let value = arguments.next().and_then(|value| value.into_string().ok());
            value.with_context(|| format!("{} needs a value", argument.to_string_lossy()))
        };
        match argument.to_str() {
            Some("-u" | "--url") => options.url = Some(value()?),
            Some("-b" | "--branch") => options.branch = Some(value()?),
            Some("-x" | "--stdin") => options.stdin = true,
            Some("-h" | "--help") => return Ok(Err(USAGE.to_string())),
            Some("--version") => {
                return Ok(Err(format!("tortoise {}", env!("CARGO_PKG_VERSION"))));
            }
            Some(other) if other.starts_with('-') => {
                bail!("there is no option {other}. See tortoise --help")
            }
            _ => {
                // Everything behind the name belongs to the command, whatever it looks like.
                let parts = std::iter::once(argument).chain(arguments);
                options.command = parts.map(OsString::into_encoded_bytes).collect();
                break;
            }
        }
    }
    if options.command.is_empty() {
        bail!("there is no command. See tortoise --help");
    }
    Ok(Ok(options))
}

async fn run() -> Result<()> {
    let mut options = match parse(env::args_os().skip(1))? {
        Ok(options) => options,
        Err(text) => {
            println!("{text}");
            return Ok(());
        }
    };
    let var = |name| env::var(name).ok().filter(|value| !value.is_empty());
    let url = options.url.or_else(|| var("TORTOISE_URL"));
    let mut address: Address = url.as_deref().unwrap_or(DEFAULT_URL).parse()?;
    if let Some(branch) = &options.branch {
        address = address.with_branch(branch);
    }
    let token = var("TORTOISE_TOKEN");
    if token.is_some() && address.is_exposed() {
        eprintln!("Warning: the token is sent unencrypted. Use tortoises:// if the server has TLS");
    }
    if options.stdin {
        let mut input = Vec::new();
        io::stdin().read_to_end(&mut input)?;
        options.command.push(input);
    }
    let ca = var("TORTOISE_CA").map(PathBuf::from);
    let mut client = Client::connect(&address, ca.as_deref(), token.as_deref())
        .await
        .with_context(|| format!("could not connect to {address}"))?;
    let answer = client.call(&options.command).await?;
    let mut out = io::stdout().lock();
    match answer {
        // Exactly the value, so that it can go into a file.
        Answer::Bytes(bytes) => {
            out.write_all(&bytes)?;
            if io::IsTerminal::is_terminal(&out) {
                out.write_all(b"\n")?;
            }
        }
        other => writeln!(out, "{other}")?,
    }
    Ok(out.flush()?)
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> ExitCode {
    match run().await {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("{e:#}");
            ExitCode::FAILURE
        }
    }
}
