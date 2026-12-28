//! Everything about the HTTP API is in here. It is a small client that tells apart requests that can't have had an effect from those that
//! may have had one, which general clients don't.

use std::io::{self, BufRead, BufReader, Read, Write};
use std::net::TcpStream;
use std::time::{Duration, Instant};

use percent_encoding::{utf8_percent_encode, NON_ALPHANUMERIC};
use serde_json::{json, Value};

use crate::api::{Answer, Ask, Condition, Failure, Item, KeyVersion};
use crate::model::{Change, Conflict, OnConflict, Text, MAIN};

/// Far longer than any request should take, so running into it is reported as a bug.
const TIMEOUT: Duration = Duration::from_secs(60);

#[derive(Debug, Clone)]
struct Request {
    method: &'static str,
    path: String,
    header: Option<(&'static str, String)>,
    body: String,
}

impl Request {
    fn new(method: &'static str, path: impl Into<String>) -> Request {
        Request {
            method,
            path: path.into(),
            header: None,
            body: String::new(),
        }
    }

    fn body(mut self, body: impl Into<String>) -> Request {
        self.body = body.into();
        self
    }
}

#[derive(Debug)]
struct Response {
    status: u16,
    etag: Option<String>,
    body: String,
}

pub struct Client {
    address: String,
    /// With the time of its last use.
    connection: Option<(BufReader<TcpStream>, Instant)>,
}

impl Client {
    pub fn new(address: impl Into<String>) -> Client {
        Client {
            address: address.into(),
            connection: None,
        }
    }

    pub fn ask(&mut self, ask: &Ask) -> Result<Answer, Failure> {
        let response = self.send(&to_request(ask))?;
        Ok(to_answer(ask, &response))
    }

    /// The value of a metric, or 0.
    pub fn metric(&mut self, name: &str) -> f64 {
        let metrics = self.send(&Request::new("GET", "/metrics"));
        let metrics = metrics.map(|response| response.body).unwrap_or_default();
        let mut lines = metrics.lines();
        lines
            .find_map(|line| line.strip_prefix(name)?.strip_prefix(' ')?.parse().ok())
            .unwrap_or(0.0)
    }

    fn send(&mut self, request: &Request) -> Result<Response, Failure> {
        let mut connection = match self.connection.take() {
            // The server closes those that have been idle for a few seconds.
            Some((connection, used)) if used.elapsed() < Duration::from_secs(2) => connection,
            _ => BufReader::new(self.connect().map_err(|_| Failure::NotSent)?),
        };
        let (response, keep) = exchange(&mut connection, request).map_err(|_| Failure::Unknown)?;
        if keep {
            self.connection = Some((connection, Instant::now()));
        }
        Ok(response)
    }

    fn connect(&self) -> io::Result<TcpStream> {
        let stream = TcpStream::connect(&self.address)?;
        stream.set_nodelay(true)?;
        stream.set_read_timeout(Some(TIMEOUT))?;
        stream.set_write_timeout(Some(TIMEOUT))?;
        Ok(stream)
    }
}

/// Returns the response, and whether the connection can be used again.
fn exchange(
    connection: &mut BufReader<TcpStream>,
    request: &Request,
) -> io::Result<(Response, bool)> {
    let mut text = format!(
        "{} {} HTTP/1.1\r\nHost: stress\r\nContent-Length: {}\r\n",
        request.method,
        request.path,
        request.body.len()
    );
    if let Some((name, value)) = &request.header {
        text.push_str(&format!("{name}: {value}\r\n"));
    }
    text.push_str("\r\n");
    text.push_str(&request.body);
    connection.get_mut().write_all(text.as_bytes())?;

    let invalid = || io::Error::from(io::ErrorKind::InvalidData);
    let status = read_line(connection)?;
    let status = status.split(' ').nth(1).and_then(|s| s.parse().ok());
    let (mut length, mut etag, mut keep) = (0, None, true);
    loop {
        let line = read_line(connection)?;
        if line.is_empty() {
            break;
        }
        let (name, value) = line.split_once(':').ok_or_else(invalid)?;
        let value = value.trim();
        match name.to_ascii_lowercase().as_str() {
            "content-length" => length = value.parse().map_err(|_| invalid())?,
            "etag" => etag = Some(value.trim_matches('"').to_string()),
            "connection" => keep = !value.eq_ignore_ascii_case("close"),
            "transfer-encoding" => return Err(invalid()),
            _ => {}
        }
    }
    let mut body = vec![0; length];
    connection.read_exact(&mut body)?;
    let response = Response {
        status: status.ok_or_else(invalid)?,
        etag,
        body: String::from_utf8(body).map_err(|_| invalid())?,
    };
    Ok((response, keep))
}

fn read_line(connection: &mut BufReader<TcpStream>) -> io::Result<String> {
    let mut line = String::new();
    connection.read_line(&mut line)?;
    match line.strip_suffix("\r\n") {
        Some(line) => Ok(line.to_string()),
        None => Err(io::ErrorKind::UnexpectedEof.into()),
    }
}

/// The request for what is asked.
fn to_request(ask: &Ask) -> Request {
    match ask {
        Ask::Get { branch, key } => Request::new("GET", key_path(branch, key)),
        Ask::Scan {
            branch,
            prefix,
            start,
            end,
            limit,
        } => {
            let mut path = format!("{}?limit={limit}", keys_path(branch));
            let bounds = [("start", start), ("end", end)];
            if !prefix.is_empty() {
                path.push_str(&format!("&prefix={}", encode(prefix)));
            }
            for (name, bound) in bounds {
                if let Some(bound) = bound {
                    path.push_str(&format!("&{name}={}", encode(bound)));
                }
            }
            Request::new("GET", path)
        }
        Ask::Changes {
            branch,
            start,
            limit,
        } => {
            let start = start.as_deref().unwrap_or("");
            let path = format!("/branches/{branch}/changes?limit={limit}");
            Request::new("GET", format!("{path}&start={}", encode(start)))
        }
        Ask::Set {
            branch,
            key,
            value,
            condition,
        } => {
            let path = key_path(branch, key);
            let mut request = match value {
                Some(value) => Request::new("PUT", path).body(&**value),
                None => Request::new("DELETE", path),
            };
            request.header = condition.as_ref().map(|condition| match condition {
                Condition::Missing => ("If-None-Match", "*".to_string()),
                Condition::Exists => ("If-Match", "*".to_string()),
                Condition::Version(version) => ("If-Match", format!("\"{version}\"")),
            });
            request
        }
        Ask::Update {
            branch,
            conditions,
            changes,
        } => {
            let list = |field: &str, items: &[(Text, Option<Text>)]| -> Vec<Value> {
                let items = items.iter();
                items
                    .map(|(key, held)| json!({ "key": &**key, field: held.as_deref() }))
                    .collect()
            };
            let body = json!({
                "if": list("version", conditions),
                "changes": list("value", changes),
            });
            Request::new("POST", keys_path(branch)).body(body.to_string())
        }
        Ask::Create { name, from } => Request::new("PUT", format!("/branches/{name}?from={from}")),
        Ask::Merge {
            name,
            on_conflict,
            refresh,
        } => {
            let what = if *refresh { "refresh" } else { "merge" };
            let on_conflict = match on_conflict {
                OnConflict::Fail => "fail",
                OnConflict::Branch => "branch",
                OnConflict::Parent => "parent",
            };
            let path = format!("/branches/{name}/{what}?on_conflict={on_conflict}");
            Request::new("POST", path)
        }
        Ask::Drop { name } => Request::new("DELETE", format!("/branches/{name}")),
        Ask::Branches => Request::new("GET", "/branches"),
        Ask::Backup => Request::new("POST", "/backups"),
    }
}

fn keys_path(branch: &str) -> String {
    match branch {
        MAIN => "/kv".to_string(),
        branch => format!("/branches/{branch}/kv"),
    }
}

fn key_path(branch: &str, key: &str) -> String {
    // Both lead to the main branch.
    if branch == MAIN && key.len().is_multiple_of(2) {
        return format!("/branches/{MAIN}/kv/{}", encode(key));
    }
    format!("{}/{}", keys_path(branch), encode(key))
}

fn encode(text: &str) -> String {
    utf8_percent_encode(text, NON_ALPHANUMERIC).to_string()
}

/// What the response says. Anything that doesn't fit the question becomes `Unexpected`.
fn to_answer(ask: &Ask, response: &Response) -> Answer {
    let body = || serde_json::from_str::<Value>(&response.body).ok();
    let answer = match (ask, response.status) {
        (Ask::Get { .. }, 200) => {
            let version = response.etag.as_deref().map(Into::into);
            Some(Answer::Value(response.body.as_str().into(), version))
        }
        (Ask::Scan { .. }, 200) => body().and_then(|body| {
            let items = list(&body["items"], |item| {
                Some(Item {
                    key: text(&item["key"])?,
                    value: text(&item["value"])?,
                    version: text(&item["version"])?,
                })
            });
            Some(Answer::Keys(items?, optional(&body["next"])?))
        }),
        (Ask::Changes { .. }, 200) => body().and_then(|body| {
            let items = list(&body["items"], |item| {
                Some(Change {
                    key: text(&item["key"])?,
                    before: optional(&item["before"])?,
                    after: optional(&item["after"])?,
                })
            });
            Some(Answer::Changes(items?, optional(&body["next"])?))
        }),
        (Ask::Set { .. }, 204) => Some(Answer::Set(response.etag.as_deref().map(Into::into))),
        (Ask::Set { .. }, 412) => Some(Answer::Refused(Vec::new())),
        (Ask::Update { .. }, 200) => {
            body().and_then(|body| Some(Answer::Updated(versions(&body["items"])?)))
        }
        (Ask::Update { .. }, 412) => {
            body().and_then(|body| Some(Answer::Refused(versions(&body["refused"])?)))
        }
        (Ask::Create { name, from }, 201) => body()
            .filter(|body| *body == json!({ "name": name, "parent": from }))
            .map(|_| Answer::Created),
        (Ask::Merge { refresh, .. }, 200) => {
            let field = if *refresh { "changes" } else { "merged" };
            body().and_then(|body| Some(Answer::Merged(body[field].as_u64()? as usize)))
        }
        (Ask::Merge { .. }, 409) if response.body.starts_with('{') => body().and_then(|body| {
            let conflicts = list(&body["conflicts"], |item| {
                Some(Conflict {
                    key: text(&item["key"])?,
                    base: optional(&item["base"])?,
                    branch: optional(&item["branch"])?,
                    parent: optional(&item["parent"])?,
                })
            });
            Some(Answer::Conflicts(
                conflicts?,
                body["total"].as_u64()? as usize,
            ))
        }),
        (Ask::Drop { .. }, 204) => Some(Answer::Dropped),
        (Ask::Branches, 200) => body().and_then(|body| {
            let branches = list(&body["items"], |item| {
                let parent = optional(&item["parent"])?.map(|parent| parent.to_string());
                Some((text(&item["name"])?.to_string(), parent))
            });
            Some(Answer::Branches(branches?.into_iter().collect()))
        }),
        (Ask::Backup, 201) => {
            body().and_then(|body| Some(Answer::Backup(body["name"].as_str()?.to_string())))
        }
        (_, 404) if response.body == "Key not found" => Some(Answer::NoKey),
        (_, 404) if response.body.starts_with("There is no branch") => Some(Answer::NoBranch),
        (_, 409) if response.body.ends_with("has been deleted") => Some(Answer::NoParent),
        (_, 409) if response.body.starts_with("There already is") => Some(Answer::BranchExists),
        (_, 400) if response.body.starts_with("The main branch") => Some(Answer::IsMain),
        _ => None,
    };
    answer.unwrap_or_else(|| {
        let (status, body) = (response.status, &response.body);
        Answer::Unexpected(format!("{status} {body:.300}"))
    })
}

fn list<T>(items: &Value, parse: impl Fn(&Value) -> Option<T>) -> Option<Vec<T>> {
    items.as_array()?.iter().map(parse).collect()
}

fn versions(items: &Value) -> Option<Vec<KeyVersion>> {
    list(items, |item| {
        Some((text(&item["key"])?, optional(&item["version"])?))
    })
}

fn text(value: &Value) -> Option<Text> {
    value.as_str().map(Into::into)
}

fn optional(value: &Value) -> Option<Option<Text>> {
    match value {
        Value::Null => Some(None),
        value => text(value).map(Some),
    }
}
