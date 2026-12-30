//! A client for Tortoise's own protocol.

use std::fmt;
use std::io::{self, ErrorKind};
use std::net::IpAddr;
use std::path::Path;
use std::pin::Pin;
use std::str::FromStr;

use bytes::{Buf, BytesMut};
use openssl::ssl::{SslConnector, SslMethod};
use socket2::SockRef;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, BufReader};
use tokio::net::TcpStream;
use tokio_openssl::SslStream;

use crate::native::{
    encode_request, read_answer, Answer, Refused, FRAME_START, GREETING, MAX_ANSWER_BYTES,
};

const DEFAULT_PORT: u16 = 8089;
/// The length of an answer is only believed up to this before it is there.
const MAX_RESERVED: usize = 1024 * 1024;

/// Where a server is, and which branch to work on: `tortoise://host:8089/branch`, or
/// `tortoises://` with TLS. Without a branch, it is the one that the token is for, or else `main`.
#[derive(Clone, Debug, PartialEq)]
pub struct Address {
    host: String,
    port: u16,
    tls: bool,
    branch: String,
}

impl FromStr for Address {
    type Err = anyhow::Error;

    fn from_str(text: &str) -> anyhow::Result<Address> {
        let (tls, rest) = match text.split_once("://") {
            Some(("tortoise", rest)) => (false, rest),
            Some(("tortoises", rest)) => (true, rest),
            _ => anyhow::bail!("the address must start with tortoise:// or tortoises://"),
        };
        let (place, branch) = rest.split_once('/').unwrap_or((rest, ""));
        anyhow::ensure!(
            !place.contains('@'),
            "a token is not part of the address, because addresses end up in logs"
        );
        anyhow::ensure!(
            !rest.contains(['?', '#', ' ']) && !branch.contains('/'),
            "the address must be like tortoise://host:{DEFAULT_PORT}/branch"
        );
        // An IPv6 address has colons too, and is in brackets.
        let (host, port) = match place.rsplit_once(':') {
            Some((host, port)) if !port.ends_with(']') => (host, port.parse()?),
            _ => (place, DEFAULT_PORT),
        };
        let host = host.trim_start_matches('[').trim_end_matches(']');
        anyhow::ensure!(!host.is_empty(), "the address has no host");
        Ok(Address {
            host: host.to_string(),
            port,
            tls,
            branch: branch.to_string(),
        })
    }
}

impl fmt::Display for Address {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let scheme = if self.tls { "tortoises" } else { "tortoise" };
        match self.host.contains(':') {
            true => write!(f, "{scheme}://[{}]:{}", self.host, self.port)?,
            false => write!(f, "{scheme}://{}:{}", self.host, self.port)?,
        }
        match self.branch.is_empty() {
            true => Ok(()),
            false => write!(f, "/{}", self.branch),
        }
    }
}

impl Address {
    /// Empty if it doesn't name one.
    pub fn branch(&self) -> &str {
        &self.branch
    }

    pub fn with_branch(self, branch: &str) -> Address {
        Address {
            branch: branch.to_string(),
            ..self
        }
    }

    /// Whether somebody on the network could read what is sent.
    pub fn is_exposed(&self) -> bool {
        let is_local = self.host == "localhost"
            || self.host.parse::<IpAddr>().is_ok_and(|ip| ip.is_loopback());
        !self.tls && !is_local
    }

    /// What it takes to connect with TLS, if the address asks for that.
    pub(crate) fn connector(&self, ca: Option<&Path>) -> anyhow::Result<Option<SslConnector>> {
        anyhow::ensure!(
            self.tls || ca.is_none(),
            "a certificate authority is only of use with tortoises://"
        );
        if !self.tls {
            return Ok(None);
        }
        let mut builder = SslConnector::builder(SslMethod::tls())?;
        if let Some(ca) = ca {
            builder
                .set_ca_file(ca)
                .map_err(|e| anyhow::anyhow!("could not load {}: {}", ca.display(), e))?;
        }
        Ok(Some(builder.build()))
    }
}

pub trait Both: AsyncRead + AsyncWrite + Unpin + Send {}
impl<T: AsyncRead + AsyncWrite + Unpin + Send> Both for T {}
pub type Stream = BufReader<Box<dyn Both>>;

#[derive(Debug, thiserror::Error)]
pub enum ClientError {
    /// The server answered with an error, and the connection still works.
    #[error(transparent)]
    Refused(#[from] Refused),
    /// The connection is of no use any more. A request without an answer may have been done.
    #[error("{0}")]
    Connection(#[from] io::Error),
    /// The server ended the connection and said why. Requests without an answer were not done.
    #[error("The server ended the connection: {0}")]
    Ended(Refused),
}

/// One connection to a server.
pub struct Client {
    stream: Stream,
    branch: String,
    last_id: u32,
    greeted: bool,
    /// What has arrived of the next answer.
    input: BytesMut,
}

impl Client {
    /// `ca` is a file with a certificate authority to trust besides those of the system.
    pub async fn connect(
        address: &Address,
        ca: Option<&Path>,
        token: Option<&str>,
    ) -> Result<Client, ClientError> {
        let tls = address.connector(ca).map_err(io::Error::other)?;
        let stream = TcpStream::connect((address.host.as_str(), address.port)).await?;
        stream.set_nodelay(true)?;
        SockRef::from(&stream).set_keepalive(true)?;
        let stream: Box<dyn Both> = match tls {
            None => Box::new(stream),
            Some(tls) => {
                let ssl = tls.configure().map_err(io::Error::other)?;
                let ssl = ssl.into_ssl(&address.host).map_err(io::Error::other)?;
                let mut stream = SslStream::new(ssl, stream).map_err(io::Error::other)?;
                let connected = Pin::new(&mut stream).connect().await;
                connected.map_err(io::Error::other)?;
                Box::new(stream)
            }
        };
        let mut client = Client {
            stream: BufReader::new(stream),
            branch: address.branch.clone(),
            last_id: 0,
            greeted: false,
            input: BytesMut::new(),
        };
        client.stream.write_all(GREETING).await?;
        if let Some(token) = token {
            client.call(&["AUTH", token]).await?;
        }
        Ok(client)
    }

    /// Sends a command and waits for its answer. Other answers that come before it are dropped, so
    /// first `receive` those to all that you have sent with `send`.
    pub async fn call<P: AsRef<[u8]>>(&mut self, parts: &[P]) -> Result<Answer, ClientError> {
        self.transact(&[parts]).await
    }

    /// Sends commands that take effect together. If there is more than one, the answer is a list.
    pub async fn transact<P: AsRef<[u8]>>(
        &mut self,
        commands: &[&[P]],
    ) -> Result<Answer, ClientError> {
        let branch = self.branch.clone();
        let id = self.send(&branch, commands).await?;
        loop {
            // Others can only be from calls that were given up.
            let (answered, answer) = self.receive().await?;
            if answered == id {
                return match answer {
                    Answer::Error(refused) => Err(refused.into()),
                    answer => Ok(answer),
                };
            }
        }
    }

    /// Sends a request without waiting for the answer. Returns its number, by which `receive`
    /// tells which answer belongs to it.
    pub async fn send<P: AsRef<[u8]>>(
        &mut self,
        branch: &str,
        commands: &[&[P]],
    ) -> Result<u32, ClientError> {
        // Never 0, which stands for the connection.
        self.last_id = self.last_id.checked_add(1).unwrap_or(1);
        let mut request = Vec::new();
        encode_request(&mut request, self.last_id, branch, commands);
        self.stream.write_all(&request).await?;
        self.stream.flush().await?;
        Ok(self.last_id)
    }

    /// The next answer, whichever request it is for, and the number of that. If the future is
    /// dropped before it is done, nothing is lost, and the next call goes on.
    pub async fn receive(&mut self) -> Result<(u32, Answer), ClientError> {
        let not_tortoise = || {
            io::Error::new(
                ErrorKind::InvalidData,
                "the server doesn't speak this version of Tortoise's protocol",
            )
        };
        if !self.greeted {
            self.fill(GREETING.len()).await?;
            if self.input.split() != GREETING {
                return Err(not_tortoise().into());
            }
            self.greeted = true;
        }
        self.fill(FRAME_START).await?;
        let mut start = &self.input[..FRAME_START];
        let (length, id) = (start.get_u32_le() as usize, start.get_u32_le());
        let length = length.checked_sub(4).filter(|l| *l <= MAX_ANSWER_BYTES);
        let length = length.ok_or_else(not_tortoise)?;
        self.fill(FRAME_START + length).await?;
        let body = self.input.split().split_off(FRAME_START);
        match (id, read_answer(&body)) {
            (0, Some(Answer::Error(refused))) => Err(ClientError::Ended(refused)),
            (0, _) | (_, None) => Err(not_tortoise().into()),
            (id, Some(answer)) => Ok((id, answer)),
        }
    }

    /// Reads until the input has this many bytes, and no more.
    async fn fill(&mut self, wanted: usize) -> io::Result<()> {
        while self.input.len() < wanted {
            let missing = wanted - self.input.len();
            self.input.reserve(missing.min(MAX_RESERVED));
            let mut part = (&mut self.stream).take(missing as u64);
            if part.read_buf(&mut self.input).await? == 0 {
                return Err(ErrorKind::UnexpectedEof.into());
            }
        }
        Ok(())
    }

    /// The connection itself, after a command that turns it into something else.
    pub(crate) fn into_stream(self) -> Stream {
        self.stream
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reads_addresses() {
        for (text, shown, host, exposed) in [
            ("tortoise://a", "tortoise://a:8089", "a", true),
            ("tortoise://a.b:1/", "tortoise://a.b:1", "a.b", true),
            ("tortoise://a/try-1", "tortoise://a:8089/try-1", "a", true),
            ("tortoises://a:1", "tortoises://a:1", "a", false),
            (
                "tortoise://127.0.0.1:1",
                "tortoise://127.0.0.1:1",
                "127.0.0.1",
                false,
            ),
            (
                "tortoise://localhost",
                "tortoise://localhost:8089",
                "localhost",
                false,
            ),
            ("tortoise://[::1]:5/b", "tortoise://[::1]:5/b", "::1", false),
            ("tortoise://[::1]", "tortoise://[::1]:8089", "::1", false),
        ] {
            let address: Address = text.parse().unwrap();
            assert_eq!(address.to_string(), shown);
            assert_eq!(
                (address.host.as_str(), address.is_exposed()),
                (host, exposed)
            );
        }
        for wrong in [
            "a:1",
            "http://a",
            "redis://a",
            "tortoise://",
            "tortoise://:1",
            "tortoise://token@a",
            "tortoise://a:x",
            "tortoise://a/b/c",
            "tortoise://a?b",
        ] {
            assert!(wrong.parse::<Address>().is_err(), "{wrong}");
        }
        let address: Address = "tortoise://a".parse().unwrap();
        assert!(address.connector(Some(Path::new("ca.pem"))).is_err());
    }
}
