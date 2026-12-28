use std::env;
use std::fs::{self, OpenOptions};
use std::path::{Path, PathBuf};

use actix_web::{get, web::Data, App, HttpResponse, HttpServer, Responder};
use anyhow::{bail, Context, Result};
use openssl::ssl::{SslAcceptor, SslAcceptorBuilder, SslFiletype, SslMethod};
use tortoise_datastore::{configure, LsmEngine, Options};
use tracing::{info, warn};
use tracing_subscriber::EnvFilter;

const DEFAULT_ADDR: &str = "127.0.0.1:8088";
const DEFAULT_DATA_DIR: &str = "data";
const DEFAULT_LOG_FILTER: &str = "warn,server=info";

#[derive(Debug, PartialEq, Eq)]
struct TlsConfig {
    cert: PathBuf,
    key: PathBuf,
}

#[derive(Debug, PartialEq, Eq)]
struct Config {
    addr: String,
    data_dir: PathBuf,
    tls: Option<TlsConfig>,
    recover: bool,
}

impl Config {
    /// Reads settings through `var`, treating an empty value the same as an unset one.
    fn load(var: impl Fn(&str) -> Option<String>) -> Result<Config> {
        let var = |name: &str| var(name).filter(|value| !value.is_empty());
        let tls = match (var("TORTOISE_TLS_CERT"), var("TORTOISE_TLS_KEY")) {
            (Some(cert), Some(key)) => Some(TlsConfig {
                cert: cert.into(),
                key: key.into(),
            }),
            (None, None) => None,
            _ => bail!("set both TORTOISE_TLS_CERT and TORTOISE_TLS_KEY to use TLS, or neither"),
        };
        Ok(Config {
            addr: var("TORTOISE_ADDR").unwrap_or_else(|| DEFAULT_ADDR.to_string()),
            data_dir: var("TORTOISE_DATA_DIR")
                .unwrap_or_else(|| DEFAULT_DATA_DIR.to_string())
                .into(),
            tls,
            recover: match var("TORTOISE_RECOVER").as_deref() {
                None | Some("0") => false,
                Some("1") => true,
                Some(other) => bail!("TORTOISE_RECOVER must be 0 or 1, not {other}"),
            },
        })
    }
}

fn tls_acceptor(tls: &TlsConfig) -> Result<SslAcceptorBuilder> {
    let mut builder = SslAcceptor::mozilla_intermediate(SslMethod::tls())?;
    builder
        .set_certificate_chain_file(&tls.cert)
        .with_context(|| format!("could not load TLS certificate {}", tls.cert.display()))?;
    builder
        .set_private_key_file(&tls.key, SslFiletype::PEM)
        .with_context(|| format!("could not load TLS key {}", tls.key.display()))?;
    Ok(builder)
}

/// Creates the files and folders that the storage engine expects to find.
fn prepare_data_dir(dir: &Path) -> Result<()> {
    fs::create_dir_all(dir.join("sst"))
        .with_context(|| format!("could not create data directory {}", dir.display()))?;
    let wal = dir.join("wal.log");
    OpenOptions::new()
        .create(true)
        .append(true)
        .open(&wal)
        .with_context(|| format!("could not open {}", wal.display()))?;
    Ok(())
}

/// Earlier versions always stored data in the directory the server was started from.
fn has_old_data(dir: &Path) -> bool {
    let wal_has_data = fs::metadata(dir.join("wal.log")).map_or(false, |m| m.len() > 0);
    let sst_has_data = fs::read_dir(dir.join("sst")).map_or(false, |mut d| d.next().is_some());
    wal_has_data || sst_has_data
}

#[get("/")]
async fn hello() -> impl Responder {
    HttpResponse::Ok().body("Hello world!")
}

#[actix_web::main]
async fn main() -> Result<()> {
    let filter =
        EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new(DEFAULT_LOG_FILTER));
    tracing_subscriber::fmt().with_env_filter(filter).init();

    let config = Config::load(|name| env::var(name).ok())?;

    // TLS paths are relative to where the server was started, so load them
    // before changing directory below.
    let tls = config.tls.as_ref().map(tls_acceptor).transpose()?;

    if config.data_dir == Path::new(DEFAULT_DATA_DIR) && has_old_data(Path::new(".")) {
        warn!(
            "Found data from an earlier version in the current directory. It is not being used. \
             Set TORTOISE_DATA_DIR=. to use it"
        );
    }
    prepare_data_dir(&config.data_dir)?;
    let data_dir = config.data_dir.canonicalize()?;
    // The storage engine opens some of its files relative to the current directory.
    env::set_current_dir(&data_dir)?;
    if config.recover {
        warn!(
            "TORTOISE_RECOVER is set, so damage to the log is skipped. Unset it after this start"
        );
    }
    let options = Options {
        recover: config.recover,
        ..Options::default()
    };
    let engine = LsmEngine::open_with(&data_dir, options)
        .with_context(|| format!("could not open data in {}", data_dir.display()))?;

    let server = HttpServer::new(move || {
        App::new()
            .app_data(Data::new(engine.clone()))
            .service(hello)
            .configure(configure)
    });
    let (server, scheme) = match tls {
        Some(builder) => (server.bind_openssl(&config.addr, builder), "https"),
        None => (server.bind(&config.addr), "http"),
    };
    let server = server.with_context(|| format!("could not listen on {}", config.addr))?;
    for addr in server.addrs() {
        info!("Listening on {}://{}", scheme, addr);
    }
    info!("Storing data in {}", data_dir.display());
    server.run().await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn load(vars: &[(&str, &str)]) -> Result<Config> {
        Config::load(|name| {
            vars.iter()
                .find(|(key, _)| *key == name)
                .map(|(_, value)| value.to_string())
        })
    }

    #[test]
    fn defaults_to_local_http() {
        let expected = Config {
            addr: "127.0.0.1:8088".to_string(),
            data_dir: "data".into(),
            tls: None,
            recover: false,
        };
        assert_eq!(load(&[]).unwrap(), expected);
        assert_eq!(load(&[("TORTOISE_ADDR", "")]).unwrap(), expected);
    }

    #[test]
    fn reads_every_setting() {
        let config = load(&[
            ("TORTOISE_ADDR", "0.0.0.0:9000"),
            ("TORTOISE_DATA_DIR", "/var/lib/tortoise"),
            ("TORTOISE_TLS_CERT", "cert.pem"),
            ("TORTOISE_TLS_KEY", "key.pem"),
            ("TORTOISE_RECOVER", "1"),
        ])
        .unwrap();
        assert_eq!(
            config,
            Config {
                addr: "0.0.0.0:9000".to_string(),
                data_dir: "/var/lib/tortoise".into(),
                tls: Some(TlsConfig {
                    cert: "cert.pem".into(),
                    key: "key.pem".into(),
                }),
                recover: true,
            }
        );
    }

    #[test]
    fn rejects_half_configured_tls() {
        assert!(load(&[("TORTOISE_TLS_CERT", "cert.pem")]).is_err());
        assert!(load(&[("TORTOISE_TLS_KEY", "key.pem")]).is_err());
        assert!(load(&[("TORTOISE_RECOVER", "yes")]).is_err());
    }
}
