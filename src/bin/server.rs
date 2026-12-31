use std::env;
use std::fs::{self, OpenOptions};
use std::future::Future;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::time::Duration;

use actix_web::dev::ServerHandle;
use actix_web::{http::KeepAlive, web::Data, App, HttpServer};
use anyhow::{bail, Context, Result};
use openssl::ssl::{SslAcceptor, SslAcceptorBuilder, SslFiletype, SslMethod};
use tokio::sync::watch;
use tokio::task::AbortHandle;
use tortoise_datastore::{
    check_store, configure, follow, AccessControl, BackupFolder, Follower, Leader, Limits,
    LsmEngine, Options, Server, ServerMetrics, Store,
};
use tracing::{info, warn};
use tracing_subscriber::EnvFilter;

const DEFAULT_ADDR: &str = "127.0.0.1:8089";
const DEFAULT_MONITORING_ADDR: &str = "127.0.0.1:8088";
const DEFAULT_DATA_DIR: &str = "data";
const DEFAULT_LOG_FILTER: &str = "warn,server=info,tortoise_datastore::copying=info";
const DEFAULT_MAX_REQUESTS: usize = 1024;
const MB: usize = 1024 * 1024;
/// More clients wait until others disconnect. Fewer fit if the system allows few open files.
const MAX_CONNECTIONS: usize = 10_000;
const MAX_HTTP_CONNECTIONS: usize = 1000;
/// How long a client may take to send a request over HTTP. Short, because silent clients that take
/// all connections hold up the health check for this long, and a failed check can mean a restart.
const HTTP_REQUEST_TIMEOUT: Duration = Duration::from_secs(1);
/// How long requests that have started may take when the server is stopped. Docker kills a
/// container 10 seconds after asking it to stop.
const SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(8);

#[derive(Debug, PartialEq, Eq)]
struct TlsConfig {
    cert: PathBuf,
    key: PathBuf,
}

#[derive(Debug, PartialEq, Eq)]
struct Config {
    addr: String,
    /// For health checks and metrics over HTTP.
    monitoring_addr: String,
    data_dir: PathBuf,
    backup_dir: Option<PathBuf>,
    tls: Option<TlsConfig>,
    admin_token: Option<String>,
    allow_no_auth: bool,
    recover: bool,
    /// The address of the server to be a copy of.
    follow: Option<String>,
    follow_token: Option<String>,
    follow_ca: Option<PathBuf>,
    max_requests: usize,
    max_vector_bytes: usize,
    max_block_bytes: usize,
    /// In bytes, or `None` for the default.
    max_recent_memory: Option<u64>,
}

impl Config {
    /// Reads settings through `var`, treating an empty value the same as an unset one.
    fn load(var: impl Fn(&str) -> Option<String>) -> Result<Config> {
        let var = |name: &str| var(name).filter(|value| !value.is_empty());
        // It used to be the name of the address for clients, and TORTOISE_ADDR the one for HTTP.
        // Going on would open the wrong ports.
        if var("TORTOISE_RESP_ADDR").is_some() {
            bail!(
                "TORTOISE_RESP_ADDR is now TORTOISE_ADDR, and what was TORTOISE_ADDR is now \
                 TORTOISE_MONITORING_ADDR. Change both"
            );
        }
        let tls = match (var("TORTOISE_TLS_CERT"), var("TORTOISE_TLS_KEY")) {
            (Some(cert), Some(key)) => Some(TlsConfig {
                cert: cert.into(),
                key: key.into(),
            }),
            (None, None) => None,
            _ => bail!("set both TORTOISE_TLS_CERT and TORTOISE_TLS_KEY to use TLS, or neither"),
        };
        let allow_no_auth = match var("TORTOISE_ALLOW_NO_AUTH").as_deref() {
            None | Some("0") => false,
            Some("1") => true,
            Some(other) => bail!("TORTOISE_ALLOW_NO_AUTH must be 0 or 1, not {other}"),
        };
        let max_requests = match var("TORTOISE_MAX_REQUESTS") {
            None => DEFAULT_MAX_REQUESTS,
            Some(value) => match value.parse() {
                Ok(max) if max > 0 => max,
                _ => bail!("TORTOISE_MAX_REQUESTS must be a whole number above 0, not {value:?}"),
            },
        };
        let cache_size = |name: &str, default: usize| {
            let Some(value) = var(name) else {
                return Ok(default);
            };
            let mb = value.parse::<usize>().ok();
            mb.and_then(|mb| mb.checked_mul(MB))
                .with_context(|| format!("{name} must be a whole number, not {value:?}"))
        };
        let defaults = Options::default();
        let max_vector_bytes = cache_size("TORTOISE_VECTOR_MEMORY_MB", defaults.max_vector_bytes)?;
        let max_block_bytes = cache_size("TORTOISE_BLOCK_MEMORY_MB", defaults.max_block_bytes)?;
        let max_recent_memory = match var("TORTOISE_RECENT_MEMORY_MB") {
            None => None,
            Some(value) => match value.parse::<u64>().map(|mb| mb.checked_mul(1024 * 1024)) {
                Ok(Some(max)) if max > 0 => Some(max),
                _ => {
                    bail!("TORTOISE_RECENT_MEMORY_MB must be a whole number above 0, not {value:?}")
                }
            },
        };
        Ok(Config {
            addr: var("TORTOISE_ADDR").unwrap_or_else(|| DEFAULT_ADDR.to_string()),
            monitoring_addr: var("TORTOISE_MONITORING_ADDR")
                .unwrap_or_else(|| DEFAULT_MONITORING_ADDR.to_string()),
            data_dir: var("TORTOISE_DATA_DIR")
                .unwrap_or_else(|| DEFAULT_DATA_DIR.to_string())
                .into(),
            backup_dir: var("TORTOISE_BACKUP_DIR").map(PathBuf::from),
            tls,
            admin_token: var("TORTOISE_ADMIN_TOKEN"),
            allow_no_auth,
            recover: match var("TORTOISE_RECOVER").as_deref() {
                None | Some("0") => false,
                Some("1") => true,
                Some(other) => bail!("TORTOISE_RECOVER must be 0 or 1, not {other}"),
            },
            follow: var("TORTOISE_FOLLOW"),
            follow_token: var("TORTOISE_FOLLOW_TOKEN"),
            follow_ca: var("TORTOISE_FOLLOW_CA").map(PathBuf::from),
            max_requests,
            max_vector_bytes,
            max_block_bytes,
            max_recent_memory,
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

/// Refuses to give everyone on the network access, unless that is what the settings ask for.
fn check_exposure(addrs: &[SocketAddr], config: &Config, access: &AccessControl) -> Result<()> {
    let Some(addr) = addrs.iter().find(|addr| !addr.ip().is_loopback()) else {
        return Ok(());
    };
    if !access.is_enabled() {
        if !config.allow_no_auth {
            bail!(
                "other machines may be able to reach {addr}, and could read and change \
                 everything. Set TORTOISE_ADMIN_TOKEN to require access tokens, or \
                 TORTOISE_ALLOW_NO_AUTH=1 if you trust everyone who can reach it"
            );
        }
        warn!("Everyone who can reach {addr} can read and change everything");
    } else if config.tls.is_none() {
        warn!("Access tokens are sent to {addr} unencrypted. Use TLS, here or in a proxy");
    }
    Ok(())
}

/// Creates the files and folders that the storage engine expects to find.
fn prepare_data_dir(dir: &Path, is_copy: bool) -> Result<()> {
    fs::create_dir_all(dir.join("sst"))
        .with_context(|| format!("could not create data directory {}", dir.display()))?;
    if is_copy {
        // Only a folder that is still empty can become a copy.
        return Ok(());
    }
    let wal = dir.join("wal.log");
    OpenOptions::new()
        .create(true)
        .append(true)
        .open(&wal)
        .with_context(|| format!("could not open {}", wal.display()))?;
    Ok(())
}

/// The server to be a copy of, if the settings name one.
fn leader(config: &Config) -> Result<Option<Leader>> {
    let Some(address) = &config.follow else {
        return Ok(None);
    };
    if config.recover {
        bail!(
            "TORTOISE_RECOVER is not for a server that follows another one. If its data is \
             damaged, start it again with an empty folder"
        );
    }
    let token = config.follow_token.as_ref().or(config.admin_token.as_ref());
    let leader = Leader::new(address, config.follow_ca.as_deref(), token.cloned())
        .context("TORTOISE_FOLLOW can't be used")?;
    if leader.exposes_token() {
        warn!("The access token is sent to {leader} unencrypted. Use tortoises:// if it has TLS");
    }
    Ok(Some(leader))
}

/// `server check FOLDER` reads everything in a backup, or in a store that isn't running.
fn check(folder: &Path) -> Result<()> {
    let checked = check_store(folder).with_context(|| format!("{} failed", folder.display()))?;
    println!(
        "{} is undamaged: {} branches, {} data files, {} bytes",
        folder.display(),
        checked.branches,
        checked.data_files,
        checked.bytes
    );
    Ok(())
}

/// Earlier versions always stored data in the directory the server was started from.
fn has_old_data(dir: &Path) -> bool {
    let wal_has_data = fs::metadata(dir.join("wal.log")).is_ok_and(|m| m.len() > 0);
    let sst_has_data = fs::read_dir(dir.join("sst")).is_ok_and(|mut d| d.next().is_some());
    wal_has_data || sst_has_data
}

/// Raises the limit on open files as far as the system allows. Connections count towards it, like
/// data files, so they get half of it. Returns how many there can be for HTTP and for commands.
fn max_connections() -> (usize, usize) {
    let open_files = rlimit::increase_nofile_limit(rlimit::INFINITY).unwrap_or(1024);
    let connections = open_files as usize / 2;
    let http = MAX_HTTP_CONNECTIONS.min(connections / 4).max(1);
    (http, MAX_CONNECTIONS.min(connections - http))
}

/// Lets requests in progress finish when the server is asked to stop. A second request to
/// stop ends it at once.
///
/// From the moment this returns, no signal ends the process halfway any more.
#[cfg(unix)]
fn stop_on_signal(
    server: ServerHandle,
    clients: AbortHandle,
    stop: watch::Sender<bool>,
) -> Result<impl Future<Output = ()>> {
    use tokio::signal::unix::{signal, SignalKind};
    let mut interrupt = signal(SignalKind::interrupt())?;
    let mut terminate = signal(SignalKind::terminate())?;
    Ok(async move {
        let mut graceful = true;
        loop {
            tokio::select! {
                _ = interrupt.recv() => {}
                _ = terminate.recv() => {}
            }
            if graceful {
                info!("Stopping, once the requests in progress are done");
            } else {
                warn!("Stopping at once");
                clients.abort();
            }
            // Not awaited, because that would block the next signal.
            drop(server.stop(graceful));
            stop.send_replace(true);
            graceful = false;
        }
    })
}

#[cfg(not(unix))]
fn stop_on_signal(
    server: ServerHandle,
    _clients: AbortHandle,
    stop: watch::Sender<bool>,
) -> Result<impl Future<Output = ()>> {
    Ok(async move {
        if let Err(e) = tokio::signal::ctrl_c().await {
            warn!("Ctrl+C can't stop the server: {}", e);
            return std::future::pending().await;
        }
        info!("Stopping, once the requests in progress are done");
        stop.send_replace(true);
        server.stop(true).await;
    })
}

#[tokio::main]
async fn main() -> Result<()> {
    let filter =
        EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new(DEFAULT_LOG_FILTER));
    tracing_subscriber::fmt()
        .with_env_filter(filter)
        // They go to stderr, and if nobody reads that any more either, the thread would panic.
        .log_internal_errors(false)
        .init();

    let arguments: Vec<_> = env::args_os().skip(1).collect();
    match &arguments[..] {
        [] => {}
        [command, folder] if command == "check" => return check(Path::new(folder)),
        [argument] if argument == "--version" => {
            println!("tortoise {}", env!("CARGO_PKG_VERSION"));
            return Ok(());
        }
        _ => bail!("start the server without arguments, or use \"check FOLDER\" or \"--version\""),
    }
    let config = Config::load(|name| env::var(name).ok())?;

    // TLS paths are relative to where the server was started, so load them
    // before changing directory below.
    let tls = config.tls.as_ref().map(tls_acceptor).transpose()?;
    let client_tls = config.tls.as_ref().map(tls_acceptor).transpose()?;
    let client_tls = client_tls.map(SslAcceptorBuilder::build);

    let leader = leader(&config)?;

    if config.data_dir == Path::new(DEFAULT_DATA_DIR) && has_old_data(Path::new(".")) {
        warn!(
            "Found data from an earlier version in the current directory. It is not being used. \
             Set TORTOISE_DATA_DIR=. to use it"
        );
    }
    prepare_data_dir(&config.data_dir, leader.is_some())?;
    let data_dir = config.data_dir.canonicalize()?;
    let backups = match &config.backup_dir {
        None => None,
        Some(dir) => {
            let path = fs::create_dir_all(dir).and_then(|_| dir.canonicalize());
            let path =
                path.with_context(|| format!("could not create backup folder {}", dir.display()))?;
            Some(BackupFolder::new(path))
        }
    };
    // The storage engine opens some of its files relative to the current directory.
    env::set_current_dir(&data_dir)?;
    // First, because it also raises the limit on open files that the storage engine goes by.
    let (max_http_connections, max_connections) = max_connections();
    if config.recover {
        warn!(
            "TORTOISE_RECOVER is set, so damage to the log is skipped. Unset it after this start"
        );
    }
    let options = Options {
        recover: config.recover,
        max_vector_bytes: config.max_vector_bytes,
        max_block_bytes: config.max_block_bytes,
        max_recent_memory: (config.max_recent_memory)
            .unwrap_or(Options::default().max_recent_memory),
        ..Options::default()
    };
    let could_not_open = || format!("could not open data in {}", data_dir.display());
    let (engine, follower) = match &leader {
        None => {
            let engine = LsmEngine::open_with(&data_dir, options).with_context(could_not_open)?;
            (engine, None)
        }
        Some(_) => {
            let follower = Follower::open(&data_dir, options).with_context(could_not_open)?;
            (follower.engine().clone(), Some(follower))
        }
    };
    let access = AccessControl::open(&data_dir, config.admin_token.as_deref())?;

    let metrics = Data::new(ServerMetrics::default());
    let store = Store {
        engine: engine.clone(),
        access: access.clone(),
        limits: Limits::new(config.max_requests),
        metrics: metrics.clone().into_inner(),
        backups: backups.clone(),
    };
    let copy_metrics = metrics.clone().into_inner();
    if leader.is_none() {
        tokio::spawn(access.clone().drop_expired_branches(engine.clone()));
    }
    let app_access = access.clone();
    let server = HttpServer::new(move || {
        App::new()
            .app_data(Data::new(engine.clone()))
            .app_data(Data::new(app_access.clone()))
            .app_data(metrics.clone())
            .configure(configure)
    })
    // Only monitoring uses it.
    .workers(1)
    .max_connections(max_http_connections)
    .client_request_timeout(HTTP_REQUEST_TIMEOUT)
    .tls_handshake_timeout(HTTP_REQUEST_TIMEOUT)
    // How many TLS handshakes there can be at once.
    .max_connection_rate(max_http_connections)
    // An idle connection would take up a place, and monitoring needs few requests.
    .keep_alive(KeepAlive::Disabled)
    .shutdown_timeout(SHUTDOWN_TIMEOUT.as_secs())
    .disable_signals();
    let (server, scheme) = match tls {
        Some(builder) => (
            server.bind_openssl(&config.monitoring_addr, builder),
            "https",
        ),
        None => (server.bind(&config.monitoring_addr), "http"),
    };
    let server =
        server.with_context(|| format!("could not listen on {}", config.monitoring_addr))?;
    // The server only answers requests once it runs, below.
    let clients = Server::bind(&config.addr, client_tls, max_connections)
        .await
        .with_context(|| format!("could not listen on {}", config.addr))?;
    let addrs = [server.addrs(), clients.addrs()?].concat();
    check_exposure(&addrs, &config, &access)?;
    let client_scheme = if config.tls.is_some() {
        "tortoises"
    } else {
        "tortoise"
    };
    let http_addrs = server.addrs().into_iter().map(|addr| (scheme, addr));
    let client_addrs = clients
        .addrs()?
        .into_iter()
        .map(|addr| (client_scheme, addr));
    let listening: Vec<_> = http_addrs.chain(client_addrs).collect();
    let server = server.run();
    let (stop, stopped) = watch::channel(false);
    let clients = tokio::spawn(clients.run(store, stopped.clone(), SHUTDOWN_TIMEOUT));
    let signals = tokio::spawn(stop_on_signal(
        server.handle(),
        clients.abort_handle(),
        stop,
    )?);
    // Whoever reads this may stop the server right away.
    for (scheme, addr) in listening {
        info!("Listening on {}://{}", scheme, addr);
    }
    info!("Storing data in {}", data_dir.display());
    let following = leader.zip(follower).map(|(leader, follower)| {
        info!("Following {}. This server only answers reads", leader);
        tokio::spawn(follow(
            follower,
            access,
            leader,
            copy_metrics,
            stopped.clone(),
        ))
    });

    server.await?;
    match clients.await {
        Err(e) if !e.is_cancelled() => return Err(e.into()),
        _ => {}
    }
    if let Some(following) = following {
        following.await?;
    }
    if let Some(backups) = backups {
        backups.stop().await;
    }
    signals.abort();
    info!("Stopped");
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
            addr: "127.0.0.1:8089".to_string(),
            monitoring_addr: "127.0.0.1:8088".to_string(),
            data_dir: "data".into(),
            backup_dir: None,
            tls: None,
            admin_token: None,
            allow_no_auth: false,
            recover: false,
            follow: None,
            follow_token: None,
            follow_ca: None,
            max_requests: 1024,
            max_vector_bytes: 1024 * MB,
            max_block_bytes: 128 * MB,
            max_recent_memory: None,
        };
        assert_eq!(load(&[]).unwrap(), expected);
        assert_eq!(load(&[("TORTOISE_ADDR", "")]).unwrap(), expected);
    }

    #[test]
    fn reads_every_setting() {
        let config = load(&[
            ("TORTOISE_ADDR", "0.0.0.0:9000"),
            ("TORTOISE_MONITORING_ADDR", "0.0.0.0:9001"),
            ("TORTOISE_DATA_DIR", "/var/lib/tortoise"),
            ("TORTOISE_BACKUP_DIR", "/backups"),
            ("TORTOISE_TLS_CERT", "cert.pem"),
            ("TORTOISE_TLS_KEY", "key.pem"),
            ("TORTOISE_ADMIN_TOKEN", "secret"),
            ("TORTOISE_ALLOW_NO_AUTH", "1"),
            ("TORTOISE_RECOVER", "1"),
            ("TORTOISE_FOLLOW", "tortoises://first:8089"),
            ("TORTOISE_FOLLOW_TOKEN", "its-token"),
            ("TORTOISE_FOLLOW_CA", "ca.pem"),
            ("TORTOISE_MAX_REQUESTS", "50"),
            ("TORTOISE_VECTOR_MEMORY_MB", "0"),
            ("TORTOISE_BLOCK_MEMORY_MB", "3"),
            ("TORTOISE_RECENT_MEMORY_MB", "2"),
        ])
        .unwrap();
        assert_eq!(
            config,
            Config {
                addr: "0.0.0.0:9000".to_string(),
                monitoring_addr: "0.0.0.0:9001".to_string(),
                data_dir: "/var/lib/tortoise".into(),
                backup_dir: Some("/backups".into()),
                tls: Some(TlsConfig {
                    cert: "cert.pem".into(),
                    key: "key.pem".into(),
                }),
                admin_token: Some("secret".to_string()),
                allow_no_auth: true,
                recover: true,
                follow: Some("tortoises://first:8089".to_string()),
                follow_token: Some("its-token".to_string()),
                follow_ca: Some("ca.pem".into()),
                max_requests: 50,
                max_vector_bytes: 0,
                max_block_bytes: 3 * MB,
                max_recent_memory: Some(2 * 1024 * 1024),
            }
        );
    }

    #[test]
    fn refuses_to_give_the_network_access_by_accident() {
        let dir = tempfile::tempdir().unwrap();
        let open = AccessControl::disabled();
        let limited = AccessControl::open(dir.path(), Some("a-long-enough-admin-token")).unwrap();
        let config = load(&[]).unwrap();
        let local = ["127.0.0.1:1".parse().unwrap(), "[::1]:1".parse().unwrap()];
        let exposed = ["127.0.0.1:1".parse().unwrap(), "0.0.0.0:1".parse().unwrap()];
        assert!(check_exposure(&local, &config, &open).is_ok());
        assert!(check_exposure(&exposed, &config, &open).is_err());
        assert!(check_exposure(&exposed, &config, &limited).is_ok());
        let config = load(&[("TORTOISE_ALLOW_NO_AUTH", "1")]).unwrap();
        assert!(check_exposure(&exposed, &config, &open).is_ok());
        // Someone who writes "false" doesn't want it on.
        assert!(load(&[("TORTOISE_ALLOW_NO_AUTH", "false")]).is_err());
    }

    #[test]
    fn rejects_a_request_limit_that_is_not_a_positive_number() {
        for value in ["0", "-1", "many"] {
            assert!(load(&[("TORTOISE_MAX_REQUESTS", value)]).is_err());
        }
    }

    #[test]
    fn rejects_half_configured_tls() {
        assert!(load(&[("TORTOISE_TLS_CERT", "cert.pem")]).is_err());
        assert!(load(&[("TORTOISE_TLS_KEY", "key.pem")]).is_err());
        assert!(load(&[("TORTOISE_RECOVER", "yes")]).is_err());
        assert!(load(&[("TORTOISE_RESP_ADDR", "127.0.0.1:1")]).is_err());
    }
}
