//! Who may do what. Whoever sends a command or a request is a [`Caller`], which is the only way
//! they get at the data, so each of them has to say what access it needs.

use std::collections::{HashMap, HashSet};
use std::fmt;
use std::fs::{self, File, OpenOptions};
use std::future::{ready, Future, Ready};
use std::io::{ErrorKind, Write};
use std::ops::{Bound, Deref};
use std::path::{Path, PathBuf};
use std::sync::{Arc, RwLock};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use actix_web::{
    dev::Payload,
    http::{header, StatusCode},
    web, FromRequest, HttpRequest, HttpResponse, ResponseError,
};
use futures_util::future::join_all;
use openssl::{memcmp, sha::sha256};
use serde::{Deserialize, Serialize};
use tokio::sync::{watch, Mutex, MutexGuard, OwnedRwLockReadGuard};
use tracing::{error, info};

use crate::datastore::{hex, random_hex};
use crate::error::{DatastoreError, Result};
use crate::{Branch, BranchName, LsmEngine};

const FILE_NAME: &str = "tokens.json";
const TOKEN_PREFIX: &str = "tortoise_";
const MIN_ADMIN_TOKEN_LEN: usize = 20;
/// How often to look for branches that have expired.
const EXPIRY_INTERVAL: Duration = Duration::from_secs(1);
/// Something is wrong with the disk then, and each try logs that.
const EXPIRY_INTERVAL_AFTER_ERROR: Duration = Duration::from_secs(60);

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Access {
    Read,
    /// Includes reading.
    Write,
}

/// Which data a token is for. As text it is the name of the branch, or `*` for every branch.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub enum Scope {
    /// Also what belongs to no single branch, such as making and merging them.
    EveryBranch,
    Branch(BranchName),
}

impl Scope {
    fn covers(&self, needed: &Scope) -> bool {
        *self == Scope::EveryBranch || self == needed
    }
}

impl fmt::Display for Scope {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Scope::EveryBranch => f.write_str("*"),
            Scope::Branch(name) => name.fmt(f),
        }
    }
}

impl From<Scope> for String {
    fn from(scope: Scope) -> String {
        scope.to_string()
    }
}

impl TryFrom<String> for Scope {
    type Error = DatastoreError;

    fn try_from(text: String) -> Result<Scope> {
        match text.as_str() {
            "*" => Ok(Scope::EveryBranch),
            name => name.parse().map(Scope::Branch),
        }
    }
}

#[derive(thiserror::Error, Debug)]
pub enum AccessError {
    #[error("Send a valid token in the header \"Authorization: Bearer <token>\"")]
    NoToken,

    #[error("This token doesn't allow that")]
    Forbidden,

    #[error("The server is missing its access settings")]
    NotSetUp,
}

impl ResponseError for AccessError {
    fn status_code(&self) -> StatusCode {
        match self {
            AccessError::NoToken => StatusCode::UNAUTHORIZED,
            AccessError::Forbidden => StatusCode::FORBIDDEN,
            AccessError::NotSetUp => StatusCode::INTERNAL_SERVER_ERROR,
        }
    }

    fn error_response(&self) -> HttpResponse {
        let mut response = HttpResponse::build(self.status_code());
        if matches!(self, AccessError::NoToken) {
            response.insert_header((header::WWW_AUTHENTICATE, "Bearer"));
        }
        response.body(self.to_string())
    }
}

/// What a token is stored as. The secret itself is only known to whoever holds the token.
#[derive(Clone, Debug, Serialize, Deserialize)]
struct Grant {
    #[serde(rename = "branch")]
    scope: Scope,
    access: Access,
    /// Seconds since 1970, like `expires_at`.
    created_at: u64,
    expires_at: Option<u64>,
    /// SHA-256 of the secret in hex. The secret is random, so a slow hash would add nothing.
    secret_hash: String,
    /// Held for reading by requests that are using the token. Whoever takes the token away can
    /// wait for them with a write lock.
    #[serde(skip)]
    in_use: Arc<tokio::sync::RwLock<()>>,
}

impl Grant {
    fn expired(&self) -> bool {
        matches!(self.expires_at, Some(at) if at <= now())
    }
}

#[derive(Debug)]
pub struct TokenInfo {
    pub id: String,
    pub scope: Scope,
    pub access: Access,
    pub created_at: u64,
    pub expires_at: Option<u64>,
}

impl TokenInfo {
    fn new(id: &str, grant: &Grant) -> TokenInfo {
        TokenInfo {
            id: id.to_string(),
            scope: grant.scope.clone(),
            access: grant.access,
            created_at: grant.created_at,
            expires_at: grant.expires_at,
        }
    }
}

type Grants = HashMap<String, Grant>;

/// The tokens that the server accepts.
#[derive(Clone)]
pub struct AccessControl(Option<Arc<Tokens>>);

struct Tokens {
    path: PathBuf,
    admin_hash: [u8; 32],
    grants: RwLock<Grants>,
    /// Held while the tokens change, so that changes to the file can't overtake each other.
    changing: Mutex<()>,
    /// Tells copies of this server that the tokens have changed.
    changed: watch::Sender<()>,
}

impl AccessControl {
    /// Lets everyone do everything.
    pub fn disabled() -> AccessControl {
        AccessControl(None)
    }

    /// Accepts `admin_token` for everything, and the tokens stored in `dir` for what each of
    /// them allows. Without an admin token everyone may do everything, which is an error if
    /// there are stored tokens, as those were made to limit access.
    pub fn open(dir: &Path, admin_token: Option<&str>) -> anyhow::Result<AccessControl> {
        let path = dir.join(FILE_NAME);
        let grants: Grants = match fs::read(&path) {
            Ok(bytes) => serde_json::from_slice(&bytes)
                .map_err(|e| anyhow::anyhow!("could not read {}: {}", path.display(), e))?,
            Err(e) if e.kind() == ErrorKind::NotFound => Grants::new(),
            Err(e) => anyhow::bail!("could not read {}: {}", path.display(), e),
        };
        let Some(admin_token) = admin_token else {
            anyhow::ensure!(
                grants.is_empty(),
                "{} has access tokens, but there is no admin token. Set TORTOISE_ADMIN_TOKEN, \
                 or delete the file to give everyone access",
                path.display()
            );
            return Ok(AccessControl::disabled());
        };
        anyhow::ensure!(
            admin_token.len() >= MIN_ADMIN_TOKEN_LEN
                && admin_token.bytes().all(|b| b.is_ascii_graphic()),
            "the admin token must have at least {MIN_ADMIN_TOKEN_LEN} characters, all of them \
             letters, digits or ASCII punctuation. \"openssl rand -hex 32\" makes a good one"
        );
        Ok(AccessControl(Some(Arc::new(Tokens {
            path,
            admin_hash: sha256(admin_token.as_bytes()),
            grants: RwLock::new(grants),
            changing: Mutex::new(()),
            changed: watch::Sender::new(()),
        }))))
    }

    pub fn is_enabled(&self) -> bool {
        self.0.is_some()
    }

    /// Drops branches soon after they have expired, with the tokens limited to them, for as long
    /// as this is polled.
    pub async fn drop_expired_branches(self, engine: LsmEngine) {
        loop {
            let wait = match self.drop_expired(&engine, now()).await {
                Ok(()) => EXPIRY_INTERVAL,
                Err(e) => {
                    error!("Could not drop branches that have expired: {}", e);
                    EXPIRY_INTERVAL_AFTER_ERROR
                }
            };
            tokio::time::sleep(wait).await;
        }
    }

    /// Drops all branches that have expired at this time.
    async fn drop_expired(&self, engine: &LsmEngine, now: u64) -> Result<()> {
        // In parts, so that others who change tokens don't have to wait for thousands.
        while !engine.expired(now, 1).is_empty() {
            let changing = match &self.0 {
                Some(tokens) => Some((tokens, tokens.changing.lock().await)),
                None => None,
            };
            // Only now, because they can have been given more time before.
            let expired = engine.expired(now, 1000);
            if let Some((tokens, changing)) = &changing {
                let scopes = expired.iter().cloned().map(Scope::Branch).collect();
                tokens.revoke_all(changing, &scopes).await?;
            }
            // All at once, so that they are saved together.
            let drops = expired.into_iter().map(|name| {
                let branch = engine.branch(name);
                async move { Result::Ok((branch.drop_if_expired(now).await?, branch)) }
            });
            for dropped in join_all(drops).await {
                if let (true, branch) = dropped? {
                    info!("Dropped branch {}, because it has expired", branch.name());
                }
            }
        }
        Ok(())
    }

    /// Accepts exactly the tokens of the server that this one is a copy of, as `TokenFeed` has
    /// them. Waits until nobody uses the others any more.
    pub(crate) async fn replace_tokens(&self, tokens: &[u8]) -> Result<()> {
        let new: Grants = serde_json::from_slice(tokens)?;
        let Some(tokens) = &self.0 else {
            // Without them, everyone would have access here.
            return match new.is_empty() {
                true => Ok(()),
                false => Err(DatastoreError::NoAdminToken),
            };
        };
        let changing = tokens.changing.lock().await;
        let mut gone = Vec::new();
        let old = tokens.grants.read().unwrap().clone();
        tokens
            .update(&changing, |grants| {
                *grants = new;
                for (id, old) in old {
                    match grants.get_mut(&id) {
                        // The same token, which requests can be using.
                        Some(grant) => grant.in_use = old.in_use,
                        None => gone.push(old.in_use),
                    }
                }
            })
            .await?;
        for in_use in gone {
            let _ = in_use.write().await;
        }
        Ok(())
    }

    fn role(&self, token: Option<&str>) -> std::result::Result<Role, AccessError> {
        match &self.0 {
            None => Ok(Role::Admin),
            Some(tokens) => token
                .and_then(|token| tokens.role(token))
                .ok_or(AccessError::NoToken),
        }
    }
}

fn bearer_token(request: &HttpRequest) -> Option<&str> {
    let value = request.headers().get(header::AUTHORIZATION)?;
    let (scheme, token) = value.to_str().ok()?.split_once(' ')?;
    scheme.eq_ignore_ascii_case("bearer").then(|| token.trim())
}

impl Tokens {
    fn role(&self, token: &str) -> Option<Role> {
        if memcmp::eq(&sha256(token.as_bytes()), &self.admin_hash) {
            return Some(Role::Admin);
        }
        let (id, secret) = token.strip_prefix(TOKEN_PREFIX)?.split_once('_')?;
        let grants = self.grants.read().unwrap();
        let grant = grants.get(id).filter(|grant| !grant.expired())?;
        let hash = hex(&sha256(secret.as_bytes()));
        // `memcmp::eq` panics on different lengths, which a hand-edited file could have.
        let matches = hash.len() == grant.secret_hash.len()
            && memcmp::eq(hash.as_bytes(), grant.secret_hash.as_bytes());
        if !matches {
            return None;
        }
        Some(Role::Limited {
            scope: grant.scope.clone(),
            access: grant.access,
            // Nobody takes the write lock before the token is gone from `grants`.
            in_use: grant.in_use.clone().try_read_owned().ok()?,
        })
    }

    /// Makes `change` to the tokens, on disk first. `_changing` shows that the lock is held.
    async fn update(
        self: &Arc<Self>,
        _changing: &MutexGuard<'_, ()>,
        change: impl FnOnce(&mut Grants),
    ) -> Result<()> {
        let mut grants = self.grants.read().unwrap().clone();
        grants.retain(|_, grant| !grant.expired());
        change(&mut grants);
        let tokens = self.clone();
        tokio::task::spawn_blocking(move || {
            save(&tokens.path, &grants)?;
            *tokens.grants.write().unwrap() = grants;
            tokens.changed.send_replace(());
            Ok(())
        })
        .await?
    }

    /// Takes away all tokens that are limited to one of these branches, and waits until nobody
    /// uses them any more.
    async fn revoke_all(
        self: &Arc<Self>,
        changing: &MutexGuard<'_, ()>,
        scopes: &HashSet<Scope>,
    ) -> Result<()> {
        let revoked: Vec<_> = {
            let grants = self.grants.read().unwrap();
            let limited_to_them = grants
                .values()
                .filter(|grant| scopes.contains(&grant.scope));
            limited_to_them.map(|grant| grant.in_use.clone()).collect()
        };
        if revoked.is_empty() {
            return Ok(());
        }
        self.update(changing, |grants| {
            grants.retain(|_, grant| !scopes.contains(&grant.scope))
        })
        .await?;
        // These only use their branch, so they can't be waiting for `changing`.
        for in_use in revoked {
            let _ = in_use.write().await;
        }
        Ok(())
    }
}

/// Replaces the file, so that a crash leaves either the old tokens or the new ones.
fn save(path: &Path, grants: &Grants) -> Result<()> {
    let new_path = path.with_extension("json.new");
    let mut options = OpenOptions::new();
    options.write(true).create(true).truncate(true);
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
    let mut file = options.open(&new_path)?;
    file.write_all(&serde_json::to_vec(grants)?)?;
    file.sync_all()?;
    fs::rename(&new_path, path)?;
    if let Some(dir) = path.parent() {
        File::open(dir)?.sync_all()?;
    }
    Ok(())
}

enum Role {
    Admin,
    Limited {
        scope: Scope,
        access: Access,
        in_use: OwnedRwLockReadGuard<()>,
    },
}

/// Something that the caller may use. As long as this exists, taking away the caller's token
/// waits, so that nothing is done with a token after it is revoked.
pub struct Allowed<T> {
    value: T,
    _in_use: Option<OwnedRwLockReadGuard<()>>,
}

impl<T> Deref for Allowed<T> {
    type Target = T;

    fn deref(&self) -> &T {
        &self.value
    }
}

/// Whoever sent a request. The token is checked when the request arrives, so that nobody can
/// upload anything without one, and again by each method here, because it may have been revoked
/// while the rest of the request was on its way.
#[derive(Clone)]
pub struct Caller {
    token: Option<String>,
    access: AccessControl,
    engine: LsmEngine,
}

impl FromRequest for Caller {
    type Error = AccessError;
    type Future = Ready<std::result::Result<Self, AccessError>>;

    fn from_request(request: &HttpRequest, _: &mut Payload) -> Self::Future {
        let access = request.app_data::<web::Data<AccessControl>>();
        let engine = request.app_data::<web::Data<LsmEngine>>();
        let (Some(access), Some(engine)) = (access, engine) else {
            error!("The app needs an LsmEngine and an AccessControl as app data");
            return ready(Err(AccessError::NotSetUp));
        };
        let token = bearer_token(request).map(str::to_string);
        ready(Caller::new(access, engine, token))
    }
}

impl Caller {
    /// Whoever sent `token`, if that is valid.
    pub(crate) fn new(
        access: &AccessControl,
        engine: &LsmEngine,
        token: Option<String>,
    ) -> std::result::Result<Caller, AccessError> {
        access.role(token.as_deref())?;
        Ok(Caller {
            token,
            access: access.clone(),
            engine: engine.clone(),
        })
    }

    /// Whether somebody logged in, rather than just connected to a server without tokens.
    pub(crate) fn has_logged_in(&self) -> bool {
        self.token.is_some()
    }

    /// Whether the token still works. It can be revoked or expire at any time.
    pub(crate) fn is_valid(&self) -> bool {
        self.access.role(self.token.as_deref()).is_ok()
    }

    /// The branch that the caller's token is limited to, if it is.
    pub(crate) fn only_branch(&self) -> std::result::Result<Option<BranchName>, AccessError> {
        Ok(match self.access.role(self.token.as_deref())? {
            Role::Limited {
                scope: Scope::Branch(name),
                ..
            } => Some(name),
            _ => None,
        })
    }

    /// One branch, if the caller has this access to it.
    pub fn branch(
        &self,
        name: &BranchName,
        needed: Access,
    ) -> std::result::Result<Allowed<Branch>, AccessError> {
        let scope = Scope::Branch(name.clone());
        self.allow(scope, needed, self.engine.branch(name.clone()))
    }

    /// The whole store, if the caller has this access to every branch.
    pub fn store(&self, needed: Access) -> std::result::Result<Allowed<LsmEngine>, AccessError> {
        self.allow(Scope::EveryBranch, needed, self.engine.clone())
    }

    fn allow<T>(
        &self,
        target: Scope,
        needed: Access,
        value: T,
    ) -> std::result::Result<Allowed<T>, AccessError> {
        let in_use = match self.access.role(self.token.as_deref())? {
            Role::Admin => None,
            Role::Limited {
                scope,
                access,
                in_use,
            } if access >= needed && scope.covers(&target) => Some(in_use),
            Role::Limited { .. } => return Err(AccessError::Forbidden),
        };
        Ok(Allowed {
            value,
            _in_use: in_use,
        })
    }

    /// The tokens, if the caller may manage them.
    pub fn tokens(&self) -> std::result::Result<TokenAdmin, AccessError> {
        match self.access.role(self.token.as_deref())? {
            Role::Admin => Ok(TokenAdmin {
                tokens: self.access.0.clone(),
                engine: self.engine.clone(),
            }),
            Role::Limited { .. } => Err(AccessError::Forbidden),
        }
    }

    /// The tokens as they are stored, for a copy of the whole server.
    pub(crate) fn copy_tokens(&self) -> std::result::Result<TokenFeed, AccessError> {
        let tokens = self.tokens()?.tokens;
        let mut changed = tokens.as_ref().map(|tokens| tokens.changed.subscribe());
        if let Some(changed) = &mut changed {
            changed.mark_changed();
        }
        Ok(TokenFeed { tokens, changed })
    }

    /// Lets a branch expire this many seconds from now, or never.
    pub async fn expire_branch(
        &self,
        name: &BranchName,
        seconds: Option<u64>,
    ) -> std::result::Result<Result<()>, AccessError> {
        let engine = self.store(Access::Write)?;
        let branch = engine.branch(name.clone());
        let at = match seconds.map(expiry).transpose() {
            Ok(at) => at,
            Err(e) => return Ok(Err(e)),
        };
        let tokens = self.access.0.clone();
        Ok(run_to_end(async move {
            // So that a branch that is about to be dropped can't lose its tokens and then stay.
            let _changing = match &tokens {
                Some(tokens) => Some(tokens.changing.lock().await),
                None => None,
            };
            branch.expire(at).await
        })
        .await)
    }

    /// Deletes a branch and the tokens limited to it. Otherwise those would work again on a
    /// later branch with the same name.
    pub async fn delete_branch(
        &self,
        name: &BranchName,
    ) -> std::result::Result<Result<()>, AccessError> {
        let engine = self.store(Access::Write)?;
        if engine.is_copy() {
            // Before any token is revoked.
            return Ok(Err(DatastoreError::Follower));
        }
        let branch = engine.branch(name.clone());
        let scope = Scope::Branch(name.clone());
        let Some(tokens) = self.access.0.clone() else {
            return Ok(branch.drop_branch().await);
        };
        Ok(run_to_end(async move {
            // Held until the branch is gone, so that nobody can make a token for it meanwhile.
            let changing = tokens.changing.lock().await;
            // Main can't be deleted, so its tokens have to stay.
            if *branch.name() != BranchName::main() {
                tokens
                    .revoke_all(&changing, &HashSet::from([scope]))
                    .await?;
            }
            branch.drop_branch().await
        })
        .await)
    }
}

#[derive(Debug)]
pub struct NewToken {
    pub branch: String,
    pub access: Access,
    /// In seconds. Without it the token works until it is revoked.
    pub expires_in: Option<u64>,
}

/// Makes, lists and revokes tokens. Without an admin token there are none.
pub struct TokenAdmin {
    tokens: Option<Arc<Tokens>>,
    engine: LsmEngine,
}

impl TokenAdmin {
    /// Returns the token, which can't be read again later.
    pub async fn create(self, new: NewToken) -> Result<(String, TokenInfo)> {
        let tokens = self.tokens.ok_or(DatastoreError::NoAdminToken)?;
        if self.engine.is_copy() {
            return Err(DatastoreError::Follower);
        }
        let created_at = now();
        let expires_at = new.expires_in.map(expiry).transpose()?;
        let no_branch = |_| DatastoreError::NoBranch(new.branch.clone());
        let scope = Scope::try_from(new.branch.clone()).map_err(no_branch)?;
        let id = random_hex(8)?;
        let secret = random_hex(32)?;
        let grant = Grant {
            scope,
            access: new.access,
            created_at,
            expires_at,
            secret_hash: hex(&sha256(secret.as_bytes())),
            in_use: Arc::default(),
        };
        let info = TokenInfo::new(&id, &grant);
        run_to_end(async move {
            let changing = tokens.changing.lock().await;
            if let Scope::Branch(name) = &grant.scope {
                // Fails if there is no such branch. A token made ahead of its branch would give
                // access to whatever gets that name.
                self.engine
                    .branch(name.clone())
                    .scan(Bound::Unbounded, Bound::Unbounded, 0)
                    .await?;
            }
            let token = format!("{TOKEN_PREFIX}{id}_{secret}");
            tokens
                .update(&changing, |grants| {
                    grants.insert(id, grant);
                })
                .await?;
            info!("Made token {} for branch {}", info.id, info.scope);
            Ok((token, info))
        })
        .await
    }

    /// The tokens that work now, oldest first.
    pub fn list(&self) -> Result<Vec<TokenInfo>> {
        let tokens = self.tokens.as_ref().ok_or(DatastoreError::NoAdminToken)?;
        let grants = tokens.grants.read().unwrap();
        let mut list: Vec<_> = grants
            .iter()
            .filter(|(_, grant)| !grant.expired())
            .map(|(id, grant)| TokenInfo::new(id, grant))
            .collect();
        list.sort_by(|a, b| (a.created_at, &a.id).cmp(&(b.created_at, &b.id)));
        Ok(list)
    }

    /// Returns false if there is no such token.
    pub async fn revoke(self, id: String) -> Result<bool> {
        let tokens = self.tokens.ok_or(DatastoreError::NoAdminToken)?;
        if self.engine.is_copy() {
            return Err(DatastoreError::Follower);
        }
        run_to_end(async move {
            let changing = tokens.changing.lock().await;
            let grant = tokens.grants.read().unwrap().get(&id).cloned();
            let Some(grant) = grant else {
                return Ok(false);
            };
            tokens
                .update(&changing, |grants| {
                    grants.remove(&id);
                })
                .await?;
            // A request with this token may be waiting for `changing` to delete a branch.
            drop(changing);
            let _ = grant.in_use.write().await;
            info!("Revoked token {}", id);
            Ok(true)
        })
        .await
    }
}

/// All tokens, each time they change. They hold no secrets, only hashes of random ones.
pub(crate) struct TokenFeed {
    tokens: Option<Arc<Tokens>>,
    changed: Option<watch::Receiver<()>>,
}

impl TokenFeed {
    /// The tokens, if they have changed since the last call. The first one returns them, too.
    pub fn changed(&mut self) -> Result<Option<Vec<u8>>> {
        let (Some(tokens), Some(changed)) = (&self.tokens, &mut self.changed) else {
            return Ok(None);
        };
        if !changed.has_changed().unwrap_or(false) {
            return Ok(None);
        }
        changed.mark_unchanged();
        let grants = tokens.grants.read().unwrap();
        Ok(Some(serde_json::to_vec(&*grants)?))
    }

    /// Ends once `changed` has something.
    pub async fn wait(&self) {
        if let Some(mut changed) = self.changed.clone() {
            if changed.changed().await.is_ok() {
                return;
            }
        }
        std::future::pending().await
    }
}

/// Keeps going if the client disconnects, which stops a handler wherever it is waiting.
async fn run_to_end<T: Send + 'static>(
    work: impl Future<Output = Result<T>> + Send + 'static,
) -> Result<T> {
    tokio::spawn(work).await?
}

/// The time that is this many seconds from now, in seconds since 1970.
pub(crate) fn expiry(seconds: u64) -> Result<u64> {
    let at = now().checked_add(seconds);
    // Clients get it as a signed number.
    at.filter(|at| seconds > 0 && i64::try_from(*at).is_ok())
        .ok_or(DatastoreError::Lifetime)
}

fn now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |time| time.as_secs())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::pin::Pin;
    use std::time::Duration;
    use tokio::time::timeout;

    /// Only reached if something hangs, so it can be far longer than a slow disk needs.
    const LONG: Duration = Duration::from_secs(60);

    fn named(name: &str) -> BranchName {
        name.parse().unwrap()
    }

    fn caller(engine: &LsmEngine, access: &AccessControl, token: &str) -> Caller {
        Caller {
            token: Some(token.to_string()),
            access: access.clone(),
            engine: engine.clone(),
        }
    }

    /// Polls `work` until `agent` is refused, however long it takes to save that. Then checks that
    /// `work` keeps waiting, for a request that was allowed before.
    async fn refuse_and_wait<T>(mut work: Pin<&mut impl Future<Output = T>>, agent: &Caller) {
        let refused = async {
            while agent.branch(&named("try"), Access::Write).is_ok() {
                let waited = timeout(Duration::from_millis(10), &mut work).await;
                assert!(waited.is_err(), "didn't wait for the request");
            }
        };
        timeout(LONG, refused).await.expect("never refused");
        let waited = timeout(Duration::from_millis(100), &mut work).await;
        assert!(waited.is_err(), "didn't wait for the request");
    }

    /// A request that was allowed just before still belongs to the old branch, so a new one with
    /// the same name can't be made until it is done.
    #[actix_web::test]
    async fn taking_a_token_away_waits_for_requests_that_use_it() {
        const ADMIN: &str = "an-admin-token-for-tests";
        let dir = tempfile::tempdir().unwrap();
        let engine = LsmEngine::open(dir.path()).unwrap();
        let access = AccessControl::open(dir.path(), Some(ADMIN)).unwrap();
        let admin = caller(&engine, &access, ADMIN);
        let try_name = named("try");
        engine.main().create_branch(named("try")).await.unwrap();
        let new = |branch: &str| NewToken {
            branch: branch.to_string(),
            access: Access::Write,
            expires_in: None,
        };
        let make = |branch: &str| admin.tokens().unwrap().create(new(branch));

        let (token, info) = make("try").await.unwrap();
        let agent = caller(&engine, &access, &token);
        let allowed = agent.branch(&try_name, Access::Write).unwrap();
        let mut revoke = Box::pin(admin.tokens().unwrap().revoke(info.id));
        refuse_and_wait(revoke.as_mut(), &agent).await;
        drop(allowed);
        assert!(revoke.await.unwrap());

        let (token, _) = make("try").await.unwrap();
        let agent = caller(&engine, &access, &token);
        let allowed = agent.branch(&try_name, Access::Write).unwrap();
        let mut delete = Box::pin(admin.delete_branch(&try_name));
        refuse_and_wait(delete.as_mut(), &agent).await;
        allowed
            .put("a".parse().unwrap(), "old".into())
            .await
            .unwrap();
        drop(allowed);
        delete.await.unwrap().unwrap();
        assert!(engine
            .branches()
            .iter()
            .all(|branch| branch.name != try_name));

        // The same for a branch that has expired. Others and their tokens stay.
        let main = engine.main();
        main.create_branch_until(named("try"), Some(10))
            .await
            .unwrap();
        main.create_branch_until(named("later"), Some(11))
            .await
            .unwrap();
        let (token, _) = make("try").await.unwrap();
        let (later, _) = make("later").await.unwrap();
        let agent = caller(&engine, &access, &token);
        access.drop_expired(&engine, 9).await.unwrap();
        let allowed = agent.branch(&try_name, Access::Write).unwrap();
        let mut drop_expired = Box::pin(access.drop_expired(&engine, 10));
        refuse_and_wait(drop_expired.as_mut(), &agent).await;
        // Too late to give it more time, because its tokens are gone.
        let mut expire = Box::pin(admin.expire_branch(&try_name, None));
        let waited = timeout(Duration::from_millis(100), &mut expire).await;
        assert!(waited.is_err(), "didn't wait");
        drop(allowed);
        drop_expired.await.unwrap();
        let expired = expire.await.unwrap();
        assert!(matches!(expired, Err(DatastoreError::NoBranch(_))));
        let names: Vec<_> = engine.branches().into_iter().map(|b| b.name).collect();
        assert_eq!(names, [named("later"), BranchName::main()]);
        assert!(caller(&engine, &access, &later).is_valid());
        // More at once than are dropped in one go.
        let many = (0..1100).map(|i| main.create_branch_until(named(&format!("b{i}")), Some(5)));
        join_all(many).await;
        access.drop_expired(&engine, 10).await.unwrap();
        assert_eq!(engine.branches().len(), 2);

        // A token for every branch can be revoked while it is deleting one.
        for _ in 0..20 {
            engine.main().create_branch(named("try")).await.unwrap();
            make("try").await.unwrap();
            let (token, info) = make("*").await.unwrap();
            let agent = caller(&engine, &access, &token);
            let both = async {
                let revoke = admin.tokens().unwrap().revoke(info.id);
                tokio::join!(agent.delete_branch(&try_name), revoke)
            };
            let (deleted, revoked) = timeout(LONG, both)
                .await
                .expect("revoking and deleting wait for each other");
            deleted.unwrap().unwrap();
            assert!(revoked.unwrap());
        }
    }
}
