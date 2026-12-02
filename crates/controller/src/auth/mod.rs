//! Authentication terminates at the Flight SQL frontend. Sessions and passwords
//! never enter query plans, scheduling messages, or the write journal.
pub(crate) mod accounts;
mod administration;
mod identity;
mod middleware;
pub(crate) mod password;

#[cfg(test)]
mod tests;

use std::{
    collections::HashMap,
    path::Path,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use base64::{
    engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD},
    Engine,
};
use ring::rand::{SecureRandom, SystemRandom};
use sha2::{Digest, Sha256};
use tonic::{
    metadata::{Ascii, MetadataMap, MetadataValue},
    Request, Status,
};
use zeroize::Zeroizing;

use crate::warehouse::{ScopedWarehouses, WarehouseBinding, WarehouseReader};

pub(crate) use accounts::AccountStamp;
use accounts::Accounts;
pub(crate) use administration::UserChange;
pub use identity::IdentityProvider;
pub(crate) use middleware::AuthLayer;
pub(crate) use password::valid_username;
pub use password::MAX_PASSWORD;

pub(crate) struct SessionLimits {
    pub(crate) ttl: Duration,
    pub(crate) max_sessions: usize,
    pub(crate) max_password_checks: usize,
}

#[derive(Clone, Default)]
pub(crate) struct Caller {
    pub(crate) principal: Option<Arc<str>>,
    pub(crate) session: Option<[u8; 32]>,
    pub(crate) warehouse: Option<WarehouseReader>,
    pub(crate) catalog_free: Option<uuid::Uuid>,
}

impl Caller {
    pub(crate) fn reject_catalog_free(&self) -> Result<(), Status> {
        if self.catalog_free.is_some() {
            return Err(crate::catalog_free::denied());
        }
        Ok(())
    }

    pub(crate) fn of<T>(request: &Request<T>) -> Self {
        request
            .extensions()
            .get::<Self>()
            .cloned()
            .unwrap_or_default()
    }
}

#[derive(Clone)]
struct Session {
    principal: Arc<str>,
    account: Option<AccountStamp>,
    scope: SessionScope,
    expires: Instant,
}

#[derive(Clone)]
enum SessionScope {
    Fixed,
    Warehouse(WarehouseBinding),
    CatalogFree(uuid::Uuid),
}

enum Users {
    File(HashMap<String, Arc<password::Verifier>>),
    Managed(Accounts, Option<Arc<dyn IdentityProvider>>),
    ScopedIdentity {
        provider: Arc<dyn IdentityProvider>,
        catalog_free: Option<Arc<dyn crate::CatalogFreeSql>>,
    },
}

pub(crate) struct Auth {
    users: Users,
    dummy: password::Verifier,
    warehouses: Option<ScopedWarehouses>,
    sessions: Mutex<HashMap<[u8; 32], Session>>,
    password_checks: Arc<tokio::sync::Semaphore>,
    limits: SessionLimits,
}

impl Auth {
    pub(crate) fn load(path: &Path, limits: SessionLimits) -> anyhow::Result<Arc<Self>> {
        Self::load_file(path, limits, None)
    }

    pub(crate) fn load_scoped(
        path: &Path,
        limits: SessionLimits,
        warehouses: ScopedWarehouses,
    ) -> anyhow::Result<Arc<Self>> {
        Self::load_file(path, limits, Some(warehouses))
    }

    fn load_file(
        path: &Path,
        limits: SessionLimits,
        warehouses: Option<ScopedWarehouses>,
    ) -> anyhow::Result<Arc<Self>> {
        let users = password::load(path)?
            .into_iter()
            .map(|(name, secret)| (name, Arc::new(secret)))
            .collect();
        Self::configured(Users::File(users), limits, warehouses)
    }

    pub(crate) fn scoped_with_identity(
        limits: SessionLimits,
        provider: Arc<dyn IdentityProvider>,
        warehouses: ScopedWarehouses,
        catalog_free: Option<Arc<dyn crate::CatalogFreeSql>>,
    ) -> anyhow::Result<Arc<Self>> {
        Self::configured(
            Users::ScopedIdentity {
                provider,
                catalog_free,
            },
            limits,
            Some(warehouses),
        )
    }

    pub(crate) async fn managed(
        database: &str,
        limits: SessionLimits,
    ) -> anyhow::Result<Arc<Self>> {
        Self::new(
            Users::Managed(Accounts::open(database).await?, None),
            limits,
        )
    }

    pub(crate) async fn managed_with_identity(
        database: &str,
        limits: SessionLimits,
        identity: Arc<dyn IdentityProvider>,
    ) -> anyhow::Result<Arc<Self>> {
        Self::new(
            Users::Managed(Accounts::open(database).await?, Some(identity)),
            limits,
        )
    }

    fn new(users: Users, limits: SessionLimits) -> anyhow::Result<Arc<Self>> {
        Self::configured(users, limits, None)
    }

    fn configured(
        users: Users,
        limits: SessionLimits,
        warehouses: Option<ScopedWarehouses>,
    ) -> anyhow::Result<Arc<Self>> {
        Ok(Arc::new(Self {
            users,
            dummy: password::Verifier::derive(b"not a user credential")?,
            warehouses,
            sessions: Default::default(),
            password_checks: Arc::new(tokio::sync::Semaphore::new(limits.max_password_checks)),
            limits,
        }))
    }

    pub(crate) async fn login(
        self: &Arc<Self>,
        metadata: &MetadataMap,
    ) -> Result<MetadataValue<Ascii>, Status> {
        let encoded = authorization(metadata)?
            .strip_prefix("Basic ")
            .ok_or_else(invalid)?;
        if encoded.len() > 1500 {
            return Err(invalid());
        }
        // Arrow Go (and therefore ADBC) uses unpadded Base64 for Basic auth.
        let credentials = Zeroizing::new(
            STANDARD
                .decode(encoded)
                .or_else(|_| base64::engine::general_purpose::STANDARD_NO_PAD.decode(encoded))
                .map_err(|_| invalid())?,
        );
        let name_end = credentials
            .iter()
            .position(|&b| b == b':')
            .ok_or_else(invalid)?;
        let (name, password) = (&credentials[..name_end], &credentials[name_end + 1..]);
        if !(1..=64).contains(&name.len())
            || !(1..=password::MAX_PASSWORD).contains(&password.len())
            || std::str::from_utf8(password).is_err()
        {
            return Err(invalid());
        }
        let username = std::str::from_utf8(name).map_err(|_| invalid())?.to_owned();
        let permit = self
            .password_checks
            .clone()
            .try_acquire_owned()
            .map_err(|_| {
                Status::resource_exhausted("Too many concurrent login attempts; retry later")
            })?;
        let (account, verifier) = match &self.users {
            Users::ScopedIdentity { provider, .. } => {
                let id = verify_identity(provider.as_ref(), &username, password).await?;
                drop(credentials);
                let principal = identity_principal(id);
                let scope = if crate::catalog_free::requested(metadata)? {
                    if !crate::catalog_free::authorized(self.catalog_free_handler()?, id).await? {
                        return Err(crate::catalog_free::denied());
                    }
                    SessionScope::CatalogFree(id)
                } else {
                    let warehouses = self.warehouses.as_ref().ok_or_else(provider_unavailable)?;
                    SessionScope::Warehouse(
                        warehouses
                            .select(metadata, principal.clone(), Some(id))
                            .await?,
                    )
                };
                drop(permit);
                return self.finish_login(principal, None, scope).await;
            }
            Users::Managed(users, Some(identity)) => {
                let id = verify_identity(identity.as_ref(), &username, password).await?;
                drop(credentials);
                let account = users.enabled_stamp(id).await?.ok_or_else(invalid)?;
                return self
                    .finish_login(
                        identity_principal(account.id),
                        Some(account),
                        SessionScope::Fixed,
                    )
                    .await;
            }
            Users::File(users) => (None, users.get(&username).cloned()),
            Users::Managed(users, None) => match users.credentials(&username).await? {
                Some((account, verifier)) => (Some(account), Some(Arc::new(verifier))),
                None => (None, None),
            },
        };
        let auth = self.clone();
        let (valid, permit) = tokio::task::spawn_blocking(move || {
            let valid = verifier
                .as_deref()
                .unwrap_or(&auth.dummy)
                .verify(&credentials[name_end + 1..])
                && verifier.is_some();
            (valid, permit)
        })
        .await
        .map_err(|_| Status::internal("Login verification failed"))?;
        if !valid {
            return Err(invalid());
        }
        let principal =
            account.map_or_else(|| username.into(), |account| identity_principal(account.id));
        // Keep the login concurrency permit during optional catalog selection.
        let scope = match &self.warehouses {
            Some(warehouses) => {
                if crate::catalog_free::requested(metadata)? {
                    return Err(crate::catalog_free::denied());
                }
                SessionScope::Warehouse(warehouses.select(metadata, principal.clone(), None).await?)
            }
            None => SessionScope::Fixed,
        };
        drop(permit);
        self.finish_login(principal, account, scope).await
    }

    async fn finish_login(
        &self,
        principal: Arc<str>,
        account: Option<AccountStamp>,
        scope: SessionScope,
    ) -> Result<MetadataValue<Ascii>, Status> {
        self.reclaim_revoked_at_capacity().await?;
        if !self.is_current(account).await? {
            return Err(invalid());
        }
        let mut random = Zeroizing::new([0; 32]);
        SystemRandom::new()
            .fill(random.as_mut())
            .map_err(|_| Status::internal("Cannot create login session"))?;
        let token = Zeroizing::new(URL_SAFE_NO_PAD.encode(random.as_ref()));
        let mut header: MetadataValue<Ascii> = format!("Bearer {}", token.as_str())
            .parse()
            .map_err(|_| Status::internal("Cannot encode login session"))?;
        header.set_sensitive(true);
        let mut sessions = self
            .sessions
            .lock()
            .map_err(|_| Status::internal("Session registry unavailable"))?;
        let now = Instant::now();
        sessions.retain(|_, session| session.expires > now);
        if sessions.len() >= self.limits.max_sessions {
            return Err(Status::resource_exhausted(
                "Too many active login sessions; close unused connections or wait for them to expire",
            ));
        }
        let id = Sha256::digest(token.as_bytes()).into();
        match sessions.entry(id) {
            std::collections::hash_map::Entry::Vacant(entry) => entry.insert(Session {
                principal,
                account,
                scope,
                expires: now + self.limits.ttl,
            }),
            std::collections::hash_map::Entry::Occupied(_) => {
                return Err(Status::internal("Cannot create unique login session"));
            }
        };
        Ok(header)
    }

    pub(crate) fn close(&self, id: &[u8; 32]) -> Result<(), Status> {
        self.sessions
            .lock()
            .map_err(|_| Status::internal("Session registry unavailable"))?
            .remove(id);
        Ok(())
    }

    // Used under the handle lock. CloseSession revokes first, releases the
    // session lock, then purges handles, so a late planner cannot recreate them.
    pub(crate) fn with_live_sessions<T>(
        &self,
        f: impl FnOnce(&dyn Fn(&[u8; 32]) -> bool) -> Result<T, Status>,
    ) -> Result<T, Status> {
        let sessions = self
            .sessions
            .lock()
            .map_err(|_| Status::internal("Session registry unavailable"))?;
        let now = Instant::now();
        f(&|id| {
            sessions
                .get(id)
                .is_some_and(|session| session.expires > now)
        })
    }

    async fn is_current(&self, account: Option<AccountStamp>) -> Result<bool, Status> {
        match (&self.users, account) {
            (Users::File(_) | Users::ScopedIdentity { .. }, None) => Ok(true),
            (Users::Managed(users, _), Some(account)) => users.is_current(account).await,
            _ => Ok(false),
        }
    }

    async fn reclaim_revoked_at_capacity(&self) -> Result<(), Status> {
        let Users::Managed(users, _) = &self.users else {
            return Ok(());
        };
        let candidates = {
            let mut sessions = self.sessions.lock().map_err(registry_unavailable)?;
            let now = Instant::now();
            sessions.retain(|_, session| session.expires > now);
            if sessions.len() < self.limits.max_sessions {
                return Ok(());
            }
            sessions
                .iter()
                .filter_map(|(id, session)| session.account.map(|account| (*id, account)))
                .collect::<Vec<_>>()
        };
        let ids = candidates
            .iter()
            .map(|(_, account)| account.id)
            .collect::<Vec<_>>();
        let revisions = users.active_revisions(&ids).await?;
        let mut sessions = self.sessions.lock().map_err(registry_unavailable)?;
        for (id, account) in candidates {
            if revisions.get(&account.id) != Some(&account.revision) {
                sessions.remove(&id);
            }
        }
        Ok(())
    }

    async fn authenticate(&self, token: &str) -> Result<Caller, Status> {
        if token.len() != 43 {
            return Err(invalid());
        }
        let id: [u8; 32] = Sha256::digest(token.as_bytes()).into();
        self.recheck_session(id).await
    }

    pub(crate) async fn recheck_session(&self, id: [u8; 32]) -> Result<Caller, Status> {
        let before = self.live_session(&id)?;
        if !self.is_current(before.account).await? {
            self.close(&id)?;
            return Err(expired());
        }
        let (warehouse, catalog_free) = match &before.scope {
            SessionScope::Fixed => (None, None),
            SessionScope::Warehouse(binding) => {
                let warehouses = self.warehouses.as_ref().ok_or_else(expired)?;
                let Some(reader) = warehouses.recheck(before.principal, binding).await? else {
                    self.close(&id)?;
                    return Err(Status::permission_denied("Warehouse access denied"));
                };
                (Some(reader), None)
            }
            SessionScope::CatalogFree(principal) => {
                if !crate::catalog_free::authorized(self.catalog_free_handler()?, *principal)
                    .await?
                {
                    self.close(&id)?;
                    return Err(crate::catalog_free::denied());
                }
                (None, Some(*principal))
            }
        };
        // Logout, revocation, or expiration may have happened during an async check.
        let session = self.live_session(&id)?;
        Ok(Caller {
            principal: Some(session.principal),
            session: Some(id),
            warehouse,
            catalog_free,
        })
    }

    pub(crate) fn catalog_free_handler(&self) -> Result<&dyn crate::CatalogFreeSql, Status> {
        match &self.users {
            Users::ScopedIdentity {
                catalog_free: Some(handler),
                ..
            } => Ok(handler.as_ref()),
            _ => Err(crate::catalog_free::denied()),
        }
    }

    fn live_session(&self, id: &[u8; 32]) -> Result<Session, Status> {
        self.sessions
            .lock()
            .map_err(registry_unavailable)?
            .get(id)
            .filter(|session| session.expires > Instant::now())
            .cloned()
            .ok_or_else(expired)
    }
}

async fn verify_identity(
    identity: &dyn IdentityProvider,
    username: &str,
    password: &[u8],
) -> Result<uuid::Uuid, Status> {
    let credential = std::str::from_utf8(password).map_err(|_| invalid())?;
    tokio::time::timeout(
        Duration::from_secs(5),
        identity.authenticate(username, credential),
    )
    .await
    .map_err(|_| provider_unavailable())?
    .map_err(|_| provider_unavailable())?
    .ok_or_else(invalid)
}

fn identity_principal(id: uuid::Uuid) -> Arc<str> {
    // A colon is not legal in a legacy file username.
    format!("account:{id}").into()
}

fn provider_unavailable() -> Status {
    Status::unavailable("Identity provider unavailable")
}

fn authorization(headers: &MetadataMap) -> Result<&str, Status> {
    let all = headers.get_all("authorization");
    let mut values = all.iter();
    let value = values
        .next()
        .and_then(|value| value.to_str().ok())
        .ok_or_else(invalid)?;
    if values.next().is_some() {
        return Err(invalid());
    }
    Ok(value)
}

fn registry_unavailable<T>(_: std::sync::PoisonError<T>) -> Status {
    Status::internal("Session registry unavailable")
}

fn expired() -> Status {
    Status::unauthenticated("Flight SQL session is invalid or expired; reconnect")
}

fn invalid() -> Status {
    Status::unauthenticated("Invalid or missing Flight SQL credentials")
}
