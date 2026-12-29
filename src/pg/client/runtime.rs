//! Tokio runtime and pool-registry helpers for the database layer.

use super::{
    DbError, DbResult, PgClient,
    connect::{
        PoolKey, PreparedConnectionTarget, classify_connect_error, connect_timeout,
        current_server_version_num, prepare_connection_target, retries_with_tls_fallback,
        tls_fallback_detail,
    },
};
use anyhow::{Context, Result};
use sqlx::{
    PgPool,
    postgres::{PgConnectOptions, PgPoolOptions},
};
use std::{
    collections::HashMap,
    future::Future,
    sync::{Arc, Mutex, mpsc},
    time::{Duration, Instant},
};
use tokio::runtime::{Builder, Handle, Runtime};

const PRIMARY_POOL_MAX_CONNECTIONS: u32 = 3;
const DATABASE_POOL_MAX_CONNECTIONS: u32 = 1;
const IDLE_POOL_TTL: Duration = Duration::from_mins(2);
const POOL_IDLE_TIMEOUT: Duration = Duration::from_mins(1);
const POOL_MAX_LIFETIME: Duration = Duration::from_mins(30);

/// Cloneable access to the database runtime and its shared client registry.
#[derive(Clone)]
pub(crate) struct DbExecutor {
    handle: Handle,
    registry: PoolRegistry,
}

/// Owns the worker runtime for the lifetime of the TUI.
pub(crate) struct DbRuntime {
    _runtime: Runtime,
    executor: DbExecutor,
}

/// Caches clients by connection identity across refreshes and detail requests.
#[derive(Clone, Default)]
struct PoolRegistry {
    entries: Arc<Mutex<HashMap<PoolKey, PoolEntry>>>,
}

#[derive(Clone)]
struct PoolEntry {
    client: PgClient,
    database_specific: bool,
    last_used: Instant,
}

impl DbRuntime {
    /// Build the dedicated async runtime used for all database work.
    pub(crate) fn new() -> Result<Self> {
        let runtime = Builder::new_multi_thread()
            .worker_threads(2)
            .thread_name("pgmon-db")
            .enable_all()
            .build()
            .context("Failed to initialize pgmon's database runtime")?;
        let handle = runtime.handle().clone();

        Ok(Self {
            _runtime: runtime,
            executor: DbExecutor {
                handle,
                registry: PoolRegistry::default(),
            },
        })
    }

    /// Share the handle and registry with a request worker.
    pub(crate) fn executor(&self) -> DbExecutor {
        self.executor.clone()
    }

    #[cfg(test)]
    #[allow(clippy::used_underscore_binding)]
    /// Run a database future to completion on the calling thread.
    pub(crate) fn block_on<T>(&self, future: impl Future<Output = T>) -> T {
        self._runtime.block_on(future)
    }
}

impl DbExecutor {
    /// Run a synchronous request off the UI thread and send its result if still needed.
    pub(crate) fn spawn_request<T>(
        &self,
        tx: mpsc::Sender<DbResult<T>>,
        request: impl FnOnce() -> DbResult<T> + Send + 'static,
    ) where
        T: Send + 'static,
    {
        let registry = self.registry.clone();
        std::thread::spawn(move || {
            let result = request();
            registry.evict_idle_database_pools();
            let _ = tx.send(result);
        });
    }

    /// Run a database future to completion on the calling thread.
    pub(crate) fn block_on<T>(&self, future: impl Future<Output = T>) -> T {
        self.handle.block_on(future)
    }

    /// Get the client for the database selected by the DSN.
    pub(crate) async fn client(self, dsn: &str, connect_timeout_ms: u64) -> DbResult<PgClient> {
        self.registry
            .get_or_create(dsn, connect_timeout_ms, None)
            .await
    }

    /// Override the database for a drill-down, keeping the DSN default for an empty name.
    pub(crate) async fn client_for_database(
        self,
        dsn: &str,
        connect_timeout_ms: u64,
        database: &str,
    ) -> DbResult<PgClient> {
        if database.is_empty() {
            return self.client(dsn, connect_timeout_ms).await;
        }

        self.registry
            .get_or_create(dsn, connect_timeout_ms, Some(database))
            .await
    }

    #[cfg(test)]
    pub(crate) fn pool_count(&self) -> usize {
        self.registry.pool_count()
    }
}

impl PoolRegistry {
    async fn get_or_create(
        &self,
        dsn: &str,
        connect_timeout_ms: u64,
        database_override: Option<&str>,
    ) -> DbResult<PgClient> {
        self.evict_idle_database_pools();

        let database_specific = database_override.is_some_and(|database| !database.is_empty());
        let target = prepare_connection_target(dsn, database_override)?;

        if let Some(client) = self.lookup(&target.key) {
            return Ok(client);
        }

        let pool = connect_pool(&target, connect_timeout_ms, database_specific).await?;
        let server_version_num = current_server_version_num(&pool, connect_timeout_ms).await?;
        let client = PgClient::from_pool(pool, server_version_num);

        Ok(self.insert_or_get(target.key, &client, database_specific))
    }

    fn lookup(&self, key: &PoolKey) -> Option<PgClient> {
        let mut entries = self.entries();
        let entry = entries.get_mut(key)?;
        entry.last_used = Instant::now();
        Some(entry.client.clone())
    }

    /// Reuse a concurrent winner since the registry lock is released while connecting.
    fn insert_or_get(&self, key: PoolKey, client: &PgClient, database_specific: bool) -> PgClient {
        let mut entries = self.entries();
        let entry = entries.entry(key).or_insert_with(|| PoolEntry {
            client: client.clone(),
            database_specific,
            last_used: Instant::now(),
        });
        entry.last_used = Instant::now();
        entry.client.clone()
    }

    fn evict_idle_database_pools(&self) {
        let now = Instant::now();
        let mut entries = self.entries();
        entries.retain(|_, entry| {
            !entry.database_specific
                || now.saturating_duration_since(entry.last_used) <= IDLE_POOL_TTL
        });
    }

    fn entries(&self) -> std::sync::MutexGuard<'_, HashMap<PoolKey, PoolEntry>> {
        match self.entries.lock() {
            Ok(guard) => guard,
            Err(poisoned) => poisoned.into_inner(),
        }
    }

    #[cfg(test)]
    fn pool_count(&self) -> usize {
        self.entries().len()
    }
}

/// Open the pool for `target`, retrying once with the other TLS choice where
/// libpq would.
///
/// Only the first attempt's failure can trigger the retry, and a timeout never
/// does. When the retry also fails or times out, its outcome is reported with
/// the first error appended.
async fn connect_pool(
    target: &PreparedConnectionTarget,
    connect_timeout_ms: u64,
    database_specific: bool,
) -> DbResult<PgPool> {
    let first_error = match open_pool(
        target.options.clone(),
        connect_timeout_ms,
        database_specific,
    )
    .await?
    {
        Ok(pool) => return Ok(pool),
        Err(error) => error,
    };

    let Some(fallback) = target
        .tls_fallback
        .as_ref()
        .filter(|fallback| retries_with_tls_fallback(fallback.mode, &first_error))
    else {
        return Err(classify_connect_error(&target.target_summary, first_error));
    };

    let detail = tls_fallback_detail(fallback.mode, fallback.options.get_ssl_mode(), &first_error);
    match open_pool(
        fallback.options.clone(),
        connect_timeout_ms,
        database_specific,
    )
    .await
    {
        Ok(Ok(pool)) => Ok(pool),
        Ok(Err(retry_error)) => {
            Err(classify_connect_error(&target.target_summary, retry_error).with_detail(&detail))
        }
        // The first attempt already failed for a concrete reason, so report it
        // rather than a bare timeout, which the TUI treats as a slow refresh.
        Err(_) => Err(DbError::transient(format!(
            "Failed to connect to Postgres using {}: the retry timed out ({detail})",
            target.target_summary
        ))),
    }
}

/// One pool connection attempt, keeping sqlx's error for [`connect_pool`].
async fn open_pool(
    options: PgConnectOptions,
    connect_timeout_ms: u64,
    database_specific: bool,
) -> DbResult<Result<PgPool, sqlx::Error>> {
    tokio::time::timeout(
        connect_timeout(connect_timeout_ms),
        pool_options(connect_timeout_ms, database_specific).connect_with(options),
    )
    .await
    .map_err(|_| DbError::Timeout)
}

fn pool_options(connect_timeout_ms: u64, database_specific: bool) -> PgPoolOptions {
    let max_connections = if database_specific {
        DATABASE_POOL_MAX_CONNECTIONS
    } else {
        PRIMARY_POOL_MAX_CONNECTIONS
    };
    let min_connections = u32::from(!database_specific);

    PgPoolOptions::new()
        .min_connections(min_connections)
        .max_connections(max_connections)
        .acquire_timeout(connect_timeout(connect_timeout_ms))
        .idle_timeout(POOL_IDLE_TIMEOUT)
        .max_lifetime(POOL_MAX_LIFETIME)
}

#[cfg(test)]
#[allow(clippy::panic)]
mod tests;
