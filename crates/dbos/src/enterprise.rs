//! The seam the closed-source enterprise crate plugs into.
//!
//! `dbos` can't depend on that crate: it would be a cycle, and closed-licence code in an MIT
//! crate. The application registers it on [`Config::enterprise`](crate::Config::enterprise)
//! instead. Registration is explicit rather than link-time (`inventory`, `linkme`), which LTO can
//! drop silently.
//!
//! The contract is [`__enterprise`](crate::__enterprise), with no semver promise: the enterprise
//! crate pins `dbos = "=0.7.N"`.

use std::sync::Arc;
use std::time::{Duration, SystemTime};

use crate::alert::AlertHandler;
use crate::background_jobs::BackgroundLease;
use crate::config::Config;
use crate::db_connection::DbConnection;
use crate::external_storage::{
    ExternalStorage, ExternalStorageOptions, ExternalStore, ExternalStores,
};
use crate::identity::ConductorTarget;
use crate::registry::RegistrySnapshot;
use crate::remote::{ConductorClient, ConductorClientOptions};
use crate::sysdb::SystemDatabase;
use crate::sysdb::migrations::{Dialect, quote_identifier};
use crate::sysdb::postgres::PostgresSystemDatabase;
use crate::sysdb::retry::BackoffSettings;
use crate::sysdb::types::{Timestamp, WorkflowOwner};
use crate::{Error, QualifiedWorkflowName, Result};

/// The enterprise crate's name, for the launch error.
const ENTERPRISE_CRATE: &str = "dbos-enterprise";

/// An enterprise crate, registered on [`Config::enterprise`](crate::Config::enterprise).
///
/// The enterprise crate builds this; an application only passes it along:
///
/// ```ignore
/// let config = dbos::Config {
///     enterprise: Some(dbos_enterprise::enterprise()),
///     ..dbos::Config::from_env("my-app")
/// };
/// ```
///
/// Equal only to its own clones.
#[derive(Clone)]
pub struct Enterprise(Arc<dyn EnterpriseProvider>);

impl Enterprise {
    /// Called by the enterprise crate, not by applications.
    #[doc(hidden)]
    pub fn new(provider: impl EnterpriseProvider) -> Self {
        Self(Arc::new(provider))
    }

    /// What the registered crate provides.
    pub(crate) fn provider(&self) -> &dyn EnterpriseProvider {
        &*self.0
    }
}

impl PartialEq for Enterprise {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }
}

impl Eq for Enterprise {}

impl std::fmt::Debug for Enterprise {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Enterprise").finish_non_exhaustive()
    }
}

/// What an enterprise crate provides, one factory per feature, and the transport of the
/// entitlement check.
#[async_trait::async_trait]
pub trait EnterpriseProvider: Send + Sync + 'static {
    /// Builds the Conductor client without connecting or spawning, which is
    /// [`ConductorConnection::start`]'s job. Called during launch, after the system database is
    /// migrated, if Conductor is configured. An error fails the launch. The default has no
    /// connection, and refuses.
    fn conductor(
        &self,
        engine: EnterpriseEngine,
        options: ConductorOptions,
    ) -> Result<Box<dyn ConductorConnection>> {
        let _ = (engine, options);
        Err(Error::Config(format!(
            "this {ENTERPRISE_CRATE} crate has no Conductor connection"
        )))
    }

    /// How many connections of the executor's pool this crate may hold at once for longer than a
    /// transaction. Called during launch, before the system database is connected, if Conductor is
    /// configured: a pool that leaves the rest of the executor none beside them fails the launch.
    /// The default keeps none.
    fn kept_connections(&self) -> u32 {
        0
    }

    /// Builds the connection a [`Client`](crate::Client) created with a Conductor key makes its
    /// requests on, without waiting for it to open. The default has none.
    fn conductor_client(
        &self,
        options: ConductorClientOptions,
    ) -> Result<Box<dyn ConductorClient>> {
        let _ = options;
        Err(Error::Config(format!(
            "this {ENTERPRISE_CRATE} crate has no Conductor client"
        )))
    }

    /// Sends the entitlement check's one request: a `GET` of [`url`](EntitlementRequest::url)
    /// carrying exactly [`headers`](EntitlementRequest::headers), and returns Conductor's answer,
    /// whatever its status. Called during launch, before the system database is connected, when
    /// the configuration turns on an enterprise feature.
    ///
    /// - **One deadline** of [`timeout`](EntitlementRequest::timeout) bounds the whole exchange,
    ///   connecting and the body included. Past it the exchange is dropped and fails
    ///   [`InFlight`](EntitlementFailure::InFlight) with the reason `no answer within <ms> ms`.
    /// - **Never follows a redirect**: that would carry the key to whatever host it names. A 3xx
    ///   is returned as an answer like any other.
    /// - **Fails [`NotSent`](EntitlementFailure::NotSent)** for a request it refuses before
    ///   sending anything, such as a header value it cannot write. The check never fails open on
    ///   that, so nothing that refuses to send can stand in for an outage.
    /// - **Fails [`InFlight`](EntitlementFailure::InFlight)** for anything after that: a refused
    ///   connection, a TLS failure, the deadline, an answer it cannot read (a malformed status line
    ///   or `Content-Length`). The check counts these as Conductor being unreachable.
    ///
    /// The default sends nothing and fails `NotSent`, so a provider without a transport fails the
    /// check closed.
    async fn request_entitlements(
        &self,
        request: EntitlementRequest,
    ) -> std::result::Result<EntitlementAnswer, EntitlementFailure> {
        let _ = request;
        Err(EntitlementFailure::NotSent)
    }

    /// Builds the external storage of an executor or a client, over the system database
    /// `postgres`. Called during launch, or when a client connects, when external stores are
    /// configured. An error fails the launch or the connect. The default has none.
    fn external_storage(
        &self,
        postgres: PostgresAccess,
        options: ExternalStorageOptions,
    ) -> Result<Arc<dyn ExternalStorage>> {
        let _ = (postgres, options);
        Err(Error::Config(format!(
            "this {ENTERPRISE_CRATE} crate has no external storage"
        )))
    }

    /// Builds the auto-upgrade pass. Called during launch, after the system database is migrated,
    /// when a workflow is enrolled. An error fails the launch. The default has none.
    fn auto_upgrade(
        &self,
        engine: EnterpriseEngine,
        options: AutoUpgradeOptions,
    ) -> Result<Box<dyn AutoUpgradePass>> {
        let _ = (engine, options);
        Err(Error::Config(format!(
            "this {ENTERPRISE_CRATE} crate has no auto upgrade"
        )))
    }

    /// Builds suspend mode's database operations. Called during launch, after the system database
    /// is migrated, when [`Config::suspend_mode`] is on. An error fails the launch. The default has
    /// none.
    fn suspend(&self, engine: EnterpriseEngine) -> Result<Box<dyn SuspendBackend>> {
        let _ = engine;
        Err(Error::Config(format!(
            "this {ENTERPRISE_CRATE} crate has no suspend mode"
        )))
    }
}

/// Suspend mode's database operations.
///
/// Every time here is on the database's clock: the `wake_at` a suspend is given, and the one a
/// re-enqueue compares it with.
///
/// **Suspending** a `PENDING` workflow's row sets:
///
/// - `status` to `SUSPENDED`;
/// - `suspend_key` to the awaited topic, NULL for a sleep, or for a wait on other workflows'
///   results the key [`suspend_result`](SuspendBackend::suspend_result) is given. A send, or a
///   finish of an awaited workflow, wakes the workflow by it;
/// - `delay_until_epoch_ms` to `wake_at`, or NULL for a wait on results, which only a finish ends.
///   A wake sets it to 0;
/// - `owner_xid` to NULL, so nothing the ending execution still writes can land;
/// - `updated_at` to now.
///
/// A suspend by an execution that no longer owns the workflow is refused as any of its writes is,
/// with [`WorkflowConflict`](crate::sysdb::Error::WorkflowConflict) or
/// [`WorkflowCancelled`](crate::sysdb::Error::WorkflowCancelled).
///
/// **Re-enqueueing** a workflow that is due, `SUSPENDED` with a `delay_until_epoch_ms` that has
/// passed, sets:
///
/// - `status` to `ENQUEUED`;
/// - `queue_name` to [`INTERNAL_QUEUE`](crate::sysdb::INTERNAL_QUEUE) if it is NULL;
/// - `suspend_key`, `delay_until_epoch_ms`, `owner_xid` and `started_at_epoch_ms` to NULL;
/// - `recovery_attempts` to 0;
/// - `updated_at` to now.
///
/// Each method retries a lost connection or a conflict itself. A retry of a suspend whose commit
/// was not acknowledged finds the owner already cleared, and answers `WorkflowConflict`, which ends
/// the execution as a suspend does.
#[async_trait::async_trait]
pub trait SuspendBackend: Send + Sync + 'static {
    /// Suspends a workflow until a message on `topic` arrives or `wake_at` passes, returning
    /// whether it did: not where a message on the topic is already waiting. `topic` is as it is
    /// stored, so [`NULL_TOPIC`](crate::sysdb::NULL_TOPIC) for the default one.
    ///
    /// No message may be missed: one sent during the call either is found here or makes the
    /// suspended workflow due.
    async fn suspend_recv(
        &self,
        owner: WorkflowOwner<'_>,
        topic: &str,
        wake_at: Timestamp,
    ) -> std::result::Result<bool, crate::sysdb::Error>;

    /// Suspends a workflow until `wake_at` passes.
    async fn suspend_sleep(
        &self,
        owner: WorkflowOwner<'_>,
        wake_at: Timestamp,
    ) -> std::result::Result<(), crate::sysdb::Error>;

    /// Suspends a workflow until one of `awaited` finishes, returning whether it did: not where one
    /// of them has finished already or does not exist. `awaited` is sorted, has no repeats, and does
    /// not hold the suspending workflow. A finish wakes the workflows listed in its
    /// `result_waiter_ids` that are suspended under `suspend_key`.
    ///
    /// Locks the awaited workflows' rows with a lock a finish's `UPDATE` waits for (`FOR NO KEY
    /// UPDATE` or stronger; `FOR KEY SHARE` is not), before the suspending workflow's own, the
    /// order a finish of one of them takes the two in, and in one order across every call, so that
    /// two waits on overlapping sets take them alike. Then checks that `owner` still owns its
    /// workflow, before answering anything: where it does not, the answer is the refusal any of its
    /// writes gets, [`WorkflowConflict`](crate::sysdb::Error::WorkflowConflict) or
    /// [`WorkflowCancelled`](crate::sysdb::Error::WorkflowCancelled), even where one of them has
    /// finished, so a retry of a suspend whose commit was not acknowledged ends the execution
    /// whatever has finished since. Adds the workflow to each awaited one's `result_waiter_ids`,
    /// unless it is listed already. Where it does not suspend, it writes nothing.
    ///
    /// A finish of several workflows at once may take rows in another order, as a cancellation of
    /// the waiting workflow and its children does, or a finish that wakes a waiter this call also
    /// awaits. The database breaks such a deadlock by failing one side, and its retry settles it.
    ///
    /// Only a terminal status (`SUCCESS`, `ERROR`, `CANCELLED`, `MAX_RECOVERY_ATTEMPTS_EXCEEDED`)
    /// is finished. A status this SDK does not know may still finish, and wake the workflow then.
    ///
    /// No finish may be missed: one during the call either is seen here or wakes the suspended
    /// workflow.
    async fn suspend_result(
        &self,
        owner: WorkflowOwner<'_>,
        awaited: &[&str],
        suspend_key: &str,
    ) -> std::result::Result<bool, crate::sysdb::Error>;

    /// Re-enqueues the suspended workflows that are due, of this application or of none, returning
    /// how many. Run once a pass by the background jobs, so it must not wait for a row another
    /// transaction has locked: that would hold the other jobs up too.
    async fn transition_suspended_workflows(&self)
    -> std::result::Result<u64, crate::sysdb::Error>;
}

/// One auto-upgrade pass, which the executor runs once per interval.
#[async_trait::async_trait]
pub trait AutoUpgradePass: Send + Sync + 'static {
    /// Runs one pass, returning how many workflows it moved.
    async fn run(&self) -> std::result::Result<u64, crate::sysdb::Error>;
}

/// The auto-upgrade settings a launch resolved.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AutoUpgradeOptions {
    /// [`Config::auto_upgrade_grace_period`].
    pub grace_period: Duration,
}

/// The entitlement check's request to Conductor, for
/// [`EnterpriseProvider::request_entitlements`] to send.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EntitlementRequest {
    /// The route to `GET`, an `http://` or `https://` URL without credentials, query or fragment.
    pub url: String,
    /// The request's headers, each to be sent as given.
    pub headers: Vec<RequestHeader>,
    /// How long the whole exchange may take, body included.
    pub timeout: Duration,
}

/// One header of an [`EntitlementRequest`].
#[derive(Clone, PartialEq, Eq)]
pub struct RequestHeader {
    /// The header's name, such as `Authorization`.
    pub name: &'static str,
    /// Its value, which for `Authorization` carries the key.
    pub value: String,
}

impl std::fmt::Debug for RequestHeader {
    /// Hand-written so that the key in `Authorization` is never printed.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let Self { name, value } = self;
        let value: &dyn std::fmt::Debug = if name.eq_ignore_ascii_case("authorization") {
            &"<redacted>"
        } else {
            value
        };
        f.debug_struct("RequestHeader")
            .field("name", name)
            .field("value", value)
            .finish()
    }
}

/// Conductor's answer to an [`EntitlementRequest`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EntitlementAnswer {
    /// The HTTP status.
    pub status: u16,
    /// The `X-DBOS-Error` header, Conductor's machine-readable error code, if the answer has one.
    pub error_code: Option<String>,
    /// The body, decoded as UTF-8, whatever the status.
    pub body: String,
}

/// Why an [`EntitlementRequest`] got no answer.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum EntitlementFailure {
    /// The request was refused before anything was sent. Never an outage, so the check fails
    /// closed even against DBOS's hosted Conductor.
    NotSent,
    /// The exchange failed once under way: Conductor could not be reached, or its answer could not
    /// be read, in time. An outage.
    InFlight {
        /// What went wrong, in words the check quotes in its error or warning. The check masks
        /// the key wherever it appears here.
        reason: String,
    },
}

/// The Conductor client, as launch and shutdown drive it.
///
/// Launch calls [`start`](Self::start) last, once the executor is polling its queues. Shutdown
/// calls [`stop`](Self::stop) after the drain and before the system database closes, and waits
/// at most five seconds.
#[async_trait::async_trait]
pub trait ConductorConnection: Send + 'static {
    /// Starts connecting, on tasks spawned through [`dbos::__rt`](crate::__rt). Reconnecting is
    /// the client's job: an unreachable Conductor doesn't stop the application.
    fn start(&mut self);

    /// Closes the connection and waits for the client's tasks to end.
    async fn stop(&mut self);
}

/// The Conductor settings a launch resolved, for the client to connect with.
#[derive(Clone)]
pub struct ConductorOptions {
    /// The websocket URL, ending in `/conductor/v1alpha1`.
    pub url: String,
    /// The key the client authenticates with.
    pub key: String,
    /// The application name Conductor files this executor under.
    pub app_name: String,
    /// What the executor reports about itself in `executor_info`.
    pub executor_metadata: Option<serde_json::Map<String, serde_json::Value>>,
    /// Whether to send Conductor workflow metadata only, never workflow data.
    pub metadata_only_mode: bool,
}

impl std::fmt::Debug for ConductorOptions {
    /// Hand-written so that the key, and credentials in the URL, are never printed.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let Self {
            url,
            key,
            app_name,
            executor_metadata,
            metadata_only_mode,
        } = self;
        f.debug_struct("ConductorOptions")
            .field("url", &crate::identity::without_credentials(url))
            .field("key", &crate::identity::redacted(Some(key)))
            .field("app_name", app_name)
            .field("executor_metadata", executor_metadata)
            .field("metadata_only_mode", metadata_only_mode)
            .finish()
    }
}

/// The running executor, as every enterprise feature sees it.
///
/// Holds the executor's database connection, not the executor: the executor owns what the
/// enterprise crate builds, so that would be a cycle.
pub struct EnterpriseEngine {
    db_conn: Arc<DbConnection>,
    /// The same database as `db_conn`'s, as a Postgres pool.
    postgres: PostgresAccess,
    /// The workflows this executor was launched with, which a schedule's run is encoded for.
    workflows: RegistrySnapshot,
    auto_upgrade_workflows: Arc<[QualifiedWorkflowName]>, // the registrations auto upgrade covers
    background_lease: Arc<BackgroundLease>,               // set by the background-jobs loop
    executor_id: String,
    app_name: String,
    app_version: String,
    alert_handler: Option<AlertHandler>,
    external_stores: ExternalStores,
}

impl EnterpriseEngine {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        db_conn: &Arc<DbConnection>,
        postgres: PostgresAccess,
        workflows: &RegistrySnapshot,
        auto_upgrade_workflows: &Arc<[QualifiedWorkflowName]>,
        background_lease: &Arc<BackgroundLease>,
        executor_id: &str,
        app_name: &str,
        app_version: &str,
        alert_handler: Option<AlertHandler>,
        external_stores: &ExternalStores,
    ) -> Self {
        Self {
            db_conn: Arc::clone(db_conn),
            postgres,
            workflows: Arc::clone(workflows),
            auto_upgrade_workflows: Arc::clone(auto_upgrade_workflows),
            background_lease: Arc::clone(background_lease),
            executor_id: executor_id.to_owned(),
            app_name: app_name.to_owned(),
            app_version: app_version.to_owned(),
            alert_handler,
            external_stores: external_stores.clone(),
        }
    }

    /// The executor's system database.
    pub fn sysdb(&self) -> &dyn SystemDatabase {
        self.db_conn.sysdb()
    }

    /// The same database as a Postgres pool, for the SQL the [`SystemDatabase`] trait has no
    /// method for. See [`PostgresAccess`] for when to use it, and for the rules that come with it.
    pub fn postgres(&self) -> &PostgresAccess {
        &self.postgres
    }

    /// This executor's id.
    pub fn executor_id(&self) -> &str {
        &self.executor_id
    }

    /// The application name rows are stamped with.
    pub fn app_name(&self) -> &str {
        &self.app_name
    }

    /// The application version this executor runs.
    pub fn app_version(&self) -> &str {
        &self.app_version
    }

    /// The registrations auto upgrade covers, sorted.
    pub fn auto_upgrade_workflows(&self) -> &[QualifiedWorkflowName] {
        &self.auto_upgrade_workflows
    }

    /// Whether this process holds its application version's background-jobs lock.
    pub fn holds_background_jobs_lock(&self) -> bool {
        self.background_lease.held()
    }

    /// This `dbos` crate's version, which Conductor's `executor_info` reports.
    pub fn dbos_version(&self) -> &'static str {
        env!("CARGO_PKG_VERSION")
    }

    /// The external stores the application is configured with, which retention collects from.
    pub fn external_stores(&self) -> &[Arc<dyn ExternalStore>] {
        self.external_stores.as_slice()
    }

    /// The handler the application set with
    /// [`DBOS::set_alert_handler`](crate::DBOS::set_alert_handler), for Conductor's alerts.
    pub fn alert_handler(&self) -> Option<&AlertHandler> {
        self.alert_handler.as_ref()
    }

    /// The serializer this executor is configured with: what decodes a row written under its
    /// name, for a reader that renders stored payloads.
    pub fn serializer(&self) -> &crate::Serializer {
        self.db_conn.serializer()
    }

    /// Re-enqueues the named executors' `PENDING` workflows on every application version,
    /// returning their ids. What Conductor's `recovery` message asks for.
    ///
    /// **Only for executors that are gone.** Each matching workflow loses its owner and goes back
    /// to a queue, so naming a running executor, this one included, hands work it is still running
    /// to another runner. A recovered workflow keeps its application version.
    pub async fn recover(&self, executor_ids: &[&str]) -> Result<Vec<String>> {
        crate::recovery::reenqueue(self.db_conn.sysdb(), executor_ids, None).await
    }

    /// Enqueues a run of the named schedule for every tick strictly between `start` and `end` that
    /// hasn't run, and returns the ids of every tick in that window, those already run included.
    /// What Conductor's `backfill_schedule` message asks for.
    ///
    /// A tick's id is the one the scheduler gives it, so a second backfill of the same window, or
    /// one overlapping the scheduler's own runs, enqueues only what is missing.
    ///
    /// A tick that can't be enqueued doesn't stop the rest: the call goes on through the window,
    /// then fails with the first tick's error, leaving the others enqueued. Asking again fills in
    /// only what is still missing.
    pub async fn backfill_schedule(
        &self,
        name: &str,
        start: SystemTime,
        end: SystemTime,
    ) -> Result<Vec<String>> {
        let handles: Vec<crate::WorkflowHandle<()>> = self
            .db_conn
            .backfill_schedule(name, start, end, Some(&self.workflows))
            .await?;
        Ok(handles
            .iter()
            .map(|handle| handle.workflow_id().to_owned())
            .collect())
    }

    /// Enqueues one run of the named schedule now, under an id of its own, and returns that id.
    /// What Conductor's `trigger_schedule` message asks for.
    pub async fn trigger_schedule(&self, name: &str) -> Result<String> {
        let handle: crate::WorkflowHandle<()> = self
            .db_conn
            .trigger_schedule(name, Some(&self.workflows))
            .await?;
        Ok(handle.workflow_id().to_owned())
    }

    /// Enqueues a workflow whose input a client encoded, as a [`Client`](crate::Client)'s enqueue
    /// inserts it, and returns the id of the workflow now holding the enqueue: its own, or the
    /// holder of its deduplication id under
    /// [`DuplicationPolicy::ReturnExisting`](crate::DuplicationPolicy::ReturnExisting). What a
    /// client's `enqueue` message asks for.
    pub async fn enqueue(&self, enqueue: &EncodedEnqueue<'_>) -> Result<String> {
        enqueue.options.validate(enqueue.workflow)?;
        crate::enqueue::insert_encoded(&self.db_conn, enqueue, None).await
    }

    /// Whether this executor can decode a value stored under the format `name`: the built-in
    /// formats, no name at all, and its configured serializer's. An empty name is none of them.
    pub fn reads_serialization(&self, name: Option<&str>) -> bool {
        name != Some("")
            && crate::serialization::PayloadEncoding::of::<crate::Error>(
                name,
                self.db_conn.serializer(),
            )
            .is_ok()
    }
}

/// A workflow to enqueue whose input is already encoded: what a client's `enqueue` request asks
/// [`EnterpriseEngine::enqueue`] for, and what a client connected through Conductor sends.
#[derive(Debug, Clone)]
pub struct EncodedEnqueue<'a> {
    /// The workflow to run, by name.
    pub workflow: &'a crate::QualifiedWorkflowName,
    /// The queue and the row's settings. Its `serialization` is unused: the input is encoded.
    /// A `None` `workflow_id` draws a new id on every call, so a sender that may send the same
    /// enqueue again must choose the id, or the second one enqueues a second workflow.
    pub options: crate::EnqueueOptions<'a>,
    /// The arguments, as the client encoded them.
    pub input: Option<&'a str>,
    /// The input's format name, stored as given.
    pub serialization: Option<&'a str>,
    /// The principal the client names, stored as given.
    pub authenticated_user: Option<&'a str>,
    /// That principal's roles, stored as given.
    pub authenticated_roles: Vec<&'a str>,
    /// Stored on the row, with no step of the parent recorded here.
    pub parent_workflow_id: Option<&'a str>,
    /// The token every attempt of this enqueue presents; `None` draws one.
    pub creator_xid: Option<&'a str>,
}

/// The system database as a Postgres pool, for the SQL the enterprise crate owns.
///
/// **For what [`SystemDatabase`] has no method for**: aggregates over a workflow's steps,
/// retention's batched deletes, metrics, workflow export and import. That SQL is enterprise-only,
/// so it lives in the enterprise crate rather than behind a trait method in this one; and it is
/// Postgres-only in any case, so the trait's rule against driver types, which keeps a second
/// backend possible for the engine, does not apply to it. **Everything the trait does have goes
/// through the trait**, which is where the cascade and queue-keeping logic is.
///
/// The enterprise crate pins this crate's exact version, so tying its SQL to `sqlx` costs it
/// nothing it was not already paying. [`sqlx`] is re-exported from the contract so that it names
/// the same one, and it must not enable a `sqlx` `runtime-*` feature of its own: the runtime is
/// this crate's to choose.
///
/// # Rules
///
/// - **The pool is the executor's own.** A statement holds one of its connections while it runs,
///   so work that runs for minutes should hold no more than it needs, and give each back between
///   rounds.
/// - **A stop gives back every connection within its bound.** Shutdown closes the pool after the
///   enterprise crate's stop, and closing a pool waits for every connection checked out of it: a
///   connection still held once the stop's bound has passed holds up shutdown.
/// - **A handle kept past shutdown fails at once.** The pool is closed for good then, so every
///   statement on it, and every [`with_retry`](Self::with_retry) around one, returns an error
///   rather than waiting for a database that will not come back.
#[derive(Clone)]
pub struct PostgresAccess {
    pool: sqlx::PgPool,
    schema: String,
    retry_plan: BackoffSettings,
    /// The system database handle's own cell, so that what it learned at launch is read here
    /// without asking, and an answer either side learns first serves both.
    dialect: Arc<tokio::sync::OnceCell<Dialect>>,
}

impl PostgresAccess {
    pub(crate) fn of(sysdb: &PostgresSystemDatabase) -> Self {
        Self {
            pool: sysdb.pool().clone(),
            schema: sysdb.schema().to_owned(),
            retry_plan: *sysdb.retry_plan(),
            dialect: Arc::clone(sysdb.dialect_cell()),
        }
    }

    /// Which server the system database is: PostgreSQL or CockroachDB.
    ///
    /// **CockroachDB accepts the advisory lock functions and grants every call**, so a lock taken
    /// there excludes nothing while reading as if it did; and it has no `VACUUM`. SQL that relies
    /// on either asks here first.
    ///
    /// An executor's system database learned this when it connected, so the answer is read
    /// without I/O. Otherwise the first call asks the server, retried as
    /// [`with_retry`](Self::with_retry) retries, and the answer is kept; a failed ask is not, so
    /// the next call asks again.
    pub async fn dialect(&self) -> std::result::Result<Dialect, crate::sysdb::Error> {
        crate::sysdb::postgres::cached_dialect(&self.dialect, &self.pool, &self.retry_plan).await
    }

    /// The executor's pool.
    pub fn pool(&self) -> &sqlx::PgPool {
        &self.pool
    }

    /// The system database's schema, unquoted.
    pub fn schema(&self) -> &str {
        &self.schema
    }

    /// A table of the system database, quoted and qualified by its schema, ready for a statement:
    /// `"dbos"."workflow_status"`.
    pub fn table(&self, name: &str) -> String {
        format!(
            "{}.{}",
            quote_identifier(&self.schema),
            quote_identifier(name)
        )
    }

    /// The database's clock in epoch milliseconds, as an SQL expression.
    pub fn now_ms(&self) -> &'static str {
        crate::sysdb::postgres::NOW_MS_SQL
    }

    /// Refuses unless `owner` still owns its workflow, on `conn`, inside the caller's transaction:
    /// locks the workflow's row, so the work that follows commits only under its owner. A cancelled
    /// workflow is [`WorkflowCancelled`](crate::sysdb::Error::WorkflowCancelled); any other owner,
    /// or none, is [`WorkflowConflict`](crate::sysdb::Error::WorkflowConflict).
    pub async fn check_owner(
        &self,
        conn: &mut sqlx::PgConnection,
        owner: WorkflowOwner<'_>,
    ) -> std::result::Result<(), crate::sysdb::Error> {
        crate::sysdb::postgres::check_owner_in_table(
            conn,
            &self.table("workflow_status"),
            owner,
            "FOR NO KEY UPDATE",
        )
        .await
        .map(drop)
    }

    /// Refuses the writes of `conn`'s transaction unless `owner` still owns its workflow, as the
    /// trait's own writes do, and locks the workflow's row `FOR UPDATE` until the transaction ends.
    ///
    /// The stronger lock is what tells a suspend which messages it can see: a message's insert locks
    /// its destination's row, through its foreign key, so every send to the workflow either committed
    /// before this returns or waits for the transaction to end. On CockroachDB one of the two may be
    /// aborted with a conflict instead.
    pub async fn lock_owner(
        &self,
        conn: &mut sqlx::PgConnection,
        owner: WorkflowOwner<'_>,
    ) -> std::result::Result<(), crate::sysdb::Error> {
        crate::sysdb::postgres::check_owner_in_table(
            conn,
            &self.table("workflow_status"),
            owner,
            "FOR UPDATE",
        )
        .await
        .map(drop)
    }

    /// Runs `work` until it succeeds or fails for a reason that will not pass, under the system
    /// database's retry plan, the one the [`SystemDatabase`] methods use unless they turn
    /// conflict replay off: a lost connection or a transaction conflict is tried again, anything
    /// else is returned. `operation` names the call in the log.
    ///
    /// A `sqlx` error converts into the error this returns with `?` or `Into::into`, classified
    /// as the trait's own statements are.
    ///
    /// **`work` must be safe to run again**, and its future must not borrow from the closure:
    /// capture shared references into a `move ||` and a `move` block.
    pub async fn with_retry<T, F, Fut>(
        &self,
        operation: &str,
        work: F,
    ) -> std::result::Result<T, crate::sysdb::Error>
    where
        F: FnMut() -> Fut,
        Fut: std::future::Future<Output = std::result::Result<T, crate::sysdb::Error>> + Send,
    {
        crate::sysdb::retry::with_retry(&self.retry_plan, operation, work).await
    }
}

impl std::fmt::Debug for PostgresAccess {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PostgresAccess")
            .field("schema", &self.schema)
            .finish_non_exhaustive()
    }
}

impl std::fmt::Debug for EnterpriseEngine {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("EnterpriseEngine")
            .field("executor_id", &self.executor_id)
            .field("app_name", &self.app_name)
            .field("app_version", &self.app_version)
            .finish_non_exhaustive()
    }
}

/// The enterprise crate and options launch connects to Conductor with, if `target` is set. Fails
/// when no enterprise crate is registered.
pub(crate) fn resolve_conductor(
    config: &Config,
    target: Option<ConductorTarget>,
) -> Result<Option<(Enterprise, ConductorOptions)>> {
    let Some(ConductorTarget { url, key, app_name }) = target else {
        return Ok(None);
    };
    let Some(enterprise) = &config.enterprise else {
        return Err(missing_crate("connecting to DBOS Conductor"));
    };
    Ok(Some((
        enterprise.clone(),
        ConductorOptions {
            url,
            key,
            app_name,
            executor_metadata: config.conductor_executor_metadata.clone(),
            metadata_only_mode: config.conductor_metadata_only_mode,
        },
    )))
}

/// The launch error for `what`, which needs the enterprise crate when none is registered.
pub(crate) fn missing_crate(what: &str) -> Error {
    missing_crate_in(what, "Config")
}

/// [`missing_crate`], for a crate registered on `holder` rather than on the Config.
pub(crate) fn missing_crate_in(what: &str, holder: &str) -> Error {
    Error::Config(format!(
        "{what} needs the {ENTERPRISE_CRATE} crate: add it to Cargo.toml and register it with \
         `enterprise: Some({}::enterprise())` in the {holder}",
        ENTERPRISE_CRATE.replace('-', "_"),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    struct Nothing;

    impl EnterpriseProvider for Nothing {}

    /// The access reads the system database handle's own answer, and an answer it learns first
    /// is the handle's too.
    #[tokio::test]
    async fn the_dialect_is_the_servers_and_shared_with_the_system_database() {
        let db = dbos_test_support::test_database().await;
        let sysdb = PostgresSystemDatabase::from_pool(
            db.pool().await,
            &crate::sysdb::postgres::Settings::default(),
        );
        let expected = match db.backend() {
            dbos_test_support::Backend::Postgres => Dialect::Postgres,
            dbos_test_support::Backend::Cockroach => Dialect::Cockroach,
        };
        let access = PostgresAccess::of(&sysdb);
        assert_eq!(sysdb.dialect_cell().get(), None, "from_pool asks nothing");

        assert_eq!(access.dialect().await.unwrap(), expected);
        assert_eq!(sysdb.dialect_cell().get(), Some(&expected));

        // A handle made after the answer is known reads it without asking: the pool is closed,
        // so an ask would fail.
        let later = PostgresAccess::of(&sysdb);
        sysdb.pool().close().await;
        assert_eq!(later.dialect().await.unwrap(), expected);
    }

    /// An ask that fails leaves no answer behind, so the next call asks again.
    #[tokio::test]
    async fn a_failed_ask_for_the_dialect_is_not_remembered() {
        let db = dbos_test_support::test_database().await;
        let sysdb = PostgresSystemDatabase::from_pool(
            db.pool().await,
            &crate::sysdb::postgres::Settings::default(),
        );
        let expected = match db.backend() {
            dbos_test_support::Backend::Postgres => Dialect::Postgres,
            dbos_test_support::Backend::Cockroach => Dialect::Cockroach,
        };
        let mut access = PostgresAccess::of(&sysdb);
        sysdb.pool().close().await;

        assert!(access.dialect().await.is_err());
        assert_eq!(sysdb.dialect_cell().get(), None);

        // The same handle on a working pool: only a fresh ask can answer now.
        access.pool = db.pool().await;
        assert_eq!(access.dialect().await, Ok(expected));
        assert_eq!(sysdb.dialect_cell().get(), Some(&expected));
    }

    #[test]
    fn a_registration_equals_its_clones_and_nothing_else() {
        let registered = Enterprise::new(Nothing);
        assert_eq!(registered, registered.clone());
        assert_ne!(registered, Enterprise::new(Nothing));
    }

    fn target() -> ConductorTarget {
        ConductorTarget {
            url: "wss://conductor.example/conductor/v1alpha1".to_owned(),
            key: "key".to_owned(),
            app_name: "app".to_owned(),
        }
    }

    #[test]
    fn without_conductor_nothing_is_needed() {
        let config = Config::new("app", "postgres://localhost/app");
        assert!(resolve_conductor(&config, None).unwrap().is_none());
    }

    #[test]
    fn conductor_without_a_registration_names_the_crate_and_the_line() {
        let config = Config::new("app", "postgres://localhost/app");
        let err = resolve_conductor(&config, Some(target())).unwrap_err();
        assert!(matches!(err, Error::Config(_)), "{err}");
        let message = err.to_string();
        assert!(message.contains("the dbos-enterprise crate"), "{message}");
        assert!(
            message.contains("enterprise: Some(dbos_enterprise::enterprise())"),
            "{message}"
        );
    }

    #[test]
    fn conductor_with_a_registration_carries_the_target_and_the_config() {
        let mut metadata = serde_json::Map::new();
        metadata.insert("region".to_owned(), "eu".into());
        let enterprise = Enterprise::new(Nothing);
        let config = Config {
            enterprise: Some(enterprise.clone()),
            conductor_executor_metadata: Some(metadata.clone()),
            conductor_metadata_only_mode: true,
            ..Config::new("app", "postgres://localhost/app")
        };
        let (registered, options) = resolve_conductor(&config, Some(target())).unwrap().unwrap();
        assert_eq!(registered, enterprise);
        assert_eq!(options.url, "wss://conductor.example/conductor/v1alpha1");
        assert_eq!(options.key, "key");
        assert_eq!(options.app_name, "app");
        assert_eq!(options.executor_metadata, Some(metadata));
        assert!(options.metadata_only_mode);
    }

    /// A provider that never overrode the request fails the check closed, as a request that
    /// could not be sent rather than an outage.
    #[tokio::test]
    async fn without_a_transport_the_request_is_never_sent() {
        let request = EntitlementRequest {
            url: "https://cloud.dbos.dev/conductor/v2/entitlements".to_owned(),
            headers: Vec::new(),
            timeout: Duration::from_secs(10),
        };
        assert_eq!(
            Nothing.request_entitlements(request).await,
            Err(EntitlementFailure::NotSent)
        );
    }

    #[test]
    fn an_entitlement_request_never_prints_the_key() {
        let request = EntitlementRequest {
            url: "https://cloud.dbos.dev/conductor/v2/entitlements".to_owned(),
            headers: vec![
                RequestHeader {
                    name: "Accept",
                    value: "application/json".to_owned(),
                },
                RequestHeader {
                    name: "Authorization",
                    value: "Bearer s3cret-key".to_owned(),
                },
            ],
            timeout: Duration::from_secs(10),
        };
        let printed = format!("{request:?}");
        assert!(!printed.contains("s3cret-key"), "{printed}");
        assert!(printed.contains("<redacted>"), "{printed}");
        assert!(printed.contains("application/json"), "{printed}");
    }

    #[test]
    fn conductor_options_never_print_the_key() {
        let options = ConductorOptions {
            url: "wss://cloud.dbos.dev/conductor/v1alpha1".to_owned(),
            key: "s3cret-key".to_owned(),
            app_name: "app".to_owned(),
            executor_metadata: None,
            metadata_only_mode: false,
        };
        let printed = format!("{options:?}");
        assert!(!printed.contains("s3cret-key"), "{printed}");
        assert!(printed.contains("<redacted>"), "{printed}");
    }

    #[test]
    fn conductor_options_mask_credentials_in_the_url() {
        let options = ConductorOptions {
            url: "wss://user:p@ss/word@conductor.example/conductor/v1alpha1".to_owned(),
            key: "s3cret-key".to_owned(),
            app_name: "app".to_owned(),
            executor_metadata: None,
            metadata_only_mode: false,
        };
        let printed = format!("{options:?}");
        assert!(!printed.contains("user"), "{printed}");
        assert!(!printed.contains("p@ss"), "{printed}");
        assert!(!printed.contains("word"), "{printed}");
        assert!(
            printed.contains(r#"url: "wss://***@conductor.example/conductor/v1alpha1""#),
            "{printed}"
        );
        assert!(!printed.contains("s3cret-key"), "{printed}");
        assert!(printed.contains(r#"key: "<redacted>""#), "{printed}");
    }

    /// JSON under a name of its own.
    #[derive(Debug)]
    struct Named;

    impl crate::CustomSerializer for Named {
        fn name(&self) -> &str {
            "named_json"
        }

        fn serialize(
            &self,
            value: crate::Payload<'_>,
        ) -> std::result::Result<String, Box<dyn std::error::Error + Send + Sync>> {
            Ok(serde_json::to_string(&value)?)
        }

        fn deserialize(
            &self,
            text: &str,
            into: crate::PayloadSlot<'_>,
        ) -> std::result::Result<(), Box<dyn std::error::Error + Send + Sync>> {
            let mut deserializer = serde_json::Deserializer::from_str(text);
            into.fill(&mut deserializer)?;
            Ok(deserializer.end()?)
        }
    }

    const FORMAT_NAMES: [Option<&str>; 6] = [
        Some("rust_serde"),
        Some("portable_json"),
        None,
        Some("named_json"),
        Some("unknown_json"),
        Some(""),
    ];

    /// Keeps whether the engine it is handed reads each of `FORMAT_NAMES`, and builds no
    /// connection.
    struct Reads(Arc<std::sync::Mutex<Vec<bool>>>);

    impl EnterpriseProvider for Reads {
        fn conductor(
            &self,
            engine: EnterpriseEngine,
            _: ConductorOptions,
        ) -> Result<Box<dyn ConductorConnection>> {
            *self.0.lock().unwrap() = FORMAT_NAMES
                .iter()
                .map(|name| engine.reads_serialization(*name))
                .collect();
            Err(crate::Error::Config("no Conductor here".to_owned()))
        }
    }

    #[tokio::test]
    async fn the_engine_reads_the_built_in_formats_no_name_and_its_own_serializer_s() {
        let db = dbos_test_support::test_database().await;
        let read = Arc::new(std::sync::Mutex::new(Vec::new()));
        let dbos = crate::DBOS::new(Config {
            migrate: false,
            app_version: Some("1".to_owned()),
            conductor_key: Some("key".to_owned()),
            conductor_url: Some("ws://127.0.0.1:9/conductor/v1alpha1".to_owned()),
            enterprise: Some(Enterprise::new(Reads(Arc::clone(&read)))),
            serializer: crate::Serializer::custom(Named),
            ..Config::new("reads-serialization-app", db.url())
        });
        assert!(
            dbos.launch().await.is_err(),
            "the provider builds no connection"
        );
        assert_eq!(
            *read.lock().unwrap(),
            [true, true, true, true, false, false],
            "{FORMAT_NAMES:?}"
        );
    }
}
