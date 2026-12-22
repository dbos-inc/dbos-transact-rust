//! The client: reaching a DBOS application from outside it.
//!
//! A [`Client`] talks only to the system database. It enqueues workflows, sends them messages,
//! reads their events, waits on their results, and manages the queues they run on — without
//! registering a workflow, running one, or holding any of the application's code. The natural
//! callers are the processes an application is surrounded by rather than the application itself:
//! an HTTP front end that hands work to a worker fleet, a cron host, an operator's tool, a test
//! that drives an application it did not start.
//!
//! A [`Client`] is a separate type over the system database alone, not a mode of the runtime. It
//! holds a connection — the system-database handle, the serializer, the application name, the poll
//! interval — and no [`Executor`](crate::Executor), because an executor is the machinery for
//! running workflows and a client runs none. What both surfaces need is a method on that
//! connection, so a client calls it with no executor in sight.
//!
//! The type system then makes the boundary concrete twice over. Nothing on this type can fail with
//! [`Error::NotLaunched`], because **a client is always connected** — [`connect`](Client::connect)
//! hands back a usable client or an error, with no second state to check afterwards. And nothing on
//! it can run a workflow, because it holds nothing that could.
//!
//! # What a client is not
//!
//! **It never runs a workflow.** There is no registry behind it, so a workflow it enqueues is one
//! *some other process* is expected to have registered — it names the workflow by its
//! [`QualifiedWorkflowName`], and the row waits on its queue until an executor that registered that
//! name dequeues it. A name nothing registers is not an error here and cannot be: the client has no
//! way to know, and the whole point is that the code lives elsewhere.
//!
//! **It never migrates**, and refuses a database no application has created. Connecting with
//! migrations off verifies the schema rather than ignoring it, so a missing or outdated one is
//! reported at [`connect`](Client::connect) naming the version it found, rather than as whatever
//! SQL error the first real call happens to raise.
//!
//! **It has no application version of its own**, so it stamps none unless an enqueue names one.
//! A client's binary is not the application's.
//!
//! # From a workflow
//!
//! From a workflow body each call is a step of that workflow, named `DBOSClient.<operation>`.
//! Inside a step, and outside a workflow, a call is plain.
//!
//! **A call is recorded after it returns**, through the workflow's own connection, so a workflow
//! that crashes between the two makes the call again on recovery. A second
//! [`cancel`](Client::cancel), [`resume`](Client::resume) or [`delete`](Client::delete) is
//! harmless, and a second [`enqueue`](Client::enqueue) finds the row the first one wrote. A
//! [`send`](Client::send) without a
//! [`SendMessage::idempotency_key`](crate::SendMessage::idempotency_key) is given one named after
//! its step, so it delivers once. A [`fork`](Client::fork) without a
//! [`Fork::forked_id`](crate::Fork::forked_id) forks twice: give it one when a duplicate matters.
//! A second [`create_schedule`](Client::create_schedule) fails with
//! [`AlreadyRegistered`](crate::sysdb::Error::AlreadyRegistered), which is recorded as the step's
//! answer: use [`apply_schedules`](Client::apply_schedules), which creates or replaces, when a
//! duplicate matters.
//!
//! What this module holds is the part that is a client's alone: connecting without an executor.
//! The surfaces a client shares with an application live with their types — enqueueing a workflow
//! by name in [`enqueue`](crate::enqueue), the queue operations in [`queue`](crate::queue),
//! messages in [`message`](crate::message), events in [`event`](crate::event), application
//! versions in [`version`](crate::version), and workflow management in
//! [`management`](crate::management).

use std::sync::Arc;
use std::time::Duration;

use crate::checkpoint::PendingStep;
use crate::client_step::{AsValue, Via, ViaEach, client_step, names, not_through_conductor};
use crate::config::SYSTEM_DATABASE_URL_ENV;
use crate::db_connection::DbConnection;
use crate::error::{Error, Result};
use crate::handle::WorkflowHandle;
use crate::identity::{Environment, default_conductor_url, non_blank, validate_app_name};
use crate::queue::QueueCheckpoint;
use crate::remote::{ConductorClientOptions, Remote};
use crate::serialization::Serializer;
use crate::sysdb::DEFAULT_SCHEMA;
use crate::sysdb::types::WorkflowStatus;
use crate::{Queue, QueueChange, QueueConflict, QueueOptions};

/// Everything a [`Client`] needs.
///
/// Constructed with [`ClientConfig::new`], [`ClientConfig::from_env`] or
/// [`ClientConfig::conductor`] and adjusted by functional update, exactly as
/// [`Config`](crate::Config) is:
///
/// ```no_run
/// # use dbos::ClientConfig;
/// let config = ClientConfig {
///     app_name: Some("my-app".to_owned()),
///     ..ClientConfig::from_env()
/// };
/// ```
///
/// **A separate type from [`Config`](crate::Config) rather than a mode of it**, because the two
/// differ in what they are *allowed to say*, not only in what they happen to set. A client has no
/// executor id (it claims nothing), no application version (it runs nothing), no listen set (it
/// dequeues nothing) and no `migrate` (it is a guest in the database). Four fields that must not be
/// set is four fields that should not exist, and an application name that may be absent is a fifth
/// difference in the opposite direction.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ClientConfig {
    /// The application this client acts for, or `None` to act for every application.
    ///
    /// **The one field that may be absent, and the choice it makes is real.** Named, this client
    /// is that application: rows it writes are stamped with the name and belong to it, and a search
    /// it makes is scoped to it. Nameless, it writes *unclaimed* rows — which every application
    /// matches, and any may run — and reads across all of them.
    ///
    /// **Serving all applications includes editing their rows.** A registration a named
    /// application already owns keeps its owner, but a nameless client still writes through it: it
    /// replaces a queue's limits, a schedule's definition, or the timestamp deciding which version
    /// is latest, where a client naming a *different* application would be refused. Whether a
    /// nameless writer should get through is an open question shared with the other SDKs on the
    /// same database; until it is settled, name this client if it is meant to touch only its own.
    ///
    /// Set it whenever several applications share a system database. Leave it unset for a tool
    /// whose job is to look at all of them.
    ///
    /// Held to the same rule a launched application's name is: three to 256 characters of
    /// lowercase letters, digits, dashes and underscores.
    ///
    /// A client connected through Conductor must name its application.
    pub app_name: Option<String>,

    /// How payloads are encoded, by default.
    ///
    /// **Must match the application's** where it is [custom](Serializer::Custom): a workflow this
    /// client enqueues in a serializer its executor is not configured with cannot be read, and
    /// neither can that executor's results here. The built-in encodings are readable by both
    /// sides whatever each is configured with.
    pub serializer: Serializer,

    /// How often a caller waiting on a workflow asks whether it has finished.
    ///
    /// `None` is one second. Every wait a client makes on an outcome is this kind — it owns none of
    /// the workflows it watches — so this is the interval that decides how promptly it learns of
    /// one, and, an outcome having no channel to be announced on,
    /// [`use_listen_notify`](ClientDatabase::use_listen_notify) does not shorten it.
    pub outcome_poll_interval: Option<Duration>,

    /// What the client reaches the application through.
    pub connection: ClientConnection,
}

/// What a [`Client`] reaches the application through.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ClientConnection {
    /// The application's system database.
    Database(ClientDatabase),
    /// DBOS Conductor, which relays each request to an executor of the application.
    Conductor(ClientConductor),
}

/// A client's connection to the system database.
///
/// ```no_run
/// # use dbos::{ClientConfig, ClientConnection, ClientDatabase};
/// let url = "postgres://localhost/app";
/// let config = ClientConfig {
///     connection: ClientConnection::Database(ClientDatabase {
///         max_connections: 10,
///         ..ClientDatabase::new(url)
///     }),
///     ..ClientConfig::new(url)
/// };
/// ```
#[derive(Clone, PartialEq, Eq)]
pub struct ClientDatabase {
    /// Connection URL for the system database.
    pub url: String,

    /// Maximum pooled connections.
    ///
    /// Smaller than an application's default: a client runs no workflows, so its pool serves the
    /// calls its caller makes rather than a fleet of executing bodies.
    ///
    /// At least 1, or 2 with [`use_listen_notify`](Self::use_listen_notify) on, which keeps one for
    /// the listener. [`Client::connect`](crate::Client::connect) refuses fewer.
    pub max_connections: u32,

    /// Schema holding the DBOS tables.
    ///
    /// Must match the application's — a client that looks in the wrong schema finds an empty
    /// database rather than an error.
    pub schema: String,

    /// Whether to listen for notifications rather than poll.
    ///
    /// **Off by default.** With it off, [`get_event`](crate::Client::get_event) looks again every
    /// second, and [`read_stream`](crate::Client::read_stream) every
    /// [`polling_interval`](crate::ReadStreamOptions::polling_interval). Both find a value
    /// promptly whatever the application is configured with.
    ///
    /// On, a listener wakes those waits as soon as the value is written, provided the
    /// application's executors push notifications: they run on PostgreSQL with their own
    /// `use_listen_notify` on. Turn it on only when they do. Against executors that don't push, an
    /// opted-in client hears nothing, and each event wait falls back to re-reading once a minute.
    /// The listener's startup check can't catch this: it proves this client can receive a
    /// notification, not that the application sends any. A stream read is safe either way: it
    /// keeps re-reading on its own interval, because it also watches for the producer to finish,
    /// which nothing announces.
    ///
    /// On also starts the notifier that pushes this process's own writes to other processes. A
    /// client writes no events or stream values, so it has nothing to send.
    ///
    /// It makes no difference to a wait on a workflow's outcome. An outcome is announced on no
    /// channel, so a result wait looks again every
    /// [`outcome_poll_interval`](field@ClientConfig::outcome_poll_interval) whatever this is set to.
    /// CockroachDB has no LISTEN/NOTIFY, so there the client polls whatever this says.
    pub use_listen_notify: bool,

    /// How many polling reads may run at once: half the pool by default; see
    /// [`PollingConcurrency`](crate::PollingConcurrency).
    pub polling_concurrency: crate::PollingConcurrency,

    /// How long a written key waits for company before a wakeup is pushed for it.
    ///
    /// `None` is ten milliseconds; `Some(Duration::ZERO)` turns coalescing off.
    pub notification_coalesce: Option<Duration>,

    /// How long a system-database connection may sit idle inside an open transaction before the
    /// server ends its session.
    ///
    /// Sixty seconds by default; see [`IdleTransactionTimeout`](crate::IdleTransactionTimeout).
    pub idle_transaction_timeout: crate::IdleTransactionTimeout,

    /// Where the client stores and loads external objects; see
    /// [`Client::store_external_object`]. None by default. Needs
    /// [`enterprise`](Self::enterprise).
    pub external_stores: crate::ExternalStores,

    /// The enterprise crate, as `Some(dbos_enterprise::enterprise())`. Connecting fails without it
    /// when [`external_stores`](Self::external_stores) are set.
    pub enterprise: Option<crate::Enterprise>,
}

/// Hand-written rather than derived, so that the database URL's passwords are never printed.
impl std::fmt::Debug for ClientDatabase {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let Self {
            url,
            max_connections,
            schema,
            use_listen_notify,
            polling_concurrency,
            notification_coalesce,
            idle_transaction_timeout,
            external_stores,
            enterprise,
        } = self;
        f.debug_struct("ClientDatabase")
            .field("url", &crate::sysdb::masked_url(url))
            .field("max_connections", max_connections)
            .field("schema", schema)
            .field("use_listen_notify", use_listen_notify)
            .field("polling_concurrency", polling_concurrency)
            .field("notification_coalesce", notification_coalesce)
            .field("idle_transaction_timeout", idle_transaction_timeout)
            .field("external_stores", external_stores)
            .field("enterprise", enterprise)
            .finish()
    }
}

impl ClientDatabase {
    /// The database at `url`, with every other setting at its default.
    pub fn new(url: impl Into<String>) -> Self {
        Self {
            url: url.into(),
            max_connections: 5,
            schema: DEFAULT_SCHEMA.to_owned(),
            use_listen_notify: false,
            polling_concurrency: crate::PollingConcurrency::Default,
            notification_coalesce: None,
            idle_transaction_timeout: crate::IdleTransactionTimeout::Default,
            external_stores: crate::ExternalStores::default(),
            enterprise: None,
        }
    }
}

/// A client's connection through DBOS Conductor.
#[derive(Clone, PartialEq, Eq)]
pub struct ClientConductor {
    /// The key the client authenticates with.
    pub key: String,

    /// Conductor's websocket URL, for a self-hosted Conductor. `None`, or a blank URL, is DBOS's
    /// hosted one, on `DBOS_DOMAIN` if set.
    pub url: Option<String>,

    /// The enterprise crate, which makes the connection.
    pub enterprise: crate::Enterprise,
}

/// Hand-written so that the key, and credentials in the URL, are never printed.
impl std::fmt::Debug for ClientConductor {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let Self {
            key,
            url,
            enterprise,
        } = self;
        f.debug_struct("ClientConductor")
            .field("key", &crate::identity::redacted(Some(key)))
            .field(
                "url",
                &url.as_deref().map(crate::identity::without_credentials),
            )
            .field("enterprise", enterprise)
            .finish()
    }
}

impl ClientConductor {
    /// DBOS's hosted Conductor, authenticated with `key`.
    pub fn new(key: impl Into<String>, enterprise: crate::Enterprise) -> Self {
        Self {
            key: key.into(),
            url: None,
            enterprise,
        }
    }

    /// The URL the client dials: the configured one, or the hosted one on `env`'s `DBOS_DOMAIN`.
    fn dial_url(&self, env: &Environment) -> String {
        non_blank(self.url.as_deref()).map_or_else(|| default_conductor_url(env), str::to_owned)
    }
}

impl ClientConfig {
    /// A nameless client reaching the database at `database_url`.
    ///
    /// Nameless because a name is a claim: a client that names an application writes rows owned by
    /// it, and taking that from a bare constructor's argument would make the safe-looking call the
    /// one with consequences. Set [`app_name`](Self::app_name) to make the claim deliberately.
    pub fn new(database_url: impl Into<String>) -> Self {
        Self {
            app_name: None,
            serializer: Serializer::default(),
            outcome_poll_interval: None,
            connection: ClientConnection::Database(ClientDatabase::new(database_url)),
        }
    }

    /// [`ClientConfig::new`], taking the database URL from [`SYSTEM_DATABASE_URL_ENV`].
    ///
    /// A missing or empty variable leaves the database's [`url`](ClientDatabase::url) empty rather
    /// than failing here, so a caller who sets it afterwards is not forced through an error path;
    /// [`Client::connect`] is where an empty URL is reported.
    /// **The URL is the only thing it reads, and [`app_name`](Self::app_name) stays `None`.** That
    /// is the deliberate half. An application resolves its whole identity against the environment
    /// at launch — on DBOS Cloud the deployment's `DBOS_APP_NAME` outranks the configuration
    /// entirely — and a client does none of that, because naming an application is a *claim*
    /// rather than an observation: it decides which rows this client writes as its own and which
    /// it can see. Picking a name up from an ambient variable would silently narrow an operator's
    /// tool to whichever application happened to be deployed around it.
    ///
    /// So a client deployed alongside an application must be told its name, here or on the field:
    ///
    /// ```no_run
    /// # use dbos::ClientConfig;
    /// let config = ClientConfig {
    ///     app_name: Some("my-app".to_owned()),
    ///     ..ClientConfig::from_env()
    /// };
    /// ```
    pub fn from_env() -> Self {
        Self::new(std::env::var(SYSTEM_DATABASE_URL_ENV).unwrap_or_default())
    }

    /// A client of the application `app_name`, reaching it through DBOS's hosted Conductor with
    /// `key`. Set the connection's [`url`](ClientConductor::url) for a self-hosted Conductor.
    pub fn conductor(
        key: impl Into<String>,
        app_name: impl Into<String>,
        enterprise: crate::Enterprise,
    ) -> Self {
        Self {
            app_name: Some(app_name.into()),
            serializer: Serializer::default(),
            outcome_poll_interval: None,
            connection: ClientConnection::Conductor(ClientConductor::new(key, enterprise)),
        }
    }

    /// The key and the application name a client connects through Conductor with. A blank key is
    /// no key.
    fn conductor_identity<'a>(
        &'a self,
        conductor: &'a ClientConductor,
    ) -> Result<(&'a str, &'a str)> {
        match (non_blank(Some(&conductor.key)), self.app_name.as_deref()) {
            (Some(key), Some(app_name)) => Ok((key, app_name)),
            _ => Err(Error::Config(
                "A DBOS client connecting through Conductor requires a ClientConductor::key and an \
                 app_name."
                    .to_owned(),
            )),
        }
    }

    /// Checks what can be checked before anything is connected.
    pub(crate) fn validate(&self) -> Result<()> {
        match &self.connection {
            ClientConnection::Database(database) => {
                if database.url.is_empty() {
                    return Err(Error::Config(format!(
                        "no database URL: set the database's `url`, or the \
                         {SYSTEM_DATABASE_URL_ENV} environment variable if the configuration came \
                         from `ClientConfig::from_env`"
                    )));
                }
                if let Some(app_name) = &self.app_name {
                    validate_app_name(app_name)?;
                }
                if database.schema.is_empty() {
                    return Err(Error::Config("`schema` cannot be empty".to_owned()));
                }
                crate::config::validate_max_connections(
                    database.max_connections,
                    0,
                    database.use_listen_notify,
                )?;
                self.validate_shared()?;
                database.external_stores.validate()?;
                if !database.external_stores.is_empty() && database.enterprise.is_none() {
                    return Err(crate::enterprise::missing_crate_in(
                        "external storage",
                        "ClientDatabase",
                    ));
                }
                database
                    .idle_transaction_timeout
                    .validate()
                    .map_err(|error| crate::Error::Config(error.to_string()))
            }
            ClientConnection::Conductor(conductor) => {
                let (_, app_name) = self.conductor_identity(conductor)?;
                validate_app_name(app_name)?;
                self.validate_shared()
            }
        }
    }

    /// Checks the settings both connections take.
    fn validate_shared(&self) -> Result<()> {
        self.serializer.validate()?;
        if self.outcome_poll_interval == Some(Duration::ZERO) {
            return Err(Error::Config(
                "`outcome_poll_interval` cannot be zero".to_owned(),
            ));
        }
        Ok(())
    }

    /// How often a waiting caller looks, resolved.
    pub(crate) fn outcome_poll_interval(&self) -> Duration {
        self.outcome_poll_interval
            .unwrap_or(crate::config::DEFAULT_OUTCOME_POLL_INTERVAL)
    }
}

/// A connection to a DBOS application's system database, from outside the application.
///
/// **It holds a connection and nothing else.** Not an executor: an executor is the machinery for
/// *running* workflows — an id, a version and an application name to stamp claims with, a runtime
/// to spawn onto, a registry to resolve names through, task sets to shut down — and a client does
/// none of that. The operations both surfaces share are methods on the connection, so calling one
/// here costs no executor and implies none.
///
/// Cheap to clone — it is an `Arc` internally — so a clone is another handle to the same
/// connection rather than a second one. Clone it into whatever holds application state.
///
/// Dropping the last clone stops the listener and the notifier and leaves the pool to its own
/// teardown, which closes the connections but says nothing about when. That is a safety net —
/// without it the listener would hold a `LISTEN` connection for the life of the process — and not a
/// shutdown: nothing waits for either task, and whatever the notifier had inside its coalescing
/// window may go out after the drop returns or not at all. [`close`](Self::close) is how a client
/// is put away deliberately, and is what a process that connects repeatedly wants.
///
/// Dropping a client connected through Conductor stops its connection, without waiting for it,
/// once the client, its clones and every handle made from it are gone; [`close`](Self::close)
/// stops it and waits.
///
/// ```no_run
/// # async fn f() -> dbos::Result<()> {
/// use dbos::{Client, ClientConfig, WorkflowHandle};
///
/// let client = Client::connect(ClientConfig::from_env()).await?;
///
/// // The type parameter says what the workflow returns; nothing here can check it.
/// let handle: WorkflowHandle<String> = client.enqueue("process", "tasks", 42).await?;
/// println!("{}", handle.result().await?);
///
/// client.close().await;
/// # Ok(())
/// # }
/// ```
#[derive(Clone, Debug)]
pub struct Client(Transport);

/// What a client reaches the application through.
#[derive(Clone, Debug)]
pub(crate) enum Transport {
    /// The system database.
    Database(Arc<DbConnection>),
    /// DBOS Conductor, which relays each request to an executor of the application.
    Conductor(Arc<Remote>),
}

impl Transport {
    /// What payloads are encoded and decoded with.
    pub(crate) fn serializer(&self) -> &Serializer {
        match self {
            Transport::Database(db_conn) => db_conn.serializer(),
            Transport::Conductor(remote) => remote.serializer(),
        }
    }

    /// One workflow's [`WorkflowStatus`] without its payloads, read outside any step.
    pub(crate) async fn workflow_status(
        &self,
        workflow_id: &str,
    ) -> Result<Option<WorkflowStatus>> {
        match self {
            Transport::Database(db_conn) => db_conn.workflow_status(workflow_id, None).await,
            Transport::Conductor(remote) => remote.workflow(workflow_id, false).await,
        }
    }
}

impl Client {
    /// Connects to the system database.
    ///
    /// Eager: an unreachable database is reported here rather than on the first call that needed
    /// it, because a client is usually built at start-up where a failure is cheap and diagnosable.
    /// The price is one round trip at construction.
    ///
    /// **Migrates nothing, and creates nothing.** It verifies instead: a schema that is missing or
    /// behind what this build's queries are written against fails here, naming the version it
    /// found. A client is a guest in the application's database, and an operator's tool that can
    /// rewrite the schema it is inspecting is a tool that can break the application it was pointed
    /// at.
    ///
    /// **With a [`ClientConnection::Conductor`]** it connects to DBOS Conductor instead, and
    /// waits up to ten seconds for the connection: a key Conductor refuses fails at once, with
    /// Conductor's message and code.
    pub async fn connect(config: ClientConfig) -> Result<Self> {
        let transport = match &config.connection {
            ClientConnection::Database(database) => {
                Transport::Database(Arc::new(DbConnection::for_client(&config, database).await?))
            }
            ClientConnection::Conductor(conductor) => {
                let remote = connect_conductor(&config, conductor, &Environment::read()).await?;
                Transport::Conductor(Arc::new(remote))
            }
        };
        Ok(Self(transport))
    }

    /// Closes the connection.
    ///
    /// Idempotent, and safe to call while clones are still alive: what it closes is the pool they
    /// share, so a later call through one of them fails as an unreachable database rather than
    /// doing something surprising. `Drop` cannot do this — closing is asynchronous — which is the
    /// same reason [`DBOS::shutdown`](crate::DBOS::shutdown) is a method rather than a destructor;
    /// dropping the last clone stops the tasks but waits for nothing.
    ///
    /// What this adds over the drop is the waiting: the notifier's queued wakeups go out, the
    /// pool's connections are closed, and the listener has *ended* rather than merely been told to,
    /// so afterwards nothing of this client is still running.
    pub async fn close(&self) {
        match &self.0 {
            Transport::Database(db_conn) => db_conn.close().await,
            Transport::Conductor(remote) => remote.conductor().stop().await,
        }
        tracing::info!(
            app_name = self.app_name().unwrap_or("<none>"),
            "DBOS client closed"
        );
    }

    /// Sets the password new connections to the system database log in with.
    ///
    /// For credentials that expire, as [`DBOS::set_system_database_password`](crate::DBOS::set_system_database_password)
    /// describes: connect with the current one in the URL, then call this with each fresh one
    /// before the last expires. Connections already open are kept.
    ///
    /// Fails with [`Error::Config`] on a client connected through DBOS Conductor, which holds no
    /// database connection to log in with.
    pub fn set_system_database_password(&self, password: &str) -> Result<()> {
        match &self.0 {
            Transport::Database(db_conn) => {
                db_conn.set_password(password);
                Ok(())
            }
            Transport::Conductor(_) => Err(Error::Config(
                "a client connected through DBOS Conductor has no system database password to set"
                    .to_owned(),
            )),
        }
    }

    /// The application this client acts for, or `None` if it is nameless.
    pub fn app_name(&self) -> Option<&str> {
        match &self.0 {
            Transport::Database(db_conn) => db_conn.app_name(),
            Transport::Conductor(remote) => Some(remote.app_name()),
        }
    }

    /// A handle to a workflow that already exists, by id.
    ///
    /// Always a polling handle — nothing runs here — and it is **not** checked: the id is not read
    /// until the handle is used, so this cannot fail and does not go to the database. The two
    /// halves of the handle then answer an unknown id differently, deliberately:
    /// [`status`](crate::WorkflowHandle::status) reports [`Error::WorkflowNotFound`], while
    /// [`result`](crate::WorkflowHandle::result) **waits** — a client is the caller most likely to
    /// hold an id before whoever owns it has committed the enqueue, and this is the one handle in
    /// the crate that waits for a row to appear rather than reporting its absence.
    ///
    /// A caller who wants an id that names nothing refused calls
    /// [`workflow_status`](Self::workflow_status) before taking the handle, at the cost of a round
    /// trip — or bounds the wait instead, since dropping the future ends it and
    /// `tokio::time::timeout` is all a bounded wait needs.
    pub fn retrieve_workflow<R, E>(&self, workflow_id: &str) -> WorkflowHandle<R, E> {
        WorkflowHandle::retrieved(self.0.clone(), workflow_id.to_owned())
    }

    /// A workflow's status, or `None` if there is no such workflow.
    ///
    /// The [`WorkflowStatus`] is without its payloads: `input`, `output` and `error` are always
    /// `None`. A [`list_workflows`](Self::list_workflows) naming the id reads them.
    ///
    /// The one-shot read behind [`WorkflowHandle::status`](crate::WorkflowHandle::status), for a
    /// caller who has an id and does not want a handle. Absence is a value here rather than
    /// [`Error::WorkflowNotFound`], because a client asking after an id it was given has every
    /// reason to be told plainly that it does not exist.
    ///
    /// From a workflow body it is a step, recorded as `DBOSClient.getWorkflow`.
    pub fn workflow_status(&self, workflow_id: &str) -> PendingStep<'_, Option<WorkflowStatus>> {
        let transport = self.0.clone();
        let workflow_id = workflow_id.to_owned();
        client_step(
            names::GET_WORKFLOW,
            Ok(()),
            move |()| async move { transport.workflow_status(&workflow_id).await },
            AsValue,
        )
    }

    /// Registers a queue, or reports the one already registered under this name.
    ///
    /// The same operation [`DBOS::register_queue`](crate::DBOS::register_queue) performs, and the
    /// reason a client has it is that a queue is a row: a fleet may be configured by the tool that
    /// deploys it rather than by the code that drains it.
    ///
    /// The limits and the policy are the same [`QueueOptions`] and [`QueueConflict`] an application
    /// states — but [`UpdateIfLatestVersion`](crate::QueueConflict::UpdateIfLatestVersion) is
    /// [`Error::Config`] here rather than a registration: a client runs none of the application's
    /// code, so there is no version of it to be the latest of. Ask for
    /// [`AlwaysUpdate`](crate::QueueConflict::AlwaysUpdate) or
    /// [`NeverUpdate`](crate::QueueConflict::NeverUpdate).
    ///
    /// **A client with no application name of its own registers over a peer's queue rather than
    /// being refused**, replacing its stored limits: the ownership check lets a nameless writer
    /// through. Whether it should is an open question shared with the other SDKs on the same
    /// database. Give the client an [`app_name`](ClientConfig::app_name) to get the refusal
    /// [`QueueConflict`] describes.
    ///
    /// From a workflow body it is a step, recorded as `DBOSClient.registerQueue` with the queue's
    /// configuration, from which a replay rebuilds the queue.
    ///
    /// ```no_run
    /// # async fn f(client: &dbos::Client) -> dbos::Result<()> {
    /// let queue = client.register_queue("fleet", dbos::QueueOptions {
    ///     worker_concurrency: Some(3),
    ///     ..Default::default()
    /// }, dbos::QueueConflict::AlwaysUpdate).await?;
    /// # Ok(()) }
    /// ```
    pub fn register_queue<'a>(
        &self,
        name: &'a str,
        options: QueueOptions,
        on_conflict: QueueConflict,
    ) -> PendingStep<'a, Queue> {
        let Some(db_conn) = self.database() else {
            return not_through_conductor(names::REGISTER_QUEUE, "register_queue", Ok(()));
        };
        let db_conn = Arc::clone(db_conn);
        client_step(
            names::REGISTER_QUEUE,
            Ok(()),
            // `None`: a client runs none of the application's code, so it has no version to be the
            // latest of. That is also what refuses `UpdateIfLatestVersion` — the registration
            // reports the missing version rather than guessing at an answer.
            move |()| async move {
                db_conn
                    .register_queue(name, options, on_conflict, None)
                    .await
            },
            Via::<QueueCheckpoint>::new(),
        )
    }

    /// The queue registered under this name, or `None` if there is none.
    ///
    /// A plain read wherever it is called: not a step, from a workflow body either.
    pub async fn queue(&self, name: &str) -> Result<Option<Queue>> {
        let Some(db_conn) = self.database() else {
            return Err(Error::NotSupportedThroughConductor {
                operation: "queue".into(),
            });
        };
        db_conn.queue(name).await
    }

    /// Every queue this client's application can see: its own, plus the unclaimed ones.
    ///
    /// A nameless client sees every queue, which is the read half of what namelessness means.
    /// From a workflow body it is a step, recorded as `DBOSClient.listQueues`.
    pub fn list_queues(&self) -> PendingStep<'_, Vec<Queue>> {
        let Some(db_conn) = self.database() else {
            return not_through_conductor(names::LIST_QUEUES, "list_queues", Ok(()));
        };
        let db_conn = Arc::clone(db_conn);
        client_step(
            names::LIST_QUEUES,
            Ok(()),
            move |()| async move { db_conn.list_queues().await },
            ViaEach::<QueueCheckpoint>::new(),
        )
    }

    /// Changes a registered queue's limits, leaving what the change does not name.
    ///
    /// The whole fleet picks the change up within a poll, without a restart — which is what makes
    /// this worth having on a client rather than only in the application: the process that decides
    /// a queue should slow down is rarely one of the processes draining it.
    ///
    /// From a workflow body it is a step, recorded as `DBOSClient.updateQueue`.
    pub fn update_queue<'a>(&self, name: &'a str, change: QueueChange) -> PendingStep<'a, Queue> {
        let Some(db_conn) = self.database() else {
            return not_through_conductor(names::UPDATE_QUEUE, "update_queue", Ok(()));
        };
        let db_conn = Arc::clone(db_conn);
        client_step(
            names::UPDATE_QUEUE,
            Ok(()),
            move |()| async move { db_conn.update_queue(name, change).await },
            Via::<QueueCheckpoint>::new(),
        )
    }

    /// Removes a queue's registration, leaving whatever was enqueued on it where it stands.
    ///
    /// From a workflow body it is a step, recorded as `DBOSClient.deleteQueue`.
    pub fn delete_queue<'a>(&self, name: &'a str) -> PendingStep<'a, ()> {
        let Some(db_conn) = self.database() else {
            return not_through_conductor(names::DELETE_QUEUE, "delete_queue", Ok(()));
        };
        let db_conn = Arc::clone(db_conn);
        client_step(
            names::DELETE_QUEUE,
            Ok(()),
            move |()| async move { db_conn.delete_queue(name).await },
            AsValue,
        )
    }

    /// What this client reaches the application through.
    pub(crate) fn transport(&self) -> &Transport {
        &self.0
    }

    /// The system database connection, or `None` for a client connected through Conductor.
    pub(crate) fn database(&self) -> Option<&Arc<DbConnection>> {
        match &self.0 {
            Transport::Database(db_conn) => Some(db_conn),
            Transport::Conductor(_) => None,
        }
    }

    /// What this client encodes and decodes payloads with.
    pub(crate) fn serializer(&self) -> &Serializer {
        self.0.serializer()
    }

    /// The connection this client talks through, in a test of a database client.
    #[cfg(test)]
    pub(crate) fn db_connection(&self) -> &Arc<DbConnection> {
        self.database().expect("a database client")
    }
}

/// Connects to Conductor as `config` says, and waits for the connection.
async fn connect_conductor(
    config: &ClientConfig,
    through: &ClientConductor,
    env: &Environment,
) -> Result<Remote> {
    config.validate()?;
    let (key, app_name) = config.conductor_identity(through)?;
    let conductor = through
        .enterprise
        .provider()
        .conductor_client(ConductorClientOptions {
            url: through.dial_url(env),
            key: key.to_owned(),
            app_name: app_name.to_owned(),
        })?;
    if let Err(error) = conductor.check_connection().await {
        conductor.stop().await;
        return Err(error);
    }
    tracing::info!(app_name, "DBOS client connected through DBOS Conductor");
    Ok(Remote::new(
        conductor,
        config.serializer.clone(),
        app_name.to_owned(),
        config.outcome_poll_interval(),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A nameless client of the database at `url` that listens for notifications.
    fn listening(url: impl Into<String>) -> ClientConfig {
        ClientConfig {
            connection: ClientConnection::Database(ClientDatabase {
                use_listen_notify: true,
                ..ClientDatabase::new(url)
            }),
            ..ClientConfig::new("")
        }
    }

    #[test]
    fn debug_masks_the_database_password() {
        let printed = format!(
            "{:?}",
            ClientConfig::new("postgres://dbos:s3cret@db.example/app")
        );
        assert!(!printed.contains("s3cret"), "{printed}");
        assert!(
            printed.contains("postgres://dbos:***@db.example/app"),
            "{printed}"
        );
    }

    #[test]
    fn a_bare_configuration_speaks_for_no_application() {
        let config = ClientConfig::new("postgres://localhost/app");
        assert_eq!(
            config.app_name, None,
            "a name is a claim, and a bare constructor should not make one"
        );
        let ClientConnection::Database(database) = &config.connection else {
            panic!("a bare configuration reaches the database: {config:?}");
        };
        assert_eq!(database.schema, DEFAULT_SCHEMA);
        assert!(
            !database.use_listen_notify,
            "a client polls unless told the application pushes notifications"
        );
        assert_eq!(config.outcome_poll_interval(), Duration::from_secs(1));
    }

    /// `use_listen_notify` decides whether a client starts its notification tasks. Off by
    /// default, so a client polls unless told the application pushes. CockroachDB declines them
    /// whatever the setting.
    #[tokio::test]
    async fn a_client_starts_notifications_only_when_asked() {
        let db = dbos_test_support::test_database().await;
        let default = Client::connect(ClientConfig::new(db.url()))
            .await
            .expect("connect failed");
        let opted_in = Client::connect(listening(db.url()))
            .await
            .expect("connect failed");

        let started = (
            default.db_connection().sysdb().is_pushing(),
            opted_in.db_connection().sysdb().is_pushing(),
        );
        default.close().await;
        opted_in.close().await;
        assert_eq!(
            started,
            (false, db.backend() == dbos_test_support::Backend::Postgres),
            "(default, opted in)"
        );
    }

    /// An opted-in client's `get_event` is woken by the application's notification.
    ///
    /// Once the client's listener delivers, its event waits look again only once a minute, so a
    /// wait that sees the event within the bound below was woken by a notification. The wait
    /// starts before the event is written; one that started after would find it on its first
    /// look and pass without proving anything, which the head start makes unlikely.
    #[tokio::test]
    async fn an_opted_in_client_is_woken_by_the_application() {
        let db = dbos_test_support::test_database().await;
        if db.backend() == dbos_test_support::Backend::Cockroach {
            return; // No LISTEN/NOTIFY, so nothing to be woken by.
        }
        let dbos = crate::DBOS::new(crate::Config {
            migrate: false,
            app_version: Some("1.0.0".to_owned()),
            ..crate::Config::new("client-wake-app", db.url())
        });
        let release = Arc::new(tokio::sync::Notify::new());
        let workflow = dbos
            .register_workflow("publish-later", {
                let release = Arc::clone(&release);
                move |()| {
                    let release = Arc::clone(&release);
                    async move {
                        release.notified().await;
                        crate::set_event("ready", &1u32).await?;
                        Ok::<(), Error>(())
                    }
                }
            })
            .unwrap();
        dbos.launch().await.expect("launch failed");

        let client = Client::connect(listening(db.url()))
            .await
            .expect("connect failed");
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        while !client.db_connection().sysdb().is_delivering()
            && std::time::Instant::now() < deadline
        {
            crate::rt::sleep(Duration::from_millis(50)).await;
        }
        let delivering = client.db_connection().sysdb().is_delivering();

        let handle = workflow.start(()).await.expect("start failed");
        let id = handle.workflow_id().to_owned();
        let waiting = crate::rt::spawn({
            let client = client.clone();
            async move {
                let started = std::time::Instant::now();
                let value = client
                    .get_event::<u32>(&id, "ready", Duration::from_secs(50))
                    .await;
                (value, started.elapsed())
            }
        });
        crate::rt::sleep(Duration::from_millis(200)).await;
        release.notify_one();
        let (value, elapsed) = waiting.await.expect("the wait panicked");

        client.close().await;
        dbos.shutdown().await;
        assert!(delivering, "the client's listener never proved it delivers");
        assert_eq!(value.expect("read failed"), Some(1));
        assert!(
            elapsed < Duration::from_secs(20),
            "took {elapsed:?}: the wait fell back to its re-read rather than being woken"
        );
    }

    #[test]
    fn a_client_s_application_name_is_held_to_the_shared_rule() {
        let named = |app_name: &str| ClientConfig {
            app_name: Some(app_name.to_owned()),
            ..ClientConfig::new("postgres://localhost/app")
        };
        assert!(named("my-app").validate().is_ok());
        for bad in ["ab", "My-App", "my app"] {
            let err = named(bad)
                .validate()
                .expect_err("the name should have been refused");
            assert!(err.to_string().contains("app_name"), "{err}");
        }
        assert!(
            ClientConfig::new("postgres://localhost/app")
                .validate()
                .is_ok(),
            "namelessness is a setting, not a missing name"
        );
    }

    #[test]
    fn validation_reports_a_missing_url_by_the_name_of_the_variable_that_sets_it() {
        let err = ClientConfig::new("").validate().unwrap_err();
        assert!(err.to_string().contains(SYSTEM_DATABASE_URL_ENV), "{err}");
    }

    /// An enterprise crate that is never asked for anything.
    struct Unused;

    impl crate::enterprise::EnterpriseProvider for Unused {}

    /// A client of `my-app` through the hosted Conductor.
    fn through_conductor() -> ClientConfig {
        ClientConfig::conductor("s3cret-key", "my-app", crate::Enterprise::new(Unused))
    }

    /// `config`'s connection through Conductor, with `change` applied.
    fn with_conductor(
        config: ClientConfig,
        change: impl FnOnce(&mut ClientConductor),
    ) -> ClientConfig {
        let ClientConnection::Conductor(mut conductor) = config.connection else {
            panic!("not a client through Conductor: {config:?}");
        };
        change(&mut conductor);
        ClientConfig {
            connection: ClientConnection::Conductor(conductor),
            ..config
        }
    }

    /// The URL `config` dials Conductor at.
    fn dialed(config: &ClientConfig, env: &Environment) -> String {
        let ClientConnection::Conductor(conductor) = &config.connection else {
            panic!("not a client through Conductor: {config:?}");
        };
        conductor.dial_url(env)
    }

    #[test]
    fn a_key_alone_reaches_the_hosted_conductor_on_dbos_domain_and_an_explicit_url_wins() {
        let config = through_conductor();
        assert_eq!(
            dialed(&config, &Environment::default()),
            "wss://cloud.dbos.dev/conductor/v1alpha1"
        );
        let staging = Environment {
            dbos_domain: Some("staging.dbos.dev".to_owned()),
            ..Environment::default()
        };
        assert_eq!(
            dialed(&config, &staging),
            "wss://staging.dbos.dev/conductor/v1alpha1"
        );
        let explicit = with_conductor(through_conductor(), |conductor| {
            conductor.url = Some("ws://localhost:8090/conductor/v1alpha1".to_owned());
        });
        assert_eq!(
            dialed(&explicit, &staging),
            "ws://localhost:8090/conductor/v1alpha1"
        );
        let blank_url = with_conductor(through_conductor(), |conductor| {
            conductor.url = Some("  ".to_owned());
        });
        assert_eq!(
            dialed(&blank_url, &Environment::default()),
            "wss://cloud.dbos.dev/conductor/v1alpha1"
        );
    }

    #[test]
    fn a_conductor_client_needs_a_key_and_a_valid_application_name() {
        through_conductor().validate().unwrap();
        let refused = |config: ClientConfig| config.validate().unwrap_err().to_string();
        let blank_key = with_conductor(through_conductor(), |conductor| {
            conductor.key = " ".to_owned();
            conductor.url = Some("ws://localhost:8090".to_owned());
        });
        assert!(
            refused(blank_key).contains("requires a ClientConductor::key and an app_name"),
            "a blank key"
        );
        let nameless = ClientConfig {
            app_name: None,
            ..through_conductor()
        };
        assert!(
            refused(nameless).contains("requires a ClientConductor::key and an app_name"),
            "a key without an application name"
        );
        let misnamed = ClientConfig {
            app_name: Some("My App".to_owned()),
            ..through_conductor()
        };
        assert!(refused(misnamed).contains("app_name"), "a bad name");
        let no_interval = ClientConfig {
            outcome_poll_interval: Some(Duration::ZERO),
            ..through_conductor()
        };
        assert!(
            refused(no_interval).contains("outcome_poll_interval"),
            "a zero interval"
        );
    }

    #[test]
    fn debug_prints_neither_the_key_nor_the_url_s_credentials() {
        let config = with_conductor(through_conductor(), |conductor| {
            conductor.url =
                Some("wss://user:pa55word@conductor.example/conductor/v1alpha1".to_owned());
        });
        let printed = format!("{config:?}");
        assert!(!printed.contains("s3cret-key"), "{printed}");
        assert!(!printed.contains("pa55word"), "{printed}");
        let options = ConductorClientOptions {
            url: "wss://user:pa55word@conductor.example".to_owned(),
            key: "s3cret-key".to_owned(),
            app_name: "my-app".to_owned(),
        };
        let printed = format!("{options:?}");
        assert!(!printed.contains("s3cret-key"), "{printed}");
        assert!(!printed.contains("pa55word"), "{printed}");
    }

    /// A client is meant to be cloned into whatever holds application state, and used from
    /// several tasks at once. That is a property of the type rather than of any method, so it is
    /// asserted by construction here rather than discovered at a call site.
    #[test]
    fn a_client_is_shareable() {
        fn assert_shareable<T: Send + Sync + Clone + std::fmt::Debug>() {}
        assert_shareable::<Client>();
    }
}
