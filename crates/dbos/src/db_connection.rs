//! The connection to the system database, and the settings every call through it carries.
//!
//! **What a [`Client`](crate::Client) is, and what an [`Executor`](crate::Executor) has.** Every
//! DBOS operation that is not *running a workflow* is a read or a write against the system
//! database plus three things that decide how it is spelled: which serializer encodes the
//! payloads, which application owns the rows, and how often a wait re-asks. That bundle is this
//! type. An executor is this **plus** everything execution needs — an executor id and an
//! application version to stamp claims with, a runtime to spawn onto, a registry snapshot, task
//! sets to shut down.
//!
//! Splitting it this way is what lets a client hold no executor: the operations both surfaces need
//! take what they use rather than a whole executor, so a client calls them with no executor in
//! sight.
//!
//! # `DbConnection`, not `Database`
//!
//! [`SystemDatabase`] is already a type here — the trait a backend implements, which exists so a
//! second one can be dropped in without its callers changing. A second name a word away from it
//! would make every mention of "the database" a question about which layer is meant. What this
//! type adds to that trait object is not another database; it is *how this process talks to the one
//! it has*, which is what a connection is.
//!
//! # Where its methods live
//!
//! An operation both surfaces need is an inherent method here, **written in the module that owns
//! its types** rather than in this one: the five queue operations are in [`queue`](crate::queue),
//! reading an event is in [`event`](crate::event), and awaiting an outcome another execution owns
//! is in [`workflow`](crate::workflow). That is already how this crate spreads `impl DBOS`, and it
//! keeps this module to what a connection *is* while each operation stays next to the types it
//! speaks in.
//!
//! It is also what keeps [`WorkflowHandle`](crate::WorkflowHandle) one type. A handle needs the
//! connection, the serializer and the poll interval, and none of the executing half — so it holds
//! an `Arc<DbConnection>`, and a handle from a client and a handle from a running application are
//! the same thing rather than two types a caller has to tell apart.

use std::sync::Arc;
use std::time::Duration;

use crate::checkpoint::StepWriter;
use crate::config::Config;
use crate::enterprise::{Enterprise, PostgresAccess};
use crate::external_storage::{ExternalStorage, ExternalStorageOptions, IsActiveWorkflow};
use crate::serialization::Serializer;
use crate::sysdb::types::StepCaller;
use crate::sysdb::{SystemDatabase, postgres};
use crate::{ClientConfig, ClientDatabase, Error, Result};

/// A connection to the system database, and the settings every call through it carries.
pub(crate) struct DbConnection {
    sysdb: Box<dyn SystemDatabase>,
    /// The pool behind `sysdb`, shared with it, kept to change what new connections log in with.
    /// See [`set_password`](Self::set_password).
    pool: sqlx::PgPool,
    serializer: Serializer,
    app_name: Option<String>,
    outcome_poll_interval: Duration,
    owner: Owner,
    /// Stores and loads external objects, when external stores are configured.
    external_storage: Option<Arc<dyn ExternalStorage>>,
}

/// Which of the two surfaces a connection was opened for.
///
/// The one thing a connection remembers about where it came from, and it is remembered for one
/// question: when a workflow awaits a handle whose connection is not its own, is that a mistake or
/// a client's call? Two instances of an application disagreeing is the mistake — each has a step
/// counter the other cannot see, and the caller meant one of them. A client is not a second
/// instance of anything: it has no executor and no counter, so a workflow reaching through one
/// records the call as a `DBOSClient.` step through its own connection.
///
/// Only a handle asks, which is why this is a flag on the connection rather than a second type: a
/// client's connection and an application's differ in the settings above and in nothing else a
/// call through them has to branch on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Owner {
    /// An [`Executor`](crate::Executor)'s: the connection an application runs its workflows
    /// through, with a step counter behind it.
    Application,
    /// A [`Client`](crate::Client)'s, which runs nothing.
    Client,
}

/// Builds the external storage over `sysdb`, which is closed if the enterprise crate refuses.
async fn build_external_storage(
    sysdb: &postgres::PostgresSystemDatabase,
    enterprise: &Enterprise,
    options: ExternalStorageOptions,
) -> Result<Arc<dyn ExternalStorage>> {
    let built = enterprise
        .provider()
        .external_storage(PostgresAccess::of(sysdb), options);
    if built.is_err() {
        sysdb.close().await;
    }
    built
}

/// What [`DbConnection::for_application`] opens.
pub(crate) struct ApplicationConnection {
    /// The connection the executor runs everything through.
    pub(crate) db_conn: DbConnection,
    /// The same database as a Postgres pool, for the enterprise crate's SQL. Only an application
    /// has one, because only an application hands an engine to the enterprise crate. See
    /// [`PostgresAccess`].
    pub(crate) postgres: PostgresAccess,
}

impl DbConnection {
    /// Connects for an application, migrating unless it was told not to.
    ///
    /// The executor's half of the connect: it takes an id, because an application's every
    /// statement is made by an identified process, and it may create and migrate the database
    /// because the application owns it.
    ///
    /// `app_name` is the **resolved** name — [`identity::resolve`](crate::identity::resolve)'s,
    /// not [`Config::app_name`](crate::Config::app_name)'s. On DBOS Cloud the deployment's
    /// `DBOS_APP_NAME` outranks whatever the application was built believing, and the name that
    /// stamps rows has to be the one that won.
    pub(crate) async fn for_application(
        config: &Config,
        executor_id: &str,
        app_name: &str,
        storage_enterprise: Option<Enterprise>,
        is_active_workflow: IsActiveWorkflow,
    ) -> Result<ApplicationConnection> {
        let sysdb = postgres::PostgresSystemDatabase::connect(&postgres::Config {
            url: &config.database_url,
            max_connections: config.max_connections,
            use_listen_notify: config.use_listen_notify,
            idle_transaction_timeout: config.idle_transaction_timeout,
            migrate: config.migrate,
            settings: postgres::Settings {
                schema: &config.schema,
                executor_id: Some(executor_id),
                application_name: Some(app_name),
                polling_concurrency: config.polling_concurrency,
                notification_coalesce: config.notification_coalesce,
                ..postgres::Settings::default()
            },
        })
        .await
        .map_err(Error::from_sysdb)?;

        let external_storage = match storage_enterprise {
            Some(enterprise) => {
                let options = ExternalStorageOptions {
                    stores: config.external_stores.shared(),
                    is_active_workflow: Some(is_active_workflow),
                };
                Some(build_external_storage(&sysdb, &enterprise, options).await?)
            }
            None => None,
        };

        Ok(ApplicationConnection {
            postgres: PostgresAccess::of(&sysdb),
            db_conn: Self {
                pool: sysdb.pool().clone(),
                sysdb: Box::new(sysdb),
                serializer: config.serializer.clone(),
                app_name: Some(app_name.to_owned()),
                outcome_poll_interval: config.outcome_poll_interval(),
                owner: Owner::Application,
                external_storage,
            },
        })
    }

    /// Connects for a [`Client`](crate::Client), which owns nothing here.
    ///
    /// The differences from [`for_application`](Self::for_application) are the whole of what a
    /// client is:
    ///
    /// - **No executor id.** A client claims no workflow, so there is no process for the column to
    ///   name and no statement of its is made on one's behalf.
    /// - **It does not migrate**, and does not create the database either. A client is a guest:
    ///   the system database must already have been created by a DBOS application, and an
    ///   operator's tool that can rewrite the schema it is inspecting is a tool that can
    ///   break the application it was pointed at. There is no knob:
    ///   [`ClientConfig`] has no `migrate` field to set.
    ///   It does **verify**, because that is what this crate's `migrate: false` means:
    ///   a schema that is missing or behind what this build's queries are written against fails
    ///   here, naming the version it found, instead of surfacing as a confusing SQL error on the
    ///   first real call.
    /// - **The application name may be absent**, which no application's may be. A nameless client
    ///   writes unclaimed rows and reads across every application.
    /// - **Notifications are opt-in.** The listener and notifier start only when
    ///   [`ClientDatabase::use_listen_notify`] is on, and it is off by default. A client can't tell
    ///   whether the application's executors push notifications, and a listening client's event
    ///   waits re-read only once a minute, so against executors that don't push they stall.
    ///   Polling every second is correct against any application.
    pub(crate) async fn for_client(
        config: &ClientConfig,
        database: &ClientDatabase,
    ) -> Result<Self> {
        config.validate()?;

        let sysdb = postgres::PostgresSystemDatabase::connect(&postgres::Config {
            url: &database.url,
            max_connections: database.max_connections,
            use_listen_notify: database.use_listen_notify,
            idle_transaction_timeout: database.idle_transaction_timeout,
            migrate: false,
            settings: postgres::Settings {
                schema: &database.schema,
                executor_id: None,
                application_name: config.app_name.as_deref(),
                polling_concurrency: database.polling_concurrency,
                notification_coalesce: database.notification_coalesce,
                ..postgres::Settings::default()
            },
        })
        .await
        .map_err(Error::from_sysdb)?;

        let external_storage = match &database.enterprise {
            Some(enterprise) if !database.external_stores.is_empty() => {
                let options = ExternalStorageOptions {
                    stores: database.external_stores.shared(),
                    is_active_workflow: None,
                };
                Some(build_external_storage(&sysdb, enterprise, options).await?)
            }
            _ => None,
        };

        tracing::info!(
            app_name = config.app_name.as_deref().unwrap_or("<none>"),
            "DBOS client connected"
        );

        Ok(Self {
            pool: sysdb.pool().clone(),
            sysdb: Box::new(sysdb),
            serializer: config.serializer.clone(),
            app_name: config.app_name.clone(),
            outcome_poll_interval: config.outcome_poll_interval(),
            owner: Owner::Client,
            external_storage,
        })
    }

    /// The system database itself.
    pub(crate) fn sysdb(&self) -> &dyn SystemDatabase {
        &*self.sysdb
    }

    /// How payloads are encoded on their way in and out.
    pub(crate) fn serializer(&self) -> &Serializer {
        &self.serializer
    }

    /// The system database's view of a call recorded as a step: the ids, the calling execution's
    /// token, and this connection's serializer to record the call's result in.
    ///
    /// The result is a checkpoint only this SDK replays, so it is written in the configured
    /// serializer, as a step's output is.
    pub(crate) fn step_caller<'a>(
        &'a self,
        caller: Option<StepWriter<'a>>,
    ) -> Option<StepCaller<'a>> {
        caller.map(|caller| StepCaller {
            workflow_id: caller.workflow_id,
            step_id: caller.step_id,
            codec: &self.serializer,
            owner_xid: caller.owner_xid,
        })
    }

    /// The application whose rows this handle owns, or `None` for a nameless one.
    ///
    /// A nameless handle writes *unclaimed* rows, which belong to every application, and reads
    /// across all of them. Only a [`Client`](crate::Client) can be one:
    /// [`Config::app_name`](crate::Config::app_name) is required and validated, so an application
    /// always has a name.
    pub(crate) fn app_name(&self) -> Option<&str> {
        self.app_name.as_deref()
    }

    /// How often a caller waiting on a workflow it does not own asks whether it has finished.
    pub(crate) fn outcome_poll_interval(&self) -> Duration {
        self.outcome_poll_interval
    }

    /// The external storage, when external stores are configured.
    pub(crate) fn external_storage(&self) -> Option<&Arc<dyn ExternalStorage>> {
        self.external_storage.as_ref()
    }

    /// Which surface this connection was opened for. See [`Owner`].
    pub(crate) fn owner(&self) -> Owner {
        self.owner
    }

    /// Releases the connections, the listener and the notifier.
    ///
    /// Idempotent, and on this type rather than on its holders because the connection is what is
    /// being closed: [`DBOS::shutdown`](crate::DBOS::shutdown) reaches it after stopping the
    /// workflows an executor was running, and [`Client::close`](crate::Client::close) reaches it
    /// with nothing to stop first.
    pub(crate) async fn close(&self) {
        self.sysdb.close().await;
    }

    /// Sets the password every system-database connection opened from now on logs in with.
    ///
    /// Connections already open are left alone: a server checks a password when a session starts,
    /// not afterwards, so they stay valid until the pool retires them. That is what makes a
    /// short-lived credential workable — an IAM or Entra token is fetched, handed here, and
    /// replaced before it expires, and no connection is ever torn down to do it.
    pub(crate) fn set_password(&self, password: &str) {
        let options = (*self.pool.connect_options()).clone().password(password);
        self.pool.set_connect_options(options);
    }
}

impl std::fmt::Debug for DbConnection {
    /// Hand-written because a `dyn SystemDatabase` is not `Debug` and should not become so: the
    /// trait exists to keep a driver type out of the engine, and a `Debug` bound would put one back
    /// in through the derive. The connection URL is deliberately not among the fields — see
    /// [`DBOS`](crate::DBOS)'s own `Debug`.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DbConnection")
            .field("app_name", &self.app_name)
            .field("serializer", &self.serializer)
            .finish_non_exhaustive()
    }
}
