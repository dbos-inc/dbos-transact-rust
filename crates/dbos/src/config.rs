//! How to reach and configure a [`DBOS`](crate::DBOS) instance.

use std::time::Duration;

use crate::serialization::Serializer;
use crate::sysdb::DEFAULT_SCHEMA;

/// Environment variable naming the system database, which [`Config::from_env`] and
/// [`ClientConfig::from_env`](crate::ClientConfig::from_env) read.
pub const SYSTEM_DATABASE_URL_ENV: &str = "DBOS_SYSTEM_DATABASE_URL";

/// Everything a [`DBOS`](crate::DBOS) instance needs.
///
/// Constructed with [`Config::new`] or [`Config::from_env`] and adjusted by functional update:
///
/// ```no_run
/// # use dbos::Config;
/// let config = Config { max_connections: 20, ..Config::from_env("my-app") };
/// ```
///
/// **Deliberately not `#[non_exhaustive]`.** That attribute forbids struct-literal construction
/// from other crates entirely, functional update included, which is exactly the form above. Adding
/// a field stays source-compatible for every caller who wrote `..Config::new(..)`, so the
/// convention is documented rather than enforced.
#[derive(Clone, PartialEq, Eq)]
pub struct Config {
    /// Names this application among those sharing the system database.
    ///
    /// Load-bearing rather than cosmetic: it is the ownership key stamped on every row this
    /// instance writes, it mixes into the application version, and Conductor addresses an
    /// application by it. Three to 256 characters of lowercase letters, digits, dashes and
    /// underscores, checked at [`launch`](crate::DBOS::launch).
    pub app_name: String,

    /// Connection URL for the system database.
    pub database_url: String,

    /// Maximum pooled connections.
    ///
    /// At least 3, or 2 with [`use_listen_notify`](Self::use_listen_notify) off, and
    /// [`launch`](crate::DBOS::launch) refuses fewer. An executor can keep two for itself, one
    /// listening for notifications and one holding the background jobs' lock, and everything else
    /// shares the rest. One connected to DBOS Conductor can keep more, which raises the minimum.
    pub max_connections: u32,

    /// Schema holding the DBOS tables.
    ///
    /// Deployment-wide: every application sharing a database has to agree on it.
    pub schema: String,

    /// Identifies this process among the executors sharing the database.
    ///
    /// Resolved like [`app_version`](Self::app_version) and with the same precedence: this wins
    /// over [`EXECUTOR_ID_ENV`](crate::EXECUTOR_ID_ENV) off DBOS Cloud and loses to it on, and
    /// when neither says anything the executor is `"local"`, the id other SDKs sharing the
    /// database also default to.
    pub executor_id: Option<String>,

    /// The version of the application's code.
    ///
    /// **Nothing computes one.** Falling back to a hash of the application's code does not work
    /// here: in Rust the only thing to hash is the executable, and a Rust build is not
    /// reproducible, so the version would move under a rebuild that changed nothing — stranding the
    /// previous run's `PENDING` rows with an executor that no longer exists, after hashing tens of
    /// megabytes at every launch to get there. A version has to come from somewhere, so
    /// [`launch`](crate::DBOS::launch) fails when neither this nor `DBOS__APPVERSION` gives it one.
    ///
    /// `None` here therefore means "whatever the environment says", not "work it out". The
    /// precedence is resolved at launch: this wins over
    /// [`APP_VERSION_ENV`](crate::APP_VERSION_ENV), except on DBOS Cloud
    /// ([`CLOUD_ENV`](crate::CLOUD_ENV)), where the deployment's variable wins over whatever the
    /// application was built believing.
    ///
    /// What to put here: `env!("CARGO_PKG_VERSION")` for an application that ships as a crate, or
    /// the commit sha for a deployment that ships per commit. A workflow is only run by an
    /// executor running the version that started it: an executor on another version can
    /// re-enqueue it on recovery, but does not run it. That is what makes a rolling deploy safe —
    /// so the value should change exactly when the code changed in a way that matters.
    ///
    /// Setting this at all is what takes the choice away from `DBOS__APPVERSION`: the variable
    /// applies only where the field is `None`. On DBOS Cloud the deployment wins either way.
    pub app_version: Option<String>,

    /// How payloads are encoded, by default: the built-in `rust_serde`, or the application's own
    /// [`CustomSerializer`](crate::CustomSerializer).
    pub serializer: Serializer,

    /// Whether to use LISTEN/NOTIFY rather than polling.
    ///
    /// Set it alike in every executor sharing the database. One with it off doesn't announce the
    /// events it sets, so a [`get_event`](crate::get_event) in one with it on can take up to a
    /// minute to see them. Whether messages are announced, which slows [`recv`](crate::recv) the
    /// same way when they aren't, is fixed by the setting of whichever process first migrates the
    /// database.
    ///
    /// CockroachDB has no LISTEN/NOTIFY and forces polling whatever this says.
    pub use_listen_notify: bool,

    /// Whether [`launch`](crate::DBOS::launch) brings the schema up to date.
    ///
    /// Off suits an application whose database is migrated by a deployment step instead.
    pub migrate: bool,

    /// How many polling reads may run at once: half the pool by default; see
    /// [`PollingConcurrency`](crate::PollingConcurrency).
    pub polling_concurrency: crate::PollingConcurrency,

    /// How often a caller waiting on a workflow it does not own asks whether it has finished.
    ///
    /// `None` is one second. Workflow completion has no wakeup anywhere — no channel carries it
    /// and no trigger publishes it — so looking is the only way to learn a status changed.
    ///
    /// Zero is rejected rather than treated as "as fast as possible": it is a busy loop against
    /// the database, never something a caller means.
    pub outcome_poll_interval: Option<Duration>,

    /// Which queues this process dequeues from. `None` is all of them.
    ///
    /// **Configuration rather than a runtime call.** The supervisor intersects this with what it
    /// reads from the `queues` table on every sweep, so the dynamic half — a queue registered
    /// later, or deleted — comes for free without a second way to change the set.
    ///
    /// What it is for: splitting one application's queues across differently-shaped processes.
    /// A worker fleet sized for slow media jobs and one sized for fast API calls share a database
    /// and a code base, and neither should drain the other's backlog.
    ///
    /// `Some(vec![])` listens to **nothing**, and is not the same as `None`. It is a real setting
    /// — a process that enqueues and never runs anything. An empty list never means "all": the
    /// option carries that meaning, so the two cannot be confused.
    ///
    /// [`INTERNAL_QUEUE`](crate::sysdb::INTERNAL_QUEUE) is always dequeued from, whatever this
    /// says. It is where `resume`, `fork` and recovery put work, so filtering it out would strand
    /// them with no way to notice.
    pub listen_queues: Option<Vec<String>>,

    /// How long a written key waits for company before a wakeup is pushed for it.
    ///
    /// `None` is ten milliseconds. `Some(Duration::ZERO)` is meaningful and *not* rejected — it
    /// turns coalescing off, which is a push per write. That is the one duration here where zero
    /// is a setting rather than a mistake.
    pub notification_coalesce: Option<Duration>,

    /// How long a system-database connection may sit idle inside an open transaction before the
    /// server ends its session.
    ///
    /// Sixty seconds by default; see [`IdleTransactionTimeout`](crate::IdleTransactionTimeout).
    pub idle_transaction_timeout: crate::IdleTransactionTimeout,

    /// How often the scheduler re-reads the schedules table for schedules created, changed,
    /// paused or deleted since its last look.
    ///
    /// `None` is thirty seconds. For the first minute after launch the scheduler looks at least
    /// once a second whatever this says, so a schedule created at startup starts promptly. Zero is
    /// rejected: it would re-read the table continuously.
    pub scheduler_polling_interval: Option<Duration>,

    /// The key to connect to DBOS Conductor with, or `None` not to connect.
    ///
    /// With a key, each launch runs under a fresh UUID executor id, replacing a configured one with
    /// a warning, and leaves recovery to Conductor. A blank key is no key. Not read on DBOS Cloud,
    /// which supplies its own Conductor settings.
    pub conductor_key: Option<String>,

    /// The Transact Enterprise key: the key that entitles this application's organization to the
    /// enterprise features its configuration turns on. `None` falls back to
    /// [`conductor_key`](Self::conductor_key).
    ///
    /// When a configuration turns on an enterprise feature, [`launch`](crate::DBOS::launch) first
    /// asks DBOS Conductor, at [`conductor_url`](Self::conductor_url), whether the key's
    /// organization is entitled to it, and refuses to start if not. Not asked on DBOS Cloud. A
    /// blank key is no key, and surrounding whitespace, such as the newline a secret file ends
    /// in, is not part of it.
    pub transact_enterprise_key: Option<String>,

    /// Conductor's websocket URL. `None` is the hosted Conductor,
    /// `wss://cloud.dbos.dev/conductor/v1alpha1`, on `DBOS_DOMAIN` if that is set. A blank URL is
    /// no URL. Printed with `Debug`, credentials in it are masked: everything between the scheme
    /// and the last `@` becomes `***`.
    pub conductor_url: Option<String>,

    /// What this executor reports about itself to Conductor, shown beside it in the Console.
    pub conductor_executor_metadata: Option<serde_json::Map<String, serde_json::Value>>,

    /// Whether Conductor is sent workflow metadata only: no inputs, outputs, events, messages,
    /// stream values or error messages.
    pub conductor_metadata_only_mode: bool,

    /// The enterprise crate, as `Some(dbos_enterprise::enterprise())`. Launch fails without it
    /// when Conductor is configured.
    pub enterprise: Option<crate::Enterprise>,

    /// Whether every workflow is auto-upgraded unless it opts out with
    /// [`WorkflowOptions::auto_upgrade`](crate::WorkflowOptions::auto_upgrade). A Transact
    /// Enterprise feature.
    pub auto_upgrade: bool,

    /// How often auto upgrade runs. `None` is thirty seconds; zero is refused.
    pub auto_upgrade_interval: Option<Duration>,

    /// How long the latest version must have been the latest before auto upgrade re-enqueues
    /// `PENDING` workflows of older versions. Zero, the default, waits for nothing.
    pub auto_upgrade_grace_period: Duration,

    /// Whether a workflow may suspend while it waits, with
    /// [`recv_suspend`](crate::recv_suspend), [`sleep_suspend`](crate::sleep_suspend),
    /// [`result_suspend`](crate::WorkflowHandle::result_suspend) and
    /// [`select_workflow_suspend`](crate::select_workflow_suspend). A Transact Enterprise feature,
    /// which needs [`enterprise`](Self::enterprise).
    ///
    /// **Turning it off fails the workflows that use it.** With it off, a workflow that reaches one
    /// of those calls gets [`Error::Config`](crate::Error::Config), on a replay too, even of a wait
    /// that is over, and returning that ends it `ERROR`.
    ///
    /// Set it alike on every executor of an application. One executor of each application version
    /// re-enqueues the application's suspended workflows, and while every one of those has this off,
    /// they stay suspended.
    pub suspend_mode: bool,

    /// Where [`store_external_object`](crate::store_external_object) keeps objects, each store
    /// with its own ID. None by default. A Transact Enterprise feature: launch fails without
    /// [`enterprise`](Self::enterprise).
    pub external_stores: crate::ExternalStores,
}

/// Hand-written so that no password, Conductor key, Transact Enterprise key, or credentials in
/// the Conductor URL are printed.
impl std::fmt::Debug for Config {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let Self {
            app_name,
            database_url,
            max_connections,
            schema,
            executor_id,
            app_version,
            serializer,
            use_listen_notify,
            migrate,
            polling_concurrency,
            outcome_poll_interval,
            listen_queues,
            notification_coalesce,
            idle_transaction_timeout,
            scheduler_polling_interval,
            conductor_key,
            transact_enterprise_key,
            conductor_url,
            conductor_executor_metadata,
            conductor_metadata_only_mode,
            enterprise,
            auto_upgrade,
            auto_upgrade_interval,
            auto_upgrade_grace_period,
            suspend_mode,
            external_stores,
        } = self;
        f.debug_struct("Config")
            .field("app_name", app_name)
            .field("database_url", &crate::sysdb::masked_url(database_url))
            .field("max_connections", max_connections)
            .field("schema", schema)
            .field("executor_id", executor_id)
            .field("app_version", app_version)
            .field("serializer", serializer)
            .field("use_listen_notify", use_listen_notify)
            .field("migrate", migrate)
            .field("polling_concurrency", polling_concurrency)
            .field("outcome_poll_interval", outcome_poll_interval)
            .field("listen_queues", listen_queues)
            .field("notification_coalesce", notification_coalesce)
            .field("idle_transaction_timeout", idle_transaction_timeout)
            .field("scheduler_polling_interval", scheduler_polling_interval)
            .field(
                "conductor_key",
                &crate::identity::redacted(conductor_key.as_deref()),
            )
            .field(
                "transact_enterprise_key",
                &crate::identity::redacted(transact_enterprise_key.as_deref()),
            )
            .field(
                "conductor_url",
                &conductor_url
                    .as_deref()
                    .map(crate::identity::without_credentials),
            )
            .field("conductor_executor_metadata", conductor_executor_metadata)
            .field("conductor_metadata_only_mode", conductor_metadata_only_mode)
            .field("enterprise", enterprise)
            .field("auto_upgrade", auto_upgrade)
            .field("auto_upgrade_interval", auto_upgrade_interval)
            .field("auto_upgrade_grace_period", auto_upgrade_grace_period)
            .field("suspend_mode", suspend_mode)
            .field("external_stores", external_stores)
            .finish()
    }
}

impl Config {
    /// A configuration with the defaults, for an application named `app_name`, reaching the
    /// database at `database_url`.
    ///
    /// Leaves [`app_version`](Self::app_version) unset, which means launch takes it from
    /// `DBOS__APPVERSION` and fails if that is unset too.
    pub fn new(app_name: impl Into<String>, database_url: impl Into<String>) -> Self {
        Self {
            app_name: app_name.into(),
            app_version: None,
            database_url: database_url.into(),
            max_connections: 10,
            schema: DEFAULT_SCHEMA.to_owned(),
            executor_id: None,
            serializer: Serializer::default(),
            use_listen_notify: true,
            migrate: true,
            polling_concurrency: crate::PollingConcurrency::Default,
            outcome_poll_interval: None,
            listen_queues: None,
            notification_coalesce: None,
            idle_transaction_timeout: crate::IdleTransactionTimeout::Default,
            scheduler_polling_interval: None,
            conductor_key: None,
            transact_enterprise_key: None,
            conductor_url: None,
            conductor_executor_metadata: None,
            conductor_metadata_only_mode: false,
            enterprise: None,
            auto_upgrade: false,
            auto_upgrade_interval: None,
            auto_upgrade_grace_period: Duration::ZERO,
            suspend_mode: false,
            external_stores: crate::ExternalStores::default(),
        }
    }

    /// [`Config::new`], taking the database URL from [`SYSTEM_DATABASE_URL_ENV`].
    ///
    /// That variable and no other. The identity variables — `DBOS__APPVERSION`, `DBOS__VMID`,
    /// `DBOS__CLOUD` and `DBOS__APPID` — carry two underscores because they are DBOS Cloud's to
    /// set, and `DBOS_APP_NAME` is a deployment's too; an end user *may* set them, but a
    /// configuration is not the layer that reads them. Launch is, so that a `Config` written by
    /// hand and one from here resolve to the same identity.
    ///
    /// A missing or empty `DBOS_SYSTEM_DATABASE_URL` leaves [`database_url`](Self::database_url)
    /// empty rather than failing here, so that a caller who sets it afterwards is not forced
    /// through an error path. [`launch`](crate::DBOS::launch) is where an empty URL is reported,
    /// which is also where it would have failed anyway.
    pub fn from_env(app_name: impl Into<String>) -> Self {
        Self::new(
            app_name,
            std::env::var(SYSTEM_DATABASE_URL_ENV).unwrap_or_default(),
        )
    }

    /// Checks what can be checked before anything is connected.
    ///
    /// Not the identity — the name, version and executor id are resolved against the environment
    /// at launch, and [`identity`](crate::identity) is what validates the values that resolution
    /// arrives at rather than the ones the configuration happened to carry.
    pub(crate) fn validate(&self) -> crate::Result<()> {
        if self.database_url.is_empty() {
            return Err(crate::Error::Config(format!(
                "no database URL: set `database_url`, or the {SYSTEM_DATABASE_URL_ENV} environment \
                 variable if the configuration came from `Config::from_env`"
            )));
        }
        if self.schema.is_empty() {
            return Err(crate::Error::Config("`schema` cannot be empty".to_owned()));
        }
        // Unlike `notification_coalesce`, where zero turns coalescing off and is a setting, a zero
        // poll interval is a busy loop against the database rather than a faster answer.
        if self.outcome_poll_interval == Some(Duration::ZERO) {
            return Err(crate::Error::Config(
                "`outcome_poll_interval` cannot be zero".to_owned(),
            ));
        }
        if self.scheduler_polling_interval == Some(Duration::ZERO) {
            return Err(crate::Error::Config(
                "`scheduler_polling_interval` cannot be zero".to_owned(),
            ));
        }
        if self.auto_upgrade_interval == Some(Duration::ZERO) {
            return Err(crate::Error::Config(
                "`auto_upgrade_interval` cannot be zero".to_owned(),
            ));
        }
        self.idle_transaction_timeout
            .validate()
            .map_err(|error| crate::Error::Config(error.to_string()))?;
        self.external_stores.validate()?;
        self.serializer.validate()
    }

    /// Checks that the pool has a connection to spare beside those an executor keeps: one for the
    /// background jobs' lock, one for the notification listener, and `enterprise_kept`, the
    /// registered enterprise crate's.
    ///
    /// Apart from [`validate`](Self::validate) because whether that crate keeps any depends on the
    /// environment too.
    pub(crate) fn validate_pool(&self, enterprise_kept: u32) -> crate::Result<()> {
        validate_max_connections(
            self.max_connections,
            1 + enterprise_kept,
            self.use_listen_notify,
        )
    }

    /// How often an adopting caller looks, resolved.
    pub(crate) fn outcome_poll_interval(&self) -> Duration {
        self.outcome_poll_interval
            .unwrap_or(DEFAULT_OUTCOME_POLL_INTERVAL)
    }

    /// How often the scheduler re-reads the schedules table, resolved.
    pub(crate) fn scheduler_polling_interval(&self) -> Duration {
        self.scheduler_polling_interval
            .unwrap_or(DEFAULT_SCHEDULER_POLLING_INTERVAL)
    }

    /// How often auto upgrade runs, resolved.
    pub(crate) fn auto_upgrade_interval(&self) -> Duration {
        self.auto_upgrade_interval
            .unwrap_or(DEFAULT_AUTO_UPGRADE_INTERVAL)
    }
}

/// Refuses a pool with no connection to spare once the engine has taken those it keeps: `kept`,
/// and one more for the notification listener if `use_listen_notify` is on.
///
/// **A pool that small hangs rather than fails.** Whatever waits for a connection waits for one
/// that is never given back, and a wait that times out reads as a connection failure, which is
/// retried without limit.
///
/// The same for every database, though CockroachDB takes neither connection, so that a
/// configuration that works on one works on the other.
pub(crate) fn validate_max_connections(
    max_connections: u32,
    kept: u32,
    use_listen_notify: bool,
) -> crate::Result<()> {
    let minimum = kept + u32::from(use_listen_notify) + 1;
    if max_connections >= minimum {
        return Ok(());
    }
    let reason = if minimum > 1 {
        ": DBOS keeps connections open for itself, and needs one to spare"
    } else {
        ""
    };
    Err(crate::Error::Config(format!(
        "`max_connections` is {max_connections}, and must be at least {minimum}{reason}"
    )))
}

/// How often auto upgrade runs when nothing else is configured.
pub(crate) const DEFAULT_AUTO_UPGRADE_INTERVAL: Duration = Duration::from_secs(30);

/// How often the scheduler re-reads the schedules table when nothing else is configured.
pub(crate) const DEFAULT_SCHEDULER_POLLING_INTERVAL: Duration = Duration::from_secs(30);

/// How often a workflow's outcome is polled when nothing else is configured.
pub(crate) const DEFAULT_OUTCOME_POLL_INTERVAL: Duration = Duration::from_secs(1);

#[cfg(test)]
mod tests {
    use super::*;

    /// The name is public contract, read by both `from_env` constructors, so it is pinned as a
    /// literal rather than compared with itself.
    #[test]
    fn the_system_database_url_is_read_from_dbos_system_database_url() {
        assert_eq!(SYSTEM_DATABASE_URL_ENV, "DBOS_SYSTEM_DATABASE_URL");
    }

    #[test]
    fn validation_reports_a_missing_url_by_the_name_of_the_variable_that_sets_it() {
        let err = Config::new("app", "").validate().unwrap_err();
        assert!(err.to_string().contains(SYSTEM_DATABASE_URL_ENV), "{err}");
    }

    #[test]
    fn a_zero_outcome_poll_interval_is_a_busy_loop_and_is_refused() {
        let config = |outcome_poll_interval| Config {
            outcome_poll_interval,
            ..Config::new("app", "postgres://x")
        };
        assert_eq!(
            config(None).outcome_poll_interval(),
            Duration::from_secs(1),
            "the default polling interval"
        );
        assert_eq!(
            config(Some(Duration::from_millis(250))).outcome_poll_interval(),
            Duration::from_millis(250)
        );

        let err = config(Some(Duration::ZERO)).validate().unwrap_err();
        assert!(
            err.to_string().contains("outcome_poll_interval"),
            "unlike `notification_coalesce`, zero here is not a setting: {err}"
        );
    }

    /// The server takes a 32-bit count of milliseconds, so anything longer is refused here rather
    /// than failing every connection, and a zero timeout is refused rather than read as the
    /// server's setting, which has its own variant.
    #[test]
    fn an_idle_transaction_timeout_out_of_the_servers_range_is_refused() {
        use crate::IdleTransactionTimeout::{After, ServerSetting};
        let config = |idle_transaction_timeout| Config {
            idle_transaction_timeout,
            app_version: Some("v1".to_owned()),
            ..Config::new("app", "postgres://x")
        };
        assert!(config(ServerSetting).validate().is_ok());
        assert!(
            config(After(crate::IdleTransactionTimeout::MAX))
                .validate()
                .is_ok()
        );
        for refused in [Duration::ZERO, Duration::from_millis(i32::MAX as u64 + 1)] {
            let err = config(After(refused)).validate().unwrap_err();
            assert!(
                err.to_string().contains("idle_transaction_timeout"),
                "{err}"
            );
        }
    }

    #[test]
    fn debug_masks_the_database_password_and_hides_the_conductor_key() {
        let config = Config {
            conductor_key: Some("conductor-secret".to_owned()),
            ..Config::new("app", "postgres://user:db-secret@host/db")
        };
        let printed = format!("{config:?}");
        assert!(!printed.contains("db-secret"), "{printed}");
        assert!(!printed.contains("conductor-secret"), "{printed}");
        // Where the connection goes is kept: it is what a log reader needs.
        assert!(printed.contains("postgres://user:***@host/db"), "{printed}");
    }

    #[test]
    fn the_keys_are_unset_by_default() {
        for config in [Config::new("app", "postgres://x"), Config::from_env("app")] {
            assert_eq!(config.conductor_key, None);
            assert_eq!(config.transact_enterprise_key, None);
        }
    }

    #[test]
    fn debug_hides_both_keys_and_prints_a_blank_one_as_unset() {
        let config = Config {
            conductor_key: Some("conductor-key".to_owned()),
            transact_enterprise_key: Some("enterprise-key".to_owned()),
            ..Config::new("app", "postgres://x")
        };
        let printed = format!("{config:?}");
        assert!(!printed.contains("conductor-key"), "{printed}");
        assert!(!printed.contains("enterprise-key"), "{printed}");
        assert!(
            printed.contains(r#"conductor_key: "<redacted>""#),
            "{printed}"
        );
        assert!(
            printed.contains(r#"transact_enterprise_key: "<redacted>""#),
            "{printed}"
        );

        for blank in [None, Some(""), Some(" "), Some("\n")] {
            let config = Config {
                conductor_key: blank.map(str::to_owned),
                transact_enterprise_key: blank.map(str::to_owned),
                ..Config::new("app", "postgres://x")
            };
            let printed = format!("{config:?}");
            assert!(printed.contains(r#"conductor_key: "<unset>""#), "{printed}");
            assert!(
                printed.contains(r#"transact_enterprise_key: "<unset>""#),
                "{printed}"
            );
        }
    }

    #[test]
    fn debug_masks_credentials_in_the_conductor_url() {
        let printed = |url: &str| {
            format!(
                "{:?}",
                Config {
                    conductor_url: Some(url.to_owned()),
                    ..Config::new("app", "postgres://localhost/db")
                }
            )
        };
        let text = printed("wss://user:secret@conductor.example.com/conductor/v1alpha1");
        assert!(!text.contains("secret"), "{text}");
        assert!(!text.contains("user"), "{text}");
        assert!(
            text.contains(
                r#"conductor_url: Some("wss://***@conductor.example.com/conductor/v1alpha1")"#
            ),
            "{text}"
        );
        // Even with a raw `@` or `/` in the password.
        for url in [
            "wss://user:p@secret@host/conductor/v1alpha1",
            "ws://user:pa/secret@host/x",
        ] {
            let text = printed(url);
            assert!(!text.contains("secret"), "{text}");
            assert!(!text.contains("user"), "{text}");
        }
        assert!(
            printed("ws://user:p@secret@host/x")
                .contains(r#"conductor_url: Some("ws://***@host/x")"#)
        );
        // With no scheme, everything up to the last `@` is masked.
        let text = printed("user:secret@host:8090");
        assert!(
            text.contains(r#"conductor_url: Some("***@host:8090")"#),
            "{text}"
        );
        // With no credentials, the URL is printed as written.
        let text = printed("ws://localhost:8090");
        assert!(
            text.contains(r#"conductor_url: Some("ws://localhost:8090")"#),
            "{text}"
        );
    }

    /// Auto upgrade is off by default, runs every thirty seconds, and waits out no grace period.
    #[test]
    fn auto_upgrade_defaults_to_off_every_thirty_seconds_with_no_grace_period() {
        for config in [Config::new("app", "postgres://x"), Config::from_env("app")] {
            assert!(!config.auto_upgrade);
            assert_eq!(config.auto_upgrade_interval, None);
            assert_eq!(config.auto_upgrade_interval(), Duration::from_secs(30));
            assert_eq!(config.auto_upgrade_grace_period, Duration::ZERO);
        }
    }

    /// A zero interval is a busy loop and is refused; any other interval and any grace period,
    /// zero included, are taken as given.
    #[test]
    fn a_zero_auto_upgrade_interval_is_refused() {
        let config = |auto_upgrade_interval, auto_upgrade_grace_period| Config {
            auto_upgrade: true,
            auto_upgrade_interval,
            auto_upgrade_grace_period,
            ..Config::new("app", "postgres://x")
        };
        let err = config(Some(Duration::ZERO), Duration::ZERO)
            .validate()
            .unwrap_err();
        assert!(matches!(err, crate::Error::Config(_)), "{err}");
        assert!(err.to_string().contains("auto_upgrade_interval"), "{err}");

        for grace in [
            Duration::ZERO,
            Duration::from_millis(1),
            Duration::from_secs(3600),
        ] {
            let accepted = config(Some(Duration::from_millis(1)), grace);
            accepted.validate().unwrap();
            assert_eq!(accepted.auto_upgrade_interval(), Duration::from_millis(1));
        }
    }

    /// Each pool one short of the minimum is refused, in an error that says what would do, and the
    /// minimum is accepted.
    #[test]
    fn a_pool_too_small_to_run_an_executor_is_refused() {
        let validate_with = |max_connections, use_listen_notify, enterprise_kept| {
            Config {
                max_connections,
                use_listen_notify,
                ..Config::new("app", "postgres://x")
            }
            .validate_pool(enterprise_kept)
        };
        let validate = |max_connections, use_listen_notify| {
            validate_with(max_connections, use_listen_notify, 0)
        };

        let err = validate(2, true).unwrap_err();
        assert!(matches!(err, crate::Error::Config(_)), "{err}");
        assert!(
            err.to_string()
                .contains("`max_connections` is 2, and must be at least 3:"),
            "{err}"
        );
        validate(3, true).unwrap();

        let err = validate(1, false).unwrap_err();
        assert!(matches!(err, crate::Error::Config(_)), "{err}");
        assert!(
            err.to_string()
                .contains("`max_connections` is 1, and must be at least 2:"),
            "{err}"
        );
        validate(2, false).unwrap();

        validate(0, true).unwrap_err();
        validate(0, false).unwrap_err();

        let err = validate_with(3, true, 1).unwrap_err();
        assert!(
            err.to_string().contains("at least 4:"),
            "the enterprise crate's connection is not counted: {err}"
        );
        validate_with(4, true, 1).unwrap();
    }

    #[test]
    fn functional_update_is_the_documented_way_to_adjust_a_config() {
        let config = Config {
            max_connections: 20,
            ..Config::new("app", "postgres://x")
        };
        assert_eq!(config.max_connections, 20);
        assert_eq!(config.app_name, "app");
    }
}
