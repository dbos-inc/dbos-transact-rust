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
use crate::config::Config;
use crate::db_connection::DbConnection;
use crate::identity::ConductorTarget;
use crate::registry::RegistrySnapshot;
use crate::sysdb::SystemDatabase;
use crate::{Error, Result};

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
    /// migrated. An error fails the launch.
    fn conductor(
        &self,
        engine: EnterpriseEngine,
        options: ConductorOptions,
    ) -> Result<Box<dyn ConductorConnection>>;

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
    /// The workflows this executor was launched with, which a schedule's run is encoded for.
    workflows: RegistrySnapshot,
    executor_id: String,
    app_name: String,
    app_version: String,
    alert_handler: Option<AlertHandler>,
}

impl EnterpriseEngine {
    pub(crate) fn new(
        db_conn: &Arc<DbConnection>,
        workflows: &RegistrySnapshot,
        executor_id: &str,
        app_name: &str,
        app_version: &str,
        alert_handler: Option<AlertHandler>,
    ) -> Self {
        Self {
            db_conn: Arc::clone(db_conn),
            workflows: Arc::clone(workflows),
            executor_id: executor_id.to_owned(),
            app_name: app_name.to_owned(),
            app_version: app_version.to_owned(),
            alert_handler,
        }
    }

    /// The executor's system database.
    pub fn sysdb(&self) -> &dyn SystemDatabase {
        self.db_conn.sysdb()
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

    /// This `dbos` crate's version, which Conductor's `executor_info` reports.
    pub fn dbos_version(&self) -> &'static str {
        env!("CARGO_PKG_VERSION")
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
    Error::Config(format!(
        "{what} needs the {ENTERPRISE_CRATE} crate: add it to Cargo.toml and register it with \
         `enterprise: Some({}::enterprise())` in the Config",
        ENTERPRISE_CRATE.replace('-', "_"),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    struct Nothing;

    impl EnterpriseProvider for Nothing {
        fn conductor(
            &self,
            _: EnterpriseEngine,
            _: ConductorOptions,
        ) -> Result<Box<dyn ConductorConnection>> {
            Err(crate::Error::Config("no Conductor here".to_owned()))
        }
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
}
