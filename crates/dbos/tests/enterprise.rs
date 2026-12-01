//! The enterprise seam, from the enterprise crate's side: a fake registered on the configuration,
//! seeing exactly what `dbos::__enterprise` shows the real one.

// Runs off tokio too, through `#[dbos_test_support::test]`, so spawning and timers go through
// `dbos::__rt`: a direct tokio call would panic there. `clippy.toml` lists what that rules out.
#![deny(clippy::disallowed_methods, clippy::disallowed_types)]

use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use dbos::__enterprise::{
    ConductorConnection, ConductorOptions, EnterpriseEngine, EnterpriseProvider, async_trait,
};
use dbos::sysdb::SystemDatabase;
use dbos::sysdb::postgres::{PostgresSystemDatabase, Settings};
use dbos::sysdb::types::WorkflowStatus;
use dbos::{
    Config, CustomSerializer, DBOS, Enterprise, Error, Payload, PayloadSlot, Serializer,
    StartOptions,
};

use dbos_test_support::{TestDatabase, test_database};

/// Nothing legitimate here takes this long, so a hang fails fast instead of holding CI.
const DEADLINE: Duration = Duration::from_secs(60);

const APP_VERSION: &str = "1.0.0";

/// What the fake saw, in order, and the engine it was handed.
#[derive(Default)]
struct Seen {
    events: Mutex<Vec<String>>,
    options: Mutex<Option<ConductorOptions>>,
    engine: Mutex<Option<Arc<EnterpriseEngine>>>,
}

impl Seen {
    fn record(&self, event: impl Into<String>) {
        self.events.lock().unwrap().push(event.into());
    }

    fn events(&self) -> Vec<String> {
        self.events.lock().unwrap().clone()
    }

    fn engine(&self) -> Arc<EnterpriseEngine> {
        Arc::clone(self.engine.lock().unwrap().as_ref().expect("never built"))
    }
}

struct FakeEnterprise {
    seen: Arc<Seen>,
    /// Never finishes stopping, like a client stuck on an unreachable Conductor.
    hangs_on_stop: bool,
}

impl EnterpriseProvider for FakeEnterprise {
    fn conductor(
        &self,
        engine: EnterpriseEngine,
        options: ConductorOptions,
    ) -> dbos::Result<Box<dyn ConductorConnection>> {
        self.seen.record("build");
        *self.seen.options.lock().unwrap() = Some(options);
        let engine = Arc::new(engine);
        *self.seen.engine.lock().unwrap() = Some(Arc::clone(&engine));
        Ok(Box::new(FakeConductor {
            seen: Arc::clone(&self.seen),
            engine,
            hangs_on_stop: self.hangs_on_stop,
        }))
    }
}

struct FakeConductor {
    seen: Arc<Seen>,
    engine: Arc<EnterpriseEngine>,
    hangs_on_stop: bool,
}

#[async_trait]
impl ConductorConnection for FakeConductor {
    fn start(&mut self) {
        self.seen.record("start");
    }

    async fn stop(&mut self) {
        if self.hangs_on_stop {
            std::future::pending::<()>().await;
        }
        // A read through the engine is what a real client does until it is stopped, so the system
        // database has to still be open here.
        let open = self.engine.sysdb().get_workflow("anything").await.is_ok();
        self.seen.record(format!("stop (database open: {open})"));
    }
}

/// Plain JSON under a name of its own, so that the engine's serializer can be told apart from the
/// default.
#[derive(Debug)]
struct Plain;

impl CustomSerializer for Plain {
    fn name(&self) -> &str {
        "plain_json"
    }

    fn serialize(
        &self,
        value: Payload<'_>,
    ) -> Result<String, Box<dyn std::error::Error + Send + Sync>> {
        Ok(serde_json::to_string(&value)?)
    }

    fn deserialize(
        &self,
        text: &str,
        into: PayloadSlot<'_>,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let mut deserializer = serde_json::Deserializer::from_str(text);
        into.fill(&mut deserializer)?;
        Ok(deserializer.end()?)
    }
}

fn config(app_name: &str, db: &TestDatabase) -> Config {
    Config {
        migrate: false,
        app_version: Some(APP_VERSION.to_owned()),
        ..Config::new(app_name, db.url())
    }
}

fn with_conductor(config: Config, seen: &Arc<Seen>) -> Config {
    with_fake(config, seen, false)
}

fn with_fake(config: Config, seen: &Arc<Seen>, hangs_on_stop: bool) -> Config {
    Config {
        conductor_key: Some("conductor-key".to_owned()),
        conductor_url: Some("wss://conductor.invalid/conductor/v1alpha1".to_owned()),
        enterprise: Some(Enterprise::new(FakeEnterprise {
            seen: Arc::clone(seen),
            hangs_on_stop,
        })),
        ..config
    }
}

/// Launch builds the client and starts it; shutdown stops it while the database is still open.
#[dbos_test_support::test]
async fn the_conductor_client_lives_inside_the_executor_s_lifetime() {
    let db = test_database().await;
    let seen = Arc::new(Seen::default());
    let mut metadata = serde_json::Map::new();
    metadata.insert("region".to_owned(), "eu".into());
    let serializer = Serializer::custom(Plain);
    let dbos = DBOS::new(with_conductor(
        Config {
            executor_id: Some("configured".to_owned()),
            conductor_executor_metadata: Some(metadata.clone()),
            serializer: serializer.clone(),
            ..config("enterprise-lifecycle-app", &db)
        },
        &seen,
    ));

    dbos.launch().await.expect("launch failed");
    assert_eq!(seen.events(), ["build", "start"]);

    let options = seen.options.lock().unwrap().clone().expect("built");
    assert_eq!(options.url, "wss://conductor.invalid/conductor/v1alpha1");
    assert_eq!(options.key, "conductor-key");
    assert_eq!(options.app_name, "enterprise-lifecycle-app");
    assert_eq!(options.executor_metadata, Some(metadata));
    assert!(!options.metadata_only_mode);

    let engine = seen.engine();
    let executor_id = dbos.executor_id().expect("launched");
    assert_eq!(engine.executor_id(), executor_id);
    assert_ne!(executor_id, "configured", "a Conductor key replaces the id");
    assert_eq!(engine.app_name(), "enterprise-lifecycle-app");
    assert_eq!(engine.app_version(), APP_VERSION);
    assert_eq!(engine.dbos_version(), env!("CARGO_PKG_VERSION"));
    assert_eq!(
        engine.serializer(),
        &serializer,
        "not the configured serializer"
    );

    dbos.shutdown().await;
    assert_eq!(
        seen.events(),
        ["build", "start", "stop (database open: true)"]
    );
}

/// Conductor's recovery request: another executor's abandoned workflow goes back to a queue, and
/// this executor runs it.
#[dbos_test_support::test]
async fn the_engine_recovers_the_executors_conductor_names() {
    let db = test_database().await;
    let entered = Arc::new(AtomicU32::new(0));
    let reached_gate = Arc::new(tokio::sync::Notify::new());
    let build = |config: Config| {
        let dbos = DBOS::new(config);
        let entered = Arc::clone(&entered);
        let reached = Arc::clone(&reached_gate);
        let workflow = dbos
            .register_workflow("held", move |()| {
                let entered = Arc::clone(&entered);
                let reached = Arc::clone(&reached);
                async move {
                    entered.fetch_add(1, Ordering::SeqCst);
                    reached.notify_one();
                    // Long enough that shutdown catches it mid-flight.
                    dbos::__rt::sleep(Duration::from_secs(30)).await;
                    Ok::<u32, Error>(1)
                }
            })
            .unwrap();
        (dbos, workflow)
    };

    // Abandoned by an executor Conductor will later report gone.
    let id = "abandoned-by-gone";
    let (gone, workflow) = build(Config {
        executor_id: Some("gone".to_owned()),
        ..config("enterprise-recovery-app", &db)
    });
    gone.launch().await.expect("launch failed");
    workflow
        .start_with(
            (),
            StartOptions {
                workflow_id: Some(id),
                ..StartOptions::default()
            },
        )
        .await
        .expect("start failed");
    dbos::__rt::timeout(DEADLINE, reached_gate.notified())
        .await
        .expect("the workflow never entered its body");
    gone.shutdown().await;

    let seen = Arc::new(Seen::default());
    let (survivor, _workflow) = build(with_conductor(
        config("enterprise-recovery-app", &db),
        &seen,
    ));
    survivor.launch().await.expect("launch failed");
    assert_eq!(entered.load(Ordering::SeqCst), 1);

    let recovered = seen
        .engine()
        .recover(&["gone"])
        .await
        .expect("recovery failed");
    assert_eq!(recovered, [id]);
    dbos::__rt::timeout(DEADLINE, reached_gate.notified())
        .await
        .expect("the recovered workflow never ran");
    assert_eq!(entered.load(Ordering::SeqCst), 2);

    survivor.shutdown().await;
}

/// Conductor's recovery request reaches a workflow of another application version, which recovery
/// at launch leaves alone, and re-enqueues it on its own version.
#[dbos_test_support::test]
async fn the_engine_recovers_workflows_of_every_application_version() {
    let db = test_database().await;
    let reader = PostgresSystemDatabase::from_pool(db.pool().await, &Settings::default());
    let build = |version: &str, config: Config| {
        let dbos = DBOS::new(Config {
            app_version: Some(version.to_owned()),
            ..config
        });
        let workflow = dbos
            .register_workflow("target", async |()| Ok::<u32, Error>(1))
            .unwrap();
        (dbos, workflow)
    };
    let executor = || Config {
        executor_id: Some("versioned-executor".to_owned()),
        ..config("enterprise-version-app", &db)
    };

    let id = "left-pending-on-v1";
    let (old, workflow) = build("v1", executor());
    old.launch().await.expect("launch failed");
    let handle = workflow
        .start_with(
            (),
            StartOptions {
                workflow_id: Some(id),
                ..StartOptions::default()
            },
        )
        .await
        .expect("start failed");
    assert_eq!(handle.result().await.expect("the workflow failed"), 1);
    old.shutdown().await;
    let updated =
        sqlx::query("UPDATE dbos.workflow_status SET status = 'PENDING' WHERE workflow_uuid = $1")
            .bind(id)
            .execute(&mut db.admin_connection().await)
            .await
            .expect("update failed");
    assert_eq!(updated.rows_affected(), 1);

    // Recovery at launch covers only the executor's own version.
    let (relaunched, _workflow) = build("v2", executor());
    relaunched.launch().await.expect("relaunch failed");
    let row = reader.get_workflow(id).await.unwrap().unwrap();
    assert_eq!(row.status, WorkflowStatus::Pending);
    assert_eq!(row.executor_id.as_deref(), Some("versioned-executor"));
    relaunched.shutdown().await;

    // Conductor's recovery re-enqueues it on its own version, which this executor does not run.
    let seen = Arc::new(Seen::default());
    let (survivor, _workflow) = build(
        "v2",
        with_conductor(config("enterprise-version-app", &db), &seen),
    );
    survivor.launch().await.expect("launch failed");
    let recovered = seen
        .engine()
        .recover(&["versioned-executor"])
        .await
        .expect("recovery failed");
    assert_eq!(recovered, [id]);
    let row = reader.get_workflow(id).await.unwrap().unwrap();
    assert_eq!(row.status, WorkflowStatus::Enqueued);
    assert_eq!(row.app_version.as_deref(), Some("v1"));

    survivor.shutdown().await;
}

/// A client that never finishes stopping is abandoned, and shutdown still closes the database.
#[dbos_test_support::test]
async fn a_conductor_client_stuck_stopping_does_not_hold_shutdown() {
    let db = test_database().await;
    let seen = Arc::new(Seen::default());
    let dbos = DBOS::new(with_fake(config("enterprise-stuck-app", &db), &seen, true));
    dbos.launch().await.expect("launch failed");

    dbos::__rt::timeout(DEADLINE, dbos.shutdown())
        .await
        .expect("shutdown waited on the Conductor client");
    assert!(!dbos.is_launched());
    // A relaunch takes the lifecycle lock, which a stuck shutdown would still hold.
    dbos::__rt::timeout(DEADLINE, dbos.launch())
        .await
        .expect("relaunch waited on the previous shutdown")
        .expect("relaunch failed");
    dbos.shutdown().await;
}
