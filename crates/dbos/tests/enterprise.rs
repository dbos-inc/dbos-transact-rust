//! The enterprise seam, from the enterprise crate's side: a fake registered on the configuration,
//! seeing exactly what `dbos::__enterprise` shows the real one.

// Runs off tokio too, through `#[dbos_test_support::test]`, so spawning and timers go through
// `dbos::__rt`: a direct tokio call would panic there. `clippy.toml` lists what that rules out.
#![deny(clippy::disallowed_methods, clippy::disallowed_types)]

use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime};

use dbos::__enterprise::{
    ConductorConnection, ConductorOptions, EncodedEnqueue, EnterpriseEngine, EnterpriseProvider,
    EntitlementAnswer, EntitlementFailure, EntitlementRequest, async_trait,
};
use dbos::sysdb::postgres::{PostgresSystemDatabase, Settings};
use dbos::sysdb::types::WorkflowState;
use dbos::sysdb::{BackendError, BackendErrorKind, SystemDatabase};
use dbos::{
    Config, CustomSerializer, DBOS, EnqueueOptions, Enterprise, Error, Payload, PayloadSlot,
    QualifiedWorkflowName, ScheduleSpec, ScheduledWorkflowInput, SerializationFormat, Serializer,
    StartOptions, WorkflowOptions,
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

#[async_trait]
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

    /// Recorded, so that a launch that asks Conductor for entitlements shows it in the events.
    async fn request_entitlements(
        &self,
        request: EntitlementRequest,
    ) -> Result<EntitlementAnswer, EntitlementFailure> {
        self.seen.record(format!("entitlements {}", request.url));
        Ok(EntitlementAnswer {
            status: 200,
            error_code: None,
            body: r#"{"entitlements": {}}"#.to_owned(),
        })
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

/// Launches an application with the fake registered, and hands back the engine it was given.
async fn launched(dbos: DBOS, seen: &Seen) -> (DBOS, Arc<EnterpriseEngine>) {
    dbos.launch().await.expect("launch failed");
    let engine = seen.engine();
    (dbos, engine)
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

/// The connections the registered crate keeps raise the smallest pool a launch accepts, and only
/// when Conductor is configured.
#[dbos_test_support::test]
async fn the_connections_a_crate_keeps_raise_the_smallest_pool() {
    struct KeepsOne(FakeEnterprise);

    impl EnterpriseProvider for KeepsOne {
        fn kept_connections(&self) -> u32 {
            1
        }

        fn conductor(
            &self,
            engine: EnterpriseEngine,
            options: ConductorOptions,
        ) -> dbos::Result<Box<dyn ConductorConnection>> {
            self.0.conductor(engine, options)
        }
    }

    let db = test_database().await;
    let seen = Arc::new(Seen::default());
    let dbos = |max_connections, conductor_key: Option<&str>| {
        DBOS::new(Config {
            max_connections,
            conductor_key: conductor_key.map(str::to_owned),
            conductor_url: Some("wss://conductor.invalid/conductor/v1alpha1".to_owned()),
            enterprise: Some(Enterprise::new(KeepsOne(FakeEnterprise {
                seen: Arc::clone(&seen),
                hangs_on_stop: false,
            }))),
            ..config("enterprise-pool-app", &db)
        })
    };

    let error = dbos(3, Some("conductor-key"))
        .launch()
        .await
        .expect_err("a pool of 3 has none to spare");
    assert!(matches!(error, Error::Config(_)), "{error}");
    assert!(error.to_string().contains("must be at least 4"), "{error}");
    assert!(seen.events().is_empty(), "the client was built");

    for accepted in [dbos(4, Some("conductor-key")), dbos(3, None)] {
        accepted.launch().await.expect("launch failed");
        accepted.shutdown().await;
    }
}

/// A Conductor key fails the launch when the registered crate has no Conductor connection.
#[dbos_test_support::test]
async fn a_crate_with_no_conductor_connection_refuses_a_conductor_key() {
    struct Nothing;
    impl EnterpriseProvider for Nothing {}

    let db = test_database().await;
    let dbos = DBOS::new(Config {
        enterprise: Some(Enterprise::new(Nothing)),
        ..with_conductor(
            config("enterprise-no-conductor-app", &db),
            &Arc::new(Seen::default()),
        )
    });

    let error = dbos
        .launch()
        .await
        .expect_err("launched with no connection");
    assert!(
        matches!(&error, Error::Config(reason) if reason.contains("no Conductor connection")),
        "{error}"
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
    assert_eq!(row.status, WorkflowState::Pending);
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
    assert_eq!(row.status, WorkflowState::Enqueued);
    assert_eq!(row.app_version.as_deref(), Some("v1"));

    survivor.shutdown().await;
}

/// A launch that turns on no enterprise feature never asks Conductor for entitlements, with the
/// enterprise crate registered and without a Conductor key or with one: connecting to Conductor
/// needs no entitlement.
#[dbos_test_support::test]
async fn a_launch_with_no_enterprise_feature_asks_for_no_entitlement() {
    let db = test_database().await;
    let seen = Arc::new(Seen::default());
    let registered = Config {
        conductor_key: None,
        transact_enterprise_key: Some("enterprise-key".to_owned()),
        ..with_conductor(config("enterprise-unentitled-app", &db), &seen)
    };
    let dbos = DBOS::new(registered);
    dbos.launch().await.expect("launch failed");
    dbos.shutdown().await;
    assert_eq!(seen.events(), Vec::<String>::new());

    let dbos = DBOS::new(with_conductor(
        config("enterprise-unentitled-app", &db),
        &seen,
    ));
    dbos.launch().await.expect("launch failed");
    dbos.shutdown().await;
    assert_eq!(
        seen.events(),
        ["build", "start", "stop (database open: true)"]
    );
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

/// Conductor's backfill and trigger: the engine enqueues a schedule's runs under the scheduler's
/// ids, a second backfill of the same window enqueues nothing new, the runs complete here, and a
/// run of a workflow registered portable is written portable, as the scheduler writes it.
#[dbos_test_support::test]
async fn the_engine_backfills_and_triggers_a_schedule() {
    let db = test_database().await;
    let seen = Arc::new(Seen::default());
    let dbos = DBOS::new(with_conductor(
        config("enterprise-schedule-app", &db),
        &seen,
    ));
    let runs = Arc::new(AtomicU32::new(0));
    let workflow = dbos
        .register_workflow("ticked", {
            let runs = Arc::clone(&runs);
            move |_: ScheduledWorkflowInput<String>| {
                let runs = Arc::clone(&runs);
                async move {
                    runs.fetch_add(1, Ordering::SeqCst);
                    Ok::<(), Error>(())
                }
            }
        })
        .unwrap();
    let portable = dbos
        .register_workflow_with(
            "portable-ticked",
            WorkflowOptions {
                serialization: SerializationFormat::Portable,
                ..Default::default()
            },
            |input: ScheduledWorkflowInput<String>| async move { Ok::<_, Error>(input.context) },
        )
        .unwrap();
    dbos.launch().await.expect("launch failed");
    // Daily, twelve hours from now, so the scheduler itself never fires it during the test, and at
    // half past, so no tick falls on the window's edges below whatever hour that is.
    let hour = (SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .unwrap()
        .as_secs()
        / 3600
        + 12)
        % 24;
    let spec = ScheduleSpec::new(
        "daily",
        &workflow,
        format!("0 30 {hour} * * *"),
        &"context".to_owned(),
    )
    .unwrap();
    dbos.create_schedule(&spec).await.unwrap();
    let portable_spec = ScheduleSpec::new(
        "portable-daily",
        &portable,
        format!("0 30 {hour} * * *"),
        &"emea".to_owned(),
    )
    .unwrap();
    dbos.create_schedule(&portable_spec).await.unwrap();

    let engine = seen.engine();
    let at = |rfc3339: &str| SystemTime::from(rfc3339.parse::<jiff::Timestamp>().unwrap());
    let (start, end) = (at("2025-01-01T00:00:00Z"), at("2025-01-03T00:00:00Z"));
    let backfilled = engine.backfill_schedule("daily", start, end).await.unwrap();
    assert_eq!(
        backfilled,
        [
            format!("sched-daily-2025-01-01T{hour:02}:30:00Z"),
            format!("sched-daily-2025-01-02T{hour:02}:30:00Z"),
        ]
    );
    let triggered = engine.trigger_schedule("daily").await.unwrap();
    assert!(triggered.starts_with("sched-daily-trigger-"), "{triggered}");
    for id in backfilled.iter().chain([&triggered]) {
        let handle = dbos.retrieve_workflow::<(), Error>(id).unwrap();
        dbos::__rt::timeout(DEADLINE, handle.result())
            .await
            .expect("a run didn't finish")
            .expect("a run failed");
    }
    assert_eq!(runs.load(Ordering::SeqCst), 3);

    // Again over the same window: the same ids, and no new runs.
    assert_eq!(
        engine.backfill_schedule("daily", start, end).await.unwrap(),
        backfilled
    );
    let rows = engine
        .sysdb()
        .list_workflows(
            &dbos::sysdb::types::WorkflowFilter {
                schedule_names: vec!["daily"],
                ..Default::default()
            },
            None,
        )
        .await
        .unwrap();
    assert_eq!(rows.len(), 3, "a second backfill enqueued a tick again");
    // A tick enqueued again would reuse its id, so it shows as a row no longer finished.
    assert!(
        rows.iter()
            .all(|row| row.status == dbos::sysdb::types::WorkflowState::Success),
        "a second backfill ran a tick again: {rows:?}"
    );
    // The workflow's registration decides how a run's input is written, for a backfill and a
    // trigger alike.
    let mut portable_runs = engine
        .backfill_schedule("portable-daily", start, end)
        .await
        .unwrap();
    portable_runs.push(engine.trigger_schedule("portable-daily").await.unwrap());
    for id in &portable_runs {
        let handle = dbos.retrieve_workflow::<String, Error>(id).unwrap();
        let context = dbos::__rt::timeout(DEADLINE, handle.result())
            .await
            .expect("a portable run didn't finish")
            .expect("a portable run failed");
        assert_eq!(context, "emea");
    }
    let rows = engine
        .sysdb()
        .list_workflows(
            &dbos::sysdb::types::WorkflowFilter {
                schedule_names: vec!["portable-daily"],
                load_input: true,
                ..Default::default()
            },
            None,
        )
        .await
        .unwrap();
    assert_eq!(rows.len(), 3);
    for row in &rows {
        assert_eq!(
            row.serialization.as_deref(),
            Some("portable_json"),
            "{row:?}"
        );
        let input: serde_json::Value =
            serde_json::from_str(row.input.as_deref().expect("a run has an input")).unwrap();
        assert_eq!(
            input["positionalArgs"][0]["context"], "emea",
            "the input is the portable envelope: {input}"
        );
    }

    let missing = engine
        .trigger_schedule("no-such-schedule")
        .await
        .unwrap_err();
    assert!(
        matches!(
            missing,
            Error::SystemDatabase(dbos::sysdb::Error::NotRegistered { .. })
        ),
        "{missing:?}"
    );
    dbos.shutdown().await;
}

/// The engine checks an encoded enqueue's options before it writes anything, and enqueues one
/// that passes under the id it names.
#[dbos_test_support::test]
async fn the_engine_checks_an_encoded_enqueue_s_options() {
    let db = test_database().await;
    let seen = Arc::new(Seen::default());
    let dbos = DBOS::new(with_conductor(config("enterprise-enqueue-app", &db), &seen));
    let (dbos, engine) = launched(dbos, &seen).await;
    let workflow = QualifiedWorkflowName::from("encoded");
    let enqueue = EncodedEnqueue {
        workflow: &workflow,
        options: EnqueueOptions {
            workflow_id: Some("engine-encoded"),
            ..EnqueueOptions::new("encoded-queue")
        },
        input: Some("[1]"),
        serialization: None,
        authenticated_user: None,
        authenticated_roles: Vec::new(),
        parent_workflow_id: None,
        creator_xid: None,
    };
    assert_eq!(engine.enqueue(&enqueue).await.unwrap(), "engine-encoded");

    let refused = EncodedEnqueue {
        options: EnqueueOptions {
            workflow_id: Some("engine-refused"),
            ..EnqueueOptions::new("")
        },
        ..enqueue.clone()
    };
    let error = engine.enqueue(&refused).await.unwrap_err();
    assert!(matches!(error, Error::InvalidArgument { .. }), "{error:?}");
    let row = engine.sysdb().get_workflow("engine-refused").await.unwrap();
    assert!(row.is_none());
    dbos.shutdown().await;
}

/// An error the retry layer would see from the database, of the given kind.
fn backend_error(kind: BackendErrorKind) -> dbos::sysdb::Error {
    dbos::sysdb::Error::Backend(BackendError {
        message: "injected".to_owned(),
        sqlstate: None,
        kind,
    })
}

/// The SQL the enterprise crate owns goes through the executor's pool, on tables qualified by its
/// schema, under the system database's retry policy.
///
/// On a schema of its own whose name has to be quoted, so a handle that assumed the default, or
/// left the name as it is, would show.
#[dbos_test_support::test]
async fn the_engine_hands_over_the_pool_the_schema_and_the_retry() {
    use dbos::__enterprise::sqlx::{self, AssertSqlSafe};

    const SCHEMA: &str = r#"Enterprise "handle""#;
    let db = test_database().await;
    let seen = Arc::new(Seen::default());
    let dbos = DBOS::new(with_conductor(
        Config {
            schema: SCHEMA.to_owned(),
            migrate: true,
            ..config("enterprise-postgres-app", &db)
        },
        &seen,
    ));
    let workflow = dbos
        .register_workflow("stepped", async |()| {
            dbos::step("first", || async { Ok::<u32, Error>(1) }).await?;
            dbos::step("second", || async { Ok::<u32, Error>(2) }).await?;
            dbos::step("first", || async { Ok::<u32, Error>(3) }).await
        })
        .unwrap();
    let (dbos, engine) = launched(dbos, &seen).await;
    let id = "enterprise-postgres-stepped";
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
    dbos::__rt::timeout(DEADLINE, handle.result())
        .await
        .expect("the workflow didn't finish")
        .expect("the workflow failed");

    let postgres = engine.postgres();
    assert_eq!(postgres.schema(), SCHEMA);
    assert_eq!(
        postgres.table("workflow_status"),
        r#""Enterprise ""handle"""."workflow_status""#
    );
    assert_eq!(
        postgres.table(r#"we"ird"#),
        r#""Enterprise ""handle"""."we""ird""#
    );

    // A statement of the enterprise crate's own, straight on the pool, on a table the engine
    // writes.
    let count: i64 = sqlx::query_scalar(AssertSqlSafe(format!(
        "SELECT count(*) FROM {} WHERE workflow_uuid = $1",
        postgres.table("workflow_status")
    )))
    .bind(id)
    .fetch_one(postgres.pool())
    .await
    .expect("the statement failed");
    assert_eq!(count, 1);

    // An aggregate over the workflow's steps, retried, as the enterprise crate runs its own.
    let steps = engine
        .sysdb()
        .list_workflow_steps(id, false, None, None, None)
        .await
        .unwrap();
    let step_id = |name: &str| {
        steps
            .iter()
            .filter(|step| step.step_name == name)
            .map(|step| step.step_id)
            .max()
    };
    let sql = format!(
        "SELECT MAX(function_id) FROM {} WHERE workflow_uuid = $1 AND function_name = $2",
        postgres.table("operation_outputs")
    );
    let sql = &sql;
    let pool = postgres.pool();
    for name in ["first", "second", "never-run"] {
        let last: Option<i32> = postgres
            .with_retry("test step aggregate", move || async move {
                Ok(sqlx::query_scalar(AssertSqlSafe(sql.as_str()))
                    .bind(id)
                    .bind(name)
                    .fetch_one(pool)
                    .await?)
            })
            .await
            .expect("the aggregate failed");
        assert_eq!(last, step_id(name), "the last step named {name}");
    }
    assert!(step_id("first") > step_id("second"));

    // A conflict is replayed, anything else is returned.
    let attempts = AtomicU32::new(0);
    let attempts = &attempts;
    let value = postgres
        .with_retry("test conflict", move || async move {
            if attempts.fetch_add(1, Ordering::SeqCst) == 0 {
                return Err(backend_error(BackendErrorKind::Conflict));
            }
            Ok(7)
        })
        .await
        .expect("a conflict was not replayed");
    assert_eq!((value, attempts.load(Ordering::SeqCst)), (7, 2));

    let attempts = AtomicU32::new(0);
    let attempts = &attempts;
    let refused: Result<(), _> = postgres
        .with_retry("test permanent", move || async move {
            attempts.fetch_add(1, Ordering::SeqCst);
            Err(backend_error(BackendErrorKind::Permanent))
        })
        .await;
    assert!(refused.is_err());
    assert_eq!(
        attempts.load(Ordering::SeqCst),
        1,
        "a permanent error was retried"
    );

    dbos.shutdown().await;
}

/// The pool is closed for good at shutdown, so a handle the enterprise crate kept past it fails at
/// once, retried or not, instead of waiting for a database that will not come back.
#[dbos_test_support::test]
async fn a_postgres_handle_kept_past_shutdown_fails_at_once() {
    use dbos::__enterprise::sqlx;

    let db = test_database().await;
    let seen = Arc::new(Seen::default());
    let dbos = DBOS::new(with_conductor(
        config("enterprise-postgres-closed-app", &db),
        &seen,
    ));
    let (dbos, engine) = launched(dbos, &seen).await;
    let postgres = engine.postgres().clone();
    dbos.shutdown().await;
    // Far longer than a refusal takes. A statement that waited for the database would never end.
    let at_once = Duration::from_secs(5);

    let pool = postgres.pool();
    let direct = dbos::__rt::timeout(
        at_once,
        sqlx::query_scalar::<_, i32>("SELECT 1").fetch_one(pool),
    )
    .await
    .expect("a statement on the closed pool waited");
    assert!(matches!(direct, Err(sqlx::Error::PoolClosed)), "{direct:?}");

    let retried = dbos::__rt::timeout(
        at_once,
        postgres.with_retry("test after shutdown", move || async move {
            Ok(sqlx::query_scalar::<_, i32>("SELECT 1")
                .fetch_one(pool)
                .await?)
        }),
    )
    .await
    .expect("a retried statement on the closed pool waited");
    assert!(
        matches!(
            &retried,
            Err(dbos::sysdb::Error::Backend(BackendError {
                kind: BackendErrorKind::Permanent,
                ..
            }))
        ),
        "{retried:?}"
    );
}
