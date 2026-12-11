//! Suspend mode, from the application's side: the durable calls, and what becomes of an execution
//! that suspends. The enterprise crate's transactions are stood in for here and tested there.

// Runs off tokio too, through `#[dbos_test_support::test]`, so spawning and timers go through
// `dbos::__rt`: a direct tokio call would panic there. `clippy.toml` lists what that rules out.
#![deny(clippy::disallowed_methods, clippy::disallowed_types)]

use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;

use dbos::__enterprise::sqlx::{self, AssertSqlSafe};
use dbos::__enterprise::{
    EnterpriseEngine, EnterpriseProvider, EntitlementAnswer, EntitlementFailure,
    EntitlementRequest, SuspendBackend, async_trait,
};
use dbos::sysdb::SystemDatabase;
use dbos::sysdb::postgres::{PostgresSystemDatabase, Settings};
use dbos::sysdb::types::{Timestamp, WorkflowOwner, WorkflowState};
use dbos::{
    Config, DBOS, EngineOnly, Enterprise, Error, QueueConflict, QueueOptions, QueueRequest,
    SendMessage, SendOptions, StartOptions,
};

use dbos_test_support::{TestDatabase, test_database};

const DEADLINE: Duration = Duration::from_secs(60);
const HOUR: Duration = Duration::from_secs(60 * 60);
const TOPIC: &str = "approval";

/// An enterprise crate with suspend mode, for an organization entitled to it.
struct Suspends;

#[async_trait]
impl EnterpriseProvider for Suspends {
    async fn request_entitlements(
        &self,
        _: EntitlementRequest,
    ) -> Result<EntitlementAnswer, EntitlementFailure> {
        entitled()
    }

    fn suspend(&self, engine: EnterpriseEngine) -> dbos::Result<Box<dyn SuspendBackend>> {
        Ok(Box::new(StandIn(engine)))
    }
}

/// An enterprise crate without suspend mode, for an organization entitled to it.
struct DoesNotSuspend;

#[async_trait]
impl EnterpriseProvider for DoesNotSuspend {
    async fn request_entitlements(
        &self,
        _: EntitlementRequest,
    ) -> Result<EntitlementAnswer, EntitlementFailure> {
        entitled()
    }
}

fn entitled() -> Result<EntitlementAnswer, EntitlementFailure> {
    Ok(EntitlementAnswer {
        status: 200,
        error_code: None,
        body: r#"{"entitlements": {"suspendWorkflows": true}}"#.to_owned(),
    })
}

/// Suspends as the contract says to.
struct StandIn(EnterpriseEngine);

impl StandIn {
    async fn suspend(
        &self,
        owner: WorkflowOwner<'_>,
        topic: Option<&str>,
        wake_at: Timestamp,
    ) -> Result<bool, dbos::sysdb::Error> {
        let postgres = self.0.postgres();
        let mut tx = postgres.pool().begin().await?;
        postgres.lock_owner(&mut tx, owner).await?;
        let waiting = sqlx::query(AssertSqlSafe(format!(
            "SELECT 1 FROM {} WHERE destination_uuid = $1 AND topic = $2 AND consumed = FALSE",
            postgres.table("notifications")
        )))
        .bind(owner.workflow_id)
        .bind(topic)
        .fetch_optional(&mut *tx)
        .await?;
        if waiting.is_some() {
            return Ok(false);
        }
        sqlx::query(AssertSqlSafe(format!(
            "UPDATE {} SET status = 'SUSPENDED', suspend_key = $2, delay_until_epoch_ms = $3, \
             owner_xid = NULL WHERE workflow_uuid = $1",
            postgres.table("workflow_status")
        )))
        .bind(owner.workflow_id)
        .bind(topic)
        .bind(wake_at.as_epoch_ms())
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(true)
    }
}

#[async_trait]
impl SuspendBackend for StandIn {
    async fn suspend_recv(
        &self,
        owner: WorkflowOwner<'_>,
        topic: &str,
        wake_at: Timestamp,
    ) -> Result<bool, dbos::sysdb::Error> {
        self.suspend(owner, Some(topic), wake_at).await
    }

    async fn suspend_sleep(
        &self,
        owner: WorkflowOwner<'_>,
        wake_at: Timestamp,
    ) -> Result<(), dbos::sysdb::Error> {
        self.suspend(owner, None, wake_at).await.map(drop)
    }

    async fn transition_suspended_workflows(&self) -> Result<u64, dbos::sysdb::Error> {
        let postgres = self.0.postgres();
        Ok(sqlx::query(AssertSqlSafe(format!(
            "UPDATE {} SET status = 'ENQUEUED', suspend_key = NULL, delay_until_epoch_ms = NULL, \
             queue_name = COALESCE(queue_name, $1) \
             WHERE status = 'SUSPENDED' AND delay_until_epoch_ms <= {}",
            postgres.table("workflow_status"),
            postgres.now_ms()
        )))
        .bind(dbos::sysdb::INTERNAL_QUEUE)
        .execute(postgres.pool())
        .await?
        .rows_affected())
    }
}

fn config(app_name: &str, db: &TestDatabase) -> Config {
    Config {
        migrate: false,
        app_version: Some(format!("{app_name}-1.0.0")),
        ..Config::new(app_name, db.url())
    }
}

/// [`config`] with suspend mode on.
fn suspending(app_name: &str, db: &TestDatabase) -> Config {
    Config {
        suspend_mode: true,
        transact_enterprise_key: Some("enterprise-key".to_owned()),
        conductor_url: Some("ws://127.0.0.1:9/conductor/v1alpha1".to_owned()),
        enterprise: Some(Enterprise::new(Suspends)),
        ..config(app_name, db)
    }
}

async fn reader(db: &TestDatabase) -> PostgresSystemDatabase {
    PostgresSystemDatabase::from_pool(db.pool().await, &Settings::default())
}

/// The step names a workflow recorded, in step-id order.
async fn steps(reader: &PostgresSystemDatabase, workflow_id: &str) -> Vec<(i32, String)> {
    reader
        .list_workflow_steps(workflow_id, true, None, None, None)
        .await
        .expect("read failed")
        .into_iter()
        .map(|step| (step.step_id, step.step_name))
        .collect()
}

async fn await_suspended(reader: &PostgresSystemDatabase, workflow_id: &str) {
    dbos::__rt::timeout(DEADLINE, async {
        loop {
            let row = reader.get_workflow(workflow_id).await.expect("read failed");
            if row.is_some_and(|row| row.status == WorkflowState::Suspended) {
                return;
            }
            dbos::__rt::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the workflow never suspended");
}

async fn within<T>(work: impl Future<Output = T>) -> T {
    dbos::__rt::timeout(DEADLINE, work)
        .await
        .expect("it never finished")
}

/// Sends `message` to `workflow_id` on [`TOPIC`].
async fn send(dbos: &DBOS, workflow_id: &str, message: &str) {
    dbos.send_with(
        SendMessage {
            topic: Some(TOPIC),
            ..SendMessage::new(workflow_id, &message)
        },
        SendOptions::default(),
    )
    .await
    .expect("send failed");
}

/// A receive with nothing to receive ends its execution, a message resumes the workflow, and the
/// handle its start returned waits through both. It leaves the steps a [`dbos::recv`] does.
#[dbos_test_support::test]
async fn a_suspended_receive_is_resumed_by_its_message() {
    let db = test_database().await;
    let dbos = DBOS::new(suspending("suspend-recv-app", &db));
    let runs = Arc::new(AtomicU32::new(0));
    let counted = Arc::clone(&runs);
    let waits = dbos
        .register_workflow("waits", move |()| {
            counted.fetch_add(1, Ordering::SeqCst);
            async {
                let found: Option<String> = dbos::recv_suspend(Some(TOPIC), HOUR).await?;
                Ok::<_, Error>(found)
            }
        })
        .unwrap();
    dbos.launch().await.expect("launch failed");

    let handle = waits.start(()).await.expect("start failed");
    let workflow_id = handle.workflow_id().to_owned();
    let reader = reader(&db).await;
    await_suspended(&reader, &workflow_id).await;
    assert_eq!(
        steps(&reader, &workflow_id).await,
        [(1, "DBOS.sleep".to_owned())]
    );

    send(&dbos, &workflow_id, "approved").await;
    let found = within(handle.result()).await.expect("the workflow failed");
    assert_eq!(found, Some("approved".to_owned()));
    assert_eq!(runs.load(Ordering::SeqCst), 2);
    assert_eq!(
        steps(&reader, &workflow_id).await,
        [(0, "DBOS.recv".to_owned()), (1, "DBOS.sleep".to_owned())]
    );
    dbos.shutdown().await;
}

/// A suspended receive with no message resumes when its timeout passes, and returns `None`.
#[dbos_test_support::test]
async fn a_suspended_receive_times_out() {
    let db = test_database().await;
    let dbos = DBOS::new(suspending("suspend-timeout-app", &db));
    let waits = dbos
        .register_workflow("waits", |()| async {
            let found: Option<String> =
                dbos::recv_suspend(Some(TOPIC), Duration::from_secs(2)).await?;
            Ok::<_, Error>(found)
        })
        .unwrap();
    dbos.launch().await.expect("launch failed");

    let handle = waits.start(()).await.expect("start failed");
    await_suspended(&reader(&db).await, handle.workflow_id()).await;
    assert_eq!(within(handle.result()).await.expect("it failed"), None);
    dbos.shutdown().await;
}

/// A receive whose message is already there takes it in the same execution, and a zero timeout
/// looks once, without suspending.
#[dbos_test_support::test]
async fn a_receive_with_nothing_to_wait_for_does_not_suspend() {
    let db = test_database().await;
    let dbos = DBOS::new(suspending("suspend-not-app", &db));
    let runs = Arc::new(AtomicU32::new(0));
    let counted = Arc::clone(&runs);
    let waits = dbos
        .register_workflow("waits", move |()| {
            counted.fetch_add(1, Ordering::SeqCst);
            async {
                let id = dbos::workflow_id().unwrap();
                let message = SendMessage {
                    topic: Some(TOPIC),
                    ..SendMessage::new(&id, &"to myself")
                };
                dbos::send_with(message, SendOptions::default()).await?;
                let first: Option<String> = dbos::recv_suspend(Some(TOPIC), HOUR).await?;
                let second: Option<String> =
                    dbos::recv_suspend(Some(TOPIC), Duration::ZERO).await?;
                Ok::<_, Error>((first, second))
            }
        })
        .unwrap();
    dbos.launch().await.expect("launch failed");

    let found = within(waits.run(())).await.expect("the workflow failed");
    assert_eq!(found, (Some("to myself".to_owned()), None));
    assert_eq!(runs.load(Ordering::SeqCst), 1);
    dbos.shutdown().await;
}

/// A long sleep suspends and resumes at its recorded wake time; one of a second or less is waited
/// out in memory.
#[dbos_test_support::test]
async fn a_long_sleep_suspends_and_a_short_one_does_not() {
    let db = test_database().await;
    let dbos = DBOS::new(suspending("suspend-sleep-app", &db));
    let runs = Arc::new(AtomicU32::new(0));
    let counted = Arc::clone(&runs);
    let naps = dbos
        .register_workflow("naps", move |ms: u64| {
            counted.fetch_add(1, Ordering::SeqCst);
            async move {
                dbos::sleep_suspend(Duration::from_millis(ms)).await?;
                Ok::<_, Error>(())
            }
        })
        .unwrap();
    dbos.launch().await.expect("launch failed");

    within(naps.run(300)).await.expect("the workflow failed");
    assert_eq!(runs.load(Ordering::SeqCst), 1, "a short sleep suspended");

    let before = std::time::Instant::now();
    let handle = naps.start(2000).await.expect("start failed");
    let workflow_id = handle.workflow_id().to_owned();
    within(handle.result()).await.expect("the workflow failed");
    assert!(before.elapsed() >= Duration::from_millis(1900));
    assert_eq!(
        runs.load(Ordering::SeqCst),
        3,
        "a long sleep did not suspend"
    );
    assert_eq!(
        steps(&reader(&db).await, &workflow_id).await,
        [(0, "DBOS.sleep".to_owned())]
    );
    dbos.shutdown().await;
}

/// A parent awaiting a child that suspends waits for the child's outcome, not its suspension.
#[dbos_test_support::test]
async fn a_parent_waits_through_its_childs_suspension() {
    let db = test_database().await;
    let dbos = DBOS::new(suspending("suspend-child-app", &db));
    let child = dbos
        .register_workflow("child", |()| async {
            let found: Option<String> = dbos::recv_suspend(Some(TOPIC), HOUR).await?;
            Ok::<_, Error>(found)
        })
        .unwrap();
    let parent = dbos
        .register_workflow("parent", move |()| {
            let child = child.clone();
            async move {
                let options = StartOptions {
                    workflow_id: Some("the-child"),
                    ..StartOptions::default()
                };
                child.start_with((), options).await?.result().await
            }
        })
        .unwrap();
    dbos.launch().await.expect("launch failed");

    let handle = parent.start(()).await.expect("start failed");
    await_suspended(&reader(&db).await, "the-child").await;
    send(&dbos, "the-child", "approved").await;
    let found = within(handle.result()).await.expect("the parent failed");
    assert_eq!(found, Some("approved".to_owned()));
    dbos.shutdown().await;
}

/// A suspended workflow holds no slot of its queue, so the next one on it runs.
#[dbos_test_support::test]
async fn a_suspended_workflow_gives_up_its_queue_slot() {
    let db = test_database().await;
    let dbos = DBOS::new(suspending("suspend-slot-app", &db));
    let waits = dbos
        .register_workflow("waits", |()| async {
            let found: Option<String> = dbos::recv_suspend(Some(TOPIC), HOUR).await?;
            Ok::<_, Error>(found)
        })
        .unwrap();
    dbos.launch().await.expect("launch failed");
    dbos.register_queue(
        "one-at-a-time",
        QueueOptions {
            concurrency: Some(1),
            worker_concurrency: Some(1),
            ..QueueOptions::default()
        },
        QueueConflict::AlwaysUpdate,
    )
    .await
    .expect("registration failed");

    let reader = reader(&db).await;
    let mut handles = Vec::new();
    for id in ["first", "second"] {
        let options = StartOptions {
            workflow_id: Some(id),
            queue: Some(QueueRequest::new("one-at-a-time")),
            ..StartOptions::default()
        };
        handles.push(waits.start_with((), options).await.expect("start failed"));
    }
    for id in ["first", "second"] {
        await_suspended(&reader, id).await;
    }
    for handle in handles {
        send(&dbos, handle.workflow_id(), "approved").await;
        let found = within(handle.result()).await.expect("the workflow failed");
        assert_eq!(found, Some("approved".to_owned()));
    }
    dbos.shutdown().await;
}

/// A body that swallows the error has been superseded all the same: what it goes on to do is not
/// recorded, and what it returns is not the workflow's outcome.
#[dbos_test_support::test]
async fn a_body_that_swallows_its_suspension_records_nothing_more() {
    let db = test_database().await;
    let dbos = DBOS::new(suspending("suspend-swallow-app", &db));
    let waits = dbos
        .register_workflow("waits", |()| async {
            match dbos::recv_suspend::<String, EngineOnly>(Some(TOPIC), HOUR).await {
                Ok(found) => Ok::<_, Error>(found),
                Err(Error::WorkflowSuspended { .. }) => Ok(Some("swallowed".to_owned())),
                Err(error) => Err(error),
            }
        })
        .unwrap();
    dbos.launch().await.expect("launch failed");

    let handle = waits.start(()).await.expect("start failed");
    await_suspended(&reader(&db).await, handle.workflow_id()).await;
    send(&dbos, handle.workflow_id(), "approved").await;
    let found = within(handle.result()).await.expect("the workflow failed");
    assert_eq!(found, Some("approved".to_owned()));
    dbos.shutdown().await;
}

/// Cancelling a suspended workflow ends it.
#[dbos_test_support::test]
async fn a_suspended_workflow_can_be_cancelled() {
    let db = test_database().await;
    let dbos = DBOS::new(suspending("suspend-cancel-app", &db));
    let waits = dbos
        .register_workflow("waits", |()| async {
            dbos::sleep_suspend(HOUR).await?;
            Ok::<_, Error>(())
        })
        .unwrap();
    dbos.launch().await.expect("launch failed");

    let handle = waits.start(()).await.expect("start failed");
    let workflow_id = handle.workflow_id().to_owned();
    await_suspended(&reader(&db).await, &workflow_id).await;
    dbos.cancel(&workflow_id).await.expect("cancel failed");
    assert!(matches!(
        within(handle.result()).await,
        Err(Error::WorkflowCancelled { .. })
    ));
    dbos.shutdown().await;
}

/// Both calls are refused outside a workflow, inside a step and with suspend mode off, and a
/// refused call takes no step id.
#[dbos_test_support::test]
async fn a_suspending_call_is_refused_where_it_cannot_suspend() {
    assert!(matches!(
        dbos::recv_suspend::<String, EngineOnly>(Some(TOPIC), HOUR).await,
        Err(Error::NotInWorkflow { operation }) if operation == "recv_suspend"
    ));
    assert!(matches!(
        dbos::sleep_suspend::<EngineOnly>(HOUR).await,
        Err(Error::NotInWorkflow { operation }) if operation == "sleep_suspend"
    ));

    let db = test_database().await;
    let dbos = DBOS::new(config("suspend-off-app", &db));
    let refused = dbos
        .register_workflow("refused", |()| async {
            let mut refusals = vec![
                dbos::recv_suspend::<String, EngineOnly>(Some(TOPIC), HOUR)
                    .await
                    .err(),
                dbos::sleep_suspend::<EngineOnly>(HOUR).await.err(),
            ];
            let inside = dbos::step("inside", || async {
                Ok::<_, Error>(vec![
                    dbos::recv_suspend::<String, EngineOnly>(Some(TOPIC), HOUR)
                        .await
                        .unwrap_err()
                        .to_string(),
                    dbos::sleep_suspend::<EngineOnly>(HOUR)
                        .await
                        .unwrap_err()
                        .to_string(),
                ])
            })
            .await?;
            let mut said: Vec<String> =
                refusals.drain(..).map(|e| e.unwrap().to_string()).collect();
            said.extend(inside);
            Ok::<_, Error>(said)
        })
        .unwrap();
    dbos.launch().await.expect("launch failed");
    let handle = refused.start(()).await.expect("start failed");
    let workflow_id = handle.workflow_id().to_owned();
    let said = within(handle.result()).await.expect("the workflow failed");
    for (said, call) in said
        .iter()
        .zip(["recv_suspend", "sleep_suspend"].iter().cycle())
    {
        assert!(said.contains(call), "{said}");
    }
    assert!(said[0].contains("suspend_mode"), "{}", said[0]);
    assert!(said[1].contains("suspend_mode"), "{}", said[1]);
    assert!(said[2].contains("step"), "{}", said[2]);
    assert!(said[3].contains("step"), "{}", said[3]);
    assert_eq!(
        steps(&reader(&db).await, &workflow_id).await,
        [(0, "inside".to_owned())]
    );
    dbos.shutdown().await;
}

/// Launch fails with suspend mode on and no enterprise crate, or one that has no suspend mode.
#[dbos_test_support::test]
async fn suspend_mode_needs_an_enterprise_crate_that_has_it() {
    let db = test_database().await;
    let enterprises = [None, Some(Enterprise::new(DoesNotSuspend))];
    for enterprise in enterprises {
        let dbos = DBOS::new(Config {
            enterprise,
            ..suspending("suspend-missing-app", &db)
        });
        let refused = dbos.launch().await.expect_err("launched");
        assert!(
            matches!(&refused, Error::Config(said) if said.contains("dbos-enterprise")),
            "{refused}"
        );
    }
}
