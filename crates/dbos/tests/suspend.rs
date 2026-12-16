//! Suspend mode, from the application's side: the durable calls, and what becomes of an execution
//! that suspends. The enterprise crate's transactions are stood in for here and tested there.

// Runs off tokio too, through `#[dbos_test_support::test]`, so spawning and timers go through
// `dbos::__rt`: a direct tokio call would panic there. `clippy.toml` lists what that rules out.
#![deny(clippy::disallowed_methods, clippy::disallowed_types)]

use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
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
    SendMessage, SendOptions, ShutdownOptions, StartOptions, WorkflowRef,
};

use dbos_test_support::{GetWorkflow, TestDatabase, test_database};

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
             owner_xid = NULL, updated_at = {} WHERE workflow_uuid = $1",
            postgres.table("workflow_status"),
            postgres.now_ms()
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

    async fn suspend_result(
        &self,
        owner: WorkflowOwner<'_>,
        awaited: &[&str],
        suspend_key: &str,
    ) -> Result<bool, dbos::sysdb::Error> {
        let postgres = self.0.postgres();
        let table = postgres.table("workflow_status");
        let mut tx = postgres.pool().begin().await?;
        let statuses: Vec<String> = sqlx::query_scalar(AssertSqlSafe(format!(
            "SELECT status FROM {table} WHERE workflow_uuid = ANY($1::text[]) \
             ORDER BY workflow_uuid FOR NO KEY UPDATE"
        )))
        .bind(awaited)
        .fetch_all(&mut *tx)
        .await?;
        let finished = [
            "SUCCESS",
            "ERROR",
            "CANCELLED",
            "MAX_RECOVERY_ATTEMPTS_EXCEEDED",
        ];
        postgres.check_owner(&mut tx, owner).await?;
        if statuses.len() < awaited.len() || statuses.iter().any(|s| finished.contains(&s.as_str()))
        {
            return Ok(false);
        }
        sqlx::query(AssertSqlSafe(format!(
            "UPDATE {table} \
             SET result_waiter_ids = array_append(COALESCE(result_waiter_ids, '{{}}'), $1) \
             WHERE workflow_uuid = ANY($2::text[]) \
               AND NOT COALESCE($1 = ANY(COALESCE(result_waiter_ids, '{{}}')), FALSE)"
        )))
        .bind(owner.workflow_id)
        .bind(awaited)
        .execute(&mut *tx)
        .await?;
        sqlx::query(AssertSqlSafe(format!(
            "UPDATE {table} SET status = 'SUSPENDED', suspend_key = $2, \
             delay_until_epoch_ms = NULL, owner_xid = NULL, updated_at = {now} \
             WHERE workflow_uuid = $1",
            now = postgres.now_ms()
        )))
        .bind(owner.workflow_id)
        .bind(suspend_key)
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(true)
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

/// [`Suspends`], whose suspends commit and then lose their acknowledgement.
struct LosesAcknowledgements;

#[async_trait]
impl EnterpriseProvider for LosesAcknowledgements {
    async fn request_entitlements(
        &self,
        _: EntitlementRequest,
    ) -> Result<EntitlementAnswer, EntitlementFailure> {
        entitled()
    }

    fn suspend(&self, engine: EnterpriseEngine) -> dbos::Result<Box<dyn SuspendBackend>> {
        Ok(Box::new(Unacknowledged(StandIn(engine))))
    }
}

/// [`StandIn`], answering each suspend with what its retry finds, as when the commit's
/// acknowledgement is lost.
struct Unacknowledged(StandIn);

#[async_trait]
impl SuspendBackend for Unacknowledged {
    async fn suspend_recv(
        &self,
        owner: WorkflowOwner<'_>,
        topic: &str,
        wake_at: Timestamp,
    ) -> Result<bool, dbos::sysdb::Error> {
        self.0.suspend_recv(owner, topic, wake_at).await?;
        self.0.suspend_recv(owner, topic, wake_at).await
    }

    async fn suspend_sleep(
        &self,
        owner: WorkflowOwner<'_>,
        wake_at: Timestamp,
    ) -> Result<(), dbos::sysdb::Error> {
        self.0.suspend_sleep(owner, wake_at).await?;
        self.0.suspend_sleep(owner, wake_at).await
    }

    async fn suspend_result(
        &self,
        owner: WorkflowOwner<'_>,
        awaited: &[&str],
        suspend_key: &str,
    ) -> Result<bool, dbos::sysdb::Error> {
        self.0.suspend_result(owner, awaited, suspend_key).await?;
        self.0.suspend_result(owner, awaited, suspend_key).await
    }

    async fn transition_suspended_workflows(&self) -> Result<u64, dbos::sysdb::Error> {
        self.0.transition_suspended_workflows().await
    }
}

/// [`Suspends`], whose first result suspend that commits loses its acknowledgement, and is retried
/// only once what it awaits has finished. It sets `committed` when the commit lands, for the test
/// to finish the awaited workflows then.
struct LosesAcknowledgementPastAFinish(Arc<AtomicBool>);

#[async_trait]
impl EnterpriseProvider for LosesAcknowledgementPastAFinish {
    async fn request_entitlements(
        &self,
        _: EntitlementRequest,
    ) -> Result<EntitlementAnswer, EntitlementFailure> {
        entitled()
    }

    fn suspend(&self, engine: EnterpriseEngine) -> dbos::Result<Box<dyn SuspendBackend>> {
        Ok(Box::new(UnacknowledgedPastAFinish {
            inner: StandIn(engine),
            committed: Arc::clone(&self.0),
        }))
    }
}

/// See [`LosesAcknowledgementPastAFinish`].
struct UnacknowledgedPastAFinish {
    inner: StandIn,
    committed: Arc<AtomicBool>,
}

impl UnacknowledgedPastAFinish {
    /// Waits until every one of `awaited` has finished.
    async fn finished(&self, awaited: &[&str]) -> Result<(), dbos::sysdb::Error> {
        let postgres = self.inner.0.postgres();
        let unfinished = format!(
            "SELECT count(*) FROM {} WHERE workflow_uuid = ANY($1::text[]) \
             AND status NOT IN ('SUCCESS', 'ERROR', 'CANCELLED', 'MAX_RECOVERY_ATTEMPTS_EXCEEDED')",
            postgres.table("workflow_status")
        );
        within(async {
            loop {
                let left: i64 = sqlx::query_scalar(AssertSqlSafe(unfinished.as_str()))
                    .bind(awaited)
                    .fetch_one(postgres.pool())
                    .await?;
                if left == 0 {
                    return Ok(());
                }
                dbos::__rt::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
    }
}

#[async_trait]
impl SuspendBackend for UnacknowledgedPastAFinish {
    async fn suspend_recv(
        &self,
        owner: WorkflowOwner<'_>,
        topic: &str,
        wake_at: Timestamp,
    ) -> Result<bool, dbos::sysdb::Error> {
        self.inner.suspend_recv(owner, topic, wake_at).await
    }

    async fn suspend_sleep(
        &self,
        owner: WorkflowOwner<'_>,
        wake_at: Timestamp,
    ) -> Result<(), dbos::sysdb::Error> {
        self.inner.suspend_sleep(owner, wake_at).await
    }

    async fn suspend_result(
        &self,
        owner: WorkflowOwner<'_>,
        awaited: &[&str],
        suspend_key: &str,
    ) -> Result<bool, dbos::sysdb::Error> {
        let suspended = self
            .inner
            .suspend_result(owner, awaited, suspend_key)
            .await?;
        if !suspended || self.committed.swap(true, Ordering::SeqCst) {
            return Ok(suspended);
        }
        self.finished(awaited).await?;
        self.inner.suspend_result(owner, awaited, suspend_key).await
    }

    async fn transition_suspended_workflows(&self) -> Result<u64, dbos::sysdb::Error> {
        self.inner.transition_suspended_workflows().await
    }
}

/// [`Suspends`], keeping each result suspend's answer in order.
struct KeepsAnswers(Arc<Mutex<Vec<bool>>>);

#[async_trait]
impl EnterpriseProvider for KeepsAnswers {
    async fn request_entitlements(
        &self,
        _: EntitlementRequest,
    ) -> Result<EntitlementAnswer, EntitlementFailure> {
        entitled()
    }

    fn suspend(&self, engine: EnterpriseEngine) -> dbos::Result<Box<dyn SuspendBackend>> {
        Ok(Box::new(Answering {
            inner: StandIn(engine),
            answers: Arc::clone(&self.0),
        }))
    }
}

/// See [`KeepsAnswers`].
struct Answering {
    inner: StandIn,
    answers: Arc<Mutex<Vec<bool>>>,
}

#[async_trait]
impl SuspendBackend for Answering {
    async fn suspend_recv(
        &self,
        owner: WorkflowOwner<'_>,
        topic: &str,
        wake_at: Timestamp,
    ) -> Result<bool, dbos::sysdb::Error> {
        self.inner.suspend_recv(owner, topic, wake_at).await
    }

    async fn suspend_sleep(
        &self,
        owner: WorkflowOwner<'_>,
        wake_at: Timestamp,
    ) -> Result<(), dbos::sysdb::Error> {
        self.inner.suspend_sleep(owner, wake_at).await
    }

    async fn suspend_result(
        &self,
        owner: WorkflowOwner<'_>,
        awaited: &[&str],
        suspend_key: &str,
    ) -> Result<bool, dbos::sysdb::Error> {
        let suspended = self
            .inner
            .suspend_result(owner, awaited, suspend_key)
            .await?;
        self.answers.lock().unwrap().push(suspended);
        Ok(suspended)
    }

    async fn transition_suspended_workflows(&self) -> Result<u64, dbos::sysdb::Error> {
        self.inner.transition_suspended_workflows().await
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
    send_on(TOPIC, dbos, workflow_id, message).await;
}

/// Sends `message` to `workflow_id` on `topic`.
async fn send_on(topic: &str, dbos: &DBOS, workflow_id: &str, message: &str) {
    dbos.send_with(
        SendMessage {
            topic: Some(topic),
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
    let runs = Arc::new(AtomicU32::new(0));
    let counted = Arc::clone(&runs);
    let waits = dbos
        .register_workflow("waits", move |()| {
            counted.fetch_add(1, Ordering::SeqCst);
            async {
                let found: Option<String> =
                    dbos::recv_suspend(Some(TOPIC), Duration::from_secs(2)).await?;
                Ok::<_, Error>(found)
            }
        })
        .unwrap();
    dbos.launch().await.expect("launch failed");

    assert_eq!(within(waits.run(())).await.expect("it failed"), None);
    assert_eq!(runs.load(Ordering::SeqCst), 2, "it did not suspend");
    dbos.shutdown().await;
}

/// Registers a workflow that receives on [`TOPIC`] and then on `second_topic`, suspending, and
/// counts its runs in `runs`.
fn register_receives_twice(
    dbos: &DBOS,
    second_topic: &'static str,
    runs: &Arc<AtomicU32>,
) -> WorkflowRef<(), Vec<Option<String>>> {
    let counted = Arc::clone(runs);
    dbos.register_workflow("receives-twice", move |()| {
        counted.fetch_add(1, Ordering::SeqCst);
        async move {
            let first: Option<String> = dbos::recv_suspend(Some(TOPIC), HOUR).await?;
            let second: Option<String> = dbos::recv_suspend(Some(second_topic), HOUR).await?;
            Ok::<_, Error>(vec![first, second])
        }
    })
    .unwrap()
}

/// A workflow that suspends a second time is resumed a second time, and replays its first receive
/// rather than suspending on it again.
#[dbos_test_support::test]
async fn a_workflow_suspends_twice() {
    let db = test_database().await;
    let dbos = DBOS::new(suspending("suspend-twice-app", &db));
    let runs = Arc::new(AtomicU32::new(0));
    let receives = register_receives_twice(&dbos, "another", &runs);
    dbos.launch().await.expect("launch failed");

    let handle = receives.start(()).await.expect("start failed");
    let workflow_id = handle.workflow_id().to_owned();
    let reader = reader(&db).await;
    await_suspended(&reader, &workflow_id).await;
    send(&dbos, &workflow_id, "one").await;
    // The row still says `SUSPENDED` until the first suspension is over.
    within(async {
        while runs.load(Ordering::SeqCst) < 2 {
            dbos::__rt::sleep(Duration::from_millis(20)).await;
        }
    })
    .await;
    await_suspended(&reader, &workflow_id).await;
    // On another topic, so that no message is left for the first receive to find.
    send_on("another", &dbos, &workflow_id, "two").await;

    let found = within(handle.result()).await.expect("the workflow failed");
    assert_eq!(found, [Some("one".to_owned()), Some("two".to_owned())]);
    assert_eq!(runs.load(Ordering::SeqCst), 3);
    assert_eq!(
        steps(&reader, &workflow_id).await,
        [
            (0, "DBOS.recv".to_owned()),
            (1, "DBOS.sleep".to_owned()),
            (2, "DBOS.recv".to_owned()),
            (3, "DBOS.sleep".to_owned()),
        ]
    );
    dbos.shutdown().await;
}

/// Two messages sent to a suspended workflow are received in the order they were sent.
#[dbos_test_support::test]
async fn a_suspended_workflow_receives_its_messages_in_order() {
    let db = test_database().await;
    let dbos = DBOS::new(suspending("suspend-order-app", &db));
    let receives = register_receives_twice(&dbos, TOPIC, &Arc::default());
    dbos.launch().await.expect("launch failed");

    let handle = receives.start(()).await.expect("start failed");
    await_suspended(&reader(&db).await, handle.workflow_id()).await;
    send(&dbos, handle.workflow_id(), "one").await;
    send(&dbos, handle.workflow_id(), "two").await;
    let found = within(handle.result()).await.expect("the workflow failed");
    assert_eq!(found, [Some("one".to_owned()), Some("two".to_owned())]);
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

/// A parent awaiting a child that suspends waits for the child's outcome, not its suspension, and
/// in the one execution.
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
    let runs = Arc::new(AtomicU32::new(0));
    let counted = Arc::clone(&runs);
    let parent = dbos
        .register_workflow("parent", move |()| {
            counted.fetch_add(1, Ordering::SeqCst);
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
    let parent_id = handle.workflow_id().to_owned();
    let found = within(handle.result()).await.expect("the parent failed");
    assert_eq!(found, Some("approved".to_owned()));
    assert_eq!(runs.load(Ordering::SeqCst), 1);
    assert_eq!(
        steps(&reader(&db).await, &parent_id).await,
        [(0, "child".to_owned()), (1, "DBOS.getResult".to_owned())]
    );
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
                Err(Error::WorkflowSuspended { .. }) => {
                    let after = dbos::step("after", || async { Ok::<_, Error>(()) }).await;
                    assert!(after.is_err(), "a step was recorded");
                    Ok(Some("swallowed".to_owned()))
                }
                Err(error) => Err(error),
            }
        })
        .unwrap();
    dbos.launch().await.expect("launch failed");

    let handle = waits.start(()).await.expect("start failed");
    let workflow_id = handle.workflow_id().to_owned();
    let reader = reader(&db).await;
    await_suspended(&reader, &workflow_id).await;
    send(&dbos, &workflow_id, "approved").await;
    let found = within(handle.result()).await.expect("the workflow failed");
    assert_eq!(found, Some("approved".to_owned()));
    assert_eq!(
        steps(&reader, &workflow_id).await,
        [(0, "DBOS.recv".to_owned()), (1, "DBOS.sleep".to_owned())]
    );
    dbos.shutdown().await;
}

/// A body that unwraps the error panics after the workflow has suspended, which is not its outcome:
/// the workflow runs again once its message arrives.
#[dbos_test_support::test]
async fn a_body_that_panics_on_its_suspension_stays_suspended() {
    let db = test_database().await;
    let dbos = DBOS::new(suspending("suspend-panic-app", &db));
    let waits = dbos
        .register_workflow("waits", |()| async {
            let found = dbos::recv_suspend::<String, EngineOnly>(Some(TOPIC), HOUR).await;
            Ok::<_, Error>(found.unwrap())
        })
        .unwrap();
    dbos.launch().await.expect("launch failed");

    let handle = waits.start(()).await.expect("start failed");
    let workflow_id = handle.workflow_id().to_owned();
    let reader = reader(&db).await;
    await_suspended(&reader, &workflow_id).await;
    send(&dbos, &workflow_id, "approved").await;
    let found = within(handle.result()).await.expect("the workflow failed");
    assert_eq!(found, Some("approved".to_owned()));
    dbos.shutdown().await;
}

/// An execution whose body swallows the error ends all the same, rather than waiting for the
/// workflow to finish: a graceful shutdown finds nothing running.
#[dbos_test_support::test]
async fn a_body_that_swallows_its_suspension_leaves_nothing_running() {
    let db = test_database().await;
    let dbos = DBOS::new(suspending("suspend-drain-app", &db));
    let (ended, has_ended) = tokio::sync::oneshot::channel();
    let ended = Arc::new(Mutex::new(Some(ended)));
    let waits = dbos
        .register_workflow("waits", move |()| {
            let ended = ended.lock().unwrap().take();
            async move {
                let suspended = dbos::sleep_suspend::<EngineOnly>(HOUR).await;
                ended.map(|ended| ended.send(suspended.is_err()));
                Ok::<_, Error>(())
            }
        })
        .unwrap();
    dbos.launch().await.expect("launch failed");

    waits.start(()).await.expect("start failed");
    assert!(within(has_ended).await.unwrap(), "it did not suspend");
    let before = std::time::Instant::now();
    dbos.shutdown_with(ShutdownOptions {
        workflow_completion_timeout: DEADLINE,
    })
    .await;
    assert!(before.elapsed() < DEADLINE / 2, "shutdown waited for it");
}

/// A suspend whose commit's acknowledgement is lost ends its execution all the same, rather than
/// waiting for the workflow to finish: its retry finds the workflow no longer owned.
#[dbos_test_support::test]
async fn a_suspend_whose_acknowledgement_is_lost_leaves_nothing_running() {
    let db = test_database().await;
    let dbos = DBOS::new(Config {
        enterprise: Some(Enterprise::new(LosesAcknowledgements)),
        ..suspending("suspend-unacknowledged-app", &db)
    });
    let (ended, has_ended) = tokio::sync::oneshot::channel();
    let ended = Arc::new(Mutex::new(Some(ended)));
    let waits = dbos
        .register_workflow("waits", move |()| {
            let ended = ended.lock().unwrap().take();
            async move {
                let found = dbos::recv_suspend::<String, EngineOnly>(Some(TOPIC), HOUR).await;
                let suspended = matches!(found, Err(Error::WorkflowSuspended { .. }));
                ended.map(|ended| ended.send(suspended));
                found
            }
        })
        .unwrap();
    dbos.launch().await.expect("launch failed");

    let handle = waits.start(()).await.expect("start failed");
    assert!(
        within(has_ended).await.unwrap(),
        "it did not end as suspended"
    );
    let reader = reader(&db).await;
    await_suspended(&reader, handle.workflow_id()).await;
    let before = std::time::Instant::now();
    dbos.shutdown_with(ShutdownOptions {
        workflow_completion_timeout: DEADLINE,
    })
    .await;
    assert!(before.elapsed() < DEADLINE / 2, "shutdown waited for it");
}

/// With suspend mode off, every suspending call is refused on a replay too, even of a wait that
/// finished while it was on.
#[dbos_test_support::test]
async fn a_suspending_call_is_refused_on_replay_with_suspend_mode_off() {
    let db = test_database().await;
    // One workflow per call, so each refusal is the one its fork reaches.
    let register = |dbos: &DBOS| {
        let receives = dbos
            .register_workflow("receives", |()| async {
                let id = dbos::workflow_id().unwrap();
                let message = SendMessage {
                    topic: Some(TOPIC),
                    ..SendMessage::new(&id, &"to myself")
                };
                dbos::send_with(message, SendOptions::default()).await?;
                let found: Option<String> = dbos::recv_suspend(Some(TOPIC), HOUR).await?;
                Ok::<_, Error>(found)
            })
            .unwrap();
        let sleeps = dbos
            .register_workflow("sleeps", |()| async {
                dbos::sleep_suspend(Duration::from_millis(50)).await?;
                Ok::<_, Error>(None::<String>)
            })
            .unwrap();
        let quick = dbos
            .register_workflow("quick", |()| async {
                Ok::<_, Error>(Some("done".to_owned()))
            })
            .unwrap();
        let awaits = {
            let quick = quick.clone();
            dbos.register_workflow("awaits", move |()| {
                let quick = quick.clone();
                async move { start_child(&quick, "awaited").await?.result_suspend().await }
            })
            .unwrap()
        };
        let selects = dbos
            .register_workflow("selects", move |()| {
                let quick = quick.clone();
                async move {
                    start_child(&quick, "selected").await?;
                    let winner = dbos::select_workflow_suspend::<EngineOnly>(&["selected"]).await?;
                    Ok::<_, Error>(Some(winner))
                }
            })
            .unwrap();
        [receives, sleeps, awaits, selects]
    };
    let on = suspending("suspend-turned-off-app", &db);
    let dbos = DBOS::new(on.clone());
    let [receives, sleeps, awaits, selects] = register(&dbos);
    dbos.launch().await.expect("launch failed");
    for (waits, id) in [
        (&receives, "receives"),
        (&sleeps, "sleeps"),
        (&awaits, "awaits"),
        (&selects, "selects"),
    ] {
        let options = StartOptions {
            workflow_id: Some(id),
            ..StartOptions::default()
        };
        let handle = waits.start_with((), options).await.expect("start failed");
        within(handle.result()).await.expect("the workflow failed");
    }
    dbos.shutdown().await;

    let dbos = DBOS::new(Config {
        suspend_mode: false,
        ..on
    });
    register(&dbos);
    dbos.launch().await.expect("launch failed");
    // The receive's steps are the send, the receive and its deadline: forked past all of them and
    // from the receive. The sleep's one step: forked past it and from it. The awaits' steps are the
    // child's start and the wait: forked past both and from the wait.
    for (id, start_step, call) in [
        ("receives", 3, "recv_suspend"),
        ("receives", 1, "recv_suspend"),
        ("sleeps", 1, "sleep_suspend"),
        ("sleeps", 0, "sleep_suspend"),
        ("awaits", 2, "result_suspend"),
        ("awaits", 1, "result_suspend"),
        ("selects", 2, "select_workflow_suspend"),
        ("selects", 1, "select_workflow_suspend"),
    ] {
        let refused = dbos
            .fork::<Option<String>, EngineOnly>(id, start_step)
            .await
            .expect("fork failed");
        let refused = within(refused.result())
            .await
            .expect_err("it was not refused");
        let said = refused.to_string();
        assert!(
            said.contains(call) && said.contains("suspend_mode"),
            "{id} from {start_step}: {said}"
        );
    }
    dbos.shutdown().await;
}

/// What the workflow recorded at `step_id`.
async fn output_at(reader: &PostgresSystemDatabase, workflow_id: &str, step_id: i32) -> String {
    reader
        .list_workflow_steps(workflow_id, true, None, None, None)
        .await
        .expect("read failed")
        .into_iter()
        .find(|step| step.step_id == step_id)
        .and_then(|step| step.output)
        .unwrap_or_else(|| panic!("nothing recorded at step {step_id}"))
}

/// Waits for the workflow to record its step `step_id`, and returns what it recorded.
async fn await_output_at(
    reader: &PostgresSystemDatabase,
    workflow_id: &str,
    step_id: i32,
) -> String {
    dbos::__rt::timeout(DEADLINE, async {
        loop {
            let steps = reader
                .list_workflow_steps(workflow_id, true, None, None, None)
                .await
                .expect("read failed");
            if let Some(output) = steps
                .into_iter()
                .find(|step| step.step_id == step_id)
                .and_then(|step| step.output)
            {
                return output;
            }
            dbos::__rt::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the step was never recorded")
}

/// The time a suspended workflow is due, on the database's clock.
async fn due_at(db: &TestDatabase, workflow_id: &str) -> String {
    let due: Option<i64> = sqlx::query_scalar(
        "SELECT delay_until_epoch_ms FROM dbos.workflow_status WHERE workflow_uuid = $1",
    )
    .bind(workflow_id)
    .fetch_one(&db.pool().await)
    .await
    .expect("read failed");
    due.expect("no due time").to_string()
}

/// The database's clock, in epoch milliseconds.
async fn database_now_ms(db: &TestDatabase) -> i64 {
    sqlx::query_scalar("SELECT (EXTRACT(epoch FROM clock_timestamp()) * 1000)::bigint")
        .fetch_one(&db.pool().await)
        .await
        .expect("read failed")
}

/// Registers "waits", which receives on [`TOPIC`] for an hour, with [`dbos::recv_suspend`] if
/// `suspends` and with [`dbos::recv`] if not.
fn register_receive(dbos: &DBOS, suspends: bool) -> WorkflowRef<(), Option<String>> {
    dbos.register_workflow("waits", move |()| async move {
        let found: Option<String> = if suspends {
            dbos::recv_suspend(Some(TOPIC), HOUR).await?
        } else {
            dbos::recv(Some(TOPIC), HOUR).await?
        };
        Ok::<_, Error>(found)
    })
    .unwrap()
}

/// Registers "waits", which sleeps for `duration`, with [`dbos::sleep_suspend`] if `suspends` and
/// with [`dbos::sleep`] if not.
fn register_sleep(dbos: &DBOS, suspends: bool, duration: Duration) -> WorkflowRef<(), ()> {
    dbos.register_workflow("waits", move |()| async move {
        if suspends {
            dbos::sleep_suspend(duration).await
        } else {
            dbos::sleep(duration).await
        }
    })
    .unwrap()
}

/// The workflow "waits" with id `workflow_id`, started on `first`, which this process is not.
async fn recovered<R>(
    dbos: &DBOS,
    first: &str,
    workflow_id: &str,
) -> dbos::WorkflowHandle<R, EngineOnly> {
    dbos.recover_workflows(&[first])
        .await
        .expect("recovery failed");
    dbos.retrieve_workflow(workflow_id)
        .expect("retrieve failed")
}

/// A workflow suspended in [`dbos::recv_suspend`] and resumed by code that calls [`dbos::recv`]
/// instead replays the same steps: it keeps the recorded deadline and takes the message.
#[dbos_test_support::test]
async fn a_suspended_receive_resumes_as_a_plain_receive() {
    let db = test_database().await;
    let config = suspending("suspend-to-plain-recv-app", &db);
    let dbos = DBOS::new(config.clone());
    let waits = register_receive(&dbos, true);
    dbos.launch().await.expect("launch failed");
    let options = StartOptions {
        workflow_id: Some("switched"),
        ..StartOptions::default()
    };
    waits.start_with((), options).await.expect("start failed");
    let reader = reader(&db).await;
    await_suspended(&reader, "switched").await;
    let deadline = output_at(&reader, "switched", 1).await;
    dbos.shutdown().await;

    let dbos = DBOS::new(config);
    register_receive(&dbos, false);
    dbos.launch().await.expect("launch failed");
    send(&dbos, "switched", "approved").await;
    let handle = dbos
        .retrieve_workflow::<Option<String>, EngineOnly>("switched")
        .expect("retrieve failed");
    let found = within(handle.result()).await.expect("the workflow failed");
    assert_eq!(found, Some("approved".to_owned()));
    assert_eq!(
        steps(&reader, "switched").await,
        [(0, "DBOS.recv".to_owned()), (1, "DBOS.sleep".to_owned())]
    );
    assert_eq!(output_at(&reader, "switched", 1).await, deadline);
    dbos.shutdown().await;
}

/// A workflow waiting in [`dbos::recv`] and recovered by code that calls [`dbos::recv_suspend`]
/// instead suspends until the deadline the first execution recorded, and takes the message.
#[dbos_test_support::test]
async fn a_plain_receive_resumes_as_a_suspended_receive() {
    let db = test_database().await;
    let config = suspending("plain-to-suspend-recv-app", &db);
    let dbos = DBOS::new(Config {
        executor_id: Some("first".to_owned()),
        ..config.clone()
    });
    let waits = register_receive(&dbos, false);
    dbos.launch().await.expect("launch failed");
    let options = StartOptions {
        workflow_id: Some("switched"),
        ..StartOptions::default()
    };
    waits.start_with((), options).await.expect("start failed");
    let reader = reader(&db).await;
    let deadline = await_output_at(&reader, "switched", 1).await;
    // Ends the execution mid-wait, leaving the workflow `PENDING` on "first".
    dbos.shutdown().await;

    let dbos = DBOS::new(config);
    register_receive(&dbos, true);
    dbos.launch().await.expect("launch failed");
    let handle = recovered::<Option<String>>(&dbos, "first", "switched").await;
    await_suspended(&reader, "switched").await;
    assert_eq!(due_at(&db, "switched").await, deadline);
    send(&dbos, "switched", "approved").await;
    let found = within(handle.result()).await.expect("the workflow failed");
    assert_eq!(found, Some("approved".to_owned()));
    assert_eq!(
        steps(&reader, "switched").await,
        [(0, "DBOS.recv".to_owned()), (1, "DBOS.sleep".to_owned())]
    );
    assert_eq!(output_at(&reader, "switched", 1).await, deadline);
    dbos.shutdown().await;
}

/// A workflow suspended in [`dbos::sleep_suspend`] and resumed by code that calls [`dbos::sleep`]
/// instead wakes at the recorded time, not at the new code's hour.
#[dbos_test_support::test]
async fn a_suspended_sleep_resumes_as_a_plain_sleep() {
    let db = test_database().await;
    let config = suspending("suspend-to-plain-sleep-app", &db);
    let dbos = DBOS::new(config.clone());
    let waits = register_sleep(&dbos, true, Duration::from_secs(3));
    dbos.launch().await.expect("launch failed");
    let options = StartOptions {
        workflow_id: Some("switched"),
        ..StartOptions::default()
    };
    waits.start_with((), options).await.expect("start failed");
    let reader = reader(&db).await;
    await_suspended(&reader, "switched").await;
    let wake = output_at(&reader, "switched", 0).await;
    dbos.shutdown().await;

    let dbos = DBOS::new(config);
    register_sleep(&dbos, false, HOUR);
    dbos.launch().await.expect("launch failed");
    let handle = dbos
        .retrieve_workflow::<(), EngineOnly>("switched")
        .expect("retrieve failed");
    within(handle.result()).await.expect("the workflow failed");
    assert_eq!(
        steps(&reader, "switched").await,
        [(0, "DBOS.sleep".to_owned())]
    );
    assert_eq!(output_at(&reader, "switched", 0).await, wake);
    dbos.shutdown().await;
}

/// A workflow sleeping in [`dbos::sleep`] and recovered by code that calls [`dbos::sleep_suspend`]
/// instead suspends until the wake time the first execution recorded, not the new code's hour.
#[dbos_test_support::test]
async fn a_plain_sleep_resumes_as_a_suspended_sleep() {
    let db = test_database().await;
    let config = suspending("plain-to-suspend-sleep-app", &db);
    let dbos = DBOS::new(Config {
        executor_id: Some("first".to_owned()),
        ..config.clone()
    });
    let waits = register_sleep(&dbos, false, Duration::from_secs(6));
    dbos.launch().await.expect("launch failed");
    let options = StartOptions {
        workflow_id: Some("switched"),
        ..StartOptions::default()
    };
    waits.start_with((), options).await.expect("start failed");
    let reader = reader(&db).await;
    let wake = await_output_at(&reader, "switched", 0).await;
    // Ends the execution mid-sleep, leaving the workflow `PENDING` on "first".
    dbos.shutdown().await;

    let dbos = DBOS::new(config);
    register_sleep(&dbos, true, HOUR);
    dbos.launch().await.expect("launch failed");
    // The replay suspends only with more than a second left, so a slow restart could leave it
    // nothing to suspend for. Refused here, rather than as a workflow that never suspends.
    let left = wake.parse::<i64>().expect("not a wake time") - database_now_ms(&db).await;
    assert!(
        left > 3000,
        "the restart was too slow: {left} ms of the sleep left"
    );
    let handle = recovered::<()>(&dbos, "first", "switched").await;
    await_suspended(&reader, "switched").await;
    assert_eq!(due_at(&db, "switched").await, wake);
    within(handle.result()).await.expect("the workflow failed");
    assert_eq!(
        steps(&reader, "switched").await,
        [(0, "DBOS.sleep".to_owned())]
    );
    assert_eq!(output_at(&reader, "switched", 0).await, wake);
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

/// Both calls are refused outside a workflow, inside a step and with suspend mode off, and record
/// nothing.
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
        // After the ids of the receive, its deadline and the sleep, which are taken either way.
        [(3, "inside".to_owned())]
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

/// A workflow's `suspend_key`.
async fn suspend_key_of(db: &TestDatabase, workflow_id: &str) -> Option<String> {
    sqlx::query_scalar("SELECT suspend_key FROM dbos.workflow_status WHERE workflow_uuid = $1")
        .bind(workflow_id)
        .fetch_one(&db.pool().await)
        .await
        .expect("read failed")
}

/// The workflows listed in `workflow_id`'s `result_waiter_ids`.
async fn waiters_of(db: &TestDatabase, workflow_id: &str) -> Option<Vec<String>> {
    sqlx::query_scalar(
        "SELECT result_waiter_ids FROM dbos.workflow_status WHERE workflow_uuid = $1",
    )
    .bind(workflow_id)
    .fetch_one(&db.pool().await)
    .await
    .expect("read failed")
}

const PARENT: &str = "the-parent";
const CHILD: &str = "the-child";

/// Registers "child", which receives on [`TOPIC`] without suspending, and "awaits", which starts it
/// as [`CHILD`] and awaits its result, with `result_suspend` if `suspends` and `result` if not,
/// counting its runs in `runs`.
fn register_await(
    dbos: &DBOS,
    suspends: bool,
    runs: &Arc<AtomicU32>,
) -> WorkflowRef<(), Option<String>> {
    let child = dbos
        .register_workflow("child", |()| async {
            let found: Option<String> = dbos::recv(Some(TOPIC), HOUR).await?;
            Ok::<_, Error>(found)
        })
        .unwrap();
    let counted = Arc::clone(runs);
    dbos.register_workflow("awaits", move |()| {
        counted.fetch_add(1, Ordering::SeqCst);
        let child = child.clone();
        async move {
            let options = StartOptions {
                workflow_id: Some(CHILD),
                ..StartOptions::default()
            };
            let handle = child.start_with((), options).await?;
            if suspends {
                handle.result_suspend().await
            } else {
                handle.result().await
            }
        }
    })
    .unwrap()
}

/// Starts "awaits" as [`PARENT`].
async fn start_parent(awaits: &WorkflowRef<(), Option<String>>) {
    let options = StartOptions {
        workflow_id: Some(PARENT),
        ..StartOptions::default()
    };
    awaits.start_with((), options).await.expect("start failed");
}

/// The parent's result, through a handle retrieved by id.
async fn parent_result(dbos: &DBOS) -> Option<String> {
    let handle = dbos
        .retrieve_workflow::<Option<String>, EngineOnly>(PARENT)
        .expect("retrieve failed");
    within(handle.result()).await.expect("the parent failed")
}

/// A workflow awaiting a child that has not finished suspends, listed in the child's
/// `result_waiter_ids`, and the child's finish resumes it. It records what `result` records.
#[dbos_test_support::test]
async fn a_workflow_suspends_on_its_childs_result() {
    let db = test_database().await;
    let dbos = DBOS::new(suspending("result-suspend-app", &db));
    let runs = Arc::new(AtomicU32::new(0));
    let awaits = register_await(&dbos, true, &runs);
    dbos.launch().await.expect("launch failed");

    start_parent(&awaits).await;
    let reader = reader(&db).await;
    await_suspended(&reader, PARENT).await;
    assert_eq!(
        suspend_key_of(&db, PARENT).await.as_deref(),
        Some("__dbos_result__:the-child")
    );
    assert_eq!(waiters_of(&db, CHILD).await, Some(vec![PARENT.to_owned()]));

    send(&dbos, CHILD, "approved").await;
    assert_eq!(parent_result(&dbos).await, Some("approved".to_owned()));
    assert_eq!(runs.load(Ordering::SeqCst), 2);
    assert_eq!(
        steps(&reader, PARENT).await,
        [(0, "child".to_owned()), (1, "DBOS.getResult".to_owned())]
    );
    dbos.shutdown().await;
}

/// A workflow racing two children that have not finished suspends, listed in both, and the first
/// to finish resumes it and wins. It records what `select_workflow` records.
#[dbos_test_support::test]
async fn a_workflow_suspends_on_the_first_of_its_children() {
    let db = test_database().await;
    let dbos = DBOS::new(suspending("select-suspend-app", &db));
    let child = dbos
        .register_workflow("child", |()| async {
            let found: Option<String> = dbos::recv(Some(TOPIC), HOUR).await?;
            Ok::<_, Error>(found)
        })
        .unwrap();
    let runs = Arc::new(AtomicU32::new(0));
    let counted = Arc::clone(&runs);
    let races = dbos
        .register_workflow("races", move |()| {
            counted.fetch_add(1, Ordering::SeqCst);
            let child = child.clone();
            async move {
                for id in ["a", "b"] {
                    let options = StartOptions {
                        workflow_id: Some(id),
                        ..StartOptions::default()
                    };
                    child.start_with((), options).await?;
                }
                dbos::select_workflow_suspend::<EngineOnly>(&["a", "b"]).await
            }
        })
        .unwrap();
    dbos.launch().await.expect("launch failed");

    let options = StartOptions {
        workflow_id: Some(PARENT),
        ..StartOptions::default()
    };
    let handle = races.start_with((), options).await.expect("start failed");
    let reader = reader(&db).await;
    await_suspended(&reader, PARENT).await;
    assert_eq!(
        suspend_key_of(&db, PARENT).await.as_deref(),
        Some("__dbos_wait_first__")
    );
    for id in ["a", "b"] {
        assert_eq!(
            waiters_of(&db, id).await,
            Some(vec![PARENT.to_owned()]),
            "{id}"
        );
    }

    send(&dbos, "b", "approved").await;
    assert_eq!(within(handle.result()).await.expect("it failed"), "b");
    assert_eq!(runs.load(Ordering::SeqCst), 2);
    assert_eq!(
        steps(&reader, PARENT).await,
        [
            (0, "child".to_owned()),
            (1, "child".to_owned()),
            (2, "DBOS.selectWorkflow".to_owned())
        ]
    );
    dbos.shutdown().await;
}

/// Neither call suspends on a workflow that has finished already, and neither lists the waiter
/// anywhere.
#[dbos_test_support::test]
async fn a_finished_workflow_is_awaited_without_suspending() {
    let db = test_database().await;
    let dbos = DBOS::new(suspending("result-finished-app", &db));
    let quick = dbos
        .register_workflow("quick", |()| async { Ok::<_, Error>(7_u32) })
        .unwrap();
    let slow = dbos
        .register_workflow("slow", |()| async {
            let found: Option<String> = dbos::recv(Some(TOPIC), HOUR).await?;
            Ok::<_, Error>(found)
        })
        .unwrap();
    let runs = Arc::new(AtomicU32::new(0));
    let counted = Arc::clone(&runs);
    let awaits = dbos
        .register_workflow("awaits", move |()| {
            counted.fetch_add(1, Ordering::SeqCst);
            let (quick, slow) = (quick.clone(), slow.clone());
            async move {
                let options = StartOptions {
                    workflow_id: Some("quick"),
                    ..StartOptions::default()
                };
                let done = quick.start_with((), options).await?;
                let options = StartOptions {
                    workflow_id: Some("slow"),
                    ..StartOptions::default()
                };
                slow.start_with((), options).await?;
                dbos::join_workflows(&["quick"]).await?;
                let winner = dbos::select_workflow_suspend(&["quick", "slow"]).await?;
                let first = dbos::select_workflow_suspend(&["slow", "quick"]).await?;
                Ok::<_, Error>((done.result_suspend().await?, winner, first))
            }
        })
        .unwrap();
    dbos.launch().await.expect("launch failed");

    let handle = awaits.start(()).await.expect("start failed");
    let (value, winner, first) = within(handle.result()).await.expect("it failed");
    assert_eq!(
        (value, winner.as_str(), first.as_str()),
        (7, "quick", "quick")
    );
    assert_eq!(runs.load(Ordering::SeqCst), 1, "it suspended");
    assert_eq!(waiters_of(&db, "quick").await, None);
    assert_eq!(waiters_of(&db, "slow").await, None);
    send(&dbos, "slow", "done").await;
    dbos.shutdown().await;
}

/// A workflow suspended in `result_suspend` and resumed by code that calls `result` instead takes
/// the child's outcome at the same step.
#[dbos_test_support::test]
async fn a_suspended_result_resumes_as_a_plain_result() {
    let db = test_database().await;
    let config = suspending("suspend-to-plain-result-app", &db);
    let dbos = DBOS::new(config.clone());
    let runs = Arc::new(AtomicU32::new(0));
    let awaits = register_await(&dbos, true, &runs);
    dbos.launch().await.expect("launch failed");
    start_parent(&awaits).await;
    let reader = reader(&db).await;
    await_suspended(&reader, PARENT).await;
    // Leaves the child `PENDING`, for the next launch to recover.
    dbos.shutdown().await;

    let dbos = DBOS::new(config);
    register_await(&dbos, false, &runs);
    dbos.launch().await.expect("launch failed");
    send(&dbos, CHILD, "approved").await;
    assert_eq!(parent_result(&dbos).await, Some("approved".to_owned()));
    assert_eq!(
        steps(&reader, PARENT).await,
        [(0, "child".to_owned()), (1, "DBOS.getResult".to_owned())]
    );
    dbos.shutdown().await;
}

/// A workflow waiting in `result` and recovered by code that calls `result_suspend` instead
/// suspends, and takes the child's outcome at the same step.
#[dbos_test_support::test]
async fn a_plain_result_resumes_as_a_suspended_result() {
    let db = test_database().await;
    let config = suspending("plain-to-suspend-result-app", &db);
    let dbos = DBOS::new(Config {
        executor_id: Some("first".to_owned()),
        ..config.clone()
    });
    let runs = Arc::new(AtomicU32::new(0));
    let awaits = register_await(&dbos, false, &runs);
    dbos.launch().await.expect("launch failed");
    start_parent(&awaits).await;
    let reader = reader(&db).await;
    // The child's receive records its deadline at step 1 once it waits.
    await_output_at(&reader, CHILD, 1).await;
    // Ends both executions, leaving both workflows `PENDING` on "first".
    dbos.shutdown().await;

    let dbos = DBOS::new(config);
    register_await(&dbos, true, &runs);
    dbos.launch().await.expect("launch failed");
    dbos.recover_workflows(&["first"])
        .await
        .expect("recovery failed");
    await_suspended(&reader, PARENT).await;
    send(&dbos, CHILD, "approved").await;
    assert_eq!(parent_result(&dbos).await, Some("approved".to_owned()));
    assert_eq!(
        steps(&reader, PARENT).await,
        [(0, "child".to_owned()), (1, "DBOS.getResult".to_owned())]
    );
    dbos.shutdown().await;
}

/// Both calls are refused outside a workflow body, with suspend mode off (after taking their step
/// ids), inside a step, and, for `result_suspend`, on a Client's handle.
#[dbos_test_support::test]
async fn a_result_suspend_is_refused_where_it_cannot_suspend() {
    assert!(matches!(
        dbos::select_workflow_suspend::<EngineOnly>(&["other"]).await,
        Err(Error::NotInWorkflow { operation }) if operation == "select_workflow_suspend"
    ));

    let db = test_database().await;
    let dbos = DBOS::new(config("result-suspend-off-app", &db));
    let refused = dbos
        .register_workflow("refused", |()| async {
            let handle = dbos::retrieve_workflow::<u32, EngineOnly>("other")?;
            let mut said = vec![
                handle.result_suspend().await.unwrap_err().to_string(),
                dbos::select_workflow_suspend::<EngineOnly>(&["other"])
                    .await
                    .unwrap_err()
                    .to_string(),
            ];
            let inside = dbos::step("inside", || async {
                let handle = dbos::retrieve_workflow::<u32, EngineOnly>("other")?;
                Ok::<_, Error>(vec![
                    handle.result_suspend().await.unwrap_err().to_string(),
                    dbos::select_workflow_suspend::<EngineOnly>(&["other"])
                        .await
                        .unwrap_err()
                        .to_string(),
                ])
            })
            .await?;
            said.extend(inside);
            Ok::<_, Error>(said)
        })
        .unwrap();
    dbos.launch().await.expect("launch failed");
    let outside = dbos
        .retrieve_workflow::<u32, EngineOnly>("other")
        .expect("retrieve failed");
    assert!(matches!(
        outside.result_suspend().await,
        Err(Error::NotInWorkflow { operation }) if operation == "result_suspend"
    ));

    let handle = refused.start(()).await.expect("start failed");
    let workflow_id = handle.workflow_id().to_owned();
    let said = within(handle.result()).await.expect("the workflow failed");
    for (said, call) in said
        .iter()
        .zip(["result_suspend", "select_workflow_suspend"].iter().cycle())
    {
        assert!(said.contains(call), "{said}");
    }
    assert!(said[0].contains("suspend_mode"), "{}", said[0]);
    assert!(said[1].contains("suspend_mode"), "{}", said[1]);
    assert!(said[2].contains("step"), "{}", said[2]);
    assert!(said[3].contains("step"), "{}", said[3]);
    assert_eq!(
        steps(&reader(&db).await, &workflow_id).await,
        // After the ids of the two refused calls, which are taken either way.
        [(2, "inside".to_owned())]
    );
    dbos.shutdown().await;

    let client = dbos::Client::connect(dbos::ClientConfig::new(db.url()))
        .await
        .expect("client failed");
    let dbos = DBOS::new(suspending("result-suspend-client-app", &db));
    let client = Arc::new(client);
    let held = Arc::clone(&client);
    let refused = dbos
        .register_workflow("client-handle", move |()| {
            let client = Arc::clone(&held);
            async move {
                let handle = client.retrieve_workflow::<u32, EngineOnly>("other");
                Ok::<_, Error>(handle.result_suspend().await.unwrap_err().to_string())
            }
        })
        .unwrap();
    dbos.launch().await.expect("launch failed");
    let said = within(refused.run(())).await.expect("the workflow failed");
    assert!(said.contains("Client"), "{said}");
    dbos.shutdown().await;
}

/// Registers "child", which receives on [`TOPIC`] without suspending, and fails if what it receives
/// is "fail".
fn register_child(dbos: &DBOS) -> WorkflowRef<(), Option<String>> {
    dbos.register_workflow("child", |()| async {
        let found: Option<String> = dbos::recv(Some(TOPIC), HOUR).await?;
        if found.as_deref() == Some("fail") {
            return Err(Error::Config("the child failed".to_owned()));
        }
        Ok::<_, Error>(found)
    })
    .unwrap()
}

/// Starts `child` as `workflow_id`, from a workflow.
async fn start_child(
    child: &WorkflowRef<(), Option<String>>,
    workflow_id: &str,
) -> dbos::Result<dbos::WorkflowHandle<Option<String>>> {
    let options = StartOptions {
        workflow_id: Some(workflow_id),
        ..StartOptions::default()
    };
    child.start_with((), options).await
}

/// A wait names neither the waiting workflow itself nor any workflow twice: awaiting itself, a
/// child, and the child again, it suspends on the child alone, under the child's own key.
#[dbos_test_support::test]
async fn a_wait_suspends_on_each_other_workflow_once() {
    let db = test_database().await;
    let dbos = DBOS::new(suspending("select-self-app", &db));
    let child = register_child(&dbos);
    let runs = Arc::new(AtomicU32::new(0));
    let counted = Arc::clone(&runs);
    let races = dbos
        .register_workflow("races", move |()| {
            counted.fetch_add(1, Ordering::SeqCst);
            let child = child.clone();
            async move {
                start_child(&child, CHILD).await?;
                let itself = dbos::workflow_id().expect("in a workflow");
                dbos::select_workflow_suspend::<EngineOnly>(&[itself.as_str(), CHILD, CHILD]).await
            }
        })
        .unwrap();
    dbos.launch().await.expect("launch failed");

    let options = StartOptions {
        workflow_id: Some(PARENT),
        ..StartOptions::default()
    };
    let handle = races.start_with((), options).await.expect("start failed");
    let reader = reader(&db).await;
    await_suspended(&reader, PARENT).await;
    assert_eq!(
        suspend_key_of(&db, PARENT).await.as_deref(),
        Some("__dbos_result__:the-child")
    );
    assert_eq!(waiters_of(&db, CHILD).await, Some(vec![PARENT.to_owned()]));
    assert_eq!(waiters_of(&db, PARENT).await, None);

    send(&dbos, CHILD, "approved").await;
    assert_eq!(within(handle.result()).await.expect("it failed"), CHILD);
    assert_eq!(runs.load(Ordering::SeqCst), 2);
    dbos.shutdown().await;
}

/// A wait that names a workflow with no row does not suspend, and waits in memory for the others.
/// The answer is had before anything else finishes, so it is the missing row's.
#[dbos_test_support::test]
async fn a_wait_on_a_workflow_that_does_not_exist_does_not_suspend() {
    let db = test_database().await;
    let answers = Arc::new(Mutex::new(Vec::new()));
    let dbos = DBOS::new(Config {
        enterprise: Some(Enterprise::new(KeepsAnswers(Arc::clone(&answers)))),
        ..suspending("select-missing-app", &db)
    });
    let child = register_child(&dbos);
    let runs = Arc::new(AtomicU32::new(0));
    let counted = Arc::clone(&runs);
    let races = dbos
        .register_workflow("races", move |()| {
            counted.fetch_add(1, Ordering::SeqCst);
            let child = child.clone();
            async move {
                start_child(&child, CHILD).await?;
                dbos::select_workflow_suspend::<EngineOnly>(&["nobody", CHILD]).await
            }
        })
        .unwrap();
    dbos.launch().await.expect("launch failed");

    let options = StartOptions {
        workflow_id: Some(PARENT),
        ..StartOptions::default()
    };
    let handle = races.start_with((), options).await.expect("start failed");
    within(async {
        while answers.lock().unwrap().is_empty() {
            dbos::__rt::sleep(Duration::from_millis(20)).await;
        }
    })
    .await;
    assert_eq!(*answers.lock().unwrap(), [false]);
    let reader = reader(&db).await;
    let row = reader.get_workflow(PARENT).await.expect("read failed");
    assert_eq!(row.expect("no row").status, WorkflowState::Pending);
    assert_eq!(waiters_of(&db, CHILD).await, None);

    send(&dbos, CHILD, "approved").await;
    assert_eq!(within(handle.result()).await.expect("it failed"), CHILD);
    assert_eq!(runs.load(Ordering::SeqCst), 1, "it suspended");
    dbos.shutdown().await;
}

/// A result suspend whose commit's acknowledgement is lost ends its execution as a suspend, and
/// the child's finish resumes the workflow.
#[dbos_test_support::test]
async fn a_result_suspend_whose_acknowledgement_is_lost_ends_as_a_suspend() {
    let db = test_database().await;
    let dbos = DBOS::new(Config {
        enterprise: Some(Enterprise::new(LosesAcknowledgements)),
        ..suspending("result-unacknowledged-app", &db)
    });
    let child = register_child(&dbos);
    let (ended, has_ended) = tokio::sync::oneshot::channel();
    let ended = Arc::new(Mutex::new(Some(ended)));
    let runs = Arc::new(AtomicU32::new(0));
    let counted = Arc::clone(&runs);
    let awaits = dbos
        .register_workflow("awaits", move |()| {
            counted.fetch_add(1, Ordering::SeqCst);
            let child = child.clone();
            let ended = ended.lock().unwrap().take();
            async move {
                let handle = start_child(&child, CHILD).await?;
                let found = handle.result_suspend().await;
                let suspended = matches!(found, Err(Error::WorkflowSuspended { .. }));
                ended.map(|ended| ended.send(suspended));
                found
            }
        })
        .unwrap();
    dbos.launch().await.expect("launch failed");

    start_parent(&awaits).await;
    assert!(
        within(has_ended).await.unwrap(),
        "it did not end as suspended"
    );
    await_suspended(&reader(&db).await, PARENT).await;
    send(&dbos, CHILD, "approved").await;
    assert_eq!(parent_result(&dbos).await, Some("approved".to_owned()));
    assert_eq!(runs.load(Ordering::SeqCst), 2);
    dbos.shutdown().await;
}

/// A result suspend whose commit's acknowledgement is lost, and whose retry finds the child
/// finished, still ends its execution as a suspend: the retry is refused for the lost ownership
/// before it can answer that the child finished, which would have this execution wait on beside
/// the one the finish resumes.
#[dbos_test_support::test]
async fn a_lost_acknowledgement_ends_as_a_suspend_though_the_child_finished_since() {
    let db = test_database().await;
    let committed = Arc::new(AtomicBool::new(false));
    let dbos = DBOS::new(Config {
        enterprise: Some(Enterprise::new(LosesAcknowledgementPastAFinish(
            Arc::clone(&committed),
        ))),
        ..suspending("result-unacknowledged-finished-app", &db)
    });
    let child = register_child(&dbos);
    let (ended, has_ended) = tokio::sync::oneshot::channel();
    let ended = Arc::new(Mutex::new(Some(ended)));
    let runs = Arc::new(AtomicU32::new(0));
    let counted = Arc::clone(&runs);
    let awaits = dbos
        .register_workflow("awaits", move |()| {
            counted.fetch_add(1, Ordering::SeqCst);
            let child = child.clone();
            let ended = ended.lock().unwrap().take();
            async move {
                let handle = start_child(&child, CHILD).await?;
                let found = handle.result_suspend().await;
                let suspended = matches!(found, Err(Error::WorkflowSuspended { .. }));
                ended.map(|ended| ended.send(suspended));
                found
            }
        })
        .unwrap();
    dbos.launch().await.expect("launch failed");

    start_parent(&awaits).await;
    within(async {
        while !committed.load(Ordering::SeqCst) {
            dbos::__rt::sleep(Duration::from_millis(20)).await;
        }
    })
    .await;
    send(&dbos, CHILD, "approved").await;
    assert!(
        within(has_ended).await.unwrap(),
        "it did not end as suspended"
    );
    assert_eq!(parent_result(&dbos).await, Some("approved".to_owned()));
    assert_eq!(runs.load(Ordering::SeqCst), 2);
    dbos.shutdown().await;
}

/// A later wait on a workflow that already lists the waiter, from an earlier wait it was not woken
/// by, suspends without listing it twice.
#[dbos_test_support::test]
async fn a_wait_on_a_workflow_that_lists_the_waiter_already_lists_it_once() {
    let db = test_database().await;
    let dbos = DBOS::new(suspending("result-listed-app", &db));
    let child = register_child(&dbos);
    let runs = Arc::new(AtomicU32::new(0));
    let counted = Arc::clone(&runs);
    let awaits = dbos
        .register_workflow("awaits", move |()| {
            counted.fetch_add(1, Ordering::SeqCst);
            let child = child.clone();
            async move {
                let a = start_child(&child, "a").await?;
                start_child(&child, "b").await?;
                let first = dbos::select_workflow_suspend::<EngineOnly>(&["a", "b"]).await?;
                let found = a.result_suspend().await?;
                Ok::<_, Error>((first, found))
            }
        })
        .unwrap();
    dbos.launch().await.expect("launch failed");

    let options = StartOptions {
        workflow_id: Some(PARENT),
        ..StartOptions::default()
    };
    let handle = awaits.start_with((), options).await.expect("start failed");
    let reader = reader(&db).await;
    await_suspended(&reader, PARENT).await;
    send(&dbos, "b", "first").await;
    // Woken by "b", it records "b" as the winner and suspends again on "a".
    within(async {
        while suspend_key_of(&db, PARENT).await.as_deref() != Some("__dbos_result__:a") {
            dbos::__rt::sleep(Duration::from_millis(20)).await;
        }
    })
    .await;
    assert_eq!(waiters_of(&db, "a").await, Some(vec![PARENT.to_owned()]));

    send(&dbos, "a", "second").await;
    let expected = ("b".to_owned(), Some("second".to_owned()));
    assert_eq!(within(handle.result()).await.expect("it failed"), expected);
    assert_eq!(runs.load(Ordering::SeqCst), 3);
    dbos.shutdown().await;
}

/// A child that fails, or is cancelled, resumes the workflow suspended on it as one that succeeds
/// does, and the workflow is told what `result` tells it.
#[dbos_test_support::test]
async fn a_failed_or_cancelled_child_resumes_its_suspended_parent() {
    let db = test_database().await;
    let dbos = DBOS::new(suspending("result-failed-app", &db));
    let child = register_child(&dbos);
    let runs = Arc::new(AtomicU32::new(0));
    let counted = Arc::clone(&runs);
    let awaits = dbos
        .register_workflow("awaits", move |child_id: String| {
            counted.fetch_add(1, Ordering::SeqCst);
            let child = child.clone();
            async move {
                let handle = start_child(&child, &child_id).await?;
                match handle.result_suspend().await {
                    Err(suspended @ Error::WorkflowSuspended { .. }) => Err(suspended),
                    Err(told) => Ok(told.to_string()),
                    Ok(found) => Ok(format!("{found:?}")),
                }
            }
        })
        .unwrap();
    dbos.launch().await.expect("launch failed");

    let reader = reader(&db).await;
    let mut handles = Vec::new();
    for (parent, child) in [("fails-parent", "fails"), ("halted-parent", "halted")] {
        let options = StartOptions {
            workflow_id: Some(parent),
            ..StartOptions::default()
        };
        let handle = awaits
            .start_with(child.to_owned(), options)
            .await
            .expect("start failed");
        await_suspended(&reader, parent).await;
        handles.push(handle);
    }
    send(&dbos, "fails", "fail").await;
    dbos.cancel("halted").await.expect("cancel failed");

    let told: Vec<String> = [
        within(handles.remove(0).result()).await,
        within(handles.remove(0).result()).await,
    ]
    .into_iter()
    .map(|told| told.expect("the parent failed"))
    .collect();
    assert!(told[0].contains("the child failed"), "{}", told[0]);
    // `AwaitedWorkflowCancelled`, not the `WorkflowCancelled` that would stop the parent itself.
    assert_eq!(
        told[1],
        "the workflow halted this one was awaiting was cancelled"
    );
    assert_eq!(runs.load(Ordering::SeqCst), 4);
    for parent in ["fails-parent", "halted-parent"] {
        assert_eq!(
            steps(&reader, parent).await,
            [(0, "child".to_owned()), (1, "DBOS.getResult".to_owned())],
            "{parent}"
        );
    }
    dbos.shutdown().await;
}

/// A recorded result replays from the record, without asking whether the awaited workflow has
/// finished: a fork past both calls finishes even with the child's row made unfinished again,
/// where asking would suspend it with nothing to wake it.
#[dbos_test_support::test]
async fn a_recorded_result_replays_without_suspending() {
    let db = test_database().await;
    let dbos = DBOS::new(suspending("result-replay-app", &db));
    let child = register_child(&dbos);
    let runs = Arc::new(AtomicU32::new(0));
    let counted = Arc::clone(&runs);
    let awaits = dbos
        .register_workflow("awaits", move |()| {
            counted.fetch_add(1, Ordering::SeqCst);
            let child = child.clone();
            async move {
                let handle = start_child(&child, CHILD).await?;
                let found = handle.result_suspend().await?;
                let winner = dbos::select_workflow_suspend(&[CHILD]).await?;
                Ok::<_, Error>((found, winner))
            }
        })
        .unwrap();
    dbos.launch().await.expect("launch failed");

    let options = StartOptions {
        workflow_id: Some(PARENT),
        ..StartOptions::default()
    };
    let handle = awaits.start_with((), options).await.expect("start failed");
    await_suspended(&reader(&db).await, PARENT).await;
    send(&dbos, CHILD, "approved").await;
    let expected = (Some("approved".to_owned()), CHILD.to_owned());
    assert_eq!(within(handle.result()).await.expect("it failed"), expected);

    sqlx::query("UPDATE dbos.workflow_status SET status = 'PENDING' WHERE workflow_uuid = $1")
        .bind(CHILD)
        .execute(&db.pool().await)
        .await
        .expect("update failed");
    let forked = dbos
        .fork::<(Option<String>, String), EngineOnly>(PARENT, 3)
        .await
        .expect("fork failed");
    assert_eq!(within(forked.result()).await.expect("it failed"), expected);
    assert_eq!(runs.load(Ordering::SeqCst), 3);
    assert_eq!(waiters_of(&db, CHILD).await, Some(vec![PARENT.to_owned()]));
    dbos.shutdown().await;
}
