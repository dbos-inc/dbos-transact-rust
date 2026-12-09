//! Durable waits against a database whose clock is not this process's.
//!
//! A sleep's wake time and a receive's or a read's deadline are recorded once and replayed by
//! whichever executor recovers the workflow, which may be another host with another clock. So the
//! instant is set on the database's clock, and every wait for it is measured from a reading of
//! that clock. These tests shift the database's clock an hour from this process's and replay a
//! wake time recorded on the database's clock: an executor waiting against its own wall clock
//! would sleep an hour too long, or not at all.

// Runs off tokio too, through `#[dbos_test_support::test]`, so spawning and timers go through
// `dbos::__rt`: a direct tokio call would panic there. `clippy.toml` lists what that rules out.
#![deny(clippy::disallowed_methods, clippy::disallowed_types)]

use std::time::{Duration, Instant};

use dbos::sysdb::SystemDatabase;
use dbos::sysdb::postgres::{PostgresSystemDatabase, Settings};
use dbos::sysdb::types::{GetEventCaller, NewWorkflow, WorkflowIdReusePolicy};
use dbos::{Config, DBOS, EngineOnly, Error, RunOptions};

use dbos_test_support::{TestDatabase, owner_token, skewed_database, step_caller};

/// How long each replayed wait is set to last.
const WAIT: Duration = Duration::from_secs(3);

fn config(app_name: &str, db: &TestDatabase) -> Config {
    Config {
        migrate: true,
        app_version: Some("1.0.0".to_owned()),
        ..Config::new(app_name, db.url())
    }
}

async fn reader(db: &TestDatabase) -> PostgresSystemDatabase {
    PostgresSystemDatabase::from_pool(db.pool().await, &Settings::default())
}

/// Re-records the wake time at `step` as [`WAIT`] from the database's now, as an executor on the
/// database's clock would have recorded it.
async fn rerecord_wake_time(db: &TestDatabase, workflow_id: &str, step: i32) {
    let mut conn = db.admin_connection().await;
    let updated = sqlx::query(
        "UPDATE dbos.operation_outputs \
         SET output = ((EXTRACT(epoch FROM clock_timestamp()) * 1000)::bigint + $3)::text \
         WHERE workflow_uuid = $1 AND function_id = $2 AND function_name = 'DBOS.sleep'",
    )
    .bind(workflow_id)
    .bind(step)
    .bind(i64::try_from(WAIT.as_millis()).unwrap())
    .execute(&mut conn)
    .await
    .unwrap();
    assert_eq!(updated.rows_affected(), 1, "no wake time at step {step}");
}

/// The step id of the one wake time `workflow_id` recorded.
async fn wake_time_step(db: &TestDatabase, workflow_id: &str) -> i32 {
    let steps = reader(db)
        .await
        .list_workflow_steps(workflow_id, true, None, None, None)
        .await
        .unwrap();
    let sleeps: Vec<i32> = steps
        .iter()
        .filter(|step| step.step_name == "DBOS.sleep")
        .map(|step| step.step_id)
        .collect();
    assert_eq!(sleeps.len(), 1, "{steps:?}");
    sleeps[0]
}

/// Forks `workflow_id` from `from`, replaying everything before it, and waits for the result,
/// asserting it took about [`WAIT`].
async fn replay_waits_on_the_database_clock<R>(dbos: &DBOS, workflow_id: &str, from: i32) -> R
where
    R: serde::de::DeserializeOwned + Send + 'static,
{
    waits_on_the_database_clock(async {
        dbos.fork::<R, EngineOnly>(workflow_id, from)
            .await
            .expect("fork failed")
            .result()
            .await
            .expect("the replay failed")
    })
    .await
}

/// **A replayed sleep ends at its wake time on the database's clock.**
async fn a_replayed_sleep_ends_on_time_off_by(seconds: i64) {
    let Some(db) = skewed_database(seconds).await else {
        return;
    };
    let dbos = DBOS::new(config("clock-sleep-app", &db));
    let workflow = dbos
        .register_workflow("naps", |()| async move {
            dbos::sleep(Duration::from_millis(10)).await?;
            Ok::<u32, Error>(1)
        })
        .unwrap();
    dbos.launch().await.expect("launch failed");

    let id = "clock-sleeper";
    // Bounded, so a first run that waits by this process's clock fails here rather than sleeping
    // out the hour.
    dbos::__rt::timeout(
        Duration::from_secs(30),
        workflow.run_with(
            (),
            RunOptions {
                workflow_id: Some(id),
                ..RunOptions::default()
            },
        ),
    )
    .await
    .expect("the first run waited on this process's clock, an hour from the database's")
    .expect("the workflow failed");
    let step = wake_time_step(&db, id).await;
    rerecord_wake_time(&db, id, step).await;

    let replayed: u32 = replay_waits_on_the_database_clock(&dbos, id, step + 1).await;
    assert_eq!(replayed, 1);

    dbos.shutdown().await;
}

#[dbos_test_support::test]
async fn a_replayed_sleep_ends_on_time_when_the_database_clock_runs_ahead() {
    a_replayed_sleep_ends_on_time_off_by(3600).await;
}

#[dbos_test_support::test]
async fn a_replayed_sleep_ends_on_time_when_the_database_clock_runs_behind() {
    a_replayed_sleep_ends_on_time_off_by(-3600).await;
}

/// A system database over a migrated database whose clock is `seconds` off this process's, with
/// one workflow, `workflow_id`, owned by an execution; `None` on CockroachDB.
async fn skewed_sysdb(
    seconds: i64,
    workflow_id: &str,
) -> Option<(PostgresSystemDatabase, TestDatabase, String)> {
    let db = skewed_database(seconds).await?;
    dbos::sysdb::migrations::runner::run(&db.pool().await, dbos::sysdb::DEFAULT_SCHEMA, true)
        .await
        .expect("migrating the skewed database failed");
    let sys = reader(&db).await;
    sys.init_workflow(
        &NewWorkflow {
            name: Some("waits"),
            executor_id: Some("local"),
            ..NewWorkflow::new(workflow_id)
        },
        None,
        WorkflowIdReusePolicy::ReturnExisting,
    )
    .await
    .unwrap();
    let owner = owner_token(&sys, workflow_id).await;
    Some((sys, db, owner))
}

/// Records a deadline at `step`, then re-records it [`WAIT`] from the database's now, as an
/// executor on the database's clock would have recorded it before a recovery.
async fn record_deadline(sys: &PostgresSystemDatabase, db: &TestDatabase, id: &str, owner: &str) {
    sys.record_sleep(
        step_caller(id, DEADLINE_STEP, owner),
        Duration::from_millis(10),
    )
    .await
    .unwrap();
    rerecord_wake_time(db, id, DEADLINE_STEP).await;
}

/// Where the tests below record a blocking read's deadline: the step after the read's own, which
/// is where a workflow's receive and read of an event put it.
const DEADLINE_STEP: i32 = 1;

/// Runs `wait`, asserting it took about [`WAIT`], and returns what it answered. A bound well short
/// of an hour keeps a wait timed on this process's clock from hanging the test.
async fn waits_on_the_database_clock<T>(wait: impl Future<Output = T>) -> T {
    let started = Instant::now();
    let answer = dbos::__rt::timeout(Duration::from_secs(30), wait)
        .await
        .expect("the wait went by this process's clock, an hour from the database's");
    let waited = started.elapsed();
    assert!(
        waited >= WAIT - Duration::from_millis(500),
        "the wait ended after {waited:?}, before the deadline on the database's clock"
    );
    // Not an hour, but not seconds late either: a reading that fell behind the database's clock,
    // say by a wait for a lock, would show here.
    assert!(
        waited < WAIT + Duration::from_secs(3),
        "the wait ended after {waited:?}, well past the deadline on the database's clock"
    );
    answer
}

/// **A receive replaying its deadline times out at it on the database's clock**, neither
/// recording its empty result early nor waiting an hour past it.
async fn a_replayed_recv_times_out_on_time_off_by(seconds: i64) {
    let id = "clock-receiver";
    let Some((sys, db, owner)) = skewed_sysdb(seconds, id).await else {
        return;
    };
    record_deadline(&sys, &db, id, &owner).await;

    let received = waits_on_the_database_clock(sys.recv(
        step_caller(id, 0, &owner),
        DEADLINE_STEP,
        Some("nothing-sent"),
        Duration::from_millis(10),
    ))
    .await
    .unwrap();
    assert_eq!(received, None);
}

#[dbos_test_support::test]
async fn a_replayed_recv_times_out_on_time_when_the_database_clock_runs_ahead() {
    a_replayed_recv_times_out_on_time_off_by(3600).await;
}

#[dbos_test_support::test]
async fn a_replayed_recv_times_out_on_time_when_the_database_clock_runs_behind() {
    a_replayed_recv_times_out_on_time_off_by(-3600).await;
}

/// **A read of an event replaying its deadline times out at it on the database's clock**, as a
/// receive does.
async fn a_replayed_get_event_times_out_on_time_off_by(seconds: i64) {
    let id = "clock-reader";
    let Some((sys, db, owner)) = skewed_sysdb(seconds, id).await else {
        return;
    };
    record_deadline(&sys, &db, id, &owner).await;

    let read = waits_on_the_database_clock(sys.get_event(
        "nobody",
        "unset",
        Duration::from_millis(10),
        Some(GetEventCaller {
            workflow_id: id,
            step_id: 0,
            timeout_step_id: DEADLINE_STEP,
            codec: &dbos_test_support::TestCodec,
            owner_xid: &owner,
        }),
    ))
    .await
    .unwrap();
    assert_eq!(read, None);
}

#[dbos_test_support::test]
async fn a_replayed_get_event_times_out_on_time_when_the_database_clock_runs_ahead() {
    a_replayed_get_event_times_out_on_time_off_by(3600).await;
}

#[dbos_test_support::test]
async fn a_replayed_get_event_times_out_on_time_when_the_database_clock_runs_behind() {
    a_replayed_get_event_times_out_on_time_off_by(-3600).await;
}

/// The database's clock now, in epoch milliseconds.
async fn db_now_ms(db: &TestDatabase) -> i64 {
    sqlx::query_scalar("SELECT (EXTRACT(epoch FROM clock_timestamp()) * 1000)::bigint")
        .fetch_one(&db.pool().await)
        .await
        .unwrap()
}

/// The wake time recorded at `step` of `workflow_id`, in epoch milliseconds.
async fn recorded_wake_time(db: &TestDatabase, workflow_id: &str, step: i32) -> i64 {
    let step = reader(db)
        .await
        .check_step(workflow_id, step, "DBOS.sleep")
        .await
        .unwrap()
        .expect("no wake time was recorded");
    step.output.unwrap().parse().unwrap()
}

/// Asserts the wake time recorded at `step` is [`WAIT`] past `before` on the database's clock,
/// rather than [`WAIT`] past this process's clock, an hour away.
async fn assert_recorded_on_the_database_clock(
    db: &TestDatabase,
    workflow_id: &str,
    step: i32,
    before: i64,
) {
    let wait = i64::try_from(WAIT.as_millis()).unwrap();
    let recorded = recorded_wake_time(db, workflow_id, step).await;
    let after = db_now_ms(db).await;
    assert!(
        (before + wait..=after).contains(&recorded),
        "recorded {recorded}, not {wait}ms past the database's now ({before}..={after})"
    );
}

/// **A first run sets its wake time on the database's clock and waits it out.** Nothing is
/// recorded beforehand, so the sleep computes the wake time itself.
async fn a_first_sleep_is_timed_on_the_database_clock_off_by(seconds: i64) {
    let Some(db) = skewed_database(seconds).await else {
        return;
    };
    let dbos = DBOS::new(config("clock-first-sleep-app", &db));
    let workflow = dbos
        .register_workflow("naps", |()| async move {
            dbos::sleep(WAIT).await?;
            Ok::<u32, Error>(1)
        })
        .unwrap();
    dbos.launch().await.expect("launch failed");

    let id = "clock-first-sleeper";
    let before = db_now_ms(&db).await;
    let slept = waits_on_the_database_clock(workflow.run_with(
        (),
        RunOptions {
            workflow_id: Some(id),
            ..RunOptions::default()
        },
    ))
    .await
    .expect("the workflow failed");
    assert_eq!(slept, 1);
    let step = wake_time_step(&db, id).await;
    assert_recorded_on_the_database_clock(&db, id, step, before).await;

    dbos.shutdown().await;
}

#[dbos_test_support::test]
async fn a_first_sleep_is_timed_on_the_database_clock_when_it_runs_ahead() {
    a_first_sleep_is_timed_on_the_database_clock_off_by(3600).await;
}

#[dbos_test_support::test]
async fn a_first_sleep_is_timed_on_the_database_clock_when_it_runs_behind() {
    a_first_sleep_is_timed_on_the_database_clock_off_by(-3600).await;
}

/// **A first receive sets its deadline on the database's clock and times out at it.**
async fn a_first_recv_is_timed_on_the_database_clock_off_by(seconds: i64) {
    let id = "clock-first-receiver";
    let Some((sys, db, owner)) = skewed_sysdb(seconds, id).await else {
        return;
    };

    let before = db_now_ms(&db).await;
    let received = waits_on_the_database_clock(sys.recv(
        step_caller(id, 0, &owner),
        DEADLINE_STEP,
        Some("nothing-sent"),
        WAIT,
    ))
    .await
    .unwrap();
    assert_eq!(received, None);
    assert_recorded_on_the_database_clock(&db, id, DEADLINE_STEP, before).await;
}

#[dbos_test_support::test]
async fn a_first_recv_is_timed_on_the_database_clock_when_it_runs_ahead() {
    a_first_recv_is_timed_on_the_database_clock_off_by(3600).await;
}

#[dbos_test_support::test]
async fn a_first_recv_is_timed_on_the_database_clock_when_it_runs_behind() {
    a_first_recv_is_timed_on_the_database_clock_off_by(-3600).await;
}

/// **A first read of an event sets its deadline on the database's clock and times out at it.**
async fn a_first_get_event_is_timed_on_the_database_clock_off_by(seconds: i64) {
    let id = "clock-first-reader";
    let Some((sys, db, owner)) = skewed_sysdb(seconds, id).await else {
        return;
    };

    let before = db_now_ms(&db).await;
    let read = waits_on_the_database_clock(sys.get_event(
        "nobody",
        "unset",
        WAIT,
        Some(GetEventCaller {
            workflow_id: id,
            step_id: 0,
            timeout_step_id: DEADLINE_STEP,
            codec: &dbos_test_support::TestCodec,
            owner_xid: &owner,
        }),
    ))
    .await
    .unwrap();
    assert_eq!(read, None);
    assert_recorded_on_the_database_clock(&db, id, DEADLINE_STEP, before).await;
}

#[dbos_test_support::test]
async fn a_first_get_event_is_timed_on_the_database_clock_when_it_runs_ahead() {
    a_first_get_event_is_timed_on_the_database_clock_off_by(3600).await;
}

#[dbos_test_support::test]
async fn a_first_get_event_is_timed_on_the_database_clock_when_it_runs_behind() {
    a_first_get_event_is_timed_on_the_database_clock_off_by(-3600).await;
}

/// **A read with a zero timeout is stamped on the database's clock**, though it records no deadline
/// to take a reading from.
async fn a_zero_timeout_read_is_stamped_on_the_database_clock_off_by(seconds: i64) {
    let id = "clock-zero-reader";
    let Some((sys, db, owner)) = skewed_sysdb(seconds, id).await else {
        return;
    };

    let before = db_now_ms(&db).await;
    let received = sys
        .recv(
            step_caller(id, 0, &owner),
            1,
            Some("nothing-sent"),
            Duration::ZERO,
        )
        .await
        .unwrap();
    assert_eq!(received, None);
    let read = sys
        .get_event(
            "nobody",
            "unset",
            Duration::ZERO,
            Some(GetEventCaller {
                workflow_id: id,
                step_id: 2,
                timeout_step_id: 3,
                codec: &dbos_test_support::TestCodec,
                owner_xid: &owner,
            }),
        )
        .await
        .unwrap();
    assert_eq!(read, None);
    let after = db_now_ms(&db).await;

    let steps = sys
        .list_workflow_steps(id, true, None, None, None)
        .await
        .unwrap();
    assert_eq!(
        steps.len(),
        2,
        "each read records its own step and no deadline"
    );
    for step in &steps {
        for stamp in [step.started_at, step.completed_at] {
            let stamp = stamp.expect("the step is stamped").as_epoch_ms();
            assert!(
                (before..=after).contains(&stamp),
                "{} stamped {stamp}, not on the database's clock ({before}..={after})",
                step.step_name,
            );
        }
    }
}

#[dbos_test_support::test]
async fn a_zero_timeout_read_is_stamped_on_the_database_clock_when_it_runs_ahead() {
    a_zero_timeout_read_is_stamped_on_the_database_clock_off_by(3600).await;
}

#[dbos_test_support::test]
async fn a_zero_timeout_read_is_stamped_on_the_database_clock_when_it_runs_behind() {
    a_zero_timeout_read_is_stamped_on_the_database_clock_off_by(-3600).await;
}
