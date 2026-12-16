//! Durable sleep, against real databases.

// Runs off tokio too, through `#[dbos_test_support::test]`, so spawning and timers go through
// `dbos::__rt`: a direct tokio call would panic there. `clippy.toml` lists what that rules out.
#![deny(clippy::disallowed_methods, clippy::disallowed_types)]

use std::time::Duration;

use dbos::sysdb::SystemDatabase;
use dbos::sysdb::postgres::{PostgresSystemDatabase, Settings};
use dbos::{Config, DBOS};

use dbos_test_support::{GetWorkflow, TestDatabase, test_database};

/// The version every instance in this file launches with: DBOS computes none, so a launch without
/// one fails — and sharing it is what lets a relaunch recover what the previous launch left.
const APP_VERSION: &str = "1.0.0";

fn config(app_name: &str, db: &TestDatabase) -> Config {
    Config {
        migrate: false,
        app_version: Some(APP_VERSION.to_owned()),
        ..Config::new(app_name, db.url())
    }
}

async fn reader(db: &TestDatabase) -> PostgresSystemDatabase {
    PostgresSystemDatabase::from_pool(db.pool().await, &Settings::default())
}

/// A sleep waits, and is checkpointed as a step of its own.
#[dbos_test_support::test]
async fn a_sleep_waits_and_is_checkpointed() {
    let db = test_database().await;
    let dbos = DBOS::new(config("sleep-app", &db));
    let workflow = dbos
        .register_workflow("naps", |()| async move {
            dbos::sleep(Duration::from_millis(150)).await?;
            Ok::<u32, dbos::Error>(1)
        })
        .unwrap();
    dbos.launch().await.expect("launch failed");

    let before = std::time::Instant::now();
    workflow.run(()).await.expect("the workflow failed");
    assert!(
        before.elapsed() >= Duration::from_millis(140),
        "the sleep did not wait: {:?}",
        before.elapsed()
    );

    let reader = reader(&db).await;
    let rows = reader
        .list_workflows(&Default::default(), None)
        .await
        .expect("read failed");
    let steps = reader
        .list_workflow_steps(&rows[0].workflow_id, true, None, None, None)
        .await
        .expect("read failed");
    assert_eq!(steps.len(), 1, "the sleep is a step");
    assert_eq!(steps[0].step_name, "DBOS.sleep");

    dbos.shutdown().await;
}

/// The point of the feature: a replay resumes at the *original* wake time, not a fresh one.
#[dbos_test_support::test]
async fn a_replayed_sleep_does_not_start_its_clock_again() {
    let db = test_database().await;
    let dbos = DBOS::new(config("replay-sleep-app", &db));
    // Long enough that restarting the clock would be unmistakable.
    let workflow = dbos
        .register_workflow("naps", |()| async move {
            dbos::sleep(Duration::from_secs(3)).await?;
            Ok::<u32, dbos::Error>(1)
        })
        .unwrap();
    dbos.launch().await.expect("launch failed");

    let id = "sleeps-once";
    let options = dbos::RunOptions {
        workflow_id: Some(id),
        ..Default::default()
    };
    // First run: records the wake time three seconds out, and waits it.
    workflow
        .run_with((), options.clone())
        .await
        .expect("the workflow failed");

    // A second execution under the same id replays the recorded wake time, which is now in the
    // past — so it must not wait another three seconds.
    let before = std::time::Instant::now();
    workflow
        .run_with((), options)
        .await
        .expect("the replay failed");
    assert!(
        before.elapsed() < Duration::from_secs(1),
        "the replay restarted the clock: {:?}",
        before.elapsed()
    );

    dbos.shutdown().await;
}

/// Outside a workflow it is a plain sleep, so a function built from steps and sleeps stays
/// callable.
#[dbos_test_support::test]
async fn a_sleep_outside_a_workflow_waits_plainly() {
    let before = std::time::Instant::now();
    dbos::sleep::<dbos::Error>(Duration::from_millis(50))
        .await
        .expect("the sleep failed");
    assert!(before.elapsed() >= Duration::from_millis(45));
}

/// A sleep whose wake time cannot be recorded is refused at the call, before it takes a step id.
///
/// Inside a workflow the refusal must move no counter: the step written after it takes the id the
/// sleep would have had, and nothing is recorded for the sleep itself.
#[dbos_test_support::test]
async fn a_sleep_that_cannot_be_recorded_is_refused_and_spends_no_step_id() {
    let db = test_database().await;
    let dbos = DBOS::new(config("refused-sleep-app", &db));
    let workflow = dbos
        .register_workflow("oversleeps", |()| async move {
            let refused = dbos::sleep::<dbos::Error>(Duration::MAX).await;
            assert!(
                matches!(refused, Err(dbos::Error::InvalidArgument { .. })),
                "a sleep that cannot be recorded should be refused, got {refused:?}"
            );
            dbos::step("after", || async { Ok(()) }).await?;
            Ok::<u32, dbos::Error>(1)
        })
        .unwrap();
    dbos.launch().await.expect("launch failed");

    let id = "the-refused-sleeper";
    workflow
        .run_with(
            (),
            dbos::RunOptions {
                workflow_id: Some(id),
                ..Default::default()
            },
        )
        .await
        .expect("the workflow failed");

    let steps = reader(&db)
        .await
        .list_workflow_steps(id, true, None, None, None)
        .await
        .expect("read failed");
    let recorded: Vec<(i32, &str)> = steps
        .iter()
        .map(|s| (s.step_id, s.step_name.as_str()))
        .collect();
    assert_eq!(
        recorded,
        [(0, "after")],
        "a refused sleep took the step id the step after it should have had",
    );

    dbos.shutdown().await;
}

/// **A recorded sleep this build cannot read back is the sleep's answer.** The workflow ends
/// `ERROR` with it, rather than staying `PENDING` for a recovery that would read the same row.
#[dbos_test_support::test]
async fn an_unreadable_recorded_sleep_ends_the_workflow() {
    use std::sync::Arc;

    use dbos::sysdb::types::{Outcome, WorkflowState};
    use tokio::sync::Notify;

    let db = test_database().await;
    let dbos = DBOS::new(config("unreadable-sleep-app", &db));
    let gate = Arc::new(Notify::new());
    let workflow = dbos
        .register_workflow("sleeper", {
            let gate = Arc::clone(&gate);
            move |()| {
                let gate = Arc::clone(&gate);
                async move {
                    gate.notified().await;
                    dbos::sleep::<dbos::EngineOnly>(Duration::from_millis(1)).await?;
                    Ok::<u32, dbos::Error>(1)
                }
            }
        })
        .unwrap();
    dbos.launch().await.expect("launch failed");

    let id = format!("unreadable-sleep-{}", uuid::Uuid::new_v4());
    let handle = workflow
        .start_with(
            (),
            dbos::StartOptions {
                workflow_id: Some(&id),
                ..Default::default()
            },
        )
        .await
        .expect("start failed");
    let reader = reader(&db).await;
    reader
        .record_step(
            &id,
            0,
            dbos::sysdb::types::step_names::SLEEP,
            Outcome::Output(Some("not epoch milliseconds")),
            Some(dbos::sysdb::PORTABLE_JSON),
            None,
            &dbos_test_support::owner_token(&reader, &id).await,
        )
        .await
        .expect("planting the sleep failed");
    gate.notify_one();

    let result = dbos::__rt::timeout(Duration::from_secs(30), handle.result())
        .await
        .expect("the workflow never finished");
    assert!(
        matches!(
            result,
            Err(dbos::Error::SystemDatabase(dbos::sysdb::Error::Malformed(
                _
            )))
        ),
        "{result:?}"
    );
    let status = reader
        .get_workflow(&id)
        .await
        .expect("read failed")
        .expect("the workflow exists")
        .status;
    assert_eq!(status, WorkflowState::Error);

    dbos.shutdown().await;
}
