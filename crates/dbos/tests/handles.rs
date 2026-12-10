//! Non-blocking starts and the workflow handle, against real databases.

// Runs off tokio too, through `#[dbos_test_support::test]`, so spawning and timers go through
// `dbos::__rt`: a direct tokio call would panic there. `clippy.toml` lists what that rules out.
#![deny(clippy::disallowed_methods, clippy::disallowed_types)]

use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;

use dbos::sysdb::SystemDatabase;
use dbos::sysdb::postgres::{PostgresSystemDatabase, Settings};
use dbos::sysdb::types::{WorkflowRecord, WorkflowStatus};
use dbos::{Config, DBOS, EngineOnly, Error, RewindOptions, RunOptions, StartOptions};

use dbos_test_support::{TestDatabase, test_database};

const DEADLINE: Duration = Duration::from_secs(60);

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

/// A handle for reading rows behind the instance's back.
async fn reader(db: &TestDatabase) -> PostgresSystemDatabase {
    PostgresSystemDatabase::from_pool(db.pool().await, &Settings::default())
}

/// The demo's `POST /workflow/:taskid`, posted twice: the id is an idempotency key, so the second
/// start joins the run already going instead of failing — and both callers get the same answer.
#[dbos_test_support::test]
async fn starting_a_taken_id_joins_the_existing_run() {
    let entered = Arc::new(AtomicU32::new(0));
    let release = Arc::new(tokio::sync::Notify::new());

    let db = test_database().await;
    let dbos = DBOS::new(config("join-app", &db));
    let slow = {
        let (entered, release) = (Arc::clone(&entered), Arc::clone(&release));
        dbos.register_workflow("slow", move |()| {
            let (entered, release) = (Arc::clone(&entered), Arc::clone(&release));
            async move {
                entered.fetch_add(1, Ordering::SeqCst);
                release.notified().await;
                Ok::<_, dbos::Error>(7u32)
            }
        })
        .unwrap()
    };
    dbos.launch().await.expect("launch failed");

    let options = || StartOptions {
        workflow_id: Some("task-42"),
        ..Default::default()
    };
    // Returns at once, before the workflow finishes: it is blocked at the gate.
    let first = slow.start_with((), options()).await.expect("start failed");
    assert_eq!(first.workflow_id(), "task-42", "the id is the caller's");
    assert_eq!(first.status().await.expect("status failed").status, {
        WorkflowStatus::Pending
    });

    // The double-click: same id while the first run is still going.
    let second = slow.start_with((), options()).await.expect("start failed");
    assert_eq!(second.workflow_id(), "task-42");

    release.notify_one();
    let results = dbos::__rt::timeout(DEADLINE, async {
        (first.result().await, second.result().await)
    })
    .await
    .expect("the handles never resolved");
    assert_eq!(results.0.expect("the first caller failed"), 7);
    assert_eq!(results.1.expect("the joining caller failed"), 7);
    assert_eq!(
        entered.load(Ordering::SeqCst),
        1,
        "one id, one execution — the second start ran nothing"
    );

    let rows = reader(&db)
        .await
        .list_workflows(&Default::default(), None)
        .await
        .expect("read failed");
    let [row] = &rows[..] else {
        panic!("expected exactly one workflow, got {}", rows.len())
    };
    assert_eq!(row.workflow_id, "task-42");
    assert_eq!(row.status, WorkflowStatus::Success);

    dbos.shutdown().await;
}

/// A polling handle decodes a recorded failure with the same fidelity the local one does: the
/// workflow's own error type, fields and all, out of a row this handle never watched being
/// written.
#[dbos_test_support::test]
async fn a_polling_handle_returns_the_typed_error_the_run_recorded() {
    #[derive(Debug, thiserror::Error, serde::Serialize, serde::Deserialize)]
    enum CheckoutError {
        #[error("the card was declined after {attempts} attempts")]
        CardDeclined { attempts: u32 },
    }

    async fn checkout(_: ()) -> dbos::Result<u32, CheckoutError> {
        Err(CheckoutError::CardDeclined { attempts: 3 })?
    }

    let db = test_database().await;
    let dbos = DBOS::new(config("polling-app", &db));
    let checkout = dbos.register_workflow("checkout", checkout).unwrap();
    dbos.launch().await.expect("launch failed");

    let options = || RunOptions {
        workflow_id: Some("order-1"),
        ..Default::default()
    };
    let err = checkout
        .run_with((), options())
        .await
        .expect_err("the checkout must fail");
    assert!(
        matches!(
            err,
            Error::Application(CheckoutError::CardDeclined { attempts: 3 })
        ),
        "{err:?}"
    );

    // The same id again, after the run finished: this start owns nothing and polls the row.
    let joined = checkout
        .start_with((), options().into())
        .await
        .expect("start failed");
    assert_eq!(
        joined.status().await.expect("status failed").status,
        WorkflowStatus::Error
    );
    let err = joined
        .result()
        .await
        .expect_err("the row records a failure");
    assert!(
        matches!(
            err,
            Error::Application(CheckoutError::CardDeclined { attempts: 3 })
        ),
        "the recorded error decodes whole through the polling path: {err:?}"
    );

    dbos.shutdown().await;
}

/// Dropping the handle stops the watching, not the workflow.
#[dbos_test_support::test]
async fn dropping_the_handle_does_not_stop_the_workflow() {
    let db = test_database().await;
    let dbos = DBOS::new(config("drop-app", &db));
    let quick = dbos
        .register_workflow("quick", |()| async {
            dbos::__rt::sleep(Duration::from_millis(100)).await;
            Ok::<_, dbos::Error>(9u32)
        })
        .unwrap();
    dbos.launch().await.expect("launch failed");

    let handle = quick.start(()).await.expect("start failed");
    let workflow_id = handle.workflow_id().to_owned();
    drop(handle);

    let reader = reader(&db).await;
    dbos::__rt::timeout(DEADLINE, async {
        loop {
            let row = reader
                .get_workflow(&workflow_id)
                .await
                .expect("read failed")
                .expect("the row exists");
            if row.status == WorkflowStatus::Success {
                assert_eq!(row.output.as_deref(), Some("9"));
                return;
            }
            dbos::__rt::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("the workflow never finished after its handle was dropped");

    dbos.shutdown().await;
}

/// A handle over a row this process read reports the row's *deletion* rather than waiting for it.
///
/// The joining half of `starting_a_taken_id_joins_the_existing_run`, with the row deleted under it.
/// `init_workflow` had that row in front of it, so an absence now is a delete and there is nothing
/// left to wait for — where an id this process has never seen (`Client::retrieve_workflow`) is
/// waited on instead, because for that one "deleted" and "not yet" are the same observation.
#[dbos_test_support::test]
async fn a_handle_over_a_row_this_process_read_reports_its_deletion() {
    let release = Arc::new(tokio::sync::Notify::new());

    let db = test_database().await;
    let dbos = DBOS::new(config("deleted-app", &db));
    let slow = {
        let release = Arc::clone(&release);
        dbos.register_workflow("slow", move |()| {
            let release = Arc::clone(&release);
            async move {
                release.notified().await;
                Ok::<_, dbos::Error>(7u32)
            }
        })
        .unwrap()
    };
    dbos.launch().await.expect("launch failed");

    let options = || StartOptions {
        workflow_id: Some("task-99"),
        ..Default::default()
    };
    let running = slow.start_with((), options()).await.expect("start failed");
    // The second start owns nothing: it joins the run already going, over a row it just read.
    let joined = slow.start_with((), options()).await.expect("start failed");

    let deleted = reader(&db)
        .await
        .delete_workflows(&["task-99"], false, None)
        .await
        .expect("delete failed");
    assert_eq!(deleted, 1, "the row was there to delete");

    let err = dbos::__rt::timeout(DEADLINE, joined.result())
        .await
        .expect("the handle polled a row that will never reappear")
        .expect_err("the row is gone");
    assert!(matches!(err, Error::WorkflowNotFound { .. }), "{err:?}");

    // The run itself has nowhere to record its outcome, which is delete's documented consequence
    // rather than this test's subject.
    release.notify_one();
    let _ = dbos::__rt::timeout(DEADLINE, running.result()).await;

    dbos.shutdown().await;
}

/// **A handle's status read in a workflow body is a step**, which takes its id where the call is
/// written: a replay returns the record the first run read, which carries no payloads, and a
/// workflow found missing is missing again. Read inside a step it is part of that step.
#[dbos_test_support::test]
async fn a_status_read_in_a_workflow_replays_what_the_first_run_read() {
    /// The target's record and the status a step read, `None` where there was no target.
    type Seen = (Option<WorkflowRecord>, Option<WorkflowStatus>);

    fn unless_missing<T>(read: Result<T, Error>) -> Result<Option<T>, Error> {
        match read {
            Ok(found) => Ok(Some(found)),
            Err(Error::WorkflowNotFound { .. }) => Ok(None),
            Err(error) => Err(error),
        }
    }

    let release = Arc::new(tokio::sync::Notify::new());
    let db = test_database().await;
    let dbos = DBOS::new(config("status-app", &db));
    let target = {
        let release = Arc::clone(&release);
        dbos.register_workflow("target", move |input: u32| {
            let release = Arc::clone(&release);
            async move {
                release.notified().await;
                Ok::<_, Error>(input)
            }
        })
        .unwrap()
    };
    let watcher = dbos
        .register_workflow("watcher", |target_id: String| async move {
            let handle = dbos::retrieve_workflow::<u32, EngineOnly>(&target_id)?;
            // Built before the step and awaited after it, so it is step 0 only if the call takes
            // the id.
            let read = handle.status();
            let in_step = dbos::step("look again", || async {
                let handle = dbos::retrieve_workflow::<u32, EngineOnly>(&target_id)?;
                Ok::<_, Error>(unless_missing(handle.status().await)?.map(|row| row.status))
            })
            .await?;
            Ok::<Seen, Error>((unless_missing(read.await)?, in_step))
        })
        .unwrap();
    dbos.launch().await.expect("launch failed");

    let named = |workflow_id| RunOptions {
        workflow_id: Some(workflow_id),
        ..Default::default()
    };
    let started = |workflow_id| StartOptions {
        workflow_id: Some(workflow_id),
        ..Default::default()
    };
    let running = target
        .start_with(5, started("target-1"))
        .await
        .expect("start failed");
    let first = watcher
        .run_with("target-1".to_owned(), named("watcher-1"))
        .await
        .expect("the watcher failed");
    let (record, in_step) = first;
    let record = record.expect("the target is there");
    assert_eq!(record.workflow_id, "target-1");
    assert_eq!(record.status, WorkflowStatus::Pending);
    assert_eq!(record.name.as_deref(), Some("target"));
    assert_eq!(record.input, None, "the record carries the input");
    assert_eq!(in_step, Some(WorkflowStatus::Pending));
    let missing = watcher
        .run_with("target-2".to_owned(), named("watcher-2"))
        .await
        .expect("the watcher failed");
    assert_eq!(missing, (None, None));

    let reader = reader(&db).await;
    let steps_of = async |workflow_id| {
        reader
            .list_workflow_steps(workflow_id, true, None, None, None)
            .await
            .expect("read failed")
            .into_iter()
            .map(|step| (step.step_id, step.step_name, step.error.is_some()))
            .collect::<Vec<_>>()
    };
    // Whether each step recorded an error, which is how a missing workflow is recorded.
    for (watcher_id, failed) in [("watcher-1", false), ("watcher-2", true)] {
        assert_eq!(
            steps_of(watcher_id).await,
            [
                (0, "DBOS.getStatus".to_owned(), failed),
                (1, "look again".to_owned(), false)
            ],
            "{watcher_id}"
        );
    }

    release.notify_one();
    assert_eq!(running.result().await.expect("the target failed"), 5);
    release.notify_one();
    target
        .run_with(6, named("target-2"))
        .await
        .expect("the target failed");
    let now = dbos
        .retrieve_workflow::<u32, EngineOnly>("target-1")
        .expect("retrieve failed")
        .status()
        .await
        .expect("status failed");
    assert_eq!(now.status, WorkflowStatus::Success);
    assert_eq!((now.input, now.output), (None, None));

    // Step 0 replays, and whatever follows it runs again.
    let replay = async |workflow_id| {
        let rerun = dbos
            .rewind_with::<Seen, EngineOnly>(
                workflow_id,
                RewindOptions {
                    start_step: 1,
                    ..RewindOptions::default()
                },
            )
            .await
            .expect("rewind failed");
        dbos::__rt::timeout(DEADLINE, rerun.result())
            .await
            .expect("the replay did not finish")
            .expect("the replay failed")
    };
    assert_eq!(
        replay("watcher-1").await,
        (Some(record), Some(WorkflowStatus::Success)),
        "only the step reads again"
    );
    assert_eq!(
        replay("watcher-2").await,
        (None, Some(WorkflowStatus::Success)),
        "only the step finds the workflow"
    );

    dbos.shutdown().await;
}
