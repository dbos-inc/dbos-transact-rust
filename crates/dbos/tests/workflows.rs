//! Running workflows, against real databases.

// Runs off tokio too, through `#[dbos_test_support::test]`, so spawning and timers go through
// `dbos::__rt`: a direct tokio call would panic there. `clippy.toml` lists what that rules out.
#![deny(clippy::disallowed_methods, clippy::disallowed_types)]

use std::borrow::Cow;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;

use dbos::sysdb::SystemDatabase;
use dbos::sysdb::postgres::{PostgresSystemDatabase, Settings};
use dbos::sysdb::types::WorkflowState;
use dbos::sysdb::{BackendError, BackendErrorKind, Error as SysdbError, INTERNAL_QUEUE};
use dbos::{Config, DBOS, Error, QueueRequest, RunOptions, StartOptions, WorkflowIdReusePolicy};

use dbos_test_support::{Backend, GetWorkflow, TestDatabase, test_database};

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

async fn double(n: u32) -> dbos::Result<u32> {
    Ok(n * 2)
}

async fn greet(_: ()) -> dbos::Result<String> {
    Ok("hello".to_owned())
}

/// `WorkflowIdReusePolicy::Reject` refuses a start or an enqueue whose id is taken, even by a
/// finished workflow, and runs nothing; the default joins the workflow that has it.
#[dbos_test_support::test]
async fn a_rejecting_start_or_enqueue_refuses_a_taken_id() {
    let db = test_database().await;
    let dbos = DBOS::new(config("reuse-policy-app", &db));
    let runs = Arc::new(AtomicU32::new(0));
    let counted = {
        let runs = Arc::clone(&runs);
        dbos.register_workflow("counted", move |n: u32| {
            let runs = Arc::clone(&runs);
            async move {
                runs.fetch_add(1, Ordering::SeqCst);
                Ok::<u32, Error>(n)
            }
        })
        .unwrap()
    };
    dbos.launch().await.expect("launch failed");

    let id = "reuse-policy-id";
    let rejecting = |queue| StartOptions {
        workflow_id: Some(id),
        workflow_id_reuse_policy: WorkflowIdReusePolicy::Reject,
        queue,
        ..StartOptions::default()
    };
    let first = counted
        .start_with(1, rejecting(None))
        .await
        .expect("a fresh id is not in use")
        .result()
        .await
        .expect("the workflow failed");
    assert_eq!(first, 1);

    for queue in [None, Some(QueueRequest::new(INTERNAL_QUEUE))] {
        let refused = counted.start_with(2, rejecting(queue)).await;
        assert!(
            matches!(
                &refused,
                Err(Error::SystemDatabase(SysdbError::WorkflowIdInUse {
                    workflow_id,
                    status: WorkflowState::Success,
                    name: Some(name),
                })) if workflow_id == id && name == "counted"
            ),
            "{:?}",
            refused.map(|_| ())
        );
    }

    // The default joins the finished workflow, and hands back its result.
    let joined = counted
        .run_with(
            3,
            RunOptions {
                workflow_id: Some(id),
                ..RunOptions::default()
            },
        )
        .await
        .expect("the join failed");
    assert_eq!(joined, 1, "the result of the workflow that has the id");

    // `Reject` is about an id the caller chose, and is refused without one.
    for queue in [None, Some(QueueRequest::new(INTERNAL_QUEUE))] {
        let refused = counted
            .start_with(
                4,
                StartOptions {
                    workflow_id_reuse_policy: WorkflowIdReusePolicy::Reject,
                    queue,
                    ..StartOptions::default()
                },
            )
            .await;
        assert!(
            matches!(&refused, Err(Error::InvalidArgument { detail, .. })
                if detail.contains("`WorkflowIdReusePolicy::Reject` needs a `workflow_id`")),
            "{:?}",
            refused.map(|_| ())
        );
    }
    assert_eq!(runs.load(Ordering::SeqCst), 1, "only the first start ran");

    dbos.shutdown().await;
}

/// The ordinary case: a workflow runs, returns, and its row records what it returned.
#[dbos_test_support::test]
async fn a_workflow_runs_and_records_its_output() {
    let db = test_database().await;
    let dbos = DBOS::new(config("run-app", &db));
    let double = dbos.register_workflow("double", double).unwrap();
    dbos.launch().await.expect("launch failed");

    assert_eq!(double.run(21).await.expect("the workflow failed"), 42);

    let rows = reader(&db)
        .await
        .list_workflows(&Default::default(), None)
        .await
        .expect("read failed");
    let [row] = &rows[..] else {
        panic!("expected exactly one workflow, got {}", rows.len())
    };
    assert_eq!(row.status, WorkflowState::Success);
    assert_eq!(row.name.as_deref(), Some("double"));
    assert_eq!(row.output.as_deref(), Some("42"));
    assert_eq!(row.input.as_deref(), Some("21"));
    assert_eq!(row.serialization.as_deref(), Some("rust_serde"));
    assert_eq!(
        row.app_version.as_deref(),
        Some(&*dbos.app_version().unwrap())
    );
    assert_eq!(row.executor_id.as_deref(), Some("local"));

    dbos.shutdown().await;
}

/// A value only the insert checks is refused as the start's argument too: to "start a workflow"
/// for a start that names no queue, and with nothing written.
#[dbos_test_support::test]
async fn a_start_with_an_empty_workflow_id_is_refused_as_an_argument() {
    let db = test_database().await;
    let dbos = DBOS::new(config("empty-id-app", &db));
    let double = dbos.register_workflow("double", double).unwrap();
    dbos.launch().await.expect("launch failed");

    let refused = double
        .run_with(
            21,
            RunOptions {
                workflow_id: Some(""),
                ..RunOptions::default()
            },
        )
        .await;
    assert!(
        matches!(&refused, Err(Error::InvalidArgument { operation, detail })
            if operation == "start a workflow" && detail == "`workflow_id` must not be empty"),
        "got {refused:?}"
    );
    assert!(
        reader(&db)
            .await
            .list_workflows(&Default::default(), None)
            .await
            .expect("read failed")
            .is_empty(),
        "a refused start wrote a row"
    );

    dbos.shutdown().await;
}

/// Attributes reach the row of a workflow this process runs, not only of one that was enqueued.
///
/// Searchable metadata is a property of the workflow rather than of the queue it waited on, so the
/// start path attaches it too. The child is here because nothing propagates: a child carries what
/// its own call names, and this one names nothing.
#[dbos_test_support::test]
async fn a_started_workflow_carries_the_attributes_it_was_given() {
    let db = test_database().await;
    let dbos = DBOS::new(config("attributes-app", &db));
    let double = dbos.register_workflow("double", double).unwrap();
    let parent = dbos
        .register_workflow("parent", move |_: ()| {
            let double = double.clone();
            async move { double.run(21).await }
        })
        .unwrap();
    dbos.launch().await.expect("launch failed");

    let mut attributes = serde_json::Map::new();
    attributes.insert("tenant".to_owned(), serde_json::json!("acme"));

    parent
        .run_with(
            (),
            RunOptions {
                workflow_id: Some("attributed"),
                attributes: Some(&attributes),
                ..Default::default()
            },
        )
        .await
        .expect("the workflow failed");

    let reader = reader(&db).await;
    let row = reader
        .get_workflow("attributed")
        .await
        .expect("read failed")
        .expect("the row is missing");
    assert!(
        row.attributes
            .as_deref()
            .is_some_and(|json| json.contains("acme")),
        "{:?}",
        row.attributes
    );

    let child = reader
        .list_workflows(&Default::default(), None)
        .await
        .expect("read failed")
        .into_iter()
        .find(|row| row.workflow_id != "attributed")
        .expect("the child is missing");
    assert_eq!(
        child.attributes, None,
        "a child carries what its own call names, and inherits nothing"
    );

    dbos.shutdown().await;
}

/// A zero-argument workflow stores no input, and must not need a literal `null` to run.
#[dbos_test_support::test]
async fn a_zero_argument_workflow_records_no_input() {
    let db = test_database().await;
    let dbos = DBOS::new(config("noarg-app", &db));
    let greet = dbos.register_workflow("greet", greet).unwrap();
    dbos.launch().await.expect("launch failed");

    assert_eq!(greet.run(()).await.expect("the workflow failed"), "hello");

    let rows = reader(&db)
        .await
        .list_workflows(&Default::default(), None)
        .await
        .expect("read failed");
    assert_eq!(
        rows[0].input.as_deref(),
        Some("null"),
        "`()` encodes as JSON null"
    );
    assert_eq!(rows[0].output.as_deref(), Some("\"hello\""));

    dbos.shutdown().await;
}

/// An application's own error type survives the database intact.
///
/// This is the point of the error being a type parameter: `CardDeclined` comes back as
/// `CardDeclined`, matchable, rather than as a name and a message describing it.
#[dbos_test_support::test]
async fn an_application_error_type_round_trips_as_itself() {
    // Two derives and nothing else. No variant holding a `dbos::Error`, no `From` impl, no trait
    // to implement: the engine wraps this type rather than this type making room for the engine.
    #[derive(Debug, thiserror::Error, serde::Serialize, serde::Deserialize)]
    enum CheckoutError {
        #[error("the card was declined after {attempts} attempts")]
        CardDeclined { attempts: u32 },
    }

    async fn checkout(_: ()) -> dbos::Result<u32, CheckoutError> {
        // `?` lifts the application's error into ours through the blanket conversion the type
        // parameter buys.
        Err(CheckoutError::CardDeclined { attempts: 3 })?
    }

    let db = test_database().await;
    let dbos = DBOS::new(config("typed-error-app", &db));
    let checkout = dbos.register_workflow("checkout", checkout).unwrap();
    dbos.launch().await.expect("launch failed");

    // The run that failed gets its own error, structure and all.
    let err = checkout.run(()).await.unwrap_err();
    assert!(
        matches!(
            err,
            Error::Application(CheckoutError::CardDeclined { attempts: 3 })
        ),
        "{err:?}"
    );

    // And so does a caller adopting the finished workflow, which reads it back out of the column.
    let rows = reader(&db)
        .await
        .list_workflows(&Default::default(), None)
        .await
        .expect("read failed");
    assert_eq!(rows[0].status, WorkflowState::Error);
    let recorded: Error<CheckoutError> =
        serde_json::from_str(rows[0].error.as_deref().expect("an error was recorded"))
            .expect("the column holds the application's own error");
    assert!(
        matches!(
            recorded,
            Error::Application(CheckoutError::CardDeclined { attempts: 3 })
        ),
        "the field survives, not just the message: {recorded:?}"
    );

    dbos.shutdown().await;
}

/// A workflow converts a foreign error at the boundary, because a durable one must serialize.
///
/// The case a library error lands in: a third party's type has no serde derives and cannot cross a
/// column, so it becomes the workflow's own error where the two meet. One `map_err` at the call
/// site, and everything downstream — the row, the replay, the caller — gets full fidelity.
#[dbos_test_support::test]
async fn a_foreign_error_is_converted_at_the_boundary() {
    // Somebody else's error type: `Debug + Display` and nothing more.
    #[derive(Debug, thiserror::Error)]
    #[error("the gateway refused the card")]
    struct GatewayRefused;

    async fn charge() -> Result<(), GatewayRefused> {
        Err(GatewayRefused)
    }

    #[derive(Debug, thiserror::Error, serde::Serialize, serde::Deserialize)]
    enum PaymentError {
        #[error("charging failed: {reason}")]
        Gateway { reason: String },
    }

    async fn pay(_: ()) -> dbos::Result<(), PaymentError> {
        charge().await.map_err(|e| PaymentError::Gateway {
            reason: e.to_string(),
        })?;
        Ok(())
    }

    let db = test_database().await;
    let dbos = DBOS::new(config("fail-app", &db));
    let pay = dbos.register_workflow("pay", pay).unwrap();
    dbos.launch().await.expect("launch failed");

    let err = pay.run(()).await.unwrap_err();
    assert!(
        matches!(err, Error::Application(PaymentError::Gateway { .. })),
        "{err}"
    );
    assert_eq!(
        err.to_string(),
        "charging failed: the gateway refused the card"
    );

    let rows = reader(&db)
        .await
        .list_workflows(&Default::default(), None)
        .await
        .expect("read failed");
    assert_eq!(rows[0].status, WorkflowState::Error);
    // The column holds the failure encoded, not stringified, so what comes back out of it is the
    // error itself rather than a description of it.
    let recorded: Error<PaymentError> =
        serde_json::from_str(rows[0].error.as_deref().expect("an error was recorded"))
            .expect("the error column holds an encoded error");
    assert!(matches!(
        recorded,
        Error::Application(PaymentError::Gateway { .. })
    ));
    assert_eq!(recorded.to_string(), err.to_string());

    dbos.shutdown().await;
}

/// A transient database failure leaves the workflow `PENDING` instead of recording it as failed.
///
/// The blip case: a connection drops while the engine checkpoints, the error propagates out
/// through the workflow body, and the workflow had not failed — the database had. Recording ERROR
/// would assert something false about work that could still be finished, and the row is the only
/// copy of that fact.
#[dbos_test_support::test]
async fn a_database_failure_is_not_the_workflows_outcome() {
    async fn blips(_: ()) -> dbos::Result<()> {
        Err(Error::SystemDatabase(dbos::sysdb::Error::Backend(
            BackendError {
                message: "connection reset by peer".to_owned(),
                sqlstate: None,
                kind: BackendErrorKind::Connection,
            },
        )))
    }

    let db = test_database().await;
    let dbos = DBOS::new(config("blip-app", &db));
    let blips = dbos.register_workflow("blips", blips).unwrap();
    dbos.launch().await.expect("launch failed");

    let err = blips.run(()).await.unwrap_err();
    assert!(matches!(err, Error::SystemDatabase(_)), "{err}");

    let rows = reader(&db)
        .await
        .list_workflows(&Default::default(), None)
        .await
        .expect("read failed");
    assert_eq!(
        rows[0].status,
        WorkflowState::Pending,
        "left for a later executor to recover, not recorded as failed"
    );
    assert!(
        rows[0].error.is_none(),
        "nothing terminal was written: {:?}",
        rows[0].error
    );

    dbos.shutdown().await;
}

/// **Code that no longer matches the workflow's history is the workflow's outcome**: a workflow
/// that returns it ends `ERROR`, since every recovery under the same code would fail the same way.
#[dbos_test_support::test]
async fn nondeterminism_ends_the_workflow() {
    async fn diverges(_: ()) -> dbos::Result<()> {
        Err(Error::SystemDatabase(SysdbError::StepNondeterminism {
            workflow_id: "diverged".to_owned(),
            step_id: 0,
        }))
    }

    let db = test_database().await;
    let dbos = DBOS::new(config("diverged-app", &db));
    let diverges = dbos.register_workflow("diverges", diverges).unwrap();
    dbos.launch().await.expect("launch failed");

    let err = diverges
        .run_with(
            (),
            RunOptions {
                workflow_id: Some("diverged"),
                ..RunOptions::default()
            },
        )
        .await
        .unwrap_err();
    assert!(
        matches!(
            err,
            Error::SystemDatabase(SysdbError::StepNondeterminism { .. })
        ),
        "{err}"
    );
    let row = reader(&db)
        .await
        .get_workflow("diverged")
        .await
        .expect("read failed")
        .expect("the workflow exists");
    assert_eq!(row.status, WorkflowState::Error);

    dbos.shutdown().await;
}

/// Steps inside a real `run` are checkpointed under the workflow that ran them.
#[dbos_test_support::test]
async fn a_workflow_records_the_steps_it_took() {
    async fn three_steps(_: ()) -> dbos::Result<u32> {
        let mut total = 0;
        for (n, name) in ["one", "two", "three"].into_iter().enumerate() {
            total += dbos::step(name, || async move { dbos::Result::Ok(n as u32 + 1) }).await?;
        }
        Ok(total)
    }

    let db = test_database().await;
    let dbos = DBOS::new(config("steps-app", &db));
    let workflow = dbos.register_workflow("three_steps", three_steps).unwrap();
    dbos.launch().await.expect("launch failed");

    assert_eq!(workflow.run(()).await.expect("the workflow failed"), 6);

    let reader = reader(&db).await;
    let rows = reader
        .list_workflows(&Default::default(), None)
        .await
        .expect("read failed");
    let steps = reader
        .list_workflow_steps(&rows[0].workflow_id, true, None, None, None)
        .await
        .expect("read failed");
    let seen: Vec<(i32, &str, Option<&str>)> = steps
        .iter()
        .map(|s| (s.step_id, s.step_name.as_str(), s.output.as_deref()))
        .collect();
    assert_eq!(
        seen,
        [
            (0, "one", Some("1")),
            (1, "two", Some("2")),
            (2, "three", Some("3"))
        ]
    );

    dbos.shutdown().await;
}

/// A step's error type round-trips the same way, so a replay resumes with the error it recorded.
#[dbos_test_support::test]
async fn a_step_error_type_round_trips_as_itself() {
    #[derive(Debug, thiserror::Error, serde::Serialize, serde::Deserialize)]
    enum ChargeError {
        #[error("insufficient funds: short by {short}")]
        InsufficientFunds { short: u32 },
    }

    async fn pay(_: ()) -> dbos::Result<u32, ChargeError> {
        // A step shares the workflow's error channel, so the body needs no type of its own.
        dbos::step("charge", || async {
            Err(ChargeError::InsufficientFunds { short: 12 })?
        })
        .await
    }

    let db = test_database().await;
    let dbos = DBOS::new(config("step-error-app", &db));
    let pay = dbos.register_workflow("pay", pay).unwrap();
    dbos.launch().await.expect("launch failed");

    let err = pay.run(()).await.unwrap_err();
    assert!(
        matches!(
            err,
            Error::Application(ChargeError::InsufficientFunds { short: 12 })
        ),
        "{err:?}"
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
    let recorded: Error<ChargeError> = serde_json::from_str(
        steps[0]
            .error
            .as_deref()
            .expect("the step recorded an error"),
    )
    .expect("the column holds the application's own error");
    assert!(
        matches!(
            recorded,
            Error::Application(ChargeError::InsufficientFunds { short: 12 })
        ),
        "{recorded:?}"
    );

    dbos.shutdown().await;
}

/// Asserts `result` is the panic of workflow `id`, saying `said`.
fn assert_panicked<T: std::fmt::Debug>(result: &dbos::Result<T>, id: &str, said: &str) {
    assert!(
        matches!(
            result,
            Err(Error::WorkflowPanic { workflow_id, message })
                if workflow_id == id && message == said
        ),
        "{result:?}"
    );
}

/// **A panic is the workflow's outcome**, from its body or from a step it runs: the row ends
/// `ERROR`, every caller gets the panic as an error, and recovery does not run it again.
///
/// The step records nothing, so a fork from it runs it again.
#[dbos_test_support::test]
async fn a_panicking_workflow_is_recorded_as_failed() {
    let db = test_database().await;
    let dbos = DBOS::new(config("panic-app", &db));
    let runs = Arc::new(AtomicU32::new(0));
    let in_body = dbos
        .register_workflow("in-body", {
            let runs = Arc::clone(&runs);
            move |n: u32| {
                runs.fetch_add(1, Ordering::SeqCst);
                async move {
                    dbos::step("before", || async { Ok::<_, Error>(()) }).await?;
                    if n > 0 {
                        panic!("a bug with {n}");
                    }
                    Ok::<(), Error>(())
                }
            }
        })
        .unwrap();
    let in_step = dbos
        .register_workflow("in-step", |_: ()| async {
            dbos::step("explodes", || async {
                if dbos::step_id().is_some() {
                    panic!("a bug in a step");
                }
                Ok::<_, Error>(())
            })
            .await
        })
        .unwrap();
    dbos.launch().await.expect("launch failed");
    let reader = reader(&db).await;

    let options = |id| RunOptions {
        workflow_id: Some(id),
        ..RunOptions::default()
    };
    let result = in_body.run_with(7, options("body-panic")).await;
    assert_panicked(&result, "body-panic", "a bug with 7");
    let result = in_step.run_with((), options("step-panic")).await;
    assert_panicked(&result, "step-panic", "a bug in a step");

    for (id, said, steps) in [
        ("body-panic", "a bug with 7", vec!["before"]),
        ("step-panic", "a bug in a step", vec![]),
    ] {
        let row = reader.get_workflow(id).await.unwrap().expect("no row");
        assert_eq!(row.status, WorkflowState::Error, "{id}");
        // Read back from the row, as any other process reads it.
        let read = dbos
            .retrieve_workflow::<(), dbos::EngineOnly>(id)
            .unwrap()
            .result()
            .await;
        assert_panicked(&read, id, said);
        let recorded = reader
            .list_workflow_steps(id, false, None, None, None)
            .await
            .expect("read failed");
        let names: Vec<_> = recorded.iter().map(|s| s.step_name.as_str()).collect();
        assert_eq!(names, steps, "{id}");
    }

    let executor = dbos.executor_id().unwrap();
    let recovered = dbos.recover_workflows(&[executor.as_str()]).await.unwrap();
    assert!(recovered.is_empty(), "{recovered:?}");
    assert_eq!(runs.load(Ordering::SeqCst), 1);

    dbos.shutdown().await;
}

/// **A body that unwraps a checkpoint's failure ends `ERROR`**, as one that returns it does: the
/// panic carries the failure, and the workflow isn't left to be recovered.
#[dbos_test_support::test]
async fn a_body_that_unwraps_a_failed_checkpoint_ends_in_error() {
    use dbos::__test_hooks::{fail_once, points};

    let db = test_database().await;
    let dbos = DBOS::new(config("unwrapped-checkpoint-app", &db));
    let wf = dbos
        .register_workflow("unwraps", |_: ()| async {
            dbos::step("saves", || async { Ok::<_, Error>(()) })
                .await
                .unwrap();
            Ok::<(), Error>(())
        })
        .unwrap();
    dbos.launch().await.expect("launch failed");

    let id = format!("unwrapped-checkpoint-{}", uuid::Uuid::new_v4());
    let failing = fail_once(points::STEP_RECORD, &id, statement_timeout());
    let options = RunOptions {
        workflow_id: Some(&id),
        ..RunOptions::default()
    };
    let result = wf.run_with((), options).await;
    assert_eq!(failing.fired(), 1);
    assert!(
        matches!(
            &result,
            Err(Error::WorkflowPanic { workflow_id, message })
                if *workflow_id == id && message.contains("injected: statement timeout")
        ),
        "{result:?}"
    );
    let row = reader(&db).await.get_workflow(&id).await.unwrap().unwrap();
    assert_eq!(row.status, WorkflowState::Error);

    dbos.shutdown().await;
}

/// **A panic that cannot be saved as the outcome leaves the row `PENDING`**, as a result that
/// cannot be does, and the caller gets the failure to save it.
#[dbos_test_support::test]
async fn a_panic_that_cannot_be_saved_leaves_the_workflow_pending() {
    use dbos::__test_hooks::{fail_once, points};

    let db = test_database().await;
    let dbos = DBOS::new(config("unsaved-panic-app", &db));
    let wf = dbos
        .register_workflow("panics", |fails: bool| async move {
            assert!(!fails, "a bug");
            Ok::<(), Error>(())
        })
        .unwrap();
    dbos.launch().await.expect("launch failed");

    let id = format!("unsaved-panic-{}", uuid::Uuid::new_v4());
    let failing = fail_once(points::WORKFLOW_OUTCOME, &id, statement_timeout());
    let options = RunOptions {
        workflow_id: Some(&id),
        ..RunOptions::default()
    };
    let result = wf.run_with(true, options).await;
    assert_eq!(failing.fired(), 1);
    assert!(
        matches!(
            &result,
            Err(Error::SystemDatabase(SysdbError::Backend(BackendError { sqlstate, .. })))
                if sqlstate.as_deref() == Some("57014")
        ),
        "{result:?}"
    );
    let row = reader(&db).await.get_workflow(&id).await.unwrap().unwrap();
    assert_eq!(row.status, WorkflowState::Pending);

    dbos.shutdown().await;
}

/// A failure the engine returns rather than retries.
fn statement_timeout() -> SysdbError {
    SysdbError::Backend(BackendError {
        message: "injected: statement timeout".to_owned(),
        sqlstate: Some("57014".to_owned()),
        kind: BackendErrorKind::Other,
    })
}

/// **A panic gives its queue slot back**: on a queue that runs one workflow at a time, the one
/// behind a panicking workflow runs.
#[dbos_test_support::test]
async fn a_panicking_workflow_frees_its_queue_slot() {
    let db = test_database().await;
    let dbos = DBOS::new(config("panic-queue-app", &db));
    let wf = dbos
        .register_workflow("maybe-explodes", |explode: bool| async move {
            assert!(!explode, "told to");
            Ok::<_, Error>(())
        })
        .unwrap();
    dbos.launch().await.expect("launch failed");
    dbos.register_queue(
        "one-at-a-time",
        dbos::QueueOptions {
            concurrency: Some(1),
            ..Default::default()
        },
        dbos::QueueConflict::UpdateIfLatestVersion,
    )
    .await
    .expect("register failed");

    let queued = |id| StartOptions {
        workflow_id: Some(id),
        queue: Some(QueueRequest::new("one-at-a-time")),
        ..StartOptions::default()
    };
    let first = wf.start_with(true, queued("queued-panic")).await.unwrap();
    let second = wf.start_with(false, queued("queued-after")).await.unwrap();
    let panicked = dbos::__rt::timeout(Duration::from_secs(30), first.result())
        .await
        .expect("the panic was never recorded");
    assert_panicked(&panicked, "queued-panic", "told to");
    dbos::__rt::timeout(Duration::from_secs(30), second.result())
        .await
        .expect("the panicking workflow kept its slot")
        .expect("the second workflow failed");

    dbos.shutdown().await;
}

/// A body that panics on its own cancellation, by unwrapping it, is still cancelled rather than
/// failed.
#[dbos_test_support::test]
async fn a_panic_on_a_cancellation_leaves_the_workflow_cancelled() {
    let db = test_database().await;
    let dbos = DBOS::new(config("panic-cancel-app", &db));
    let reached = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    let panicking = Arc::new(AtomicU32::new(0));
    let wf = dbos
        .register_workflow("unwraps", {
            let (reached, release, panicking) = (
                Arc::clone(&reached),
                Arc::clone(&release),
                Arc::clone(&panicking),
            );
            move |_: ()| {
                let (reached, release, panicking) = (
                    Arc::clone(&reached),
                    Arc::clone(&release),
                    Arc::clone(&panicking),
                );
                async move {
                    reached.notify_one();
                    release.notified().await;
                    let stepped = dbos::step("after", || async { Ok::<_, Error>(()) }).await;
                    if matches!(stepped, Err(Error::WorkflowCancelled { .. })) {
                        panicking.fetch_add(1, Ordering::SeqCst);
                    }
                    stepped.unwrap();
                    Ok::<_, Error>(())
                }
            }
        })
        .unwrap();
    dbos.launch().await.expect("launch failed");

    let handle = wf.start(()).await.expect("start failed");
    let id = handle.workflow_id().to_owned();
    reached.notified().await;
    dbos.cancel(&id).await.expect("cancel failed");
    release.notify_one();

    let result = dbos::__rt::timeout(Duration::from_secs(30), handle.result())
        .await
        .expect("the workflow never ended");
    assert!(
        matches!(&result, Err(Error::WorkflowCancelled { workflow_id }) if *workflow_id == id),
        "{result:?}"
    );
    assert_eq!(
        panicking.load(Ordering::SeqCst),
        1,
        "the body met its cancellation"
    );
    let row = reader(&db)
        .await
        .get_workflow(&id)
        .await
        .unwrap()
        .expect("no row");
    assert_eq!(row.status, WorkflowState::Cancelled);
    assert!(row.error.is_none(), "{:?}", row.error);

    dbos.shutdown().await;
}

/// The workflow is recorded before its body runs, which is what makes a crash recoverable.
#[dbos_test_support::test]
async fn the_row_exists_before_the_body_starts() {
    let started = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());

    let db = test_database().await;
    let dbos = DBOS::new(config("early-row-app", &db));
    let blocked = {
        let (started, release) = (Arc::clone(&started), Arc::clone(&release));
        dbos.register_workflow("blocked", move |()| {
            let (started, release) = (Arc::clone(&started), Arc::clone(&release));
            async move {
                started.notify_one();
                release.notified().await;
                Ok::<_, dbos::Error>(())
            }
        })
        .unwrap()
    };
    dbos.launch().await.expect("launch failed");

    let running = dbos::__rt::spawn(async move { blocked.run(()).await });
    started.notified().await;

    let rows = reader(&db)
        .await
        .list_workflows(&Default::default(), None)
        .await
        .expect("read failed");
    assert_eq!(
        rows.len(),
        1,
        "the row is written before the body is entered"
    );
    assert_eq!(rows[0].status, WorkflowState::Pending);

    release.notify_one();
    running
        .await
        .expect("the task panicked")
        .expect("the workflow failed");
    dbos.shutdown().await;
}

/// Shutdown cancels what is still running and leaves it PENDING for a later executor.
#[dbos_test_support::test]
async fn shutdown_cancels_a_running_workflow_and_leaves_it_pending() {
    let started = Arc::new(tokio::sync::Notify::new());
    let finished = Arc::new(AtomicU32::new(0));

    let db = test_database().await;
    let dbos = DBOS::new(config("cancel-app", &db));
    let forever = {
        let (started, finished) = (Arc::clone(&started), Arc::clone(&finished));
        dbos.register_workflow("forever", move |()| {
            let (started, finished) = (Arc::clone(&started), Arc::clone(&finished));
            async move {
                started.notify_one();
                dbos::__rt::sleep(Duration::from_secs(3600)).await;
                finished.fetch_add(1, Ordering::SeqCst);
                Ok::<_, dbos::Error>(())
            }
        })
        .unwrap()
    };
    dbos.launch().await.expect("launch failed");

    let running = dbos::__rt::spawn(async move { forever.run(()).await });
    started.notified().await;

    dbos.shutdown().await;

    let err = running.await.expect("the task panicked").unwrap_err();
    assert!(matches!(err, Error::Interrupted { .. }), "{err}");
    assert_eq!(
        finished.load(Ordering::SeqCst),
        0,
        "the body never got past the sleep"
    );

    let rows = reader(&db)
        .await
        .list_workflows(&Default::default(), None)
        .await
        .expect("read failed");
    assert_eq!(
        rows[0].status,
        WorkflowState::Pending,
        "left PENDING on purpose: a later executor recovers it, so nothing is lost"
    );

    dbos.shutdown().await;
}

/// Dropping the returned future does not stop the workflow — awaiting is a convenience over a
/// durable run, not the thing that makes it durable.
#[dbos_test_support::test]
async fn dropping_the_future_does_not_stop_the_workflow() {
    let started = Arc::new(tokio::sync::Notify::new());
    let db = test_database().await;
    let dbos = DBOS::new(config("detached-app", &db));
    let slow = {
        let started = Arc::clone(&started);
        dbos.register_workflow("slow", move |()| {
            let started = Arc::clone(&started);
            async move {
                started.notify_one();
                dbos::__rt::sleep(Duration::from_millis(200)).await;
                Ok::<_, dbos::Error>(7u32)
            }
        })
        .unwrap()
    };
    dbos.launch().await.expect("launch failed");

    {
        let mut future = Box::pin(slow.run(()));
        // Poll it far enough to start the workflow, then throw the future away.
        tokio::select! {
            _ = &mut future => panic!("it should not have finished yet"),
            () = started.notified() => {}
        }
    }

    let reader = reader(&db).await;
    for _ in 0..50 {
        dbos::__rt::sleep(Duration::from_millis(100)).await;
        let rows = reader
            .list_workflows(&Default::default(), None)
            .await
            .expect("read failed");
        if rows[0].status == WorkflowState::Success {
            assert_eq!(rows[0].output.as_deref(), Some("7"));
            dbos.shutdown().await;
            return;
        }
    }
    panic!("the workflow never finished after its caller stopped waiting");
}

/// A workflow started against an instance that is not launched is an error, not a panic.
#[dbos_test_support::test]
async fn running_before_launch_is_refused() {
    let db = test_database().await;
    let dbos = DBOS::new(config("unlaunched-app", &db));
    let double = dbos.register_workflow("double", double).unwrap();

    // `run` is `start` plus awaiting, so the refusal names the start — the half that was refused.
    let err = double.run(1).await.unwrap_err();
    assert!(
        matches!(
            err,
            Error::NotLaunched {
                operation: Cow::Borrowed("start a workflow")
            }
        ),
        "{err}"
    );
}

/// **A database failure of a durable primitive is returned and not recorded**: an event write, an
/// event read, a receive and a stream write, each failing once, unretried, in its own work. A
/// workflow that catches them carries on, and a replay makes each call again.
#[tokio::test]
async fn a_caught_primitive_failure_is_made_again_by_a_replay() {
    use dbos::__test_hooks::{fail_once, points};
    use dbos::EngineOnly;

    let db = test_database().await;
    let dbos = DBOS::new(config("caught-primitive-app", &db));
    let wf = dbos
        .register_workflow("catches", |own_id: String| async move {
            let short = Duration::from_millis(100);
            let mut caught: Vec<String> = Vec::new();
            if dbos::set_event::<_, EngineOnly>("published", &1_u32)
                .await
                .is_err()
            {
                caught.push("set_event".to_owned());
            }
            if dbos::get_event::<u32, EngineOnly>(&own_id, "published", short)
                .await
                .is_err()
            {
                caught.push("get_event".to_owned());
            }
            if dbos::recv::<String, EngineOnly>(None, short).await.is_err() {
                caught.push("recv".to_owned());
            }
            if dbos::write_stream::<_, EngineOnly>("out", &1_u32)
                .await
                .is_err()
            {
                caught.push("write_stream".to_owned());
            }
            dbos::step("after", || async { Ok::<_, Error>(()) }).await?;
            Ok::<_, Error>(caught)
        })
        .unwrap();
    dbos.launch().await.expect("launch failed");

    let id = format!("caught-primitive-{}", uuid::Uuid::new_v4());
    let timeout = || {
        SysdbError::Backend(BackendError {
            message: "injected: canceling statement due to statement timeout".to_owned(),
            sqlstate: Some("57014".to_owned()),
            kind: BackendErrorKind::Other,
        })
    };
    let failing = [
        points::SET_EVENT,
        points::GET_EVENT_POLL,
        points::RECV_POLL,
        points::WRITE_STREAM,
    ]
    .map(|point| fail_once(point, &id, timeout()));
    let everything = ["set_event", "get_event", "recv", "write_stream"];

    let caught = wf
        .run_with(
            id.clone(),
            RunOptions {
                workflow_id: Some(&id),
                ..Default::default()
            },
        )
        .await
        .expect("the workflow failed");
    assert_eq!(caught, everything);
    for guard in &failing {
        assert_eq!(guard.fired(), 1);
    }
    drop(failing);

    let steps = reader(&db)
        .await
        .list_workflow_steps(&id, true, None, None, None)
        .await
        .expect("read failed");
    // The event read's and the receive's deadlines landed before either call failed.
    let names: Vec<&str> = steps.iter().map(|step| step.step_name.as_str()).collect();
    assert_eq!(names, ["DBOS.sleep", "DBOS.sleep", "after"]);
    assert!(steps.iter().all(|step| step.error.is_none()), "{steps:?}");
    let after = steps.last().expect("the workflow took steps").step_id;
    let fork = dbos
        .fork::<Vec<String>, Error>(&id, after)
        .await
        .expect("fork failed");
    let replayed = fork.result().await.expect("the fork failed");
    assert!(
        replayed.is_empty(),
        "nothing fails now, so the replay catches nothing: {replayed:?}"
    );

    dbos.shutdown().await;
}

async fn run_as<R>(workflow: &dbos::WorkflowRef<(), R>, id: &str) -> dbos::Result<R>
where
    R: serde::Serialize + serde::de::DeserializeOwned + Send + 'static,
{
    workflow
        .run_with(
            (),
            RunOptions {
                workflow_id: Some(id),
                ..RunOptions::default()
            },
        )
        .await
}

/// **A name holding a NUL is refused before anything runs**, since nothing can be recorded under
/// it: a step's, a patch's and a workflow's.
#[dbos_test_support::test]
async fn a_name_holding_a_nul_is_refused() {
    fn refused<T: std::fmt::Debug>(result: Result<T, Error>) {
        assert!(
            matches!(&result, Err(Error::InvalidArgument { detail, .. }) if detail.contains("NUL")),
            "{result:?}"
        );
    }

    let db = test_database().await;
    let dbos = DBOS::new(config("nul-name-app", &db));
    let ran = Arc::new(AtomicU32::new(0));
    let step = dbos
        .register_workflow("step", {
            let ran = Arc::clone(&ran);
            move |()| {
                let ran = Arc::clone(&ran);
                async move {
                    dbos::step("ch\0arge", || async {
                        ran.fetch_add(1, Ordering::SeqCst);
                        Ok::<(), Error>(())
                    })
                    .await
                }
            }
        })
        .unwrap();
    let patch = dbos
        .register_workflow("patch", async |()| {
            dbos::patch::<dbos::EngineOnly>("ch\0anged").await
        })
        .unwrap();
    refused(dbos.register_workflow("na\0me", greet));
    dbos.launch().await.expect("launch failed");

    let id = format!("nul-step-{}", uuid::Uuid::new_v4());
    refused(run_as(&step, &id).await);
    assert_eq!(ran.load(Ordering::SeqCst), 0, "the body ran");
    let reader = reader(&db).await;
    let row = reader.get_workflow(&id).await.unwrap().unwrap();
    assert_eq!(row.status, WorkflowState::Error);
    let id = format!("nul-patch-{}", uuid::Uuid::new_v4());
    refused(run_as(&patch, &id).await);
    refused(
        dbos.enqueue::<_, (), dbos::EngineOnly>("na\0me", "queue", ())
            .await,
    );

    dbos.shutdown().await;
}

/// **A NUL in a durable call's arguments is refused where the call is written**, before it takes a
/// step id, rather than sent to a database that would refuse it on every attempt. The workflow gets
/// the refusal back and goes on.
#[dbos_test_support::test]
async fn a_durable_call_given_a_nul_is_refused() {
    // The id the call claimed, and what it answered.
    macro_rules! refused {
        ($call:expr) => {{
            let pending = $call;
            let step_id = pending.step_id();
            let answer = pending.await.map(|_| ());
            format!("{step_id:?} {answer:?}")
        }};
    }

    let db = test_database().await;
    let dbos = DBOS::new(config("nul-call-app", &db));
    // A client's handle takes its id on faith, so it is the one way left to hold a NUL id.
    let client = dbos::Client::connect(dbos::ClientConfig::new(db.url()))
        .await
        .expect("connect failed");
    let child = dbos.register_workflow("greet", greet).unwrap();
    let calls = dbos
        .register_workflow("calls", move |()| {
            let child = child.clone();
            let client = client.clone();
            async move {
                let short = Duration::from_millis(10);
                Ok::<_, Error>(vec![
                    refused!(dbos::send_with::<_, Error>(
                        dbos::SendMessage {
                            topic: Some("to\0pic"),
                            ..dbos::SendMessage::new("nowhere", &1u32)
                        },
                        dbos::SendOptions::default(),
                    )),
                    refused!(dbos::send::<_, Error>("now\0here", &1u32)),
                    refused!(dbos::set_event::<_, Error>("k\0ey", &1u32)),
                    refused!(dbos::write_stream::<_, Error>("str\0eam", &1u32)),
                    refused!(dbos::close_stream::<Error>("str\0eam")),
                    refused!(dbos::recv::<u32, Error>(Some("to\0pic"), short)),
                    refused!(dbos::get_event::<u32, Error>("nowhere", "k\0ey", short)),
                    refused!(dbos::select_workflow::<Error>(&["nowhere", "w\0f"])),
                    refused!(dbos::select_workflow_suspend::<Error>(&["w\0f"])),
                    refused!(client.join_workflows(&["w\0f"])),
                    format!(
                        "None {:?}",
                        dbos::join_workflows::<Error>(&["nowhere", "w\0f"]).await
                    ),
                    format!(
                        "None {:?}",
                        dbos::retrieve_workflow::<String, Error>("w\0f").map(|_| ())
                    ),
                    refused!(
                        client
                            .retrieve_workflow::<String, dbos::EngineOnly>("w\0f")
                            .result()
                    ),
                    refused!(
                        client
                            .retrieve_workflow::<String, dbos::EngineOnly>("w\0f")
                            .result_suspend()
                    ),
                    refused!(child.start_with(
                        (),
                        StartOptions {
                            workflow_id: Some("ch\0ild"),
                            ..StartOptions::default()
                        },
                    )),
                    refused!(child.start_with(
                        (),
                        StartOptions {
                            queue: Some(QueueRequest {
                                deduplication_id: Some("k\0ey"),
                                ..QueueRequest::new("queue")
                            }),
                            ..StartOptions::default()
                        },
                    )),
                ])
            }
        })
        .unwrap();
    dbos.launch().await.expect("launch failed");

    let id = format!("nul-call-{}", uuid::Uuid::new_v4());
    let refusals = dbos::__rt::timeout(Duration::from_secs(60), run_as(&calls, &id))
        .await
        .expect("a durable call given a NUL waited instead of failing")
        .unwrap();
    for refusal in refusals {
        assert!(
            refusal.starts_with("None Err(InvalidArgument") && refusal.contains("NUL"),
            "{refusal}"
        );
    }
    assert!(
        matches!(
            dbos.retrieve_workflow::<String, Error>("w\0f"),
            Err(Error::InvalidArgument { .. })
        ),
        "a handle can't hold a NUL id"
    );

    dbos.shutdown().await;
}

/// **A value too large for Postgres to index fails the call at once**, rather than being retried: the
/// same value is refused every time. An event key, a stream key, a topic and a child's deduplication
/// id are all indexed. Nothing is recorded, and a replay is refused the same way. CockroachDB indexes
/// a value of any length.
#[dbos_test_support::test]
async fn a_value_too_large_to_index_fails_the_call() {
    use dbos::EngineOnly;

    fn sqlstate<T>(answer: dbos::Result<T, EngineOnly>) -> String {
        match answer {
            Err(Error::SystemDatabase(SysdbError::Backend(BackendError {
                sqlstate: Some(sqlstate),
                kind: BackendErrorKind::Other,
                ..
            }))) => sqlstate,
            Err(other) => format!("{other:?}"),
            Ok(_) => "accepted".to_owned(),
        }
    }

    let db = test_database().await;
    if db.backend() == Backend::Cockroach {
        return;
    }
    let dbos = DBOS::new(config("too-large-to-index-app", &db));
    let wf = dbos
        .register_workflow("too-large-to-index", {
            let instance = dbos.clone();
            move |(own_id, long): (String, String)| {
                let instance = instance.clone();
                async move {
                    let message = dbos::SendMessage {
                        topic: Some(&long),
                        ..dbos::SendMessage::new(&own_id, &1_u32)
                    };
                    let options = dbos::EnqueueOptions {
                        deduplication_id: Some(&long),
                        ..dbos::EnqueueOptions::new("idle-queue")
                    };
                    let enqueued: dbos::Result<dbos::WorkflowHandle<()>, EngineOnly> =
                        instance.enqueue_with("remote", (), options).await;
                    let answers = vec![
                        sqlstate(dbos::set_event(&long, &1_u32).await),
                        sqlstate(dbos::write_stream(&long, &1_u32).await),
                        sqlstate(dbos::send_with(message, Default::default()).await),
                        sqlstate(enqueued),
                    ];
                    dbos::step("after", || async { Ok::<_, Error>(()) }).await?;
                    Ok::<_, Error>(answers)
                }
            }
        })
        .unwrap();
    dbos.launch().await.expect("launch failed");

    let id = format!("too-large-to-index-{}", uuid::Uuid::new_v4());
    // Random, since Postgres compresses a value before it measures it.
    let long: String = (0..200)
        .map(|_| uuid::Uuid::new_v4().simple().to_string())
        .collect();
    let options = RunOptions {
        workflow_id: Some(&id),
        ..Default::default()
    };
    let running = wf.run_with((id.clone(), long), options);
    let answers = dbos::__rt::timeout(Duration::from_secs(30), running)
        .await
        .expect("a call retried a refusal that never passes")
        .expect("the workflow failed");
    assert_eq!(answers, ["54000"; 4]);

    let steps = reader(&db)
        .await
        .list_workflow_steps(&id, true, None, None, None)
        .await
        .expect("read failed");
    let [after] = steps.as_slice() else {
        panic!("a refused call was recorded: {steps:?}");
    };
    assert_eq!(after.step_name, "after");

    let fork = dbos
        .fork::<Vec<String>, Error>(&id, after.step_id)
        .await
        .expect("fork failed");
    assert_eq!(fork.result().await.expect("the fork failed"), answers);

    dbos.shutdown().await;
}

/// **A step or child workflow whose name is too large to index fails.** The name
/// is part of the record, so there is nowhere to record the refusal; a workflow that returns it ends
/// `ERROR`. CockroachDB indexes a name of any length.
#[dbos_test_support::test]
async fn a_name_too_large_to_index_ends_the_workflow() {
    let db = test_database().await;
    if db.backend() == Backend::Cockroach {
        return;
    }
    // Random, since Postgres compresses a value before it measures it.
    let long: String = (0..200)
        .map(|_| uuid::Uuid::new_v4().simple().to_string())
        .collect();
    let dbos = DBOS::new(config("long-name-app", &db));
    let child = dbos.register_workflow(&long, greet).unwrap();
    let wf = dbos
        .register_workflow("long-name", move |call: String| {
            let (child, long) = (child.clone(), long.clone());
            async move {
                match call.as_str() {
                    "step" => dbos::step(&long, || async { Ok::<_, Error>(()) }).await,
                    _ => child.start(()).await.map(|_| ()),
                }
            }
        })
        .unwrap();
    dbos.launch().await.expect("launch failed");

    for call in ["step", "child"] {
        let id = format!("long-name-{call}-{}", uuid::Uuid::new_v4());
        let options = RunOptions {
            workflow_id: Some(&id),
            ..Default::default()
        };
        let failed = dbos::__rt::timeout(
            Duration::from_secs(30),
            wf.run_with(call.to_owned(), options),
        )
        .await
        .unwrap_or_else(|_| panic!("{call}: retried a refusal that never passes"));
        assert!(
            matches!(
                &failed,
                Err(Error::SystemDatabase(SysdbError::Backend(BackendError {
                    kind: BackendErrorKind::Other,
                    ..
                })))
            ),
            "{call}: {failed:?}"
        );
        let reader = reader(&db).await;
        let row = reader.get_workflow(&id).await.unwrap().unwrap();
        assert_eq!(row.status, WorkflowState::Error, "{call}");
        let steps = reader
            .list_workflow_steps(&id, true, None, None, None)
            .await
            .expect("read failed");
        assert!(steps.is_empty(), "{call}: {steps:?}");
    }

    dbos.shutdown().await;
}

/// **A call isn't made twice when its connection is lost in the commit**, and the commit landed: the
/// retry finds the call's own record.
#[tokio::test]
async fn a_call_whose_acknowledgement_is_lost_is_not_made_twice() {
    use dbos::__test_hooks::{fail_once, points};

    let db = test_database().await;
    let dbos = DBOS::new(config("unknown-commit-app", &db));
    let wf = dbos
        .register_workflow(
            "calls",
            |(call, id, other): (String, String, String)| async move {
                match call.as_str() {
                    "send" => dbos::send(&id, &"hello").await?,
                    "recv" => {
                        let received: Option<String> =
                            dbos::recv(None, Duration::from_secs(60)).await?;
                        // Either one: two sent in the same millisecond have no order.
                        assert!(received.is_some());
                    }
                    "write" => dbos::write_stream("out", &1_u32).await?,
                    _ => {
                        dbos::fork_workflow::<String, dbos::EngineOnly>(&other, 0).await?;
                    }
                }
                Ok::<_, Error>(())
            },
        )
        .unwrap();
    let finished = dbos.register_workflow("finished", greet).unwrap();
    dbos.launch().await.expect("launch failed");
    let other = format!("finished-{}", uuid::Uuid::new_v4());
    run_as(&finished, &other).await.unwrap();

    let mut running = Vec::new();
    for (call, point, count) in [
        (
            "send",
            points::PRIMITIVE_COMMIT,
            "FROM dbos.notifications WHERE destination_uuid = $1",
        ),
        (
            "recv",
            points::PRIMITIVE_COMMIT,
            "FROM dbos.notifications WHERE destination_uuid = $1 AND consumed",
        ),
        (
            "write",
            points::PRIMITIVE_COMMIT,
            "FROM dbos.streams WHERE workflow_uuid = $1",
        ),
        (
            "fork",
            points::STEP_RUNNER_COMMIT,
            "FROM dbos.workflow_status WHERE forked_from = $1",
        ),
    ] {
        let id = format!("unknown-commit-{call}-{}", uuid::Uuid::new_v4());
        let failing = fail_once(
            point,
            &id,
            SysdbError::Backend(BackendError {
                message: "injected: acknowledgement lost".to_owned(),
                sqlstate: Some("08006".to_owned()),
                kind: BackendErrorKind::Connection,
            }),
        );
        let input = (call.to_owned(), id.clone(), other.clone());
        let options = StartOptions {
            workflow_id: Some(&id),
            ..StartOptions::default()
        };
        let handle = wf.start_with(input, options).await.unwrap();
        if call == "recv" {
            // Two, so a second receive would have one to take.
            dbos.send(&id, &"first").await.unwrap();
            dbos.send(&id, &"second").await.unwrap();
        }
        running.push((call, failing, handle, count));
    }
    for (call, failing, handle, count) in running {
        let id = handle.workflow_id().to_owned();
        handle
            .result()
            .await
            .unwrap_or_else(|e| panic!("{call}: {e}"));
        assert!(failing.fired() >= 1, "{call}");
        let of = if call == "fork" { &other } else { &id };
        let made: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!("SELECT count(*) {count}")))
            .bind(of)
            .fetch_one(&db.pool().await)
            .await
            .unwrap();
        assert_eq!(made, 1, "{call}");
    }

    dbos.shutdown().await;
}

/// **A workflow whose outcome's acknowledgement is lost ends with that outcome.** The write lands and
/// is reported as a failure; the next attempt finds the workflow finished, and the caller gets the
/// recorded output.
#[tokio::test]
async fn an_outcome_whose_acknowledgement_is_lost_stands() {
    use dbos::__test_hooks::{fail_once, points};

    let db = test_database().await;
    let dbos = DBOS::new(config("unknown-outcome-app", &db));
    let wf = dbos.register_workflow("greets", greet).unwrap();
    dbos.launch().await.expect("launch failed");

    let id = format!("unknown-outcome-{}", uuid::Uuid::new_v4());
    let failing = fail_once(
        points::WORKFLOW_OUTCOME_COMMIT,
        &id,
        SysdbError::Backend(BackendError {
            message: "injected: acknowledgement lost".to_owned(),
            sqlstate: Some("08006".to_owned()),
            kind: BackendErrorKind::Connection,
        }),
    );
    let answer = dbos::__rt::timeout(Duration::from_secs(30), run_as(&wf, &id))
        .await
        .expect("the caller waited on a finished workflow");
    assert_eq!(failing.fired(), 1);
    assert_eq!(answer.unwrap(), "hello");
    let row = reader(&db).await.get_workflow(&id).await.unwrap().unwrap();
    assert_eq!(row.status, WorkflowState::Success);

    dbos.shutdown().await;
}
