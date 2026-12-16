//! Recovery, on launch and on request, against real databases.
//!
//! The tests of recovery on launch abandon a workflow for real: it is started, cut down
//! mid-flight by `shutdown`, and left `PENDING` — then a relaunch recovers it. That is the
//! crash-and-resume demonstration recovery exists for, minus only the process boundary. The tests
//! of `DBOS::recover_workflows` mark a finished workflow `PENDING` on a dead executor with an
//! `UPDATE` instead.

// Runs off tokio too, through `#[dbos_test_support::test]`, so spawning and timers go through
// `dbos::__rt`: a direct tokio call would panic there. `clippy.toml` lists what that rules out.
#![deny(clippy::disallowed_methods, clippy::disallowed_types)]

use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;

use dbos::sysdb::postgres::{PostgresSystemDatabase, Settings};
use dbos::sysdb::types::{WorkflowState, WorkflowStatus};
use dbos::sysdb::{INTERNAL_QUEUE, SystemDatabase};
use dbos::{
    Config, DBOS, EngineOnly, Error, QueueConflict, QueueOptions, QueueRequest, StartOptions,
    WorkflowOptions,
};

use dbos_test_support::{GetWorkflow, TestDatabase, raw_database, test_database};

/// Everything here waits on real databases and background tasks; nothing legitimate takes this
/// long, so a hang fails fast instead of holding CI.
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

/// Polls until the workflow reaches `status`, returning its row.
async fn await_status(
    reader: &PostgresSystemDatabase,
    workflow_id: &str,
    status: WorkflowState,
) -> WorkflowStatus {
    dbos::__rt::timeout(DEADLINE, async {
        loop {
            let row = reader
                .get_workflow(workflow_id)
                .await
                .expect("read failed")
                .expect("the row exists");
            if row.status == status {
                return row;
            }
            dbos::__rt::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("{workflow_id} never reached {status:?}"))
}

/// The whole feature in one test: steps that finished before the abandonment do not run again.
///
/// The workflow runs two steps, signals, and blocks; `shutdown` abandons it exactly there. The
/// relaunch must recover it, replay both steps from their checkpoints without entering either
/// body, run the remainder, and record the outcome.
#[dbos_test_support::test]
async fn a_relaunch_resumes_at_the_step_after_the_last_one_recorded() {
    let one = Arc::new(AtomicU32::new(0));
    let two = Arc::new(AtomicU32::new(0));
    let reached_gate = Arc::new(tokio::sync::Notify::new());
    let release_gate = Arc::new(tokio::sync::Notify::new());

    let db = test_database().await;
    let dbos = DBOS::new(config("recovery-app", &db));
    let resumes = {
        let (one, two) = (Arc::clone(&one), Arc::clone(&two));
        let (reached, release) = (Arc::clone(&reached_gate), Arc::clone(&release_gate));
        dbos.register_workflow("resumes", move |()| {
            let (one, two) = (Arc::clone(&one), Arc::clone(&two));
            let (reached, release) = (Arc::clone(&reached), Arc::clone(&release));
            async move {
                dbos::step("one", || {
                    let one = Arc::clone(&one);
                    async move {
                        one.fetch_add(1, Ordering::SeqCst);
                        Ok(())
                    }
                })
                .await?;
                dbos::step("two", || {
                    let two = Arc::clone(&two);
                    async move {
                        two.fetch_add(1, Ordering::SeqCst);
                        Ok(())
                    }
                })
                .await?;
                reached.notify_one();
                release.notified().await;
                Ok::<_, dbos::Error>("resumed to completion".to_owned())
            }
        })
        .unwrap()
    };
    dbos.launch().await.expect("launch failed");

    // Run to the gate, then abandon: shutdown aborts the task and the row stays PENDING.
    let running = dbos::__rt::spawn(async move { resumes.run(()).await });
    dbos::__rt::timeout(DEADLINE, reached_gate.notified())
        .await
        .expect("the workflow never reached its gate");
    dbos.shutdown().await;
    let err = running.await.expect("the task panicked").unwrap_err();
    assert!(matches!(err, Error::Interrupted { .. }), "{err}");

    let reader = reader(&db).await;
    let rows = reader
        .list_workflows(&Default::default(), None)
        .await
        .expect("read failed");
    let [row] = &rows[..] else {
        panic!("expected exactly one workflow, got {}", rows.len())
    };
    assert_eq!(row.status, WorkflowState::Pending, "abandoned, not failed");
    let workflow_id = row.workflow_id.clone();
    let steps = reader
        .list_workflow_steps(&workflow_id, true, None, None, None)
        .await
        .expect("read failed");
    assert_eq!(
        steps.iter().map(|s| s.step_id).collect::<Vec<_>>(),
        [0, 1],
        "both steps checkpointed before the abandonment"
    );

    // The relaunch is the crash-and-resume demo: recovery lists the workflow before launch
    // returns and re-executes it in the background.
    dbos.launch().await.expect("relaunch failed");
    dbos::__rt::timeout(DEADLINE, reached_gate.notified())
        .await
        .expect("the recovered workflow never reached its gate again");
    release_gate.notify_one();

    let row = await_status(&reader, &workflow_id, WorkflowState::Success).await;
    assert_eq!(row.output.as_deref(), Some("\"resumed to completion\""));
    assert!(
        row.recovery_attempts >= 1,
        "the recovery submission counts: {}",
        row.recovery_attempts
    );

    // The assertion recovery exists for.
    assert_eq!(one.load(Ordering::SeqCst), 1, "step one ran exactly once");
    assert_eq!(two.load(Ordering::SeqCst), 1, "step two ran exactly once");

    dbos.shutdown().await;
}

/// A workflow whose history holds the library's own steps, under the names Rust 0.5 recorded,
/// replays under this release.
///
/// The body sets an event, starts and awaits a child, and cancels another workflow, then blocks;
/// `shutdown` abandons it there. The history's names are then overwritten with 0.5's literals —
/// `DBOS.setEvent`, `DBOS.getResult`, `DBOS.cancelWorkflow` — so it is 0.5's history whatever
/// this build's constants say, and the relaunch must replay every one of those steps from its
/// checkpoint, without starting the child again, and finish. A constant renamed away from 0.5's
/// spelling fails the replay with `UnexpectedStep`, not just a string comparison.
#[dbos_test_support::test]
async fn a_history_under_the_0_5_step_names_replays() {
    let child_runs = Arc::new(AtomicU32::new(0));
    let reached_gate = Arc::new(tokio::sync::Notify::new());
    let release_gate = Arc::new(tokio::sync::Notify::new());

    let db = test_database().await;
    let dbos = DBOS::new(config("step-names-app", &db));
    let child = {
        let runs = Arc::clone(&child_runs);
        dbos.register_workflow("child", move |n: u32| {
            let runs = Arc::clone(&runs);
            async move {
                runs.fetch_add(1, Ordering::SeqCst);
                Ok::<u32, Error>(n * 2)
            }
        })
        .unwrap()
    };
    let target = dbos
        .register_workflow("target", |()| async move { Ok::<u32, Error>(1) })
        .unwrap();
    let parent = {
        let (reached, release) = (Arc::clone(&reached_gate), Arc::clone(&release_gate));
        dbos.register_workflow("parent", move |target_id: String| {
            let child = child.clone();
            let (reached, release) = (Arc::clone(&reached), Arc::clone(&release));
            async move {
                dbos::set_event::<_, dbos::EngineOnly>("progress", &1_u32).await?;
                let doubled = child.start(21).await?.result().await?;
                dbos::cancel_workflow::<dbos::EngineOnly>(&target_id).await?;
                reached.notify_one();
                release.notified().await;
                Ok::<u32, Error>(doubled)
            }
        })
        .unwrap()
    };
    dbos.launch().await.expect("launch failed");

    // The target sits on a queue nothing polls, so it is there to be cancelled.
    let target_id = "step-names-target";
    target
        .start_with(
            (),
            StartOptions {
                workflow_id: Some(target_id),
                queue: Some(QueueRequest::new("nothing-polls-this")),
                ..StartOptions::default()
            },
        )
        .await
        .expect("enqueue failed");

    let parent_id = "step-names-parent";
    let running = {
        let parent = parent.clone();
        dbos::__rt::spawn(async move {
            parent
                .run_with(
                    target_id.to_owned(),
                    dbos::RunOptions {
                        workflow_id: Some(parent_id),
                        ..Default::default()
                    },
                )
                .await
        })
    };
    dbos::__rt::timeout(DEADLINE, reached_gate.notified())
        .await
        .expect("the workflow never reached its gate");
    dbos.shutdown().await;
    let err = running.await.expect("the task panicked").unwrap_err();
    assert!(matches!(err, Error::Interrupted { .. }), "{err}");

    // Write 0.5's names over whatever this build recorded.
    let mut admin = db.admin_connection().await;
    for (step, name) in [
        (0, "DBOS.setEvent"),
        (2, "DBOS.getResult"),
        (3, "DBOS.cancelWorkflow"),
    ] {
        let updated = sqlx::query(
            "UPDATE dbos.operation_outputs SET function_name = $3 \
             WHERE workflow_uuid = $1 AND function_id = $2",
        )
        .bind(parent_id)
        .bind(step)
        .bind(name)
        .execute(&mut admin)
        .await
        .expect("rewrite failed");
        assert_eq!(updated.rows_affected(), 1, "no step {step} to rewrite");
    }

    let reader = reader(&db).await;
    let recorded = |steps: Vec<dbos::sysdb::types::StepRecord>| {
        steps
            .into_iter()
            .map(|s| (s.step_id, s.step_name))
            .collect::<Vec<_>>()
    };
    let history = recorded(
        reader
            .list_workflow_steps(parent_id, false, None, None, None)
            .await
            .expect("read failed"),
    );
    let expected = [
        (0, "DBOS.setEvent".to_owned()),
        (1, "child".to_owned()),
        (2, "DBOS.getResult".to_owned()),
        (3, "DBOS.cancelWorkflow".to_owned()),
    ];
    assert_eq!(history, expected, "the history is 0.5's");

    dbos.launch().await.expect("relaunch failed");
    dbos::__rt::timeout(DEADLINE, reached_gate.notified())
        .await
        .expect("the recovered workflow never reached its gate again");
    release_gate.notify_one();

    let row = await_status(&reader, parent_id, WorkflowState::Success).await;
    assert_eq!(row.output.as_deref(), Some("42"));
    assert_eq!(child_runs.load(Ordering::SeqCst), 1, "the child ran once");
    let replayed = recorded(
        reader
            .list_workflow_steps(parent_id, false, None, None, None)
            .await
            .expect("read failed"),
    );
    assert_eq!(replayed, expected, "the replay recorded nothing new");

    dbos.shutdown().await;
}

/// A row whose registration is gone is skipped, and does not strand the workflows behind it.
///
/// The first instance registers two workflows and abandons both. The second registers only one —
/// the other's code was "removed" — and its launch must recover the one it knows and leave the
/// other PENDING, rather than failing the sweep.
#[dbos_test_support::test]
async fn an_unregistered_workflow_is_skipped_and_the_rest_recover() {
    let gate = Arc::new(tokio::sync::Notify::new());
    let entered = Arc::new(tokio::sync::Notify::new());

    let db = test_database().await;
    let first = DBOS::new(config("skip-app", &db));
    let blocked = |entered: &Arc<tokio::sync::Notify>, gate: &Arc<tokio::sync::Notify>| {
        let (entered, gate) = (Arc::clone(entered), Arc::clone(gate));
        move |()| {
            let (entered, gate) = (Arc::clone(&entered), Arc::clone(&gate));
            async move {
                entered.notify_one();
                gate.notified().await;
                Ok::<_, dbos::Error>(())
            }
        }
    };
    // `ghost` is started first, so a sweep in creation order meets the skip before the recovery.
    let ghost = first
        .register_workflow("ghost", blocked(&entered, &gate))
        .unwrap();
    let keeper = first
        .register_workflow("keeper", blocked(&entered, &gate))
        .unwrap();
    first.launch().await.expect("launch failed");

    // Started one at a time, each acknowledged before the next. `Notify` keeps one permit, so
    // two workflows notifying before this waits — which a multi-threaded runtime allows — would
    // read as one, and the second wait would time out. Not awaited further: both block at the
    // gate until shutdown interrupts them.
    drop(dbos::__rt::spawn(async move { ghost.run(()).await }));
    dbos::__rt::timeout(DEADLINE, entered.notified())
        .await
        .expect("ghost never started");
    drop(dbos::__rt::spawn(async move { keeper.run(()).await }));
    dbos::__rt::timeout(DEADLINE, entered.notified())
        .await
        .expect("keeper never started");
    first.shutdown().await;

    // A new instance on the same database, with `ghost`'s code "removed".
    let second = DBOS::new(config("skip-app", &db));
    second
        .register_workflow("keeper", |()| async { Ok::<_, dbos::Error>(()) })
        .unwrap();
    second.launch().await.expect("relaunch failed");

    let reader = reader(&db).await;
    let rows = reader
        .list_workflows(&Default::default(), None)
        .await
        .expect("read failed");
    let id_of = |name: &str| {
        rows.iter()
            .find(|r| r.name.as_deref() == Some(name))
            .unwrap_or_else(|| panic!("no row for {name}"))
            .workflow_id
            .clone()
    };

    await_status(&reader, &id_of("keeper"), WorkflowState::Success).await;
    let ghost_row = reader
        .get_workflow(&id_of("ghost"))
        .await
        .expect("read failed")
        .expect("the ghost row exists");
    assert_eq!(
        ghost_row.status,
        WorkflowState::Pending,
        "skipped, not failed: it waits for a launch that knows its code"
    );

    second.shutdown().await;
}

/// **Recovery goes through the queue, and the row proves it.**
///
/// A workflow cut down mid-flight comes back on [`INTERNAL_QUEUE`] rather than being executed by
/// the process that found it. That is what makes a repeat sweep harmless, lets any executor on
/// the version pick the work up, and turns "how many at once" into the queue's question.
#[dbos_test_support::test]
async fn a_recovered_workflow_comes_back_through_the_internal_queue() {
    let db = test_database().await;
    let reader = reader(&db).await;

    let entered = Arc::new(AtomicU32::new(0));
    // The body signals its own entry: the row turns PENDING when the workflow is started, well
    // before the task that runs it is scheduled, so the row is no evidence that the body ran.
    let reached_gate = Arc::new(tokio::sync::Notify::new());
    let build = |db: &TestDatabase| {
        let dbos = DBOS::new(config("recovery-reenqueue-app", db));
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

    let id = "cut-down-mid-flight";
    let (first, workflow) = build(&db);
    first.launch().await.expect("launch failed");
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
    await_status(&reader, id, WorkflowState::Pending).await;
    // Aborts the task without writing anything durable, so the row stays PENDING.
    first.shutdown().await;
    assert_eq!(entered.load(Ordering::SeqCst), 1);

    // The relaunch re-enqueues rather than running it here; the dequeue loop then picks it up.
    let (second, _workflow) = build(&db);
    second.launch().await.expect("relaunch failed");

    dbos::__rt::timeout(DEADLINE, reached_gate.notified())
        .await
        .expect("the workflow did not run again after being recovered");
    assert_eq!(entered.load(Ordering::SeqCst), 2);
    let row = await_status(&reader, id, WorkflowState::Pending).await;
    assert_eq!(
        row.queue_name.as_deref(),
        Some(INTERNAL_QUEUE),
        "recovery ran the workflow in place instead of returning it to a queue"
    );

    second.shutdown().await;
}

/// An execution that loses a step-checkpoint race returns the winner's outcome, not an error.
///
/// Recovery hands a workflow to a second execution while the first is still running — the first
/// was presumed dead, and was not. Both run the same step; the second records it and finishes the
/// workflow; the first then finishes its step and finds the position already taken. Its caller
/// must get the workflow's recorded outcome, which is the second execution's, rather than a
/// system-database error for a workflow that succeeded.
#[dbos_test_support::test]
async fn the_loser_of_a_step_checkpoint_race_returns_the_winners_outcome() {
    let entered = Arc::new(AtomicU32::new(0));
    let reached_gate = Arc::new(tokio::sync::Notify::new());
    let release_gate = Arc::new(tokio::sync::Notify::new());

    let db = test_database().await;
    let build = |db: &TestDatabase| {
        let dbos = DBOS::new(config("step-race-app", db));
        let (entered, reached, release) = (
            Arc::clone(&entered),
            Arc::clone(&reached_gate),
            Arc::clone(&release_gate),
        );
        let workflow = dbos
            .register_workflow("racy", move |()| {
                let (entered, reached, release) = (
                    Arc::clone(&entered),
                    Arc::clone(&reached),
                    Arc::clone(&release),
                );
                async move {
                    let output = dbos::step("work", || {
                        let (entered, reached, release) = (
                            Arc::clone(&entered),
                            Arc::clone(&reached),
                            Arc::clone(&release),
                        );
                        async move {
                            // The first execution holds its step open until the second has
                            // recorded the same one; every later execution completes at once.
                            if entered.fetch_add(1, Ordering::SeqCst) == 0 {
                                reached.notify_one();
                                release.notified().await;
                                Ok("first".to_owned())
                            } else {
                                Ok("second".to_owned())
                            }
                        }
                    })
                    .await?;
                    Ok::<_, dbos::Error>(output)
                }
            })
            .unwrap();
        (dbos, workflow)
    };
    let reader = reader(&db).await;
    let id = "step-race";

    let (first, workflow) = build(&db);
    first.launch().await.expect("launch failed");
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
    dbos::__rt::timeout(DEADLINE, reached_gate.notified())
        .await
        .expect("the first execution never entered its step");

    // Same executor id, so this launch recovers the workflow the first instance is still running.
    let (second, _workflow) = build(&db);
    second.launch().await.expect("second launch failed");
    let row = await_status(&reader, id, WorkflowState::Success).await;
    assert_eq!(row.output.as_deref(), Some("\"second\""));

    release_gate.notify_one();
    let result = dbos::__rt::timeout(DEADLINE, handle.result())
        .await
        .expect("the losing execution never returned");
    assert_eq!(
        result.expect("the losing execution's caller got an error"),
        "second",
        "the caller adopts the recorded outcome, not what its own execution computed"
    );
    assert_eq!(
        entered.load(Ordering::SeqCst),
        2,
        "both executions ran the step"
    );

    let row = reader
        .get_workflow(id)
        .await
        .expect("read failed")
        .expect("the row exists");
    assert_eq!(row.status, WorkflowState::Success);
    assert_eq!(
        row.output.as_deref(),
        Some("\"second\""),
        "the loser wrote nothing"
    );

    second.shutdown().await;
    first.shutdown().await;
}

/// A dequeued execution that loses a step race gives up its queue slot before it waits.
///
/// The queue allows one workflow per process. The first instance dequeues the racing workflow and
/// holds its step open; a second instance with the same executor id recovers it, dequeues it in
/// turn, records the step, and holds the workflow open afterwards. When the first instance's step
/// loses, that execution waits for the second's outcome — and the next workflow on the queue must
/// still run on the first instance meanwhile, which it can only do if the waiting execution has
/// let its slot go.
#[dbos_test_support::test]
async fn a_superseded_execution_releases_its_queue_slot_while_it_waits() {
    const QUEUE: &str = "race-queue";

    let entered = Arc::new(AtomicU32::new(0));
    let reached_step = Arc::new(tokio::sync::Notify::new());
    let release_step = Arc::new(tokio::sync::Notify::new());
    let winner_holding = Arc::new(tokio::sync::Notify::new());
    let release_winner = Arc::new(tokio::sync::Notify::new());

    let db = test_database().await;
    let build = async |db: &TestDatabase| {
        let dbos = DBOS::new(config("superseded-slot-app", db));
        let gates = (
            Arc::clone(&entered),
            Arc::clone(&reached_step),
            Arc::clone(&release_step),
            Arc::clone(&winner_holding),
            Arc::clone(&release_winner),
        );
        let racy = dbos
            .register_workflow("racy", move |()| {
                let (entered, reached, release, holding, hold) = (
                    Arc::clone(&gates.0),
                    Arc::clone(&gates.1),
                    Arc::clone(&gates.2),
                    Arc::clone(&gates.3),
                    Arc::clone(&gates.4),
                );
                async move {
                    let output = dbos::step("work", || {
                        let (entered, reached, release) = (
                            Arc::clone(&entered),
                            Arc::clone(&reached),
                            Arc::clone(&release),
                        );
                        async move {
                            if entered.fetch_add(1, Ordering::SeqCst) == 0 {
                                reached.notify_one();
                                release.notified().await;
                                Ok("first".to_owned())
                            } else {
                                Ok("second".to_owned())
                            }
                        }
                    })
                    .await?;
                    // Only the execution that recorded the step gets here.
                    holding.notify_one();
                    hold.notified().await;
                    Ok::<_, dbos::Error>(output)
                }
            })
            .unwrap();
        let next = dbos
            .register_workflow("next", async |()| Ok::<_, dbos::Error>(()))
            .unwrap();
        dbos.launch().await.expect("launch failed");
        dbos.register_queue(
            QUEUE,
            QueueOptions {
                worker_concurrency: Some(1),
                polling_interval: Duration::from_millis(100),
                ..QueueOptions::default()
            },
            QueueConflict::UpdateIfLatestVersion,
        )
        .await
        .expect("queue registration failed");
        (dbos, racy, next)
    };
    let enqueue = |id| StartOptions {
        workflow_id: Some(id),
        queue: Some(QueueRequest::new(QUEUE)),
        ..StartOptions::default()
    };
    let reader = reader(&db).await;

    let (first, racy, next) = build(&db).await;
    racy.start_with((), enqueue("racy-1"))
        .await
        .expect("enqueue failed");
    dbos::__rt::timeout(DEADLINE, reached_step.notified())
        .await
        .expect("the first instance never ran the step");

    // Same executor id, so this launch returns the running workflow to its queue, and the second
    // instance — the one with a free slot — dequeues it.
    let (second, _racy, _next) = build(&db).await;
    dbos::__rt::timeout(DEADLINE, winner_holding.notified())
        .await
        .expect("the second instance never recorded the step");

    release_step.notify_one();
    next.start_with((), enqueue("next-1"))
        .await
        .expect("enqueue failed");
    // The second instance's one slot is held by the winner, so only the first can run this.
    dbos::__rt::timeout(
        Duration::from_secs(20),
        await_status(&reader, "next-1", WorkflowState::Success),
    )
    .await
    .expect("the next workflow never ran: the superseded execution kept its slot");
    let racy_row = reader
        .get_workflow("racy-1")
        .await
        .expect("read failed")
        .expect("the row exists");
    assert_eq!(
        racy_row.status,
        WorkflowState::Pending,
        "the winner is still holding the racing workflow open"
    );

    release_winner.notify_one();
    let row = await_status(&reader, "racy-1", WorkflowState::Success).await;
    assert_eq!(row.output.as_deref(), Some("\"second\""));
    assert_eq!(
        entered.load(Ordering::SeqCst),
        2,
        "both executions ran the step"
    );

    second.shutdown().await;
    first.shutdown().await;
}

/// **A workflow whose result its encoding refuses is finished, not abandoned**, so a relaunch has
/// nothing of it to recover: the row is ERROR, and the body, which ran to its end once, does not
/// run again.
///
/// A second workflow is abandoned at the shutdown for the relaunch to recover, so the test knows
/// the relaunch's recovery has run before it looks.
#[dbos_test_support::test]
async fn a_workflow_whose_result_cannot_be_encoded_is_not_recovered() {
    let runs = Arc::new(AtomicU32::new(0));
    let witness_runs = Arc::new(AtomicU32::new(0));
    let entered = Arc::new(tokio::sync::Notify::new());

    let db = test_database().await;
    let dbos = DBOS::new(config("unencodable-app", &db));
    let unencodable = dbos
        .register_workflow("tuple_keys", {
            let runs = Arc::clone(&runs);
            move |()| {
                runs.fetch_add(1, Ordering::SeqCst);
                // `serde_json` has no spelling for a non-string map key.
                async {
                    Ok::<_, dbos::Error>(
                        [((1u8, 2u8), 3u8)]
                            .into_iter()
                            .collect::<std::collections::BTreeMap<_, _>>(),
                    )
                }
            }
        })
        .unwrap();
    // Blocks on its first run, so the shutdown abandons it; returns on its recovery.
    let witness = dbos
        .register_workflow("witness", {
            let (runs, entered) = (Arc::clone(&witness_runs), Arc::clone(&entered));
            move |()| {
                let first = runs.fetch_add(1, Ordering::SeqCst) == 0;
                let entered = Arc::clone(&entered);
                async move {
                    if first {
                        entered.notify_one();
                        std::future::pending::<()>().await;
                    }
                    Ok::<_, dbos::Error>(())
                }
            }
        })
        .unwrap();
    dbos.launch().await.expect("launch failed");

    let handle = unencodable.start(()).await.expect("start failed");
    let workflow_id = handle.workflow_id().to_owned();
    let error = dbos::__rt::timeout(DEADLINE, handle.result())
        .await
        .expect("the workflow finishes")
        .unwrap_err();
    assert!(
        matches!(&error, Error::Serialization { what, .. } if what == "result"),
        "{error:?}"
    );

    let abandoned = witness.start(()).await.expect("start failed");
    let witness_id = abandoned.workflow_id().to_owned();
    dbos::__rt::timeout(DEADLINE, entered.notified())
        .await
        .expect("the witness never started");
    dbos.shutdown().await;

    let reader = reader(&db).await;
    let row = reader
        .get_workflow(&workflow_id)
        .await
        .expect("read failed")
        .expect("the row exists");
    assert_eq!(row.status, WorkflowState::Error, "finished, not abandoned");
    let attempts = row.recovery_attempts;

    dbos.launch().await.expect("relaunch failed");
    await_status(&reader, &witness_id, WorkflowState::Success).await;

    let row = reader
        .get_workflow(&workflow_id)
        .await
        .expect("read failed")
        .expect("the row exists");
    assert_eq!(row.status, WorkflowState::Error);
    assert_eq!(
        row.recovery_attempts, attempts,
        "the relaunch never claimed it"
    );
    assert_eq!(runs.load(Ordering::SeqCst), 1, "the body ran again");

    dbos.shutdown().await;
}

/// **A step whose result its encoding refuses is not run again by recovery.** The refusal is the
/// step's recorded error, so a workflow that handles it and carries on, and is then abandoned and
/// recovered, replays the step from its row rather than repeating its side effects.
#[dbos_test_support::test]
async fn a_step_whose_result_cannot_be_encoded_is_not_run_again_on_recovery() {
    let runs = Arc::new(AtomicU32::new(0));
    let reached_gate = Arc::new(tokio::sync::Notify::new());
    let release_gate = Arc::new(tokio::sync::Notify::new());

    let db = test_database().await;
    let dbos = DBOS::new(config("unencodable-step-app", &db));
    let handles_it = {
        let runs = Arc::clone(&runs);
        let (reached, release) = (Arc::clone(&reached_gate), Arc::clone(&release_gate));
        dbos.register_workflow("handles_it", move |()| {
            let runs = Arc::clone(&runs);
            let (reached, release) = (Arc::clone(&reached), Arc::clone(&release));
            async move {
                let refused = dbos::step("tuple_keys", || {
                    let runs = Arc::clone(&runs);
                    async move {
                        runs.fetch_add(1, Ordering::SeqCst);
                        // `serde_json` has no spelling for a non-string map key.
                        Ok::<_, dbos::Error>(
                            [((1u8, 2u8), 3u8)]
                                .into_iter()
                                .collect::<std::collections::BTreeMap<_, _>>(),
                        )
                    }
                })
                .await;
                // Handled: the workflow carries on to its gate whatever the step said.
                let handled = match refused {
                    Err(Error::Serialization { what, .. }) => what.into_owned(),
                    other => format!("not refused: {other:?}"),
                };
                reached.notify_one();
                release.notified().await;
                Ok::<_, dbos::Error>(handled)
            }
        })
        .unwrap()
    };
    dbos.launch().await.expect("launch failed");

    // Run to the gate, then abandon: shutdown aborts the task and the row stays PENDING.
    let running = dbos::__rt::spawn(async move { handles_it.run(()).await });
    dbos::__rt::timeout(DEADLINE, reached_gate.notified())
        .await
        .expect("the workflow never reached its gate");
    dbos.shutdown().await;
    let err = running.await.expect("the task panicked").unwrap_err();
    assert!(matches!(err, Error::Interrupted { .. }), "{err}");

    let reader = reader(&db).await;
    let rows = reader
        .list_workflows(&Default::default(), None)
        .await
        .expect("read failed");
    let [row] = &rows[..] else {
        panic!("expected exactly one workflow, got {}", rows.len())
    };
    assert_eq!(row.status, WorkflowState::Pending, "abandoned, not failed");
    let workflow_id = row.workflow_id.clone();
    let steps = reader
        .list_workflow_steps(&workflow_id, true, None, None, None)
        .await
        .expect("read failed");
    let [step] = &steps[..] else {
        panic!("expected exactly one step, got {}", steps.len())
    };
    assert_eq!(step.step_id, 0, "the refused step is checkpointed");

    dbos.launch().await.expect("relaunch failed");
    dbos::__rt::timeout(DEADLINE, reached_gate.notified())
        .await
        .expect("the recovered workflow never reached its gate again");
    release_gate.notify_one();

    let row = await_status(&reader, &workflow_id, WorkflowState::Success).await;
    assert_eq!(row.output.as_deref(), Some("\"step result\""));
    assert_eq!(runs.load(Ordering::SeqCst), 1, "the step ran again");

    dbos.shutdown().await;
}

/// Marks a workflow `PENDING` on `executor_id`, as an executor that died running it leaves it.
async fn mark_pending(db: &TestDatabase, workflow_id: &str, executor_id: &str) {
    let updated = sqlx::query(
        "UPDATE dbos.workflow_status SET status = 'PENDING', executor_id = $2 \
         WHERE workflow_uuid = $1",
    )
    .bind(workflow_id)
    .bind(executor_id)
    .execute(&mut db.admin_connection().await)
    .await
    .expect("update failed");
    assert_eq!(updated.rows_affected(), 1, "no workflow {workflow_id}");
}

/// **A workflow is recovered as often as its registration allows, and then parked without running.**
/// One registered with no limit is never parked, and one that says nothing keeps the default.
#[dbos_test_support::test]
async fn a_workflow_is_recovered_as_often_as_its_registration_allows() {
    let db = test_database().await;
    let reader = reader(&db).await;
    let dbos = DBOS::new(config("recovery-limit-app", &db));
    let default = WorkflowOptions::default();
    let limited = |max_recovery_attempts| WorkflowOptions {
        max_recovery_attempts,
        ..WorkflowOptions::default()
    };

    let mut workflows = Vec::new();
    // Each with the recoveries to make, how many of them run it, and the count it starts from.
    for (name, options, recoveries, allowed, already) in [
        ("twice", limited(Some(2)), 3, 2, 0),
        ("never", limited(Some(0)), 1, 0, 0),
        ("unlimited", limited(None), 3, 3, 1_000),
        ("default", default, 3, 3, 0),
        ("default-spent", default, 1, 0, 100),
    ] {
        let runs = Arc::new(AtomicU32::new(0));
        let workflow = dbos
            .register_workflow_with(name, options, {
                let runs = Arc::clone(&runs);
                move |()| {
                    let runs = Arc::clone(&runs);
                    async move {
                        runs.fetch_add(1, Ordering::SeqCst);
                        Ok::<_, Error>(())
                    }
                }
            })
            .unwrap();
        workflows.push((name, workflow, runs, recoveries, allowed, already));
    }
    dbos.launch().await.expect("launch failed");

    for (name, workflow, runs, recoveries, allowed, already) in &workflows {
        let handle = workflow
            .start_with(
                (),
                StartOptions {
                    workflow_id: Some(name),
                    ..StartOptions::default()
                },
            )
            .await
            .expect("start failed");
        handle.result().await.expect("the workflow failed");
        sqlx::query(
            "UPDATE dbos.workflow_status SET recovery_attempts = recovery_attempts + $2 \
             WHERE workflow_uuid = $1",
        )
        .bind(name)
        .bind(i64::from(*already))
        .execute(&mut db.admin_connection().await)
        .await
        .expect("update failed");

        for recovery in 1..=*recoveries {
            mark_pending(&db, name, "dead-executor").await;
            let recovered = dbos
                .recover_workflows(&["dead-executor"])
                .await
                .expect("recovery failed");
            assert_eq!(recovered, [*name]);
            let expected = if recovery <= *allowed {
                WorkflowState::Success
            } else {
                WorkflowState::MaxRecoveryAttemptsExceeded
            };
            await_status(&reader, name, expected).await;
            assert_eq!(
                runs.load(Ordering::SeqCst),
                1 + recovery.min(*allowed),
                "{name} after recovery {recovery}"
            );
        }
    }

    // Awaiting a parked workflow says which attempt it was parked on.
    let parked = dbos
        .retrieve_workflow::<(), EngineOnly>("twice")
        .expect("retrieve failed")
        .result()
        .await
        .unwrap_err();
    assert!(
        matches!(
            &parked,
            Error::MaxRecoveryAttemptsExceeded { workflow_id, recovery_attempts: 4 }
                if workflow_id == "twice"
        ),
        "{parked:?}"
    );
    assert_eq!(
        parked.to_string(),
        "the workflow twice was parked on attempt 4, past its recovery limit"
    );

    // Resuming a parked workflow clears its count, so it has its recoveries again.
    dbos.resume::<(), EngineOnly>("twice")
        .await
        .expect("resume failed");
    let resumed = await_status(&reader, "twice", WorkflowState::Success).await;
    assert_eq!(resumed.recovery_attempts, 1);

    dbos.shutdown().await;
}

/// The limit is the one the executor that picks a workflow up registered, not the one it was
/// started under, so a raised limit applies to a workflow already started.
#[dbos_test_support::test]
async fn a_raised_recovery_limit_applies_to_a_workflow_already_started() {
    let db = test_database().await;
    let reader = reader(&db).await;
    let runs = Arc::new(AtomicU32::new(0));
    let register = |max_recovery_attempts| {
        let dbos = DBOS::new(config("raised-limit-app", &db));
        let runs = Arc::clone(&runs);
        let workflow = dbos
            .register_workflow_with(
                "raised",
                WorkflowOptions {
                    max_recovery_attempts,
                    ..WorkflowOptions::default()
                },
                move |()| {
                    let runs = Arc::clone(&runs);
                    async move {
                        runs.fetch_add(1, Ordering::SeqCst);
                        Ok::<_, Error>(())
                    }
                },
            )
            .unwrap();
        (dbos, workflow)
    };

    let (before, workflow) = register(Some(0));
    before.launch().await.expect("launch failed");
    let id = "raised-limit";
    workflow
        .start_with(
            (),
            StartOptions {
                workflow_id: Some(id),
                ..StartOptions::default()
            },
        )
        .await
        .expect("start failed")
        .result()
        .await
        .expect("the workflow failed");
    before.shutdown().await;

    let (after, _) = register(Some(1));
    after.launch().await.expect("launch failed");
    for (status, ran) in [
        (WorkflowState::Success, 2),
        (WorkflowState::MaxRecoveryAttemptsExceeded, 2),
    ] {
        mark_pending(&db, id, "dead-executor").await;
        let recovered = after
            .recover_workflows(&["dead-executor"])
            .await
            .expect("recovery failed");
        assert_eq!(recovered, [id]);
        await_status(&reader, id, status).await;
        assert_eq!(runs.load(Ordering::SeqCst), ran);
    }

    after.shutdown().await;
}

/// `recover_workflows` re-enqueues the named executors' `PENDING` workflows and returns their ids,
/// and is refused inside a workflow or a step.
#[dbos_test_support::test]
async fn recover_workflows_re_enqueues_the_named_executors_workflows() {
    let db = test_database().await;
    let reader = reader(&db).await;
    let runs = Arc::new(AtomicU32::new(0));
    let dbos = DBOS::new(config("recover-workflows-app", &db));
    let target = {
        let runs = Arc::clone(&runs);
        dbos.register_workflow("target", move |x: u32| {
            let runs = Arc::clone(&runs);
            async move {
                runs.fetch_add(1, Ordering::SeqCst);
                Ok::<u32, Error>(x)
            }
        })
        .unwrap()
    };
    let recovering = {
        let dbos = dbos.clone();
        dbos.clone()
            .register_workflow("recovering", move |ids: Vec<String>| {
                let dbos = dbos.clone();
                async move {
                    let ids: Vec<&str> = ids.iter().map(String::as_str).collect();
                    Ok::<usize, Error>(dbos.recover_workflows(&ids).await?.len())
                }
            })
            .unwrap()
    };
    let with_recovering_step = {
        let dbos = dbos.clone();
        dbos.clone()
            .register_workflow("with-recovering-step", move |ids: Vec<String>| {
                let dbos = dbos.clone();
                async move {
                    dbos::step("recovering", || {
                        let (dbos, ids) = (dbos.clone(), ids.clone());
                        async move {
                            let ids: Vec<&str> = ids.iter().map(String::as_str).collect();
                            Ok::<usize, Error>(dbos.recover_workflows(&ids).await?.len())
                        }
                    })
                    .await
                }
            })
            .unwrap()
    };
    dbos.launch().await.expect("launch failed");
    let live = dbos.executor_id().unwrap();

    let id = "recover-workflows-target";
    let handle = target
        .start_with(
            5,
            StartOptions {
                workflow_id: Some(id),
                ..StartOptions::default()
            },
        )
        .await
        .expect("start failed");
    assert_eq!(handle.result().await.expect("the workflow failed"), 5);
    mark_pending(&db, id, "dead-executor").await;

    // Only the named executors' workflows are recovered.
    let none = dbos
        .recover_workflows(&["other-executor"])
        .await
        .expect("recovery failed");
    assert!(none.is_empty(), "recovered another executor's workflow");
    let recovered = dbos
        .recover_workflows(&["dead-executor"])
        .await
        .expect("recovery failed");
    assert_eq!(recovered, [id]);
    let handle = dbos
        .retrieve_workflow::<u32, EngineOnly>(id)
        .expect("retrieve failed");
    let output = dbos::__rt::timeout(DEADLINE, handle.result())
        .await
        .expect("the recovered workflow never finished")
        .expect("the recovered workflow failed");
    assert_eq!(output, 5);
    assert_eq!(runs.load(Ordering::SeqCst), 2);
    let row = reader.get_workflow(id).await.unwrap().unwrap();
    assert_eq!(row.executor_id.as_deref(), Some(live.as_str()));
    assert_eq!(row.recovery_attempts, 2);

    // A workflow a live executor holds is not recovered for the dead one.
    mark_pending(&db, id, &live).await;
    let none = dbos
        .recover_workflows(&["dead-executor"])
        .await
        .expect("recovery failed");
    assert!(none.is_empty(), "recovered a live executor's workflow");

    // Refused from a workflow and from a step, and nothing is re-enqueued.
    mark_pending(&db, id, "dead-executor").await;
    let err = recovering
        .run(vec!["dead-executor".to_owned()])
        .await
        .unwrap_err();
    assert!(matches!(err, Error::InsideWorkflow { .. }), "{err}");
    let err = with_recovering_step
        .run(vec!["dead-executor".to_owned()])
        .await
        .unwrap_err();
    assert!(
        err.to_string()
            .contains("cannot recover workflows from within a workflow"),
        "{err}"
    );
    let row = reader.get_workflow(id).await.unwrap().unwrap();
    assert_eq!(row.status, WorkflowState::Pending);
    assert_eq!(row.executor_id.as_deref(), Some("dead-executor"));
    assert_eq!(runs.load(Ordering::SeqCst), 2);

    dbos.shutdown().await;
}

/// `recover_workflows` reaches a workflow of another application version and frees its queue's
/// slot; the workflow stays on its own version, which only an executor running it dequeues.
#[dbos_test_support::test]
async fn recover_workflows_reaches_every_application_version() {
    const QUEUE: &str = "recover-any-version";

    let db = test_database().await;
    let reader = reader(&db).await;
    let launch = async |version: &str| {
        let dbos = DBOS::new(Config {
            app_version: Some(version.to_owned()),
            ..config("recover-any-version-app", &db)
        });
        let target = dbos
            .register_workflow("target", async |x: String| Ok::<String, Error>(x))
            .unwrap();
        dbos.launch().await.expect("launch failed");
        dbos.register_queue(
            QUEUE,
            QueueOptions {
                concurrency: Some(1),
                polling_interval: Duration::from_millis(100),
                ..QueueOptions::default()
            },
            QueueConflict::AlwaysUpdate,
        )
        .await
        .expect("queue registration failed");
        (dbos, target)
    };
    let enqueue = |id| StartOptions {
        workflow_id: id,
        queue: Some(QueueRequest::new(QUEUE)),
        ..StartOptions::default()
    };
    let pending_on_queue = async || -> i64 {
        sqlx::query_scalar(
            "SELECT count(*) FROM dbos.workflow_status \
             WHERE queue_name = $1 AND status = 'PENDING'",
        )
        .bind(QUEUE)
        .fetch_one(&mut db.admin_connection().await)
        .await
        .expect("count failed")
    };

    let id = "recover-any-version-v1";
    let (v1, target) = launch("v1").await;
    let handle = target
        .start_with("v1".to_owned(), enqueue(Some(id)))
        .await
        .expect("enqueue failed");
    let output = dbos::__rt::timeout(DEADLINE, handle.result())
        .await
        .expect("the v1 workflow never finished")
        .expect("the v1 workflow failed");
    assert_eq!(output, "v1");
    v1.shutdown().await;
    mark_pending(&db, id, "dead-executor").await;

    // A v2 process recovers the dead executor's v1 workflow, freeing the queue's only slot.
    let (v2, target) = launch("v2").await;
    assert_eq!(pending_on_queue().await, 1);
    let recovered = v2
        .recover_workflows(&["dead-executor"])
        .await
        .expect("recovery failed");
    assert_eq!(recovered, [id]);
    assert_eq!(pending_on_queue().await, 0);

    // v2 runs its own workflow on that queue, and leaves the v1 workflow where it is.
    let handle = target
        .start_with("v2".to_owned(), enqueue(None))
        .await
        .expect("enqueue failed");
    let output = dbos::__rt::timeout(DEADLINE, handle.result())
        .await
        .expect("the v2 workflow never ran: the v1 workflow kept the queue's slot")
        .expect("the v2 workflow failed");
    assert_eq!(output, "v2");
    let row = reader.get_workflow(id).await.unwrap().unwrap();
    assert_eq!(row.status, WorkflowState::Enqueued);
    assert_eq!(row.app_version.as_deref(), Some("v1"));
    v2.shutdown().await;

    // A v1 process runs it.
    let (v1, _target) = launch("v1").await;
    let output = dbos::__rt::timeout(
        DEADLINE,
        v1.retrieve_workflow::<String, EngineOnly>(id)
            .unwrap()
            .result(),
    )
    .await
    .expect("the recovered v1 workflow never ran")
    .expect("the recovered v1 workflow failed");
    assert_eq!(output, "v1");
    v1.shutdown().await;
}

/// When the re-enqueue fails, `recover_workflows` returns the statement's error rather than an
/// empty list, and the workflow is still `PENDING` on the dead executor.
#[dbos_test_support::test]
async fn recover_workflows_fails_with_the_statements_error() {
    // A database of its own, never pooled: the test adds a constraint and leaves it there.
    let db = raw_database().await;
    let dbos = DBOS::new(Config {
        migrate: true,
        ..config("recover-workflows-error-app", &db)
    });
    let target = dbos
        .register_workflow("target", async |x: u32| Ok::<u32, Error>(x))
        .unwrap();
    dbos.launch().await.expect("launch failed");

    let id = "recover-workflows-error";
    let handle = target
        .start_with(
            5,
            StartOptions {
                workflow_id: Some(id),
                ..StartOptions::default()
            },
        )
        .await
        .expect("start failed");
    assert_eq!(handle.result().await.expect("the workflow failed"), 5);
    mark_pending(&db, id, "dead-executor").await;

    // The statement moves the row to `ENQUEUED`, which this refuses. A constraint rather than a
    // renamed column: CockroachDB v25.2 and v25.4 refuse to rename a column that `send_message`
    // depends on.
    let mut admin = db.admin_connection().await;
    sqlx::query(
        "ALTER TABLE dbos.workflow_status \
         ADD CONSTRAINT refuse_enqueued CHECK (status <> 'ENQUEUED')",
    )
    .execute(&mut admin)
    .await
    .expect("adding the constraint failed");
    let result = dbos::__rt::timeout(DEADLINE, dbos.recover_workflows(&["dead-executor"]))
        .await
        .expect("recovery never returned");

    let err = result.expect_err("a failed re-enqueue was reported as a recovery");
    assert!(matches!(err, Error::SystemDatabase(_)), "{err}");
    // Nothing the statement writes changed: not the status the constraint refuses, and not the
    // queue it would have put the row on either.
    let (status, executor_id, queue_name): (String, String, Option<String>) = sqlx::query_as(
        "SELECT status, executor_id, queue_name FROM dbos.workflow_status \
         WHERE workflow_uuid = $1",
    )
    .bind(id)
    .fetch_one(&mut admin)
    .await
    .expect("read failed");
    assert_eq!(status, "PENDING");
    assert_eq!(executor_id, "dead-executor");
    assert_eq!(queue_name, None);

    dbos.shutdown().await;
}
