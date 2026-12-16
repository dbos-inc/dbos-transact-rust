//! The management surface, against real databases.
//!
//! `resume` and `fork` put a workflow on a queue and leave it there, so their tests end by waiting
//! on a polling handle — which is the dequeue loop doing the actual work. `cancel`, `delete` and
//! the two listings are reads and writes against the row itself, and are checked against the
//! system database directly.

use std::sync::atomic::{AtomicBool, AtomicU32, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use dbos::sysdb::postgres::{PostgresSystemDatabase, Settings};
use dbos::sysdb::types::{WorkflowFilter, WorkflowState};
use dbos::sysdb::{self, SystemDatabase};
use dbos::{
    Children, Client, ClientConfig, Config, DBOS, EngineOnly, Error, Fork, ForkOptions,
    ListWorkflowStepsOptions, QueueRequest, ResumeOptions, StartOptions,
};

use dbos_test_support::{Backend, GetWorkflow, TestDatabase, test_database};

/// The version an instance in this file launches with: DBOS computes none, so a launch without
/// one fails.
///
/// Derived from the application name, as `events.rs` and `children.rs` do, because a version row
/// is claimed by the first application to register it — so two instances sharing a database and a
/// version, which is what the two-instance tests below set up, would have the second refused with
/// `RegisteredByAnother` before it could get to what it is testing.
fn app_version(app_name: &str) -> String {
    format!("{app_name}-1.0.0")
}

fn config(app_name: &str, db: &TestDatabase) -> Config {
    Config {
        migrate: false,
        app_version: Some(app_version(app_name)),
        ..Config::new(app_name, db.url())
    }
}

async fn reader(db: &TestDatabase) -> PostgresSystemDatabase {
    PostgresSystemDatabase::from_pool(db.pool().await, &Settings::default())
}

/// Where a resume sends a workflow that waits on a queue nothing polls: the internal queue, which
/// every executor does. A plain resume keeps the queue the workflow was on, so a test that parks
/// one on a queue with no runner and then waits for its result has to say so.
fn onto_the_internal_queue() -> ResumeOptions<'static> {
    ResumeOptions {
        queue_name: Some(dbos::sysdb::INTERNAL_QUEUE),
        ..ResumeOptions::default()
    }
}

/// **A resumed workflow is dequeued and run, which is what makes `resume` more than a status
/// change.**
///
/// The workflow starts on a queue nothing polls, so it sits `ENQUEUED` and untouched. Resuming
/// puts it on the internal queue, which this executor does poll — and it runs. A plain resume
/// keeps the queue it was on, so the workflow stays where nothing polls.
#[tokio::test]
async fn resuming_puts_a_workflow_on_a_queue_that_runs_it() {
    let db = test_database().await;
    let dbos = DBOS::new(config("resume-app", &db));
    let ran = Arc::new(AtomicU32::new(0));
    let workflow = dbos
        .register_workflow("resumable", {
            let ran = Arc::clone(&ran);
            move |()| {
                let ran = Arc::clone(&ran);
                async move {
                    ran.fetch_add(1, Ordering::SeqCst);
                    Ok::<u32, Error>(3)
                }
            }
        })
        .unwrap();
    dbos.launch().await.expect("launch failed");

    let id = "stalled";
    workflow
        .start_with(
            (),
            StartOptions {
                workflow_id: Some(id),
                queue: Some(QueueRequest::new("a-queue-with-no-row")),
                ..StartOptions::default()
            },
        )
        .await
        .expect("enqueue failed");
    assert_eq!(
        ran.load(Ordering::SeqCst),
        0,
        "a queue with no row was polled"
    );

    let kept = dbos
        .resume::<u32, EngineOnly>(id)
        .await
        .expect("resume failed");
    assert_eq!(kept.workflow_id(), id, "resuming changed the id");
    let row = reader(&db)
        .await
        .get_workflow(id)
        .await
        .expect("read failed")
        .expect("the row is missing");
    assert_eq!(row.status, WorkflowState::Enqueued);
    assert_eq!(row.queue_name.as_deref(), Some("a-queue-with-no-row"));
    assert_eq!(ran.load(Ordering::SeqCst), 0, "a resume left its queue");

    let handle = dbos
        .resume_with::<u32, EngineOnly>(
            id,
            ResumeOptions {
                queue_name: Some(dbos::sysdb::INTERNAL_QUEUE),
                ..ResumeOptions::default()
            },
        )
        .await
        .expect("resume failed");
    assert_eq!(handle.workflow_id(), id, "resuming changed the id");
    assert_eq!(handle.result().await.expect("the workflow failed"), 3);
    assert_eq!(ran.load(Ordering::SeqCst), 1);

    dbos.shutdown().await;
}

/// Resuming an id with no row says so, rather than silently doing nothing.
#[tokio::test]
async fn resuming_a_workflow_that_does_not_exist_is_an_error() {
    let db = test_database().await;
    let dbos = DBOS::new(config("resume-missing-app", &db));
    dbos.launch().await.expect("launch failed");

    let error = dbos
        .resume::<u32, EngineOnly>("never-existed")
        .await
        .expect_err("a missing workflow was resumed");
    assert!(
        matches!(&error, Error::SystemDatabase(inner) if format!("{inner}").contains("never-existed")),
        "expected a non-existent-workflow refusal, got {error:?}"
    );

    dbos.shutdown().await;
}

/// **A fork is a new workflow that replays what came before the fork point.**
///
/// The source fails on its first attempt and records no steps at all, so there is nothing below
/// the fork point to replay and the body runs from the top. The fork gets its own id, and the
/// source keeps the outcome it had. Where the fork point falls when there *are* steps is
/// [`forking_from_a_chosen_step_replays_the_steps_below_it`].
#[tokio::test]
async fn forking_from_the_beginning_runs_the_workflow_again_under_a_new_id() {
    let db = test_database().await;
    let dbos = DBOS::new(config("fork-app", &db));
    #[derive(Debug, thiserror::Error, serde::Serialize, serde::Deserialize)]
    #[error("the first attempt fails")]
    struct FirstAttempt;

    let attempts = Arc::new(AtomicU32::new(0));
    let workflow = dbos
        .register_workflow("forkable", {
            let attempts = Arc::clone(&attempts);
            move |()| {
                let attempts = Arc::clone(&attempts);
                async move {
                    // Fails the first time, succeeds for the fork.
                    if attempts.fetch_add(1, Ordering::SeqCst) == 0 {
                        Err(FirstAttempt)?;
                    }
                    Ok::<u32, dbos::Error<FirstAttempt>>(8)
                }
            }
        })
        .unwrap();
    dbos.launch().await.expect("launch failed");

    let id = "failed-once";
    let first = workflow
        .run_with(
            (),
            dbos::RunOptions {
                workflow_id: Some(id),
                ..dbos::RunOptions::default()
            },
        )
        .await;
    assert!(first.is_err(), "the first attempt was supposed to fail");

    let forked = dbos
        .fork::<u32, FirstAttempt>(id, 0)
        .await
        .expect("fork failed");
    assert_ne!(forked.workflow_id(), id, "the fork reused the source's id");
    assert_eq!(forked.result().await.expect("the fork failed"), 8);

    // The source keeps its own outcome.
    assert_eq!(
        reader(&db)
            .await
            .get_workflow(id)
            .await
            .expect("read failed")
            .expect("the row is missing")
            .status,
        WorkflowState::Error,
        "forking changed the source's outcome"
    );

    dbos.shutdown().await;
}

/// A fork can be given its own id, and put on a queue of the caller's choosing.
#[tokio::test]
async fn a_fork_takes_the_id_and_queue_it_is_given() {
    let db = test_database().await;
    let dbos = DBOS::new(config("fork-options-app", &db));
    let workflow = dbos
        .register_workflow("placed", |()| async move { Ok::<u32, Error>(1) })
        .unwrap();
    dbos.launch().await.expect("launch failed");
    dbos.register_queue(
        "forks",
        dbos::QueueOptions::default(),
        dbos::QueueConflict::UpdateIfLatestVersion,
    )
    .await
    .expect("registration failed");

    let id = "the-source";
    workflow
        .run_with(
            (),
            dbos::RunOptions {
                workflow_id: Some(id),
                ..dbos::RunOptions::default()
            },
        )
        .await
        .expect("the source failed");

    let forked = dbos
        .fork_with::<u32, EngineOnly>(
            Fork {
                forked_id: Some("the-fork"),
                ..Fork::new(id, 0)
            },
            ForkOptions {
                queue_name: Some("forks"),
                ..ForkOptions::default()
            },
        )
        .await
        .expect("fork failed");
    assert_eq!(forked.workflow_id(), "the-fork");
    assert_eq!(forked.result().await.expect("the fork failed"), 1);

    assert_eq!(
        reader(&db)
            .await
            .get_workflow("the-fork")
            .await
            .expect("read failed")
            .expect("the row is missing")
            .queue_name
            .as_deref(),
        Some("forks"),
        "the fork was not enqueued where it was asked to be"
    );

    dbos.shutdown().await;
}

/// The queue, partition key and priority a workflow's row holds.
async fn queue_columns(db: &TestDatabase, id: &str) -> (Option<String>, Option<String>, i32) {
    let row = reader(db)
        .await
        .get_workflow(id)
        .await
        .expect("read failed")
        .expect("the row is missing");
    (row.queue_name, row.queue_partition_key, row.priority)
}

fn columns(queue: &str, key: &str, priority: i32) -> (Option<String>, Option<String>, i32) {
    (Some(queue.to_owned()), Some(key.to_owned()), priority)
}

/// **Cancel, resume and fork keep the queue, partition key and priority a workflow had**, through
/// an instance and through a client, one workflow at a time and in bulk.
///
/// The workflows sit `DELAYED` on a partitioned queue, so they are cancelled before they run.
/// Every resume variant changes only the partition key it is given, and the columns are read
/// before the results are waited for, so a regression fails here rather than hanging on a
/// partition nothing sweeps.
#[tokio::test]
async fn management_keeps_the_queue_through_an_instance_and_a_client() {
    let db = test_database().await;
    let dbos = DBOS::new(config("keep-queue-app", &db));
    let echo = dbos
        .register_workflow("echo", |x: u32| async move { Ok::<u32, Error>(x) })
        .unwrap();
    dbos.launch().await.expect("launch failed");
    for (name, partitioned) in [("keep-queue", true), ("other-queue", false)] {
        dbos.register_queue(
            name,
            dbos::QueueOptions {
                partition_concurrency: partitioned.then_some(2),
                ..dbos::QueueOptions::default()
            },
            dbos::QueueConflict::UpdateIfLatestVersion,
        )
        .await
        .expect("registration failed");
    }
    let client = Client::connect(ClientConfig {
        app_name: Some("keep-queue-app".to_owned()),
        ..ClientConfig::new(db.url())
    })
    .await
    .expect("connect failed");

    let enqueue = |id: String, value: u32| {
        let echo = echo.clone();
        async move {
            echo.start_with(
                value,
                StartOptions {
                    workflow_id: Some(&id),
                    queue: Some(QueueRequest {
                        partition_key: Some("p0"),
                        priority: Some(3),
                        delay: Some(Duration::from_secs(3600)),
                        ..QueueRequest::new("keep-queue")
                    }),
                    ..StartOptions::default()
                },
            )
            .await
            .expect("enqueue failed");
        }
    };

    // A cancel keeps the queue, and a plain resume puts the workflow back where it was.
    enqueue("kept".to_owned(), 0).await;
    dbos.cancel("kept").await.expect("cancel failed");
    assert_eq!(
        queue_columns(&db, "kept").await,
        columns("keep-queue", "p0", 3)
    );
    let handle = dbos
        .resume::<u32, EngineOnly>("kept")
        .await
        .expect("resume failed");
    assert_eq!(
        queue_columns(&db, "kept").await,
        columns("keep-queue", "p0", 3)
    );
    assert_eq!(handle.result().await.expect("the workflow failed"), 0);

    // Each way of resuming changes only the partition key.
    for variant in 0..4 {
        let key = format!("k{variant}");
        let owned = [format!("v{variant}-a"), format!("v{variant}-b")];
        let ids = [owned[0].as_str(), owned[1].as_str()];
        for (value, id) in ids.iter().enumerate() {
            enqueue((*id).to_owned(), value as u32).await;
        }
        dbos.cancel_all(&ids, Children::Skip)
            .await
            .expect("cancel failed");
        let options = ResumeOptions {
            queue_partition_key: Some(&key),
            ..ResumeOptions::default()
        };
        let mut handles = Vec::new();
        match variant {
            0 => {
                for id in ids {
                    handles.push(
                        dbos.resume_with::<u32, EngineOnly>(id, options)
                            .await
                            .expect("resume failed"),
                    );
                }
            }
            1 => {
                handles = dbos
                    .resume_all::<u32, EngineOnly>(&ids, options)
                    .await
                    .unwrap()
            }
            2 => {
                for id in ids {
                    handles.push(
                        client
                            .resume_with::<u32, EngineOnly>(id, options)
                            .await
                            .expect("resume failed"),
                    );
                }
            }
            _ => {
                handles = client
                    .resume_all::<u32, EngineOnly>(&ids, options)
                    .await
                    .unwrap();
            }
        }
        for id in ids {
            assert_eq!(
                queue_columns(&db, id).await,
                columns("keep-queue", &key, 3),
                "variant {variant}, {id}"
            );
        }
        for (value, handle) in handles.into_iter().enumerate() {
            assert_eq!(
                handle.result().await.expect("the workflow failed"),
                value as u32
            );
        }
    }

    // A queue name changes only the queue.
    enqueue("moved".to_owned(), 0).await;
    dbos.cancel("moved").await.expect("cancel failed");
    let moved = dbos
        .resume_with::<u32, EngineOnly>(
            "moved",
            ResumeOptions {
                queue_name: Some("other-queue"),
                ..ResumeOptions::default()
            },
        )
        .await
        .expect("resume failed");
    assert_eq!(
        queue_columns(&db, "moved").await,
        columns("other-queue", "p0", 3)
    );
    assert_eq!(moved.result().await.expect("the workflow failed"), 0);

    // A fork inherits the queue, key and priority, and a queue or a key given replaces only itself.
    let cases = [
        (None, None, ("keep-queue", "p0")),
        (None, Some("f"), ("keep-queue", "f")),
        (Some("other-queue"), None, ("other-queue", "p0")),
    ];
    for (n, (queue_name, queue_partition_key, (queue, key))) in cases.into_iter().enumerate() {
        let options = ForkOptions {
            queue_name,
            queue_partition_key,
            ..ForkOptions::default()
        };
        let fork = if n == 0 {
            // One through the client, which is the same call.
            client
                .fork_with::<u32, EngineOnly>(Fork::new("kept", 0), options)
                .await
        } else {
            dbos.fork_with::<u32, EngineOnly>(Fork::new("kept", 0), options)
                .await
        }
        .expect("fork failed");
        assert_eq!(
            queue_columns(&db, fork.workflow_id()).await,
            columns(queue, key, 3),
            "fork case {n}"
        );
        assert_eq!(fork.result().await.expect("the fork failed"), 0);
    }

    client.close().await;
    dbos.shutdown().await;
}

/// **The free resume forms refuse an empty option and keep or change the partition key**, as the
/// methods do.
///
/// A workflow body calls them, so the test runs one: the empty options come back refused with
/// nothing moved, a plain resume leaves the key where it was, and a key given replaces only the
/// key.
#[tokio::test]
async fn the_free_resume_forms_refuse_empty_options_and_keep_or_change_the_key() {
    let db = test_database().await;
    let dbos = DBOS::new(config("free-resume-app", &db));
    let echo = dbos
        .register_workflow("echo", |x: u32| async move { Ok::<u32, Error>(x) })
        .unwrap();
    let keeper = dbos
        .register_workflow("keeper", |(kept, moved): (String, String)| async move {
            let empty_queue = dbos::resume_workflow_with::<u32, EngineOnly>(
                &kept,
                ResumeOptions {
                    queue_name: Some(""),
                    ..ResumeOptions::default()
                },
            )
            .await;
            let ids = [kept.as_str(), moved.as_str()];
            let empty_key = dbos::resume_workflows::<u32, EngineOnly>(
                &ids,
                ResumeOptions {
                    queue_partition_key: Some(""),
                    ..ResumeOptions::default()
                },
            )
            .lift::<EngineOnly>()
            .await;
            let refused = matches!(empty_queue, Err(Error::InvalidArgument { .. }))
                && matches!(empty_key, Err(Error::InvalidArgument { .. }));

            let kept_handle = dbos::resume_workflow::<u32, EngineOnly>(&kept).await?;
            let moved_handle = dbos::resume_workflow_with::<u32, EngineOnly>(
                &moved,
                ResumeOptions {
                    queue_partition_key: Some("moved-to"),
                    ..ResumeOptions::default()
                },
            )
            .await?;
            let results = (kept_handle.result().await?, moved_handle.result().await?);
            Ok::<_, Error>((refused, results))
        })
        .unwrap();
    dbos.launch().await.expect("launch failed");
    dbos.register_queue(
        "free-keep",
        dbos::QueueOptions {
            partition_concurrency: Some(2),
            ..dbos::QueueOptions::default()
        },
        dbos::QueueConflict::UpdateIfLatestVersion,
    )
    .await
    .expect("registration failed");
    for (id, value) in [("free-kept", 1), ("free-moved", 2)] {
        echo.start_with(
            value,
            StartOptions {
                workflow_id: Some(id),
                queue: Some(QueueRequest {
                    partition_key: Some("p0"),
                    priority: Some(3),
                    delay: Some(Duration::from_secs(3600)),
                    ..QueueRequest::new("free-keep")
                }),
                ..StartOptions::default()
            },
        )
        .await
        .expect("enqueue failed");
        dbos.cancel(id).await.expect("cancel failed");
    }

    let (refused, results) = keeper
        .run(("free-kept".to_owned(), "free-moved".to_owned()))
        .await
        .expect("the keeper failed");

    assert!(refused, "an empty option was accepted by a free form");
    assert_eq!(results, (1, 2));
    assert_eq!(
        queue_columns(&db, "free-kept").await,
        columns("free-keep", "p0", 3),
        "a plain resume moved the key"
    );
    assert_eq!(
        queue_columns(&db, "free-moved").await,
        columns("free-keep", "moved-to", 3),
        "a key given changed more than the key"
    );
    dbos.shutdown().await;
}

/// **A resume refuses an empty queue name or partition key**, as a fork and a rewind do, from an
/// instance and from a client, and moves nothing.
#[tokio::test]
async fn a_resume_refuses_an_empty_queue_or_partition_key() {
    let db = test_database().await;
    let dbos = DBOS::new(config("resume-empty-app", &db));
    let workflow = dbos
        .register_workflow("parked", |()| async move { Ok::<u32, Error>(1) })
        .unwrap();
    dbos.launch().await.expect("launch failed");
    workflow
        .start_with(
            (),
            StartOptions {
                workflow_id: Some("parked"),
                queue: Some(QueueRequest::new("no-runner-here")),
                ..StartOptions::default()
            },
        )
        .await
        .expect("enqueue failed");
    dbos.cancel("parked").await.expect("cancel failed");
    let client = Client::connect(ClientConfig {
        app_name: Some("resume-empty-app".to_owned()),
        ..ClientConfig::new(db.url())
    })
    .await
    .expect("connect failed");

    for options in [
        ResumeOptions {
            queue_name: Some(""),
            ..ResumeOptions::default()
        },
        ResumeOptions {
            queue_partition_key: Some(""),
            ..ResumeOptions::default()
        },
    ] {
        let by_instance = dbos
            .resume_with::<u32, EngineOnly>("parked", options)
            .await
            .expect_err("an empty option was accepted");
        assert!(
            matches!(by_instance, Error::InvalidArgument { .. }),
            "got {by_instance:?}"
        );
        let by_client = client
            .resume_with::<u32, EngineOnly>("parked", options)
            .await
            .expect_err("an empty option was accepted");
        assert!(
            matches!(by_client, Error::InvalidArgument { .. }),
            "got {by_client:?}"
        );
        // The bulk forms refuse it too, whatever the batch.
        let bulk_by_instance = dbos
            .resume_all::<u32, EngineOnly>(&["parked"], options)
            .await
            .expect_err("an empty option was accepted in bulk");
        assert!(
            matches!(bulk_by_instance, Error::InvalidArgument { .. }),
            "got {bulk_by_instance:?}"
        );
        let bulk_by_client = client
            .resume_all::<u32, EngineOnly>(&["parked"], options)
            .await
            .expect_err("an empty option was accepted in bulk");
        assert!(
            matches!(bulk_by_client, Error::InvalidArgument { .. }),
            "got {bulk_by_client:?}"
        );
    }
    let row = reader(&db)
        .await
        .get_workflow("parked")
        .await
        .expect("read failed")
        .expect("the row is missing");
    assert_eq!(row.status, WorkflowState::Cancelled, "a refusal moved it");
    assert_eq!(row.queue_name.as_deref(), Some("no-runner-here"));

    client.close().await;
    dbos.shutdown().await;
}

/// **A fork onto a partitioned queue needs a partition key, and this source has none to give.**
///
/// A partitioned queue is swept one partition at a time and every read that finds those
/// partitions is keyed, so an unkeyed row is in none of them and no sweep can see it. A fork
/// inherits its source's key and takes [`ForkOptions::queue_partition_key`] over it, and the
/// source here was run directly, so leaving the option out is a workflow that never runs.
///
/// Both halves are asserted from the same sweeps: the keyed fork runs to completion, and the
/// unkeyed one — enqueued first, onto the same queue — is still `ENQUEUED` afterwards. No sleep
/// decides that. A row the partitioned dequeue could see would have been claimed by one of the
/// polls that ran the keyed fork.
#[tokio::test]
async fn a_fork_onto_a_partitioned_queue_carries_the_key_it_is_given() {
    let db = test_database().await;
    let dbos = DBOS::new(config("fork-partition-app", &db));
    let workflow = dbos
        .register_workflow("sharded", |()| async move { Ok::<u32, Error>(7) })
        .unwrap();
    dbos.launch().await.expect("launch failed");
    let queue = dbos
        .register_queue(
            "partitioned-forks",
            dbos::QueueOptions {
                partition_concurrency: Some(1),
                ..dbos::QueueOptions::default()
            },
            dbos::QueueConflict::UpdateIfLatestVersion,
        )
        .await
        .expect("registration failed");
    assert!(queue.is_partitioned());

    let id = "the-source";
    workflow
        .run_with(
            (),
            dbos::RunOptions {
                workflow_id: Some(id),
                ..dbos::RunOptions::default()
            },
        )
        .await
        .expect("the source failed");

    // Enqueued first, so it has had every sweep the keyed fork had.
    dbos.fork_with::<u32, EngineOnly>(
        Fork {
            forked_id: Some("unkeyed-fork"),
            ..Fork::new(id, 0)
        },
        ForkOptions {
            queue_name: Some("partitioned-forks"),
            ..ForkOptions::default()
        },
    )
    .await
    .expect("fork failed");

    let keyed = dbos
        .fork_with::<u32, EngineOnly>(
            Fork {
                forked_id: Some("keyed-fork"),
                ..Fork::new(id, 0)
            },
            ForkOptions {
                queue_name: Some("partitioned-forks"),
                queue_partition_key: Some("tenant-a"),
                ..ForkOptions::default()
            },
        )
        .await
        .expect("fork failed");
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(30), keyed.result())
            .await
            .expect("the keyed fork never ran")
            .expect("the fork failed"),
        7
    );

    let reader = reader(&db).await;
    let keyed_row = reader
        .get_workflow("keyed-fork")
        .await
        .expect("read failed")
        .expect("the row is missing");
    assert_eq!(
        keyed_row.queue_partition_key.as_deref(),
        Some("tenant-a"),
        "the fork did not carry the partition key it was given"
    );

    let unkeyed_row = reader
        .get_workflow("unkeyed-fork")
        .await
        .expect("read failed")
        .expect("the row is missing");
    assert_eq!(
        unkeyed_row.queue_partition_key, None,
        "an unkeyed fork inherited a key from somewhere"
    );
    assert_eq!(
        unkeyed_row.status,
        WorkflowState::Enqueued,
        "a partitioned sweep claimed a row belonging to no partition"
    );

    dbos.shutdown().await;
}

/// **A fork from a chosen step replays everything below it and re-runs the rest.**
///
/// The steps a fork copies are those with `function_id < start_step`, so forking from step 1
/// carries step 0's recorded result across and leaves 1 and 2 to run again.
#[tokio::test]
async fn forking_from_a_chosen_step_replays_the_steps_below_it() {
    let db = test_database().await;
    let dbos = DBOS::new(config("fork-step-app", &db));
    let ran: Arc<Mutex<Vec<String>>> = Arc::default();
    let workflow = dbos
        .register_workflow("staged", {
            let ran = Arc::clone(&ran);
            move |()| {
                let ran = Arc::clone(&ran);
                async move {
                    for name in ["one", "two", "three"] {
                        dbos::step(name, || async {
                            ran.lock().unwrap().push(name.to_owned());
                            Ok::<u32, Error>(0)
                        })
                        .await?;
                    }
                    Ok::<u32, Error>(0)
                }
            }
        })
        .unwrap();
    dbos.launch().await.expect("launch failed");

    let id = "the-source";
    workflow
        .run_with(
            (),
            dbos::RunOptions {
                workflow_id: Some(id),
                ..dbos::RunOptions::default()
            },
        )
        .await
        .expect("the source failed");
    assert_eq!(*ran.lock().unwrap(), ["one", "two", "three"]);
    ran.lock().unwrap().clear();

    let forked = dbos
        .fork::<u32, EngineOnly>(id, 1)
        .await
        .expect("fork failed");
    let forked_id = forked.workflow_id().to_owned();
    forked.result().await.expect("the fork failed");
    assert_eq!(
        *ran.lock().unwrap(),
        ["two", "three"],
        "step 0 was supposed to replay from the checkpoint copied to the fork"
    );

    // The copy is the fork's own history, not a view of the source's: it lists three steps,
    // one of which it never ran.
    let steps = dbos
        .list_workflow_steps(&forked_id)
        .await
        .expect("listing failed");
    assert_eq!(
        steps
            .iter()
            .map(|s| s.step_name.as_str())
            .collect::<Vec<_>>(),
        ["one", "two", "three"],
    );

    dbos.shutdown().await;
}

/// **A management call that fails permanently inside a workflow is recorded as its step's
/// outcome**, so a replay gives the failure back rather than making the call again once its cause
/// is gone, and a workflow that returns the failure ends `ERROR` rather than waiting for recovery.
///
/// The failure is a check constraint the cancel breaks: SQLSTATE 23514, which no retry clears.
/// Outside a workflow the same cancel fails the same way.
///
/// The constraint and the workflow it guards are named for this run alone, so a constraint left
/// behind by a failed assertion holds no other test's rows, on this lease or a later one.
#[tokio::test]
async fn a_permanent_failure_of_a_management_call_is_recorded_and_replayed() {
    let db = test_database().await;
    let dbos = DBOS::new(config("permanent-failure-app", &db));
    let run = uuid::Uuid::new_v4().simple().to_string();
    let victim = format!("victim-{run}");
    let constraint = format!("victim_stays_{run}");
    let parked = dbos
        .register_workflow("parked", |()| async { Ok::<u32, Error>(0) })
        .unwrap();
    let canceller = dbos
        .register_workflow("canceller", |victim: String| async move {
            let cancelled = dbos::cancel_workflow::<EngineOnly>(&victim).await;
            Ok::<String, Error>(match cancelled {
                Ok(()) => "cancelled".to_owned(),
                Err(error) => format!("refused: {error}"),
            })
        })
        .unwrap();
    let propagator = dbos
        .register_workflow("propagator", |victim: String| async move {
            dbos::cancel_workflow::<EngineOnly>(&victim).await?;
            Ok::<(), Error>(())
        })
        .unwrap();
    dbos.launch().await.expect("launch failed");

    parked
        .start_with(
            (),
            StartOptions {
                workflow_id: Some(&victim),
                queue: Some(QueueRequest::new("a-queue-with-no-row")),
                ..StartOptions::default()
            },
        )
        .await
        .expect("enqueue failed");
    let mut admin = db.admin_connection().await;
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "ALTER TABLE dbos.workflow_status ADD CONSTRAINT {constraint} CHECK \
         (workflow_uuid <> '{victim}' OR status <> 'CANCELLED') NOT VALID"
    )))
    .execute(&mut admin)
    .await
    .unwrap();

    let refused = canceller
        .run_with(
            victim.clone(),
            dbos::RunOptions {
                workflow_id: Some("the-canceller"),
                ..dbos::RunOptions::default()
            },
        )
        .await
        .expect("the canceller failed");
    assert!(
        refused.starts_with("refused: ") && refused.contains("23514"),
        "{refused}"
    );
    let steps = dbos
        .list_workflow_steps("the-canceller")
        .await
        .expect("listing failed");
    assert!(
        steps.first().is_some_and(|step| step.error.is_some()),
        "the failure is recorded: {steps:?}"
    );

    let outside = dbos.cancel(&victim).await;
    assert!(
        matches!(
            &outside,
            Err(Error::SystemDatabase(sysdb::Error::Backend(sysdb::BackendError {
                sqlstate: Some(sqlstate),
                kind: sysdb::BackendErrorKind::Permanent,
                ..
            }))) if sqlstate == "23514"
        ),
        "outside a workflow: {outside:?}"
    );

    // Returned, it is the workflow's outcome: no recovery could change the recorded answer.
    let returned = propagator
        .run_with(
            victim.clone(),
            dbos::RunOptions {
                workflow_id: Some("the-propagator"),
                ..dbos::RunOptions::default()
            },
        )
        .await;
    assert!(
        matches!(
            &returned,
            Err(Error::SystemDatabase(sysdb::Error::Backend(sysdb::BackendError {
                sqlstate: Some(sqlstate),
                kind: sysdb::BackendErrorKind::Permanent,
                ..
            }))) if sqlstate == "23514"
        ),
        "{returned:?}"
    );
    let row = reader(&db)
        .await
        .get_workflow("the-propagator")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(row.status, WorkflowState::Error);

    // With the cause gone, a replay still gives back the recorded failure and cancels nothing.
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "ALTER TABLE dbos.workflow_status DROP CONSTRAINT {constraint}"
    )))
    .execute(&mut admin)
    .await
    .unwrap();
    let replayed = dbos
        .fork::<String, EngineOnly>("the-canceller", 1)
        .await
        .expect("fork failed")
        .result()
        .await
        .expect("the fork failed");
    assert_eq!(replayed, refused);
    let victim = reader(&db)
        .await
        .get_workflow(&victim)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(victim.status, WorkflowState::Enqueued);

    dbos.shutdown().await;
}

/// **A fork can adopt a replacement for a child that failed.**
///
/// The parent runs a child, which fails, failing the parent. The child is re-run as a fork of
/// itself, which succeeds. The parent is then forked from the step that awaits the child, mapping
/// the failed child to its replacement: the copied start step names the replacement, so the fork
/// waits on it and finishes with its result. Neither the parent's earlier step nor either child
/// runs again.
///
/// Without the map, or with a map naming a child the parent never started, the same fork waits
/// on the original child and fails with it. The client's fork takes the map too, and `fork_all`
/// applies it to every fork in the batch. A map naming a child twice, or holding an empty id, is
/// refused.
#[tokio::test]
async fn a_fork_adopts_the_replacement_for_a_failed_child() {
    let db = test_database().await;
    let dbos = DBOS::new(config("fork-replace-child-app", &db));
    let broken = Arc::new(AtomicBool::new(true));
    let (child_runs, before_runs) = (Arc::new(AtomicU32::new(0)), Arc::new(AtomicU32::new(0)));
    let child = dbos
        .register_workflow("child", {
            let (broken, child_runs) = (Arc::clone(&broken), Arc::clone(&child_runs));
            move |()| {
                let (broken, child_runs) = (Arc::clone(&broken), Arc::clone(&child_runs));
                async move {
                    child_runs.fetch_add(1, Ordering::SeqCst);
                    if broken.load(Ordering::SeqCst) {
                        return Err(Error::Portable {
                            name: "Broken".to_owned(),
                            message: "the child is broken".to_owned(),
                            code: None,
                            data: None,
                        });
                    }
                    Ok::<u32, Error>(42)
                }
            }
        })
        .unwrap();
    let parent = dbos
        .register_workflow("parent", {
            let before_runs = Arc::clone(&before_runs);
            move |()| {
                let (child, before_runs) = (child.clone(), Arc::clone(&before_runs));
                async move {
                    dbos::step("before", || async {
                        before_runs.fetch_add(1, Ordering::SeqCst);
                        Ok::<(), Error>(())
                    })
                    .await?;
                    // Step 1 starts the child, step 2 awaits it.
                    let value = child.run(()).await?;
                    Ok::<u32, Error>(value + 1)
                }
            }
        })
        .unwrap();
    dbos.launch().await.expect("launch failed");

    let id = "replace-parent";
    let original_child = "replace-parent-1";
    parent
        .run_with(
            (),
            dbos::RunOptions {
                workflow_id: Some(id),
                ..dbos::RunOptions::default()
            },
        )
        .await
        .expect_err("the child fails the parent");
    assert_eq!(child_runs.load(Ordering::SeqCst), 1);
    // A second parent, whose child fails the same way, for `fork_all` below.
    let other_id = "replace-other-parent";
    let other_child = "replace-other-parent-1";
    parent
        .run_with(
            (),
            dbos::RunOptions {
                workflow_id: Some(other_id),
                ..dbos::RunOptions::default()
            },
        )
        .await
        .expect_err("the child fails the parent");
    assert_eq!(child_runs.load(Ordering::SeqCst), 2);

    broken.store(false, Ordering::SeqCst);
    let replacement = dbos
        .fork_with::<u32, EngineOnly>(
            Fork {
                forked_id: Some("replacement-child"),
                ..Fork::new(original_child, 0)
            },
            ForkOptions::default(),
        )
        .await
        .expect("fork failed");
    assert_eq!(
        replacement.result().await.expect("the replacement failed"),
        42
    );
    assert_eq!(child_runs.load(Ordering::SeqCst), 3);

    let map = [(original_child, "replacement-child")];
    let adopted = dbos
        .fork_with::<u32, EngineOnly>(
            Fork::new(id, 2),
            ForkOptions {
                replacement_children: &map,
                ..ForkOptions::default()
            },
        )
        .await
        .expect("fork failed");
    assert_eq!(adopted.result().await.expect("the fork failed"), 43);

    let client = Client::connect(ClientConfig {
        app_name: Some("fork-replace-child-app".to_owned()),
        ..ClientConfig::new(db.url())
    })
    .await
    .expect("connect failed");
    let by_client = client
        .fork_with::<u32, EngineOnly>(
            Fork::new(id, 2),
            ForkOptions {
                replacement_children: &map,
                ..ForkOptions::default()
            },
        )
        .await
        .expect("fork failed");
    assert_eq!(by_client.result().await.expect("the fork failed"), 43);

    // One map for the whole batch: each parent adopts the replacement for its own child.
    let both = [
        (original_child, "replacement-child"),
        (other_child, "replacement-child"),
    ];
    let batch = dbos
        .fork_all::<u32, EngineOnly>(
            &[Fork::new(id, 2), Fork::new(other_id, 2)],
            ForkOptions {
                replacement_children: &both,
                ..ForkOptions::default()
            },
        )
        .await
        .expect("fork_all failed");
    assert_eq!(batch.len(), 2);
    for fork in batch {
        assert_eq!(fork.result().await.expect("a fork in the batch failed"), 43);
    }

    assert_eq!(before_runs.load(Ordering::SeqCst), 2, "step 0 ran again");
    assert_eq!(child_runs.load(Ordering::SeqCst), 3, "a child ran again");

    // A child named twice, or an empty id on either side, is refused before anything is forked.
    let twice = [
        (original_child, "replacement-child"),
        (original_child, "replace-other-parent-1"),
    ];
    let no_original = [("", "replacement-child")];
    let no_replacement = [(original_child, "")];
    for replacement_children in [&twice[..], &no_original[..], &no_replacement[..]] {
        let fork = Fork {
            forked_id: Some("refused-fork"),
            ..Fork::new(id, 2)
        };
        let options = || ForkOptions {
            replacement_children,
            ..ForkOptions::default()
        };
        let refused = |result: dbos::Result<_>| {
            matches!(
                result,
                Err(Error::InvalidArgument { ref detail, .. })
                    if detail.contains("ForkOptions::replacement_children")
            )
        };
        assert!(
            refused(
                dbos.fork_with::<u32, EngineOnly>(fork, options())
                    .await
                    .map(drop)
            ),
            "{replacement_children:?}"
        );
        assert!(
            refused(
                client
                    .fork_with::<u32, EngineOnly>(fork, options())
                    .await
                    .map(drop)
            ),
            "{replacement_children:?}"
        );
    }
    assert!(
        client
            .workflow_status("refused-fork")
            .await
            .expect("status read failed")
            .is_none(),
        "a refused fork was written"
    );

    // Without the map, and with a map naming a child that was never started, the fork waits on
    // the original child and fails with it.
    let unrelated = [("never-started", "replacement-child")];
    for replacement_children in [&[][..], &unrelated[..]] {
        let plain = dbos
            .fork_with::<u32, EngineOnly>(
                Fork::new(id, 2),
                ForkOptions {
                    replacement_children,
                    ..ForkOptions::default()
                },
            )
            .await
            .expect("fork failed");
        let error = plain
            .result()
            .await
            .expect_err("the original child's failure");
        assert!(error.to_string().contains("broken"), "{error}");
    }
    assert_eq!(child_runs.load(Ordering::SeqCst), 3, "a child ran again");

    client.close().await;
    dbos.shutdown().await;
}

/// Nothing on this surface is available before launch — the reads no more than the writes, since
/// every one of them needs the system database the launch opens.
#[tokio::test]
async fn the_management_surface_needs_a_launched_instance() {
    let db = test_database().await;
    let dbos = DBOS::new(config("management-unlaunched-app", &db));

    macro_rules! refused {
        ($what:expr, $call:expr) => {
            assert!(
                matches!($call, Err(Error::NotLaunched { .. })),
                concat!("an unlaunched instance ", $what)
            );
        };
    }

    refused!(
        "resumed a workflow",
        dbos.resume::<u32, EngineOnly>("x").await
    );
    refused!(
        "resumed workflows",
        dbos.resume_all::<u32, EngineOnly>(&["x"], ResumeOptions::default())
            .await
    );
    refused!(
        "forked a workflow",
        dbos.fork::<u32, EngineOnly>("x", 0).await
    );
    refused!(
        "forked workflows",
        dbos.fork_all::<u32, EngineOnly>(&[Fork::new("x", 0)], ForkOptions::default())
            .await
    );
    // The launch check outranks the argument check, so a call that is wrong in both ways still
    // reports the launch.
    refused!(
        "forked workflows from a step it should have refused",
        dbos.fork_all::<u32, EngineOnly>(&[Fork::new("x", -1)], ForkOptions::default())
            .await
    );
    refused!("cancelled a workflow", dbos.cancel("x").await);
    refused!(
        "cancelled workflows",
        dbos.cancel_all(&["x"], Children::Skip).await
    );
    refused!("deleted a workflow", dbos.delete("x").await);
    refused!(
        "deleted workflows",
        dbos.delete_all(&["x"], Children::Include).await
    );
    refused!(
        "listed workflows",
        dbos.list_workflows(&dbos::sysdb::types::WorkflowFilter::default())
            .await
    );
    refused!(
        "listed a workflow's steps",
        dbos.list_workflow_steps("x").await
    );
}

/// **Cancelling is a pause an operator can undo.**
///
/// The row goes terminal, and awaiting it raises rather than returning a value — but the recorded
/// steps stay, so resuming picks the workflow up rather than starting it over. That is the whole
/// difference from [`DBOS::delete`].
#[tokio::test]
async fn cancelling_makes_a_workflow_terminal_and_leaves_it_resumable() {
    let db = test_database().await;
    let dbos = DBOS::new(config("cancel-app", &db));
    let ran = Arc::new(AtomicU32::new(0));
    let workflow = dbos
        .register_workflow("cancellable", {
            let ran = Arc::clone(&ran);
            move |()| {
                let ran = Arc::clone(&ran);
                async move {
                    ran.fetch_add(1, Ordering::SeqCst);
                    Ok::<u32, Error>(5)
                }
            }
        })
        .unwrap();
    dbos.launch().await.expect("launch failed");

    // A queue nothing polls, so the row sits still and the test is not racing the runner.
    let id = "to-be-cancelled";
    workflow
        .start_with(
            (),
            StartOptions {
                workflow_id: Some(id),
                queue: Some(QueueRequest::new("no-runner-here")),
                ..StartOptions::default()
            },
        )
        .await
        .expect("enqueue failed");

    dbos.cancel(id).await.expect("cancel failed");
    let reader = reader(&db).await;
    assert_eq!(
        reader
            .get_workflow(id)
            .await
            .expect("read failed")
            .expect("the row is missing")
            .status,
        WorkflowState::Cancelled,
    );
    assert_eq!(ran.load(Ordering::SeqCst), 0, "a cancelled workflow ran");

    // The cancel left it on its queue, where a resume would put it back.
    assert_eq!(
        reader
            .get_workflow(id)
            .await
            .expect("read failed")
            .expect("the row is missing")
            .queue_name
            .as_deref(),
        Some("no-runner-here"),
        "a cancel took the workflow off its queue",
    );

    // And back again: resume onto a queue this executor does poll.
    let handle = dbos
        .resume_with::<u32, EngineOnly>(id, onto_the_internal_queue())
        .await
        .expect("resume failed");
    assert_eq!(handle.result().await.expect("the workflow failed"), 5);
    assert_eq!(ran.load(Ordering::SeqCst), 1);

    dbos.shutdown().await;
}

/// Cancelling an id with no row is not an error: the end state is what was asked for.
///
/// The opposite of `resume`, which refuses one — a resume that finds nothing has done nothing,
/// while a cancel that finds nothing has the outcome it wanted.
#[tokio::test]
async fn cancelling_a_workflow_that_does_not_exist_is_not_an_error() {
    let db = test_database().await;
    let dbos = DBOS::new(config("cancel-missing-app", &db));
    dbos.launch().await.expect("launch failed");

    let cancelled = dbos
        .cancel_all(&["never-existed"], Children::Skip)
        .await
        .expect("cancelling a missing workflow failed");
    assert!(cancelled.is_empty(), "a workflow with no row was cancelled");

    dbos.shutdown().await;
}

/// `Children::Include` reaches workflows the caller never named.
///
/// The parent starts a child and both then wait, so both are `PENDING` when the cancel arrives.
/// The returned list is the proof: it carries the child's id, which the caller did not give.
#[tokio::test]
async fn cancelling_a_tree_reaches_the_children() {
    let db = test_database().await;
    let dbos = DBOS::new(config("cancel-tree-app", &db));
    let child_started = Arc::new(tokio::sync::Notify::new());
    let gate = Arc::new(tokio::sync::Notify::new());

    let child = dbos
        .register_workflow("waiting-child", {
            let started = Arc::clone(&child_started);
            let gate = Arc::clone(&gate);
            move |()| {
                let started = Arc::clone(&started);
                let gate = Arc::clone(&gate);
                async move {
                    started.notify_one();
                    gate.notified().await;
                    Ok::<u32, Error>(1)
                }
            }
        })
        .unwrap();
    let parent = dbos
        .register_workflow("waiting-parent", {
            let gate = Arc::clone(&gate);
            move |()| {
                let child = child.clone();
                let gate = Arc::clone(&gate);
                async move {
                    child.start(()).await?;
                    gate.notified().await;
                    Ok::<u32, Error>(0)
                }
            }
        })
        .unwrap();
    dbos.launch().await.expect("launch failed");

    let id = "tree-root";
    let _running = parent
        .start_with(
            (),
            StartOptions {
                workflow_id: Some(id),
                ..StartOptions::default()
            },
        )
        .await
        .expect("start failed");
    child_started.notified().await;

    let cancelled = dbos
        .cancel_all(&[id], Children::Include)
        .await
        .expect("cancel failed");
    // `{parent}-{step_id}`, and the launch is the parent's step zero.
    let child_id = format!("{id}-0");
    assert!(
        cancelled.iter().any(|c| c == id),
        "the parent was not cancelled: {cancelled:?}"
    );
    assert!(
        cancelled.contains(&child_id),
        "the child was not cancelled: {cancelled:?}"
    );

    let reader = reader(&db).await;
    for workflow_id in [id, child_id.as_str()] {
        assert_eq!(
            reader
                .get_workflow(workflow_id)
                .await
                .expect("read failed")
                .expect("the row is missing")
                .status,
            WorkflowState::Cancelled,
            "{workflow_id} was not cancelled",
        );
    }

    dbos.shutdown().await;
}

/// **Deleting takes the steps with the row**, which is what makes it not a status change.
#[tokio::test]
async fn deleting_a_workflow_removes_its_row_and_its_steps() {
    let db = test_database().await;
    let dbos = DBOS::new(config("delete-app", &db));
    let workflow = dbos
        .register_workflow("with-steps", |()| async move {
            let mut total = 0;
            for name in ["first", "second"] {
                total += dbos::step(name, || async { Ok::<u32, Error>(1) }).await?;
            }
            Ok::<u32, Error>(total)
        })
        .unwrap();
    dbos.launch().await.expect("launch failed");

    let id = "doomed";
    workflow
        .run_with(
            (),
            dbos::RunOptions {
                workflow_id: Some(id),
                ..dbos::RunOptions::default()
            },
        )
        .await
        .expect("the workflow failed");
    assert_eq!(
        dbos.list_workflow_steps(id)
            .await
            .expect("listing failed")
            .len(),
        2,
    );

    let deleted = dbos
        .delete_all(&[id], Children::Skip)
        .await
        .expect("delete failed");
    assert_eq!(deleted, 1, "one row was named and one row should have gone");
    assert!(
        reader(&db)
            .await
            .get_workflow(id)
            .await
            .expect("read failed")
            .is_none(),
        "the row survived its deletion"
    );
    assert!(
        dbos.list_workflow_steps(id)
            .await
            .expect("listing failed")
            .is_empty(),
        "the steps outlived the workflow they belong to"
    );

    dbos.shutdown().await;
}

/// **Deleting a tree takes a child its parent starts during the delete.**
///
/// The child start holds the parent's row from its owner check to its commit, and a hook at that
/// point starts the delete and returns only once the delete is waiting on that row. So the child
/// commits after the delete has begun, and before it has deleted the parent. Collecting the tree
/// first would miss the child; deleting a level before reading its children finds it.
///
/// PostgreSQL only: the staging finds the waiting delete through `pg_stat_activity`, which
/// CockroachDB doesn't report lock waits in.
#[tokio::test]
async fn deleting_a_tree_takes_a_child_started_during_the_delete() {
    let db = test_database().await;
    if matches!(db.backend(), Backend::Cockroach) {
        eprintln!("skipped on CockroachDB: it doesn't report lock waits in pg_stat_activity");
        return;
    }
    let dbos = DBOS::new(config("delete-racing-child-app", &db));
    let gate = Arc::new(tokio::sync::Notify::new());
    let child = dbos
        .register_workflow("racing-child", {
            let gate = Arc::clone(&gate);
            move |()| {
                let gate = Arc::clone(&gate);
                async move {
                    gate.notified().await;
                    Ok::<u32, Error>(1)
                }
            }
        })
        .unwrap();
    let parent = dbos
        .register_workflow("racing-parent", {
            let gate = Arc::clone(&gate);
            move |()| {
                let child = child.clone();
                let gate = Arc::clone(&gate);
                async move {
                    child.start(()).await?;
                    gate.notified().await;
                    Ok::<u32, Error>(0)
                }
            }
        })
        .unwrap();
    dbos.launch().await.expect("launch failed");

    // Hooks are keyed by id across the whole binary, so this tree's ids are not shared.
    let id = format!("racing-root-{}", uuid::Uuid::new_v4());
    // `{parent}-{step_id}`, and the launch is the parent's step zero.
    let child_id = format!("{id}-0");
    let pool = db.pool().await;
    let deleting = Arc::new(Mutex::new(None));
    let hook = dbos::__test_hooks::on(dbos::__test_hooks::points::INIT_WORKFLOW, &child_id, {
        let (dbos, id, pool, deleting) = (
            dbos.clone(),
            id.clone(),
            pool.clone(),
            Arc::clone(&deleting),
        );
        move || {
            let (dbos, id, pool, deleting) = (
                dbos.clone(),
                id.clone(),
                pool.clone(),
                Arc::clone(&deleting),
            );
            async move {
                // Once: a retried start reaches the point again, and the delete is running by then.
                if deleting.lock().unwrap().is_some() {
                    return Ok(());
                }
                let delete = tokio::spawn(async move {
                    dbos.delete_all(&[id.as_str()], Children::Include).await
                });
                *deleting.lock().unwrap() = Some(delete);
                until_a_delete_waits_on_a_lock(&pool).await;
                Ok(())
            }
        }
    });

    let _running = parent
        .start_with(
            (),
            StartOptions {
                workflow_id: Some(&id),
                ..StartOptions::default()
            },
        )
        .await
        .expect("start failed");
    let deleted = tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            let delete = deleting.lock().unwrap().take();
            if let Some(delete) = delete {
                break delete.await;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the delete never started or never finished")
    .expect("the delete panicked")
    .expect("delete failed");
    assert_eq!(hook.fired(), 1, "the child start never reached the hook");
    assert_eq!(deleted, 2, "the parent and the child should both have gone");

    let reader = reader(&db).await;
    for workflow_id in [id.as_str(), child_id.as_str()] {
        assert!(
            reader
                .get_workflow(workflow_id)
                .await
                .expect("read failed")
                .is_none(),
            "{workflow_id} survived the delete of its tree",
        );
    }
    // The start recorded itself at the parent's step zero in the transaction the delete waited
    // on, so that step has to go too.
    assert!(
        reader
            .list_workflow_steps(&id, false, None, None, None)
            .await
            .expect("listing failed")
            .is_empty(),
        "the parent's steps outlived it"
    );

    dbos.shutdown().await;
}

/// Returns once a `DELETE` in this test's database is waiting on a lock.
///
/// Filtered to the current database because tests share a server.
async fn until_a_delete_waits_on_a_lock(pool: &sqlx::PgPool) {
    for _ in 0..200 {
        let waiting: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM pg_stat_activity \
             WHERE datname = current_database() AND wait_event_type = 'Lock' \
               AND query LIKE 'DELETE FROM%'",
        )
        .fetch_one(pool)
        .await
        .unwrap();
        if waiting > 0 {
            return;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("the delete never waited on the child start's lock");
}

/// A step listing is in execution order, and names each step.
#[tokio::test]
async fn listing_a_workflows_steps_reports_them_in_execution_order() {
    let db = test_database().await;
    let dbos = DBOS::new(config("steps-listing-app", &db));
    let workflow = dbos
        .register_workflow("three-steps", |()| async move {
            for name in ["one", "two", "three"] {
                dbos::step(name, || async { Ok::<u32, Error>(0) }).await?;
            }
            Ok::<u32, Error>(0)
        })
        .unwrap();
    dbos.launch().await.expect("launch failed");

    let id = "stepped";
    workflow
        .run_with(
            (),
            dbos::RunOptions {
                workflow_id: Some(id),
                ..dbos::RunOptions::default()
            },
        )
        .await
        .expect("the workflow failed");

    let steps = dbos.list_workflow_steps(id).await.expect("listing failed");
    assert_eq!(
        steps
            .iter()
            .map(|s| s.step_name.as_str())
            .collect::<Vec<_>>(),
        ["one", "two", "three"],
    );
    assert_eq!(
        steps.iter().map(|s| s.step_id).collect::<Vec<_>>(),
        [0, 1, 2],
        "steps are numbered from zero, in order",
    );

    // An id with no workflow behind it has no steps, rather than failing.
    assert!(
        dbos.list_workflow_steps("never-existed")
            .await
            .expect("listing failed")
            .is_empty()
    );

    dbos.shutdown().await;
}

/// A step listing with `load_output` off reads each step's metadata and leaves its output and
/// error out, on both the instance and a client. Left on, the default, both come back.
#[tokio::test]
async fn a_step_listing_can_leave_the_outputs_out() {
    const BIG: usize = 1 << 20;

    let db = test_database().await;
    let dbos = DBOS::new(config("steps-no-output-app", &db));
    let workflow = dbos
        .register_workflow("big-then-fails", |()| async move {
            dbos::step("big", || async { Ok::<String, Error>("x".repeat(BIG)) }).await?;
            dbos::step("fails", || async {
                Err::<(), Error>(Error::Portable {
                    name: "Declined".to_owned(),
                    message: "declined".to_owned(),
                    code: None,
                    data: None,
                })
            })
            .await?;
            Ok::<(), Error>(())
        })
        .unwrap();
    dbos.launch().await.expect("launch failed");

    let id = "big-then-fails";
    workflow
        .run_with(
            (),
            dbos::RunOptions {
                workflow_id: Some(id),
                ..dbos::RunOptions::default()
            },
        )
        .await
        .expect_err("the second step fails the workflow");

    let client = Client::connect(ClientConfig {
        app_name: Some("steps-no-output-app".to_owned()),
        ..ClientConfig::new(db.url())
    })
    .await
    .expect("connect failed");
    let without = ListWorkflowStepsOptions {
        load_output: false,
        ..ListWorkflowStepsOptions::default()
    };

    for steps in [
        dbos.list_workflow_steps_with(id, without)
            .await
            .expect("listing failed"),
        client
            .list_workflow_steps_with(id, without)
            .await
            .expect("listing failed"),
    ] {
        assert_eq!(
            steps
                .iter()
                .map(|s| (s.step_id, s.step_name.as_str()))
                .collect::<Vec<_>>(),
            [(0, "big"), (1, "fails")],
        );
        for step in &steps {
            assert_eq!(step.output, None, "{} was read", step.step_name);
            assert_eq!(step.error, None, "{} was read", step.step_name);
            assert!(step.started_at.is_some() && step.completed_at.is_some());
            assert!(step.serialization.is_some());
        }
    }

    for steps in [
        dbos.list_workflow_steps(id).await.expect("listing failed"),
        client
            .list_workflow_steps(id)
            .await
            .expect("listing failed"),
    ] {
        assert!(
            steps[0].output.as_ref().is_some_and(|o| o.len() > BIG),
            "the big step's output is read by default"
        );
        assert!(
            steps[1].error.is_some(),
            "the failed step's error is read by default"
        );
    }

    client.close().await;
    dbos.shutdown().await;
}

/// A step listing pages with `limit` and `offset`, in step order, on both the instance and a
/// client.
#[tokio::test]
async fn a_step_listing_reads_one_page_at_a_time() {
    let db = test_database().await;
    let dbos = DBOS::new(config("steps-paging-app", &db));
    let workflow = dbos
        .register_workflow("five-steps", |()| async move {
            for name in ["a", "b", "c", "d", "e"] {
                dbos::step(name, || async { Ok::<u32, Error>(0) }).await?;
            }
            Ok::<(), Error>(())
        })
        .unwrap();
    dbos.launch().await.expect("launch failed");

    let id = "paged";
    workflow
        .run_with(
            (),
            dbos::RunOptions {
                workflow_id: Some(id),
                ..dbos::RunOptions::default()
            },
        )
        .await
        .expect("the workflow failed");
    let client = Client::connect(ClientConfig {
        app_name: Some("steps-paging-app".to_owned()),
        ..ClientConfig::new(db.url())
    })
    .await
    .expect("connect failed");

    let page = |limit, offset| ListWorkflowStepsOptions {
        limit,
        offset,
        ..ListWorkflowStepsOptions::default()
    };
    let names = |steps: Vec<dbos::sysdb::types::StepRecord>| {
        steps.into_iter().map(|s| s.step_name).collect::<Vec<_>>()
    };
    for (limit, offset, expected) in [
        (Some(2), None, vec!["a", "b"]),
        (Some(2), Some(2), vec!["c", "d"]),
        (None, Some(3), vec!["d", "e"]),
        (Some(10), Some(4), vec!["e"]),
        (None, Some(5), vec![]),
    ] {
        let by_instance = dbos
            .list_workflow_steps_with(id, page(limit, offset))
            .await
            .expect("listing failed");
        let by_client = client
            .list_workflow_steps_with(id, page(limit, offset))
            .await
            .expect("listing failed");
        assert_eq!(
            names(by_instance),
            expected,
            "limit {limit:?}, offset {offset:?}"
        );
        assert_eq!(
            names(by_client),
            expected,
            "limit {limit:?}, offset {offset:?}"
        );
    }

    client.close().await;
    dbos.shutdown().await;
}

/// The filter is a `WHERE` clause, and every field narrows.
#[tokio::test]
async fn listing_workflows_narrows_by_the_filter() {
    use dbos::sysdb::types::WorkflowFilter;

    let db = test_database().await;
    let dbos = DBOS::new(config("listing-app", &db));
    let ok = dbos
        .register_workflow("succeeds", |()| async move { Ok::<u32, Error>(1) })
        .unwrap();
    dbos.launch().await.expect("launch failed");

    for id in ["listed-one", "listed-two"] {
        ok.run_with(
            (),
            dbos::RunOptions {
                workflow_id: Some(id),
                ..dbos::RunOptions::default()
            },
        )
        .await
        .expect("the workflow failed");
    }

    let all = dbos
        .list_workflows(&WorkflowFilter::default())
        .await
        .expect("listing failed");
    assert_eq!(all.len(), 2, "the unfiltered listing missed a workflow");

    let by_name = dbos
        .list_workflows(&WorkflowFilter {
            names: vec!["succeeds"],
            status: vec![WorkflowState::Success],
            ..WorkflowFilter::default()
        })
        .await
        .expect("listing failed");
    assert_eq!(by_name.len(), 2);

    let by_id = dbos
        .list_workflows(&WorkflowFilter {
            workflow_ids: vec!["listed-two"],
            ..WorkflowFilter::default()
        })
        .await
        .expect("listing failed");
    assert_eq!(
        by_id
            .iter()
            .map(|w| w.workflow_id.as_str())
            .collect::<Vec<_>>(),
        ["listed-two"],
    );

    let none = dbos
        .list_workflows(&WorkflowFilter {
            names: vec!["never-registered"],
            ..WorkflowFilter::default()
        })
        .await
        .expect("listing failed");
    assert!(
        none.is_empty(),
        "a filter that matches nothing returned something"
    );

    dbos.shutdown().await;
}

/// The bulk forms take many ids and hand back one handle each, in the order given.
#[tokio::test]
async fn resuming_and_forking_in_bulk_hand_back_a_handle_each() {
    let db = test_database().await;
    let dbos = DBOS::new(config("bulk-app", &db));
    let ran = Arc::new(AtomicU32::new(0));
    let workflow = dbos
        .register_workflow("bulk", {
            let ran = Arc::clone(&ran);
            move |()| {
                let ran = Arc::clone(&ran);
                async move {
                    ran.fetch_add(1, Ordering::SeqCst);
                    Ok::<u32, Error>(9)
                }
            }
        })
        .unwrap();
    dbos.launch().await.expect("launch failed");

    let ids = ["bulk-one", "bulk-two"];
    for id in ids {
        workflow
            .start_with(
                (),
                StartOptions {
                    workflow_id: Some(id),
                    queue: Some(QueueRequest::new("still-nothing-polling")),
                    ..StartOptions::default()
                },
            )
            .await
            .expect("enqueue failed");
    }

    let handles = dbos
        .resume_all::<u32, EngineOnly>(&ids, onto_the_internal_queue())
        .await
        .expect("bulk resume failed");
    assert_eq!(
        handles.iter().map(|h| h.workflow_id()).collect::<Vec<_>>(),
        ids,
        "the handles came back in another order",
    );
    for handle in handles {
        assert_eq!(handle.result().await.expect("the workflow failed"), 9);
    }
    assert_eq!(ran.load(Ordering::SeqCst), 2);

    // From the top rather than from either source's history: neither recorded a step, and the
    // count below is what says the bodies ran again.
    let forks = dbos
        .fork_all::<u32, EngineOnly>(&ids.map(|id| Fork::new(id, 0)), ForkOptions::default())
        .await
        .expect("bulk fork failed");
    assert_eq!(forks.len(), 2);
    for fork in forks {
        assert!(
            !ids.contains(&fork.workflow_id()),
            "a fork reused its source's id"
        );
        assert_eq!(fork.result().await.expect("the fork failed"), 9);
    }
    assert_eq!(ran.load(Ordering::SeqCst), 4, "both forks ran");

    dbos.shutdown().await;
}

/// **A bulk fork names each fork and restarts each at its own step**, in one call.
///
/// Each source records two steps. One is forked from the top under a chosen id, the other from its
/// second step under another; the handles come back under the ids asked for, in the order given,
/// and the step counts show where each fork restarted.
#[tokio::test]
async fn forking_in_bulk_names_each_fork_and_its_step() {
    let db = test_database().await;
    let dbos = DBOS::new(config("bulk-fork-spec-app", &db));
    let first_runs = Arc::new(AtomicU32::new(0));
    let second_runs = Arc::new(AtomicU32::new(0));
    let workflow = dbos
        .register_workflow("two_steps", {
            let (first_runs, second_runs) = (Arc::clone(&first_runs), Arc::clone(&second_runs));
            move |()| {
                let (first_runs, second_runs) = (Arc::clone(&first_runs), Arc::clone(&second_runs));
                async move {
                    let first = dbos::step("first", || async {
                        first_runs.fetch_add(1, Ordering::SeqCst);
                        Ok::<u32, Error>(1)
                    })
                    .await?;
                    let second = dbos::step("second", || async {
                        second_runs.fetch_add(1, Ordering::SeqCst);
                        Ok::<u32, Error>(2)
                    })
                    .await?;
                    Ok::<u32, Error>(first + second)
                }
            }
        })
        .unwrap();
    dbos.launch().await.expect("launch failed");

    for id in ["spec-source-a", "spec-source-b"] {
        workflow
            .run_with(
                (),
                dbos::RunOptions {
                    workflow_id: Some(id),
                    ..Default::default()
                },
            )
            .await
            .expect("the source failed");
    }
    assert_eq!(first_runs.load(Ordering::SeqCst), 2);
    assert_eq!(second_runs.load(Ordering::SeqCst), 2);

    let forks = [
        Fork {
            forked_id: Some("spec-fork-a"),
            ..Fork::new("spec-source-a", 0)
        },
        Fork {
            forked_id: Some("spec-fork-b"),
            ..Fork::new("spec-source-b", 1)
        },
    ];
    let handles = dbos
        .fork_all::<u32, EngineOnly>(&forks, ForkOptions::default())
        .await
        .expect("bulk fork failed");
    assert_eq!(
        handles.iter().map(|h| h.workflow_id()).collect::<Vec<_>>(),
        ["spec-fork-a", "spec-fork-b"],
    );
    for handle in handles {
        assert_eq!(handle.result().await.expect("a fork failed"), 3);
    }
    // The fork from the top ran both steps again; the one from step 1 replayed the first.
    assert_eq!(first_runs.load(Ordering::SeqCst), 3);
    assert_eq!(second_runs.load(Ordering::SeqCst), 4);

    dbos.shutdown().await;
}

/// A fork from a negative step is refused before anything is written, on the single and the bulk
/// form alike.
#[tokio::test]
async fn forking_from_a_negative_step_is_refused() {
    let db = test_database().await;
    let dbos = DBOS::new(config("negative-fork-step-app", &db));
    let workflow = dbos
        .register_workflow("forkable", |()| async move {
            dbos::step("only", || async { Ok::<u32, Error>(1) }).await
        })
        .unwrap();
    dbos.launch().await.expect("launch failed");

    let id = "has-a-step";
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

    let error = dbos
        .fork_with::<u32, EngineOnly>(
            Fork {
                forked_id: Some("chosen"),
                ..Fork::new(id, -1)
            },
            ForkOptions::default(),
        )
        .await
        .expect_err("a negative step was accepted");
    assert!(
        matches!(&error, Error::InvalidArgument { detail, .. } if detail.contains("start_step")),
        "{error:?}"
    );
    // One bad fork refuses the batch, the valid one beside it included, and the refusal names
    // the fork that was wrong and the step it gave.
    let error = dbos
        .fork_all::<u32, EngineOnly>(
            &[Fork::new(id, 0), Fork::new("another-source", -1)],
            ForkOptions::default(),
        )
        .await
        .expect_err("a negative step was accepted in bulk");
    assert!(
        matches!(
            &error,
            Error::InvalidArgument { detail, .. }
                if detail.contains("Fork::start_step of `another-source`")
                    && detail.contains("got -1")
        ),
        "{error:?}"
    );

    let reader = reader(&db).await;
    assert!(
        reader
            .get_workflow("chosen")
            .await
            .expect("read failed")
            .is_none(),
        "a fork was written under the refused call's id",
    );
    // The bulk call generates its ids, so the source is what shows whether anything was forked.
    assert!(
        !reader
            .get_workflow(id)
            .await
            .expect("read failed")
            .expect("the source is gone")
            .was_forked_from,
        "a refused call forked the source",
    );

    dbos.shutdown().await;
}

/// **A batch is checked as a whole before anything is written.** Two forks naming one id, an empty
/// forked id, an empty original id, a forked id that is an original in the batch, and an option
/// given as an empty string are each refused with `InvalidArgument`, the valid forks beside them
/// included, and no workflow is written.
#[tokio::test]
async fn forking_in_bulk_refuses_invalid_forks_and_writes_nothing() {
    let db = test_database().await;
    let dbos = DBOS::new(config("invalid-bulk-fork-app", &db));
    let workflow = dbos
        .register_workflow("forkable", |()| async move { Ok::<u32, Error>(1) })
        .unwrap();
    dbos.launch().await.expect("launch failed");

    let sources = ["invalid-bulk-a", "invalid-bulk-b"];
    for id in sources {
        workflow
            .run_with(
                (),
                dbos::RunOptions {
                    workflow_id: Some(id),
                    ..Default::default()
                },
            )
            .await
            .expect("the source failed");
    }
    let reader = reader(&db).await;
    let workflows = || async {
        reader
            .list_workflows(&WorkflowFilter::default(), None)
            .await
            .expect("read failed")
            .len()
    };
    let before = workflows().await;

    let duplicated = [
        Fork {
            forked_id: Some("one-id-twice"),
            ..Fork::new(sources[0], 0)
        },
        Fork {
            forked_id: Some("one-id-twice"),
            ..Fork::new(sources[1], 0)
        },
    ];
    let empty_forked_id = [
        Fork::new(sources[0], 0),
        Fork {
            forked_id: Some(""),
            ..Fork::new(sources[1], 0)
        },
    ];
    let empty_original_id = [Fork::new(sources[0], 0), Fork::new("", 0)];
    // A forked id that is an original in the batch, its own fork's or another's, is certain to
    // collide with that original's row.
    let onto_own_original = [Fork {
        forked_id: Some(sources[0]),
        ..Fork::new(sources[0], 0)
    }];
    let onto_other_original = [
        Fork::new(sources[0], 0),
        Fork {
            forked_id: Some(sources[0]),
            ..Fork::new(sources[1], 0)
        },
    ];
    for (forks, mentions) in [
        (&duplicated[..], "one-id-twice"),
        (&empty_forked_id[..], "Fork::forked_id of `invalid-bulk-b`"),
        (&empty_original_id[..], "original_id"),
        (&onto_own_original[..], sources[0]),
        (&onto_other_original[..], sources[0]),
    ] {
        let error = dbos
            .fork_all::<u32, EngineOnly>(forks, ForkOptions::default())
            .await
            .expect_err("an invalid batch was accepted");
        assert!(
            matches!(&error, Error::InvalidArgument { detail, .. } if detail.contains(mentions)),
            "{forks:?}: {error:?}"
        );
    }

    // An option given as an empty string refuses a batch of valid forks.
    let valid = sources.map(|id| Fork::new(id, 0));
    for (options, mentions) in [
        (
            ForkOptions {
                app_version: Some(""),
                ..ForkOptions::default()
            },
            "ForkOptions::app_version",
        ),
        (
            ForkOptions {
                queue_name: Some(""),
                ..ForkOptions::default()
            },
            "ForkOptions::queue_name",
        ),
        (
            ForkOptions {
                queue_partition_key: Some(""),
                ..ForkOptions::default()
            },
            "ForkOptions::queue_partition_key",
        ),
    ] {
        let error = dbos
            .fork_all::<u32, EngineOnly>(&valid, options)
            .await
            .expect_err("an empty option was accepted");
        assert!(
            matches!(&error, Error::InvalidArgument { detail, .. } if detail.contains(mentions)),
            "{options:?}: {error:?}"
        );
    }

    assert_eq!(
        workflows().await,
        before,
        "a refused batch wrote a workflow"
    );
    for id in sources {
        assert!(
            !reader
                .get_workflow(id)
                .await
                .expect("read failed")
                .expect("the source is gone")
                .was_forked_from,
            "a refused batch forked {id}",
        );
    }

    dbos.shutdown().await;
}

/// **A resume can name the queue it goes back on**, which is how a backlog is resumed without
/// flooding the fleet — the internal queue takes no limits.
///
/// The proof is the row's own `queue_name` after the resume, not just that the workflow ran.
#[tokio::test]
async fn resuming_onto_a_named_queue_puts_the_workflow_there() {
    let db = test_database().await;
    let dbos = DBOS::new(config("resume-queue-app", &db));
    let workflow = dbos
        .register_workflow("re-queued", |()| async move { Ok::<u32, Error>(4) })
        .unwrap();
    dbos.launch().await.expect("launch failed");
    dbos.register_queue(
        "recovery",
        dbos::QueueOptions::default(),
        dbos::QueueConflict::UpdateIfLatestVersion,
    )
    .await
    .expect("registration failed");

    let id = "parked";
    workflow
        .start_with(
            (),
            StartOptions {
                workflow_id: Some(id),
                queue: Some(QueueRequest::new("a-queue-with-no-runner")),
                ..StartOptions::default()
            },
        )
        .await
        .expect("enqueue failed");
    dbos.cancel(id).await.expect("cancel failed");

    let handle = dbos
        .resume_with::<u32, EngineOnly>(
            id,
            ResumeOptions {
                queue_name: Some("recovery"),
                ..ResumeOptions::default()
            },
        )
        .await
        .expect("resume failed");
    assert_eq!(handle.result().await.expect("the workflow failed"), 4);

    assert_eq!(
        reader(&db)
            .await
            .get_workflow(id)
            .await
            .expect("read failed")
            .expect("the row is missing")
            .queue_name
            .as_deref(),
        Some("recovery"),
        "the resume ignored the queue it was given",
    );

    dbos.shutdown().await;
}

/// **A handle for a workflow this process did not start**, which is what makes a listing useful.
#[tokio::test]
async fn a_workflow_can_be_retrieved_by_id() {
    let db = test_database().await;
    let dbos = DBOS::new(config("retrieve-app", &db));
    let workflow = dbos
        .register_workflow("retrievable", |()| async move { Ok::<u32, Error>(6) })
        .unwrap();
    dbos.launch().await.expect("launch failed");

    let id = "already-run";
    workflow
        .run_with(
            (),
            dbos::RunOptions {
                workflow_id: Some(id),
                ..dbos::RunOptions::default()
            },
        )
        .await
        .expect("the workflow failed");

    // Nothing is read until the handle is used, so this is the id and nothing else.
    let handle = dbos
        .retrieve_workflow::<u32, EngineOnly>(id)
        .expect("retrieve failed");
    assert_eq!(handle.workflow_id(), id);
    assert_eq!(
        handle.status().await.expect("status failed").status,
        WorkflowState::Success
    );
    assert_eq!(handle.result().await.expect("the workflow failed"), 6);

    // An id with no row is handed back too, and the two halves of that handle answer differently:
    // a status read reports the absence, because a single read has nothing to wait for.
    let missing = dbos
        .retrieve_workflow::<u32, EngineOnly>("never-existed")
        .expect("retrieve failed");
    assert!(
        matches!(
            missing.status().await,
            Err(Error::WorkflowNotFound { workflow_id }) if workflow_id == "never-existed"
        ),
        "reading the status of a workflow with no row should report it"
    );

    // Awaiting waits instead: nothing here has seen this row, so an absence is "not enqueued yet".
    // Nothing in this test ever creates it, so the wait is still running when the timeout takes it.
    let missing = dbos
        .retrieve_workflow::<u32, EngineOnly>("never-existed")
        .expect("retrieve failed");
    assert!(
        tokio::time::timeout(Duration::from_millis(750), missing.result())
            .await
            .is_err(),
        "awaiting an id with no row should wait for it to appear, not report it"
    );

    dbos.shutdown().await;
}

/// A delay can be moved while the workflow is still `DELAYED`, and the move is what decides when
/// the background jobs release it.
#[tokio::test]
async fn a_delayed_workflow_can_be_released_sooner() {
    let db = test_database().await;
    let dbos = DBOS::new(config("delay-app", &db));
    let ran = Arc::new(AtomicU32::new(0));
    let workflow = dbos
        .register_workflow("delayable", {
            let ran = Arc::clone(&ran);
            move |()| {
                let ran = Arc::clone(&ran);
                async move {
                    ran.fetch_add(1, Ordering::SeqCst);
                    Ok::<u32, Error>(2)
                }
            }
        })
        .unwrap();
    dbos.launch().await.expect("launch failed");
    dbos.register_queue(
        "delayed-work",
        dbos::QueueOptions::default(),
        dbos::QueueConflict::UpdateIfLatestVersion,
    )
    .await
    .expect("registration failed");

    // Far enough out that the test is not racing the release.
    let id = "held-back";
    let handle = workflow
        .start_with(
            (),
            StartOptions {
                workflow_id: Some(id),
                queue: Some(QueueRequest {
                    delay: Some(std::time::Duration::from_secs(3600)),
                    ..QueueRequest::new("delayed-work")
                }),
                ..StartOptions::default()
            },
        )
        .await
        .expect("enqueue failed");
    let reader = reader(&db).await;
    assert_eq!(
        reader
            .get_workflow(id)
            .await
            .expect("read failed")
            .expect("the row is missing")
            .status,
        WorkflowState::Delayed,
    );
    assert_eq!(ran.load(Ordering::SeqCst), 0);

    // Bring it forward to now, and the background jobs release it on their next pass.
    dbos.set_workflow_delay(id, dbos::WorkflowDelay::For(std::time::Duration::ZERO))
        .await
        .expect("delay failed");
    assert_eq!(handle.result().await.expect("the workflow failed"), 2);
    assert_eq!(ran.load(Ordering::SeqCst), 1);

    dbos.shutdown().await;
}

/// Attributes are replaced rather than merged, cleared by `None`, and searchable by containment.
#[tokio::test]
async fn attributes_are_replaced_and_can_be_searched() {
    use dbos::sysdb::types::WorkflowFilter;

    let db = test_database().await;
    let dbos = DBOS::new(config("attributes-app", &db));
    let workflow = dbos
        .register_workflow("tagged", |()| async move { Ok::<u32, Error>(0) })
        .unwrap();
    dbos.launch().await.expect("launch failed");

    let id = "carries-tags";
    workflow
        .run_with(
            (),
            dbos::RunOptions {
                workflow_id: Some(id),
                ..dbos::RunOptions::default()
            },
        )
        .await
        .expect("the workflow failed");

    let tags = serde_json::json!({ "tenant": "acme", "tier": "gold" });
    dbos.update_workflow_attributes(id, tags.as_object())
        .await
        .expect("update failed");

    // Containment, not equality: one key out of two matches.
    let found = dbos
        .list_workflows(&WorkflowFilter {
            attributes: Some(r#"{"tenant":"acme"}"#),
            ..WorkflowFilter::default()
        })
        .await
        .expect("listing failed");
    assert_eq!(
        found
            .iter()
            .map(|w| w.workflow_id.as_str())
            .collect::<Vec<_>>(),
        [id],
    );

    // A replacement, not a merge: the key that is not sent again is gone.
    let fewer = serde_json::json!({ "tenant": "acme" });
    dbos.update_workflow_attributes(id, fewer.as_object())
        .await
        .expect("update failed");
    let after_replacement = dbos
        .list_workflows(&WorkflowFilter {
            attributes: Some(r#"{"tier":"gold"}"#),
            ..WorkflowFilter::default()
        })
        .await
        .expect("listing failed");
    assert!(
        after_replacement.is_empty(),
        "the replaced attributes were merged instead"
    );

    // And `None` clears them.
    dbos.update_workflow_attributes(id, None)
        .await
        .expect("clear failed");
    assert!(
        reader(&db)
            .await
            .get_workflow(id)
            .await
            .expect("read failed")
            .expect("the row is missing")
            .attributes
            .is_none(),
        "clearing left the attributes behind"
    );

    dbos.shutdown().await;
}

/// **A merge adds keys and keeps the rest**, from outside a workflow and from inside one, where it
/// is a step recorded under the same name as a replacement.
#[tokio::test]
async fn attributes_are_merged_from_outside_and_inside_a_workflow() {
    let db = test_database().await;
    let dbos = DBOS::new(config("merge-attributes-app", &db));
    let target = dbos
        .register_workflow("target", |()| async move { Ok::<u32, Error>(0) })
        .unwrap();
    let merger = {
        let instance = dbos.clone();
        dbos.register_workflow("merger", move |target_id: String| {
            let instance = instance.clone();
            async move {
                let reviewed = serde_json::json!({ "reviewed": true });
                instance
                    .merge_workflow_attributes(&target_id, reviewed.as_object().unwrap())
                    .await?;
                Ok::<_, Error>(())
            }
        })
        .unwrap()
    };
    dbos.launch().await.expect("launch failed");

    let id = "merged-into";
    target
        .run_with(
            (),
            dbos::RunOptions {
                workflow_id: Some(id),
                ..dbos::RunOptions::default()
            },
        )
        .await
        .expect("the workflow failed");
    let attributes = || async {
        let read = reader(&db).await.get_workflow(id).await.unwrap().unwrap();
        serde_json::from_str::<serde_json::Value>(&read.attributes.unwrap()).unwrap()
    };

    let tags = serde_json::json!({ "tenant": "acme", "tier": "gold" });
    dbos.merge_workflow_attributes(id, tags.as_object().unwrap())
        .await
        .expect("merge failed");
    let tier = serde_json::json!({ "tier": "silver" });
    dbos.merge_workflow_attributes(id, tier.as_object().unwrap())
        .await
        .expect("merge failed");
    assert_eq!(
        attributes().await,
        serde_json::json!({ "tenant": "acme", "tier": "silver" })
    );

    let handle = merger
        .start(id.to_owned())
        .await
        .expect("the merger did not start");
    let merger_id = handle.workflow_id().to_owned();
    handle.result().await.expect("the merger failed");
    assert_eq!(
        attributes().await,
        serde_json::json!({ "tenant": "acme", "tier": "silver", "reviewed": true })
    );
    let steps: Vec<String> = dbos
        .list_workflow_steps(&merger_id)
        .await
        .expect("step listing failed")
        .into_iter()
        .map(|step| step.step_name)
        .collect();
    assert_eq!(steps, ["DBOS.updateWorkflowAttributes"]);

    dbos.shutdown().await;
}

/// **An attribute update from inside a workflow on an id no workflow has is refused, and the
/// refusal is the step's recorded outcome**: a replay refuses again even once a workflow with that
/// id exists.
#[tokio::test]
async fn an_attribute_update_on_a_missing_workflow_is_refused_and_replayed() {
    let db = test_database().await;
    let dbos = DBOS::new(config("missing-attributes-app", &db));
    let target = dbos
        .register_workflow("target", |()| async move { Ok::<u32, Error>(0) })
        .unwrap();
    let tagger = {
        let instance = dbos.clone();
        dbos.register_workflow("tagger", move |target_id: String| {
            let instance = instance.clone();
            async move {
                let tags = serde_json::json!({ "tagged": true });
                // The refusal is the answer this workflow reports, not a failure of its own.
                let refused = instance
                    .merge_workflow_attributes(&target_id, tags.as_object().unwrap())
                    .await
                    .is_err_and(|error| {
                        matches!(
                            error,
                            Error::SystemDatabase(dbos::sysdb::Error::NonExistentWorkflow { .. })
                        )
                    });
                Ok::<_, Error>(refused)
            }
        })
        .unwrap()
    };
    dbos.launch().await.expect("launch failed");

    let missing = "not-yet-a-workflow";
    let handle = tagger
        .start(missing.to_owned())
        .await
        .expect("the tagger did not start");
    let tagger_id = handle.workflow_id().to_owned();
    assert!(handle.result().await.expect("the tagger failed"));
    let steps = reader(&db)
        .await
        .list_workflow_steps(&tagger_id, true, None, None, None)
        .await
        .unwrap();
    assert_eq!(
        steps
            .iter()
            .map(|step| (step.step_name.as_str(), step.error.is_some()))
            .collect::<Vec<_>>(),
        [("DBOS.updateWorkflowAttributes", true)]
    );

    // The id exists now, so only the record can answer a replay with the refusal.
    target
        .run_with(
            (),
            dbos::RunOptions {
                workflow_id: Some(missing),
                ..dbos::RunOptions::default()
            },
        )
        .await
        .expect("the target failed");
    let replayed = dbos
        .fork::<bool, EngineOnly>(&tagger_id, 1)
        .await
        .expect("fork failed")
        .result()
        .await
        .expect("the replay failed");
    assert!(
        replayed,
        "the replay merged into the workflow that exists now"
    );
    assert!(
        reader(&db)
            .await
            .get_workflow(missing)
            .await
            .unwrap()
            .unwrap()
            .attributes
            .is_none(),
        "the replay wrote the attributes"
    );

    dbos.shutdown().await;
}

/// **A management call made from inside a workflow is a step of that workflow.**
///
/// Each call is checkpointed under its `DBOS.*` name, so a replay reads back what the first run
/// did instead of acting again.
#[tokio::test]
async fn management_calls_from_inside_a_workflow_are_recorded_as_steps() {
    let db = test_database().await;
    let dbos = DBOS::new(config("management-step-app", &db));
    let target = dbos
        .register_workflow("target", |()| async move { Ok::<u32, Error>(1) })
        .unwrap();
    let operator = dbos
        .register_workflow("operator", {
            let dbos = dbos.clone();
            move |id: String| {
                let dbos = dbos.clone();
                async move {
                    dbos.cancel(&id).await?;
                    let rows = dbos
                        .list_workflows(&WorkflowFilter {
                            workflow_ids: vec![&id],
                            ..WorkflowFilter::default()
                        })
                        .await?;
                    Ok::<usize, Error>(rows.len())
                }
            }
        })
        .unwrap();
    dbos.launch().await.expect("launch failed");

    // The target sits on a queue nothing polls, so it is there to be cancelled.
    let target_id = "cancelled-from-inside";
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

    let operator_id = "the-operator";
    let seen = operator
        .run_with(
            target_id.to_owned(),
            dbos::RunOptions {
                workflow_id: Some(operator_id),
                ..Default::default()
            },
        )
        .await
        .expect("the operator workflow failed");
    assert_eq!(
        seen, 1,
        "the listing did not see the workflow it filtered on"
    );

    let reader = reader(&db).await;
    assert_eq!(
        reader
            .get_workflow(target_id)
            .await
            .expect("read failed")
            .expect("the row is missing")
            .status,
        WorkflowState::Cancelled,
    );

    let steps = reader
        .list_workflow_steps(operator_id, true, None, None, None)
        .await
        .expect("read failed");
    let recorded: Vec<(i32, &str)> = steps
        .iter()
        .map(|s| (s.step_id, s.step_name.as_str()))
        .collect();
    assert_eq!(
        recorded,
        [(0, "DBOS.cancelWorkflow"), (1, "DBOS.listWorkflows")],
        "the management calls were not checkpointed under the library's names",
    );

    dbos.shutdown().await;
}

/// **A management call's checkpoint is in the configured serializer, and replays by its tag.**
///
/// A listing is the system database's own value, but only this SDK replays it, so it is written
/// the way a step's output is: `rust_serde` by default, under that tag. A checkpoint tagged
/// `portable_json`, as listings were before, still replays, because the built-in encodings are
/// always readable.
///
/// The fork is what replays it, and the status in the result is what tells a replay from a re-run:
/// the first run listed itself while `PENDING`, and a re-run would find it `SUCCESS`.
#[tokio::test]
async fn a_management_checkpoint_is_in_the_configured_serializer_and_replays_by_its_tag() {
    let db = test_database().await;
    let dbos = DBOS::new(config("management-codec-app", &db));
    let lister = dbos
        .register_workflow("lister", {
            let dbos = dbos.clone();
            move |id: String| {
                let dbos = dbos.clone();
                async move {
                    let rows = dbos
                        .list_workflows(&WorkflowFilter {
                            workflow_ids: vec![&id],
                            ..WorkflowFilter::default()
                        })
                        .await?;
                    Ok::<Vec<WorkflowState>, Error>(rows.into_iter().map(|r| r.status).collect())
                }
            }
        })
        .unwrap();
    dbos.launch().await.expect("launch failed");

    let id = "the-lister";
    let seen = lister
        .run_with(
            id.to_owned(),
            dbos::RunOptions {
                workflow_id: Some(id),
                ..Default::default()
            },
        )
        .await
        .expect("the lister failed");
    assert_eq!(seen, [WorkflowState::Pending]);

    let steps = reader(&db)
        .await
        .list_workflow_steps(id, true, None, None, None)
        .await
        .expect("read failed");
    assert_eq!(steps.len(), 1, "{steps:?}");
    assert_eq!(steps[0].step_name, "DBOS.listWorkflows");
    assert_eq!(
        steps[0].serialization.as_deref(),
        Some("rust_serde"),
        "the listing was not written in the configured serializer"
    );

    // As a listing was tagged before it went through the configured serializer.
    sqlx::query(
        r#"UPDATE "dbos"."operation_outputs" SET serialization = 'portable_json'
           WHERE workflow_uuid = $1 AND function_id = 0"#,
    )
    .bind(id)
    .execute(&db.pool().await)
    .await
    .expect("retag failed");

    let forked = dbos
        .fork::<Vec<WorkflowState>, EngineOnly>(id, 1)
        .await
        .expect("fork failed");
    assert_eq!(
        forked.result().await.expect("the fork failed"),
        [WorkflowState::Pending],
        "the fork re-ran the listing instead of replaying the portable_json checkpoint"
    );

    // A tag this process cannot read fails the replay as it would on any step's checkpoint.
    sqlx::query(
        r#"UPDATE "dbos"."operation_outputs" SET serialization = 'pickle'
           WHERE workflow_uuid = $1 AND function_id = 0"#,
    )
    .bind(id)
    .execute(&db.pool().await)
    .await
    .expect("retag failed");
    let unreadable = dbos
        .fork::<Vec<WorkflowState>, EngineOnly>(id, 1)
        .await
        .expect("fork failed");
    match tokio::time::timeout(Duration::from_secs(60), unreadable.result()).await {
        Ok(Err(Error::UnknownSerialization { name })) => assert_eq!(name, "pickle"),
        other => panic!("expected UnknownSerialization, got {other:?}"),
    }

    dbos.shutdown().await;
}

/// **A replayed fork hands back the id it recorded rather than forking again.**
///
/// The case that makes this more than bookkeeping: a fork generates a new workflow id, so a
/// replay without a checkpoint would write a second fork under a second id — work run twice, and
/// an id the first execution never saw.
///
/// Replay has to come from recovery. Running the operator a second time under its own id is not
/// one: the row is `SUCCESS` by then, the submission does not claim it, and the second call joins
/// the finished row and hands back its output without ever entering the function — which passes
/// whether or not the fork is checkpointed. So the operator is killed mid-flight instead, after
/// the fork is recorded, and the next launch is what replays it.
#[tokio::test]
async fn a_replayed_fork_returns_the_id_it_recorded_and_does_not_fork_again() {
    let db = test_database().await;
    let reader = reader(&db).await;
    let original_id = "the-source";
    let operator_id = "the-forker";

    let forks_of_source = || async {
        let mut ids: Vec<String> = reader
            .list_workflows(&WorkflowFilter::default(), None)
            .await
            .expect("read failed")
            .into_iter()
            .filter(|row| row.forked_from.as_deref() == Some(original_id))
            .map(|row| row.workflow_id)
            .collect();
        ids.sort();
        ids
    };

    // First process: the operator forks, its fork is checkpointed, and it is killed before it can
    // finish — so the row is left mid-flight for recovery to pick up.
    {
        let dbos = DBOS::new(config("management-replay-app", &db));
        let target = dbos
            .register_workflow("forked_target", |()| async move { Ok::<u32, Error>(7) })
            .unwrap();
        let operator = dbos
            .register_workflow("forking_operator", {
                let dbos = dbos.clone();
                move |source: String| {
                    let dbos = dbos.clone();
                    async move {
                        let fork = dbos.fork::<u32, EngineOnly>(&source, 0).await?;
                        let forked_id = fork.workflow_id().to_owned();
                        // Long enough that shutdown lands after the fork is recorded.
                        tokio::time::sleep(Duration::from_secs(30)).await;
                        Ok::<String, Error>(forked_id)
                    }
                }
            })
            .unwrap();
        dbos.launch().await.expect("launch failed");

        target
            .run_with(
                (),
                dbos::RunOptions {
                    workflow_id: Some(original_id),
                    ..Default::default()
                },
            )
            .await
            .expect("the source failed");
        operator
            .start_with(
                original_id.to_owned(),
                StartOptions {
                    workflow_id: Some(operator_id),
                    ..StartOptions::default()
                },
            )
            .await
            .expect("start failed");

        let deadline = std::time::Instant::now() + Duration::from_secs(20);
        loop {
            let steps = reader
                .list_workflow_steps(operator_id, false, None, None, None)
                .await
                .expect("read failed");
            if !steps.is_empty() {
                assert_eq!(steps[0].step_name, "DBOS.forkWorkflow");
                break;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "the fork was never recorded"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        dbos.shutdown().await;
    }

    let first = forks_of_source().await;
    assert_eq!(first.len(), 1, "the first execution forked once: {first:?}");

    // Second process: recovery replays the operator, which must take the id off its checkpoint
    // rather than forking the source a second time.
    let dbos = DBOS::new(config("management-replay-app", &db));
    let target = dbos
        .register_workflow("forked_target", |()| async move { Ok::<u32, Error>(7) })
        .unwrap();
    let operator = dbos
        .register_workflow("forking_operator", {
            let dbos = dbos.clone();
            move |source: String| {
                let dbos = dbos.clone();
                async move {
                    let fork = dbos.fork::<u32, EngineOnly>(&source, 0).await?;
                    Ok::<String, Error>(fork.workflow_id().to_owned())
                }
            }
        })
        .unwrap();
    dbos.launch().await.expect("launch failed");
    drop((target, operator));

    let deadline = std::time::Instant::now() + Duration::from_secs(20);
    let output = loop {
        let row = reader
            .get_workflow(operator_id)
            .await
            .expect("read failed")
            .expect("the row is missing");
        if row.status == WorkflowState::Success {
            break row.output.expect("a successful workflow has an output");
        }
        assert!(
            std::time::Instant::now() < deadline,
            "the replayed operator did not finish; status {:?}",
            row.status
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    };

    assert!(
        output.contains(&first[0]),
        "the replay returned {output} rather than the id it recorded, {}",
        first[0],
    );
    assert_eq!(
        forks_of_source().await,
        first,
        "the replay forked the source a second time",
    );

    dbos.shutdown().await;
}

/// **A resume refused because the workflow does not exist replays as the same refusal once it
/// does.**
///
/// The workflow branches on the refusal. Recorded, the replay takes the same branch; unrecorded,
/// it would resume the workflow that has since appeared.
#[tokio::test]
async fn a_refused_resume_replays_its_refusal_after_the_workflow_appears() {
    let db = test_database().await;
    let dbos = DBOS::new(config("refused-resume-app", &db));
    let target = dbos
        .register_workflow("late-target", |()| async move { Ok::<u32, Error>(7) })
        .unwrap();
    let operator = dbos
        .register_workflow("resuming-operator", {
            let dbos = dbos.clone();
            move |missing: String| {
                let dbos = dbos.clone();
                async move {
                    match dbos.resume::<u32, EngineOnly>(&missing).await {
                        Ok(_) => Ok::<_, Error>("resumed".to_owned()),
                        Err(Error::SystemDatabase(dbos::sysdb::Error::NonExistentWorkflow {
                            ..
                        })) => Ok("missing".to_owned()),
                        Err(e) => Err(e),
                    }
                }
            }
        })
        .unwrap();
    dbos.launch().await.expect("launch failed");

    let first = operator
        .run_with(
            "late-arrival".to_owned(),
            dbos::RunOptions {
                workflow_id: Some("resuming-operator-run"),
                ..Default::default()
            },
        )
        .await
        .expect("the first run failed");
    assert_eq!(first, "missing");

    let steps = reader(&db)
        .await
        .list_workflow_steps("resuming-operator-run", true, None, None, None)
        .await
        .unwrap();
    assert_eq!(steps.len(), 1, "{steps:?}");
    assert_eq!(steps[0].step_name, "DBOS.resumeWorkflow");
    assert!(
        steps[0].error.is_some() && steps[0].output.is_none(),
        "the refusal is recorded as the step's error: {:?}",
        steps[0]
    );

    // The workflow now exists. A fork from the second step copies the resume's checkpoint, so
    // the resume replays, and must give back its refusal rather than resume it.
    target
        .run_with(
            (),
            dbos::RunOptions {
                workflow_id: Some("late-arrival"),
                ..Default::default()
            },
        )
        .await
        .expect("the late arrival failed");
    let forked = dbos
        .fork::<String, EngineOnly>("resuming-operator-run", 1)
        .await
        .expect("fork failed");
    assert_eq!(
        forked.result().await.expect("the replay failed"),
        "missing",
        "the replay took a different branch from the run it replayed"
    );

    dbos.shutdown().await;
}

/// **A workflow cannot delete itself, and is told so.**
///
/// From inside a workflow the delete is a step, and the step's checkpoint lands in
/// `operation_outputs` in the same transaction — for the `workflow_status` row the delete has just
/// removed. Allowed, it would leave an orphan checkpoint and a workflow running with no row to
/// finish on.
#[tokio::test]
async fn a_workflow_cannot_delete_itself() {
    let db = test_database().await;
    let dbos = DBOS::new(config("self-delete-app", &db));
    let deleter = dbos
        .register_workflow("self-deleter", {
            let dbos = dbos.clone();
            move |own_id: String| {
                let dbos = dbos.clone();
                async move {
                    dbos.delete(&own_id).await?;
                    Ok::<(), Error>(())
                }
            }
        })
        .unwrap();
    dbos.launch().await.expect("launch failed");

    let id = "deletes-itself";
    let error = deleter
        .run_with(
            id.to_owned(),
            dbos::RunOptions {
                workflow_id: Some(id),
                ..Default::default()
            },
        )
        .await
        .expect_err("the workflow deleted itself");
    let message = error.to_string();
    assert!(
        message.contains("cannot delete itself"),
        "the refusal did not reach the caller: {message}",
    );

    assert!(
        reader(&db)
            .await
            .get_workflow(id)
            .await
            .expect("read failed")
            .is_some(),
        "the row went even though the delete was refused",
    );

    dbos.shutdown().await;
}

/// **Nor an ancestor, when the tree it names is the one it is standing in.**
///
/// The caller is not named in the call at all — it arrives in the target set from the descendant
/// walk — so the check has to be on the expanded set rather than on the ids the caller passed.
#[tokio::test]
async fn a_workflow_cannot_delete_an_ancestors_tree() {
    let db = test_database().await;
    let dbos = DBOS::new(config("ancestor-delete-app", &db));
    let child = dbos
        .register_workflow("deleting-child", {
            let dbos = dbos.clone();
            move |root: String| {
                let dbos = dbos.clone();
                async move { dbos.delete_all(&[&root], Children::Include).await }
            }
        })
        .unwrap();
    let parent = dbos
        .register_workflow("deleted-parent", {
            move |root: String| {
                let child = child.clone();
                async move { child.run(root).await }
            }
        })
        .unwrap();
    dbos.launch().await.expect("launch failed");

    let root = "the-ancestor";
    let error = parent
        .run_with(
            root.to_owned(),
            dbos::RunOptions {
                workflow_id: Some(root),
                ..Default::default()
            },
        )
        .await
        .expect_err("the child deleted the tree it was in");
    let message = error.to_string();
    assert!(
        message.contains("cannot delete itself"),
        "the refusal did not reach the caller: {message}",
    );

    assert!(
        reader(&db)
            .await
            .get_workflow(root)
            .await
            .expect("read failed")
            .is_some(),
        "the ancestor went even though the delete was refused",
    );

    dbos.shutdown().await;
}

/// **A workflow can't cancel or resume itself, and is told so before anything runs.** Both
/// would clear its own owner token, so its next write would be refused and it would wait for an
/// outcome nobody computes. Refused, the workflow can catch the error and go on, and finishes.
#[tokio::test]
async fn a_workflow_cannot_cancel_or_resume_itself() {
    let db = test_database().await;
    let dbos = DBOS::new(config("self-cancel-app", &db));
    let workflow = dbos
        .register_workflow("self-targeting", {
            let dbos = dbos.clone();
            move |own_id: String| {
                let dbos = dbos.clone();
                async move {
                    let cancelled = dbos
                        .cancel(&own_id)
                        .await
                        .expect_err("the workflow cancelled itself")
                        .to_string();
                    let resumed = dbos
                        .resume::<(), Error>(&own_id)
                        .await
                        .expect_err("the workflow resumed itself")
                        .to_string();
                    Ok::<_, Error>((cancelled, resumed))
                }
            }
        })
        .unwrap();
    dbos.launch().await.expect("launch failed");

    let id = "targets-itself";
    let (cancelled, resumed) = tokio::time::timeout(
        Duration::from_secs(10),
        workflow.run_with(
            id.to_owned(),
            dbos::RunOptions {
                workflow_id: Some(id),
                ..Default::default()
            },
        ),
    )
    .await
    .expect("the workflow never finished")
    .expect("the workflow failed");
    assert!(cancelled.contains("cannot cancel itself"), "{cancelled}");
    assert!(resumed.contains("cannot resume itself"), "{resumed}");
    let row = reader(&db).await.get_workflow(id).await.unwrap().unwrap();
    assert_eq!(row.status, WorkflowState::Success);

    dbos.shutdown().await;
}

/// **Nor from inside one of its steps**, where the call records nothing of its own: the step's
/// record would be refused, and a resume would have every new execution run the step again and
/// resume itself again, forever.
#[tokio::test]
async fn a_step_cannot_cancel_or_resume_its_own_workflow() {
    let db = test_database().await;
    let dbos = DBOS::new(config("step-self-cancel-app", &db));
    let workflow = dbos
        .register_workflow("step-self-targeting", {
            let dbos = dbos.clone();
            move |own_id: String| {
                let dbos = dbos.clone();
                async move {
                    dbos::step("kick", || {
                        let (dbos, own_id) = (dbos.clone(), own_id.clone());
                        async move {
                            let cancelled = dbos
                                .cancel(&own_id)
                                .await
                                .expect_err("the step cancelled its workflow")
                                .to_string();
                            let resumed = dbos
                                .resume::<(), Error>(&own_id)
                                .await
                                .expect_err("the step resumed its workflow")
                                .to_string();
                            Ok::<_, Error>((cancelled, resumed))
                        }
                    })
                    .await
                }
            }
        })
        .unwrap();
    dbos.launch().await.expect("launch failed");

    let id = "step-targets-its-workflow";
    let (cancelled, resumed) = tokio::time::timeout(
        Duration::from_secs(10),
        workflow.run_with(
            id.to_owned(),
            dbos::RunOptions {
                workflow_id: Some(id),
                ..Default::default()
            },
        ),
    )
    .await
    .expect("the workflow never finished")
    .expect("the workflow failed");
    assert!(cancelled.contains("cannot cancel itself"), "{cancelled}");
    assert!(resumed.contains("cannot resume itself"), "{resumed}");
    let row = reader(&db).await.get_workflow(id).await.unwrap().unwrap();
    assert_eq!(row.status, WorkflowState::Success);

    dbos.shutdown().await;
}

/// **Nor cancel an ancestor's tree it is inside**, which reaches it through the cascade rather
/// than by name.
#[tokio::test]
async fn a_workflow_cannot_cancel_an_ancestors_tree() {
    let db = test_database().await;
    let dbos = DBOS::new(config("ancestor-cancel-app", &db));
    let child = dbos
        .register_workflow("cancelling-child", {
            let dbos = dbos.clone();
            move |root: String| {
                let dbos = dbos.clone();
                async move {
                    Ok::<_, Error>(
                        dbos.cancel_all(&[&root], Children::Include)
                            .await
                            .expect_err("the child cancelled the tree it was in")
                            .to_string(),
                    )
                }
            }
        })
        .unwrap();
    let parent = dbos
        .register_workflow("cancelled-parent", {
            move |root: String| {
                let child = child.clone();
                async move { child.run(root).await }
            }
        })
        .unwrap();
    dbos.launch().await.expect("launch failed");

    let root = "the-cancelled-ancestor";
    let message = tokio::time::timeout(
        Duration::from_secs(10),
        parent.run_with(
            root.to_owned(),
            dbos::RunOptions {
                workflow_id: Some(root),
                ..Default::default()
            },
        ),
    )
    .await
    .expect("the workflow never finished")
    .expect("the workflow failed");
    assert!(
        message.contains("cannot cancel the tree of the-cancelled-ancestor"),
        "{message}"
    );
    let row = reader(&db).await.get_workflow(root).await.unwrap().unwrap();
    assert_eq!(row.status, WorkflowState::Success);

    dbos.shutdown().await;
}

/// **A refusal is the call's recorded answer**, so a replay raises it again from the checkpoint
/// rather than deciding it afresh. A fork from the step after the refused cancel replays it: the
/// fork is a different workflow, so deciding afresh would let it cancel the original.
#[tokio::test]
async fn a_refused_self_cancel_is_recorded_and_replayed() {
    let db = test_database().await;
    let dbos = DBOS::new(config("refusal-replay-app", &db));
    let workflow = dbos
        .register_workflow("refused-then-on", {
            let dbos = dbos.clone();
            move |own_id: String| {
                let dbos = dbos.clone();
                async move {
                    let refused = dbos
                        .cancel(&own_id)
                        .await
                        .expect_err("the workflow cancelled itself")
                        .to_string();
                    let after = dbos::step("after", || async { Ok::<_, Error>(7u32) }).await?;
                    Ok::<_, Error>((refused, after))
                }
            }
        })
        .unwrap();
    dbos.launch().await.expect("launch failed");

    let id = "refused-and-recorded";
    let original = workflow
        .run_with(
            id.to_owned(),
            dbos::RunOptions {
                workflow_id: Some(id),
                ..Default::default()
            },
        )
        .await
        .expect("the workflow failed");
    let steps = dbos.list_workflow_steps(id).await.unwrap();
    assert_eq!(steps.len(), 2, "{steps:?}");
    assert!(
        steps[0].error.is_some(),
        "the refusal is recorded: {steps:?}"
    );
    assert_eq!(
        (steps[1].step_id, steps[1].step_name.as_str()),
        (1, "after")
    );

    let forked = dbos
        .fork::<(String, u32), Error>(id, 1)
        .await
        .expect("fork failed");
    let replayed = tokio::time::timeout(Duration::from_secs(10), forked.result())
        .await
        .expect("the fork never finished")
        .expect("the fork failed");
    assert_eq!(replayed, original, "the fork replays the recorded refusal");
    let row = reader(&db).await.get_workflow(id).await.unwrap().unwrap();
    assert_eq!(row.status, WorkflowState::Success, "nothing cancelled it");

    dbos.shutdown().await;
}

/// **A refused self-delete is the delete's recorded answer too**, decided inside the step from a
/// walk taken there. A fork from the step after it replays the refusal: the fork is a different
/// workflow, so deciding afresh would let it delete the original.
#[tokio::test]
async fn a_refused_self_delete_is_recorded_and_replayed() {
    let db = test_database().await;
    let dbos = DBOS::new(config("delete-refusal-replay-app", &db));
    let workflow = dbos
        .register_workflow("delete-refused-then-on", {
            let dbos = dbos.clone();
            move |own_id: String| {
                let dbos = dbos.clone();
                async move {
                    let refused = dbos
                        .delete_all(&[&own_id], Children::Include)
                        .await
                        .expect_err("the workflow deleted itself")
                        .to_string();
                    let after = dbos::step("after", || async { Ok::<_, Error>(7u32) }).await?;
                    Ok::<_, Error>((refused, after))
                }
            }
        })
        .unwrap();
    dbos.launch().await.expect("launch failed");

    let id = "delete-refused-and-recorded";
    let original = workflow
        .run_with(
            id.to_owned(),
            dbos::RunOptions {
                workflow_id: Some(id),
                ..Default::default()
            },
        )
        .await
        .expect("the workflow failed");
    assert!(original.0.contains("cannot delete itself"), "{original:?}");
    let steps = dbos.list_workflow_steps(id).await.unwrap();
    assert_eq!(steps.len(), 2, "{steps:?}");
    assert!(
        steps[0].error.is_some(),
        "the refusal is recorded: {steps:?}"
    );

    let forked = dbos
        .fork::<(String, u32), Error>(id, 1)
        .await
        .expect("fork failed");
    let replayed = tokio::time::timeout(Duration::from_secs(10), forked.result())
        .await
        .expect("the fork never finished")
        .expect("the fork failed");
    assert_eq!(replayed, original, "the fork replays the recorded refusal");
    assert!(
        reader(&db).await.get_workflow(id).await.unwrap().is_some(),
        "the fork deleted the original"
    );

    dbos.shutdown().await;
}

/// **The cascade is refused from further down too**, through a grandparent, from inside a step,
/// and when the caller is one of several ids named. Each refusal comes before anything moves, so
/// the other ids named alongside are left as they were: one held `DELAYED`, which a cancel would
/// move, and one already `CANCELLED`, which a resume would.
#[tokio::test]
async fn self_targeting_is_refused_through_any_ancestor_and_among_other_ids() {
    let db = test_database().await;
    let dbos = DBOS::new(config("self-target-cases-app", &db));
    let bystander = dbos
        .register_workflow("bystander", |(): ()| async { Ok::<_, Error>(()) })
        .unwrap();
    let grandchild = dbos
        .register_workflow("targeting-grandchild", {
            let dbos = dbos.clone();
            move |(own_id, root, held, stopped): (String, String, String, String)| {
                let dbos = dbos.clone();
                async move {
                    let tree = dbos
                        .cancel_all(&[&root], Children::Include)
                        .await
                        .expect_err("the grandchild cancelled its grandparent's tree")
                        .to_string();
                    let in_step = dbos::step("kick", || {
                        let (dbos, root) = (dbos.clone(), root.clone());
                        async move {
                            Ok::<_, Error>(
                                dbos.cancel_all(&[&root], Children::Include)
                                    .await
                                    .expect_err("a step cancelled its grandparent's tree")
                                    .to_string(),
                            )
                        }
                    })
                    .await?;
                    let among = dbos
                        .cancel_all(&[&held, &own_id], Children::Skip)
                        .await
                        .expect_err("the grandchild cancelled itself among others")
                        .to_string();
                    let resumed = dbos
                        .resume_all::<(), Error>(&[&stopped, &own_id], ResumeOptions::default())
                        .await
                        .expect_err("the grandchild resumed itself among others")
                        .to_string();
                    Ok::<_, Error>(vec![tree, in_step, among, resumed])
                }
            }
        })
        .unwrap();
    let child = dbos
        .register_workflow("middle-child", {
            move |(root, held, stopped): (String, String, String)| {
                let grandchild = grandchild.clone();
                async move {
                    let own = format!("{root}-grandchild");
                    grandchild
                        .run_with(
                            (own.clone(), root, held, stopped),
                            dbos::RunOptions {
                                workflow_id: Some(&own),
                                ..Default::default()
                            },
                        )
                        .await
                }
            }
        })
        .unwrap();
    let root_workflow = dbos
        .register_workflow("the-grandparent", {
            move |(root, held, stopped): (String, String, String)| {
                let child = child.clone();
                async move { child.run((root, held, stopped)).await }
            }
        })
        .unwrap();
    dbos.launch().await.expect("launch failed");
    dbos.register_queue(
        "held-bystanders",
        dbos::QueueOptions::default(),
        dbos::QueueConflict::UpdateIfLatestVersion,
    )
    .await
    .expect("registration failed");

    // Far enough out that neither is released while the test runs.
    let (held, stopped) = ("a-held-bystander", "a-stopped-bystander");
    for id in [held, stopped] {
        bystander
            .start_with(
                (),
                StartOptions {
                    workflow_id: Some(id),
                    queue: Some(QueueRequest {
                        delay: Some(Duration::from_secs(3600)),
                        ..QueueRequest::new("held-bystanders")
                    }),
                    ..StartOptions::default()
                },
            )
            .await
            .expect("enqueue failed");
    }
    dbos.cancel(stopped).await.expect("cancel failed");
    let root = "the-grandparent-root";
    let messages = tokio::time::timeout(
        Duration::from_secs(10),
        root_workflow.run_with(
            (root.to_owned(), held.to_owned(), stopped.to_owned()),
            dbos::RunOptions {
                workflow_id: Some(root),
                ..Default::default()
            },
        ),
    )
    .await
    .expect("the workflow never finished")
    .expect("the workflow failed");
    let tree = format!("cannot cancel the tree of {root}");
    assert!(messages[0].contains(&tree), "{messages:?}");
    assert!(messages[1].contains(&tree), "{messages:?}");
    assert!(messages[2].contains("cannot cancel itself"), "{messages:?}");
    assert!(messages[3].contains("cannot resume itself"), "{messages:?}");
    for (id, status) in [
        (root, WorkflowState::Success),
        (held, WorkflowState::Delayed),
        (stopped, WorkflowState::Cancelled),
    ] {
        let row = reader(&db).await.get_workflow(id).await.unwrap().unwrap();
        assert_eq!(row.status, status, "{id} was moved");
    }

    dbos.shutdown().await;
}

/// **A client's cancel of the very workflow running it is not refused**: the cancel lands. The
/// call is a step of that workflow, and its record is refused because the workflow is now
/// cancelled, so the call reports [`Error::WorkflowCancelled`] and the workflow stops there,
/// with nothing recorded.
#[tokio::test]
async fn a_client_inside_a_workflow_may_cancel_that_workflow() {
    let db = test_database().await;
    let dbos = DBOS::new(config("client-self-cancel-app", &db));
    let client = Client::connect(ClientConfig {
        app_name: Some("client-self-cancel-app".to_owned()),
        ..ClientConfig::new(db.url())
    })
    .await
    .expect("connect failed");
    let answer = Arc::new(Mutex::new(None));
    let workflow = dbos
        .register_workflow("cancelled-by-its-client", {
            let answer = Arc::clone(&answer);
            move |own_id: String| {
                let (client, answer) = (client.clone(), Arc::clone(&answer));
                async move {
                    let cancelled = client.cancel(&own_id).await;
                    let stopped = matches!(
                        &cancelled,
                        Err(Error::WorkflowCancelled { workflow_id }) if *workflow_id == own_id
                    );
                    *answer.lock().unwrap() = Some(stopped);
                    cancelled?;
                    dbos::step("after", || async { Ok::<_, Error>(()) }).await
                }
            }
        })
        .unwrap();
    dbos.launch().await.expect("launch failed");

    let id = "cancelled-by-its-own-client";
    let outcome = tokio::time::timeout(
        Duration::from_secs(10),
        workflow.run_with(
            id.to_owned(),
            dbos::RunOptions {
                workflow_id: Some(id),
                ..Default::default()
            },
        ),
    )
    .await
    .expect("the workflow never finished");
    assert_eq!(
        *answer.lock().unwrap(),
        Some(true),
        "the client's cancel did not report its own workflow cancelled"
    );
    assert!(
        outcome.is_err(),
        "the cancelled workflow finished: {outcome:?}"
    );
    let reader = reader(&db).await;
    let row = reader.get_workflow(id).await.unwrap().unwrap();
    assert_eq!(row.status, WorkflowState::Cancelled);
    assert!(
        reader
            .list_workflow_steps(id, true, None, None, None)
            .await
            .unwrap()
            .is_empty(),
        "a step was recorded for a cancelled workflow"
    );

    dbos.shutdown().await;
}

/// A management call through another instance, from inside a workflow, is refused.
///
/// The third place [`Error::WrongInstance`] is reachable from, and it is here for the reason the
/// other two are: the step id comes from *this* workflow's counter while the checkpoint is written
/// through the other instance's system database, landing where the workflow that allocated it
/// cannot see it — usually as an orphan, since the other instance's database has no such
/// workflow. `DBOS::get_event` refuses the same combination, and
/// `WorkflowRef::parent` refuses it for starting a child.
///
/// The second half of the test is the leaf rule: from inside a *step* nothing is checkpointed, so
/// the two halves are never combined and there is nothing to refuse.
#[tokio::test]
async fn management_through_another_instance_from_inside_a_workflow_is_refused() {
    let db = test_database().await;
    let other = DBOS::new(config("other-management-app", &db));
    let owner = DBOS::new(config("owner-management-app", &db));

    let target = owner
        .register_workflow("target", |()| async move { Ok::<u32, Error>(1) })
        .unwrap();

    // A write, a fork and a handle's read, so each kind of call meets the guard in
    // `StepPlacement::of`.
    let cancels_through_other = {
        let other = other.clone();
        owner
            .register_workflow("cancels_through_other", move |id: String| {
                let other = other.clone();
                async move {
                    other.cancel(&id).await?;
                    Ok::<u32, Error>(1)
                }
            })
            .unwrap()
    };
    let forks_through_other = {
        let other = other.clone();
        owner
            .register_workflow("forks_through_other", move |id: String| {
                let other = other.clone();
                async move {
                    let handle = other
                        .fork_with::<u32, EngineOnly>(
                            Fork {
                                forked_id: Some("refused-fork"),
                                ..Fork::new(&id, 0)
                            },
                            ForkOptions::default(),
                        )
                        .await?;
                    Ok::<String, Error>(handle.workflow_id().to_owned())
                }
            })
            .unwrap()
    };
    let reads_status_through_other = {
        let other = other.clone();
        owner
            .register_workflow("reads_status_through_other", move |id: String| {
                let other = other.clone();
                async move {
                    let handle = other.retrieve_workflow::<u32, EngineOnly>(&id)?;
                    Ok::<String, Error>(handle.status().await?.workflow_id)
                }
            })
            .unwrap()
    };
    // From inside a *step* the call is plain — nothing is checkpointed, so the two halves are
    // never combined and there is nothing to refuse.
    let lists_in_step = {
        let other = other.clone();
        owner
            .register_workflow("lists_in_step", move |id: String| {
                let other = other.clone();
                async move {
                    let seen = dbos::step("list", || {
                        let other = other.clone();
                        let id = id.clone();
                        async move {
                            let rows = other
                                .list_workflows(&WorkflowFilter {
                                    workflow_ids: vec![&id],
                                    ..WorkflowFilter::default()
                                })
                                .await?;
                            Ok(rows.len())
                        }
                    })
                    .await?;
                    Ok::<usize, Error>(seen)
                }
            })
            .unwrap()
    };
    other.launch().await.expect("launch failed");
    owner.launch().await.expect("launch failed");

    // The target sits on a queue nothing polls, so it is there to be cancelled or forked.
    let target_id = "target-of-another-instance";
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

    for (workflow_id, error) in [
        (
            "refused-cancel",
            cancels_through_other
                .run_with(
                    target_id.to_owned(),
                    dbos::RunOptions {
                        workflow_id: Some("refused-cancel"),
                        ..Default::default()
                    },
                )
                .await
                .map(|_| ())
                .expect_err("the cancel through another instance was accepted"),
        ),
        (
            "refused-fork",
            forks_through_other
                .run_with(
                    target_id.to_owned(),
                    dbos::RunOptions {
                        workflow_id: Some("refused-fork-caller"),
                        ..Default::default()
                    },
                )
                .await
                .map(|_| ())
                .expect_err("the fork through another instance was accepted"),
        ),
        (
            "refused-status",
            reads_status_through_other
                .run_with(
                    target_id.to_owned(),
                    dbos::RunOptions {
                        workflow_id: Some("refused-status"),
                        ..Default::default()
                    },
                )
                .await
                .map(|_| ())
                .expect_err("the status read through another instance was accepted"),
        ),
    ] {
        assert!(
            matches!(&error, Error::WrongInstance { operation } if operation.contains("workflow")),
            "expected a wrong-instance refusal for {workflow_id}, got {error:?}"
        );
    }

    let reader = reader(&db).await;

    // Refused before anything was written: the target is untouched and no fork exists.
    assert_eq!(
        reader
            .get_workflow(target_id)
            .await
            .expect("read failed")
            .expect("the row is missing")
            .status,
        WorkflowState::Enqueued,
        "the target moved even though the cancel was refused",
    );
    assert!(
        reader
            .get_workflow("refused-fork")
            .await
            .expect("read failed")
            .is_none(),
        "a fork was written even though the call was refused",
    );

    // And no step id was spent: `StepPlacement::of` runs the guard before it allocates one.
    for caller in ["refused-cancel", "refused-fork-caller", "refused-status"] {
        assert!(
            reader
                .list_workflow_steps(caller, true, None, None, None)
                .await
                .expect("read failed")
                .is_empty(),
            "{caller} checkpointed a step for a call that was refused",
        );
    }

    // The same call from inside a step is plain, and reaches the other instance's database.
    let seen = lists_in_step
        .run_with(
            target_id.to_owned(),
            dbos::RunOptions {
                workflow_id: Some("lists-in-step"),
                ..Default::default()
            },
        )
        .await
        .expect("a listing from inside a step was refused");
    assert_eq!(seen, 1, "the plain listing did not see the target");

    // One step, the caller's own — the listing under it recorded nothing of its own.
    let steps = reader
        .list_workflow_steps("lists-in-step", true, None, None, None)
        .await
        .expect("read failed");
    let recorded: Vec<(i32, &str)> = steps
        .iter()
        .map(|s| (s.step_id, s.step_name.as_str()))
        .collect();
    assert_eq!(
        recorded,
        [(0, "list")],
        "a listing from inside a step allocated a step id of its own",
    );

    owner.shutdown().await;
    other.shutdown().await;
}

/// An empty management batch inside a workflow records its step like any other.
///
/// The batch takes its id where it was written, so it owes that slot an outcome whatever it was
/// passed — the rule the empty waits follow. A list derived from state can be empty on one
/// execution and not on the next, and a batch that spent an id without recording anything would
/// let the replay *perform* the operation against the fuller list rather than replay the first
/// run's answer. Recorded here, so the replay reads the row back instead.
#[tokio::test]
async fn an_empty_management_batch_inside_a_workflow_records_its_step() {
    let db = test_database().await;
    let dbos = DBOS::new(config("management-empty-batch-app", &db));
    let operator = dbos
        .register_workflow("operator", {
            let dbos = dbos.clone();
            move |()| {
                let dbos = dbos.clone();
                async move {
                    let none: [&str; 0] = [];
                    assert!(
                        dbos.cancel_all(&none, Children::Skip).await?.is_empty(),
                        "an empty cancel cancelled something"
                    );
                    assert_eq!(
                        dbos.delete_all(&none, Children::Skip).await?,
                        0,
                        "an empty delete removed something"
                    );
                    dbos::step("after", || async { Ok::<u32, Error>(1) }).await?;
                    Ok::<u32, Error>(1)
                }
            }
        })
        .unwrap();
    dbos.launch().await.expect("launch failed");

    let handle = operator.start(()).await.expect("start failed");
    let id = handle.workflow_id().to_owned();
    assert_eq!(handle.result().await.expect("the workflow failed"), 1);

    let steps = dbos
        .list_workflow_steps(&id)
        .await
        .expect("could not read the steps");
    let seen: Vec<(i32, &str)> = steps
        .iter()
        .map(|step| (step.step_id, step.step_name.as_str()))
        .collect();
    assert_eq!(
        seen,
        [
            (0, "DBOS.cancelWorkflow"),
            (1, "DBOS.deleteWorkflow"),
            (2, "after")
        ],
        "each empty batch recorded its own row and left `after` where it would have been anyway"
    );

    dbos.shutdown().await;
}

/// **Management calls take their step ids where they are built, not where they are first polled.**
///
/// The counterpart in `events.rs` makes the argument for the shape: `join!` builds every branch
/// before polling any and then first-polls them in source order, so a test that builds and drives
/// in the same order passes against poll-time ids too. These three are built `a, b, c` and handed
/// to `join!` as `c, b, a`.
#[tokio::test]
async fn management_calls_driven_out_of_build_order_keep_the_ids_they_were_built_with() {
    let db = test_database().await;
    let dbos = DBOS::new(config("management-join-app", &db));
    let target = dbos
        .register_workflow("target", |()| async move { Ok::<u32, Error>(1) })
        .unwrap();
    let operator = dbos
        .register_workflow("operator", {
            let dbos = dbos.clone();
            move |id: String| {
                let dbos = dbos.clone();
                async move {
                    let filter = WorkflowFilter {
                        workflow_ids: vec![&id],
                        ..WorkflowFilter::default()
                    };
                    // Built a, b, c...
                    let a = dbos.cancel(&id);
                    let b = dbos.list_workflow_steps(&id);
                    let c = dbos.list_workflows(&filter);
                    // ...whose ids are already decided, before anything has been polled. The
                    // rows below say the same thing from the database's side; this says it of
                    // the values themselves, which is the only thing that speaks for the branch
                    // built last and polled first.
                    assert_eq!(
                        (a.step_id(), b.step_id(), c.step_id()),
                        (Some(0), Some(1), Some(2)),
                        "the ids were taken at the call, in source order"
                    );
                    // ...and driven c, b, a.
                    let (c, b, a) = tokio::join!(c, b, a);
                    a?;
                    b?;
                    Ok::<usize, Error>(c?.len())
                }
            }
        })
        .unwrap();
    dbos.launch().await.expect("launch failed");

    // The target sits on a queue nothing polls, so it is there to be cancelled.
    let target_id = "cancelled-out-of-order";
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

    let operator_id = "the-joining-operator";
    let seen = operator
        .run_with(
            target_id.to_owned(),
            dbos::RunOptions {
                workflow_id: Some(operator_id),
                ..Default::default()
            },
        )
        .await
        .expect("the operator workflow failed");
    assert_eq!(
        seen, 1,
        "the listing did not see the workflow it filtered on"
    );

    let reader = reader(&db).await;
    let steps = reader
        .list_workflow_steps(operator_id, true, None, None, None)
        .await
        .expect("read failed");
    let recorded: Vec<(i32, &str)> = steps
        .iter()
        .map(|s| (s.step_id, s.step_name.as_str()))
        .collect();
    assert_eq!(
        recorded,
        [
            (0, "DBOS.cancelWorkflow"),
            (1, "DBOS.listWorkflowSteps"),
            (2, "DBOS.listWorkflows"),
        ],
        "the ids follow the order the calls were built in, not the order they were polled in",
    );

    dbos.shutdown().await;
}

/// **A management call refused by its own arguments moves no step counter.**
///
/// The launch check comes first, then the call's own argument check, and only then the step id —
/// so `fork_all` refusing a negative step, a duplicated or empty forked id, a zero or oversized
/// timeout or an invalid replacement map, and `fork` refusing a negative step, leave the step after
/// them on the slot it would have had. The instance-level refusals are covered by
/// `management_through_another_instance_from_inside_a_workflow_is_refused`; these are the ones the
/// method itself raises.
#[tokio::test]
async fn a_management_call_refused_by_its_arguments_spends_no_step_id() {
    let db = test_database().await;
    let dbos = DBOS::new(config("management-refusal-app", &db));
    let target = dbos
        .register_workflow("target", |()| async move { Ok::<u32, Error>(1) })
        .unwrap();
    let operator = dbos
        .register_workflow("operator", {
            let dbos = dbos.clone();
            move |id: String| {
                let dbos = dbos.clone();
                async move {
                    // There is no step below zero to fork from, in a batch or alone.
                    let refused = dbos
                        .fork_all::<u32, EngineOnly>(
                            &[Fork::new(&id, 0), Fork::new(&id, -1)],
                            ForkOptions::default(),
                        )
                        .await;
                    assert!(
                        matches!(refused.map(|_| ()), Err(Error::InvalidArgument { .. })),
                        "a negative step should be refused in bulk"
                    );

                    // Nor two forks under one id, nor a fork under an empty one.
                    let twice = Fork {
                        forked_id: Some("chosen-twice"),
                        ..Fork::new(&id, 0)
                    };
                    let empty = Fork {
                        forked_id: Some(""),
                        ..Fork::new(&id, 0)
                    };
                    for forks in [[twice, twice], [Fork::new(&id, 0), empty]] {
                        let refused = dbos
                            .fork_all::<u32, EngineOnly>(&forks, ForkOptions::default())
                            .await;
                        assert!(
                            matches!(refused.map(|_| ()), Err(Error::InvalidArgument { .. })),
                            "{forks:?} should be refused in bulk"
                        );
                    }

                    // Nor options the system database would refuse: a zero timeout, one too
                    // large to store, and a replacement map with an empty replacement.
                    let empty_replacement = [("some-child", "")];
                    for options in [
                        ForkOptions {
                            timeout: Some(Duration::ZERO),
                            ..ForkOptions::default()
                        },
                        ForkOptions {
                            timeout: Some(Duration::MAX),
                            ..ForkOptions::default()
                        },
                        ForkOptions {
                            replacement_children: &empty_replacement,
                            ..ForkOptions::default()
                        },
                    ] {
                        let refused = dbos
                            .fork_all::<u32, EngineOnly>(&[Fork::new(&id, 0)], options)
                            .await;
                        assert!(
                            matches!(refused.map(|_| ()), Err(Error::InvalidArgument { .. })),
                            "{options:?} should be refused"
                        );
                    }

                    let refused = dbos.fork::<u32, EngineOnly>(&id, -1).await;
                    assert!(
                        matches!(refused.map(|_| ()), Err(Error::InvalidArgument { .. })),
                        "a negative step should be refused"
                    );

                    // Nor a delay too long to be milliseconds in an `i64`.
                    let refused = dbos
                        .set_workflow_delay(&id, dbos::WorkflowDelay::For(Duration::MAX))
                        .await;
                    assert!(
                        matches!(refused, Err(Error::InvalidArgument { .. })),
                        "a delay that cannot be stored should be refused"
                    );

                    dbos::step("after", || async { Ok(()) }).await?;
                    Ok::<(), Error>(())
                }
            }
        })
        .unwrap();
    dbos.launch().await.expect("launch failed");

    let target_id = "never-forked";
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

    let operator_id = "the-refused-operator";
    operator
        .run_with(
            target_id.to_owned(),
            dbos::RunOptions {
                workflow_id: Some(operator_id),
                ..Default::default()
            },
        )
        .await
        .expect("the operator workflow failed");

    let reader = reader(&db).await;
    let steps = reader
        .list_workflow_steps(operator_id, true, None, None, None)
        .await
        .expect("read failed");
    let recorded: Vec<(i32, &str)> = steps
        .iter()
        .map(|s| (s.step_id, s.step_name.as_str()))
        .collect();
    assert_eq!(
        recorded,
        [(0, "after")],
        "a refused fork took the step id the step after it should have had",
    );
    assert!(
        reader
            .get_workflow("chosen")
            .await
            .expect("read failed")
            .is_none(),
        "a fork was written even though the call was refused",
    );

    dbos.shutdown().await;
}

/// **No workflow write reaches the legacy payload columns.**
///
/// Every kind of workflow this crate writes — run directly, enqueued and dequeued, started as a
/// child, failed, and forked — and then a sweep of the whole database: no `workflow_status` row
/// carries `inputs`, `output` or `error`, and every workflow has its input in `workflow_input`.
/// A sweep rather than a check per call, so a write path added later that forgets the payload
/// tables fails here without anyone having to remember to test it.
#[tokio::test]
async fn no_workflow_write_reaches_the_legacy_payload_columns() {
    let db = test_database().await;
    let dbos = DBOS::new(config("legacy-sweep-app", &db));
    #[derive(Debug, thiserror::Error, serde::Serialize, serde::Deserialize)]
    #[error("this workflow always fails")]
    struct Boom;

    let doubles = dbos
        .register_workflow("doubles", |n: u32| async move { Ok::<u32, Error>(n * 2) })
        .unwrap();
    let fails = dbos
        .register_workflow("fails", |()| async move {
            Err(Boom)?;
            Ok::<(), dbos::Error<Boom>>(())
        })
        .unwrap();
    let parent = dbos
        .register_workflow("parent", {
            let doubles = doubles.clone();
            move |()| {
                let doubles = doubles.clone();
                async move { doubles.start(5).await?.result().await }
            }
        })
        .unwrap();
    dbos.launch().await.expect("launch failed");
    dbos.register_queue(
        "sweep-queue",
        dbos::QueueOptions::default(),
        dbos::QueueConflict::UpdateIfLatestVersion,
    )
    .await
    .expect("registration failed");

    let direct = doubles
        .run_with(
            1,
            dbos::RunOptions {
                workflow_id: Some("sweep-direct"),
                ..Default::default()
            },
        )
        .await
        .expect("the direct run failed");
    assert_eq!(direct, 2);

    let queued = doubles
        .start_with(
            2,
            StartOptions {
                workflow_id: Some("sweep-queued"),
                queue: Some(QueueRequest::new("sweep-queue")),
                ..StartOptions::default()
            },
        )
        .await
        .expect("enqueue failed");
    assert_eq!(queued.result().await.expect("the queued run failed"), 4);

    assert_eq!(parent.run(()).await.expect("the parent failed"), 10);
    assert!(
        fails.run(()).await.is_err(),
        "the failing workflow succeeded"
    );

    let forked = dbos
        .fork::<u32, EngineOnly>("sweep-direct", 0)
        .await
        .expect("fork failed");
    assert_eq!(forked.result().await.expect("the fork failed"), 2);

    let pool = db.pool().await;
    let workflows: i64 = sqlx::query_scalar(r#"SELECT count(*) FROM "dbos"."workflow_status""#)
        .fetch_one(&pool)
        .await
        .unwrap();
    // Direct, queued, parent, its child, the failure and the fork.
    assert_eq!(workflows, 6, "the sweep should cover every kind of write");

    let legacy: Vec<String> = sqlx::query_scalar(
        r#"SELECT workflow_uuid FROM "dbos"."workflow_status"
           WHERE inputs IS NOT NULL OR output IS NOT NULL OR error IS NOT NULL"#,
    )
    .fetch_all(&pool)
    .await
    .unwrap();
    assert!(
        legacy.is_empty(),
        "payloads written to workflow_status: {legacy:?}"
    );

    let without_input: Vec<String> = sqlx::query_scalar(
        r#"SELECT s.workflow_uuid FROM "dbos"."workflow_status" s
           LEFT JOIN "dbos"."workflow_input" i ON i.workflow_uuid = s.workflow_uuid
           WHERE i.workflow_uuid IS NULL"#,
    )
    .fetch_all(&pool)
    .await
    .unwrap();
    assert!(
        without_input.is_empty(),
        "workflows with no workflow_input row: {without_input:?}"
    );

    let finished_without_output: Vec<String> = sqlx::query_scalar(
        r#"SELECT s.workflow_uuid FROM "dbos"."workflow_status" s
           LEFT JOIN "dbos"."workflow_output" o ON o.workflow_uuid = s.workflow_uuid
           WHERE s.status IN ('SUCCESS', 'ERROR') AND o.workflow_uuid IS NULL"#,
    )
    .fetch_all(&pool)
    .await
    .unwrap();
    assert!(
        finished_without_output.is_empty(),
        "finished workflows with no workflow_output row: {finished_without_output:?}"
    );

    dbos.shutdown().await;
}

/// What a supervisor fails with, so the free forms are exercised in a channel that is not the
/// engine's: each answers in the caller's channel, and `?` needs no conversion.
#[derive(Debug, thiserror::Error, serde::Serialize, serde::Deserialize)]
#[error("the supervisor halted")]
struct Halted;

/// What another target fails with, which is not the supervisor's: a call that hands back its
/// handle re-declares its channel with `lift` and is otherwise written the same.
#[derive(Debug, thiserror::Error, serde::Serialize, serde::Deserialize)]
#[error("the other target stalled")]
struct Stalled;

/// The workflows a supervisor manages, by id.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
struct Supervisees {
    /// Waiting on a queue nothing polls, to be cancelled and resumed alone.
    one: String,
    /// Two more, to be cancelled and resumed as a batch.
    pair: [String; 2],
    /// A finished workflow, to be forked, rewound, tagged and listed.
    done: String,
    /// Held back an hour on a polled queue, to be brought forward.
    delayed: String,
    /// A finished workflow that fails as [`Stalled`], to be forked.
    other: String,
}

/// What a supervisor saw, which a replay must see again.
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
struct Supervised {
    cancelled: Vec<String>,
    resumed: Vec<u32>,
    forked_ids: Vec<String>,
    rewound: Vec<u32>,
    deleted: u64,
    delayed: u32,
    attributes: Option<String>,
    listed_steps: (usize, usize),
    other_forked: String,
}

/// The supervisor's body, capturing nothing: every call reaches the executor through the ambient
/// context. Every free management function is called here.
async fn supervise(t: Supervisees) -> Result<Supervised, Error<Halted>> {
    use dbos::{Fork, ForkOptions, ResumeOptions, RewindOptions, WorkflowDelay};

    dbos::cancel_workflow(&t.one).await?;
    let resumed_one =
        dbos::resume_workflow_with::<u32, Halted>(&t.one, onto_the_internal_queue()).await?;
    let mut resumed = vec![resumed_one.result().await?];

    let pair = [t.pair[0].as_str(), t.pair[1].as_str()];
    let mut cancelled = dbos::cancel_workflows(&pair, Children::Skip).await?;
    cancelled.sort();
    for handle in dbos::resume_workflows::<u32, Halted>(&pair, onto_the_internal_queue())
        .lift()
        .await?
    {
        resumed.push(handle.result().await?);
    }
    // Already finished, so nothing moves; the handle reports the outcome it had.
    drop(dbos::resume_workflow_with::<u32, Halted>(&t.one, ResumeOptions::default()).await?);

    let first = dbos::fork_workflow::<u32, Halted>(&t.done, 0).await?;
    let chosen = dbos::fork_workflow_with::<u32, Halted>(
        Fork {
            forked_id: Some("supervised-fork"),
            ..Fork::new(&t.done, 0)
        },
        ForkOptions::default(),
    )
    .await?;
    let batch = [Fork::new(&t.done, 0)];
    let mut batched = dbos::fork_workflows::<u32, Halted>(&batch, ForkOptions::default())
        .lift()
        .await?;
    let third = batched.pop().expect("one fork in, one handle out");
    let forked_ids: Vec<String> = [&first, &chosen, &third]
        .iter()
        .map(|handle| handle.workflow_id().to_owned())
        .collect();
    for handle in [first, chosen, third] {
        assert_eq!(handle.result().await?, 1);
    }

    let mut rewound = vec![
        dbos::rewind_workflow::<u32, Halted>(&t.done)
            .await?
            .result()
            .await?,
    ];
    rewound.push(
        dbos::rewind_workflow_with::<u32, Halted>(&t.done, RewindOptions::default())
            .await?
            .result()
            .await?,
    );

    dbos::delete_workflow(&forked_ids[0]).await?;
    let rest = [forked_ids[1].as_str(), forked_ids[2].as_str()];
    let deleted = dbos::delete_workflows(&rest, Children::Skip).await?;

    dbos::set_workflow_delay(&t.delayed, WorkflowDelay::For(Duration::ZERO)).await?;
    let delayed = dbos::retrieve_workflow::<u32, Halted>(&t.delayed)?
        .result()
        .await?;

    let tags = serde_json::json!({ "tenant": "acme" });
    dbos::update_workflow_attributes(&t.done, tags.as_object()).await?;
    let more = serde_json::json!({ "supervised": true });
    dbos::merge_workflow_attributes(&t.done, more.as_object().unwrap()).await?;
    let filter = WorkflowFilter {
        workflow_ids: vec![&t.done],
        ..WorkflowFilter::default()
    };
    let attributes = dbos::list_workflows(&filter)
        .await?
        .pop()
        .and_then(|row| row.attributes);
    let listed_steps = (
        dbos::list_workflow_steps(&t.done).await?.len(),
        dbos::list_workflow_steps_with(
            &t.done,
            ListWorkflowStepsOptions {
                load_output: false,
                ..Default::default()
            },
        )
        .await?
        .len(),
    );

    // A target that fails another way: the fork re-declares its channel with `lift`, which is all
    // forking it takes. Awaiting its result would map that error separately; it is not awaited.
    let other = dbos::fork_workflow::<u32, Stalled>(&t.other, 0)
        .lift()
        .await?;
    let other_forked = other.workflow_id().to_owned();

    Ok(Supervised {
        cancelled,
        resumed,
        forked_ids,
        rewound,
        deleted,
        delayed,
        attributes,
        listed_steps,
        other_forked,
    })
}

/// **A workflow that holds no `DBOS` can manage other workflows, and its management replays.**
///
/// The supervisor's registered closure captures nothing, so it reaches every management call
/// through the free forms — and each is recorded under the name the `DBOS` method records, in the
/// order it was made. Forking the supervisor past its last step replays every one of those steps
/// from its checkpoint: the fork hands back exactly what the first run saw, fork ids included, no
/// target forks again, the rewound target's row is untouched, so it was not rewound a second
/// time, and no target's body runs again. Cancel, delay, the attribute writes and delete are idempotent, so for those the replay's
/// answer is the evidence, not the database.
#[tokio::test]
async fn a_workflow_with_no_handle_manages_others_through_the_free_forms() {
    let db = test_database().await;
    let dbos = DBOS::new(config("free-management-app", &db));
    // Every run of a target's body, so a replay that re-runs one — a rewind, say — is seen.
    let runs = Arc::new(AtomicUsize::new(0));
    let target = dbos
        .register_workflow("supervisee", {
            let runs = Arc::clone(&runs);
            move |()| {
                let runs = Arc::clone(&runs);
                async move {
                    runs.fetch_add(1, Ordering::SeqCst);
                    dbos::step("work", || async { Ok::<u32, Error<Halted>>(1) }).await
                }
            }
        })
        .unwrap();
    let other = dbos
        .register_workflow(
            "other-target",
            |()| async move { Ok::<u32, Error<Stalled>>(2) },
        )
        .unwrap();
    let supervisor = dbos.register_workflow("supervisor", supervise).unwrap();
    dbos.launch().await.expect("launch failed");
    dbos.register_queue(
        "delayed-work",
        dbos::QueueOptions::default(),
        dbos::QueueConflict::UpdateIfLatestVersion,
    )
    .await
    .expect("registration failed");

    let parked = |id: &'static str| {
        let target = target.clone();
        async move {
            target
                .start_with(
                    (),
                    StartOptions {
                        workflow_id: Some(id),
                        queue: Some(QueueRequest::new("nothing-polls-this")),
                        ..StartOptions::default()
                    },
                )
                .await
                .expect("enqueue failed");
        }
    };
    parked("parked-one").await;
    parked("parked-a").await;
    parked("parked-b").await;
    target
        .run_with(
            (),
            dbos::RunOptions {
                workflow_id: Some("finished-one"),
                ..Default::default()
            },
        )
        .await
        .expect("the finished target failed");
    other
        .run_with(
            (),
            dbos::RunOptions {
                workflow_id: Some("finished-other"),
                ..Default::default()
            },
        )
        .await
        .expect("the other target failed");
    target
        .start_with(
            (),
            StartOptions {
                workflow_id: Some("held-back"),
                queue: Some(QueueRequest {
                    delay: Some(Duration::from_secs(3600)),
                    ..QueueRequest::new("delayed-work")
                }),
                ..StartOptions::default()
            },
        )
        .await
        .expect("enqueue failed");

    let supervisees = Supervisees {
        one: "parked-one".to_owned(),
        pair: ["parked-a".to_owned(), "parked-b".to_owned()],
        done: "finished-one".to_owned(),
        delayed: "held-back".to_owned(),
        other: "finished-other".to_owned(),
    };
    let supervisor_id = "the-supervisor";
    let seen = tokio::time::timeout(
        Duration::from_secs(60),
        supervisor.run_with(
            supervisees,
            dbos::RunOptions {
                workflow_id: Some(supervisor_id),
                ..Default::default()
            },
        ),
    )
    .await
    .expect("the supervisor never finished")
    .expect("the supervisor failed");

    assert_eq!(seen.cancelled, ["parked-a", "parked-b"]);
    assert_eq!(seen.resumed, [1, 1, 1]);
    assert_eq!(seen.forked_ids.len(), 3);
    assert_eq!(seen.forked_ids[1], "supervised-fork");
    assert_eq!(seen.rewound, [1, 1]);
    assert_eq!(seen.deleted, 2);
    assert_eq!(seen.delayed, 1);
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(seen.attributes.as_deref().unwrap()).unwrap(),
        serde_json::json!({ "tenant": "acme", "supervised": true }),
    );
    assert_eq!(seen.listed_steps, (1, 1));

    let reader = reader(&db).await;
    for id in &seen.forked_ids {
        assert!(
            reader.get_workflow(id).await.unwrap().is_none(),
            "fork {id} was not deleted"
        );
    }

    let steps = reader
        .list_workflow_steps(supervisor_id, false, None, None, None)
        .await
        .expect("read failed");
    let recorded: Vec<&str> = steps.iter().map(|s| s.step_name.as_str()).collect();
    assert_eq!(
        recorded,
        [
            "DBOS.cancelWorkflow",
            "DBOS.resumeWorkflow",
            "DBOS.getResult",
            "DBOS.cancelWorkflow",
            "DBOS.resumeWorkflow",
            "DBOS.getResult",
            "DBOS.getResult",
            "DBOS.resumeWorkflow",
            "DBOS.forkWorkflow",
            "DBOS.forkWorkflow",
            "DBOS.forkWorkflow",
            "DBOS.getResult",
            "DBOS.getResult",
            "DBOS.getResult",
            "DBOS.rewindWorkflow",
            "DBOS.getResult",
            "DBOS.rewindWorkflow",
            "DBOS.getResult",
            "DBOS.deleteWorkflow",
            "DBOS.deleteWorkflow",
            "DBOS.setWorkflowDelay",
            // `retrieve_workflow` records nothing; awaiting its handle does.
            "DBOS.getResult",
            "DBOS.updateWorkflowAttributes",
            "DBOS.updateWorkflowAttributes",
            "DBOS.listWorkflows",
            "DBOS.listWorkflowSteps",
            "DBOS.listWorkflowSteps",
            "DBOS.forkWorkflow",
        ],
        "the free forms did not record under the methods' step names",
    );
    let ids: Vec<i32> = steps.iter().map(|s| s.step_id).collect();
    assert_eq!(ids, (0..steps.len() as i32).collect::<Vec<_>>());

    // Past the last step, so every call replays from its checkpoint. A rewind run again would
    // write the target's row at once — back to enqueued — where the run it enqueues comes later,
    // so the row is what shows it; the run count catches a body run again in the replay itself.
    let rewound_row = reader
        .get_workflow("finished-one")
        .await
        .expect("read failed")
        .expect("the rewound target exists");
    let before = runs.load(Ordering::SeqCst);
    let replay = dbos
        .fork::<Supervised, Halted>(supervisor_id, steps.len() as i32)
        .await
        .expect("fork failed");
    let replayed = tokio::time::timeout(Duration::from_secs(60), replay.result())
        .await
        .expect("the replay never finished")
        .expect("the replay failed");
    assert_eq!(
        replayed, seen,
        "the replay did not hand back what the first run saw"
    );
    assert_eq!(
        runs.load(Ordering::SeqCst),
        before,
        "the replay ran a target's body again"
    );
    let row = reader
        .get_workflow("finished-one")
        .await
        .expect("read failed")
        .expect("the rewound target exists");
    assert_eq!(
        (row.status, row.updated_at),
        (rewound_row.status, rewound_row.updated_at),
        "the replay rewound the finished workflow again"
    );
    let forks_of_done: Vec<String> = reader
        .list_workflows(&WorkflowFilter::default(), None)
        .await
        .expect("read failed")
        .into_iter()
        .filter(|row| row.forked_from.as_deref() == Some("finished-one"))
        .map(|row| row.workflow_id)
        .collect();
    assert!(
        forks_of_done.is_empty(),
        "the replay forked the finished workflow again: {forks_of_done:?}"
    );

    dbos.shutdown().await;
}

/// **A workflow recorded with the `DBOS` methods replays with the free forms**, which is what
/// sharing one body buys: a deployment that drops its captured handle for the free functions
/// recovers the executions the old code started.
///
/// The first instance records the workflow through the methods. A second, on the same database,
/// registers the same name with the free forms and forks the first run past its last step, so its
/// body replays the methods' history — under a different step name that would be
/// `UnexpectedStep`, and a re-run would fork a second time under a new id.
#[tokio::test]
async fn a_workflow_recorded_through_the_methods_replays_through_the_free_forms() {
    let db = test_database().await;
    let operator_id = "switching-operator";

    let recorded = {
        let dbos = DBOS::new(config("switch-forms-app", &db));
        let target = dbos
            .register_workflow("switch-target", |()| async move { Ok::<u32, Error>(5) })
            .unwrap();
        let operator = dbos
            .register_workflow("switching", {
                let dbos = dbos.clone();
                move |source: String| {
                    let dbos = dbos.clone();
                    async move {
                        dbos.cancel(&source).await?;
                        let fork = dbos.fork::<u32, EngineOnly>(&source, 0).await?;
                        let rows = dbos
                            .list_workflows(&WorkflowFilter {
                                workflow_ids: vec![&source],
                                ..WorkflowFilter::default()
                            })
                            .await?;
                        let steps = dbos.list_workflow_steps(&source).await?;
                        Ok::<_, Error>((fork.workflow_id().to_owned(), rows.len(), steps.len()))
                    }
                }
            })
            .unwrap();
        dbos.launch().await.expect("launch failed");
        target
            .run_with(
                (),
                dbos::RunOptions {
                    workflow_id: Some("switch-source"),
                    ..Default::default()
                },
            )
            .await
            .expect("the source failed");
        let recorded = operator
            .run_with(
                "switch-source".to_owned(),
                dbos::RunOptions {
                    workflow_id: Some(operator_id),
                    ..Default::default()
                },
            )
            .await
            .expect("the method-form operator failed");
        dbos.shutdown().await;
        recorded
    };

    let dbos = DBOS::new(config("switch-forms-app", &db));
    let _target = dbos
        .register_workflow("switch-target", |()| async move { Ok::<u32, Error>(5) })
        .unwrap();
    dbos.register_workflow("switching", |source: String| async move {
        dbos::cancel_workflow(&source).await?;
        let fork = dbos::fork_workflow::<u32, EngineOnly>(&source, 0).await?;
        let filter = WorkflowFilter {
            workflow_ids: vec![&source],
            ..WorkflowFilter::default()
        };
        let rows = dbos::list_workflows(&filter).await?;
        let steps = dbos::list_workflow_steps(&source).await?;
        Ok::<_, Error>((fork.workflow_id().to_owned(), rows.len(), steps.len()))
    })
    .unwrap();
    dbos.launch().await.expect("launch failed");

    // Past the last step the methods recorded, so the whole body replays.
    let past_last = reader(&db)
        .await
        .list_workflow_steps(operator_id, false, None, None, None)
        .await
        .expect("read failed")
        .iter()
        .map(|step| step.step_id + 1)
        .max()
        .expect("the methods recorded steps");
    let replay = dbos
        .fork::<(String, usize, usize), EngineOnly>(operator_id, past_last)
        .await
        .expect("fork failed");
    let replayed = tokio::time::timeout(Duration::from_secs(60), replay.result())
        .await
        .expect("the replay never finished")
        .expect("the free-form replay of the methods' history failed");
    assert_eq!(replayed, recorded);

    let forks: Vec<String> = reader(&db)
        .await
        .list_workflows(&WorkflowFilter::default(), None)
        .await
        .expect("read failed")
        .into_iter()
        .filter(|row| row.forked_from.as_deref() == Some("switch-source"))
        .map(|row| row.workflow_id)
        .collect();
    assert_eq!(
        forks,
        std::slice::from_ref(&recorded.0),
        "the replay forked the source again"
    );

    dbos.shutdown().await;
}

/// **Outside a workflow every free form is `NotInWorkflow`**, naming itself — there is no context
/// to take a connection from, and that is where the methods and the client are. No instance or
/// database is needed to find that out.
#[tokio::test]
async fn the_free_management_calls_need_a_workflow() {
    use dbos::{Fork, ForkOptions, ResumeOptions, RewindOptions, WorkflowDelay};

    fn refused<T: std::fmt::Debug>(result: dbos::Result<T>, operation: &str) {
        match result {
            Err(Error::NotInWorkflow { operation: named }) => assert_eq!(named, operation),
            other => panic!("{operation}: expected NotInWorkflow, got {other:?}"),
        }
    }

    let ids = ["a"];
    let forks = [Fork::new("a", 0)];
    let filter = WorkflowFilter::default();
    let map = serde_json::Map::new();
    refused(dbos::cancel_workflow("a").await, "cancel_workflow");
    refused(
        dbos::cancel_workflows(&ids, Children::Skip).await,
        "cancel_workflows",
    );
    refused(
        dbos::resume_workflow::<u32, EngineOnly>("a").await,
        "resume_workflow",
    );
    refused(
        dbos::resume_workflow_with::<u32, EngineOnly>("a", ResumeOptions::default()).await,
        "resume_workflow_with",
    );
    refused(
        dbos::resume_workflows::<u32, EngineOnly>(&ids, ResumeOptions::default()).await,
        "resume_workflows",
    );
    refused(
        dbos::fork_workflow::<u32, EngineOnly>("a", 0).await,
        "fork_workflow",
    );
    refused(
        dbos::fork_workflow_with::<u32, EngineOnly>(Fork::new("a", 0), ForkOptions::default())
            .await,
        "fork_workflow_with",
    );
    refused(
        dbos::fork_workflows::<u32, EngineOnly>(&forks, ForkOptions::default()).await,
        "fork_workflows",
    );
    refused(
        dbos::rewind_workflow::<u32, EngineOnly>("a").await,
        "rewind_workflow",
    );
    refused(
        dbos::rewind_workflow_with::<u32, EngineOnly>("a", RewindOptions::default()).await,
        "rewind_workflow_with",
    );
    refused(dbos::delete_workflow("a").await, "delete_workflow");
    refused(
        dbos::delete_workflows(&ids, Children::Skip).await,
        "delete_workflows",
    );
    refused(
        dbos::set_workflow_delay("a", WorkflowDelay::For(Duration::ZERO)).await,
        "set_workflow_delay",
    );
    refused(
        dbos::update_workflow_attributes("a", None).await,
        "update_workflow_attributes",
    );
    refused(
        dbos::merge_workflow_attributes("a", &map).await,
        "merge_workflow_attributes",
    );
    refused(dbos::list_workflows(&filter).await, "list_workflows");
    refused(dbos::list_workflow_steps("a").await, "list_workflow_steps");
    refused(
        dbos::list_workflow_steps_with("a", ListWorkflowStepsOptions::default()).await,
        "list_workflow_steps_with",
    );
    refused(
        dbos::retrieve_workflow::<u32, EngineOnly>("a"),
        "retrieve_workflow",
    );
}

/// **Inside a step the free forms are plain**, as the methods are: the step's own checkpoint
/// stands for everything its body did, so they take no ids of their own. And in the workflow body,
/// a call refused by its arguments spends no id either.
#[tokio::test]
async fn the_free_management_calls_inside_a_step_record_nothing_of_their_own() {
    let db = test_database().await;
    let dbos = DBOS::new(config("free-management-step-app", &db));
    let target = dbos
        .register_workflow("step-target", |()| async move { Ok::<u32, Error>(1) })
        .unwrap();
    let operator = dbos
        .register_workflow("step-operator", |target_id: String| async move {
            let refused = dbos::fork_workflow::<u32, EngineOnly>(&target_id, -1).await;
            assert!(
                matches!(refused, Err(Error::InvalidArgument { .. })),
                "{refused:?}"
            );
            dbos::step("manage", || {
                let target_id = target_id.clone();
                async move {
                    dbos::cancel_workflow(&target_id).await?;
                    let filter = WorkflowFilter {
                        workflow_ids: vec![&target_id],
                        ..WorkflowFilter::default()
                    };
                    Ok::<_, Error>(dbos::list_workflows(&filter).await?.len())
                }
            })
            .await
        })
        .unwrap();
    dbos.launch().await.expect("launch failed");

    target
        .start_with(
            (),
            StartOptions {
                workflow_id: Some("cancelled-from-a-step"),
                queue: Some(QueueRequest::new("nothing-polls-this")),
                ..StartOptions::default()
            },
        )
        .await
        .expect("enqueue failed");
    let operator_id = "free-step-operator";
    let listed = operator
        .run_with(
            "cancelled-from-a-step".to_owned(),
            dbos::RunOptions {
                workflow_id: Some(operator_id),
                ..Default::default()
            },
        )
        .await
        .expect("the operator failed");
    assert_eq!(listed, 1);

    let reader = reader(&db).await;
    assert_eq!(
        reader
            .get_workflow("cancelled-from-a-step")
            .await
            .unwrap()
            .unwrap()
            .status,
        WorkflowState::Cancelled,
    );
    let steps = reader
        .list_workflow_steps(operator_id, false, None, None, None)
        .await
        .expect("read failed");
    let recorded: Vec<(i32, &str)> = steps
        .iter()
        .map(|s| (s.step_id, s.step_name.as_str()))
        .collect();
    assert_eq!(recorded, [(0, "manage")]);

    dbos.shutdown().await;
}
