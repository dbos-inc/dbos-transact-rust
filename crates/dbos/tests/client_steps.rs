//! A client's calls from a workflow body are steps of that workflow.

use std::time::Duration;

use dbos::sysdb::SystemDatabase;
use dbos::sysdb::postgres::{PostgresSystemDatabase, Settings};
use dbos::sysdb::types::{StepRecord, WorkflowFilter, WorkflowState, WorkflowStatus};
use dbos::{
    Change, Children, Client, ClientConfig, Config, CustomSerializer, DBOS, EngineOnly,
    EnqueueOptions, Error, Fork, ForkOptions, Payload, PayloadSlot, PortableWorkflowArgs,
    QueueChange, QueueConflict, QueueOptions, QueueRequest, ResumeOptions, RewindOptions,
    RunOptions, ScheduleChange, ScheduleFilter, ScheduleSpec, ScheduledWorkflowInput, SendMessage,
    SendOptions, Serializer, StartOptions, WorkflowDelay, WorkflowHandle, WorkflowIdReusePolicy,
    WorkflowRef,
};
use dbos_test_support::{Backend, GetWorkflow, TestDatabase, raw_database, test_database};

const APP_VERSION: &str = "1.0.0";
/// A queue no executor polls, so what is enqueued on it stays where it is.
const UNPOLLED: &str = "client-steps-unpolled";
/// Fires once a year, so no tick lands while a test runs.
const YEARLY: &str = "0 0 0 1 1 *";
/// How long a replay may take before the test fails.
const DEADLINE: Duration = Duration::from_secs(30);
/// How long a whole test may take before it fails.
const TEST_DEADLINE: Duration = Duration::from_secs(90);

fn config(app_name: &str, db: &TestDatabase) -> Config {
    Config {
        migrate: false,
        app_version: Some(APP_VERSION.to_owned()),
        ..Config::new(app_name, db.url())
    }
}

async fn client(app_name: &str, db: &TestDatabase) -> Client {
    Client::connect(ClientConfig {
        app_name: Some(app_name.to_owned()),
        ..ClientConfig::new(db.url())
    })
    .await
    .expect("connect failed")
}

async fn reader(db: &TestDatabase) -> PostgresSystemDatabase {
    PostgresSystemDatabase::from_pool(db.pool().await, &Settings::default())
}

async fn steps_of(db: &TestDatabase, workflow_id: &str) -> Vec<StepRecord> {
    reader(db)
        .await
        .list_workflow_steps(workflow_id, true, None, None, None)
        .await
        .expect("read failed")
}

fn names(steps: &[StepRecord]) -> Vec<(i32, &str)> {
    steps
        .iter()
        .map(|step| (step.step_id, step.step_name.as_str()))
        .collect()
}

fn run(workflow_id: &str) -> RunOptions<'_> {
    RunOptions {
        workflow_id: Some(workflow_id),
        ..RunOptions::default()
    }
}

/// Runs `workflow_id` again under its own id: the steps below `from` replay from their records,
/// and the rest run again.
async fn replay<R>(dbos: &DBOS, workflow_id: &str, from: i32) -> dbos::Result<R>
where
    R: serde::de::DeserializeOwned + Send + 'static,
{
    let rerun = async {
        dbos.rewind_with::<R, EngineOnly>(
            workflow_id,
            RewindOptions {
                start_step: from,
                ..RewindOptions::default()
            },
        )
        .await?
        .result()
        .await
    };
    tokio::time::timeout(DEADLINE, rerun)
        .await
        .unwrap_or_else(|_| {
            panic!("the replay of {workflow_id} did not finish within {DEADLINE:?}")
        })
}

/// Deletes `workflow_id`'s row.
async fn delete_row(db: &TestDatabase, workflow_id: &str) {
    sqlx::query(r#"DELETE FROM "dbos"."workflow_status" WHERE workflow_uuid = $1"#)
        .bind(workflow_id)
        .execute(&db.pool().await)
        .await
        .unwrap();
}

/// Runs a test's body, failing it if it does not finish within [`TEST_DEADLINE`].
async fn bounded(body: impl std::future::Future<Output = ()>) {
    tokio::time::timeout(TEST_DEADLINE, body)
        .await
        .unwrap_or_else(|_| panic!("the test did not finish within {TEST_DEADLINE:?}"));
}

/// A workflow that publishes `ready`, writes `a` and `b` to stream `out` and closes it.
fn register_target(dbos: &DBOS) -> WorkflowRef<(), String> {
    dbos.register_workflow("cs-target", |()| async move {
        dbos::set_event("ready", &7u32).await?;
        dbos::write_stream("out", &"a").await?;
        dbos::write_stream("out", &"b").await?;
        dbos::close_stream("out").await?;
        Ok::<_, Error>("done".to_owned())
    })
    .unwrap()
}

fn register_scheduled(dbos: &DBOS) -> WorkflowRef<ScheduledWorkflowInput<u32>, ()> {
    dbos.register_workflow(
        "cs-scheduled",
        |_: ScheduledWorkflowInput<u32>| async move { Ok::<_, Error>(()) },
    )
    .unwrap()
}

fn a_step() -> dbos::PendingStep<'static, ()> {
    dbos::step("cs-step", || async { Ok::<_, Error>(()) })
}

/// Every step name, in the order [`call_everything`] calls them.
const EVERY_CALL: [&str; 44] = [
    "DBOSClient.enqueue",
    "DBOSClient.enqueuePortable",
    "DBOSClient.send",
    "DBOSClient.sendBulk",
    "DBOSClient.getEvent",
    "DBOSClient.getWorkflow",
    "DBOSClient.listWorkflows",
    "DBOSClient.listWorkflowSteps",
    "DBOSClient.updateWorkflowAttributes",
    "DBOSClient.updateWorkflowAttributes",
    "DBOSClient.selectWorkflow",
    "DBOSClient.joinWorkflows",
    "DBOSClient.readStream",
    "DBOSClient.readStream",
    "DBOSClient.readStream",
    "DBOSClient.readStreamValue",
    "DBOSClient.getStatus",
    "DBOSClient.getResult",
    "DBOSClient.registerQueue",
    "DBOSClient.listQueues",
    "DBOSClient.updateQueue",
    "DBOSClient.deleteQueue",
    "DBOSClient.createSchedule",
    "DBOSClient.applySchedules",
    "DBOSClient.listSchedules",
    "DBOSClient.getSchedule",
    "DBOSClient.updateSchedule",
    "DBOSClient.pauseSchedule",
    "DBOSClient.resumeSchedule",
    "DBOSClient.deleteSchedule",
    "DBOSClient.listApplicationVersions",
    "DBOSClient.getLatestApplicationVersion",
    "DBOSClient.setLatestApplicationVersion",
    "DBOSClient.setWorkflowDelay",
    "DBOSClient.cancelWorkflow",
    "DBOSClient.cancelWorkflows",
    "DBOSClient.resumeWorkflow",
    "DBOSClient.resumeWorkflows",
    "DBOSClient.forkWorkflow",
    "DBOSClient.forkWorkflows",
    "DBOSClient.deleteWorkflow",
    "DBOSClient.deleteWorkflows",
    "DBOSClient.rewindWorkflow",
    "DBOSClient.send",
];

/// Calls every client method that is a step, in the order [`EVERY_CALL`] names them, and answers
/// with the error of the last call, which fails.
async fn call_everything(client: &Client, target: &str) -> dbos::Result<String> {
    let child: WorkflowHandle<String> = client.enqueue("cs-target", UNPOLLED, ()).await?;
    let portable: WorkflowHandle<String> = client
        .enqueue_portable(
            "cs-target",
            PortableWorkflowArgs {
                positional_args: Vec::new(),
                named_args: serde_json::Map::new(),
            },
            EnqueueOptions::new(UNPOLLED),
        )
        .await?;
    client.send(target, &1u32).await?;
    client.send_bulk(&[SendMessage::new(target, &2u32)]).await?;
    client
        .get_event::<u32>(target, "ready", Duration::ZERO)
        .await?;
    client.workflow_status(target).await?;
    client
        .list_workflows(&WorkflowFilter {
            workflow_ids: vec![target],
            ..WorkflowFilter::default()
        })
        .await?;
    client.list_workflow_steps(target).await?;
    let attributes = serde_json::Map::from_iter([("k".to_owned(), serde_json::json!(1))]);
    client
        .update_workflow_attributes(target, Some(&attributes))
        .await?;
    client
        .merge_workflow_attributes(target, &attributes)
        .await?;
    client.select_workflow(&[target]).await?;
    client.join_workflows(&[target]).await?;
    let mut values = client.read_stream::<String>(target, "out", Default::default());
    while values.next().await?.is_some() {}
    client
        .read_stream_value::<String>(target, "out", 0, Default::default())
        .await?;
    let handle = client.retrieve_workflow::<String, EngineOnly>(target);
    handle.status().await?;
    handle.result().await?;
    client
        .register_queue(
            "cs-registered",
            QueueOptions::default(),
            QueueConflict::AlwaysUpdate,
        )
        .await?;
    client.list_queues().await?;
    client
        .update_queue(
            "cs-registered",
            QueueChange {
                worker_concurrency: Change::Set(Some(2)),
                ..QueueChange::default()
            },
        )
        .await?;
    client.delete_queue("cs-registered").await?;
    let spec = ScheduleSpec::for_workflow("cs-created", "cs-scheduled", YEARLY, &0u32)?;
    client.create_schedule(&spec).await?;
    let applied = [ScheduleSpec::for_workflow(
        "cs-applied",
        "cs-scheduled",
        YEARLY,
        &0u32,
    )?];
    client.apply_schedules(&applied).await?;
    client.list_schedules(&ScheduleFilter::default()).await?;
    client.get_schedule("cs-created").await?;
    client
        .update_schedule(
            "cs-created",
            &ScheduleChange {
                context: Change::Set(serde_json::json!(1)),
                ..ScheduleChange::default()
            },
        )
        .await?;
    client.pause_schedule("cs-created").await?;
    client.resume_schedule("cs-created").await?;
    client.delete_schedule("cs-created").await?;
    client.list_app_versions().await?;
    client.latest_app_version().await?;
    client.set_latest_app_version(APP_VERSION).await?;
    client
        .set_workflow_delay(
            child.workflow_id(),
            WorkflowDelay::For(Duration::from_secs(60)),
        )
        .await?;
    client.cancel(child.workflow_id()).await?;
    client
        .cancel_all(&[portable.workflow_id()], Children::Skip)
        .await?;
    client
        .resume_with::<String, EngineOnly>(
            child.workflow_id(),
            ResumeOptions {
                queue_name: Some(UNPOLLED),
                ..ResumeOptions::default()
            },
        )
        .await?;
    client
        .resume_all::<String, EngineOnly>(
            &[portable.workflow_id()],
            ResumeOptions {
                queue_name: Some(UNPOLLED),
                ..ResumeOptions::default()
            },
        )
        .await?;
    client.fork::<String, EngineOnly>(target, 0).await?;
    client
        .fork_all::<String, EngineOnly>(&[Fork::new(target, 0)], ForkOptions::default())
        .await?;
    client.delete(child.workflow_id()).await?;
    client
        .delete_all(&[portable.workflow_id()], Children::Skip)
        .await?;
    client.rewind::<String, EngineOnly>(target).await?;
    let failed = client
        .send("cs-no-such-workflow", &3u32)
        .await
        .expect_err("a send to no workflow succeeded");
    Ok(failed.to_string())
}

/// **Each client call from a workflow body is its own `DBOSClient.*` step**, in call order, and a
/// call that fails records its error. The enqueued workflow is a child, under the id derived from
/// the calling workflow's application, its id and the step.
#[tokio::test]
async fn each_client_call_from_a_workflow_body_is_its_named_step() {
    bounded(async {
        let db = test_database().await;
        let app = "client-steps-each";
        let dbos = DBOS::new(config(app, &db));
        let client = client(app, &db).await;
        let target = register_target(&dbos);
        register_scheduled(&dbos);
        let caller = dbos
            .register_workflow("cs-caller", {
                let client = client.clone();
                move |target_id: String| {
                    let client = client.clone();
                    async move { call_everything(&client, &target_id).await }
                }
            })
            .unwrap();
        dbos.launch().await.expect("launch failed");

        target
            .run_with((), run("cs-each-target"))
            .await
            .expect("the target failed");
        let caller_id = "cs-each-caller";
        let failure = caller
            .run_with("cs-each-target".to_owned(), run(caller_id))
            .await
            .expect("the caller failed");

        let steps = steps_of(&db, caller_id).await;
        assert_eq!(
            names(&steps),
            EVERY_CALL
                .iter()
                .enumerate()
                .map(|(id, name)| (i32::try_from(id).unwrap(), *name))
                .collect::<Vec<_>>()
        );
        let (last, others) = steps.split_last().unwrap();
        for step in others {
            assert_eq!(step.error, None, "{} failed", step.step_name);
        }
        let recorded = last
            .error
            .as_deref()
            .expect("the failed send recorded no error");
        assert!(
            recorded.contains("cs-no-such-workflow"),
            "{recorded} does not name the missing workflow; the caller saw {failure}"
        );
        assert_eq!(
            steps[0].child_workflow_id.as_deref(),
            Some(format!("{app}:{caller_id}-0").as_str()),
            "the enqueue's child"
        );
        assert_eq!(
            steps[1].child_workflow_id.as_deref(),
            Some(format!("{app}:{caller_id}-1").as_str()),
            "the portable enqueue's child"
        );
        assert_eq!(steps[0].output, None);

        client.close().await;
        dbos.shutdown().await;
    })
    .await;
}

/// **A replay returns what the first run recorded, and makes no call**: a listing answers with the
/// rows the first run saw, and a failed send fails again without sending, though the destination
/// now exists. A client call inside a step is part of that step, not a step of its own.
#[tokio::test]
async fn a_replay_returns_the_recorded_answer_without_calling_again() {
    bounded(async {
        let db = test_database().await;
        let app = "client-steps-replay";
        let dbos = DBOS::new(config(app, &db));
        let client = client(app, &db).await;
        let target = register_target(&dbos);
        let lister = dbos
            .register_workflow("cs-lister", {
                let client = client.clone();
                move |()| {
                    let client = client.clone();
                    async move {
                        let filter = WorkflowFilter {
                            names: vec!["cs-target"],
                            ..WorkflowFilter::default()
                        };
                        let found = client.list_workflows(&filter).await?;
                        let in_step = dbos::step("cs-listing-step", {
                            let client = client.clone();
                            move || {
                                let client = client.clone();
                                async move {
                                    let filter = WorkflowFilter {
                                        names: vec!["cs-target"],
                                        ..WorkflowFilter::default()
                                    };
                                    Ok::<_, Error>(client.list_workflows(&filter).await?.len())
                                }
                            }
                        })
                        .await?;
                        let ids: Vec<String> =
                            found.into_iter().map(|row| row.workflow_id).collect();
                        Ok::<_, Error>((ids, in_step))
                    }
                }
            })
            .unwrap();
        let sender = dbos
            .register_workflow("cs-sender", {
                let client = client.clone();
                move |()| {
                    let client = client.clone();
                    async move {
                        let sent = client.send("cs-late", &1u32).await;
                        Ok::<_, Error>(sent.err().map(|error| error.to_string()))
                    }
                }
            })
            .unwrap();
        dbos.launch().await.expect("launch failed");

        target.run_with((), run("cs-first")).await.unwrap();
        let listed = lister.run_with((), run("cs-lister-1")).await.unwrap();
        assert_eq!(listed, (vec!["cs-first".to_owned()], 1));
        assert_eq!(
            names(&steps_of(&db, "cs-lister-1").await),
            [(0, "DBOSClient.listWorkflows"), (1, "cs-listing-step")]
        );

        target.run_with((), run("cs-second")).await.unwrap();
        let replayed: (Vec<String>, usize) = replay(&dbos, "cs-lister-1", 2).await.unwrap();
        assert_eq!(replayed, listed, "the replay listed again");

        let failed = sender.run_with((), run("cs-sender-1")).await.unwrap();
        let failure = failed.expect("a send to no workflow succeeded");
        let steps = steps_of(&db, "cs-sender-1").await;
        assert_eq!(names(&steps), [(0, "DBOSClient.send")]);
        assert!(
            steps[0].error.is_some(),
            "the failed send recorded no error"
        );

        target.run_with((), run("cs-late")).await.unwrap();
        let replayed: Option<String> = replay(&dbos, "cs-sender-1", 1).await.unwrap();
        assert_eq!(replayed, Some(failure), "the replay sent again");
        let sent = sqlx::query_scalar::<_, i64>(
            r#"SELECT count(*) FROM "dbos"."notifications" WHERE destination_uuid = 'cs-late'"#,
        )
        .fetch_one(&db.pool().await)
        .await
        .unwrap();
        assert_eq!(sent, 0, "the replay sent the message");

        client.close().await;
        dbos.shutdown().await;
    })
    .await;
}

/// **A client's status reads record the workflow's record, without its payloads**, and a replay
/// returns it as the first run read it.
#[tokio::test]
async fn a_status_read_replays_the_record_the_first_run_read() {
    /// What `workflow_status` answered for the target and for no workflow, and what the target's
    /// handle did.
    type Seen = (
        Option<WorkflowStatus>,
        Option<WorkflowStatus>,
        WorkflowStatus,
    );

    bounded(async {
        let db = test_database().await;
        let app = "client-steps-status";
        let dbos = DBOS::new(config(app, &db));
        let client = client(app, &db).await;
        let watcher = dbos
            .register_workflow("cs-watcher", {
                let client = client.clone();
                move |target: String| {
                    let client = client.clone();
                    async move {
                        let found = client.workflow_status(&target).await?;
                        let missing = client.workflow_status("cs-no-such-workflow").await?;
                        let handle = client.retrieve_workflow::<String, EngineOnly>(&target);
                        Ok::<Seen, Error>((found, missing, handle.status().await?))
                    }
                }
            })
            .unwrap();
        dbos.launch().await.expect("launch failed");

        let target: WorkflowHandle<String> =
            client.enqueue("cs-target", UNPOLLED, 5u32).await.unwrap();
        let target = target.workflow_id().to_owned();
        let first = watcher
            .run_with(target.clone(), run("cs-watcher-1"))
            .await
            .unwrap();
        let (found, missing, by_handle) = &first;
        assert_eq!(by_handle.status, WorkflowState::Enqueued);
        assert_eq!(by_handle.queue_name.as_deref(), Some(UNPOLLED));
        assert_eq!(by_handle.input, None, "the record carries the input");
        assert_eq!(found.as_ref(), Some(by_handle));
        assert_eq!(*missing, None);
        assert_eq!(
            names(&steps_of(&db, "cs-watcher-1").await),
            [
                (0, "DBOSClient.getWorkflow"),
                (1, "DBOSClient.getWorkflow"),
                (2, "DBOSClient.getStatus")
            ]
        );

        client.cancel(&target).await.unwrap();
        let replayed: Seen = replay(&dbos, "cs-watcher-1", 3).await.unwrap();
        assert_eq!(replayed, first, "the replay read the status again");

        client.close().await;
        dbos.shutdown().await;
    })
    .await;
}

/// **A handle a client call answers with is recorded as its workflow id**, and a replay rebuilds
/// the handle from it without calling again: the fork is not made twice, and the result is the
/// recorded one.
#[tokio::test]
async fn a_handle_from_a_client_call_is_rebuilt_from_the_recorded_id() {
    bounded(async {
        let db = test_database().await;
        let app = "client-steps-handle";
        let dbos = DBOS::new(config(app, &db));
        let client = client(app, &db).await;
        let target = register_target(&dbos);
        let forker = dbos
            .register_workflow("cs-forker", {
                let client = client.clone();
                move |source: String| {
                    let client = client.clone();
                    async move {
                        let fork = client.fork::<String, EngineOnly>(&source, 0).await?;
                        let id = fork.workflow_id().to_owned();
                        Ok::<_, Error>((id, fork.result().await?))
                    }
                }
            })
            .unwrap();
        dbos.launch().await.expect("launch failed");

        target.run_with((), run("cs-source")).await.unwrap();
        let first = forker
            .run_with("cs-source".to_owned(), run("cs-forker-1"))
            .await
            .unwrap();
        assert_eq!(first.1, "done");
        assert_eq!(
            names(&steps_of(&db, "cs-forker-1").await),
            [(0, "DBOSClient.forkWorkflow"), (1, "DBOSClient.getResult")]
        );

        let replayed: (String, String) = replay(&dbos, "cs-forker-1", 2).await.unwrap();
        assert_eq!(replayed, first);
        let forks = client
            .list_workflows(&WorkflowFilter {
                forked_from: vec!["cs-source"],
                ..WorkflowFilter::default()
            })
            .await
            .unwrap();
        assert_eq!(forks.len(), 1, "the replay forked again");

        client.close().await;
        dbos.shutdown().await;
    })
    .await;
}

/// **An enqueue from a workflow body records its child, and a replay does not enqueue again.** The
/// child's id is `{application}:{parent}-{step}`, after the application running the calling
/// workflow, where a child the workflow starts itself is `{parent}-{step}`. The child's row names
/// its parent, and the step names the child with no output. An enqueue that fails records its
/// error and no child.
#[tokio::test]
async fn an_enqueue_from_a_workflow_records_its_child_once() {
    bounded(async {
        let db = test_database().await;
        let app = "client-steps-enqueue";
        let dbos = DBOS::new(config(app, &db));
        let client = client(app, &db).await;
        let target = register_target(&dbos);
        let enqueuer = dbos
            .register_workflow("cs-enqueuer", {
                let (client, target) = (client.clone(), target.clone());
                move |workflow_id: Option<String>| {
                    let (client, target) = (client.clone(), target.clone());
                    async move {
                        let enqueued: WorkflowHandle<String> = client
                            .enqueue_with(
                                "cs-target",
                                (),
                                match workflow_id.as_deref() {
                                    Some(id) => EnqueueOptions {
                                        workflow_id: Some(id),
                                        workflow_id_reuse_policy: WorkflowIdReusePolicy::Reject,
                                        ..EnqueueOptions::new(UNPOLLED)
                                    },
                                    None => EnqueueOptions::new(UNPOLLED),
                                },
                            )
                            .await?;
                        let started = target
                            .start_with(
                                (),
                                StartOptions {
                                    queue: Some(QueueRequest::new(UNPOLLED)),
                                    ..StartOptions::default()
                                },
                            )
                            .await?;
                        Ok::<_, Error>((
                            enqueued.workflow_id().to_owned(),
                            started.workflow_id().to_owned(),
                        ))
                    }
                }
            })
            .unwrap();
        dbos.launch().await.expect("launch failed");

        let parent = "cs-parent";
        let (child, started) = enqueuer.run_with(None, run(parent)).await.unwrap();
        assert_eq!(child, format!("{app}:{parent}-0"), "the client's child");
        assert_eq!(started, format!("{parent}-1"), "the workflow's own child");
        let steps = steps_of(&db, parent).await;
        assert_eq!(
            steps
                .iter()
                .map(|step| (step.step_name.as_str(), step.child_workflow_id.as_deref()))
                .collect::<Vec<_>>(),
            [
                ("DBOSClient.enqueue", Some(child.as_str())),
                ("cs-target", Some(started.as_str())),
            ]
        );
        assert_eq!(steps[0].output, None);
        let row = reader(&db)
            .await
            .get_workflow(&child)
            .await
            .unwrap()
            .expect("the child is missing");
        assert_eq!(row.parent_workflow_id.as_deref(), Some(parent));

        let refused = enqueuer
            .run_with(Some(child.clone()), run("cs-refused-parent"))
            .await;
        assert!(refused.is_err(), "an enqueue under a taken id succeeded");
        let steps = steps_of(&db, "cs-refused-parent").await;
        assert_eq!(names(&steps), [(0, "DBOSClient.enqueue")]);
        assert!(
            steps[0].error.is_some(),
            "the failed enqueue recorded no error"
        );
        assert_eq!(steps[0].child_workflow_id, None);

        // Deleted, so an insert the replay made would bring it back.
        delete_row(&db, &child).await;
        let replayed: (String, String) = replay(&dbos, parent, 2).await.unwrap();
        assert_eq!(replayed, (child.clone(), started));
        assert!(
            reader(&db)
                .await
                .get_workflow(&child)
                .await
                .unwrap()
                .is_none(),
            "the replay enqueued again"
        );

        client.close().await;
        dbos.shutdown().await;
    })
    .await;
}

/// **An enqueue step that runs again recognizes the child it inserted**, under the reuse policy
/// that refuses every other caller: its creator token names the parent's step, the same on every
/// run. A caller outside the workflow is refused.
#[tokio::test]
async fn an_enqueue_step_run_again_recognizes_its_child() {
    bounded(async {
        let db = test_database().await;
        let app = "client-steps-rerun";
        let dbos = DBOS::new(config(app, &db));
        let client = client(app, &db).await;
        register_target(&dbos);
        let child = "cs-rerun-child";
        let options = EnqueueOptions {
            workflow_id: Some(child),
            workflow_id_reuse_policy: WorkflowIdReusePolicy::Reject,
            ..EnqueueOptions::new(UNPOLLED)
        };
        let enqueuer = dbos
            .register_workflow("cs-rerun", {
                let client = client.clone();
                let options = options.clone();
                move |()| {
                    let (client, options) = (client.clone(), options.clone());
                    async move {
                        let handle: WorkflowHandle<String> = client
                            .enqueue_with("cs-target", (), options.clone())
                            .await?;
                        Ok::<_, Error>(handle.workflow_id().to_owned())
                    }
                }
            })
            .unwrap();
        dbos.launch().await.expect("launch failed");

        let parent = "cs-rerun-parent";
        assert_eq!(enqueuer.run_with((), run(parent)).await.unwrap(), child);
        let creator = sqlx::query_scalar::<_, Option<String>>(
            r#"SELECT creator_xid FROM "dbos"."workflow_status" WHERE workflow_uuid = $1"#,
        )
        .bind(child)
        .fetch_one(&db.pool().await)
        .await
        .unwrap();
        assert_eq!(creator, Some(format!("{app}::{parent}:0")));

        // Every step runs again, as it would after a crash between the insert and its record.
        let again: String = replay(&dbos, parent, 0).await.unwrap();
        assert_eq!(again, child);
        let steps = steps_of(&db, parent).await;
        assert_eq!(
            steps
                .iter()
                .map(|step| (step.step_name.as_str(), step.child_workflow_id.as_deref()))
                .collect::<Vec<_>>(),
            [("DBOSClient.enqueue", Some(child))]
        );

        let outside = client
            .enqueue_with::<_, String, EngineOnly>("cs-target", (), options)
            .await;
        assert!(
            matches!(
                outside,
                Err(Error::SystemDatabase(
                    dbos::sysdb::Error::WorkflowIdInUse { .. }
                ))
            ),
            "{outside:?}"
        );

        client.close().await;
        dbos.shutdown().await;
    })
    .await;
}

/// **A call that carries no key of its own is repeated by a rerun.** With every step run again, as
/// after a crash between a call and its record, a fork with no fork id forks again, and a schedule
/// creation fails on the name.
#[tokio::test]
async fn a_rerun_repeats_the_calls_that_carry_no_key() {
    bounded(async {
        let db = test_database().await;
        let app = "client-steps-rerun-unkeyed";
        let dbos = DBOS::new(config(app, &db));
        let client = client(app, &db).await;
        let target = register_target(&dbos);
        register_scheduled(&dbos);
        let caller = dbos
            .register_workflow("cs-unkeyed", {
                let client = client.clone();
                move |source: String| {
                    let client = client.clone();
                    async move {
                        client.fork::<String, EngineOnly>(&source, 0).await?;
                        let spec =
                            ScheduleSpec::for_workflow("cs-once", "cs-scheduled", YEARLY, &0u32)?;
                        let created = client.create_schedule(&spec).await;
                        Ok::<_, Error>(created.err().map(|error| error.to_string()))
                    }
                }
            })
            .unwrap();
        dbos.launch().await.expect("launch failed");

        target.run_with((), run("cs-unkeyed-source")).await.unwrap();
        let first = caller
            .run_with("cs-unkeyed-source".to_owned(), run("cs-unkeyed-1"))
            .await
            .unwrap();
        assert_eq!(first, None);
        let again: Option<String> = replay(&dbos, "cs-unkeyed-1", 0).await.unwrap();
        assert!(again.is_some(), "the rerun created the schedule again");

        let forks = client
            .list_workflows(&WorkflowFilter {
                forked_from: vec!["cs-unkeyed-source"],
                ..WorkflowFilter::default()
            })
            .await
            .unwrap();
        assert_eq!(forks.len(), 2);

        client.close().await;
        dbos.shutdown().await;
    })
    .await;
}

/// The stored ids of the messages sent to `destination`, in order.
async fn message_ids(db: &TestDatabase, destination: &str) -> Vec<String> {
    sqlx::query_scalar::<_, String>(
        r#"SELECT message_uuid FROM "dbos"."notifications" WHERE destination_uuid = $1
           ORDER BY message_uuid"#,
    )
    .bind(destination)
    .fetch_all(&db.pool().await)
    .await
    .unwrap()
}

/// **A client's keyless send from a workflow body is keyed after its step**, under the calling
/// application's name rather than the client's; a key the caller gives wins.
#[tokio::test]
async fn a_client_send_from_a_workflow_is_keyed_after_its_step() {
    bounded(async {
        let db = test_database().await;
        let app = "client-steps-send-key";
        let dbos = DBOS::new(config(app, &db));
        let client = client("client-steps-send-key-client", &db).await;
        let target = register_target(&dbos);
        let sender = dbos
            .register_workflow("cs-keyed-sender", {
                let client = client.clone();
                move |destination: String| {
                    let client = client.clone();
                    async move {
                        a_step().await?;
                        client.send(&destination, &1u32).await?;
                        client
                            .send_with(
                                SendMessage {
                                    idempotency_key: Some("mine"),
                                    ..SendMessage::new(&destination, &2u32)
                                },
                                SendOptions::default(),
                            )
                            .await?;
                        Ok::<_, Error>(())
                    }
                }
            })
            .unwrap();
        dbos.launch().await.expect("launch failed");

        let destination = "cs-keyed-destination";
        target.run_with((), run(destination)).await.unwrap();
        let parent = "cs-keyed-sender-1";
        sender
            .run_with(destination.to_owned(), run(parent))
            .await
            .unwrap();
        assert_eq!(
            message_ids(&db, destination).await,
            [
                format!("{app}:{parent}::1::0::{destination}"),
                format!("mine::{destination}"),
            ]
        );

        client.close().await;
        dbos.shutdown().await;
    })
    .await;
}

/// **A client send that runs again after a crash delivers once.** The send's step row is lost, as
/// in a crash between the send and its record, and recovery sends again under the same key.
#[tokio::test]
async fn a_client_send_run_again_after_a_crash_delivers_once() {
    bounded(async {
        let db = test_database().await;
        let app = "client-steps-send-crash";
        let dbos = DBOS::new(config(app, &db));
        let client = client(app, &db).await;
        let target = register_target(&dbos);
        let sender = dbos
            .register_workflow("cs-crash-sender", {
                let client = client.clone();
                move |destination: String| {
                    let client = client.clone();
                    async move {
                        client.send(&destination, &1u32).await?;
                        Ok::<_, Error>(())
                    }
                }
            })
            .unwrap();
        dbos.launch().await.expect("launch failed");

        let destination = "cs-crash-destination";
        target.run_with((), run(destination)).await.unwrap();
        let parent = "cs-crash-sender-1";
        sender
            .run_with(destination.to_owned(), run(parent))
            .await
            .unwrap();
        assert_eq!(message_ids(&db, destination).await.len(), 1);

        let pool = db.pool().await;
        sqlx::query(
            r#"DELETE FROM "dbos"."operation_outputs" WHERE workflow_uuid = $1 AND function_id = 0"#,
        )
        .bind(parent)
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query(
            r#"UPDATE "dbos"."workflow_status" SET status = 'PENDING' WHERE workflow_uuid = $1"#,
        )
        .bind(parent)
        .execute(&pool)
        .await
        .unwrap();
        let executor = dbos.executor_id().unwrap();
        let recovered = dbos.recover_workflows(&[executor.as_str()]).await.unwrap();
        assert_eq!(recovered, [parent]);
        let recovery = dbos
            .retrieve_workflow::<(), EngineOnly>(parent)
            .unwrap()
            .result();
        tokio::time::timeout(DEADLINE, recovery)
            .await
            .expect("the recovery did not finish")
            .unwrap();
        assert_eq!(
            names(&steps_of(&db, parent).await),
            [(0, "DBOSClient.send")]
        );
        assert_eq!(
            message_ids(&db, destination).await,
            [format!("{app}:{parent}::0::0::{destination}")],
            "the recovery delivered again"
        );

        client.close().await;
        dbos.shutdown().await;
    })
    .await;
}

/// **Each keyless message of a client's bulk send is keyed by its place in the batch**, and a
/// message with a key of its own keeps it.
#[tokio::test]
async fn a_client_bulk_send_from_a_workflow_keys_each_message_by_its_index() {
    bounded(async {
        let db = test_database().await;
        let app = "client-steps-bulk-key";
        let dbos = DBOS::new(config(app, &db));
        let client = client(app, &db).await;
        let target = register_target(&dbos);
        let sender = dbos
            .register_workflow("cs-bulk-sender", {
                let client = client.clone();
                move |destination: String| {
                    let client = client.clone();
                    async move {
                        client
                            .send_bulk(&[
                                SendMessage::new(&destination, &1u32),
                                SendMessage {
                                    idempotency_key: Some("mine"),
                                    ..SendMessage::new(&destination, &2u32)
                                },
                                SendMessage::new(&destination, &3u32),
                            ])
                            .await?;
                        Ok::<_, Error>(())
                    }
                }
            })
            .unwrap();
        dbos.launch().await.expect("launch failed");

        let destination = "cs-bulk-destination";
        target.run_with((), run(destination)).await.unwrap();
        let parent = "cs-bulk-sender-1";
        sender
            .run_with(destination.to_owned(), run(parent))
            .await
            .unwrap();
        assert_eq!(
            message_ids(&db, destination).await,
            [
                format!("{app}:{parent}::0::0::{destination}"),
                format!("{app}:{parent}::0::2::{destination}"),
                format!("mine::{destination}"),
            ]
        );

        client.close().await;
        dbos.shutdown().await;
    })
    .await;
}

/// **Outside a workflow a client's keyless send is not keyed**: each send is a new message.
#[tokio::test]
async fn a_client_send_outside_a_workflow_is_not_keyed() {
    bounded(async {
        let db = test_database().await;
        let app = "client-steps-send-outside";
        let dbos = DBOS::new(config(app, &db));
        let client = client(app, &db).await;
        let target = register_target(&dbos);
        dbos.launch().await.expect("launch failed");

        let destination = "cs-outside-destination";
        target.run_with((), run(destination)).await.unwrap();
        client.send(destination, &1u32).await.unwrap();
        client.send(destination, &1u32).await.unwrap();
        client
            .send_bulk(&[SendMessage::new(destination, &2u32)])
            .await
            .unwrap();
        let ids = message_ids(&db, destination).await;
        assert_eq!(ids.len(), 3, "{ids:?}");
        for id in &ids {
            let generated = id
                .strip_suffix(&format!("::{destination}"))
                .unwrap_or_else(|| panic!("{id} is not addressed to {destination}"));
            assert!(
                uuid::Uuid::parse_str(generated).is_ok(),
                "{id} is not a generated id"
            );
        }

        client.close().await;
        dbos.shutdown().await;
    })
    .await;
}

/// **A registered queue is rebuilt from its step on replay**, with the configuration the first run
/// registered, whatever the row says now.
#[tokio::test]
async fn a_registered_queue_is_rebuilt_from_its_step() {
    bounded(async {
        let db = test_database().await;
        let app = "client-steps-queue";
        let dbos = DBOS::new(config(app, &db));
        let client = client(app, &db).await;
        let registrar = dbos
            .register_workflow("cs-registrar", {
                let client = client.clone();
                move |()| {
                    let client = client.clone();
                    async move {
                        let queue = client
                            .register_queue(
                                "cs-recorded",
                                QueueOptions {
                                    worker_concurrency: Some(3),
                                    ..QueueOptions::default()
                                },
                                QueueConflict::AlwaysUpdate,
                            )
                            .await?;
                        Ok::<_, Error>(queue.worker_concurrency())
                    }
                }
            })
            .unwrap();
        dbos.launch().await.expect("launch failed");

        assert_eq!(
            registrar.run_with((), run("cs-registrar-1")).await.unwrap(),
            Some(3)
        );
        assert_eq!(
            names(&steps_of(&db, "cs-registrar-1").await),
            [(0, "DBOSClient.registerQueue")]
        );
        client
            .update_queue(
                "cs-recorded",
                QueueChange {
                    worker_concurrency: Change::Set(Some(4)),
                    ..QueueChange::default()
                },
            )
            .await
            .unwrap();
        let replayed: Option<i32> = replay(&dbos, "cs-registrar-1", 1).await.unwrap();
        assert_eq!(replayed, Some(3));

        client.close().await;
        dbos.shutdown().await;
    })
    .await;
}

/// **A client's stream read from a workflow body records each value, and the end, in the
/// workflow's database**, one step each; the same read inside a step records nothing of its own. A
/// replay returns the recorded values after the stream's workflow is deleted.
#[tokio::test]
async fn a_client_stream_read_records_each_value() {
    bounded(async {
        let db = test_database().await;
        let app = "client-steps-stream";
        let dbos = DBOS::new(config(app, &db));
        let client = client(app, &db).await;
        let target = register_target(&dbos);
        let streamer = dbos
            .register_workflow("cs-streamer", {
                let client = client.clone();
                move |source: String| {
                    let client = client.clone();
                    async move {
                        let mut read = Vec::new();
                        let mut values =
                            client.read_stream::<String>(&source, "out", Default::default());
                        while let Some(value) = values.next().await? {
                            read.push(value);
                        }
                        let in_step = dbos::step("cs-stream-step", {
                            let (client, source) = (client.clone(), source.clone());
                            move || {
                                let (client, source) = (client.clone(), source.clone());
                                async move {
                                    let mut read = Vec::new();
                                    let mut values = client.read_stream::<String>(
                                        &source,
                                        "out",
                                        Default::default(),
                                    );
                                    while let Some(value) = values.next().await? {
                                        read.push(value);
                                    }
                                    Ok::<_, Error>(read)
                                }
                            }
                        })
                        .await?;
                        let at_zero = client
                            .read_stream_value::<String>(&source, "out", 0, Default::default())
                            .await?;
                        Ok::<_, Error>((read, in_step, at_zero))
                    }
                }
            })
            .unwrap();
        dbos.launch().await.expect("launch failed");

        target.run_with((), run("cs-stream-source")).await.unwrap();
        let first = streamer
            .run_with("cs-stream-source".to_owned(), run("cs-streamer-1"))
            .await
            .unwrap();
        let ab = vec!["a".to_owned(), "b".to_owned()];
        assert_eq!(first, (ab.clone(), ab, "a".to_owned()));
        assert_eq!(
            names(&steps_of(&db, "cs-streamer-1").await),
            [
                (0, "DBOSClient.readStream"),
                (1, "DBOSClient.readStream"),
                (2, "DBOSClient.readStream"),
                (3, "cs-stream-step"),
                (4, "DBOSClient.readStreamValue"),
            ]
        );

        client.delete("cs-stream-source").await.unwrap();
        let replayed: (Vec<String>, Vec<String>, String) =
            replay(&dbos, "cs-streamer-1", 5).await.unwrap();
        assert_eq!(replayed, first);

        client.close().await;
        dbos.shutdown().await;
    })
    .await;
}

/// **`trigger_schedule` and `backfill_schedule` are refused in a workflow body, before they take a
/// step id**, so the next step takes the id they would have; inside a step they are plain calls.
#[tokio::test]
async fn triggering_or_backfilling_a_schedule_is_refused_in_a_workflow_body() {
    bounded(async {
        let db = test_database().await;
        let app = "client-steps-refused";
        let dbos = DBOS::new(config(app, &db));
        let client = client(app, &db).await;
        let scheduled = register_scheduled(&dbos);
        let in_body = dbos
            .register_workflow("cs-in-body", {
                let client = client.clone();
                move |backfill: bool| {
                    let client = client.clone();
                    async move {
                        let refused = if backfill {
                            client
                                .backfill_schedule::<(), EngineOnly>(
                                    "cs-refused",
                                    std::time::UNIX_EPOCH,
                                    std::time::SystemTime::now(),
                                )
                                .await
                                .err()
                        } else {
                            client
                                .trigger_schedule::<(), EngineOnly>("cs-refused")
                                .await
                                .err()
                        };
                        a_step().await?;
                        Ok::<_, Error>(refused.map(|error| error.to_string()))
                    }
                }
            })
            .unwrap();
        let in_step = dbos
            .register_workflow("cs-in-step", {
                let client = client.clone();
                move |()| {
                    let client = client.clone();
                    dbos::step("cs-trigger", move || {
                        let client = client.clone();
                        async move {
                            let triggered = client
                                .trigger_schedule::<(), EngineOnly>("cs-refused")
                                .await?;
                            Ok::<_, Error>(triggered.workflow_id().to_owned())
                        }
                    })
                }
            })
            .unwrap();
        dbos.launch().await.expect("launch failed");
        client
            .create_schedule(&ScheduleSpec::new("cs-refused", &scheduled, YEARLY, &0u32).unwrap())
            .await
            .unwrap();

        for (backfill, operation) in [
            (false, "DBOSClient.triggerSchedule"),
            (true, "DBOSClient.backfillSchedule"),
        ] {
            let id = format!("cs-in-body-{backfill}");
            let refused = in_body.run_with(backfill, run(&id)).await.unwrap();
            assert_eq!(
                refused,
                Some(format!(
                    "{operation} cannot be called from a workflow; call it from a step"
                ))
            );
            assert_eq!(names(&steps_of(&db, &id).await), [(0, "cs-step")]);
        }

        in_step
            .run_with((), run("cs-in-step-1"))
            .await
            .expect("a trigger inside a step was refused");

        client.close().await;
        dbos.shutdown().await;
    })
    .await;
}

/// **Client calls built together in a workflow body take their step ids in the order they are
/// built**, whatever order they are driven in, so a replay finds each where it recorded it.
#[tokio::test]
async fn concurrent_client_calls_take_their_step_ids_in_call_order() {
    bounded(async {
        let db = test_database().await;
        let app = "client-steps-concurrent";
        let dbos = DBOS::new(config(app, &db));
        let client = client(app, &db).await;
        let scheduled = register_scheduled(&dbos);
        let caller = dbos
            .register_workflow("cs-concurrent", {
                let client = client.clone();
                move |()| {
                    let client = client.clone();
                    async move {
                        let created = ScheduleSpec::for_workflow(
                            "cs-created",
                            "cs-scheduled",
                            YEARLY,
                            &1u32,
                        )?;
                        let change = ScheduleChange {
                            context: Change::Set(serde_json::json!(2)),
                            ..ScheduleChange::default()
                        };
                        let applied = [ScheduleSpec::for_workflow(
                            "cs-applied",
                            "cs-scheduled",
                            YEARLY,
                            &3u32,
                        )?];
                        // Built in call order, and driven in the reverse order.
                        let a = client.create_schedule(&created);
                        let b = client.list_queues();
                        let c = client.update_schedule("cs-existing", &change);
                        let d = client.list_queues();
                        let e = client.apply_schedules(&applied);
                        let f = client.list_queues();
                        let (f, e, d, c, b, a) = tokio::join!(f, e, d, c, b, a);
                        a?;
                        b?;
                        c?;
                        d?;
                        e?;
                        f?;
                        Ok::<_, Error>(())
                    }
                }
            })
            .unwrap();
        dbos.launch().await.expect("launch failed");
        client
            .create_schedule(&ScheduleSpec::new("cs-existing", &scheduled, YEARLY, &0u32).unwrap())
            .await
            .unwrap();

        caller.run_with((), run("cs-concurrent-1")).await.unwrap();
        assert_eq!(
            names(&steps_of(&db, "cs-concurrent-1").await),
            [
                (0, "DBOSClient.createSchedule"),
                (1, "DBOSClient.listQueues"),
                (2, "DBOSClient.updateSchedule"),
                (3, "DBOSClient.listQueues"),
                (4, "DBOSClient.applySchedules"),
                (5, "DBOSClient.listQueues"),
            ]
        );
        replay::<()>(&dbos, "cs-concurrent-1", 6).await.unwrap();

        client.close().await;
        dbos.shutdown().await;
    })
    .await;
}

/// **A client on another database records its calls in the calling workflow's own**: the enqueue
/// and the listing go to the client's database, the steps to the workflow's, and the enqueued row
/// names its parent though no row of the parent is there.
#[tokio::test]
async fn a_client_on_another_database_records_in_the_workflows_own() {
    bounded(async {
        let db = test_database().await;
        let elsewhere = test_database().await;
        let app = "client-steps-elsewhere";
        let dbos = DBOS::new(config(app, &db));
        // Another application's name, so the derived id shows whose it carries.
        let client = client("client-steps-remote", &elsewhere).await;
        let caller = dbos
            .register_workflow("cs-elsewhere", {
                let client = client.clone();
                move |()| {
                    let client = client.clone();
                    async move {
                        let child: WorkflowHandle<String> =
                            client.enqueue("cs-remote", UNPOLLED, ()).await?;
                        let filter = WorkflowFilter {
                            names: vec!["cs-remote"],
                            ..WorkflowFilter::default()
                        };
                        let listed = client.list_workflows(&filter).await?.len();
                        Ok::<_, Error>((child.workflow_id().to_owned(), listed))
                    }
                }
            })
            .unwrap();
        dbos.launch().await.expect("launch failed");

        let parent = "cs-elsewhere-1";
        let (child, listed) = caller.run_with((), run(parent)).await.unwrap();
        assert_eq!(child, format!("{app}:{parent}-0"));
        assert_eq!(listed, 1, "the listing did not read the client's database");
        let steps = steps_of(&db, parent).await;
        assert_eq!(
            steps
                .iter()
                .map(|step| (step.step_name.as_str(), step.child_workflow_id.as_deref()))
                .collect::<Vec<_>>(),
            [
                ("DBOSClient.enqueue", Some(child.as_str())),
                ("DBOSClient.listWorkflows", None),
            ]
        );
        let row = reader(&elsewhere)
            .await
            .get_workflow(&child)
            .await
            .unwrap()
            .expect("the child is not in the client's database");
        assert_eq!(row.parent_workflow_id.as_deref(), Some(parent));
        assert!(
            reader(&db)
                .await
                .get_workflow(&child)
                .await
                .unwrap()
                .is_none(),
            "the child was enqueued in the workflow's database"
        );

        // Deleted, so an insert the replay made would bring it back.
        delete_row(&elsewhere, &child).await;
        let replayed: (String, usize) = replay(&dbos, parent, 2).await.unwrap();
        assert_eq!(replayed, (child.clone(), 1));
        assert!(
            reader(&elsewhere)
                .await
                .get_workflow(&child)
                .await
                .unwrap()
                .is_none(),
            "the replay enqueued again"
        );

        client.close().await;
        dbos.shutdown().await;
    })
    .await;
}

/// A migrated database of its own, never pooled, so a schema a test breaks is never handed on.
async fn database_to_break() -> TestDatabase {
    let db = raw_database().await;
    PostgresSystemDatabase::connect(&dbos::sysdb::postgres::Config::new(db.url()))
        .await
        .expect("migration failed");
    db
}

/// Renames the `dbos` schema of `db` away, so every call to it fails on an undefined table.
async fn break_schema(db: &TestDatabase) {
    let pool = db.pool().await;
    // CockroachDB refuses to rename a schema while one of its functions reads one of its
    // tables. The engine calls none of them, so they are dropped and not restored.
    if db.backend() == Backend::Cockroach {
        let functions: Vec<(String, String)> = sqlx::query_as(
            "SELECT proname::text, pg_get_function_identity_arguments(oid)::text \
             FROM pg_proc WHERE pronamespace = 'dbos'::regnamespace",
        )
        .fetch_all(&pool)
        .await
        .unwrap();
        for (name, arguments) in functions {
            sqlx::query(sqlx::AssertSqlSafe(format!(
                r#"DROP FUNCTION "dbos"."{name}"({arguments})"#
            )))
            .execute(&pool)
            .await
            .unwrap();
        }
    }
    sqlx::query(r#"ALTER SCHEMA "dbos" RENAME TO "dbos_gone""#)
        .execute(&pool)
        .await
        .unwrap();
}

/// Undoes [`break_schema`].
async fn restore_schema(db: &TestDatabase) {
    sqlx::query(r#"ALTER SCHEMA "dbos_gone" RENAME TO "dbos""#)
        .execute(&db.pool().await)
        .await
        .unwrap();
}

/// A client call's error as the workflow body received it: the SQLSTATE of an unretried failure of
/// the client's database, or the whole error for any other.
fn failed(error: Error) -> String {
    match error {
        Error::SystemDatabase(dbos::sysdb::Error::Backend(dbos::sysdb::BackendError {
            sqlstate: Some(sqlstate),
            kind: dbos::sysdb::BackendErrorKind::Other,
            ..
        })) => sqlstate,
        other => format!("{other:?}"),
    }
}

/// What each client call in [`a_failure_of_the_clients_database_is_recorded_and_replayed`]
/// answered.
#[derive(Debug, PartialEq, serde::Serialize, serde::Deserialize)]
struct Answers {
    listed: Result<usize, String>,
    enqueued: Result<String, String>,
    awaited: Result<String, String>,
    read: Result<Option<String>, String>,
}

/// **An unretried failure of the client's database is recorded as its step's error**, as the error
/// it is, and a replay returns it without calling again: through a plain call, an enqueue and a
/// handle's result. A stream read's is returned and not recorded, and a replay reads again.
#[tokio::test]
async fn a_failure_of_the_clients_database_is_recorded_and_replayed() {
    bounded(async {
        let db = test_database().await;
        let elsewhere = database_to_break().await;
        let app = "client-steps-failing";
        let dbos = DBOS::new(config(app, &db));
        let client = client(app, &elsewhere).await;
        let caller = dbos
            .register_workflow("cs-failing", {
                let client = client.clone();
                move |()| {
                    let client = client.clone();
                    async move {
                        let listed = client
                            .list_workflows(&WorkflowFilter::default())
                            .await
                            .map(|rows| rows.len())
                            .map_err(failed);
                        let enqueued = client
                            .enqueue("cs-remote", UNPOLLED, ())
                            .await
                            .map(|child: WorkflowHandle<String>| child.workflow_id().to_owned())
                            .map_err(failed);
                        let awaited = client
                            .retrieve_workflow::<String, EngineOnly>("cs-awaited")
                            .result()
                            .await
                            .map_err(failed);
                        let mut values =
                            client.read_stream::<String>("cs-awaited", "out", Default::default());
                        let read = values.next().await.map_err(failed);
                        Ok::<_, Error>(Answers {
                            listed,
                            enqueued,
                            awaited,
                            read,
                        })
                    }
                }
            })
            .unwrap();
        dbos.launch().await.expect("launch failed");

        break_schema(&elsewhere).await;
        let parent = "cs-failing-1";
        let first = caller.run_with((), run(parent)).await.unwrap();
        // An undefined table: an unretried failure of the client's database, which each call hands
        // the body as it is.
        for (failure, step) in [
            (first.listed.as_ref().err(), "DBOSClient.listWorkflows"),
            (first.enqueued.as_ref().err(), "DBOSClient.enqueue"),
            (first.awaited.as_ref().err(), "DBOSClient.getResult"),
            (first.read.as_ref().err(), "DBOSClient.readStream"),
        ] {
            assert!(
                failure.is_some_and(|failure| failure == "42P01"),
                "{step} did not fail on the client's database: {first:?}"
            );
        }
        let steps = steps_of(&db, parent).await;
        assert_eq!(
            names(&steps),
            [
                (0, "DBOSClient.listWorkflows"),
                (1, "DBOSClient.enqueue"),
                (2, "DBOSClient.getResult"),
            ]
        );
        for step in &steps {
            assert!(step.error.is_some(), "{} recorded no error", step.step_name);
        }

        restore_schema(&elsewhere).await;
        let replayed: Answers = replay(&dbos, parent, 4).await.unwrap();
        assert_ne!(
            replayed.read, first.read,
            "the replay did not read the stream again"
        );
        let first = Answers {
            read: replayed.read.clone(),
            ..first
        };
        assert_eq!(replayed, first, "the replay called the client again");
        let enqueued = sqlx::query_scalar::<_, i64>(
            r#"SELECT count(*) FROM "dbos"."workflow_status" WHERE name = 'cs-remote'"#,
        )
        .fetch_one(&elsewhere.pool().await)
        .await
        .unwrap();
        assert_eq!(enqueued, 0, "the replay enqueued");

        client.close().await;
        dbos.shutdown().await;
    })
    .await;
}

/// **A workflow that returns a client call's database error fails with it**, on its first run and
/// on a replay alike, and a recovery does not run it again: through a plain call and a handle's
/// result. Through a stream read too, but a replay of that one reads again.
#[tokio::test]
async fn a_workflow_that_returns_a_clients_database_error_fails_with_it() {
    bounded(async {
        let db = test_database().await;
        let elsewhere = database_to_break().await;
        let app = "client-steps-returned";
        let dbos = DBOS::new(config(app, &db));
        let client = client(app, &elsewhere).await;
        let caller = dbos
            .register_workflow("cs-returned", {
                let client = client.clone();
                move |call: String| {
                    let client = client.clone();
                    async move {
                        match call.as_str() {
                            "list" => {
                                client.list_workflows(&WorkflowFilter::default()).await?;
                            }
                            "await" => {
                                client
                                    .retrieve_workflow::<String, EngineOnly>("cs-awaited")
                                    .result()
                                    .await?;
                            }
                            _ => {
                                client
                                    .read_stream::<String>("cs-awaited", "out", Default::default())
                                    .next()
                                    .await?;
                            }
                        }
                        Ok::<_, Error>(())
                    }
                }
            })
            .unwrap();
        dbos.launch().await.expect("launch failed");

        let calls = ["list", "await", "read"];
        let failed = |outcome: dbos::Result<()>| match outcome {
            Err(error) => failed(error),
            Ok(()) => panic!("the workflow did not fail with the client's error"),
        };
        let status = |parent: String| {
            let db = &db;
            async move {
                reader(db)
                    .await
                    .get_workflow(&parent)
                    .await
                    .unwrap()
                    .expect("the workflow is missing")
                    .status
            }
        };

        break_schema(&elsewhere).await;
        let mut firsts = Vec::new();
        for call in calls {
            let parent = format!("cs-returned-{call}");
            let first = failed(caller.run_with(call.to_owned(), run(&parent)).await);
            assert_eq!(first, "42P01", "{call}");
            assert_eq!(status(parent).await, WorkflowState::Error, "{call}");
            firsts.push(first);
        }
        let executor = dbos.executor_id().unwrap();
        let recovered = dbos.recover_workflows(&[executor.as_str()]).await.unwrap();
        assert!(recovered.is_empty(), "recovered {recovered:?}");

        restore_schema(&elsewhere).await;
        for (call, first) in calls.into_iter().zip(firsts) {
            let parent = format!("cs-returned-{call}");
            let replayed = failed(replay(&dbos, &parent, 1).await);
            if call == "read" {
                assert_ne!(replayed, first, "the replay did not read the stream again");
            } else {
                assert_eq!(replayed, first, "the replay called the client again");
            }
            assert_eq!(status(parent).await, WorkflowState::Error, "{call}");
        }

        client.close().await;
        dbos.shutdown().await;
    })
    .await;
}

/// **A closed client's error is its call's answer**, since its pool never reopens: the step records
/// it, the workflow that returns it ends `ERROR`, and a recovery does not run it again.
#[tokio::test]
async fn a_workflow_that_returns_a_closed_clients_error_fails_with_it() {
    bounded(async {
        let db = test_database().await;
        let app = "client-steps-closed";
        let dbos = DBOS::new(config(app, &db));
        let client = client(app, &db).await;
        let caller = dbos
            .register_workflow("cs-closed", {
                let client = client.clone();
                move |()| {
                    let client = client.clone();
                    async move {
                        let rows = client.list_workflows(&WorkflowFilter::default()).await?;
                        Ok::<_, Error>(rows.len())
                    }
                }
            })
            .unwrap();
        dbos.launch().await.expect("launch failed");
        client.close().await;

        let parent = "cs-closed-1";
        let failed = caller.run_with((), run(parent)).await.unwrap_err();
        assert!(
            matches!(
                &failed,
                Error::SystemDatabase(dbos::sysdb::Error::Backend(backend))
                    if backend.kind == dbos::sysdb::BackendErrorKind::Other
            ),
            "{failed:?}"
        );
        let steps = steps_of(&db, parent).await;
        assert_eq!(names(&steps), [(0, "DBOSClient.listWorkflows")]);
        assert!(steps[0].error.is_some(), "the step recorded no error");
        let row = reader(&db).await.get_workflow(parent).await.unwrap();
        assert_eq!(row.unwrap().status, WorkflowState::Error);
        let executor = dbos.executor_id().unwrap();
        let recovered = dbos.recover_workflows(&[executor.as_str()]).await.unwrap();
        assert!(recovered.is_empty(), "recovered {recovered:?}");

        dbos.shutdown().await;
    })
    .await;
}

/// **A control error a client call meets is not recorded.** A workflow that returns it is left for
/// recovery, which makes the call again.
#[tokio::test]
async fn a_control_error_from_a_client_call_is_not_recorded() {
    use dbos::__test_hooks::{fail_once, points};

    bounded(async {
        let db = test_database().await;
        let app = "client-steps-signal";
        let dbos = DBOS::new(config(app, &db));
        let client = client(app, &db).await;
        let target = register_target(&dbos);
        let awaited = format!("cs-awaited-{}", uuid::Uuid::new_v4());
        let caller = dbos
            .register_workflow("cs-signalled", {
                let (client, awaited) = (client.clone(), awaited.clone());
                move |()| {
                    let (client, awaited) = (client.clone(), awaited.clone());
                    async move { client.select_workflow(&[awaited.as_str()]).await }
                }
            })
            .unwrap();
        dbos.launch().await.expect("launch failed");
        // Finished, so the call answers once the injected failure is spent.
        target.run_with((), run(&awaited)).await.unwrap();
        // A cancellation: the signal a workflow's own calls end it with.
        let failing = fail_once(
            points::AWAIT_FIRST_WORKFLOW,
            &awaited,
            dbos::sysdb::Error::WorkflowCancelled {
                workflow_id: awaited.clone(),
            },
        );

        let parent = "cs-signalled-1";
        let first = caller.run_with((), run(parent)).await;
        assert!(
            matches!(&first, Err(Error::WorkflowCancelled { workflow_id }) if *workflow_id == awaited),
            "the workflow did not return the signal: {first:?}"
        );
        assert_eq!(failing.fired(), 1);
        assert!(
            steps_of(&db, parent).await.is_empty(),
            "the step recorded the signal"
        );
        let status = || async {
            reader(&db)
                .await
                .get_workflow(parent)
                .await
                .unwrap()
                .expect("the workflow is missing")
                .status
        };
        assert_eq!(status().await, WorkflowState::Pending);

        let executor = dbos.executor_id().unwrap();
        let recovered = dbos.recover_workflows(&[executor.as_str()]).await.unwrap();
        assert_eq!(recovered, [parent]);
        let recovery = dbos
            .retrieve_workflow::<String, EngineOnly>(parent)
            .unwrap()
            .result();
        let again = tokio::time::timeout(DEADLINE, recovery)
            .await
            .expect("the recovery did not finish")
            .unwrap();
        assert_eq!(again, awaited);
        let steps = steps_of(&db, parent).await;
        assert_eq!(names(&steps), [(0, "DBOSClient.selectWorkflow")]);
        assert!(steps[0].error.is_none(), "the step recorded an error");
        assert_eq!(status().await, WorkflowState::Success);

        client.close().await;
        dbos.shutdown().await;
    })
    .await;
}

/// **An await of a parked workflow is recorded**, through a client's handle and the executor's own.
/// The await fails, and a rerun of the caller fails the same way, though the parked workflow has
/// been resumed and has finished since.
#[tokio::test]
async fn an_await_of_a_parked_workflow_is_recorded() {
    bounded(async {
        let db = test_database().await;
        let app = "client-steps-parked";
        let dbos = DBOS::new(config(app, &db));
        let client = client(app, &db).await;
        let target = register_target(&dbos);
        let caller = dbos
            .register_workflow("cs-awaits-parked", {
                let client = client.clone();
                move |(awaited, through_client): (String, bool)| {
                    let client = client.clone();
                    async move {
                        let handle = if through_client {
                            client.retrieve_workflow::<String, EngineOnly>(&awaited)
                        } else {
                            dbos::retrieve_workflow::<String, EngineOnly>(&awaited)?
                        };
                        handle.result().await
                    }
                }
            })
            .unwrap();
        dbos.launch().await.expect("launch failed");
        dbos.register_queue(
            "cs-resumed",
            QueueOptions::default(),
            QueueConflict::UpdateIfLatestVersion,
        )
        .await
        .unwrap();

        for (through_client, step) in [(true, "DBOSClient.getResult"), (false, "DBOS.getResult")] {
            let awaited = format!("cs-parked-{through_client}");
            target
                .start_with(
                    (),
                    StartOptions {
                        workflow_id: Some(&awaited),
                        queue: Some(QueueRequest::new(UNPOLLED)),
                        ..StartOptions::default()
                    },
                )
                .await
                .unwrap();
            sqlx::query(
                r#"UPDATE "dbos"."workflow_status" SET status = 'MAX_RECOVERY_ATTEMPTS_EXCEEDED'
                   WHERE workflow_uuid = $1"#,
            )
            .bind(&awaited)
            .execute(&db.pool().await)
            .await
            .unwrap();

            let parent = format!("cs-awaits-parked-{through_client}");
            let parked = |failed: &dbos::Result<String>| {
                matches!(
                    failed,
                    Err(Error::MaxRecoveryAttemptsExceeded { workflow_id, .. })
                        if *workflow_id == awaited
                )
            };
            let first = caller
                .run_with((awaited.clone(), through_client), run(&parent))
                .await;
            assert!(parked(&first), "{step}: {first:?}");

            let resumed = dbos
                .resume_with::<String, EngineOnly>(
                    &awaited,
                    ResumeOptions {
                        queue_name: Some("cs-resumed"),
                        ..ResumeOptions::default()
                    },
                )
                .await
                .unwrap();
            assert_eq!(resumed.result().await.unwrap(), "done");
            // From past the await, so it replays from its record.
            let again = replay::<String>(&dbos, &parent, 1).await;
            assert!(parked(&again), "{step}: {again:?}");
            let steps = steps_of(&db, &parent).await;
            assert_eq!(names(&steps), [(0, step)]);
            assert!(steps[0].error.is_some(), "{step}: no error recorded");
        }

        client.close().await;
        dbos.shutdown().await;
    })
    .await;
}

/// **A fork from a workflow body under the id it names is not forked twice**: a replay returns the
/// recorded fork, and a rerun of the fork step is refused the id the fork holds.
#[tokio::test]
async fn a_fork_under_a_named_id_is_not_forked_twice() {
    bounded(async {
        let db = test_database().await;
        let app = "client-steps-fork-id";
        let dbos = DBOS::new(config(app, &db));
        let client = client(app, &db).await;
        let target = register_target(&dbos);
        let forker = dbos
            .register_workflow("cs-forker", {
                let (client, target) = (client.clone(), target.clone());
                move |source: String| {
                    let (client, target) = (client.clone(), target.clone());
                    async move {
                        let fork = Fork {
                            forked_id: Some("cs-named-fork"),
                            ..Fork::new(&source, 1)
                        };
                        let forked: WorkflowHandle<String> =
                            client.fork_with(fork, ForkOptions::default()).await?;
                        let child = target.start(()).await?;
                        Ok::<_, Error>((
                            forked.workflow_id().to_owned(),
                            child.workflow_id().to_owned(),
                        ))
                    }
                }
            })
            .unwrap();
        dbos.launch().await.expect("launch failed");

        let source = "cs-fork-source";
        target.run_with((), run(source)).await.unwrap();
        let forks = || async {
            client
                .list_workflows(&WorkflowFilter {
                    forked_from: vec![source],
                    ..WorkflowFilter::default()
                })
                .await
                .unwrap()
                .into_iter()
                .map(|row| row.workflow_id)
                .collect::<Vec<_>>()
        };
        let parent = "cs-fork-parent";
        let first = forker
            .run_with(source.to_owned(), run(parent))
            .await
            .unwrap();
        assert_eq!(first, ("cs-named-fork".to_owned(), format!("{parent}-1")));
        assert_eq!(forks().await, ["cs-named-fork"]);

        // The fork replays from its record, and the child starts again.
        let replayed: (String, String) = replay(&dbos, parent, 1).await.unwrap();
        assert_eq!(replayed, first);
        assert_eq!(forks().await, ["cs-named-fork"]);

        // Every step runs again, as after a crash between the fork and its record: the fork's id
        // is taken.
        match replay::<(String, String)>(&dbos, parent, 0).await {
            Err(Error::SystemDatabase(dbos::sysdb::Error::WorkflowIdInUse {
                workflow_id, ..
            })) => {
                assert_eq!(workflow_id, "cs-named-fork");
            }
            other => panic!("the rerun did not fail on the fork's id: {other:?}"),
        }

        client.close().await;
        dbos.shutdown().await;
    })
    .await;
}

/// **A client's stream read outside a workflow body keeps its database error**: outside a workflow
/// it returns it as it is, and inside a step's body it is the step's own failure, which the step
/// records, with no step of the client's.
#[tokio::test]
async fn a_clients_stream_read_outside_a_workflow_body_keeps_its_database_error() {
    bounded(async {
        let db = test_database().await;
        let elsewhere = database_to_break().await;
        let app = "client-steps-plain-read";
        let dbos = DBOS::new(config(app, &db));
        let client = client(app, &elsewhere).await;
        let caller = dbos
            .register_workflow("cs-plain-read", {
                let client = client.clone();
                move |()| {
                    let client = client.clone();
                    async move {
                        let in_step = dbos::step("cs-reading-step", {
                            let client = client.clone();
                            move || {
                                let client = client.clone();
                                async move {
                                    client
                                        .read_stream::<String>("nobody", "out", Default::default())
                                        .next()
                                        .await
                                }
                            }
                        })
                        .await;
                        Ok::<_, Error>(match in_step {
                            Err(Error::SystemDatabase(_)) => "SystemDatabase".to_owned(),
                            other => format!("{other:?}"),
                        })
                    }
                }
            })
            .unwrap();
        dbos.launch().await.expect("launch failed");

        break_schema(&elsewhere).await;
        let outside = client
            .read_stream::<String>("nobody", "out", Default::default())
            .next()
            .await;
        assert!(
            matches!(outside, Err(Error::SystemDatabase(_))),
            "outside a workflow: {outside:?}"
        );
        let outside = client
            .read_stream_value::<String>("nobody", "out", 0, Default::default())
            .await;
        assert!(
            matches!(outside, Err(Error::SystemDatabase(_))),
            "a single value outside a workflow: {outside:?}"
        );

        let parent = "cs-plain-read-1";
        let in_step = caller.run_with((), run(parent)).await.unwrap();
        assert_eq!(in_step, "SystemDatabase");
        let steps = steps_of(&db, parent).await;
        assert_eq!(names(&steps), [(0, "cs-reading-step")]);
        assert!(steps[0].error.is_some(), "the step recorded no error");

        client.close().await;
        dbos.shutdown().await;
    })
    .await;
}

/// JSON, written backwards: a format only a process configured with it reads.
#[derive(Debug)]
struct Backwards;

impl CustomSerializer for Backwards {
    fn name(&self) -> &str {
        "backwards_json"
    }

    fn serialize(
        &self,
        value: Payload<'_>,
    ) -> Result<String, Box<dyn std::error::Error + Send + Sync>> {
        Ok(serde_json::to_string(&value)?.chars().rev().collect())
    }

    fn deserialize(
        &self,
        text: &str,
        into: PayloadSlot<'_>,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let json: String = text.chars().rev().collect();
        let mut deserializer = serde_json::Deserializer::from_str(&json);
        into.fill(&mut deserializer)?;
        Ok(deserializer.end()?)
    }
}

/// A workflow of an application on `serializer` awaits, through a client on `client_serializer`, a
/// workflow that was cancelled and one that failed under the client's serializer, then replays
/// both awaits.
async fn await_two_failures(serializer: Serializer, client_serializer: Serializer) {
    let db = test_database().await;
    let app = "client-steps-serializers";
    let dbos = DBOS::new(Config {
        serializer,
        ..config(app, &db)
    });
    let writer = DBOS::new(Config {
        serializer: client_serializer.clone(),
        app_version: Some("writer-1.0.0".to_owned()),
        ..config("client-steps-serializers-writer", &db)
    });
    let client = Client::connect(ClientConfig {
        app_name: Some(app.to_owned()),
        serializer: client_serializer,
        ..ClientConfig::new(db.url())
    })
    .await
    .expect("connect failed");
    let fails = writer
        .register_workflow("cs-fails", |()| async move {
            Err::<String, Error>(Error::Config("cs-fails failed".to_owned()))
        })
        .unwrap();
    let caller = dbos
        .register_workflow("cs-await-failures", {
            let client = client.clone();
            move |targets: (String, String)| {
                let client = client.clone();
                async move {
                    let mut answers = Vec::new();
                    for target in [targets.0, targets.1] {
                        let awaited = client
                            .retrieve_workflow::<String, EngineOnly>(&target)
                            .result()
                            .await;
                        answers.push(awaited.map_err(|error| match error {
                            Error::AwaitedWorkflowCancelled { workflow_id } => {
                                format!("cancelled {workflow_id}")
                            }
                            other => format!("{other:?}"),
                        }));
                    }
                    Ok::<_, Error>(answers)
                }
            }
        })
        .unwrap();
    writer.launch().await.expect("launch failed");
    dbos.launch().await.expect("launch failed");

    let cancelled: WorkflowHandle<String> =
        client.enqueue("cs-remote", UNPOLLED, ()).await.unwrap();
    client.cancel(cancelled.workflow_id()).await.unwrap();
    let failed = fails.start(()).await.unwrap();
    let failed_id = failed.workflow_id().to_owned();
    assert!(failed.result().await.is_err(), "cs-fails did not fail");

    let parent = "cs-await-failures-1";
    let targets = (cancelled.workflow_id().to_owned(), failed_id);
    let first: Vec<Result<String, String>> = caller.run_with(targets, run(parent)).await.unwrap();
    assert_eq!(
        first,
        [
            Err(format!("cancelled {}", cancelled.workflow_id())),
            Err(r#"Config("cs-fails failed")"#.to_owned()),
        ]
    );
    let replayed: Vec<Result<String, String>> = replay(&dbos, parent, 2).await.unwrap();
    assert_eq!(replayed, first, "the replay answered another error");

    client.close().await;
    dbos.shutdown().await;
    writer.shutdown().await;
}

/// **A client's await replays the failure it recorded**, with the application on a custom
/// serializer the client does not have.
#[tokio::test]
async fn a_clients_await_replays_its_failure_under_the_workflows_own_serializer() {
    bounded(await_two_failures(
        Serializer::custom(Backwards),
        Serializer::default(),
    ))
    .await;
}

/// **A client's await replays the failure it recorded**, with the client on a custom serializer
/// the application does not have.
#[tokio::test]
async fn a_clients_await_replays_its_failure_under_the_clients_own_serializer() {
    bounded(await_two_failures(
        Serializer::default(),
        Serializer::custom(Backwards),
    ))
    .await;
}

/// [`Backwards`], except that it refuses an encoded failure of the system database.
#[derive(Debug)]
struct NoDatabaseFailures;

impl CustomSerializer for NoDatabaseFailures {
    fn name(&self) -> &str {
        "no_database_failures"
    }

    fn serialize(
        &self,
        value: Payload<'_>,
    ) -> Result<String, Box<dyn std::error::Error + Send + Sync>> {
        let json = serde_json::to_string(&value)?;
        if json.contains(r#""SystemDatabase""#) {
            return Err("no database failures".into());
        }
        Ok(json.chars().rev().collect())
    }

    fn deserialize(
        &self,
        text: &str,
        into: PayloadSlot<'_>,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        Backwards.deserialize(text, into)
    }
}

/// What each client call in [`an_error_the_workflows_serializer_refuses_is_recorded_as_a_stand_in`]
/// answered, its error's message.
#[derive(Debug, PartialEq, serde::Serialize, serde::Deserialize)]
struct StandIns {
    listed: Result<usize, String>,
    awaited: Result<String, String>,
}

/// **An error the workflow's serializer refuses is recorded as a stand-in**, which the body gets on
/// its first run and a replay alike: through a plain call and a handle's result.
#[tokio::test]
async fn an_error_the_workflows_serializer_refuses_is_recorded_as_a_stand_in() {
    bounded(async {
        let db = test_database().await;
        let elsewhere = database_to_break().await;
        let app = "client-steps-stand-in";
        let dbos = DBOS::new(Config {
            serializer: Serializer::custom(NoDatabaseFailures),
            ..config(app, &db)
        });
        let client = client(app, &elsewhere).await;
        let caller = dbos
            .register_workflow("cs-stand-in", {
                let client = client.clone();
                move |()| {
                    let client = client.clone();
                    async move {
                        let stand_in = |error: Error| match error {
                            Error::Serialization { message, .. } => message,
                            other => format!("not a stand-in: {other:?}"),
                        };
                        let listed = client
                            .list_workflows(&WorkflowFilter::default())
                            .await
                            .map(|rows| rows.len())
                            .map_err(stand_in);
                        let awaited = client
                            .retrieve_workflow::<String, EngineOnly>("cs-awaited")
                            .result()
                            .await
                            .map_err(stand_in);
                        Ok::<_, Error>(StandIns { listed, awaited })
                    }
                }
            })
            .unwrap();
        dbos.launch().await.expect("launch failed");

        break_schema(&elsewhere).await;
        let parent = "cs-stand-in-1";
        let first = caller.run_with((), run(parent)).await.unwrap();
        for (failure, step) in [
            (first.listed.as_ref().err(), "DBOSClient.listWorkflows"),
            (first.awaited.as_ref().err(), "DBOSClient.getResult"),
        ] {
            assert!(
                failure.is_some_and(|failure| failure.contains("no database failures")
                    && failure.contains("(42P01)")),
                "{step} did not answer the stand-in: {first:?}"
            );
        }
        let steps = steps_of(&db, parent).await;
        assert_eq!(
            names(&steps),
            [(0, "DBOSClient.listWorkflows"), (1, "DBOSClient.getResult"),]
        );

        restore_schema(&elsewhere).await;
        let replayed: StandIns = replay(&dbos, parent, 2).await.unwrap();
        assert_eq!(replayed, first, "the replay called the client again");

        client.close().await;
        dbos.shutdown().await;
    })
    .await;
}

/// **A client's write whose connection is lost in its commit is tried again.** Here it landed, and
/// the next attempt finds it.
#[tokio::test]
async fn a_clients_write_that_may_have_committed_is_tried_again() {
    use dbos::__test_hooks::{fail_once, points};

    bounded(async {
        let db = test_database().await;
        let app = "client-steps-unknown";
        let dbos = DBOS::new(config(app, &db));
        let client = client(app, &db).await;
        let enqueuer = dbos
            .register_workflow("cs-unknown", {
                let client = client.clone();
                move |child: String| {
                    let client = client.clone();
                    async move {
                        let options = EnqueueOptions {
                            workflow_id: Some(&child),
                            ..EnqueueOptions::new(UNPOLLED)
                        };
                        let enqueued: dbos::Result<WorkflowHandle<String>> =
                            client.enqueue_with("cs-remote", (), options).await;
                        Ok::<_, Error>(enqueued.map_err(failed).err())
                    }
                }
            })
            .unwrap();
        dbos.launch().await.expect("launch failed");

        let child = format!("cs-unknown-{}", uuid::Uuid::new_v4());
        let failing = fail_once(
            points::INIT_WORKFLOW_COMMIT,
            &child,
            dbos::sysdb::Error::Backend(dbos::sysdb::BackendError {
                message: "injected: acknowledgement lost".to_owned(),
                sqlstate: Some("08006".to_owned()),
                kind: dbos::sysdb::BackendErrorKind::Connection,
            }),
        );
        let refused = enqueuer.run_with(child, run("cs-unknown-1")).await;
        assert_eq!(refused.unwrap(), None);
        assert!(failing.fired() >= 2, "the enqueue was tried again");

        client.close().await;
        dbos.shutdown().await;
    })
    .await;
}
