//! A client connected through DBOS Conductor, against a fake of the enterprise crate's connection:
//! what core sends for each call, what it makes of the answers, and what it refuses.

use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use dbos::__enterprise::{
    ConductorClient, ConductorClientOptions, EncodedEnqueue, EnterpriseProvider, async_trait,
};
use dbos::sysdb::types::{
    EncodedValue, Message, ScheduleFilter, StepRecord, Timestamp, WorkflowFilter, WorkflowState,
    WorkflowStatus,
};
use dbos::{
    Children, Client, ClientConductor, ClientConfig, ClientConnection, Config, DBOS,
    DebouncerClient, DuplicationPolicy, EngineOnly, EnqueueOptions, Enterprise, Error, Fork,
    ForkOptions, Forks, ListWorkflowStepsOptions, PortableWorkflowArgs, QueueChange, QueueConflict,
    QueueOptions, ReadStreamOptions, ResumeOptions, RewindOptions, RunOptions, ScheduleChange,
    ScheduleSpec, SendMessage, SendOptions, Timeout, WorkflowDelay, WorkflowHandle,
    WorkflowIdReusePolicy,
};
use dbos_test_support::{TestDatabase, test_database};
use serde_json::{Value, json};

const APP: &str = "conductor-app";
/// How long a whole test may take before it fails.
const TEST_DEADLINE: Duration = Duration::from_secs(60);

/// What the fake was asked, and what it answers.
#[derive(Default)]
struct Script {
    /// Every request, in order.
    calls: Mutex<Vec<Value>>,
    /// The workflows each listing answers with, one answer per listing; the last stays.
    listings: Mutex<VecDeque<Vec<WorkflowStatus>>>,
    /// The values successive event reads answer with; `None` once they run out.
    events: Mutex<VecDeque<EncodedValue>>,
    /// Errors the next requests fail with, in order.
    failures: Mutex<VecDeque<Error>>,
    /// The connection check fails with this.
    refuse_check: Mutex<Option<Error>>,
    stopped: AtomicBool,
    /// Set when core drops the connection.
    dropped: AtomicBool,
}

impl Script {
    fn request(&self, call: Value) -> dbos::Result<()> {
        self.calls.lock().unwrap().push(call);
        match self.failures.lock().unwrap().pop_front() {
            Some(error) => Err(error),
            None => Ok(()),
        }
    }

    fn calls(&self) -> Vec<Value> {
        self.calls.lock().unwrap().clone()
    }

    fn listing(&self) -> Vec<WorkflowStatus> {
        let mut listings = self.listings.lock().unwrap();
        if listings.len() > 1 {
            listings.pop_front().unwrap()
        } else {
            listings.front().cloned().unwrap_or_default()
        }
    }
}

struct Fake(Arc<Script>);

impl Drop for Fake {
    fn drop(&mut self) {
        self.0.dropped.store(true, Ordering::SeqCst);
    }
}

#[async_trait]
impl ConductorClient for Fake {
    async fn check_connection(&self) -> dbos::Result<()> {
        match self.0.refuse_check.lock().unwrap().take() {
            Some(error) => Err(error),
            None => Ok(()),
        }
    }

    async fn stop(&self) {
        self.0.stopped.store(true, Ordering::SeqCst);
    }

    async fn list_workflows(
        &self,
        filter: &WorkflowFilter<'_>,
    ) -> dbos::Result<Vec<WorkflowStatus>> {
        self.0.request(json!({
            "list_workflows": filter.workflow_ids,
            "load_input": filter.load_input,
            "load_output": filter.load_output,
        }))?;
        Ok(self
            .0
            .listing()
            .into_iter()
            .filter(|row| {
                filter.workflow_ids.is_empty()
                    || filter.workflow_ids.contains(&row.workflow_id.as_str())
            })
            .collect())
    }

    async fn list_steps(
        &self,
        workflow_id: &str,
        options: ListWorkflowStepsOptions,
    ) -> dbos::Result<Vec<StepRecord>> {
        self.0.request(json!({
            "list_steps": workflow_id,
            "load_output": options.load_output,
            "limit": options.limit,
            "offset": options.offset,
        }))?;
        Ok(Vec::new())
    }

    async fn cancel(&self, workflow_ids: &[&str], children: Children) -> dbos::Result<()> {
        self.0.request(json!({
            "cancel": workflow_ids,
            "children": children == Children::Include,
        }))
    }

    async fn delete(&self, workflow_ids: &[&str], children: Children) -> dbos::Result<()> {
        self.0.request(json!({
            "delete": workflow_ids,
            "children": children == Children::Include,
        }))
    }

    async fn resume(&self, workflow_ids: &[&str], options: &ResumeOptions<'_>) -> dbos::Result<()> {
        self.0
            .request(json!({ "resume": workflow_ids, "queue": options.queue_name }))
    }

    async fn fork(&self, fork: Fork<'_>, options: &ForkOptions<'_>) -> dbos::Result<String> {
        let forked_id = fork.forked_id.expect("the client chooses the fork's id");
        self.0.request(json!({
            "fork": fork.original_id,
            "start_step": fork.start_step,
            "forked_id": forked_id,
            "app_version": options.app_version,
        }))?;
        Ok(forked_id.to_owned())
    }

    async fn rewind(&self, workflow_id: &str, options: &RewindOptions<'_>) -> dbos::Result<()> {
        self.0
            .request(json!({ "rewind": workflow_id, "start_step": options.start_step }))
    }

    async fn enqueue(&self, enqueue: &EncodedEnqueue<'_>) -> dbos::Result<String> {
        let workflow_id = enqueue
            .options
            .workflow_id
            .expect("core sets the id")
            .to_owned();
        self.0.request(json!({
            "enqueue": enqueue.workflow.name(),
            "queue": enqueue.options.queue_name,
            "workflow_id": workflow_id,
            "input": enqueue.input,
            "serialization": enqueue.serialization,
            "parent": enqueue.parent_workflow_id,
            "creator_xid": enqueue.creator_xid,
            "options": {
                "deduplication_id": enqueue.options.deduplication_id,
                "duplication_policy": format!("{:?}", enqueue.options.duplication_policy),
                "priority": enqueue.options.priority,
                "partition_key": enqueue.options.partition_key,
                "delay_ms": enqueue.options.delay.map(|delay| delay.as_millis() as u64),
                "reuse_policy": format!("{:?}", enqueue.options.workflow_id_reuse_policy),
                "app_name": enqueue.options.app_name,
                "app_version": enqueue.options.app_version,
                "timeout": format!("{:?}", enqueue.options.timeout),
                "attributes": enqueue.options.attributes,
            },
        }))?;
        Ok(workflow_id)
    }

    async fn send(
        &self,
        messages: &[Message<'_>],
        serialization: &str,
        send_to_forks: bool,
    ) -> dbos::Result<()> {
        let messages: Vec<Value> = messages
            .iter()
            .map(|message| {
                json!({
                    "to": message.destination_id,
                    "topic": message.topic,
                    "message": message.message,
                    "idempotency_key": message.idempotency_key,
                })
            })
            .collect();
        self.0.request(json!({
            "send": messages,
            "serialization": serialization,
            "send_to_forks": send_to_forks,
        }))
    }

    async fn get_event(&self, workflow_id: &str, key: &str) -> dbos::Result<Option<EncodedValue>> {
        self.0
            .request(json!({ "get_event": workflow_id, "key": key }))?;
        Ok(self.0.events.lock().unwrap().pop_front())
    }

    async fn update_workflow_attributes(
        &self,
        workflow_id: &str,
        attributes: Option<&serde_json::Map<String, Value>>,
        merge: bool,
    ) -> dbos::Result<()> {
        self.0.request(json!({
            "update_workflow_attributes": workflow_id,
            "attributes": attributes,
            "merge": merge,
        }))
    }

    async fn set_workflow_priority(&self, workflow_id: &str, priority: i32) -> dbos::Result<()> {
        self.0
            .request(json!({ "set_workflow_priority": workflow_id, "priority": priority }))
    }

    async fn set_workflow_delay(
        &self,
        workflow_id: &str,
        delay: WorkflowDelay,
    ) -> dbos::Result<()> {
        let delay = match delay {
            WorkflowDelay::For(delay) => json!({ "for_ms": delay.as_millis() as u64 }),
            WorkflowDelay::Until(until) => json!({ "until_ms": until.as_epoch_ms() }),
        };
        self.0
            .request(json!({ "set_workflow_delay": workflow_id, "delay": delay }))
    }
}

/// The enterprise crate, as far as a client sees it.
struct Provider {
    script: Arc<Script>,
    options: Arc<Mutex<Option<ConductorClientOptions>>>,
}

impl EnterpriseProvider for Provider {
    fn conductor_client(
        &self,
        options: ConductorClientOptions,
    ) -> dbos::Result<Box<dyn ConductorClient>> {
        *self.options.lock().unwrap() = Some(options);
        Ok(Box::new(Fake(Arc::clone(&self.script))))
    }
}

fn conductor_config(script: &Arc<Script>) -> ClientConfig {
    let provider = Provider {
        script: Arc::clone(script),
        options: Arc::default(),
    };
    conductor_config_of(
        provider,
        "test-key",
        "ws://conductor.test/conductor/v1alpha1",
    )
}

/// A client of [`APP`] through the Conductor at `url`, with `key`, served by `provider`.
fn conductor_config_of(provider: Provider, key: &str, url: &str) -> ClientConfig {
    let enterprise = Enterprise::new(provider);
    ClientConfig {
        connection: ClientConnection::Conductor(ClientConductor {
            url: Some(url.to_owned()),
            ..ClientConductor::new(key, enterprise.clone())
        }),
        outcome_poll_interval: Some(Duration::from_millis(20)),
        ..ClientConfig::conductor(key, APP, enterprise)
    }
}

async fn connected() -> (Client, Arc<Script>) {
    let script = Arc::new(Script::default());
    let client = Client::connect(conductor_config(&script))
        .await
        .expect("connect failed");
    (client, script)
}

/// A workflow row as a listing returns it.
fn row(workflow_id: &str, status: WorkflowState) -> WorkflowStatus {
    WorkflowStatus {
        workflow_id: workflow_id.to_owned(),
        status,
        name: Some("w".to_owned()),
        class_name: None,
        config_name: None,
        input: None,
        output: None,
        error: None,
        serialization: Some("rust_serde".to_owned()),
        executor_id: None,
        app_version: None,
        recovery_attempts: 1,
        queue_name: None,
        created_at: Timestamp::from_epoch_ms(1),
        updated_at: Timestamp::from_epoch_ms(1),
        started_at: None,
        completed_at: None,
        forked_from: None,
        parent_workflow_id: None,
        was_forked_from: false,
        owner_xid: None,
        app_id: None,
        authenticated_user: None,
        authenticated_roles: Vec::new(),
        assumed_role: None,
        request: None,
        app_name: Some(APP.to_owned()),
        deduplication_id: None,
        priority: 0,
        queue_partition_key: None,
        schedule_name: None,
        timeout: None,
        deadline: None,
        delay_until: None,
        debounce_deadline: None,
        is_debounced: false,
        attributes: None,
    }
}

async fn bounded<T>(body: impl std::future::Future<Output = T>) -> T {
    tokio::time::timeout(TEST_DEADLINE, body)
        .await
        .unwrap_or_else(|_| panic!("the test did not finish within {TEST_DEADLINE:?}"))
}

/// The operation a refusal names, failing on any other answer.
fn refused_as(result: dbos::Result<impl std::fmt::Debug>) -> String {
    match result {
        Err(Error::NotSupportedThroughConductor { operation }) => operation.into_owned(),
        other => panic!("expected a refusal, got {other:?}"),
    }
}

#[tokio::test]
async fn connect_hands_the_crate_the_trimmed_key_url_and_application_and_close_stops_it() {
    let script = Arc::new(Script::default());
    let options = Arc::new(Mutex::new(None));
    let provider = Provider {
        script: Arc::clone(&script),
        options: Arc::clone(&options),
    };
    let client = Client::connect(conductor_config_of(
        provider,
        " \ttest-key \n",
        " ws://conductor.test/conductor/v1alpha1\n",
    ))
    .await
    .unwrap();
    let given = options.lock().unwrap().clone().expect("never built");
    assert_eq!(given.key, "test-key");
    assert_eq!(given.url, "ws://conductor.test/conductor/v1alpha1");
    assert_eq!(given.app_name, APP);
    assert_eq!(client.app_name(), Some(APP));
    client.close().await;
    assert!(script.stopped.load(Ordering::SeqCst));
}

#[tokio::test]
async fn the_connection_is_dropped_with_the_client_and_the_last_handle_made_from_it() {
    bounded(async {
        let (client, script) = connected().await;
        script
            .listings
            .lock()
            .unwrap()
            .push_back(vec![row("wf", WorkflowState::Pending)]);
        let handle: WorkflowHandle<String> = client.retrieve_workflow("wf");
        drop(client);
        assert!(
            !script.dropped.load(Ordering::SeqCst),
            "dropped while a handle holds it"
        );
        assert_eq!(
            handle.status().await.unwrap().status,
            WorkflowState::Pending
        );
        assert_eq!(script.calls().len(), 1);
        drop(handle);
        assert!(script.dropped.load(Ordering::SeqCst), "left behind");
    })
    .await;
}

#[tokio::test]
async fn a_failed_connection_check_fails_connect_and_stops_the_client() {
    let script = Arc::new(Script::default());
    *script.refuse_check.lock().unwrap() = Some(Error::ConductorRequest {
        message: "Not connected to Conductor at ws://conductor.test".to_owned(),
        code: None,
        retriable: true,
    });
    let refused = Client::connect(conductor_config(&script))
        .await
        .unwrap_err();
    assert!(
        matches!(
            refused,
            Error::ConductorRequest {
                retriable: true,
                ..
            }
        ),
        "{refused:?}"
    );
    assert!(
        script.stopped.load(Ordering::SeqCst),
        "the link was left running"
    );
}

#[tokio::test]
async fn what_the_mode_cannot_serve_is_refused_before_anything_is_sent() {
    bounded(async {
        let (client, script) = connected().await;
        let filtered = |filter: WorkflowFilter<'static>| {
            let client = client.clone();
            async move { refused_as(client.list_workflows(&filter).await) }
        };
        let spec = ScheduleSpec::for_workflow("s", "w", "0 0 1 1 *", &0u32).unwrap();
        let schedules = ScheduleFilter::default();
        let change = ScheduleChange::default();
        let forks = [Fork::new("wf", 1)];
        let mut stream = client.read_stream::<String>("wf", "key", ReadStreamOptions::default());
        let mut stream_from =
            client.read_stream_from::<String>("wf", "key", 1, ReadStreamOptions::default());
        // A refusal dropped before it is awaited leaves the reader to refuse again.
        drop(stream.next());
        let refusals = [
            (
                "list_workflows (class_names)",
                filtered(WorkflowFilter {
                    class_names: vec!["C"],
                    ..WorkflowFilter::default()
                })
                .await,
            ),
            (
                "list_workflows (config_names)",
                filtered(WorkflowFilter {
                    config_names: vec!["c"],
                    ..WorkflowFilter::default()
                })
                .await,
            ),
            (
                "list_workflows (deduplication_ids)",
                filtered(WorkflowFilter {
                    deduplication_ids: vec!["d"],
                    ..WorkflowFilter::default()
                })
                .await,
            ),
            (
                "list_workflows (is_debounced)",
                filtered(WorkflowFilter {
                    is_debounced: Some(true),
                    ..WorkflowFilter::default()
                })
                .await,
            ),
            ("queue", refused_as(client.queue("q").await)),
            ("list_queues", refused_as(client.list_queues().await)),
            (
                "register_queue",
                refused_as(
                    client
                        .register_queue("q", QueueOptions::default(), QueueConflict::AlwaysUpdate)
                        .await,
                ),
            ),
            (
                "update_queue",
                refused_as(client.update_queue("q", QueueChange::default()).await),
            ),
            ("delete_queue", refused_as(client.delete_queue("q").await)),
            (
                "create_schedule",
                refused_as(client.create_schedule(&spec).await),
            ),
            (
                "apply_schedules",
                refused_as(client.apply_schedules(std::slice::from_ref(&spec)).await),
            ),
            (
                "list_schedules",
                refused_as(client.list_schedules(&schedules).await),
            ),
            ("get_schedule", refused_as(client.get_schedule("s").await)),
            (
                "update_schedule",
                refused_as(client.update_schedule("s", &change).await),
            ),
            (
                "pause_schedule",
                refused_as(client.pause_schedule("s").await),
            ),
            (
                "resume_schedule",
                refused_as(client.resume_schedule("s").await),
            ),
            (
                "delete_schedule",
                refused_as(client.delete_schedule("s").await),
            ),
            (
                "backfill_schedule",
                refused_as(
                    client
                        .backfill_schedule::<(), EngineOnly>("s", UNIX_EPOCH, SystemTime::now())
                        .await,
                ),
            ),
            (
                "trigger_schedule",
                refused_as(client.trigger_schedule::<(), EngineOnly>("s").await),
            ),
            (
                "list_app_versions",
                refused_as(client.list_app_versions().await),
            ),
            (
                "latest_app_version",
                refused_as(client.latest_app_version().await),
            ),
            (
                "set_latest_app_version",
                refused_as(client.set_latest_app_version("v").await),
            ),
            (
                "set_latest_app_version_for",
                refused_as(client.set_latest_app_version_for("v", APP).await),
            ),
            ("read_stream", refused_as(stream.next().await)),
            ("read_stream_from", refused_as(stream_from.next().await)),
            (
                "read_stream_value",
                refused_as(
                    client
                        .read_stream_value::<String>("wf", "key", 0, ReadStreamOptions::default())
                        .await,
                ),
            ),
            (
                "fork_all",
                refused_as(
                    client
                        .fork_all::<(), EngineOnly>(&forks, ForkOptions::default())
                        .await,
                ),
            ),
            (
                "fork_with (replacement_children)",
                refused_as(
                    client
                        .fork_with::<(), EngineOnly>(
                            Fork::new("wf", 1),
                            ForkOptions {
                                replacement_children: &[("child", "replacement")],
                                ..ForkOptions::default()
                            },
                        )
                        .await,
                ),
            ),
            (
                "fork_with (timeout)",
                refused_as(
                    client
                        .fork_with::<(), EngineOnly>(
                            Fork::new("wf", 1),
                            ForkOptions {
                                timeout: Some(Duration::from_secs(1)),
                                ..ForkOptions::default()
                            },
                        )
                        .await,
                ),
            ),
            (
                "debounce",
                refused_as(
                    DebouncerClient::new(&client, "w", "q")
                        .debounce::<_, (), EngineOnly>("key", Duration::from_secs(1), ())
                        .await,
                ),
            ),
        ];
        for (expected, refused) in &refusals {
            assert_eq!(refused, expected);
        }
        // A delivered refusal ends its reader.
        assert_eq!(stream.next().await.unwrap(), None);
        assert_eq!(script.calls(), Vec::<Value>::new(), "something was sent");
    })
    .await;
}

#[tokio::test]
async fn a_handle_polls_until_its_workflow_settles_and_decodes_the_outcome() {
    bounded(async {
        let (client, script) = connected().await;
        let succeeded = WorkflowStatus {
            output: Some(serde_json::to_string("done").unwrap()),
            ..row("wf-ok", WorkflowState::Success)
        };
        script.listings.lock().unwrap().extend([
            vec![row("wf-ok", WorkflowState::Pending)],
            vec![row("wf-ok", WorkflowState::Pending)],
            vec![succeeded],
        ]);
        let handle: WorkflowHandle<String> = client.retrieve_workflow("wf-ok");
        assert_eq!(handle.status().await.unwrap().status, WorkflowState::Pending);
        assert_eq!(handle.result().await.unwrap(), "done");
        let polls = script.calls();
        assert_eq!(polls.len(), 3, "{polls:?}");
        assert_eq!(polls[0]["load_input"], false, "a status read lists no payload");
        assert_eq!(polls[0]["load_output"], false);
        for poll in &polls[1..] {
            assert_eq!(poll["load_input"], false, "a result poll lists without input");
            assert_eq!(poll["load_output"], true);
        }

        let failed = WorkflowStatus {
            error: Some(
                serde_json::to_string(&Error::<EngineOnly>::Config("boom".to_owned())).unwrap(),
            ),
            ..row("wf-err", WorkflowState::Error)
        };
        *script.listings.lock().unwrap() = VecDeque::from([vec![
            failed,
            row("wf-cancelled", WorkflowState::Cancelled),
            row("wf-withheld", WorkflowState::Success),
        ]]);
        let error = client
            .retrieve_workflow::<String, EngineOnly>("wf-err")
            .result()
            .await
            .unwrap_err();
        assert!(matches!(&error, Error::Config(message) if message == "boom"), "{error:?}");
        let error = client
            .retrieve_workflow::<String, EngineOnly>("wf-cancelled")
            .result()
            .await
            .unwrap_err();
        // Outside a workflow body, as a database client's handle answers.
        assert!(
            matches!(&error, Error::WorkflowCancelled { workflow_id } if workflow_id == "wf-cancelled"),
            "{error:?}"
        );
        let error = client
            .retrieve_workflow::<String, EngineOnly>("wf-withheld")
            .result()
            .await
            .unwrap_err();
        assert!(error.to_string().contains("metadata-only mode"), "{error}");
    })
    .await;
}

#[tokio::test]
async fn a_missing_workflow_has_no_status_and_its_handle_reports_it_missing() {
    let (client, _script) = connected().await;
    assert_eq!(client.workflow_status("nowhere").await.unwrap(), None);
    let error = client
        .retrieve_workflow::<(), EngineOnly>("nowhere")
        .status()
        .await
        .unwrap_err();
    assert!(matches!(error, Error::WorkflowNotFound { .. }), "{error:?}");
}

#[tokio::test]
async fn waits_poll_without_payloads_and_a_join_stops_asking_for_what_settled() {
    bounded(async {
        let (client, script) = connected().await;
        script.listings.lock().unwrap().extend([
            vec![
                row("a", WorkflowState::Pending),
                row("b", WorkflowState::Pending),
            ],
            vec![
                row("a", WorkflowState::Success),
                row("b", WorkflowState::Pending),
            ],
            vec![
                row("a", WorkflowState::Success),
                row("b", WorkflowState::Error),
            ],
        ]);
        client.join_workflows(&["a", "b", "a"]).await.unwrap();
        let polls = script.calls();
        assert_eq!(
            polls
                .iter()
                .map(|poll| poll["list_workflows"].clone())
                .collect::<Vec<_>>(),
            [json!(["a", "b"]), json!(["a", "b"]), json!(["b"])]
        );
        assert!(
            polls
                .iter()
                .all(|poll| poll["load_input"] == false && poll["load_output"] == false)
        );

        *script.listings.lock().unwrap() = VecDeque::from([
            vec![row("c", WorkflowState::Enqueued)],
            vec![
                row("c", WorkflowState::Enqueued),
                row("d", WorkflowState::Cancelled),
            ],
        ]);
        assert_eq!(client.select_workflow(&["c", "d"]).await.unwrap(), "d");
        let refused = client.select_workflow(&[]).await.unwrap_err();
        assert!(
            matches!(refused, Error::InvalidArgument { .. }),
            "{refused:?}"
        );
    })
    .await;
}

#[tokio::test]
async fn a_workflow_listed_with_no_status_has_not_finished() {
    bounded(async {
        let (client, script) = connected().await;
        let no_status = || row("a", WorkflowState::from(""));
        script.listings.lock().unwrap().extend([
            vec![no_status(), row("b", WorkflowState::Pending)],
            vec![no_status(), row("b", WorkflowState::Success)],
        ]);
        assert_eq!(client.select_workflow(&["a", "b"]).await.unwrap(), "b");
        assert_eq!(script.calls().len(), 2, "{:?}", script.calls());

        *script.listings.lock().unwrap() = VecDeque::from([
            vec![no_status()],
            vec![no_status()],
            vec![row("a", WorkflowState::Error)],
        ]);
        client.join_workflows(&["a"]).await.unwrap();
        assert_eq!(script.calls().len(), 2 + 3, "{:?}", script.calls());
    })
    .await;
}

#[tokio::test]
async fn management_calls_send_their_ids_and_options_and_a_bulk_of_none_sends_nothing() {
    let (client, script) = connected().await;
    client.cancel("w1").await.unwrap();
    assert_eq!(
        client
            .cancel_all(&["w2", "w3", "w2"], Children::Include)
            .await
            .unwrap(),
        ["w2", "w3"]
    );
    client.delete("w4").await.unwrap();
    assert_eq!(
        client
            .delete_all(&["w5", "w6"], Children::Skip)
            .await
            .unwrap(),
        2
    );
    let resumed: WorkflowHandle<()> = client
        .resume_with(
            "w7",
            ResumeOptions {
                queue_name: Some("q"),
                ..ResumeOptions::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(resumed.workflow_id(), "w7");
    let rewound: WorkflowHandle<()> = client
        .rewind_with(
            "w8",
            RewindOptions {
                start_step: 2,
                ..RewindOptions::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(rewound.workflow_id(), "w8");
    let attributes = serde_json::Map::from_iter([("k".to_owned(), json!(1))]);
    client
        .update_workflow_attributes("w9", Some(&attributes))
        .await
        .unwrap();
    client
        .merge_workflow_attributes("w9", &attributes)
        .await
        .unwrap();
    client.set_workflow_priority("w10", 3).await.unwrap();
    client
        .set_workflow_delay("w10", WorkflowDelay::For(Duration::ZERO))
        .await
        .unwrap();
    client
        .list_workflow_steps_with(
            "w11",
            ListWorkflowStepsOptions {
                load_output: false,
                limit: Some(5),
                offset: Some(1),
            },
        )
        .await
        .unwrap();
    // Nothing to do, so nothing sent.
    assert!(
        client
            .cancel_all(&[], Children::Skip)
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(client.delete_all(&[], Children::Skip).await.unwrap(), 0);
    assert!(
        client
            .resume_all::<(), EngineOnly>(&[], ResumeOptions::default())
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        script.calls(),
        [
            json!({"cancel": ["w1"], "children": false}),
            json!({"cancel": ["w2", "w3", "w2"], "children": true}),
            json!({"delete": ["w4"], "children": false}),
            json!({"delete": ["w5", "w6"], "children": false}),
            json!({"resume": ["w7"], "queue": "q"}),
            json!({"rewind": "w8", "start_step": 2}),
            json!({"update_workflow_attributes": "w9", "attributes": {"k": 1}, "merge": false}),
            json!({"update_workflow_attributes": "w9", "attributes": {"k": 1}, "merge": true}),
            json!({"set_workflow_priority": "w10", "priority": 3}),
            json!({"set_workflow_delay": "w10", "delay": {"for_ms": 0}}),
            json!({"list_steps": "w11", "load_output": false, "limit": 5, "offset": 1}),
        ]
    );
}

#[tokio::test]
async fn a_fork_sends_the_id_it_will_run_under() {
    let (client, script) = connected().await;
    let named: WorkflowHandle<()> = client
        .fork_with(
            Fork {
                forked_id: Some("forked"),
                ..Fork::new("wf", 3)
            },
            ForkOptions {
                app_version: Some("v2"),
                ..ForkOptions::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(named.workflow_id(), "forked");
    let fresh: WorkflowHandle<()> = client.fork("wf", 1).await.unwrap();
    let calls = script.calls();
    assert_eq!(
        calls[0],
        json!({"fork": "wf", "start_step": 3, "forked_id": "forked", "app_version": "v2"})
    );
    assert_eq!(calls[1]["forked_id"], fresh.workflow_id());
    assert!(
        uuid::Uuid::parse_str(fresh.workflow_id()).is_ok(),
        "{}",
        fresh.workflow_id()
    );
}

#[tokio::test]
async fn an_enqueue_s_handle_reports_a_workflow_no_longer_listed_and_a_retrieved_one_waits() {
    bounded(async {
        let (client, script) = connected().await;
        // Nothing is listed: the workflow was deleted after its enqueue.
        let enqueued: WorkflowHandle<String> = client.enqueue("w", "q", ("a", 1)).await.unwrap();
        let enqueued_id = enqueued.workflow_id().to_owned();
        let error = enqueued.result().await.unwrap_err();
        assert!(
            matches!(&error, Error::WorkflowNotFound { workflow_id } if *workflow_id == enqueued_id),
            "{error:?}"
        );

        // An id taken on faith may name a workflow not enqueued yet, so its handle waits.
        let succeeded = WorkflowStatus {
            output: Some(serde_json::to_string("done").unwrap()),
            ..row("later", WorkflowState::Success)
        };
        script
            .listings
            .lock()
            .unwrap()
            .extend([vec![], vec![succeeded]]);
        let retrieved: WorkflowHandle<String> = client.retrieve_workflow("later");
        assert_eq!(retrieved.result().await.unwrap(), "done");
    })
    .await;
}

#[tokio::test]
async fn an_enqueue_sends_its_encoded_input_under_an_id_chosen_before_sending() {
    let (client, script) = connected().await;
    let enqueued: WorkflowHandle<String> = client.enqueue("w", "q", ("a", 1)).await.unwrap();
    let attributes = serde_json::Map::from_iter([("team".to_owned(), json!("billing"))]);
    let portable: WorkflowHandle<String> = client
        .enqueue_portable(
            "w",
            PortableWorkflowArgs {
                positional_args: vec![json!("a")],
                named_args: serde_json::Map::new(),
            },
            EnqueueOptions {
                workflow_id: Some("chosen"),
                deduplication_id: Some("dedup"),
                duplication_policy: DuplicationPolicy::ReturnExisting,
                priority: Some(3),
                partition_key: Some("part"),
                delay: Some(Duration::from_secs(2)),
                workflow_id_reuse_policy: WorkflowIdReusePolicy::Reject,
                app_name: Some("other-app"),
                app_version: Some("v2"),
                timeout: Timeout::Explicit(Duration::from_secs(5)),
                attributes: Some(&attributes),
                ..EnqueueOptions::new("q2")
            },
        )
        .await
        .unwrap();
    assert_eq!(portable.workflow_id(), "chosen");
    let refused = client
        .enqueue::<_, (), EngineOnly>("w", "", ())
        .await
        .unwrap_err();
    assert!(
        matches!(refused, Error::InvalidArgument { .. }),
        "{refused:?}"
    );
    let calls = script.calls();
    assert_eq!(calls.len(), 2, "the refused enqueue was sent: {calls:?}");
    assert_eq!(calls[0]["workflow_id"], enqueued.workflow_id());
    assert!(uuid::Uuid::parse_str(enqueued.workflow_id()).is_ok());
    assert_eq!(calls[0]["input"], serde_json::to_string(&("a", 1)).unwrap());
    assert_eq!(calls[0]["serialization"], "rust_serde");
    assert_eq!(calls[0]["parent"], Value::Null);
    assert!(calls[0]["creator_xid"].is_string(), "{calls:?}");
    assert_ne!(calls[0]["creator_xid"], calls[1]["creator_xid"]);
    assert_eq!(calls[1]["serialization"], "portable_json");
    assert_eq!(calls[1]["workflow_id"], "chosen");
    assert_eq!(calls[0]["queue"], "q");
    assert_eq!(calls[1]["queue"], "q2");
    assert_eq!(
        calls[0]["options"],
        json!({
            "deduplication_id": null,
            "duplication_policy": "Reject",
            "priority": null,
            "partition_key": null,
            "delay_ms": null,
            "reuse_policy": "ReturnExisting",
            "app_name": null,
            "app_version": null,
            "timeout": "Inherit",
            "attributes": null,
        })
    );
    assert_eq!(
        calls[1]["options"],
        json!({
            "deduplication_id": "dedup",
            "duplication_policy": "ReturnExisting",
            "priority": 3,
            "partition_key": "part",
            "delay_ms": 2000,
            "reuse_policy": "Reject",
            "app_name": "other-app",
            "app_version": "v2",
            "timeout": "Explicit(5s)",
            "attributes": {"team": "billing"},
        })
    );
}

#[tokio::test]
async fn sends_go_in_one_request_each_message_with_its_own_key() {
    let (client, script) = connected().await;
    client.send("w1", &"hello").await.unwrap();
    client
        .send_bulk_with(
            &[
                SendMessage::new("w2", &1),
                SendMessage {
                    idempotency_key: Some("mine"),
                    topic: Some("t"),
                    ..SendMessage::new("w3", &2)
                },
                SendMessage::new("w4", &3),
            ],
            SendOptions {
                send_to_forks: Forks::Include,
                ..SendOptions::default()
            },
        )
        .await
        .unwrap();
    let calls = script.calls();
    assert_eq!(calls.len(), 2);
    assert_eq!(calls[0]["send_to_forks"], false);
    assert_eq!(calls[0]["send"][0]["message"], "\"hello\"");
    assert_eq!(calls[1]["send_to_forks"], true);
    assert_eq!(calls[1]["serialization"], "rust_serde");
    let keys: Vec<&str> = calls
        .iter()
        .flat_map(|call| call["send"].as_array().unwrap())
        .map(|message| message["idempotency_key"].as_str().expect("no key"))
        .collect();
    assert_eq!(keys[2], "mine");
    let distinct: std::collections::HashSet<&&str> = keys.iter().collect();
    assert_eq!(distinct.len(), keys.len(), "{keys:?}");
}

#[tokio::test]
async fn an_event_read_polls_until_it_is_set_or_the_timeout_passes() {
    bounded(async {
        let (client, script) = connected().await;
        assert_eq!(
            client
                .get_event::<u32>("wf", "k", Duration::ZERO)
                .await
                .unwrap(),
            None,
            "a zero timeout looks once"
        );
        let started = SystemTime::now();
        assert_eq!(
            client
                .get_event::<u32>("wf", "k", Duration::from_millis(1500))
                .await
                .unwrap(),
            None
        );
        assert!(started.elapsed().unwrap() >= Duration::from_millis(1500));
        assert_eq!(script.calls().len(), 1 + 3, "{:?}", script.calls());
        script.events.lock().unwrap().push_back(EncodedValue {
            value: "7".to_owned(),
            serialization: Some("portable_json".to_owned()),
        });
        assert_eq!(
            client
                .get_event::<u32>("wf", "k", Duration::from_secs(5))
                .await
                .unwrap(),
            Some(7)
        );
    })
    .await;
}

#[tokio::test]
async fn an_event_read_with_a_timeout_too_large_to_add_waits_without_end() {
    bounded(async {
        let (client, script) = connected().await;
        let waiting = tokio::time::timeout(
            Duration::from_millis(1500),
            client.get_event::<u32>("wf", "k", Duration::MAX),
        )
        .await;
        assert!(waiting.is_err(), "the wait ended: {waiting:?}");
        assert!(script.calls().len() >= 2, "{:?}", script.calls());
        script.events.lock().unwrap().push_back(EncodedValue {
            value: "7".to_owned(),
            serialization: Some("portable_json".to_owned()),
        });
        assert_eq!(
            client
                .get_event::<u32>("wf", "k", Duration::MAX)
                .await
                .unwrap(),
            Some(7)
        );
    })
    .await;
}

#[tokio::test]
async fn a_request_s_error_reaches_the_caller_as_it_was_returned() {
    let (client, script) = connected().await;
    script
        .failures
        .lock()
        .unwrap()
        .push_back(Error::ConductorRequest {
            message: "Conductor cancel request failed: no executor".to_owned(),
            code: Some(2010),
            retriable: true,
        });
    let error = client.cancel("wf").await.unwrap_err();
    assert!(
        matches!(
            error,
            Error::ConductorRequest {
                code: Some(2010),
                retriable: true,
                ..
            }
        ),
        "{error:?}"
    );
    assert_eq!(script.calls().len(), 1, "the request was sent again");
}

#[tokio::test]
async fn a_result_poll_that_fails_raises_the_request_s_error() {
    bounded(async {
        let (client, script) = connected().await;
        script
            .failures
            .lock()
            .unwrap()
            .push_back(Error::ConductorRequest {
                message: "Conductor list_workflows request failed: no executor".to_owned(),
                code: Some(2010),
                retriable: true,
            });
        let error = client
            .retrieve_workflow::<String, EngineOnly>("wf")
            .result()
            .await
            .unwrap_err();
        assert!(
            matches!(
                error,
                Error::ConductorRequest {
                    code: Some(2010),
                    retriable: true,
                    ..
                }
            ),
            "{error:?}"
        );
        assert_eq!(script.calls().len(), 1, "the poll went on after the error");
    })
    .await;
}

// --- From a workflow body -------------------------------------------------------------------

fn config(app_name: &str, db: &TestDatabase) -> Config {
    Config {
        migrate: false,
        app_version: Some("1.0.0".to_owned()),
        ..Config::new(app_name, db.url())
    }
}

fn run(workflow_id: &str) -> RunOptions<'_> {
    RunOptions {
        workflow_id: Some(workflow_id),
        ..RunOptions::default()
    }
}

async fn step_names(dbos: &DBOS, workflow_id: &str) -> Vec<(i32, String, Option<String>)> {
    dbos.list_workflow_steps(workflow_id)
        .await
        .unwrap()
        .into_iter()
        .map(|step| (step.step_id, step.step_name, step.child_workflow_id))
        .collect()
}

/// Runs `workflow_id` again from step `from`: the steps below replay from their records.
async fn replay<R>(dbos: &DBOS, workflow_id: &str, from: i32) -> R
where
    R: serde::de::DeserializeOwned + Send + 'static,
{
    dbos.rewind_with::<R, EngineOnly>(
        workflow_id,
        RewindOptions {
            start_step: from,
            ..RewindOptions::default()
        },
    )
    .await
    .unwrap()
    .result()
    .await
    .unwrap()
}

#[tokio::test]
async fn a_failed_request_in_a_workflow_body_is_its_step_s_error_and_a_replay_sends_nothing() {
    bounded(async {
        let db = test_database().await;
        let (client, script) = connected().await;
        script
            .failures
            .lock()
            .unwrap()
            .push_back(Error::ConductorRequest {
                message: "Conductor list_workflows request failed: busy".to_owned(),
                code: Some(2039),
                retriable: true,
            });
        let dbos = DBOS::new(config("conductor-steps", &db));
        let lister = dbos
            .register_workflow("cc-lister", {
                let client = client.clone();
                move |()| {
                    let client = client.clone();
                    async move {
                        let filter = WorkflowFilter::default();
                        let first = match client.list_workflows(&filter).await {
                            Err(Error::ConductorRequest { code, .. }) => code,
                            other => panic!("expected the request's error, got {other:?}"),
                        };
                        let second = client.list_workflows(&filter).await?;
                        Ok::<_, Error>((first, second.len()))
                    }
                }
            })
            .unwrap();
        dbos.launch().await.expect("launch failed");

        let parent = "cc-lister-1";
        assert_eq!(
            lister.run_with((), run(parent)).await.unwrap(),
            (Some(2039), 0)
        );
        let steps = dbos.list_workflow_steps(parent).await.unwrap();
        assert_eq!(
            steps
                .iter()
                .map(|step| (step.step_name.as_str(), step.error.is_some()))
                .collect::<Vec<_>>(),
            [
                ("DBOSClient.listWorkflows", true),
                ("DBOSClient.listWorkflows", false)
            ]
        );
        assert_eq!(script.calls().len(), 2);

        let replayed: (Option<i64>, usize) = replay(&dbos, parent, 2).await;
        assert_eq!(replayed, (Some(2039), 0));
        assert_eq!(script.calls().len(), 2, "a replay reached Conductor");
        dbos.shutdown().await;
    })
    .await;
}

#[tokio::test]
async fn an_enqueue_from_a_workflow_names_its_parent_and_a_replay_sends_nothing() {
    bounded(async {
        let db = test_database().await;
        let (client, script) = connected().await;
        let app = "conductor-enqueue";
        let dbos = DBOS::new(config(app, &db));
        let enqueuer = dbos
            .register_workflow("cc-enqueuer", {
                let client = client.clone();
                move |()| {
                    let client = client.clone();
                    async move {
                        let child: WorkflowHandle<()> = client.enqueue("w", "q", ()).await?;
                        Ok::<_, Error>(child.workflow_id().to_owned())
                    }
                }
            })
            .unwrap();
        dbos.launch().await.expect("launch failed");

        let parent = "cc-parent";
        let child = enqueuer.run_with((), run(parent)).await.unwrap();
        assert_eq!(child, format!("{app}:{parent}-0"));
        let calls = script.calls();
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0]["workflow_id"], child);
        assert_eq!(calls[0]["parent"], parent);
        assert_eq!(calls[0]["creator_xid"], format!("{app}::{parent}:0"));
        assert_eq!(
            step_names(&dbos, parent).await,
            [(0, "DBOSClient.enqueue".to_owned(), Some(child.clone()))]
        );

        let replayed: String = replay(&dbos, parent, 1).await;
        assert_eq!(replayed, child);
        assert_eq!(script.calls().len(), 1, "a replay enqueued again");
        dbos.shutdown().await;
    })
    .await;
}

#[tokio::test]
async fn a_send_from_a_workflow_carries_a_key_named_after_its_step() {
    bounded(async {
        let db = test_database().await;
        let (client, script) = connected().await;
        let app = "conductor-send-key";
        let dbos = DBOS::new(config(app, &db));
        let sender = dbos
            .register_workflow("cc-sender", {
                let client = client.clone();
                move |()| {
                    let client = client.clone();
                    async move {
                        client.send("w1", &1).await?;
                        client
                            .send_bulk(&[
                                SendMessage::new("w2", &2),
                                SendMessage {
                                    idempotency_key: Some("mine"),
                                    ..SendMessage::new("w3", &3)
                                },
                            ])
                            .await?;
                        Ok::<_, Error>(())
                    }
                }
            })
            .unwrap();
        dbos.launch().await.expect("launch failed");

        let parent = "cc-sender-1";
        sender.run_with((), run(parent)).await.unwrap();
        let keys: Vec<Value> = script
            .calls()
            .iter()
            .flat_map(|call| call["send"].as_array().unwrap().clone())
            .map(|message| message["idempotency_key"].clone())
            .collect();
        assert_eq!(
            keys,
            [
                json!(format!("{app}:{parent}::0::0")),
                json!(format!("{app}:{parent}::1::0")),
                json!("mine"),
            ]
        );
        dbos.shutdown().await;
    })
    .await;
}

#[tokio::test]
async fn a_result_awaited_in_a_workflow_body_is_its_step_and_a_replay_polls_nothing() {
    bounded(async {
        let db = test_database().await;
        let (client, script) = connected().await;
        script.listings.lock().unwrap().push_back(vec![
            WorkflowStatus {
                output: Some(serde_json::to_string("done").unwrap()),
                ..row("wf-ok", WorkflowState::Success)
            },
            row("wf-cancelled", WorkflowState::Cancelled),
        ]);
        let dbos = DBOS::new(config("conductor-await", &db));
        let awaiter = dbos
            .register_workflow("cc-awaiter", {
                let client = client.clone();
                move |()| {
                    let client = client.clone();
                    async move {
                        let done = client
                            .retrieve_workflow::<String, EngineOnly>("wf-ok")
                            .result()
                            .await?;
                        let cancelled = client
                            .retrieve_workflow::<String, EngineOnly>("wf-cancelled")
                            .result()
                            .await;
                        let cancelled =
                            matches!(cancelled, Err(Error::AwaitedWorkflowCancelled { .. }));
                        Ok::<_, Error>((done, cancelled))
                    }
                }
            })
            .unwrap();
        dbos.launch().await.expect("launch failed");

        let parent = "cc-awaiter-1";
        let answer = awaiter.run_with((), run(parent)).await.unwrap();
        assert_eq!(answer, ("done".to_owned(), true));
        let steps = dbos.list_workflow_steps(parent).await.unwrap();
        assert_eq!(
            steps
                .iter()
                .map(|step| (step.step_name.as_str(), step.error.is_some()))
                .collect::<Vec<_>>(),
            [
                ("DBOSClient.getResult", false),
                ("DBOSClient.getResult", true)
            ]
        );
        let polls = script.calls().len();
        let replayed: (String, bool) = replay(&dbos, parent, 2).await;
        assert_eq!(replayed, ("done".to_owned(), true));
        assert_eq!(script.calls().len(), polls, "a replay polled Conductor");
        dbos.shutdown().await;
    })
    .await;
}

#[tokio::test]
async fn in_a_workflow_body_a_refused_stream_read_is_its_step_s_error_and_ends_its_reader() {
    bounded(async {
        let db = test_database().await;
        let (client, script) = connected().await;
        let dbos = DBOS::new(config("conductor-streams", &db));
        let reader = dbos
            .register_workflow("cc-reader", {
                let client = client.clone();
                move |()| {
                    let client = client.clone();
                    async move {
                        let options = ReadStreamOptions::default;
                        let text = |result: dbos::Result<Option<String>>| match result {
                            Err(error) => error.to_string(),
                            Ok(value) => format!("read {value:?}"),
                        };
                        let value = client
                            .read_stream_value::<String>("wf", "k", 0, options())
                            .await
                            .map(Some);
                        let mut stream = client.read_stream::<String>("wf", "k", options());
                        let first = stream.next().await;
                        let after = stream.next().await?;
                        let mut stream_from =
                            client.read_stream_from::<String>("wf", "k", 1, options());
                        let from = stream_from.next().await;
                        let last = client
                            .read_stream_value::<String>("wf", "k", 1, options())
                            .await
                            .map(Some);
                        Ok::<_, Error>((text(value), text(first), after, text(from), text(last)))
                    }
                }
            })
            .unwrap();
        dbos.launch().await.expect("launch failed");

        let parent = "cc-reader-1";
        let refused = |operation: &str| {
            format!("{operation} is not supported by a client connected through DBOS Conductor")
        };
        let expected = (
            refused("read_stream_value"),
            refused("read_stream"),
            None,
            refused("read_stream_from"),
            refused("read_stream_value"),
        );
        assert_eq!(reader.run_with((), run(parent)).await.unwrap(), expected);
        let steps = dbos.list_workflow_steps(parent).await.unwrap();
        // Each reader took one step, for its refusal, and none for the `next` after it.
        assert_eq!(
            steps
                .iter()
                .map(|step| (step.step_id, step.step_name.as_str(), step.error.is_some()))
                .collect::<Vec<_>>(),
            [
                (0, "DBOSClient.readStreamValue", true),
                (1, "DBOSClient.readStream", true),
                (2, "DBOSClient.readStream", true),
                (3, "DBOSClient.readStreamValue", true),
            ]
        );
        let replayed: (String, String, Option<String>, String, String) =
            replay(&dbos, parent, 4).await;
        assert_eq!(replayed, expected);
        assert_eq!(script.calls(), Vec::<Value>::new(), "something was sent");
        dbos.shutdown().await;
    })
    .await;
}

#[tokio::test]
async fn triggering_or_backfilling_a_schedule_in_a_workflow_body_is_refused_before_its_step() {
    bounded(async {
        let db = test_database().await;
        let (client, script) = connected().await;
        let dbos = DBOS::new(config("conductor-schedules", &db));
        let in_body = dbos
            .register_workflow("cc-in-body", {
                let client = client.clone();
                move |()| {
                    let client = client.clone();
                    async move {
                        let in_body = |error: Error| matches!(error, Error::InWorkflowBody { .. });
                        let triggered = client
                            .trigger_schedule::<(), EngineOnly>("s")
                            .await
                            .map_err(in_body)
                            .err();
                        let backfilled = client
                            .backfill_schedule::<(), EngineOnly>("s", UNIX_EPOCH, SystemTime::now())
                            .await
                            .map_err(in_body)
                            .err();
                        client.cancel("wf").await?;
                        Ok::<_, Error>((triggered, backfilled))
                    }
                }
            })
            .unwrap();
        dbos.launch().await.expect("launch failed");

        let parent = "cc-in-body-1";
        assert_eq!(
            in_body.run_with((), run(parent)).await.unwrap(),
            (Some(true), Some(true))
        );
        assert_eq!(
            step_names(&dbos, parent).await,
            [(0, "DBOSClient.cancelWorkflow".to_owned(), None)]
        );
        assert_eq!(script.calls().len(), 1, "{:?}", script.calls());
        dbos.shutdown().await;
    })
    .await;
}

/// A client connected through Conductor refuses external objects: a store and a load are each
/// refused, naming the call, and no request reaches Conductor.
#[tokio::test]
async fn external_objects_are_refused_through_conductor() {
    let (client, script) = connected().await;
    let stored = client.store_external_object("wf-id", &"value").await;
    assert_eq!(refused_as(stored), "store_external_object");
    let object: dbos::ExternalObjectRef<String> = serde_json::from_value(serde_json::json!({
        "version": 1, "store": "s", "key": "k", "size": 0, "sha256": "",
        "serialization": "rust_serde", "encoding": "utf8",
    }))
    .unwrap();
    assert_eq!(
        refused_as(client.load_external_object(&object).await),
        "load_external_object"
    );
    assert!(script.calls().is_empty(), "{:?}", script.calls());
    bounded(client.close()).await;
}

/// In a workflow body, a store through Conductor is its `DBOSClient.storeExternalObject` step,
/// which records the refusal, after its arguments are checked without a step; a load is refused
/// without a step.
#[tokio::test]
async fn in_a_workflow_body_a_refused_external_object_store_is_its_step_s_error() {
    bounded(async {
        let db = test_database().await;
        let (client, script) = connected().await;
        let dbos = DBOS::new(config("conductor-external", &db));
        let in_body = dbos
            .register_workflow("cc-external", {
                let client = client.clone();
                move |()| {
                    let client = client.clone();
                    async move {
                        let empty_owner = client.store_external_object("", &"v").await;
                        let empty_store = client
                            .store_external_object_with(
                                "wf-id",
                                &"v",
                                dbos::ClientStoreExternalObjectOptions {
                                    store_id: Some(String::new()),
                                    ..Default::default()
                                },
                            )
                            .await;
                        for (refused, expected) in [
                            (empty_owner, "a workflow ID must be a non-empty string"),
                            (empty_store, "a store ID must be a non-empty string"),
                        ] {
                            assert!(
                                matches!(&refused, Err(Error::InvalidArgument { detail, .. })
                                    if detail.contains(expected)),
                                "{refused:?}"
                            );
                        }
                        let stored = refused_as(client.store_external_object("wf-id", &"v").await);
                        let object: dbos::ExternalObjectRef<String> =
                            serde_json::from_value(serde_json::json!({
                                "version": 1, "store": "s", "key": "k", "size": 0, "sha256": "",
                                "serialization": "rust_serde", "encoding": "utf8",
                            }))
                            .unwrap();
                        let loaded = client.load_external_object(&object).await;
                        assert!(
                            matches!(loaded, Err(Error::InWorkflowBody { .. })),
                            "{loaded:?}"
                        );
                        Ok::<_, Error>(stored)
                    }
                }
            })
            .unwrap();
        dbos.launch().await.expect("launch failed");

        let parent = "cc-external-1";
        assert_eq!(
            in_body.run_with((), run(parent)).await.unwrap(),
            "store_external_object"
        );
        let steps = dbos.list_workflow_steps(parent).await.unwrap();
        assert_eq!(
            steps
                .iter()
                .map(|step| (step.step_id, step.step_name.as_str()))
                .collect::<Vec<_>>(),
            [(0, "DBOSClient.storeExternalObject")]
        );
        let recorded = steps[0]
            .error
            .as_deref()
            .expect("the step recorded no error");
        assert!(recorded.contains("store_external_object"), "{recorded}");
        assert!(script.calls().is_empty(), "{:?}", script.calls());
        dbos.shutdown().await;
    })
    .await;
}
