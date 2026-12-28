//! A [`Client`](crate::Client)'s requests through DBOS Conductor, and the polls around them.

use std::time::{Duration, Instant};

use crate::enterprise::EncodedEnqueue;
use crate::error::{EncodedError, Error, Failure, Result};
use crate::management::{
    Children, Fork, ForkOptions, ListWorkflowStepsOptions, ResumeOptions, RewindOptions,
};
use crate::serialization::{EncodedOutput, PayloadEncoding, Serializer};
use crate::sysdb::types::{
    EncodedValue, Message, StepRecord, WorkflowDelay, WorkflowFilter, WorkflowState, WorkflowStatus,
};

/// How often a client asks again for an event that is not set yet.
const EVENT_POLLING_INTERVAL: Duration = Duration::from_secs(1);

/// A client's requests through Conductor, with values encoded as stored. Implemented by the
/// enterprise crate. A failed request is never made again. Dropped once the client, its clones and
/// every handle made from it are gone, which tells the connection to stop.
#[async_trait::async_trait]
pub trait ConductorClient: Send + Sync + 'static {
    /// Waits for the connection to Conductor to open, for at most ten seconds. A refusal by
    /// Conductor fails at once.
    async fn check_connection(&self) -> Result<()>;

    /// Closes the connection, and makes no more requests.
    async fn stop(&self);

    /// `list_workflows`, with input, output and error as stored.
    async fn list_workflows(&self, filter: &WorkflowFilter<'_>) -> Result<Vec<WorkflowStatus>>;

    /// `list_steps`, with each step's output and error as stored.
    async fn list_steps(
        &self,
        workflow_id: &str,
        options: ListWorkflowStepsOptions,
    ) -> Result<Vec<StepRecord>>;

    /// `cancel`, for one or more workflows.
    async fn cancel(&self, workflow_ids: &[&str], children: Children) -> Result<()>;

    /// `delete`, for one or more workflows.
    async fn delete(&self, workflow_ids: &[&str], children: Children) -> Result<()>;

    /// `resume`, for one or more workflows.
    async fn resume(&self, workflow_ids: &[&str], options: &ResumeOptions<'_>) -> Result<()>;

    /// `fork_workflow`, returning the fork's id. `fork.forked_id` is always `Some`, chosen by
    /// the client; `options.timeout` is `None` and `options.replacement_children` is empty.
    async fn fork(&self, fork: Fork<'_>, options: &ForkOptions<'_>) -> Result<String>;

    /// `rewind_workflow`.
    async fn rewind(&self, workflow_id: &str, options: &RewindOptions<'_>) -> Result<()>;

    /// `enqueue`, returning the id of the workflow now holding the enqueue.
    async fn enqueue(&self, enqueue: &EncodedEnqueue<'_>) -> Result<String>;

    /// `send`: every message, in the format `serialization`, in one request.
    async fn send(
        &self,
        messages: &[Message<'_>],
        serialization: &str,
        send_to_forks: bool,
    ) -> Result<()>;

    /// `get_event`: the event's value as stored, read once without waiting.
    async fn get_event(&self, workflow_id: &str, key: &str) -> Result<Option<EncodedValue>>;

    /// `update_workflow_attributes`: a replacement, or with `merge` the keys to merge in.
    async fn update_workflow_attributes(
        &self,
        workflow_id: &str,
        attributes: Option<&serde_json::Map<String, serde_json::Value>>,
        merge: bool,
    ) -> Result<()>;

    /// `set_workflow_priority`.
    async fn set_workflow_priority(&self, workflow_id: &str, priority: i32) -> Result<()>;

    /// `set_workflow_delay`.
    async fn set_workflow_delay(&self, workflow_id: &str, delay: WorkflowDelay) -> Result<()>;
}

/// What a client connects to Conductor with.
#[derive(Clone)]
pub struct ConductorClientOptions {
    /// Conductor's websocket URL, ending in `/conductor/v1alpha1`.
    pub url: String,
    /// The key the client authenticates with.
    pub key: String,
    /// The application whose executors serve the client's requests.
    pub app_name: String,
}

impl std::fmt::Debug for ConductorClientOptions {
    /// Hand-written so that the key, and credentials in the URL, are never printed.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let Self { url, key, app_name } = self;
        f.debug_struct("ConductorClientOptions")
            .field("url", &crate::identity::without_credentials(url))
            .field("key", &crate::identity::redacted(Some(key)))
            .field("app_name", app_name)
            .finish()
    }
}

/// A client's connection through Conductor, and what it decodes with.
pub(crate) struct Remote {
    conductor: Box<dyn ConductorClient>,
    serializer: Serializer,
    app_name: String,
    poll_interval: Duration,
}

impl std::fmt::Debug for Remote {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Remote")
            .field("app_name", &self.app_name)
            .field("serializer", &self.serializer)
            .finish_non_exhaustive()
    }
}

impl Remote {
    pub(crate) fn new(
        conductor: Box<dyn ConductorClient>,
        serializer: Serializer,
        app_name: String,
        poll_interval: Duration,
    ) -> Self {
        Self {
            conductor,
            serializer,
            app_name,
            poll_interval,
        }
    }

    /// The requests themselves.
    pub(crate) fn conductor(&self) -> &dyn ConductorClient {
        &*self.conductor
    }

    pub(crate) fn serializer(&self) -> &Serializer {
        &self.serializer
    }

    pub(crate) fn app_name(&self) -> &str {
        &self.app_name
    }

    /// The workflows matching `filter`, refusing a filter the request has no key for.
    pub(crate) async fn list_workflows(
        &self,
        filter: &WorkflowFilter<'_>,
    ) -> Result<Vec<WorkflowStatus>> {
        refuse_unlisted_filters(filter)?;
        self.conductor.list_workflows(filter).await
    }

    /// The workflow `workflow_id`, without its input, and with its output only if `load_output`.
    pub(crate) async fn workflow(
        &self,
        workflow_id: &str,
        load_output: bool,
    ) -> Result<Option<WorkflowStatus>> {
        let filter = WorkflowFilter {
            workflow_ids: vec![workflow_id],
            load_input: false,
            load_output,
            ..WorkflowFilter::default()
        };
        Ok(self.list_workflows(&filter).await?.into_iter().next())
    }

    /// Polls until the workflow has an outcome, and returns it as its row holds it. With
    /// `fail_if_missing`, a workflow no longer listed is [`Error::WorkflowNotFound`].
    pub(crate) async fn await_result(
        &self,
        workflow_id: &str,
        fail_if_missing: bool,
    ) -> std::result::Result<EncodedOutput, Failure> {
        loop {
            let listed = self
                .workflow(workflow_id, true)
                .await
                .map_err(Failure::Control)?;
            match listed {
                Some(workflow) => {
                    if let Some(outcome) = self.outcome(workflow) {
                        return outcome;
                    }
                }
                None if fail_if_missing => {
                    return Err(Failure::Control(Error::WorkflowNotFound {
                        workflow_id: workflow_id.to_owned(),
                    }));
                }
                None => {}
            }
            crate::rt::sleep(self.poll_interval).await;
        }
    }

    /// The outcome of `workflow`, or `None` while it has none.
    fn outcome(
        &self,
        workflow: WorkflowStatus,
    ) -> Option<std::result::Result<EncodedOutput, Failure>> {
        let encoding = |serialization: Option<&str>| {
            PayloadEncoding::of(serialization, &self.serializer).map_err(Failure::Control)
        };
        let serialization = workflow.serialization.as_deref();
        let outcome = match workflow.status {
            WorkflowState::Success => match workflow.output {
                None => Err(Failure::Control(withheld("output"))),
                Some(output) => encoding(serialization).map(|encoding| EncodedOutput {
                    encoded: Some(output),
                    encoding,
                }),
            },
            WorkflowState::Error => match workflow.error {
                None => Err(Failure::Control(withheld("error"))),
                Some(error) => encoding(serialization).and_then(|encoding| {
                    Err(Failure::Recorded(EncodedError {
                        encoded: error,
                        encoding,
                    }))
                }),
            },
            WorkflowState::Cancelled => Err(Failure::Control(Error::WorkflowCancelled {
                workflow_id: workflow.workflow_id,
            })),
            WorkflowState::MaxRecoveryAttemptsExceeded => {
                Err(Failure::Control(Error::MaxRecoveryAttemptsExceeded {
                    workflow_id: workflow.workflow_id,
                    recovery_attempts: workflow.recovery_attempts,
                }))
            }
            _ => return None,
        };
        Some(outcome)
    }

    /// Polls until one of the workflows has finished, and returns its id.
    pub(crate) async fn select_workflow(&self, workflow_ids: &[&str]) -> Result<String> {
        if workflow_ids.is_empty() {
            return Err(Error::InvalidArgument {
                operation: "select_workflow".into(),
                detail: "no workflow ids to wait for".to_owned(),
            });
        }
        loop {
            if let Some(settled) = self.settled(workflow_ids).await?.into_iter().next() {
                return Ok(settled);
            }
            crate::rt::sleep(self.poll_interval).await;
        }
    }

    /// Polls until every one of the workflows has finished, leaving each found finished out of later
    /// polls.
    pub(crate) async fn join_workflows(&self, workflow_ids: &[&str]) -> Result<()> {
        let mut waiting: Vec<&str> = Vec::new();
        for workflow_id in workflow_ids {
            if !waiting.contains(workflow_id) {
                waiting.push(workflow_id);
            }
        }
        while !waiting.is_empty() {
            let settled = self.settled(&waiting).await?;
            waiting.retain(|workflow_id| !settled.iter().any(|done| done == workflow_id));
            if !waiting.is_empty() {
                crate::rt::sleep(self.poll_interval).await;
            }
        }
        Ok(())
    }

    /// The ids among `workflow_ids` of the workflows that have finished. A workflow listed with no
    /// status, or one this build does not know, has not.
    async fn settled(&self, workflow_ids: &[&str]) -> Result<Vec<String>> {
        let filter = WorkflowFilter {
            workflow_ids: workflow_ids.to_vec(),
            load_input: false,
            load_output: false,
            ..WorkflowFilter::default()
        };
        Ok(self
            .list_workflows(&filter)
            .await?
            .into_iter()
            .filter(|workflow| workflow.status.is_terminal())
            .map(|workflow| workflow.workflow_id)
            .collect())
    }

    /// Polls for the event every second until it is set or `timeout` passes.
    pub(crate) async fn get_event(
        &self,
        workflow_id: &str,
        key: &str,
        timeout: Duration,
    ) -> Result<Option<EncodedValue>> {
        // A timeout too large to add is one that never elapses.
        let deadline = Instant::now().checked_add(timeout);
        loop {
            if let Some(value) = self.conductor.get_event(workflow_id, key).await? {
                return Ok(Some(value));
            }
            let remaining = deadline.map_or(EVENT_POLLING_INTERVAL, |deadline| {
                deadline.saturating_duration_since(Instant::now())
            });
            if remaining.is_zero() {
                return Ok(None);
            }
            crate::rt::sleep(remaining.min(EVENT_POLLING_INTERVAL)).await;
        }
    }
}

/// The error for a workflow whose `what` the executor withheld.
fn withheld(what: &str) -> Error {
    Error::ConductorRequest {
        message: format!(
            "The application's executor did not return the workflow's {what}: it runs in \
             Conductor metadata-only mode"
        ),
        code: None,
        retriable: false,
    }
}

/// Refuses the filters a `list_workflows` request has no key for.
fn refuse_unlisted_filters(filter: &WorkflowFilter<'_>) -> Result<()> {
    let unlisted: Vec<&str> = [
        ("class_names", !filter.class_names.is_empty()),
        ("config_names", !filter.config_names.is_empty()),
        ("deduplication_ids", !filter.deduplication_ids.is_empty()),
        ("is_debounced", filter.is_debounced.is_some()),
    ]
    .into_iter()
    .filter_map(|(name, set)| set.then_some(name))
    .collect();
    if unlisted.is_empty() {
        return Ok(());
    }
    Err(Error::NotSupportedThroughConductor {
        operation: format!("list_workflows ({})", unlisted.join(", ")).into(),
    })
}
