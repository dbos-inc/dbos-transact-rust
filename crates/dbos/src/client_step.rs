//! A [`Client`](crate::Client)'s calls from a workflow body, as steps of that workflow.

use std::future::Future;
use std::marker::PhantomData;
use std::sync::Arc;

use serde::Serialize;
use serde::de::DeserializeOwned;

use crate::checkpoint::{PendingStep, StepPlacement, StepWriter, revive};
use crate::context::Ctx;
use crate::db_connection::DbConnection;
use crate::error::{EncodedError, EngineOnly, Error, Result};
use crate::handle::WorkflowHandle;
use crate::serialization::{Serializer, decode_tagged, encode, encode_error};
use crate::sysdb::types::{EncodedValue, Outcome, StepTiming, Timestamp};

/// The step names a client's calls record.
pub(crate) mod names {
    pub(crate) const ENQUEUE: &str = "DBOSClient.enqueue";
    pub(crate) const ENQUEUE_PORTABLE: &str = "DBOSClient.enqueuePortable";
    pub(crate) const GET_RESULT: &str = "DBOSClient.getResult";
    pub(crate) const GET_STATUS: &str = "DBOSClient.getStatus";
    pub(crate) const GET_WORKFLOW: &str = "DBOSClient.getWorkflow";
    pub(crate) const SEND: &str = "DBOSClient.send";
    pub(crate) const SEND_BULK: &str = "DBOSClient.sendBulk";
    pub(crate) const GET_EVENT: &str = "DBOSClient.getEvent";
    pub(crate) const CANCEL_WORKFLOW: &str = "DBOSClient.cancelWorkflow";
    pub(crate) const CANCEL_WORKFLOWS: &str = "DBOSClient.cancelWorkflows";
    pub(crate) const RESUME_WORKFLOW: &str = "DBOSClient.resumeWorkflow";
    pub(crate) const RESUME_WORKFLOWS: &str = "DBOSClient.resumeWorkflows";
    pub(crate) const FORK_WORKFLOW: &str = "DBOSClient.forkWorkflow";
    pub(crate) const FORK_WORKFLOWS: &str = "DBOSClient.forkWorkflows";
    pub(crate) const REWIND_WORKFLOW: &str = "DBOSClient.rewindWorkflow";
    pub(crate) const DELETE_WORKFLOW: &str = "DBOSClient.deleteWorkflow";
    pub(crate) const DELETE_WORKFLOWS: &str = "DBOSClient.deleteWorkflows";
    pub(crate) const SET_WORKFLOW_DELAY: &str = "DBOSClient.setWorkflowDelay";
    pub(crate) const UPDATE_WORKFLOW_ATTRIBUTES: &str = "DBOSClient.updateWorkflowAttributes";
    pub(crate) const LIST_WORKFLOWS: &str = "DBOSClient.listWorkflows";
    pub(crate) const LIST_WORKFLOW_STEPS: &str = "DBOSClient.listWorkflowSteps";
    pub(crate) const WAIT_FIRST: &str = "DBOSClient.waitFirst";
    pub(crate) const WAIT_ALL: &str = "DBOSClient.waitAll";
    pub(crate) const READ_STREAM: &str = "DBOSClient.readStream";
    pub(crate) const READ_STREAM_OFFSET: &str = "DBOSClient.readStreamOffset";
    pub(crate) const REGISTER_QUEUE: &str = "DBOSClient.registerQueue";
    pub(crate) const LIST_QUEUES: &str = "DBOSClient.listQueues";
    pub(crate) const UPDATE_QUEUE: &str = "DBOSClient.updateQueue";
    pub(crate) const DELETE_QUEUE: &str = "DBOSClient.deleteQueue";
    pub(crate) const CREATE_SCHEDULE: &str = "DBOSClient.createSchedule";
    pub(crate) const APPLY_SCHEDULES: &str = "DBOSClient.applySchedules";
    pub(crate) const LIST_SCHEDULES: &str = "DBOSClient.listSchedules";
    pub(crate) const GET_SCHEDULE: &str = "DBOSClient.getSchedule";
    pub(crate) const UPDATE_SCHEDULE: &str = "DBOSClient.updateSchedule";
    pub(crate) const PAUSE_SCHEDULE: &str = "DBOSClient.pauseSchedule";
    pub(crate) const RESUME_SCHEDULE: &str = "DBOSClient.resumeSchedule";
    pub(crate) const DELETE_SCHEDULE: &str = "DBOSClient.deleteSchedule";
    pub(crate) const TRIGGER_SCHEDULE: &str = "DBOSClient.triggerSchedule";
    pub(crate) const BACKFILL_SCHEDULE: &str = "DBOSClient.backfillSchedule";
    pub(crate) const LIST_APPLICATION_VERSIONS: &str = "DBOSClient.listApplicationVersions";
    pub(crate) const GET_LATEST_APPLICATION_VERSION: &str =
        "DBOSClient.getLatestApplicationVersion";
    pub(crate) const SET_LATEST_APPLICATION_VERSION: &str =
        "DBOSClient.setLatestApplicationVersion";
}

/// What a client step records of its answer: the output column and the tag it is encoded under.
pub(crate) struct RecordedOutput {
    pub(crate) output: Option<String>,
    pub(crate) serialization: Option<String>,
}

impl RecordedOutput {
    /// `value` in the workflow's serializer.
    pub(crate) fn encoded<T: Serialize>(value: &T, serializer: &Serializer) -> Result<Self> {
        Ok(Self {
            output: Some(encode(value, &serializer.encoding(), "client step output")?),
            serialization: Some(serializer.name().to_owned()),
        })
    }
}

/// How a client step records what its call answered, and how a replay rebuilds the answer from the
/// record.
pub(crate) trait ClientRecord<T>: Send {
    /// What the caller is handed: the call's answer, or the record's on a replay.
    type Out;
    /// What to record of `answer`, in the workflow's `serializer`.
    fn record(&self, answer: &T, serializer: &Serializer) -> Result<RecordedOutput>;
    /// What the caller is handed for the call's `answer`.
    fn finish(self, answer: T) -> Result<Self::Out>;
    /// The answer a replay returns: from the recorded output and its tag, read with the workflow's
    /// `serializer`.
    fn replay(
        self,
        output: Option<&str>,
        tag: Option<&str>,
        serializer: &Serializer,
    ) -> Result<Self::Out>;
}

/// A value that records as itself.
pub(crate) struct AsValue;

impl<T: Serialize + DeserializeOwned> ClientRecord<T> for AsValue {
    type Out = T;

    fn finish(self, answer: T) -> Result<T> {
        Ok(answer)
    }

    fn record(&self, answer: &T, serializer: &Serializer) -> Result<RecordedOutput> {
        RecordedOutput::encoded(answer, serializer)
    }

    fn replay(self, output: Option<&str>, tag: Option<&str>, serializer: &Serializer) -> Result<T> {
        decode_tagged(output, tag, serializer, "client step output")
    }
}

/// A value recorded as the checkpoint `C` made from it, and rebuilt from that checkpoint.
pub(crate) struct Via<C>(PhantomData<fn() -> C>);

impl<C> Via<C> {
    pub(crate) fn new() -> Self {
        Self(PhantomData)
    }
}

impl<T, C> ClientRecord<T> for Via<C>
where
    C: for<'x> From<&'x T> + Serialize + DeserializeOwned,
    T: From<C>,
{
    type Out = T;

    fn finish(self, answer: T) -> Result<T> {
        Ok(answer)
    }

    fn record(&self, answer: &T, serializer: &Serializer) -> Result<RecordedOutput> {
        RecordedOutput::encoded(&C::from(answer), serializer)
    }

    fn replay(self, output: Option<&str>, tag: Option<&str>, serializer: &Serializer) -> Result<T> {
        let checkpoint: C = decode_tagged(output, tag, serializer, "client step output")?;
        Ok(T::from(checkpoint))
    }
}

/// [`Via`] for each element of a list, an option or a result list.
pub(crate) struct ViaEach<C>(PhantomData<fn() -> C>);

impl<C> ViaEach<C> {
    pub(crate) fn new() -> Self {
        Self(PhantomData)
    }
}

impl<T, C> ClientRecord<Vec<T>> for ViaEach<C>
where
    C: for<'x> From<&'x T> + Serialize + DeserializeOwned,
    T: From<C>,
{
    type Out = Vec<T>;

    fn finish(self, answer: Vec<T>) -> Result<Vec<T>> {
        Ok(answer)
    }

    fn record(&self, answer: &Vec<T>, serializer: &Serializer) -> Result<RecordedOutput> {
        let checkpoints: Vec<C> = answer.iter().map(C::from).collect();
        RecordedOutput::encoded(&checkpoints, serializer)
    }

    fn replay(
        self,
        output: Option<&str>,
        tag: Option<&str>,
        serializer: &Serializer,
    ) -> Result<Vec<T>> {
        let checkpoints: Vec<C> = decode_tagged(output, tag, serializer, "client step output")?;
        Ok(checkpoints.into_iter().map(T::from).collect())
    }
}

impl<T, C> ClientRecord<Option<T>> for ViaEach<C>
where
    C: for<'x> From<&'x T> + Serialize + DeserializeOwned,
    T: From<C>,
{
    type Out = Option<T>;

    fn finish(self, answer: Option<T>) -> Result<Option<T>> {
        Ok(answer)
    }

    fn record(&self, answer: &Option<T>, serializer: &Serializer) -> Result<RecordedOutput> {
        RecordedOutput::encoded(&answer.as_ref().map(C::from), serializer)
    }

    fn replay(
        self,
        output: Option<&str>,
        tag: Option<&str>,
        serializer: &Serializer,
    ) -> Result<Option<T>> {
        let checkpoint: Option<C> = decode_tagged(output, tag, serializer, "client step output")?;
        Ok(checkpoint.map(T::from))
    }
}

/// A payload read as it was written, recorded under the tag it was written with, and decoded as a
/// `T` with the client's serializer on the first run and on a replay alike.
pub(crate) struct AsEncoded<T>(Arc<DbConnection>, PhantomData<fn() -> T>);

impl<T> AsEncoded<T> {
    pub(crate) fn new(client: Arc<DbConnection>) -> Self {
        Self(client, PhantomData)
    }

    fn decode(
        &self,
        output: Option<&str>,
        tag: Option<&str>,
        what: &'static str,
    ) -> Result<Option<T>>
    where
        T: DeserializeOwned,
    {
        match output {
            None => Ok(None),
            Some(value) => decode_tagged(Some(value), tag, self.0.serializer(), what).map(Some),
        }
    }
}

impl<T: DeserializeOwned> ClientRecord<Option<EncodedValue>> for AsEncoded<T> {
    type Out = Option<T>;

    fn record(&self, answer: &Option<EncodedValue>, _: &Serializer) -> Result<RecordedOutput> {
        Ok(RecordedOutput {
            output: answer.as_ref().map(|found| found.value.clone()),
            serialization: answer
                .as_ref()
                .and_then(|found| found.serialization.clone()),
        })
    }

    fn finish(self, answer: Option<EncodedValue>) -> Result<Option<T>> {
        match answer {
            None => Ok(None),
            Some(found) => self.decode(
                Some(&found.value),
                found.serialization.as_deref(),
                "event value",
            ),
        }
    }

    fn replay(self, output: Option<&str>, tag: Option<&str>, _: &Serializer) -> Result<Option<T>> {
        self.decode(output, tag, "event value")
    }
}

/// A handle, recorded as its workflow id and rebuilt on the client's connection.
pub(crate) struct AsHandle(pub(crate) Arc<DbConnection>);

impl<R, E> ClientRecord<WorkflowHandle<R, E>> for AsHandle {
    type Out = WorkflowHandle<R, E>;

    fn finish(self, answer: WorkflowHandle<R, E>) -> Result<WorkflowHandle<R, E>> {
        Ok(answer)
    }

    fn record(
        &self,
        answer: &WorkflowHandle<R, E>,
        serializer: &Serializer,
    ) -> Result<RecordedOutput> {
        RecordedOutput::encoded(&answer.workflow_id(), serializer)
    }

    fn replay(
        self,
        output: Option<&str>,
        tag: Option<&str>,
        serializer: &Serializer,
    ) -> Result<WorkflowHandle<R, E>> {
        let workflow_id: String = decode_tagged(output, tag, serializer, "workflow id")?;
        Ok(WorkflowHandle::polling(self.0, workflow_id, false))
    }
}

/// Handles, recorded as their workflow ids and rebuilt on the client's connection.
pub(crate) struct AsHandles(pub(crate) Arc<DbConnection>);

impl<R, E> ClientRecord<Vec<WorkflowHandle<R, E>>> for AsHandles {
    type Out = Vec<WorkflowHandle<R, E>>;

    fn finish(self, answer: Vec<WorkflowHandle<R, E>>) -> Result<Vec<WorkflowHandle<R, E>>> {
        Ok(answer)
    }

    fn record(
        &self,
        answer: &Vec<WorkflowHandle<R, E>>,
        serializer: &Serializer,
    ) -> Result<RecordedOutput> {
        let ids: Vec<&str> = answer.iter().map(WorkflowHandle::workflow_id).collect();
        RecordedOutput::encoded(&ids, serializer)
    }

    fn replay(
        self,
        output: Option<&str>,
        tag: Option<&str>,
        serializer: &Serializer,
    ) -> Result<Vec<WorkflowHandle<R, E>>> {
        let ids: Vec<String> = decode_tagged(output, tag, serializer, "workflow ids")?;
        Ok(ids
            .into_iter()
            .map(|id| WorkflowHandle::polling(Arc::clone(&self.0), id, false))
            .collect())
    }
}

/// A client call: a step of the calling workflow where it is built in a workflow body, and the
/// plain call anywhere else.
///
/// `built` is what the call is made from, or the refusal it makes before it takes a step id;
/// `call` makes the call through the client's connection, and `record` says what the step records
/// of its answer.
pub(crate) fn client_step<'a, B, T, F, C>(
    name: &'static str,
    built: Result<B>,
    call: impl FnOnce(B) -> F + Send + 'a,
    record: C,
) -> PendingStep<'a, C::Out>
where
    B: Send + 'a,
    T: Send + 'a,
    F: Future<Output = Result<T>> + Send + 'a,
    C: ClientRecord<T> + 'a,
    C::Out: 'a,
{
    let built = built.map(|built| (built, StepPlacement::here()));
    PendingStep::placed(name, built, move |built, placement| async move {
        let StepPlacement::Recorded { ctx, .. } = &placement else {
            return record.finish(call(built).await?);
        };
        let db_conn = Arc::clone(ctx.executor().db_connection());
        let serializer = db_conn.serializer();
        if let Some(recorded) = placement.check(&db_conn, name).await? {
            let tag = recorded.serialization.as_deref();
            return match recorded.error {
                Some(error) => Err(revive(&error, tag, serializer, name)),
                None => record.replay(recorded.output.as_deref(), tag, serializer),
            };
        }
        let started_at = Timestamp::now();
        let answer = call(built).await;
        let failed = match answer {
            Ok(value) => match record.record(&value, serializer) {
                Ok(output) => {
                    record_output(&db_conn, &placement, name, &output, started_at).await?;
                    return record.finish(value);
                }
                Err(refused) => refused,
            },
            Err(error) => error,
        };
        record_error(&db_conn, &placement, name, failed, started_at).await
    })
}

/// Records `output` as the step's answer.
async fn record_output(
    db_conn: &DbConnection,
    placement: &StepPlacement,
    name: &str,
    output: &RecordedOutput,
    started_at: Timestamp,
) -> Result<()> {
    let Some(StepWriter {
        workflow_id,
        step_id,
        owner_xid,
    }) = placement.step_writer()
    else {
        return Ok(());
    };
    db_conn
        .sysdb()
        .record_step(
            workflow_id,
            step_id,
            name,
            Outcome::Output(output.output.as_deref()),
            output.serialization.as_deref(),
            Some(StepTiming {
                started_at,
                completed_at: Timestamp::now(),
            }),
            owner_xid,
        )
        .await
        .map_err(Error::from_sysdb)
}

/// Records the call's error as the step's, and hands back what a replay returns.
pub(crate) async fn record_error<T>(
    db_conn: &DbConnection,
    placement: &StepPlacement,
    name: &str,
    error: Error,
    started_at: Timestamp,
) -> Result<T> {
    let error = answer(name, error);
    let encoding = db_conn.serializer().encoding();
    let (encoded, answered) = match encode_error::<EngineOnly, EngineOnly>(&error, &encoding) {
        Ok(encoded) => (encoded, error),
        Err(refused) => {
            let stand_in = EncodedError::refused(&error, refused, encoding, "client step error");
            let replayed = revive(
                &stand_in.encoded,
                Some(stand_in.encoding.name()),
                db_conn.serializer(),
                name,
            );
            (stand_in.encoded, replayed)
        }
    };
    placement
        .record(db_conn, name, Outcome::Error(&encoded), started_at)
        .await?;
    Err(answered)
}

/// A client call's error as its step answers it: a control error, or a failure of the client's
/// database, becomes [`Error::StepFailed`].
pub(crate) fn answer(name: &str, error: Error) -> Error {
    let database_failed = matches!(
        error,
        Error::SystemDatabase(crate::sysdb::Error::Backend(_))
    );
    if error.control().is_none() && !database_failed {
        return error;
    }
    Error::StepFailed {
        step: name.to_owned(),
        message: error.to_string(),
    }
}

/// [`Error::InWorkflowBody`] for `operation` called from a workflow body; a call inside a step or
/// outside a workflow passes.
pub(crate) fn refuse_in_workflow_body(operation: &'static str) -> Result<()> {
    Ctx::with_current(|ctx| match ctx {
        Some(ctx) if ctx.step_marker().is_none() => Err(Error::InWorkflowBody {
            operation: operation.into(),
        }),
        _ => Ok(()),
    })
}
