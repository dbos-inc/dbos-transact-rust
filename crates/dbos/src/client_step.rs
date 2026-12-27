//! A [`Client`](crate::Client)'s calls from a workflow body, as steps of that workflow.

use std::borrow::Cow;
use std::convert::Infallible;
use std::future::Future;
use std::marker::PhantomData;

use serde::Serialize;
use serde::de::DeserializeOwned;

use crate::checkpoint::{AnswerCodec, Built, PendingStep, RecordedOutput, StepPlacement};
use crate::client::Transport;
use crate::context::Ctx;
use crate::error::{Error, Result};
use crate::handle::WorkflowHandle;
use crate::serialization::{Serializer, decode_tagged};
use crate::sysdb::types::{EncodedValue, Timestamp};

/// The step names a client's calls record.
pub(crate) mod names {
    pub(crate) const ENQUEUE: &str = "DBOSClient.enqueue";
    pub(crate) const ENQUEUE_PORTABLE: &str = "DBOSClient.enqueuePortable";
    pub(crate) const GET_RESULT: &str = "DBOSClient.getResult";
    pub(crate) const GET_STATUS: &str = "DBOSClient.getStatus";
    pub(crate) const GET_WORKFLOW: &str = "DBOSClient.getWorkflow";
    pub(crate) const SEND: &str = "DBOSClient.send";
    pub(crate) const SEND_BULK: &str = "DBOSClient.sendBulk";
    pub(crate) const STORE_EXTERNAL_OBJECT: &str = "DBOSClient.storeExternalObject";
    pub(crate) const LOAD_EXTERNAL_OBJECT: &str = "DBOSClient.loadExternalObject";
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
    pub(crate) const SET_WORKFLOW_PRIORITY: &str = "DBOSClient.setWorkflowPriority";
    pub(crate) const UPDATE_WORKFLOW_ATTRIBUTES: &str = "DBOSClient.updateWorkflowAttributes";
    pub(crate) const LIST_WORKFLOWS: &str = "DBOSClient.listWorkflows";
    pub(crate) const LIST_WORKFLOW_STEPS: &str = "DBOSClient.listWorkflowSteps";
    pub(crate) const SELECT_WORKFLOW: &str = "DBOSClient.selectWorkflow";
    pub(crate) const JOIN_WORKFLOWS: &str = "DBOSClient.joinWorkflows";
    pub(crate) const READ_STREAM: &str = "DBOSClient.readStream";
    pub(crate) const READ_STREAM_VALUE: &str = "DBOSClient.readStreamValue";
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

/// What a client's first run hands back for its call's answer, where a replay hands back what the
/// codec decodes.
pub(crate) trait ClientRecord<T>: AnswerCodec<T> {
    fn finish(self, answer: T) -> Result<Self::Out>;
}

/// What the client steps name their output in a refusal.
const OUTPUT: &str = "client step output";

/// A value that records as itself.
pub(crate) struct AsValue;

impl<T: Serialize + DeserializeOwned> AnswerCodec<T> for AsValue {
    type Out = T;

    fn encode<'a>(&self, answer: &'a T, serializer: &'a Serializer) -> Result<RecordedOutput<'a>> {
        RecordedOutput::encoded(answer, serializer, OUTPUT)
    }

    fn decode(
        &self,
        output: Option<&str>,
        tag: Option<&str>,
        serializer: &Serializer,
    ) -> Result<T> {
        decode_tagged(output, tag, serializer, OUTPUT)
    }
}

impl<T: Serialize + DeserializeOwned> ClientRecord<T> for AsValue {
    fn finish(self, answer: T) -> Result<T> {
        Ok(answer)
    }
}

/// A value recorded as the checkpoint `C` made from it, and rebuilt from that checkpoint.
pub(crate) struct Via<C>(PhantomData<fn() -> C>);

impl<C> Via<C> {
    pub(crate) fn new() -> Self {
        Self(PhantomData)
    }
}

impl<T, C> AnswerCodec<T> for Via<C>
where
    C: for<'x> From<&'x T> + Serialize + DeserializeOwned,
    T: From<C>,
{
    type Out = T;

    fn encode<'a>(&self, answer: &'a T, serializer: &'a Serializer) -> Result<RecordedOutput<'a>> {
        RecordedOutput::encoded(&C::from(answer), serializer, OUTPUT)
    }

    fn decode(
        &self,
        output: Option<&str>,
        tag: Option<&str>,
        serializer: &Serializer,
    ) -> Result<T> {
        let checkpoint: C = decode_tagged(output, tag, serializer, OUTPUT)?;
        Ok(T::from(checkpoint))
    }
}

impl<T, C> ClientRecord<T> for Via<C>
where
    C: for<'x> From<&'x T> + Serialize + DeserializeOwned,
    T: From<C>,
{
    fn finish(self, answer: T) -> Result<T> {
        Ok(answer)
    }
}

/// [`Via`] for each element of a list, an option or a result list.
pub(crate) struct ViaEach<C>(PhantomData<fn() -> C>);

impl<C> ViaEach<C> {
    pub(crate) fn new() -> Self {
        Self(PhantomData)
    }
}

impl<T, C> AnswerCodec<Vec<T>> for ViaEach<C>
where
    C: for<'x> From<&'x T> + Serialize + DeserializeOwned,
    T: From<C>,
{
    type Out = Vec<T>;

    fn encode<'a>(
        &self,
        answer: &'a Vec<T>,
        serializer: &'a Serializer,
    ) -> Result<RecordedOutput<'a>> {
        let checkpoints: Vec<C> = answer.iter().map(C::from).collect();
        RecordedOutput::encoded(&checkpoints, serializer, OUTPUT)
    }

    fn decode(
        &self,
        output: Option<&str>,
        tag: Option<&str>,
        serializer: &Serializer,
    ) -> Result<Vec<T>> {
        let checkpoints: Vec<C> = decode_tagged(output, tag, serializer, OUTPUT)?;
        Ok(checkpoints.into_iter().map(T::from).collect())
    }
}

impl<T, C> ClientRecord<Vec<T>> for ViaEach<C>
where
    C: for<'x> From<&'x T> + Serialize + DeserializeOwned,
    T: From<C>,
{
    fn finish(self, answer: Vec<T>) -> Result<Vec<T>> {
        Ok(answer)
    }
}

impl<T, C> AnswerCodec<Option<T>> for ViaEach<C>
where
    C: for<'x> From<&'x T> + Serialize + DeserializeOwned,
    T: From<C>,
{
    type Out = Option<T>;

    fn encode<'a>(
        &self,
        answer: &'a Option<T>,
        serializer: &'a Serializer,
    ) -> Result<RecordedOutput<'a>> {
        RecordedOutput::encoded(&answer.as_ref().map(C::from), serializer, OUTPUT)
    }

    fn decode(
        &self,
        output: Option<&str>,
        tag: Option<&str>,
        serializer: &Serializer,
    ) -> Result<Option<T>> {
        let checkpoint: Option<C> = decode_tagged(output, tag, serializer, OUTPUT)?;
        Ok(checkpoint.map(T::from))
    }
}

impl<T, C> ClientRecord<Option<T>> for ViaEach<C>
where
    C: for<'x> From<&'x T> + Serialize + DeserializeOwned,
    T: From<C>,
{
    fn finish(self, answer: Option<T>) -> Result<Option<T>> {
        Ok(answer)
    }
}

/// A payload read as it was written, recorded under the tag it was written with, and decoded as a
/// `T` with the client's serializer on the first run and on a replay alike.
pub(crate) struct AsEncoded<T>(Serializer, PhantomData<fn() -> T>);

impl<T> AsEncoded<T> {
    pub(crate) fn new(client: &Serializer) -> Self {
        Self(client.clone(), PhantomData)
    }
}

impl<T: DeserializeOwned> AnswerCodec<Option<EncodedValue>> for AsEncoded<T> {
    type Out = Option<T>;

    fn encode<'a>(
        &self,
        answer: &'a Option<EncodedValue>,
        _: &'a Serializer,
    ) -> Result<RecordedOutput<'a>> {
        Ok(RecordedOutput {
            output: answer.as_ref().map(|found| Cow::Borrowed(&*found.value)),
            serialization: answer
                .as_ref()
                .and_then(|found| found.serialization.as_deref())
                .map(Cow::Borrowed),
        })
    }

    fn decode(&self, output: Option<&str>, tag: Option<&str>, _: &Serializer) -> Result<Option<T>> {
        match output {
            None => Ok(None),
            Some(value) => decode_tagged(Some(value), tag, &self.0, "event value").map(Some),
        }
    }
}

impl<T: DeserializeOwned> ClientRecord<Option<EncodedValue>> for AsEncoded<T> {
    fn finish(self, answer: Option<EncodedValue>) -> Result<Option<T>> {
        let found = answer.as_ref();
        self.decode(
            found.map(|found| &*found.value),
            found.and_then(|found| found.serialization.as_deref()),
            &self.0,
        )
    }
}

/// A handle, recorded as its workflow id and rebuilt on the client's transport.
pub(crate) struct AsHandle(pub(crate) Transport);

impl<R, E> AnswerCodec<WorkflowHandle<R, E>> for AsHandle {
    type Out = WorkflowHandle<R, E>;

    fn encode<'a>(
        &self,
        answer: &'a WorkflowHandle<R, E>,
        serializer: &'a Serializer,
    ) -> Result<RecordedOutput<'a>> {
        RecordedOutput::encoded(&answer.workflow_id(), serializer, OUTPUT)
    }

    fn decode(
        &self,
        output: Option<&str>,
        tag: Option<&str>,
        serializer: &Serializer,
    ) -> Result<WorkflowHandle<R, E>> {
        let workflow_id: String = decode_tagged(output, tag, serializer, "workflow id")?;
        Ok(WorkflowHandle::retrieved(self.0.clone(), workflow_id))
    }
}

impl<R, E> ClientRecord<WorkflowHandle<R, E>> for AsHandle {
    fn finish(self, answer: WorkflowHandle<R, E>) -> Result<WorkflowHandle<R, E>> {
        Ok(answer)
    }
}

/// Handles, recorded as their workflow ids and rebuilt on the client's transport.
pub(crate) struct AsHandles(pub(crate) Transport);

impl<R, E> AnswerCodec<Vec<WorkflowHandle<R, E>>> for AsHandles {
    type Out = Vec<WorkflowHandle<R, E>>;

    fn encode<'a>(
        &self,
        answer: &'a Vec<WorkflowHandle<R, E>>,
        serializer: &'a Serializer,
    ) -> Result<RecordedOutput<'a>> {
        let ids: Vec<&str> = answer.iter().map(WorkflowHandle::workflow_id).collect();
        RecordedOutput::encoded(&ids, serializer, OUTPUT)
    }

    fn decode(
        &self,
        output: Option<&str>,
        tag: Option<&str>,
        serializer: &Serializer,
    ) -> Result<Vec<WorkflowHandle<R, E>>> {
        let ids: Vec<String> = decode_tagged(output, tag, serializer, "workflow ids")?;
        Ok(ids
            .into_iter()
            .map(|id| WorkflowHandle::retrieved(self.0.clone(), id))
            .collect())
    }
}

impl<R, E> ClientRecord<Vec<WorkflowHandle<R, E>>> for AsHandles {
    fn finish(self, answer: Vec<WorkflowHandle<R, E>>) -> Result<Vec<WorkflowHandle<R, E>>> {
        Ok(answer)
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
    placed_client_step(
        name,
        built.map(|built| (built, StepPlacement::here())),
        call,
        record,
    )
}

/// [`client_step`] for a call that has already taken its placement.
pub(crate) fn placed_client_step<'a, B, T, F, C>(
    name: &'static str,
    built: Built<B>,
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
    PendingStep::placed(name, built, move |built, placement| async move {
        if let Some(replayed) = placement.replay::<T, _, _>(name, &record).await? {
            return Ok(replayed);
        }
        let started_at = Timestamp::now();
        let answer = call(built).await;
        let answer = placement.settle(name, &record, started_at, answer).await?;
        record.finish(answer)
    })
}

/// What a client connected through Conductor answers for a call only a client of the system
/// database serves: a step named `name` whose call fails as not supported, naming `operation`, the
/// method called, and records that. A `checked` error refuses the call before its step.
pub(crate) fn not_through_conductor<'a, T: 'a>(
    name: &'static str,
    operation: &'static str,
    checked: Result<()>,
) -> PendingStep<'a, T> {
    client_step(
        name,
        checked,
        move |()| async move { Err::<Infallible, _>(not_supported(operation)) },
        Refused {
            operation,
            marker: PhantomData,
        },
    )
}

fn not_supported(operation: &'static str) -> Error {
    Error::NotSupportedThroughConductor {
        operation: operation.into(),
    }
}

/// The recorder of a call that is always refused, so records nothing but its error.
struct Refused<T> {
    operation: &'static str,
    marker: PhantomData<fn() -> T>,
}

impl<T> AnswerCodec<Infallible> for Refused<T> {
    type Out = T;

    fn encode<'a>(&self, answer: &'a Infallible, _: &'a Serializer) -> Result<RecordedOutput<'a>> {
        match *answer {}
    }

    fn decode(&self, _: Option<&str>, _: Option<&str>, _: &Serializer) -> Result<T> {
        Err(not_supported(self.operation))
    }
}

impl<T> ClientRecord<Infallible> for Refused<T> {
    fn finish(self, answer: Infallible) -> Result<T> {
        match answer {}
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
