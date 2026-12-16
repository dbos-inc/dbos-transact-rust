//! The workflow handle: three methods over a workflow id, in two flavours.
//!
//! The surface is the id, the result and the status, and the implementation splits two ways. A
//! handle to a workflow running in *this* process awaits the running task directly; a handle to one
//! running elsewhere, or to one that finished before this process started, has nothing local to
//! await and polls the database. The two are one public type, because a caller has no reason to
//! care which it holds — and with a caller-supplied id, which one it gets is decided by a race it
//! cannot see.

use std::marker::PhantomData;
use std::sync::Arc;

use serde::de::DeserializeOwned;

use crate::Executor;
use crate::checkpoint::{
    PendingStep, StepPlacement, StepPosition, StepWriter, refuse_nul_argument,
};
use crate::client::Transport;
use crate::client_step::{AsValue, client_step, names as client_names};
use crate::context::Ctx;
use crate::db_connection::{DbConnection, Owner};
use crate::error::EngineOnly;
use crate::error::{DurableError, EncodedError, Error, Failure, Result};
use crate::panics::panic_message;
use crate::remote::Remote;
use crate::rt::JoinHandle;
use crate::serialization::{
    EncodedOutput, PayloadEncoding, Serializer, decode_tagged, encode_error,
};
use crate::suspend::{PendingSuspend, Wait, suspend, suspend_mode_off};
use crate::sysdb::types::{Outcome, StepRecord, StepTiming, Timestamp, WorkflowStatus, step_names};

/// A running — or finished — workflow, by id.
///
/// Returned by [`start`](crate::WorkflowRef::start), and consumed by
/// [`result`](Self::result): a result can be taken once, which the signature says rather than a
/// runtime error.
/// Dropping a handle does not stop the workflow — it only stops watching.
///
/// ```no_run
/// # async fn f(workflow: dbos::WorkflowRef<u32, u32>) -> dbos::Result<()> {
/// let handle = workflow.start(1).await?;
/// println!("Started {}", handle.workflow_id());
/// let result = handle.result().await?;
/// # let _ = result;
/// # Ok(())
/// # }
/// ```
pub struct WorkflowHandle<R, E = crate::EngineOnly> {
    transport: Transport,
    workflow_id: String,
    provenance: Provenance,
    /// `fn() -> (R, E)`: the handle holds neither, it only names them — which keeps it `Send`,
    /// `Sync` and `Unpin` whatever the parameters are.
    types: PhantomData<fn() -> (R, E)>,
}

/// Where this handle's result will come from.
enum Provenance {
    /// The workflow runs in this process: the task's outcome is awaited directly.
    Local(JoinHandle<std::result::Result<EncodedOutput, Failure>>),
    /// The workflow runs elsewhere, or already finished: the database is the only witness.
    Polling {
        /// Whether the call that minted this handle had the row in front of it.
        ///
        /// `true` where this process inserted or read it, so a later absence is a deletion and
        /// waiting for the row is waiting for something that will never come back; `false` for an
        /// id taken on faith, which may name a workflow whose enqueue has not committed yet. It is
        /// passed to
        /// [`await_workflow_result`](crate::sysdb::SystemDatabase::await_workflow_result) as its
        /// `fail_if_missing`.
        fail_if_missing: bool,
    },
}

impl<R, E> WorkflowHandle<R, E> {
    /// A handle over the task this process spawned.
    pub(crate) fn local(
        db_conn: Arc<DbConnection>,
        workflow_id: String,
        task: JoinHandle<std::result::Result<EncodedOutput, Failure>>,
    ) -> Self {
        Self {
            transport: Transport::Database(db_conn),
            workflow_id,
            provenance: Provenance::Local(task),
            types: PhantomData,
        }
    }

    /// A handle over a workflow some other execution owns.
    ///
    /// **Takes a connection rather than an executor**, which is what lets a
    /// [`Client`](crate::Client) hand one back: watching a workflow is reading its row, and reading
    /// a row needs no process that could run it.
    ///
    /// `fail_if_missing` says whether this call saw the row: `true` when it inserted or read it,
    /// `false` for an id it was merely given. [`result`](Self::result) spells out what the two do
    /// differently when the row is not there.
    pub(crate) fn polling(
        db_conn: Arc<DbConnection>,
        workflow_id: String,
        fail_if_missing: bool,
    ) -> Self {
        Self {
            transport: Transport::Database(db_conn),
            workflow_id,
            provenance: Provenance::Polling { fail_if_missing },
            types: PhantomData,
        }
    }

    /// A client's handle over an id it was given or recorded, polling through its transport.
    pub(crate) fn retrieved(transport: Transport, workflow_id: String) -> Self {
        Self::polling_through(transport, workflow_id, false)
    }

    /// A client's handle polling through its transport, with [`polling`](Self::polling)'s
    /// `fail_if_missing`.
    pub(crate) fn polling_through(
        transport: Transport,
        workflow_id: String,
        fail_if_missing: bool,
    ) -> Self {
        Self {
            transport,
            workflow_id,
            provenance: Provenance::Polling { fail_if_missing },
            types: PhantomData,
        }
    }

    /// A handle over a workflow a client connected through Conductor reached.
    pub(crate) fn remote(remote: &Arc<Remote>, workflow_id: String) -> Self {
        Self::retrieved(Transport::Conductor(Arc::clone(remote)), workflow_id)
    }

    /// Whose handle this is: an application's, or a client's.
    fn owner(&self) -> Owner {
        match &self.transport {
            Transport::Database(db_conn) => db_conn.owner(),
            Transport::Conductor(_) => Owner::Client,
        }
    }

    /// The workflow's id.
    pub fn workflow_id(&self) -> &str {
        &self.workflow_id
    }

    /// The workflow's status, without its payloads.
    ///
    /// The same [`WorkflowStatus`] that [`list_workflows`](crate::DBOS::list_workflows) returns,
    /// except that `input`, `output` and `error` are always `None`. [`result`](Self::result)
    /// answers with what the workflow returned, and a listing naming the id reads all three.
    ///
    /// **Called from a workflow body this is a step**, recorded as `DBOS.getStatus`, so a replay
    /// returns the status the first run read. A [`Client`](crate::Client)'s handle records
    /// `DBOSClient.getStatus` instead. Anywhere else, inside a step included, it is a plain read.
    ///
    /// An id that names no workflow is [`Error::WorkflowNotFound`], and is on a replay too, even
    /// where the workflow exists by then. A handle from another *instance*, used in a workflow
    /// body, is [`Error::WrongInstance`], as it is for [`result`](Self::result).
    pub fn status(&self) -> PendingStep<'_, WorkflowStatus> {
        let workflow_id = self.workflow_id.clone();
        match &self.transport {
            Transport::Database(db_conn) if db_conn.owner() == Owner::Application => {
                PendingStep::placed(
                    step_names::GET_STATUS,
                    DbConnection::placed(db_conn, "read a workflow's status"),
                    |db_conn, placement| async move {
                        db_conn
                            .workflow_status(&workflow_id, placement.step_writer())
                            .await?
                            .ok_or(Error::WorkflowNotFound { workflow_id })
                    },
                )
            }
            // A client's handle, through either transport. Its connection may not be the calling
            // workflow's, so the step cannot commit with the read.
            transport => {
                let transport = transport.clone();
                client_step(
                    client_names::GET_STATUS,
                    Ok(()),
                    |()| async move {
                        transport
                            .workflow_status(&workflow_id)
                            .await?
                            .ok_or(Error::WorkflowNotFound { workflow_id })
                    },
                    AsValue,
                )
            }
        }
    }
}

impl<R, E> WorkflowHandle<R, E>
where
    R: DeserializeOwned,
    E: DurableError,
{
    /// Waits for the workflow to finish and returns what it returned.
    ///
    /// The same answer whoever asks: a local handle awaits the task, a polling handle reads the
    /// row another execution writes, and both decode the same recorded bytes — the output, or the
    /// workflow's own error with the fidelity the type parameter exists for. A portable error comes
    /// back as itself where this process wrote it and `E` is its type, and as [`Error::Portable`]
    /// otherwise, which is how another language's error arrives. A row in an encoding this process
    /// cannot read is [`Error::UnknownSerialization`], and an error that does not decode in an
    /// encoding it can read degrades to [`WorkflowFailed`](Error::WorkflowFailed) carrying the
    /// stored text.
    ///
    /// **Awaited from inside the workflow that started it, this is a durable step.** The parent
    /// records what the child returned, so a replayed parent continues from a value it already has
    /// rather than waiting again on a workflow that may since have been forked — and the wait costs
    /// one row read instead of a poll to completion. It is recorded as `DBOS.getResult`.
    ///
    /// **That the row survives its child is a property of the recording, not a guarantee against
    /// deletion.** The value lives in the *parent's* `operation_outputs`, so a replay that has
    /// reached this step reads it back whether or not the child's own row is still there. What that
    /// buys is real and it is worth knowing, but it is not a licence: deleting a workflow something
    /// live still replays through is collecting what is not garbage, and what the parent does then
    /// is undefined — this call happens to finish, and a
    /// [`join_workflows`](crate::join_workflows()) over the same child does not.
    ///
    /// **A handle from a [`Client`](crate::Client) awaited in a workflow body is a step of that
    /// workflow too**, recorded through the workflow's own connection as `DBOSClient.getResult`, so
    /// a replay returns the recorded outcome without waiting again. A handle from another
    /// *instance* is [`Error::WrongInstance`] instead — there the two counters both exist, and the
    /// caller meant one of them.
    ///
    /// **An id that names no row is waited on when nothing has seen that row, and refused when
    /// something has.** A handle minted by a call that had the row in front of it — a start, an
    /// enqueue, a join onto a workflow another execution owns — reports
    /// [`Error::WorkflowNotFound`], because a row that was there and is gone was deleted and will
    /// not come back. A handle over an id taken on faith —
    /// [`Client::retrieve_workflow`](crate::Client::retrieve_workflow), or a parent replaying a
    /// launch it recorded rather than a row it read — polls for the row to appear, because such an
    /// id may legitimately name a workflow whose enqueue has not committed yet.
    ///
    /// [`status`](Self::status) is the other half, and answers an unknown id the same way whatever
    /// the handle: it reports the absence, because a single read has nothing to wait for.
    ///
    /// That split is `fail_if_missing`, carried on the handle. What is left waiting is the case
    /// nothing can avoid: an id whose row this process has never seen, where "deleted" and "not
    /// yet" are the same observation.
    ///
    /// **A wait that could go on forever is bounded by dropping it, outside a workflow.**
    /// `tokio::time::timeout` around this future, or dropping the future outright, ends the poll —
    /// so the hazard [`await_workflow_result`](crate::sysdb::SystemDatabase::await_workflow_result)
    /// describes needs no timeout argument here. **Inside the workflow that started the child it is
    /// neither**, for the reason [`PendingStep`] gives every durable call: a `timeout` is a race
    /// nothing records, so a replay is free to decide it the other way and continue from a wait
    /// this execution abandoned. What is wrong there is the *unrecorded* decision and not the
    /// racing — bound the child where its bound belongs, with
    /// [`StartOptions::timeout`](crate::StartOptions::timeout) or the deadline it inherits, and
    /// race this wait with the macro built for the shape:
    /// [`select_workflow!`](macro@crate::select_workflow) against other waits, which checkpoints
    /// the winner and then awaits that handle alone on the run and on the replay both, or
    /// [`select_step!`](crate::select_step) against a call of another kind — a step, a sleep, an
    /// event — since this wait is a [`PendingStep`] and so may be one of its branches.
    ///
    /// **The id is claimed here, where the call is written, not where the wait is first polled.**
    /// So a `join!` over several handles' results is ordinary code — `join!` builds every branch
    /// before polling any, which is the order the ids were taken in and the order a replay takes
    /// them again — and the awaits are numbered by what the parent's body *says* rather than by
    /// which child answers first. A handle built in one workflow and awaited in another, or
    /// carried across a step-body boundary, is refused as [`Error::StepBuiltElsewhere`]: the id is
    /// a claim on one position in one execution, and nowhere else can honour it.
    pub fn result<'a>(self) -> PendingStep<'a, R, E>
    where
        R: 'a,
    {
        // Allocated here, before the check it gates: the position of this await in the parent has
        // to be the same on the replay as it was on the run. Only a NUL in the id is refused
        // first, which takes no id, and a replay refuses it the same way; the id can come from
        // the caller, and the await records it beside the child's outcome. A refusal is carried
        // into the future by `placed`, so `handle.result().await?` keeps its single `?`.
        let placement = refuse_nul_argument("result", "workflow_id", [self.workflow_id.as_str()])
            .and_then(|()| match &self.transport {
                Transport::Database(db_conn) => ChildResultPlacement::of(db_conn),
                Transport::Conductor(_) => Ok(ChildResultPlacement::for_client()),
            });
        let built = placement.map(|awaiting| {
            let placement = awaiting.placement().clone();
            (awaiting, placement)
        });
        let name = match self.owner() {
            Owner::Client => client_names::GET_RESULT,
            Owner::Application => step_names::GET_RESULT,
        };
        // The placement is handed back beside the `ChildResultPlacement` that carries it, and the
        // await wants the latter: it is what holds the id this call already claimed.
        PendingStep::placed(name, built, move |awaiting, _| self.settle(awaiting))
    }

    /// Waits for the workflow to finish as [`result`](Self::result) does, but suspends the calling
    /// workflow where that would wait in memory.
    ///
    /// The calling workflow's execution then ends with [`Error::WorkflowSuspended`], which the body
    /// should return, as from [`recv_suspend`](crate::recv_suspend). This workflow's finish makes
    /// the caller due, and its next execution replays up to this call, which then finds the
    /// outcome. Where this workflow has finished already, names no row, or is the calling workflow
    /// itself, it does not suspend, and waits as [`result`](Self::result) does.
    ///
    /// It records what [`result`](Self::result) records, `DBOS.getResult`, so a workflow may switch
    /// between the two from one execution to the next.
    ///
    /// Only a finish that wakes the workflows listed in its `result_waiter_ids` resumes the caller,
    /// as every finish this SDK writes does. A finish that does not leaves the caller suspended
    /// until it is resumed. So does a delete of this workflow, which wakes nobody: deleting a
    /// workflow something still awaits is undefined, as [`result`](Self::result) says.
    ///
    /// Suspend mode, a Transact Enterprise feature, must be on: [`Error::Config`] without it, on a
    /// replay too. Only for workflow bodies: [`Error::NotInWorkflow`] outside one, and
    /// [`Error::InsideStep`] inside a step. A [`Client`](crate::Client)'s handle cannot suspend:
    /// [`Error::InvalidArgument`].
    pub fn result_suspend<'a>(self) -> PendingSuspend<'a, R, E>
    where
        R: 'a,
    {
        let built = self.suspend_placement();
        PendingSuspend::from_step(PendingStep::placed(
            step_names::GET_RESULT,
            built,
            move |(executor, awaiting), _| self.settle_suspending(executor, awaiting),
        ))
    }

    /// Where [`result_suspend`](Self::result_suspend) stands, or its refusal.
    fn suspend_placement(&self) -> Result<((Arc<Executor>, ChildResultPlacement), StepPlacement)> {
        const OPERATION: &str = "result_suspend";
        let ctx = Ctx::require_workflow_body(OPERATION)?;
        // A handle's id can come from its caller, and the suspend writes it.
        refuse_nul_argument(OPERATION, "workflow_id", [self.workflow_id.as_str()])?;
        let db_conn = match &self.transport {
            Transport::Database(db_conn) if db_conn.owner() == Owner::Application => db_conn,
            _ => {
                return Err(Error::InvalidArgument {
                    operation: OPERATION.into(),
                    detail: "a Client's handle cannot suspend: await `result` instead".to_owned(),
                });
            }
        };
        let awaiting = ChildResultPlacement::of(db_conn)?;
        let placement = awaiting.placement().clone();
        Ok(((Arc::clone(ctx.executor()), awaiting), placement))
    }

    /// The await itself, once something polls it.
    ///
    /// Takes the [`ChildResultPlacement`] rather than building one, because the id it holds was
    /// claimed where the call was written. That is also what lets
    /// [`run_with`](crate::WorkflowRef::run_with) claim the await's id immediately behind the
    /// start's and hand it here once the child exists: where an await stands is decided by the
    /// ambient context and the connection, and the handle has no say in either.
    pub(crate) async fn settle(self, awaiting: ChildResultPlacement) -> Result<R, E> {
        if let Some(recorded) = self.recorded(&awaiting).await? {
            return recorded;
        }
        self.wait(awaiting).await
    }

    /// [`result_suspend`](Self::result_suspend)'s await, once something polls it: as
    /// [`settle`](Self::settle), but suspending the calling workflow where it would wait.
    async fn settle_suspending(
        self,
        executor: Arc<Executor>,
        awaiting: ChildResultPlacement,
    ) -> Result<R, E> {
        // Refused after the id is taken, so a workflow's steps keep their ids either way.
        let Some(backend) = executor.suspend_backend() else {
            return Err(suspend_mode_off("result_suspend"));
        };
        if let Some(recorded) = self.recorded(&awaiting).await? {
            return recorded;
        }
        let StepPlacement::Recorded { ctx, .. } = awaiting.placement() else {
            unreachable!("result_suspend is refused outside a workflow body")
        };
        let awaited = [self.workflow_id.as_str()];
        let wait = Wait::Result { awaited: &awaited };
        if let Some(suspended) = suspend(ctx, backend.as_ref(), wait).await? {
            return Err(suspended);
        }
        self.wait(awaiting).await
    }

    /// What this await recorded on an earlier execution, as the parent returned it then, if it
    /// recorded anything.
    async fn recorded(&self, awaiting: &ChildResultPlacement) -> Result<Option<Result<R, E>>, E> {
        let Some(recorded) = awaiting
            .check(&self.transport, &self.workflow_id)
            .await
            .map_err(Error::lift)?
        else {
            return Ok(None);
        };
        tracing::debug!(
            workflow_id = self.workflow_id,
            "the child's outcome was already recorded; the parent does not wait again"
        );
        Ok(Some(Self::interpret(
            recorded,
            self.transport.serializer(),
            awaiting.recorder_serializer(),
            &self.workflow_id,
        )))
    }

    /// The await where nothing was recorded: waits for the outcome, and records it.
    async fn wait(self, awaiting: ChildResultPlacement) -> Result<R, E> {
        let started_at = Timestamp::now();
        // Whether the outcome was read from the child's row rather than handed over by the task
        // that ran it here, which decides whether a failure to get it is the await's answer.
        let mut polled = matches!(self.provenance, Provenance::Polling { .. });
        let mut outcome = match self.provenance {
            Provenance::Local(task) => match task.await {
                Ok(outcome) => outcome,
                // Only shutdown aborts a workflow task, and it leaves the row `PENDING` on
                // purpose.
                Err(join) if join.is_cancelled() => Err(Failure::Control(Error::Interrupted {
                    workflow_id: self.workflow_id.clone(),
                })),
                // A panic the execution did not catch, such as one from a value the body held as
                // shutdown's abort dropped it. It recorded nothing, so the row is still `PENDING`,
                // and the panic is not this caller's: resumed inside a parent's body, it would end
                // the parent for good.
                Err(join) => {
                    tracing::error!(
                        workflow_id = self.workflow_id,
                        panic = panic_message(&*join.into_panic())
                            .unwrap_or("the panic carried no message"),
                        "the task running the workflow panicked outside its body"
                    );
                    Err(Failure::Control(Error::Interrupted {
                        workflow_id: self.workflow_id.clone(),
                    }))
                }
            },
            // Whether a missing row is "not yet" or "never again" is decided where the handle
            // was minted, because that is the only place that knows whether anything ever saw the
            // row.
            Provenance::Polling { fail_if_missing } => match &self.transport {
                Transport::Database(db_conn) => {
                    db_conn.adopt(&self.workflow_id, fail_if_missing).await
                }
                Transport::Conductor(remote) => {
                    remote
                        .await_result(&self.workflow_id, fail_if_missing)
                        .await
                }
            },
        };
        // A child's task hands back an answer that is not its outcome when it read its own row
        // and that read failed, as a cancelled or superseded child does, or when it could not
        // start, such as on an input tag this build cannot read. That answer is the task's, not
        // the await's, and nothing records it. So the await reads the child's row itself, as a
        // replay does, and what that read finds is the await's answer, recorded below. A signal
        // is left as it is: an interrupted task, or an outcome write that failed, leaves the
        // parent for recovery. The row was created by this process, so a missing one was deleted.
        //
        // A suspended child's task ended early too, and the child has no outcome yet: the read
        // waits for the one a later execution records.
        if !polled
            && matches!(
                &outcome,
                Err(Failure::Control(failure))
                    if failure.control().is_none()
                        || matches!(failure, Error::WorkflowSuspended { .. })
            )
            && let Transport::Database(db_conn) = &self.transport
        {
            tracing::debug!(
                workflow_id = self.workflow_id,
                "the child's task ended without its outcome; the parent reads the child's row"
            );
            outcome = db_conn.adopt(&self.workflow_id, true).await;
            polled = true;
        }

        // Recorded before it is decoded: the child's outcome goes into the parent's row as the
        // child's own row holds it, under the child's own tag, so the two copies cannot disagree
        // about what the child returned.
        let stand_in = awaiting
            .record(&self.workflow_id, &outcome, polled, started_at)
            .await
            .map_err(Error::lift)?;
        // What a replay will read back, rather than the error that could not be recorded: a parent
        // that handles it and carries on has to take the same branch on every execution.
        if let Some(stand_in) = stand_in {
            return Err(stand_in.decode(&self.workflow_id));
        }

        match outcome {
            Ok(output) => output.decode(),
            // The workflow's own failure, decoded back into the caller's error type — the same
            // fidelity the result gets. Execution and replay read the same bytes, so they return
            // the same error.
            Err(Failure::Recorded(recorded)) => Err(recorded.decode(&self.workflow_id)),
            // **A cancelled child is not a cancelled parent.** `WorkflowCancelled` means the
            // workflow *asking* is being cancelled — the step-replay check refusing to run it — so
            // reporting it here would read as the wrong workflow having been stopped. It gets an
            // error of its own instead, and is recorded like any other outcome: the child is over,
            // and the parent has learned so.
            Err(Failure::Control(Error::WorkflowCancelled { workflow_id }))
                // Only where there is a caller for the two to be confused with each other.
                if awaiting.placement().inside_a_workflow() =>
            {
                Err(Error::AwaitedWorkflowCancelled { workflow_id })
            }
            Err(Failure::Control(control)) => Err(control.lift()),
        }
    }

    /// Turns a recorded await back into what the parent returned the first time.
    ///
    /// Which workflow the row belongs to was settled by [`ChildResultPlacement::check`] before
    /// this sees it, so what is left here is the outcome alone.
    ///
    /// `recorder` is the calling workflow's serializer where a client's await was recorded through
    /// it: an error under a tag it names is one of the await's own failures, read with it.
    fn interpret(
        recorded: StepRecord,
        configured: &Serializer,
        recorder: Option<&Serializer>,
        workflow_id: &str,
    ) -> Result<R, E> {
        let tag = recorded.serialization.as_deref();
        match recorded.error {
            None => decode_tagged(recorded.output.as_deref(), tag, configured, "result"),
            Some(encoded) => {
                let own = recorder.and_then(|own| PayloadEncoding::of::<EngineOnly>(tag, own).ok());
                let encoding = match own {
                    Some(own) => own,
                    None => PayloadEncoding::of(tag, configured)?,
                };
                Err(EncodedError { encoded, encoding }.decode(workflow_id))
            }
        }
    }
}

/// Where the caller awaiting this handle stands, which decides two independent things: whether the
/// outcome is checkpointed, and how a cancelled *awaited* workflow is reported.
///
/// **A [`StepPlacement`] and the two writes that are an await's own**, which is the whole of what
/// it adds: [`of`](Self::of) names the operation once and [`placement`](Self::placement) hands the
/// inner value back, while [`check`](Self::check) and [`record`](Self::record) are the pair this
/// type exists for — [`check_child_result`](crate::sysdb::SystemDatabase::check_child_result) and
/// [`record_child_result`](crate::sysdb::SystemDatabase::record_child_result), whose vocabulary
/// this borrows. It is the *result* half of what a parent records about a child; the *launch* half
/// is [`record_child_workflow`](crate::sysdb::SystemDatabase::record_child_workflow), carried by
/// [`InitWorkflowCaller`](crate::sysdb::types::InitWorkflowCaller).
///
/// **A type of its own rather than a bare placement**, because
/// [`run_with`](crate::WorkflowRef::run_with) holds two placements at once — the start's and this
/// one, claimed an instant apart and differing only in the integer inside. Handing
/// [`settle`](WorkflowHandle::settle) the wrong one would compile, and would record the await
/// under the start's id; the replay would meet a recorded step under the wrong name and there is
/// nothing before then to notice it.
///
/// A workflow awaiting some other workflow it did not itself start is treated exactly as a parent
/// awaiting its child, deliberately: it is learning an outcome it should not have to learn twice
/// either. The name follows the layer below rather than that distinction — the awaited id is
/// stored in `child_workflow_id` whoever started it, which is the column's meaning for every SDK
/// sharing the database.
pub(crate) struct ChildResultPlacement {
    placement: StepPlacement,
    /// Whether the handle is a client's, whose await is a `DBOSClient.getResult` step.
    client: bool,
}

impl ChildResultPlacement {
    /// Where this await stands, allocating its step id if it is to be recorded.
    ///
    /// The placement rules — and the argument for each of them — are
    /// [`StepPlacement::of`](crate::checkpoint::StepPlacement::of)'s, shared with every other
    /// library step in the crate, and a client's handle is placed by the same rules through
    /// [`StepPlacement::here`]. What stays here is only what an *await* does with the answer.
    pub(crate) fn of(db_conn: &Arc<DbConnection>) -> std::result::Result<Self, Error> {
        let placement = StepPlacement::through(db_conn, "awaiting a workflow's result")?;
        Ok(Self {
            placement,
            client: db_conn.owner() == Owner::Client,
        })
    }

    /// Where a client's await stands: a step of the calling workflow where it is in a workflow
    /// body.
    fn for_client() -> Self {
        Self {
            placement: StepPlacement::here(),
            client: true,
        }
    }

    /// The calling workflow's connection, where a client's await is recorded through it.
    fn client_recorder(&self) -> Option<&DbConnection> {
        let recorder = self.placement.recorder().filter(|_| self.client)?;
        Some(recorder)
    }

    /// Where this await stands, for the [`PendingStep`] that has to ask again on every poll.
    pub(crate) fn placement(&self) -> &StepPlacement {
        &self.placement
    }

    async fn check(
        &self,
        transport: &Transport,
        awaited_workflow_id: &str,
    ) -> std::result::Result<Option<StepRecord>, Error> {
        if let Some(recorder) = self.client_recorder() {
            return self
                .placement
                .check(recorder, client_names::GET_RESULT)
                .await;
        }
        let Transport::Database(db_conn) = transport else {
            return Ok(None);
        };
        let Some(StepPosition {
            workflow_id,
            step_id,
        }) = self.placement.step_position()
        else {
            return Ok(None);
        };
        let Some(recorded) = db_conn
            .sysdb()
            .check_child_result(workflow_id, step_id)
            .await
            .map_err(Error::from_sysdb)?
        else {
            return Ok(None);
        };
        // The mirror of the launch's own check, and the second half of one rule.
        // `check_child_result` compares the step *name*, which leaves the question of whose outcome
        // this is. For a child it cannot differ — the handle's id was read out of the launch row
        // moments earlier — but a workflow may also await a handle it did not start, and there the
        // recorded row is the only thing that knows which workflow answered. Adopting some other
        // workflow's outcome as this one's is what this refuses, using the awaited id the
        // recorded row holds in `child_workflow_id`.
        if recorded.child_workflow_id.as_deref() != Some(awaited_workflow_id) {
            return Err(Error::SystemDatabase(crate::sysdb::Error::UnexpectedStep {
                workflow_id: workflow_id.to_owned(),
                step_id,
                expected: format!("an await of {awaited_workflow_id}"),
                recorded: match &recorded.child_workflow_id {
                    Some(other) => format!("an await of {other}"),
                    None => "an await of no workflow at all".to_owned(),
                },
            }));
        }
        Ok(Some(recorded))
    }

    /// The calling workflow's serializer, for a client's await recorded through it.
    fn recorder_serializer(&self) -> Option<&Serializer> {
        self.client_recorder().map(DbConnection::serializer)
    }

    /// Records the await's answer, and only that.
    ///
    /// A success, a failure and a cancellation are all things the child is finished doing and
    /// cannot take back, so the parent may safely be replayed straight past them. So is a failure
    /// to read the outcome that asking again would not change, such as a permanent database error,
    /// a deleted row, or a tag this build cannot read, when `polled` says the await read the
    /// child's row: that failure is the await's answer, as a step's would be. What an await leaves
    /// unrecorded is whatever a replay must not be pinned to:
    ///
    /// - **the parent being interrupted** — shutdown aborted the task, nothing is decided, and a
    ///   recovered parent must await again, since nothing was checkpointed;
    /// - **a transient system-database failure**, which a replay should meet afresh;
    /// - **a signal from a child that ran in this process**, other than its own outcome: the task
    ///   hands back what went wrong with running it here, such as a failed write of its outcome,
    ///   which is the child's trouble and not an answer about it. Any other failure the task hands
    ///   back is replaced by a read of the child's row before it gets here, and `polled` is then
    ///   set;
    /// - **the child being parked** at `MAX_RECOVERY_ATTEMPTS_EXCEEDED`, which is the one that
    ///   needs an argument, below.
    ///
    /// **A parked child still fails its parent** — the error leaves the await, and a parent does
    /// not wait it out. What is withheld is only the *checkpoint*: parking is the one non-terminal
    /// verdict a workflow can carry, so freezing it into the parent's replay would outlive its own
    /// truth. A parent resumed after its child was resumed re-asks the child's row and sees what
    /// the child actually did; a parent holding a recorded "parked" would replay that answer
    /// forever. It is the same argument as the interrupted-await bullet above, one step further
    /// out.
    ///
    /// Whether a parked child's verdict belongs in the parent's replay is an open question shared
    /// with the other SDKs on the same database, and the answer changes what a resumed parent
    /// sees. So is the error itself: a parked child surfaces as
    /// [`Error::MaxRecoveryAttemptsExceeded`], the same error a workflow gets for its own parking,
    /// whereas a cancelled child has an error of its own, [`Error::AwaitedWorkflowCancelled`].
    ///
    /// An error of this await's own is encoded by the connection that records it, the calling
    /// workflow's. One that encoding refuses is recorded as
    /// [`EncodedError::refused`] records it, and that stand-in is returned, for the await to hand
    /// back in the error's place. Otherwise `None`.
    async fn record(
        &self,
        child_workflow_id: &str,
        settled: &std::result::Result<EncodedOutput, Failure>,
        polled: bool,
        started_at: Timestamp,
    ) -> std::result::Result<Option<EncodedError>, Error> {
        let (
            Some(StepWriter {
                workflow_id,
                step_id,
                owner_xid,
            }),
            Some(recorder),
        ) = (self.placement.step_writer(), self.placement.recorder())
        else {
            return Ok(None);
        };
        let failed;
        let mut stand_in = None;
        // Under the child's own tag, whatever this executor would write: the bytes are the child's,
        // and the tag is what says how to read them.
        let (outcome, encoding) = match settled {
            Ok(output) => (Outcome::Output(output.encoded.as_deref()), &output.encoding),
            Err(Failure::Recorded(recorded)) => {
                (Outcome::Error(&recorded.encoded), &recorded.encoding)
            }
            // Cancellation is the one control-shaped signal that *is* a decided outcome, and it is
            // rewritten on the way in for the same reason it is rewritten on the way out: the row
            // has to say the awaited workflow was cancelled, not this one.
            Err(Failure::Control(Error::WorkflowCancelled { workflow_id })) => {
                (failed, stand_in) = encode_failure(
                    &Error::AwaitedWorkflowCancelled {
                        workflow_id: workflow_id.clone(),
                    },
                    recorder.serializer(),
                );
                (Outcome::Error(&failed.encoded), &failed.encoding)
            }
            Err(Failure::Control(failure))
                if polled
                    && failure.control().is_none()
                    && !matches!(failure, Error::MaxRecoveryAttemptsExceeded { .. }) =>
            {
                (failed, stand_in) = encode_failure(failure, recorder.serializer());
                (Outcome::Error(&failed.encoded), &failed.encoding)
            }
            Err(Failure::Control(_)) => return Ok(None),
        };
        let timing = Some(StepTiming {
            started_at,
            completed_at: Timestamp::now(),
        });
        if self.client {
            recorder
                .sysdb()
                .record_step(
                    workflow_id,
                    step_id,
                    client_names::GET_RESULT,
                    outcome,
                    Some(encoding.name()),
                    timing,
                    owner_xid,
                )
                .await
                .map_err(Error::from_sysdb)?;
            return Ok(stand_in);
        }
        recorder
            .sysdb()
            .record_child_result(
                workflow_id,
                step_id,
                child_workflow_id,
                outcome,
                Some(encoding.name()),
                timing,
                owner_xid,
            )
            .await
            .map_err(Error::from_sysdb)?;
        Ok(stand_in)
    }
}

/// `error`, an await's own, as its row records it in the configured encoding, and the record
/// again when it is a stand-in for an error the encoding refused.
fn encode_failure(
    error: &Error<EngineOnly>,
    configured: &Serializer,
) -> (EncodedError, Option<EncodedError>) {
    let encoding = configured.encoding();
    match encode_error::<EngineOnly, EngineOnly>(error, &encoding) {
        Ok(encoded) => (EncodedError { encoded, encoding }, None),
        Err(refused) => {
            let recorded = EncodedError::refused(error, refused, encoding, "error");
            (recorded.clone(), Some(recorded))
        }
    }
}

impl<R, E> std::fmt::Debug for WorkflowHandle<R, E> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WorkflowHandle")
            .field("workflow_id", &self.workflow_id)
            .field(
                "provenance",
                match &self.provenance {
                    Provenance::Local(_) => &"local",
                    Provenance::Polling { .. } => &"polling",
                },
            )
            .finish_non_exhaustive()
    }
}
