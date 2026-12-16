//! The DBOS system database.
//!
//! This layer owns the schema, its migrations, and every query against it. It is
//! deliberately free of any dependency on the execution engine — no registry, no
//! contexts, no workflow types — so that it compiles on its own with
//! `--no-default-features`. CI enforces that, and it is what keeps a second backend
//! (SQLite) a second implementation rather than a rewrite.

/// The system schema used when configuration does not name one.
///
/// Every DBOS SDK defaults to `dbos`, so a database migrated by one is found by the others
/// without being told where to look. The name is configurable because some deployments
/// keep DBOS's tables somewhere else, but changing it is a deployment-wide decision: every
/// application sharing the database has to agree.
pub const DEFAULT_SCHEMA: &str = "dbos";

/// The queue a workflow is resumed onto when the caller names none.
///
/// A cross-SDK constant: a resumed workflow must land on a queue that another SDK's dequeuer on the
/// same database also polls.
pub const INTERNAL_QUEUE: &str = "_dbos_internal_queue";

/// The topic a message with no topic is filed under.
///
/// A sentinel rather than `NULL`, because a receiver selects on `topic = $1` and nothing equals
/// `NULL`. Every SDK on the database writes this exact string, so a message sent by one is found
/// by another — it is a cross-SDK constant, not an encoding this layer is free to change.
pub const NULL_TOPIC: &str = "__null__topic__";

/// The serialization tag of portable JSON, the encoding every DBOS SDK reads and writes.
///
/// A cross-SDK constant like [`NULL_TOPIC`]: every SDK on the database writes and recognises this
/// exact string, so it is defined once, here, for every row tagged with it — the serializer's
/// portable payloads, a durable sleep's wake time, and the stream-closed marker [`STREAM_CLOSED`].
/// It lives in this layer rather than with the serializer because this layer writes it itself, and
/// does not depend on the serializer.
pub const PORTABLE_JSON: &str = "portable_json";

/// The value written to a stream to mark it closed, as stored: the string
/// `__DBOS_STREAM_CLOSED__` encoded as portable JSON, quotes included.
///
/// A sentinel entry rather than a column, so closing is an ordinary append and a reader learns
/// of it in the same pass that reads the values. Always labelled [`PORTABLE_JSON`], whatever the
/// workflow's serializer, so a reader recognises it without knowing which serializer wrote the
/// stream. **A close is this value under that label**, never the value alone: a user value
/// encoded by another JSON-based serializer can be the same text.
pub const STREAM_CLOSED: &str = "\"__DBOS_STREAM_CLOSED__\"";

/// Whether a stored stream entry is a close: [`STREAM_CLOSED`] under [`PORTABLE_JSON`], and never
/// the value alone.
///
/// The one test for a close. A reader ends on it; a write derives its step name from it; and a
/// rewind deletes the closes past its cut by the same pair, so a reader stops exactly where a
/// rewind would reopen the stream.
pub fn is_stream_closed(value: &str, serialization: Option<&str>) -> bool {
    value == STREAM_CLOSED && serialization == Some(PORTABLE_JSON)
}

/// Partitions a single partitioned sweep will look at.
///
/// A bound on the work one transaction does, not on what is eventually dequeued: partitions past
/// the cap are picked up by the next poll, because the `PENDING` gate keeps a partition ineligible
/// only while its head is running.
pub const PARTITIONED_DEQUEUE_SWEEP_CAP: u32 = 8192;

/// Partitions a partitioned sweep claims per transaction.
///
/// Bounds how many partition locks a sweep holds at once, and for how long: each batch is its own
/// short transaction, so a peer's sweep meets at most this many held partitions, and only while
/// this one claims them.
pub const PARTITIONED_DEQUEUE_BATCH_SIZE: std::num::NonZeroUsize =
    std::num::NonZeroUsize::new(64).unwrap();

pub mod error;
pub(crate) mod lock_keys;
mod masked_url;
pub mod migrations;
pub(crate) mod notify;
pub mod postgres;
pub mod retry;
pub mod types;

use async_trait::async_trait;

// Re-exported: `sysdb::Error` is how the rest of the crate and its callers name it, and moving
// the definition to a file should not move the path.
pub use error::{BackendError, BackendErrorKind, Error};
pub(crate) use masked_url::masked_url;

use std::time::Duration;

use types::step_names;
use types::{
    AppScope, ApplicationRowCounts, AttributeUpdate, AwaitedOutcome, AwaitedStream, DatabaseTime,
    Debounce, DebounceRequest, Dequeued, EncodedValue, EventRecord, Fork, ForkOptions, ForkPoint,
    GetEventCaller, InitWorkflowCaller, InitWorkflowParent, Message, NewQueue, NewSchedule,
    NewWorkflow, NotificationRecord, OnExistingQueue, Outcome, OutcomeWrite, QueueRecord,
    QueueUpdate, RenameBatching, RenameFrom, Rewind, RewindOptions, ScheduleFilter, ScheduleRecord,
    ScheduleStatus, ScheduleUpdate, StepCaller, StepRecord, StepTiming, StreamRead, StreamRecord,
    Timestamp, UpdatedQueue, UpsertedQueue, VersionInfo, WakeTime, WorkflowDelay, WorkflowFilter,
    WorkflowIdReusePolicy, WorkflowInitResult, WorkflowOwner, WorkflowStatus, WrittenBy,
};

/// Everything the engine needs from the system database.
///
/// **No method mentions a driver type.** No pool, no row, no `sqlx::Postgres` — each
/// implementation owns its connections privately. That is what keeps a second backend a second
/// implementation rather than a rewrite, and what would let a host language call this across an
/// FFI boundary.
///
/// Payloads cross as already-encoded strings; see [`types`].
///
/// The methods that must be atomic with the step recording them take their caller — a workflow id
/// and step id — and own the transaction internally, rather than taking a caller's connection.
/// That keeps driver types out of the signatures, makes atomicity the method's job rather than
/// something each call site must remember, and leaves the trait object backend-neutral: a caller
/// passes two strings and an integer, never a connection.
///
/// **The methods that record a result of their own** — the management calls: listings, cancels,
/// forks, rewinds, schedule changes, a debounce — take a [`StepCaller`], whose
/// [`StepCodec`](types::StepCodec) encodes that result, so this layer chooses no encoding even for
/// its own values; the rest take `caller: Option<(&str, i32)>`.
/// The durable primitives that record their failures take one too: an event write, a receive and
/// a stream write. [`get_event`](SystemDatabase::get_event) takes a [`GetEventCaller`] instead —
/// the same thing plus the step its deadline is recorded under — because there the caller is
/// optional and a wrapped `Option` is what reads. It is named for its one method rather than for
/// blocking in general: `recv` blocks too, and takes a [`StepCaller`] and its deadline's step
/// beside it, because its caller is required.
#[async_trait]
pub trait SystemDatabase: Send + Sync {
    /// Records a workflow, or finds the row already under that id.
    ///
    /// The same id submitted twice is one workflow, which is what makes a retried enqueue safe.
    /// **A row already there is left as it is**, and reported: its status, its deadline and how
    /// its payloads are encoded. A different function under the same id is an error (name, class
    /// and config must match); a differing queue is only a warning, since requeueing elsewhere is
    /// legitimate. A [debounced](types::NewWorkflow::is_debounced) row is never joined: one already
    /// under its id is [`Error::ConflictingWorkflow`].
    ///
    /// **Two tokens.** Each call presents a creator token, the workflow's
    /// [`creator_xid`](types::NewWorkflow::creator_xid) or one generated once, before any retry
    /// the implementation makes, and a new row records it as `creator_xid`. The caller should run the
    /// workflow only if the row holds its token, which is what
    /// [`should_execute`](types::WorkflowInitResult::should_execute) reports: a retry after a lost
    /// commit acknowledgement still recognises its own insert, and any other caller joins. A row
    /// inserted `PENDING` is also owned by its creator from the start (`owner_xid`, the token the
    /// running execution presents on every write); a queued or delayed one is owned by nobody
    /// until a dequeue claims it.
    ///
    /// **A [`Caller`](InitWorkflowParent::Caller) parent makes the child's row and the parent's
    /// record of it one write.** A start from
    /// inside a workflow is a step of that workflow, and as two statements the pair has a gap: a
    /// crash between them — or a dropped future, since a start is a future and any combinator that
    /// races one may drop it — leaves a child workflow that exists, carries a
    /// `parent_workflow_id`, and has nothing in the parent pointing at it.
    ///
    /// A replaying parent survives that, and it is worth being exact about why: the child's id is
    /// derived from the parent's and this step's, so the replay re-derives it, finds the row owned,
    /// and joins the child it already made rather than starting a second one. What does *not*
    /// survive is the pair coming apart in the other direction. If the record fails permanently
    /// where the row succeeded, the caller is told its start failed while the child exists and is
    /// `PENDING` — a workflow that will run, reported as one that never began. And a parent that
    /// never replays, because it finished or because the losing branch of a race dropped the start,
    /// leaves that child unreferenced by anything but its own parent column.
    ///
    /// Passing the caller closes both: the two rows commit together or neither does. `None` is a
    /// root start, which has no parent to record against. An [`Id`](InitWorkflowParent::Id)
    /// parent is only stored on the child's row: its step is recorded on another connection, so
    /// nothing of the parent's is checked or written here.
    ///
    /// **A failed start is recorded at the caller's step too**, in a write of its own after the
    /// failed transaction rolls back, and returned: a replay reads it back rather than trying the
    /// start again, which another workflow's row may since let through. Which failures, and the
    /// refusal a caller that joins a key's holder keeps unrecorded, are [`InitWorkflowCaller`]'s
    /// to say. A failure to record it comes back instead, as does a failure the caller does not
    /// record. Of those, a failure of the caller's checkpoint — the record, or the transaction
    /// around the start failing outside the start's own work — comes back as
    /// [`Error::Unrecorded`] when it would otherwise read as the start's answer.
    ///
    /// This is the shape [`fork_workflows`](Self::fork_workflows) and the management calls already
    /// use — the checkpoint committing with the operation it records — reaching the one operation
    /// that creates a workflow.
    ///
    /// `reuse_policy` says what the insert does when the id already names another caller's
    /// workflow: join it, or refuse with [`Error::WorkflowIdInUse`] before writing anything. A
    /// retry that finds this call's own row after a lost commit acknowledgement is not a reuse.
    async fn init_workflow(
        &self,
        workflow: &NewWorkflow,
        parent: Option<InitWorkflowParent<'_>>,
        reuse_policy: WorkflowIdReusePolicy,
    ) -> Result<WorkflowInitResult, Error>;

    /// Inserts a batch of `ENQUEUED` workflows in one transaction, skipping every id that already
    /// exists, and returns the ids it inserted, in the order given.
    ///
    /// Each workflow must have a queue, and no delay, deduplication id or debounce: anything else
    /// is [`Error::InvalidInput`], and nothing of the batch is written. A workflow with a
    /// partition key gets a `created_at` after every row of its queue and key whose range this
    /// handle reserved earlier, and after the `ENQUEUED` and `PENDING` ones it found in the
    /// database on its first batch of that key. Concurrent batches are ordered by when they
    /// reserve, not by when they were called.
    ///
    /// Not retried: a failed call, a lost connection included, returns its error, and the caller
    /// retries. A retry after a commit whose acknowledgement was lost finds its rows there and
    /// returns no ids for them.
    async fn enqueue_workflows(&self, workflows: &[NewWorkflow<'_>]) -> Result<Vec<String>, Error>;

    /// The database's clock as of this call, paired with the moment the answer arrived: what a
    /// wait for a deadline the database set is measured from.
    async fn database_time(&self) -> Result<DatabaseTime, Error>;

    /// Reads one workflow without its payloads, or `None` if there is no such id: the status's
    /// `input`, `output` and `error` are `None` whatever the row holds.
    ///
    /// `caller` names the workflow step this runs as, when a workflow is doing it. Given one, the
    /// read and its step checkpoint **commit together**, and a replay returns the status the first
    /// run saw, or the `None`, rather than reading again.
    async fn get_workflow_status(
        &self,
        workflow_id: &str,
        caller: Option<StepCaller<'_>>,
    ) -> Result<Option<WorkflowStatus>, Error>;

    /// Reads the workflows matching a filter, oldest first unless told otherwise.
    ///
    /// This is one query with every filter folded into its `WHERE` clause, not a scan the caller
    /// narrows. `WorkflowFilter::default()` therefore returns the whole table, and callers that
    /// mean to page should say so with [`WorkflowFilter::limit`].
    ///
    /// `caller` names the workflow step this runs as, when a workflow is doing it. Given one, the
    /// read and its step checkpoint **commit together**, so what a replay reads back is exactly
    /// the snapshot the first execution saw — see [`fork_workflows`](Self::fork_workflows).
    async fn list_workflows(
        &self,
        filter: &WorkflowFilter<'_>,
        caller: Option<StepCaller<'_>>,
    ) -> Result<Vec<WorkflowStatus>, Error>;

    /// Every workflow descended from this one, at any depth.
    ///
    /// Excludes the workflow itself. Walks level by level rather than recursing in SQL.
    async fn get_workflow_children(&self, workflow_id: &str) -> Result<Vec<String>, Error>;

    /// Records a terminal outcome, but only while the workflow is still running.
    ///
    /// The status gate is the point. Two executors can believe they own the same workflow — one
    /// recovering after the other was presumed dead — and whichever finishes second must not
    /// overwrite the first's result. Returning which happened lets the loser adopt the recorded
    /// outcome instead of reporting its own.
    ///
    /// The terminal status comes from the [`Outcome`] rather than being passed separately, so a
    /// success carrying an error is unrepresentable. The two are never independent — see
    /// [`Outcome`].
    ///
    /// **Losing here is a value; losing in [`record_step`](Self::record_step) is an error.** The
    /// two look parallel and deliberately are not. A workflow whose outcome was recorded by someone
    /// else, or that has been handed to another execution, has simply been superseded, and the
    /// right move is to adopt what is stored — routine enough to be a return value. A step
    /// recorded twice is this execution's own nondeterminism, and is raised.
    ///
    /// `owner_xid` is the token of the execution recording it, which must still own the workflow:
    /// one that has been handed off gets `AlreadyFinished` too, and adopts the new owner's outcome.
    /// The write clears the owner.
    ///
    /// A recorded outcome wakes the workflows `SUSPENDED` awaiting this one's result, in the same
    /// transaction.
    ///
    /// **The workflow's last checkpoint**, so a failure of it is never the caller's answer: one
    /// that would otherwise read as an answer comes back as [`Error::Unrecorded`], a signal, since
    /// nothing recorded it.
    async fn record_workflow_outcome(
        &self,
        workflow_id: &str,
        outcome: Outcome<'_>,
        owner_xid: &str,
    ) -> Result<OutcomeWrite, Error>;

    /// Waits for a workflow to finish and reports how it did.
    ///
    /// The read counterpart of [`record_workflow_outcome`](Self::record_workflow_outcome): what one
    /// run records, this is how everyone else finds out. A workflow handle's result is this call,
    /// and so is the adopt half of park-and-adopt — a run that loses the status-gated outcome write
    /// reads back the outcome that won.
    ///
    /// **It polls.** There is no wakeup for workflow completion: no channel carries it and no
    /// trigger publishes it, so the only way to learn that a status has changed is to look.
    /// `poll_interval` is how often, and the caller supplies it because the engine's configuration
    /// owns that number.
    ///
    /// **No timeout.** A wait ends when the workflow does, and a caller that wants to stop sooner
    /// drops the future.
    ///
    /// `SUSPENDED` keeps the wait open as `PENDING`, `ENQUEUED` and `DELAYED` do.
    ///
    /// **A missing row means "not inserted yet", and `fail_if_missing` is how a caller says
    /// otherwise.** This waits for a workflow to *finish*, and by default a row that is not there
    /// is one that has not appeared yet — a caller holding an id from outside this process, waiting
    /// on whoever owns it to enqueue it, is the case that default serves. A caller that knows the
    /// row must already exist passes `true` and gets [`Error::NonExistentWorkflow`] instead of
    /// polling for a row that will never reappear: the row is known to exist, so a missing row
    /// means it was deleted.
    ///
    /// **The engine passes `true` wherever the caller has had the row in front of it**, whatever
    /// internal route it arrived by. That covers the park sites — the adopt path in `workflow.rs`,
    /// the deadline cancellation beside it, and the cancellation poller in `step.rs` — and every
    /// handle minted by a call that wrote or read the row: a start, an enqueue, a join onto a
    /// workflow another execution already owns. What still waits is what cannot do better: an id
    /// this process has only been handed
    /// ([`Client::retrieve_workflow`](crate::Client::retrieve_workflow)) or holds only a launch
    /// record for (a parent replaying a child it started), where "deleted" and "not yet" are the
    /// same observation.
    ///
    /// **Those remaining waits can hang.** A workflow deleted while one of them awaits it hangs
    /// that waiter, because the wait cannot tell "not yet" from "never again", and deleting is an
    /// ordinary operation, reachable from Console and Conductor. The bound is the caller's: wrap
    /// the future in `tokio::time::timeout` or drop it, and the poll stops — the same escape the
    /// *no timeout* note above describes. That is why this method takes no timeout of its own.
    /// Whether such a wait should be bounded by default is an open question shared with the other
    /// SDKs on the same database.
    ///
    /// Cancellation and dead-lettering are reported as values rather than errors; see
    /// [`AwaitedOutcome`] for why that is not merely convenient.
    ///
    /// **Each poll takes a connection for the length of a query**, so this waits under the polling
    /// concurrency cap — half the pool by default, configured by
    /// [`Settings::polling_concurrency`](postgres::Settings::polling_concurrency). A hundred
    /// uncapped waiters are a hundred queries per interval, which empties the pool and starves the
    /// control plane — leaving those waiters blocked on writes that can no longer happen.
    ///
    /// The permit covers the query and not the wait: it is taken inside the retried region and
    /// released before the interval sleep, so a waiter parked between polls holds nothing. A cap on
    /// concurrent *waiters* rather than concurrent queries would deadlock at the first pool's worth
    /// of them.
    async fn await_workflow_result(
        &self,
        workflow_id: &str,
        poll_interval: Duration,
        fail_if_missing: bool,
    ) -> Result<AwaitedOutcome, Error>;

    /// Waits until one of these workflows is [terminal](types::WorkflowState::is_terminal), and
    /// reports which.
    ///
    /// Terminal is the *status*: `SUCCESS`, `ERROR`, `CANCELLED` or
    /// `MAX_RECOVERY_ATTEMPTS_EXCEEDED`, not a status this build does not know, which may still be
    /// running. So a cancelled or dead-lettered workflow counts and can be the one reported, which
    /// is deliberate: the caller asked which race finished first, not which succeeded, and it has
    /// [`await_workflow_result`](Self::await_workflow_result) to ask the second question with.
    /// Reporting only successes would leave a caller waiting out its whole fan-out because one
    /// member was cancelled.
    ///
    /// **An id naming no row is waited for, never refused.** There is no `fail_if_missing` here: a
    /// set of ids is settled by whichever member appears first, and an id whose enqueue has not
    /// committed yet is indistinguishable from one that will never exist. A caller who needs the
    /// stricter reading holds one id and uses
    /// [`await_workflow_result`](Self::await_workflow_result).
    ///
    /// **Duplicate ids are fine, and nothing above requires otherwise either.** `ANY` de-duplicates
    /// on its own and `LIMIT 1` answers with an id, which names one workflow however many entries
    /// pointed at it — so a repeat is invisible here and stays invisible all the way out to
    /// [`select_workflow`](crate::DBOS::select_workflow), whose answer is that same id. Rejecting a
    /// repeat would only be needed by a surface that returned a *handle* and keyed a map by id to
    /// find it.
    ///
    /// Empty input is [`Error::InvalidInput`], not a wait that never ends — a caller's value the
    /// layer will not act on, rather than a stored one it could not read. A query over an empty
    /// array matches nothing forever, which is the worst possible reading of "wait for one of
    /// nothing".
    ///
    /// **Two members that settle in the same interval are a tie this cannot break**, and the
    /// winner between them is arbitrary. There is no `ORDER BY`: the poll asks for one settled row
    /// and takes whichever the plan yields first, which can vary with statistics and physical row
    /// order.
    ///
    /// It is also the honest answer, because **the poll interval is the resolution at which this
    /// call can observe finishing at all**. Two candidate orderings look like improvements and are
    /// not:
    ///
    /// - `ORDER BY completed_at` would report an order this call cannot observe. Every terminal
    ///   transition stamps it, dead-letter included, but which of two members settled first within
    ///   one interval is below the resolution described above, and sorting by the stamp would
    ///   present that as a guarantee.
    /// - `ORDER BY workflow_uuid` would be stable and meaningless: it turns *which finished first*
    ///   into *which sorts first* whenever more than one is ready, biasing every tie toward
    ///   `task-0` in a fan-out named that way. Stable nondeterminism reads as a guarantee and is
    ///   not one, which is worse than visible arbitrariness.
    ///
    /// **What makes the arbitrariness harmless is the checkpoint above this layer**, not anything
    /// here. [`select_workflow`](crate::DBOS::select_workflow) records the winner, so a replay
    /// reads it back rather than racing again and cannot take a different branch. A caller outside
    /// a workflow has nothing recorded and may well see a different winner from a second call over
    /// the same settled set — which is right, because it asked a question about *now*.
    ///
    /// **One row, not one per id**, and it polls under the same concurrency cap
    /// [`await_workflow_result`](Self::await_workflow_result) waits under and for the same reason
    /// — a fan-out waiting on N workflows through N separate result waits is N queries per
    /// interval, where this is one whatever N is. That is the efficiency the call exists for as
    /// much as the semantics.
    async fn await_first_workflow_id(
        &self,
        workflow_ids: &[&str],
        poll_interval: Duration,
    ) -> Result<String, Error>;

    /// Waits until every one of these workflows is terminal.
    ///
    /// The all-form of [`await_first_workflow_id`](Self::await_first_workflow_id), with the same
    /// definition of terminal and the same treatment of an id that names no row — so this waits out
    /// a mistyped id rather than reporting it.
    ///
    /// **Each pass asks only about the ids still outstanding**, which is what keeps a long fan-out
    /// from re-reading the whole set every interval once most of it has finished.
    ///
    /// **Duplicates are harmless**, as they are in the first-form: settling is a property of an id
    /// rather than a choice between ids, so a repeated id is simply satisfied twice. Nothing above
    /// removes them either — [`join_workflows`](crate::DBOS::join_workflows) passes the caller's
    /// slice through as it was given — so an implementation must expect them.
    ///
    /// **Nothing above checkpoints this wait**, where
    /// [`await_first_workflow_id`](Self::await_first_workflow_id) is recorded when a workflow makes
    /// it: an all-wait decides nothing, so a replay simply asks again and is answered by a set that
    /// has already settled. The free [`join_workflows`](crate::join_workflows()) sets out why it
    /// is not recorded.
    ///
    /// Narrowing the array it sends is then an implementation's own business rather than a
    /// contract: the Postgres one holds its outstanding ids in a `HashSet`, so a repeat collapses
    /// on the way in and each pass removes what it watched settle without scanning what it did
    /// not.
    ///
    /// Empty input returns at once. Nothing to wait for is a satisfied wait — where an empty
    /// *first*-wait has no answer to give and is refused.
    async fn await_workflow_ids(
        &self,
        workflow_ids: &[&str],
        poll_interval: Duration,
    ) -> Result<(), Error>;

    /// Moves a delayed workflow's release time.
    ///
    /// Only touches a `DELAYED` row. A workflow that has already been released is running or
    /// queued, and pushing its delay out would not recall it.
    ///
    /// `caller` names the workflow step this runs as, when a workflow is doing it. Given one, the
    /// write and its step checkpoint **commit together** — see
    /// [`fork_workflows`](Self::fork_workflows), which explains what that buys and why this whole
    /// surface takes it.
    ///
    /// A [`WorkflowDelay::For`] is resolved by the write against the database clock, which the
    /// release compares with. Two limits apply, at two stages:
    ///
    /// - **The duration must fit in an `i64` of milliseconds**, or it is [`Error::InvalidInput`]
    ///   and the row is not touched. This reads no clock. Given a `caller`, the refusal is decided
    ///   inside the step and recorded as its outcome like any other failure.
    /// - **A duration that fits but carries `now` past the largest instant saturates there**: the
    ///   row is written with a release that never comes, rather than refused.
    async fn set_workflow_delay(
        &self,
        workflow_id: &str,
        delay: WorkflowDelay,
        caller: Option<StepCaller<'_>>,
    ) -> Result<(), Error>;

    /// Replaces each workflow's attributes, clears them, or merges keys into them and deletes keys
    /// from them; see [`AttributeUpdate`]. An id listed twice counts once.
    ///
    /// A merge is one statement, so concurrent merges of different keys never lose each other's.
    ///
    /// **All or nothing.** Ids no workflow has are [`Error::NonExistentWorkflow`], for either form,
    /// naming every one of them in the order listed, and no workflow is changed. A workflow that
    /// exists is updated whatever its attributes were.
    ///
    /// `caller` names the workflow step this runs as, when a workflow is doing it. Given one, the
    /// write and its step checkpoint **commit together** — see
    /// [`fork_workflows`](Self::fork_workflows), which explains what that buys and why this whole
    /// surface takes it.
    async fn update_workflow_attributes(
        &self,
        workflow_ids: &[&str],
        update: AttributeUpdate<'_>,
        caller: Option<StepCaller<'_>>,
    ) -> Result<(), Error>;

    /// Returns this executor's abandoned workflows to a queue, so any peer may run them.
    ///
    /// **Recovery's whole write.** A `PENDING` row whose executor is gone goes back to `ENQUEUED`
    /// and is dispatched by whichever executor next polls its queue, rather than being executed by
    /// the process that found it. That is what makes a recovery sweep idempotent, lets a fleet
    /// share one backlog, and turns "how many at once" into a question the queue answers.
    ///
    /// A workflow already on a queue goes back to **its own** queue; only one that was never
    /// queued lands on `recovery_queue`, which callers set to [`INTERNAL_QUEUE`].
    ///
    /// **`executor_ids` is what makes a repeat harmless.** Once any live executor dequeues one of
    /// these rows, the claim stamps its own executor id, so a second sweep naming the dead
    /// executor matches nothing rather than tearing a running workflow off its runner.
    ///
    /// **Scoped by application always, and by application version when one is given.** By
    /// application because `executor_id` defaults to `"local"`, so two applications running on one
    /// machine present the same executor to this query; unscoped, each would re-enqueue the
    /// other's workflows and go on to run functions it has never heard of. Migration 7's
    /// `owner_xid` does not help, because a recovery sweep is looking for workflows whose owner is
    /// *gone*. By version when `application_version` is `Some`, so that recovery at launch leaves
    /// another version's workflows to the executors running it; `None` matches every version. A
    /// re-enqueued row keeps its own version, which is what the dequeue matches.
    ///
    /// Returns the ids that actually moved. An empty `executor_ids` moves nothing.
    async fn reenqueue_for_recovery(
        &self,
        executor_ids: &[&str],
        application_version: Option<&str>,
        recovery_queue: &str,
    ) -> Result<Vec<String>, Error>;

    /// Parks workflows that have been dispatched too often, as `MAX_RECOVERY_ATTEMPTS_EXCEEDED`,
    /// returning the ids that moved.
    ///
    /// Only rows still `PENDING` with at least `min_recovery_attempts` recorded move: the caller
    /// read that count from the row it claimed, so a row a resume reset, or another execution
    /// settled, since then is left alone. Clears what leaving a queue clears, and `owner_xid`, so
    /// no execution still holds it. Wakes the workflows `SUSPENDED` awaiting the results of those
    /// that moved, in the same transaction.
    async fn dead_letter_workflows(
        &self,
        workflow_ids: &[&str],
        min_recovery_attempts: i64,
    ) -> Result<Vec<String>, Error>;

    /// Releases delayed workflows whose time has come, returning how many moved.
    ///
    /// **Clears the deduplication id of debounced workflows in the same statement.** That id is a
    /// debounce key held only while the workflow is `DELAYED`; once released the workflow is
    /// committed to running, and a later debounce with the same key must start a fresh workflow
    /// rather than bounce this one.
    async fn transition_delayed_workflows(&self) -> Result<u64, Error>;

    /// Cancels up to `limit` active workflows whose deadline has passed, oldest deadline first,
    /// returning the ids it cancelled.
    ///
    /// The workflow-timeout sweep, one of the background jobs, which one executor of each
    /// application version runs for all of them. It matches on each
    /// row's own deadline, whoever owns the row and whichever active status it is in, so a
    /// workflow nobody is running still times out: an `ENQUEUED` or `DELAYED` one no worker has
    /// claimed, a `SUSPENDED` one another executor suspended, or a `PENDING` one whose executor
    /// died. Scoped to this application's rows and unclaimed ones, like the other sweeps.
    ///
    /// - **Writes what a cancel writes**, so no execution still holds the row, and wakes what a
    ///   cancel wakes.
    /// - **Children are not cascaded.** A child that inherited its parent's deadline holds the same
    ///   instant and is swept with it; one with its own budget or none is left alone.
    /// - **Rows another transaction has locked are skipped**, such as one a dequeue is claiming or
    ///   a peer's sweep is cancelling, and left to the next pass.
    ///
    /// The deadline is compared against the database's clock, so every executor sweeping the same
    /// rows agrees on when a deadline has passed.
    async fn cancel_timed_out_workflows(&self, limit: i64) -> Result<Vec<String>, Error>;

    /// Cancels one workflow if it is active and the database's clock has passed its deadline,
    /// reporting whether it did.
    ///
    /// What an execution whose local timer has fired uses, so its timeout doesn't depend on the
    /// sweep reaching the row. It writes what
    /// [`cancel_timed_out_workflows`](Self::cancel_timed_out_workflows) writes and wakes, and
    /// decides expiry on the same clock.
    ///
    /// **Only while `owner_xid` still owns the workflow**, like every other write an execution
    /// makes. A run that has lost the workflow leaves its timeout to the sweep and to the new owner.
    async fn cancel_if_timed_out(&self, workflow_id: &str, owner_xid: &str) -> Result<bool, Error>;

    /// Cancels workflows, returning the ids that actually moved.
    ///
    /// A workflow that has already finished is left alone rather than reported as an error —
    /// cancelling something that is already over is a no-op, not a mistake. The returned ids are
    /// those that were still running, so a caller that needs to know can compare.
    ///
    /// Cancelling clears the deduplication key and the start time, so a cancelled workflow cannot
    /// hold a deduplication key against a later workflow that wants it. **The queue is kept**: a
    /// cancelled row is never dequeued, and a later resume puts the workflow back where it was.
    ///
    /// Wakes the workflows `SUSPENDED` awaiting the results of those that moved, in the same
    /// transaction.
    ///
    /// With `cancel_children`, the cascade **cancels each level before discovering the next**,
    /// and repeats until it finds nothing new. Cancelling a parent first is what stops it
    /// spawning more children behind the walk, so newly spawned children are also caught.
    ///
    /// Collecting the whole subtree and cancelling it in one statement would be one round trip
    /// rather than one per level, but it would walk the tree while every workflow in it is still
    /// running, so a child spawned during the walk would be missed.
    ///
    /// `caller` names the workflow step this runs as, when a workflow is doing it. Given one, the
    /// write and its step checkpoint **commit together** — see
    /// [`fork_workflows`](Self::fork_workflows), which explains what that buys and why this whole
    /// surface takes it.
    ///
    /// **`from_workflow` is the workflow making the call, which may not target itself**: named
    /// directly, or, with `cancel_children`, through an ancestor whose tree it is inside. Either is
    /// [`Error::InvalidInput`] and nothing moves. A workflow that wants to stop returns or fails
    /// instead. It is the caller's workflow whenever `caller` is given, and also for a call made
    /// inside a step body, which records nothing and so has no `caller`. The check runs in the
    /// transaction that records the call, so a recorded refusal is the call's answer and a replay
    /// raises it again rather than deciding it afresh. A [`Client`](crate::Client) passes `None`
    /// and is not checked: a client is outside every workflow, even one made inside a workflow's
    /// code.
    ///
    /// **The cascade is one transaction, walked level by level.** A failure partway through
    /// leaves the tree untouched rather than half-cancelled. And the row locks close the window a
    /// parent could start a child in through a `WorkflowRef` or its `DBOS` instance: such a start
    /// holds its parent's row `FOR NO KEY UPDATE` from its owner check to its commit, and the
    /// cascade's `UPDATE` of the parent conflicts with that lock and holds its own until the
    /// cascade commits. So either the start locked first, the `UPDATE` waited for its commit, and
    /// the next level's read — a later statement at READ COMMITTED — finds the child; or the
    /// cascade locked first, and the start waits for it to commit, then reads `CANCELLED` and is
    /// refused.
    ///
    /// **This covers children the workflow starts through a `WorkflowRef` or its `DBOS`
    /// instance.** A `Client` enqueue from a workflow body stores its parent's id
    /// ([`InitWorkflowParent::Id`]) without locking the parent's row, so a child enqueued that way
    /// during the walk can be missed and left `ENQUEUED` under a cancelled parent. The same holds
    /// for [`delete_workflows`](Self::delete_workflows). The client may point at another
    /// database, where there is no parent row to lock.
    ///
    /// Committing each level separately would catch no more children; wrapping the cascade to
    /// commit it with the step checkpoint, which is what this whole surface does, costs nothing
    /// in what it reaches.
    async fn cancel_workflows(
        &self,
        workflow_ids: &[&str],
        cancel_children: bool,
        from_workflow: Option<&str>,
        caller: Option<StepCaller<'_>>,
    ) -> Result<Vec<String>, Error>;

    /// Re-enqueues workflows, returning the ids that actually moved.
    ///
    /// Resuming clears the recovery-attempt count and the deadline: the workflow is being given
    /// a fresh start, and holding it to a deadline set before it was parked would fail it
    /// immediately. Only what is given changes: `queue_name` and `queue_partition_key` keep the
    /// row's own, and `queue_name` falls back to [`INTERNAL_QUEUE`] for a row that has none. An
    /// empty string for either is [`Error::InvalidInput`].
    ///
    /// Unlike [`cancel_workflows`](Self::cancel_workflows), an id with no row behind it is an
    /// [`Error::NonExistentWorkflow`]. The two differ because a zero-row update cannot tell
    /// "already finished" from "never existed", and here the distinction matters: resuming an id
    /// that was mistyped should say so rather than silently do nothing.
    ///
    /// `caller` names the workflow step this runs as, when a workflow is doing it. Given one, the
    /// write and its step checkpoint **commit together** — see
    /// [`fork_workflows`](Self::fork_workflows), which explains what that buys and why this whole
    /// surface takes it.
    ///
    /// `from_workflow` may not be among `workflow_ids`, as in
    /// [`cancel_workflows`](Self::cancel_workflows): a resume would hand the workflow to a new
    /// execution while the caller is the old one, so the caller's own record of the call would be
    /// refused.
    ///
    /// Past that refusal, the only guard is that the row is not terminal, so `PENDING` passes:
    /// resuming a workflow that is executing right now re-enqueues it underneath its own execution,
    /// and the claim that dequeues it starts a new one. Clearing `owner_xid` is what stops the old
    /// one: its next write is refused, and it waits for the new one's outcome. It can't simply be
    /// refused here, because `PENDING` means *owned*, not *running*, and the row can't say whether
    /// the owner is alive — a workflow left `PENDING` by a dead node is the case an operator most
    /// wants to resume by hand.
    async fn resume_workflows(
        &self,
        workflow_ids: &[&str],
        queue_name: Option<&str>,
        queue_partition_key: Option<&str>,
        from_workflow: Option<&str>,
        caller: Option<StepCaller<'_>>,
    ) -> Result<Vec<String>, Error>;

    /// Deletes workflows and everything hanging off them.
    ///
    /// Steps and the two payload tables are deleted by id, and notifications, events, and streams
    /// go with the row through their `ON DELETE CASCADE`, all in one transaction. The steps lost
    /// their cascade in migration 112 and the payload tables never had one, so a status delete on
    /// its own would leave them behind.
    ///
    /// Like [`cancel_workflows`](Self::cancel_workflows), the cascade **deletes each level's
    /// status rows before reading the next level**, in one transaction. A child start through a
    /// `WorkflowRef` or `DBOS` holds its parent's row `FOR NO KEY UPDATE` until it commits, and
    /// the delete of that row conflicts with it. Either the start locked first, the delete waited
    /// for its commit, and the next level's read finds the child; or the delete locked first, and
    /// the start finds no parent row and is refused. A `Client` enqueue from a workflow body takes
    /// no such lock and can be missed, as [`cancel_workflows`](Self::cancel_workflows) explains.
    /// The steps and payloads of the whole tree are deleted after the status rows.
    ///
    /// Without `delete_children`, only what is given is deleted.
    ///
    /// **No status guard, deliberately.** A running workflow is deleted like any other, whatever
    /// its state. Naming an id is an operator saying *this one, now*, and refusing would leave no
    /// way to clear a workflow that is wedged.
    ///
    /// The guard belongs to garbage collection instead, which sweeps by age rather than by id and
    /// so must never take out live work: it must exclude `PENDING`, `ENQUEUED`, `DELAYED` and
    /// `SUSPENDED`.
    /// That method is not built yet.
    ///
    /// The consequence for a caller: an executor running a deleted workflow finds its row gone
    /// at its next durable call, whose check fails with [`Error::WorkflowConflict`], and stops
    /// there. [`cancel_workflows`](Self::cancel_workflows) is the form that keeps its history.
    ///
    /// Takes `&[&str]` rather than `&[String]`, as the other bulk methods do: a caller holding
    /// owned ids converts by copying pointers, where the reverse would allocate.
    ///
    /// `caller` names the workflow step this runs as, when a workflow is doing it. Given one, the
    /// write and its step checkpoint **commit together** — see
    /// [`fork_workflows`](Self::fork_workflows), which explains what that buys and why this whole
    /// surface takes it.
    ///
    /// **The descendants are walked inside the step**, after its replay check, as is the
    /// refusal of a workflow deleting itself or a tree it is inside: a failure of either is the
    /// delete's recorded answer, and a replay reads it back rather than walking the tree again.
    /// The refusal is found by the walk, as in the cancel cascade, and rolls back the levels
    /// already deleted.
    async fn delete_workflows(
        &self,
        workflow_ids: &[&str],
        delete_children: bool,
        caller: Option<StepCaller<'_>>,
    ) -> Result<u64, Error>;

    /// Forks workflows, each resuming from its own start step.
    ///
    /// A fork is a *new* workflow that inherits its source's identity — name, inputs, roles,
    /// attributes — and the recorded results of every step below
    /// [`Fork::start_step`]. Those steps replay instead of running, so the fork reaches the start
    /// step in the state the original was in when it got there, and runs on from a point that
    /// already happened. Re-running a failed workflow against fixed code is what this is for.
    ///
    /// Returns the forked ids in the order given, including any that were generated.
    ///
    /// **The fork is enqueued, not started.** Its status is `ENQUEUED` on its source's queue, or
    /// [`INTERNAL_QUEUE`] for a source that has none, unless [`ForkOptions::queue_name`] says
    /// otherwise, so whichever executor next polls that queue runs it: the process asking for a
    /// fork is usually an operator's tool, not a host that can run the workflow.
    ///
    /// **Four tables are copied, not one.** Steps come from `operation_outputs`; a workflow that
    /// published events or wrote streams before its start step must find them again, so
    /// `workflow_events_history`, `workflow_events`, and `streams` are copied too. All are
    /// bounded by `function_id < start_step`, and the events *current* value is rebuilt from the
    /// history rather than copied from the source — copying it would carry forward a value set
    /// after the fork point.
    ///
    /// Batch because the callers are batch: forking from failure takes a list, and forking a
    /// tree of workflows has to write the whole tree at once for
    /// [`ForkOptions::replacement_children`] to name ids that exist.
    ///
    /// Fails with [`Error::NonExistentWorkflow`] if any source is missing, and writes nothing —
    /// a partially applied batch would leave forks whose siblings never existed.
    ///
    /// `caller` names the workflow step this runs as, when a workflow is doing the forking. Given
    /// one, the forks and their step checkpoint **commit together**, and a replay returns the ids
    /// the first run generated rather than forking again. That atomicity matters more here than
    /// anywhere else on the management surface: a fork's id is generated by the call, so a replay
    /// that found no checkpoint would write a *second* fork under a second id and run the work
    /// twice. Cancelling or deleting the same workflow twice reaches the same end state; forking
    /// it twice does not.
    async fn fork_workflows(
        &self,
        forks: &[Fork<'_>],
        options: &ForkOptions<'_>,
        caller: Option<StepCaller<'_>>,
    ) -> Result<Vec<String>, Error>;

    /// Forks workflows from a step this works out for each of them.
    ///
    /// **Not an application operation.** It is kept for a handler of Conductor's
    /// `fork_from_failure` message, which an operator sends from the Console; nothing in this
    /// crate calls it. The engine's own fork takes a step number and goes through
    /// [`fork_workflows`](Self::fork_workflows).
    ///
    /// [`fork_workflows`](Self::fork_workflows) with the start step computed rather than given:
    /// the caller says *from the failure* or *from the step called `charge_card`*, and each
    /// workflow's own history decides where that is. Ids are always generated, since a caller
    /// who is not choosing the step is not choosing the id either.
    ///
    /// Fails with [`Error::NoForkPoint`] if any workflow has nothing at the point asked for, and
    /// writes nothing. [`ForkPoint::Step`] is exempt: it names a position directly, so there is
    /// nothing to look up and nothing to be missing.
    ///
    /// `caller` works as it does on [`fork_workflows`](Self::fork_workflows), and covers the
    /// lookup as well as the write: the resolve runs inside the same transaction, so a replay
    /// never asks where the fork point was. That is what lets a replayed fork answer for a source
    /// whose steps have since been deleted — the recorded ids are the answer, and nothing is
    /// looked up to produce them.
    async fn fork_from(
        &self,
        workflow_ids: &[&str],
        point: ForkPoint<'_>,
        options: &ForkOptions<'_>,
        caller: Option<StepCaller<'_>>,
    ) -> Result<Vec<String>, Error>;

    /// Discards each finished workflow's history from its own start step on and re-enqueues it
    /// under the same id, so its next execution replays the steps below the cut and runs the rest
    /// again. All the workflows are rewound together or none is.
    ///
    /// **The same workflow, not a new one.** Where a fork copies history into a new id, a rewind
    /// deletes history from this one, so peers that address the workflow by id — senders, event
    /// readers, a parent awaiting it — keep reaching it. What is discarded is what the steps at
    /// and past the cut did:
    ///
    /// - **Steps and event history** at or past the cut are deleted.
    /// - **Events** are reverted: a key published at or past the cut gets back the last value it
    ///   had below the cut, or is deleted if it had none. The history is the undo log, so this
    ///   runs before the history rows past the cut go.
    /// - **Messages** the discarded steps consumed are deleted, and so is every message not yet
    ///   consumed, whenever it was sent. The replayed `recv` then waits for a new message rather
    ///   than taking one meant for the run that was discarded. Which step consumed a message is
    ///   recorded from migration 121 on, so a message consumed before then has no consumer step,
    ///   is never past the cut, and stays consumed.
    /// - **Streams** keep every value entry, because an offset is an address a reader may already
    ///   hold; the replay appends after them. Only a close written at or past the cut is deleted,
    ///   so the stream reopens — and since a write takes the offset after the highest one present,
    ///   the replay's first write lands at the offset the close held. A reader that saw the close
    ///   there finds a value there instead.
    /// - **The output** is deleted, and the row goes back to `ENQUEUED` with its recovery count,
    ///   deadline, deduplication id, start and completion cleared. Its timeout is kept, so the
    ///   dequeue derives a fresh deadline from it.
    ///
    /// **Children are not touched.** A rewound parent replays to its child's deterministic id and
    /// adopts the row that is already there. Repairing a failed child is a rewind of the child,
    /// then of the parent to the step that awaited it.
    ///
    /// **[`RewindOptions`] apply to every workflow of the batch**, and each keeps its own version,
    /// queue and partition key where they say nothing.
    ///
    /// **A workflow listed twice is rewound once**, from the step its first listing gives: a second
    /// rewind in the same transaction would find the status the first one wrote, not the one it
    /// read. The rest go in workflow-id order, which is the order their rows are written and
    /// locked, so two batches that share workflows lock them in the same order rather than
    /// deadlocking each other.
    ///
    /// **One transaction, and every workflow is checked before any is touched.** The statuses are
    /// read together, locking each row in id order, and the batch fails, writing nothing, on the
    /// first workflow in id order that is missing — [`Error::NonExistentWorkflow`], naming that one
    /// — or that is `PENDING`, `ENQUEUED`, `DELAYED`, `SUSPENDED` or a status this build does not
    /// know — [`Error::WorkflowNotRewindable`]. A workflow whose status changed after that read
    /// would fail the batch with [`Error::RewindInterrupted`] when its turn came, and roll back
    /// every workflow rewound before it, which the locks rule out in practice: a concurrent rewind
    /// of a workflow in the batch waits for this one, then reads the status it left. In a batch that is not empty, or that has a `caller`, a
    /// negative start step or an empty string in [`RewindOptions`] is [`Error::InvalidInput`]
    /// before the database is asked anything.
    ///
    /// **`MAX_RECOVERY_ATTEMPTS_EXCEEDED` is rewindable**, because it is
    /// [terminal](types::WorkflowState::is_terminal). Re-running a workflow that kept dying is one
    /// of the things a rewind is for, and the line drawn here is the one a wait draws: the refused
    /// statuses are the ones a workflow result is still waited for in.
    ///
    /// **An empty batch does nothing.** Without a `caller` it returns at once, its options
    /// unchecked, and does not reach the database.
    ///
    /// `caller` names the workflow step this runs as, when a workflow is doing it. Given one, the
    /// rewind and its step checkpoint **commit together**, so a recovered caller replays the step
    /// rather than rewinding the targets a second time — which would either be refused, the
    /// targets being `ENQUEUED` by then, or run them again. An empty batch still records its step,
    /// so the step id the caller took is recorded whatever the call was passed. See
    /// [`fork_workflows`](Self::fork_workflows).
    async fn rewind_workflows(
        &self,
        rewinds: &[Rewind<'_>],
        options: &RewindOptions<'_>,
        caller: Option<StepCaller<'_>>,
    ) -> Result<(), Error>;

    /// Delivers one message to a workflow.
    ///
    /// Records the step as `"DBOS.send"`, which is what makes this a separate method from
    /// [`send_messages`](Self::send_messages) rather than a caller with a one-element slice: the
    /// step name is the API surface the caller reached for, and a batch of one is still a batch.
    ///
    /// Everything else is [`send_messages`](Self::send_messages)'s, which this shares an
    /// implementation with — the transaction, the fork fan-out, the replay skip, the two kinds of
    /// idempotency, and the foreign key that refuses a destination that does not exist.
    async fn send_message(
        &self,
        message: &Message<'_>,
        serialization: Option<&str>,
        caller: Option<StepCaller<'_>>,
        send_to_forks: bool,
        owner: Option<WorkflowOwner<'_>>,
    ) -> Result<(), Error>;

    /// Delivers many messages to workflows, in one transaction.
    ///
    /// Records the step as `"DBOS.sendBulk"` however many messages it is given, one and none
    /// included — see [`send_message`](Self::send_message) for why the name is the method rather
    /// than the count.
    ///
    /// `caller` is the sending workflow and the step to record against, with the codec a failure
    /// is recorded in.
    ///
    /// **Two independent kinds of idempotency, for two different callers.** `caller` makes a
    /// whole batch idempotent for a *workflow*: a replay finds the step recorded and sends
    /// nothing.
    /// [`Message::idempotency_key`] makes one message idempotent for *anyone*, by deriving the
    /// row's primary key from it so a duplicate is discarded by the database. A sender outside a
    /// workflow has no step, and the key is all it has.
    ///
    /// With `send_to_forks`, each message also reaches every workflow recursively forked from its
    /// destination. The fork set is resolved inside the same transaction as the insert, so it
    /// cannot be made stale by a fork created while the send is in flight.
    ///
    /// Fails with [`Error::NonExistentWorkflow`] if a destination does not exist — the foreign
    /// key catches it, so a message can never be left addressed to nothing.
    ///
    /// **A failure of the send's own work is the send's answer**: the missing destination, or
    /// any other failure that is neither transient nor a signal about the execution. With a
    /// `caller`, it is recorded at the caller's step, in a write of its own after the failed
    /// transaction rolls back, so a replay returns it rather than sending again once its cause is
    /// gone. A failure to record it comes back instead. Not recorded: a transient failure, the
    /// owner check's, the replay check's, the step record's or the commit's, and a key refused
    /// before anything runs. Of those, a failure of the caller's checkpoint — the record, either
    /// check, the step record or the commit — comes back as [`Error::Unrecorded`] when it would
    /// otherwise read as the send's answer.
    async fn send_messages(
        &self,
        messages: &[Message<'_>],
        serialization: Option<&str>,
        caller: Option<StepCaller<'_>>,
        send_to_forks: bool,
        owner: Option<WorkflowOwner<'_>>,
    ) -> Result<(), Error>;

    /// Takes the oldest message sent to a workflow, waiting up to `timeout` for one to arrive.
    ///
    /// The read counterpart of [`send_messages`](Self::send_messages), and the consuming one: a
    /// message is delivered exactly once, marked `consumed` rather than deleted so that what a
    /// workflow was sent stays visible to export and audit.
    ///
    /// **The caller is not optional, unlike [`get_event`](Self::get_event)'s.** A receive requires
    /// a workflow, and the workflow receiving *is* the workflow calling, so `caller.workflow_id` is
    /// the destination and the step owner at once. A client outside a workflow has
    /// [`get_all_notifications`](Self::get_all_notifications) to read with and no way to consume,
    /// which is the right shape: consuming without a step to record it against would lose the
    /// message on any retry.
    ///
    /// `caller.step_id` records the receive, so a replay returns the message rather than taking
    /// another. `timeout_step_id` records the deadline, so a recovery resumes it rather than
    /// restarting the timeout. A zero timeout records none, since it waits for nothing: it looks
    /// once, and writes nothing at `timeout_step_id`.
    ///
    /// `topic` of `None` is the default topic, stored as the same sentinel
    /// [`send_messages`](Self::send_messages) writes — a real string rather than SQL `NULL`,
    /// because nothing equals `NULL` and a receiver selecting on it would never find its own
    /// message.
    ///
    /// **Two concurrent receivers on one (workflow, topic) both wait**, and both are woken; the
    /// consuming statement gives a message to one of them. Two receives of one execution produce
    /// two, and the one that missed out waits on to its deadline. So does a workflow handed to a
    /// new execution while the old one still waits, in this process or another, and there
    /// `owner_xid` refuses the old one's consume, so the message is the new owner's.
    ///
    /// **Absence is a value.** `Ok(None)` means nothing was waiting when the deadline passed.
    ///
    /// The waiting, the two checkpoints and the polling cap are exactly
    /// [`get_event`](Self::get_event)'s; what differs is that the message is consumed and recorded
    /// in one transaction, since a message taken but not recorded would be lost outright rather
    /// than merely re-read.
    ///
    /// **A failure of the receive's own work is its answer**: looking for a message and taking
    /// it. It is recorded at `caller.step_id`, in `caller.codec`, in a write of its own after the
    /// failed transaction rolls back, so a replay returns it rather than receiving again. A
    /// failure to record it comes back instead. A failure of the checkpoint around the work — the
    /// deadline, the owner and replay checks, the step record and the commit — comes back as
    /// [`Error::Unrecorded`] when it would otherwise read as the answer, and a transient failure
    /// comes back as it is. A recorded deadline this build cannot read is the receive's answer
    /// too, as any step's unreadable record is.
    async fn recv(
        &self,
        caller: StepCaller<'_>,
        timeout_step_id: i32,
        topic: Option<&str>,
        timeout: Duration,
    ) -> Result<Option<EncodedValue>, Error>;

    /// Appends a value to a workflow's stream.
    ///
    /// The offset is allocated by the insert itself, as `MAX(offset) + 1` for the key — so two
    /// writers racing produce a primary-key collision rather than two entries at one offset, and
    /// the loser retries onto the next offset.
    ///
    /// **Computing it inside the insert narrows that race but does not close it.** Under `READ
    /// COMMITTED` two concurrent statements can evaluate `MAX(offset)` to the same value and one
    /// still loses the key, so the retry is what makes this correct and the single statement only
    /// makes it rarer. Reading the offset in a separate round trip first would hold the window
    /// open for longer.
    ///
    /// `written_by` decides whether the write is itself a durable step; see [`WrittenBy`]. Either
    /// way `caller.step_id` is the entry's step: the write's own, or the step it is made inside.
    ///
    /// **A failure of a workflow-level write's own work is its answer**: the insert. (A workflow
    /// that does not exist never gets that far: the owner check before the insert refuses it.) It
    /// is recorded at `caller.step_id`, in `caller.codec`, in a write of its own after the failed
    /// transaction rolls back, so a replay returns it rather than writing again. A failure to
    /// record it comes back instead. A failure of the checkpoint around the work — the owner and
    /// replay checks, the step record and the commit — comes back as [`Error::Unrecorded`] when it
    /// would otherwise read as the answer, and a transient failure comes back as it is. A write
    /// inside a step records nothing: its failure is the step's work, and comes back as it is.
    ///
    /// **Writing to a closed stream is allowed here.** Refusing it would cost a query per write. A
    /// reader stops at the sentinel, so an entry appended after it is invisible rather than
    /// corrupting — and a workflow that writes after closing has a bug this layer cannot fix by
    /// refusing one of the two writes.
    async fn write_stream(
        &self,
        caller: StepCaller<'_>,
        key: &str,
        value: &str,
        serialization: Option<&str>,
        written_by: WrittenBy,
    ) -> Result<(), Error>;

    /// Marks a stream closed, so a reader knows no more values are coming.
    ///
    /// An ordinary append of [`STREAM_CLOSED`], which is why closing is durable and
    /// replayable on the same terms as any other write — including `written_by`, which decides
    /// whether the close is a step of its own exactly as it does for a value.
    async fn close_stream(
        &self,
        caller: StepCaller<'_>,
        key: &str,
        written_by: WrittenBy,
    ) -> Result<(), Error>;

    /// Releases the connections this backend holds.
    ///
    /// Idempotent, and on the trait rather than the concrete type because shutdown reaches the
    /// system database only through a trait object.
    async fn close(&self);

    /// Whether this handle started its notification tasks and pushes its own writes. For tests
    /// that reach a backend only through this trait.
    #[cfg(test)]
    fn is_pushing(&self) -> bool {
        false
    }

    /// Whether a notification listener has proved it delivers to this handle. For tests that reach
    /// a backend only through this trait.
    #[cfg(test)]
    fn is_delivering(&self) -> bool {
        false
    }

    /// Reads one workflow, payloads included, or `None` if there is no such id. For this crate's
    /// unit tests; the integration tests have the same method from `dbos_test_support`.
    #[cfg(test)]
    async fn get_workflow(&self, workflow_id: &str) -> Result<Option<WorkflowStatus>, Error> {
        let filter = WorkflowFilter {
            workflow_ids: vec![workflow_id],
            ..WorkflowFilter::default()
        };
        Ok(self.list_workflows(&filter, None).await?.pop())
    }

    /// Reads a recorded step, or `None` if it has not run.
    ///
    /// `check` rather than `get`, because this is a replay gate and not a lookup: it can reject the
    /// caller outright. A `get_` that raises [`Error::WorkflowCancelled`] would be a surprise in
    /// exactly the place a caller can least afford one.
    ///
    /// This is the whole of durable execution in one call: on replay, a step that returns
    /// `Some` is skipped and its recorded result used instead of running it again.
    ///
    /// Two checks happen first, and both are the point rather than defensive noise:
    ///
    /// - **A cancelled workflow raises [`Error::WorkflowCancelled`].** Cancelling only sets a
    ///   status; a workflow already in flight finds out here, at its next step boundary.
    /// - **A step recorded under a different name raises [`Error::UnexpectedStep`].** The
    ///   `step_id` is just a counter, so if the workflow's code changed between runs, step 3
    ///   of the replay is not step 3 of the original — and using its result would be silently
    ///   wrong rather than merely stale.
    ///
    /// A workflow that does not exist raises [`Error::WorkflowConflict`]: the execution asking had
    /// one, so it has been deleted, and is no longer this execution's.
    ///
    /// **A checkpoint**, so a failure of it is never the caller's answer: one that would
    /// otherwise read as an answer comes back as [`Error::Unrecorded`], a signal, since nothing
    /// recorded it.
    async fn check_step(
        &self,
        workflow_id: &str,
        step_id: i32,
        step_name: &str,
    ) -> Result<Option<StepRecord>, Error>;

    /// The earliest step recorded at or past `step_id`, as its id and name, or `None` when the
    /// history ends before it: what a [`patch`](crate::patch) reads at its position.
    ///
    /// A gate like [`check_step`](Self::check_step), with its first check: a cancelled workflow
    /// raises [`Error::WorkflowCancelled`], and one that does not exist
    /// [`Error::WorkflowConflict`]. It does not compare names, because a patch asks *which*
    /// step is there rather than claiming one.
    ///
    /// **Past the position, not only at it**, because a history can have a gap. An execution
    /// records a later step before an earlier one when a `recv` or `get_event` checkpoints its
    /// timeout's sleep, at the step after its own, before it waits, or when concurrent calls of one
    /// workflow finish out of order. So an empty position with a step past it is a point the old
    /// code got past, and only a history that ends before the position is a first visit.
    ///
    /// **A checkpoint**, so a failure of it is never the caller's answer: one that would
    /// otherwise read as an answer comes back as [`Error::Unrecorded`], a signal, since nothing
    /// recorded it.
    async fn check_step_at_or_after(
        &self,
        workflow_id: &str,
        step_id: i32,
    ) -> Result<Option<(i32, String)>, Error>;

    /// Records a step's result, which no later execution may overwrite.
    ///
    /// [`StepTiming::completed_at`] is the concurrency control, not merely a timestamp. The
    /// insert conflicts if the step is already recorded, and when both sides carry a completion
    /// time it is what separates the two reasons that might be:
    ///
    /// - **the same time** — this caller's own write, acknowledged but not observed. Retrying it
    ///   is correct and the call succeeds.
    /// - **a different time** — this execution recorded the step already, which is
    ///   [`Error::StepNondeterminism`]. No other execution can have: the owner check runs first.
    ///
    /// So a caller that retries must pass the same `timing` both times — hold it in a variable
    /// rather than building it at the call site inside a retry loop, since the conflict check
    /// compares the stored completion with this one.
    ///
    /// A step recorded with no `timing` gets no such detection — there is nothing to compare, so
    /// a duplicate write is accepted rather than reported. That is the trade for omitting it.
    ///
    /// Recording also **re-stamps the workflow's executor id**, because an executor that runs a
    /// step is by definition the one running the workflow.
    ///
    /// `owner_xid` is the recording execution's token: the record lands only while the workflow is
    /// still that execution's (see [`WorkflowOwner`]).
    ///
    /// **A checkpoint**, so a failure of it is never the caller's answer: one that would
    /// otherwise read as an answer comes back as [`Error::Unrecorded`], a signal, since nothing
    /// recorded it.
    #[allow(clippy::too_many_arguments)]
    async fn record_step(
        &self,
        workflow_id: &str,
        step_id: i32,
        step_name: &str,
        outcome: Outcome<'_>,
        serialization: Option<&str>,
        timing: Option<StepTiming>,
        owner_xid: &str,
    ) -> Result<(), Error>;

    /// Reads a workflow's steps in execution order.
    ///
    /// `load_output` off leaves `output` and `error` `None`, as on
    /// [`WorkflowFilter`] and with the same caveat: absent and
    /// not-asked-for look identical.
    ///
    /// `caller` names the workflow step this runs as, when a workflow is doing it. Given one, the
    /// read and its step checkpoint **commit together**, so what a replay reads back is exactly
    /// the snapshot the first execution saw — see [`fork_workflows`](Self::fork_workflows).
    async fn list_workflow_steps(
        &self,
        workflow_id: &str,
        load_output: bool,
        limit: Option<i64>,
        offset: Option<i64>,
        caller: Option<StepCaller<'_>>,
    ) -> Result<Vec<StepRecord>, Error>;

    /// Checkpoints a durable sleep, returning the instant to wake at.
    ///
    /// This layer records the wake time; **it does not wait.** The caller sleeps until the
    /// returned instant, and a replay gets the *original* wake time back rather than starting the
    /// clock again — which is the whole point. A workflow that slept an hour and crashed after
    /// fifty minutes has ten left, not sixty.
    ///
    /// **The wake time is on the database's clock**, `clock_timestamp()` plus `duration`, read in
    /// the transaction that records it and fixed across retries. A recovery can replay the step on
    /// another executor, and the database's clock is the one both share. The answer carries a
    /// reading of that clock, taken in the same transaction on a replay too, so the caller waits
    /// with [`WakeTime::arrives`] on its own monotonic clock and never compares the wake time
    /// against its wall clock.
    ///
    /// The wake time is the step's recorded output, stored as epoch milliseconds in portable JSON.
    /// That combination is deliberate. Milliseconds because every other instant in this schema is
    /// milliseconds; portable because the value is a plain number this layer both writes and reads,
    /// so nothing is served by making it legible only to Rust.
    ///
    /// The step's `completed_at` is stamped at the **wake time**, which is in the future when
    /// the row is written — so a timeline shows an hour's sleep as an hour rather than as an
    /// instant. Nothing in execution or recovery reads that column; it is for step aggregates,
    /// metrics, and Conductor.
    ///
    /// The deadline [`get_event`](Self::get_event) registers is the same checkpoint with the
    /// opposite stamping, since a read that answers in milliseconds under a minute's timeout has
    /// not taken a minute. That is the implementation's business rather than a flag on this method,
    /// because no caller of *this* method wants it.
    ///
    /// A `duration` whose wake time cannot be stored as epoch milliseconds in an `i64` is
    /// [`Error::InvalidInput`] — but only once the record has been looked for, and the refusal is
    /// itself recorded, as the step's error in the caller's codec. Whether the wake time fits
    /// depends on the clock, so neither outcome is decided again: a replay gets back the wake
    /// time or the refusal the first run recorded, whatever its own clock would say.
    async fn record_sleep(
        &self,
        caller: StepCaller<'_>,
        duration: Duration,
    ) -> Result<WakeTime, Error>;

    /// A [`recv`](Self::recv)'s replay, if it is recorded at `caller`'s step: `Some` with the
    /// message it took, or `None` for its timeout. A recorded failure is the error. For a receive
    /// that suspends its workflow, which must not suspend where the receive is over.
    ///
    /// A replay gate, as [`check_step`](Self::check_step) is, with its checks.
    async fn recorded_recv(
        &self,
        caller: StepCaller<'_>,
    ) -> Result<Option<Option<EncodedValue>>, Error>;

    /// Checkpoints the deadline of a [`recv`](Self::recv) ahead of it, returning the instant it
    /// passes: what `recv` itself records at `timeout_step_id`, and reads back there if this came
    /// first. For a receive that suspends its workflow, which needs the deadline before it would
    /// wait.
    ///
    /// Not for a zero timeout, whose `recv` records no deadline.
    async fn record_recv_deadline(
        &self,
        owner: types::WorkflowOwner<'_>,
        timeout_step_id: i32,
        timeout: Duration,
    ) -> Result<WakeTime, Error>;

    /// Publishes a key/value on a workflow, for another workflow to read.
    ///
    /// Writes **three** rows in one transaction: the current value in `workflow_events`, a
    /// per-step row in `workflow_events_history`, and the step record. The transaction is not
    /// optional — if the step record committed without the event write, a replay would find the
    /// step already done, skip the write, and lose the value permanently.
    ///
    /// The caller is required rather than optional because `workflow_events_history` keys on its
    /// step: `(workflow_uuid, key, function_id)` is its primary key and the column is `NOT NULL`,
    /// so there is no history row to write without one.
    ///
    /// Setting the same key twice replaces the current value and adds a history row, so the
    /// history is what a fork copies forward and the current value is what a reader sees.
    ///
    /// **A failure of the write's own work is its answer**: either insert. It is recorded at
    /// `caller.step_id`, in `caller.codec`, in a write of its own after the failed transaction
    /// rolls back, so a replay returns it rather than writing again. A failure to record it comes
    /// back instead. A failure of the checkpoint around the work — the owner and replay checks,
    /// the step record and the commit — comes back as [`Error::Unrecorded`] when it would
    /// otherwise read as the answer, and a transient failure comes back as it is.
    async fn set_event(
        &self,
        caller: StepCaller<'_>,
        key: &str,
        value: &str,
        serialization: Option<&str>,
    ) -> Result<(), Error>;

    /// Reads a key another workflow published, waiting up to `timeout` for it to appear.
    ///
    /// The read counterpart of [`set_event`](Self::set_event). `workflow_id` is the workflow being
    /// read *from*; `caller`, if any, is the workflow doing the reading.
    ///
    /// **Absence is a value, not an error.** `Ok(None)` means the key was not there when the
    /// deadline passed, which is indistinguishable from the key never being set. A caller that
    /// wants a timeout error can raise one from `None`.
    ///
    /// **How it waits.** Subscribe, look, wait a bounded interval, look again. The loop is what
    /// delivers: a wakeup only ever says "look again", never what changed, so with no wakeups at
    /// all this still returns as soon as the next interval comes round. That is not a degraded
    /// mode — CockroachDB has no `LISTEN`/`NOTIFY`, so it is the whole mechanism there, including
    /// in this crate's CI.
    ///
    /// **The caller's cancellation is the caller's business.** A `get_event` in a workflow
    /// cancelled mid-wait runs to its deadline here; re-checking the caller's status every interval
    /// would cost a second query per pass to do what dropping the future does for free. Same
    /// position as [`await_workflow_result`](Self::await_workflow_result): a caller that wants to
    /// stop sooner drops the future.
    ///
    /// **Inside a workflow it is two checkpoints, not one.** `caller.step_id` records the read, so
    /// a replay returns the value the first run saw rather than waiting again — including the
    /// `None` a timeout produced, which is a result like any other. `caller.timeout_step_id`
    /// records the deadline as a `DBOS.sleep` before the first wait, so a recovery resumes the
    /// original deadline instead of restarting the timeout. It is stamped complete now rather than
    /// at the deadline — see [`record_sleep`](Self::record_sleep) for the distinction. The deadline
    /// is recorded whether or not the value happens to be there already, so the steps a run records
    /// do not depend on how a race went. A zero timeout records none, since it waits for nothing:
    /// it looks once, and writes nothing at `caller.timeout_step_id`.
    ///
    /// Outside a workflow there is neither: the deadline is the wall clock, nothing is recorded,
    /// and the look that ended the wait is the whole answer.
    ///
    /// **Inside a workflow a failure of the read's own work is its answer**: the looks. It is
    /// recorded at `caller.step_id`, in `caller.codec`, so a replay returns it rather than reading
    /// again. A failure to record it comes back instead. A failure of the checkpoint around the
    /// work — the deadline, the owner and replay checks, the step record and the commit — comes
    /// back as [`Error::Unrecorded`] when it would otherwise read as the answer, and a transient
    /// failure comes back as it is. A recorded deadline this build cannot read is the read's
    /// answer too, as any step's unreadable record is. Outside a workflow every failure comes back
    /// as it is.
    ///
    /// **Each look takes a connection**, so they run under the polling concurrency cap — the same
    /// one [`await_workflow_result`](Self::await_workflow_result) waits under, and for the same
    /// reason. The step record is not a poll and does not run under it: it happens once, after the
    /// waiting is over.
    async fn get_event(
        &self,
        workflow_id: &str,
        key: &str,
        timeout: Duration,
        caller: Option<GetEventCaller<'_>>,
    ) -> Result<Option<EncodedValue>, Error>;

    /// Every message sent to a workflow, oldest first, consumed or not.
    ///
    /// Receiving marks `consumed` rather than deleting, so this reports what a workflow was sent
    /// and not merely what is still waiting. Export and audit want the former.
    async fn get_all_notifications(
        &self,
        workflow_id: &str,
    ) -> Result<Vec<NotificationRecord>, Error>;

    /// Every key a workflow has published, with its current value.
    ///
    /// The *current* value: `set_event` upserts, so a key set twice appears once. The per-step
    /// history lives in `workflow_events_history`, which this does not read.
    async fn get_all_events(&self, workflow_id: &str) -> Result<Vec<EventRecord>, Error>;

    /// Reads a run of a stream's values from `offset`, with the producing workflow's status.
    ///
    /// The read counterpart of [`write_stream`](Self::write_stream), and the one look underneath
    /// [`await_stream_values`](Self::await_stream_values): it reads once and reports what it found.
    /// At most `limit` values, starting at `offset` and stopping at the first offset with nothing
    /// written, so `values[i]` is always the value at `offset + i`.
    ///
    /// **A page rather than one offset**, because written values never change: a reader can take a
    /// run of them in one round trip and deliver them one at a time.
    ///
    /// **One statement, so the values and the status share a snapshot**, which is the reason this
    /// returns [`StreamRead`] rather than values alone: a reader deciding whether to wait needs
    /// both, and needs them to agree. A `LEFT JOIN` from `workflow_status`, so a workflow with
    /// nothing at the offset still reports its status, and an offset range on the
    /// `(workflow_uuid, key, offset)` primary key.
    ///
    /// **A missing workflow is [`Error::NonExistentWorkflow`]**, as it is in
    /// [`await_workflow_result`](Self::await_workflow_result): a stream nobody can write to is not
    /// a stream that is merely empty.
    ///
    /// Nothing at the offset is an empty `values` rather than an error — an offset a producer has
    /// not reached yet is the ordinary case, and the reason a reader waits. A `limit` below 1 is
    /// [`Error::InvalidInput`]: there is no run of no values to read.
    ///
    /// **Each call takes a connection**, and a reader loops it, so it runs under the polling
    /// concurrency cap like the other polls.
    ///
    /// No caller, no step, no deadline. A stream read is not a checkpoint: the reader that drives
    /// it records one step per value it delivers.
    async fn read_stream_values(
        &self,
        workflow_id: &str,
        key: &str,
        offset: i32,
        limit: i32,
    ) -> Result<StreamRead, Error>;

    /// Waits until something is written at `offset`, and reads the run of values from there.
    ///
    /// [`read_stream_values`](Self::read_stream_values) in a loop, woken by the writer's
    /// notification and otherwise looking again every `polling_interval`. It returns:
    ///
    /// - [`AwaitedStream::Values`] as soon as a look finds a value at `offset`, with up to `limit`
    ///   values from there;
    /// - [`AwaitedStream::Ended`] once the producer's status is
    ///   [terminal](types::WorkflowState::is_terminal), not merely one this build does not know,
    ///   and **one more look** still finds nothing. Cancelling a workflow and timing
    ///   one out set its status from outside while it may still be committing a write, so a status
    ///   read beside an empty offset is not taken alone as the end. The extra look narrows that
    ///   window rather than closing it: a write that commits after it is not seen;
    /// - [`AwaitedStream::TimedOut`] once `deadline` passes with the producer still running. `None`
    ///   waits for as long as the producer runs.
    ///
    /// **Registered before the first look**, so a value committed between a look and the wait
    /// after it wakes the wait rather than being missed. Nothing pushes when a workflow *ends*, so
    /// every wait is bounded by `polling_interval` whatever the listener is doing.
    ///
    /// Not a checkpoint, for the reason `read_stream_values` is not one. A missing workflow is
    /// [`Error::NonExistentWorkflow`].
    async fn await_stream_values(
        &self,
        workflow_id: &str,
        key: &str,
        offset: i32,
        limit: i32,
        deadline: Option<Timestamp>,
        polling_interval: Duration,
    ) -> Result<AwaitedStream, Error>;

    /// Every stream entry a workflow has written, grouped by key and in stream order.
    async fn get_all_stream_entries(&self, workflow_id: &str) -> Result<Vec<StreamRecord>, Error>;

    /// Registers an application version, or leaves an existing one alone.
    ///
    /// Idempotent on the name: launching the same version twice registers it once. The generated
    /// `version_id` is not the identity callers use — `version_name` is, and it is what workflow
    /// rows store.
    ///
    /// `application_name` names the application the version belongs to; `None` means this handle's
    /// own. A version already held by a *different* application is [`Error::RegisteredByAnother`]
    /// rather than a silent takeover — for a caller that has a name to be refused under. A handle
    /// with no application name of its own is let through instead, and registers nothing: the claim
    /// is guarded on the row being unowned and the insert declines on conflict, so the peer's row
    /// stands as it was. That branch is harmless here; on the writes that update an existing row it
    /// is not — see [`upsert_queue`](Self::upsert_queue).
    async fn create_application_version(
        &self,
        version_name: &str,
        application_name: Option<&str>,
    ) -> Result<(), Error>;

    /// Every registered version this handle's application can see, latest first.
    ///
    /// Takes no target, unlike the writes and the latest read around it: a listing is what *this*
    /// application has registered plus the unclaimed, and a caller wanting a peer's asks for the
    /// peer's latest.
    async fn list_application_versions(&self) -> Result<Vec<VersionInfo>, Error>;

    /// The version with the highest timestamp, or `None` if none are registered.
    ///
    /// **Latest by `version_timestamp`, not by creation.** Moving a version's timestamp is how a
    /// deployment is promoted or rolled back, which is what
    /// [`promote_application_version`](Self::promote_application_version) is for — so the newest
    /// row is not necessarily the current one.
    ///
    /// `None` rather than an error: an empty registry is what a database looks like before any
    /// application has launched. A caller that asks only where a version must already exist can
    /// raise its own error; that is a caller's invariant, not this layer's, and it matches
    /// [`get_workflow_status`](Self::get_workflow_status) returning `None`.
    ///
    /// `application_name` names whose latest to read; `None` means this handle's own. Naming a
    /// peer is what a schedule fire needs: a schedule carries its owner, and its runs are enqueued
    /// against *that* application's latest version, whichever handle happens to fire it.
    async fn get_latest_application_version(
        &self,
        application_name: Option<&str>,
    ) -> Result<Option<VersionInfo>, Error>;

    /// Promotes a version to be the latest, which is how a deployment is rolled forward or back.
    ///
    /// The latest version is the one with the highest `version_timestamp`, and this stamps the
    /// promoted one `GREATEST(the database's now, MAX(version_timestamp) + 1)`: the maximum taken
    /// over the rows [`get_latest_application_version`](Self::get_latest_application_version)
    /// reads for the same application, in the one statement that writes it, and held below
    /// `bigint`'s ceiling before the `+ 1`. The database's clock rather than the caller's, because a
    /// version is registered stamped by the database's clock, and a promoter whose own clock is
    /// behind it would stamp a version that still sorts below an older one.
    ///
    /// The `+ 1` is what makes a promotion win over a version stamped ahead of the database's
    /// clock, which a writer stamping its own clock rather than the database's can leave. Winning
    /// means carrying that stamp forward: the promoted version is then ahead of the clock too, and
    /// a version registered afterwards sorts below it until the clock passes it. A version stamped
    /// at `bigint`'s largest value is tied rather than passed.
    ///
    /// `application_name` names whose version to promote; `None` means this handle's own.
    /// Promoting a *different* application's is [`Error::RegisteredByAnother`]: moving a timestamp
    /// is how a deployment is rolled forward or back, so it must not move one a peer is running
    /// on. The write also claims an unclaimed row, which would otherwise stay every peer's latest.
    ///
    /// **That guard needs the caller to have a name.** A handle with no application name of its
    /// own resolves to the row's holder and retimes it, a peer's included, which is what a
    /// default-configured client does today. Whether a nameless writer should be refused is an
    /// open question shared with the other SDKs on the same database.
    ///
    /// **A name that matches nothing is `Ok`, not [`Error::NotRegistered`].** The write moves no
    /// row and says so to nobody, so a misspelled rollback reports success. Whether it should be an
    /// error is an open question shared with the other SDKs on the same database.
    ///
    /// There is no way to set a version's timestamp to an instant of the caller's choosing: no
    /// caller has one to give, and it would be a way to write a stamp ahead of the database's
    /// clock, which this method can only carry forward, never start.
    async fn promote_application_version(
        &self,
        version_name: &str,
        application_name: Option<&str>,
    ) -> Result<(), Error>;

    /// Registers a queue, returning the row it found and the row it left.
    ///
    /// Both are read in the registration's transaction, a found row under `FOR UPDATE`.
    /// [`UpsertedQueue::created`] tells a first registration from a restart: a found row means the
    /// queue was already there, whether or not [`OnExistingQueue`] changed it. Of concurrent first
    /// registrations, exactly one reports creating the queue; the rest find its row. The pair also lets a
    /// caller judge the transition, such as whether the registration partitioned the queue,
    /// against the row the write actually replaced.
    ///
    /// **A name already held by another application is [`Error::RegisteredByAnother`] in either
    /// mode**, for a caller with an application name of its own. A queue name addresses one row
    /// across every application sharing the database, so taking it would redirect a peer's work;
    /// ownership moves only by [`rename_application`](Self::rename_application).
    ///
    /// **A nameless caller is not refused, and [`OnExistingQueue::Update`] then replaces a peer's
    /// stored limits** while leaving the owner column alone. Whether a nameless writer should be
    /// refused is an open question shared with the other SDKs on the same database.
    async fn upsert_queue(
        &self,
        queue: &NewQueue<'_>,
        on_existing: OnExistingQueue,
    ) -> Result<UpsertedQueue, Error>;

    /// Claims up to a queue's worth of enqueued workflows for this executor, returning what it got.
    ///
    /// The whole of dequeueing, in one transaction: rate limit, concurrency, version eligibility,
    /// selection and claim. Callers poll this; an empty result means nothing was available *this
    /// tick*, which is the ordinary case rather than an error.
    ///
    /// **Only this application's workflows, plus unclaimed ones**, and claiming is part of the
    /// same statement that starts them — see [`types::AppScope`]. An unclaimed workflow is
    /// taken by whichever application dequeues it first, which is how work enqueued by a nameless
    /// client finds a runner.
    ///
    /// Limits narrow what is taken, in this order, the tightest budget winning; a limit with no
    /// room left returns without selecting anything:
    ///
    /// - **Worker concurrency**, against `local_running_count` — what this process is already
    ///   running, which it knows without asking the database.
    /// - **Rate limit**, against the starts in the trailing window.
    /// - **Global concurrency**, against the `PENDING` count across every executor.
    ///
    /// **`partition_key` narrows the selection and adds a second scope; it does not move the
    /// first.** Given one, the three per-partition limits apply as well, counted within that key
    /// alone — `partition_local_running_count` is this process's share of it — while the three
    /// above go on counting the whole queue. A queue can therefore hold both, and the caller
    /// sweeping one partition still cannot spend a budget that belongs to the queue.
    ///
    /// Each limit applies at the scope its column names, and the stored `partition_queue` flag plays
    /// no part; see [`QueueRecord::is_partitioned`].
    ///
    /// **A claim that spends a shared budget takes turns on a lock over it.** Any concurrency or
    /// rate limit other than a worker's is such a budget, and before counting it the claim takes
    /// a transaction-scoped advisory lock on the budget's scope: the partition when every shared
    /// limit it spends is the partition's, and the whole queue when any is queue-wide. Row locks
    /// alone would not do, because two claimers whose candidates differ pick different heads and
    /// lock different rows. The claim then counts, selects and claims at `READ COMMITTED`, so it
    /// sees what the lock's previous holder committed, and locks its rows with `NOWAIT`. The lock
    /// key is part of the on-database protocol, so claimers in any language on the same queue take
    /// turns.
    ///
    /// **A claim that finds the lock held claims nothing** and reports
    /// [`DequeueStop::ClaimLock`] or [`DequeueStop::PartitionClaimLock`]: a peer is claiming
    /// from that budget, so the next poll tries again. CockroachDB grants every advisory lock, so
    /// there the claim takes none and runs at `SERIALIZABLE` instead. Without a shared budget a
    /// claim runs at `READ COMMITTED`, takes no lock, and uses `SKIP LOCKED`.
    ///
    /// **A partitioned queue needs a `partition_key`**: its per-partition limits are counted
    /// within a key, so a claim across every partition is [`Error::InvalidInput`].
    ///
    /// The worker limits are checked first, before any transaction, so a worker with no room
    /// never holds a lock a peer with room is waiting on.
    ///
    /// **A lost race is returned, not retried.** A `NOWAIT` conflict (`55P03`) surfaces as a
    /// backend error rather than an empty result, and a serialization failure (`40001`) is
    /// returned on the first attempt, unreplayed. Either way a peer was dequeuing from the same
    /// rows, and the caller's next poll is the retry; replaying inside this call would hide the
    /// race from the caller that decides how long to wait.
    ///
    /// A deadlock (`40P01`) is returned unreplayed too, but it is not a lost race: nothing in the
    /// dequeue expects one, so the caller treats it as an error. Connection failures are still
    /// retried here.
    ///
    /// `application_version` is this executor's. A workflow with no version recorded is eligible
    /// only when this executor is running the *latest* registered version, so a rolling deploy
    /// does not hand unversioned work to the code being replaced.
    ///
    /// `owner_xid` is this claim's token, one per call: every row it claims is owned by it, and
    /// the executions dispatched from them present it on every write they make.
    ///
    /// **A limit with no room left is reported, not just obeyed.** The claim then returns before
    /// selecting anything, naming the limit in [`Dequeued::Stopped`]. A caller walking
    /// partitions reads it to end the walk when the limit is queue-wide, since every other key
    /// would come back the same; see [`DequeueStop::spans_partitions`].
    ///
    /// [`DequeueStop::spans_partitions`]: types::DequeueStop::spans_partitions
    /// [`DequeueStop::ClaimLock`]: types::DequeueStop::ClaimLock
    /// [`DequeueStop::PartitionClaimLock`]: types::DequeueStop::PartitionClaimLock
    #[allow(clippy::too_many_arguments)]
    async fn start_queued_workflows(
        &self,
        queue: &QueueRecord,
        executor_id: &str,
        application_version: &str,
        owner_xid: &str,
        partition_key: Option<&str>,
        local_running_count: i64,
        partition_local_running_count: i64,
    ) -> Result<Dequeued, Error>;

    /// How many of a queue's workflows are `PENDING` across every executor.
    ///
    /// The population [`start_queued_workflows`](Self::start_queued_workflows) counts against the
    /// queue's global concurrency, and by the same predicate: only rows this application could
    /// dequeue, or unclaimed ones. A caller walking partitions reads it once per poll to learn how
    /// much room the queue has left before paying a claim per partition to find out. It is a
    /// snapshot, not a reservation: each claim counts again in its own transaction, so a stale
    /// figure costs a wasted claim or a shorter walk, never an overrun.
    async fn count_pending_queue_workflows(&self, queue_name: &str) -> Result<i64, Error>;

    /// The partitions of a queue that currently have work waiting.
    ///
    /// Only partitions this application could dequeue from — a peer's are not this caller's to
    /// poll. Ordered, and each key appears once.
    async fn get_queue_partitions(&self, queue_name: &str) -> Result<Vec<String>, Error>;

    /// Claims the head-of-line workflow of every partition at once, returning what it got.
    ///
    /// The partitioned counterpart to
    /// [`start_queued_workflows`](Self::start_queued_workflows), and a different shape rather
    /// than a variation: instead of taking *n* workflows from one queue, it takes *one* from each
    /// partition, a batch of partitions per transaction ([`PARTITIONED_DEQUEUE_BATCH_SIZE`] unless
    /// the backend is told otherwise), so a queue with a thousand partitions costs one sweep rather
    /// than a thousand polls.
    ///
    /// **Only valid for a queue whose one limit is partition concurrency 1**, which is
    /// [`Error::InvalidInput`] otherwise — no queue-wide concurrency, and neither rate limit. That
    /// restriction is what makes the sweep safe without counting: a partition with a `PENDING`
    /// row is passed by, so the limit is enforced by the data rather than by a count. Anything
    /// else a queue can carry has to be counted within each key, which is what walking the
    /// partitions one at a time through [`start_queued_workflows`](Self::start_queued_workflows)
    /// is for.
    ///
    /// **Each batch takes its partitions' advisory locks before it picks their heads**, because
    /// two sweeps whose candidates differ pick different heads and lock different rows, and the
    /// `PENDING` gate alone would let both start theirs. A partition whose lock a peer holds is
    /// passed by, left to that peer or to the next poll; the heads of the rest are picked again
    /// under the locks, so a peer's earlier claim is seen. The locks' keys are part of the
    /// on-database protocol.
    /// CockroachDB grants every advisory lock, so there a batch takes none and relies on the
    /// `SERIALIZABLE` it runs at.
    ///
    /// **A batch that fails after earlier ones committed ends the sweep, which returns what they
    /// claimed**, so it is dispatched; the next poll retries the rest. A failure before anything
    /// committed is returned.
    ///
    /// `partition_worker_concurrency` is deliberately not among them: it is at least 1, and a
    /// partition already capped at one workflow across the whole fleet cannot exceed one in any
    /// single process, so it could never bind here.
    ///
    /// `max_tasks` is the caller's own remaining budget — its worker concurrency less what it is
    /// already running — and bounds the sweep alongside the backend's cap, so a process near its
    /// limit does not claim heads it must immediately sit on. `None` is unbounded; `Some(0)`
    /// returns without a query.
    ///
    /// At most the cap's worth of partitions per sweep ([`PARTITIONED_DEQUEUE_SWEEP_CAP`] unless
    /// the backend is told otherwise); the rest arrive on later polls. Under the cap the heads are
    /// claimed in key order; when the caller's budget is the tighter bound, in random order, so a
    /// budget-bound worker does not take the lowest keys every time.
    async fn start_queued_partitioned_workflows(
        &self,
        queue: &QueueRecord,
        executor_id: &str,
        application_version: &str,
        owner_xid: &str,
        max_tasks: Option<i64>,
    ) -> Result<Vec<String>, Error>;

    /// Reads one queue by name, or `None` if it is not registered.
    ///
    /// Unscoped, like every read addressed by name: the caller has asked about that queue, and a
    /// peer's is still the answer to the question.
    async fn get_queue(&self, name: &str) -> Result<Option<QueueRecord>, Error>;

    /// Reads the registered queues, scoped to the applications asked for.
    ///
    /// A search rather than an address, so [`AppScope::Unset`] means this handle's own plus
    /// the unclaimed ones — see [`types::AppScope`].
    async fn list_queues(&self, applications: &AppScope<'_>) -> Result<Vec<QueueRecord>, Error>;

    /// Changes the fields of a registered queue that an update names, leaving the rest.
    ///
    /// **Read, check and write in one transaction**, which is what `validate` is for. The row is
    /// read under `FOR UPDATE`, the update is applied to it, the result is handed to `validate`,
    /// and the write lands before the lock is released — so a limit judged against a row that has
    /// since moved cannot be stored. Reading and writing separately would let two operators
    /// changing different limits at once leave a pair neither asked for.
    ///
    /// **The transaction does not leave this layer.** `validate` is handed the row as stored and
    /// the row as the update would leave it, and says yes or no; it does no I/O of its own and
    /// never sees a connection. Both, because some rules are about the transition rather than the
    /// destination — whether a limit may be set at all can depend on what the row already is. It
    /// must also be free of side effects, because a retried attempt calls it again against the row
    /// that attempt read. Callers with nothing to check pass a closure that always succeeds.
    ///
    /// The second argument is [`QueueUpdate::apply_to`]'s result rather than the update, because a
    /// limit is rarely wrong on its own and usually wrong only beside another already stored. It
    /// refuses by returning an error, and [`Error::InvalidInput`] is the variant for that — the
    /// caller is expected to recognise its own refusal coming back.
    ///
    /// An update naming nothing writes nothing, `updated_at` included, and is not validated: the
    /// stored row stands unexamined, rather than an empty update being treated as an error. A
    /// caller assembling one from optional inputs should not have to check whether any survived.
    ///
    /// [`Error::NotRegistered`] if the name matches nothing, like
    /// [`update_schedule`](Self::update_schedule) — the row has to be read to check against it, so
    /// its absence is known here rather than inferred from a row count.
    ///
    /// Returns the row as this transaction read it beside the row as written, which spares the
    /// caller a read back that a later transaction would have answered anyway, and lets it judge
    /// the transition (for example, whether the update partitioned the queue) against the row the
    /// write actually replaced.
    ///
    /// Unscoped, like the other reads and writes addressed by queue name. Ownership is not
    /// updatable: see [`QueueUpdate`].
    async fn update_queue(
        &self,
        name: &str,
        update: &QueueUpdate,
        validate: &(
             dyn for<'r, 's> Fn(&'r QueueRecord, &'s QueueRecord) -> Result<(), Error> + Send + Sync
         ),
    ) -> Result<UpdatedQueue, Error>;

    /// Extends a debounced workflow's delay and replaces its inputs, or reports who holds the key.
    ///
    /// A debounce coalesces repeated requests onto one delayed workflow: each call pushes the
    /// release further out and overwrites the inputs, so the workflow eventually runs once with
    /// the most recent ones. The new delay is **capped at the workflow's debounce deadline**, so
    /// a steady stream of requests cannot postpone it forever.
    ///
    /// Matching includes the workflow's name, class and configured instance, so a key collision
    /// between unrelated workflows — the classic `"a" + "b-c"` against `"a-b" + "c"`, or two
    /// configured instances of one class — never overwrites another workflow's inputs. It falls
    /// through to [`Debounce::Held`] instead, which describes the holder well enough for a caller
    /// to tell a collision from a coincidence.
    ///
    /// Which parts of a workflow's identity a debounce key is scoped to is an open question shared
    /// with the other SDKs on the same database. A writer that matches on fewer of them can extend
    /// a workflow this one would treat as another's, and replace its inputs.
    ///
    /// [`DebounceRequest::application_name`] is the application the bounce acts *for*; `None` means
    /// this handle's own. Only that application's holders and unclaimed ones are extended, and an
    /// unclaimed one is claimed in the same statement — left unclaimed, every peer would coalesce
    /// onto the one workflow and the last inputs would win. `caller` names the workflow step this
    /// runs as, when a workflow is doing the bouncing. Given one, the bounce and its step
    /// checkpoint **commit together**: a crash can never leave one without the other, which on
    /// recovery would bounce work that had already been bounced. A replay returns what the first
    /// run decided rather than bouncing again. This layer names no driver type, so it takes the
    /// step rather than a connection and owns the transaction — the same shape as
    /// [`send_messages`](Self::send_messages).
    async fn debounce_delayed_workflow(
        &self,
        request: &DebounceRequest<'_>,
        caller: Option<StepCaller<'_>>,
    ) -> Result<Debounce, Error>;

    /// The workflow currently holding a deduplication key, if any.
    ///
    /// The caller for this is an enqueue that **lost a race and wants to adopt the winner**:
    /// submitting under a key another workflow holds fails on the unique index, and a
    /// return-the-existing-one policy then asks who won and reports that id instead of erroring.
    /// `None` means the holder finished between the conflict and this read — the key is free again
    /// and the caller should retry the insert rather than treat it as an error.
    ///
    /// Narrow on purpose: the id alone. A bounce needs to know far more about the holder, but it
    /// reads that for itself — see [`types::Debounce::Held`].
    ///
    /// Unscoped, because a deduplication key is an address rather than a search: migration 27's
    /// partial index makes `(queue_name, deduplication_id)` unique wherever the key is set, so at
    /// most one row can match. That the index is global rather than per-application is the same
    /// shared-database question queue names raise; it is not this method's to answer.
    ///
    /// With a `caller`, the read is part of a child start, so a failure of it that is neither
    /// transient nor a signal is recorded at the parent's step, as
    /// [`init_workflow`](Self::init_workflow) records a failed start: under the
    /// [`CHILD_START_FAILED`](types::CHILD_START_FAILED) key, for a replay to return the same
    /// failure. A failure to record it is returned instead, and nothing is recorded.
    async fn get_deduplication_key_holder(
        &self,
        queue_name: &str,
        deduplication_id: &str,
        caller: Option<InitWorkflowCaller<'_>>,
    ) -> Result<Option<String>, Error>;

    /// Removes a queue from the registry.
    ///
    /// Only the registration. Workflows already enqueued keep their `queue_name`.
    ///
    /// Whether anything still dequeues them depends on the layer above: one that also kept queues
    /// declared in code would carry on polling one it declared, but this crate's engine builds its
    /// worker set from these rows alone, so deleting the row strands the backlog until the queue is
    /// registered again.
    async fn delete_queue(&self, name: &str) -> Result<(), Error>;

    /// Registers a schedule, failing if the name is taken.
    ///
    /// [`Error::AlreadyRegistered`] when this application already holds the name, and
    /// [`Error::RegisteredByAnother`] when a peer does — the same distinction queues draw, since
    /// `schedule_name` is unique across every application sharing the database. A caller with no
    /// application name of its own gets the first of those for a peer's row rather than the
    /// second, because nothing refuses it and the unique index is what stops the insert; nothing
    /// is overwritten either way.
    ///
    /// The cron expression is stored, not parsed: validating belongs with the scheduler that has to
    /// interpret it, not with the layer that only persists it.
    ///
    /// `caller` names the workflow step this runs as, when a workflow is doing it. Given one, the
    /// write and its step checkpoint **commit together**, and a replay returns what the first run
    /// decided rather than doing it again. This layer names no driver type, so it takes the step
    /// rather than a connection and owns the transaction — the same shape as
    /// [`send_messages`](Self::send_messages) and
    /// [`debounce_delayed_workflow`](Self::debounce_delayed_workflow).
    async fn create_schedule(
        &self,
        schedule: &NewSchedule<'_>,
        caller: Option<StepCaller<'_>>,
    ) -> Result<(), Error>;

    /// Registers a schedule, updating its definition if the name is already registered.
    ///
    /// What a redeployment calls. **Only the definition moves**; `schedule_id`, `status` and
    /// `last_fired_at` are kept from the existing row, so re-applying an unchanged schedule is a
    /// no-op and re-applying a changed one does not resume a schedule the operator paused or
    /// forget where it had got to.
    ///
    /// An unclaimed row is claimed in the same statement, and a peer's is
    /// [`Error::RegisteredByAnother`] — again only for a caller that has a name. A nameless one
    /// replaces the peer's definition instead; whether it should be refused is an open question
    /// shared with the other SDKs on the same database.
    ///
    /// `caller` names the workflow step this runs as, when a workflow is doing it, with the same
    /// meaning it has on [`create_schedule`](Self::create_schedule): a schedule registered from
    /// inside a workflow wants the same atomicity its siblings get.
    async fn upsert_schedule(
        &self,
        schedule: &NewSchedule<'_>,
        caller: Option<StepCaller<'_>>,
    ) -> Result<(), Error>;

    /// Registers a whole set of schedules in one transaction.
    ///
    /// What a process calls at startup with everything it declares: either the registry matches the
    /// deployment or none of it moved. Each entry is an [`upsert_schedule`](Self::upsert_schedule),
    /// so the definitions land and the runtime state survives.
    ///
    /// **Runtime state is taken at face value**, not refused and not normalised: a `status` or
    /// `last_fired_at` seeds a fresh row and is dropped by the conflict clause on an existing one,
    /// so re-applying cannot resume a schedule an operator paused. Whether a *declaration* should
    /// carry either is a question for whoever builds one, not for the layer that stores it.
    ///
    /// **No step, unlike its siblings.** This is a startup call, made before the process runs any
    /// workflow.
    async fn apply_schedules(&self, schedules: &[NewSchedule<'_>]) -> Result<(), Error>;

    /// Reads one schedule, or `None` if there is no such name.
    ///
    /// Unscoped: a schedule name addresses a row across every application sharing the database,
    /// so this is an identity read.
    ///
    /// `caller` names the workflow step this runs as, when a workflow is doing it. Given one, the
    /// read and its step checkpoint **commit together**, and a replay returns what the first run
    /// saw rather than reading again — see [`create_schedule`](Self::create_schedule) for the
    /// shape.
    ///
    /// A workflow that branches on a schedule must see the same schedule on replay, whatever an
    /// operator changed in between, which is why a read records a step at all.
    async fn get_schedule(
        &self,
        name: &str,
        caller: Option<StepCaller<'_>>,
    ) -> Result<Option<ScheduleRecord>, Error>;

    /// Reads the schedules matching a filter.
    ///
    /// A search, so [`ScheduleFilter::app_scope`] defaults to this handle's own plus the
    /// unclaimed rather than to every application's.
    ///
    /// `caller` names the workflow step this runs as, when a workflow is doing it. Given one, the
    /// read and its step checkpoint **commit together**, and a replay returns what the first run
    /// saw rather than reading again — see [`create_schedule`](Self::create_schedule) for the
    /// shape.
    async fn list_schedules(
        &self,
        filter: &ScheduleFilter<'_>,
        caller: Option<StepCaller<'_>>,
    ) -> Result<Vec<ScheduleRecord>, Error>;

    /// Changes a registered schedule's definition.
    ///
    /// [`Error::NotRegistered`] if the name matches nothing, including when the update itself is
    /// empty — a typo should not read as success.
    ///
    /// `caller` names the workflow step this runs as, when a workflow is doing it. Given one, the
    /// write and its step checkpoint **commit together**, and a replay returns what the first run
    /// decided rather than doing it again — see [`create_schedule`](Self::create_schedule) for
    /// the shape.
    async fn update_schedule(
        &self,
        name: &str,
        update: &ScheduleUpdate<'_>,
        caller: Option<StepCaller<'_>>,
    ) -> Result<(), Error>;

    /// Pauses or resumes a schedule.
    ///
    /// One method for both directions: pausing and resuming are the same write with a different
    /// status.
    ///
    /// [`Error::NotRegistered`] if the name matches nothing, so a misspelled name does not report
    /// a success an operator cannot tell from a schedule that is now paused. Raising is the
    /// recoverable direction: a layer above can swallow an error it does not want, and no layer
    /// above can manufacture one this layer never raised.
    ///
    /// `caller` names the workflow step this runs as, when a workflow is doing it. Given one, the
    /// write and its step checkpoint **commit together**, and a replay returns what the first run
    /// decided rather than doing it again — see [`create_schedule`](Self::create_schedule) for
    /// the shape.
    ///
    /// Pausing and resuming record **different step names**, so a replay of one is never mistaken
    /// for the other.
    async fn set_schedule_status(
        &self,
        name: &str,
        status: ScheduleStatus,
        caller: Option<StepCaller<'_>>,
    ) -> Result<(), Error>;

    /// Records when a schedule last fired.
    ///
    /// Written by the scheduler after each firing, and read back to decide where a backfill
    /// resumes. **Silent when the name matches nothing**, unlike the writes above: the scheduler
    /// races an operator's delete, and a schedule removed between firing and this write is a
    /// benign outcome rather than an error the loop has to absorb.
    ///
    /// The column is **text, not epoch milliseconds** — the one time column in the schema that is —
    /// so this takes an instant and formats it, rather than taking a string and trusting the caller
    /// to have picked a spelling the others read. The SDKs sharing the database each write their
    /// own ISO 8601 spelling; [`Timestamp::to_iso8601`](types::Timestamp::to_iso8601) writes UTC
    /// as RFC 3339, with a bare `Z` and a fraction only when there is one, trailing zeros trimmed.
    ///
    /// [`ScheduleRecord::last_fired_at`](types::ScheduleRecord::last_fired_at) is an instant too,
    /// read through [`Timestamp::parse_iso8601`](types::Timestamp::parse_iso8601), which accepts
    /// every one of those spellings. A stored value that is not an instant at all is
    /// [`Error::Malformed`] rather than silently a schedule that never fired — the same treatment
    /// an unrecognised schedule status gets, since both mean the row holds something this build
    /// cannot read.
    ///
    /// **No step, unlike its siblings**, and for the same reason it is silent about a missing row:
    /// the scheduler loop writes this after every firing, and a loop is not a workflow step.
    ///
    /// **An unconditional write by name**, which leaves two races open. A loop still running for a
    /// schedule that was deleted and created again under the same name writes the new schedule's
    /// progress, because the name is all it matches on. And the last writer wins, so an executor
    /// that stalls between firing a tick and recording it can move the value back behind a tick a
    /// peer has since fired — the next automatic backfill then walks those ticks again, and only
    /// the deterministic run ids keep them from running twice. Keying the write by `schedule_id`
    /// and refusing to move it backwards would close both. The write stays unconditional and
    /// keyed by name because the row is shared by every executor that fires the schedule, and they
    /// must all agree on how it is written.
    async fn update_schedule_last_fired_at(
        &self,
        name: &str,
        last_fired_at: Timestamp,
    ) -> Result<(), Error>;

    /// Tries to take the lock one of an application's processes holds to run `job_name`, and
    /// holds it until the returned handle is released or dropped. `None` when another process
    /// holds it.
    ///
    /// The lock is named for this handle's schema, its application name (or none) and `job_name`,
    /// so every executor of one application contends for the same lock.
    ///
    /// **Held in an idle transaction.** If the holder freezes, the database ends its session after
    /// `idle_timeout` and the lock is free again; a holder that is alive keeps it by calling
    /// [`renew`](BackgroundJobLock::renew) more often than that. The transaction takes no
    /// snapshot, so holding it delays neither vacuum nor a concurrent index build.
    ///
    /// Takes one connection from the pool for as long as the lock is held. Not retried: the
    /// caller tries again on its next pass.
    ///
    /// **CockroachDB grants every advisory lock**, so there the lock is always taken and excludes
    /// nothing.
    async fn take_background_job_lock(
        &self,
        job_name: &str,
        idle_timeout: Duration,
    ) -> Result<Option<Box<dyn BackgroundJobLock>>, Error>;

    /// Removes a schedule from the registry.
    ///
    /// Silent if the name matches nothing. Workflows the schedule already fired are ordinary
    /// workflows and are untouched.
    ///
    /// `caller` names the workflow step this runs as, when a workflow is doing it. Given one, the
    /// write and its step checkpoint **commit together**, and a replay returns what the first run
    /// decided rather than doing it again — see [`create_schedule`](Self::create_schedule) for
    /// the shape.
    async fn delete_schedule(
        &self,
        name: &str,
        caller: Option<StepCaller<'_>>,
    ) -> Result<(), Error>;

    /// Gives `new_name` ownership of the rows a [`RenameFrom`] selects.
    ///
    /// **The application being renamed must be stopped**, or its own dequeues race this and
    /// re-claim rows behind it. Nothing here can enforce that.
    ///
    /// Two phases, and the split is the design. Queues, schedules, versions and **active**
    /// workflows (`PENDING`, `ENQUEUED`, `DELAYED`, `SUSPENDED`) move in one transaction, because
    /// a half-renamed application dequeues work whose version row it can no longer see. The other
    /// workflows and their steps then move in batches: they can be an entire history, and they
    /// scope only observability and garbage collection, so they may lag without anything
    /// observing a half-renamed state. A workflow in a status this build does not know is not
    /// active, so it moves in the batches; this build does not dequeue or sweep it.
    ///
    /// Re-running after a failure resumes rather than restarting — every statement is an idempotent
    /// re-own, and the batches are key ranges rather than offsets.
    ///
    /// `new_name` must satisfy [`types::is_valid_application_name`], and must differ from the name
    /// being renamed.
    async fn rename_application(
        &self,
        source: RenameFrom<'_>,
        new_name: &str,
        batching: RenameBatching,
    ) -> Result<ApplicationRowCounts, Error>;

    /// Records that a step started a child workflow.
    ///
    /// A step row with a `child_workflow_id` and no result: the child's outcome lives on the
    /// child's own row, and duplicating it here would give a replay two places to disagree.
    ///
    /// **Not a call through [`record_step`](Self::record_step)**, because the two
    /// resolve a duplicate write differently. That one compares the completion time; this one
    /// compares the **child id**, since the timestamp here spans only the launch and a retry
    /// would stamp a new one — while the child id it is recording is necessarily the same. A
    /// *different* child at the same position is nondeterminism in the parent, and is reported
    /// as [`Error::StepNondeterminism`].
    ///
    /// **A checkpoint**, so a failure of it is never the caller's answer: one that would
    /// otherwise read as an answer comes back as [`Error::Unrecorded`], a signal, since nothing
    /// recorded it.
    async fn record_child_workflow(
        &self,
        parent_workflow_id: &str,
        child_workflow_id: &str,
        step_id: i32,
        step_name: &str,
        started_at: Option<Timestamp>,
        owner_xid: &str,
    ) -> Result<(), Error>;

    /// Reads back a recorded child-workflow await, or `None` if the parent has not got this far.
    ///
    /// The replay gate for [`record_child_result`](Self::record_child_result), and the reason a
    /// parent that already learned its child's outcome does not wait for it a second time. It takes
    /// no step name for the same reason that one does not.
    ///
    /// Provided rather than implemented: it is [`check_step`](Self::check_step) under a name that
    /// is stored contract rather than a backend's to choose, so a backend has nothing of its own to
    /// add and no opportunity to disagree about the name.
    async fn check_child_result(
        &self,
        parent_workflow_id: &str,
        step_id: i32,
    ) -> Result<Option<StepRecord>, Error> {
        self.check_step(parent_workflow_id, step_id, step_names::GET_RESULT)
            .await
    }

    /// Records what a child workflow returned, as a step of the parent that awaited it.
    ///
    /// **The parent's second checkpoint for one child.** The first — `record_child_workflow` —
    /// records the *launch* and deliberately carries no result, because the child's outcome lives
    /// on the child's own row. This one records that the parent *observed* that outcome, which is
    /// a different fact and one only the parent can state: it is what lets a replayed parent
    /// continue from a value it already has instead of waiting on a workflow that may since have
    /// been forked, deleted, or restarted.
    ///
    /// Unlike its sibling, this **is** [`record_step`](Self::record_step) with a child id attached,
    /// and it resolves a duplicate write the same way — by comparing the completion timestamp. It
    /// is a separate method only so the child id stays off that signature, which every ordinary
    /// step would then pass `None` to.
    ///
    /// The step name is not a parameter: an awaited child is always recorded as
    /// [`GET_RESULT`](crate::sysdb::types::step_names::GET_RESULT), which is the name
    /// [`check_child_result`](Self::check_child_result) reads back, so a caller that could choose
    /// would only be choosing wrong.
    ///
    /// **A checkpoint**, so a failure of it is never the caller's answer: one that would
    /// otherwise read as an answer comes back as [`Error::Unrecorded`], a signal, since nothing
    /// recorded it.
    #[allow(clippy::too_many_arguments)]
    async fn record_child_result(
        &self,
        parent_workflow_id: &str,
        step_id: i32,
        child_workflow_id: &str,
        outcome: Outcome<'_>,
        serialization: Option<&str>,
        timing: Option<StepTiming>,
        owner_xid: &str,
    ) -> Result<(), Error>;
}

/// A held lock from [`take_background_job_lock`](SystemDatabase::take_background_job_lock).
///
/// Dropping it releases the lock too, once its connection goes back to the pool; release it
/// explicitly to know it is done.
#[async_trait]
pub trait BackgroundJobLock: Send {
    /// Keeps the lock for another idle timeout, in place, so it is never free between two holds.
    ///
    /// Fails when the database has already ended the session, and with it the lock.
    async fn renew(&mut self) -> Result<(), Error>;

    /// Gives the lock up. A failure means the session is already gone, and the lock with it, so it
    /// is logged rather than returned.
    async fn release(self: Box<Self>);
}
