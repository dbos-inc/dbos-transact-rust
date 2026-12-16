//! Named points in production code where a test can run something or make a call fail.
//!
//! **For this workspace's tests, and not public API.** It is compiled only with the `test-hooks`
//! feature, which this crate's own tests turn on through a self dev-dependency, and with it off
//! every point is a macro that expands to nothing, so an application build carries no registry and
//! no check. There is no semver promise on anything here.
//!
//! A *point* is a named place in the code, such as the moment after a step's commit. A test
//! registers a hook for a point and a *scope*, and the code calls [`hit`] there:
//!
//! - **Run something at the point**, through [`on`]: an async closure, so it can make a management
//!   call, run SQL, or wait on a `Notify` to hold a transaction open while the test does something
//!   else. This is how a race is made to happen on purpose.
//! - **Make the call fail once**, through [`fail_once`]. A point after a commit that returns a
//!   retryable error is a *lost acknowledgement*: the write landed, the caller was told it did not,
//!   and the retry has to find its own work already there.
//!
//! **Scoped, so tests that share a binary do not share a hook.** The scope is what the point is
//! about, usually a workflow id or a queue name. The registry is per process while every test has
//! a database of its own, so **two tests that use the same id are two tests under one scope**: a
//! hook set for one fires in the other, whichever database it is running against. Name a hooked
//! scope uniquely, with a random suffix, and do not reuse an id the suite uses elsewhere (`wf-1`
//! and `wf-caller` are everywhere). A point hit under a scope nobody registered returns at once.
//! Registering the same point and scope twice panics, which catches two hooks colliding but not a
//! hook colliding with a test that has none.
//!
//! **A hook holds what the point holds.** Points sit between statements, and a few may sit inside
//! an open transaction, where a hook that waits holds a pool connection (the test pool has five)
//! and one that manages a row the transaction has locked waits for it forever. A hook on `on` runs
//! on every hit, so one that reaches its own point and scope recurses.
//!
//! **Cleared by the guard.** Registering returns a [`Guard`] that removes the hook when it drops,
//! including when the test panics, so a failed test cannot leave one behind for the next.

use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use crate::sysdb::Error;

/// Where each point is in the code. A hook runs *at* the point, so what it can see is what is
/// true there.
pub mod points {
    /// In `init_workflow`, inside its transaction, after the parent's owner check and **before**
    /// the insert. Scope: the workflow id.
    ///
    /// Failing here fails the start. A child start records only a refusal for its id or its
    /// deduplication key at its parent's step.
    pub const INIT_WORKFLOW: &str = "init_workflow";

    /// In `init_workflow`, **after** the transaction that inserts the workflow has committed, and
    /// before the call returns. Scope: the workflow id.
    ///
    /// Failing here with a retryable error loses the acknowledgement of a commit that landed: the
    /// retry presents the same creator token, finds its own row, and must not be refused.
    pub const INIT_WORKFLOW_COMMIT: &str = "init_workflow_commit";

    /// In `send_message` and `send_messages`, inside the send's transaction, after the owner
    /// check and the replay check and **before** the insert. Scope: each message's destination
    /// id.
    ///
    /// Failing here fails the send. Only a missing destination is recorded at the step of a send
    /// from a workflow.
    pub const SEND_MESSAGES: &str = "send_messages";

    /// In `get_deduplication_key_holder`, before the read. Scope: the deduplication id.
    ///
    /// Failing here fails a child start that joins the key's holder, with nothing recorded.
    pub const DEDUPLICATION_KEY_HOLDER: &str = "deduplication_key_holder";

    /// In `checkpoint_sleep`, inside the sleep's transaction, after the owner check and **before**
    /// the replay check. Scope: the sleeping workflow's id.
    ///
    /// Failing here fails the sleep, with nothing recorded. A `recv` or `get_event` from a workflow
    /// checkpoints its deadline here too, and fails the same way.
    pub const CHECKPOINT_SLEEP: &str = "checkpoint_sleep";

    /// In `set_event`, inside the write's transaction, after the owner check and the replay check
    /// and **before** the write. Scope: the publishing workflow's id.
    ///
    /// Failing here fails the write, with nothing recorded.
    pub const SET_EVENT: &str = "set_event";

    /// In `recv`, at each look for a waiting message, **before** the read. Scope: the receiving
    /// workflow's id.
    ///
    /// Failing here fails the receive, with nothing recorded.
    pub const RECV_POLL: &str = "recv_poll";

    /// In `recv`, inside the take's transaction, **after** the message is marked consumed and
    /// before the step is recorded. Scope: the receiving workflow's id.
    ///
    /// Failing here fails the receive and rolls the consume back, with nothing recorded.
    pub const RECV_TAKE: &str = "recv_take";

    /// In `get_event`, at each look for the event, **before** the read. Scope: the id of the
    /// workflow whose event is read.
    ///
    /// Failing here fails the read, with nothing recorded.
    pub const GET_EVENT_POLL: &str = "get_event_poll";

    /// In `enqueue_workflows`, inside the batch's transaction, **after** it has inserted its rows
    /// and **before** it commits. Scope: each workflow id of the batch. Failing here rolls the
    /// batch back.
    pub const ENQUEUE_WORKFLOWS: &str = "enqueue_workflows";

    /// In `enqueue_workflows`, **after** the batch's transaction has committed. Scope: each
    /// workflow id of the batch. Failing here with a retryable error loses the acknowledgement of
    /// a batch that landed.
    pub const ENQUEUE_WORKFLOWS_COMMIT: &str = "enqueue_workflows_commit";

    /// In `record_step`, inside the transaction, after the owner check and **before** the record.
    /// Scope: the workflow id. Failing here rolls the record back.
    pub const STEP_RECORD: &str = "step_record";

    /// In `record_step`, **after** the transaction that records the step has committed, and before
    /// the call returns. Scope: the workflow id.
    ///
    /// Failing here loses the acknowledgement of a recorded step: the retry records the same step
    /// again and must find it identical rather than call it nondeterminism.
    pub const STEP_COMMIT: &str = "step_commit";

    /// In `set_event`, the receive's take, `get_event`'s record and a workflow-level
    /// `write_stream` or `close_stream`, **after** the primitive's work and **before** its step
    /// record and commit. Scope: the calling workflow's id. Failing here rolls the work back.
    pub const PRIMITIVE_RECORD: &str = "primitive_record";

    /// In the send, the receive's take and `write_stream` or `close_stream`, **after** the
    /// transaction has committed, and before the call returns. Scope: the calling workflow's id.
    /// Failing here stands in for a lost or ambiguous commit acknowledgement.
    pub const PRIMITIVE_COMMIT: &str = "primitive_commit";

    /// In `record_workflow_outcome`, **after** the outcome is written and **before** its
    /// transaction commits. Scope: the workflow id. Failing here rolls the outcome back, so the
    /// workflow stays `PENDING`.
    pub const WORKFLOW_OUTCOME: &str = "workflow_outcome";

    /// In `record_workflow_outcome`, **after** the transaction that records the outcome has
    /// committed, and before the call returns. Scope: the workflow id. Failing here stands in for a
    /// lost or ambiguous commit acknowledgement.
    pub const WORKFLOW_OUTCOME_COMMIT: &str = "workflow_outcome_commit";

    /// In `check_step` and the step runners (`run_transactional_step`,
    /// `run_single_statement_step`), **after** the step check and **before** anything else runs.
    /// Scope: the calling workflow's id. Failing here stands in for the check failing.
    pub const STEP_CHECK: &str = "step_check";

    /// In the step runners, **after** the transaction that holds the work and its record has
    /// committed, and before the call returns. Scope: the calling workflow's id. Failing here
    /// stands in for a lost or ambiguous commit acknowledgement: the work and its record are in,
    /// but the caller hears a failure.
    pub const STEP_RUNNER_COMMIT: &str = "step_runner_commit";

    /// In `await_first_workflow_id`, **before** each poll of the awaited set. Scope: each workflow
    /// id awaited. Failing here stands in for the poll failing.
    pub const AWAIT_FIRST_WORKFLOW: &str = "await_first_workflow";

    /// In `write_stream`, inside its transaction, **after** the owner check and the replay check
    /// and **before** the write. Scope: the writing workflow's id. Failing here rolls the write
    /// back, with nothing recorded.
    pub const WRITE_STREAM: &str = "write_stream";

    /// In `await_workflow_result`, **before** each poll of the awaited workflow's row. Scope: the
    /// awaited workflow's id. Failing here stands in for the poll failing.
    pub const AWAIT_WORKFLOW_RESULT: &str = "await_workflow_result";

    /// In `rewind_workflows`, inside the batch's transaction, **after** the status read has locked
    /// and passed every workflow of the batch and **before** this workflow's statements run.
    /// Scope: the workflow id, hit once per workflow, in id order.
    ///
    /// Failing here at a later workflow's turn fails the batch after the earlier ones have been
    /// rewound inside the transaction. The transaction is open, holds a pool connection, and
    /// holds every row of the batch `FOR NO KEY UPDATE`, so a hook must not write one from another
    /// connection: it would wait on the rewind that is waiting on it.
    pub const REWIND_WORKFLOWS: &str = "rewind_workflows";

    /// In `start_queued_workflows`, **after** the claim has selected and locked the rows it will
    /// start and **before** it marks them `PENDING`. Scope: the queue name.
    ///
    /// The window two claimers race in: a hook that enqueues a head this claim cannot see, and
    /// claims it through another handle, makes two claimers pick different heads.
    ///
    /// The claim's transaction is open here and holds a pool connection, its row locks, and the
    /// claim lock when it took one, so a hook must not manage the rows it selected.
    pub const QUEUE_CLAIM: &str = "queue_claim";

    /// In `start_queued_workflows` and in each batch of the partitioned sweep, **after** the claim
    /// that marked its rows `PENDING` has committed. Scope: the queue name.
    ///
    /// Failing here, with anything but a conflict, loses the acknowledgement of a claim that landed,
    /// and the call must return the rows it took.
    pub const QUEUE_CLAIM_COMMIT: &str = "queue_claim_commit";

    /// In the partitioned sweep, inside the transaction that finds the partitions to claim from and
    /// **before** it reads any. Scope: the queue name.
    ///
    /// Failing here fails the sweep, which runs this once and has claimed nothing.
    ///
    /// The transaction is open and holds a pool connection, and nothing else.
    pub const PARTITION_WALK: &str = "partition_walk";

    /// In the partitioned sweep, inside a batch's transaction and **before** it takes the batch's
    /// partition locks (on CockroachDB, which takes none, before it picks the heads). Scope: the
    /// queue name.
    ///
    /// The window before the locks: a head enqueued here, and claimed by another sweep, is one
    /// this batch must see when it picks its heads under the locks it is about to take.
    ///
    /// The batch's transaction is open and holds a pool connection, and nothing else yet.
    pub const PARTITION_LOCKS: &str = "partition_locks";

    /// In the partitioned sweep, inside a batch's transaction, **after** it has picked each held
    /// partition's head under that partition's lock and **before** it locks and claims them.
    /// Scope: the queue name.
    ///
    /// Two races land here. Another sweep that runs now finds these partitions' locks held, and
    /// passes them by. And a resume can change an `ENQUEUED` head's partition key without any
    /// partition lock, so the claim must drop a head that is no longer in the partition it was
    /// picked for.
    ///
    /// The batch's transaction is open, and holds a pool connection and the partition locks, but
    /// it has locked no row yet, so a hook may write the heads it picked without waiting on it.
    pub const PARTITION_CLAIM: &str = "partition_claim";
}

type HookFuture = Pin<Box<dyn Future<Output = Result<(), Error>> + Send>>;
type HookFn = Arc<dyn Fn() -> HookFuture + Send + Sync>;

struct Entry {
    hook: HookFn,
    fired: Arc<AtomicUsize>,
    /// Told apart from a later registration of the same key, so an old guard dropping cannot
    /// remove a newer hook.
    id: usize,
}

static REGISTRY: Mutex<Option<HashMap<(&'static str, String), Entry>>> = Mutex::new(None);
static NEXT_ID: AtomicUsize = AtomicUsize::new(0);
/// How many hooks are registered, read without the lock: the common case in a test binary is a
/// point hit while none is, and that should cost one load.
static REGISTERED: AtomicUsize = AtomicUsize::new(0);

fn registry() -> std::sync::MutexGuard<'static, Option<HashMap<(&'static str, String), Entry>>> {
    // A hook that panicked poisons nothing worth keeping: the map is only ever inserted into,
    // removed from and cloned out of.
    REGISTRY
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// Removes its hook when dropped.
#[must_use = "the hook is removed as soon as the guard drops"]
pub struct Guard {
    key: (&'static str, String),
    id: usize,
    fired: Arc<AtomicUsize>,
}

impl Guard {
    /// How many times the point has been hit under this scope while the hook was set.
    ///
    /// What a test asserts to know the point was reached at all, as Java's tests check that the
    /// one-shot exception was taken.
    pub fn fired(&self) -> usize {
        self.fired.load(Ordering::SeqCst)
    }
}

impl Drop for Guard {
    fn drop(&mut self) {
        // The removed entry is dropped *after* the lock is released. Dropping it drops the hook's
        // closure, and one that owns another hook's guard would drop that guard here, which locks
        // the registry again: a deadlock, on a mutex that is not reentrant.
        let removed = {
            let mut registry = registry();
            match registry.as_mut() {
                Some(map) if map.get(&self.key).is_some_and(|entry| entry.id == self.id) => {
                    REGISTERED.fetch_sub(1, Ordering::SeqCst);
                    map.remove(&self.key)
                }
                _ => None,
            }
        };
        drop(removed);
    }
}

/// Runs `hook` each time `point` is hit under `scope`, until the returned guard drops.
///
/// The hook's error, if it returns one, is what the point returns, so it becomes the error of the
/// call under test.
///
/// # Panics
///
/// If a hook is already set for this point and scope.
pub fn on<F, Fut>(point: &'static str, scope: impl Into<String>, hook: F) -> Guard
where
    F: Fn() -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Result<(), Error>> + Send + 'static,
{
    let hook: HookFn = Arc::new(move || Box::pin(hook()));
    register(point, scope.into(), hook)
}

/// Makes `point` return `error` the first time it is hit under `scope`, and nothing after.
///
/// With a retryable backend error at a point after a commit, this is a lost acknowledgement.
pub fn fail_once(point: &'static str, scope: impl Into<String>, error: Error) -> Guard {
    let error = Arc::new(Mutex::new(Some(error)));
    on(point, scope, move || {
        let error = Arc::clone(&error);
        async move {
            let taken = error
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .take();
            taken.map_or(Ok(()), Err)
        }
    })
}

fn register(point: &'static str, scope: String, hook: HookFn) -> Guard {
    let key = (point, scope);
    let fired = Arc::new(AtomicUsize::new(0));
    let id = NEXT_ID.fetch_add(1, Ordering::SeqCst);
    let mut registry = registry();
    let map = registry.get_or_insert_with(HashMap::new);
    assert!(
        !map.contains_key(&key),
        "a hook is already set for point `{}` under scope `{}`: two tests are sharing a name",
        key.0,
        key.1
    );
    map.insert(
        key.clone(),
        Entry {
            hook,
            fired: Arc::clone(&fired),
            id,
        },
    );
    REGISTERED.fetch_add(1, Ordering::SeqCst);
    Guard { key, id, fired }
}

/// Called by the code at a point. Returns at once when no hook is set for it under `scope`.
pub async fn hit(point: &'static str, scope: &str) -> Result<(), Error> {
    if REGISTERED.load(Ordering::SeqCst) == 0 {
        return Ok(());
    }
    // Cloned out so the lock is not held across the hook, which may take as long as a test wants.
    let found = registry()
        .as_ref()
        .and_then(|map| map.get(&(point, scope.to_owned())))
        .map(|entry| (Arc::clone(&entry.hook), Arc::clone(&entry.fired)));
    let Some((hook, fired)) = found else {
        return Ok(());
    };
    fired.fetch_add(1, Ordering::SeqCst);
    hook().await
}
