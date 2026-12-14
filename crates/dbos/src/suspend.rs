//! Suspend mode: a wait that ends the execution and leaves the workflow `SUSPENDED` in the
//! database, holding no task and no queue slot, until what it waits for arrives.
//!
//! [`recv_suspend`](crate::recv_suspend), [`sleep_suspend`](crate::sleep_suspend),
//! [`result_suspend`](crate::WorkflowHandle::result_suspend) and
//! [`select_workflow_suspend`](crate::select_workflow_suspend) record what
//! [`recv`](crate::recv), [`sleep`](crate::sleep()), [`result`](crate::WorkflowHandle::result) and
//! [`select_workflow`](crate::select_workflow()) do, then suspend the workflow where those would
//! wait. The execution ends with [`Error::WorkflowSuspended`] and records no outcome. A message on
//! the awaited topic, the wait's end, or an awaited workflow's finish makes the workflow due; the
//! background jobs re-enqueue it, and the next execution replays up to the same call, which then
//! finds the message, its time up, or the finished workflow.
//!
//! A Transact Enterprise feature, turned on by [`Config::suspend_mode`]: the enterprise crate
//! supplies the transactions, as a [`SuspendBackend`](crate::enterprise::SuspendBackend), and this
//! crate the durable calls around them.

use std::future::Future;
use std::pin::Pin;
use std::task::Poll;
use std::time::Duration;

use crate::checkpoint::PendingStep;
use crate::context::Ctx;
use crate::enterprise::SuspendBackend;
use crate::sysdb::postgres::{WAIT_FIRST_SUSPEND_KEY, result_suspend_key};
use crate::sysdb::types::{Timestamp, WorkflowOwner};
use crate::{Config, Enterprise, Error, Result};

/// The longest sleep that waits in memory: re-enqueueing costs a pass of the background jobs and a
/// dequeue, which is more than the sleep.
pub(crate) const LONGEST_SLEEP_IN_MEMORY: Duration = Duration::from_secs(1);

/// The enterprise crate that builds the [`SuspendBackend`](crate::enterprise::SuspendBackend), when
/// suspend mode is on.
pub(crate) fn enterprise(config: &Config) -> Result<Option<Enterprise>> {
    if !config.suspend_mode {
        return Ok(None);
    }
    // The entitlement check passes on DBOS Cloud without the crate.
    config
        .enterprise
        .clone()
        .map(Some)
        .ok_or_else(|| crate::enterprise::missing_crate(crate::entitlements::SUSPEND.description))
}

/// The refusal of `operation` with suspend mode off.
pub(crate) fn suspend_mode_off<E>(operation: &'static str) -> Error<E> {
    Error::Config(format!(
        "`{operation}` needs suspend mode, a Transact Enterprise feature: set `suspend_mode` in \
         the Config"
    ))
}

/// What a workflow suspends on. The times are on the database's clock.
pub(crate) enum Wait<'a> {
    /// A message on this topic, or the deadline.
    Message {
        topic: Option<&'a str>,
        deadline: Timestamp,
    },
    /// This instant.
    Sleep { until: Timestamp },
    /// The first of these workflows to finish. Repeats and the waiting workflow's own id are left
    /// out; what is left may be empty, and then there is nothing to suspend on.
    Result { awaited: &'a [&'a str] },
}

/// Suspends `ctx`'s workflow on `wait`, answering with the error that ends its execution, or `None`
/// where it does not suspend: a message is there to receive, an awaited workflow has finished or
/// has no row, or a wait on results names no workflow but the waiting one.
///
/// Suspending gives up the execution's ownership of the workflow, so a child's start the body began
/// and dropped is waited for first: its write would otherwise be refused, with nobody to see it.
pub(crate) async fn suspend<E>(
    ctx: &Ctx,
    backend: &dyn SuspendBackend,
    wait: Wait<'_>,
) -> crate::Result<Option<Error<E>>, E> {
    ctx.starts().drained().await;
    let owner = WorkflowOwner {
        workflow_id: ctx.workflow_id(),
        owner_xid: ctx.owner_xid(),
    };
    // The backend writes these and checks none of them, and the database would refuse a NUL on
    // every attempt. Each surface refuses one before it takes its step id; this is the backstop,
    // reported as theirs are.
    let refused = match &wait {
        Wait::Message { topic, .. } => crate::sysdb::types::refuse_nuls("topic", *topic),
        Wait::Sleep { .. } => Ok(()),
        Wait::Result { awaited } => {
            crate::sysdb::types::refuse_nuls("workflow_ids", awaited.iter().copied())
        }
    };
    refused.map_err(|error| Error::refused_argument("suspend", error))?;
    let suspended = match wait {
        Wait::Message { topic, deadline } => {
            let topic = topic.unwrap_or(crate::sysdb::NULL_TOPIC);
            backend.suspend_recv(owner, topic, deadline).await
        }
        Wait::Sleep { until } => backend.suspend_sleep(owner, until).await.map(|()| true),
        Wait::Result { awaited } => {
            let mut awaited: Vec<&str> = awaited
                .iter()
                .copied()
                .filter(|id| *id != ctx.workflow_id())
                .collect();
            awaited.sort_unstable();
            awaited.dedup();
            let suspend_key = match awaited.as_slice() {
                [] => return Ok(None),
                [only] => result_suspend_key(only),
                _ => WAIT_FIRST_SUSPEND_KEY.to_owned(),
            };
            backend.suspend_result(owner, &awaited, &suspend_key).await
        }
    };
    let suspended = match suspended {
        Ok(suspended) => suspended,
        // This execution no longer owns the workflow: the retry of a suspend whose commit was not
        // acknowledged finds it suspended already, or another execution has it. Either way this
        // one ends as a suspended one does, and a handle reads the outcome from the row. Adopting
        // it here instead, as a superseded execution's outcome write does, would keep the task
        // until the workflow finishes, which a suspended one may not do for hours.
        Err(crate::sysdb::Error::WorkflowConflict { .. }) => {
            tracing::debug!("this execution no longer owns the workflow; it ends here");
            ctx.set_suspended();
            return Ok(Some(Error::WorkflowSuspended {
                workflow_id: ctx.workflow_id().to_owned(),
            }));
        }
        // Not the call's answer: the wait is unfinished, and a replay suspends or waits again.
        Err(error) => return Err(Error::from_sysdb(error.unrecorded())),
    };
    Ok(suspended.then(|| {
        ctx.set_suspended();
        tracing::debug!("the workflow is suspended");
        Error::WorkflowSuspended {
            workflow_id: ctx.workflow_id().to_owned(),
        }
    }))
}

/// A wait that may suspend its workflow, has claimed its step ids, and has not run:
/// [`recv_suspend`](crate::recv_suspend), [`sleep_suspend`](crate::sleep_suspend),
/// [`result_suspend`](crate::WorkflowHandle::result_suspend) or
/// [`select_workflow_suspend`](crate::select_workflow_suspend).
///
/// **Not a [`PendingStep`], so [`select_step!`](crate::select_step) does not accept it.** Suspending
/// ends the execution, the race's other branches with it, and the workflow would then wait for this
/// branch alone.
///
/// ```compile_fail,E0308
/// # use std::time::Duration;
/// # async fn work() -> dbos::Result<()> { Ok(()) }
/// # async fn workflow(_: ()) -> dbos::Result<()> {
/// dbos::select_step! {
///     worked = dbos::step("work", work) => worked?,
///     slept = dbos::sleep_suspend(Duration::from_secs(60)) => slept?,
/// }
/// # }
/// ```
///
/// **Await it on its own.** `tokio::join!` and `tokio::select!` take any future, so the type can't
/// refuse them. A step still running beside this call can no longer record its result, so it runs
/// again when the workflow resumes. `join!` also keeps the suspended execution alive, with its queue
/// slot, until the step ends, and a message, or a finish of the workflow it awaits, can resume the
/// workflow meanwhile: the step's body then runs in both executions at once.
#[must_use = "a durable call that is not awaited never runs, and has still spent the step ids it \
              claimed; await it"]
pub struct PendingSuspend<'a, T, E = crate::EngineOnly>(PendingStep<'a, T, E>);

impl<'a, T, E> PendingSuspend<'a, T, E> {
    pub(crate) fn from_step(step: PendingStep<'a, T, E>) -> Self {
        Self(step)
    }

    /// The id this call claimed when it was written, or `None` if it was refused before it could.
    #[must_use]
    pub fn step_id(&self) -> Option<i32> {
        self.0.step_id()
    }
}

impl<T, E> Future for PendingSuspend<'_, T, E> {
    type Output = crate::Result<T, E>;

    fn poll(self: Pin<&mut Self>, cx: &mut std::task::Context<'_>) -> Poll<Self::Output> {
        // Every field is `Unpin`, so there is nothing here for pinning to protect.
        Pin::new(&mut self.get_mut().0).poll(cx)
    }
}

impl<T, E> std::fmt::Debug for PendingSuspend<'_, T, E> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("PendingSuspend").field(&self.0).finish()
    }
}
