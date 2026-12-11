//! Suspend mode: a wait that ends the execution and leaves the workflow `SUSPENDED` in the
//! database, holding no task and no queue slot, until what it waits for arrives.
//!
//! [`recv_suspend`](crate::recv_suspend) and [`sleep_suspend`](crate::sleep_suspend) record what
//! [`recv`](crate::recv) and [`sleep`](crate::sleep()) do, then suspend the workflow where those
//! would wait. The execution ends with [`Error::WorkflowSuspended`] and records no outcome. A
//! message on the awaited topic, or the wait's end, makes the workflow due; the background jobs
//! re-enqueue it, and the next execution replays up to the same call, which then finds the message
//! or finds its time up.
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

/// The workflow `operation` may suspend, or the refusal: outside a workflow, inside a step, or with
/// suspend mode off. Takes no step id, so a refused call moves no counter.
pub(crate) fn suspendable(operation: &'static str) -> Result<Ctx> {
    let Some(ctx) = Ctx::current() else {
        return Err(Error::NotInWorkflow {
            operation: operation.into(),
        });
    };
    if ctx.in_step() {
        return Err(Error::InsideStep {
            operation: operation.into(),
        });
    }
    if ctx.executor().suspend_backend().is_none() {
        return Err(Error::Config(format!(
            "`{operation}` needs suspend mode, a Transact Enterprise feature: set `suspend_mode` \
             in the Config"
        )));
    }
    Ok(ctx)
}

/// What a workflow suspends on.
pub(crate) enum Wait<'a> {
    /// A message on this topic, or the deadline.
    Message {
        topic: Option<&'a str>,
        deadline: Timestamp,
    },
    /// This instant.
    Sleep { until: Timestamp },
}

/// Suspends `ctx`'s workflow on `wait`, answering with the error that ends its execution, or `None`
/// where a message is already there to receive.
///
/// Suspending gives up the execution's ownership of the workflow, so a child's start the body began
/// and dropped is waited for first: its write would otherwise be refused, with nobody to see it.
pub(crate) async fn suspend<E>(ctx: &Ctx, wait: Wait<'_>) -> crate::Result<Option<Error<E>>, E> {
    let Some(backend) = ctx.executor().suspend_backend() else {
        unreachable!("a suspending call is refused with suspend mode off")
    };
    ctx.starts().drained().await;
    let owner = WorkflowOwner {
        workflow_id: ctx.workflow_id(),
        owner_xid: ctx.owner_xid(),
    };
    let suspended = match wait {
        Wait::Message { topic, deadline } => {
            let topic = topic.unwrap_or(crate::sysdb::NULL_TOPIC);
            backend.suspend_recv(owner, topic, deadline).await
        }
        Wait::Sleep { until } => backend.suspend_sleep(owner, until).await.map(|()| true),
    }
    // Not the call's answer: the wait is unfinished, and a replay suspends or waits again.
    .map_err(|error| Error::from_sysdb(error.unrecorded()))?;
    Ok(suspended.then(|| {
        tracing::debug!("the workflow is suspended");
        Error::WorkflowSuspended {
            workflow_id: ctx.workflow_id().to_owned(),
        }
    }))
}

/// A wait that may suspend its workflow, has claimed its step ids, and has not run:
/// [`recv_suspend`](crate::recv_suspend) or [`sleep_suspend`](crate::sleep_suspend).
///
/// **Not a [`PendingStep`], so [`select_step!`](crate::select_step) does not accept it.** Suspending
/// ends the execution, the race's other branches with it, and the workflow would then wait for this
/// branch alone.
///
/// ```compile_fail,E0308
/// # use std::time::Duration;
/// # async fn workflow(_: ()) -> dbos::Result<()> {
/// let mut branches = dbos::__private::Branches::<dbos::EngineOnly>::new();
/// branches.push(&dbos::sleep_suspend(Duration::from_secs(60)));
/// # Ok(()) }
/// ```
///
/// **Await it on its own.** `tokio::join!` and `tokio::select!` take any future, so the type can't
/// refuse them, but beside a call still running this one ends the execution under it: a step's
/// result can then not be recorded, and the step runs again when the workflow resumes.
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
