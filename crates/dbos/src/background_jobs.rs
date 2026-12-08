//! The background jobs: work one process of each application version does for every process of it.
//!
//! Every executor runs this loop, and whichever holds the background-jobs lock runs the jobs, once
//! per interval:
//!
//! - **Releasing delayed workflows.** A `DELAYED` row whose delay has expired becomes `ENQUEUED`,
//!   so the next dequeue finds it. See
//!   [`transition_delayed_workflows`](crate::sysdb::SystemDatabase::transition_delayed_workflows).
//! - **The workflow-timeout sweep.** It cancels the application's active workflows whose
//!   deadline has passed, whoever owns them and whichever active status they are in, so a
//!   workflow nobody is running still times out: an `ENQUEUED` or `DELAYED` child that inherited
//!   its parent's deadline, a workflow another executor suspended, or a `PENDING` workflow whose
//!   executor died. See
//!   [`cancel_timed_out_workflows`](crate::sysdb::SystemDatabase::cancel_timed_out_workflows).
//!   A workflow running in this process usually doesn't wait for the sweep: its own timer ends
//!   the body at the deadline, and the execution records the timeout itself once the database's
//!   clock agrees it has passed. Only when that clock hasn't yet does the execution wait for the
//!   sweep. See `run_until_deadline` and `time_out` in the workflow module.
//!
//! **One lock per application version**, so each version that is running has a holder, and the
//! newest code always runs the jobs; they tolerate two versions running them at once. The loop
//! records whether its process holds the lock in the executor's [`BackgroundLease`].
//!
//! **The holder keeps the lock in one idle transaction**, renewed in place between passes, so it
//! is never free while held. After [`HOLD`] it releases the lock and takes it again at once,
//! which gives a peer its chance; a holder that froze loses it to the transaction's idle timeout.
//! The others try again after about an interval. On CockroachDB, which grants every advisory lock,
//! every process holds it.
//!
//! A [`Role::Monitor`]: it outlives shutdown's drain, because a workflow still running may be
//! waiting on the sweep to record its timeout, and a draining holder is still the one its peers
//! wait on. It is aborted after the drain, which drops the held lock: its transaction rolls back as
//! its connection goes back to the pool, and a peer takes over within an interval.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

use tracing::Instrument;

use crate::dequeue::random_unit;
use crate::instance::Executor;
use crate::scheduler::catch_panic;
use crate::sysdb::{BackgroundJobLock, Error, SystemDatabase};
use crate::workflow::{Role, spawn_tracked};

/// How often the holder runs the jobs.
const DEFAULT_INTERVAL: Duration = Duration::from_secs(1);

/// How long a holder keeps one lock transaction before releasing the lock and taking it again.
const HOLD: Duration = Duration::from_secs(60);

/// How long the held lock may sit idle before the database ends the holder's session, releasing it.
const LOCK_IDLE_TIMEOUT: Duration = Duration::from_secs(5);

/// The most workflows one statement of the timeout sweep cancels. A full batch means more may be
/// waiting, so the sweep goes again at once.
const SWEEP_BATCH: i64 = 1000;

/// The interval [`set_interval`] chose, in milliseconds, or 0 for [`DEFAULT_INTERVAL`].
static INTERVAL_MS: AtomicU64 = AtomicU64::new(0);

/// Sets the interval every background-jobs loop started from now on runs at, in this process. For
/// tests, which would otherwise wait up to a second for each timeout or delay they check; zero
/// restores the default. Not public API: reached through `dbos::__private`.
pub fn set_interval(interval: Duration) {
    INTERVAL_MS.store(
        u64::try_from(interval.as_millis()).unwrap_or(u64::MAX),
        Ordering::Relaxed,
    );
}

/// The interval a loop started now runs at.
fn interval() -> Duration {
    match INTERVAL_MS.load(Ordering::Relaxed) {
        0 => DEFAULT_INTERVAL,
        ms => Duration::from_millis(ms),
    }
}

/// The background-jobs lock's job name for an application version: one lock per version.
pub(crate) fn lock_name(app_version: &str) -> String {
    format!("background_jobs.{app_version}")
}

type JobFuture = Pin<Box<dyn Future<Output = Result<(), Error>> + Send>>;

/// One job, run once per pass by the holder.
pub(crate) struct Job {
    /// What a failure is logged as.
    name: &'static str,
    run: Box<dyn Fn() -> JobFuture + Send + Sync>,
}

impl Job {
    pub(crate) fn new<F, Fut>(name: &'static str, run: F) -> Self
    where
        F: Fn() -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<(), Error>> + Send + 'static,
    {
        Self {
            name,
            run: Box::new(move || Box::pin(run())),
        }
    }
}

/// A set of jobs, the lock they run under, and the pace they run at.
pub(crate) struct BackgroundJobs {
    /// The lock's job name. See [`lock_name`].
    pub(crate) lock_name: String,
    /// How often the holder runs the jobs, and about how often the others try the lock.
    pub(crate) interval: Duration,
    /// How long one lock transaction is kept. See [`HOLD`].
    pub(crate) hold: Duration,
    /// How long the lock may sit idle before the database ends its session.
    pub(crate) idle_timeout: Duration,
    /// Run in this order on each pass.
    pub(crate) jobs: Vec<Job>,
}

/// Starts this executor's background-jobs loop: the delayed release and the timeout sweep, under
/// its version's lock, setting the executor's lease. Called once, by `launch`.
pub(crate) fn spawn(executor: Arc<Executor>) {
    let jobs = BackgroundJobs {
        lock_name: lock_name(executor.app_version()),
        interval: interval(),
        hold: HOLD,
        idle_timeout: LOCK_IDLE_TIMEOUT,
        jobs: vec![release_delayed(&executor), sweep_timeouts(&executor)],
    };
    spawn_tracked(
        &executor,
        Role::Monitor,
        "background jobs".to_owned(),
        {
            let executor = Arc::clone(&executor);
            async move {
                    .await;
            }
        }
        .instrument(tracing::info_span!("background_jobs")),
    );
}

/// Moves `DELAYED` workflows whose delay has expired to `ENQUEUED`.
fn release_delayed(executor: &Arc<Executor>) -> Job {
    let executor = Arc::clone(executor);
    Job::new("delayed_workflows", move || {
        let executor = Arc::clone(&executor);
        async move {
            let moved = executor.sysdb().transition_delayed_workflows().await?;
            if moved > 0 {
                tracing::debug!(workflows = moved, "delayed workflows are now enqueued");
            }
            Ok(())
        }
    })
}

/// Cancels the application's active workflows past their deadline, a batch at a time until a
/// batch comes back short.
fn sweep_timeouts(executor: &Arc<Executor>) -> Job {
    let executor = Arc::clone(executor);
    Job::new("workflow_timeout", move || {
        let executor = Arc::clone(&executor);
        async move {
            loop {
                let cancelled = executor
                    .sysdb()
                    .cancel_timed_out_workflows(SWEEP_BATCH)
                    .await?;
                for workflow_id in &cancelled {
                    tracing::debug!(
                        workflow_id,
                        "the workflow exceeded its deadline and is cancelled"
                    );
                }
                if (cancelled.len() as i64) < SWEEP_BATCH {
                    return Ok(());
                }
            }
        }
    })
}

impl BackgroundJobs {
    /// Tries the lock, holding it and running the jobs while it has it, until the task is aborted.
    ///
    /// A failed take or a lost lock is logged and tried again after about an interval, jittered
    /// so that processes started together do not try together forever. A holder whose hold ended
    /// tries again at once, and so keeps the jobs unless a peer was quicker.
        loop {
            let held = match sysdb
                .take_background_job_lock(&self.lock_name, self.idle_timeout)
                .await
            {
                Ok(Some(lock)) => {
                    match self.hold(lock).await {
                        Ok(()) => true,
                        Err(error) => {
                            tracing::warn!(
                                lock = self.lock_name,
                                %error,
                                "lost the background jobs' lock"
                            );
                            false
                        }
                    }
                }
                Ok(None) => {
                    false
                }
                Err(error) => {
                    tracing::warn!(
                        lock = self.lock_name,
                        %error,
                        "could not take the background jobs' lock"
                    );
                    false
                }
            };
            if !held {
                crate::rt::sleep(self.interval.mul_f64(0.9 + 0.2 * random_unit())).await;
            }
        }
    }

    /// Runs the jobs once per interval while holding `lock`, renewing it before each next pass,
    /// until the hold has lasted [`hold`](Self::hold); then releases it. Fails, releasing it,
    /// when a renewal fails.
    async fn hold(&self, mut lock: Box<dyn BackgroundJobLock>) -> Result<(), Error> {
        let hold_until = crate::rt::now() + self.hold;
        let outcome = loop {
            // Timed from the pass's start, so slow jobs cannot shorten the interval.
            let started = crate::rt::now();
            for job in &self.jobs {
                // A panic is that job's failure too, so it costs neither the jobs after it nor the
                // loop.
                match catch_panic(async { (job.run)().await }).await {
                    Ok(Ok(())) => {}
                    Ok(Err(error)) => {
                        tracing::warn!(job = job.name, %error, "a background job failed");
                    }
                    Err(detail) => {
                        tracing::warn!(job = job.name, "a background job failed: it {detail}");
                    }
                }
            }
            let elapsed = crate::rt::now().saturating_duration_since(started);
            crate::rt::sleep(self.interval.saturating_sub(elapsed)).await;
            if crate::rt::now() >= hold_until {
                break Ok(());
            }
            if let Err(error) = lock.renew().await {
                break Err(error);
            }
        };
        lock.release().await;
        outcome
    }
}

