//! Retrying system database operations that failed for reasons that may pass.
//!
//! Every sysdb call is wrapped in this. The bargain: if DBOS loses its database connection,
//! everything pauses until the connection is recovered, trading availability for correctness.
//!
//! That trade is the point. A workflow engine whose durable state is briefly unreachable has
//! two choices: block, or report a failure that the caller will treat as a real outcome and act
//! on. Blocking is the only one that keeps the guarantee.
//!
//! # What is retried
//!
//! Classification lives with the backend, in [`BackendErrorKind`], because the evidence is
//! backend-specific. This module only acts on the verdict:
//!
//! - [`BackendErrorKind::Connection`] — retried until the database answers.
//! - [`BackendErrorKind::Conflict`] — replayed on a short schedule of its own, unless the call
//!   opts out. The database rolled the transaction back so a peer could commit, which makes the
//!   replay safe.
//! - [`BackendErrorKind::Permanent`], and every non-backend error, are returned immediately.
//!
//! [`Error::ConflictingWorkflow`] falls in the last group, and must: it is an answer, not a
//! failure, and retrying it would loop forever.
//!
//! # What must not go inside the closure
//!
//! Anything that identifies *this* attempt. The retried region runs more than once, so a value
//! generated inside it differs between runs — and if a commit acknowledgement was lost, the
//! second run will not recognise the first run's write. An owner identity, for instance, is
//! generated outside the retry loop, in case the commit acknowledgement gets lost.

use std::future::Future;
use std::time::Duration;

use super::{BackendErrorKind, Error};

/// How long to wait between attempts.
///
/// Two schedules, because the two failures that are retried clear on different timescales. A lost
/// connection waits for the database to come back: one second, doubling to a minute. A transaction
/// conflict is over as soon as the peer commits: 50 ms, doubling to two seconds. Neither has an
/// attempt limit: giving up would report a failure for work that only had to wait.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BackoffSettings {
    /// Wait before the second attempt after a connection failure.
    pub initial_backoff: Duration,
    /// Ceiling the connection backoff doubles up to.
    pub max_backoff: Duration,
    /// Wait before replaying the first conflict.
    pub conflict_initial_backoff: Duration,
    /// Ceiling the conflict backoff doubles up to.
    pub conflict_max_backoff: Duration,
}

impl Default for BackoffSettings {
    fn default() -> Self {
        Self {
            initial_backoff: Duration::from_secs(1),
            max_backoff: Duration::from_secs(60),
            conflict_initial_backoff: Duration::from_millis(50),
            conflict_max_backoff: Duration::from_secs(2),
        }
    }
}

/// How a handle retries: the backoff settings it was configured with, and which failures are
/// waited out, which the system database settles for itself.
#[derive(Debug, Clone)]
pub(crate) struct RetryPlan {
    backoff: BackoffSettings,
    /// Whether to replay transaction conflicts. Only a dequeue turns it off; see
    /// [`without_conflict_replay`](Self::without_conflict_replay).
    retry_conflicts: bool,
    /// Whether to wait out connection failures. Only a partitioned sweep's later batches turn it
    /// off; see [`without_connection_retry`](Self::without_connection_retry).
    retry_connections: bool,
}

impl RetryPlan {
    pub(crate) fn new(backoff: BackoffSettings) -> Self {
        Self {
            backoff,
            retry_conflicts: true,
            retry_connections: true,
        }
    }

    /// This, with conflict replay turned off and connection retries left as they are.
    ///
    /// For a dequeue, which expects to lose races to its peers: a `NOWAIT` lock another worker
    /// holds, or on CockroachDB a serialization failure. The poll loop's answer, to poll again
    /// later or skip the partition, is the right one, so the conflict has to reach it rather than
    /// be slept off underneath it.
    pub(super) fn without_conflict_replay(&self) -> Self {
        Self {
            retry_conflicts: false,
            ..self.clone()
        }
    }

    /// This, with connection failures returned rather than waited out.
    ///
    /// For a partitioned sweep's batches after the first. The earlier batches' claims are
    /// committed and reach dispatch only when the sweep returns, so a later batch that waited out
    /// a failure would hold them back for as long as it lasted; the next poll retries the rest.
    pub(super) fn without_connection_retry(&self) -> Self {
        Self {
            retry_connections: false,
            ..self.clone()
        }
    }
}

/// Runs `work` until it succeeds or fails for a reason that will not pass.
///
/// There is no attempt limit, for connection failures or for conflicts. Giving up would hand the
/// caller a failure for work that only had to wait: a workflow whose checkpoint write gave up
/// stops where it is and stays `PENDING` until recovery, where waiting would have let it go on.
/// The bound in practice is the caller: dropping this future stops the loop at the next await
/// point, so a shutdown or a timeout cancels it without needing a count.
///
/// `work` is `FnMut() -> Fut` rather than an async closure, because the returned future must be
/// `Send` — every caller is behind `#[async_trait]` — and `AsyncFnMut` has no way to say that
/// on stable. The practical consequence is that the future may not borrow from the closure, so
/// call sites capture shared references (which are `Copy`) into a `move ||` and a `move` block.
pub(crate) async fn with_retry<T, F, Fut>(
    plan: &RetryPlan,
    operation: &str,
    mut work: F,
) -> Result<T, Error>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<T, Error>> + Send,
{
    let settings = &plan.backoff;
    let mut backoff = settings.initial_backoff;
    let mut conflict_backoff = settings.conflict_initial_backoff;
    let mut attempt: u32 = 0;
    loop {
        let error = match work().await {
            Ok(value) => return Ok(value),
            Err(error) => error,
        };
        attempt += 1;
        let kind = match &error {
            Error::Backend(backend) => backend.kind,
            _ => return Err(error),
        };
        // Whether this retry is worth a warning, alongside how long it waits.
        let (delay, loud) = match kind {
            BackendErrorKind::Permanent => return Err(error),
            BackendErrorKind::Connection if !plan.retry_connections => return Err(error),
            BackendErrorKind::Connection => {
                let delay = jitter(backoff);
                backoff = (backoff * 2).min(settings.max_backoff);
                (delay, true)
            }
            BackendErrorKind::Conflict if !plan.retry_conflicts => return Err(error),
            BackendErrorKind::Conflict => {
                // A conflict is ordinary contention and usually clears within a replay or two,
                // so it is logged at debug. Once the backoff has reached its ceiling the call has
                // been losing for seconds, which is worth a warning: with no attempt limit, the
                // log is the only place a conflict that never clears shows up.
                let loud = conflict_backoff >= settings.conflict_max_backoff;
                let delay = jitter(conflict_backoff);
                conflict_backoff = (conflict_backoff * 2).min(settings.conflict_max_backoff);
                (delay, loud)
            }
        };
        let delay_ms = delay.as_millis() as u64;
        if loud {
            tracing::warn!(
                operation,
                attempt,
                delay_ms,
                error = %error,
                "system database operation failed; retrying"
            );
        } else {
            tracing::debug!(
                operation,
                attempt,
                delay_ms,
                error = %error,
                "system database operation lost a transaction conflict; replaying"
            );
        }
        crate::rt::sleep(delay).await;
    }
}

/// Spreads the backoff over `[0.5, 1.5)` of its nominal value.
///
/// Without this, every process that lost the same database comes back at the same instant and
/// knocks it over again.
///
/// The randomness comes from a v4 UUID rather than a random-number generator, because `uuid` is
/// already a dependency and drawing one number per retry does not justify another. Both reach
/// the same operating-system entropy source.
fn jitter(backoff: Duration) -> Duration {
    let bits = uuid::Uuid::new_v4().as_u128() as u32;
    // `[0.5, 1.5)`, from a uniform `[0, 1)`.
    let factor = 0.5 + f64::from(bits) / f64::from(u32::MAX).next_up();
    backoff.mul_f64(factor)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sysdb::BackendError;
    use std::sync::atomic::{AtomicU32, Ordering};

    fn backend_error(kind: BackendErrorKind) -> Error {
        Error::Backend(BackendError {
            message: "boom".to_owned(),
            sqlstate: None,
            kind,
        })
    }

    /// Backoff long enough to be visible if it were ever waited on, short enough that a test
    /// which does wait on it still finishes.
    fn fast() -> RetryPlan {
        let backoff = BackoffSettings {
            initial_backoff: Duration::from_millis(1),
            max_backoff: Duration::from_millis(4),
            conflict_initial_backoff: Duration::from_millis(1),
            conflict_max_backoff: Duration::from_millis(4),
        };
        RetryPlan::new(backoff)
    }

    #[tokio::test]
    async fn a_conflict_is_replayed_until_it_succeeds() {
        let calls = AtomicU32::new(0);
        let calls = &calls;
        let result = with_retry(&fast(), "test", move || async move {
            let seen = calls.fetch_add(1, Ordering::Relaxed) + 1;
            if seen < 3 {
                Err(backend_error(BackendErrorKind::Conflict))
            } else {
                Ok(seen)
            }
        })
        .await;
        assert_eq!(result.unwrap(), 3);
        assert_eq!(
            calls.load(Ordering::Relaxed),
            3,
            "should have failed twice before succeeding"
        );
    }

    #[tokio::test]
    async fn a_permanent_failure_is_returned_at_once() {
        let calls = AtomicU32::new(0);
        let calls = &calls;
        let result: Result<(), _> = with_retry(&fast(), "test", move || async move {
            calls.fetch_add(1, Ordering::Relaxed);
            Err(backend_error(BackendErrorKind::Permanent))
        })
        .await;
        assert!(result.is_err());
        assert_eq!(
            calls.load(Ordering::Relaxed),
            1,
            "a rejected statement must not be repeated"
        );
    }

    /// A conflicting workflow is an answer, not a failure. Retrying it would never terminate.
    #[tokio::test]
    async fn a_semantic_error_is_not_retried() {
        let calls = AtomicU32::new(0);
        let calls = &calls;
        let result: Result<(), _> = with_retry(&fast(), "test", move || async move {
            calls.fetch_add(1, Ordering::Relaxed);
            Err(Error::ConflictingWorkflow {
                workflow_id: "wf-1".to_owned(),
                detail: "different function".to_owned(),
            })
        })
        .await;
        assert!(matches!(result, Err(Error::ConflictingWorkflow { .. })));
        assert_eq!(calls.load(Ordering::Relaxed), 1);
    }

    /// With conflict replay off, the first conflict is the caller's to handle, while connection
    /// failures are still waited out.
    #[tokio::test]
    async fn without_conflict_replay_returns_the_first_conflict() {
        let plan = fast().without_conflict_replay();

        let calls = AtomicU32::new(0);
        let calls = &calls;
        let result: Result<(), _> = with_retry(&plan, "test", move || async move {
            calls.fetch_add(1, Ordering::Relaxed);
            Err(backend_error(BackendErrorKind::Conflict))
        })
        .await;
        assert!(result.is_err());
        assert_eq!(
            calls.load(Ordering::Relaxed),
            1,
            "the conflict was replayed"
        );

        let calls = AtomicU32::new(0);
        let calls = &calls;
        let result = with_retry(&plan, "test", move || async move {
            let seen = calls.fetch_add(1, Ordering::Relaxed) + 1;
            if seen < 3 {
                Err(backend_error(BackendErrorKind::Connection))
            } else {
                Ok(())
            }
        })
        .await;
        assert!(result.is_ok());
        assert_eq!(
            calls.load(Ordering::Relaxed),
            3,
            "connection retries stay on"
        );
    }

    /// The delay stays inside the advertised band, and never exceeds the ceiling.
    #[test]
    fn jitter_stays_within_half_and_one_and_a_half() {
        for _ in 0..1_000 {
            let d = jitter(Duration::from_millis(1_000));
            assert!(
                (500..1_500).contains(&d.as_millis()),
                "jittered delay {d:?} left the [0.5, 1.5) band",
            );
        }
    }
}
