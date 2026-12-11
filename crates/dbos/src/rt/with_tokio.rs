//! The tokio backend: the one module allowed to call tokio for spawning and timers.

#![allow(clippy::disallowed_methods, clippy::disallowed_types)]

use std::future::Future;
use std::time::Instant;

use tokio::runtime::Handle;

/// The tokio runtime the caller is in, if it is in one.
pub(super) fn current() -> Option<Handle> {
    Handle::try_current().ok()
}

/// Whether the caller is in a tokio runtime, whose timers it can then use.
pub(super) fn available() -> bool {
    Handle::try_current().is_ok()
}

/// Spawns `task` on `runtime` and drops tokio's own handle, which detaches it.
pub(super) fn spawn_detached<F>(runtime: &Handle, task: F)
where
    F: Future<Output = ()> + Send + 'static,
{
    drop(runtime.spawn(task));
}

pub(super) async fn sleep_until(deadline: Instant) {
    tokio::time::sleep_until(deadline.into()).await;
}

/// Tokio's own, so that its cooperative budget cannot starve the timer; see `rt::timeout_at`.
pub(super) async fn timeout_at<F: Future>(
    deadline: Instant,
    future: F,
) -> Result<F::Output, super::Elapsed> {
    tokio::time::timeout_at(deadline.into(), future)
        .await
        .map_err(|_| super::Elapsed)
}

/// Tokio's clock, which a paused test clock moves; see `rt::now`.
pub(super) fn now() -> Instant {
    tokio::time::Instant::now().into_std()
}

/// Runs `work` on tokio's blocking pool, a panic in it resuming in the caller.
pub(super) async fn spawn_blocking<F, T>(runtime: &Handle, work: F) -> T
where
    F: FnOnce() -> T + Send + 'static,
    T: Send + 'static,
{
    match runtime.spawn_blocking(work).await {
        Ok(output) => output,
        Err(error) => std::panic::resume_unwind(error.into_panic()),
    }
}
