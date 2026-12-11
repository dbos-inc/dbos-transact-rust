//! The smol backend: tasks on smol's global executor, timers from `async-io`.

use std::future::Future;

pub(super) fn spawn_detached<F>(task: F)
where
    F: Future<Output = ()> + Send + 'static,
{
    smol::spawn(task).detach();
}

/// Runs `work` on smol's blocking thread pool.
pub(super) async fn spawn_blocking<F, T>(work: F) -> T
where
    F: FnOnce() -> T + Send + 'static,
    T: Send + 'static,
{
    smol::unblock(work).await
}
