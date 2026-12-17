//! Catching a panic out of a future or a call, and reading what it said.

use std::any::Any;
use std::future::Future;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::task::Poll;

/// Runs the future `work`, with a panic out of it as its payload. One that panicked is dropped,
/// which rolls back a transaction it held.
pub(crate) async fn catch_panic<Fut: Future>(
    work: Fut,
) -> Result<Fut::Output, Box<dyn Any + Send>> {
    let mut work = std::pin::pin!(work);
    std::future::poll_fn(
        |cx| match catch_unwind(AssertUnwindSafe(|| work.as_mut().poll(cx))) {
            Ok(polled) => polled.map(Ok),
            Err(payload) => Poll::Ready(Err(payload)),
        },
    )
    .await
}

/// Runs `call`, with a panic out of it as its payload.
///
/// For a call into code of the application's that is made once and whose half-finished state
/// nothing here goes on to read.
pub(crate) fn catch_call<T>(call: impl FnOnce() -> T) -> Result<T, Box<dyn Any + Send>> {
    catch_unwind(AssertUnwindSafe(call))
}

/// What the panic said, or `None` for a payload that is not text, as `panic_any` can leave.
pub(crate) fn panic_message(payload: &(dyn Any + Send)) -> Option<&str> {
    payload
        .downcast_ref::<&str>()
        .copied()
        .or_else(|| payload.downcast_ref::<String>().map(String::as_str))
}
