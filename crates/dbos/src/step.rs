//! Steps: the checkpoints that make a workflow resumable.

use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use serde::Serialize;
use serde::de::DeserializeOwned;
use tracing::Instrument;

use tokio_util::sync::CancellationToken;

use crate::checkpoint::{
    AnswerCodec, PendingStep, RecordedOutput, StepDurability, StepPlacement, refuse_nul_name,
};
use crate::context::{Ctx, StepStatus};
use crate::error::{DurableError, EngineOnly, Error, Result};
use crate::panics::{catch_call, panic_message};
use crate::serialization::{Serializer, decode_tagged};
use crate::sysdb::types::{AwaitedOutcome, Timestamp};

/// A step's retry predicate: given a failure, whether to try again.
///
/// Named as a type because it appears in [`StepOptions::should_retry`]'s field, where the bare
/// `Arc<dyn Fn(..)>` is more punctuation than signature. Callers rarely write it —
/// [`StepOptions::should_retry`](StepOptions::should_retry) takes the closure and wraps it.
pub type ShouldRetry<E> = Arc<dyn Fn(&Error<E>) -> bool + Send + Sync>;

/// What a caller may say about a step, beyond its name and body.
///
/// A struct rather than a builder, matching [`StartOptions`](crate::StartOptions) and how `sysdb`
/// spells optional arguments. The common case pays nothing because [`step`] keeps its no-option
/// form. Deliberately **not** `#[non_exhaustive]`, so `..Default::default()` keeps working as
/// fields are added.
///
/// **The defaults are sized for a dependency that is down, not a flaky call**: a one-second base
/// that doubles after each failure, up to an hour.
///
/// **The predicate is synchronous.** An async predicate cannot be stored in a struct field
/// without boxing its future, so every caller would write
/// `Arc::new(|e| Box::pin(async move { .. }))` to express what is almost always a pure match on
/// an error. A check that genuinely has to await belongs in the body, which can return an error
/// the predicate then declines.
pub struct StepOptions<E = EngineOnly> {
    /// How many times the body may run before the step is failed. Defaults to **1**: no retrying.
    ///
    /// The count alone says whether a step retries. A `retries_allowed` boolean beside it could
    /// express `retries_allowed: false, max_attempts: 5`, which means nothing, and an option that
    /// cannot state a contradiction is worth more than one that can.
    ///
    /// Zero is treated as one: a step whose body never runs is not a step.
    pub max_attempts: u32,
    /// How long to wait after the first failed attempt.
    pub interval: Duration,
    /// What the interval is multiplied by after each failure.
    pub backoff_rate: f64,
    /// The longest the interval may grow to, however many failures precede it.
    pub max_interval: Duration,
    /// The longest **one attempt** may run. `None` lets it run as long as it likes.
    ///
    /// On expiry the attempt's future is dropped — which is how Rust stops work, and stops it at
    /// the next suspension point while running destructors on the way out — and the step fails
    /// with [`Error::StepTimeout`]. That is an ordinary retryable failure: it is offered to
    /// [`should_retry`](Self::should_retry) and counts against
    /// [`max_attempts`](Self::max_attempts).
    ///
    /// **Each attempt gets its own timeout, and backoff is not charged against it.** Three
    /// attempts at five seconds may spend fifteen seconds in the body: the supervisor runs inside
    /// the retry loop, once per attempt.
    ///
    /// Before the future is dropped, the attempt's cancellation token fires, which
    /// [`cancellation_token`](crate::cancellation_token) hands to the body — the way to stop work
    /// that dropping the future cannot reach, such as a blocking thread. Ordinary `async` bodies
    /// need none of it: they stop at their next suspension point and run their destructors,
    /// returning connections and releasing guards without the body saying so.
    ///
    /// **Any step may take one.** Every step is a future, so any step can be dropped at a
    /// suspension point and there is no error to raise for asking. Work dropping cannot reach,
    /// such as a blocking thread, is what the cancellation token is for.
    pub timeout: Option<Duration>,
    /// Whether to stop this step as soon as the workflow is seen to be `CANCELLED` elsewhere.
    ///
    /// Off by default, and worth turning on for a long step whose work is wasted once the workflow
    /// is cancelled — a large transfer, a slow report. A cancellation raised in **this** process
    /// does not need it, since that path stops the workflow directly; what this observes is a
    /// cancellation raised somewhere else, by Conductor, a client, or another SDK sharing the
    /// system database.
    ///
    /// The cost is a periodic status read per running step, at
    /// [`Config::outcome_poll_interval`](field@crate::Config::outcome_poll_interval), under the same
    /// polling-concurrency cap as every other database-backed wait.
    ///
    /// **A preempted step records nothing** and runs again on resume, because a cancellation is a
    /// control signal rather than the step's result — the step did not fail, it was interrupted.
    pub preemptible: bool,
    /// Decides whether a failure is worth retrying. `None` retries every failure.
    ///
    /// Returning `false` ends the step immediately with that error, even with attempts left — so a
    /// 4xx from an API is not hammered three times while a 5xx is.
    ///
    /// **It is evaluated before the backoff sleep**, so declining an error costs no wait: waiting
    /// to find out whether to wait helps nobody.
    ///
    /// **A control signal never reaches it.** Cancellation, shutdown and a transient
    /// system-database failure — a lost connection or a conflict — end the step before the policy
    /// is consulted, so a predicate cannot elect to retry against a database
    /// that is down, and does not need an arm for a case it will never see. Use
    /// [`should_retry`](Self::should_retry) rather than writing the `Arc` by hand.
    pub should_retry: Option<ShouldRetry<E>>,
}

impl<E> Default for StepOptions<E> {
    fn default() -> Self {
        Self {
            max_attempts: 1,
            interval: Duration::from_secs(1),
            backoff_rate: 2.0,
            max_interval: Duration::from_secs(3600),
            timeout: None,
            preemptible: false,
            should_retry: None,
        }
    }
}

/// Hand-written because a closure is not [`Debug`], and deriving would demand `E: Debug` besides.
impl<E> std::fmt::Debug for StepOptions<E> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StepOptions")
            .field("max_attempts", &self.max_attempts)
            .field("interval", &self.interval)
            .field("backoff_rate", &self.backoff_rate)
            .field("max_interval", &self.max_interval)
            .field("timeout", &self.timeout)
            .field("preemptible", &self.preemptible)
            .field("should_retry", &self.should_retry.is_some())
            .finish()
    }
}

/// Hand-written because deriving would demand `E: Clone`, which no caller owes.
impl<E> Clone for StepOptions<E> {
    fn clone(&self) -> Self {
        Self {
            max_attempts: self.max_attempts,
            interval: self.interval,
            backoff_rate: self.backoff_rate,
            max_interval: self.max_interval,
            timeout: self.timeout,
            preemptible: self.preemptible,
            should_retry: self.should_retry.clone(),
        }
    }
}

impl<E> StepOptions<E> {
    /// Sets [`should_retry`](Self::should_retry), wrapping the closure.
    ///
    /// A method beside the struct literal rather than instead of it: the other fields are
    /// plain values and read better set directly, while this one would otherwise make every call
    /// site spell `Some(Arc::new(..))` around a one-line match.
    ///
    /// ```no_run
    /// # #[derive(Debug, thiserror::Error, serde::Serialize, serde::Deserialize)]
    /// # #[error("boom")] struct ApiError { status: u16 }
    /// use dbos::StepOptions;
    /// let options = StepOptions {
    ///     max_attempts: 3,
    ///     ..Default::default()
    /// }
    /// .should_retry(|error| match error {
    ///     dbos::Error::Application(ApiError { status }) => *status >= 500,
    ///     _ => true,
    /// });
    /// ```
    pub fn should_retry(
        mut self,
        predicate: impl Fn(&Error<E>) -> bool + Send + Sync + 'static,
    ) -> Self {
        self.should_retry = Some(Arc::new(predicate));
        self
    }

    /// The wait before the attempt following `failures` failures.
    ///
    /// `interval * rate^failures`, capped. Saturating rather than panicking on a nonsensical rate:
    /// a negative or `NaN` `backoff_rate` yields a non-finite or negative product, and a large one
    /// yields a product past what a `Duration` can hold — all three go to the cap rather than to a
    /// constructor that would panic. A retry that waits too long is a misconfiguration; a retry
    /// that aborts the process is a bug.
    ///
    /// **The cap is applied to the `f64`, not to the `Duration` built from it.** Clamping
    /// afterwards reads the same and is not: `Duration::from_secs_f64` panics on any value that
    /// overflows a `Duration`, so `interval: 1s, backoff_rate: 1e10` reaches the panic on its
    /// second failure with the clamp sitting unreachable behind it.
    fn backoff(&self, failures: u32) -> Duration {
        let grown = self.interval.as_secs_f64() * self.backoff_rate.powi(failures as i32);
        if !grown.is_finite() || grown < 0.0 || grown >= self.max_interval.as_secs_f64() {
            return self.max_interval;
        }
        Duration::from_secs_f64(grown)
    }
}

/// Runs `body` once per workflow, recording what it returned.
///
/// On a first run the body executes and its result is written to the database. On a replay the
/// recorded result is returned **without entering the body at all** — which is the whole of durable
/// execution, and why a step may do things that must not happen twice.
///
/// ```no_run
/// # async fn f() -> dbos::Result<()> {
/// let charge = dbos::step("charge_card", || async { dbos::Result::Ok(42) }).await?;
/// # Ok(()) }
/// ```
///
/// The error type is a type parameter so that a recorded failure can be decoded back into it. It
/// is the *workflow's* error type rather than one of the step's own, which is what lets an
/// infallible body write a bare `Ok(..)`: there is nothing to infer, because the surrounding `?`
/// already fixed it. A step failing with some other error type converts at the boundary, with
/// `.map_err(MyError::from)?`.
///
/// Outside a workflow the body simply runs, undurably. That makes a function built from steps
/// ordinarily callable and ordinarily testable. Inside another step the same applies: a step is a
/// leaf, so a nested one is a plain call rather than a second checkpoint.
///
/// **Steps may run concurrently, and the id is what makes that sound.** This call takes the id
/// from the workflow's counter *here*, in the caller's own sequential order, and hands back a
/// [`PendingStep`] that has not run — so a set of steps built and then driven together gets the same
/// slots on a replay however their bodies interleave. `tokio::join!` over steps is therefore
/// ordinary code: it builds every branch before polling any, which is exactly the order the ids
/// were taken in. An id allocated at the first poll would instead depend on which future reached
/// the counter first, which is not something a replay reproduces.
///
/// **That is a promise about every durable call in the crate.** `sleep`, the events, the
/// messages, the waits and every checkpointed management call on [`DBOS`](crate::DBOS) take their
/// ids at the call, and so do a child's [`start`](crate::WorkflowRef::start), the await of its
/// handle ([`WorkflowHandle::result`](crate::WorkflowHandle::result)) and the
/// [`run`](crate::WorkflowRef::run) that is the two of them in sequence. Any of them may be built
/// first and driven together with steps and with each other; `join!` over a mixture of them is
/// ordinary code.
///
/// **`join!` needs nothing of a race; a race needs its winner recorded.** An all-wait decides
/// nothing, so a replay has nothing to get differently and `join!` over durable calls is ordinary
/// code. A race decides something — which branch won — and that decision has to survive to the
/// replay like any other, or the replay is free to decide it the other way and continue from a
/// branch this execution abandoned. So what a workflow body has no use for is the *unrecorded*
/// race: a bare race over durable calls, such as `tokio::select!` or `smol::future::race`, and a
/// timeout such as `tokio::time::timeout`, which is that same race against a clock no replay
/// reproduces. See [determinism in workflows](crate#determinism-in-workflows) for every form.
///
/// Recorded races are the supported ones. [`select_step!`](crate::select_step) is the general one:
/// it checkpoints *which branch* won, and a replay polls that branch alone.
/// [`select_workflow!`](macro@crate::select_workflow) is the specialised one, for a race whose
/// branches are all workflows: it checkpoints which handle won and settles the whole set with one
/// wait. A call that carries its own deadline is the third — there the bound is part of what gets
/// recorded. And a race over futures this crate knows nothing about can still go *inside a step*,
/// whose checkpoint stands for however its body reached the answer. [`PendingStep`] says all of
/// this for every durable call, not only steps; ids taken at the call are what let a race be
/// recorded at all, since a losing branch spends the same id on the replay whether or not it is
/// ever polled.
///
/// **Whether a step is nested is decided per call stack, not per workflow.** The context a step
/// body runs under is rebound for that body alone, so a step built in the workflow proper while a
/// sibling's body is in flight still takes an id and checkpoints.
///
/// **A step built and dropped has still spent its id**, which is why [`PendingStep`] is `#[must_use]`.
/// It is deterministic — the same construction sequence burns the same ids on a replay — but it is
/// not a no-op.
///
/// **A step is polled where it was built.** The id is a claim on one position in one workflow, so a
/// step built outside a workflow and awaited inside one, carried into a second workflow, or carried
/// across a step-body boundary in either direction is refused as [`Error::StepBuiltElsewhere`]
/// rather than run under an id nothing there can honour. The everyday way to trip it is building
/// the step before the workflow runs — in the handler that then starts it, say — and awaiting it
/// inside.
///
/// The name is explicit and it matters: it is checked on replay, so a step whose name changed is
/// reported rather than silently matched against the recorded result of whatever used to be there.
///
/// **The body is `FnMut` rather than `FnOnce` because a step may be attempted more than once.**
/// Retries call it again, and a bound that permits exactly one call cannot express that. The cost
/// to a caller is nothing in the ordinary case — a closure written inline at the call site is
/// `FnMut` unless it moves a captured value out — and a body that genuinely consumes what it
/// captured fails to compile here rather than at its second attempt, which is where the mistake
/// should be reported.
pub fn step<'a, T, E, F, Fut>(name: &str, body: F) -> PendingStep<'a, T, E>
where
    T: Serialize + DeserializeOwned + Send + 'a,
    E: DurableError + Send,
    F: FnMut() -> Fut + Send + 'a,
    Fut: Future<Output = Result<T, E>> + Send + 'a,
{
    step_with(name, StepOptions::default(), body)
}

/// Runs `body` as a step, retrying it as `options` allows.
///
/// [`step`] with a retry policy — one mechanism, and [`step`] is this called with the defaults.
///
/// ```no_run
/// # async fn f() -> dbos::Result<()> {
/// use dbos::StepOptions;
/// let charge = dbos::step_with(
///     "charge_card",
///     StepOptions { max_attempts: 3, ..Default::default() },
///     || async { dbos::Result::Ok(42) },
/// )
/// .await?;
/// # Ok(()) }
/// ```
///
/// **Every attempt shares one checkpoint.** The recorded result is looked for once, before the
/// first attempt, and written once, after the last; a replay of a step that took three attempts
/// sees one outcome, and the intermediate failures live only in logs and spans. That is why
/// `operation_outputs` has no attempt column.
///
/// **A control signal is never retried.** Cancellation, shutdown and a transient system-database
/// failure — a lost connection or a conflict — end the step immediately with nothing recorded, so
/// the workflow stays `PENDING` and is recovered — a database blip is not evidence that the body is
/// wrong, and retrying against a database that is down would burn the whole policy before the first
/// useful attempt. Any other system-database failure the body returns is the step's own error.
///
/// **Nor is a panic.** A body that panics ends the whole workflow with
/// [`Error::WorkflowPanic`](crate::Error::WorkflowPanic), whatever attempts remain and without
/// asking [`should_retry`](StepOptions::should_retry), and nothing is recorded at the step.
///
/// **A step whose record cannot be read or written fails with that failure.** Before the body, the
/// step returns it without running the body; after, the result is lost. Either way the step returns
/// what the system database said, and nothing is recorded at its position. A workflow that returns
/// that failure ends `ERROR` with it; one that handles it and carries on is replayed by running the
/// body again.
///
/// The recorded `started_at` covers the **whole sequence**, from before the recorded-result check
/// to after the final attempt, rather than the last attempt alone.
pub fn step_with<'a, T, E, F, Fut>(
    name: &str,
    options: StepOptions<E>,
    body: F,
) -> PendingStep<'a, T, E>
where
    T: Serialize + DeserializeOwned + Send + 'a,
    E: DurableError + Send,
    F: FnMut() -> Fut + Send + 'a,
    Fut: Future<Output = Result<T, E>> + Send + 'a,
{
    // **The whole of what happens at the call**: read where we are, and take the id if this is a
    // place that checkpoints. Everything below is deferred into the run, which does not begin
    // until something polls it.
    //
    // A name nothing can be recorded under takes no id, and the body never runs.
    let built = refuse_nul_name("step", name).map(|()| ((), StepPlacement::here()));
    let name: Arc<str> = Arc::from(name);
    PendingStep::placed(Arc::clone(&name), built, move |(), placement| {
        run(placement, name, options, body)
    })
}

/// The step itself, once something polls it.
///
/// **The first thing it does is check that it is where it was built**, because the id it carries is
/// a claim on one position in one workflow and nothing else can honour it. That check is
/// [`StepPlacement::check_here`] rather than anything written here: the rule belongs to the id, so
/// every call that takes one asks the same question of the same code.
async fn run<T, E, F, Fut>(
    placement: StepPlacement,
    name: Arc<str>,
    options: StepOptions<E>,
    mut body: F,
) -> Result<T, E>
where
    T: Serialize + DeserializeOwned,
    E: DurableError,
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<T, E>>,
{
    let name = &*name;
    // Borrowed, not cloned: the answer is about where this stands, and `StepDurability` borrows
    // the placement rather than the ambient context, so nothing here needs to own one.
    let (ctx, step_id) = match Ctx::with_current(|here| placement.check_here(name, here))? {
        StepDurability::Recorded { ctx, step_id } => (ctx, step_id),
        // Outside a workflow, or inside another step's body. The step claimed no id in either, so
        // there is nothing to check against and nothing to record; `built` names which, rather
        // than this deciding again.
        StepDurability::Plain => {
            tracing::debug!(
                step_name = name,
                built = %placement.whereabouts(),
                "the step body runs plainly"
            );
            return body().await;
        }
    };

    // Before the check, not after it: the recorded duration covers the whole step, including the
    // round trip that asks whether it has already run.
    let started_at = Timestamp::now();

    if let Some(replayed) = placement.replay(name, &BodyValue).await? {
        return Ok(replayed);
    }

    let attempts = options.max_attempts.max(1);
    // Only ever pushed to when retrying, so a step at the default of one attempt allocates nothing.
    let mut failures: Vec<Error<E>> = Vec::new();
    let outcome = loop {
        let attempt = failures.len() as u32 + 1;
        // Rebuilt per attempt, because `current_attempt` is the field that moves: the id and the
        // cap are the step's, the attempt number is this try's.
        let status = StepStatus {
            step_id,
            current_attempt: attempt,
            max_attempts: attempts,
        };
        // The span nests inside the workflow's, so anything the body logs carries both ids.
        let span = tracing::info_span!("step", step_id, step_name = name, attempt);
        // **The closure is called inside the step's scope, not beside it.** An `async` block
        // does nothing until it is polled, and `in_step_scope` is what polls this one, so a body
        // that *builds* a durable call as its first act — `|| step("inner", ..)`, or a helper
        // that hands one back — makes that call with this attempt's marker in scope and is a
        // plain nested call by the leaf rule. Passing `body()` here instead would run the closure
        // on the workflow's own call stack, where it takes a step id from the counter, and the
        // call would then be refused by its own run for being polled inside a step body. Every
        // attempt would spend another id on the way.
        match supervise(ctx, name, status, &options, async { body().await }, span).await {
            Ok(value) => break Ok(value),
            // Not the step's result and not retryable: a cancelled workflow, a shutdown, or a
            // database that is down says nothing about whether the body would succeed. The record
            // below leaves the row untouched for one, so the workflow stays `PENDING` and is
            // recovered.
            Err(error) if error.control().is_some() => {
                tracing::debug!(
                    step_id,
                    step_name = name,
                    attempt,
                    "a control signal ended the step; it is not retried and nothing is checkpointed"
                );
                break Err(error);
            }
            Err(error) if attempt >= attempts => {
                if failures.is_empty() {
                    // No retry policy to report on, so the error is the step's outcome as it
                    // stands. Wrapping here would put every ordinary failure inside a collection
                    // of one.
                    break Err(error);
                }
                failures.push(error);
                break Err(Error::MaxStepRetriesExceeded {
                    step: name.to_owned(),
                    attempts,
                    errors: std::mem::take(&mut failures),
                });
            }
            // Declined by the policy: this failure is the step's outcome, whatever attempts
            // remain. Checked before the backoff so refusing to retry costs no wait.
            Err(error)
                if options
                    .should_retry
                    .as_ref()
                    .is_some_and(|should_retry| !should_retry(&error)) =>
            {
                tracing::debug!(
                    step_id,
                    step_name = name,
                    attempt,
                    error = %error,
                    "the retry predicate declined this failure; the step is not retried"
                );
                if failures.is_empty() {
                    break Err(error);
                }
                failures.push(error);
                break Err(Error::MaxStepRetriesExceeded {
                    step: name.to_owned(),
                    attempts: attempt,
                    errors: std::mem::take(&mut failures),
                });
            }
            Err(error) => {
                let backoff = options.backoff(attempt - 1);
                tracing::warn!(
                    step_id,
                    step_name = name,
                    attempt,
                    attempts,
                    backoff_secs = backoff.as_secs_f64(),
                    error = %error,
                    "the step failed and will be retried"
                );
                failures.push(error);
                crate::rt::sleep(backoff).await;
            }
        }
    };

    // **Encoded after the loop, so a refusal spends no attempt.** A refusal is taken as final: the
    // built-in encodings refuse a value or an error the same way on every attempt, so running the
    // body again — its side effects included — could only be refused again. A custom serializer
    // that fails for a passing reason, a key service it calls being down for instance, has that
    // failure recorded as final too. Nor is a refusal offered to `should_retry`, which judges the
    // body's failures, not the engine's handling of them.
    //
    // A value the encoding refuses is the step's failure, recorded as its error. The body has run,
    // side effects and all, so leaving the position unrecorded would have a replay or a recovery
    // run it again — and a workflow that handles the error and carries on would reach that replay
    // with the side effects done twice.
    placement
        .settle(name, &BodyValue, started_at, outcome)
        .await
}

/// A step body's value, recorded in the workflow's serializer.
struct BodyValue;

impl<T: Serialize + DeserializeOwned> AnswerCodec<T> for BodyValue {
    type Out = T;

    fn encode<'a>(&self, answer: &'a T, serializer: &'a Serializer) -> Result<RecordedOutput<'a>> {
        RecordedOutput::encoded(answer, serializer, "step result")
    }

    fn decode(
        &self,
        output: Option<&str>,
        tag: Option<&str>,
        serializer: &Serializer,
    ) -> Result<T> {
        decode_tagged(output, tag, serializer, "step result")
    }
}

/// Runs one attempt under the watchdogs its options ask for.
///
/// One place decides whether the attempt completed, blew its deadline or was preempted: the
/// preemption poller and the step timeout share one `select!` rather than racing beside it.
///
/// **Without a timeout this is the body and nothing else** — no timer, no token, no `select!` —
/// so a step that does not ask for one pays nothing for the option existing.
///
/// With one, the attempt races a timer. On expiry the token fires *first* and the body's future is
/// then dropped, and the order matters: dropping stops the future at its next suspension point, so
/// anything that would only learn from the token has to be told before it goes. A dropped future
/// stops *and* runs its destructors, returning connections and releasing guards without the body
/// saying so.
async fn supervise<T, E, Fut>(
    ctx: &Ctx,
    name: &str,
    status: StepStatus,
    options: &StepOptions<E>,
    body: Fut,
    span: tracing::Span,
) -> Result<T, E>
where
    E: DurableError,
    Fut: Future<Output = Result<T, E>>,
{
    // **Every attempt gets a token, and it fires wherever the attempt is abandoned.** The guard
    // cancels it if this future is dropped — a caller dropping the step, a combinator dropping it
    // as a losing branch, the `select!` below losing the attempt to a watchdog — so work the
    // runtime cannot stop by dropping, a `spawn_blocking` thread watching `cancellation_token()`,
    // learns that its step is over in every one of those cases and not only the two this function
    // races itself.
    //
    // **An attempt that returns disarms it**, which is what keeps the token a signal that the
    // step was abandoned rather than a step-is-over broadcast: the body reached an outcome and
    // had its chance to clean up, and work it deliberately left running is not this function's to
    // stop. A watchdog that wins still cancels explicitly, before it drops the attempt, because a
    // body that could only learn from the token should learn before its destructors run.
    let token = CancellationToken::new();
    let cancel_on_drop = token.clone().drop_guard();
    let attempt = ctx
        .in_step_scope(token.clone(), status, body)
        .instrument(span);

    let outcome = if options.timeout.is_none() && !options.preemptible {
        attempt.await
    } else {
        supervised(ctx, name, options, attempt, token).await
    };
    cancel_on_drop.disarm();
    outcome
}

/// The watchdog half of [`supervise`], for an attempt that has a timeout or is preemptible.
///
/// Split out so the common case — neither watchdog — is an `await` on the attempt and nothing
/// else, and so the token's disarm has one home rather than one per return path.
async fn supervised<T, E>(
    ctx: &Ctx,
    name: &str,
    options: &StepOptions<E>,
    attempt: impl Future<Output = Result<T, E>>,
    token: CancellationToken,
) -> Result<T, E>
where
    E: DurableError,
{
    // A deadline that never arrives, so the arm can be unconditional rather than duplicating the
    // whole `select!` for each combination of watchdogs.
    let deadline = async {
        match options.timeout {
            Some(timeout) => crate::rt::sleep(timeout).await,
            None => std::future::pending().await,
        }
    };
    let cancelled = async {
        match options.preemptible {
            true => observe_cancellation(ctx).await,
            false => std::future::pending().await,
        }
    };

    // Boxed so that a watchdog that wins can drop it below, once the token has fired and inside a
    // catch. Passed to the `select!` by value it would be dropped before the winning arm ran.
    let mut attempt = Box::pin(attempt);
    // **Biased, and the order is the decision.** A completed attempt keeps its outcome whatever
    // else happened; a cancellation outranks a deadline that arrived in the same instant, because
    // not checkpointing a cancelled workflow's step is the safer error — a timeout is recorded and
    // replays as a failure, while a cancellation records nothing and runs again on resume. Getting
    // the tie wrong this way costs one re-execution; getting it wrong the other way durably fails a
    // workflow that was never given a chance.
    let stopped = tokio::select! {
        biased;
        outcome = attempt.as_mut() => return outcome,
        () = cancelled => {
            tracing::debug!(
                step_name = name,
                "the workflow was cancelled elsewhere; the step is preempted and records nothing"
            );
            Error::WorkflowCancelled { workflow_id: ctx.workflow_id().to_owned() }
        }
        () = deadline => {
            let timeout = options.timeout.expect("the deadline arm only fires with a timeout set");
            tracing::debug!(
                step_name = name,
                timeout_ms = timeout.as_millis(),
                "the step attempt exceeded its timeout and was stopped"
            );
            Error::StepTimeout { step: name.to_owned(), timeout }
        }
    };
    // Before the drop: work on another task, or on a blocking thread, learns only from the token,
    // and a destructor of the body's may wait for it.
    token.cancel();
    // **A value the body held may panic as it is dropped**, which is logged and changes nothing:
    // the attempt was stopped. Let out of here, the panic would end the workflow for good, where a
    // timeout is the step's own failure and may be retried.
    if let Err(payload) = catch_call(move || drop(attempt)) {
        tracing::error!(
            step_name = name,
            panic = panic_message(&*payload).unwrap_or("the panic carried no message"),
            "the step's body panicked as it was stopped; why it was stopped stands"
        );
    }
    Err(stopped)
}

/// Completes once this workflow is observed `CANCELLED`, and never otherwise.
///
/// **Reuses `await_workflow_result` rather than adding a status channel**, which is the whole of
/// what preemption needs from the database. That method already polls the status row, already
/// reports a cancellation as a *value* rather than an error, already releases its connection
/// between polls, and already runs under the polling-concurrency cap that stops a fan-out of
/// waiters from starving the control plane. Its interval comes from config.
///
/// A terminal outcome that is *not* a cancellation means another executor wrote this workflow's
/// result while this process was still running it. There is nothing to preempt for — the step's
/// own outcome is no longer wanted either way — so this parks rather than reporting a cancellation
/// that did not happen, and lets the attempt finish on its own terms.
pub(crate) async fn observe_cancellation(ctx: &Ctx) {
    let executor = ctx.executor();
    let interval = executor.outcome_poll_interval();
    match executor
        .sysdb()
        // This workflow's own row, which it is running out of, so an absence is a delete.
        .await_workflow_result(ctx.workflow_id(), interval, true)
        .await
    {
        Ok(AwaitedOutcome::Cancelled) => (),
        // Terminal but not a cancellation: another executor wrote this workflow's outcome while
        // this process was still running it. There is nothing to preempt for, so park rather than
        // completing — completing *is* the cancellation signal, and reporting one that did not
        // happen is worse than not watching.
        Ok(_) => std::future::pending().await,
        // **Not retried here, deliberately.** `await_workflow_result` polls in a loop with
        // `with_retry` inside it, and that policy has no attempt limit for connection failures
        // or conflicts — a database that is merely unreachable never reaches this arm, because the
        // wait blocks until it comes back. What does reach it is the class `sysdb::retry` returns
        // immediately: `Other` and non-backend errors, which asking again is not known to cure. So
        // this parks too, and the step finishes on its own terms — the same outcome as not having
        // asked for preemption. Looping here would re-decide a question the layer below owns, and
        // would turn one unparseable status row into a warning every interval for the life of the
        // step.
        Err(error) => {
            tracing::warn!(
                workflow_id = ctx.workflow_id(),
                %error,
                "could not read status for a preemptible step; it will not be preempted"
            );
            std::future::pending().await
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sysdb::types::Outcome;

    /// The growth curve, and that the cap is a cap.
    #[test]
    fn backoff_grows_geometrically_and_stops_at_the_cap() {
        let options = StepOptions::<EngineOnly> {
            interval: Duration::from_secs(1),
            backoff_rate: 2.0,
            max_interval: Duration::from_secs(10),
            ..Default::default()
        };
        // The exponent is the number of failures *before* this wait, so the first is un-multiplied.
        assert_eq!(options.backoff(0), Duration::from_secs(1));
        assert_eq!(options.backoff(1), Duration::from_secs(2));
        assert_eq!(options.backoff(2), Duration::from_secs(4));
        assert_eq!(options.backoff(3), Duration::from_secs(8));
        assert_eq!(options.backoff(4), Duration::from_secs(10), "capped");
        assert_eq!(options.backoff(40), Duration::from_secs(10), "still capped");
    }

    /// A rate that cannot produce a duration yields the cap rather than a panic.
    ///
    /// `Duration::from_secs_f64` panics on a negative or non-finite value **and on a finite one
    /// past `u64::MAX` seconds**, and a step retry is the worst place to discover any of the three:
    /// it would take the process down on a config typo, mid-workflow. `1e10` is the case a clamp
    /// applied to the `Duration` rather than to the `f64` misses — `1e20` is finite, positive, and
    /// still unrepresentable.
    #[test]
    fn a_nonsensical_backoff_rate_yields_the_cap() {
        let cap = Duration::from_secs(30);
        // An odd exponent, so a negative rate is still negative by the time it is measured.
        for rate in [-2.0, f64::NAN, f64::INFINITY, 1e10, f64::MAX] {
            let options = StepOptions::<EngineOnly> {
                interval: Duration::from_secs(1),
                backoff_rate: rate,
                max_interval: cap,
                ..Default::default()
            };
            assert_eq!(options.backoff(3), cap, "rate {rate}");
        }
        // The overflow the guard alone does not catch: `1e10^2` is finite and positive, and
        // `1e20` seconds is past `u64::MAX`.
        let overflows = StepOptions::<EngineOnly> {
            interval: Duration::from_secs(1),
            backoff_rate: 1e10,
            max_interval: cap,
            ..Default::default()
        };
        assert_eq!(overflows.backoff(2), cap);
    }

    /// The default backoff is a one-second base doubling to an hour, and it does not retry.
    #[test]
    fn the_defaults_are_a_one_second_doubling_backoff_without_retries() {
        let options = StepOptions::<EngineOnly>::default();
        assert_eq!(options.max_attempts, 1, "a plain step does not retry");
        assert_eq!(options.interval, Duration::from_secs(1));
        assert_eq!(options.backoff_rate, 2.0);
        assert_eq!(options.max_interval, Duration::from_secs(3600));
    }
    use std::sync::Arc;
    use std::sync::atomic::{AtomicU32, Ordering};

    use crate::sysdb::types::{NewWorkflow, StepRecord};
    use crate::{Config, DBOS, QualifiedWorkflowName};

    /// A launched instance and a workflow row to hang steps off.
    ///
    /// The row has to exist because a step re-stamps its workflow's executor id, and there is no
    /// `run` here on purpose: entering the same workflow id under two contexts is precisely what a
    /// replay is, and it is the cheapest way to produce one without going through recovery.
    async fn workflow(id: &str) -> (DBOS, dbos_test_support::TestDatabase) {
        let db = dbos_test_support::test_database().await;
        let dbos = DBOS::new(Config {
            migrate: false,
            app_version: Some("1.0.0".to_owned()),
            ..Config::new("step-test", db.url())
        });
        dbos.launch().await.expect("launch failed");
        dbos.executor("test")
            .expect("launched")
            .sysdb()
            .init_workflow(
                &NewWorkflow::new(id),
                None,
                crate::sysdb::types::WorkflowIdReusePolicy::ReturnExisting,
            )
            .await
            .expect("could not create the workflow row");
        crate::context::own_for_test(&db, id).await;
        (dbos, db)
    }

    fn ctx(dbos: &DBOS, id: &str) -> Ctx {
        Ctx::new(
            dbos.executor("test").expect("launched"),
            id,
            crate::context::TEST_OWNER,
            None,
            crate::serialization::PayloadEncoding::Native,
        )
    }

    /// The step rows a workflow recorded, in id order.
    async fn steps(dbos: &DBOS, id: &str) -> Vec<StepRecord> {
        dbos.executor("test")
            .expect("launched")
            .sysdb()
            .list_workflow_steps(id, true, None, None, None)
            .await
            .expect("read failed")
    }

    /// What most of these tests actually assert on: which ids were claimed, and by what.
    ///
    /// Split from [`steps`] rather than folded into it because a test that also reads a row's
    /// output needs the rows themselves, and reading them twice to see both halves is worse than
    /// projecting once here.
    fn ids(steps: &[StepRecord]) -> Vec<(i32, &str)> {
        steps
            .iter()
            .map(|step| (step.step_id, step.step_name.as_str()))
            .collect()
    }

    #[tokio::test]
    async fn a_replayed_step_returns_its_recorded_result_without_entering_the_body() {
        let (dbos, _db) = workflow("wf-replay").await;
        let entered = AtomicU32::new(0);
        // Borrows `entered`, so the closure is `Copy` and both runs can use the same body.
        let body = || async {
            entered.fetch_add(1, Ordering::SeqCst);
            Ok::<_, crate::Error>(7u32)
        };

        // First run: the body executes and the result is recorded.
        let first = Ctx::scope(ctx(&dbos, "wf-replay"), async {
            step("compute", body).await
        })
        .await;
        assert_eq!(first.unwrap(), 7);
        assert_eq!(entered.load(Ordering::SeqCst), 1);

        // Replay: a fresh context over the same workflow id, step ids starting again from zero.
        let again = Ctx::scope(ctx(&dbos, "wf-replay"), async {
            step("compute", body).await
        })
        .await;
        assert_eq!(again.unwrap(), 7, "the recorded result");
        assert_eq!(
            entered.load(Ordering::SeqCst),
            1,
            "the body must not run a second time: that is the whole of durable execution"
        );

        dbos.shutdown().await;
    }

    #[derive(Debug, thiserror::Error, serde::Serialize, serde::Deserialize, PartialEq)]
    #[error("the card was declined after {attempts} attempts")]
    struct CardDeclined {
        attempts: u32,
    }

    #[tokio::test]
    async fn a_replayed_step_that_failed_reports_what_it_recorded() {
        let (dbos, _db) = workflow("wf-failed-step").await;

        let failing = || async { Err::<(), _>(CardDeclined { attempts: 3 }.into()) };

        let first = Ctx::scope(ctx(&dbos, "wf-failed-step"), async {
            step("boom", failing).await
        })
        .await;
        let first = first.unwrap_err();
        let Error::Application(error) = &first else {
            panic!("expected an application error, got {first}")
        };
        assert_eq!(error, &CardDeclined { attempts: 3 });

        // Replay gives back the *same error*, decoded, rather than a sentence about it — the same
        // fidelity a successful step's output gets, fields and all.
        let again = Ctx::scope(ctx(&dbos, "wf-failed-step"), async {
            step("boom", failing).await
        })
        .await;
        let again = again.unwrap_err();
        let Error::Application(replayed) = &again else {
            panic!("expected an application error, got {again}")
        };
        assert_eq!(replayed, error, "the failure survives the round trip whole");
        assert_eq!(again.to_string(), first.to_string());

        dbos.shutdown().await;
    }

    /// **A step whose checkpoint cannot be written fails with the database's failure**, and
    /// nothing is recorded at its position. The failure is an ordinary error, so a workflow that
    /// returns it ends with it.
    #[tokio::test]
    async fn a_step_whose_record_fails_returns_the_failure() {
        use crate::sysdb::{BackendError, BackendErrorKind};
        use crate::test_hooks::{fail_once, points};

        // Unique, because hooks are process-wide and tests run side by side.
        let id = format!("wf-record-fails-{}", uuid::Uuid::new_v4());
        let (dbos, _db) = workflow(&id).await;
        let failing = fail_once(
            points::STEP_RECORD,
            &id,
            crate::sysdb::Error::Backend(BackendError {
                message: "injected: permission denied".to_owned(),
                sqlstate: Some("42501".to_owned()),
                kind: BackendErrorKind::Other,
            }),
        );

        let failed = Ctx::scope(ctx(&dbos, &id), async {
            step("charge", || async { Ok::<u32, crate::Error>(7) }).await
        })
        .await
        .unwrap_err();
        assert_eq!(failing.fired(), 1);
        assert!(
            matches!(
                &failed,
                Error::SystemDatabase(crate::sysdb::Error::Backend(BackendError { sqlstate, .. }))
                    if sqlstate.as_deref() == Some("42501")
            ),
            "{failed:?}"
        );
        assert!(failed.control().is_none(), "an error, not a signal");
        assert!(steps(&dbos, &id).await.is_empty());

        dbos.shutdown().await;
    }

    /// **A step whose check fails runs nothing** and fails with the check's failure, unrecorded,
    /// as one whose record fails does.
    #[tokio::test]
    async fn a_step_whose_check_fails_runs_nothing_and_returns_the_failure() {
        use crate::sysdb::{BackendError, BackendErrorKind};
        use crate::test_hooks::{fail_once, points};

        // Unique, because hooks are process-wide and tests run side by side.
        let id = format!("wf-unchecked-{}", uuid::Uuid::new_v4());
        let (dbos, _db) = workflow(&id).await;
        let failing = fail_once(
            points::STEP_CHECK,
            &id,
            crate::sysdb::Error::Backend(BackendError {
                message: "injected: canceling statement due to statement timeout".to_owned(),
                sqlstate: Some("57014".to_owned()),
                kind: BackendErrorKind::Other,
            }),
        );
        let ran = Arc::new(std::sync::atomic::AtomicU32::new(0));

        let failed = Ctx::scope(ctx(&dbos, &id), {
            let ran = Arc::clone(&ran);
            async move {
                step("charge", move || {
                    let ran = Arc::clone(&ran);
                    async move {
                        ran.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                        Ok::<u32, crate::Error>(7)
                    }
                })
                .await
            }
        })
        .await
        .unwrap_err();
        assert_eq!(failing.fired(), 1);
        assert!(
            matches!(
                &failed,
                Error::SystemDatabase(crate::sysdb::Error::Backend(BackendError { sqlstate, .. }))
                    if sqlstate.as_deref() == Some("57014")
            ),
            "{failed:?}"
        );
        assert!(failed.control().is_none());
        assert_eq!(ran.load(std::sync::atomic::Ordering::SeqCst), 0);
        assert!(steps(&dbos, &id).await.is_empty());

        dbos.shutdown().await;
    }

    /// **A record whose commit acknowledgement is lost is made again**, and finds that the first one
    /// landed: the step answers with its output, and its body runs once.
    #[tokio::test]
    async fn a_step_whose_acknowledgement_is_lost_is_recorded_once() {
        use crate::sysdb::{BackendError, BackendErrorKind};
        use crate::test_hooks::{fail_once, points};
        use std::sync::atomic::{AtomicU32, Ordering};

        // Unique, because hooks are process-wide and tests run side by side.
        let id = format!("wf-lost-ack-{}", uuid::Uuid::new_v4());
        let (dbos, _db) = workflow(&id).await;
        let failing = fail_once(
            points::STEP_COMMIT,
            &id,
            crate::sysdb::Error::Backend(BackendError {
                message: "injected: acknowledgement lost".to_owned(),
                sqlstate: Some("08006".to_owned()),
                kind: BackendErrorKind::Connection,
            }),
        );
        let ran = &AtomicU32::new(0);

        let answer = Ctx::scope(ctx(&dbos, &id), async {
            step("charge", || async {
                Ok::<_, crate::Error>(ran.fetch_add(1, Ordering::SeqCst))
            })
            .await
        })
        .await;

        assert!(failing.fired() >= 2, "the record was made again");
        assert_eq!(answer.unwrap(), 0);
        assert_eq!(ran.load(Ordering::SeqCst), 1);
        assert_eq!(ids(&steps(&dbos, &id).await), [(0, "charge")]);

        dbos.shutdown().await;
    }

    /// **A workflow whose own pool closes under it is left `PENDING`**: the closed pool is an
    /// ordinary failure to the step that meets it, and the outcome it would end the workflow with
    /// has nowhere to be written.
    #[tokio::test]
    async fn a_workflow_whose_own_pool_closes_is_left_pending() {
        use crate::sysdb::types::WorkflowState;
        use crate::sysdb::{BackendErrorKind, SystemDatabase};

        let db = dbos_test_support::test_database().await;
        let dbos = DBOS::new(Config {
            migrate: false,
            app_version: Some("1.0.0".to_owned()),
            ..Config::new("step-closed-pool", db.url())
        });
        let closing = dbos
            .register_workflow("closing", {
                let dbos = dbos.clone();
                move |()| {
                    let dbos = dbos.clone();
                    async move {
                        // The pool alone: a shutdown would interrupt the workflow first. Not
                        // awaited, because it waits for the connection the background jobs hold.
                        let executor = dbos.executor("test")?;
                        let sysdb = executor.sysdb();
                        let held = Arc::clone(&executor);
                        crate::rt::spawn(async move { held.sysdb().close().await });
                        while sysdb.get_workflow("wf-closing").await.is_ok() {
                            crate::rt::sleep(Duration::from_millis(10)).await;
                        }
                        step("charge", || async { Ok::<_, crate::Error>(7u32) }).await
                    }
                }
            })
            .unwrap();
        dbos.launch().await.expect("launch failed");

        let failed = closing
            .run_with(
                (),
                crate::RunOptions {
                    workflow_id: Some("wf-closing"),
                    ..Default::default()
                },
            )
            .await
            .unwrap_err();
        assert!(
            matches!(
                &failed,
                Error::SystemDatabase(crate::sysdb::Error::Backend(backend))
                    if backend.kind == BackendErrorKind::Other
            ),
            "{failed:?}"
        );

        let reader = crate::sysdb::postgres::PostgresSystemDatabase::from_pool(
            db.pool().await,
            &crate::sysdb::postgres::Settings::default(),
        );
        let row = reader.get_workflow("wf-closing").await.unwrap().unwrap();
        assert_eq!(row.status, WorkflowState::Pending);

        dbos.shutdown().await;
    }

    /// A transient database failure is not the step's result either, so nothing is checkpointed.
    ///
    /// The step did not fail; the database did. Recording a failure here would replay as
    /// *permanently* failed, and the next attempt would never re-enter a body that never ran.
    #[tokio::test]
    async fn a_database_failure_is_not_the_steps_result() {
        use crate::sysdb::{BackendError, BackendErrorKind};

        let (dbos, _db) = workflow("wf-blip").await;

        let failed = Ctx::scope(ctx(&dbos, "wf-blip"), async {
            step("charge", || async {
                Err::<(), crate::Error>(Error::SystemDatabase(crate::sysdb::Error::Backend(
                    BackendError {
                        message: "connection reset by peer".to_owned(),
                        sqlstate: None,
                        kind: BackendErrorKind::Connection,
                    },
                )))
            })
            .await
        })
        .await
        .unwrap_err();
        assert!(matches!(failed, Error::SystemDatabase(_)), "{failed}");

        let steps = steps(&dbos, "wf-blip").await;
        assert!(
            steps.is_empty(),
            "a transient database failure must not be recorded as the step's outcome: {steps:?}"
        );

        dbos.shutdown().await;
    }

    /// The one case full fidelity cannot cover: a row this SDK did not write.
    ///
    /// A portable invocation leaves an error in somebody else's shape, in an encoding this SDK
    /// reads, and no type parameter reconstructs a type that was never Rust's. The replay degrades
    /// to the message rather than failing to decode, so the workflow reports what happened instead
    /// of reporting that it could not read what happened.
    #[tokio::test]
    async fn a_step_recorded_in_a_foreign_shape_degrades_to_its_message() {
        let (dbos, _db) = workflow("wf-foreign").await;

        dbos.executor("test")
            .expect("launched")
            .sysdb()
            .record_step(
                "wf-foreign",
                0,
                "charge",
                Outcome::Error(r#"{"pythonModule":"app.errors","type":"CardDeclined"}"#),
                Some("rust_serde"),
                None,
                crate::context::TEST_OWNER,
            )
            .await
            .expect("could not record the step");

        let replayed = Ctx::scope(ctx(&dbos, "wf-foreign"), async {
            step("charge", || async {
                Err::<(), _>(CardDeclined { attempts: 1 }.into())
            })
            .await
        })
        .await
        .unwrap_err();

        match &replayed {
            Error::StepFailed { step, message } => {
                assert_eq!(step, "charge");
                assert!(message.contains("CardDeclined"), "{message}");
            }
            other => panic!("expected a degraded step failure, got {other:?}"),
        }

        dbos.shutdown().await;
    }

    /// A failure that is one of *ours* replays as itself, variant and payload intact — not
    /// flattened into an application error carrying its message.
    #[tokio::test]
    async fn a_replayed_step_gives_back_the_same_variant_it_recorded() {
        let (dbos, _db) = workflow("wf-variant").await;

        let failing = || async {
            Err::<(), crate::Error>(Error::NotRegistered {
                workflow: QualifiedWorkflowName::instance("checkout", "Checkout", "eu"),
            })
        };
        let first = Ctx::scope(ctx(&dbos, "wf-variant"), async {
            step("boom", failing).await
        })
        .await;
        let first = first.unwrap_err();

        let again = Ctx::scope(ctx(&dbos, "wf-variant"), async {
            step("boom", failing).await
        })
        .await;
        let again = again.unwrap_err();

        match &again {
            Error::NotRegistered { workflow } => {
                assert_eq!(
                    workflow,
                    &QualifiedWorkflowName::instance("checkout", "Checkout", "eu")
                );
            }
            other => panic!("the variant did not survive the round trip: {other:?}"),
        }
        assert_eq!(again.to_string(), first.to_string());

        dbos.shutdown().await;
    }

    #[tokio::test]
    async fn a_step_whose_name_changed_is_reported_rather_than_silently_matched() {
        let (dbos, _db) = workflow("wf-renamed").await;

        let first = Ctx::scope(ctx(&dbos, "wf-renamed"), async {
            step("old_name", || async { Ok::<_, crate::Error>(1u32) }).await
        })
        .await;
        assert_eq!(first.unwrap(), 1);

        // Step 0 is recorded under a different name, so its result is not this step's result.
        let renamed = Ctx::scope(ctx(&dbos, "wf-renamed"), async {
            step("new_name", || async { Ok::<_, crate::Error>(1u32) }).await
        })
        .await;
        assert!(
            renamed.is_err(),
            "a changed step name must not match a recorded result"
        );

        dbos.shutdown().await;
    }

    #[tokio::test]
    async fn steps_are_recorded_in_order_under_the_ids_they_allocated() {
        let (dbos, _db) = workflow("wf-order").await;

        Ctx::scope(ctx(&dbos, "wf-order"), async {
            step("one", || async { Ok::<_, crate::Error>(1u32) })
                .await
                .unwrap();
            step("two", || async { Ok::<_, crate::Error>(2u32) })
                .await
                .unwrap();
            step("three", || async { Ok::<_, crate::Error>(3u32) })
                .await
                .unwrap();
        })
        .await;

        let steps = steps(&dbos, "wf-order").await;
        assert_eq!(ids(&steps), [(0, "one"), (1, "two"), (2, "three")]);
        assert_eq!(steps[2].output.as_deref(), Some("3"));

        dbos.shutdown().await;
    }

    #[tokio::test]
    async fn a_nested_step_is_a_plain_call_and_allocates_no_id() {
        let (dbos, _db) = workflow("wf-nested").await;

        Ctx::scope(ctx(&dbos, "wf-nested"), async {
            step("outer", || async {
                // A step is a leaf. Were this to allocate an id, every step after it would replay
                // against the wrong slot.
                let inner = step("inner", || async { Ok::<_, crate::Error>(1u32) })
                    .await
                    .unwrap();
                Ok::<_, crate::Error>(inner + 1)
            })
            .await
            .unwrap();
            step("after", || async { Ok::<_, crate::Error>(9u32) })
                .await
                .unwrap();
        })
        .await;

        assert_eq!(
            ids(&steps(&dbos, "wf-nested").await),
            [(0, "outer"), (1, "after")],
            "`inner` is not a checkpoint"
        );

        dbos.shutdown().await;
    }

    /// One poll in the right place does not buy a second somewhere else.
    ///
    /// The run checks its placement as its first act and is then past that check, so a step that
    /// is polled once where it belongs and *then* moved would go on running under the context it
    /// captured — recording beneath a step whose own row already covers whatever its body did,
    /// which is the case `StepBuiltElsewhere` exists to refuse. `PendingStep` is `Send` and
    /// `Unpin`, so nothing but the poll can catch that, and it has to catch it every time.
    ///
    /// The first poll is driven by hand because that is the only way to leave a step started and
    /// still holdable; ordinary `await` runs it to completion where it stands.
    #[tokio::test]
    async fn a_step_polled_once_is_refused_when_it_moves() {
        let (dbos, _db) = workflow("wf-relocated").await;
        let c = ctx(&dbos, "wf-relocated");

        let outcome = Ctx::scope(c.clone(), async {
            // The body never finishes, so it does not matter how far one poll gets: whether it
            // suspends in the round trip that asks whether this step has already run or in the
            // body itself, nothing has been written when the step is moved. A body that returns
            // immediately leaves that to scheduling — one poll runs until the first suspension,
            // and on a loaded machine the reply to that round trip can already be waiting, which
            // carries the poll through the body and into the checkpoint's own write. The
            // assertion below would then be about which read happened to be ready rather than
            // about the rule.
            let mut built = step("moved", || async {
                std::future::pending::<()>().await;
                Ok::<_, crate::Error>(1u32)
            });
            let started = std::pin::Pin::new(&mut built)
                .poll(&mut std::task::Context::from_waker(std::task::Waker::noop()));
            assert!(
                started.is_pending(),
                "the first poll should suspend, leaving the run started"
            );
            // Now somewhere its id cannot be honoured: a step body, whose own checkpoint already
            // stands for everything it does.
            c.in_step_scope(CancellationToken::new(), StepStatus::first(0), built)
                .await
        })
        .await;

        assert!(
            matches!(outcome, Err(Error::StepBuiltElsewhere { .. })),
            "a started step is still refused where it moves: {outcome:?}"
        );
        assert!(
            steps(&dbos, "wf-relocated").await.is_empty(),
            "and it records nothing under the workflow it was built in"
        );

        dbos.shutdown().await;
    }

    /// The leaf rule again, for a body that *builds* its inner step rather than awaiting one it
    /// wrote inline.
    ///
    /// `|| step("inner", ..)` hands the inner step back as the attempt's whole future, so the
    /// closure does its work where it is *called* rather than where that future is polled. Called
    /// outside the step's scope it would take an id from the workflow's counter, be refused for
    /// then being polled inside a step body, and spend another id on every retry — so this is the
    /// one shape that says the closure runs where the attempt does.
    #[tokio::test]
    async fn a_body_that_builds_its_step_builds_it_inside_the_attempt() {
        let (dbos, _db) = workflow("wf-built-in-body").await;

        let outer = Ctx::scope(ctx(&dbos, "wf-built-in-body"), async {
            let outer = step("outer", || {
                step("inner", || async { Ok::<_, crate::Error>(1u32) })
            })
            .await;
            step("after", || async { Ok::<_, crate::Error>(9u32) })
                .await
                .unwrap();
            outer
        })
        .await;

        assert_eq!(outer.unwrap(), 1);
        assert_eq!(
            ids(&steps(&dbos, "wf-built-in-body").await),
            [(0, "outer"), (1, "after")],
            "`inner` is a plain call, so it takes no id and `after` keeps the next one"
        );

        dbos.shutdown().await;
    }

    /// A step built in the workflow proper while a sibling's body is in flight is still a step.
    ///
    /// What the per-call-stack marker buys, at the only altitude that shows it: were the answer
    /// kept on the shared execution state, `held` being mid-body would make `beside` read *itself*
    /// as nested, so `beside` would run plainly and write no row — and every replay of this
    /// workflow would run it again.
    ///
    /// The two notifies are the whole of the interleaving, and there is no sleep in it: `beside` is
    /// built only once `held` says it is inside its body, and `held` returns only once `beside` has
    /// been awaited.
    #[tokio::test]
    async fn a_step_built_while_a_sibling_runs_is_still_checkpointed() {
        let (dbos, _db) = workflow("wf-concurrent").await;
        let inside = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(tokio::sync::Notify::new());

        Ctx::scope(ctx(&dbos, "wf-concurrent"), async {
            let held = step("held", {
                let inside = Arc::clone(&inside);
                let release = Arc::clone(&release);
                move || {
                    let inside = Arc::clone(&inside);
                    let release = Arc::clone(&release);
                    async move {
                        inside.notify_one();
                        release.notified().await;
                        Ok::<_, crate::Error>(1u32)
                    }
                }
            });
            let beside = async {
                inside.notified().await;
                let value = step("beside", || async { Ok::<_, crate::Error>(2u32) }).await;
                release.notify_one();
                value
            };

            let (held, beside) = tokio::join!(held, beside);
            assert_eq!(held.unwrap(), 1);
            assert_eq!(beside.unwrap(), 2);
        })
        .await;

        assert_eq!(
            ids(&steps(&dbos, "wf-concurrent").await),
            [(0, "held"), (1, "beside")],
            "`beside` is the workflow's own step, not something inside `held`"
        );

        dbos.shutdown().await;
    }

    /// A built step says what it is before it has run, because the run cannot be asked.
    #[tokio::test]
    async fn a_built_step_carries_its_name_and_id() {
        let (dbos, _db) = workflow("wf-identity").await;

        Ctx::scope(ctx(&dbos, "wf-identity"), async {
            let first = step("first", || async { Ok::<_, crate::Error>(1u32) });
            let second = step("second", || async { Ok::<_, crate::Error>(2u32) });
            assert_eq!((first.name(), first.step_id()), ("first", Some(0)));
            assert_eq!((second.name(), second.step_id()), ("second", Some(1)));
            // Awaiting them is not what numbered them, which is the point.
            assert_eq!(second.await.unwrap(), 2);
            assert_eq!(first.await.unwrap(), 1);
        })
        .await;

        dbos.shutdown().await;
    }

    /// Steps driven concurrently take the ids they were **built** with, not the ones they are
    /// polled in.
    ///
    /// The branches are built `a, b, c` and handed to `join!` as `c, b, a`, so the two orders
    /// disagree. Driving them out of build order is the whole assertion: `join!` first-polls its
    /// branches in source order, so an id taken at the first poll would still have numbered them
    /// 0, 1, 2 had they been listed in the order they were built, and this test would have passed
    /// against the bug it exists to catch.
    #[tokio::test]
    async fn steps_driven_out_of_build_order_keep_the_ids_they_were_built_with() {
        let (dbos, _db) = workflow("wf-out-of-order").await;

        Ctx::scope(ctx(&dbos, "wf-out-of-order"), async {
            let a = step("a", || async { Ok::<_, crate::Error>(1u32) });
            let b = step("b", || async { Ok::<_, crate::Error>(2u32) });
            let c = step("c", || async { Ok::<_, crate::Error>(3u32) });
            let (c, b, a) = tokio::join!(c, b, a);
            assert_eq!((a.unwrap(), b.unwrap(), c.unwrap()), (1, 2, 3));
        })
        .await;

        assert_eq!(
            ids(&steps(&dbos, "wf-out-of-order").await),
            [(0, "a"), (1, "b"), (2, "c")],
            "the ids follow source order, which is what a replay builds again"
        );

        dbos.shutdown().await;
    }

    /// Built before the context existed, awaited inside it.
    ///
    /// `Ctx::scope(ctx, step(..))` is how this happens by accident: the argument is evaluated
    /// first, so the step takes no id and would then run unrecorded where the workflow around it
    /// plainly expects a checkpoint.
    #[tokio::test]
    async fn a_step_built_outside_and_polled_inside_is_refused() {
        let (dbos, _db) = workflow("wf-outside-in").await;

        let smuggled = step("early", || async { Ok::<_, crate::Error>(1u32) });
        assert_eq!(
            smuggled.step_id(),
            None,
            "there was no counter to draw from"
        );

        match Ctx::scope(ctx(&dbos, "wf-outside-in"), smuggled).await {
            Err(Error::StepBuiltElsewhere {
                step,
                built,
                polled,
            }) => {
                assert_eq!((step.as_str(), &*built), ("early", "outside a workflow"));
                assert_eq!(&*polled, "in workflow wf-outside-in");
            }
            other => panic!("expected a built-elsewhere refusal, got {other:?}"),
        }

        dbos.shutdown().await;
    }

    /// Built in one workflow, polled in another: the id names a position in the first.
    #[tokio::test]
    async fn a_step_built_in_another_workflow_is_refused() {
        let (dbos, _db) = workflow("wf-donor").await;
        dbos.executor("test")
            .expect("launched")
            .sysdb()
            .init_workflow(
                &NewWorkflow::new("wf-thief"),
                None,
                crate::sysdb::types::WorkflowIdReusePolicy::ReturnExisting,
            )
            .await
            .expect("could not create the second workflow row");

        // Built in the donor and never awaited there, which is what makes its id a claim nobody
        // honours. Yielding the un-awaited step out of the scope is the smuggling under test, so
        // the lint against it is the thing being demonstrated.
        #[allow(clippy::async_yields_async)]
        let smuggled = Ctx::scope(ctx(&dbos, "wf-donor"), async {
            step("borrowed", || async { Ok::<_, crate::Error>(7u32) })
        })
        .await;
        assert_eq!(smuggled.step_id(), Some(0));

        match Ctx::scope(ctx(&dbos, "wf-thief"), smuggled).await {
            Err(Error::StepBuiltElsewhere {
                step,
                built,
                polled,
            }) => {
                assert_eq!(
                    (step.as_str(), &*built),
                    ("borrowed", "in workflow wf-donor")
                );
                assert_eq!(&*polled, "in workflow wf-thief");
            }
            other => panic!("expected a built-elsewhere refusal, got {other:?}"),
        }

        dbos.shutdown().await;
    }

    /// Built inside a step body, carried out, and awaited in the workflow proper.
    ///
    /// By the leaf rule it took no id inside that body, so awaiting it outside would run it
    /// unrecorded at a position the workflow expects to be a checkpoint. Both places share a
    /// workflow id, so only the step marker tells them apart. It is smuggled out through a slot the
    /// body can reach, since a step's output has to serialize and a `PendingStep` does not.
    #[tokio::test]
    async fn a_step_built_inside_a_step_and_awaited_outside_it_is_refused() {
        let (dbos, _db) = workflow("wf-carried-out").await;

        let (out, smuggled) = tokio::sync::oneshot::channel();
        let refused = Ctx::scope(ctx(&dbos, "wf-carried-out"), async {
            // Taken in the closure rather than the async block: the body is `FnMut`, so nothing it
            // captures may escape into a future the closure hands back.
            let mut out = Some(out);
            step("outer", move || {
                let out = out.take();
                async move {
                    if let Some(out) = out {
                        let _ = out.send(step("inner", || async { Ok::<_, crate::Error>(1u32) }));
                    }
                    Ok::<_, crate::Error>(0u32)
                }
            })
            .await
            .expect("the outer step failed");
            smuggled.await.expect("the body sent one out").await
        })
        .await;

        match refused {
            Err(Error::StepBuiltElsewhere {
                step,
                built,
                polled,
            }) => {
                assert_eq!(step, "inner");
                assert_eq!(&*built, "inside a step of workflow wf-carried-out");
                assert_eq!(&*polled, "in workflow wf-carried-out");
            }
            other => panic!("expected a built-elsewhere refusal, got {other:?}"),
        }

        dbos.shutdown().await;
    }

    /// The same rule the other way: built in the workflow proper, carried *into* a step body.
    ///
    /// Its checkpoint would sit beneath a step whose own row already stands for whatever its body
    /// did, which is the leaf rule read from the other side.
    #[tokio::test]
    async fn a_step_carried_into_a_step_body_is_refused() {
        let (dbos, _db) = workflow("wf-carried-in").await;

        let refused = Ctx::scope(ctx(&dbos, "wf-carried-in"), async {
            let claimed = step("claimed", || async { Ok::<_, crate::Error>(1u32) });
            assert_eq!(claimed.step_id(), Some(0), "claimed at a step boundary");

            let mut carried = Some(claimed);
            step("outer", move || {
                let taken = carried.take();
                async move {
                    match taken {
                        Some(inner) => inner.await,
                        None => Ok(0u32),
                    }
                }
            })
            .await
        })
        .await;

        match refused {
            Err(Error::StepBuiltElsewhere {
                step,
                built,
                polled,
            }) => {
                assert_eq!(step, "claimed");
                assert_eq!(&*built, "in workflow wf-carried-in");
                assert_eq!(&*polled, "inside a step of workflow wf-carried-in");
            }
            other => panic!("expected a built-elsewhere refusal, got {other:?}"),
        }

        dbos.shutdown().await;
    }

    #[tokio::test]
    async fn a_step_outside_a_workflow_runs_plainly() {
        let entered = Arc::new(AtomicU32::new(0));
        let value = step("standalone", || {
            let entered = Arc::clone(&entered);
            async move {
                entered.fetch_add(1, Ordering::SeqCst);
                Ok::<_, crate::Error>(3u32)
            }
        })
        .await
        .expect("a step with no workflow around it just runs");

        assert_eq!(value, 3);
        assert_eq!(entered.load(Ordering::SeqCst), 1);
        assert!(Ctx::current().is_none());
    }
}
