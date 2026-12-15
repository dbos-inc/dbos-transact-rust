//! Where a durable call stands, and what that means for its replay.
//!
//! Several calls in this crate are *steps the caller never wrote*: awaiting a workflow's result,
//! waiting on a set of handles, reading an event. Each is a single durable act that a replay must
//! not perform twice, so each takes a step id from the ambient workflow and records its answer
//! under it — which is exactly what makes it a step, and what puts it here beside the ones
//! [`step`](crate::step()) builds. What none of them is is a `step` *call*: there is no user body,
//! no retry policy and no timeout, so none of them goes through `step_with`.
//!
//! **Being a step and being a [`PendingStep`] are the same thing.** `step` and `step_with` take
//! their id through [`StepPlacement::here`] at the call; a child's
//! [`start`](crate::WorkflowRef::start) and the await of a handle
//! ([`WorkflowHandle::result`](crate::WorkflowHandle::result)) take theirs through
//! [`StepPlacement::of`] — which is why [`run`](crate::WorkflowRef::run), being the two of them in
//! sequence, claims two ids where it is written rather than wherever it happens to be driven; and
//! `sleep`, the events, the messages, the waits, a handle's status read and every checkpointed
//! management call take theirs through [`StepPlacement::of`] at the call and hand it to
//! [`PendingStep::placed`]. Nothing allocates inside its own `async fn`, so any of these may be
//! built first and driven concurrently, with steps and with each other.
//!
//! What they share is not the recording but the **decision of whether to record at all**, and that
//! decision is subtle enough to be worth having in one place:
//!
//! - Outside a workflow there is no step counter, so nothing is checkpointed and the call is
//!   plain. That is the operator's case, and it is not an error.
//! - Inside a *step* nothing is checkpointed either, by the leaf rule the whole crate follows:
//!   the step's own checkpoint stands for everything its body did, and allocating an id inside one
//!   would shift every later step onto the wrong replay slot.
//! - Inside a workflow at a step boundary the call is a step of that workflow.
//! - Reached through a handle whose connection is not the ambient workflow's — a second
//!   application instance's — the call is [`Error::WrongInstance`].
//!
//! A [`Client`](crate::Client)'s call is placed by the same rules, through
//! [`here`](StepPlacement::here): it makes the call through its own connection and, from a workflow
//! body, records it as a step of that workflow through the workflow's connection.
//!
//! Those cases and the argument for each are written once and shared by every caller that
//! has the same question, so a library step cannot answer one of them differently from the rest.
//!
//! **What is *not* shared is the write**, and deliberately. A child await records the awaited id
//! alongside the outcome and reads it back through
//! [`check_child_result`](crate::sysdb::SystemDatabase::check_child_result); the management surface
//! commits its checkpoint inside the same transaction as the operation it records; a wait over
//! handles records a plain value. Each knows what its own row means. This module owns only the
//! placement and the generic value-shaped write, which is what the callers with nothing special to
//! say reach for.
//!
//! It also owns [`PendingStep`] itself, the value such a call hands back once it has taken its step
//! id and before it has run. That belongs here rather than beside any one producer because the id
//! and the rule it implies — *polled where it was built* — are the same whichever call took it.
//!
//! # Racing, and what a workflow body may not use
//!
//! A `join!` over durable calls is ordinary code; a race or a timeout around them is not, on any
//! runtime, because a race *decides* something and nothing records what it decided. [`PendingStep`]
//! sets out the rule and what to reach for instead, and
//! [determinism in workflows](crate#determinism-in-workflows) lists each runtime's forms.
//!
//! Three kinds of call are kept out of a durable race by their own types. Two are
//! [`PendingStart`](crate::PendingStart) and [`PendingRun`](crate::PendingRun) *set a workflow
//! running* — a start, and a fork, resume or rewind — and a race polls in source order and stops
//! at the first branch that is ready, so whether that workflow runs at all would follow the timing
//! of some other branch. Set it running outside the race; race what observes the result. The third
//! is [`PendingSuspend`](crate::PendingSuspend), which can end the execution, the other branches
//! with it.
//! [`select_step!`](crate::select_step) pushes each branch onto a set that takes a [`PendingStep`],
//! so any of them handed to one is a type error rather than a paragraph ignored. What no type stops is
//! a runtime's own race, such as `tokio::select!`, which takes any future — there the prose is what
//! stands between a body and the mistake.

use std::borrow::Cow;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::task::Poll;

use serde::Serialize;

use crate::context::Ctx;
use crate::db_connection::{DbConnection, Owner};
use crate::error::{DurableError, EncodedError, EngineOnly, Error};
use crate::instance::Executor;
use crate::serialization::{PayloadEncoding, Serializer, decode_error, encode, encode_error};
use crate::sysdb::types::{
    Outcome, QualifiedWorkflowName, StepRecord, StepTiming, Timestamp, WorkflowOwner,
};

/// What a recorded call writes of its answer: the output column and the tag it is encoded under.
pub(crate) struct RecordedOutput<'a> {
    pub(crate) output: Option<Cow<'a, str>>,
    pub(crate) serialization: Option<Cow<'a, str>>,
}

impl<'a> RecordedOutput<'a> {
    /// `value` in `serializer`; `what` names it in a refusal.
    pub(crate) fn encoded<T: Serialize>(
        value: &T,
        serializer: &'a Serializer,
        what: &'static str,
    ) -> Result<Self, Error> {
        Ok(Self {
            output: Some(Cow::Owned(encode(value, &serializer.encoding(), what)?)),
            serialization: Some(Cow::Borrowed(serializer.name())),
        })
    }
}

/// How a recorded call writes its answer `T`, and what a replay reads back from the record.
pub(crate) trait AnswerCodec<T>: Send + Sync {
    /// What a replay returns.
    type Out;
    /// What to record of `answer`; `serializer` is the recording workflow's.
    fn encode<'a>(
        &self,
        answer: &'a T,
        serializer: &'a Serializer,
    ) -> Result<RecordedOutput<'a>, Error>;
    /// The recorded output and its tag, as a replay returns them.
    fn decode(
        &self,
        output: Option<&str>,
        tag: Option<&str>,
        serializer: &Serializer,
    ) -> Result<Self::Out, Error>;
}

/// Where a recorded call sits in its workflow: what a replay reads back, and all it needs.
#[derive(Debug, Clone, Copy)]
pub(crate) struct StepPosition<'a> {
    pub(crate) workflow_id: &'a str,
    pub(crate) step_id: i32,
}

/// Who writes at a recorded call's position: the step, and the token of the execution making it,
/// which the write presents so it lands only while that execution still owns the workflow.
#[derive(Debug, Clone, Copy)]
pub(crate) struct StepWriter<'a> {
    pub(crate) workflow_id: &'a str,
    pub(crate) step_id: i32,
    pub(crate) owner_xid: &'a str,
}

/// What a durable call works out at the call, before anything of it has run.
///
/// The placement it took — which is its step id, or the reason there is none — and beside it
/// whatever its run will need and could only get here: an executor, a second step id, an encoded
/// payload. `Err` is the refusal the build produced, carried into the call rather than raised, so
/// that `dbos.cancel(id).await?` keeps its single `?`.
///
/// Named because [`PendingStep::placed`] and every producer that calls it spell this type, and a
/// three-deep `Result<(_, _), _>` at each of them says less than the word does.
pub(crate) type Built<C> = Result<(C, StepPlacement), Error>;

/// A durable call that has taken its step id and has not run.
///
/// **The id is taken where the call is written, not where it is first polled.** That is what makes
/// a set of durable calls driven together deterministic: `tokio::join!` builds every branch before
/// polling any, so the ids follow source order — which is the order a replay builds them in again —
/// however the bodies then interleave. An id allocated at the first poll would instead depend on
/// which future reached the counter first, and a replay does not reproduce that.
///
/// Awaiting one runs it: this is a [`Future`], so `step(..).await?` reads as an `async fn` call
/// would.
///
/// **Built and dropped, it has still spent the id**, which is why this is `#[must_use]`. That is
/// deterministic — the same construction sequence burns the same ids on the replay — but it is
/// not a no-op.
///
/// **Polled where it was built, and asked again on every poll.** The id is a claim on one position
/// in one workflow, so a call carried into another workflow, or built outside one and polled
/// inside, is refused as [`Error::StepBuiltElsewhere`] rather than run under an id nothing there
/// can honour. Asking once would not be enough: the run makes that check as its first act and is
/// then past it, and this is `Send` and `Unpin`, so a call polled once where it belongs and then
/// moved would go on running under the context it captured. Being polled is the only moment
/// anything can tell where the call now stands.
///
/// **A workflow body may `join!` these; it may not race them, consume them in completion order, or
/// wrap one in a timeout, on any runtime** (`tokio::select!`, `smol::future::race`,
/// `FuturesUnordered`, `tokio::time::timeout`; see
/// [determinism in workflows](crate#determinism-in-workflows) for the rest).
/// The ids are not the problem — those were taken where each call was
/// written, and a replay rebuilds the same ones in the same order, which is the whole point of
/// this type. The problem is that a race **decides** something and nothing records what it
/// decided, so a replay that races again may see the other branch answer first and take a path the
/// first execution never took. A `timeout` is that same race against a clock, and the clock is not
/// replayed either. An all-wait decides nothing, which is why `join!` needs no help. A `try_join!`
/// is an all-wait only until something fails: [determinism in
/// workflows](crate#determinism-in-workflows) says when one is safe.
///
/// Inside a workflow body, reach for these instead: race durable calls with
/// [`select_step!`](crate::select_step), which records which branch won and replays only that one;
/// race workflows with [`select_workflow!`](macro@crate::select_workflow), which records its
/// winner and is the cheaper call where every branch is a workflow's outcome; bound a call with
/// the deadline it already takes — [`get_event`](crate::get_event) and [`recv`](crate::recv) take
/// one, and a whole workflow's is [`StartOptions::timeout`](crate::StartOptions::timeout); and put
/// any other race **inside a step**, whose checkpoint stands for however its body reached the
/// answer. That last is the general rule and the reason the others are narrow: the restriction is
/// on racing *in a workflow body*, not on racing. In a step body, or outside a workflow, everything
/// the runtime offers is available.
///
/// **`Unpin`, which is contract rather than accident**: the run is already boxed, so a combinator
/// holding one of these as a branch can do so by `Pin::new(&mut _)` rather than pinning it a
/// second time.
///
/// ```no_run
/// # async fn one() -> dbos::Result<u32> { Ok(1) }
/// # async fn two() -> dbos::Result<u32> { Ok(2) }
/// async fn workflow(_: ()) -> dbos::Result<u32> {
///     // Each call takes its step ID as it is built, so these two get the same IDs on a replay,
///     // and `join!` then runs them concurrently.
///     let (a, b) = tokio::join!(dbos::step("one", one), dbos::step("two", two));
///     Ok(a? + b?)
/// }
/// ```
#[must_use = "a durable call that is not awaited never runs, and if it claimed a step id that id \
              is spent; await it, or hand it to a combinator"]
pub struct PendingStep<'a, T, E = crate::EngineOnly> {
    /// What the call is called, which is the name its checkpoint is checked against on replay.
    name: Arc<str>,
    /// Where this call was built, and the id it claimed there — `None` for one that never got
    /// as far as being placed.
    ///
    /// **Kept beside the run rather than only inside it**, because the run can only be asked once:
    /// it checks its placement as its first act and is then past that check for the rest of its
    /// life. A value that is `Send` and `Unpin` can be polled once and then moved, so the check
    /// has to be made by whatever is doing the polling — which is [`poll`](Future::poll), on every
    /// poll. Cheap to hold: a [`Ctx`] is a couple of `Arc`s.
    ///
    /// `None` is for a call that claims no position **anywhere**, which is not the same as
    /// claiming none *here*: a build that failed before it reached the counter
    /// ([`placed`](Self::placed)) never stood in any workflow, so there is nothing for the poll to
    /// hold it to and the run has the better answer to give. The three placements that take no id
    /// are still `Some`, because each of them says *where* — and being carried out of that place
    /// is exactly what they refuse.
    placement: Option<StepPlacement>,
    /// The run, built by the constructor and driven by whatever polls this.
    ///
    /// An `async fn` body does not begin until it is polled, so the future is built where the id
    /// is taken and this field is the whole of what runs.
    running: Pin<Box<dyn Future<Output = crate::Result<T, E>> + Send + 'a>>,
}

impl<'a, T, E> PendingStep<'a, T, E> {
    /// A durable call whose placement was decided at the call, running whatever `built` carried.
    ///
    /// **The one constructor every durable call with anything to run goes through**, so the shape
    /// they share is written once. `built` is what the call worked out before it had run anything:
    /// the placement it took, with whatever the run will need beside it — an executor, a second
    /// step id, an encoded payload — or the error that stopped it getting that far. Polled, it
    /// reports that error and only then hands the placement to `run`.
    ///
    /// **Nothing here allocates.** The id was spent by whoever built `built`, in the caller's own
    /// sequential order, which is the whole point of the exercise: a set of these built and then
    /// driven together takes the same slots on a replay however the futures interleave.
    ///
    /// **It does not check [`check_here`](StepPlacement::check_here) either**, and that is not an
    /// omission. What this returns is a [`PendingStep`], whose [`poll`](Future::poll) asks on
    /// every poll — which is stricter than a run asking once and is the whole reason the check
    /// lives there. A producer that wraps one of these in something else, rather than handing it
    /// back, is the one that has to ask for itself.
    ///
    /// `name` is the step name the call records under, and what a refusal names: a
    /// [`step_names`](crate::sysdb::types::step_names) constant for the library's own calls, and
    /// the workflow's own name where the call is a child start — which is why this takes anything
    /// that becomes an [`Arc<str>`] rather than a `&'static str`.
    pub(crate) fn placed<C, F, Fut>(name: impl Into<Arc<str>>, built: Built<C>, run: F) -> Self
    where
        C: Send + 'a,
        F: FnOnce(C, StepPlacement) -> Fut + Send + 'a,
        Fut: Future<Output = crate::Result<T, E>> + Send + 'a,
        T: 'a,
        E: 'a,
    {
        // Read off the placement rather than passed in, because the placement is where the id
        // already is and two copies of one number are two chances to disagree.
        let placement = built.as_ref().ok().map(|(_, placement)| placement.clone());
        Self {
            name: name.into(),
            placement,
            running: Box::pin(async move {
                // The build's own error, in the caller's channel. Reported at the poll rather
                // than at the call so that `dbos.cancel(id).await?` reads as it always did,
                // with one `?` at the end rather than one at each half.
                let (carried, placement) = built.map_err(Error::lift)?;
                run(carried, placement).await
            }),
        }
    }

    /// The same call, running `then` once it has its answer, replayed or not.
    pub(crate) fn after(self, then: impl FnOnce() + Send + 'a) -> Self
    where
        T: 'a,
        E: 'a,
    {
        let Self {
            name,
            placement,
            running,
        } = self;
        Self {
            name,
            placement,
            running: Box::pin(async move {
                let answer = running.await;
                then();
                answer
            }),
        }
    }

    /// A call that already has its answer and takes no step id — for a read whose stream has
    /// already ended, where there is nothing left to wait for or record.
    ///
    /// No placement, so the poll holds it to no workflow: it claimed no position anywhere.
    ///
    /// The answer is made when the call is polled, so the call holds no value of its own.
    pub(crate) fn settled(name: impl Into<Arc<str>>, answer: fn() -> crate::Result<T, E>) -> Self
    where
        T: 'a,
        E: 'a,
    {
        Self {
            name: name.into(),
            placement: None,
            running: Box::pin(async move { answer() }),
        }
    }

    /// What this call is called — the name its checkpoint is checked against on replay.
    #[must_use]
    pub fn name(&self) -> &str {
        &self.name
    }

    /// The id this call claimed when it was built, or `None` if it claimed none.
    ///
    /// `None` is not a failure. Outside a workflow there is no counter to draw from, and a step
    /// built inside another step is a plain call by the leaf rule.
    ///
    /// **Readable here because the run cannot be asked.** Once the call is a future the id is
    /// sealed inside it, and the callers that need to *name* one are all outside it — a `Debug`
    /// that says something, and a combinator reporting which branch a stale checkpoint meant.
    #[must_use]
    pub fn step_id(&self) -> Option<i32> {
        self.placement.as_ref().and_then(StepPlacement::step_id)
    }
}

impl<'a, T, E> PendingStep<'a, T, E> {
    /// Retargets this call's error channel through a conversion of the caller's.
    ///
    /// **For a race whose branches fail differently.** The branches of a
    /// [`select_step!`](crate::select_step) must agree on how they fail *before* any of them is
    /// awaited — [`Branches::push`](crate::__private::Branches::push) is what ties them together,
    /// and it runs at the build — so `map_err` on an arm's body is too late. This converts the
    /// call while it is still a value, which is early enough:
    ///
    /// ```ignore
    /// dbos::select_step! {
    ///     charged = billing.result().map_error(Mine::from) => charged?,
    ///     expired = dbos::sleep(deadline) => expired?,
    /// }
    /// ```
    ///
    /// [`lift`](Self::lift) is this with the conversion the compiler can write itself, and is what
    /// to reach for where the channel being left is the engine's. This is the other case: two
    /// application error types, where only the caller knows what one means in terms of the other.
    ///
    /// **The engine's own variants are carried across unchanged** — the conversion sees the
    /// application's error alone, which is the whole of `Error::map_application`'s job, so a
    /// cancellation stays a cancellation and a race still reads it as a control signal rather than
    /// as an outcome.
    ///
    /// **What is recorded is the error the call actually made.** This step writes its own row
    /// before it returns, in its own channel, so the conversion changes what the *caller* sees and
    /// not what the database holds — and a replay reads the original back and converts it again.
    /// A conversion that is a pure function of its input therefore replays identically, which is
    /// what `Fn + Copy` asks for and what a caller should keep to.
    ///
    /// The name and the placement are carried across unchanged, so this is the same call reported
    /// differently: it claims no new id, and the per-poll check still holds it to the workflow it
    /// was built in.
    #[must_use = "a durable call that is not awaited never runs, and if it claimed a step id that \
                  id is spent; await it, or hand it to a combinator"]
    pub fn map_error<F>(self, convert: impl Fn(E) -> F + Copy + Send + 'a) -> PendingStep<'a, T, F>
    where
        T: 'a,
        E: 'a,
        F: 'a,
    {
        let Self {
            name,
            placement,
            running,
        } = self;
        PendingStep {
            name,
            placement,
            running: Box::pin(async move {
                running
                    .await
                    .map_err(|failed| failed.map_application(convert))
            }),
        }
    }
}

impl<'a, T> PendingStep<'a, T, crate::EngineOnly> {
    /// Retargets an engine-channel call into the caller's own error channel.
    ///
    /// **For a race that mixes channels.** The branches of a
    /// [`select_step!`](crate::select_step) must agree on how they fail before any of them is
    /// awaited, so `map_err(Error::lift)` in an arm is too late: it converts the branch's
    /// *output*, where what has to change is its declared type. This converts the call itself,
    /// while it is still a value, which is early enough. The management methods on
    /// [`DBOS`](crate::DBOS) are where it comes up — they answer in the engine's channel and a
    /// workflow body rarely does — though from a workflow body most of their free forms, such as
    /// [`cancel_workflow`](crate::cancel_workflow), answer in the caller's channel and need none.
    /// The bulk resume and fork, [`resume_workflows`](crate::resume_workflows) and
    /// [`fork_workflows`](crate::fork_workflows), answer in the engine's and do.
    ///
    /// Only from the engine's channel, which is not so much a restriction as the whole reason it
    /// is sound: [`EngineOnly`](crate::EngineOnly) is uninhabited, so there is no application
    /// error to translate and nothing can be lost. Two *different* application error types have no
    /// such conversion, and a race across them is refused — rightly, since it would have no honest
    /// answer for what it returns.
    ///
    /// The name and the placement are carried across unchanged, so this is the same call reported
    /// differently: it claims no new id, and the per-poll check still holds it to the workflow it
    /// was built in.
    #[must_use = "a durable call that is not awaited never runs, and if it claimed a step id that \
                  id is spent; await it, or hand it to a combinator"]
    pub fn lift<F>(self) -> PendingStep<'a, T, F>
    where
        T: 'a,
        F: 'a,
    {
        self.map_error(|impossible| match impossible {})
    }
}

impl<T, E> Future for PendingStep<'_, T, E> {
    type Output = crate::Result<T, E>;

    fn poll(self: Pin<&mut Self>, cx: &mut std::task::Context<'_>) -> Poll<Self::Output> {
        // `get_mut` rather than a projection: every field is `Unpin`, the run because it is
        // already a `Pin<Box<_>>`, so there is nothing here for pinning to protect.
        let this = self.get_mut();
        // **Every poll, not only the first.** The run checks its placement as its first act, but
        // it is past that check forever after, and this value is `Send` and `Unpin` — so a call
        // polled once where it belongs and then moved would go on running under the context it
        // captured, recording under a workflow that is no longer the one around it. Being polled
        // is the only moment anything can tell where this call now stands, so the question is
        // asked here and asked again each time.
        //
        // Affordable at that rate because it borrows: `with_current` rather than `current`, so
        // the check is a thread-local read and two pointer comparisons rather than a `Ctx` clone's
        // three atomic increments on refcounts every concurrent step of this workflow shares. The
        // first poll asks twice, once here and once inside the run, which is the price of the run
        // needing the answer rather than merely needing it to be yes.
        //
        // A call with no placement at all is one whose build failed before it could take an id.
        // It claims no position anywhere, so there is nothing here to hold it to, and the run
        // reports the build's own error — which says more than a refusal would.
        if let Some(placement) = &this.placement
            && let Err(refused) = Ctx::with_current(|here| placement.check_here(&this.name, here))
        {
            return Poll::Ready(Err(refused));
        }
        this.running.as_mut().poll(cx)
    }
}

impl<T, E> std::fmt::Debug for PendingStep<'_, T, E> {
    /// The identity, which is all there is to say: the run is an opaque future.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PendingStep")
            .field("name", &self.name)
            .field("step_id", &self.step_id())
            .finish_non_exhaustive()
    }
}

/// Whether a call is durable where it is being polled, and what to record if it is.
///
/// What [`StepPlacement::check_here`] answers for a call it accepts. Two states rather than an
/// `Option`, because the caller has to handle both and a name is what stops one being forgotten —
/// an unnamed `None` here would quietly mean *run this undurably*. A refusal is not among them:
/// that is the `Err` half.
pub(crate) enum StepDurability<'a> {
    /// Durable: record it, under this workflow and this id.
    ///
    /// Borrowed from the placement, which outlives the call that is asking, so nothing is cloned
    /// to answer a question about where it stands.
    Recorded { ctx: &'a Ctx, step_id: i32 },
    /// Undurable, and rightly so: it claimed no id, and this is a place that expects none of it.
    Plain,
}

/// Rebuilds the error a recorded step failed with.
///
/// The same error, not a description of it: an application failure comes back as its own variant
/// with its own fields, and an engine failure as the variant it was. The only payloads that do not
/// survive are the `serde_json::Error` sources, which arrive absent rather than different.
///
/// Read in the encoding its `tag` names, as a workflow's error is: [`decode_error`], so a portable
/// one is rebuilt from its envelope. A tag this SDK cannot read is
/// [`Error::UnknownSerialization`], as it is for every other payload.
///
/// Falls back to a plain message when the bytes, in a built-in encoding, are not one of ours — an
/// error some other build wrote in a shape this one does not know. A readable message beats a
/// decode failure standing in for somebody else's error. A custom serializer's text is no
/// readable message, so one it cannot decode is reported as [`Error::Deserialization`].
pub(crate) fn revive<E: DurableError>(
    recorded: &str,
    tag: Option<&str>,
    configured: &Serializer,
    step: &str,
) -> Error<E> {
    match PayloadEncoding::of(tag, configured) {
        Err(unknown) => unknown,
        Ok(encoding) => decode_error(recorded, &encoding).unwrap_or_else(|| Error::StepFailed {
            step: step.to_owned(),
            message: recorded.to_owned(),
        }),
    }
}

/// A step's error as its row records it, and the error to hand the body.
///
/// **The error itself, encoded, not a description of it**: a replay gives back the error that
/// failed exactly as it gives back the value that succeeded, and the body gets the error as it was.
///
/// **Total, like a workflow's**, because a step that ran owes its position an outcome. An error the
/// encoding refuses is recorded as [`EncodedError::refused`] records it, and the body is then handed
/// what a replay will read back from that, not the error it could not record: a body that handles
/// the error and carries on has to take the same branch on every execution.
fn encode_step_error<E: DurableError>(
    error: Error<E>,
    encoding: &PayloadEncoding,
    configured: &Serializer,
    name: &str,
) -> (String, Error<E>) {
    match encode_error::<E, EngineOnly>(&error, encoding) {
        Ok(encoded) => (encoded, error),
        Err(refused) => {
            let recorded = EncodedError::refused(&error, refused, encoding.clone(), "step error");
            let replayed = revive(&recorded.encoded, Some(encoding.name()), configured, name);
            (recorded.encoded, replayed)
        }
    }
}

/// [`Error::InvalidArgument`] for a name holding a NUL, which the database can't store.
///
/// Refused at the call rather than by the database. A step is recorded under its name, so there
/// would be nowhere to record the database's refusal, and the step's body would have run.
pub(crate) fn refuse_nul_name<E>(operation: &'static str, name: &str) -> Result<(), Error<E>> {
    if name.contains('\0') {
        return Err(Error::InvalidArgument {
            operation: operation.into(),
            detail: format!("a name cannot contain a NUL character, got {name:?}"),
        });
    }
    Ok(())
}

/// [`refuse_nul_name`] for each part of a workflow's name.
pub(crate) fn refuse_nul_workflow_name(
    operation: &'static str,
    name: &QualifiedWorkflowName,
) -> crate::Result<()> {
    [Some(name.name()), name.class_name(), name.config_name()]
        .into_iter()
        .flatten()
        .try_for_each(|part| refuse_nul_name(operation, part))
}

/// [`Error::InvalidArgument`] to `operation` for any of `values` holding a NUL, which the database
/// can't store.
///
/// The system database refuses the same values, but only once the call has taken its step id; a
/// surface asks here first, so that a refusal takes none. It is the system database's own check,
/// so the two can't disagree.
pub(crate) fn refuse_nul_argument<'s, E>(
    operation: &'static str,
    field: &'static str,
    values: impl IntoIterator<Item = &'s str>,
) -> Result<(), Error<E>> {
    crate::sysdb::types::refuse_nuls(field, values)
        .map_err(|error| Error::refused_argument(operation, error))
}

/// Where a durable call stands: which of the workflow's step ids it occupies, if any.
///
/// **One type for both kinds of step.** A *user step* is what [`step`](crate::step()) and
/// [`step_with`](crate::step_with) build: a body the caller wrote, a retry policy, a timeout. A
/// *library step* is one this crate writes on the caller's behalf — awaiting a workflow's result,
/// waiting on a set of handles, reading or setting an event, a checkpointed management call. They
/// differ in what runs and in nothing that matters here: each occupies one step id, records its
/// answer under it, and must not be performed twice by a replay. So both ask this question, and
/// take their answer from [`here`](Self::here) or [`of`](Self::of).
///
/// Decides two independent things: whether the call is checkpointed, and whether there is a
/// surrounding workflow that a *cancelled awaited workflow* would otherwise be confused with.
///
/// `Clone` because a [`PendingStep`] holds one and hands another to its run: the run needs the
/// answer, and the poll needs to ask again. A [`Ctx`] is a couple of `Arc`s, so a copy is cheap
/// and both halves see one placement, never two that could disagree.
#[derive(Clone)]
pub(crate) enum StepPlacement {
    /// Not inside a workflow. Nothing is recorded, and there is no other workflow here for an
    /// awaited one to be confused with.
    Outside,
    /// Inside a step's body, so a plain call by the leaf rule: the step's own checkpoint stands
    /// for everything its body did, and allocating an id inside one would shift every later step
    /// onto the wrong replay slot.
    ///
    /// Carries the body's own [`Ctx`], so a call built here and polled anywhere else is refused
    /// rather than run unrecorded where a checkpoint was expected. Its
    /// [`step_marker`](Ctx::step_marker) is the only thing that can tell the two places apart,
    /// since they share a workflow id, and being process-unique it settles the comparison on its
    /// own. The id the refusal's message needs comes off the same `Ctx`, which is why there is no
    /// copy of it here — the same reason [`Recorded`](Self::Recorded) holds one.
    ///
    /// **Only ever built where that marker is present.** [`here`](Self::here) and [`of`](Self::of)
    /// are the only constructors, and each reaches this arm only for a `Ctx` inside a step body.
    InsideStep { ctx: Ctx },
    /// Inside a workflow at a step boundary: this call is a step of that workflow.
    ///
    /// Holds the [`Ctx`] rather than a copy of its workflow id, because a user step needs it to
    /// run the body under, and every reader of the id can take it from here. Only reachable when
    /// the serving connection *is* this workflow's, which is what makes that sound.
    Recorded { ctx: Ctx, step_id: i32 },
}

impl StepPlacement {
    /// Where a call reached through `db_conn` stands, allocating the step id if it is to be
    /// recorded.
    ///
    /// **Allocating is the point, and it happens here rather than at the write**: the position of
    /// this call in the workflow has to be the same on the replay as it was on the run, so the id
    /// is taken before anything that could fail and before the check it gates.
    ///
    /// `operation` names the call for [`Error::WrongInstance`], which is the one error this can
    /// return.
    pub(crate) fn of(db_conn: &Arc<DbConnection>, operation: &'static str) -> Result<Self, Error> {
        let Some(ctx) = Ctx::current() else {
            return Ok(Self::Outside);
        };
        // Before the connection, because inside a step nothing is checkpointed whoever the
        // connection belongs to, and there is then nothing for the halves below to disagree
        // about. `DBOS::get_event` orders its own two checks the same way.
        if ctx.step_marker().is_some() {
            return Ok(Self::InsideStep { ctx });
        }
        // Where the two halves would be combined: a step id is about to come from this workflow's
        // counter while the write goes through the caller's own connection. Another instance's
        // connection would record where the workflow that allocated the id cannot see it, so it is
        // refused. A client's call never reaches here: it places through `here` and records
        // through the workflow's own connection.
        if !Arc::ptr_eq(ctx.executor().db_connection(), db_conn) {
            return Err(Error::WrongInstance {
                operation: operation.into(),
            });
        }
        let step_id = ctx.next_step_id();
        Ok(Self::Recorded { ctx, step_id })
    }

    /// Where a call reached through `db_conn` stands: a client's by [`here`](Self::here), an
    /// application's by [`of`](Self::of).
    pub(crate) fn through(
        db_conn: &Arc<DbConnection>,
        operation: &'static str,
    ) -> Result<Self, Error> {
        match db_conn.owner() {
            Owner::Client => Ok(Self::here()),
            Owner::Application => Self::of(db_conn, operation),
        }
    }

    /// Where a call served by `executor` stands, with that executor kept beside the placement.
    ///
    /// [`of`](Self::of) with the executor threaded through, which is the pair every
    /// [`PendingStep::placed`] caller needs: the placement says whether to record and under which
    /// id, and the executor is what the run talks to the database through.
    ///
    /// **`executor` is a `Result` so that a refusal upstream of the placement is carried rather
    /// than raised.** [`DBOS::executor`](crate::DBOS) answers [`Error::NotLaunched`] for an
    /// instance that was never launched, and a caller that wrote `dbos.cancel(id).await?` should
    /// meet that at the `?` it already has rather than at a second one the conversion would
    /// otherwise force on it. Threading it through here also fixes the order: the launch is
    /// checked before any id is taken, so a call to an unlaunched instance moves no counter.
    pub(crate) fn taken(
        executor: Result<Arc<Executor>, Error>,
        operation: &'static str,
    ) -> Result<(Arc<Executor>, Self), Error> {
        let executor = executor?;
        let placement = Self::of(executor.db_connection(), operation)?;
        Ok((executor, placement))
    }

    /// The ambient workflow's connection, or [`Error::NotInWorkflow`] naming the call that
    /// wanted it.
    ///
    /// **What the *free* forms of the library calls stand on.** `send`, `send_bulk`,
    /// `select_workflow`, `join_workflows`, the stream reads and the management surface's free
    /// forms (`cancel_workflow`, `fork_workflow` and the rest) have no handle to take an executor
    /// from, so being inside a workflow is the whole of what makes them callable — which is why
    /// each has a [`DBOS`](crate::DBOS) form for everyone else, and why
    /// [`get_event`](crate::get_event)'s free form follows the same rule.
    ///
    /// Here rather than in each of those modules because it is one function: the question of how
    /// a call reaches the executor that will serve it belongs beside [`taken`](Self::taken), which
    /// asks the other half of it.
    ///
    /// `operation` names the caller for the error, which is the only thing that differs between
    /// them.
    pub(crate) fn ambient_db_connection(
        operation: &'static str,
    ) -> Result<Arc<DbConnection>, Error> {
        Ctx::current()
            .map(|ctx| Arc::clone(ctx.executor().db_connection()))
            .ok_or(Error::NotInWorkflow {
                operation: operation.into(),
            })
    }

    /// Where a call served by the ambient workflow's own executor stands.
    ///
    /// [`of`](Self::of) with no second connection to disagree with, which is every *user* step and
    /// every call a [`Client`](crate::Client) makes: [`step`](crate::step()) is always served by
    /// the workflow it is written in, and a client's call records through the workflow's own
    /// connection, so [`Error::WrongInstance`] cannot arise. That is the whole of why this cannot
    /// fail where `of` can.
    ///
    /// Allocating is the point, and it happens here rather than at the poll: the position of this
    /// call has to be the same on the replay as it was on the run, and building is what fixes it.
    pub(crate) fn here() -> Self {
        Ctx::current().map_or(Self::Outside, Self::at)
    }

    /// [`here`](Self::here) for a caller that is already holding the context.
    ///
    /// The same decision, minus the read of the ambient context that `here` makes for itself.
    /// Several library calls refuse from that context before they may place — a call outside a
    /// workflow, or inside a step, or one whose payload will not encode — and the refusals have to
    /// happen before the id is claimed, so those callers hold a [`Ctx`] by the time they get here.
    /// Handing it over means one read rather than two, and means the context that refused and the
    /// context that placed are the same value rather than two reads that agreed.
    ///
    /// `here` is this composed with that read, which is why `Outside` is the only answer it adds.
    pub(crate) fn at(ctx: Ctx) -> Self {
        if ctx.step_marker().is_some() {
            return Self::InsideStep { ctx };
        }
        let step_id = ctx.next_step_id();
        Self::Recorded { ctx, step_id }
    }

    /// One more id from the same counter this placement drew from, or `None` where it drew none.
    ///
    /// **For the calls that are two steps rather than one.** A read waits, so it records the read
    /// and its deadline under consecutive ids — `get_event` and `recv` both — and only the first
    /// of them fits in a placement. Taking the second from here rather than from the ambient
    /// context is what makes the pair one decision: a placement that recorded nothing has no
    /// second id either, so the two can never disagree about whether the call is checkpointed.
    pub(crate) fn next_step_id(&self) -> Option<i32> {
        match self {
            Self::Recorded { ctx, .. } => Some(ctx.next_step_id()),
            Self::Outside | Self::InsideStep { .. } => None,
        }
    }

    /// The id this call claimed, or `None` where it claimed none.
    pub(crate) fn step_id(&self) -> Option<i32> {
        match self {
            Self::Recorded { step_id, .. } => Some(*step_id),
            Self::Outside | Self::InsideStep { .. } => None,
        }
    }

    /// How to describe this place in [`Error::StepBuiltElsewhere`].
    ///
    /// Every arm is a [`Ctx`] or the absence of one, so they go through
    /// [`describe`](Self::describe) — the same function the *polled* side of that error uses, so
    /// the two halves of one message cannot end up in different dialects.
    pub(crate) fn whereabouts(&self) -> std::borrow::Cow<'static, str> {
        match self {
            Self::Recorded { ctx, .. } | Self::InsideStep { ctx } => Self::describe(Some(ctx)),
            Self::Outside => Self::describe(None),
        }
    }

    /// How to describe the place a call is *standing*, given the context in scope there.
    ///
    /// The counterpart to [`whereabouts`](Self::whereabouts) and deliberately the same three
    /// phrasings: a refusal names where the call was built and where it was polled, and a reader
    /// comparing them should be comparing places rather than wordings. Reads the context rather
    /// than building a placement from it, because placing costs a step id and describing must not.
    pub(crate) fn describe(ctx: Option<&Ctx>) -> std::borrow::Cow<'static, str> {
        match ctx {
            Some(ctx) if ctx.step_marker().is_some() => {
                format!("inside a step of workflow {}", ctx.workflow_id()).into()
            }
            Some(ctx) => format!("in workflow {}", ctx.workflow_id()).into(),
            None => "outside a workflow".into(),
        }
    }

    /// Whether a call built here may be polled where `ambient` is the context in scope, and what
    /// polling it there means.
    ///
    /// **The rule the step id implies, and it lives on the placement because every producer needs
    /// it.** An id is a claim on one position in one workflow, so a call carried somewhere that
    /// cannot honour it is refused rather than run: the alternatives are recording it under the
    /// wrong workflow's id, or running it unrecorded where the surrounding workflow expects a
    /// checkpoint and every replay would run it again. [`step`](crate::step()) asks this at the
    /// run, and [`PendingStep`]'s poll asks it for every placed call.
    ///
    /// `step` names the call for [`Error::StepBuiltElsewhere`].
    pub(crate) fn check_here<E>(
        &self,
        step: &str,
        ambient: Option<&Ctx>,
    ) -> crate::Result<StepDurability<'_>, E> {
        match (self, ambient) {
            // The ordinary durable case: built at a step boundary of this workflow, polled at one.
            // No step body may be in scope on either side, or this is a call claimed in the
            // workflow proper and carried *into* a step body, where its checkpoint would sit
            // beneath a step whose own row already covers whatever that body did.
            //
            // By execution identity rather than by workflow id: an id is a position in one
            // counter, and a second instance serving the same workflow, or a second execution of
            // it, has a counter of its own that this id means nothing in. Matching strings would
            // let the run write through the executor it captured while the workflow around it
            // belongs to the other.
            (Self::Recorded { ctx, step_id }, Some(here))
                if here.is_same_execution(ctx) && here.step_marker().is_none() =>
            {
                Ok(StepDurability::Recorded {
                    ctx,
                    step_id: *step_id,
                })
            }
            // Took no id, and is polled in the same step body it was built in. Compared by marker
            // alone: it is process-unique, so equal markers are the same body and therefore the
            // same workflow. The `is_some` is what keeps that true — two absent markers are not a
            // match, they are the workflow proper twice — and it holds by construction.
            (Self::InsideStep { ctx }, Some(here))
                if ctx.step_marker().is_some() && here.step_marker() == ctx.step_marker() =>
            {
                Ok(StepDurability::Plain)
            }
            (Self::Outside, None) => Ok(StepDurability::Plain),
            // Everything else is a claim nobody here can honour.
            //
            // Both places are described the same way, except when both are step bodies: two
            // different bodies of one workflow describe identically, and a refusal reading "built
            // inside a step of workflow w but polled inside a step of workflow w" names one place
            // twice and explains nothing. The marker is what told them apart, so the message says
            // so.
            _ => Err(Error::StepBuiltElsewhere {
                step: step.to_owned(),
                built: self.whereabouts(),
                polled: match ambient {
                    Some(here)
                        if here.step_marker().is_some()
                            && matches!(self, Self::InsideStep { .. }) =>
                    {
                        format!("inside a different step of workflow {}", here.workflow_id()).into()
                    }
                    here => Self::describe(here),
                },
            }),
        }
    }

    /// Whether there is a surrounding workflow — true wherever a cancelled *awaited* workflow has
    /// to be distinguished from this caller being cancelled.
    pub(crate) fn inside_a_workflow(&self) -> bool {
        !matches!(self, Self::Outside)
    }

    /// The workflow making this call, recorded or not: `Some` inside a step body too, where
    /// [`step_position`](Self::step_position) is `None`. `None` outside a workflow.
    pub(crate) fn workflow_id(&self) -> Option<&str> {
        match self {
            Self::Recorded { ctx, .. } | Self::InsideStep { ctx } => Some(ctx.workflow_id()),
            Self::Outside => None,
        }
    }

    /// The workflow and step id this call is recorded under, if it is recorded at all: what a
    /// replay read needs, which is not fenced.
    pub(crate) fn step_position(&self) -> Option<StepPosition<'_>> {
        match self {
            Self::Recorded { ctx, step_id } => Some(StepPosition {
                workflow_id: ctx.workflow_id(),
                step_id: *step_id,
            }),
            _ => None,
        }
    }

    /// The step this call is recorded under and the execution writing it, if it is recorded:
    /// what a fenced write presents.
    pub(crate) fn step_writer(&self) -> Option<StepWriter<'_>> {
        match self {
            Self::Recorded { ctx, step_id } => Some(StepWriter {
                workflow_id: ctx.workflow_id(),
                step_id: *step_id,
                owner_xid: ctx.owner_xid(),
            }),
            _ => None,
        }
    }

    /// The execution this call is made by, wherever there is one: in the workflow proper, and
    /// inside one of its steps. Its writes land only while it still owns its workflow.
    pub(crate) fn owner(&self) -> Option<WorkflowOwner<'_>> {
        match self {
            Self::Recorded { ctx, .. } | Self::InsideStep { ctx } => Some(ctx.owner()),
            _ => None,
        }
    }

    /// The executor serving this call, where the placement knows one.
    ///
    /// **`Some` wherever there is a workflow**, including inside a step body, where the call is
    /// plain but still has an instance behind it. `None` is [`Outside`](Self::Outside), which has
    /// no instance in scope.
    ///
    /// **For callers that would otherwise read the ambient context twice** — once for the
    /// executor and once through [`here`](Self::here) for the placement. Taking both from one
    /// value is a clone cheaper, and it is what makes "an executor and an id, or neither" hold by
    /// construction rather than because two reads of the same task-local agreed.
    pub(crate) fn executor(&self) -> Option<&Arc<Executor>> {
        match self {
            Self::Recorded { ctx, .. } | Self::InsideStep { ctx } => Some(ctx.executor()),
            Self::Outside => None,
        }
    }

    /// Reads back what this call recorded, if this workflow has run this far before.
    ///
    /// `check_step` compares the recorded name, so a call whose position now holds some other
    /// step is already [`Error::UnexpectedStep`](crate::sysdb::Error::UnexpectedStep) before this
    /// returns — which is the determinism check, not an incidental one.
    ///
    /// **Named for the layer below rather than for this type.** `check`/[`record`](Self::record)
    /// is the pair `sysdb` already uses — `check_step`/`record_step`,
    /// `check_child_result`/`record_child_result` — and this is the thin wrapper over the first of
    /// them. It also keeps the word `Recorded` meaning one thing: it is a
    /// [`StepPlacement`] variant, describing where the caller stands, and a method of the same name
    /// describing a step row would be the same word for two unrelated things.
    pub(crate) async fn check(
        &self,
        db_conn: &DbConnection,
        step_name: &str,
    ) -> Result<Option<StepRecord>, Error> {
        let Some(StepPosition {
            workflow_id,
            step_id,
        }) = self.step_position()
        else {
            return Ok(None);
        };
        db_conn
            .sysdb()
            .check_step(workflow_id, step_id, step_name)
            .await
            .map_err(Error::from_sysdb)
    }

    /// Records what this call answered, so [`check`](Self::check) finds it.
    ///
    /// `started_at` is when the operation began rather than when it finished being written down,
    /// so a workflow's timeline shows the wait. It is paired with a completion stamped here, and
    /// the pair is what makes the write idempotent for this caller's retry and a conflict for a
    /// step recorded twice — see [`StepTiming::completed_at`].
    ///
    /// A no-op where nothing is checkpointed, so a caller need not branch: the placement already
    /// decided, and repeating the decision at every call site is how the two halves drift apart.
    ///
    /// Pairs with [`check`](Self::check), as `record_step` pairs with `check_step`.
    pub(crate) async fn record(
        &self,
        db_conn: &DbConnection,
        step_name: &str,
        outcome: Outcome<'_>,
        started_at: Timestamp,
    ) -> Result<(), Error> {
        let tag = Some(db_conn.serializer().name());
        self.write(db_conn, step_name, outcome, tag, started_at)
            .await
    }

    /// [`record`](Self::record) under `serialization` rather than the connection's own tag.
    async fn write(
        &self,
        db_conn: &DbConnection,
        step_name: &str,
        outcome: Outcome<'_>,
        serialization: Option<&str>,
        started_at: Timestamp,
    ) -> Result<(), Error> {
        let Some(StepWriter {
            workflow_id,
            step_id,
            owner_xid,
        }) = self.step_writer()
        else {
            return Ok(());
        };
        db_conn
            .sysdb()
            .record_step(
                workflow_id,
                step_id,
                step_name,
                outcome,
                serialization,
                Some(StepTiming {
                    started_at,
                    completed_at: Timestamp::now(),
                }),
                owner_xid,
            )
            .await
            .map_err(Error::from_sysdb)
    }

    /// The connection a recorded call checks and records through: the workflow's own.
    pub(crate) fn recorder(&self) -> Option<&Arc<DbConnection>> {
        match self {
            Self::Recorded { ctx, .. } => Some(ctx.executor().db_connection()),
            Self::Outside | Self::InsideStep { .. } => None,
        }
    }

    /// What this call recorded, read back through `codec`; `None` where it recorded nothing.
    pub(crate) async fn replay<T, C, E>(
        &self,
        name: &str,
        codec: &C,
    ) -> crate::Result<Option<C::Out>, E>
    where
        C: AnswerCodec<T>,
        E: DurableError,
    {
        let Some(recorder) = self.recorder() else {
            return Ok(None);
        };
        let Some(recorded) = self.check(recorder, name).await.map_err(Error::lift)? else {
            return Ok(None);
        };
        tracing::debug!(
            step_id = ?self.step_id(),
            step_name = name,
            "the step replays from its checkpoint"
        );
        let tag = recorded.serialization.as_deref();
        match recorded.error {
            Some(error) => Err(revive(&error, tag, recorder.serializer(), name)),
            None => codec
                .decode(recorded.output.as_deref(), tag, recorder.serializer())
                .map(Some)
                .map_err(Error::lift),
        }
    }

    /// Records `answer` through `codec` and hands it back. An answer the codec refuses is
    /// recorded as the call's error; an error goes through [`fail`](Self::fail).
    pub(crate) async fn settle<T, C, E>(
        &self,
        name: &str,
        codec: &C,
        started_at: Timestamp,
        answer: crate::Result<T, E>,
    ) -> crate::Result<T, E>
    where
        C: AnswerCodec<T>,
        E: DurableError,
    {
        let Some(recorder) = self.recorder() else {
            return answer;
        };
        let value = match answer {
            Ok(value) => value,
            Err(error) => return Err(self.fail(name, started_at, error).await),
        };
        let refused = match codec.encode(&value, recorder.serializer()) {
            Ok(encoded) => {
                let outcome = Outcome::Output(encoded.output.as_deref());
                let tag = encoded.serialization.as_deref();
                self.write(recorder, name, outcome, tag, started_at)
                    .await
                    .map_err(Error::lift)?;
                tracing::debug!(
                    step_id = ?self.step_id(),
                    step_name = name,
                    "the step ran; its output is recorded"
                );
                None
            }
            Err(refused) => Some(refused),
        };
        let Some(refused) = refused else {
            return Ok(value);
        };
        tracing::warn!(
            step_id = ?self.step_id(),
            step_name = name,
            error = %refused,
            "the step's result could not be encoded; it is recorded as the step's error"
        );
        Err(self.fail(name, started_at, refused.lift()).await)
    }

    /// Records `error` as this call's answer and returns what the call answers with. A control
    /// error is returned unrecorded, and so is a failure of the record itself.
    pub(crate) async fn fail<E: DurableError>(
        &self,
        name: &str,
        started_at: Timestamp,
        error: Error<E>,
    ) -> Error<E> {
        let Some(recorder) = self.recorder() else {
            return error;
        };
        if error.control().is_some() {
            return error;
        }
        let encoding = recorder.serializer().encoding();
        let (encoded, answer) = encode_step_error(error, &encoding, recorder.serializer(), name);
        let outcome = Outcome::Error(&encoded);
        match self
            .write(recorder, name, outcome, Some(encoding.name()), started_at)
            .await
        {
            Ok(()) => {
                tracing::debug!(
                    step_id = ?self.step_id(),
                    step_name = name,
                    "the step failed; its error is recorded"
                );
                answer
            }
            Err(unrecorded) => unrecorded.lift(),
        }
    }

    /// Records `error` as this call's answer, where the system database's own runner would have
    /// recorded it: for a refusal decided above that layer, by a call whose replay the system
    /// database answers.
    ///
    /// Encoded through the step codec, as the runner encodes the failures it records, so the
    /// replay's step check decodes it back as the same [`sysdb::Error`](crate::sysdb::Error).
    /// [`record`](Self::record) would encode it as this crate's [`Error`], which that check does
    /// not read. A no-op where nothing is checkpointed, like `record`.
    ///
    /// Returns the error the call answers with: `error` itself, or, where the codec refuses it,
    /// the stand-in recorded in its place, which is what a replay reads back. See
    /// [`encode_step_error`](crate::sysdb::types::encode_step_error).
    pub(crate) async fn record_error(
        &self,
        db_conn: &DbConnection,
        step_name: &str,
        error: crate::sysdb::Error,
        started_at: Timestamp,
    ) -> Result<crate::sysdb::Error, Error> {
        let Some(StepWriter {
            workflow_id,
            step_id,
            owner_xid,
        }) = self.step_writer()
        else {
            return Ok(error);
        };
        let (recorded, stand_in) = crate::sysdb::types::encode_step_error(
            workflow_id,
            step_id,
            step_name,
            db_conn.serializer(),
            &error,
            crate::sysdb::types::ErrorRecord::Plain,
        )
        .map_err(Error::from_sysdb)?;
        db_conn
            .sysdb()
            .record_step(
                workflow_id,
                step_id,
                step_name,
                Outcome::Error(&recorded.value),
                recorded.serialization.as_deref(),
                Some(StepTiming {
                    started_at,
                    completed_at: Timestamp::now(),
                }),
                owner_xid,
            )
            .await
            .map_err(Error::from_sysdb)?;
        Ok(stand_in.unwrap_or(error))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::EngineOnly;
    use crate::context::StepStatus;
    use tokio_util::sync::CancellationToken;

    /// A launched instance and three contexts of one workflow: the workflow proper, and one inside
    /// each of two different step bodies.
    ///
    /// A real `Ctx` needs a real `Executor`, which needs a database — but nothing below writes a
    /// row or reads one. [`StepPlacement::check_here`] is a decision about two contexts, so these
    /// are the whole of its input, and the placements are built by hand rather than by `here`,
    /// which would spend a step id per case.
    ///
    /// **Two step bodies rather than one**, because the marker's *value* is what tells them apart
    /// and only a second body can show that it does. Everything else the rule asks is answered by
    /// the marker merely being there.
    async fn contexts() -> (Ctx, Ctx, Ctx, crate::DBOS, dbos_test_support::TestDatabase) {
        let db = dbos_test_support::test_database().await;
        let dbos = crate::DBOS::new(crate::Config {
            migrate: false,
            app_version: Some("1.0.0".to_owned()),
            ..crate::Config::new("placement-test", db.url())
        });
        dbos.launch().await.expect("launch failed");
        let proper = Ctx::new(
            dbos.executor("test").expect("launched"),
            "wf",
            crate::context::TEST_OWNER,
            None,
            crate::serialization::PayloadEncoding::Native,
        );
        // The only way to hold one: the marker is bound by the scope, so the body reads it back
        // out. What a step body's own calls see.
        let body = || {
            proper.in_step_scope(CancellationToken::new(), StepStatus::first(0), async {
                Ctx::current().expect("inside the scope")
            })
        };
        let in_step = body().await;
        let sibling = body().await;
        assert_ne!(
            in_step.step_marker(),
            sibling.step_marker(),
            "each entry into a step body is a body of its own"
        );
        (proper, in_step, sibling, dbos, db)
    }

    /// A recorded error that is not one of ours degrades to its text, rather than failing the
    /// replay on a decode.
    #[test]
    fn a_step_error_that_does_not_decode_revives_as_its_text() {
        let revived = revive::<EngineOnly>(
            "sealed",
            Some("rust_serde"),
            &Serializer::RustSerde,
            "charge",
        );
        assert!(
            matches!(&revived, Error::StepFailed { step, message } if step == "charge" && message == "sealed"),
            "{revived:?}"
        );
    }

    /// A recorded error in an encoding this SDK cannot read is reported as that, as any other
    /// payload's is, rather than passed off as the step's failure.
    #[test]
    fn a_step_error_in_an_unknown_encoding_is_reported() {
        let revived = revive::<EngineOnly>(
            "sealed",
            Some("backwards_json"),
            &Serializer::RustSerde,
            "charge",
        );
        assert!(
            matches!(&revived, Error::UnknownSerialization { name } if name == "backwards_json"),
            "{revived:?}"
        );
    }

    /// A step error recorded portably is rebuilt from its envelope, as a workflow's is, rather than
    /// read as native bytes that do not fit and degraded to its text.
    #[test]
    fn a_portable_step_error_revives_as_itself() {
        let recorded = crate::serialization::encode_error::<EngineOnly, EngineOnly>(
            &Error::StepFailed {
                step: "charge".to_owned(),
                message: "declined".to_owned(),
            },
            &PayloadEncoding::Portable,
        )
        .unwrap();
        let revived = revive::<EngineOnly>(
            &recorded,
            Some(crate::serialization::PORTABLE_JSON),
            &Serializer::RustSerde,
            "other",
        );
        assert!(
            matches!(&revived, Error::StepFailed { step, message } if step == "charge" && message == "declined"),
            "{revived:?}"
        );
    }

    fn durability(outcome: &crate::Result<StepDurability<'_>, EngineOnly>) -> &'static str {
        match outcome {
            Ok(StepDurability::Recorded { .. }) => "recorded",
            Ok(StepDurability::Plain) => "plain",
            Err(Error::StepBuiltElsewhere { .. }) => "refused",
            Err(other) => panic!("unexpected error: {other:?}"),
        }
    }

    /// Every combination of where a call was built and where it is polled, in one place.
    ///
    /// The table is the point: the rule is a decision over two contexts and reading it as a table
    /// is how a missing arm shows. Three accept and the rest refuse, which is the sentence the
    /// error's own documentation makes.
    #[tokio::test]
    async fn a_call_is_durable_only_where_its_id_means_something() {
        let (proper, in_step, sibling, dbos, _db) = contexts().await;
        let other = Ctx::new(
            dbos.executor("test").expect("launched"),
            "wf-other",
            crate::context::TEST_OWNER,
            None,
            crate::serialization::PayloadEncoding::Native,
        );
        // The same workflow *id* under a second context, which is what a recovery re-run is. Its
        // step counter starts from zero again, so an id from the first execution means nothing in
        // it — and comparing ids rather than execution identity is exactly what would miss that.
        let rerun = Ctx::new(
            dbos.executor("test").expect("launched"),
            "wf",
            crate::context::TEST_OWNER,
            None,
            crate::serialization::PayloadEncoding::Native,
        );
        let recorded = StepPlacement::Recorded {
            ctx: proper.clone(),
            step_id: 0,
        };
        let inside = StepPlacement::InsideStep {
            ctx: in_step.clone(),
        };

        for (built, polled, expected, why) in [
            (
                &recorded,
                Some(&proper),
                "recorded",
                "built and polled at a step boundary",
            ),
            (
                &recorded,
                Some(&in_step),
                "refused",
                "carried into a step body",
            ),
            (&recorded, None, "refused", "carried out of the workflow"),
            (
                &recorded,
                Some(&other),
                "refused",
                "carried into another workflow",
            ),
            (
                &recorded,
                Some(&rerun),
                "refused",
                "carried into a second execution of the same workflow id",
            ),
            (&inside, Some(&in_step), "plain", "the body it was built in"),
            (
                &inside,
                Some(&proper),
                "refused",
                "escaped to the workflow proper",
            ),
            (&inside, None, "refused", "escaped the workflow"),
            // The one row the marker's *value* decides. Every other case here turns on the marker
            // being present or absent, so a rule comparing only presence would pass them all.
            (
                &inside,
                Some(&sibling),
                "refused",
                "carried into another step's body",
            ),
            (
                &StepPlacement::Outside,
                None,
                "plain",
                "no workflow either side",
            ),
            (
                &StepPlacement::Outside,
                Some(&proper),
                "refused",
                "built before the workflow",
            ),
            (
                &StepPlacement::Outside,
                Some(&in_step),
                "refused",
                "built before the step",
            ),
        ] {
            assert_eq!(
                durability(&built.check_here::<EngineOnly>("call", polled)),
                expected,
                "{why}: built {}, polled {}",
                built.whereabouts(),
                StepPlacement::describe(polled)
            );
        }

        dbos.shutdown().await;
    }

    /// A refusal names two places, and it has to name them the same way.
    ///
    /// Both halves come from one describer, so this is what says they still do.
    #[tokio::test]
    async fn a_refusal_names_where_it_was_built_and_where_it_is_polled() {
        let (proper, in_step, sibling, dbos, _db) = contexts().await;
        let built_inside = StepPlacement::InsideStep {
            ctx: in_step.clone(),
        };

        let Err(Error::<EngineOnly>::StepBuiltElsewhere {
            step,
            built,
            polled,
        }) = built_inside.check_here("call", Some(&proper))
        else {
            panic!("a call that left its step body is refused");
        };
        assert_eq!(step, "call");
        assert_eq!(built, "inside a step of workflow wf");
        assert_eq!(polled, "in workflow wf");
        // The same context, described from the placement and from the poll site. One function
        // answers both, and this is what says it still does.
        assert_eq!(
            built_inside.whereabouts(),
            StepPlacement::describe(Some(&in_step)),
            "a place should read the same whichever side of the refusal names it",
        );

        // Two step bodies of one workflow describe identically, so the refusal that tells them
        // apart has to say which one it means. Without this the message reads "built inside a step
        // of workflow wf but polled inside a step of workflow wf", which names one place twice.
        let Err(Error::<EngineOnly>::StepBuiltElsewhere { built, polled, .. }) =
            built_inside.check_here("call", Some(&sibling))
        else {
            panic!("a call carried into another step's body is refused");
        };
        assert_eq!(built, "inside a step of workflow wf");
        assert_eq!(polled, "inside a different step of workflow wf");

        dbos.shutdown().await;
    }
}
