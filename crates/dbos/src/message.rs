//! Workflow messages: a payload sent to one workflow, for that workflow to receive once.
//!
//! The counterpart of [`event`](crate::event) and the mirror image of its asymmetry. An event is
//! written by one workflow and readable by anyone, so its *reader* has three surfaces and its
//! writer has one. A message is written by anyone and readable only by the workflow it was
//! addressed to, so it is the *sender* that has three surfaces and the receiver that has one:
//!
//! | | inside a workflow | outside |
//! |---|---|---|
//! | [`send`] | free function | [`DBOS::send`], [`Client::send`](crate::Client::send) |
//! | [`send_bulk`] | free function | [`DBOS::send_bulk`], [`Client::send_bulk`](crate::Client::send_bulk) |
//! | [`recv`], [`recv_suspend`] | free function | — |
//!
//! **[`recv`] has no form outside a workflow, and that is structural rather than an omission.** A
//! receive consumes: the message is marked consumed in the same transaction that records the step
//! that took it, so exactly one receiver gets it and a replay gets it again rather than taking
//! another. A caller with no workflow has no step to record against, so it could only consume and
//! then lose the message if anything went wrong afterwards. `sysdb` states this at
//! [`SystemDatabase::recv`](crate::sysdb::SystemDatabase::recv): its caller is not optional, where
//! [`get_event`](crate::get_event)'s is. Code outside a workflow
//! that wants to observe messages without taking them has
//! [`get_all_notifications`](crate::sysdb::SystemDatabase::get_all_notifications).
//!
//! **The two calls differ on standing inside a step.** A [`send`] there is plain and
//! uncheckpointed; a [`recv`] there is [`Error::InsideStep`]. The asymmetry is the point: a send
//! that runs twice delivers twice, while a receive that runs twice *loses* a message, and only the
//! second is unrecoverable.
//!
//! **The free [`send`] is not just symmetry with [`set_event`](crate::set_event).** The registry
//! lives on the instance, so a registered closure that captures a [`DBOS`] is stored inside the
//! very `Arc` it holds a strong reference to — a cycle that keeps the instance, its executor and
//! its connection pool alive for the life of the process. Making a workflow capture a handle in
//! order to send a message would have made that the documented way to write one.
//!
//! **Every send in the crate is here, and they meet at one place per surface.**
//! `DbConnection::send_encoded` and `DbConnection::send_all_encoded` are the shared paths — each
//! takes the payloads its caller encoded, names the encoding, and hands `sysdb` the matching call —
//! so the surfaces above them differ only in what they can say before they reach one: which ambient
//! context to read, whether the send is checkpointed, and whether a handle's executor has to be
//! reconciled with it. That is [`event`](crate::event)'s shape too, where `DbConnection::get_event`
//! is the one read under three callers. The single send and the batch stay separate all the way
//! down, because which one is called is what chooses the recorded step name — `sysdb` takes it from
//! the method rather than deriving it from a count.
//!
//! **What is sent, and how the call behaves, are two different things.** The plain forms read
//! `send(destination_id, message)` and `send_bulk(messages)`. The `_with` forms take a
//! [`SendMessage`] (or a slice of them) for everything about the message itself — destination,
//! payload, topic, idempotency key — and [`SendOptions`] for everything about the call — the fork
//! fan-out and the encoding. [`send_with`] takes one [`SendMessage`] where [`send_bulk_with`] takes
//! a slice, and the same [`SendOptions`] serves both. That is the split
//! [`step`](crate::step())/[`step_with`](crate::step_with) and
//! `fork`/[`fork_with`](crate::DBOS::fork_with) already make: the plain form for the common case,
//! the `_with` form for everything else. [`fork_all`](crate::DBOS::fork_all) splits its batch the
//! same way, with [`Fork`](crate::Fork) beside [`ForkOptions`](crate::ForkOptions).
//!
//! **The batch is on all three surfaces, not just the client.** Inside a workflow it is
//! checkpointed as one step for the whole batch, so a workflow fanning messages out gets the same
//! all-or-none delivery a client does, and a replay sends none of it again.
//!
//! All of these are thin. `sysdb` owns the transactional insert, the fork fan-out, the replay
//! skip, the consuming read, the concurrent-receive guard and the step names
//! (`DBOS.send`, `DBOS.recv`). What the engine adds is the step ids from the ambient context, the
//! payload encoding, and the guards on where each call may stand.

use std::sync::Arc;
use std::time::Duration;

use serde::Serialize;
use serde::de::DeserializeOwned;

use crate::DBOS;
use crate::checkpoint::{Built, PendingStep, StepPlacement, StepWriter, refuse_nul_argument};
use crate::client::Transport;
use crate::client_step::{AsValue, names as client_names, placed_client_step};
use crate::context::Ctx;
use crate::db_connection::DbConnection;
use crate::error::{DurableError, Error, Result};
use crate::remote::Remote;
use crate::serialization::{PayloadEncoding, SerializationFormat, decode_tagged, encode};
use crate::suspend::{PendingSuspend, Wait, suspend, suspend_mode_off};
use crate::sysdb::types::Message as SysdbMessage;
use crate::sysdb::types::{StepCaller, step_names};

/// Sends a message to a workflow, for it to [`recv`] when it is ready.
///
/// The sender for a workflow body, and the counterpart of [`recv`]: it takes the executor and the
/// step-id sequence from the ambient context, so a workflow that sends needs no [`DBOS`] handle and
/// its registered closure captures nothing. That is what keeps the registry free of strong
/// references back to the instance holding it — see the module documentation.
///
/// [`SendMessage::new`] addresses the default topic; a receiver selects on the topic, so a message
/// sent under one nobody is receiving on waits in the database rather than being delivered to a
/// different [`recv`].
///
/// The message waits until the destination reads it, so sending to a workflow that has not reached
/// its receive — or is not running at all — is normal rather than an error. Sending to a workflow
/// that *does not exist* is [`Error::SystemDatabase`] carrying the system database's
/// non-existent-workflow error: the foreign key catches it, so a message is never left addressed to
/// nothing. That refusal is recorded as the send's step, so a replay returns it again rather than
/// sending to a destination that may exist by then. So is any other failure of the delivery itself
/// that asking again would not change, such as a statement timeout. A transient failure, a signal
/// about the sending workflow (its cancellation, or another execution owning it), and a failure
/// to record the step are not recorded, and a replay sends again.
///
/// The send is checkpointed under a step id, so a replay does not send twice — `sysdb` finds the
/// recorded step and inserts nothing, in the same transaction that would have written. **That is a
/// workflow's whole idempotency**, and it is why a workflow body rarely sets
/// [`SendMessage::idempotency_key`]: the step already makes the send exactly-once. The key is
/// available here all the same, through [`send_with`], and it is what a send from inside a *step*
/// has instead.
///
/// **The step id is taken at the call, not at the first poll** — see [`PendingStep`] — so a send
/// built beside a step and driven with it by `tokio::join!` takes the same slot on every execution.
/// The payload is encoded first, ahead of the id, so a message that cannot be encoded is a send
/// that never happened and never moved the counter.
///
/// The error is the *workflow's* channel, like [`step`](crate::step())'s and
/// [`set_event`](crate::set_event)'s, so `?` needs no conversion.
///
/// **From inside a step it sends plainly, with no checkpoint** — the leaf rule
/// [`get_event`](crate::get_event) follows, the enclosing step's own checkpoint standing for
/// everything its body did. The cost is real: a step that retries sends again, and this form has no
/// idempotency key to stop it. A send that must happen once across retries wants [`send_with`] and
/// a [`SendMessage::idempotency_key`], or wants hoisting out of the step, where the step id makes
/// it exactly-once.
///
/// Outside a workflow there is no context to take an executor from, so this is
/// [`Error::NotInWorkflow`]. That is where [`DBOS::send`] is the call.
pub fn send<T, E>(destination_id: &str, message: &T) -> PendingStep<'static, (), E>
where
    T: Serialize,
    E: DurableError,
{
    send_with(
        SendMessage::new(destination_id, message),
        SendOptions::default(),
    )
}

/// [`send`], with a [`SendMessage`] that may carry a topic or an idempotency key, and
/// [`SendOptions`] rather than the defaults.
///
/// ```no_run
/// # async fn approve() -> dbos::Result<()> {
/// use dbos::{SendMessage, SendOptions};
/// dbos::send_with(
///     SendMessage {
///         topic: Some("approvals"),
///         ..SendMessage::new("order-42", &"approved")
///     },
///     SendOptions::default(),
/// )
/// .await
/// # }
/// ```
///
/// The same call in every respect but the options: see [`send`] for what it does, where it may
/// stand, and what a step does to it. Recorded as `DBOS.send`, not `DBOS.sendBulk`, although it
/// takes the same [`SendMessage`] a batch does: the step name says which surface was reached for.
pub fn send_with<T, E>(
    message: SendMessage<'_, T>,
    options: SendOptions,
) -> PendingStep<'static, (), E>
where
    T: Serialize,
    E: DurableError,
{
    // Encoded before the id is taken, so a payload that cannot be encoded is a send that never
    // happened and never moved the counter. Inside a step the placement records nothing, which is
    // what makes that send plain: no id is allocated, so nothing shifts the replay slots of the
    // steps around it.
    let built = StepPlacement::ambient_db_connection("send")
        .and_then(|db_conn| {
            let encoding =
                PayloadEncoding::resolve_ambient(options.serialization, db_conn.serializer());
            let encoded = encode_one(&message, encoding)?;
            Ok((encoded, db_conn))
        })
        .and_then(|(encoded, db_conn)| place_send(encoded, db_conn, "send"));
    pending_send(built, options.send_to_forks)
}

/// Sends many messages in one transaction, for their destinations to [`recv`] when they are ready.
///
/// **All or none**, which is the reason to prefer this over a loop of [`send`]: the batch is one
/// insert, so a failure halfway through delivers nothing rather than a prefix.
///
/// The batch is checkpointed as **one** step, so a replay sends none of it again. The step is
/// recorded as `DBOS.sendBulk` however long the batch is, a batch of exactly one included: the
/// name says which API surface was reached for, not how many messages it carried. A workflow that
/// swaps a [`send`] for a [`send_bulk`] between runs therefore flips names and is caught as a
/// determinism error, while one whose message *count* merely changes is not, that being no change
/// of operation.
///
/// A batch takes [`SendMessage`] values, which carry their own topic and idempotency key: those
/// vary per message, so they travel with the message, while [`SendOptions`] on [`send_bulk_with`]
/// holds what is uniform across the call.
///
/// # Why `bulk` and not `_all`
///
/// The bulk *management* verbs here are [`cancel_all`](DBOS::cancel_all),
/// [`resume_all`](DBOS::resume_all), [`fork_all`](DBOS::fork_all) and
/// [`delete_all`](DBOS::delete_all), so `send_all` would have been the local rhyme. It is not the
/// name because those four render a *pluralised noun* — the `workflows` the free forms below spell
/// out — into a form that reads on a type where the noun is implicit. A batch send is not that: it
/// has no noun to pluralise, and `sysdb` already records this call as `DBOS.sendBulk`. A method
/// named for one word that writes another is a seam for nothing.
///
/// The management verbs' *free* forms do take the plural noun —
/// [`cancel_workflows`](crate::cancel_workflows), [`fork_workflows`](crate::fork_workflows) —
/// because a free function has no type to leave the noun implicit on. That is the same rule from
/// the other side, and it still gives a batch send no noun to pluralise: a free `send_bulk` sits
/// beside a free `send`, as it does on [`DBOS`].
pub fn send_bulk<T, E>(messages: &[SendMessage<'_, T>]) -> PendingStep<'static, (), E>
where
    T: Serialize,
    E: DurableError,
{
    send_bulk_with(messages, SendOptions::default())
}

/// [`send_bulk`], with [`SendOptions`] rather than the defaults.
pub fn send_bulk_with<T, E>(
    messages: &[SendMessage<'_, T>],
    options: SendOptions,
) -> PendingStep<'static, (), E>
where
    T: Serialize,
    E: DurableError,
{
    let built = StepPlacement::ambient_db_connection("send_bulk")
        .and_then(|db_conn| {
            let encoding =
                PayloadEncoding::resolve_ambient(options.serialization, db_conn.serializer());
            Ok((encode_all(messages, &encoding)?, db_conn))
        })
        .and_then(|(encoded, db_conn)| place_send(encoded, db_conn, "send_bulk"));
    pending_send_bulk(built, options.send_to_forks)
}

/// Takes the oldest message sent to this workflow, waiting up to `timeout` for one to arrive.
///
/// The receiver, and the one surface in this module with no form outside a workflow: the workflow
/// receiving *is* the workflow calling, so there is no destination to name — a receive is always
/// for the caller's own mailbox. See the module documentation for why no client can have this.
///
/// `topic` of `None` is the default topic, and a receive on one topic never takes a message sent on
/// another.
///
/// `Ok(None)` means nothing was waiting when the deadline passed — absence is a value, not an
/// error, and `Duration::ZERO` makes this a poll: look once, do not wait.
///
/// The receive is checkpointed as two steps (the read and its deadline), so a replay returns the
/// message the first run took, including a timeout's `None`, instead of consuming a second one. A
/// zero timeout waits for nothing and records no deadline, but its id is still taken, so the steps
/// after it keep theirs.
/// **Both ids are taken at the call, not at the first poll** — see [`PendingStep`] — so a receive
/// built beside another durable call and driven with it takes the same slots on every execution.
/// The error is the *workflow's* channel, like [`step`](crate::step())'s, so `?` needs no
/// conversion.
///
/// **Two receives on one topic at once both wait**, and a message goes to one of them. Two in one
/// execution (a receive joined with another) leave the one that missed out waiting out its timeout,
/// and returning `None` unless a second message comes.
///
/// # Why not from inside a step
///
/// [`Error::InsideStep`], where [`get_event`](crate::get_event) reads plainly from inside a step
/// under the leaf rule — the enclosing step's own checkpoint standing for everything its body did.
/// A receive cannot take that rule, because it is not only a read: it *consumes*. The step's
/// checkpoint records that the body ran, not which message it swallowed, so a retried attempt would
/// consume a second message and the first would be gone with nothing recording it. `sysdb` says the
/// same by construction — its `recv` caller is a required parameter, so there is no uncheckpointed
/// form of this call to degrade to.
///
/// **[`send`] is the other way, and deliberately.** `sysdb` takes `None` for its caller there, so
/// an uncheckpointed send is expressible where an uncheckpointed receive is not — and a send that
/// runs twice delivers twice, where a receive that runs twice *loses* a message.
pub fn recv<'a, T, E>(topic: Option<&'a str>, timeout: Duration) -> PendingStep<'a, Option<T>, E>
where
    T: DeserializeOwned + 'a,
    E: DurableError + 'a,
{
    PendingStep::placed(
        step_names::RECV,
        place_recv("recv", topic),
        move |(executor, timeout_step_id), placement| async move {
            receive(&executor, &placement, timeout_step_id, topic, timeout).await
        },
    )
}

/// [`recv`], suspending the workflow where that would wait: nothing of it stays in memory and it
/// holds no queue slot until the message arrives or `timeout` passes. For a wait that may be long.
///
/// Needs [`Config::suspend_mode`](crate::Config::suspend_mode), a Transact Enterprise feature, and
/// is [`Error::Config`] without it, on a replay too. Only for workflow bodies:
/// [`Error::NotInWorkflow`] elsewhere, and [`Error::InsideStep`] inside a step.
///
/// Where it would wait, this returns [`Error::WorkflowSuspended`], which the workflow must return
/// with `?`. A message on the topic or the end of the timeout re-enqueues the workflow, usually
/// within a second, and an execution replays it up to this call, which then returns what [`recv`]
/// would have. Where a message is already waiting, or the timeout is zero, this doesn't suspend.
///
/// It takes the step ids [`recv`] does and records the same steps, so one may replace the other in
/// a workflow's code while executions of it are in flight.
///
/// **Await it on its own**, for the reason [`PendingSuspend`] gives.
///
/// ```no_run
/// # use std::time::Duration;
/// async fn approval(_: ()) -> dbos::Result<bool> {
///     let week = Duration::from_secs(7 * 24 * 60 * 60);
///     Ok(dbos::recv_suspend::<bool, _>(Some("approval"), week).await?.unwrap_or(false))
/// }
/// ```
pub fn recv_suspend<'a, T, E>(
    topic: Option<&'a str>,
    timeout: Duration,
) -> PendingSuspend<'a, Option<T>, E>
where
    T: DeserializeOwned + 'a,
    E: DurableError + 'a,
{
    PendingSuspend::from_step(PendingStep::placed(
        step_names::RECV,
        place_recv("recv_suspend", topic),
        move |(executor, timeout_step_id), placement| async move {
            let StepPlacement::Recorded { ctx, step_id } = &placement else {
                unreachable!("recv_suspend is refused outside a workflow and inside a step")
            };
            // Refused after the ids are taken, so a workflow's steps keep their ids either way.
            let Some(backend) = executor.suspend_backend() else {
                return Err(suspend_mode_off("recv_suspend"));
            };
            let recorded = executor
                .sysdb()
                .recorded_recv(StepCaller {
                    workflow_id: ctx.workflow_id(),
                    step_id: *step_id,
                    codec: executor.serializer(),
                    owner_xid: ctx.owner_xid(),
                })
                .await
                .map_err(Error::from_sysdb)?;
            if let Some(found) = recorded {
                return decode_message(&executor, found);
            }
            // A zero timeout waits for nothing.
            if !timeout.is_zero() {
                let deadline = executor
                    .sysdb()
                    .record_recv_deadline(ctx.owner(), timeout_step_id, timeout)
                    .await
                    .map_err(Error::from_sysdb)?;
                if deadline.arrives() > crate::rt::now() {
                    let wait = Wait::Message {
                        topic,
                        deadline: deadline.at,
                    };
                    if let Some(suspended) = suspend(ctx, backend.as_ref(), wait).await? {
                        return Err(suspended);
                    }
                }
            }
            receive(&executor, &placement, timeout_step_id, topic, timeout).await
        },
    ))
}

/// The receive itself, once something polls it.
async fn receive<T, E>(
    executor: &crate::Executor,
    placement: &StepPlacement,
    timeout_step_id: i32,
    topic: Option<&str>,
    timeout: Duration,
) -> crate::Result<Option<T>, E>
where
    T: DeserializeOwned,
    E: DurableError,
{
    // `recv` is refused anywhere that records nothing, so the placement is always
    // `Recorded` here — `sysdb::recv` takes a required caller for the same reason, there
    // being no uncheckpointed form of a call that consumes.
    let Some(StepWriter {
        workflow_id,
        step_id,
        owner_xid,
    }) = placement.step_writer()
    else {
        unreachable!("recv is refused outside a workflow and inside a step")
    };
    let found = executor
        .sysdb()
        .recv(
            StepCaller {
                workflow_id,
                step_id,
                codec: executor.serializer(),
                owner_xid,
            },
            timeout_step_id,
            topic,
            timeout,
        )
        .await
        .map_err(Error::from_sysdb)?;
    decode_message(executor, found)
}

/// A received message as `T`, or `None` for a receive that timed out.
fn decode_message<T, E>(
    executor: &crate::Executor,
    found: Option<crate::sysdb::types::EncodedValue>,
) -> crate::Result<Option<T>, E>
where
    T: DeserializeOwned,
    E: DurableError,
{
    match found {
        None => Ok(None),
        Some(found) => decode_tagged(
            Some(&found.value),
            found.serialization.as_deref(),
            executor.serializer(),
            "message",
        )
        .map(Some),
    }
}

/// Everything [`recv`] or [`recv_suspend`], the `operation`, settles before it has run anything: the
/// two refusals, a topic holding a NUL, and then both ids.
///
/// **Two ids, and only one of them fits in a [`StepPlacement`].** Field order is the contract, as
/// it is for [`get_event`](crate::get_event)'s caller: the read's id first, the deadline's second,
/// matching what every SDK records and what a replay looks up. So the deadline's id comes from the
/// counter immediately behind the one the placement took.
fn place_recv(operation: &'static str, topic: Option<&str>) -> Built<(Arc<crate::Executor>, i32)> {
    let ctx = Ctx::require_workflow_body(operation)?;
    refuse_nul_argument(operation, "topic", topic)?;
    // The refusals above settled that this stands at a step boundary of its own workflow, served
    // by its own executor, so there is no second connection to disagree with and the placement
    // cannot fail. It takes the context those refusals read rather than reading it again.
    let executor = Arc::clone(ctx.executor());
    let placement = StepPlacement::at(ctx);
    // The deadline's id from the same counter the placement drew the read's from, so the pair is
    // one decision rather than two that could disagree.
    let timeout_step_id = placement
        .next_step_id()
        .expect("recv is refused anywhere that records nothing");
    Ok(((executor, timeout_step_id), placement))
}

impl DBOS {
    /// Sends a message to a workflow, for it to [`recv`] when it is ready.
    ///
    /// The sender for code outside a workflow that still has an instance — an HTTP handler in the
    /// application's own process approving an order the workflow is waiting on. **Inside a
    /// workflow, reach for the free [`send`] instead**: it needs no handle, so the closure a
    /// workflow is registered as captures nothing, and a captured [`DBOS`] is a cycle with the
    /// registry that holds the closure.
    ///
    /// Called from outside a workflow there is no step to record, so the send is a plain insert and
    /// the only idempotency available is not sending twice. Called from inside one anyway, it
    /// behaves as the free function does — checkpointed in a workflow body, plain inside a step —
    /// except that it reports in the engine's own error channel, so a workflow with its own error
    /// type carries the result over with [`Error::lift`].
    ///
    /// With one exception it cannot share: this takes its executor from `self` and its step ids
    /// from the ambient context, so a handle to some *other* instance would split the two. That is
    /// [`Error::WrongInstance`] rather than a silent write into the wrong database.
    pub fn send<T: Serialize>(
        &self,
        destination_id: &str,
        message: &T,
    ) -> PendingStep<'static, ()> {
        self.send_with(
            SendMessage::new(destination_id, message),
            SendOptions::default(),
        )
    }

    /// [`send`](Self::send), with a [`SendMessage`] that may carry a topic or an idempotency key,
    /// and [`SendOptions`] rather than the defaults — see the free [`send_with`].
    pub fn send_with<T: Serialize>(
        &self,
        message: SendMessage<'_, T>,
        options: SendOptions,
    ) -> PendingStep<'static, ()> {
        let built = self
            .executor("send")
            .and_then(|executor| {
                let encoding =
                    PayloadEncoding::resolve_ambient(options.serialization, executor.serializer());
                let encoded = encode_one(&message, encoding)?;
                Ok((encoded, StepPlacement::taken(Ok(executor), "send")?))
            })
            .map(|(encoded, (executor, placement))| {
                ((Arc::clone(executor.db_connection()), encoded), placement)
            });
        pending_send(built, options.send_to_forks)
    }

    /// Sends many messages in one transaction, for their destinations to [`recv`] when ready.
    ///
    /// The instance's [`send_bulk`], and it stands to that as [`send`](Self::send) does to the free
    /// one: the caller for code outside a workflow that still has an instance. See [`send_bulk`]
    /// for the batch's guarantees and how it is checkpointed.
    pub fn send_bulk<T: Serialize>(
        &self,
        messages: &[SendMessage<'_, T>],
    ) -> PendingStep<'static, ()> {
        self.send_bulk_with(messages, SendOptions::default())
    }

    /// [`send_bulk`](Self::send_bulk), with [`SendOptions`] rather than the defaults.
    pub fn send_bulk_with<T: Serialize>(
        &self,
        messages: &[SendMessage<'_, T>],
        options: SendOptions,
    ) -> PendingStep<'static, ()> {
        let built = self
            .executor("send_bulk")
            .and_then(|executor| {
                let encoding =
                    PayloadEncoding::resolve_ambient(options.serialization, executor.serializer());
                let encoded = encode_all(messages, &encoding)?;
                Ok((encoded, StepPlacement::taken(Ok(executor), "send_bulk")?))
            })
            .map(|(encoded, (executor, placement))| {
                ((Arc::clone(executor.db_connection()), encoded), placement)
            });
        pending_send_bulk(built, options.send_to_forks)
    }
}

/// Where a send stands, with the payloads it has already encoded kept beside it.
///
/// **The order is the contract**: the payloads are encoded by the caller *before* this is reached,
/// so a send that cannot be encoded is one that never happened and never moved the workflow's step
/// counter. A send refused here — an unlaunched instance, another instance's handle — moves it no
/// further.
fn place_send<C>(
    encoded: C,
    db_conn: Arc<DbConnection>,
    operation: &'static str,
) -> Built<(Arc<DbConnection>, C)> {
    let placement = StepPlacement::of(&db_conn, operation)?;
    Ok(((db_conn, encoded), placement))
}

/// One message with its payload already encoded, which is what a send carries from its call into
/// its run.
///
/// [`SendMessage`] cannot be that: it holds a *reference* to an unencoded payload, so keeping one
/// would make the run generic over the caller's `T` and demand `T: Sync` of every sender for no
/// reason — the run has no use for the value, only for the string it encoded to.
///
/// **The three addressing fields are owned for the same reason.** Borrowing them would tie the
/// pending step to the caller's [`SendMessage`], so a send built from temporaries could not be held
/// past its statement or joined with another call. Owning them, the step borrows nothing from its
/// caller, as the payload already did not.
struct EncodedSendMessage {
    destination_id: String,
    topic: Option<String>,
    idempotency_key: Option<String>,
    message: String,
    /// How `message` is encoded, resolved when it was.
    encoding: PayloadEncoding,
}

impl EncodedSendMessage {
    /// The `SysdbMessage` handed to `sysdb`, borrowing the owned strings rather than copying them.
    fn as_sysdb_message(&self) -> SysdbMessage<'_> {
        SysdbMessage {
            destination_id: &self.destination_id,
            topic: self.topic.as_deref(),
            message: &self.message,
            idempotency_key: self.idempotency_key.as_deref(),
        }
    }
}

/// What a send refuses an argument as.
const SEND_OPERATION: &str = "send a message";

/// One message, encoded in `encoding`, which the caller has resolved.
///
/// Encoded before the step id is taken, for the reason [`place_send`] gives, and refused before
/// that if its destination, topic or idempotency key holds a NUL, by the system database's own
/// check.
fn encode_one<T: Serialize>(
    message: &SendMessage<'_, T>,
    encoding: PayloadEncoding,
) -> Result<EncodedSendMessage> {
    SysdbMessage {
        destination_id: message.destination_id,
        topic: message.topic,
        message: "",
        idempotency_key: message.idempotency_key,
    }
    .validate()
    .map_err(|error| Error::refused_argument(SEND_OPERATION, error))?;
    Ok(EncodedSendMessage {
        destination_id: message.destination_id.to_owned(),
        topic: message.topic.map(str::to_owned),
        idempotency_key: message.idempotency_key.map(str::to_owned),
        message: encode(message.message, &encoding, "message")?,
        encoding,
    })
}

/// Every payload in a batch, encoded, or nothing.
///
/// Encoded up front so that nothing is sent when one payload cannot be: the whole batch is one
/// transaction, and failing halfway through the encoding would be the prefix a batch exists to
/// avoid. Ahead of the step id for the reason [`place_send`] gives.
fn encode_all<T: Serialize>(
    messages: &[SendMessage<'_, T>],
    encoding: &PayloadEncoding,
) -> Result<Vec<EncodedSendMessage>> {
    messages
        .iter()
        .map(|message| encode_one(message, encoding.clone()))
        .collect()
}

/// A single send as a [`PendingStep`], for the two surfaces that take a step id.
///
/// The free [`send`] and [`DBOS::send`] differ only in how they reach a connection and in which
/// error channel they answer in, which is the whole of what `built` carries; a
/// [`Client`](crate::Client)'s stays a plain `async fn`, because it takes no id and is legitimately
/// driven from anywhere.
fn pending_send<E: DurableError>(
    built: Built<(Arc<DbConnection>, EncodedSendMessage)>,
    forks: Forks,
) -> PendingStep<'static, (), E> {
    PendingStep::placed(
        step_names::SEND,
        built,
        move |(db_conn, encoded), placement| async move {
            db_conn
                .send_encoded(
                    &encoded.as_sysdb_message(),
                    &encoded.encoding,
                    placement.step_writer(),
                    forks,
                    placement.owner(),
                )
                .await
                .map_err(Error::lift)
        },
    )
}

/// A batch send as a [`PendingStep`] — see [`pending_send`], of which this is the plural.
fn pending_send_bulk<E: DurableError>(
    built: Built<(Arc<DbConnection>, Vec<EncodedSendMessage>)>,
    forks: Forks,
) -> PendingStep<'static, (), E> {
    PendingStep::placed(
        step_names::SEND_BULK,
        built,
        move |(db_conn, encoded), placement| async move {
            // One encoding for the whole batch, which `encode_all` gave every message; an empty
            // batch writes nothing for it to label.
            let encoding = encoded
                .first()
                .map(|one| one.encoding.clone())
                .unwrap_or_default();
            let messages: Vec<SysdbMessage<'_>> = encoded
                .iter()
                .map(EncodedSendMessage::as_sysdb_message)
                .collect();
            db_conn
                .send_all_encoded(
                    &messages,
                    &encoding,
                    placement.step_writer(),
                    forks,
                    placement.owner(),
                )
                .await
                .map_err(Error::lift)
        },
    )
}

impl DbConnection {
    /// One message, written to `sysdb`'s single-send method.
    ///
    /// **Takes a payload that is already encoded, because every caller encodes before it gets
    /// here.** The two checkpointed surfaces have to: they encode at the call, ahead of the step
    /// id, so that an unencodable payload moves no counter. A [`Client`](crate::Client) has no
    /// counter to move, but it encodes at the same point anyway, so there is one path to the write
    /// rather than a generic wrapper for the one caller that could have skipped it.
    ///
    /// A method apiece rather than one taking a slice, mirroring the trait: which one is called is
    /// what chooses the recorded step name, so a batch of one records `DBOS.sendBulk` and this
    /// records `DBOS.send`. On the connection because that is where the serializer lives — the
    /// free [`send`] reaches it through the ambient context's connection, [`DBOS::send`] through
    /// its executor's, and [`Client::send`](crate::Client::send) through the only one it has, the
    /// same shape [`get_event`](crate::get_event)'s three surfaces share.
    ///
    /// Generic over the caller's error channel for the same reason [`encode`] is: the failure is an
    /// engine variant either way, and `E` only says which channel it travels in.
    pub(crate) async fn send_encoded<E>(
        &self,
        message: &SysdbMessage<'_>,
        encoding: &PayloadEncoding,
        caller: Option<StepWriter<'_>>,
        forks: Forks,
        owner: Option<crate::sysdb::types::WorkflowOwner<'_>>,
    ) -> Result<(), E>
    where
        E: DurableError,
    {
        self.sysdb()
            .send_message(
                message,
                Some(encoding.name()),
                self.step_caller(caller),
                forks == Forks::Include,
                owner,
            )
            .await
            .map_err(Error::from_sysdb)
    }

    /// The batch write, the plural of [`send_encoded`](Self::send_encoded) and encoded for the
    /// same reasons.
    ///
    /// Its callers encode the whole batch up front, so nothing is sent when one payload cannot be:
    /// the batch is one transaction, and failing halfway through the encoding would be the prefix
    /// a batch exists to avoid.
    pub(crate) async fn send_all_encoded<E>(
        &self,
        messages: &[SysdbMessage<'_>],
        encoding: &PayloadEncoding,
        caller: Option<StepWriter<'_>>,
        forks: Forks,
        owner: Option<crate::sysdb::types::WorkflowOwner<'_>>,
    ) -> Result<(), E>
    where
        E: DurableError,
    {
        self.sysdb()
            .send_messages(
                messages,
                Some(encoding.name()),
                self.step_caller(caller),
                forks == Forks::Include,
                owner,
            )
            .await
            .map_err(Error::from_sysdb)
    }
}

impl crate::Client {
    /// Sends a message to a workflow, for it to [`recv`] when it is ready.
    ///
    /// [`recv`]: crate::sysdb::SystemDatabase::recv
    ///
    /// The message waits in the database until the destination reads it, so sending to a workflow
    /// that has not reached its receive — or is not running at all — is normal rather than an
    /// error. Sending to a workflow that *does not exist* is [`Error::SystemDatabase`] carrying the
    /// system database's non-existent-workflow error: the foreign key catches it, so a message is
    /// never left addressed to nothing.
    ///
    /// **From a workflow body the send is a step of that workflow**, recorded as
    /// `DBOSClient.send`, so a replay does not send again. The send and its record are two commits,
    /// so a workflow recovered between them sends again: a message with no
    /// [`SendMessage::idempotency_key`] is given one named after the step, so that second send
    /// delivers nothing. Inside a step, and outside a workflow, the send is plain.
    pub fn send<'a, T: Serialize>(&self, destination_id: &str, message: &T) -> PendingStep<'a, ()> {
        self.send_with(
            SendMessage::new(destination_id, message),
            SendOptions::default(),
        )
    }

    /// [`send`](Self::send), with a [`SendMessage`] that may carry a topic or an idempotency key,
    /// and [`SendOptions`] rather than the defaults.
    pub fn send_with<'a, T: Serialize>(
        &self,
        message: SendMessage<'_, T>,
        options: SendOptions,
    ) -> PendingStep<'a, ()> {
        // Encoded before the step id is taken, so a payload that cannot be encoded takes none. The
        // client's own serializer, never a surrounding workflow's: a client called from a workflow
        // body is still a client, and writes as one.
        let encoding =
            PayloadEncoding::resolve(options.serialization, self.serializer().encoding());
        let transport = self.transport().clone();
        let built = encode_one(&message, encoding).map(|mut encoded| {
            let placement = StepPlacement::here();
            key_by_step(std::slice::from_mut(&mut encoded), &placement);
            (encoded, placement)
        });
        placed_client_step(
            client_names::SEND,
            built,
            move |encoded| async move {
                match transport {
                    Transport::Database(db_conn) => {
                        db_conn
                            .send_encoded(
                                &encoded.as_sysdb_message(),
                                &encoded.encoding,
                                None,
                                options.send_to_forks,
                                None,
                            )
                            .await
                    }
                    Transport::Conductor(remote) => {
                        let encoding = encoded.encoding.clone();
                        send_through(&remote, vec![encoded], &encoding, options.send_to_forks).await
                    }
                }
            },
            AsValue,
        )
    }

    /// Sends many messages in one transaction.
    ///
    /// **All or none**, which is the reason to prefer this over a loop of [`send`](Self::send): the
    /// batch is one insert, so a failure halfway through delivers nothing rather than a prefix.
    ///
    /// **A topic and an idempotency key travel on each [`SendMessage`], and only the call's
    /// behaviour is in [`SendOptions`].** The key especially belongs to one message, since it
    /// becomes that row's identity and a batch sharing one would collide with itself; the fork
    /// fan-out and the encoding are properties of the call.
    ///
    /// One payload type for the whole batch, which is what typing it costs. A batch of genuinely
    /// different shapes is a batch of `serde_json::Value`, or two calls.
    ///
    /// From a workflow body the batch is one step, recorded as `DBOSClient.sendBulk`.
    pub fn send_bulk<'a, T: Serialize>(
        &self,
        messages: &[SendMessage<'_, T>],
    ) -> PendingStep<'a, ()> {
        self.send_bulk_with(messages, SendOptions::default())
    }

    /// [`send_bulk`](Self::send_bulk), with [`SendOptions`] rather than the defaults.
    pub fn send_bulk_with<'a, T: Serialize>(
        &self,
        messages: &[SendMessage<'_, T>],
        options: SendOptions,
    ) -> PendingStep<'a, ()> {
        // Encoded up front, so nothing is sent when one payload cannot be: the batch is one
        // transaction, and failing halfway through the encoding would be the prefix a batch exists
        // to avoid.
        let encoding =
            PayloadEncoding::resolve(options.serialization, self.serializer().encoding());
        let transport = self.transport().clone();
        let built = encode_all(messages, &encoding).map(|mut encoded| {
            let placement = StepPlacement::here();
            key_by_step(&mut encoded, &placement);
            (encoded, placement)
        });
        placed_client_step(
            client_names::SEND_BULK,
            built,
            move |encoded| async move {
                let db_conn = match transport {
                    Transport::Database(db_conn) => db_conn,
                    Transport::Conductor(remote) => {
                        return send_through(&remote, encoded, &encoding, options.send_to_forks)
                            .await;
                    }
                };
                let messages: Vec<SysdbMessage<'_>> = encoded
                    .iter()
                    .map(EncodedSendMessage::as_sysdb_message)
                    .collect();
                db_conn
                    .send_all_encoded(&messages, &encoding, None, options.send_to_forks, None)
                    .await
            },
            AsValue,
        )
    }
}

/// Gives each keyless message of a client send from a workflow body a key named after the send's
/// step, so a step that runs again sends under the same keys.
fn key_by_step(messages: &mut [EncodedSendMessage], placement: &StepPlacement) {
    let StepPlacement::Recorded { ctx, step_id } = placement else {
        return;
    };
    let app_name = ctx.executor().app_name();
    let workflow_id = ctx.workflow_id();
    for (index, message) in messages.iter_mut().enumerate() {
        if message.idempotency_key.is_none() {
            message.idempotency_key = Some(format!("{app_name}:{workflow_id}::{step_id}::{index}"));
        }
    }
}

/// Sends `messages` through Conductor in one request, giving each message without an idempotency
/// key a fresh one, so that a request Conductor relays again delivers once.
async fn send_through(
    remote: &Remote,
    mut messages: Vec<EncodedSendMessage>,
    encoding: &PayloadEncoding,
    send_to_forks: Forks,
) -> Result<()> {
    if messages.is_empty() {
        return Ok(());
    }
    for message in &mut messages {
        if message.idempotency_key.is_none() {
            message.idempotency_key = Some(uuid::Uuid::new_v4().to_string());
        }
    }
    let messages: Vec<SysdbMessage<'_>> = messages
        .iter()
        .map(EncodedSendMessage::as_sysdb_message)
        .collect();
    remote
        .conductor()
        .send(&messages, encoding.name(), send_to_forks == Forks::Include)
        .await
}

/// One message: a payload, the workflow it is for, and how to address it.
///
/// **Everything about the message, and nothing about the call.** [`send_with`] takes one and the
/// [`send_bulk`] family a slice of them; how the call behaves — the fork fan-out, the encoding —
/// is [`SendOptions`], beside it. The topic and the idempotency key are here rather than there
/// because in a batch they vary per message.
///
/// [`SendMessage::new`] plus functional update, like everything else that takes options here:
///
/// ```no_run
/// # use dbos::SendMessage;
/// let messages = [SendMessage {
///     topic: Some("approvals"),
///     ..SendMessage::new("order-42", &"approved")
/// }];
/// ```
///
/// [`Clone`] and [`Copy`] whatever `T` is, since every field is a reference; [`Debug`] and the
/// equality traits are derived, and need `T` to have them, because they look at the payload.
#[derive(Debug, PartialEq, Eq)]
pub struct SendMessage<'a, T> {
    /// The workflow it is for.
    pub destination_id: &'a str,
    /// The payload, encoded as [`SendOptions::serialization`] says:
    /// [`SerializationFormat::Default`] takes the sending workflow's encoding, or the configured
    /// [`Serializer`](crate::Serializer) outside one, and a [`Client`](crate::Client)'s send takes
    /// the client's own serializer.
    pub message: &'a T,
    /// The topic it is filed under, or `None` for the default one.
    ///
    /// A receiver selects on the topic, so a message sent under one nobody is receiving on waits
    /// forever rather than being delivered to a different receive.
    pub topic: Option<&'a str>,
    /// A key that makes re-sending this message a no-op.
    ///
    /// It becomes the row's identity, so a second send under the same key is discarded by the
    /// database rather than delivered twice.
    ///
    /// **Chiefly for a sender with no step to protect it** — a [`Client`](crate::Client) outside a
    /// workflow body, or a [`send_with`] from inside a step, both of which may run twice with
    /// nothing recording that they did. A workflow body rarely needs one: its send is a
    /// checkpointed step, which already makes it exactly-once, and a client's send there is given
    /// a key named after its step.
    ///
    /// **Per message rather than per call, and that is why it lives here and not on
    /// [`SendOptions`].** The key *is* the row's primary key, so a batch whose messages shared one
    /// would collide with itself and deliver a single message instead of all of them.
    pub idempotency_key: Option<&'a str>,
}

impl<T> Clone for SendMessage<'_, T> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<T> Copy for SendMessage<'_, T> {}

impl<'a, T> SendMessage<'a, T> {
    /// A message for `destination_id`, on the default topic.
    pub fn new(destination_id: &'a str, message: &'a T) -> Self {
        Self {
            destination_id,
            message,
            topic: None,
            idempotency_key: None,
        }
    }
}

/// How a send behaves, as opposed to what it sends.
///
/// **Taken by both [`send_with`] and [`send_bulk_with`], on every surface.** What is sent — the
/// destination, the payload, a topic, an idempotency key — is a [`SendMessage`]; what is left here
/// is what a call decides once for every message it carries: whether the messages also reach the
/// destinations' forks, and how they are encoded.
///
/// **A struct so that the next option is not a breaking change.** A send's options grow over time,
/// and each one arriving as another positional parameter would break every call site. This is where
/// they land instead.
///
/// Built by functional update from [`Default`], as [`Config`](crate::Config) and
/// [`ForkOptions`](crate::ForkOptions) are:
///
/// ```no_run
/// # use dbos::{Forks, SendOptions};
/// let options = SendOptions { send_to_forks: Forks::Include, ..Default::default() };
/// ```
///
/// **Deliberately not `#[non_exhaustive]`.** That attribute forbids struct-literal construction
/// from other crates entirely, functional update included, which is exactly the form above. Adding
/// a field stays source-compatible for every caller who wrote `..Default::default()`, so the
/// convention is documented rather than enforced — the same choice [`Config`](crate::Config) makes
/// and for the same reason.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct SendOptions {
    /// Whether each message also reaches the workflows forked from its destination.
    ///
    /// Defaults to [`Forks::Skip`]: the destinations named, and nothing else.
    pub send_to_forks: Forks,
    /// How the messages are encoded.
    ///
    /// [`SerializationFormat::Default`] takes the sending workflow's encoding, or the configured
    /// [`Serializer`](crate::Serializer) outside one. A [`Client`](crate::Client)'s send takes the
    /// client's own serializer, wherever it is called from.
    /// [`SerializationFormat::Portable`] is for a message a workflow in another language receives.
    pub serialization: SerializationFormat,
}

/// Whether a message also reaches the workflows forked from its destination.
///
/// A fork is a new workflow replaying an old one's steps, so a message the original was waiting for
/// is one the fork will wait for too — and it was consumed by the original. Including the forks is
/// how a send reaches both.
///
/// The fork set is resolved inside the sending transaction, so a fork created while the send is in
/// flight cannot make it stale.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Forks {
    /// The destination named, and nothing else.
    #[default]
    Skip,
    /// The destination, and everything recursively forked from it.
    Include,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::EngineOnly;

    #[test]
    fn a_message_is_untopicked_and_sent_once_per_call() {
        let message = SendMessage::new("workflow-1", &"payload");
        assert_eq!(message.destination_id, "workflow-1");
        assert_eq!(message.topic, None);
        assert_eq!(
            message.idempotency_key, None,
            "each send is a distinct message unless a key says otherwise"
        );
        assert_eq!(Forks::default(), Forks::Skip);
    }

    /// Every field is a reference, so a message copies whether or not its payload can.
    #[test]
    fn a_message_copies_without_a_clonable_payload() {
        struct NotClone;
        let payload = NotClone;
        let message = SendMessage::new("workflow-1", &payload);
        let copy = message;
        assert_eq!(copy.destination_id, message.destination_id);
        assert!(std::ptr::eq(copy.message, message.message));
    }

    /// Neither free function has anything to stand on outside a workflow, and both say so rather
    /// than reaching for a database. No instance is built here because none is needed: the guard
    /// runs before anything is read.
    #[tokio::test]
    async fn the_free_calls_refuse_outside_a_workflow() {
        let err = send::<_, EngineOnly>("wf", &"hello")
            .await
            .expect_err("a send outside a workflow should be refused");
        assert!(
            matches!(&err, Error::NotInWorkflow { operation } if operation == "send"),
            "{err}"
        );

        let err = recv::<String, EngineOnly>(None, Duration::ZERO)
            .await
            .expect_err("a receive outside a workflow should be refused");
        assert!(
            matches!(&err, Error::NotInWorkflow { operation } if operation == "recv"),
            "{err}"
        );
    }
}
