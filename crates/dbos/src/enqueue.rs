//! Enqueueing a workflow by name: one this process need not have registered.
//!
//! The way to hand work to code that lives elsewhere — another service, or another language,
//! sharing the system database. The workflow is named by its [`QualifiedWorkflowName`] rather than
//! started through a [`WorkflowRef`](crate::WorkflowRef), recorded `ENQUEUED`, and run by whichever
//! executor registered that name and next polls the queue.
//!
//! Both surfaces offer it, with the same [`EnqueueOptions`]. [`Client::enqueue`] is a
//! connection's: from a workflow body the enqueued workflow is a child of the calling workflow,
//! recorded at the parent's step in the parent's own database as a `DBOSClient.enqueue` step, and
//! a replay hands back the same handle. [`DBOS::enqueue`] is an application's: from inside a
//! workflow the enqueued workflow is its child, recorded at the parent's step, and a replay hands
//! back the same handle.

use std::sync::Arc;
use std::time::Duration;

use serde::Serialize;
use tracing::Instrument;

use crate::checkpoint::{PendingStep, StepPlacement, revive};
use crate::client_step::names;
use crate::db_connection::DbConnection;
use crate::enterprise::EncodedEnqueue;
use crate::error::{Error, Result};
use crate::handle::WorkflowHandle;
use crate::identity::refuse_app_name;
use crate::serialization::{
    PayloadEncoding, PortableWorkflowArgs, SerializationFormat, encode, encode_input,
};
use crate::sysdb::types::{NewWorkflow, Timestamp, WorkflowIdReusePolicy};
use crate::workflow::{
    Debounced, DuplicationPolicy, ENQUEUE_OPERATION, OwnedQueueRequest, OwnedStart, PendingStart,
    QueueRequest, Role, TargetVersion, Timeout, create, encode_attributes, insert_enqueued,
    new_workflow, placed_workflow_id, refused_start, spawn_tracked, validate_start,
};
use crate::{Client, DBOS, Executor, QualifiedWorkflowName};

/// What an enqueue by name may say, beyond the input: [`Client::enqueue_with`]'s, and
/// [`DBOS::enqueue_with`]'s.
///
/// [`queue_name`](Self::queue_name) is not optional, which is the difference from
/// [`StartOptions`](crate::StartOptions): an enqueue by name runs nothing itself, so every one
/// names a queue. That is also why there is no [`Default`] — a default would have to invent a queue
/// name — and why the shape is [`EnqueueOptions::new`] plus functional update:
///
/// ```no_run
/// # use dbos::EnqueueOptions;
/// let options = EnqueueOptions {
///     workflow_id: Some("order-42"),
///     priority: Some(1),
///     ..EnqueueOptions::new("orders")
/// };
/// ```
///
/// **Flat.** What to ask of the queue — a
/// deduplication id, a priority, a partition key, a delay — sits beside everything else, so an
/// enqueue by name is one type. A [`start`](crate::WorkflowRef::start_with) says the same things
/// in a [`QueueRequest`], under [`StartOptions::queue`](crate::StartOptions::queue), because there
/// the queue is optional and those settings exist only with one. Apart from the queue's own name,
/// the two spell each setting the same way, and are checked by the same rules.
#[derive(Debug, Clone)]
pub struct EnqueueOptions<'a> {
    /// The queue to leave the workflow on, by name; [`QueueRequest::name`] in a start.
    pub queue_name: &'a str,

    /// A key no two waiting workflows on this queue may share. See
    /// [`QueueRequest::deduplication_id`].
    pub deduplication_id: Option<&'a str>,

    /// What to do when the [`deduplication_id`](Self::deduplication_id) is already held: refuse
    /// (the default) or join the holder. See [`QueueRequest::duplication_policy`].
    pub duplication_policy: DuplicationPolicy,

    /// Dequeue order among this queue's waiting workflows, lower first, from 1. See
    /// [`QueueRequest::priority`].
    pub priority: Option<u32>,

    /// Which partition of a partitioned queue this workflow belongs to; required on one. See
    /// [`QueueRequest::partition_key`].
    pub partition_key: Option<&'a str>,

    /// How long to hold the workflow before it may be dequeued at all. See
    /// [`QueueRequest::delay`].
    pub delay: Option<Duration>,

    /// How the enqueued workflow's input, output and error are encoded.
    ///
    /// [`SerializationFormat::Portable`] or [`SerializationFormat::Native`] chooses outright.
    /// [`SerializationFormat::Default`] is the caller's own serializer — a client's
    /// [`serializer`](crate::ClientConfig::serializer), or an application's — not the workflow's
    /// registration, which an enqueue by name has none of to defer to. A workflow in another
    /// language wants `Portable`.
    pub serialization: SerializationFormat,

    /// The workflow's id, in place of a generated one.
    ///
    /// An idempotency key, as everywhere else: enqueueing the same id twice records one workflow,
    /// and the second call hands back a handle to it rather than failing, unless
    /// [`workflow_id_reuse_policy`](Self::workflow_id_reuse_policy) says to refuse. The natural use
    /// from a client is a request id, so a retried HTTP request enqueues one workflow.
    pub workflow_id: Option<&'a str>,

    /// What the enqueue does when the id already names another caller's workflow: join it (the
    /// default), or refuse with [`WorkflowIdInUse`](crate::sysdb::Error::WorkflowIdInUse).
    /// [`Reject`](WorkflowIdReusePolicy::Reject) needs a [`workflow_id`](Self::workflow_id), and
    /// is refused as [`Error::InvalidArgument`] without one.
    pub workflow_id_reuse_policy: WorkflowIdReusePolicy,

    /// The application this workflow belongs to, in place of the caller's own.
    ///
    /// For a tool that hands work to an application it is not — the name decides which
    /// application's executors may dequeue it. Left unset, [`DBOS::enqueue_with`] writes the
    /// workflow for this application, and [`Client::enqueue_with`] for the client's
    /// [`ClientConfig::app_name`](crate::ClientConfig::app_name); with both unset, a client writes
    /// an unclaimed workflow, which any application may run.
    pub app_name: Option<&'a str>,

    /// The version of the application's code that must run this workflow.
    ///
    /// **`None` records no version, which is the right default for a client**, and is not quite the
    /// same as *any* version: an unversioned row is dequeued by an executor running the **latest
    /// registered** version, and by no other. That is what keeps a rolling deploy from handing new
    /// work to the code being replaced, and it is the same rule an application's own unversioned
    /// rows follow.
    ///
    /// The case worth knowing is a rollback. A version's timestamp is what makes it the latest, and
    /// re-registering one that already exists does not move it — so redeploying an earlier version
    /// leaves the version that was rolled back from still holding the title, and unversioned work
    /// waits for executors that are gone. Promoting the version being rolled back to, which is what
    /// an operator's rollback does, is what releases it.
    ///
    /// Naming a version instead pins the row: only an executor running exactly that code will
    /// dequeue it, so a stale value here is a workflow that waits forever. Name one when a
    /// deployment is being pinned deliberately — draining work to a version that is still up during
    /// a rollback, say — and otherwise let the fleet take it.
    pub app_version: Option<&'a str>,

    /// How long the whole workflow may take, once it starts — the same [`Timeout`] a
    /// [`StartOptions`](crate::StartOptions) takes.
    ///
    /// An [`Explicit`](Timeout::Explicit) budget rather than a deadline, and its clock starts on
    /// **dequeue**: a workflow given five minutes that waits an hour in the queue still gets its
    /// five minutes.
    ///
    /// [`Inherit`](Timeout::Inherit), the default, gives a workflow enqueued by
    /// [`DBOS::enqueue_with`] from inside another that workflow's deadline, as a child start
    /// does; [`None`](Timeout::None) runs it unbounded even under a parent with a deadline. Outside
    /// a workflow, and from a [`Client`], there is no deadline to inherit, so the two mean the
    /// same: no timeout.
    pub timeout: Timeout,

    /// Caller-supplied attributes, stored as JSON on the workflow's row.
    ///
    /// Searchable metadata: a tenant, a request id, a trace context. Plain JSON, never the
    /// configured [`Serializer`](crate::Serializer) — the column is read by containment and by
    /// the other SDKs sharing the database, so a workflow's own payload encoding has no say in it.
    pub attributes: Option<&'a serde_json::Map<String, serde_json::Value>>,
}

impl<'a> EnqueueOptions<'a> {
    /// Refuses an enqueue of `workflow` no row could hold: a workflow with no name, which nothing
    /// could ever dequeue, an app name or version no executor could have, and what every start
    /// checks — see [`validate_start`].
    ///
    /// All of it before anything is written, and for [`DBOS::enqueue`] before the parent's step id
    /// is taken: an option the insert would refuse must not cost a step or leave a recorded error.
    ///
    /// The name is checked here because a client takes it from its caller. A
    /// [`QualifiedWorkflowName`] can hold an empty one, since a row can; an executor's starts take
    /// theirs from a registration, which refuses it.
    pub(crate) fn validate(&self, workflow: &QualifiedWorkflowName) -> Result<()> {
        if workflow.name().is_empty() {
            return Err(Error::InvalidArgument {
                operation: ENQUEUE_OPERATION.into(),
                detail: format!("queue `{}`: `workflow` must not be empty", self.queue_name),
            });
        }
        // Here rather than left to the insert, which reports the column under the name a
        // start's `QueueRequest` gives it.
        if self.queue_name.is_empty() {
            return Err(Error::InvalidArgument {
                operation: ENQUEUE_OPERATION.into(),
                detail: "`queue_name` must not be empty".to_owned(),
            });
        }
        refuse_app_name(ENQUEUE_OPERATION, self.app_name)?;
        if self.app_version == Some("") {
            return Err(Error::InvalidArgument {
                operation: ENQUEUE_OPERATION.into(),
                detail: format!(
                    "queue `{}`: `app_version` must be absent rather than empty",
                    self.queue_name
                ),
            });
        }
        validate_start(
            Some(&self.queue_request()),
            self.timeout.budget(),
            self.workflow_id,
            self.workflow_id_reuse_policy,
        )
    }

    /// A plain enqueue onto `queue_name`, asking for nothing else.
    pub fn new(queue_name: &'a str) -> Self {
        let QueueRequest {
            name,
            deduplication_id,
            priority,
            partition_key,
            delay,
            duplication_policy,
            serialization,
        } = QueueRequest::new(queue_name);
        Self {
            queue_name: name,
            deduplication_id,
            duplication_policy,
            priority,
            partition_key,
            delay,
            serialization,
            workflow_id: None,
            workflow_id_reuse_policy: WorkflowIdReusePolicy::ReturnExisting,
            app_name: None,
            app_version: None,
            timeout: Timeout::Inherit,
            attributes: None,
        }
    }

    /// The queue-shaped half, as a start would say it, which is what the row and the shared
    /// checks are written against.
    pub(crate) fn queue_request(&self) -> QueueRequest<'a> {
        QueueRequest {
            name: self.queue_name,
            deduplication_id: self.deduplication_id,
            priority: self.priority,
            partition_key: self.partition_key,
            delay: self.delay,
            duplication_policy: self.duplication_policy,
            serialization: self.serialization,
        }
    }
}

impl Client {
    /// Enqueues a workflow, onto a queue, and hands back a handle to it.
    ///
    /// **The client's signature operation.** The workflow is recorded `ENQUEUED` and nothing runs
    /// it here; whichever executor next polls that queue claims it, and only that executor needs to
    /// have the code. The handle is a polling one, because the process that asks is by definition
    /// not the one that runs it.
    ///
    /// `workflow` is the [`QualifiedWorkflowName`] it was registered under. A free function's name
    /// alone converts into one; a workflow registered under a class, or a class and a configured
    /// instance, is named by [`QualifiedWorkflowName::method`] or
    /// [`QualifiedWorkflowName::instance`], because the registration is identified by all three
    /// parts.
    ///
    /// ```no_run
    /// # async fn f(client: &dbos::Client) -> dbos::Result<()> {
    /// let handle: dbos::WorkflowHandle<String> =
    ///     client.enqueue("send_email", "email-queue", "hello").await?;
    /// let sent = handle.result().await?;
    ///
    /// let billing = dbos::QualifiedWorkflowName::instance("charge", "Billing", "eu");
    /// let charged: dbos::WorkflowHandle<u64> = client.enqueue(billing, "billing", 42).await?;
    /// # Ok(()) }
    /// ```
    ///
    /// The type parameters are the caller's assertion, not a checked fact: there is no registry
    /// here to look the name up in, so `R` is what the caller knows the workflow returns and a
    /// mismatch surfaces when the result is decoded. That is the price of naming code this process
    /// does not have.
    ///
    /// **Called from a workflow body, the enqueue is a step of that workflow**, recorded as
    /// `DBOSClient.enqueue`, and the enqueued workflow is its child: its id is
    /// `{parent_id}-{step_id}` unless [`workflow_id`](EnqueueOptions::workflow_id) names one, its
    /// row names the parent, and a replay hands back a handle to the same workflow without
    /// enqueueing again. Inside a step, and outside a workflow, it is a plain enqueue.
    pub fn enqueue<'a, P, R, E>(
        &self,
        workflow: impl Into<QualifiedWorkflowName>,
        queue: &'a str,
        input: P,
    ) -> PendingStep<'a, WorkflowHandle<R, E>>
    where
        P: Serialize,
        R: 'a,
        E: 'a,
    {
        self.enqueue_with(workflow, input, EnqueueOptions::new(queue))
    }

    /// [`enqueue`](Self::enqueue), with something to say about how.
    ///
    /// See [`EnqueueOptions`] for what may be said — among it a deduplication id, a priority, a
    /// partition key, a delay, and how the input is encoded.
    ///
    /// **For a workflow in another language, enqueue it
    /// [portable](crate::SerializationFormat::Portable)**: the input then goes into the envelope
    /// every SDK reads, a tuple of two or more as that many positional arguments, `()` as none, and
    /// anything else as the one argument. A client has no registration to defer to, so
    /// [`SerializationFormat::Default`](crate::SerializationFormat::Default) is this client's
    /// [`serializer`](crate::ClientConfig::serializer) here. A callee that takes named arguments
    /// needs [`enqueue_portable`](Self::enqueue_portable).
    pub fn enqueue_with<'a, P, R, E>(
        &self,
        workflow: impl Into<QualifiedWorkflowName>,
        input: P,
        options: EnqueueOptions<'a>,
    ) -> PendingStep<'a, WorkflowHandle<R, E>>
    where
        P: Serialize,
        R: 'a,
        E: 'a,
    {
        let workflow = workflow.into();
        // Refused before the input is encoded, as before anything is written: an enqueue no queue
        // could honour should not spend the encoding either.
        let input = options.validate(&workflow).and_then(|()| {
            let encoding = PayloadEncoding::resolve(
                options.serialization,
                self.db_connection().serializer().encoding(),
            );
            Ok(EncodedInput {
                input: encode_input(&input, &encoding)?,
                encoding,
            })
        });
        self.enqueue_step(names::ENQUEUE, workflow, input, options)
    }

    /// Enqueues a workflow with its arguments as written: the portable envelope, as given.
    ///
    /// For a workflow in another language that takes arguments by name, which no Rust value is
    /// written as: [`enqueue_with`](Self::enqueue_with) writes a tuple's elements by position.
    /// Always portable, whatever [`EnqueueOptions::serialization`] says. From a workflow body it is
    /// a step, recorded as `DBOSClient.enqueuePortable`, as [`enqueue`](Self::enqueue) is.
    ///
    /// ```no_run
    /// # async fn f(client: &dbos::Client) -> dbos::Result<()> {
    /// use dbos::{EnqueueOptions, PortableWorkflowArgs};
    /// let args = PortableWorkflowArgs {
    ///     positional_args: vec![serde_json::json!("ada@example.com")],
    ///     named_args: serde_json::Map::from_iter([("urgent".to_owned(), serde_json::json!(true))]),
    /// };
    /// let handle: dbos::WorkflowHandle<String> = client
    ///     .enqueue_portable("send_email", args, EnqueueOptions::new("email-queue"))
    ///     .await?;
    /// # Ok(()) }
    /// ```
    pub fn enqueue_portable<'a, R, E>(
        &self,
        workflow: impl Into<QualifiedWorkflowName>,
        args: PortableWorkflowArgs,
        options: EnqueueOptions<'a>,
    ) -> PendingStep<'a, WorkflowHandle<R, E>>
    where
        R: 'a,
        E: 'a,
    {
        let workflow = workflow.into();
        let input = options.validate(&workflow).and_then(|()| {
            Ok(EncodedInput {
                input: encode(&args, &PayloadEncoding::Portable, "argument")?,
                encoding: PayloadEncoding::Portable,
            })
        });
        self.enqueue_step(names::ENQUEUE_PORTABLE, workflow, input, options)
    }

    /// The enqueue both public forms share, as a step named `name` where the caller is a workflow
    /// body. Everything that can be refused is refused before the step id is taken.
    fn enqueue_step<'a, R, E>(
        &self,
        name: &'static str,
        workflow: QualifiedWorkflowName,
        input: Result<EncodedInput>,
        options: EnqueueOptions<'a>,
    ) -> PendingStep<'a, WorkflowHandle<R, E>>
    where
        R: 'a,
        E: 'a,
    {
        let client = Arc::clone(self.db_connection());
        let built = input.and_then(|input| {
            let attributes = encode_attributes(options.attributes)?;
            Ok(((input, attributes), StepPlacement::here()))
        });
        PendingStep::placed(
            name,
            built,
            move |(input, attributes), placement| async move {
                let enqueue = ClientEnqueue {
                    workflow: &workflow,
                    input: Some(&input.input),
                    serialization: Some(input.encoding.name()),
                    attributes: attributes.as_deref(),
                    options: &options,
                    debounce: None,
                    authenticated_user: None,
                    authenticated_roles: &[],
                };
                let (StepPlacement::Recorded { ctx, step_id }, Some(db_conn)) =
                    (&placement, placement.recorder())
                else {
                    let workflow_id = enqueue.insert_as_root(&client).await?;
                    return Ok(WorkflowHandle::polling(client, workflow_id, true));
                };
                if let Some(recorded) = placement.check(db_conn, name).await? {
                    if let Some(error) = recorded.error {
                        let tag = recorded.serialization.as_deref();
                        return Err(revive(&error, tag, db_conn.serializer(), name));
                    }
                    let child = recorded.child_workflow_id.ok_or_else(|| {
                        Error::SystemDatabase(crate::sysdb::Error::Malformed(format!(
                            "the enqueue at step {step_id} of {} names no child",
                            ctx.workflow_id()
                        )))
                    })?;
                    return Ok(WorkflowHandle::polling(client, child, false));
                }
                let app_name = ctx.executor().app_name();
                let parent_id = ctx.workflow_id();
                let workflow_id = placed_workflow_id(options.workflow_id, &placement);
                // Named after the parent's step, so an enqueue that runs again recognises its own row.
                let creator_xid = format!("{app_name}::{parent_id}:{step_id}");
                let started_at = Timestamp::now();
                let inserted = enqueue
                    .insert(&client, &workflow_id, Some(parent_id), &creator_xid)
                    .await;
                let child = match inserted {
                    Ok(child) => child,
                    Err(error) => return Err(placement.fail(name, started_at, error).await),
                };
                db_conn
                    .sysdb()
                    .record_child_workflow(
                        parent_id,
                        &child,
                        *step_id,
                        name,
                        Some(started_at),
                        ctx.owner_xid(),
                    )
                    .await
                    .map_err(Error::from_sysdb)?;
                Ok(WorkflowHandle::polling(client, child, true))
            },
        )
    }

    /// An enqueue from an input already encoded in `encoding`, as a plain call: what a
    /// [`DebouncerClient`](crate::DebouncerClient) enqueues with.
    ///
    /// The queue options are validated by the caller, before it encodes the input. `debounce`
    /// marks the row a debounced one.
    pub(crate) async fn enqueue_encoded<R, E>(
        &self,
        workflow: &QualifiedWorkflowName,
        input: &str,
        encoding: PayloadEncoding,
        options: EnqueueOptions<'_>,
        debounce: Option<Debounced>,
    ) -> Result<WorkflowHandle<R, E>> {
        let attributes = encode_attributes(options.attributes)?;
        let workflow_id = ClientEnqueue {
            workflow,
            input: Some(input),
            serialization: Some(encoding.name()),
            attributes: attributes.as_deref(),
            options: &options,
            debounce,
            authenticated_user: None,
            authenticated_roles: &[],
        }
        .insert_as_root(self.db_connection())
        .await?;
        Ok(WorkflowHandle::polling(
            Arc::clone(self.db_connection()),
            workflow_id,
            true,
        ))
    }
}

/// An input encoded for an enqueue, and the encoding it is in.
struct EncodedInput {
    input: String,
    encoding: PayloadEncoding,
}

/// A client's enqueue, encoded: everything its row is made of but the ids.
struct ClientEnqueue<'r> {
    workflow: &'r QualifiedWorkflowName,
    input: Option<&'r str>,
    /// The input's format name, stored as given.
    serialization: Option<&'r str>,
    attributes: Option<&'r str>,
    options: &'r EnqueueOptions<'r>,
    debounce: Option<Debounced>,
    authenticated_user: Option<&'r str>,
    authenticated_roles: &'r [&'r str],
}

impl ClientEnqueue<'_> {
    /// Inserts the row with no parent, under the options' id or a generated one, and returns the
    /// id of the workflow the caller now holds.
    async fn insert_as_root(&self, db_conn: &DbConnection) -> Result<String> {
        // Generated once, outside every retry: a second attempt under a fresh id or token would
        // enqueue a *second* workflow if the first insert had in fact landed.
        let generated;
        let workflow_id = match self.options.workflow_id {
            Some(id) => id,
            None => {
                generated = uuid::Uuid::new_v4().to_string();
                &generated
            }
        };
        let creator_xid = uuid::Uuid::new_v4().to_string();
        self.insert(db_conn, workflow_id, None, &creator_xid).await
    }

    /// Inserts the row under `workflow_id`, naming `parent_workflow_id` as its parent and
    /// presenting `creator_xid`, and returns the id of the workflow the caller now holds.
    async fn insert(
        &self,
        db_conn: &DbConnection,
        workflow_id: &str,
        parent_workflow_id: Option<&str>,
        creator_xid: &str,
    ) -> Result<String> {
        let options = self.options;
        let new = NewWorkflow {
            name: Some(self.workflow.name()),
            class_name: self.workflow.class_name(),
            config_name: self.workflow.config_name(),
            input: self.input,
            serialization: self.serialization,
            authenticated_user: self.authenticated_user,
            authenticated_roles: self.authenticated_roles.to_vec(),
            // **Nobody claims it.** A client runs nothing, and a queued row's executor is stamped
            // by whichever one dequeues it — writing a claimant here would name a process that is
            // never going to run it.
            executor_id: None,
            // The enqueue's own, then this client's. Naming another application deliberately is
            // what lets a tool hand work to an application it is not; naming none at all writes an
            // unclaimed row, which any application may run.
            application_name: options.app_name.or_else(|| db_conn.app_name()),
            // **Only if the caller said so.** A version pins the row to executors running exactly
            // that code, and a client has no version of its own to offer — see
            // [`EnqueueOptions::app_version`].
            application_version: options.app_version,
            // A budget, never a deadline: a queued workflow's deadline is computed on dequeue, so
            // the wait in the queue is not part of the budget. `start_with` writes the pair the
            // same way for the same reason. A client inherits no deadline, so `Inherit` is no
            // timeout.
            timeout: options.timeout.budget(),
            deadline: None,
            attributes: self.attributes,
            is_debounced: self.debounce.is_some(),
            debounce_timeout: self.debounce.and_then(|debounce| debounce.timeout),
            creator_xid: Some(creator_xid),
            // Always `Some`: a client cannot run a workflow, so every enqueue it makes names a
            // queue — which is the difference from `start_with`, where the same base takes `None`.
            ..new_workflow(workflow_id, Some(&options.queue_request()))
        };
        let holder = insert_enqueued(
            db_conn,
            &new,
            parent_workflow_id,
            options.duplication_policy,
            options.workflow_id_reuse_policy,
        )
        .await
        .map_err(|error| refused_start(Some(options.queue_name), error))?;
        if holder == workflow_id {
            tracing::debug!(
                workflow_id,
                workflow = %self.workflow,
                queue = options.queue_name,
                "the workflow is enqueued"
            );
        } else {
            // The key was held and this caller asked to join whoever holds it, so the handle
            // names that workflow rather than the id this call offered.
            tracing::debug!(
                workflow_id = holder,
                deduplication_id = options.deduplication_id,
                "the deduplication key is held; the handle joins its holder"
            );
        }
        Ok(holder)
    }
}

/// Inserts `enqueue`'s row as [`Client::enqueue_with`] does, with its input as given, and returns
/// the id of the workflow the caller now holds.
pub(crate) async fn insert_encoded(
    db_conn: &DbConnection,
    enqueue: &EncodedEnqueue<'_>,
) -> Result<String> {
    let options = &enqueue.options;
    options.validate(enqueue.workflow)?;
    let attributes = encode_attributes(options.attributes)?;
    let generated;
    let workflow_id = match options.workflow_id {
        Some(id) => id,
        None => {
            generated = uuid::Uuid::new_v4().to_string();
            &generated
        }
    };
    let drawn;
    let creator_xid = match enqueue.creator_xid {
        Some(creator_xid) => creator_xid,
        None => {
            drawn = uuid::Uuid::new_v4().to_string();
            &drawn
        }
    };
    ClientEnqueue {
        workflow: enqueue.workflow,
        input: enqueue.input,
        serialization: enqueue.serialization,
        attributes: attributes.as_deref(),
        options,
        debounce: None,
        authenticated_user: enqueue.authenticated_user,
        authenticated_roles: &enqueue.authenticated_roles,
    }
    .insert(
        db_conn,
        workflow_id,
        enqueue.parent_workflow_id,
        creator_xid,
    )
    .await
}

/// The client's enqueue, from an application: a workflow named rather than registered, recorded as
/// a child when a workflow does it.
impl DBOS {
    /// Enqueues a workflow by name, onto a queue, and hands back a handle to it.
    ///
    /// **For a workflow this process need not have**: implemented by another service, or in
    /// another language, sharing the system database. The name is not looked up in this process's
    /// registrations, and the row carries what [`Client::enqueue`]'s does, so whichever executor
    /// has the code dequeues it. It differs in naming this executor as the one that wrote it, and,
    /// inside a workflow, in recording the parent and carrying its deadline. A workflow this
    /// process registered is started through its [`WorkflowRef`](crate::WorkflowRef) instead,
    /// which can also run it here.
    ///
    /// **Called from inside a workflow, the enqueued workflow is its child**, as a
    /// [`start`](crate::WorkflowRef::start_with) makes one: its id is `{parent_id}-{step_id}`
    /// unless [`workflow_id`](EnqueueOptions::workflow_id) names one, the launch is recorded at the
    /// parent's step, and a replay hands back the same handle without enqueueing again. From
    /// inside a step it is refused, as a start is. Outside a workflow nothing is recorded.
    ///
    /// The type parameters are the caller's assertion, as they are for [`Client::enqueue`].
    ///
    /// ```no_run
    /// # async fn f(dbos: &dbos::DBOS) -> dbos::Result<()> {
    /// let handle: dbos::WorkflowHandle<String> =
    ///     dbos.enqueue("send_email", "email-queue", "hello").await?;
    /// # Ok(()) }
    /// ```
    pub fn enqueue<'a, P, R, E>(
        &self,
        workflow: impl Into<QualifiedWorkflowName>,
        queue: &'a str,
        input: P,
    ) -> PendingStart<'a, R, E>
    where
        P: Serialize,
        R: 'static,
        E: 'static,
    {
        self.enqueue_with(workflow, input, EnqueueOptions::new(queue))
    }

    /// [`enqueue`](Self::enqueue), with something to say about how.
    ///
    /// The options mean what they mean to [`Client::enqueue_with`], with two differences that come
    /// of an application making the call:
    ///
    /// - **The workflow belongs to this application** unless
    ///   [`app_name`](EnqueueOptions::app_name) names another.
    /// - **[`timeout`](EnqueueOptions::timeout) left unset inherits** a parent's deadline when a
    ///   workflow makes the call, as [`Timeout::Inherit`] does for a child start. Outside a
    ///   workflow there is none to inherit.
    ///
    /// [`app_version`](EnqueueOptions::app_version) left unset writes no version, as a client's
    /// enqueue does, so the application's latest version dequeues it: this process may not have
    /// the code at all, so its own version says nothing about who can run it.
    pub fn enqueue_with<'a, P, R, E>(
        &self,
        workflow: impl Into<QualifiedWorkflowName>,
        input: P,
        options: EnqueueOptions<'a>,
    ) -> PendingStart<'a, R, E>
    where
        P: Serialize,
        R: 'static,
        E: 'static,
    {
        self.enqueue_encoded(workflow.into(), options, |executor, options| {
            let encoding =
                PayloadEncoding::resolve(options.serialization, executor.serializer().encoding());
            Ok((encode_input(&input, &encoding)?, encoding))
        })
    }

    /// [`Client::enqueue_portable`] from an application: the portable envelope, as given.
    ///
    /// For a workflow in another language that takes arguments by name. Recorded as a child from
    /// inside a workflow, as [`enqueue`](Self::enqueue) is.
    pub fn enqueue_portable<'a, R, E>(
        &self,
        workflow: impl Into<QualifiedWorkflowName>,
        args: PortableWorkflowArgs,
        options: EnqueueOptions<'a>,
    ) -> PendingStart<'a, R, E>
    where
        R: 'static,
        E: 'static,
    {
        self.enqueue_encoded(workflow.into(), options, |_, _| {
            Ok((
                encode(&args, &PayloadEncoding::Portable, "argument")?,
                PayloadEncoding::Portable,
            ))
        })
    }

    /// The enqueue every form shares, given how to encode its input.
    ///
    /// **Everything that can be refused is refused before the step id is taken**: an unlaunched
    /// instance, options no queue could honour, an input or attributes that cannot be encoded, and
    /// a caller inside a step. A call that never happens must not move the parent's counter.
    fn enqueue_encoded<'a, R, E, F>(
        &self,
        workflow: QualifiedWorkflowName,
        options: EnqueueOptions<'a>,
        encode_input: F,
    ) -> PendingStart<'a, R, E>
    where
        R: 'static,
        E: 'static,
        F: FnOnce(&Executor, &EnqueueOptions<'a>) -> Result<(String, PayloadEncoding)>,
    {
        // Recorded at the parent's step under the workflow's bare name, as a start is.
        let name: Arc<str> = Arc::from(workflow.name());
        let built = (|| {
            let executor = self.executor(ENQUEUE_OPERATION)?;
            options.validate(&workflow)?;
            let (input, encoding) = encode_input(&executor, &options)?;
            let attributes = encode_attributes(options.attributes)?;
            let placement = StepPlacement::of(executor.db_connection(), ENQUEUE_OPERATION)?;
            if matches!(placement, StepPlacement::InsideStep { .. }) {
                return Err(Error::InsideStep {
                    operation: ENQUEUE_OPERATION.into(),
                });
            }
            Ok(((executor, input, encoding, attributes), placement))
        })();
        // A start rather than a bare step, so it can't be raced by `select_step!`: a dropped
        // branch could leave the child created or not depending on where the drop landed, and a
        // replay would then depend on it too. See `PendingWorkflow`.
        PendingStart::from_step(PendingStep::placed(
            name,
            built,
            move |(executor, input, encoding, attributes), placement| async move {
                let workflow_id = placed_workflow_id(options.workflow_id, &placement);
                // Held by the task for as long as it exists, so the parent waits for this enqueue
                // before recording its outcome, as it does for a start. Taken before the spawn, so
                // a task aborted before its first poll still gives it back.
                let tracked = match &placement {
                    StepPlacement::Recorded { ctx, .. } => Some(ctx.starts().token()),
                    _ => None,
                };
                let request = OwnedStart {
                    workflow_id: workflow_id.clone(),
                    workflow_id_reuse_policy: options.workflow_id_reuse_policy,
                    timeout: options.timeout,
                    queue: Some(OwnedQueueRequest::from(&options.queue_request())),
                    input: Some(input),
                    encoding,
                    attributes,
                    started_at: Timestamp::now(),
                    debounce: None,
                    app_name: options.app_name.map(str::to_owned),
                    app_version: options
                        .app_version
                        .map_or(TargetVersion::Latest, |version| {
                            TargetVersion::Named(version.to_owned())
                        }),
                };
                // **Detached, as a start's writing half is**, so a caller that stops listening
                // does not leave it part-way: a join of a deduplicated holder is recorded at the
                // parent's step after the row is read, and a drop between the two would let a
                // replay enqueue again. See `WorkflowRef::started`.
                let creating = create::<R, E>(Arc::clone(&executor), placement, workflow, request)
                    .instrument(tracing::Span::current());
                let creating = async move {
                    let _tracked = tracked;
                    creating.await
                };
                let label = format!("enqueue {workflow_id}");
                match spawn_tracked(&executor, Role::Workflow, label, creating).await {
                    Ok(created) => {
                        created.map_err(|error| refused_start(Some(options.queue_name), error))
                    }
                    // Only shutdown aborts it, with the same two outcomes a start's abort has: no
                    // row, or a row recorded at the parent's step that a replay joins.
                    Err(join) if join.is_cancelled() => Err(Error::Interrupted { workflow_id }),
                    Err(join) => std::panic::resume_unwind(join.into_panic()),
                }
            },
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_enqueue_asks_for_a_queue_and_nothing_else() {
        let options = EnqueueOptions::new("work");
        assert_eq!(options.queue_request(), QueueRequest::new("work"));
        assert_eq!(options.workflow_id, None);
        assert_eq!(options.app_version, None);
        assert_eq!(options.timeout, Timeout::Inherit);
        assert_eq!(
            options.duplication_policy,
            DuplicationPolicy::Reject,
            "a caller who did not think about deduplication should hear that a key was taken"
        );
    }

    /// The flat fields are the queue request a start would make: the row and the shared checks
    /// see what the caller wrote.
    #[test]
    fn flat_queue_fields_make_the_queue_request() {
        let options = EnqueueOptions {
            workflow_id: Some("order-42"),
            priority: Some(3),
            partition_key: Some("tenant-7"),
            ..EnqueueOptions::new("billing")
        };
        assert_eq!(
            options.queue_request(),
            QueueRequest {
                priority: Some(3),
                partition_key: Some("tenant-7"),
                ..QueueRequest::new("billing")
            }
        );
        assert_eq!(options.workflow_id, Some("order-42"));
    }

    /// An encoded enqueue stores its input, format, identity and parent as given, under the
    /// writer's application unless it names one, joins a deduplication key's holder when asked,
    /// and is recognised by its token when it comes again.
    #[tokio::test]
    async fn an_encoded_enqueue_stores_its_row_as_given() {
        let db = dbos_test_support::test_database().await;
        let client = Client::connect(crate::ClientConfig {
            app_name: Some("encoded-app".to_owned()),
            ..crate::ClientConfig::new(db.url())
        })
        .await
        .expect("connect failed");
        let db_conn = client.db_connection();
        let workflow = QualifiedWorkflowName::instance("encoded", "Box", "");
        let attributes = serde_json::Map::from_iter([("tenant".to_owned(), "acme".into())]);
        let enqueue = EncodedEnqueue {
            workflow: &workflow,
            options: EnqueueOptions {
                workflow_id: Some("encoded-child"),
                deduplication_id: Some("encoded-key"),
                duplication_policy: DuplicationPolicy::ReturnExisting,
                attributes: Some(&attributes),
                ..EnqueueOptions::new("encoded-queue")
            },
            input: Some("[1]"),
            serialization: None,
            authenticated_user: Some("alice"),
            authenticated_roles: vec!["admin", "ops"],
            parent_workflow_id: Some("elsewhere"),
            creator_xid: Some("token"),
        };
        assert_eq!(
            insert_encoded(db_conn, &enqueue).await.unwrap(),
            "encoded-child"
        );
        let row = db_conn
            .sysdb()
            .get_workflow("encoded-child")
            .await
            .unwrap()
            .expect("the row is missing");
        assert_eq!(row.name.as_deref(), Some("encoded"));
        assert_eq!(row.class_name.as_deref(), Some("Box"));
        assert_eq!(row.config_name, None);
        assert_eq!(row.input.as_deref(), Some("[1]"));
        assert_eq!(row.serialization, None);
        assert_eq!(row.authenticated_user.as_deref(), Some("alice"));
        assert_eq!(row.authenticated_roles, ["admin", "ops"]);
        assert_eq!(row.parent_workflow_id.as_deref(), Some("elsewhere"));
        assert_eq!(row.app_name.as_deref(), Some("encoded-app"));
        assert_eq!(row.queue_name.as_deref(), Some("encoded-queue"));
        let stored: serde_json::Value =
            serde_json::from_str(row.attributes.as_deref().expect("no attributes")).unwrap();
        assert_eq!(stored, serde_json::json!({"tenant": "acme"}));

        // Another workflow under the same key joins the holder.
        let joined = EncodedEnqueue {
            options: EnqueueOptions {
                workflow_id: Some("encoded-second"),
                app_name: Some("other-app"),
                ..enqueue.options.clone()
            },
            serialization: Some("portable_json"),
            creator_xid: None,
            ..enqueue.clone()
        };
        assert_eq!(
            insert_encoded(db_conn, &joined).await.unwrap(),
            "encoded-child"
        );
        assert!(
            db_conn
                .sysdb()
                .get_workflow("encoded-second")
                .await
                .unwrap()
                .is_none()
        );
        // The same enqueue again under `Reject` recognises its row by its token; another token is
        // refused.
        let retried = EncodedEnqueue {
            options: EnqueueOptions {
                workflow_id_reuse_policy: WorkflowIdReusePolicy::Reject,
                ..enqueue.options.clone()
            },
            ..enqueue.clone()
        };
        assert_eq!(
            insert_encoded(db_conn, &retried).await.unwrap(),
            "encoded-child"
        );
        let foreign = EncodedEnqueue {
            creator_xid: Some("another-token"),
            ..retried.clone()
        };
        assert!(matches!(
            insert_encoded(db_conn, &foreign).await,
            Err(Error::SystemDatabase(crate::sysdb::Error::WorkflowIdInUse { workflow_id, .. }))
                if workflow_id == "encoded-child"
        ));
        // An enqueue that names another application is stored under it.
        let elsewhere = EncodedEnqueue {
            options: EnqueueOptions {
                workflow_id: Some("encoded-elsewhere"),
                app_name: Some("other-app"),
                ..EnqueueOptions::new("encoded-queue")
            },
            ..enqueue.clone()
        };
        insert_encoded(db_conn, &elsewhere).await.unwrap();
        let row = db_conn
            .sysdb()
            .get_workflow("encoded-elsewhere")
            .await
            .unwrap()
            .expect("the row is missing");
        assert_eq!(row.app_name.as_deref(), Some("other-app"));
        // An options check refuses before anything is written.
        let refused = EncodedEnqueue {
            options: EnqueueOptions {
                workflow_id: Some("encoded-refused"),
                ..EnqueueOptions::new("")
            },
            ..enqueue.clone()
        };
        assert!(matches!(
            insert_encoded(db_conn, &refused).await,
            Err(Error::InvalidArgument { .. })
        ));
        client.close().await;
    }
}
