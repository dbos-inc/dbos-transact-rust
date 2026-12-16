//! Workflow identity, type erasure, and the typed handle registration hands back; also where the
//! alert handler is kept, since it is frozen at launch with the workflows.
//!
//! Registration turns a typed `async fn` into a JSON-in/JSON-out closure the executor can call
//! without knowing its types, which is what recovery and queue dequeue need — both start a
//! workflow from a database row, where the argument is a string and the function is a name.

use std::collections::HashMap;
use std::collections::hash_map::Entry;
use std::future::Future;
use std::marker::PhantomData;
use std::pin::Pin;
use std::sync::{Arc, RwLock};

use serde::Serialize;
use serde::de::DeserializeOwned;

use crate::alert::AlertHandler;
use crate::checkpoint::refuse_nul_workflow_name;
use crate::error::{DurableError, EncodedError, EngineOnly, Failure};
use crate::instance::ExecutorSlot;
use crate::serialization::{PayloadEncoding, SerializationFormat, decode_input, encode};
pub(crate) use crate::sysdb::types::QualifiedWorkflowName;
use crate::{DBOS, Error, Executor, Result};

/// A boxed future, spelled here rather than pulled from `futures` for one type alias.
pub(crate) type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// A registered workflow with its types erased: encoded argument in, encoded outcome out.
///
/// That *is* an FFI shape, and deliberately so — a host language marshals strings and never
/// a Rust type. No context parameter appears in it, because the context is ambient. The error is
/// erased along with the value, which is what lets a caller keep a typed error while recovery,
/// holding only a row, keeps none.
///
/// The [`PayloadEncoding`] is the row's: how the input was encoded, and so how the outcome is
/// encoded back. It comes from the row rather than from the registration, so a workflow another
/// language enqueued portably runs portably here whatever this registration would have chosen.
pub(crate) type ErasedWorkflow = Arc<
    dyn Fn(
            Option<String>,
            PayloadEncoding,
        ) -> BoxFuture<'static, std::result::Result<Option<String>, Failure>>
        + Send
        + Sync,
>;

/// A registration as the registry keeps it: the erased body, and what it was registered with.
#[derive(Clone)]
pub(crate) struct RegisteredWorkflow {
    /// The body, with its types erased.
    pub(crate) body: ErasedWorkflow,
    /// How a start of this workflow encodes when the start does not choose, as
    /// [`WorkflowOptions::serialization`] said. Kept here for the starts that hold no
    /// [`WorkflowRef`] — a schedule's runs — so they encode as one that did would.
    pub(crate) serialization: SerializationFormat,
    /// As [`WorkflowOptions::auto_upgrade`] said.
    pub(crate) auto_upgrade: Option<bool>,
    /// As [`WorkflowOptions::max_recovery_attempts`] said.
    pub(crate) max_recovery_attempts: Option<u32>,
}

/// How many times a workflow is recovered unless its registration says otherwise.
const DEFAULT_MAX_RECOVERY_ATTEMPTS: u32 = 100;

/// How a workflow is registered, beyond its name and its body.
///
/// Built by functional update from [`Default`], as [`Config`](crate::Config) is:
///
/// ```no_run
/// # use dbos::{SerializationFormat, WorkflowOptions};
/// let options = WorkflowOptions {
///     serialization: SerializationFormat::Portable,
///     ..Default::default()
/// };
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WorkflowOptions {
    /// How a start of this workflow encodes its input, output and error, unless the start
    /// chooses otherwise.
    ///
    /// [`SerializationFormat::Portable`] for a workflow other languages start or await;
    /// [`SerializationFormat::Default`] takes the configured [`Serializer`](crate::Serializer), and
    /// [`SerializationFormat::Native`] is `rust_serde` whatever is configured. Whatever this says,
    /// a start another language enqueued portably runs portably: the row's tag decides how its
    /// input is read.
    pub serialization: SerializationFormat,

    /// Whether this registration is auto-upgraded: `Some(true)` enrolls it, `Some(false)` keeps
    /// it out, and `None` follows [`Config::auto_upgrade`](crate::Config::auto_upgrade).
    pub auto_upgrade: Option<bool>,

    /// How many times an interrupted workflow is recovered before it is given up on. 100 by
    /// default; `None` is no limit.
    ///
    /// `Some(10)` allows the first run and 10 recoveries. `Some(0)` never recovers the workflow:
    /// its first recovery gives up on it.
    ///
    /// A workflow that keeps being interrupted may be what is crashing its executors. The recovery
    /// past this limit doesn't run it, and leaves it
    /// [`MaxRecoveryAttemptsExceeded`](crate::WorkflowState::MaxRecoveryAttemptsExceeded) instead.
    /// [`DBOS::resume`](crate::DBOS::resume) starts it again.
    ///
    /// **Every interruption counts, not only a crash.** A shutdown or restart that stops the
    /// workflow before it finishes uses up a recovery, and so does moving it to a new version by
    /// [auto upgrade](Self::auto_upgrade). Leave room for the restarts a long workflow is expected
    /// to live through. An executor that picks the workflow up without running it, because it
    /// doesn't have the workflow registered, uses one up too.
    ///
    /// **This isn't a cap on how often the body runs.** The count starts again when the workflow is
    /// resumed or rewound, and each time it wakes from a suspend, which runs the body again from
    /// its checkpoints even under `Some(0)`.
    ///
    /// The limit is the one registered by the executor that picks the workflow up, so a changed
    /// limit applies to workflows already started, once an executor that has it picks them up.
    pub max_recovery_attempts: Option<u32>,
}

impl Default for WorkflowOptions {
    fn default() -> Self {
        Self {
            serialization: SerializationFormat::default(),
            auto_upgrade: None,
            max_recovery_attempts: Some(DEFAULT_MAX_RECOVERY_ATTEMPTS),
        }
    }
}

/// Every workflow this instance knows about, and its alert handler.
///
/// Held by the instance, not the executor: registration happens before launch, and `launch` takes
/// a [`snapshot`](Self::snapshot) the executor keeps for its lifetime. Recovery reading a registry
/// that could still change underneath it is the thing the snapshot rules out.
#[derive(Default)]
pub(crate) struct Registry {
    state: RwLock<State>,
}

/// The map and whether it may still change, under one lock.
///
/// **One lock, deliberately.** "Are we launched?" and "what is registered?" have to be answered by
/// the same critical section or the answer to the first can go stale before the second is used: a
/// registration that read "not launched" and then inserted after [`snapshot`](Registry::snapshot)
/// had already run would be accepted, handed back a [`WorkflowRef`], and left out of the map the
/// executor actually runs — which surfaces much later as a workflow that starts, fails to resolve,
/// and sits `PENDING` until it parks. Reading the executor slot in [`DBOS`] cannot close that
/// window, because the slot is not what registration races.
#[derive(Default)]
struct State {
    workflows: HashMap<QualifiedWorkflowName, RegisteredWorkflow>,
    /// The application's alert handler, frozen with the workflows: launch hands it to the
    /// enterprise crate.
    alert_handler: Option<AlertHandler>,
    /// Set when a snapshot is taken, cleared when the executor it was taken for goes away.
    frozen: bool,
}

/// [`Error::InvalidArgument`] for a name nothing can be registered as: one that is empty, holds a
/// NUL, or has a config but no class, since a configured instance belongs to a class. The first
/// and last can be read from a row, which is why [`QualifiedWorkflowName`] holds them at all.
fn refuse_unregistrable(name: &QualifiedWorkflowName) -> Result<()> {
    refuse_nul_workflow_name("register a workflow", name)?;
    let detail = if name.name().is_empty() {
        "a workflow needs a name"
    } else if name.config_name().is_some() && name.class_name().is_none() {
        "a configured instance needs a class"
    } else {
        return Ok(());
    };
    Err(Error::InvalidArgument {
        operation: "register a workflow".into(),
        detail: format!("{detail}, got `{name}`"),
    })
}

/// A registry frozen at launch.
pub(crate) type RegistrySnapshot = Arc<HashMap<QualifiedWorkflowName, RegisteredWorkflow>>;

impl Registry {
    /// Registers `workflow` under `name`, refusing a second registration of the same identity.
    ///
    /// Uniqueness is on the whole triple: a name that resolves to two functions is a workflow that
    /// recovers as the wrong one.
    ///
    /// Refuses outright once frozen. The operation is named here rather than passed in because
    /// registration is the only thing that inserts.
    fn insert(&self, name: QualifiedWorkflowName, workflow: RegisteredWorkflow) -> Result<()> {
        let mut state = self.write();
        if state.frozen {
            return Err(Error::AlreadyLaunched {
                operation: "register_workflow".into(),
            });
        }
        match state.workflows.entry(name) {
            Entry::Occupied(taken) => Err(Error::AlreadyRegistered {
                workflow: taken.key().clone(),
            }),
            Entry::Vacant(slot) => {
                slot.insert(workflow);
                Ok(())
            }
        }
    }

    /// Sets the alert handler, refusing a second one and refusing outright once frozen.
    pub(crate) fn set_alert_handler(&self, handler: AlertHandler) -> Result<()> {
        let mut state = self.write();
        if state.frozen {
            return Err(Error::AlreadyLaunched {
                operation: "set_alert_handler".into(),
            });
        }
        if state.alert_handler.is_some() {
            return Err(Error::Config(
                "an alert handler is already set, and an instance has only one".to_owned(),
            ));
        }
        state.alert_handler = Some(handler);
        Ok(())
    }

    /// The alert handler, if one is set. Read after [`snapshot`](Self::snapshot), it is the one
    /// the executor launched with: a frozen registry refuses a new one.
    pub(crate) fn alert_handler(&self) -> Option<AlertHandler> {
        self.state
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .alert_handler
            .clone()
    }

    /// Freezes the registry and hands back what it holds, for an executor to keep.
    ///
    /// Taking the copy and closing the door are one act, which is the whole point of the shared
    /// lock: between them there is no moment for a registration to slip through.
    pub(crate) fn snapshot(&self) -> RegistrySnapshot {
        let mut state = self.write();
        state.frozen = true;
        Arc::new(state.workflows.clone())
    }

    /// Reopens the registry, for an instance with no executor holding a snapshot.
    ///
    /// Called when a launch fails and when one is shut down — both under the lifecycle lock, so
    /// this cannot race the [`snapshot`](Self::snapshot) it undoes. Without the first of those a
    /// failed launch would leave the instance permanently unregistrable, which is a worse failure
    /// than the one that caused it.
    pub(crate) fn thaw(&self) {
        self.write().frozen = false;
    }

    /// A poisoned lock here cannot mean torn state: every section under it is infallible, so a
    /// panic elsewhere leaves the map and the flag whole.
    fn write(&self) -> std::sync::RwLockWriteGuard<'_, State> {
        self.state
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

/// A registered workflow, with its argument and result types kept.
///
/// This is what registration returns and what a call site holds. The registry stores only the
/// erased form; the types live here, so a caller gets them checked once at registration rather
/// than at every invocation by string.
///
/// A reference starts workflows while its instance is launched, whether or not a [`DBOS`] handle
/// is still held beside it, and answers [`Error::NotLaunched`] before launch and after
/// [`shutdown`](DBOS::shutdown). It does not keep the instance itself alive, which is what makes
/// capturing one in a registered workflow — to start a child — safe.
pub struct WorkflowRef<P, R, E = EngineOnly> {
    /// The instance's executor slot rather than the instance, so a reference captured in a
    /// registered closure — the way a workflow body starts a child — does not keep the instance
    /// alive. See [`ExecutorSlot`].
    executor: Arc<ExecutorSlot>,
    name: Arc<QualifiedWorkflowName>,
    /// How a start writes this workflow unless it chooses otherwise.
    serialization: SerializationFormat,
    /// `E` is the *application's* error type, the one inside [`Error::Application`], so a workflow
    /// that only fails in DBOS's own terms leaves it at [`EngineOnly`].
    ///
    /// `fn(P) -> (R, E)` rather than a tuple: it makes this `Send`, `Sync` and `Unpin` whatever the
    /// parameters are, since the reference does not hold any of them — it only names them.
    types: PhantomData<fn(P) -> (R, E)>,
}

impl<P, R, E> WorkflowRef<P, R, E> {
    /// The name this workflow was registered under, with its class and config.
    pub fn qualified_name(&self) -> &QualifiedWorkflowName {
        &self.name
    }

    /// The workflow's bare name, without its class or config.
    pub fn name(&self) -> &str {
        self.name.name()
    }

    /// The executor that serves a start of this workflow, or [`Error::NotLaunched`] naming
    /// `operation`.
    pub(crate) fn executor(&self, operation: &'static str) -> Result<Arc<Executor>> {
        self.executor.get(operation)
    }

    /// How a start writes this workflow when it does not choose.
    pub(crate) fn serialization(&self) -> SerializationFormat {
        self.serialization
    }
}

/// Hand-written: the derive would demand `P: Clone, R: Clone`, which a reference that holds
/// neither has no business requiring.
impl<P, R, E> Clone for WorkflowRef<P, R, E> {
    fn clone(&self) -> Self {
        Self {
            executor: Arc::clone(&self.executor),
            name: Arc::clone(&self.name),
            serialization: self.serialization,
            types: PhantomData,
        }
    }
}

impl<P, R, E> std::fmt::Debug for WorkflowRef<P, R, E> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WorkflowRef")
            .field("name", &self.name.to_string())
            .finish_non_exhaustive()
    }
}

impl DBOS {
    /// Registers a workflow under `name`, returning a typed handle to it.
    ///
    /// The name is the workflow's identity: a bare name for a free function, a
    /// [`QualifiedWorkflowName::method`] for a class-bound one, or a
    /// [`QualifiedWorkflowName::instance`] for a configured instance. Its name, class and config
    /// are what a [`Client`](crate::Client) enqueues by and what dequeue resolves a row against.
    ///
    /// Only before [`launch`](DBOS::launch): the executor holds a snapshot of the registry, so a
    /// registration afterwards would be invisible to recovery and to dequeue — which is worse than
    /// an error, because the workflow would appear to work until the process restarted.
    ///
    /// A workflow takes exactly one argument and never a context. One that needs nothing takes
    /// `_: ()`; one that needs several takes a struct or a tuple.
    ///
    /// **Do not capture the [`DBOS`] instance in `workflow`.** The registry lives on the instance,
    /// so the closure is stored inside the very `Arc` a captured handle points at — a cycle, and
    /// the instance, its executor and its connection pool are then never freed. Nothing a workflow
    /// body needs requires one: [`step`](crate::step()), [`set_event`](crate::set_event),
    /// [`get_event`](crate::get_event), [`send`](crate::send()) and managing another workflow —
    /// [`cancel_workflow`](crate::cancel_workflow), [`fork_workflow`](crate::fork_workflow) and the
    /// rest of the management surface's free forms — all read the ambient context.
    ///
    /// **Capturing a [`WorkflowRef`] is fine**, and is how a workflow body starts a child:
    ///
    /// ```no_run
    /// # use dbos::DBOS;
    /// # fn example(dbos: &DBOS) -> dbos::Result<()> {
    /// let task = dbos.register_workflow("task", |n: u32| async move { Ok::<_, dbos::Error>(n * 2) })?;
    /// let parent = dbos.register_workflow("parent", move |n: u32| {
    ///     let task = task.clone();
    ///     async move { task.run(n).await }
    /// })?;
    /// # Ok(()) }
    /// ```
    ///
    /// A reference holds the instance's executor rather than the instance, so it keeps nothing
    /// alive past [`shutdown`](DBOS::shutdown).
    pub fn register_workflow<P, R, E, F, Fut>(
        &self,
        name: impl Into<QualifiedWorkflowName>,
        workflow: F,
    ) -> Result<WorkflowRef<P, R, E>>
    where
        F: Fn(P) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<R, E>> + Send + 'static,
        P: Serialize + DeserializeOwned + Send + 'static,
        R: Serialize + DeserializeOwned + Send + 'static,
        E: DurableError,
    {
        self.register_workflow_with(name, WorkflowOptions::default(), workflow)
    }

    /// [`register_workflow`](DBOS::register_workflow), with [`WorkflowOptions`].
    ///
    /// For a workflow other languages start or await, register it
    /// [portable](crate::SerializationFormat::Portable):
    ///
    /// ```no_run
    /// # use dbos::{DBOS, SerializationFormat, WorkflowOptions};
    /// # fn example(dbos: &DBOS) -> dbos::Result<()> {
    /// let greet = dbos.register_workflow_with(
    ///     "greet",
    ///     WorkflowOptions { serialization: SerializationFormat::Portable, ..Default::default() },
    ///     |name: String| async move { Ok::<_, dbos::Error>(format!("hello, {name}")) },
    /// )?;
    /// # Ok(()) }
    /// ```
    pub fn register_workflow_with<P, R, E, F, Fut>(
        &self,
        name: impl Into<QualifiedWorkflowName>,
        options: WorkflowOptions,
        workflow: F,
    ) -> Result<WorkflowRef<P, R, E>>
    where
        F: Fn(P) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<R, E>> + Send + 'static,
        P: Serialize + DeserializeOwned + Send + 'static,
        R: Serialize + DeserializeOwned + Send + 'static,
        E: DurableError,
    {
        let name = name.into();
        refuse_unregistrable(&name)?;
        let workflow = Arc::new(workflow);
        let erased: ErasedWorkflow =
            Arc::new(move |input: Option<String>, encoding: PayloadEncoding| {
                let workflow = Arc::clone(&workflow);
                Box::pin(async move {
                    // An input that does not decode into the parameter type is the workflow's
                    // failure, recorded before the body runs. No later attempt could decode it
                    // differently, so leaving the row for recovery would only hold its queue slot
                    // until recovery dead-lettered it.
                    let input = match decode_input::<P, EngineOnly>(input.as_deref(), &encoding) {
                        Ok(input) => input,
                        Err(undecodable) => {
                            tracing::warn!(
                                error = %undecodable,
                                "the workflow's input could not be decoded; it is recorded as the \
                                 workflow's error"
                            );
                            return Err(Failure::Recorded(EncodedError::of(
                                &undecodable,
                                encoding,
                            )));
                        }
                    };
                    match workflow(input).await {
                        // A plain value, in any encoding: only an input and an error have an
                        // envelope.
                        //
                        // A value the encoding refuses is the workflow's failure, not the
                        // engine's: the body ran to its end, side effects and all, so running it
                        // again is not a retry of anything that went wrong in the engine. The
                        // refusal is recorded as the workflow's error, and the row ends rather
                        // than staying for recovery to re-run.
                        Ok(output) => match encode::<R, E>(&output, &encoding, "result") {
                            Ok(encoded) => Ok(Some(encoded)),
                            Err(refused) => {
                                // A type the encoding cannot write is a bug in the workflow, and
                                // the recorded error may be read long after, by someone else.
                                tracing::warn!(
                                    error = %refused,
                                    "the workflow's result could not be encoded; it is recorded \
                                     as the workflow's error"
                                );
                                Err(Failure::Recorded(EncodedError::of(&refused, encoding)))
                            }
                        },
                        // Natively or in a custom serializer the whole `Error<E>` is what gets
                        // recorded, application variant and all, so the column is
                        // self-describing: a reader knows the envelope without having to guess
                        // whether the payload is one of ours or one of the workflow's. Portably it
                        // is the envelope every SDK reads. An error the encoding refuses is
                        // recorded as a refusal it can encode, for the same reason as a result.
                        Err(error) => Err(match error.control() {
                            Some(control) => Failure::Control(control),
                            None => Failure::Recorded(EncodedError::of(&error, encoding)),
                        }),
                    }
                })
            });

        self.registry().insert(
            name.clone(),
            RegisteredWorkflow {
                body: erased,
                serialization: options.serialization,
                auto_upgrade: options.auto_upgrade,
                max_recovery_attempts: options.max_recovery_attempts,
            },
        )?;
        tracing::debug!(workflow = %name, "registered a workflow");
        Ok(WorkflowRef {
            executor: self.executor_slot(),
            name: Arc::new(name),
            serialization: options.serialization,
            types: PhantomData,
        })
    }
}

#[cfg(test)]
mod tests {
    use std::borrow::Cow;

    use super::*;
    use crate::Config;
    use crate::sysdb::types::WorkflowStatus;

    fn dbos() -> DBOS {
        DBOS::new(Config::new("registry-test", "postgres://unused"))
    }

    async fn takes_nothing(_: ()) -> Result<String> {
        Ok("nothing".to_owned())
    }

    async fn takes_one(n: u32) -> Result<u32> {
        Ok(n * 2)
    }

    #[test]
    fn registration_infers_the_argument_and_result_types() {
        let dbos = dbos();
        let nothing = dbos
            .register_workflow("takes_nothing", takes_nothing)
            .unwrap();
        let one = dbos.register_workflow("takes_one", takes_one).unwrap();
        assert_eq!(nothing.name(), "takes_nothing");
        assert_eq!(one.name(), "takes_one");
        // Closures too.
        dbos.register_workflow(
            "closure",
            |s: String| async move { Ok::<_, Error>(s.len()) },
        )
        .unwrap();
    }

    #[tokio::test]
    async fn an_erased_workflow_round_trips_through_json() {
        let dbos = dbos();
        dbos.register_workflow("double", takes_one).unwrap();

        let snapshot = dbos.registry().snapshot();
        let erased = &snapshot
            .get(&QualifiedWorkflowName::new("double"))
            .expect("registered")
            .body;
        assert_eq!(
            erased(Some("21".to_owned()), PayloadEncoding::Native)
                .await
                .unwrap(),
            Some("42".to_owned())
        );
    }

    #[tokio::test]
    async fn a_zero_argument_workflow_is_called_with_no_input_at_all() {
        let dbos = dbos();
        dbos.register_workflow("nothing", takes_nothing).unwrap();

        let snapshot = dbos.registry().snapshot();
        let erased = &snapshot
            .get(&QualifiedWorkflowName::new("nothing"))
            .expect("registered")
            .body;
        // The row for a zero-argument workflow has a NULL input; it must not need a `"null"`.
        assert_eq!(
            erased(None, PayloadEncoding::Native).await.unwrap(),
            Some("\"nothing\"".to_owned())
        );
    }

    /// An argument that does not decode is the workflow's own failure, recorded as the decode
    /// error, not a control signal that would leave the row for recovery to dead-letter.
    #[tokio::test]
    async fn a_malformed_argument_is_recorded_as_the_workflows_error() {
        let dbos = dbos();
        dbos.register_workflow("double", takes_one).unwrap();

        let snapshot = dbos.registry().snapshot();
        let erased = &snapshot
            .get(&QualifiedWorkflowName::new("double"))
            .expect("registered")
            .body;
        let err = erased(Some("\"not a number\"".to_owned()), PayloadEncoding::Native)
            .await
            .unwrap_err();
        let Failure::Recorded(recorded) = err else {
            panic!("expected the decode error to be recorded, got {err:?}");
        };
        let decoded = recorded.decode::<EngineOnly>("wf");
        assert!(
            matches!(&decoded, Error::Deserialization { what, .. } if what == "argument"),
            "{decoded:?}"
        );
    }

    /// A result the encoding refuses is the workflow's own failure, recorded as the refusal, not a
    /// control signal that would leave the row for recovery to run again.
    #[tokio::test]
    async fn a_result_the_encoding_refuses_is_recorded_as_the_workflows_error() {
        let dbos = dbos();
        dbos.register_workflow("not_a_number", |()| async { Ok::<_, Error>(f64::NAN) })
            .unwrap();

        let snapshot = dbos.registry().snapshot();
        let erased = &snapshot
            .get(&QualifiedWorkflowName::new("not_a_number"))
            .expect("registered")
            .body;
        let err = erased(None, PayloadEncoding::Portable).await.unwrap_err();
        let Failure::Recorded(recorded) = err else {
            panic!("expected a recorded failure, got {err:?}")
        };
        let read = recorded.decode::<EngineOnly>("wf-1");
        assert!(
            matches!(&read, Error::Serialization { what, .. } if what == "result"),
            "{read:?}"
        );
    }

    /// The window the shared lock closes: once a snapshot exists, nothing may be added to the map
    /// it was taken from, because the executor holding it would never see the addition.
    #[test]
    fn a_snapshot_closes_the_registry_and_releasing_it_reopens() {
        let dbos = dbos();
        dbos.register_workflow("before", takes_nothing).unwrap();

        let snapshot = dbos.registry().snapshot();
        assert_eq!(snapshot.len(), 1);

        let err = dbos.register_workflow("after", takes_nothing).unwrap_err();
        assert!(
            matches!(
                err,
                Error::AlreadyLaunched {
                    operation: Cow::Borrowed("register_workflow")
                }
            ),
            "{err}"
        );
        assert_eq!(
            dbos.registry().snapshot().len(),
            1,
            "the refused registration is not in the map either"
        );

        dbos.registry().thaw();
        dbos.register_workflow("after", takes_nothing)
            .expect("releasing the snapshot reopens registration");
        assert_eq!(dbos.registry().snapshot().len(), 2);
    }

    /// An empty name, or a config with no class, names nothing a workflow could be registered as.
    #[test]
    fn a_key_naming_nothing_is_refused() {
        let dbos = dbos();
        for (key, part) in [
            (QualifiedWorkflowName::new(""), "needs a name"),
            (
                QualifiedWorkflowName::instance("unclassed", "", "eu"),
                "needs a class",
            ),
        ] {
            match dbos.register_workflow(key, takes_one) {
                Err(Error::InvalidArgument { detail, .. }) => {
                    assert!(detail.contains(part), "{detail}");
                }
                Err(other) => panic!("expected InvalidArgument, got {other}"),
                Ok(_) => panic!("registered a key naming nothing"),
            }
        }
        assert!(dbos.registry().snapshot().is_empty());
    }

    #[test]
    fn one_identity_registers_once() {
        let dbos = dbos();
        let key = QualifiedWorkflowName::instance("same", "Checkout", "eu");
        dbos.register_workflow(&key, takes_nothing).unwrap();
        let err = dbos.register_workflow(&key, takes_nothing).unwrap_err();
        match err {
            Error::AlreadyRegistered { workflow: taken } => assert_eq!(taken, key),
            other => panic!("expected AlreadyRegistered, got {other}"),
        }
    }

    #[test]
    fn a_name_and_an_instance_of_it_are_different_identities() {
        let dbos = dbos();
        dbos.register_workflow("shared", takes_nothing).unwrap();
        dbos.register_workflow(
            QualifiedWorkflowName::instance("shared", "Checkout", "eu"),
            takes_nothing,
        )
        .unwrap();
        assert_eq!(dbos.registry().snapshot().len(), 2);
    }

    #[test]
    fn a_row_written_with_empty_strings_resolves_to_the_same_key_as_one_written_with_nulls() {
        // SDKs sharing the database spell absence either as `""` or as NULL, and both must find
        // this registration.
        let free = QualifiedWorkflowName::new("checkout");
        assert_eq!(
            QualifiedWorkflowName::from_row("checkout", None, None),
            free
        );
        assert_eq!(
            QualifiedWorkflowName::from_row("checkout", Some(""), Some("")),
            free
        );
    }

    #[test]
    fn a_name_converts_to_a_free_functions_key() {
        let free = QualifiedWorkflowName::new("checkout");
        let name = "checkout".to_owned();
        assert_eq!(QualifiedWorkflowName::from("checkout"), free);
        assert_eq!(QualifiedWorkflowName::from(&name), free);
        assert_eq!(QualifiedWorkflowName::from(name), free);

        let instance = QualifiedWorkflowName::instance("checkout", "Checkout", "eu");
        assert_eq!(QualifiedWorkflowName::from(&instance), instance);
    }

    #[test]
    fn a_record_yields_its_key_and_a_nameless_record_none() {
        let record = |row: serde_json::Value| -> WorkflowStatus {
            let mut fields = serde_json::json!({ "workflow_id": "w", "status": "PENDING" });
            fields
                .as_object_mut()
                .unwrap()
                .extend(row.as_object().unwrap().clone());
            serde_json::from_value(fields).unwrap()
        };
        let instance = record(serde_json::json!({
            "name": "checkout", "class_name": "Checkout", "config_name": "eu",
        }));
        assert_eq!(
            instance.qualified_name(),
            Some(QualifiedWorkflowName::instance(
                "checkout", "Checkout", "eu"
            ))
        );
        let blank = record(serde_json::json!({
            "name": "checkout", "class_name": "", "config_name": "",
        }));
        assert_eq!(
            blank.qualified_name(),
            Some(QualifiedWorkflowName::new("checkout"))
        );
        assert_eq!(record(serde_json::json!({})).qualified_name(), None);
        assert_eq!(
            record(serde_json::json!({ "name": "" })).qualified_name(),
            None
        );
    }

    #[test]
    fn a_key_displays_as_its_slash_separated_triple() {
        assert_eq!(
            QualifiedWorkflowName::new("checkout").to_string(),
            "checkout"
        );
        assert_eq!(
            QualifiedWorkflowName::instance("checkout", "Checkout", "eu").to_string(),
            "checkout/Checkout/eu"
        );
    }
}
