//! The PostgreSQL implementation of [`SystemDatabase`], which also serves CockroachDB.
//!
//! The pool lives here and is never exposed: the whole point of the trait is that callers
//! cannot depend on which driver is underneath.
//!
//! # Logging
//!
//! Events go through `tracing` with structured fields rather than interpolated messages, and the
//! crate installs no subscriber — a host chooses what to do with them.
//!
//! What gets logged:
//!
//! - **`debug!` on a replay-or-run decision**, for any operation gated by a recorded step —
//!   `set_event`, `get_event`, `recv`, `sleep`, `send_bulk`, and `write_stream` among them. It is
//!   the single most useful line when a workflow behaves oddly on recovery, because it says which
//!   side of the replay the caller is on.
//! - **`debug!` with a count** on anything that sweeps or acts in bulk, dequeue included. A caller
//!   that asked for five and moved three wants to know without a second query.
//! - **`debug!` on a non-error outcome that changes what the caller should do**: a workflow
//!   recorded but not claimed, an outcome another run already wrote.
//! - **`warn!` before returning a conflict** — a step that was already recorded, say — because
//!   the error alone does not say which execution lost.
//!
//! Two things deliberately absent. **No `error!`** — errors are returned, and logging them before
//! returning double-reports every failure the caller then handles. And **no per-method entry
//! logging**; a span belongs to the caller, not to every statement.
//!
//! # Application scoping
//!
//! Statements that search or sweep are scoped to the rows this handle may act on, by one clause:
//!
//! ```sql
//! ($3::text IS NULL OR application_name = $3 OR application_name IS NULL)
//! ```
//!
//! bound to `self.application_name`. Three parts, each load-bearing:
//!
//! - **`$n IS NULL`** — a handle with no application of its own is not scoped to anything, so it
//!   matches every row. The cast is what lets the driver infer the parameter's type when the
//!   value is `None`.
//! - **`application_name = $n`** — this application's own rows.
//! - **`application_name IS NULL`** — unclaimed rows, which belong to every application. They come
//!   from writers that had no name: an older SDK, or a client acting for nobody in particular.
//!
//! Written as one clause with the name bound rather than as conditional SQL text, so a statement
//! is the same string whether or not the handle has an application — the parameter numbering
//! cannot drift out of step with the binds, and the backend sees one prepared statement instead
//! of two. `application_scope_sql` builds it from the parameter's number, so the numbering is
//! visible beside the binds it has to match.
//!
//! A listing that takes an [`AppScope`] is scoped by `push_app_scope` instead, which leaves the
//! condition out when the scope asks for none.
//!
//! **The latest-version lookup is another exception.** `latest_version_sql` sends one statement
//! for a handle with an application and another for one without, and runs the own and unclaimed
//! parts as separate probes, so each reads one index entry rather than walking the version history
//! past a peer's newer versions.
//!
//! **Only searches and sweeps carry it.** Anything addressed by workflow id — cancel, resume,
//! delete, fork, the messaging verbs — does not: an id is a global address, so asking for one by
//! id is an identity read, and answering "no such workflow" for one that plainly exists would be
//! a lie. See [`AppScope`] for how a caller overrides the default.

// The two halves of the wakeup path, both of which are this backend's rather than the trait's:
// `LISTEN`/`NOTIFY` is PostgreSQL's, and CockroachDB has neither it nor `pg_notify`. The registry
// they feed is in `sysdb::notify`, where it is backend-neutral.
mod listener;
mod notifier;

use std::collections::{BTreeMap, HashMap, HashSet};

use async_trait::async_trait;
use sqlx::postgres::{PgDatabaseError, PgPoolOptions, PgSeverity};
use sqlx::{AssertSqlSafe, PgPool, Row};

use self::listener::Listener;
use self::notifier::Notifier;
use super::lock_keys::{
    advisory_lock_key, partition_claim_lock_id, partition_claim_queue_id, queue_claim_lock_key,
};
use super::migrations::{self, quote_identifier};
use super::notify::{
    EVENTS_CHANNEL, Registry, STREAMS_CHANNEL, event_key, message_key, stream_key,
};
use super::retry::{BackoffSettings, RetryPlan, with_retry};
use super::{PARTITIONED_DEQUEUE_BATCH_SIZE, PARTITIONED_DEQUEUE_SWEEP_CAP};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, LazyLock, OnceLock};
use std::time::Duration;

use super::types::step_names;
use super::types::{
    AppScope, ApplicationRowCounts, AttributeUpdate, AwaitedOutcome, AwaitedStream, Change,
    DatabaseTime, Debounce, DebounceHolder, DebounceRequest, DequeueStop, Dequeued, EncodedValue,
    ErrorRecord, EventRecord, Fork, ForkOptions, ForkPoint, GetEventCaller, IdleTransactionTimeout,
    InitWorkflowCaller, InitWorkflowParent, Message, NewQueue, NewSchedule, NewWorkflow,
    NotificationRecord, OnExistingQueue, Outcome, PollingConcurrency, QueueRecord, QueueUpdate,
    RateLimit, RenameBatching, RenameFrom, Rewind, RewindOptions, ScheduleFilter, ScheduleRecord,
    ScheduleStatus, ScheduleUpdate, StepCaller, StepCodec, StepRecord, StepTiming, StreamRead,
    StreamRecord, Timestamp, UpdatedQueue, UpsertedQueue, VersionInfo, WakeTime, WorkflowDelay,
    WorkflowFilter, WorkflowIdReusePolicy, WorkflowOwner, WorkflowState, WorkflowStatus, WrittenBy,
    decode_step_value, duration_from_ms, duration_from_secs, duration_to_ms, encode_step_error,
    encode_step_value, is_valid_application_name, refuse_nul, refuse_nuls,
};
use super::{
    BackendError, BackendErrorKind, DEFAULT_SCHEMA, Error, INTERNAL_QUEUE, NULL_TOPIC,
    OutcomeWrite, PORTABLE_JSON, STREAM_CLOSED, SystemDatabase, WorkflowInitResult,
    is_stream_closed,
};

impl From<sqlx::Error> for Error {
    fn from(e: sqlx::Error) -> Self {
        let sqlstate = e
            .as_database_error()
            .and_then(|d| d.code())
            .map(|c| c.into_owned());
        Error::Backend(BackendError {
            kind: classify(&e, sqlstate.as_deref()),
            message: e.to_string(),
            sqlstate,
        })
    }
}

/// Whether a failure is a primary-key or unique-index collision.
///
/// `23505 unique_violation`. For streams this means another writer claimed the offset this one
/// computed, which is contention rather than an error.
fn is_unique_violation(error: &sqlx::Error) -> bool {
    error
        .as_database_error()
        .and_then(|e| e.code())
        .is_some_and(|code| code == "23505")
}

/// Whether a failure is the destination foreign key rejecting an address that does not exist.
///
/// `23503 foreign_key_violation`. Checked by code rather than message text, which varies by
/// server version and locale.
fn is_foreign_key_violation(error: &sqlx::Error) -> bool {
    error
        .as_database_error()
        .and_then(|e| e.code())
        .is_some_and(|code| code == "23503")
}

/// Treats an empty string as an absent value, writing it as `NULL` and reading it as `None`.
///
/// Only for the columns where a shared database holds `''` for an absent value; everywhere else
/// an empty string is a caller error and [`NewWorkflow::validate`] rejects it.
fn empty_to_none<S: AsRef<str>>(value: Option<S>) -> Option<S> {
    value.filter(|v| !v.as_ref().is_empty())
}

/// Whether a driver failure is worth asking again about.
///
/// | SQLSTATE | Meaning | Kind |
/// |---|---|---|
/// | `08…` | connection exception | connection |
/// | `57…` | operator intervention — shutdown, cannot connect now | connection |
/// | `53…` | insufficient resources — out of memory, too many connections | connection |
/// | `40001`, `40P01` | serialization failure, deadlock detected | conflict |
/// | `55P03` | lock not available — a `NOWAIT` lock, or a wait past `lock_timeout` | conflict |
/// | `25P03` | the session sat idle in a transaction too long, and was ended | connection |
/// | `08P01` at `ERROR` | protocol violation — a malformed request | permanent |
/// | `57014` | statement cancelled — but see CockroachDB's drain below | permanent |
/// | `57P04` | database dropped | permanent |
/// | anything else | the request reached the database and was rejected | permanent |
///
/// `53` is grouped with connections: `53300 too_many_connections` is a failure to obtain a
/// connection.
///
/// **Class `40` by exact code, every other class by prefix.** A prefix covers codes nobody has seen
/// yet, which is right for a class whose every member means the same thing. Class `40` is not
/// one: only `40001` and `40P01` say the database rolled the transaction back so a peer could
/// commit, which is what makes a replay safe. `40002`, an integrity constraint violated at commit,
/// is a rejection like any other; `40003`, statement completion unknown, is how CockroachDB reports
/// an ambiguous result, where the transaction may have committed and a replay could apply it
/// twice. Both are permanent, so they reach the caller.
///
/// **`55P03` is a conflict too, by exact code.** Another transaction holds the lock and will let
/// go of it, and the statement that waited aborted its own transaction, so a replay starts clean.
/// Refused, it would be recorded as a durable call's answer, and every replay would return a lock
/// wait that ended long ago. The rest of class `55` says an object is not in a state the request
/// needs, which is no contention, and stays permanent. A caller that expects to lose a lock to a
/// peer, such as a queue claim's `NOWAIT`, turns conflict replay off and sees it at once.
///
/// **Two codes are carved out of the connection classes**, because asking again cannot help.
/// `57014` is a statement cancelled while the connection stayed healthy, by `statement_timeout`
/// or by someone cancelling the backend; a timeout fires again on every attempt, and a deliberate
/// cancel is meant to stop the work, not delay it. `57P04` names a database that was dropped,
/// which no wait brings back: a standby reports it when the primary drops the database.
///
/// **CockroachDB's bare `query execution canceled` is the exception to `57014`.** A node that
/// drains, as every rolling restart does, cuts off in-flight statements with it (or with `57P01`,
/// depending on timing) and then closes the session; reconnecting reaches a live node. Its
/// statement timeout says `query execution canceled due to statement timeout`, and Postgres's
/// cancellations all start `canceling statement`, so the bare message is read as a connection
/// failure and everything else under `57014` is not. The cost: a deliberate `CANCEL QUERY` on
/// CockroachDB carries the same message and is retried.
///
/// **`08P01` is split by severity**, because two different failures share it. Postgres raises it
/// at `ERROR` for a malformed request — a bind that supplies the wrong number of parameters, say
/// — and leaves the session usable; the same request is malformed on every attempt, so it is
/// permanent. PgBouncer uses it as the code for the errors it raises itself, and sends the ones
/// that close the client connection at `FATAL`: a pool wait that timed out, a server shutting
/// down, a client limit reached. Those are what reconnecting is for, so a `FATAL` one is a
/// connection error. The cost is that PgBouncer's permanent refusals, such as a failed login, are
/// retried too.
///
/// `08007`, transaction resolution unknown, stays in its class. Nothing Postgres raises carries
/// it, and it is no more ambiguous than a connection lost during a commit, which usually arrives
/// with no SQLSTATE, or as `57P01` when the backend is terminated, and is retried like any other
/// lost connection.
///
/// `XX`, the internal-error class, is the one prefix whose message is read as well as its code:
/// CockroachDB reports a lost client connection as an internal error, so the code alone would
/// call a transport failure permanent. See [`is_transport_failure`].
fn classify(error: &sqlx::Error, sqlstate: Option<&str>) -> BackendErrorKind {
    if let Some(code) = sqlstate {
        let database = error.as_database_error();
        let severity = database
            .and_then(|e| e.try_downcast_ref::<PgDatabaseError>())
            .map(PgDatabaseError::severity);
        return classify_sqlstate(code, severity, database.map(|e| e.message()));
    }
    // No SQLSTATE means the database never answered, so the request never reached it. sqlx
    // names the transport failure as a variant, so no message text needs reading.
    match error {
        sqlx::Error::Io(_)
        | sqlx::Error::Tls(_)
        | sqlx::Error::PoolTimedOut
        | sqlx::Error::WorkerCrashed => BackendErrorKind::Connection,
        // Terminal, despite looking like every other connection failure. A closed pool is closed
        // for good — sqlx has no way to reopen one — so waiting for it to come back never ends.
        // Calling it a connection error makes any operation issued after shutdown hang instead of
        // returning, which is the one outcome the retry layer must never produce.
        sqlx::Error::PoolClosed => BackendErrorKind::Permanent,
        _ => BackendErrorKind::Permanent,
    }
}

/// The message CockroachDB attaches to `57014` when it cuts off a statement by draining the node
/// or cancelling the session, rather than by a statement timeout.
const COCKROACH_SESSION_CANCELED: &str = "query execution canceled";

/// [`classify`] for a failure the database answered, from its SQLSTATE, severity and message.
///
/// `severity` is `None` only for an error sqlx did not decode from a server response.
fn classify_sqlstate(
    code: &str,
    severity: Option<PgSeverity>,
    message: Option<&str>,
) -> BackendErrorKind {
    if matches!(code, "40001" | "40P01" | "55P03") {
        return BackendErrorKind::Conflict;
    }
    // Inside the connection classes, but nothing a reconnect cures; see [`classify`].
    if code == "57P04" {
        return BackendErrorKind::Permanent;
    }
    // A cancelled statement, unless it is CockroachDB ending the session under it; see
    // [`classify`].
    if code == "57014" {
        return match message {
            Some(message) if message.trim() == COCKROACH_SESSION_CANCELED => {
                BackendErrorKind::Connection
            }
            _ => BackendErrorKind::Permanent,
        };
    }
    // A session-ending `08P01` is a pooler closing the connection; any other is a malformed
    // request. See [`classify`].
    if code == "08P01" {
        return match severity {
            Some(PgSeverity::Fatal | PgSeverity::Panic) => BackendErrorKind::Connection,
            _ => BackendErrorKind::Permanent,
        };
    }
    // `idle_in_transaction_session_timeout`: the server ended a session that sat idle inside a
    // transaction. The transaction rolled back with it, so asking again on a new connection is
    // what a lost connection would ask for.
    if code == "25P03" {
        return BackendErrorKind::Connection;
    }
    match &code[..2.min(code.len())] {
        "08" | "53" | "57" => BackendErrorKind::Connection,
        // `XX` is the internal-error class, and CockroachDB's `XXUUU` is its catch-all: the
        // code it attaches to a failure it has no better code for. That includes losing the
        // connection to a client mid-read, which it reports as an internal error whose
        // message is the transport failure verbatim. Reading the message is the only way to
        // tell those apart, so the message is read alongside the code rather than letting a
        // code outside the connection set end the decision.
        "XX" => match message {
            Some(message) if is_transport_failure(message) => BackendErrorKind::Connection,
            _ => BackendErrorKind::Permanent,
        },
        _ => BackendErrorKind::Permanent,
    }
}

/// Whether a database error's message is really a transport failure wearing a SQLSTATE.
///
/// Only consulted for the internal-error class, where the code says nothing beyond "something went
/// wrong". The needles are Go's `net` package errors, which is what CockroachDB embeds when the
/// connection to a client dies under it — `read tcp 10.0.0.1:26257->10.0.0.2:5432: i/o timeout` and
/// its siblings. Deliberately narrow: a false match here classifies a permanent failure as a
/// connection one, and [`with_retry`] retries those forever.
fn is_transport_failure(message: &str) -> bool {
    const NEEDLES: [&str; 5] = [
        "i/o timeout",
        "broken pipe",
        "connection reset by peer",
        "connection refused",
        "use of closed network connection",
    ];
    let message = message.to_ascii_lowercase();
    NEEDLES.iter().any(|needle| message.contains(needle))
}

/// How a handle behaves against a database it is already connected to.
///
/// Split from [`Config`] because the two constructors need different halves of it.
/// [`PostgresSystemDatabase::connect`] has to be told how to *reach* the database;
/// [`from_pool`](PostgresSystemDatabase::from_pool) is handed a live pool and only needs this.
/// Sharing one type would leave `from_pool` ignoring a URL, and giving it setters instead would
/// mean two ways to say the same thing that drift apart as fields are added.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Settings<'a> {
    /// Schema holding the DBOS tables. Defaults to [`DEFAULT_SCHEMA`].
    pub schema: &'a str,
    /// How failures that may pass are waited out.
    pub backoff: BackoffSettings,
    /// Identifies this process among the executors sharing the database.
    ///
    /// `None` leaves the executor column alone entirely rather than stamping a placeholder id.
    pub executor_id: Option<&'a str>,
    /// Names the application this handle acts for, among the applications sharing the database.
    ///
    /// Rows this handle writes are stamped with it, which is what makes them *owned*. `None` is
    /// the pre-existing world: an anonymous handle writes unclaimed rows, and unclaimed rows
    /// belong to every application. That is why the column is nullable and why nothing requires
    /// a name — a database written by an older SDK contains nothing but unclaimed rows.
    ///
    /// Not an identity of the process, which is [`executor_id`](Self::executor_id): several
    /// executors of one application share a name, and that is the point of having one.
    pub application_name: Option<&'a str>,
    /// How many polling reads may run at once against this handle's pool.
    ///
    /// Every wait here is a loop that re-queries the database, and each pass takes a connection.
    /// Uncapped, enough waiters empty the pool and starve the control plane — enqueue, dequeue,
    /// status writes, recovery, cancellation — leaving the waiters blocked on writes that can no
    /// longer happen.
    ///
    /// [`PollingConcurrency::Default`] is half the pool and at least one.
    pub polling_concurrency: PollingConcurrency,
    /// How long a written key waits for company before this handle pushes a wakeup for it.
    ///
    /// `None` is ten milliseconds. Longer trades wakeup latency for fewer notifying transactions;
    /// `Some(Duration::ZERO)` turns coalescing off, which is a push per write — what a database
    /// trigger costs, and why migrations 43 and 44 remove the events and streams triggers.
    ///
    /// Nothing here is load-bearing whatever it is set to: a wakeup only ever shortens a wait that
    /// re-queries on its own interval regardless.
    pub notification_coalesce: Option<Duration>,
    /// The most partition heads one partitioned sweep claims, before the caller's own budget.
    /// Defaults to [`PARTITIONED_DEQUEUE_SWEEP_CAP`].
    ///
    /// A bound on the work one sweep does: partitions past it are claimed by the next poll. Set
    /// lower only to test the bound at a size a test can afford.
    pub partition_sweep_cap: u32,
    /// The most partitions a partitioned sweep claims in one transaction. Defaults to
    /// [`PARTITIONED_DEQUEUE_BATCH_SIZE`].
    ///
    /// Bounds how many partition locks a sweep holds at once, and for how long. Set lower only to
    /// test batching with a handful of partitions.
    pub partition_batch_size: std::num::NonZeroUsize,
}

impl Default for Settings<'_> {
    /// The defaults.
    ///
    /// Hand-written rather than derived because `<&str as Default>` is the empty string, and a
    /// handle addressing schema `""` would fail on its first query rather than at construction.
    fn default() -> Self {
        Self {
            schema: DEFAULT_SCHEMA,
            backoff: BackoffSettings::default(),
            executor_id: None,
            application_name: None,
            polling_concurrency: PollingConcurrency::Default,
            notification_coalesce: None,
            partition_sweep_cap: PARTITIONED_DEQUEUE_SWEEP_CAP,
            partition_batch_size: PARTITIONED_DEQUEUE_BATCH_SIZE,
        }
    }
}

/// How to reach and set up the system database.
#[derive(Clone, PartialEq, Eq)]
pub struct Config<'a> {
    /// Connection URL for the system database.
    pub url: &'a str,
    /// Maximum pooled connections.
    pub max_connections: u32,
    /// Whether to use LISTEN/NOTIFY rather than polling.
    ///
    /// Here rather than on [`Settings`] because it is a *migration* input as well as a runtime
    /// one: it decides which variant of the schema is applied, and `from_pool` never migrates.
    /// CockroachDB has no LISTEN/NOTIFY, so the dialect forces polling there whatever this says.
    ///
    /// The schema it picks is permanent and shared by every application on the database, yet the
    /// first process to migrate decides it from its own setting — see the note on
    /// [`build_migrations`](crate::sysdb::migrations::build_migrations).
    pub use_listen_notify: bool,
    /// How long a connection may sit idle inside an open transaction before the server ends its
    /// session, set on every connection [`PostgresSystemDatabase::connect`] opens.
    ///
    /// The owner check locks a workflow's row until the write it guards commits, so a process that
    /// stalls mid-transaction (a frozen container, a network partition) would otherwise hold that
    /// row, and with it every hand-off of the workflow, for as long as the stall lasts.
    pub idle_transaction_timeout: IdleTransactionTimeout,
    /// Whether [`PostgresSystemDatabase::connect`] brings the schema up to date.
    ///
    /// On by default. Turning it off suits an application whose database is migrated by something
    /// else — a deployment step, or another executor that got there first — and it then connects
    /// to whatever is already there.
    pub migrate: bool,
    /// How the resulting handle behaves.
    pub settings: Settings<'a>,
}

/// Hand-written rather than derived, so that the URL's passwords are never printed.
impl std::fmt::Debug for Config<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let Self {
            url,
            max_connections,
            use_listen_notify,
            idle_transaction_timeout,
            migrate,
            settings,
        } = self;
        f.debug_struct("Config")
            .field("url", &crate::sysdb::masked_url(url))
            .field("max_connections", max_connections)
            .field("use_listen_notify", use_listen_notify)
            .field("idle_transaction_timeout", idle_transaction_timeout)
            .field("migrate", migrate)
            .field("settings", settings)
            .finish()
    }
}

impl<'a> Config<'a> {
    /// A configuration for `url`, with every other field at its default.
    pub fn new(url: &'a str) -> Self {
        Self {
            url,
            max_connections: 10,
            use_listen_notify: true,
            idle_transaction_timeout: IdleTransactionTimeout::Default,
            migrate: true,
            settings: Settings::default(),
        }
    }
}

/// Whether the connection options `url` resolves to already set
/// `idle_in_transaction_session_timeout`: the URL's `options` parameter, in either of its forms,
/// or `PGOPTIONS`, decoded. A URL that does not parse sets nothing here, and fails at connect.
fn options_set_idle_transaction_timeout(url: &str) -> bool {
    url.parse::<sqlx::postgres::PgConnectOptions>()
        .ok()
        .and_then(|options| {
            options
                .get_options()
                .map(|options| option_names(options).any(|name| name == IDLE_TIMEOUT_PARAMETER))
        })
        .unwrap_or(false)
}

const IDLE_TIMEOUT_PARAMETER: &str = "idle_in_transaction_session_timeout";

/// The parameter names a libpq `options` string assigns, as the server reads them: split on
/// unescaped whitespace (a backslash escapes the next character), each assignment either `-c`
/// followed by `name=value`, `-cname=value`, or `--name=value`, and the name compared lowercased
/// with dashes as underscores. Anything else, a value included, names nothing.
fn option_names(options: &str) -> impl Iterator<Item = String> + '_ {
    let mut words = Vec::new();
    let mut word = String::new();
    let mut chars = options.chars();
    while let Some(c) = chars.next() {
        match c {
            '\\' => word.extend(chars.next()),
            c if c.is_whitespace() => {
                if !word.is_empty() {
                    words.push(std::mem::take(&mut word));
                }
            }
            c => word.push(c),
        }
    }
    if !word.is_empty() {
        words.push(word);
    }
    let mut words = words.into_iter();
    std::iter::from_fn(move || {
        loop {
            let word = words.next()?;
            let assignment = if word == "-c" {
                words.next()?
            } else if let Some(rest) = word.strip_prefix("--") {
                rest.to_owned()
            } else if let Some(rest) = word.strip_prefix("-c") {
                rest.to_owned()
            } else {
                continue;
            };
            if let Some((name, _)) = assignment.split_once('=') {
                return Some(name.to_ascii_lowercase().replace('-', "_"));
            }
        }
    })
}

/// A system database backed by PostgreSQL or CockroachDB.
pub struct PostgresSystemDatabase {
    pool: PgPool,
    /// Schema-qualified, quoted table names, built once.
    ///
    /// The schema is fixed at construction, so rendering these per query would allocate three
    /// strings on every database operation to produce a value that never changes.
    tables: Tables,
    /// The schema as configured, unquoted, which is what names this database's claim locks: every
    /// SDK spells a lock with the schema it was given, so a quoted form would name another lock.
    schema: String,
    /// Which server this is, PostgreSQL or CockroachDB, which decides whether queue claims take
    /// advisory locks and whether notifications can be had at all.
    ///
    /// Set by [`connect`](Self::connect), which asks the server once for everything that needs to
    /// know. A handle made by [`from_pool`](Self::from_pool) does no I/O, so its first caller asks;
    /// see [`dialect`](Self::dialect).
    ///
    /// Shared with the enterprise crate's handle on the same pool, so that it reads this answer
    /// rather than asking again, and an answer either learns first serves both.
    dialect: Arc<tokio::sync::OnceCell<migrations::Dialect>>,
    retry_plan: RetryPlan,
    /// See [`Settings::partition_sweep_cap`].
    partition_sweep_cap: u32,
    /// See [`Settings::partition_batch_size`].
    partition_batch_size: std::num::NonZeroUsize,
    executor_id: Option<String>,
    /// The application every row this handle writes is stamped with. See
    /// [`Settings::application_name`].
    application_name: Option<String>,
    /// Bounds the concurrent polling reads this handle's waits make.
    ///
    /// Every wait here is a loop that re-queries the database, and each pass takes a connection.
    /// Uncapped, enough waiters empty the pool and starve the control plane — enqueue, dequeue,
    /// status writes, recovery, cancellation — leaving the waiters blocked on writes that can no
    /// longer happen. See [`Settings::polling_concurrency`] for the size.
    ///
    /// **A permit covers one query, never a wait.** A call site acquires, queries, and lets the
    /// permit drop before waiting. Held across the wait it would cap concurrent *waiters* rather
    /// than concurrent queries, and one pool's worth of them would block every later one forever —
    /// a deadlock assembled from operations that are individually fine.
    ///
    /// **It goes inside the retry loop, not around it.** A poll that failed and is backing off is
    /// asleep, not querying, so a permit held through the backoff is held for up to a minute.
    ///
    /// Never closed, which is what makes `acquire` infallible at the call sites. Closing the handle
    /// closes the pool, so every in-flight poll fails permanently and releases its permit, and a
    /// waiter parked here then acquires, queries, and gets the same failure one query later.
    polling: tokio::sync::Semaphore,
    /// Who is waiting for what, so that something knowing a row was written can cut a wait short.
    ///
    /// Woken by the listener for other processes' writes and by the notifier for this one's, and
    /// every blocking read here is correct with neither running: the wait loop is what delivers,
    /// and this only ever shortens an interval. A caller must be registered *before* it looks, or
    /// it misses whatever lands between the look and the wait.
    notify: Arc<Registry>,
    /// The listener, which is where a wait reads how long it may sleep.
    ///
    /// Held whether or not one is running — an unstarted listener is not delivering, which is the
    /// right answer for CockroachDB and for a handle that never asked for one. Shared with the task
    /// in [`listener_task`](Self::listener_task), which is the only thing that sets the bit.
    listener: Arc<Listener>,
    /// The listener's task, kept so that [`close`](SystemDatabase::close) can wait for it to stop.
    ///
    /// Holding it is what makes closing mean the listener has *ended*, rather than merely that it
    /// has been told to. Without it a listener that failed to recognise the shutdown would go on
    /// reconnecting against a closed pool for the life of the process, and nothing would say so.
    ///
    /// A `std::sync::Mutex` because it is only ever taken and replaced, never held across an await.
    listener_task: std::sync::Mutex<Option<crate::rt::JoinHandle<()>>>,
    /// The other direction: what this handle writes, told to the processes waiting on it.
    ///
    /// Held whether or not anything is being pushed, because the local wake it does is right on
    /// every backend — see [`Notifier::signal`]. Only the outbound half is gated, and by the same
    /// call that starts the listener.
    notifier: Arc<Notifier>,
    /// The notifier's task, kept for the same reason as the listener's — with one difference that
    /// decides the order in [`close`](SystemDatabase::close): its last act is a database write, so
    /// it has to be finished *before* the pool closes rather than by it.
    notifier_task: std::sync::Mutex<Option<crate::rt::JoinHandle<()>>>,
    /// The `created_at` cursors of [`enqueue_workflows`](SystemDatabase::enqueue_workflows).
    batch_cursors: std::sync::Mutex<BatchCursors>,
}

impl PostgresSystemDatabase {
    /// Connects, creating the database if it does not exist, and migrates it.
    ///
    /// A sharded system schema is refused, migrating or not, with a permanent
    /// [`Error::Backend`]: see
    /// [`MigrateError::Sharded`](migrations::runner::MigrateError::Sharded).
    ///
    /// Creating the database is part of connecting rather than part of migrating: you cannot
    /// migrate a database you cannot connect to. Every other DBOS implementation does the same,
    /// so pointing a fresh application at an empty server is expected to work.
    pub async fn connect(config: &Config<'_>) -> Result<Self, Error> {
        // Before anything touches the server, so a bad setting creates no database.
        config.idle_transaction_timeout.validate()?;

        // Only when migrating. A caller that has opted out is saying the database is someone
        // else's to set up, and creating one here would hide the fact that it is missing.
        if config.migrate {
            ensure_database_exists(config.url).await?;
        }

        let mut pool = PgPoolOptions::new().max_connections(config.max_connections);
        if let Some(millis) = config.idle_transaction_timeout.millis()
            && !options_set_idle_transaction_timeout(config.url)
        {
            pool = pool.after_connect(move |conn, _| {
                Box::pin(async move {
                    sqlx::query(AssertSqlSafe(format!(
                        "SET idle_in_transaction_session_timeout = {millis}"
                    )))
                    .execute(conn)
                    .await?;
                    Ok(())
                })
            });
        }
        let pool = pool.connect(config.url).await?;

        // Either bring the schema up, or check that whoever was supposed to has. Connecting to a
        // schema this build's queries do not fit is a failure either way; the only question is
        // whether it is reported now or as a missing column on some later statement.
        //
        // The dialect is asked here once, for the migrations and for the handle, which keeps it.
        //
        // The runner has already retried what it could; whatever fails here is settled.
        let dialect = async {
            let dialect = migrations::runner::detect_dialect(&pool).await?;
            if config.migrate {
                migrations::runner::run_with(
                    &pool,
                    config.settings.schema,
                    dialect,
                    config.use_listen_notify,
                )
                .await?;
            } else {
                migrations::runner::verify(&pool, config.settings.schema).await?;
            }
            Ok::<_, migrations::runner::MigrateError>(dialect)
        }
        .await
        .map_err(|e| {
            Error::Backend(BackendError {
                message: e.to_string(),
                sqlstate: None,
                kind: BackendErrorKind::Permanent,
            })
        })?;

        // Hoisted because the listener needs the same registry the handle's waits subscribe to.
        let notify: Arc<Registry> = Arc::default();
        let handle = Self {
            // The cap's default is read off the pool rather than off `config.max_connections`, so
            // that it is the same expression here and in `from_pool`, which never sees a `Config`.
            polling: tokio::sync::Semaphore::new(
                config
                    .settings
                    .polling_concurrency
                    .permits(pool.options().get_max_connections()),
            ),
            listener: Arc::new(Listener::new(pool.clone(), Arc::clone(&notify))),
            notifier: Arc::new(Notifier::new(
                pool.clone(),
                Arc::clone(&notify),
                config.settings.notification_coalesce,
            )),
            retry_plan: RetryPlan::new(config.settings.backoff),
            pool,
            notify,
            listener_task: std::sync::Mutex::default(),
            notifier_task: std::sync::Mutex::default(),
            tables: Tables::new(config.settings.schema),
            schema: config.settings.schema.to_owned(),
            dialect: Arc::new(tokio::sync::OnceCell::new_with(Some(dialect))),
            partition_sweep_cap: config.settings.partition_sweep_cap,
            partition_batch_size: config.settings.partition_batch_size,
            // Copied out: the handle outlives the borrowed configuration.
            executor_id: config.settings.executor_id.map(str::to_owned),
            application_name: config.settings.application_name.map(str::to_owned),
            batch_cursors: std::sync::Mutex::default(),
        };

        // The same flag that decided whether the database got its NOTIFY triggers decides whether
        // this process listens for them. A per-process flag deciding a shared schema is a problem
        // of its own (see `Config::use_listen_notify`), but with the triggers absent there would be
        // nothing to hear, so following it here is right whatever the flag's shape should be.
        if config.use_listen_notify {
            handle.start_notifications().await;
        }
        Ok(handle)
    }

    /// Starts this handle's two notification tasks, reporting whether they were started.
    ///
    /// **Both halves of one decision**, which is why there is one call rather than two: a listener,
    /// which turns other processes' writes into wakeups here, and a notifier, which turns this
    /// handle's writes into wakeups there. Neither is much use in a deployment that cannot have the
    /// other, and both are governed by whether the database does `LISTEN`/`NOTIFY` at all.
    ///
    /// **Never load-bearing, and reporting rather than failing for that reason.** Every wait here
    /// re-queries on its own interval and is correct with neither task running; they only shorten
    /// those waits, and let the interval that bounds them lengthen from a second to a minute. So a
    /// deployment that cannot support them is a slower deployment, not a broken one, and nothing
    /// here returns an error a caller would have to decide what to do about.
    ///
    /// Declines on CockroachDB, which has no `LISTEN`/`NOTIFY` — a listener there would be a task
    /// failing and retrying forever, and a push would be a statement the database rejects outright
    /// (`42883`, "unknown function: pg_notify()").
    /// [`connect`](Self::connect) calls this for you when [`Config::use_listen_notify`] is set; a
    /// caller that brought its own pool calls it itself.
    ///
    /// [`close`](SystemDatabase::close) is the shutdown for both.
    pub async fn start_notifications(&self) -> bool {
        // Asked once and not retried when the handle does not know yet: a deployment that cannot
        // say is one to start without notifications rather than to wait on.
        let dialect = match self.dialect.get() {
            Some(&dialect) => Ok(dialect),
            None => migrations::runner::detect_dialect(&self.pool)
                .await
                .inspect(|&dialect| {
                    // A concurrent caller that set it first set the same value.
                    let _ = self.dialect.set(dialect);
                }),
        };
        match dialect {
            Ok(migrations::Dialect::Cockroach) => {
                tracing::debug!(
                    "not starting a notification listener: CockroachDB has no LISTEN/NOTIFY, so \
                     waits re-query on their own interval, which is what delivers there"
                );
                return false;
            }
            Ok(migrations::Dialect::Postgres) => {}
            Err(e) => {
                tracing::warn!(error = %e, "could not start a notification listener");
                return false;
            }
        }

        // A second call is a caller being careful rather than a mistake, and a second task of
        // either kind would be pure waste: two listeners wake the same waiters twice, and two
        // flush loops drain one queue between them.
        let mut listening = self.listener_task.lock().expect("listener lock");
        if listening.as_ref().is_none_or(|task| task.is_finished()) {
            *listening = Some(crate::rt::spawn(Arc::clone(&self.listener).run()));
        }
        let mut notifying = self.notifier_task.lock().expect("notifier lock");
        if notifying.as_ref().is_none_or(|task| task.is_finished()) {
            // Enabled first: `signal` queues nothing until it is, and nothing would drain what it
            // queued before the loop exists.
            self.notifier.enable();
            *notifying = Some(crate::rt::spawn(Arc::clone(&self.notifier).run()));
        }
        true
    }

    /// Whether this handle pushes its own writes to the processes waiting on them.
    ///
    /// The outbound counterpart of [`is_delivering`](Self::is_delivering), and unlike it there is
    /// nothing to prove: a push is a statement that either runs or is logged and dropped, so this
    /// says only that [`start_notifications`](Self::start_notifications) enabled it.
    pub fn is_pushing(&self) -> bool {
        self.notifier.is_pushing()
    }

    /// Whether a notification listener is currently delivering to this handle.
    ///
    /// **Not merely whether one was started.** It is set once a listener has proved a notification
    /// actually arrives, and cleared if it stops — see
    /// [`start_notifications`](Self::start_notifications). False is a working
    /// configuration, not a fault: it means waits re-query every second instead of every minute,
    /// which is what CockroachDB does always and what any deployment does when its subscription
    /// cannot be relied on.
    pub fn is_delivering(&self) -> bool {
        self.listener.is_delivering()
    }

    /// The pool this handle runs its statements on, for a caller that writes SQL of its own.
    ///
    /// This and the next three are read only by the enterprise crate's handle, which is part of the
    /// engine.
    #[cfg(feature = "engine")]
    pub(crate) fn pool(&self) -> &PgPool {
        &self.pool
    }

    /// The schema this handle addresses, unquoted.
    #[cfg(feature = "engine")]
    pub(crate) fn schema(&self) -> &str {
        &self.schema
    }

    /// How this handle retries a statement that failed for a reason that will pass.
    #[cfg(feature = "engine")]
    pub(crate) fn retry_plan(&self) -> &RetryPlan {
        &self.retry_plan
    }

    /// The cell that holds which server this is, for a handle on the same pool to share.
    #[cfg(feature = "engine")]
    pub(crate) fn dialect_cell(&self) -> &Arc<tokio::sync::OnceCell<migrations::Dialect>> {
        &self.dialect
    }

    /// Wraps an existing pool, assuming the schema is already migrated.
    ///
    /// **Nothing is checked**, a sharded schema included: this constructor makes no query, so it
    /// cannot refuse one as [`connect`](Self::connect) does. A caller unsure of the schema runs
    /// [`migrations::runner::verify`] on the pool first.
    ///
    /// For callers that manage their own connections — and for tests, which migrate through the
    /// harness. Takes the same [`Settings`] as [`connect`](Self::connect), so there is one way to
    /// describe a handle rather than a constructor plus a set of chained overrides.
    pub fn from_pool(pool: PgPool, settings: &Settings<'_>) -> Self {
        // Hoisted because the listener needs the same registry the handle's waits subscribe to.
        let notify: Arc<Registry> = Arc::default();
        Self {
            // A caller's pool knows its own size, so the default needs nothing passed alongside it.
            polling: tokio::sync::Semaphore::new(
                settings
                    .polling_concurrency
                    .permits(pool.options().get_max_connections()),
            ),
            listener: Arc::new(Listener::new(pool.clone(), Arc::clone(&notify))),
            notifier: Arc::new(Notifier::new(
                pool.clone(),
                Arc::clone(&notify),
                settings.notification_coalesce,
            )),
            retry_plan: RetryPlan::new(settings.backoff),
            pool,
            notify,
            listener_task: std::sync::Mutex::default(),
            notifier_task: std::sync::Mutex::default(),
            tables: Tables::new(settings.schema),
            schema: settings.schema.to_owned(),
            dialect: Arc::default(),
            partition_sweep_cap: settings.partition_sweep_cap,
            partition_batch_size: settings.partition_batch_size,
            // Copied out: the handle outlives the borrowed settings.
            executor_id: settings.executor_id.map(str::to_owned),
            application_name: settings.application_name.map(str::to_owned),
            batch_cursors: std::sync::Mutex::default(),
        }
    }

    /// Whether queue claims serialize on advisory locks: on PostgreSQL, and not on CockroachDB.
    ///
    /// **CockroachDB accepts the lock functions and grants every call**, so a lock taken there
    /// would exclude nothing while reading as if it did. Its claims run at `SERIALIZABLE` instead,
    /// which aborts the claimer that would overspend.
    async fn claims_take_locks(&self) -> Result<bool, Error> {
        Ok(self.dialect().await? == migrations::Dialect::Postgres)
    }

    /// Which server this is, asking it only if [`connect`](Self::connect) did not.
    async fn dialect(&self) -> Result<migrations::Dialect, Error> {
        cached_dialect(&self.dialect, &self.pool, &self.retry_plan).await
    }
}

/// Which server `pool` reaches, read from `cell`, or asked once and kept there.
///
/// The ask is retried under `retry` like any statement, since a caller that needs the answer
/// should wait out a lost connection rather than fail on it. A failed ask is not remembered, so
/// the next caller asks again; an answer is, since a pool's server cannot change dialect.
pub(crate) async fn cached_dialect(
    cell: &tokio::sync::OnceCell<migrations::Dialect>,
    pool: &PgPool,
    plan: &RetryPlan,
) -> Result<migrations::Dialect, Error> {
    cell.get_or_try_init(|| {
        with_retry(plan, "detect_dialect", move || async move {
            Ok(migrations::runner::ask_dialect(pool).await?)
        })
    })
    .await
    .copied()
}

/// A background-job lock held in its own `READ COMMITTED` transaction on one pooled connection.
///
/// Dropped unreleased, the transaction's rollback is sent when the connection goes back to the
/// pool, which releases the lock.
struct PostgresBackgroundJobLock {
    tx: sqlx::Transaction<'static, sqlx::Postgres>,
    job_name: String,
    /// The idle timeout each renewal sets again, in milliseconds.
    idle_ms: u128,
}

#[async_trait]
impl super::BackgroundJobLock for PostgresBackgroundJobLock {
    async fn renew(&mut self) -> Result<(), Error> {
        // Unprepared and snapshot-free, like the statement that took the lock.
        sqlx::raw_sql(AssertSqlSafe(format!(
            "SET LOCAL idle_in_transaction_session_timeout = '{}'",
            self.idle_ms
        )))
        .execute(&mut *self.tx)
        .await?;
        Ok(())
    }

    async fn release(self: Box<Self>) {
        let Self { tx, job_name, .. } = *self;
        if let Err(error) = tx.rollback().await {
            // A session the idle timeout ended has released the lock already.
            tracing::debug!(job_name, %error, "could not release a background job's lock");
        }
    }
}

/// The lock on CockroachDB, which grants every advisory lock: always held, so every process runs
/// every job.
struct GrantedBackgroundJobLock;

#[async_trait]
impl super::BackgroundJobLock for GrantedBackgroundJobLock {
    async fn renew(&mut self) -> Result<(), Error> {
        Ok(())
    }

    async fn release(self: Box<Self>) {}
}

/// The name of the lock an application's process holds to run `job_name`:
/// `dbos.background_job.<schema>.<application name, or nothing>.<job name>`, a plain name rather
/// than a JSON array like the claim locks'.
pub(crate) fn background_job_lock_name(
    schema: &str,
    application_name: Option<&str>,
    job_name: &str,
) -> String {
    format!(
        "dbos.background_job.{schema}.{}.{job_name}",
        application_name.unwrap_or_default()
    )
}

impl Drop for PostgresSystemDatabase {
    /// Stops the two tasks a handle that was never closed would otherwise leave running.
    ///
    /// **A safety net, not the shutdown.** [`close`](SystemDatabase::close) is still what a caller
    /// wants — it flushes the notifier's window, closes the pool, and waits for both tasks, so that
    /// afterwards nothing of this handle is running. A destructor can do none of that, because all
    /// of it is asynchronous.
    ///
    /// Without this, dropping a handle instead of closing it leaks both tasks *and* a connection
    /// for the life of the process: the tasks hold `Arc`s carrying their own clones of the pool, so
    /// the pool cannot reach zero handles and close itself, and the listener's only way out of its
    /// loop is that close — it would go on holding a `LISTEN` connection with nobody left to
    /// deliver to. Dropping rather than closing is the ordinary end of a
    /// [`Client`](crate::Client), which is a value in someone's application state rather than
    /// something with a lifecycle of its own.
    fn drop(&mut self) {
        // The notifier ends itself on the flag, flushing what it had queued on the way out, so it
        // needs no abort — and aborting it would be the one way to lose that flush.
        self.notifier.stop();

        // The listener has no such flag: it stops when the pool closes, and closing a pool is
        // asynchronous. Aborting drops the task's `Arc<Listener>`, which is what releases its pool
        // clone and hands the `LISTEN` connection back for the pool's own teardown to close.
        let task = self.listener_task.lock().expect("listener lock").take();
        if let Some(task) = task {
            task.abort();
        }
    }
}

/// The clause scoping a search or a sweep to the rows this handle may act on: its application's
/// and the unclaimed ones, or every row for a handle with no application. `param` is the number of
/// the parameter the application name is bound to. The module docs say which statements carry it.
fn application_scope_sql(param: usize) -> String {
    format!("(${param}::text IS NULL OR application_name = ${param} OR application_name IS NULL)")
}

/// Adds the condition `scope` puts on a search's rows to `q`, or nothing when it puts none.
///
/// `clause` adds the start of the condition, after whatever has to come before one in the caller's
/// statement: `WHERE` or `AND`.
fn push_app_scope(
    q: &mut sqlx::QueryBuilder<sqlx::Postgres>,
    scope: &AppScope<'_>,
    application_name: Option<&str>,
    clause: impl FnOnce(&mut sqlx::QueryBuilder<sqlx::Postgres>, &str),
) {
    match scope {
        AppScope::Any => {}
        AppScope::Named(names) if names.is_empty() => {}
        AppScope::Named(names) => {
            clause(q, "(application_name = ANY(");
            q.push_bind(&names[..])
                .push(") OR application_name IS NULL)");
        }
        // A search, so an unset scope means this application's own rows plus the unclaimed. A
        // handle with no application of its own has nothing to scope to, so it sees every
        // application's rows rather than only the unclaimed ones — which is what
        // `application_name = NULL` would have matched.
        AppScope::Unset => {
            if let Some(name) = application_name {
                clause(q, "(application_name = ");
                q.push_bind(name).push(" OR application_name IS NULL)");
            }
        }
    }
}

/// The `WHERE` selecting the rows a rename moves.
///
/// Unclaimed rows are matched only when the source asks for them — the one place in this feature
/// where `IS NULL` does not ride along, because taking a row from every application is a decision.
///
/// Always consumes exactly one parameter, bound to `source.application()`, so a caller's numbering
/// does not depend on which variant it was handed. That is why [`RenameFrom::Unclaimed`] tests the
/// parameter it does not otherwise need: with `NULL` bound, `$n::text IS NULL` is simply true.
fn rename_source_predicate(source: RenameFrom<'_>, param: usize) -> String {
    match source {
        RenameFrom::Application(_) => format!("application_name = ${param}"),
        RenameFrom::ApplicationAndUnclaimed(_) => {
            format!("(application_name = ${param} OR application_name IS NULL)")
        }
        RenameFrom::Unclaimed => format!("(${param}::text IS NULL AND application_name IS NULL)"),
    }
}

/// Where a batch of forks starts, which is the only thing the two fork entry points disagree on.
///
/// [`Given`](Self::Given) is `fork_workflows`, whose caller states the step.
/// [`Resolve`](Self::Resolve) is `fork_from`, which works it out from each source's own recorded
/// history — and does so *inside* the fork's transaction, so the history a fork point comes from is
/// the history the fork is written against, and so a replay looks nothing up at all.
#[derive(Debug, Clone, Copy)]
enum StartSteps<'a> {
    /// One start step per source, in the same order.
    Given(&'a [i32]),
    /// The SQL that picks each source's step, and the step name it narrows to, if any.
    Resolve {
        aggregate: &'a str,
        named: Option<&'a str>,
    },
}

/// What a single-statement step's work runs on.
///
/// [`run_single_statement_step`](PostgresSystemDatabase::run_single_statement_step) needs a
/// transaction only when there is a checkpoint to commit with the work; without one, a lone
/// statement is atomic by itself and a `BEGIN`/`COMMIT` around it is two round trips for nothing.
/// One carrier covers both so the work is written once.
///
/// **Carried by value rather than borrowed**, which is what lets the work be an ordinary
/// `Fn(StepConn) -> Fut`: a closure handed `&mut PgConnection` cannot return a future that holds
/// it across an await, because `Fut` is one type and the borrow is higher-ranked. Passing
/// ownership in and handing it back is how [`with_retry`] and `#[async_trait]` get the `Send`
/// future they need — the same reason
/// [`run_transactional_step`](PostgresSystemDatabase::run_transactional_step) hands its
/// transaction over. The [`DerefMut`](std::ops::DerefMut) is so a body reads the same either way:
/// `&mut *conn` reaches the connection.
enum StepConn {
    /// No checkpoint to write, so no transaction to write it in.
    Pooled(sqlx::pool::PoolConnection<sqlx::Postgres>),
    /// The checkpoint and the statement share this, and commit together. Boxed because a
    /// transaction is much the larger of the two.
    Transactional(Box<sqlx::Transaction<'static, sqlx::Postgres>>),
}

impl std::ops::Deref for StepConn {
    type Target = sqlx::PgConnection;

    fn deref(&self) -> &Self::Target {
        match self {
            StepConn::Pooled(conn) => conn,
            StepConn::Transactional(tx) => tx,
        }
    }
}

impl std::ops::DerefMut for StepConn {
    fn deref_mut(&mut self) -> &mut Self::Target {
        match self {
            StepConn::Pooled(conn) => conn,
            StepConn::Transactional(tx) => tx,
        }
    }
}

/// What a replayed step hands back, decoded from the row that recorded it.
///
/// A recorded failure comes back as the error it was, so the replay takes the branch the original
/// run took. The step runners record a failure only when [`Error::should_record`] says to, so none
/// of them is one [`with_retry`] would retry.
///
/// A row this build cannot decode is the replay's answer, as an unreadable checkpoint of any step
/// is: [`Error::Malformed`] or [`Error::UnknownSerialization`], which a workflow that returns it
/// fails with.
///
/// **Decoded by the row's tag, through the caller's codec**, whatever that codec would itself
/// write — so a checkpoint written under an earlier configuration still replays, and one under a
/// tag the codec cannot read is [`Error::UnknownSerialization`] rather than a guess.
///
/// A void method reaches here too, and does not trip the missing-output check: `()` encodes to
/// JSON `null`, so the column holds a value rather than SQL NULL. Whether a step ran is answered
/// by the row existing, never by its output being empty — which is also why `Option<T>`
/// round-trips correctly, a recorded `None` and an absent step being the same JSON and different
/// answers.
fn replayed_output<T: serde::de::DeserializeOwned>(
    step: &StepRecord,
    caller: StepCaller<'_>,
    step_name: &str,
) -> Result<T, Error> {
    let StepCaller {
        workflow_id,
        step_id,
        ..
    } = caller;
    tracing::debug!(workflow_id, step_id, step_name, "replaying a step");
    if let Some(recorded) = step.error.as_deref() {
        return Err(decode_step_value(
            step, recorded, caller, step_name, "an error",
        )?);
    }
    let recorded = step.output.as_deref().ok_or_else(|| {
        Error::Malformed(format!(
            "workflow {workflow_id} step {step_id} ({step_name}) has no recorded output"
        ))
    })?;
    decode_step_value(step, recorded, caller, step_name, "an output")
}

/// Refuses a cancel or a resume `caller_id` makes of itself by name: the `from_workflow` check of
/// [`cancel_workflows`](SystemDatabase::cancel_workflows), before anything runs. A cascade's
/// reach into the caller's own tree is the cascade's to find, as it walks.
fn refuse_self_target(caller_id: &str, targets: &[&str], action: &str) -> Result<(), Error> {
    if targets.contains(&caller_id) {
        return Err(Error::InvalidInput {
            field: "workflow_ids".into(),
            detail: format!("workflow {caller_id} cannot {action} itself"),
        });
    }
    Ok(())
}

impl PostgresSystemDatabase {
    /// Which of `roots` has `caller_id` in its tree, for a cascade that has just reached it.
    ///
    /// Read only to name the tree in the refusal: up the caller's ancestry, which is short, and
    /// only once the cascade has found it, so a cancel that is not refused pays nothing for it.
    /// Falls back to every root should the walk not arrive at one, which `parent_workflow_id`, set
    /// once at insert, does not allow.
    async fn root_containing(
        &self,
        conn: &mut sqlx::PgConnection,
        caller_id: &str,
        roots: &[&str],
    ) -> Result<String, Error> {
        let workflow_table = self.tables.workflow_status.as_str();
        let mut seen = std::collections::HashSet::from([caller_id.to_owned()]);
        let mut current = caller_id.to_owned();
        loop {
            let parent: Option<Option<String>> = sqlx::query_scalar(AssertSqlSafe(format!(
                "SELECT parent_workflow_id FROM {workflow_table} WHERE workflow_uuid = $1"
            )))
            .bind(&current)
            .fetch_optional(&mut *conn)
            .await?;
            match parent.flatten() {
                Some(parent) if roots.contains(&parent.as_str()) => return Ok(parent),
                Some(parent) if seen.insert(parent.clone()) => current = parent,
                _ => return Ok(roots.join(", ")),
            }
        }
    }

    /// One workflow's rewind, on the transaction of the batch it is part of, for a workflow read to
    /// be in `status` and checked rewindable.
    ///
    /// Ends with the re-enqueue, guarded on `status`: [`Error::RewindInterrupted`] if the row has
    /// moved since the read, which fails the batch and rolls back every workflow in it.
    async fn rewind_workflow_on(
        &self,
        conn: &mut sqlx::PgConnection,
        rewind: Rewind<'_>,
        status: &WorkflowState,
        options: &RewindOptions<'_>,
    ) -> Result<(), Error> {
        let Rewind {
            workflow_id,
            start_step,
        } = rewind;
        let tables = &self.tables;
        let workflow_table = tables.workflow_status.as_str();
        let events_table = tables.workflow_events.as_str();
        let history_table = tables.workflow_events_history.as_str();
        let streams_table = tables.streams.as_str();
        let steps_table = tables.operation_outputs.as_str();
        let notifications_table = tables.notifications.as_str();
        let output_table = tables.workflow_output.as_str();

        // Events first, while the history past the cut that both statements read is
        // still there. A key published at or past the cut is deleted, then restored
        // from its last value below the cut, if it had one. A key the discarded steps
        // never published is left alone.
        let published_past_cut = format!(
            "SELECT key FROM {history_table} \
             WHERE workflow_uuid = $1 AND function_id >= $2"
        );
        sqlx::query(AssertSqlSafe(format!(
            "DELETE FROM {events_table} \
             WHERE workflow_uuid = $1 AND key IN ({published_past_cut})"
        )))
        .bind(workflow_id)
        .bind(start_step)
        .execute(&mut *conn)
        .await?;
        sqlx::query(AssertSqlSafe(format!(
            "INSERT INTO {events_table} (workflow_uuid, key, value, serialization) \
             SELECT workflow_uuid, key, value, serialization FROM ( \
               SELECT h.workflow_uuid, h.key, h.value, h.serialization, \
                      row_number() OVER (PARTITION BY h.key \
                                         ORDER BY h.function_id DESC) AS rn \
               FROM {history_table} h \
               WHERE h.workflow_uuid = $1 AND h.function_id < $2 \
                 AND h.key IN ({published_past_cut}) \
             ) latest WHERE rn = 1"
        )))
        .bind(workflow_id)
        .bind(start_step)
        .execute(&mut *conn)
        .await?;

        // Only the close — the pair `is_stream_closed` tests, which is what a reader
        // ends on. Every other entry stays where a reader may already have found it,
        // and the replay appends after it.
        sqlx::query(AssertSqlSafe(format!(
            "DELETE FROM {streams_table} \
             WHERE workflow_uuid = $1 AND function_id >= $2 \
               AND value = $3 AND serialization = $4"
        )))
        .bind(workflow_id)
        .bind(start_step)
        .bind(STREAM_CLOSED)
        .bind(PORTABLE_JSON)
        .execute(&mut *conn)
        .await?;

        for table in [steps_table, history_table] {
            sqlx::query(AssertSqlSafe(format!(
                "DELETE FROM {table} WHERE workflow_uuid = $1 AND function_id >= $2"
            )))
            .bind(workflow_id)
            .bind(start_step)
            .execute(&mut *conn)
            .await?;
        }

        // A message consumed below the cut stays consumed, since its recv replays. One
        // still unconsumed goes whenever it was sent, so the replayed recv cannot take
        // a message meant for the run being discarded.
        sqlx::query(AssertSqlSafe(format!(
            "DELETE FROM {notifications_table} \
             WHERE destination_uuid = $1 \
               AND (consumed_by_function_id >= $2 OR consumed = FALSE)"
        )))
        .bind(workflow_id)
        .bind(start_step)
        .execute(&mut *conn)
        .await?;

        sqlx::query(AssertSqlSafe(format!(
            "DELETE FROM {output_table} WHERE workflow_uuid = $1"
        )))
        .bind(workflow_id)
        .execute(&mut *conn)
        .await?;

        // Guarded on the status the batch read: if anything moved the row since, the
        // rewind would be re-enqueuing a workflow in a state it never checked. The
        // legacy `output` and `error` columns are cleared with the payload row, as
        // `record_workflow_outcome` clears them. The timeout is kept so the dequeue
        // derives a fresh deadline.
        let updated = sqlx::query(AssertSqlSafe(format!(
            "UPDATE {workflow_table} SET status = 'ENQUEUED', \
             queue_name = COALESCE($3, NULLIF(queue_name, ''), $6), \
             queue_partition_key = COALESCE($4, NULLIF(queue_partition_key, '')), \
             application_version = COALESCE($5, application_version), \
             recovery_attempts = 0, owner_xid = NULL, \
             workflow_deadline_epoch_ms = NULL, deduplication_id = NULL, \
             started_at_epoch_ms = NULL, completed_at = NULL, \
             output = NULL, error = NULL, updated_at = {NOW_MS_SQL}, \
             suspend_key = NULL \
             WHERE workflow_uuid = $1 AND status = $2"
        )))
        .bind(workflow_id)
        .bind(status.as_str())
        .bind(options.queue_name)
        .bind(options.queue_partition_key)
        .bind(options.application_version)
        .bind(INTERNAL_QUEUE)
        .execute(&mut *conn)
        .await?
        .rows_affected();
        if updated != 1 {
            return Err(Error::RewindInterrupted {
                workflow_id: workflow_id.to_owned(),
                status: status.as_str().to_owned(),
            });
        }

        tracing::debug!(workflow_id, start_step, "rewound workflow");
        Ok(())
    }

    /// Runs `work` as a durable step, on a transaction the step's checkpoint shares.
    ///
    /// The shape every system-database call needs when it must be atomic with the step recording
    /// it: **check, run, record**. It owns the transaction rather than borrowing a caller's
    /// connection.
    ///
    /// - **Already recorded** — the stored output is decoded and returned, or the stored error
    ///   raised again.
    /// - **Succeeds** — the result and the checkpoint commit together, so no crash can leave one
    ///   without the other.
    /// - **Fails** — the transaction rolls back, and the failure is recorded afterwards on a
    ///   connection of its own when [`Error::should_record`] says to. See
    ///   [`record_step_failure`](Self::record_step_failure).
    /// - **The checkpoint fails** — checking the step, recording the result or committing it:
    ///   that failure is returned, as [`Error::Unrecorded`] where it would otherwise read as the
    ///   step's answer, and nothing is recorded.
    ///
    /// Without a `caller` this is just the work on its own transaction: no step is checked and
    /// none is written.
    ///
    /// `work` takes the transaction by value and hands it back, rather than borrowing it. A
    /// borrowing closure cannot promise its future is `Send`, which every caller needs behind
    /// `#[async_trait]` — the same constraint [`with_retry`] documents.
    ///
    /// **`started_at` is the caller's and the completion is this function's.** Every caller sits
    /// inside a [`with_retry`], so the start is read once outside it and the recorded duration
    /// spans every attempt, as [`crate::step()`] does for an ordinary step; the completion is read
    /// here, once the work has actually finished. Taking a whole [`StepTiming`] would invite the
    /// caller to read the clock twice in a row and record a duration of nothing.
    ///
    /// [`StepTiming::completed_at`] is also the token that recognises a caller's own write after
    /// a lost acknowledgement, and stamping it per attempt would break that — everywhere but
    /// here. The check and the insert share one transaction, so an attempt that committed and
    /// lost its acknowledgement is caught by `check_step_on` on the next attempt and replayed,
    /// never reaching the insert. Nothing that survives to compare timestamps is a lost
    /// acknowledgement, so there a differing completion is the right answer.
    async fn run_transactional_step<T, F, Fut>(
        &self,
        caller: Option<StepCaller<'_>>,
        step_name: &str,
        started_at: Timestamp,
        work: F,
    ) -> Result<T, Error>
    where
        T: serde::Serialize + serde::de::DeserializeOwned,
        F: Fn(sqlx::Transaction<'static, sqlx::Postgres>) -> Fut + Send + Sync,
        Fut: Future<Output = Result<(sqlx::Transaction<'static, sqlx::Postgres>, T), Error>> + Send,
    {
        let Some(caller) = caller else {
            let (tx, value) = work(self.pool.begin().await?).await?;
            tx.commit().await?;
            return Ok(value);
        };

        // Check, then work: the owner check comes first, so a refusal rolls the work back with
        // it, and the work and its record commit together under the lock the check took.
        let (tx, recorded) = async {
            let mut tx = self.pool.begin().await?;
            self.check_owner_on(&mut tx, caller.owner()).await?;
            let recorded = self
                .check_step_on(&mut tx, caller.workflow_id, caller.step_id, step_name)
                .await?;
            test_hook!(crate::test_hooks::points::STEP_CHECK, caller.workflow_id)?;
            Ok::<_, Error>((tx, recorded))
        }
        .await
        .map_err(Error::unrecorded)?;
        if let Some(step) = recorded {
            end_replayed_read(tx, caller).await;
            return replayed_output(&step, caller, step_name);
        }

        // A failure drops the transaction inside `work`, which rolls it back.
        let (mut tx, value) = match work(tx).await {
            Ok(done) => done,
            Err(error) => {
                return Err(self
                    .record_step_failure(caller, step_name, error, started_at)
                    .await);
            }
        };

        // Encoded before the checkpoint. A value the codec refuses is the step's failure, and is
        // recorded as one: the work rolls back with the transaction, and a replay reads the
        // refusal back rather than running the work again for an answer that may differ.
        let recorded = match encode_step_value(&value, caller.codec, "an output") {
            Ok(recorded) => recorded,
            Err(refused) => {
                drop(tx);
                return Err(self
                    .record_step_failure(caller, step_name, refused, started_at)
                    .await);
            }
        };
        // Then record, commit. The commit is where the work and its record land together, so a
        // failure there is the record's: nothing of either is kept.
        async {
            self.record_step_output(&mut tx, caller, step_name, &recorded, started_at)
                .await?;
            tx.commit().await?;
            test_hook!(
                crate::test_hooks::points::STEP_RUNNER_COMMIT,
                caller.workflow_id
            )?;
            Ok::<_, Error>(())
        }
        .await
        .map_err(Error::unrecorded)?;
        Ok(value)
    }

    /// Records that a step started a child workflow, against a caller's connection.
    ///
    /// Shared by [`record_child_workflow`](SystemDatabase::record_child_workflow), which runs it
    /// in a transaction that checks the parent's owner, and
    /// [`init_workflow`](SystemDatabase::init_workflow), which runs it in the transaction that
    /// creates the child — so the row and the record of it commit together.
    async fn record_child_workflow_on(
        &self,
        conn: &mut sqlx::PgConnection,
        parent_workflow_id: &str,
        child_workflow_id: &str,
        step_id: i32,
        step_name: &str,
        started_at: Option<Timestamp>,
    ) -> Result<(), Error> {
        // Refused loudly rather than silently wedging the parent on recovery: a parent that
        // replays and finds an empty child id has no workflow to attach to.
        if child_workflow_id.is_empty() {
            return Err(Error::InvalidInput {
                field: "child_workflow_id".into(),
                detail: "must not be empty".to_owned(),
            });
        }
        let steps_table = self.tables.operation_outputs.as_str();
        // Spans the launch only — the parent does not wait for the child here, so the step is
        // complete as soon as the child exists. Stamped only when the caller offered a start,
        // since half a pair measures nothing.
        let completed_at = started_at.map(|_| Timestamp::now());
        let application_name = self.application_name.as_deref();

        // Same `DO UPDATE`-to-itself trick as `record_step`, but the returned value
        // compared is the **child id**, not the completion time. A retry stamps a new clock
        // reading and would fail a timestamp comparison, while the child id it is trying to
        // record is by definition the same one. The same child means a retry of this write; a
        // different child means the parent is not deterministic.
        let stored: Option<Option<String>> = sqlx::query_scalar(AssertSqlSafe(format!(
            "INSERT INTO {steps_table} (workflow_uuid, function_id, function_name, \
             child_workflow_id, started_at_epoch_ms, completed_at_epoch_ms, \
             application_name) \
             VALUES ($1, $2, $3, $4, $5, $6, $7) \
             ON CONFLICT (workflow_uuid, function_id) DO UPDATE \
             SET child_workflow_id = {steps_table}.child_workflow_id \
             RETURNING child_workflow_id"
        )))
        .bind(parent_workflow_id)
        .bind(step_id)
        .bind(step_name)
        .bind(child_workflow_id)
        .bind(started_at.map(Timestamp::as_epoch_ms))
        .bind(completed_at.map(Timestamp::as_epoch_ms))
        // The launch is the parent's step, so it is stamped with the parent's application —
        // the child's own rows carry whatever application ends up running it.
        .bind(application_name)
        .fetch_optional(&mut *conn)
        .await?;

        if let Some(stored) = stored
            && stored.as_deref() != Some(child_workflow_id)
        {
            return Err(Error::StepNondeterminism {
                workflow_id: parent_workflow_id.to_owned(),
                step_id,
            });
        }
        Ok(())
    }

    /// Writes the checkpoint for a step that has just done its work.
    ///
    /// Shared by [`run_transactional_step`](Self::run_transactional_step) and
    /// [`run_single_statement_step`](Self::run_single_statement_step), which differ in what they
    /// run the work on and not in what they record.
    ///
    /// `recorded` is the value as the caller's [`StepCodec`](super::types::StepCodec) encoded it,
    /// and the row is tagged with whatever the codec names. The runner encodes it first, since a
    /// failure to encode is the step's answer and a failure here is its checkpoint's.
    async fn record_step_output(
        &self,
        conn: &mut sqlx::PgConnection,
        caller: StepCaller<'_>,
        step_name: &str,
        recorded: &EncodedValue,
        started_at: Timestamp,
    ) -> Result<(), Error> {
        self.record_step_on(
            conn,
            caller.workflow_id,
            caller.step_id,
            step_name,
            Outcome::Output(Some(&recorded.value)),
            recorded.serialization.as_deref(),
            // Read here rather than taken from the caller: the work above has run, so this is
            // when the step finished rather than when it was about to start.
            Some(StepTiming {
                started_at,
                completed_at: Timestamp::now(),
            }),
            None,
        )
        .await
    }

    /// Records a step runner's failed work as the step's outcome, when [`Error::should_record`]
    /// says to, and gives back the error the caller should see. A result the codec refuses is
    /// such a failure too, with the work rolled back.
    ///
    /// Shared by [`run_transactional_step`](Self::run_transactional_step) and
    /// [`run_single_statement_step`](Self::run_single_statement_step). By the time this runs, the
    /// work's transaction has rolled back, so the record goes in on a transaction of its own
    /// rather than beside the work. That costs nothing on the success path, which a savepoint
    /// around the work would.
    ///
    /// A transaction rather than a bare connection because [`record_step_on`](Self::record_step_on)
    /// is two statements — the step, then the executor claim — and the workflow must see the
    /// failure that is recorded. Committed apart, a claim that failed after the step landed would
    /// hand the workflow the claim's error while a replay gave back the recorded one.
    ///
    /// - **Not to be recorded** — returned as it is. A connection loss or a conflict goes back to
    ///   [`with_retry`], which runs the whole step again.
    /// - **Recorded** — the failure itself is returned, and a replay raises it again. One the
    ///   codec refuses is recorded as a stand-in, which is returned in its place: see
    ///   [`encode_step_error`]. If the codec refuses the stand-in too, nothing is recorded, and the
    ///   refusal reaches the workflow as [`Error::Unrecorded`].
    /// - **The record fails** — that failure is returned instead, and the step stays unrecorded.
    ///   A connection loss or a conflict has `with_retry` run the step again from the check;
    ///   anything else reaches the workflow as [`Error::Unrecorded`].
    /// - **The step is recorded already** — [`Error::StepNondeterminism`], exactly as when a
    ///   success finds it so.
    ///
    /// The gap between the rollback and the record is safe because the workflow sees the failure
    /// only once it is recorded. A crash in between leaves nothing recorded and nothing observed,
    /// so the replay runs the step as a first run would.
    ///
    /// The dropped transaction's `ROLLBACK` is sent when its connection goes back to the pool, so
    /// a record that needs a row the work had locked waits until it is sent, and no longer.
    ///
    /// The error is encoded by the caller's [`StepCodec`](super::types::StepCodec), as a
    /// successful result is.
    async fn record_step_failure(
        &self,
        caller: StepCaller<'_>,
        step_name: &str,
        error: Error,
        started_at: Timestamp,
    ) -> Error {
        if !error.should_record() {
            return error;
        }
        let StepCaller {
            workflow_id,
            step_id,
            codec,
            ..
        } = caller;
        let (recorded, stand_in) = match encode_step_error(
            workflow_id,
            step_id,
            step_name,
            codec,
            &error,
            ErrorRecord::Plain,
        ) {
            Ok(encoded) => encoded,
            Err(not_recorded) => return not_recorded,
        };
        let record = async {
            let mut tx = self.pool.begin().await?;
            self.check_owner_on(&mut tx, caller.owner()).await?;
            self.record_step_on(
                &mut tx,
                workflow_id,
                step_id,
                step_name,
                Outcome::Error(&recorded.value),
                recorded.serialization.as_deref(),
                Some(StepTiming {
                    started_at,
                    completed_at: Timestamp::now(),
                }),
                None,
            )
            .await?;
            tx.commit().await?;
            Ok::<(), Error>(())
        };
        match record.await {
            Ok(()) => {
                tracing::debug!(
                    workflow_id,
                    step_id,
                    step_name,
                    error = %error,
                    "the step failed; its error is recorded"
                );
                stand_in.unwrap_or(error)
            }
            Err(record_error) => record_error.unrecorded(),
        }
    }

    /// [`run_transactional_step`](Self::run_transactional_step) for work that is **one
    /// statement**.
    ///
    /// The same three steps and the same guarantees, with one difference: given no `caller` there
    /// is no checkpoint to commit alongside the work, and a lone statement is already atomic, so
    /// it runs on a pooled connection rather than in a transaction of its own. That is two round
    /// trips saved on every call the engine or an operator's tool makes for itself — see
    /// [`StepConn`].
    ///
    /// **Only for work that is genuinely one statement.** Anything else needs the transaction
    /// whether or not it is checkpointed: the cancel cascade and every fork are one operation
    /// spread over several statements, and running those on a bare connection leaves a tree
    /// half-cancelled or a fork half-written. Those take
    /// [`run_transactional_step`](Self::run_transactional_step), which is the default and the
    /// safe answer when the count is not obvious.
    async fn run_single_statement_step<T, F, Fut>(
        &self,
        caller: Option<StepCaller<'_>>,
        step_name: &str,
        started_at: Timestamp,
        work: F,
    ) -> Result<T, Error>
    where
        T: serde::Serialize + serde::de::DeserializeOwned,
        F: Fn(StepConn) -> Fut + Send + Sync,
        Fut: Future<Output = Result<(StepConn, T), Error>> + Send,
    {
        let Some(caller) = caller else {
            // Nothing to commit on the way out either: the statement committed itself, and the
            // connection goes back to the pool as it drops.
            let (_conn, value) = work(StepConn::Pooled(self.pool.acquire().await?)).await?;
            return Ok(value);
        };

        let (conn, recorded) = async {
            let mut conn = StepConn::Transactional(Box::new(self.pool.begin().await?));
            self.check_owner_on(&mut conn, caller.owner()).await?;
            let recorded = self
                .check_step_on(&mut conn, caller.workflow_id, caller.step_id, step_name)
                .await?;
            test_hook!(crate::test_hooks::points::STEP_CHECK, caller.workflow_id)?;
            Ok::<_, Error>((conn, recorded))
        }
        .await
        .map_err(Error::unrecorded)?;
        if let Some(step) = recorded {
            // Unreachable otherwise: this arm of the function built a `Transactional` above.
            if let StepConn::Transactional(tx) = conn {
                end_replayed_read(*tx, caller).await;
            }
            return replayed_output(&step, caller, step_name);
        }

        // A failure drops the transaction inside `work`, which rolls it back.
        let (mut conn, value) = match work(conn).await {
            Ok(done) => done,
            Err(error) => {
                return Err(self
                    .record_step_failure(caller, step_name, error, started_at)
                    .await);
            }
        };
        // As in `run_transactional_step`: encoded first, then the checkpoint, and a refusal is the
        // step's recorded failure, with the work rolled back.
        let recorded = match encode_step_value(&value, caller.codec, "an output") {
            Ok(recorded) => recorded,
            Err(refused) => {
                drop(conn);
                return Err(self
                    .record_step_failure(caller, step_name, refused, started_at)
                    .await);
            }
        };
        async {
            self.record_step_output(&mut conn, caller, step_name, &recorded, started_at)
                .await?;
            match conn {
                StepConn::Transactional(tx) => (*tx).commit().await?,
                // Unreachable: this arm of the function built a `Transactional` above, and `work`
                // hands back what it was given.
                StepConn::Pooled(_) => {}
            }
            test_hook!(
                crate::test_hooks::points::STEP_RUNNER_COMMIT,
                caller.workflow_id
            )?;
            Ok::<_, Error>(())
        }
        .await
        .map_err(Error::unrecorded)?;
        Ok(value)
    }

    /// Writes a batch of forks on the caller's transaction, and hands it back.
    ///
    /// Everything [`fork_workflows`](SystemDatabase::fork_workflows) and
    /// [`fork_from`](SystemDatabase::fork_from) have in common, which is all of it bar where the
    /// start steps come from — hence [`StartSteps`]. The transaction is taken by value and
    /// returned because that is what [`run_transactional_step`](Self::run_transactional_step)
    /// asks of its work.
    ///
    /// The forked ids are the caller's, generated before any of this, so that a retry writes the
    /// same forks rather than a second set.
    async fn fork_on(
        &self,
        mut tx: sqlx::Transaction<'static, sqlx::Postgres>,
        original_ids: &[&str],
        forked_ids: &[String],
        steps: StartSteps<'_>,
        options: &ForkOptions<'_>,
    ) -> Result<sqlx::Transaction<'static, sqlx::Postgres>, Error> {
        // Resolved here rather than by the caller, so a fork point read from a workflow's history
        // and the fork written from it come from one snapshot.
        let resolved: Vec<i32>;
        let start_steps: &[i32] = match steps {
            StartSteps::Given(given) => given,
            StartSteps::Resolve { aggregate, named } => {
                resolved = self
                    .resolve_fork_points_on(&mut tx, original_ids, aggregate, named)
                    .await?;
                &resolved
            }
        };

        // Nothing precedes step 0, so a fork from there has nothing to carry. **The guard is
        // `> 0`, not `> 1`**: steps are numbered from zero, so a fork that resumes at step 1 has
        // step 0 to copy, and skipping it would re-run a step the fork was given the result of.
        let copies_anything = start_steps.iter().any(|&step| step > 0);

        // `fork_workflows` and `fork_from`, the only ways here, both run `ForkOptions::validate`
        // first, which refuses a timeout too large to store, so this cannot fail. It converts
        // through the method that check uses, so the rule is written once.
        let timeout_ms = options.timeout_ms()?;
        let (replace_from, replace_to): (Vec<&str>, Vec<&str>) =
            options.replacement_children.iter().copied().unzip();
        let (replace_from, replace_to) = (&replace_from[..], &replace_to[..]);

        let workflow_table = self.tables.workflow_status.as_str();
        let input_table = self.tables.workflow_input.as_str();
        let steps_table = self.tables.operation_outputs.as_str();
        let events_table = self.tables.workflow_events.as_str();
        let history_table = self.tables.workflow_events_history.as_str();
        let streams_table = self.tables.streams.as_str();
        let application_name = self.application_name.as_deref();

        // Every source must exist before anything is written. A batch that forked the
        // workflows it could find would leave a caller holding ids for forks that are not
        // there, with nothing to say which.
        let found: Vec<String> = sqlx::query_scalar(AssertSqlSafe(format!(
            "SELECT workflow_uuid FROM {workflow_table} WHERE workflow_uuid = ANY($1)"
        )))
        .bind(original_ids)
        .fetch_all(&mut *tx)
        .await?;
        let missing: Vec<String> = original_ids
            .iter()
            .filter(|id| !found.iter().any(|f| f == *id))
            .map(|id| (*id).to_owned())
            .collect();
        if !missing.is_empty() {
            return Err(Error::NonExistentWorkflow {
                workflow_ids: missing,
            });
        }

        // The fork inherits its source's identity and starts enqueued. `application_version`
        // falls back to the source's: a fork stamped with no version would be invisible to the
        // recovery that scopes by it.
        //
        // `application_name` falls back the other way — the source's owner wins, and this
        // application's name is used only to claim a source nobody owns, which is what a
        // dequeue would do anyway. A fork has to run on the same application as its source:
        // it replays that application's recorded steps.
        sqlx::query(AssertSqlSafe(format!(
            "INSERT INTO {workflow_table} (workflow_uuid, status, name, class_name, config_name, \
                application_version, application_id, authenticated_user, authenticated_roles, \
                assumed_role, serialization, request, queue_name, \
                queue_partition_key, priority, forked_from, attributes, workflow_timeout_ms, \
                application_name) \
             SELECT m.fork_id, 'ENQUEUED', w.name, w.class_name, w.config_name, \
                COALESCE($4, w.application_version), w.application_id, w.authenticated_user, \
                w.authenticated_roles, w.assumed_role, w.serialization, w.request, \
                COALESCE($5, NULLIF(w.queue_name, ''), $9), \
                COALESCE($6, NULLIF(w.queue_partition_key, '')), COALESCE(w.priority, 0), \
                w.workflow_uuid, w.attributes, $7, \
                COALESCE(w.application_name, $8) \
             FROM unnest($1::text[], $2::text[], $3::int4[]) \
               AS m(original_id, fork_id, start_step) \
             JOIN {workflow_table} w ON w.workflow_uuid = m.original_id"
        )))
        .bind(original_ids)
        .bind(forked_ids)
        .bind(start_steps)
        .bind(options.application_version)
        .bind(options.queue_name)
        .bind(options.queue_partition_key)
        .bind(timeout_ms)
        .bind(application_name)
        .bind(INTERNAL_QUEUE)
        .execute(&mut *tx)
        .await?;

        // The input, copied under the fork's id. Read the way every reader reads it — the
        // payload table first, the legacy column for a source written before migration 109 — so a
        // fork of an old workflow still gets its arguments, and lands them where readers now look.
        //
        // An upsert for the reason `init_workflow`'s is: a `workflow_input` row can outlive its
        // status row, and a fork named with a reused id must not inherit what it left.
        sqlx::query(AssertSqlSafe(format!(
            "INSERT INTO {input_table} (workflow_uuid, inputs) \
             SELECT m.fork_id, COALESCE(i.inputs, w.inputs) \
             FROM unnest($1::text[], $2::text[]) AS m(original_id, fork_id) \
             JOIN {workflow_table} w ON w.workflow_uuid = m.original_id \
             LEFT JOIN {input_table} i ON i.workflow_uuid = m.original_id \
             ON CONFLICT (workflow_uuid) DO UPDATE SET inputs = EXCLUDED.inputs"
        )))
        .bind(original_ids)
        .bind(forked_ids)
        .execute(&mut *tx)
        .await?;

        // What makes a source discoverable as a fork point afterwards.
        sqlx::query(AssertSqlSafe(format!(
            "UPDATE {workflow_table} SET was_forked_from = TRUE WHERE workflow_uuid = ANY($1)"
        )))
        .bind(original_ids)
        .execute(&mut *tx)
        .await?;

        if copies_anything {
            // The recorded steps, which are what the fork replays instead of running. The
            // `COALESCE` rewrites recorded children when the caller is forking a whole tree;
            // with no replacements it collapses to the original column.
            sqlx::query(AssertSqlSafe(format!(
                "INSERT INTO {steps_table} (workflow_uuid, function_id, output, error, \
                    serialization, function_name, child_workflow_id, started_at_epoch_ms, \
                    completed_at_epoch_ms, application_name) \
                 SELECT m.fork_id, o.function_id, o.output, o.error, o.serialization, \
                    o.function_name, \
                    COALESCE(r.replacement, o.child_workflow_id), \
                    o.started_at_epoch_ms, o.completed_at_epoch_ms, \
                    COALESCE(w.application_name, $6) \
                 FROM unnest($1::text[], $2::text[], $3::int4[]) \
                   AS m(original_id, fork_id, start_step) \
                 JOIN {steps_table} o \
                   ON o.workflow_uuid = m.original_id AND o.function_id < m.start_step \
                 JOIN {workflow_table} w ON w.workflow_uuid = m.original_id \
                 LEFT JOIN unnest($4::text[], $5::text[]) AS r(original, replacement) \
                   ON r.original = o.child_workflow_id"
            )))
            .bind(original_ids)
            .bind(forked_ids)
            .bind(start_steps)
            .bind(replace_from)
            .bind(replace_to)
            // The same owner the fork's status row just took, computed the same way — one
            // owner per fork, shared by its status row and its copied steps. Read from the
            // source workflow rather than from the copied step, whose own `application_name`
            // records only who ran it and may be a third application entirely.
            .bind(application_name)
            .execute(&mut *tx)
            .await?;

            // The per-step event history, bounded the same way.
            sqlx::query(AssertSqlSafe(format!(
                "INSERT INTO {history_table} (workflow_uuid, function_id, key, value, serialization) \
                 SELECT m.fork_id, h.function_id, h.key, h.value, h.serialization \
                 FROM unnest($1::text[], $2::text[], $3::int4[]) \
                   AS m(original_id, fork_id, start_step) \
                 JOIN {history_table} h \
                   ON h.workflow_uuid = m.original_id AND h.function_id < m.start_step"
            )))
            .bind(original_ids)
            .bind(forked_ids)
            .bind(start_steps)
            .execute(&mut *tx)
            .await?;

            // The current value of each key, rebuilt from the history rather than copied
            // from the source's `workflow_events`. The source's current value may have been
            // set *after* the fork point, and a fork must not see the future.
            sqlx::query(AssertSqlSafe(format!(
                "INSERT INTO {events_table} (workflow_uuid, key, value, serialization) \
                 SELECT fork_id, key, value, serialization FROM ( \
                   SELECT m.fork_id, h.key, h.value, h.serialization, \
                          row_number() OVER (PARTITION BY m.fork_id, h.key \
                                             ORDER BY h.function_id DESC) AS rn \
                   FROM unnest($1::text[], $2::text[], $3::int4[]) \
                     AS m(original_id, fork_id, start_step) \
                   JOIN {history_table} h \
                     ON h.workflow_uuid = m.original_id AND h.function_id < m.start_step \
                 ) latest WHERE rn = 1"
            )))
            .bind(original_ids)
            .bind(forked_ids)
            .bind(start_steps)
            .execute(&mut *tx)
            .await?;

            // Stream entries written before the fork point, so a reader replaying the fork
            // sees the same stream the original had produced by then.
            sqlx::query(AssertSqlSafe(format!(
                "INSERT INTO {streams_table} (workflow_uuid, function_id, key, value, \
                    serialization, \"offset\") \
                 SELECT m.fork_id, s.function_id, s.key, s.value, s.serialization, s.\"offset\" \
                 FROM unnest($1::text[], $2::text[], $3::int4[]) \
                   AS m(original_id, fork_id, start_step) \
                 JOIN {streams_table} s \
                   ON s.workflow_uuid = m.original_id AND s.function_id < m.start_step"
            )))
            .bind(original_ids)
            .bind(forked_ids)
            .bind(start_steps)
            .execute(&mut *tx)
            .await?;
        }

        tracing::info!(
            count = original_ids.len(),
            queue = options.queue_name,
            partition_key = options.queue_partition_key,
            "forked workflows; a queue or partition not named is the source's"
        );
        Ok(tx)
    }

    /// The retry and the checkpoint around [`fork_on`](Self::fork_on).
    ///
    /// Both fork entry points end here, so both are one transaction: the forks, the steps they
    /// copy, and — when a workflow is the one forking — the step that records the ids, all
    /// committed together or not at all. A crash between the fork and its checkpoint is what this
    /// closes, and forking is the operation where that matters, since replaying an uncheckpointed
    /// fork writes a *second* one under a second id.
    ///
    /// `timing` is built once, outside the retry, because
    /// [`record_step_on`](Self::record_step_on) tells this caller's own retried write from
    /// another execution's by comparing the stored completion time against it.
    async fn fork_batch(
        &self,
        original_ids: &[&str],
        forked_ids: &[String],
        steps: StartSteps<'_>,
        options: &ForkOptions<'_>,
        caller: Option<StepCaller<'_>>,
    ) -> Result<Vec<String>, Error> {
        let started_at = Timestamp::now();

        with_retry(&self.retry_plan, "fork_workflows", move || async move {
            self.run_transactional_step(
                caller,
                step_names::FORK_WORKFLOW,
                started_at,
                |tx| async move {
                    let tx = self
                        .fork_on(tx, original_ids, forked_ids, steps, options)
                        .await?;
                    Ok((tx, forked_ids.to_vec()))
                },
            )
            .await
        })
        .await
    }

    /// [`upsert_schedule`](SystemDatabase::upsert_schedule) against a caller's transaction.
    ///
    /// Shared with [`apply_schedules`](SystemDatabase::apply_schedules), which differs only in
    /// how many run under one commit.
    ///
    /// Takes a `Transaction` rather than the `&mut PgConnection` its neighbours take, because
    /// this is three statements that have to be one: the resolve, the write, and the read-back
    /// that says whether the write claimed anything. A connection would let them interleave.
    ///
    /// `schedule_id` is a parameter and the application name is not, though both have a field on
    /// [`NewSchedule`] that falls back. The id's fallback generates a UUID, so a caller has to
    /// generate it once outside its retry loop or a second attempt would insert under a fresh id.
    /// The name's fallback is the handle's own, which this can read for itself.
    async fn upsert_schedule_on(
        &self,
        tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
        schedule: &NewSchedule<'_>,
        schedule_id: &str,
    ) -> Result<(), Error> {
        let schedules_table = self.tables.workflow_schedules.as_str();
        let application_name = schedule
            .application_name
            .or(self.application_name.as_deref());
        // Asked before the write, because a peer's name has to be refused rather than merged into.
        let owner = resolve_owning_application(
            tx,
            schedules_table,
            "schedule_name",
            schedule.schedule_name,
            application_name,
            "Schedule",
        )
        .await?;

        // The conflict clause is the whole design: the definition columns take the new values, and
        // `schedule_id`, `status` and `last_fired_at` are absent, so they keep the stored ones. A
        // redeployment therefore cannot resume a paused schedule or forget where it had got to.
        //
        // Ownership is claimed, never taken: `COALESCE` leaves an owned row alone, so a
        // registration landing between the resolve above and this write keeps the name it took.
        sqlx::query(AssertSqlSafe(format!(
            "INSERT INTO {schedules_table} \
             (schedule_id, schedule_name, workflow_name, workflow_class_name, schedule, status, \
              context, last_fired_at, automatic_backfill, cron_timezone, queue_name, \
              application_name) \
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12) \
             ON CONFLICT (schedule_name) DO UPDATE SET \
               workflow_name = EXCLUDED.workflow_name, \
               workflow_class_name = EXCLUDED.workflow_class_name, \
               schedule = EXCLUDED.schedule, \
               context = EXCLUDED.context, \
               automatic_backfill = EXCLUDED.automatic_backfill, \
               cron_timezone = EXCLUDED.cron_timezone, \
               queue_name = EXCLUDED.queue_name, \
               application_name = COALESCE({schedules_table}.application_name, \
                                           EXCLUDED.application_name)"
        )))
        .bind(schedule_id)
        .bind(schedule.schedule_name)
        .bind(schedule.workflow_name)
        .bind(schedule.workflow_class_name)
        .bind(schedule.schedule)
        .bind(schedule.status.as_str())
        .bind(schedule.context)
        .bind(schedule.last_fired_at.map(Timestamp::to_iso8601))
        .bind(schedule.automatic_backfill)
        .bind(empty_to_none(schedule.cron_timezone))
        .bind(empty_to_none(schedule.queue_name))
        .bind(owner.as_deref())
        .execute(&mut **tx)
        .await?;

        // Read back, since the `COALESCE` above declines to claim without saying why.
        resolve_owning_application(
            tx,
            schedules_table,
            "schedule_name",
            schedule.schedule_name,
            application_name,
            "Schedule",
        )
        .await?;
        tracing::debug!(
            schedule_name = schedule.schedule_name,
            "registered or updated a schedule"
        );
        Ok(())
    }

    /// Whether `application_version` is the newest this application has registered.
    ///
    /// **True when nothing is registered**, which is what lets a database that has never seen a
    /// deploy dequeue anything at all. Own plus unclaimed: a named peer's registration must not
    /// decide what this application considers current.
    ///
    /// Takes a connection rather than using the pool because a dequeue asks inside its own
    /// transaction — the answer has to be consistent with the rows that transaction goes on to
    /// select.
    async fn is_latest_application_version(
        &self,
        conn: &mut sqlx::PgConnection,
        application_version: &str,
    ) -> Result<bool, Error> {
        let versions_table = self.tables.application_versions.as_str();
        let latest: Option<String> =
            latest_version_query(versions_table, self.application_name.as_deref())
                .fetch_optional(&mut *conn)
                .await?
                .map(|row| row.try_get("version_name"))
                .transpose()?;
        Ok(latest.is_none_or(|name| name == application_version))
    }
}

/// Which workflows a dequeue on this executor's version may take, with the version at `$param`.
///
/// A workflow that records no version is only eligible for an executor running the latest one, so
/// a rolling deploy stops handing unversioned work to the code being replaced. One recorded on a
/// *different* version is never eligible either way.
fn version_predicate(is_latest: bool, param: usize) -> String {
    if is_latest {
        format!("(application_version = ${param} OR application_version IS NULL)")
    } else {
        format!("application_version = ${param}")
    }
}

/// The tables this backend addresses, quoted and schema-qualified.
///
/// One field per table rather than a map: every lookup is a literal in this file, so a missing
/// table should be a compile error rather than a runtime `None`.
struct Tables {
    workflow_status: String,
    workflow_input: String,
    workflow_output: String,
    operation_outputs: String,
    application_versions: String,
    notifications: String,
    workflow_events: String,
    workflow_events_history: String,
    streams: String,
    queues: String,
    workflow_schedules: String,
}

impl Tables {
    fn new(schema: &str) -> Self {
        let schema = quote_identifier(schema);
        Self {
            workflow_status: format!("{schema}.{}", quote_identifier("workflow_status")),
            workflow_input: format!("{schema}.{}", quote_identifier("workflow_input")),
            workflow_output: format!("{schema}.{}", quote_identifier("workflow_output")),
            operation_outputs: format!("{schema}.{}", quote_identifier("operation_outputs")),
            application_versions: format!("{schema}.{}", quote_identifier("application_versions")),
            notifications: format!("{schema}.{}", quote_identifier("notifications")),
            workflow_events: format!("{schema}.{}", quote_identifier("workflow_events")),
            workflow_events_history: format!(
                "{schema}.{}",
                quote_identifier("workflow_events_history")
            ),
            streams: format!("{schema}.{}", quote_identifier("streams")),
            queues: format!("{schema}.{}", quote_identifier("queues")),
            workflow_schedules: format!("{schema}.{}", quote_identifier("workflow_schedules")),
        }
    }
}

/// Creates the target database if the server does not already have it.
///
/// Connects to the maintenance database to ask, because you cannot create a database from
/// inside itself. A concurrent creator is not an error — the postcondition is that the database
/// exists, and it does.
async fn ensure_database_exists(url: &str) -> Result<(), Error> {
    let Some((maintenance_url, database)) = split_database(url) else {
        // No database in the URL means the server's default, which necessarily exists.
        return Ok(());
    };

    let admin = match PgPoolOptions::new()
        .max_connections(1)
        .connect(&maintenance_url)
        .await
    {
        Ok(pool) => pool,
        // Reaching the maintenance database is a convenience, not a requirement. If it is not
        // permitted, the target may still exist and be reachable.
        Err(_) => return Ok(()),
    };

    let exists = sqlx::query("SELECT 1 FROM pg_database WHERE datname = $1")
        .bind(&database)
        .fetch_optional(&admin)
        .await?
        .is_some();

    if !exists {
        let quoted = quote_identifier(&database);
        match sqlx::raw_sql(AssertSqlSafe(format!("CREATE DATABASE {quoted}")))
            .execute(&admin)
            .await
        {
            Ok(_) => tracing::info!(database = %database, "created the system database"),
            // 42P04 duplicate_database: a peer created it first, which is the outcome wanted.
            Err(e) if e.as_database_error().and_then(|d| d.code()).as_deref() == Some("42P04") => {}
            Err(e) => return Err(e.into()),
        }
    }
    admin.close().await;
    Ok(())
}

/// Splits a connection URL into a maintenance URL and the database it names.
///
/// Returns `None` when the URL names no database, in which case there is nothing to create.
fn split_database(url: &str) -> Option<(String, String)> {
    let (prefix, tail) = url.split_once("://")?;
    let (authority, rest) = tail.split_once('/')?;
    let (database, query) = match rest.split_once('?') {
        Some((db, q)) => (db, Some(q)),
        None => (rest, None),
    };
    if database.is_empty() {
        return None;
    }
    let mut maintenance = format!("{prefix}://{authority}/postgres");
    if let Some(q) = query {
        maintenance.push('?');
        maintenance.push_str(q);
    }
    Some((maintenance, database.to_owned()))
}

/// Every column `workflow_from_row` reads, in one place so the queries cannot drift from it.
const WORKFLOW_COLUMNS: &str = "workflow_uuid, status, name, class_name, config_name, \
     serialization, executor_id, application_version, recovery_attempts, \
     queue_name, created_at, updated_at, started_at_epoch_ms, completed_at, forked_from, \
     parent_workflow_id, was_forked_from, owner_xid, application_id, authenticated_user, \
     authenticated_roles, assumed_role, request, deduplication_id, priority, \
     queue_partition_key, schedule_name, workflow_timeout_ms, \
     workflow_deadline_epoch_ms, delay_until_epoch_ms, debounce_deadline_epoch_ms, \
     is_debounced, application_name, attributes::text AS attributes";

/// The payload columns, as typed `NULL`s when the caller declines them.
///
/// Held apart from [`WORKFLOW_COLUMNS`] and *appended* rather than substituted into it. Rewriting
/// the list with `str::replace` would match substrings, so a column added later called
/// `last_error` would silently become `last_NULL::text AS error` — valid-looking SQL that
/// selects the wrong thing. The cast is required either way: a bare `NULL` has no type for the
/// driver to decode.
///
/// **The payloads live in `workflow_input` and `workflow_output`** (migration 109), and every
/// SDK now writes them there and nowhere else. A row written before that move has them in the
/// legacy `workflow_status` columns instead, so each is read as the new table's value falling
/// back to the old column.
///
/// Correlated subqueries on the two tables' primary key rather than a join: a join would put a
/// second `workflow_uuid`, `output` and `error` in scope, and every unqualified column in
/// [`WORKFLOW_COLUMNS`] and in `list_workflows`' filters would then be ambiguous. The subqueries
/// keep `workflow_status` the only table in the `FROM`, so nothing else has to be qualified.
///
/// Order does not matter, because [`workflow_from_row`] reads columns by name.
fn workflow_payloads(tables: &Tables, load_input: bool, load_output: bool) -> String {
    let inputs = if load_input {
        payload_column(tables, PayloadColumn::Inputs)
    } else {
        "NULL::text AS inputs".to_owned()
    };
    let outcome = if load_output {
        format!(
            "{}, {}",
            payload_column(tables, PayloadColumn::Output),
            payload_column(tables, PayloadColumn::Error)
        )
    } else {
        "NULL::text AS output, NULL::text AS error".to_owned()
    };
    format!("{inputs}, {outcome}")
}

/// One of the three payload columns a workflow carries.
#[derive(Clone, Copy)]
enum PayloadColumn {
    Inputs,
    Output,
    Error,
}

/// A payload column as `COALESCE(<new table's value>, <legacy column>) AS <name>`, for a query
/// whose `FROM` is `workflow_status` unaliased. See [`workflow_payloads`].
fn payload_column(tables: &Tables, column: PayloadColumn) -> String {
    let status = &tables.workflow_status;
    let (table, name) = match column {
        PayloadColumn::Inputs => (&tables.workflow_input, "inputs"),
        PayloadColumn::Output => (&tables.workflow_output, "output"),
        PayloadColumn::Error => (&tables.workflow_output, "error"),
    };
    format!(
        "COALESCE((SELECT p.{name} FROM {table} p WHERE p.workflow_uuid = {status}.workflow_uuid), \
         {status}.{name}) AS {name}"
    )
}

/// Encodes the roles list for the column, which is `NULL` when there are none.
///
/// The column is always a JSON array of strings — unlike `input` and the outcome payloads, whose
/// encoding is the caller's. Empty maps to `NULL` so "no roles" has one representation, matching
/// the empty-string normalisation applied to `authenticated_user`.
fn encode_roles(roles: &[&str]) -> Option<String> {
    (!roles.is_empty()).then(|| serde_json::to_string(roles).expect("a list of strings is JSON"))
}

/// Decodes the roles column.
///
/// `NULL`, the JSON `null` and the empty string are all no roles: a shared database holds each for a
/// workflow with none. Any other value that is not a JSON array of strings is
/// [`Error::Malformed`]: it means another implementation wrote something this one does not
/// understand, which is exactly what that variant is for.
fn decode_roles(stored: Option<String>) -> Result<Vec<String>, Error> {
    let Some(json) = empty_to_none(stored) else {
        return Ok(Vec::new());
    };
    serde_json::from_str::<Option<Vec<String>>>(&json)
        .map(Option::unwrap_or_default)
        .map_err(|e| {
            Error::Malformed(format!(
                "authenticated_roles is not a JSON array of strings: {e}"
            ))
        })
}

/// Which of the two things a checkpointed sleep is.
///
/// Both write the same row under the same name and both return the same instant. What differs is
/// the `completed_at` the step is stamped with, and so the duration every timeline and step
/// aggregate reports for it.
///
/// **It splits by *caller*.** A real sleep is waited out, so its duration is the sleep; the
/// deadline `recv` and `get_event` register is usually abandoned early, so projecting it would
/// overstate every such call. Stamping every sleep at the moment it was written would make the
/// real ones look instantaneous instead.
///
/// Private, and not a flag on
/// [`record_sleep`](SystemDatabase::record_sleep): a caller registering a deadline reaches for the
/// blocking read, not for this. Nothing outside this module has both a reason to record a sleep and
/// a reason to choose.
#[derive(Debug, Clone, Copy)]
enum SleepKind<'a> {
    /// A sleep the caller intends to wait out, stamped complete at the wake time — in the future
    /// when the row is written, so a timeline shows an hour's sleep as an hour.
    ///
    /// Carries the caller's codec, which a wake time too far out to store is recorded in as the
    /// step's error.
    Durable(&'a dyn StepCodec),
    /// A deadline the caller registers and usually abandons early, stamped complete now.
    ///
    /// Projecting here would report a `get_event` that answered in 200ms under a 60s timeout as a
    /// minute-long operation, in every step aggregate and on every Conductor timeline.
    Deadline,
}

/// How many times a stream write retries onto a fresh offset before giving up.
///
/// A collision means another writer took the offset this one computed, and the retry recomputes
/// it — so each attempt is lost to a *different* rival, and the loop converges as long as writers
/// are finite. A bound turns a pathological case into an error a caller can see rather than a call
/// that never returns.
const STREAM_OFFSET_ATTEMPTS: u32 = 16;

/// The database's clock, in epoch milliseconds, as a SQL expression.
///
/// **The stamps that record when a row was written or changed state come from here**, or from a
/// column default on the same database clock: `created_at`, `updated_at`, `completed_at`, the
/// claim's `started_at_epoch_ms`, and the payload rows' `retention_timestamp`. The defaults of
/// `workflow_status`'s `created_at` and `updated_at` and of `workflow_input`'s
/// `retention_timestamp` read `clock_timestamp()`, the statement's time rather than the
/// transaction's start, so a row one of them stamps in the same transaction as a stamp from here is
/// stamped at or after it. The `retention_timestamp` defaults of `workflow_output` and
/// `operation_outputs` read `now()`, the same instant as here. Stamps written by different
/// executors are compared with each other. A rate limit stamps `started_at_epoch_ms` on the row it
/// claims and the next dequeue measures its window back from now; if the two executors read their
/// own clocks, a host running fast writes starts that a peer judges to be outside its window and
/// both admit a full allowance. A retention sweep compares a workflow's `created_at` with its
/// payloads' stamps the same way. One clock, so these comparisons mean the same thing everywhere.
///
/// Workflow deadlines are on this clock too: a timeout becomes one at the insert or the claim, and
/// the sweep and a run's own timeout compare against it. So are relative delays and debounce
/// deadlines, which the write resolves from durations and the release sweep compares against.
/// Times a caller supplies or resolves still come from the process clock: an absolute delay
/// ([`WorkflowDelay::Until`]), step timings, durable sleep, and the `version_timestamp` a promotion
/// writes.
///
/// `now()` is the *transaction's* start time, not the statement's, which is what makes a cutoff
/// and the stamp taken later in the same transaction agree on one instant.
///
/// The `::bigint` is not decoration: `EXTRACT` yields `numeric`, and comparing a `BIGINT` column
/// against a `numeric` casts the column, which costs it its index — and the column this is
/// compared against is the dequeue's own.
pub(crate) const NOW_MS_SQL: &str = "(EXTRACT(epoch FROM now()) * 1000)::bigint";

/// The database's clock as the statement evaluates this, in epoch milliseconds: the reading a
/// [`DatabaseTime`] is made from.
///
/// `clock_timestamp()` rather than [`NOW_MS_SQL`]'s `now()`, which is when the transaction began:
/// a reading is carried forward from the moment its row arrives, so it has to be the database's
/// clock at about that moment, whatever the transaction waited on before it.
const CLOCK_MS_SQL: &str = "(EXTRACT(epoch FROM clock_timestamp()) * 1000)::bigint";

/// [`NOW_MS_SQL`] plus `operand`, a `bigint` column or parameter of milliseconds, held within
/// `bigint`'s range where the sum would leave it: the deadline a timeout gives a workflow.
///
/// **Saturating, because the operand is a stored value and one row must not stop a batch.** The
/// timeout column is written by every client that can reach the table, not only through this
/// layer's validation, so it can hold anything a `bigint` can. Plain `+` raises `bigint out of
/// range` for a timeout within `now` of the maximum, and in a dequeue's claim that failure takes
/// the whole batch with it: the statement rolls back, the row stays `ENQUEUED`, and the next poll
/// claims it again and fails the same way, so nothing on the queue ever starts.
///
/// The maximum is the right answer as well as a safe one: a deadline too far out to store is one
/// that never elapses, which is what such a timeout asked for, and the same answer a blocking
/// read gives a deadline it cannot store. The minimum, for a negative timeout no valid writer
/// produces, is a deadline already past, which is what a negative budget means.
///
/// The sum is taken in `numeric`, which cannot overflow, and clamped before narrowing back to
/// `bigint`; `numeric` is an alias of `DECIMAL` on CockroachDB, so one expression serves both.
///
/// A NULL operand is passed through explicitly, because `LEAST` and `GREATEST` skip NULL
/// arguments: without the `CASE`, no timeout would clamp to the minimum and read as a deadline
/// already past.
fn now_ms_plus_sql(operand: &str) -> String {
    format!(
        "CASE WHEN ({operand}) IS NULL THEN NULL \
         ELSE LEAST(GREATEST({NOW_MS_SQL}::numeric + ({operand})::numeric, \
         ({min})::numeric), ({max})::numeric)::bigint END",
        min = i64::MIN,
        max = i64::MAX,
    )
}

/// The most workflows one statement of [`enqueue_workflows`](SystemDatabase::enqueue_workflows)
/// inserts.
const WORKFLOWS_PER_BATCH_STATEMENT: usize = 500;

/// A queue and a partition key: what a batch's `created_at` cursor is kept for.
type CursorKey = (String, String);

/// The `created_at` the next batch row of each queue and partition key starts from.
type BatchCursors = HashMap<CursorKey, i64>;

/// Refuses a workflow the batch enqueue does not write: one that would not start `ENQUEUED`, or
/// that carries a deduplication id or a debounce.
fn refuse_unbatchable(workflow: &NewWorkflow<'_>) -> Result<(), Error> {
    let refuse = |field: &'static str, detail: String| {
        Err(Error::InvalidInput {
            field: field.into(),
            detail,
        })
    };
    match workflow.initial_status() {
        WorkflowState::Enqueued => {}
        status => {
            return refuse(
                if workflow.queue_name.is_none() {
                    "queue_name"
                } else {
                    "delay"
                },
                format!(
                    "a batch enqueue only inserts ENQUEUED workflows, but {} would be {}",
                    workflow.workflow_id,
                    status.as_str()
                ),
            );
        }
    }
    for (field, set) in [
        ("deduplication_id", workflow.deduplication_id.is_some()),
        ("creator_xid", workflow.creator_xid.is_some()),
        ("is_debounced", workflow.is_debounced),
        ("debounce_timeout", workflow.debounce_timeout.is_some()),
    ] {
        if set {
            return refuse(
                field,
                format!(
                    "a batch enqueue does not take one, but {} has one",
                    workflow.workflow_id
                ),
            );
        }
    }
    Ok(())
}

/// A chunk of a batch enqueue's rows, in id order, as the column arrays its insert binds.
struct BatchColumns<'a> {
    workflow_ids: Vec<&'a str>,
    names: Vec<Option<&'a str>>,
    class_names: Vec<Option<&'a str>>,
    config_names: Vec<Option<&'a str>>,
    queue_names: Vec<Option<&'a str>>,
    priorities: Vec<i32>,
    partition_keys: Vec<Option<&'a str>>,
    authenticated_users: Vec<Option<&'a str>>,
    assumed_roles: Vec<Option<&'a str>>,
    authenticated_roles: Vec<Option<String>>,
    executor_ids: Vec<Option<&'a str>>,
    application_versions: Vec<Option<&'a str>>,
    application_ids: Vec<Option<&'a str>>,
    timeouts_ms: Vec<Option<i64>>,
    deadlines_ms: Vec<Option<i64>>,
    serializations: Vec<Option<&'a str>>,
    attributes: Vec<Option<&'a str>>,
    schedule_names: Vec<Option<&'a str>>,
    application_names: Vec<Option<&'a str>>,
    inputs: Vec<Option<&'a str>>,
    /// Each row's key, as an index into the batch's keys, or `None` for a row with no partition key.
    keys: Vec<Option<usize>>,
    /// Each keyed row's place among the batch's rows of its key, in the order given.
    key_offsets: Vec<i64>,
}

impl<'a> BatchColumns<'a> {
    /// `rows` are each workflow with its key and its place within the key.
    fn of(
        rows: &[(&'a NewWorkflow<'a>, Option<usize>, i64)],
        application_name: Option<&'a str>,
    ) -> Result<Self, Error> {
        let field = |get: fn(&NewWorkflow<'a>) -> Option<&'a str>| {
            rows.iter().map(|(w, _, _)| get(w)).collect::<Vec<_>>()
        };
        Ok(Self {
            workflow_ids: rows.iter().map(|(w, _, _)| w.workflow_id).collect(),
            names: field(|w| w.name),
            class_names: field(|w| w.class_name),
            config_names: field(|w| w.config_name),
            queue_names: field(|w| w.queue_name),
            priorities: rows.iter().map(|(w, _, _)| w.priority).collect(),
            partition_keys: field(|w| w.queue_partition_key),
            authenticated_users: field(|w| empty_to_none(w.authenticated_user)),
            assumed_roles: field(|w| empty_to_none(w.assumed_role)),
            authenticated_roles: rows
                .iter()
                .map(|(w, _, _)| encode_roles(&w.authenticated_roles))
                .collect(),
            executor_ids: field(|w| w.executor_id),
            application_versions: field(|w| w.application_version),
            application_ids: field(|w| w.application_id),
            timeouts_ms: rows
                .iter()
                .map(|(w, _, _)| w.timeout.map(|d| duration_to_ms("timeout", d)).transpose())
                .collect::<Result<_, _>>()?,
            deadlines_ms: rows
                .iter()
                .map(|(w, _, _)| w.deadline.map(Timestamp::as_epoch_ms))
                .collect(),
            serializations: field(|w| w.serialization),
            attributes: field(|w| w.attributes),
            schedule_names: field(|w| w.schedule_name),
            application_names: rows
                .iter()
                .map(|(w, _, _)| w.application_name.or(application_name))
                .collect(),
            inputs: field(|w| w.input),
            keys: rows.iter().map(|(_, key, _)| *key).collect(),
            key_offsets: rows.iter().map(|(_, _, offset)| *offset).collect(),
        })
    }
}

/// The columns a cancel and a timeout write.
///
/// - `queue_name` is kept, so a later resume puts the workflow back on the queue it was on.
/// - `started_at_epoch_ms` is cleared to take the row out of a queue's rate limit: the limiter
///   counts a queue's rows by that column, so a cancelled row that kept it would go on using up
///   the window. A workflow that was running when it was cancelled *did* start, so clearing the
///   column discards true information and hides the row from `started_after`/`started_before`.
/// - `owner_xid` is cleared so the execution running the workflow, should it still be writing, is
///   refused at its next write.
fn cancelled_set_sql() -> String {
    format!(
        "status = 'CANCELLED', owner_xid = NULL, deduplication_id = NULL, \
         started_at_epoch_ms = NULL, updated_at = {NOW_MS_SQL}, completed_at = {NOW_MS_SQL}, \
         suspend_key = NULL"
    )
}

/// The `suspend_key` of a workflow `SUSPENDED` awaiting `workflow_id`'s result. A format every SDK
/// on the database writes and matches.
pub(crate) fn result_suspend_key(workflow_id: &str) -> String {
    format!("__dbos_result__:{workflow_id}")
}

/// The `suspend_key` of a workflow `SUSPENDED` awaiting the first of several workflows, which any
/// one's completion wakes. Shared by every SDK, like [`result_suspend_key`].
pub(crate) const WAIT_FIRST_SUSPEND_KEY: &str = "__dbos_wait_first__";

/// What a write that moves workflows to a terminal status returns, read by [`finished_from_row`].
const FINISHED_RETURNING: &str = "workflow_uuid, result_waiter_ids";

/// A workflow a write has just moved to a terminal status, and the workflows that listed themselves
/// as awaiting its result.
struct Finished {
    workflow_id: String,
    /// Workflows that suspended awaiting this one's result. Entries are never removed, so one may
    /// have moved on since; the wake checks each against its own `suspend_key`.
    result_waiter_ids: Vec<String>,
}

/// A `NULL` entry in `result_waiter_ids` names no workflow, so it is dropped rather than failing
/// the read, which would fail the write that finishes the workflow along with it.
fn finished_from_row(row: &sqlx::postgres::PgRow) -> Result<Finished, Error> {
    let workflow_id: String = row.try_get("workflow_uuid")?;
    let listed = row
        .try_get::<Option<Vec<Option<String>>>, _>("result_waiter_ids")?
        .unwrap_or_default();
    let listed_len = listed.len();
    let result_waiter_ids: Vec<String> = listed.into_iter().flatten().collect();
    if result_waiter_ids.len() < listed_len {
        tracing::warn!(
            workflow_id,
            dropped = listed_len - result_waiter_ids.len(),
            "ignoring NULL entries in result_waiter_ids"
        );
    }
    Ok(Finished {
        workflow_id,
        result_waiter_ids,
    })
}

/// Which rows have timed out: active, with a deadline the database's clock has passed.
///
/// The database's clock, so every executor deciding on the same rows agrees on when a deadline has
/// passed; with process clocks, the executor whose clock ran fastest would decide for all of them.
/// This is the one place that choice is made. The statuses are spelled into the SQL, not bound:
/// with a bound list a generic plan cannot prove the partial deadline index's predicate (migration
/// 128), and the sweep would scan the table.
fn timed_out_where_sql() -> String {
    format!(
        "status IN ({active}) AND workflow_deadline_epoch_ms IS NOT NULL \
         AND workflow_deadline_epoch_ms <= {NOW_MS_SQL}",
        active = active_sql(),
    )
}

/// The timeout sweep's statement, against `workflow_table`: `$1` is the application name or NULL
/// for every application, `$2` the batch limit.
fn timed_out_sweep_sql(workflow_table: &str) -> String {
    format!(
        "UPDATE {workflow_table} SET {set} \
         WHERE workflow_uuid IN ( \
           SELECT workflow_uuid FROM {workflow_table} \
           WHERE {timed_out} \
             AND {application_scope} \
           ORDER BY workflow_deadline_epoch_ms \
           LIMIT $2 \
           FOR UPDATE SKIP LOCKED) \
         RETURNING {FINISHED_RETURNING}",
        set = cancelled_set_sql(),
        timed_out = timed_out_where_sql(),
        application_scope = application_scope_sql(1),
    )
}

/// `statuses` as a SQL list of quoted literals.
///
/// Spelled into the SQL rather than bound, because binding them would cost an array parameter on
/// a query that runs once per poll interval for the length of every wait. The callers pass the
/// fixed sets [`ACTIVE`](super::types::WorkflowState::ACTIVE) and
/// [`TERMINAL`](super::types::WorkflowState::TERMINAL), but a status can hold any string, so each
/// literal is escaped all the same.
fn status_list_sql(statuses: &[WorkflowState]) -> String {
    statuses
        .iter()
        .map(|status| format!("'{}'", status.as_str().replace('\'', "''")))
        .collect::<Vec<_>>()
        .join(", ")
}

/// The statuses that mean a workflow has not finished doing anything yet, as a SQL list:
/// [`WorkflowState::ACTIVE`](super::types::WorkflowState::ACTIVE).
fn active_sql() -> &'static str {
    static ACTIVE: LazyLock<String> = LazyLock::new(|| status_list_sql(WorkflowState::ACTIVE));
    &ACTIVE
}

/// The statuses that end a wait for a workflow to finish, as a SQL list:
/// [`WorkflowState::TERMINAL`](super::types::WorkflowState::TERMINAL). A status this build does
/// not know is in neither list, so it does not end a wait.
fn terminal_sql() -> &'static str {
    static TERMINAL: LazyLock<String> = LazyLock::new(|| status_list_sql(WorkflowState::TERMINAL));
    &TERMINAL
}

/// Logs, once per wait, that a wait is held open by a status this build does not know.
///
/// Such a wait never ends on its own until the status changes to one this build knows, and the
/// read that would once have failed naming the status now succeeds, so this is what tells an
/// operator why a workflow looks stuck.
fn warn_unknown_status_once(warned: &mut bool, workflow_id: &str, status: &WorkflowState) {
    if !*warned && matches!(status, WorkflowState::Unknown(_)) {
        *warned = true;
        tracing::warn!(
            workflow_id,
            status = status.as_str(),
            "waiting on a workflow in a status this build does not know"
        );
    }
}

/// Every column of `queues` [`queue_from_row`] reads.
const QUEUE_COLUMNS: &str = "name, concurrency, worker_concurrency, rate_limit_max, \
     rate_limit_period_sec, partition_concurrency, partition_worker_concurrency, \
     partition_rate_limit_max, partition_rate_limit_period_sec, polling_interval_sec, \
     application_name";

/// The workflows a queue's global concurrency is counted against: its `PENDING` rows this
/// application could dequeue, or unclaimed ones, across every executor. Binds the application name
/// to `$1` and the queue to `$2`.
///
/// One definition for the claim's own count and for
/// [`count_pending_queue_workflows`](SystemDatabase::count_pending_queue_workflows), so the room a
/// partition walk budgets for is the room each claim will find.
fn queue_pending_predicate() -> String {
    format!(
        "queue_name = $2 AND status = 'PENDING' AND {}",
        application_scope_sql(1)
    )
}

/// Binds a queue registration to `$1`–`$13`, in the order both of
/// [`upsert_queue`](SystemDatabase::upsert_queue)'s statements name its columns: the name, the
/// eleven settings, and the owner.
fn bind_new_queue<'q>(
    query: sqlx::query::Query<'q, sqlx::Postgres, sqlx::postgres::PgArguments>,
    queue: &NewQueue<'q>,
    owner: Option<&'q str>,
) -> sqlx::query::Query<'q, sqlx::Postgres, sqlx::postgres::PgArguments> {
    query
        .bind(queue.name)
        .bind(queue.concurrency)
        .bind(queue.worker_concurrency)
        .bind(queue.rate_limit.map(|r| r.limit))
        .bind(queue.rate_limit.map(|r| r.period.as_secs_f64()))
        // Every queue orders by priority, so the column is always written `TRUE` for readers that
        // still consult it, and never read here.
        .bind(true)
        // Derived, never asked for: the column is written to agree with the per-partition limits
        // for readers that still consult it, and is never read here.
        .bind(queue.is_partitioned())
        .bind(queue.partition_concurrency)
        .bind(queue.partition_worker_concurrency)
        .bind(queue.partition_rate_limit.map(|r| r.limit))
        .bind(queue.partition_rate_limit.map(|r| r.period.as_secs_f64()))
        .bind(queue.polling_interval.as_secs_f64())
        .bind(owner)
}

/// Every column of a schedule row, in the order [`schedule_from_row`] reads them.
const SCHEDULE_COLUMNS: &str = "schedule_id, schedule_name, workflow_name, workflow_class_name, \
     schedule, status, context, last_fired_at, automatic_backfill, cron_timezone, queue_name, \
     application_name";

/// Escapes the wildcards in a `LIKE` prefix so the caller's string matches itself.
///
/// A schedule name containing `%` or `_` is an ordinary name, not a pattern. The backslash is
/// escaped first, or escaping the wildcards would introduce pairs this then re-reads.
///
/// No `ESCAPE` clause accompanies this: backslash is already `LIKE`'s default escape character in
/// both backends, and spelling it out would mean a `'\\'` literal in the statement — which is one
/// character or two depending on `standard_conforming_strings`, and with it off swallows the
/// closing quote and makes the statement a syntax error. The pattern itself is bound, so its
/// backslashes are data and never go through literal parsing at all.
fn escape_like(value: &str) -> String {
    value
        .replace('\\', "\\\\")
        .replace('%', "\\%")
        .replace('_', "\\_")
}

fn schedule_from_row(row: &sqlx::postgres::PgRow) -> Result<ScheduleRecord, Error> {
    let stored: String = row.try_get("status")?;
    let status = ScheduleStatus::parse(&stored).ok_or_else(|| {
        Error::Malformed(format!(
            "schedule status {stored:?} is not one this build knows"
        ))
    })?;
    let stored: Option<String> = row.try_get("last_fired_at")?;
    let last_fired_at = stored
        .map(|stored| {
            Timestamp::parse_iso8601(&stored).ok_or_else(|| {
                Error::Malformed(format!(
                    "last_fired_at {stored:?} is not an ISO-8601 instant"
                ))
            })
        })
        .transpose()?;
    Ok(ScheduleRecord {
        schedule_id: row.try_get("schedule_id")?,
        schedule_name: row.try_get("schedule_name")?,
        workflow_name: row.try_get("workflow_name")?,
        workflow_class_name: row.try_get("workflow_class_name")?,
        schedule: row.try_get("schedule")?,
        status,
        context: row.try_get("context")?,
        last_fired_at,
        automatic_backfill: row.try_get("automatic_backfill")?,
        cron_timezone: empty_to_none(row.try_get("cron_timezone")?),
        queue_name: empty_to_none(row.try_get("queue_name")?),
        application_name: row.try_get("application_name")?,
    })
}

fn queue_from_row(row: &sqlx::postgres::PgRow) -> Result<QueueRecord, Error> {
    // The periods are `DOUBLE PRECISION` seconds, not the integer milliseconds used elsewhere. A
    // stored value that is negative, infinite or NaN is not a duration any caller can act on, so
    // it is reported rather than clamped.
    let period = |column: &str, value: Option<f64>| match value {
        None => Ok(None),
        Some(secs) => duration_from_secs(secs)
            .map(Some)
            .ok_or_else(|| Error::Malformed(format!("{column} is not a duration: {secs}"))),
    };
    // Both columns or neither: a row carrying one is a state `RateLimit` says cannot exist, and the
    // public API cannot write it. Read as *no limit* rather than reported. Other SDKs sharing the
    // database do not all read such a row the same way, so a hand-edited one can still make peers
    // disagree about what the same queue is.
    //
    // One reader for both pairs, so the queue-wide limit and the per-partition one cannot come to
    // disagree about what half a limit means.
    //
    // The cost: a queue whose limit was half written runs unthrottled and says nothing. The schema
    // has no constraint pairing the columns; a `CHECK ((rate_limit_max IS NULL) =
    // (rate_limit_period_sec IS NULL))` in a shared migration would rule the row out.
    let rate_limit = |max_column: &str, period_column: &str| -> Result<Option<RateLimit>, Error> {
        Ok(
            match (
                row.try_get::<Option<i32>, _>(max_column)?,
                period(period_column, row.try_get(period_column)?)?,
            ) {
                (Some(limit), Some(period)) => Some(RateLimit { limit, period }),
                _ => None,
            },
        )
    };
    Ok(QueueRecord {
        name: row.try_get("name")?,
        concurrency: row.try_get("concurrency")?,
        worker_concurrency: row.try_get("worker_concurrency")?,
        rate_limit: rate_limit("rate_limit_max", "rate_limit_period_sec")?,
        partition_concurrency: row.try_get("partition_concurrency")?,
        partition_worker_concurrency: row.try_get("partition_worker_concurrency")?,
        partition_rate_limit: rate_limit(
            "partition_rate_limit_max",
            "partition_rate_limit_period_sec",
        )?,
        polling_interval: period("polling_interval_sec", row.try_get("polling_interval_sec")?)?
            .ok_or_else(|| Error::Malformed("polling_interval_sec is null".to_owned()))?,
        application_name: row.try_get("application_name")?,
    })
}

/// Every column of `application_versions` [`version_from_row`] reads.
const VERSION_COLUMNS: &str =
    "version_id, version_name, version_timestamp, created_at, application_name";

/// The newest version `application_name` sees in `versions_table`, as [`VERSION_COLUMNS`]: its own
/// and unclaimed ones, or every application's when it has none.
fn latest_version_query<'q>(
    versions_table: &str,
    application_name: Option<&'q str>,
) -> sqlx::query::Query<'q, sqlx::Postgres, sqlx::postgres::PgArguments> {
    let query = sqlx::query(AssertSqlSafe(latest_version_sql(
        versions_table,
        application_name.is_some(),
    )));
    match application_name {
        Some(application_name) => query.bind(application_name),
        None => query,
    }
}

/// [`latest_version_query`]'s statement against `versions_table`: with `named`, `$1` is the
/// application name; without, it binds nothing.
///
/// Named, it finds the newest owned row and the newest unclaimed row separately and keeps the
/// later of the two. A single filter with an `OR` would walk the timestamp index down from the
/// newest row, past every newer version a peer has registered, so its cost would grow with the
/// peers' history. Each probe here reads one entry of migration 125's
/// `(application_name, version_timestamp DESC)` index instead. The `IS NULL` probe orders by the
/// constant `application_name` as well, which is what lets it use that index too. Unnamed, it
/// reads one entry of migration 124's timestamp index.
///
/// Two statements rather than one with `$1::text IS NULL OR …`, so no plan has to cover both.
fn latest_version_sql(versions_table: &str, named: bool) -> String {
    if !named {
        return format!(
            "SELECT {VERSION_COLUMNS} FROM {versions_table} ORDER BY version_timestamp DESC LIMIT 1"
        );
    }
    format!(
        "(SELECT {VERSION_COLUMNS} FROM {versions_table} \
           WHERE application_name = $1 \
           ORDER BY application_name, version_timestamp DESC LIMIT 1) \
         UNION ALL \
         (SELECT {VERSION_COLUMNS} FROM {versions_table} \
           WHERE application_name IS NULL \
           ORDER BY application_name, version_timestamp DESC LIMIT 1) \
         ORDER BY version_timestamp DESC LIMIT 1"
    )
}

/// The application a row keyed by name should end up owned by, having read which holds it now.
///
/// Not to be confused with `owner_xid`, the other ownership in this schema: that names the
/// execution running a workflow, this names an application.
///
/// A nameless writer leaves an existing owner intact; one whose name already matches proceeds;
/// one with a *different* name is refused, because taking the row would redirect the holder's
/// work here. `None` back means the row is unclaimed and this writer has no name to claim it
/// with.
///
/// **A nameless writer is not thereby stopped from writing.** Leaving the owner intact means the
/// *column*: the holder comes back, the write that follows is scoped to it, and so a handle with
/// no application name of its own goes on to rewrite a row a named application holds. Whether a
/// nameless writer should be allowed that is an open question shared with other SDKs on the same
/// database; the alternative is to let it claim an unclaimed row but refuse an owned one, with
/// [`Error::RegisteredByAnother`] and no `claimant`, which the variant already models.
///
/// **Diagnostic, not a guard.** The writes it precedes match only a row that is unclaimed or
/// already this application's, and that is what keeps a *named* peer's row safe. Callers resolve
/// here and then write, and at READ COMMITTED — where every statement takes a fresh snapshot,
/// transaction or not — a registrar can claim the row in between. The write then matches zero
/// rows rather than landing on the wrong one, but the caller is told `Ok`, as it is for a version
/// name that matches nothing at all. This read takes no `FOR UPDATE` lock that would close the gap.
///
/// **Exact only while the name is globally unique.** Queue and schedule names are unique across
/// the whole database, so two applications sharing it cannot both register `orders` and need an
/// application prefix by convention; keying them by `(application_name, name)` would also mean
/// `workflow_status.queue_name`, a bare string, no longer identifies a queue on its own. Version
/// names are moving the other way: migrations 106 and 107 add per-application keys to replace
/// `application_versions`' `UNIQUE (version_name)`. Once that constraint is dropped a name may
/// exist once per application, this read returns an arbitrary matching row, and a claimant is
/// refused or allowed at random — so the drop needs an `application_name IS NOT DISTINCT FROM`
/// scope on this read first.
async fn resolve_owning_application(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    table: &str,
    key_column: &str,
    name: &str,
    claimant: Option<&str>,
    kind: &'static str,
) -> Result<Option<String>, Error> {
    let holder: Option<Option<String>> = sqlx::query_scalar(AssertSqlSafe(format!(
        "SELECT application_name FROM {table} WHERE {key_column} = $1"
    )))
    .bind(name)
    .fetch_optional(&mut **tx)
    .await?;

    // No row, or a row nobody owns: this writer's name stands, whatever it is.
    let Some(Some(holder)) = holder else {
        return Ok(claimant.map(str::to_owned));
    };
    match claimant {
        None => Ok(Some(holder)),
        Some(claimant) if claimant == holder => Ok(Some(holder)),
        Some(claimant) => Err(Error::RegisteredByAnother {
            kind: kind.into(),
            name: name.to_owned(),
            holder,
            claimant: Some(claimant.to_owned()),
        }),
    }
}

/// Reads a sleep step's recorded wake time.
///
/// Stored as epoch milliseconds in portable JSON — a bare number, so parsing is the whole of
/// decoding it. A value that is not one means another implementation wrote something this one
/// does not understand, which is what [`Error::Malformed`] is for.
fn decode_wake_time(
    output: Option<&str>,
    workflow_id: &str,
    step_id: i32,
) -> Result<Timestamp, Error> {
    let recorded = output.ok_or_else(|| {
        Error::Malformed(format!(
            "workflow {workflow_id} step {step_id} is a sleep with no recorded wake time"
        ))
    })?;
    recorded
        .trim()
        .parse::<i64>()
        .map(Timestamp::from_epoch_ms)
        .map_err(|e| {
            Error::Malformed(format!(
                "workflow {workflow_id} step {step_id} wake time {recorded:?} is not epoch milliseconds: {e}"
            ))
        })
}

/// Ends the transaction a step runner checked a recorded step in, once the record has been found.
///
/// **Rolled back, not committed:** the transaction has only read, the owner check and the step,
/// so there is nothing to commit. Awaited rather than left to the drop, whose rollback runs in
/// the background as the connection goes back to the pool: the workflow's next call takes the
/// same row lock in its owner check, and would otherwise wait on its own read.
///
/// **A failure is logged and dropped.** The replay's answer is already in hand, and a rollback
/// that fails has almost always lost its connection, which ends the transaction on the server
/// anyway. Failing the step for it would leave the workflow for a recovery that reads the same
/// row.
async fn end_replayed_read(tx: sqlx::Transaction<'static, sqlx::Postgres>, caller: StepCaller<'_>) {
    if let Err(error) = tx.rollback().await {
        tracing::debug!(
            workflow_id = caller.workflow_id,
            step_id = caller.step_id,
            %error,
            "ending a replayed step's read failed; the replay goes on"
        );
    }
}

/// What a recorded sleep answers a replay with: its wake time, or the refusal a first run recorded
/// in its place.
///
/// Only a sleep records a refusal. A deadline too far out is held at the largest instant instead,
/// so a deadline that finds an error at its position reads it as the wake time it lacks.
fn replayed_sleep(
    step: &StepRecord,
    kind: SleepKind<'_>,
    workflow_id: &str,
    step_id: i32,
    owner_xid: &str,
) -> Result<Timestamp, Error> {
    if let (SleepKind::Durable(codec), Some(recorded)) = (kind, step.error.as_deref()) {
        let caller = StepCaller {
            workflow_id,
            step_id,
            codec,
            owner_xid,
        };
        return Err(decode_step_value(
            step,
            recorded,
            caller,
            step_names::SLEEP,
            "an error",
        )?);
    }
    decode_wake_time(step.output.as_deref(), workflow_id, step_id)
}

fn version_from_row(row: &sqlx::postgres::PgRow) -> Result<VersionInfo, Error> {
    Ok(VersionInfo {
        version_id: row.try_get("version_id")?,
        version_name: row.try_get("version_name")?,
        version_timestamp: Timestamp::from_epoch_ms(row.try_get("version_timestamp")?),
        created_at: Timestamp::from_epoch_ms(row.try_get("created_at")?),
        app_name: row.try_get("application_name")?,
    })
}

fn workflow_from_row(row: &sqlx::postgres::PgRow) -> Result<WorkflowStatus, Error> {
    let status = WorkflowState::from(row.try_get::<String, _>("status")?);

    Ok(WorkflowStatus {
        workflow_id: row.try_get("workflow_uuid")?,
        status,
        name: row.try_get("name")?,
        class_name: row.try_get("class_name")?,
        config_name: row.try_get("config_name")?,
        input: row.try_get("inputs")?,
        output: row.try_get("output")?,
        error: row.try_get("error")?,
        serialization: row.try_get("serialization")?,
        executor_id: row.try_get("executor_id")?,
        app_version: row.try_get("application_version")?,
        // `recovery_attempts` is BIGINT; reading it as i64 is exact on both backends.
        recovery_attempts: row
            .try_get::<Option<i64>, _>("recovery_attempts")?
            .unwrap_or(0),
        queue_name: row.try_get("queue_name")?,
        created_at: Timestamp::from_epoch_ms(row.try_get("created_at")?),
        updated_at: Timestamp::from_epoch_ms(row.try_get("updated_at")?),
        started_at: row
            .try_get::<Option<i64>, _>("started_at_epoch_ms")?
            .map(Timestamp::from_epoch_ms),
        completed_at: row
            .try_get::<Option<i64>, _>("completed_at")?
            .map(Timestamp::from_epoch_ms),
        forked_from: row.try_get("forked_from")?,
        parent_workflow_id: row.try_get("parent_workflow_id")?,
        was_forked_from: row
            .try_get::<Option<bool>, _>("was_forked_from")?
            .unwrap_or(false),

        owner_xid: row.try_get("owner_xid")?,
        app_name: row.try_get("application_name")?,
        app_id: row.try_get("application_id")?,
        authenticated_user: empty_to_none(row.try_get("authenticated_user")?),
        authenticated_roles: decode_roles(row.try_get("authenticated_roles")?)?,
        assumed_role: empty_to_none(row.try_get("assumed_role")?),
        request: row.try_get("request")?,

        deduplication_id: row.try_get("deduplication_id")?,
        priority: row.try_get::<Option<i32>, _>("priority")?.unwrap_or(0),
        queue_partition_key: row.try_get("queue_partition_key")?,
        schedule_name: row.try_get("schedule_name")?,

        // A duration, where the three below are instants — see `types`.
        timeout: row
            .try_get::<Option<i64>, _>("workflow_timeout_ms")?
            .and_then(duration_from_ms),
        deadline: row
            .try_get::<Option<i64>, _>("workflow_deadline_epoch_ms")?
            .map(Timestamp::from_epoch_ms),
        delay_until: row
            .try_get::<Option<i64>, _>("delay_until_epoch_ms")?
            .map(Timestamp::from_epoch_ms),
        debounce_deadline: row
            .try_get::<Option<i64>, _>("debounce_deadline_epoch_ms")?
            .map(Timestamp::from_epoch_ms),
        is_debounced: row
            .try_get::<Option<bool>, _>("is_debounced")?
            .unwrap_or(false),

        // Cast to text in the query, so no JSON library is needed to move a payload this
        // layer never parses.
        attributes: row.try_get("attributes")?,
    })
}
impl PostgresSystemDatabase {
    /// [`check_step`](SystemDatabase::check_step) against a caller's connection.
    ///
    /// Split out so a transaction can drive it: `set_event` has to check the step and write its
    /// event in one commit, and a step record landing without the write would make a replay skip
    /// the write and lose the event.
    ///
    /// Takes `&mut PgConnection` rather than a generic `PgExecutor` because that trait is
    /// consumed by value — `record_step_on` issues two statements and needs to reborrow. A
    /// transaction derefs to one, and the pool path acquires.
    async fn check_step_on(
        &self,
        conn: &mut sqlx::PgConnection,
        workflow_id: &str,
        step_id: i32,
        step_name: &str,
    ) -> Result<Option<StepRecord>, Error> {
        let workflow_table = &self.tables.workflow_status;
        let steps_table = &self.tables.operation_outputs;
        let (workflow_table, steps_table) = (workflow_table.as_str(), steps_table.as_str());
        let step_columns = qualified_step_columns("o");
        {
            // One statement, so the status and the step come from a single snapshot. Two queries
            // could straddle a cancellation — read PENDING, get cancelled, then replay a step of
            // a cancelled workflow. The join is as consistent as a transaction around both, in
            // one round trip instead of two.
            let row = sqlx::query(AssertSqlSafe(format!(
                "SELECT s.status, {step_columns} \
                 FROM {workflow_table} s \
                 LEFT JOIN {steps_table} o \
                   ON o.workflow_uuid = s.workflow_uuid AND o.function_id = $2 \
                 WHERE s.workflow_uuid = $1"
            )))
            .bind(workflow_id)
            .bind(step_id)
            .fetch_optional(&mut *conn)
            .await?;

            // No row at all means no such workflow, since the outer table drives the join. The
            // execution asking had one, so it was deleted, and is no longer this execution's.
            let Some(row) = row else {
                return Err(Error::WorkflowConflict {
                    workflow_id: workflow_id.to_owned(),
                });
            };
            let status: String = row.try_get("status")?;
            if status == WorkflowState::Cancelled.as_str() {
                return Err(Error::WorkflowCancelled {
                    workflow_id: workflow_id.to_owned(),
                });
            }

            // `function_id` is `INT4 NOT NULL` in the table, so a NULL here can only mean the
            // join found nothing: the step has not run.
            if row.try_get::<Option<i32>, _>("function_id")?.is_none() {
                return Ok(None);
            }
            let step = step_from_row(&row, workflow_id)?;

            // The recorded name disagreeing means the workflow's code changed between runs, so
            // this position no longer holds the step that is asking for it.
            if step.step_name != step_name {
                return Err(Error::UnexpectedStep {
                    workflow_id: workflow_id.to_owned(),
                    step_id,
                    expected: step_name.to_owned(),
                    recorded: step.step_name,
                });
            }
            Ok(Some(step))
        }
    }

    /// Refuses the write this transaction is about to make unless `owner` still owns its
    /// workflow, and locks the workflow's row until the transaction ends, so a hand-off (a cancel,
    /// a resume, a recovery, a claim) can't land between this check and the write. A cancelled row
    /// is [`WorkflowCancelled`](Error::WorkflowCancelled), whichever execution asks. Any other row
    /// with no owner or another owner, or no row at all, is a
    /// [`WorkflowConflict`](Error::WorkflowConflict).
    ///
    /// First in its transaction, before the work it guards: a refused check rolls the work back
    /// with it. `FOR NO KEY UPDATE` rather than `FOR UPDATE`, so inserts that reference the row
    /// (its steps, events and streams) don't wait on it; CockroachDB takes it as `FOR UPDATE`.
    ///
    /// **Answers with a reading of the database's clock**, taken by the same statement once the
    /// row is locked, so a step that times something against that clock has a reading without
    /// another round trip. `clock_timestamp()` rather than `now()`: the row lock can wait, and
    /// `now()` is when the transaction began.
    async fn check_owner_on(
        &self,
        conn: &mut sqlx::PgConnection,
        owner: WorkflowOwner<'_>,
    ) -> Result<DatabaseTime, Error> {
        check_owner_in_table(
            conn,
            self.tables.workflow_status.as_str(),
            owner,
            "FOR NO KEY UPDATE",
        )
        .await
    }

    /// The one statement behind every recorded step, against a caller's connection.
    ///
    /// Its parameter list is the union of what its callers record, which is why it runs over
    /// clippy's threshold: only [`record_child_result`](SystemDatabase::record_child_result)
    /// passes a child id, the child whose outcome the parent is adopting.
    #[allow(clippy::too_many_arguments)]
    async fn record_step_on(
        &self,
        conn: &mut sqlx::PgConnection,
        workflow_id: &str,
        step_id: i32,
        step_name: &str,
        outcome: Outcome<'_>,
        serialization: Option<&str>,
        timing: Option<StepTiming>,
        // The workflow this step's result was adopted from, for a parent awaiting a child.
        // `None` for a step that did its own work.
        child_workflow_id: Option<&str>,
    ) -> Result<(), Error> {
        if workflow_id.is_empty() {
            return Err(Error::InvalidInput {
                field: "workflow_id".into(),
                detail: "must not be empty".to_owned(),
            });
        }
        if step_id < 0 {
            return Err(Error::InvalidInput {
                field: "step_id".into(),
                detail: "must not be negative".to_owned(),
            });
        }
        let workflow_table = &self.tables.workflow_status;
        let steps_table = &self.tables.operation_outputs;
        let (workflow_table, steps_table) = (workflow_table.as_str(), steps_table.as_str());
        let executor_id = self.executor_id.as_deref();
        let application_name = self.application_name.as_deref();
        // The sum type collapses to the two nullable columns only here, at the edge.
        let (output, error) = outcome.columns();

        {
            // The step goes in first, and the executor claim follows only if this caller won.
            // Order is what makes two statements safe here: a crash between them leaves a
            // recorded step under a stale executor marker, which the next step corrects. The
            // reverse order — claim, then record — leaves a workflow attributed to an executor
            // with no step to show for it, and nothing later fixes that.
            //
            // Every caller runs this inside a transaction that opened with the owner check, so the
            // two statements commit together, and a failure on the second rolls the first back.
            //
            // `DO UPDATE` setting a column to itself rather than `DO NOTHING`: the point is to
            // make `RETURNING` fire on conflict, so the stored completion comes back and can be
            // compared. `DO NOTHING` returns no row, which cannot tell a step recorded already
            // from this caller's own retry, and so would silently accept a duplicate.
            //
            // `Option<Option<i64>>`: the outer is "was there a row", the inner is the column,
            // which is nullable because a caller may record a step without timings.
            let stored: Option<Option<i64>> = sqlx::query_scalar(AssertSqlSafe(format!(
                "INSERT INTO {steps_table} (workflow_uuid, function_id, function_name, output, \
                 error, serialization, started_at_epoch_ms, completed_at_epoch_ms, \
                 application_name, child_workflow_id) \
                 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10) \
                 ON CONFLICT (workflow_uuid, function_id) DO UPDATE \
                 SET completed_at_epoch_ms = {steps_table}.completed_at_epoch_ms \
                 RETURNING completed_at_epoch_ms"
            )))
            .bind(workflow_id)
            .bind(step_id)
            .bind(step_name)
            .bind(output)
            .bind(error)
            .bind(serialization)
            .bind(timing.map(|t| t.started_at.as_epoch_ms()))
            .bind(timing.map(|t| t.completed_at.as_epoch_ms()))
            // Mirrors the workflow: only the application actually running it records its steps,
            // and the conflict update leaves an existing row's owner alone for the same reason
            // the completion timestamp is left alone.
            .bind(application_name)
            .bind(child_workflow_id)
            .fetch_optional(&mut *conn)
            .await?;

            // The stored completion is ours when it matches, and when neither side has one:
            // without timings we already accept the duplicate as ours, so the claim below has to
            // follow the same reading. A value that differs is another execution's.
            let ours = stored.flatten() == timing.map(|t| t.completed_at.as_epoch_ms());
            if !ours {
                tracing::warn!(
                    workflow_id,
                    step_id,
                    step_name,
                    "step was already recorded by another execution"
                );
                return Err(Error::StepNondeterminism {
                    workflow_id: workflow_id.to_owned(),
                    step_id,
                });
            }

            // Winning the checkpoint is what proves this executor is advancing the workflow, so
            // the claim is conditional on it — an executor that recovered a workflow from a dead
            // peer takes ownership here, and one that lost the race does not. Claiming
            // unconditionally, or before the insert, would claim workflows just lost.
            //
            // Skipped when this process has no id, which leaves the column as it was.
            if let Some(executor_id) = executor_id {
                sqlx::query(AssertSqlSafe(format!(
                    "UPDATE {workflow_table} SET executor_id = $2 \
                     WHERE workflow_uuid = $1 AND executor_id IS DISTINCT FROM $2"
                )))
                .bind(workflow_id)
                .bind(executor_id)
                .execute(&mut *conn)
                .await?;
            }
            Ok(())
        }
    }

    /// Cancels one batch, returning the ids that were still running.
    ///
    /// Not retried in here: that belongs to the trait method that owns the whole operation, since
    /// a retry restarting only this statement would leave the cascade around it half-walked.
    ///
    /// The clock is the transaction's. `now()` is `transaction_timestamp()` in Postgres, so every
    /// level of one cascade stamps the same instant, rather than times that span the walk. Nothing
    /// reads the column to decide anything, and one cancellation happening at one instant is the
    /// more honest record.
    ///
    /// The terminal-status guard is what makes cancellation safe to repeat: a workflow that has
    /// already succeeded keeps its result rather than being overwritten with `CANCELLED`.
    ///
    /// Wakes the workflows suspended awaiting the cancelled ones' results.
    async fn cancel_batch<S>(
        &self,
        conn: &mut sqlx::PgConnection,
        workflow_ids: &[S],
    ) -> Result<Vec<String>, Error>
    where
        S: AsRef<str> + Sync,
    {
        let workflow_table = &self.tables.workflow_status;
        let ids: Vec<&str> = workflow_ids.iter().map(AsRef::as_ref).collect();
        let cancel = sqlx::query(AssertSqlSafe(format!(
            "UPDATE {workflow_table} SET {set} \
             WHERE workflow_uuid = ANY($1) \
               AND status NOT IN ('SUCCESS', 'ERROR', 'CANCELLED') \
             RETURNING {FINISHED_RETURNING}",
            set = cancelled_set_sql(),
        )))
        .bind(ids);
        self.finish_workflows(conn, cancel).await
    }

    /// The workflows whose parent is one of these.
    ///
    /// Generic over the element type so a caller can pass `&[String]` from a frontier or
    /// `&[&str]` from a borrowed seed without cloning either. The only copy is the vector of
    /// pointers the driver needs to encode a `text[]`.
    async fn direct_children<S>(
        &self,
        conn: &mut sqlx::PgConnection,
        workflow_ids: &[S],
    ) -> Result<Vec<String>, Error>
    where
        S: AsRef<str> + Sync,
    {
        let workflow_table = &self.tables.workflow_status;
        let ids: Vec<&str> = workflow_ids.iter().map(AsRef::as_ref).collect();
        let children: Vec<String> = sqlx::query_scalar(AssertSqlSafe(format!(
            "SELECT workflow_uuid FROM {workflow_table} WHERE parent_workflow_id = ANY($1)"
        )))
        .bind(ids)
        .fetch_all(&mut *conn)
        .await?;
        Ok(children)
    }

    /// Every descendant of `workflow_id`, level by level, on `conn`: the walk behind
    /// [`get_workflow_children`](SystemDatabase::get_workflow_children).
    async fn descendants_on(
        &self,
        conn: &mut sqlx::PgConnection,
        workflow_id: &str,
    ) -> Result<Vec<String>, Error> {
        // `descendants` owns every id and the frontier is a *range* into it, because each level
        // is appended in order — so an id is allocated twice, once by the driver and once for the
        // dedup set, rather than three times. The root is excluded by comparison rather than by
        // seeding `seen` with a copy of it, which also states the contract: a workflow is not its
        // own descendant.
        let mut seen = std::collections::HashSet::new();
        let mut descendants: Vec<String> = Vec::new();
        let mut absorb = |into: &mut Vec<String>, children: Vec<String>| {
            for child in children {
                if child != workflow_id && seen.insert(child.clone()) {
                    into.push(child);
                }
            }
        };

        absorb(
            &mut descendants,
            self.direct_children(conn, &[workflow_id]).await?,
        );

        // Level by level. Terminates because `seen` only grows, so a cycle — which the data
        // should not contain — stops rather than looping.
        let mut start = 0;
        while start < descendants.len() {
            let end = descendants.len();
            let children = self.direct_children(conn, &descendants[start..end]).await?;
            start = end;
            absorb(&mut descendants, children);
        }
        Ok(descendants)
    }
}

/// Every column of `operation_outputs` [`step_from_row`] reads, except `workflow_uuid`.
///
/// The workflow id is left out because every caller already has it as a parameter, and because
/// `check_step` joins this table against `workflow_status`, where selecting both tables'
/// `workflow_uuid` would be ambiguous.
const STEP_COLUMNS: &str = "function_id, function_name, \
     child_workflow_id, serialization, started_at_epoch_ms, completed_at_epoch_ms";

/// A step's payload columns, on the same terms as [`workflow_payloads`].
fn step_payloads(load_output: bool) -> &'static str {
    if load_output {
        "output, error"
    } else {
        "NULL::text AS output, NULL::text AS error"
    }
}

/// The statement that lists a workflow's steps, in step order.
///
/// Built here rather than inline so a test can check what is sent: with `load_output` off it must
/// not read the payload columns at all, which is the whole saving.
fn step_listing_query(
    steps_table: &str,
    workflow_id: &str,
    load_output: bool,
    limit: Option<i64>,
    offset: Option<i64>,
) -> sqlx::QueryBuilder<sqlx::Postgres> {
    let mut q = sqlx::QueryBuilder::<sqlx::Postgres>::new("SELECT ");
    q.push(STEP_COLUMNS)
        .push(", ")
        .push(step_payloads(load_output))
        .push(" FROM ")
        .push(steps_table)
        // `function_id` is the step order, so ordering by it replays the workflow.
        .push(" WHERE workflow_uuid = ")
        .push_bind(workflow_id)
        .push(" ORDER BY function_id");
    if let Some(limit) = limit {
        q.push(" LIMIT ").push_bind(limit);
    }
    if let Some(offset) = offset {
        q.push(" OFFSET ").push_bind(offset);
    }
    q
}

/// The same columns qualified for a join, derived from [`STEP_COLUMNS`] so the two cannot drift.
///
/// `output`, `error`, and `started_at_epoch_ms` exist on *both* tables, so the qualification is
/// required rather than tidiness.
fn qualified_step_columns(alias: &str) -> String {
    // Payloads included: the replay check always loads them.
    format!("{STEP_COLUMNS}, {}", step_payloads(true))
        .split(',')
        .map(|c| format!("{alias}.{}", c.trim()))
        .collect::<Vec<_>>()
        .join(", ")
}

/// A blocking read's replay of its own step: the failure it recorded, or else what it found, under
/// the format it was found in.
fn replayed_read(
    step: StepRecord,
    caller: StepCaller<'_>,
    step_name: &str,
) -> Result<Option<EncodedValue>, Error> {
    match PostgresSystemDatabase::replayed_error(&step, caller, step_name) {
        Some(recorded) => Err(recorded),
        None => Ok(step.output.map(|value| EncodedValue {
            value,
            serialization: step.serialization,
        })),
    }
}

fn step_from_row(row: &sqlx::postgres::PgRow, workflow_id: &str) -> Result<StepRecord, Error> {
    Ok(StepRecord {
        workflow_id: workflow_id.to_owned(),
        step_id: row.try_get("function_id")?,
        step_name: row.try_get("function_name")?,
        output: row.try_get("output")?,
        error: row.try_get("error")?,
        child_workflow_id: row.try_get("child_workflow_id")?,
        serialization: row.try_get("serialization")?,
        started_at: row
            .try_get::<Option<i64>, _>("started_at_epoch_ms")?
            .map(Timestamp::from_epoch_ms),
        completed_at: row
            .try_get::<Option<i64>, _>("completed_at_epoch_ms")?
            .map(Timestamp::from_epoch_ms),
    })
}

impl PostgresSystemDatabase {
    /// [`record_sleep`](SystemDatabase::record_sleep), for both kinds of caller.
    ///
    /// The deadline a blocking read registers is the same checkpoint — same step name, same
    /// recorded wake time, same replay — differing in the `completed_at` it is stamped with, and
    /// [`SleepKind`] says why that is a distinction worth making.
    async fn checkpoint_sleep(
        &self,
        workflow_id: &str,
        step_id: i32,
        duration: Duration,
        kind: SleepKind<'_>,
        owner_xid: &str,
    ) -> Result<WakeTime, Error> {
        let pool = &self.pool;
        // **Taken on the first attempt and kept for the rest**: the database's clock as the first
        // owner check read it, and the wake time computed from it. The wake time is what a replay
        // must agree on, so re-reading the clock per attempt would push it further out each time;
        // and it is on the database's clock because the executor that replays it after a recovery
        // may be another host, whose own clock is not this one's.
        //
        // The refusal is computed with it, and so before any write. A sleep whose wake time cannot
        // be stored is refused: the caller asked to be woken at an instant this layer cannot
        // record, and recording a different one would wake it at the wrong time on every replay. A
        // deadline is different, because it bounds a wait rather than being the wait: one too far
        // out to store is one that never elapses, which is what the caller asked for, so it is held
        // at the largest instant there is — the same answer `get_event` gives outside a workflow,
        // where no deadline is recorded at all.
        //
        // **The refusal is held until the record has been looked for.** Whether the sum fits
        // depends on the clock, so a replay must not decide it again: a sleep the first run
        // recorded wakes at its recorded instant, or is refused as it was, whatever
        // `now + duration` would be today.
        let first: OnceLock<(Timestamp, Result<Timestamp, Error>)> = OnceLock::new();
        let first = &first;

        with_retry(&self.retry_plan, "checkpoint_sleep", move || async move {
            // A transaction for the owner check, which locks the workflow's row until the record
            // commits; the record itself is the only write, and the wake time its output.
            let mut conn = pool.begin().await?;
            let clock = self
                .check_owner_on(
                    &mut conn,
                    WorkflowOwner {
                        workflow_id,
                        owner_xid,
                    },
                )
                .await?;
            test_hook!(crate::test_hooks::points::CHECKPOINT_SLEEP, workflow_id)?;
            let (started_at, wake_at) = first.get_or_init(|| {
                let started_at = clock.now();
                let wake_at = match kind {
                    SleepKind::Durable(_) => started_at.try_add("duration", duration),
                    SleepKind::Deadline => Ok(started_at
                        .checked_add(duration)
                        .unwrap_or(Timestamp::from_epoch_ms(i64::MAX))),
                };
                (started_at, wake_at)
            });
            let started_at = *started_at;
            let answer = |at: Timestamp| WakeTime { at, clock };

            // A replay wakes at the *original* instant. Starting the clock again would make a
            // workflow that crashed fifty minutes into an hour sleep another full hour.
            if let Some(step) = self
                .check_step_on(&mut conn, workflow_id, step_id, step_names::SLEEP)
                .await?
            {
                tracing::debug!(workflow_id, step_id, "replaying sleep");
                return Ok(replayed_sleep(&step, kind, workflow_id, step_id, owner_xid).map(answer));
            }
            tracing::debug!(
                workflow_id,
                step_id,
                duration_ms = duration.as_millis(),
                "running sleep"
            );

            // Only a first run reaches here, so only a first run decides the refusal. It is
            // recorded in the sleep's place, so a replay reads it back rather than deciding again
            // against a later clock, which could let through the sleep this run refused.
            let encoded: EncodedValue;
            // What the sleep answers with in place of its refusal, if the codec refused that.
            let mut stand_in = None;
            let (outcome, completed_at) = match (wake_at, kind) {
                (Ok(wake_at), kind) => {
                    // The one value this layer writes and reads back on its own, so it is stored
                    // as portable JSON whatever the workflow's format or the caller's
                    // `StepCodec`: the wake time is a plain number this function reads back
                    // itself, so it is stored legibly rather than in whatever the application
                    // chose. A refusal, below, is recorded in the caller's codec, as any step's
                    // error is.
                    encoded = EncodedValue {
                        value: wake_at.as_epoch_ms().to_string(),
                        serialization: Some(PORTABLE_JSON.to_owned()),
                    };
                    // A sleep is stamped complete at its wake time, which is in the future — so
                    // the step's recorded duration is the sleep. A deadline is stamped now,
                    // because the caller registering it usually returns long before it. Both are
                    // fixed by the first attempt, since `completed_at` is also the token that
                    // recognises this caller's own write after a lost acknowledgement.
                    let completed_at = match kind {
                        SleepKind::Durable(_) => *wake_at,
                        SleepKind::Deadline => started_at,
                    };
                    (Outcome::Output(Some(&encoded.value)), completed_at)
                }
                (Err(refusal), SleepKind::Durable(codec)) => {
                    (encoded, stand_in) = encode_step_error(
                        workflow_id,
                        step_id,
                        step_names::SLEEP,
                        codec,
                        refusal,
                        ErrorRecord::Plain,
                    )?;
                    (Outcome::Error(&encoded.value), started_at)
                }
                // A deadline too far out is held at the largest instant above, never refused.
                (Err(refusal), SleepKind::Deadline) => return Ok(Err(refusal.clone())),
            };
            match self
                .record_step_on(
                    &mut conn,
                    workflow_id,
                    step_id,
                    step_names::SLEEP,
                    outcome,
                    encoded.serialization.as_deref(),
                    Some(StepTiming {
                        started_at,
                        completed_at,
                    }),
                    None,
                )
                .await
            {
                Ok(()) => {
                    conn.commit().await?;
                    Ok(match stand_in {
                        Some(stand_in) => Err(stand_in),
                        None => wake_at.clone().map(answer),
                    })
                }
                // The sleep was recorded between our check and our write. Its answer is the one
                // every replay must agree on, so adopt it rather than returning ours.
                Err(Error::StepNondeterminism { .. }) => {
                    let step = self
                        .check_step_on(&mut conn, workflow_id, step_id, step_names::SLEEP)
                        .await?
                        .ok_or_else(|| {
                            Error::Malformed(
                                "sleep reported as recorded but cannot be read back".to_owned(),
                            )
                        })?;
                    Ok(replayed_sleep(&step, kind, workflow_id, step_id, owner_xid).map(answer))
                }
                Err(e) => Err(e),
            }
        })
        .await
        // Every failure out here is of the sleep's checkpoint, which is all a sleep does: it never
        // reads as the sleep's answer. The answer inside, a replayed sleep's record included, is
        // left as it is, so one this build cannot read still ends the workflow `ERROR`.
        .map_err(Error::unrecorded)?
    }
}

impl PostgresSystemDatabase {
    /// Works out each workflow's start step from its own recorded history.
    ///
    /// One query for the batch, grouped by workflow. Every workflow must contribute a row: a
    /// workflow with no steps produces none, and forking it from "the last step" would silently
    /// mean "from the beginning" — a different request from the one made.
    ///
    /// `aggregate` is the SQL that picks the step, and `named` narrows to one step name. Both
    /// come from the caller's match on [`ForkPoint`], which is where [`ForkPoint::Step`] is
    /// answered — it supplies the step id outright, so there is nothing to look up.
    ///
    /// Takes the caller's connection, and does not retry on its own: it runs inside the
    /// transaction that writes the forks, so that a fork resolved from a workflow's history and
    /// the forks written from it come from one snapshot — and so that a replay never runs it at
    /// all, the recorded ids being the whole answer.
    async fn resolve_fork_points_on(
        &self,
        conn: &mut sqlx::PgConnection,
        workflow_ids: &[&str],
        aggregate: &str,
        named: Option<&str>,
    ) -> Result<Vec<i32>, Error> {
        let steps_table = self.tables.operation_outputs.as_str();

        let filter = if named.is_some() {
            " AND function_name = $2"
        } else {
            ""
        };

        let sql = format!(
            "SELECT workflow_uuid, {aggregate} AS start_step FROM {steps_table} \
             WHERE workflow_uuid = ANY($1){filter} GROUP BY workflow_uuid"
        );
        let mut query = sqlx::query_as(AssertSqlSafe(sql)).bind(workflow_ids);
        if let Some(name) = named {
            query = query.bind(name);
        }
        let rows: Vec<(String, i32)> = query.fetch_all(&mut *conn).await?;

        // Back into the caller's order, which `GROUP BY` does not preserve, reporting anything
        // that produced no row. One pass over the ids, so a workflow is either a start step or a
        // complaint and there is no third case to assert about.
        let resolved: HashMap<&str, i32> =
            rows.iter().map(|(id, step)| (id.as_str(), *step)).collect();
        let mut start_steps = Vec::with_capacity(workflow_ids.len());
        let mut missing = Vec::new();
        for id in workflow_ids {
            match resolved.get(id) {
                Some(&step) => start_steps.push(step),
                None => missing.push((*id).to_owned()),
            }
        }
        if !missing.is_empty() {
            return Err(Error::NoForkPoint {
                workflow_ids: missing,
                step_name: named.map(str::to_owned),
            });
        }

        Ok(start_steps)
    }
}

impl PostgresSystemDatabase {
    /// Wakes `SUSPENDED` receivers waiting on one of `topics`, in the message's transaction: a
    /// `delay_until_epoch_ms` of 0 makes them due again. Destinations x topics, so a batch may wake
    /// a receiver spuriously; its replayed receive finds nothing and suspends again. Status is
    /// tested in `SET`, not `WHERE`, so the planner cannot scan `idx_workflow_status_suspended`.
    async fn wake_suspended_receivers(
        &self,
        conn: &mut sqlx::PgConnection,
        destinations: &[&str],
        topics: &[&str],
    ) -> Result<(), Error> {
        if destinations.is_empty() {
            return Ok(());
        }
        let mut destinations = destinations.to_vec();
        destinations.sort_unstable();
        destinations.dedup();
        let mut topics = topics.to_vec();
        topics.sort_unstable();
        topics.dedup();
        let table = self.tables.workflow_status.as_str();
        sqlx::query(AssertSqlSafe(format!(
            "UPDATE {table} \
             SET delay_until_epoch_ms = \
                 CASE WHEN status = 'SUSPENDED' THEN 0 ELSE delay_until_epoch_ms END \
             WHERE workflow_uuid = ANY($1::text[]) AND suspend_key = ANY($2::text[])"
        )))
        .bind(&destinations)
        .bind(&topics)
        .execute(conn)
        .await?;
        Ok(())
    }

    /// Runs `write`, which moves workflows to a terminal status and returns
    /// [`FINISHED_RETURNING`], on `conn`, then wakes the workflows suspended awaiting their
    /// results. Returns the ids it moved.
    ///
    /// The caller runs it in a transaction, so the wake commits with the write that warrants it.
    async fn finish_workflows(
        &self,
        conn: &mut sqlx::PgConnection,
        write: sqlx::query::Query<'_, sqlx::Postgres, sqlx::postgres::PgArguments>,
    ) -> Result<Vec<String>, Error> {
        let finished = write
            .fetch_all(&mut *conn)
            .await?
            .iter()
            .map(finished_from_row)
            .collect::<Result<Vec<_>, _>>()?;
        self.wake_result_waiters(conn, &finished).await?;
        Ok(finished.into_iter().map(|f| f.workflow_id).collect())
    }

    /// Wakes the workflows `SUSPENDED` awaiting the results of `finished`, in the transaction
    /// that finished them: a `delay_until_epoch_ms` of 0 makes a waiter due again.
    ///
    /// A listed waiter is woken only while it is `SUSPENDED` under the result key of a workflow
    /// that lists it, or under the wait-first key. That key names no workflows, so a waiter that
    /// has moved on to the first of another set is woken too: spuriously, as it replays its wait
    /// and suspends again. Any other waiter that has moved on keeps its delay.
    ///
    /// One statement per finished workflow that lists waiters, since each is awaited under its own
    /// key.
    ///
    /// The status and key are tested in `SET`, and `WHERE` matches on the id alone. At `READ
    /// COMMITTED`, a row whose version in the statement's snapshot fails `WHERE` is skipped and
    /// never looked at again, while a row that passes it but was changed by a writer committing
    /// after the snapshot is re-read once that writer commits, and `SET` is computed on the
    /// newest version. With the test in `WHERE`, a waiter that suspended after the snapshot would
    /// be skipped. Here the snapshot is taken after the finish has locked the rows it finished,
    /// and a waiter lists itself and suspends in one transaction holding the row it awaits, so a
    /// waiter `RETURNING` saw has already committed; the test in `SET` keeps the wake right
    /// whenever the snapshot is taken all the same. It also makes the statement probe the primary
    /// key rather than scan `idx_workflow_status_suspended`.
    ///
    /// No waiter is missed: one that lists itself after the finish took the row it awaits waits
    /// for this transaction, and then finds the workflow finished. On CockroachDB, at
    /// `SERIALIZABLE`, the two may instead conflict on the awaited row, and the one retried finds
    /// the other. A finish and a waiter listing
    /// itself both take the awaited row before the waiter's, so they cannot deadlock. Two finishes
    /// can, when one holds a row the other wakes: a cancel cascade holds a parent awaiting its
    /// child when it takes the child, while the child's own finish holds the child when it wakes
    /// the parent. Two batch finishes that share waiters can too, since neither takes the waiters
    /// in any set order. The deadlock is retried, as any is.
    async fn wake_result_waiters(
        &self,
        conn: &mut sqlx::PgConnection,
        finished: &[Finished],
    ) -> Result<(), Error> {
        let table = self.tables.workflow_status.as_str();
        let wake = format!(
            "UPDATE {table} \
             SET delay_until_epoch_ms = \
                 CASE WHEN status = 'SUSPENDED' \
                       AND (suspend_key = $2 OR suspend_key = '{WAIT_FIRST_SUSPEND_KEY}') \
                      THEN 0 ELSE delay_until_epoch_ms END \
             WHERE workflow_uuid = ANY($1::text[])"
        );
        for finished in finished.iter().filter(|f| !f.result_waiter_ids.is_empty()) {
            sqlx::query(AssertSqlSafe(wake.as_str()))
                .bind(&finished.result_waiter_ids)
                .bind(result_suspend_key(&finished.workflow_id))
                .execute(&mut *conn)
                .await?;
        }
        Ok(())
    }

    /// Every workflow recursively forked from each root, as `root -> descendants`.
    ///
    /// Takes a connection rather than the pool because the answer has to be consistent with the
    /// write that uses it: a fork created between resolving the set and inserting the rows would
    /// otherwise miss the message it should have received.
    ///
    /// Level by level over the whole set of roots at once, as [`Self::direct_children`] does for
    /// the parent/child forest — one query per level of the forest, not per root. The adjacency
    /// is accumulated first and each root's descendants read out of it afterwards, because two
    /// roots can share a subtree and walking per root would visit it twice.
    async fn descendant_forks(
        conn: &mut sqlx::PgConnection,
        table: &str,
        roots: &[&str],
    ) -> Result<HashMap<String, Vec<String>>, Error> {
        let mut children: HashMap<String, Vec<String>> = HashMap::new();
        let mut seen: HashSet<String> = roots.iter().map(|r| (*r).to_owned()).collect();
        let mut frontier: Vec<String> = seen.iter().cloned().collect();

        while !frontier.is_empty() {
            let borrowed: Vec<&str> = frontier.iter().map(String::as_str).collect();
            let rows: Vec<(String, String)> = sqlx::query_as(AssertSqlSafe(format!(
                "SELECT workflow_uuid, forked_from FROM {table} \
                 WHERE forked_from = ANY($1) AND forked_from IS NOT NULL"
            )))
            .bind(&borrowed)
            .fetch_all(&mut *conn)
            .await?;

            let mut next = Vec::new();
            for (forked_id, forked_from) in rows {
                children
                    .entry(forked_from)
                    .or_default()
                    .push(forked_id.clone());
                // `seen` only grows, so a cycle — which the data should not contain — stops here
                // rather than looping.
                if seen.insert(forked_id.clone()) {
                    next.push(forked_id);
                }
            }
            frontier = next;
        }

        let mut descendants = HashMap::new();
        for root in roots {
            if descendants.contains_key(*root) {
                continue;
            }
            // A set, so revisiting a node shared by two subtrees costs a hash rather than a
            // scan of everything found so far. `children` stays a `Vec` because its values
            // cannot repeat: an id enters the frontier only once, so each edge is read once.
            let mut found: HashSet<&str> = HashSet::new();
            let mut stack: Vec<&str> = children
                .get(*root)
                .map(|c| c.iter().map(String::as_str).collect())
                .unwrap_or_default();
            while let Some(node) = stack.pop() {
                // A workflow is not its own descendant, stated by comparison rather than by
                // seeding the set with the root.
                if node != *root
                    && found.insert(node)
                    && let Some(grandchildren) = children.get(node)
                {
                    stack.extend(grandchildren.iter().map(String::as_str));
                }
            }
            // Sorted so a caller sees the same order whatever the walk happened to take.
            let mut found: Vec<String> = found.into_iter().map(str::to_owned).collect();
            found.sort();
            descendants.insert((*root).to_owned(), found);
        }
        Ok(descendants)
    }
}

impl PostgresSystemDatabase {
    /// Re-owns a table's rows in half-open key ranges, returning how many moved.
    ///
    /// **Ranges, not `LIMIT`.** A `LIMIT` walks past every row already moved on each pass, turning
    /// a long history into quadratic work, and collecting the keys into an `IN` list plans as a
    /// whole-table hash join. A watermark on the key column reads each row once.
    ///
    /// Two details carry the correctness. The bound is the `batch_size`-th **distinct** key, so a
    /// workflow's steps are never split across two batches. And the final pass — the one that finds
    /// no bound because fewer than a batch remains — **applies no bounds at all**, so rows that
    /// appeared below the watermark while the rename ran still move.
    ///
    /// Every statement is an idempotent re-own, so a run that fails partway can simply be repeated.
    async fn rename_application_in_batches(
        &self,
        table: &str,
        source: RenameFrom<'_>,
        new_name: &str,
        batching: RenameBatching,
    ) -> Result<u64, Error> {
        // Both `workflow_status` and `operation_outputs` tables range over `workflow_uuid`.
        let key_column = "workflow_uuid";
        // `$1` is the new name in the updates, so the source lands on `$2`; the bare `SELECT` below
        // has no new name to bind and starts at `$1`.
        let update_predicate = rename_source_predicate(source, 2);
        let select_predicate = rename_source_predicate(source, 1);
        let update_predicate = update_predicate.as_str();
        let select_predicate = select_predicate.as_str();
        let renamed_from = source.application();
        let pool = &self.pool;

        let RenameBatching::Batched(batch_size) = batching else {
            return with_retry(&self.retry_plan, "rename_rows", move || async move {
                let moved = sqlx::query(AssertSqlSafe(format!(
                    "UPDATE {table} SET application_name = $1 WHERE {update_predicate}"
                )))
                .bind(new_name)
                .bind(renamed_from)
                .execute(pool)
                .await?
                .rows_affected();
                Ok(moved)
            })
            .await;
        };

        // `COALESCE($n, '')` collapses the missing-lower-bound case rather than omitting the
        // clause, leaving one select shape and two update shapes — each with a fixed parameter
        // count, so the bind list cannot drift out of step with the SQL.
        //
        // The `batch_size`-th distinct key bounds each range, inclusively. The offset is one less
        // because `OFFSET` counts from zero, and `DISTINCT` is what keeps one workflow's steps
        // inside a single batch. It is interpolated rather than bound, alone among the values here:
        // a `u32` renders as digits and nothing else, and a literal offset is one the planner can
        // see.
        let select_bound = format!(
            "SELECT DISTINCT {key_column} FROM {table} \
             WHERE {select_predicate} AND {key_column} > COALESCE($2, '') \
             ORDER BY {key_column} LIMIT 1 OFFSET {}",
            batch_size - 1
        );
        // Two update shapes rather than one with nullable bounds, because an upper bound the
        // planner cannot resolve costs as much as a missing lower one: with both bounds bare this
        // is an index range, with either wrapped in a null test it degrades to a scan. Each carries
        // exactly the parameters it names.
        let update_range = format!(
            "UPDATE {table} SET application_name = $1 \
             WHERE {update_predicate} \
               AND {key_column} > COALESCE($3, '') AND {key_column} <= $4"
        );
        // The last pass applies no bounds at all, so rows written below the watermark since the
        // rename began are picked up rather than skipped.
        let update_rest =
            format!("UPDATE {table} SET application_name = $1 WHERE {update_predicate}");
        let select_bound = select_bound.as_str();
        let update_range = update_range.as_str();
        let update_rest = update_rest.as_str();

        let mut total = 0;
        let mut watermark: Option<String> = None;
        loop {
            let above = watermark.clone();
            let (moved, upper) = with_retry(&self.retry_plan, "rename_row_batch", || {
                let above = above.clone();
                async move {
                    let upper: Option<String> = sqlx::query_scalar(AssertSqlSafe(select_bound))
                        .bind(renamed_from)
                        .bind(above.as_deref())
                        .fetch_optional(pool)
                        .await?
                        .flatten();

                    let moved = match &upper {
                        Some(upper) => sqlx::query(AssertSqlSafe(update_range))
                            .bind(new_name)
                            .bind(renamed_from)
                            .bind(above.as_deref())
                            .bind(upper.as_str()),
                        None => sqlx::query(AssertSqlSafe(update_rest))
                            .bind(new_name)
                            .bind(renamed_from),
                    }
                    .execute(pool)
                    .await?
                    .rows_affected();
                    Ok((moved, upper))
                }
            })
            .await?;

            total += moved;
            match upper {
                // Fewer than a full batch remained, so that statement took the rest.
                None => return Ok(total),
                Some(upper) => watermark = Some(upper),
            }
        }
    }
}

impl PostgresSystemDatabase {
    /// Records `error` as the outcome of `caller`'s step, encoded by its codec: the record of a
    /// failed send, or of a failed child start keyed as [`ErrorRecord::ChildStart`], which goes in
    /// on its own since the failed write left nothing behind.
    ///
    /// Through [`record_step`](SystemDatabase::record_step), so the write is retried, holds the
    /// owner check, and recognises its own earlier attempt by `timing`'s completion. A failure to
    /// record it is returned instead, and nothing is recorded.
    ///
    /// An error the codec refuses is recorded as a stand-in, as [`encode_step_error`] describes,
    /// and the stand-in is returned for the call to answer with in the error's place. Otherwise
    /// `None`.
    async fn record_step_error(
        &self,
        caller: StepCaller<'_>,
        step_name: &str,
        error: &Error,
        record: ErrorRecord,
        timing: StepTiming,
    ) -> Result<Option<Error>, Error> {
        let StepCaller {
            workflow_id,
            step_id,
            codec,
            owner_xid,
        } = caller;
        let (recorded, stand_in) =
            encode_step_error(workflow_id, step_id, step_name, codec, error, record)?;
        self.record_step(
            workflow_id,
            step_id,
            step_name,
            Outcome::Error(&recorded.value),
            recorded.serialization.as_deref(),
            Some(timing),
            owner_xid,
        )
        .await?;
        Ok(stand_in)
    }

    /// What a recorded call returns for `failed`, the failure that ended its last attempt: the
    /// tail a durable primitive's failure goes through.
    ///
    /// - **A failure of the call's own work is its answer**, recorded at `caller`'s step so a
    ///   replay returns it too, when [`should_record`](Error::should_record) accepts it. The
    ///   transaction that met it rolled back, so the record goes in on its own, and the error
    ///   comes back, or the stand-in recorded in its place. A failure to record it comes back
    ///   instead, as [`Error::Unrecorded`].
    /// - **A failure of the checkpoint around the work** — the owner check, the replay check, the
    ///   step record, the commit — has nothing recorded for it, and comes back as
    ///   [`Error::Unrecorded`] when it would otherwise read as the answer.
    /// - **A transient failure or a signal** comes back as it is, either way.
    ///
    /// `in_work` says which side of that line the failure fell on: the call sets it while its work
    /// runs, and clears it before and after. `started_at` is when the call began.
    async fn answer_failure(
        &self,
        caller: StepCaller<'_>,
        step_name: &str,
        failed: Error,
        in_work: bool,
        started_at: Timestamp,
    ) -> Error {
        if !in_work {
            return failed.unrecorded();
        }
        if !failed.should_record() {
            return failed;
        }
        // Read once, outside the retry inside the record, so a retried write carries the same
        // completion time and is recognised as this call's own.
        let timing = StepTiming {
            started_at,
            completed_at: Timestamp::now(),
        };
        match self
            .record_step_error(caller, step_name, &failed, ErrorRecord::Plain, timing)
            .await
        {
            Ok(stand_in) => {
                tracing::debug!(
                    workflow_id = caller.workflow_id,
                    step_id = caller.step_id,
                    step_name,
                    error = %failed,
                    "the call failed; the replay returns the same error"
                );
                stand_in.unwrap_or(failed)
            }
            Err(record_error) => record_error.unrecorded(),
        }
    }

    /// The error a replay of `caller`'s step returns, if the step recorded one: the error, or the
    /// failure to read it, which every replay meets the same way and so is the answer too.
    fn replayed_error(step: &StepRecord, caller: StepCaller<'_>, step_name: &str) -> Option<Error> {
        step.error.as_deref().map(|recorded| {
            decode_step_value::<Error>(step, recorded, caller, step_name, "an error")
                .unwrap_or_else(|unreadable| unreadable)
        })
    }

    /// Whether the row `init_workflow` met is a child `caller`'s parent started at a step it no
    /// longer records: one a rewind left behind, which the replayed parent adopts.
    ///
    /// A record at the caller's own step is this start's, written by an adoption whose commit
    /// acknowledgement was lost, so it does not count: the retry adopts again, idempotently.
    async fn is_rewound_child(
        &self,
        tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
        caller: Option<InitWorkflowCaller<'_>>,
        row: &sqlx::postgres::PgRow,
        workflow_id: &str,
    ) -> Result<bool, Error> {
        let Some(caller) = caller else {
            return Ok(false);
        };
        let stored_parent: Option<String> = row.try_get("parent_workflow_id")?;
        if stored_parent.as_deref() != Some(caller.parent_workflow_id) {
            return Ok(false);
        }
        let steps_table = self.tables.operation_outputs.as_str();
        // `EXISTS`, a boolean on both backends: a bare `SELECT 1` is `INT4` on PostgreSQL and
        // `INT8` on CockroachDB.
        let recorded: bool = sqlx::query_scalar(AssertSqlSafe(format!(
            "SELECT EXISTS (SELECT 1 FROM {steps_table} \
             WHERE workflow_uuid = $1 AND child_workflow_id = $2 AND function_id <> $3)"
        )))
        .bind(caller.parent_workflow_id)
        .bind(workflow_id)
        .bind(caller.step_id)
        .fetch_one(&mut **tx)
        .await?;
        Ok(!recorded)
    }

    /// The insert behind [`init_workflow`](SystemDatabase::init_workflow), presenting
    /// `creator_xid` as the call's creator token.
    ///
    /// **A failed start is the start's answer**, and recorded at the parent's step so a replay gets
    /// it too, when [`InitWorkflowCaller::records`] says so and the failure is the start's own
    /// work's: the insert, the reads of the row it returns, the refusals, and the input. The rest
    /// is the parent's checkpoint, recorded as one: its owner check, the record of the child, and
    /// the commit. A failure of those has no checkpoint to record, and is returned as it is. An
    /// argument refused before the transaction opens is not recorded either, since a replay
    /// refuses it the same.
    async fn insert_workflow(
        &self,
        workflow: &NewWorkflow<'_>,
        parent: Option<InitWorkflowParent<'_>>,
        reuse_policy: WorkflowIdReusePolicy,
        creator_xid: &str,
    ) -> Result<WorkflowInitResult, Error> {
        workflow.validate()?;
        if let Some(InitWorkflowParent::Id("")) = parent {
            return Err(Error::InvalidInput {
                field: "parent_workflow_id".into(),
                detail: "must be absent rather than empty".to_owned(),
            });
        }
        let parent_workflow_id = parent.map(|parent| parent.workflow_id());
        // The parent whose step this insert records, if any.
        let caller = parent.and_then(|parent| parent.caller());
        let workflow_table = &self.tables.workflow_status;
        // Derived, never supplied: a caller cannot enqueue a workflow and label it SUCCESS.
        let initial_status = workflow.initial_status();
        // A queued workflow is not running, so it starts with no attempt counted against it.
        let queued = matches!(
            initial_status,
            WorkflowState::Enqueued | WorkflowState::Delayed
        );
        let initial_status = &initial_status;
        let initial_attempts = i64::from(!queued);
        // Everything below is generated **outside** the retry, and that is the whole reason the
        // retry is a wrapper rather than a loop around the statement.
        // `created_at` and `updated_at` come from the database clock, inside the statement. The
        // input row's `retention_timestamp` comes from its column default, which reads the same
        // clock at the input's own statement, so it is at or after `created_at`. A retention sweep
        // run by any executor sharing this database relies on that: a payload stamped before its
        // workflow's `created_at` can be swept while the workflow is live, and a process clock
        // running ahead of the database's would do exactly that. A retry re-reads `now()`, which
        // only moves the stamps later, and later is safe. A deadline the insert computes from a
        // timeout is read the same way, so a retried insert starts the budget when it lands, which
        // is also when the workflow can first start.
        //
        // The delay and the debounce deadline are read the same way, for the same reason and one
        // more: the release sweep compares them against the database clock, so resolving them on
        // any other clock would move the release by the skew between the two. A retry happens only
        // when the earlier attempt did not commit (a lost acknowledgement finds the row and takes
        // the conflict arm, which writes nothing), so a delay counted from the attempt that lands
        // is counted from when the row exists. Both saturate; see `now_ms_plus_sql`.
        //
        // `validate` has already refused a duration too long to store as milliseconds.
        let to_ms = |field, duration: Option<Duration>| {
            duration.map(|d| duration_to_ms(field, d)).transpose()
        };
        let timeout_ms = to_ms("timeout", workflow.timeout)?;
        let delay_ms = to_ms("delay", workflow.delay)?;
        let debounce_timeout_ms = to_ms("debounce_timeout", workflow.debounce_timeout)?;

        // Shared references only, so each attempt's future borrows the method rather than the
        // closure. See `with_retry`.
        let (workflow_table, input_table, pool) = (
            workflow_table.as_str(),
            self.tables.workflow_input.as_str(),
            &self.pool,
        );

        // Whether the attempt that ended the retry failed in the start's own work, rather than in
        // the parent's checkpoint around it. Each attempt clears it first, so it speaks of the
        // last attempt only.
        let in_work = AtomicBool::new(false);
        let in_work = &in_work;
        let started = with_retry(&self.retry_plan, "init_workflow", move || async move {
            in_work.store(false, Ordering::Relaxed);
            // **A transaction, because the caller's record has to land with the row.**
            //
            // That is the one thing the `INSERT .. ON CONFLICT .. RETURNING` below cannot do on
            // its own, and it costs something: a creation with no caller — a root start, every
            // enqueue — pays a begin and a commit around one statement.
            // Opened unconditionally even so, because the two paths would otherwise differ in what
            // a failure part-way leaves behind, which is a seam nobody would remember when reading
            // either.
            let mut tx = pool.begin().await?;
            // A start from inside a workflow is a write of that workflow's, so its execution must
            // still own it; checked first, so a stale parent creates no child.
            if let Some(caller) = caller {
                self.check_owner_on(
                    &mut tx,
                    WorkflowOwner {
                        workflow_id: caller.parent_workflow_id,
                        owner_xid: caller.owner_xid,
                    },
                )
                .await?;
            }
            in_work.store(true, Ordering::Relaxed);
            test_hook!(crate::test_hooks::points::INIT_WORKFLOW, workflow.workflow_id)?;

            // Every column a creation sets, the two debounce columns included. Columns absent
            // from it are absent deliberately: `started_at`, `completed_at`, `forked_from`,
            // `was_forked_from`, and `rate_limited` are written by execution, forking, and the
            // rate limiter — never at creation. The legacy payload
            // columns, `inputs`, `output` and `error`, are never written at all: the input goes to
            // `workflow_input` below, and the outcome to `workflow_output`.
            //
            // **Two tokens, two roles.** `creator_xid` names the attempt that inserted the row and
            // never changes; it is how a start that finds the row already there tells its own
            // retried insert from another caller's. `owner_xid` names the execution that owns the
            // workflow now: this attempt, for a row it inserts `PENDING` and so runs at once, and
            // nobody for a queued or delayed one, until a dequeue's claim writes its own token.
            //
            // **The conflict arm changes nothing.** It exists so `RETURNING` reports the row
            // that was already there; whoever holds it keeps it, its attempt count and its
            // executor.
            //
            // The deadline saturates rather than overflowing; see `now_ms_plus_sql`. The cast
            // fixes the parameter's type for the arithmetic on both backends.
            //
            // The release is the delay from now, capped at the debounce deadline. Every `now()`
            // in the statement is one reading, so a delay longer than the debounce timeout lands
            // on the deadline exactly. Both are known non-NULL in the `LEAST` arm, which keeps it
            // clear of the backends' different treatment of a NULL argument.
            let deadline_from_timeout = now_ms_plus_sql("$18::bigint");
            let delay_until = now_ms_plus_sql("$10::bigint");
            let debounce_deadline = now_ms_plus_sql("$25::bigint");
            let row = sqlx::query(AssertSqlSafe(format!(
                "INSERT INTO {workflow_table} (workflow_uuid, status, \
                 name, class_name, config_name, \
                 queue_name, deduplication_id, priority, queue_partition_key, delay_until_epoch_ms, \
                 authenticated_user, assumed_role, authenticated_roles, \
                 executor_id, application_version, application_id, \
                 created_at, updated_at, recovery_attempts, \
                 workflow_timeout_ms, workflow_deadline_epoch_ms, \
                 parent_workflow_id, owner_xid, serialization, attributes, schedule_name, \
                 debounce_deadline_epoch_ms, is_debounced, application_name, creator_xid) \
                 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, \
                 CASE WHEN $10::bigint IS NULL THEN NULL \
                      WHEN $25::bigint IS NULL THEN {delay_until} \
                      ELSE LEAST({delay_until}, {debounce_deadline}) END, \
                 $11, $12, $13, $14, $15, $16, \
                 {NOW_MS_SQL}, {NOW_MS_SQL}, $17, $18, \
                 COALESCE($19, CASE WHEN $2 = 'PENDING' THEN {deadline_from_timeout} END), \
                 $20, CASE WHEN $2 = 'PENDING' THEN $21 END, $22, $23::jsonb, $24, \
                 {debounce_deadline}, $26, $27, $21) \
                 ON CONFLICT (workflow_uuid) DO UPDATE SET \
                   creator_xid = {workflow_table}.creator_xid \
                 RETURNING recovery_attempts, status, name, class_name, config_name, queue_name, \
                 deduplication_id, workflow_deadline_epoch_ms, creator_xid, serialization, \
                 parent_workflow_id, \
                 created_at = {NOW_MS_SQL} AS inserted, \
                 {CLOCK_MS_SQL} AS db_now"
            )))
            .bind(workflow.workflow_id)
            .bind(initial_status.as_str())
            .bind(workflow.name)
            .bind(workflow.class_name)
            .bind(workflow.config_name)
            .bind(workflow.queue_name)
            .bind(workflow.deduplication_id)
            .bind(workflow.priority)
            .bind(workflow.queue_partition_key)
            .bind(delay_ms)
            // An empty string means no auth context and is stored as null, so "no user" has one
            // spelling in the column.
            .bind(empty_to_none(workflow.authenticated_user))
            .bind(empty_to_none(workflow.assumed_role))
            .bind(encode_roles(&workflow.authenticated_roles))
            .bind(workflow.executor_id)
            .bind(workflow.application_version)
            .bind(workflow.application_id)
            .bind(initial_attempts)
            .bind(timeout_ms)
            .bind(workflow.deadline.map(Timestamp::as_epoch_ms))
            // The child's own back-pointer. For a caller it is the value the start is recorded
            // under too, so the two rows cannot name different parents.
            .bind(parent_workflow_id)
            .bind(creator_xid)
            .bind(workflow.serialization)
            .bind(workflow.attributes)
            .bind(workflow.schedule_name)
            .bind(debounce_timeout_ms)
            .bind(workflow.is_debounced)
            // Falls back to the handle's application name at this layer, because steps stamp
            // theirs from the handle too (and a fork claims an unowned source with it): a workflow
            // that did not would be owned differently from its own steps. Callers above usually
            // resolve the name already, so for them this is a second line of defence.
            .bind(
                workflow
                    .application_name
                    .or(self.application_name.as_deref()),
            )
            .fetch_one(&mut *tx)
            .await
            // A unique violation here can only be the partial index on
            // `(queue_name, deduplication_id)`: the primary-key conflict is absorbed by
            // `ON CONFLICT (workflow_uuid)` above. Guarded on the caller having supplied a key
            // rather than assumed, so an unexpected violation stays a backend error instead of
            // being mislabelled.
            .map_err(|e| match Error::from(e) {
                Error::Backend(b)
                    if b.sqlstate.as_deref() == Some("23505")
                        && let Some(deduplication_id) = workflow.deduplication_id
                        && let Some(queue_name) = workflow.queue_name =>
                {
                    Error::QueueDeduplicated {
                        workflow_id: workflow.workflow_id.to_owned(),
                        queue_name: queue_name.to_owned(),
                        deduplication_id: deduplication_id.to_owned(),
                    }
                }
                other => other,
            })?;

            // First, so the reading is paired with the moment the row arrived. The statement's
            // clock rather than `now()`, the transaction's start, which would be older by the
            // `BEGIN` round trip and any wait on the row's lock, and so time the deadline late.
            let clock = DatabaseTime::read(row.try_get("db_now")?);
            let recovery_attempts: i64 = row.try_get("recovery_attempts")?;
            let status = WorkflowState::from(row.try_get::<String, _>("status")?);
            let stored_creator: Option<String> = row.try_get("creator_xid")?;
            let deadline: Option<i64> = row.try_get("workflow_deadline_epoch_ms")?;
            let serialization: Option<String> = row.try_get("serialization")?;

            // **Another caller's workflow under an id this caller needs new.** Decided by the
            // creator token rather than by whether this statement inserted: a retry after a lost
            // commit acknowledgement finds its own row, which is not a reuse. Checked before
            // anything else about the row, so an id taken by a different function is in use too,
            // and before the input, so a refused start writes nothing.
            //
            // **Except the parent's own child, started at a step the parent no longer records.**
            // A rewind deletes a parent's step records from its rewind point on and keeps the
            // children they named, so the replayed parent re-reaches the start and must adopt the
            // child it started before, as it would under `ReturnExisting`. A start of the same id
            // at another step of the same run still finds that step's record, and is refused.
            if reuse_policy == WorkflowIdReusePolicy::Reject
                && stored_creator.as_deref() != Some(creator_xid)
                && !self
                    .is_rewound_child(&mut tx, caller, &row, workflow.workflow_id)
                    .await?
            {
                let name: Option<String> = row.try_get("name")?;
                return Err(Error::WorkflowIdInUse {
                    workflow_id: workflow.workflow_id.to_owned(),
                    status,
                    // A stored `''` is absent, as below.
                    name: name.filter(|name| !name.is_empty()),
                });
            }

            // Same id, different function: a programming error rather than a race, because the id
            // is what decides two attempts are the same workflow.
            //
            // A stored `''` is absent, as `NULL` is: other SDKs write either for a free function
            // or an unconfigured one, and this layer never stores `''` itself.
            for (field, stored, offered) in [
                (
                    "function name",
                    row.try_get::<Option<String>, _>("name")?,
                    &workflow.name,
                ),
                ("class name", row.try_get("class_name")?, &workflow.class_name),
                ("config name", row.try_get("config_name")?, &workflow.config_name),
            ] {
                if stored.as_deref().filter(|stored| !stored.is_empty()) != offered.as_deref() {
                    return Err(Error::ConflictingWorkflow {
                        workflow_id: workflow.workflow_id.to_owned(),
                        detail: format!(
                            "existing {field} is {stored:?}, but {offered:?} was provided"
                        ),
                    });
                }
            }
            // A differing queue is only a warning: requeueing the same workflow elsewhere is
            // legitimate, and the stored queue wins.
            let stored_queue: Option<String> = row.try_get("queue_name")?;
            if stored_queue.as_deref() != workflow.queue_name {
                tracing::warn!(
                    workflow_id = %workflow.workflow_id,
                    stored = ?stored_queue,
                    provided = ?workflow.queue_name,
                    "workflow already exists on a different queue; the stored queue is kept"
                );
            }

            // Whether this attempt created the row: its own insert, or a retry of it after a lost
            // acknowledgement. Anything else is another caller's workflow, which this one joins
            // rather than runs, whatever has become of the row since: a row a timeout or a cancel
            // left without an owner is still not this caller's to run again.
            let should_execute = stored_creator.as_deref() == Some(creator_xid);
            // Whether this statement inserted the row, rather than found this caller's own insert
            // from an earlier attempt whose commit acknowledgement was lost. The insert stamps
            // `created_at` with this transaction's `now()`, and an earlier attempt's transaction
            // began before this one did, with a failed commit and a backoff between them.
            let inserted: bool = row.try_get("inserted")?;
            // A debounce inserts only when its bounce found no waiting workflow to extend (repeated
            // debounces of a key coalesce in the bounce, never here), so the row it writes must be
            // a new workflow. If its id already names one, typically a reused
            // `DebounceOptions::workflow_id`, joining it would drop this call's input and hand back
            // a workflow the debounce never fed. Refused before anything is written, so the
            // caller's record of the start does not land either.
            //
            // Unless the row holds the very key this debounce is after: a concurrent debounce
            // pinned to the same id inserted it first, and this insert met it on the id instead of
            // on the deduplication index. That is the race a lost deduplication answers, and it
            // gets the same answer, so the debounce bounces again and coalesces onto the row as
            // it would have had the two not overlapped. A row keeps its deduplication id only
            // while it waits, so a matching one is a holder of the key.
            if workflow.is_debounced && !should_execute {
                let stored_deduplication_id: Option<String> = row.try_get("deduplication_id")?;
                if let Some(deduplication_id) = workflow.deduplication_id
                    && let Some(queue_name) = workflow.queue_name
                    && stored_deduplication_id.as_deref() == Some(deduplication_id)
                    && stored_queue.as_deref() == Some(queue_name)
                {
                    return Err(Error::QueueDeduplicated {
                        workflow_id: workflow.workflow_id.to_owned(),
                        queue_name: queue_name.to_owned(),
                        deduplication_id: deduplication_id.to_owned(),
                    });
                }
                return Err(Error::ConflictingWorkflow {
                    workflow_id: workflow.workflow_id.to_owned(),
                    detail: "a debounce enqueues a new workflow, but a workflow with this id \
                             already exists"
                        .to_owned(),
                });
            }
            if !should_execute {
                tracing::debug!(
                    workflow_id = workflow.workflow_id,
                    "another caller created this workflow; recorded but not run"
                );
            }

            // The input, in its own table, **only when this statement created the row**. A
            // submission that found an existing row must not touch its input: that is the input
            // the workflow was recorded with, and a replay has to see it. That includes this
            // caller's own row, found by a retry after a lost acknowledgement: the attempt that
            // committed wrote the input with it, and a debounce may since have bounced the row
            // and replaced the input and its tag, which writing this one again would undo.
            //
            // An upsert for a `workflow_input` row whose status row is gone, deleted by a writer
            // that relied on the cascade migration 112 removed, or outlived by the retention
            // sweep, which would otherwise hand this fresh workflow a stale input.
            if should_execute && inserted {
                sqlx::query(AssertSqlSafe(format!(
                    "INSERT INTO {input_table} (workflow_uuid, inputs) VALUES ($1, $2) \
                     ON CONFLICT (workflow_uuid) DO UPDATE SET inputs = EXCLUDED.inputs"
                )))
                .bind(workflow.workflow_id)
                .bind(workflow.input)
                .execute(&mut *tx)
                .await?;
            }

            // **The parent's record of the start, in the transaction that created the child.**
            // Written for a row this call merely found as well as one it created: the parent
            // started a child either way, and the id it needs to record is the same. A failure
            // here takes the child's row down with it, so the caller's "the start failed" is true
            // rather than a lie told over a workflow that exists.
            in_work.store(false, Ordering::Relaxed);
            if let Some(caller) = caller {
                self.record_child_workflow_on(
                    &mut tx,
                    caller.parent_workflow_id,
                    workflow.workflow_id,
                    caller.step_id,
                    caller.step_name,
                    Some(caller.started_at),
                )
                .await?;
            }
            tx.commit().await?;
            test_hook!(
                crate::test_hooks::points::INIT_WORKFLOW_COMMIT,
                workflow.workflow_id
            )?;

            Ok(WorkflowInitResult {
                status,
                recovery_attempts,
                deadline: deadline.map(Timestamp::from_epoch_ms),
                clock,
                serialization,
                should_execute,
                creator_xid: creator_xid.to_owned(),
            })
        })
        .await;
        let (Some(caller), Err(error)) = (caller, &started) else {
            return started;
        };
        if !caller.records(error) {
            return started;
        }
        // A failure of the parent's checkpoint around the start, which nothing recorded.
        if !in_work.load(Ordering::Relaxed) {
            return started.map_err(Error::unrecorded);
        }
        // Read once, outside the retry inside the record, so a retried write carries the same
        // completion time and is recognised as this call's own.
        let timing = StepTiming {
            started_at: caller.started_at,
            completed_at: Timestamp::now(),
        };
        let stand_in = match self
            .record_step_error(
                caller.step_caller(),
                caller.step_name,
                error,
                ErrorRecord::ChildStart,
                timing,
            )
            .await
        {
            Ok(stand_in) => stand_in,
            // **An earlier attempt of this start committed**, the child and the parent's record of
            // it, and lost its acknowledgement; this attempt then failed before its insert could
            // find the row. The record holds the owner check, so the step it met is this
            // execution's, and it says the child started: that is the start's answer, which a
            // replay adopts. This attempt's failure is not, so it goes back unrecorded and leaves
            // the parent for that replay.
            //
            // **Nothing else can have recorded the step.** The owner check keeps out every other
            // execution, the parent found the step empty before starting the child, a step id
            // belongs to one call, and a failed start is recorded only once the retry ends. So the
            // record met is the earlier attempt's, and it is met as nondeterminism because it
            // carries a completion time, which `record_child_workflow_on` always stamps here, and
            // this record's differs from it. A record with no completion time on either side would
            // be taken as this write's own and the duplicate accepted, so the start would report
            // a failure over a step that says the child started.
            Err(Error::StepNondeterminism { .. }) => {
                tracing::debug!(
                    parent_workflow_id = caller.parent_workflow_id,
                    step_id = caller.step_id,
                    %error,
                    "a retried child start failed after an earlier attempt recorded it"
                );
                return started.map_err(Error::unrecorded);
            }
            Err(record_error) => return Err(record_error.unrecorded()),
        };
        tracing::debug!(
            parent_workflow_id = caller.parent_workflow_id,
            step_id = caller.step_id,
            %error,
            "the child workflow start failed; the replay returns the same error"
        );
        match stand_in {
            Some(stand_in) => Err(stand_in),
            None => started,
        }
    }

    /// One attempt of [`enqueue_workflows`](SystemDatabase::enqueue_workflows): reserves each
    /// key's `created_at` range, then inserts the batch. Returns the ids inserted.
    async fn enqueue_batch(
        &self,
        chunks: &[BatchColumns<'_>],
        keys: &[CursorKey],
        rows_per_key: &[i64],
    ) -> Result<HashSet<String>, Error> {
        let starts = self.reserve_created_at(keys, rows_per_key).await?;

        let (workflow_table, input_table) = (
            self.tables.workflow_status.as_str(),
            self.tables.workflow_input.as_str(),
        );
        // A keyed row's `created_at` is the one reserved for it; an unkeyed row's is the
        // statement's time.
        let insert = format!(
            "INSERT INTO {workflow_table} (workflow_uuid, status, name, class_name, config_name, \
             queue_name, priority, queue_partition_key, authenticated_user, assumed_role, \
             authenticated_roles, executor_id, application_version, application_id, \
             workflow_timeout_ms, workflow_deadline_epoch_ms, serialization, attributes, \
             schedule_name, application_name, recovery_attempts, created_at, updated_at) \
             SELECT r.workflow_uuid, 'ENQUEUED', r.name, r.class_name, r.config_name, \
                    r.queue_name, r.priority, r.queue_partition_key, r.authenticated_user, \
                    r.assumed_role, r.authenticated_roles, r.executor_id, \
                    r.application_version, r.application_id, r.timeout_ms, r.deadline_ms, \
                    r.serialization, r.attributes::jsonb, r.schedule_name, \
                    r.application_name, 0, r.stamp, r.stamp \
             FROM (SELECT u.*, COALESCE(u.reserved, {CLOCK_MS_SQL}) AS stamp \
                   FROM unnest($1::text[], $2::text[], $3::text[], $4::text[], $5::text[], \
                               $6::int4[], $7::text[], $8::text[], $9::text[], $10::text[], \
                               $11::text[], $12::text[], $13::text[], $14::int8[], \
                               $15::int8[], $16::text[], $17::text[], $18::text[], \
                               $19::text[], $20::int8[]) \
                     AS u(workflow_uuid, name, class_name, config_name, queue_name, priority, \
                          queue_partition_key, authenticated_user, assumed_role, \
                          authenticated_roles, executor_id, application_version, \
                          application_id, timeout_ms, deadline_ms, serialization, attributes, \
                          schedule_name, application_name, reserved)) AS r \
             ON CONFLICT (workflow_uuid) DO NOTHING \
             RETURNING workflow_uuid, created_at"
        );
        // Only for the rows this batch inserted, so a workflow that already existed keeps the input
        // it was recorded with. An upsert, as an input row can outlive its status row.
        let upsert_inputs = format!(
            "INSERT INTO {input_table} (workflow_uuid, inputs, retention_timestamp) \
             SELECT * FROM unnest($1::text[], $2::text[], $3::int8[]) \
             ON CONFLICT (workflow_uuid) DO UPDATE SET inputs = EXCLUDED.inputs, \
               retention_timestamp = EXCLUDED.retention_timestamp"
        );

        let mut inserted = HashSet::new();
        let mut tx = self.pool.begin().await?;
        for chunk in chunks {
            let reserved: Vec<Option<i64>> = chunk
                .keys
                .iter()
                .zip(&chunk.key_offsets)
                .map(|(key, offset)| key.map(|i| starts[i] + offset))
                .collect();
            let returned: HashMap<String, i64> = sqlx::query_as(AssertSqlSafe(insert.as_str()))
                .bind(&chunk.workflow_ids)
                .bind(&chunk.names)
                .bind(&chunk.class_names)
                .bind(&chunk.config_names)
                .bind(&chunk.queue_names)
                .bind(&chunk.priorities)
                .bind(&chunk.partition_keys)
                .bind(&chunk.authenticated_users)
                .bind(&chunk.assumed_roles)
                .bind(&chunk.authenticated_roles)
                .bind(&chunk.executor_ids)
                .bind(&chunk.application_versions)
                .bind(&chunk.application_ids)
                .bind(&chunk.timeouts_ms)
                .bind(&chunk.deadlines_ms)
                .bind(&chunk.serializations)
                .bind(&chunk.attributes)
                .bind(&chunk.schedule_names)
                .bind(&chunk.application_names)
                .bind(&reserved)
                .fetch_all(&mut *tx)
                .await?
                .into_iter()
                .collect();
            let (mut ids, mut inputs, mut stamps) = (Vec::new(), Vec::new(), Vec::new());
            for (i, id) in chunk.workflow_ids.iter().enumerate() {
                let Some(&created_at) = returned.get(*id) else {
                    continue;
                };
                ids.push(*id);
                inputs.push(chunk.inputs[i]);
                stamps.push(created_at);
            }
            if !ids.is_empty() {
                sqlx::query(AssertSqlSafe(upsert_inputs.as_str()))
                    .bind(&ids)
                    .bind(&inputs)
                    .bind(&stamps)
                    .execute(&mut *tx)
                    .await?;
            }
            inserted.extend(returned.into_keys());
        }
        for chunk in chunks {
            for id in &chunk.workflow_ids {
                test_hook!(crate::test_hooks::points::ENQUEUE_WORKFLOWS, *id)?;
            }
        }
        tx.commit().await?;
        for chunk in chunks {
            for id in &chunk.workflow_ids {
                test_hook!(crate::test_hooks::points::ENQUEUE_WORKFLOWS_COMMIT, *id)?;
            }
        }
        Ok(inserted)
    }

    /// Reserves `rows_per_key[i]` consecutive `created_at` values for each of `keys`, and returns
    /// the first of each. A key's first value is the later of the database's time and its cursor,
    /// and its cursor moves past the range at once.
    async fn reserve_created_at(
        &self,
        keys: &[CursorKey],
        rows_per_key: &[i64],
    ) -> Result<Vec<i64>, Error> {
        if keys.is_empty() {
            return Ok(Vec::new());
        }
        let unseen: Vec<&CursorKey> = {
            let cursors = self.batch_cursors.lock().expect("batch cursor lock");
            keys.iter()
                .filter(|key| !cursors.contains_key(*key))
                .collect()
        };
        let (now_ms, seeds) = self.time_and_seeds(&unseen).await?;

        let mut cursors = self.batch_cursors.lock().expect("batch cursor lock");
        for (key, seed) in seeds {
            // A concurrent batch may have seeded the key first.
            let cursor = cursors.entry(key).or_insert(0);
            *cursor = (*cursor).max(seed + 1);
        }
        Ok(keys
            .iter()
            .zip(rows_per_key)
            .map(|(key, rows)| {
                let cursor = cursors.entry(key.clone()).or_insert(0);
                let start = now_ms.max(*cursor);
                *cursor = start + rows;
                start
            })
            .collect())
    }

    /// The database's time in milliseconds and, in the same read, the highest `created_at` among
    /// the `ENQUEUED` and `PENDING` rows of each of `unseen` that has any. One subquery per status,
    /// so each seeks the partitioned dequeue index.
    async fn time_and_seeds(
        &self,
        unseen: &[&CursorKey],
    ) -> Result<(i64, HashMap<CursorKey, i64>), Error> {
        if unseen.is_empty() {
            let now_ms: i64 = sqlx::query_scalar(AssertSqlSafe(format!("SELECT {NOW_MS_SQL}")))
                .fetch_one(&self.pool)
                .await?;
            return Ok((now_ms, HashMap::new()));
        }
        let (queues, partition_keys): (Vec<&str>, Vec<&str>) = unseen
            .iter()
            .map(|(queue, key)| (queue.as_str(), key.as_str()))
            .unzip();
        let workflow_table = &self.tables.workflow_status;
        let highest = |status: &str| {
            format!(
                "(SELECT max(created_at) FROM {workflow_table} \
                  WHERE queue_name = k.queue_name AND status = '{status}' \
                    AND queue_partition_key = k.partition_key)"
            )
        };
        // The time, a key, and its highest ENQUEUED and PENDING `created_at`.
        type SeedRow = (i64, String, String, Option<i64>, Option<i64>);
        let rows: Vec<SeedRow> = sqlx::query_as(AssertSqlSafe(format!(
            "SELECT {NOW_MS_SQL}, k.queue_name, k.partition_key, {}, {} \
                 FROM unnest($1::text[], $2::text[]) AS k(queue_name, partition_key)",
            highest(WorkflowState::Enqueued.as_str()),
            highest(WorkflowState::Pending.as_str()),
        )))
        .bind(&queues)
        .bind(&partition_keys)
        .fetch_all(&self.pool)
        .await?;
        let now_ms = rows.first().map(|row| row.0).ok_or_else(|| {
            Error::Malformed("the read of the database's time returned no row".to_owned())
        })?;
        let seeds = rows
            .into_iter()
            .filter_map(|(_, queue, key, enqueued, pending)| {
                enqueued.max(pending).map(|highest| ((queue, key), highest))
            })
            .collect();
        Ok((now_ms, seeds))
    }
}

/// Writes `update` to each workflow's attributes, in one statement. Ids no workflow has are
/// [`Error::NonExistentWorkflow`], naming every one, once the others are already written: the
/// caller rolls those back.
async fn update_attributes_on(
    conn: &mut sqlx::PgConnection,
    workflow_table: &str,
    workflow_ids: &[&str],
    update: AttributeUpdate<'_>,
) -> Result<(), Error> {
    let (value, attributes, remove) = match update {
        AttributeUpdate::Replace(attributes) => ("$2::jsonb", attributes, None),
        // Read and written in the one statement, so a concurrent merge either lands first and
        // is merged into, or waits on the row lock and merges into this one. Anything that is
        // not an object counts as an empty one, so a merge always yields an object.
        AttributeUpdate::Merge { set, remove } => (
            "(CASE WHEN jsonb_typeof(attributes) = 'object' \
                   THEN attributes ELSE '{}'::jsonb END || $2::jsonb) - $3::text[]",
            Some(set),
            Some(remove),
        ),
    };
    let sql = format!(
        "UPDATE {workflow_table} \
         SET attributes = {value}, updated_at = {NOW_MS_SQL} \
         WHERE workflow_uuid = ANY($1) \
         RETURNING workflow_uuid"
    );
    let mut query = sqlx::query_scalar(AssertSqlSafe(sql))
        .bind(workflow_ids)
        .bind(attributes);
    if let Some(remove) = remove {
        query = query.bind(remove);
    }
    // Returned as matched, not as changed: a workflow whose attributes were absent, or already
    // what is written, is returned too.
    let updated: HashSet<String> = query.fetch_all(conn).await?.into_iter().collect();
    let missing: Vec<String> = workflow_ids
        .iter()
        .filter(|&&id| !updated.contains(id))
        .map(|&id| id.to_owned())
        .collect();
    if missing.is_empty() {
        Ok(())
    } else {
        Err(Error::NonExistentWorkflow {
            workflow_ids: missing,
        })
    }
}

#[async_trait]
impl SystemDatabase for PostgresSystemDatabase {
    async fn init_workflow(
        &self,
        workflow: &NewWorkflow,
        parent: Option<InitWorkflowParent<'_>>,
        reuse_policy: WorkflowIdReusePolicy,
    ) -> Result<WorkflowInitResult, Error> {
        // The creator token is per logical attempt, not per statement, so one the caller did not
        // give is generated here, outside the retry. If a commit acknowledgement is lost, the
        // retry must present the same token or it will fail to recognise its own insert and
        // conclude someone else created the row, which would report `should_execute: false` for a
        // workflow this caller does in fact own.
        let generated;
        let creator_xid = match workflow.creator_xid {
            Some(given) => given,
            None => {
                generated = uuid::Uuid::new_v4().to_string();
                &generated
            }
        };
        self.insert_workflow(workflow, parent, reuse_policy, creator_xid)
            .await
    }

    async fn enqueue_workflows(&self, workflows: &[NewWorkflow<'_>]) -> Result<Vec<String>, Error> {
        // An id given twice is one workflow, the first given.
        let mut seen = HashSet::new();
        let mut keys: Vec<CursorKey> = Vec::new();
        let mut key_index: HashMap<(&str, &str), usize> = HashMap::new();
        let mut per_key: Vec<i64> = Vec::new();
        let mut rows: Vec<(&NewWorkflow<'_>, Option<usize>, i64)> = Vec::new();
        for workflow in workflows {
            workflow.validate()?;
            refuse_unbatchable(workflow)?;
            if !seen.insert(workflow.workflow_id) {
                continue;
            }
            match (workflow.queue_name, workflow.queue_partition_key) {
                (Some(queue), Some(partition_key)) => {
                    let key = *key_index.entry((queue, partition_key)).or_insert_with(|| {
                        keys.push((queue.to_owned(), partition_key.to_owned()));
                        per_key.push(0);
                        keys.len() - 1
                    });
                    rows.push((workflow, Some(key), per_key[key]));
                    per_key[key] += 1;
                }
                _ => rows.push((workflow, None, 0)),
            }
        }
        if rows.is_empty() {
            return Ok(Vec::new());
        }
        // In id order, so batches that overlap wait on each other instead of deadlocking.
        rows.sort_by(|a, b| a.0.workflow_id.cmp(b.0.workflow_id));
        let application_name = self.application_name.as_deref();
        let chunks = rows
            .chunks(WORKFLOWS_PER_BATCH_STATEMENT)
            .map(|chunk| BatchColumns::of(chunk, application_name))
            .collect::<Result<Vec<_>, _>>()?;
        // Not retried here: a failed call returns its error, and the caller retries.
        let mut inserted = self.enqueue_batch(&chunks, &keys, &per_key).await?;
        // Taken out, so an id given twice is reported once.
        Ok(workflows
            .iter()
            .filter_map(|workflow| inserted.take(workflow.workflow_id))
            .collect())
    }

    async fn database_time(&self) -> Result<DatabaseTime, Error> {
        let pool = &self.pool;
        with_retry(&self.retry_plan, "database_time", move || async move {
            // The statement's clock, as `init_workflow` returns, read once the claim has committed.
            let epoch_ms: i64 = sqlx::query_scalar(AssertSqlSafe(format!("SELECT {CLOCK_MS_SQL}")))
                .fetch_one(pool)
                .await?;
            Ok(DatabaseTime::read(epoch_ms))
        })
        .await
    }

    async fn get_workflow(&self, workflow_id: &str) -> Result<Option<WorkflowStatus>, Error> {
        refuse_nul("workflow_id", workflow_id)?;
        let workflow_table = &self.tables.workflow_status;
        let select = format!(
            "SELECT {WORKFLOW_COLUMNS}, {} FROM {workflow_table} WHERE workflow_uuid = $1",
            workflow_payloads(&self.tables, true, true)
        );
        // Shared references only, so each attempt's future borrows the method rather than the
        // closure. See `with_retry`.
        let (select, pool) = (select.as_str(), &self.pool);

        with_retry(&self.retry_plan, "get_workflow", move || async move {
            let row = sqlx::query(AssertSqlSafe(select))
                .bind(workflow_id)
                .fetch_optional(pool)
                .await?;

            row.as_ref().map(workflow_from_row).transpose()
        })
        .await
    }

    async fn get_workflow_status(
        &self,
        workflow_id: &str,
        caller: Option<StepCaller<'_>>,
    ) -> Result<Option<WorkflowStatus>, Error> {
        refuse_nul("workflow_id", workflow_id)?;
        let workflow_table = &self.tables.workflow_status;
        let select = format!(
            "SELECT {WORKFLOW_COLUMNS}, {} FROM {workflow_table} WHERE workflow_uuid = $1",
            workflow_payloads(&self.tables, false, false)
        );
        let select = select.as_str();
        let started_at = Timestamp::now();

        with_retry(
            &self.retry_plan,
            "get_workflow_status",
            move || async move {
                self.run_single_statement_step(
                    caller,
                    step_names::GET_STATUS,
                    started_at,
                    |mut conn| async move {
                        let row = sqlx::query(AssertSqlSafe(select))
                            .bind(workflow_id)
                            .fetch_optional(&mut *conn)
                            .await?;
                        let workflow = row.as_ref().map(workflow_from_row).transpose()?;
                        Ok((conn, workflow))
                    },
                )
                .await
            },
        )
        .await
    }

    async fn list_workflows(
        &self,
        filter: &WorkflowFilter<'_>,
        caller: Option<StepCaller<'_>>,
    ) -> Result<Vec<WorkflowStatus>, Error> {
        // A filter the column could never contain is a caller's mistake, and one holding a NUL is
        // a statement the database refuses on every attempt.
        filter.validate()?;
        let workflow_table = &self.tables.workflow_status;
        // `status` is the one filter whose values are not already strings.
        let statuses: &[WorkflowState] = if filter.queues_only && filter.status.is_empty() {
            // A queue listing with no status is the queue's live work, not every row that ever
            // went through one: a finished or cancelled workflow keeps its queue name, and
            // listing it here would bury the work still waiting.
            WorkflowState::ACTIVE
        } else {
            &filter.status
        };
        let status: Vec<&str> = statuses.iter().map(WorkflowState::as_str).collect();
        // `LIKE ANY(...)` needs the wildcard appended to each pattern, and `%` and `_` in a
        // caller's prefix would otherwise be wildcards themselves. Escaped out here because it
        // allocates, and nothing about it depends on the attempt.
        let prefixes: Vec<String> = filter
            .workflow_id_prefixes
            .iter()
            .map(|p| {
                format!(
                    "{}%",
                    p.replace('\\', r"\\")
                        .replace('%', r"\%")
                        .replace('_', r"\_")
                )
            })
            .collect();
        let workflow_table = workflow_table.as_str();
        let (status, prefixes) = (status.as_slice(), prefixes.as_slice());
        let application_name = self.application_name.as_deref();
        let started_at = Timestamp::now();

        with_retry(&self.retry_plan, "list_workflows", move || async move {
            self.run_single_statement_step(
                caller,
                step_names::LIST_WORKFLOWS,
                started_at,
                |mut conn| async move {
                    // The builder is rebuilt per attempt, and has to be: `build` borrows it
                    // mutably, so a hoisted one would make each attempt's future borrow the closure
                    // — which `FnMut() -> Fut` cannot express. It costs nothing on the happy path,
                    // where there is one attempt either way.
                    let mut q = sqlx::QueryBuilder::<sqlx::Postgres>::new("SELECT ");
                    // One row reader serves every query, so a declined column is selected as a
                    // typed NULL rather than dropped.
                    q.push(WORKFLOW_COLUMNS).push(", ").push(workflow_payloads(
                        &self.tables,
                        filter.load_input,
                        filter.load_output,
                    ));
                    q.push(" FROM ").push(workflow_table);

                    // `separated(" AND ")` writes the separator only between clauses, so neither a
                    // leading `WHERE` with no filters nor a trailing `AND` is possible by
                    // construction.
                    let mut first = true;
                    let mut clause = |q: &mut sqlx::QueryBuilder<sqlx::Postgres>, sql: &str| {
                        q.push(if first { " WHERE " } else { " AND " });
                        first = false;
                        q.push(sql);
                    };

                    // `= ANY($n)` rather than `IN ($1, $2, …)`: one placeholder for the whole list,
                    // whatever its length, so the SQL text does not vary with the caller's input.
                    macro_rules! any_of {
                        ($values:expr, $column:literal) => {
                            if !$values.is_empty() {
                                clause(&mut q, concat!($column, " = ANY("));
                                q.push_bind($values).push(")");
                            }
                        };
                    }
                    any_of!(&filter.workflow_ids[..], "workflow_uuid");

                    // Whose rows this covers. `Unset` reads differently depending on the rest of
                    // the filter: a workflow id is a global address, so asking for one by id is an
                    // identity read and answering "no such workflow" for one that plainly exists
                    // would be a lie. Any other query is a search, and a search that has not said
                    // whose workflows it wants means its own. Prefixes are searches, so they do not
                    // count as id-keyed.
                    match &filter.app_scope {
                        AppScope::Unset if !filter.workflow_ids.is_empty() => {}
                        scope => push_app_scope(&mut q, scope, application_name, &mut clause),
                    }

                    any_of!(&filter.names[..], "name");
                    any_of!(&filter.class_names[..], "class_name");
                    any_of!(&filter.config_names[..], "config_name");
                    any_of!(status, "status");
                    any_of!(&filter.app_versions[..], "application_version");
                    any_of!(&filter.executor_ids[..], "executor_id");
                    any_of!(&filter.authenticated_users[..], "authenticated_user");
                    any_of!(&filter.queue_names[..], "queue_name");
                    any_of!(&filter.schedule_names[..], "schedule_name");
                    any_of!(&filter.deduplication_ids[..], "deduplication_id");
                    any_of!(&filter.parent_workflow_ids[..], "parent_workflow_id");
                    any_of!(&filter.forked_from[..], "forked_from");

                    if !prefixes.is_empty() {
                        clause(&mut q, "workflow_uuid LIKE ANY(");
                        q.push_bind(prefixes).push(")");
                    }

                    macro_rules! compare {
                        ($value:expr, $sql:literal) => {
                            if let Some(v) = $value {
                                clause(&mut q, $sql);
                                q.push_bind(v.as_epoch_ms());
                            }
                        };
                    }
                    compare!(filter.created_after, "created_at >= ");
                    compare!(filter.created_before, "created_at <= ");
                    compare!(filter.completed_after, "completed_at >= ");
                    compare!(filter.completed_before, "completed_at <= ");
                    compare!(filter.started_after, "started_at_epoch_ms >= ");
                    compare!(filter.started_before, "started_at_epoch_ms <= ");

                    macro_rules! flag {
                        ($value:expr, $sql:literal) => {
                            if let Some(v) = $value {
                                clause(&mut q, $sql);
                                q.push_bind(v);
                            }
                        };
                    }
                    flag!(filter.was_forked_from, "was_forked_from = ");
                    flag!(filter.is_debounced, "is_debounced = ");

                    if filter.queues_only {
                        clause(&mut q, "queue_name IS NOT NULL");
                    }
                    if let Some(is_fork) = filter.is_fork {
                        clause(
                            &mut q,
                            if is_fork {
                                "forked_from IS NOT NULL"
                            } else {
                                "forked_from IS NULL"
                            },
                        );
                    }
                    if let Some(has_parent) = filter.has_parent {
                        clause(
                            &mut q,
                            if has_parent {
                                "parent_workflow_id IS NOT NULL"
                            } else {
                                "parent_workflow_id IS NULL"
                            },
                        );
                    }
                    if let Some(attributes) = &filter.attributes {
                        // Containment, served by the GIN index; both Postgres and CockroachDB
                        // support it.
                        clause(&mut q, "attributes @> ");
                        q.push_bind(attributes).push("::jsonb");
                    }

                    // `created_at` alone. It is a millisecond stamp, so rows created inside one
                    // millisecond come back in an order this query does not fix, and
                    // `limit`/`offset` page through that order: a page boundary inside a tie can
                    // hand one workflow to two pages and skip another. A `workflow_uuid`
                    // tiebreaker would settle it; the order is left as it is because listings
                    // from other SDKs on the same database page by `created_at` alone too.
                    q.push(if filter.sort_desc {
                        " ORDER BY created_at DESC"
                    } else {
                        " ORDER BY created_at ASC"
                    });
                    if let Some(limit) = filter.limit {
                        q.push(" LIMIT ").push_bind(limit);
                    }
                    if let Some(offset) = filter.offset {
                        q.push(" OFFSET ").push_bind(offset);
                    }

                    let rows = q.build().fetch_all(&mut *conn).await?;
                    let workflows: Vec<WorkflowStatus> = rows
                        .iter()
                        .map(workflow_from_row)
                        .collect::<Result<_, _>>()?;
                    Ok((conn, workflows))
                },
            )
            .await
        })
        .await
    }

    async fn get_workflow_children(&self, workflow_id: &str) -> Result<Vec<String>, Error> {
        refuse_nul("workflow_id", workflow_id)?;
        // The retry wraps the whole walk. Unlike the cascade in `cancel_workflows`, every
        // statement here is a read, so restarting from the root reproduces the same answer —
        // there is nothing a failed attempt did that a later one needs to know about.
        with_retry(
            &self.retry_plan,
            "get_workflow_children",
            move || async move {
                // One connection for the whole walk, rather than one per level from the pool.
                let mut conn = self.pool.acquire().await?;
                self.descendants_on(&mut conn, workflow_id).await
            },
        )
        .await
    }

    async fn record_workflow_outcome(
        &self,
        workflow_id: &str,
        outcome: Outcome<'_>,
        owner_xid: &str,
    ) -> Result<OutcomeWrite, Error> {
        let (workflow_table, output_table, pool) = (
            self.tables.workflow_status.as_str(),
            self.tables.workflow_output.as_str(),
            &self.pool,
        );
        let (output, error) = outcome.columns();

        with_retry(
            &self.retry_plan,
            "record_workflow_outcome",
            move || async move {
                let mut tx = pool.begin().await?;

                // The `status = 'PENDING'` and owner predicates are the whole mechanism: an execution
                // that has been superseded (presumed dead and recovered, resumed, or cancelled and
                // resumed) finds zero rows updated, and learns it lost rather than clobbering the
                // winner's result. The owner is cleared with the write, since no execution holds a
                // finished workflow. It also makes this retry-safe — a
                // retry after a lost acknowledgement finds its own write and reports
                // `AlreadyFinished`, which is wrong only in that it is the caller's own outcome.
                // Finishing releases the deduplication key.
                // The unique index spans every status, so a key left on a finished row would be
                // held forever and nothing could ever be submitted under it again.
                //
                // The legacy `output` and `error` columns are cleared rather than left alone. Readers
                // fall back to them column by column, so a workflow that failed under the old layout
                // and then succeeded — resumed, say — would otherwise go on reporting its old error
                // beside its new output.
                //
                // The workflows suspended awaiting this one's result are woken with it.
                let finish = sqlx::query(AssertSqlSafe(format!(
                    "UPDATE {workflow_table} SET status = $2, output = NULL, error = NULL, \
                     updated_at = {NOW_MS_SQL}, completed_at = {NOW_MS_SQL}, \
                     deduplication_id = NULL, owner_xid = NULL \
                     WHERE workflow_uuid = $1 AND status = 'PENDING' \
                       AND owner_xid = $3 \
                     RETURNING {FINISHED_RETURNING}"
                )))
                .bind(workflow_id)
                .bind(outcome.status().as_str())
                .bind(owner_xid);
                let updated = self.finish_workflows(&mut tx, finish).await?;

                if updated.is_empty() {
                    tracing::debug!(
                        workflow_id,
                        "outcome not recorded; the workflow is no longer this run's to finish"
                    );
                    // Nothing written, so nothing to commit; dropping the transaction rolls it back.
                    return Ok(OutcomeWrite::AlreadyFinished);
                }

                // The payload, in its own table and the same transaction, and only behind a status
                // change that landed: an outcome that was refused leaves no orphan row behind. An
                // upsert because a resumed or rewound workflow finishes more than once.
                sqlx::query(AssertSqlSafe(format!(
                    "INSERT INTO {output_table} (workflow_uuid, output, error) VALUES ($1, $2, $3) \
                     ON CONFLICT (workflow_uuid) DO UPDATE \
                     SET output = EXCLUDED.output, error = EXCLUDED.error"
                )))
                .bind(workflow_id)
                .bind(output)
                .bind(error)
                .execute(&mut *tx)
                .await?;

                test_hook!(crate::test_hooks::points::WORKFLOW_OUTCOME, workflow_id)?;
                tx.commit().await?;
                Ok(OutcomeWrite::Recorded)
            },
        )
        .await
        .map_err(Error::unrecorded)
    }

    async fn await_workflow_result(
        &self,
        workflow_id: &str,
        poll_interval: Duration,
        fail_if_missing: bool,
    ) -> Result<AwaitedOutcome, Error> {
        refuse_nul("workflow_id", workflow_id)?;
        let workflow_table = &self.tables.workflow_status;
        let (workflow_table, pool) = (workflow_table.as_str(), &self.pool);
        // Four columns and the attempt count, not the whole row: this runs once per interval for
        // as long as the caller waits, where `get_workflow` reads thirty-odd columns to answer a
        // question about one. The outcome is read the way `get_workflow` reads it — see
        // `workflow_payloads`.
        let select = format!(
            "SELECT status, {}, {}, serialization, recovery_attempts \
             FROM {workflow_table} WHERE workflow_uuid = $1",
            payload_column(&self.tables, PayloadColumn::Output),
            payload_column(&self.tables, PayloadColumn::Error),
        );
        let select = &select;
        let polling = &self.polling;
        let mut warned_unknown = false;

        loop {
            // Inside the loop, so a transient failure is retried by the policy and a lasting one
            // reaches the caller rather than being swallowed by the wait.
            let row = with_retry(
                &self.retry_plan,
                "await_workflow_result",
                move || async move {
                    test_hook!(
                        crate::test_hooks::points::AWAIT_WORKFLOW_RESULT,
                        workflow_id
                    )?;
                    // Inside the retried region, so a poll that is backing off is not holding a permit
                    // for the length of its backoff. Released before the sleep below too, so a waiter
                    // parked between polls holds nothing: the cap bounds concurrent *queries*, and one
                    // that bounded concurrent waiters would deadlock at the first pool's worth of them.
                    let _permit = polling
                        .acquire()
                        .await
                        .expect("the polling limiter is never closed");
                    Ok(sqlx::query(AssertSqlSafe(select.clone()))
                        .bind(workflow_id)
                        .fetch_optional(pool)
                        .await?)
                },
            )
            .await?;

            match row {
                Some(row) => {
                    let status = WorkflowState::from(row.try_get::<String, _>("status")?);
                    let settled = match status {
                        WorkflowState::Success => Some(AwaitedOutcome::Succeeded {
                            output: row.try_get("output")?,
                            serialization: row.try_get("serialization")?,
                        }),
                        WorkflowState::Error => Some(AwaitedOutcome::Failed {
                            // A failed workflow with no error is a row no implementation writes:
                            // the status and the payload are set in one transaction. Reported
                            // rather than turned into an empty message, which a caller would try
                            // to deserialize.
                            error: row.try_get::<Option<String>, _>("error")?.ok_or_else(|| {
                                Error::Malformed(format!(
                                    "workflow {workflow_id} failed with no error recorded"
                                ))
                            })?,
                            serialization: row.try_get("serialization")?,
                        }),
                        WorkflowState::Cancelled => Some(AwaitedOutcome::Cancelled),
                        WorkflowState::MaxRecoveryAttemptsExceeded => {
                            Some(AwaitedOutcome::Parked {
                                recovery_attempts: row
                                    .try_get::<Option<i64>, _>("recovery_attempts")?
                                    .unwrap_or_default(),
                            })
                        }
                        // Still active, or in a status this build does not know. Nothing to
                        // report yet.
                        _ => None,
                    };
                    if let Some(settled) = settled {
                        tracing::debug!(workflow_id, status = status.as_str(), "workflow settled");
                        return Ok(settled);
                    }
                    warn_unknown_status_once(&mut warned_unknown, workflow_id, &status);
                }
                // Not there *yet*: the row a caller from outside this process is waiting for may
                // not have been enqueued. `fail_if_missing` is the caller saying it has seen this
                // row already, so an absence is a delete rather than a race, and polling on would
                // wait for something that will never come back.
                None if fail_if_missing => {
                    return Err(Error::NonExistentWorkflow {
                        workflow_ids: vec![workflow_id.to_owned()],
                    });
                }
                None => {}
            }

            crate::rt::sleep(poll_interval).await;
        }
    }

    async fn await_first_workflow_id(
        &self,
        workflow_ids: &[&str],
        poll_interval: Duration,
    ) -> Result<String, Error> {
        refuse_nuls("workflow_ids", workflow_ids.iter().copied())?;
        // Refused rather than parked forever: `= ANY('{}')` matches nothing, so an empty wait would
        // be a wait with no possible end.
        if workflow_ids.is_empty() {
            return Err(Error::InvalidInput {
                field: "workflow_ids".into(),
                detail: "must name at least one workflow to wait for".to_owned(),
            });
        }
        let workflow_table = self.tables.workflow_status.as_str();
        let (pool, polling) = (&self.pool, &self.polling);
        // One id, not the row: this asks *which* finished, and whatever it returned is read
        // afterwards through the winner's own handle. `LIMIT 1` because one answer ends the wait —
        // a second settled member is the caller's next question, not this one's.
        let select = format!(
            "SELECT workflow_uuid FROM {workflow_table} \
             WHERE workflow_uuid = ANY($1) AND status IN ({terminal}) \
             LIMIT 1",
            terminal = terminal_sql(),
        );
        let select = &select;
        let ids: Vec<String> = workflow_ids.iter().map(|id| (*id).to_owned()).collect();
        let ids = &ids;

        loop {
            // Inside the loop, so a transient failure is retried by the policy and a lasting one
            // reaches the caller rather than being swallowed by the wait — as in
            // `await_workflow_result`, and the permit is taken and dropped on the same terms.
            let row = with_retry(
                &self.retry_plan,
                "await_first_workflow_id",
                move || async move {
                    for id in ids {
                        test_hook!(crate::test_hooks::points::AWAIT_FIRST_WORKFLOW, id)?;
                    }
                    let _permit = polling
                        .acquire()
                        .await
                        .expect("the polling limiter is never closed");
                    Ok(sqlx::query(AssertSqlSafe(select.clone()))
                        .bind(ids)
                        .fetch_optional(pool)
                        .await?)
                },
            )
            .await?;

            if let Some(row) = row {
                let winner: String = row.try_get("workflow_uuid")?;
                tracing::debug!(workflow_id = winner, "the first of the awaited set settled");
                return Ok(winner);
            }

            crate::rt::sleep(poll_interval).await;
        }
    }

    async fn await_workflow_ids(
        &self,
        workflow_ids: &[&str],
        poll_interval: Duration,
    ) -> Result<(), Error> {
        refuse_nuls("workflow_ids", workflow_ids.iter().copied())?;
        // Nothing to wait for is a satisfied wait — and unlike the first-form above there is no
        // answer missing, so this returns rather than refusing.
        if workflow_ids.is_empty() {
            return Ok(());
        }
        let workflow_table = self.tables.workflow_status.as_str();
        let (pool, polling) = (&self.pool, &self.polling);
        // Returns the settled members rather than a count, because the next pass has to ask about
        // the rest: a count would say how many are done without saying which.
        let select = format!(
            "SELECT workflow_uuid FROM {workflow_table} \
             WHERE workflow_uuid = ANY($1) AND status IN ({terminal})",
            terminal = terminal_sql(),
        );
        let select = &select;
        // **Where the first-form's caller rejects duplicates, this one accepts them**, because
        // settling is a property of an id rather than a choice between ids — so a repeat is simply
        // satisfied twice, and this is the wait that actually receives one. A set is what collapses
        // them, and it collapses them on the way in rather than over the first pass or two.
        //
        // **It is also what keeps the narrowing linear.** A pass removes every id it watched
        // settle, and over a `Vec` each removal is a scan of the whole outstanding list — a fan-out
        // of a few thousand pays that once per settled member per pass. A set deletes in
        // constant time.
        let mut outstanding: HashSet<String> =
            workflow_ids.iter().map(|id| (*id).to_owned()).collect();

        while !outstanding.is_empty() {
            // The bind wants a slice, so each pass materialises the ids it is about to ask about —
            // borrowed rather than cloned, because the set outlives the pass and a long fan-out
            // would otherwise copy every outstanding id once per interval.
            let ids: Vec<&str> = outstanding.iter().map(String::as_str).collect();
            let ids = &ids;
            let settled = with_retry(&self.retry_plan, "await_workflow_ids", move || async move {
                let _permit = polling
                    .acquire()
                    .await
                    .expect("the polling limiter is never closed");
                Ok(sqlx::query(AssertSqlSafe(select.clone()))
                    .bind(ids)
                    .fetch_all(pool)
                    .await?)
            })
            .await?;

            for row in &settled {
                let id: String = row.try_get("workflow_uuid")?;
                outstanding.remove(&id);
            }
            if outstanding.is_empty() {
                break;
            }

            crate::rt::sleep(poll_interval).await;
        }
        tracing::debug!("every awaited workflow settled");
        Ok(())
    }

    async fn set_workflow_delay(
        &self,
        workflow_id: &str,
        delay: WorkflowDelay,
        caller: Option<StepCaller<'_>>,
    ) -> Result<(), Error> {
        refuse_nul("workflow_id", workflow_id)?;
        let workflow_table = &self.tables.workflow_status;
        // A relative delay is resolved by the statement, against the database clock the release
        // sweep compares it with, as on `init_workflow`; an absolute one is written as given.
        // Exactly one of the two is bound.
        //
        // Unlike `init_workflow`'s insert, this `UPDATE` is not idempotent across a retry: an
        // attempt that committed but lost its acknowledgement is applied again by the next, with a
        // later `now()`. The release then lands the delay after the last write, later than after
        // the first by however long the retries took; `with_retry` sets no attempt limit, so after
        // a long outage that can be the whole outage. Accepted rather than paying a round trip to
        // read the clock once outside the retry: the outcome is the delay counted from a write
        // that landed, as if the caller had made the call again. With a `caller` the retry finds
        // the recorded step instead.
        //
        // A relative delay too long to store as milliseconds is refused inside the step, so a
        // first run records the refusal and a replay reads it back, as for any other failure.
        let delay = match delay {
            WorkflowDelay::For(duration) => {
                duration_to_ms("delay", duration).map(|ms| (None, Some(ms)))
            }
            WorkflowDelay::Until(instant) => Ok((Some(instant.as_epoch_ms()), None)),
        };
        let delay = &delay;
        let delay_until_from_delay = now_ms_plus_sql("$3::bigint");
        let delay_until_from_delay = delay_until_from_delay.as_str();
        let workflow_table = workflow_table.as_str();
        let started_at = Timestamp::now();

        with_retry(&self.retry_plan, "set_workflow_delay", move || async move {
            self.run_single_statement_step(
                caller,
                step_names::SET_WORKFLOW_DELAY,
                started_at,
                |mut conn| async move {
                    // The step runs this only when nothing is recorded, so only a first run is
                    // refused; a replay reads back the refusal it recorded.
                    let (until_ms, delay_ms) = delay.clone()?;
                    // `status = 'DELAYED'` is the guard: a released workflow is running or
                    // queued, and pushing its delay out would not recall it.
                    sqlx::query(AssertSqlSafe(format!(
                        "UPDATE {workflow_table} \
                         SET delay_until_epoch_ms = COALESCE($2::bigint, {delay_until_from_delay}), \
                             updated_at = {NOW_MS_SQL} \
                         WHERE workflow_uuid = $1 AND status = 'DELAYED'"
                    )))
                    .bind(workflow_id)
                    .bind(until_ms)
                    .bind(delay_ms)
                    .execute(&mut *conn)
                    .await?;
                    Ok((conn, ()))
                },
            )
            .await
        })
        .await
    }

    async fn update_workflow_attributes(
        &self,
        workflow_ids: &[&str],
        update: AttributeUpdate<'_>,
        caller: Option<StepCaller<'_>>,
    ) -> Result<(), Error> {
        refuse_nuls("workflow_ids", workflow_ids.iter().copied())?;
        update.validate()?;
        // Empty and uncheckpointed, so there is nothing to record and nothing to run: see
        // `cancel_workflows` for why the caller decides this.
        if workflow_ids.is_empty() && caller.is_none() {
            return Ok(());
        }
        let mut seen = HashSet::new();
        let workflow_ids: Vec<&str> = workflow_ids
            .iter()
            .copied()
            .filter(|&id| seen.insert(id))
            .collect();
        let workflow_ids = workflow_ids.as_slice();
        let workflow_table = self.tables.workflow_status.as_str();
        let started_at = Timestamp::now();

        with_retry(
            &self.retry_plan,
            "update_workflow_attributes",
            move || async move {
                // One workflow is one statement, which is all or nothing by itself.
                if workflow_ids.len() == 1 {
                    return self
                        .run_single_statement_step(
                            caller,
                            step_names::UPDATE_WORKFLOW_ATTRIBUTES,
                            started_at,
                            |mut conn| async move {
                                update_attributes_on(
                                    &mut conn,
                                    workflow_table,
                                    workflow_ids,
                                    update,
                                )
                                .await?;
                                Ok((conn, ()))
                            },
                        )
                        .await;
                }
                self.run_transactional_step(
                    caller,
                    step_names::UPDATE_WORKFLOW_ATTRIBUTES,
                    started_at,
                    |mut tx| async move {
                        // A missing workflow's refusal rolls back the update of the others.
                        update_attributes_on(&mut tx, workflow_table, workflow_ids, update).await?;
                        Ok((tx, ()))
                    },
                )
                .await
            },
        )
        .await
    }

    async fn reenqueue_for_recovery(
        &self,
        executor_ids: &[&str],
        application_version: Option<&str>,
        recovery_queue: &str,
    ) -> Result<Vec<String>, Error> {
        if executor_ids.is_empty() {
            return Ok(Vec::new());
        }
        let workflow_table = &self.tables.workflow_status;
        let (workflow_table, pool) = (workflow_table.as_str(), &self.pool);
        let application_name = self.application_name.as_deref();

        with_retry(
            &self.retry_plan,
            "reenqueue_for_recovery",
            move || async move {
                // `started_at_epoch_ms` is cleared because the row has not started yet — leaving the
                // dead run's start time would make the queue wait look like execution. `owner_xid` is
                // cleared because the dead run no longer owns it: should it still be writing, its next
                // write is refused, and the claim that dequeues the row writes its own token.
                //
                // `NULLIF` is for rows this crate did not write: older SDK versions stored "not
                // queued" as the empty string rather than NULL, and without it
                // such a row would keep `''` as its queue name and never be polled by anything.
                let moved: Vec<String> = sqlx::query_scalar(AssertSqlSafe(format!(
                    "UPDATE {workflow_table} \
                     SET status = 'ENQUEUED', \
                         started_at_epoch_ms = NULL, \
                         owner_xid = NULL, \
                         updated_at = {NOW_MS_SQL}, \
                         queue_name = COALESCE(NULLIF(queue_name, ''), $1) \
                     WHERE status = 'PENDING' \
                       AND executor_id = ANY($2) \
                       AND ($3::text IS NULL OR application_version = $3) \
                       AND {application_scope} \
                     RETURNING workflow_uuid",
                    application_scope = application_scope_sql(4),
                )))
                .bind(recovery_queue)
                .bind(executor_ids)
                .bind(application_version)
                .bind(application_name)
                .fetch_all(pool)
                .await?;
                Ok(moved)
            },
        )
        .await
    }

    async fn dead_letter_workflows(
        &self,
        workflow_ids: &[&str],
        min_recovery_attempts: i64,
    ) -> Result<Vec<String>, Error> {
        if workflow_ids.is_empty() {
            return Ok(Vec::new());
        }
        let workflow_table = &self.tables.workflow_status;
        let (workflow_table, pool) = (workflow_table.as_str(), &self.pool);
        with_retry(
            &self.retry_plan,
            "dead_letter_workflows",
            move || async move {
                // In a transaction with the wake of the workflows suspended awaiting their results.
                let mut tx = pool.begin().await?;
                let dead_letter = sqlx::query(AssertSqlSafe(format!(
                    "UPDATE {workflow_table} \
                     SET status = 'MAX_RECOVERY_ATTEMPTS_EXCEEDED', owner_xid = NULL, \
                         deduplication_id = NULL, started_at_epoch_ms = NULL, \
                         updated_at = {NOW_MS_SQL}, completed_at = {NOW_MS_SQL} \
                     WHERE workflow_uuid = ANY($1) AND status = 'PENDING' \
                       AND recovery_attempts >= $2 \
                     RETURNING {FINISHED_RETURNING}"
                )))
                .bind(workflow_ids)
                .bind(min_recovery_attempts);
                let ids = self.finish_workflows(&mut tx, dead_letter).await?;
                tx.commit().await?;
                Ok(ids)
            },
        )
        .await
    }

    async fn cancel_if_timed_out(&self, workflow_id: &str, owner_xid: &str) -> Result<bool, Error> {
        let workflow_table = &self.tables.workflow_status;
        let (workflow_table, pool) = (workflow_table.as_str(), &self.pool);
        with_retry(
            &self.retry_plan,
            "cancel_if_timed_out",
            move || async move {
                // In a transaction with the wake of the workflows suspended awaiting its result.
                let mut tx = pool.begin().await?;
                let cancel = sqlx::query(AssertSqlSafe(format!(
                    "UPDATE {workflow_table} SET {set} \
                     WHERE workflow_uuid = $1 AND owner_xid = $2 AND {timed_out} \
                     RETURNING {FINISHED_RETURNING}",
                    set = cancelled_set_sql(),
                    timed_out = timed_out_where_sql(),
                )))
                .bind(workflow_id)
                .bind(owner_xid);
                let moved = self.finish_workflows(&mut tx, cancel).await?;
                tx.commit().await?;
                Ok(!moved.is_empty())
            },
        )
        .await
    }

    async fn cancel_timed_out_workflows(&self, limit: i64) -> Result<Vec<String>, Error> {
        let workflow_table = &self.tables.workflow_status;
        let (workflow_table, pool) = (workflow_table.as_str(), &self.pool);
        let application_name = self.application_name.as_deref();

        with_retry(
            &self.retry_plan,
            "cancel_timed_out_workflows",
            move || async move {
                // The cutoff is read per attempt, so a retry cancels whatever has since expired.
                // In a transaction with the wake of the workflows suspended awaiting their
                // results.
                let mut tx = pool.begin().await?;
                let sweep = sqlx::query(AssertSqlSafe(timed_out_sweep_sql(workflow_table)))
                    .bind(application_name)
                    .bind(limit);
                let cancelled = self.finish_workflows(&mut tx, sweep).await?;
                tx.commit().await?;
                Ok(cancelled)
            },
        )
        .await
    }

    async fn transition_delayed_workflows(&self) -> Result<u64, Error> {
        let workflow_table = &self.tables.workflow_status;
        let (workflow_table, pool) = (workflow_table.as_str(), &self.pool);
        let application_name = self.application_name.as_deref();
        // A sweep, so it is scoped: releasing a peer's delayed workflow would enqueue it against
        // that peer's schedule rather than its own. Unclaimed rows are still released, which is
        // what lets an application take over work an unnamed client enqueued.

        with_retry(
            &self.retry_plan,
            "transition_delayed_workflows",
            move || async move {
                // The cutoff is the database clock, the one this layer resolves every relative
                // delay against (see `init_workflow`), so a delay ends at the same instant
                // whichever executor runs the release. It is read per attempt on purpose: this is a sweep, not a
                // write a caller is holding an identity for, and a retry should release whatever
                // has since come due rather than replay a stale cutoff.
                //
                // Clearing the debounce key belongs in this statement, not a second one. The id
                // is held only while the workflow is DELAYED; once released the workflow is
                // committed to running, and a later debounce with the same key must start a
                // fresh workflow rather than bounce this one.
                let moved = sqlx::query(AssertSqlSafe(format!(
                    "UPDATE {workflow_table} SET status = 'ENQUEUED', updated_at = {NOW_MS_SQL}, \
                     deduplication_id = CASE WHEN is_debounced THEN NULL \
                                             ELSE deduplication_id END \
                     WHERE status = 'DELAYED' AND delay_until_epoch_ms <= {NOW_MS_SQL} \
                       AND {application_scope}",
                    application_scope = application_scope_sql(1),
                )))
                .bind(application_name)
                .execute(pool)
                .await?
                .rows_affected();
                if moved > 0 {
                    tracing::debug!(moved, "released delayed workflows");
                }
                Ok(moved)
            },
        )
        .await
    }

    async fn cancel_workflows(
        &self,
        workflow_ids: &[&str],
        cancel_children: bool,
        from_workflow: Option<&str>,
        caller: Option<StepCaller<'_>>,
    ) -> Result<Vec<String>, Error> {
        refuse_nuls("workflow_ids", workflow_ids.iter().copied())?;
        // An empty batch still has to reach `run_transactional_step` when there is a caller: the
        // step id was taken where the call was written, so returning here would leave a workflow
        // holding an id nothing recorded, and a replay whose list is no longer empty would perform
        // the operation instead of replaying the first run's answer. Which slot a call occupies —
        // and whether it is recorded — must not depend on what it was passed, the rule the empty
        // waits follow. Without a caller nothing is checked or written anyway, so the short circuit
        // stands there and spares a client a transaction that would do nothing.
        if workflow_ids.is_empty() && caller.is_none() {
            return Ok(Vec::new());
        }
        let started_at = Timestamp::now();

        // The retry wraps the whole cascade, and the cascade is one transaction: a failure
        // partway through rolls back to before the roots were touched, so the next attempt starts
        // from a tree nothing has moved. That is what lets the ids simply accumulate in a local:
        // without the transaction a failed attempt would leave part of the tree cancelled and
        // invisible to the next one, and the ids would have to survive the retry in a `Mutex`.
        let cancelled = with_retry(&self.retry_plan, "cancel_workflows", move || async move {
            self.run_transactional_step(
                caller,
                step_names::CANCEL_WORKFLOW,
                started_at,
                |mut tx| async move {
                    if let Some(caller_id) = from_workflow {
                        refuse_self_target(caller_id, workflow_ids, "cancel")?;
                    }
                    // One statement per *level*, not per workflow: `cancel_batch` takes the whole
                    // frontier and matches it with `= ANY($1)`, so the round trips scale with the
                    // depth of the tree rather than its size.
                    //
                    // Cancelling a level before reading its children is what lets the cascade
                    // catch a child started during the walk. A child start through a `WorkflowRef`
                    // or `DBOS` holds its parent's row `FOR NO KEY UPDATE` until it commits, and
                    // `cancel_batch`'s `UPDATE` conflicts with that lock: a start that locked first
                    // has committed by the time the next level is read, and one that locks later
                    // finds its parent `CANCELLED` and is refused. A `Client` enqueue takes no
                    // such lock and can be missed; see the trait method.
                    let mut cancelled = self.cancel_batch(&mut tx, workflow_ids).await?;
                    if !cancel_children {
                        return Ok((tx, cancelled));
                    }
                    // Owned, because the levels below arrive owned from the database and the set
                    // has to hold both.
                    let mut seen: std::collections::HashSet<String> =
                        workflow_ids.iter().map(|id| (*id).to_owned()).collect();
                    let mut frontier = self.direct_children(&mut tx, workflow_ids).await?;
                    frontier.retain(|c| seen.insert(c.clone()));

                    // Terminates because `seen` only grows and a workflow enters a frontier at
                    // most once.
                    while !frontier.is_empty() {
                        // A cascade that reaches the caller is a cancel of the tree it is inside,
                        // found by the walk itself rather than by reading the caller's ancestry
                        // up front. The levels above are cancelled by now, and returning the
                        // error rolls them back with the rest of the transaction.
                        if let Some(caller_id) = from_workflow
                            && frontier.iter().any(|id| id == caller_id)
                        {
                            let root = self
                                .root_containing(&mut tx, caller_id, workflow_ids)
                                .await?;
                            return Err(Error::InvalidInput {
                                field: "workflow_ids".into(),
                                detail: format!(
                                    "workflow {caller_id} cannot cancel the tree of {root}, which \
                                     contains it"
                                ),
                            });
                        }
                        cancelled.extend(self.cancel_batch(&mut tx, &frontier).await?);
                        let children = self.direct_children(&mut tx, &frontier).await?;
                        frontier = children
                            .into_iter()
                            .filter(|c| seen.insert(c.clone()))
                            .collect();
                    }
                    Ok((tx, cancelled))
                },
            )
            .await
        })
        .await?;

        tracing::debug!(
            requested = workflow_ids.len(),
            cancelled = cancelled.len(),
            cancel_children,
            "cancelled workflows"
        );
        Ok(cancelled)
    }

    async fn resume_workflows(
        &self,
        workflow_ids: &[&str],
        queue_name: Option<&str>,
        queue_partition_key: Option<&str>,
        from_workflow: Option<&str>,
        caller: Option<StepCaller<'_>>,
    ) -> Result<Vec<String>, Error> {
        refuse_nuls("workflow_ids", workflow_ids.iter().copied())?;
        refuse_nuls("queue_name", queue_name)?;
        refuse_nuls("queue_partition_key", queue_partition_key)?;
        // Refused rather than written: an empty queue name is no queue, and an empty partition
        // key is one the partitioned sweep refuses on every poll, which would strand the row.
        for (field, value) in [
            ("queue_name", queue_name),
            ("queue_partition_key", queue_partition_key),
        ] {
            if value == Some("") {
                return Err(Error::InvalidInput {
                    field: field.into(),
                    detail: "must be absent rather than empty".to_owned(),
                });
            }
        }
        // Empty and uncheckpointed, so there is nothing to record and nothing to run: see
        // `cancel_workflows` for why the caller decides this.
        if workflow_ids.is_empty() && caller.is_none() {
            return Ok(Vec::new());
        }
        let workflow_table = self.tables.workflow_status.as_str();
        let started_at = Timestamp::now();

        with_retry(&self.retry_plan, "resume_workflows", move || async move {
            self.run_transactional_step(
                caller,
                step_names::RESUME_WORKFLOW,
                started_at,
                |mut tx| async move {
                    if let Some(caller_id) = from_workflow {
                        refuse_self_target(caller_id, workflow_ids, "resume")?;
                    }
                    // Existence is asked separately because a zero-row update conflates "already
                    // finished" — which is legal — with "no such workflow", which is not. In the
                    // same transaction as the update, so a workflow deleted between the two
                    // cannot make this report a resume that did not happen.
                    let existing: Vec<String> = sqlx::query_scalar(AssertSqlSafe(format!(
                        "SELECT workflow_uuid FROM {workflow_table} WHERE workflow_uuid = ANY($1)"
                    )))
                    .bind(workflow_ids)
                    .fetch_all(&mut *tx)
                    .await?;
                    let missing: Vec<String> = workflow_ids
                        .iter()
                        .filter(|id| !existing.iter().any(|e| e == *id))
                        .map(|id| (*id).to_owned())
                        .collect();
                    if !missing.is_empty() {
                        return Err(Error::NonExistentWorkflow {
                            workflow_ids: missing,
                        });
                    }

                    // `completed_at` and `started_at_epoch_ms` are cleared as well as the
                    // counters: the workflow is going to run again, and leaving them set would
                    // date it to its last attempt. `owner_xid` is cleared because the claim that
                    // dequeues it is the next owner: an execution still running a resumed `PENDING`
                    // workflow is refused at its next write rather than running beside it.
                    let resumed: Vec<String> = sqlx::query_scalar(AssertSqlSafe(format!(
                        "UPDATE {workflow_table} SET status = 'ENQUEUED', \
                         queue_name = COALESCE($2, NULLIF(queue_name, ''), $4), \
                         queue_partition_key = COALESCE($3, NULLIF(queue_partition_key, '')), \
                         recovery_attempts = 0, workflow_deadline_epoch_ms = NULL, owner_xid = NULL, \
                         deduplication_id = NULL, started_at_epoch_ms = NULL, completed_at = NULL, \
                         updated_at = {NOW_MS_SQL}, suspend_key = NULL \
                         WHERE workflow_uuid = ANY($1) AND status NOT IN ('SUCCESS', 'ERROR') \
                         RETURNING workflow_uuid"
                    )))
                    .bind(workflow_ids)
                    .bind(queue_name)
                    .bind(queue_partition_key)
                    .bind(INTERNAL_QUEUE)
                    .fetch_all(&mut *tx)
                    .await?;
                    tracing::debug!(
                        requested = workflow_ids.len(),
                        resumed = resumed.len(),
                        queue_name,
                        queue_partition_key,
                        "resumed workflows"
                    );
                    Ok((tx, resumed))
                },
            )
            .await
        })
        .await
    }

    async fn delete_workflows(
        &self,
        workflow_ids: &[&str],
        delete_children: bool,
        caller: Option<StepCaller<'_>>,
    ) -> Result<u64, Error> {
        refuse_nuls("workflow_ids", workflow_ids.iter().copied())?;
        // Empty and uncheckpointed, so there is nothing to record and nothing to run: see
        // `cancel_workflows` for why the caller decides this.
        if workflow_ids.is_empty() && caller.is_none() {
            return Ok(0);
        }
        let tables = &self.tables;
        let started_at = Timestamp::now();

        with_retry(&self.retry_plan, "delete_workflows", move || async move {
            self.run_transactional_step(
                caller,
                step_names::DELETE_WORKFLOW,
                started_at,
                |mut tx| async move {
                    // **The walk and the refusal are the step's work**, after its replay check, so
                    // the runner records a failure of either as the delete's answer and a replay
                    // reads that back rather than walking a tree that may have changed since.
                    //
                    // A workflow cannot delete itself, and cannot delete an ancestor whose tree it
                    // is inside. The checkpoint for this step is written to `operation_outputs` in
                    // the same transaction as the delete, so it would land as an orphan of the
                    // status row the delete just removed, and the workflow would go on running
                    // with no row to record its outcome on. (Before migration 112 dropped the
                    // foreign key, the same insert failed outright and took the delete down with
                    // it.) Refused with the caller told why, and the transaction rolls back
                    // whatever levels were deleted before the walk reached the caller.
                    //
                    // Only the caller's own id is checked, not its ancestry: an ancestor is a
                    // target only when it was named with `delete_children`, and then the walk
                    // below reaches the caller. A parent deleted on its own leaves this
                    // workflow's row alone.
                    let caller_id = caller.map(|c| c.workflow_id);
                    let refuse = |caller_id: &str| Error::InvalidInput {
                        field: "workflow_ids".into(),
                        detail: format!(
                            "workflow {caller_id} cannot delete itself: the step checkpoint for \
                             the delete is written in the same transaction and would outlive the \
                             row it references"
                        ),
                    };
                    if let Some(caller_id) = caller_id
                        && workflow_ids.contains(&caller_id)
                    {
                        return Err(refuse(caller_id));
                    }

                    // **Each level is deleted before its children are read**, as the cancel
                    // cascade does, one statement per level. The status delete locks each row,
                    // and a child start through a `WorkflowRef` or `DBOS` holds its parent's row
                    // `FOR NO KEY UPDATE` from its owner check to its commit. So either the start
                    // got there first, the delete waited for its commit, and the next level's read
                    // finds the child; or the delete got there first, and the start finds no
                    // parent row and is refused. A `Client` enqueue from a workflow body takes no
                    // such lock and can be missed; see the trait method.
                    let workflow_table = &tables.workflow_status;
                    let delete_level = |ids: Vec<&str>| {
                        sqlx::query(AssertSqlSafe(format!(
                            "DELETE FROM {workflow_table} WHERE workflow_uuid = ANY($1)"
                        )))
                        .bind(ids)
                    };
                    let mut deleted = delete_level(workflow_ids.to_vec())
                        .execute(&mut *tx)
                        .await?
                        .rows_affected();
                    // Descendants arrive owned from the database and are kept alive here; the
                    // roots stay borrowed.
                    let mut descendants: Vec<String> = Vec::new();
                    if delete_children {
                        let mut seen: std::collections::HashSet<String> =
                            workflow_ids.iter().map(|id| (*id).to_owned()).collect();
                        let mut frontier = self.direct_children(&mut tx, workflow_ids).await?;
                        frontier.retain(|c| seen.insert(c.clone()));
                        // Terminates because `seen` only grows and a workflow enters a frontier
                        // at most once.
                        while !frontier.is_empty() {
                            if let Some(caller_id) = caller_id
                                && frontier.iter().any(|id| id == caller_id)
                            {
                                return Err(refuse(caller_id));
                            }
                            deleted += delete_level(frontier.iter().map(String::as_str).collect())
                                .execute(&mut *tx)
                                .await?
                                .rows_affected();
                            let children = self.direct_children(&mut tx, &frontier).await?;
                            descendants.append(&mut frontier);
                            frontier = children
                                .into_iter()
                                .filter(|c| seen.insert(c.clone()))
                                .collect();
                        }
                    }
                    let mut targets: Vec<&str> = workflow_ids.to_vec();
                    targets.extend(descendants.iter().map(String::as_str));
                    let targets = targets.as_slice();

                    // Steps and the two payload tables are deleted by id. None of the three has a
                    // foreign key to `workflow_status` any more — the payload tables never had one,
                    // and migration 112 dropped the steps' — so the status delete no longer takes
                    // them with it. Notifications, events, their history and streams still
                    // declare `ON DELETE CASCADE`, and go with the row. After the status rows, so
                    // a write that held a row's lock while the delete waited on it has committed
                    // by now and goes too.
                    for table in [
                        &tables.workflow_input,
                        &tables.workflow_output,
                        &tables.operation_outputs,
                    ] {
                        sqlx::query(AssertSqlSafe(format!(
                            "DELETE FROM {table} WHERE workflow_uuid = ANY($1)"
                        )))
                        .bind(targets)
                        .execute(&mut *tx)
                        .await?;
                    }
                    tracing::debug!(deleted, targets = targets.len(), "deleted workflows");
                    Ok((tx, deleted))
                },
            )
            .await
        })
        .await
    }

    async fn fork_workflows(
        &self,
        forks: &[Fork<'_>],
        options: &ForkOptions<'_>,
        caller: Option<StepCaller<'_>>,
    ) -> Result<Vec<String>, Error> {
        // Empty and uncheckpointed, so there is nothing to record and nothing to run: see
        // `cancel_workflows` for why the caller decides this.
        if forks.is_empty() && caller.is_none() {
            return Ok(Vec::new());
        }
        options.validate()?;
        for fork in forks {
            fork.validate()?;
        }

        // Generated **outside** the retry, like `init_workflow`'s owner identity and for the same
        // reason: a fresh id on the second attempt would not recognise the first attempt's write,
        // so a lost commit acknowledgement would fork every workflow twice.
        let forked_ids: Vec<String> = forks
            .iter()
            .map(|f| {
                f.forked_id
                    .map_or_else(|| uuid::Uuid::new_v4().to_string(), str::to_owned)
            })
            .collect();
        let original_ids: Vec<&str> = forks.iter().map(|f| f.original_id).collect();
        let start_steps: Vec<i32> = forks.iter().map(|f| f.start_step).collect();

        self.fork_batch(
            &original_ids,
            &forked_ids,
            StartSteps::Given(&start_steps),
            options,
            caller,
        )
        .await
    }

    async fn fork_from(
        &self,
        workflow_ids: &[&str],
        point: ForkPoint<'_>,
        options: &ForkOptions<'_>,
        caller: Option<StepCaller<'_>>,
    ) -> Result<Vec<String>, Error> {
        // Empty and uncheckpointed, so there is nothing to record and nothing to run: see
        // `cancel_workflows` for why the caller decides this.
        if workflow_ids.is_empty() && caller.is_none() {
            return Ok(Vec::new());
        }

        // `MAX(function_id)` is the step itself, not the one after it, so the resolved step
        // *re-runs* — forking from a failure means running the failed step again.
        const LAST_STEP: &str = "MAX(function_id)";
        // A workflow can stop without any step recording an error: a process killed mid-step
        // records nothing. Falling back to the last step resumes it where it stopped, rather
        // than reporting that it has no failure to fork from.
        const LAST_FAILURE: &str =
            "COALESCE(MAX(function_id) FILTER (WHERE error IS NOT NULL), MAX(function_id))";

        options.validate()?;
        if let ForkPoint::StepNamed(name) = point {
            refuse_nul("step_name", name)?;
        }
        // The checks `fork_workflows` makes on each [`Fork`], made here because this builds none:
        // three of the four fork points are not known until the resolve runs, and it runs inside
        // the transaction. Ids are always generated — a caller who is not choosing the step is
        // not choosing the id either.
        let given_step = match point {
            ForkPoint::Step(step) => step,
            _ => 0,
        };
        for &original_id in workflow_ids {
            Fork {
                original_id,
                forked_id: None,
                start_step: given_step,
            }
            .validate()?;
        }

        // Outside the retry and outside the transaction, for the reason `fork_workflows` gives.
        let forked_ids: Vec<String> = workflow_ids
            .iter()
            .map(|_| uuid::Uuid::new_v4().to_string())
            .collect();

        // `ForkPoint::Step` says where to start outright; the other three are searches through
        // each source's own history, and `fork_batch` runs them inside the fork's transaction.
        let given = vec![given_step; workflow_ids.len()];
        let steps = match point {
            ForkPoint::Step(_) => StartSteps::Given(&given),
            ForkPoint::LastFailure => StartSteps::Resolve {
                aggregate: LAST_FAILURE,
                named: None,
            },
            ForkPoint::LastStep => StartSteps::Resolve {
                aggregate: LAST_STEP,
                named: None,
            },
            ForkPoint::StepNamed(name) => StartSteps::Resolve {
                aggregate: LAST_STEP,
                named: Some(name),
            },
        };

        self.fork_batch(workflow_ids, &forked_ids, steps, options, caller)
            .await
    }

    async fn rewind_workflows(
        &self,
        rewinds: &[Rewind<'_>],
        options: &RewindOptions<'_>,
        caller: Option<StepCaller<'_>>,
    ) -> Result<(), Error> {
        // Empty and uncheckpointed, so there is nothing to record and nothing to run: see
        // `cancel_workflows` for why the caller decides this.
        if rewinds.is_empty() && caller.is_none() {
            return Ok(());
        }
        // Every pair is checked, a repeated one included, so a batch is refused for what it was
        // given rather than for what is left of it once the repeats are dropped.
        for rewind in rewinds {
            rewind.validate()?;
        }
        options.validate()?;

        // Once per workflow, its first listing winning: a second rewind of a workflow in the same
        // transaction would find the status the first one wrote rather than the one read for it,
        // and refuse the batch. In id order, which is the order the rows are written and so
        // locked, so two batches that share workflows cannot deadlock each other.
        let mut first_listing: BTreeMap<&str, i32> = BTreeMap::new();
        for rewind in rewinds {
            first_listing
                .entry(rewind.workflow_id)
                .or_insert(rewind.start_step);
        }
        let targets: Vec<Rewind<'_>> = first_listing
            .into_iter()
            .map(|(workflow_id, start_step)| Rewind {
                workflow_id,
                start_step,
            })
            .collect();
        let workflow_ids: Vec<&str> = targets.iter().map(|target| target.workflow_id).collect();
        let (targets, workflow_ids) = (targets.as_slice(), workflow_ids.as_slice());
        let workflow_table = self.tables.workflow_status.as_str();
        let started_at = Timestamp::now();

        with_retry(&self.retry_plan, "rewind_workflows", move || async move {
            self.run_transactional_step(
                caller,
                step_names::REWIND_WORKFLOW,
                started_at,
                |mut tx| async move {
                    // Reached only with a caller, whose step is recorded all the same.
                    if targets.is_empty() {
                        return Ok((tx, ()));
                    }

                    // One read for the batch, locking every row. Locked, so two rewinds that
                    // share a workflow run one after the other: the second waits, then reads the
                    // status the first left, `ENQUEUED`, and is refused for it. Unlocked, both
                    // would pass the check below, and the second's event restore would collide
                    // with the first's: an integrity violation, recorded as a calling workflow's
                    // answer. In id order, so two batches that share workflows take their locks in
                    // the same order rather than deadlocking. `FOR NO KEY UPDATE`, as the owner
                    // check takes it, so inserts that reference a row, such as a message sent to
                    // the workflow, don't wait on the rewind. Each re-enqueue is still guarded on
                    // the status read here.
                    let rows: Vec<(String, String)> = sqlx::query_as(AssertSqlSafe(format!(
                        "SELECT workflow_uuid, status FROM {workflow_table} \
                         WHERE workflow_uuid = ANY($1) \
                         ORDER BY workflow_uuid FOR NO KEY UPDATE"
                    )))
                    .bind(workflow_ids)
                    .fetch_all(&mut *tx)
                    .await?;
                    let mut found: HashMap<String, String> = rows.into_iter().collect();

                    // Every workflow is checked before any is touched, so the refusal names the
                    // first offender in id order whatever the others are.
                    let mut statuses = Vec::with_capacity(targets.len());
                    for target in targets {
                        let Some(status) = found.remove(target.workflow_id) else {
                            return Err(Error::NonExistentWorkflow {
                                workflow_ids: vec![target.workflow_id.to_owned()],
                            });
                        };
                        // Only a terminal workflow is rewound. One that may be running is refused:
                        // its own execution replays from the history this would delete, and a
                        // status this build does not know may be running too.
                        // `MAX_RECOVERY_ATTEMPTS_EXCEEDED` is terminal and passes, deliberately —
                        // see the trait method.
                        let status = WorkflowState::from(status);
                        if !status.is_terminal() {
                            return Err(Error::WorkflowNotRewindable {
                                workflow_id: target.workflow_id.to_owned(),
                                status: status.as_str().to_owned(),
                            });
                        }
                        statuses.push(status);
                    }

                    for (target, status) in targets.iter().zip(&statuses) {
                        test_hook!(
                            crate::test_hooks::points::REWIND_WORKFLOWS,
                            target.workflow_id
                        )?;
                        self.rewind_workflow_on(&mut tx, *target, status, options)
                            .await?;
                    }
                    Ok((tx, ()))
                },
            )
            .await
        })
        .await
    }

    async fn send_message(
        &self,
        message: &Message<'_>,
        serialization: Option<&str>,
        caller: Option<StepCaller<'_>>,
        send_to_forks: bool,
        owner: Option<WorkflowOwner<'_>>,
    ) -> Result<(), Error> {
        // One message is a batch of one everywhere below this line; only the recorded name differs.
        self.deliver(
            std::slice::from_ref(message),
            serialization,
            caller,
            step_names::SEND,
            send_to_forks,
            owner,
        )
        .await
    }

    async fn send_messages(
        &self,
        messages: &[Message<'_>],
        serialization: Option<&str>,
        caller: Option<StepCaller<'_>>,
        send_to_forks: bool,
        owner: Option<WorkflowOwner<'_>>,
    ) -> Result<(), Error> {
        self.deliver(
            messages,
            serialization,
            caller,
            step_names::SEND_BULK,
            send_to_forks,
            owner,
        )
        .await
    }

    async fn recv(
        &self,
        caller: StepCaller<'_>,
        timeout_step_id: i32,
        topic: Option<&str>,
        timeout: Duration,
    ) -> Result<Option<EncodedValue>, Error> {
        refuse_nuls("topic", topic)?;
        // When the receive began, for the record of a failure; a step it records itself is
        // stamped on the database's clock, as the body describes.
        let started_at = Timestamp::now();
        let in_work = AtomicBool::new(false);
        match self
            .recv_attempts(caller, timeout_step_id, topic, timeout, &in_work)
            .await
        {
            Ok(answer) => answer,
            Err(failed) => Err(self
                .answer_failure(
                    caller,
                    step_names::RECV,
                    failed,
                    in_work.load(Ordering::Relaxed),
                    started_at,
                )
                .await),
        }
    }

    async fn write_stream(
        &self,
        caller: StepCaller<'_>,
        key: &str,
        value: &str,
        serialization: Option<&str>,
        written_by: WrittenBy,
    ) -> Result<(), Error> {
        refuse_nul("key", key)?;
        // Derived, not passed: a close is recorded as a close whichever entry point reached it.
        // The label is part of the match, so a user value that encodes to the same text is not.
        let step_name = if is_stream_closed(value, serialization) {
            step_names::CLOSE_STREAM
        } else {
            step_names::WRITE_STREAM
        };
        // Fixed before the retry, as every step token is.
        let timing = StepTiming {
            started_at: Timestamp::now(),
            completed_at: Timestamp::now(),
        };
        let in_work = AtomicBool::new(false);
        match self
            .write_stream_attempts(
                caller,
                step_name,
                key,
                value,
                serialization,
                written_by,
                timing,
                &in_work,
            )
            .await
        {
            Ok(answer) => answer,
            // A write inside a step is that step's work, and its failure is the step's to record.
            Err(failed) if written_by == WrittenBy::Step => Err(failed),
            Err(failed) => Err(self
                .answer_failure(
                    caller,
                    step_name,
                    failed,
                    in_work.load(Ordering::Relaxed),
                    timing.started_at,
                )
                .await),
        }
    }

    async fn close_stream(
        &self,
        caller: StepCaller<'_>,
        key: &str,
        written_by: WrittenBy,
    ) -> Result<(), Error> {
        refuse_nul("key", key)?;
        self.write_stream(caller, key, STREAM_CLOSED, Some(PORTABLE_JSON), written_by)
            .await
    }

    #[cfg(test)]
    fn is_pushing(&self) -> bool {
        PostgresSystemDatabase::is_pushing(self)
    }

    #[cfg(test)]
    fn is_delivering(&self) -> bool {
        PostgresSystemDatabase::is_delivering(self)
    }

    async fn close(&self) {
        // **Before the pool closes**, because the notifier's last act is a database write: whatever
        // it was still holding in its coalescing window goes out, so a value written a moment ago
        // wakes readers elsewhere rather than leaving them to wait out an interval. Doing this
        // after `pool.close()` would turn every such flush into a logged failure.
        self.notifier.stop();
        let task = self.notifier_task.lock().expect("notifier lock").take();
        if let Some(task) = task {
            let _ = task.await;
        }

        // Closing the pool is the whole of it for the waits parked on a polling permit: every
        // in-flight poll's query fails permanently and releases its permit, so a parked waiter
        // acquires, queries, and gets the same failure. Closing the limiter as well would end
        // those waits one query sooner, and buys nothing a test can see.
        self.pool.close().await;

        // The listener is told to stop by the same act — it watches the pool's close event — but
        // being told is not the same as having stopped, and this is where the difference shows.
        // Waiting for it means a caller that closed a handle can rely on nothing of this one's
        // still running, and it is what makes a listener that failed to recognise the shutdown a
        // hang rather than a warning logged every second forever.
        let task = self.listener_task.lock().expect("listener lock").take();
        if let Some(task) = task {
            // The task itself never panics or is aborted, so an error here would be a bug rather
            // than a shutdown to report on; either way the listener is not running.
            let _ = task.await;
        }
    }

    async fn check_step(
        &self,
        workflow_id: &str,
        step_id: i32,
        step_name: &str,
    ) -> Result<Option<StepRecord>, Error> {
        let pool = &self.pool;
        with_retry(&self.retry_plan, "check_step", move || async move {
            let mut conn = pool.acquire().await?;
            let found = self
                .check_step_on(&mut conn, workflow_id, step_id, step_name)
                .await?;
            test_hook!(crate::test_hooks::points::STEP_CHECK, workflow_id)?;
            Ok(found)
        })
        .await
        .map_err(Error::unrecorded)
    }

    async fn check_step_at_or_after(
        &self,
        workflow_id: &str,
        step_id: i32,
    ) -> Result<Option<(i32, String)>, Error> {
        let workflow_table = &self.tables.workflow_status;
        let steps_table = &self.tables.operation_outputs;
        let (workflow_table, steps_table, pool) =
            (workflow_table.as_str(), steps_table.as_str(), &self.pool);

        with_retry(
            &self.retry_plan,
            "check_step_at_or_after",
            move || async move {
                // One statement, so the status and the step come from one snapshot, as in
                // `check_step_on`. The step is one entry of the `(workflow_uuid, function_id)` primary
                // key. **Its subquery names `$1` rather than correlating on `s.workflow_uuid`**:
                // CockroachDB decorrelates a `LATERAL` into a join and applies the `LIMIT` after it,
                // decoding every step from the position to the end of the history, which on a replayed
                // patch is the rest of the workflow. Uncorrelated, the limit stays in the scan on both
                // databases.
                let row = sqlx::query(AssertSqlSafe(format!(
                    "SELECT s.status, o.function_id, o.function_name \
                     FROM {workflow_table} s \
                     LEFT JOIN ( \
                       SELECT function_id, function_name FROM {steps_table} \
                       WHERE workflow_uuid = $1 AND function_id >= $2 \
                       ORDER BY function_id LIMIT 1 \
                     ) o ON TRUE \
                     WHERE s.workflow_uuid = $1"
                )))
                .bind(workflow_id)
                .bind(step_id)
                .fetch_optional(pool)
                .await?;

                let Some(row) = row else {
                    return Err(Error::WorkflowConflict {
                        workflow_id: workflow_id.to_owned(),
                    });
                };
                let status: String = row.try_get("status")?;
                if status == WorkflowState::Cancelled.as_str() {
                    return Err(Error::WorkflowCancelled {
                        workflow_id: workflow_id.to_owned(),
                    });
                }
                // `function_id` is `NOT NULL` in the table, so a NULL is the join finding nothing.
                let Some(found) = row.try_get::<Option<i32>, _>("function_id")? else {
                    return Ok(None);
                };
                Ok(Some((found, row.try_get("function_name")?)))
            },
        )
        .await
        .map_err(Error::unrecorded)
    }

    async fn record_step(
        &self,
        workflow_id: &str,
        step_id: i32,
        step_name: &str,
        outcome: Outcome<'_>,
        serialization: Option<&str>,
        timing: Option<StepTiming>,
        owner_xid: &str,
    ) -> Result<(), Error> {
        let pool = &self.pool;
        with_retry(&self.retry_plan, "record_step", move || async move {
            let mut tx = pool.begin().await?;
            self.check_owner_on(
                &mut tx,
                WorkflowOwner {
                    workflow_id,
                    owner_xid,
                },
            )
            .await?;
            self.record_step_on(
                &mut tx,
                workflow_id,
                step_id,
                step_name,
                outcome,
                serialization,
                timing,
                None,
            )
            .await?;
            tx.commit().await?;
            test_hook!(crate::test_hooks::points::STEP_COMMIT, workflow_id)?;
            Ok(())
        })
        .await
        .map_err(Error::unrecorded)
    }

    #[allow(clippy::too_many_arguments)]
    async fn record_child_result(
        &self,
        parent_workflow_id: &str,
        step_id: i32,
        child_workflow_id: &str,
        outcome: Outcome<'_>,
        serialization: Option<&str>,
        timing: Option<StepTiming>,
        owner_xid: &str,
    ) -> Result<(), Error> {
        refuse_nul("child_workflow_id", child_workflow_id)?;
        let pool = &self.pool;
        with_retry(
            &self.retry_plan,
            "record_child_result",
            move || async move {
                let mut tx = pool.begin().await?;
                self.check_owner_on(
                    &mut tx,
                    WorkflowOwner {
                        workflow_id: parent_workflow_id,
                        owner_xid,
                    },
                )
                .await?;
                self.record_step_on(
                    &mut tx,
                    parent_workflow_id,
                    step_id,
                    step_names::GET_RESULT,
                    outcome,
                    serialization,
                    timing,
                    Some(child_workflow_id),
                )
                .await?;
                tx.commit().await?;
                Ok(())
            },
        )
        .await
        .map_err(Error::unrecorded)
    }

    async fn list_workflow_steps(
        &self,
        workflow_id: &str,
        load_output: bool,
        limit: Option<i64>,
        offset: Option<i64>,
        caller: Option<StepCaller<'_>>,
    ) -> Result<Vec<StepRecord>, Error> {
        refuse_nul("workflow_id", workflow_id)?;
        let steps_table = self.tables.operation_outputs.as_str();
        let started_at = Timestamp::now();

        with_retry(
            &self.retry_plan,
            "list_workflow_steps",
            move || async move {
                self.run_single_statement_step(
                    caller,
                    step_names::LIST_WORKFLOW_STEPS,
                    started_at,
                    |mut conn| async move {
                        let mut q = step_listing_query(
                            steps_table,
                            workflow_id,
                            load_output,
                            limit,
                            offset,
                        );
                        let rows = q.build().fetch_all(&mut *conn).await?;
                        let steps: Vec<StepRecord> = rows
                            .iter()
                            .map(|r| step_from_row(r, workflow_id))
                            .collect::<Result<_, _>>()?;
                        Ok((conn, steps))
                    },
                )
                .await
            },
        )
        .await
    }

    async fn record_sleep(
        &self,
        caller: StepCaller<'_>,
        duration: Duration,
    ) -> Result<WakeTime, Error> {
        self.checkpoint_sleep(
            caller.workflow_id,
            caller.step_id,
            duration,
            SleepKind::Durable(caller.codec),
            caller.owner_xid,
        )
        .await
    }

    async fn recorded_recv(
        &self,
        caller: StepCaller<'_>,
    ) -> Result<Option<Option<EncodedValue>>, Error> {
        match self
            .check_step(caller.workflow_id, caller.step_id, step_names::RECV)
            .await?
        {
            Some(step) => replayed_read(step, caller, step_names::RECV).map(Some),
            None => Ok(None),
        }
    }

    async fn record_recv_deadline(
        &self,
        owner: WorkflowOwner<'_>,
        timeout_step_id: i32,
        timeout: Duration,
    ) -> Result<WakeTime, Error> {
        self.checkpoint_sleep(
            owner.workflow_id,
            timeout_step_id,
            timeout,
            SleepKind::Deadline,
            owner.owner_xid,
        )
        .await
    }

    async fn set_event(
        &self,
        caller: StepCaller<'_>,
        key: &str,
        value: &str,
        serialization: Option<&str>,
    ) -> Result<(), Error> {
        refuse_nul("key", key)?;
        // Fixed before the retry, like every other step token: a second attempt is recording the
        // same step, and a fresh clock reading would look like a step recorded twice.
        let timing = StepTiming {
            started_at: Timestamp::now(),
            completed_at: Timestamp::now(),
        };
        let in_work = AtomicBool::new(false);
        match self
            .set_event_attempts(caller, key, value, serialization, timing, &in_work)
            .await
        {
            Ok(answer) => answer,
            Err(failed) => Err(self
                .answer_failure(
                    caller,
                    step_names::SET_EVENT,
                    failed,
                    in_work.load(Ordering::Relaxed),
                    timing.started_at,
                )
                .await),
        }
    }

    async fn get_event(
        &self,
        workflow_id: &str,
        key: &str,
        timeout: Duration,
        caller: Option<GetEventCaller<'_>>,
    ) -> Result<Option<EncodedValue>, Error> {
        refuse_nul("workflow_id", workflow_id)?;
        refuse_nul("key", key)?;
        // When the read began, for the record of a failure; a step it records itself is stamped
        // on the database's clock, as the body describes.
        let started_at = Timestamp::now();
        let in_work = AtomicBool::new(false);
        match self
            .get_event_attempts(workflow_id, key, timeout, caller, &in_work)
            .await
        {
            Ok(answer) => answer,
            Err(failed) => match caller {
                Some(caller) => Err(self
                    .answer_failure(
                        caller.step_caller(),
                        step_names::GET_EVENT,
                        failed,
                        in_work.load(Ordering::Relaxed),
                        started_at,
                    )
                    .await),
                // Outside a workflow nothing is checkpointed, and a failure is the caller's
                // answer as it is.
                None => Err(failed),
            },
        }
    }

    async fn get_all_notifications(
        &self,
        workflow_id: &str,
    ) -> Result<Vec<NotificationRecord>, Error> {
        refuse_nul("workflow_id", workflow_id)?;
        let notifications_table = &self.tables.notifications;
        let (notifications_table, pool) = (notifications_table.as_str(), &self.pool);

        with_retry(&self.retry_plan, "get_all_notifications", move || async move {
            // `consumed` rather than a delete on receive, so this reports everything the workflow
            // was sent and not merely what is still waiting.
            let rows = sqlx::query(AssertSqlSafe(format!(
                "SELECT message_uuid, topic, message, serialization, created_at_epoch_ms, \
                 consumed \
                 FROM {notifications_table} WHERE destination_uuid = $1 ORDER BY created_at_epoch_ms"
            )))
            .bind(workflow_id)
            .fetch_all(pool)
            .await?;

            rows.iter()
                .map(|row| {
                    Ok(NotificationRecord {
                        message_uuid: row.try_get("message_uuid")?,
                        // The default topic is stored as a sentinel every SDK writes and
                        // recognises, and read back as the absence of a topic it stands for.
                        topic: row
                            .try_get::<Option<String>, _>("topic")?
                            .filter(|topic| topic != NULL_TOPIC),
                        message: row.try_get("message")?,
                        serialization: row.try_get("serialization")?,
                        created_at: Timestamp::from_epoch_ms(row.try_get("created_at_epoch_ms")?),
                        consumed: row.try_get("consumed")?,
                    })
                })
                .collect()
        })
        .await
    }

    async fn get_all_events(&self, workflow_id: &str) -> Result<Vec<EventRecord>, Error> {
        refuse_nul("workflow_id", workflow_id)?;
        let events_table = &self.tables.workflow_events;
        let (events_table, pool) = (events_table.as_str(), &self.pool);

        with_retry(&self.retry_plan, "get_all_events", move || async move {
            // Ordered by key, which the table does not do for us: its primary key is
            // `(workflow_uuid, key)`, so this is a range scan that happens to be sorted, but
            // saying so keeps the result stable if that ever changes.
            let rows = sqlx::query(AssertSqlSafe(format!(
                "SELECT key, value, serialization FROM {events_table} \
                 WHERE workflow_uuid = $1 ORDER BY key"
            )))
            .bind(workflow_id)
            .fetch_all(pool)
            .await?;

            rows.iter()
                .map(|row| {
                    Ok(EventRecord {
                        key: row.try_get("key")?,
                        value: row.try_get("value")?,
                        serialization: row.try_get("serialization")?,
                    })
                })
                .collect()
        })
        .await
    }

    async fn read_stream_values(
        &self,
        workflow_id: &str,
        key: &str,
        offset: i32,
        limit: i32,
    ) -> Result<StreamRead, Error> {
        refuse_nul("workflow_id", workflow_id)?;
        refuse_nul("key", key)?;
        let workflow_table = self.tables.workflow_status.as_str();
        let streams_table = self.tables.streams.as_str();
        let (pool, polling) = (&self.pool, &self.polling);
        // `workflow_status` drives the join, so the statement returns at least one row whenever
        // the workflow exists — with or without values in the range — and none only when it does
        // not. The join predicate carries the key and the range rather than the `WHERE` clause,
        // which is what makes that distinction possible at all.
        //
        // `"offset"` is quoted throughout because it is a reserved word, and aliased on the way out
        // so it can be read back plainly. The range is on the `(workflow_uuid, key, offset)`
        // primary key, and its upper bound is computed here so an offset near the top of the
        // column's range cannot overflow in SQL.
        let select = format!(
            "SELECT w.status AS status, s.value AS value, s.serialization AS serialization, \
             s.\"offset\" AS stream_offset \
             FROM {workflow_table} w \
             LEFT OUTER JOIN {streams_table} s \
               ON s.workflow_uuid = w.workflow_uuid AND s.key = $2 \
              AND s.\"offset\" >= $3 AND s.\"offset\" < $4 \
             WHERE w.workflow_uuid = $1 \
             ORDER BY s.\"offset\""
        );
        let select = &select;
        if limit < 1 {
            return Err(Error::InvalidInput {
                field: "limit".into(),
                detail: format!("must be at least 1, got {limit}"),
            });
        }
        let end = i64::from(offset) + i64::from(limit);

        with_retry(&self.retry_plan, "read_stream_values", move || async move {
            // A reader calls this once per page and then once per interval while it waits, so it
            // is a poll like the others and is capped like them. Inside the retried region, so a
            // call that is backing off is not holding a permit through its backoff.
            let _permit = polling
                .acquire()
                .await
                .expect("the polling limiter is never closed");
            let rows = sqlx::query(AssertSqlSafe(select.clone()))
                .bind(workflow_id)
                .bind(key)
                .bind(offset)
                .bind(end)
                .fetch_all(pool)
                .await?;

            // No row at all means no such workflow — the outer table drives the join. Reported
            // rather than returned as an absent status, because a stream nobody can write to is not
            // a stream that is merely empty, and every engine turns the null status into this same
            // error the moment it sees one.
            let Some(first) = rows.first() else {
                return Err(Error::NonExistentWorkflow {
                    workflow_ids: vec![workflow_id.to_owned()],
                });
            };
            let status = WorkflowState::from(first.try_get::<String, _>("status")?);

            // `streams."offset"` is `NOT NULL`, so a NULL here can only mean the join matched
            // nothing: the range is empty, and the one row is the workflow alone.
            //
            // Kept only while the offsets run on without a gap from `offset`, so `values[i]` is
            // always the value at `offset + i`. Offsets are dense — a write takes the one after the
            // highest present — so a gap is not expected; the check keeps that an invariant of
            // this method rather than of every writer.
            let mut values = Vec::with_capacity(rows.len());
            for (expected, row) in (i64::from(offset)..).zip(&rows) {
                match row.try_get::<Option<i32>, _>("stream_offset")? {
                    Some(at) if i64::from(at) == expected => values.push(EncodedValue {
                        value: row.try_get("value")?,
                        serialization: row.try_get("serialization")?,
                    }),
                    _ => break,
                }
            }

            Ok(StreamRead { status, values })
        })
        .await
    }

    async fn await_stream_values(
        &self,
        workflow_id: &str,
        key: &str,
        offset: i32,
        limit: i32,
        deadline: Option<Timestamp>,
        polling_interval: Duration,
    ) -> Result<AwaitedStream, Error> {
        refuse_nul("workflow_id", workflow_id)?;
        refuse_nul("key", key)?;
        // **Before the first look, never after.** A caller that looked first and registered second
        // would miss a value written in between and then wait out a whole interval for it. The loop
        // below delivers on its own; a wakeup only shortens it.
        let mut subscription = self.notify.subscribe(stream_key(workflow_id, key));
        // Set once the producer is seen to have stopped, so the next empty look ends the stream
        // rather than waiting. See the trait method for why one more look is owed.
        let mut final_look = false;
        let mut warned_unknown = false;

        loop {
            // Any wakeup queued by now is for a write this look will see, so it is spent here:
            // left queued, it would cut the wait below short for nothing new.
            subscription.clear();
            let read = self
                .read_stream_values(workflow_id, key, offset, limit)
                .await?;
            if !read.values.is_empty() {
                return Ok(AwaitedStream::Values(read.values));
            }
            if final_look {
                return Ok(AwaitedStream::Ended);
            }
            // A `DELAYED` producer has not started, and will write when it does; a parked one will
            // not write unless someone resumes it. One in a status this build does not know may
            // still write.
            if read.status.is_terminal() {
                final_look = true;
                continue;
            }
            warn_unknown_status_once(&mut warned_unknown, workflow_id, &read.status);

            // Bounded by the interval whatever the listener is doing: a value arriving is pushed,
            // but the producer *ending* is not, in any implementation.
            let mut wait = polling_interval;
            if let Some(deadline) = deadline {
                // Past the deadline and exactly on it are the same answer, folded here so a
                // zero-length wait never turns into a spin.
                let remaining = deadline
                    .duration_since(Timestamp::now())
                    .unwrap_or(Duration::ZERO);
                if remaining.is_zero() {
                    return Ok(AwaitedStream::TimedOut);
                }
                wait = wait.min(remaining);
            }
            // Elapsing is not an error: both outcomes mean look again.
            let _ = crate::rt::timeout(wait, subscription.notified()).await;
        }
    }

    async fn get_all_stream_entries(&self, workflow_id: &str) -> Result<Vec<StreamRecord>, Error> {
        refuse_nul("workflow_id", workflow_id)?;
        let streams_table = &self.tables.streams;
        let (streams_table, pool) = (streams_table.as_str(), &self.pool);

        with_retry(
            &self.retry_plan,
            "get_all_stream_entries",
            move || async move {
                // `"offset"` is quoted because it is a reserved word, and ordering by it is what
                // makes the result a stream rather than a bag.
                let rows = sqlx::query(AssertSqlSafe(format!(
                    "SELECT key, \"offset\", value, serialization, function_id \
                     FROM {streams_table} \
                     WHERE workflow_uuid = $1 ORDER BY key, \"offset\""
                )))
                .bind(workflow_id)
                .fetch_all(pool)
                .await?;

                rows.iter()
                    .map(|row| {
                        Ok(StreamRecord {
                            key: row.try_get("key")?,
                            offset: row.try_get("offset")?,
                            value: row.try_get("value")?,
                            serialization: row.try_get("serialization")?,
                            step_id: row.try_get("function_id")?,
                        })
                    })
                    .collect()
            },
        )
        .await
    }

    async fn create_application_version(
        &self,
        version_name: &str,
        application_name: Option<&str>,
    ) -> Result<(), Error> {
        refuse_nul("version_name", version_name)?;
        refuse_nuls("application_name", application_name)?;
        let versions_table = &self.tables.application_versions;
        // Generated outside the retry, like every other identity here. It matters less than
        // `creator_xid` does — a retry finds the row already there and claims nothing — but the
        // rule is worth keeping uniform.
        let version_id = uuid::Uuid::new_v4().to_string();
        let (versions_table, pool, version_id) =
            (versions_table.as_str(), &self.pool, version_id.as_str());
        let application_name = application_name.or(self.application_name.as_deref());

        with_retry(
            &self.retry_plan,
            "create_application_version",
            move || async move {
                let mut tx = pool.begin().await?;

                // Claim a pre-ownership row where it stands, rather than inserting a second one.
                //
                // Today it could not insert one anyway: migration 13's global unique on
                // `version_name` swallows it, and the row would stay unclaimed forever. So this
                // is what adopts a version registered before ownership existed.
                //
                // 106 and 107's per-application keys are already in place beside it, and are
                // strictly weaker — the global unique implies both, so they reject nothing extra
                // today. They exist so that unique can be dropped later without a window where
                // nothing enforces uniqueness; that drop is a future shared migration, blocked
                // until every SDK reaching a database is past 107.
                //
                // Once it lands, a second row does become possible — and it would carry a fresh
                // `version_timestamp`, which is what `ORDER BY version_timestamp DESC LIMIT 1`
                // reads as latest. An operator who had pinned an older version by promoting it
                // would find the pin silently undone, and schedules enqueueing against the
                // version they rolled back from.
                //
                // Guarded on `IS NULL` so it can only ever claim what nobody holds.
                let claimed = sqlx::query(AssertSqlSafe(format!(
                    "UPDATE {versions_table} SET application_name = $1 \
                     WHERE version_name = $2 AND application_name IS NULL"
                )))
                .bind(application_name)
                .bind(version_name)
                .execute(&mut *tx)
                .await?
                .rows_affected();

                if claimed == 0 {
                    // Targetless `DO NOTHING`, deliberately: naming `(version_name)` as the
                    // arbiter would stop working the moment migration 13's global uniqueness is
                    // dropped in favour of 106 and 107's per-application keys. Without a target
                    // it absorbs whichever unique index happens to fire, which is what a
                    // concurrent registrar trips.
                    sqlx::query(AssertSqlSafe(format!(
                        "INSERT INTO {versions_table} (version_id, version_name, application_name) \
                         VALUES ($1, $2, $3) ON CONFLICT DO NOTHING"
                    )))
                    .bind(version_id)
                    .bind(version_name)
                    .bind(application_name)
                    .execute(&mut *tx)
                    .await?;
                }

                // Read back, because both writes above decline silently: the `UPDATE` matches
                // nothing and the `INSERT` does nothing whether the row is this application's
                // own or a peer's, and only one of those is acceptable.
                resolve_owning_application(
                    &mut tx,
                    versions_table,
                    "version_name",
                    version_name,
                    application_name,
                    "Application version",
                )
                .await?;

                tx.commit().await?;
                Ok(())
            },
        )
        .await
    }

    async fn list_application_versions(&self) -> Result<Vec<VersionInfo>, Error> {
        let versions_table = &self.tables.application_versions;
        let (versions_table, pool) = (versions_table.as_str(), &self.pool);
        let application_name = self.application_name.as_deref();

        with_retry(
            &self.retry_plan,
            "list_application_versions",
            move || async move {
                let rows = sqlx::query(AssertSqlSafe(format!(
                    "SELECT {VERSION_COLUMNS} FROM {versions_table} \
                     WHERE {application_scope} \
                     ORDER BY version_timestamp DESC",
                    application_scope = application_scope_sql(1),
                )))
                .bind(application_name)
                .fetch_all(pool)
                .await?;
                rows.iter().map(version_from_row).collect()
            },
        )
        .await
    }

    async fn get_latest_application_version(
        &self,
        application_name: Option<&str>,
    ) -> Result<Option<VersionInfo>, Error> {
        refuse_nuls("application_name", application_name)?;
        let versions_table = &self.tables.application_versions;
        let (versions_table, pool) = (versions_table.as_str(), &self.pool);
        let application_name = application_name.or(self.application_name.as_deref());

        with_retry(
            &self.retry_plan,
            "get_latest_application_version",
            move || async move {
                let row = latest_version_query(versions_table, application_name)
                    .fetch_optional(pool)
                    .await?;
                row.as_ref().map(version_from_row).transpose()
            },
        )
        .await
    }

    async fn promote_application_version(
        &self,
        version_name: &str,
        application_name: Option<&str>,
    ) -> Result<(), Error> {
        refuse_nul("version_name", version_name)?;
        refuse_nuls("application_name", application_name)?;
        let versions_table = &self.tables.application_versions;
        let (versions_table, pool) = (versions_table.as_str(), &self.pool);
        let application_name = application_name.or(self.application_name.as_deref());

        with_retry(
            &self.retry_plan,
            "promote_application_version",
            move || async move {
                let mut tx = pool.begin().await?;

                let owner = resolve_owning_application(
                    &mut tx,
                    versions_table,
                    "version_name",
                    version_name,
                    application_name,
                    "Application version",
                )
                .await?;

                // The highest stamp the caller's own latest read considers, read the way
                // `latest_version_sql` reads it so each probe is one entry of an index: the
                // caller's rows and the unclaimed ones, or every row for a nameless caller. Scoped
                // by the caller's name rather than by `owner`, which a nameless caller takes from
                // the row: its latest read spans every application, so scoping to the owner could
                // report success while a peer's version stayed its latest. `ORDER BY ... LIMIT 1`
                // rather than `MAX`, since an `IS NULL` probe only uses migration 125's index when
                // it orders by the constant `application_name` too. Held below `bigint`'s ceiling
                // before the `+ 1`, so a version stamped at the largest value does not make every
                // later promotion overflow: the promotion then ties it.
                let probe = |filter: &str| {
                    format!(
                        "COALESCE((SELECT version_timestamp FROM {versions_table} {filter} \
                                   ORDER BY application_name, version_timestamp DESC LIMIT 1), 0)"
                    )
                };
                let highest = if application_name.is_some() {
                    format!(
                        "GREATEST({}, {})",
                        probe("WHERE application_name = $2"),
                        probe("WHERE application_name IS NULL")
                    )
                } else {
                    format!(
                        "COALESCE((SELECT version_timestamp FROM {versions_table} \
                                   ORDER BY version_timestamp DESC LIMIT 1), 0)"
                    )
                };

                // One statement, so the stamp is computed against the rows as the write sees
                // them. Scoped to the resolved row, not to the name alone: once 106 and 107's
                // per-application keys replace migration 13's, one `version_name` may exist per
                // application and a bare name match would retime every copy. The `SET` also
                // claims an unclaimed row, which would otherwise stay every peer's latest.
                sqlx::query(AssertSqlSafe(format!(
                    "UPDATE {versions_table} SET \
                       version_timestamp = \
                         GREATEST({CLOCK_MS_SQL}, LEAST({highest}, 9223372036854775806) + 1), \
                       application_name = $2 \
                     WHERE version_name = $1 \
                       AND (application_name IS NULL OR application_name = $2)"
                )))
                .bind(version_name)
                .bind(owner.as_deref())
                .execute(&mut *tx)
                .await?;

                tx.commit().await?;
                Ok(())
            },
        )
        .await
    }

    async fn upsert_queue(
        &self,
        queue: &NewQueue<'_>,
        on_existing: OnExistingQueue,
    ) -> Result<UpsertedQueue, Error> {
        queue.validate()?;
        let queues_table = self.tables.queues.as_str();
        let pool = &self.pool;
        let application_name = queue.application_name.or(self.application_name.as_deref());

        with_retry(&self.retry_plan, "upsert_queue", move || async move {
            let mut tx = pool.begin().await?;

            // A peer holding the name is refused in either mode: the name is the queue's address,
            // so registering over it would point this application at a peer's work.
            let owner = resolve_owning_application(
                &mut tx,
                queues_table,
                "name",
                queue.name,
                application_name,
                "Queue",
            )
            .await?;

            // Insert first, because only the insert can tell a row this call created from one it
            // found. `ON CONFLICT DO NOTHING` waits out a peer's uncommitted insert of the same
            // name, so of two first registrations exactly one gets its row back. A read beforehand
            // cannot decide it: `FOR UPDATE` locks nothing while the row is absent, so both would
            // find nothing and both report creating the queue. Looped because the row the conflict
            // found can be deleted before the lock below reaches it.
            let before = loop {
                let inserted = bind_new_queue(
                    sqlx::query(AssertSqlSafe(format!(
                        "INSERT INTO {queues_table} \
                         (name, concurrency, worker_concurrency, rate_limit_max, \
                          rate_limit_period_sec, priority_enabled, partition_queue, \
                          partition_concurrency, partition_worker_concurrency, \
                          partition_rate_limit_max, partition_rate_limit_period_sec, \
                          polling_interval_sec, updated_at, application_name) \
                         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, {NOW_MS_SQL}, $13) \
                         ON CONFLICT (name) DO NOTHING \
                         RETURNING {QUEUE_COLUMNS}"
                    ))),
                    queue,
                    owner.as_deref(),
                )
                .fetch_optional(&mut *tx)
                .await?;
                if let Some(row) = inserted {
                    let after = queue_from_row(&row)?;
                    tx.commit().await?;
                    return Ok(UpsertedQueue {
                        before: None,
                        after,
                    });
                }

                // Found rather than created. Locked, so the row returned as the one replaced is
                // the one the update below actually replaces.
                let found = sqlx::query(AssertSqlSafe(format!(
                    "SELECT {QUEUE_COLUMNS} FROM {queues_table} WHERE name = $1 FOR UPDATE"
                )))
                .bind(queue.name)
                .fetch_optional(&mut *tx)
                .await?;
                if let Some(row) = found {
                    break queue_from_row(&row)?;
                }
            };

            // Asked again of the locked row, because the conflict says nothing about who holds
            // it: a peer may have registered the name since the first resolve.
            let owner = resolve_owning_application(
                &mut tx,
                queues_table,
                "name",
                queue.name,
                application_name,
                "Queue",
            )
            .await?;

            let after = match on_existing {
                // The stored row stands, and it is what a caller's dequeues will honour.
                OnExistingQueue::Leave => before.clone(),
                // Ownership is claimed, never taken: `COALESCE` leaves a row that already has an
                // owner alone. The stored limits are a different matter — those the caller asked
                // to replace.
                OnExistingQueue::Update => {
                    let row = bind_new_queue(
                        sqlx::query(AssertSqlSafe(format!(
                            "UPDATE {queues_table} SET \
                               concurrency = $2, worker_concurrency = $3, rate_limit_max = $4, \
                               rate_limit_period_sec = $5, priority_enabled = $6, \
                               partition_queue = $7, partition_concurrency = $8, \
                               partition_worker_concurrency = $9, partition_rate_limit_max = $10, \
                               partition_rate_limit_period_sec = $11, polling_interval_sec = $12, \
                               updated_at = {NOW_MS_SQL}, \
                               application_name = COALESCE(application_name, $13) \
                             WHERE name = $1 \
                             RETURNING {QUEUE_COLUMNS}"
                        ))),
                        queue,
                        owner.as_deref(),
                    )
                    .fetch_one(&mut *tx)
                    .await?;
                    queue_from_row(&row)?
                }
            };

            tx.commit().await?;
            Ok(UpsertedQueue {
                before: Some(before),
                after,
            })
        })
        .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn start_queued_workflows(
        &self,
        queue: &QueueRecord,
        executor_id: &str,
        application_version: &str,
        owner_xid: &str,
        partition_key: Option<&str>,
        local_running_count: i64,
        partition_local_running_count: i64,
    ) -> Result<Dequeued, Error> {
        // Refused rather than matched, because no row written through this crate can hold it:
        // `NewWorkflow` and `ForkOptions` both reject an empty partition key on the way in.
        // Accepting it here would select nothing and report an empty partition, which reads as
        // "no work" rather than as the mistake it is. Other SDKs on the same database do not all
        // treat an empty key this way — some normalise it to no key — so whether it should be
        // refused or normalised is an open question.
        if partition_key == Some("") {
            return Err(Error::InvalidInput {
                field: "partition_key".into(),
                detail: "must be absent rather than empty".to_owned(),
            });
        }
        // A partitioned queue's per-partition limits are counted within a key, so a claim with no
        // key would take from every partition bounded only by the queue-wide limits. Nothing that
        // claims a partitioned queue does that: it walks the partitions, or sweeps them.
        if partition_key.is_none() && queue.is_partitioned() {
            return Err(Error::InvalidInput {
                field: "partition_key".into(),
                detail: format!(
                    "queue {:?} is partitioned, so a claim from it needs a partition key",
                    queue.name
                ),
            });
        }

        let workflow_table = self.tables.workflow_status.as_str();
        let pool = &self.pool;
        let application_name = self.application_name.as_deref();

        // Every count below has to match what the selection would take, or a limit is enforced
        // against a population this executor cannot dequeue from.
        let owner_predicate = application_scope_sql(1);
        let owner_predicate = owner_predicate.as_str();
        // No partition asked for means every partition, so a null parameter drops the clause
        // rather than matching rows whose key is null. Only the *per-partition* limits and the
        // selection wear it: a queue-wide limit counts the whole queue whichever partition this
        // call is sweeping, which is what makes the two scopes independent.
        let partition_predicate = "($2::text IS NULL OR queue_partition_key = $2)";
        // Whether any limit here is a budget peer executors spend from as well. Worker
        // concurrency is not one: it is answered from this process's own running count.
        let has_shared_budget = queue.concurrency.is_some()
            || queue.partition_concurrency.is_some()
            || queue.rate_limit.is_some()
            || queue.partition_rate_limit.is_some();
        // Whether this call claims from one partition of a queue whose budget spans every
        // partition. Two calls claiming different keys then spend the same queue-wide total, so
        // the lock they take has to be the whole queue's rather than their partition's.
        let budget_spans_partitions =
            partition_key.is_some() && (queue.concurrency.is_some() || queue.rate_limit.is_some());
        // Marks the rows a limited queue started, which is what the windows below count and why
        // cancelling clears it. A limit at either scope makes a start countable: flagging only
        // queue-wide starts would leave a per-partition window counting nothing, and the limit it
        // measures unenforceable.
        let rate_limited = queue.rate_limit.is_some() || queue.partition_rate_limit.is_some();
        // The window's width, which the database subtracts from its own clock — see
        // [`NOW_MS_SQL`]. Fixed for the run, since only the instant it is subtracted from moves.
        //
        // Saturating: a period longer than `i64` milliseconds can hold opens the window before
        // the epoch, which counts every start there has ever been — the right answer for a limit
        // whose window never closes.
        let period_ms = |limit: Option<RateLimit>| {
            limit.map_or(0, |limit| {
                i64::try_from(limit.period.as_millis()).unwrap_or(i64::MAX)
            })
        };
        let rate_limit_period_ms = period_ms(queue.rate_limit);
        let partition_rate_limit_period_ms = period_ms(queue.partition_rate_limit);

        // How many this executor may take under every limit the queue carries: the tightest of
        // them, and `None` when it carries none. Deliberately not a capturing closure, so
        // `max_tasks` can be checked against zero after each limit while it is live.
        let narrow = |current: Option<i64>, available: i64| -> Option<i64> {
            Some(current.map_or(available, |taken: i64| taken.min(available)))
        };
        // Checked after every limit rather than after each group, so the claim can name the limit
        // that closed it, as `Dequeued::Stopped`: the first in this order to reach zero.

        // **The worker limits first, and before any transaction**, because they cost no query:
        // they are answered from what this process is already running rather than from the
        // database, which cannot see a running workflow that has not written a step yet. Checked
        // before the claim lock below, so a worker with no room never holds a lock a peer with
        // room is waiting on.
        let mut worker_max_tasks: Option<i64> = None;
        if let Some(worker_concurrency) = queue.worker_concurrency {
            worker_max_tasks = narrow(
                worker_max_tasks,
                (i64::from(worker_concurrency) - local_running_count).max(0),
            );
            if worker_max_tasks == Some(0) {
                return Ok(Dequeued::Stopped(DequeueStop::WorkerConcurrency));
            }
        }
        if let Some(worker_concurrency) = queue.partition_worker_concurrency
            && partition_key.is_some()
        {
            worker_max_tasks = narrow(
                worker_max_tasks,
                (i64::from(worker_concurrency) - partition_local_running_count).max(0),
            );
            if worker_max_tasks == Some(0) {
                return Ok(Dequeued::Stopped(DequeueStop::PartitionWorkerConcurrency));
            }
        }

        // **A claim that spends a shared budget serializes on a lock over that budget.** Row
        // locks alone do not make two claimers collide: each locks the head it picked, and two
        // claimers pick different heads whenever their candidates differ — a higher-priority row
        // enqueued between their reads, or two application versions each selecting its own rows.
        // Both then count the same running total, lock different rows, and commit, and a limit of
        // one runs two workflows. No isolation level short of `SERIALIZABLE` sees that, and
        // `SERIALIZABLE` answers routine concurrent polls with aborts and backoff.
        //
        // So the claim first takes a transaction-scoped advisory lock on the budget's scope: the
        // partition when every shared limit it spends is the partition's, and the whole queue when
        // any is queue-wide. The lock key is part of the on-database protocol, so claimers in any
        // language on the same queue exclude each other, provided they are recent enough to take
        // it.
        //
        // Not on CockroachDB, which grants every advisory lock: there the claim runs at
        // `SERIALIZABLE` instead, and the loser of a race is aborted.
        let claim_lock = if has_shared_budget && self.claims_take_locks().await? {
            let scope = if budget_spans_partitions {
                None
            } else {
                partition_key
            };
            let stop = if scope.is_some() {
                DequeueStop::PartitionClaimLock
            } else {
                DequeueStop::ClaimLock
            };
            Some((queue_claim_lock_key(&self.schema, &queue.name, scope), stop))
        } else {
            None
        };

        // **The isolation level is pinned, never left to the server's default.** Under the claim
        // lock it has to be read committed: each statement then sees what the lock's previous
        // holder committed, where a snapshot taken any earlier — at repeatable read, when the
        // lock statement starts, before the lock is granted — would count a stale total and admit
        // past the budget. A database, role or connection defaulting to repeatable read is
        // ordinary configuration, so the claim does not trust the default. Without the lock, a
        // shared budget runs at serializable (CockroachDB, which can default to read committed).
        // Without a shared budget nothing here reads a total, but it still runs at read committed:
        // at repeatable read a `SKIP LOCKED` that reaches a row a peer has just claimed fails with
        // a serialization error, and the caller backs off from what is only ordinary contention.
        let begin = match claim_lock {
            Some(_) => "BEGIN ISOLATION LEVEL READ COMMITTED",
            None if has_shared_budget => "BEGIN ISOLATION LEVEL SERIALIZABLE",
            None => "BEGIN ISOLATION LEVEL READ COMMITTED",
        };

        // Conflicts are not replayed here. A claim expects to lose races to its peers — a `NOWAIT`
        // row lock a peer holds, or on CockroachDB a serialization failure — and its caller's
        // answer to a lost one, poll again later or skip this partition, is the right one, which a
        // replay underneath it would hide.
        let plan = self.retry_plan.without_conflict_replay();
        with_retry(&plan, "start_queued_workflows", move || async move {
            let mut tx = pool.begin_with(begin).await?;

            if let Some((key, stop)) = claim_lock {
                let acquired: bool = sqlx::query_scalar("SELECT pg_try_advisory_xact_lock($1)")
                    .bind(key)
                    .fetch_one(&mut *tx)
                    .await?;
                if !acquired {
                    tx.commit().await?;
                    // A peer is claiming from this budget right now, so it still has work; the
                    // next poll tries again, with no backoff, since the peer commits in moments.
                    tracing::debug!(queue = %queue.name, ?stop, "a peer holds the claim lock");
                    return Ok(Dequeued::Stopped(stop));
                }
            }

            let mut max_tasks = worker_max_tasks;

            // Then the rate limits, read as slots left in a rolling window rather than as a yes
            // or no: bounding the claim by what is left means a backlogged queue locks only the
            // rows it can actually start, which matters because the lock below may be `NOWAIT`.
            //
            // Twice over when a partition is named: the queue-wide window counts the whole queue,
            // the per-partition one only this key, and the tighter of the two governs.
            if let Some(limit) = queue.rate_limit {
                let recent_starts: i64 = sqlx::query_scalar(AssertSqlSafe(format!(
                    "SELECT count(*) FROM {workflow_table} \
                     WHERE queue_name = $2 AND rate_limited = TRUE \
                       AND status NOT IN ('ENQUEUED', 'DELAYED') \
                       AND started_at_epoch_ms > {NOW_MS_SQL} - $3 \
                       AND {owner_predicate}"
                )))
                .bind(application_name)
                .bind(&queue.name)
                .bind(rate_limit_period_ms)
                .fetch_one(&mut *tx)
                .await?;
                max_tasks = narrow(max_tasks, (i64::from(limit.limit) - recent_starts).max(0));
                if max_tasks == Some(0) {
                    tx.commit().await?;
                    return Ok(Dequeued::Stopped(DequeueStop::RateLimit));
                }
            }
            if let (Some(limit), Some(key)) = (queue.partition_rate_limit, partition_key) {
                let partition_starts: i64 = sqlx::query_scalar(AssertSqlSafe(format!(
                    "SELECT count(*) FROM {workflow_table} \
                     WHERE queue_name = $3 AND rate_limited = TRUE \
                       AND status NOT IN ('ENQUEUED', 'DELAYED') \
                       AND started_at_epoch_ms > {NOW_MS_SQL} - $4 \
                       AND queue_partition_key = $2 \
                       AND {owner_predicate}"
                )))
                .bind(application_name)
                .bind(key)
                .bind(&queue.name)
                .bind(partition_rate_limit_period_ms)
                .fetch_one(&mut *tx)
                .await?;
                max_tasks = narrow(
                    max_tasks,
                    (i64::from(limit.limit) - partition_starts).max(0),
                );
                if max_tasks == Some(0) {
                    tx.commit().await?;
                    return Ok(Dequeued::Stopped(DequeueStop::PartitionRateLimit));
                }
            }

            // Then the concurrency limits, each a count minus what is already pending at that
            // limit's scope. Last because each is a query, and a call the cheaper limits have
            // already closed never reaches them.
            if let Some(concurrency) = queue.concurrency {
                // Unscoped whichever partition is being swept: a queue-wide limit governs the
                // queue, and counting only this key would let every other key spend it again.
                let running: i64 = sqlx::query_scalar(AssertSqlSafe(format!(
                    "SELECT count(*) FROM {workflow_table} WHERE {}",
                    queue_pending_predicate()
                )))
                .bind(application_name)
                .bind(&queue.name)
                .fetch_one(&mut *tx)
                .await?;
                // Reported rather than corrected: the excess is already running, and the limit
                // can only govern what has yet to start. Not for a paused queue, at 0, which is
                // expected to have work still running.
                if concurrency > 0 && running > i64::from(concurrency) {
                    tracing::warn!(
                        queue = %queue.name,
                        running,
                        concurrency,
                        "pending workflows exceed the queue's global concurrency limit"
                    );
                }
                max_tasks = narrow(max_tasks, (i64::from(concurrency) - running).max(0));
                if max_tasks == Some(0) {
                    tx.commit().await?;
                    return Ok(Dequeued::Stopped(DequeueStop::Concurrency));
                }
            }
            if let (Some(concurrency), Some(key)) = (queue.partition_concurrency, partition_key) {
                // Its own query rather than one grouped with the queue-wide count: this predicate
                // rides `idx_workflow_status_partition_dequeue_v3`, which a queue-wide scan loses.
                let running: i64 = sqlx::query_scalar(AssertSqlSafe(format!(
                    "SELECT count(*) FROM {workflow_table} \
                     WHERE queue_name = $3 AND status = 'PENDING' \
                       AND queue_partition_key = $2 AND {owner_predicate}"
                )))
                .bind(application_name)
                .bind(key)
                .bind(&queue.name)
                .fetch_one(&mut *tx)
                .await?;
                if running > i64::from(concurrency) {
                    tracing::warn!(
                        queue = %queue.name,
                        partition = %key,
                        running,
                        concurrency,
                        "pending workflows exceed the partition's concurrency limit"
                    );
                }
                max_tasks = narrow(max_tasks, (i64::from(concurrency) - running).max(0));
                if max_tasks == Some(0) {
                    tx.commit().await?;
                    return Ok(Dequeued::Stopped(DequeueStop::PartitionConcurrency));
                }
            }

            let is_latest = self
                .is_latest_application_version(&mut tx, application_version)
                .await?;
            let version_predicate = version_predicate(is_latest, 3);

            // **`SKIP LOCKED` under-delivers on CockroachDB.** It resolves write intents
            // asynchronously after a commit, and `SKIP LOCKED` skips a row whose intent is still
            // unresolved rather than waiting, so a workflow enqueued moments ago is passed over
            // and the dequeue comes back short. A plain `FOR UPDATE` there measures clean, here
            // and in the partitioned sweep's lock step; it is not applied, because concurrent
            // dequeues on one queue would then serialise, and the lock mode is the same on both
            // backends. No barrier outside this statement helps — a row is readable while still
            // being skippable. Whether CockroachDB should take `FOR UPDATE` instead is an open
            // question shared with the other SDKs on the same database; until it is settled, the
            // integration tests that assert a complete dequeue are skipped on CockroachDB.
            //
            // `SKIP LOCKED` steps over rows a peer is already claiming, which is what makes an
            // unlimited queue scale across executors. `NOWAIT` instead whenever a shared budget
            // is in play — a rate limit as much as a concurrency limit, since both are totals:
            // stepping over locked rows would leave this call counting a population it cannot
            // see, and let a peer spend the same budget against its own pre-claim snapshot.
            let lock = if has_shared_budget {
                "FOR UPDATE NOWAIT"
            } else {
                "FOR UPDATE SKIP LOCKED"
            };
            let limit = match max_tasks {
                Some(n) => format!(" LIMIT {n}"),
                None => String::new(),
            };
            let candidates: Vec<String> = sqlx::query_scalar(AssertSqlSafe(format!(
                "SELECT workflow_uuid FROM {workflow_table} \
                 WHERE queue_name = $4 AND status = 'ENQUEUED' \
                   AND {version_predicate} AND {owner_predicate} AND {partition_predicate} \
                 ORDER BY priority ASC, created_at ASC{limit} {lock}"
            )))
            .bind(application_name)
            .bind(partition_key)
            .bind(application_version)
            .bind(&queue.name)
            .fetch_all(&mut *tx)
            .await?;
            test_hook!(crate::test_hooks::points::QUEUE_CLAIM, &queue.name)?;

            // One statement for the batch rather than one per workflow: every limit above has
            // already bounded `max_tasks`, so nothing is left to stop this part-way through.
            //
            // **`recovery_attempts` is counted here, and only here.** This is the transition that
            // starts a workflow, and since recovery re-enqueues rather than re-invoking, it is the
            // transition every recovered workflow makes too — so a budget counted anywhere else is
            // a budget never spent. The dispatch that follows reads the count this writes, and
            // parks the row once it is past the limit.
            //
            // Guarded on `ENQUEUED` and on ownership together: a peer that won the race has
            // already moved the row, so a loser matches nothing, charges the workflow nothing, and
            // does not run it a second time.
            // `COALESCE` claims an unclaimed row, which is what drains work a nameless client
            // enqueued; a nameless dequeuer leaves ownership untouched. `RETURNING` then reports
            // exactly the rows this statement flipped, so one a peer won is simply absent.
            let started: Vec<String> = if candidates.is_empty() {
                Vec::new()
            } else {
                // Saturating, so a stored timeout near the maximum cannot fail the whole batch;
                // see `now_ms_plus_sql`.
                let deadline_from_timeout = now_ms_plus_sql("workflow_timeout_ms");
                let flipped: HashSet<String> = sqlx::query_scalar(AssertSqlSafe(format!(
                    "UPDATE {workflow_table} \
                     SET status = 'PENDING', executor_id = $2, application_version = $3, \
                         owner_xid = $6, \
                         started_at_epoch_ms = {NOW_MS_SQL}, rate_limited = $4, \
                         updated_at = {NOW_MS_SQL}, \
                         application_name = COALESCE(application_name, $1), \
                         recovery_attempts = recovery_attempts + 1, \
                         workflow_deadline_epoch_ms = CASE \
                             WHEN workflow_timeout_ms IS NOT NULL \
                              AND workflow_deadline_epoch_ms IS NULL \
                             THEN {deadline_from_timeout} \
                             ELSE workflow_deadline_epoch_ms \
                         END \
                     WHERE workflow_uuid = ANY($5::text[]) AND status = 'ENQUEUED' \
                       AND {owner_predicate} \
                     RETURNING workflow_uuid"
                )))
                .bind(application_name)
                .bind(executor_id)
                .bind(application_version)
                .bind(rate_limited)
                .bind(candidates.as_slice())
                .bind(owner_xid)
                .fetch_all(&mut *tx)
                .await?
                .into_iter()
                .collect();
                // Reported in dequeue order, which `RETURNING` does not promise: the caller
                // dispatches in the order it is handed, and priority is the point of the sort.
                candidates
                    .into_iter()
                    .filter(|id| flipped.contains(id))
                    .collect()
            };

            tx.commit().await?;
            if !started.is_empty() {
                tracing::debug!(queue = %queue.name, started = started.len(), "dequeued");
            }
            Ok(Dequeued::Started(started))
        })
        .await
    }

    async fn count_pending_queue_workflows(&self, queue_name: &str) -> Result<i64, Error> {
        refuse_nul("queue_name", queue_name)?;
        let workflow_table = self.tables.workflow_status.as_str();
        let pool = &self.pool;
        let application_name = self.application_name.as_deref();
        with_retry(
            &self.retry_plan,
            "count_pending_queue_workflows",
            move || async move {
                let pending: i64 = sqlx::query_scalar(AssertSqlSafe(format!(
                    "SELECT count(*) FROM {workflow_table} WHERE {}",
                    queue_pending_predicate()
                )))
                .bind(application_name)
                .bind(queue_name)
                .fetch_one(pool)
                .await?;
                Ok(pending)
            },
        )
        .await
    }

    async fn get_queue_partitions(&self, queue_name: &str) -> Result<Vec<String>, Error> {
        refuse_nul("queue_name", queue_name)?;
        let workflow_table = self.tables.workflow_status.as_str();
        let pool = &self.pool;
        let application_name = self.application_name.as_deref();
        // The rows this application could dequeue from this queue. Shared by both halves of the
        // recursion below, which have to agree: an anchor that started from a different
        // population than the step continued through would skip or repeat partitions silently.
        let eligible_predicate = format!(
            "queue_name = $1 AND status = 'ENQUEUED' AND {}",
            application_scope_sql(2)
        );
        let eligible_predicate = eligible_predicate.as_str();

        with_retry(
            &self.retry_plan,
            "get_queue_partitions",
            move || async move {
                // A loose index scan, not `SELECT DISTINCT`. Neither backend can skip to the next
                // distinct value inside a plain distinct, so it degenerates into reading every
                // enqueued row; each step of this recursion is one seek on
                // `idx_workflow_status_partition_dequeue_v3`, so the cost follows the number of
                // partitions rather than the depth of the backlog.
                let partitions: Vec<String> = sqlx::query_scalar(AssertSqlSafe(format!(
                    "WITH RECURSIVE partitions AS ( \
                       (SELECT MIN(queue_partition_key) AS pk FROM {workflow_table} \
                         WHERE {eligible_predicate} AND queue_partition_key IS NOT NULL) \
                       UNION ALL \
                       (SELECT (SELECT MIN(queue_partition_key) FROM {workflow_table} \
                                 WHERE {eligible_predicate} AND queue_partition_key > partitions.pk) \
                        FROM partitions WHERE partitions.pk IS NOT NULL) \
                     ) \
                     SELECT pk FROM partitions WHERE pk IS NOT NULL"
                )))
                .bind(queue_name)
                .bind(application_name)
                .fetch_all(pool)
                .await?;
                Ok(partitions)
            },
        )
        .await
    }

    async fn start_queued_partitioned_workflows(
        &self,
        queue: &QueueRecord,
        executor_id: &str,
        application_version: &str,
        owner_xid: &str,
        max_tasks: Option<i64>,
    ) -> Result<Vec<String>, Error> {
        // The sweep admits one row per partition and counts nothing, so it is only correct where
        // "one at a time per key" is the whole of what the queue means. Either rate limit, or a
        // queue-wide concurrency, would need the counting this deliberately does without.
        //
        // `partition_worker_concurrency` is not in the list, and does not need to be: it is at
        // least 1, and a partition already capped at one workflow across the fleet cannot exceed
        // one in this process. It could never bind here, so allowing it costs nothing.
        if queue.partition_concurrency != Some(1)
            || queue.concurrency.is_some()
            || queue.rate_limit.is_some()
            || queue.partition_rate_limit.is_some()
        {
            return Err(Error::InvalidInput {
                field: "queue".into(),
                detail: format!(
                    "a partitioned sweep needs partition concurrency 1 and no other limit, but \
                     {:?} has partition_concurrency={:?} concurrency={:?} rate_limited={} \
                     partition_rate_limited={}",
                    queue.name,
                    queue.partition_concurrency,
                    queue.concurrency,
                    queue.rate_limit.is_some(),
                    queue.partition_rate_limit.is_some(),
                ),
            });
        }
        // Nothing to take is not a sweep worth making.
        if max_tasks == Some(0) {
            return Ok(Vec::new());
        }
        // This worker's own budget bounds the sweep alongside the cap, so a process near its
        // worker concurrency does not claim heads it must immediately sit on.
        let cap = i64::from(self.partition_sweep_cap);
        let sweep_limit = max_tasks.map_or(cap, |budget| budget.min(cap));
        // **Random when the budget is what binds, key order when it is not.** An unbounded sweep
        // reaches every partition, so ordering by key is free and makes the claim deterministic.
        // A sweep the caller's budget cuts short does not reach every partition, and taking the
        // lowest keys every time would leave the tail of a large partition set permanently unserved
        // under sustained load. The walk in `dequeue` shuffles for the same reason.
        let sweep_order = if sweep_limit < cap {
            "random()"
        } else {
            "partitions.pk ASC"
        };

        let workflow_table = self.tables.workflow_status.as_str();
        let pool = &self.pool;
        let application_name = self.application_name.as_deref();
        // The rows this application could dequeue from this queue, at $1 queue and $2
        // application. Shared by the walk and by each batch's head lookup, which have to agree —
        // see `get_queue_partitions`.
        let eligible_predicate = format!(
            "queue_name = $1 AND status = 'ENQUEUED' AND {}",
            application_scope_sql(2)
        );
        let eligible_predicate = eligible_predicate.as_str();
        // The head of the partition `{pk}` names: its first row this executor's version may
        // run. `workflow_uuid` totalizes the order, so every worker ranks a partition
        // identically, and the index's trailing `workflow_uuid` keeps the probe a pure top-1 —
        // **for a partition whose head is eligible.** Where the version predicate rejects every
        // row the probe is not a top-1 at all: `application_version` is not in the index, so it
        // walks that partition's entries and heap-checks each to return nothing. That cost is paid
        // whatever the walk's `LIMIT` bounds, and it is why the index, rather than the `LIMIT`, is
        // the thing to change. Version at $3.
        //
        // `LATERAL` rather than a correlated scalar subquery: it plans as a tight nested loop
        // instead of a slower per-row subplan.
        let head_of = |pk: &str, version_predicate: &str| {
            format!(
                "JOIN LATERAL ( \
                   SELECT workflow_uuid FROM {workflow_table} \
                    WHERE {eligible_predicate} AND queue_partition_key = {pk} \
                      AND {version_predicate} \
                    ORDER BY priority ASC, created_at ASC, workflow_uuid ASC LIMIT 1 \
                 ) head ON TRUE"
            )
        };

        // **Sweeps whose heads differ lock different rows**, so the rows' own locks never made
        // two sweeps collide. A partition gets two heads whenever two sweeps' candidates differ —
        // a higher-priority row enqueued between their reads, or two application versions each
        // ranking its own rows — and each sweep, having seen the partition idle, starts its own.
        // So each batch takes its partitions' advisory locks before it picks their heads, and
        // picks them again under the locks.
        //
        // Two `int` keys rather than the claim lock's one `bigint`: the queue's, then the
        // partition's, which lets one statement lock a batch. The pair is part of the on-database
        // protocol.
        // Not on CockroachDB, which grants every advisory lock: there each batch runs at
        // `SERIALIZABLE`, which aborts the sweep that would co-admit.
        let partition_locks = if self.claims_take_locks().await? {
            Some(partition_claim_queue_id(&self.schema, &queue.name))
        } else {
            None
        };
        // **Pinned, never the server's default**, for the reason `start_queued_workflows` gives:
        // under the locks, read committed is what lets the heads picked again see what the locks'
        // previous holders committed. Without them, serializable is the whole of the protection,
        // and a CockroachDB cluster can default to read committed.
        let begin_batch = if partition_locks.is_some() {
            "BEGIN ISOLATION LEVEL READ COMMITTED"
        } else {
            "BEGIN ISOLATION LEVEL SERIALIZABLE"
        };

        // Conflicts are not replayed, as in `start_queued_workflows`: losing a race is the caller's
        // to answer.
        let plan = self.retry_plan.without_conflict_replay();

        // **The walk takes no lock and claims nothing.** It finds the partitions worth claiming
        // from — idle, with a head this executor may run — and each batch below picks their heads
        // again under its locks.
        let (is_latest, partitions) = with_retry(
            &plan,
            "start_queued_partitioned_workflows",
            move || async move {
                let mut tx = pool.begin().await?;
                let is_latest = self
                    .is_latest_application_version(&mut tx, application_version)
                    .await?;

                // The same loose index scan `get_queue_partitions` uses, then each partition's
                // head. $1 queue, $2 application, $3 version, $4 the sweep's limit.
                //
                // **Partitions are chosen before their heads are looked up.** The `LIMIT` sits in
                // `chosen`, so a sweep the budget cuts short probes only the partitions it will
                // actually claim from rather than probing every one and discarding the excess.
                //
                // **So the limit bounds partitions probed, not heads returned**, and the two stop
                // agreeing when a chosen partition holds no row this executor may take: the
                // version predicate is in the `LATERAL`, not in `chosen`, so such a partition
                // spends a slot and produces nothing. During a rolling deploy a worker can
                // therefore come back short of its budget and run below its worker concurrency.
                // It is bounded and it heals — `sweep_order` is `random()` in exactly the case
                // the budget binds, so no partition is masked twice running, and a short sweep
                // reports no contention, so the poller scales *back* towards the queue's interval
                // rather than backing off. Adding `application_version` to
                // `idx_workflow_status_partition_dequeue_v3` would let `chosen` filter by version
                // cheaply; that index is shared schema, so it needs a shared migration. The
                // `NOT EXISTS` on `PENDING` is unscoped by design — a mutual-exclusion probe must
                // block on any owner's row.
                //
                // **No `--` comments inside this string.** The `\` continuations strip the
                // newlines that would end them, so a `--` comments out the whole rest of the
                // statement — including the `) head ON TRUE` alias, which fails as a missing
                // FROM-clause entry rather than as a syntax error.
                let partitions: Vec<String> = sqlx::query_scalar(AssertSqlSafe(format!(
                    "WITH RECURSIVE partitions AS ( \
                       (SELECT MIN(queue_partition_key) AS pk FROM {workflow_table} \
                         WHERE {eligible_predicate} AND queue_partition_key IS NOT NULL) \
                       UNION ALL \
                       (SELECT (SELECT MIN(queue_partition_key) FROM {workflow_table} \
                                 WHERE {eligible_predicate} AND queue_partition_key > partitions.pk) \
                        FROM partitions WHERE partitions.pk IS NOT NULL) \
                     ) \
                     , chosen AS ( \
                       SELECT partitions.pk FROM partitions \
                        WHERE partitions.pk IS NOT NULL \
                          AND NOT EXISTS ( \
                            SELECT 1 FROM {workflow_table} \
                             WHERE queue_name = $1 AND status = 'PENDING' \
                               AND queue_partition_key IS NOT NULL \
                               AND queue_partition_key = partitions.pk \
                          ) \
                        ORDER BY {sweep_order} LIMIT $4 \
                     ) \
                     SELECT chosen.pk FROM chosen {} \
                     ORDER BY chosen.pk ASC",
                    head_of("chosen.pk", &version_predicate(is_latest, 3))
                )))
                .bind(&queue.name)
                .bind(application_name)
                .bind(application_version)
                .bind(sweep_limit)
                .fetch_all(&mut *tx)
                .await?;
                tx.commit().await?;
                Ok((is_latest, partitions))
            },
        )
        .await?;
        // Both statements of each batch place the version at `$3`.
        let version_predicate = version_predicate(is_latest, 3);

        // **One short transaction per batch**, so a sweep holds at most a batch's locks, and only
        // while it claims that batch: a peer's sweep waits for none of them, it passes them by.
        //
        // **A later batch waits out a lost connection, as every batch does.** The claims earlier
        // batches committed wait with it, `PENDING` and undispatched, since they reach dispatch
        // only when this sweep returns. Dispatch would wait for the database too, unless the
        // failure is one only this batch meets.
        let mut started: Vec<String> = Vec::new();
        for batch in partitions.chunks(self.partition_batch_size.get()) {
            let lock_ids: Vec<i32> = batch.iter().map(|pk| partition_claim_lock_id(pk)).collect();
            let (version_predicate, lock_ids) = (version_predicate.as_str(), lock_ids.as_slice());
            let claimed = with_retry(
                &plan,
                "start_queued_partitioned_workflows",
                move || async move {
                    let mut tx = pool.begin_with(begin_batch).await?;
                    test_hook!(crate::test_hooks::points::PARTITION_LOCKS, &queue.name)?;

                    // The partitions of this batch no peer is claiming from. One a peer holds is
                    // left to it, or to the next poll.
                    let held: Vec<String> = match partition_locks {
                        Some(queue_id) => {
                            sqlx::query_scalar(
                                "SELECT coalesce(array_agg(p.pk), '{}') \
                                 FROM unnest($1::text[], $2::int4[]) AS p(pk, lock_id) \
                                 WHERE pg_try_advisory_xact_lock($3, p.lock_id)",
                            )
                            .bind(batch)
                            .bind(lock_ids)
                            .bind(queue_id)
                            .fetch_one(&mut *tx)
                            .await?
                        }
                        None => batch.to_vec(),
                    };
                    if held.len() < batch.len() {
                        tracing::debug!(
                            queue = %queue.name,
                            skipped = batch.len() - held.len(),
                            "peers hold some partitions' claim locks; passing them by"
                        );
                    }
                    if held.is_empty() {
                        tx.commit().await?;
                        return Ok(Vec::new());
                    }

                    // **The heads are picked again under the locks**, which is what the locks are
                    // for: this sees what the locks' previous holders committed, and any head that
                    // has arrived since the walk. $1 queue, $2 application, $3 version, $4 the
                    // partitions held.
                    let candidates: Vec<(String, String)> = sqlx::query_as(AssertSqlSafe(format!(
                        "SELECT head.workflow_uuid, batch.pk \
                             FROM unnest($4::text[]) AS batch(pk) {} \
                             WHERE NOT EXISTS ( \
                               SELECT 1 FROM {workflow_table} \
                                WHERE queue_name = $1 AND status = 'PENDING' \
                                  AND queue_partition_key IS NOT NULL \
                                  AND queue_partition_key = batch.pk \
                             ) \
                             ORDER BY batch.pk ASC",
                        head_of("batch.pk", version_predicate)
                    )))
                    .bind(&queue.name)
                    .bind(application_name)
                    .bind(application_version)
                    .bind(&held)
                    .fetch_all(&mut *tx)
                    .await?;
                    if candidates.is_empty() {
                        tx.commit().await?;
                        return Ok(Vec::new());
                    }
                    test_hook!(crate::test_hooks::points::PARTITION_CLAIM, &queue.name)?;

                    // Re-checks queue, partition and version alongside status, so a row that
                    // `resume_workflows` moved to another queue or partition since its head was
                    // picked is dropped rather than hijacked. $1 ids, $2 queue, $3 version, $4
                    // application, and the partition keys the heads were picked under at `{keys}`.
                    //
                    // **The key is checked against the one the head was picked under, not just for
                    // being present.** A resume can change the key of an `ENQUEUED` row, and takes
                    // no partition lock to do it, so one that landed between the pick and this
                    // claim would pass a bare `IS NOT NULL`: the row would start in a partition
                    // whose running check never saw it, beside that partition's own `PENDING` row.
                    let claim_predicate = |keys: u8| {
                        format!(
                            "(workflow_uuid, queue_partition_key) IN \
                               (SELECT * FROM unnest($1::text[], ${keys}::text[])) \
                               AND status = 'ENQUEUED' AND queue_name = $2 \
                               AND {version_predicate} \
                               AND {application_scope}",
                            application_scope = application_scope_sql(4),
                        )
                    };
                    let (candidate_ids, candidate_keys): (Vec<&str>, Vec<&str>) = candidates
                        .iter()
                        .map(|(id, key)| (id.as_str(), key.as_str()))
                        .unzip();

                    // This `SKIP LOCKED` under-delivers on CockroachDB for the reason given in
                    // `start_queued_workflows`: a head enqueued moments ago is skipped and its
                    // partition idles until the next sweep.
                    //
                    // Locks the fixed candidate set rather than re-selecting with a `LIMIT`, whose
                    // `SKIP LOCKED` could slide past a locked head and admit a partition's second
                    // row ahead of its first.
                    let locked: Vec<String> = sqlx::query_scalar(AssertSqlSafe(format!(
                        "SELECT workflow_uuid FROM {workflow_table} WHERE {} \
                         FOR UPDATE SKIP LOCKED",
                        claim_predicate(5)
                    )))
                    .bind(&candidate_ids)
                    .bind(&queue.name)
                    .bind(application_version)
                    .bind(application_name)
                    .bind(&candidate_keys)
                    .fetch_all(&mut *tx)
                    .await?;
                    let locked: HashSet<&str> = locked.iter().map(String::as_str).collect();
                    // Partition order, so submission follows the sweep rather than the lock order.
                    let (claiming, claiming_keys): (Vec<&str>, Vec<&str>) = candidate_ids
                        .iter()
                        .zip(&candidate_keys)
                        .filter(|(id, _)| locked.contains(**id))
                        .map(|(id, key)| (*id, *key))
                        .unzip();
                    if claiming.is_empty() {
                        tx.commit().await?;
                        return Ok(Vec::new());
                    }

                    // `RETURNING` reports exactly the rows this statement flipped, which is what
                    // makes the guard the admission control rather than a check before one.
                    //
                    // Counts `recovery_attempts` for the reason the unpartitioned sweep gives: both
                    // are claims.
                    //
                    // The deadline saturates, as in the unpartitioned claim; see
                    // `now_ms_plus_sql`.
                    let deadline_from_timeout = now_ms_plus_sql("workflow_timeout_ms");
                    let flipped: Vec<String> = sqlx::query_scalar(AssertSqlSafe(format!(
                        "UPDATE {workflow_table} \
                         SET status = 'PENDING', executor_id = $5, application_version = $3, \
                             owner_xid = $6, \
                             started_at_epoch_ms = {NOW_MS_SQL}, rate_limited = FALSE, \
                             updated_at = {NOW_MS_SQL}, \
                             application_name = COALESCE(application_name, $4), \
                             recovery_attempts = recovery_attempts + 1, \
                             workflow_deadline_epoch_ms = CASE \
                                 WHEN workflow_timeout_ms IS NOT NULL \
                                  AND workflow_deadline_epoch_ms IS NULL \
                                 THEN {deadline_from_timeout} \
                                 ELSE workflow_deadline_epoch_ms \
                             END \
                         WHERE {} RETURNING workflow_uuid",
                        claim_predicate(7)
                    )))
                    .bind(&claiming)
                    .bind(&queue.name)
                    .bind(application_version)
                    .bind(application_name)
                    .bind(executor_id)
                    .bind(owner_xid)
                    .bind(&claiming_keys)
                    .fetch_all(&mut *tx)
                    .await?;

                    tx.commit().await?;
                    let flipped: HashSet<&str> = flipped.iter().map(String::as_str).collect();
                    Ok(claiming
                        .into_iter()
                        .filter(|id| flipped.contains(id))
                        .map(str::to_owned)
                        .collect::<Vec<String>>())
                },
            )
            .await;
            match claimed {
                Ok(claimed) => started.extend(claimed),
                // **Earlier batches committed, and their claims must reach dispatch**: a claimed
                // row nobody dispatches stays `PENDING` until recovery, and gates its partition
                // the whole time. So a batch that a peer won, or that failed for a reason waiting
                // won't fix, stops the sweep here and returns them; the next poll retries the
                // rest. A lost connection never lands here, since `with_retry` waits it out.
                Err(error) if !started.is_empty() => {
                    if matches!(
                        &error,
                        Error::Backend(BackendError {
                            kind: BackendErrorKind::Conflict,
                            ..
                        })
                    ) {
                        tracing::debug!(
                            queue = %queue.name, claimed = started.len(), error = %error,
                            "a peer won a batch of the partitioned sweep; keeping what it claimed"
                        );
                    } else {
                        tracing::warn!(
                            queue = %queue.name, claimed = started.len(), error = %error,
                            "stopping a partitioned sweep after a failed batch; keeping what it \
                             claimed"
                        );
                    }
                    break;
                }
                Err(error) => return Err(error),
            }
        }

        if !started.is_empty() {
            tracing::debug!(
                queue = %queue.name,
                started = started.len(),
                "dequeued a partition sweep"
            );
        }
        Ok(started)
    }

    async fn get_deduplication_key_holder(
        &self,
        queue_name: &str,
        deduplication_id: &str,
        caller: Option<InitWorkflowCaller<'_>>,
    ) -> Result<Option<String>, Error> {
        refuse_nul("queue_name", queue_name)?;
        refuse_nul("deduplication_id", deduplication_id)?;
        let workflow_table = self.tables.workflow_status.as_str();
        let pool = &self.pool;

        let read = with_retry(
            &self.retry_plan,
            "get_deduplication_key_holder",
            move || async move {
                test_hook!(
                    crate::test_hooks::points::DEDUPLICATION_KEY_HOLDER,
                    deduplication_id
                )?;
                // No status filter, and none is needed: every terminal transition clears the key,
                // so a row still carrying one is by definition an active holder.
                let holder: Option<String> = sqlx::query_scalar(AssertSqlSafe(format!(
                    "SELECT workflow_uuid FROM {workflow_table} \
                     WHERE queue_name = $1 AND deduplication_id = $2"
                )))
                .bind(queue_name)
                .bind(deduplication_id)
                .fetch_optional(pool)
                .await?;
                tracing::debug!(
                    queue_name,
                    deduplication_id,
                    ?holder,
                    "read the key's holder"
                );
                Ok(holder)
            },
        )
        .await;
        // **A failure of the read is the start's answer**, as a failure of its insert is: a
        // replay that read the key again could join a holder, or start a child, where this run
        // failed. The read has no transaction of the parent's to roll back, so the record goes in
        // on its own.
        let (Some(caller), Err(error)) = (caller, &read) else {
            return read;
        };
        if !error.should_record() {
            return read;
        }
        // Read once, outside the retry inside the record, so a retried write carries the same
        // completion time and is recognised as this call's own.
        let timing = StepTiming {
            started_at: caller.started_at,
            completed_at: Timestamp::now(),
        };
        let stand_in = self
            .record_step_error(
                caller.step_caller(),
                caller.step_name,
                error,
                ErrorRecord::ChildStart,
                timing,
            )
            .await
            .map_err(Error::unrecorded)?;
        tracing::debug!(
            parent_workflow_id = caller.parent_workflow_id,
            step_id = caller.step_id,
            %error,
            "reading the deduplication key's holder failed; the replay returns the same error"
        );
        match stand_in {
            Some(stand_in) => Err(stand_in),
            None => read,
        }
    }

    async fn get_queue(&self, name: &str) -> Result<Option<QueueRecord>, Error> {
        refuse_nul("name", name)?;
        let queues_table = self.tables.queues.as_str();
        let pool = &self.pool;

        with_retry(&self.retry_plan, "get_queue", move || async move {
            let row = sqlx::query(AssertSqlSafe(format!(
                "SELECT {QUEUE_COLUMNS} FROM {queues_table} WHERE name = $1"
            )))
            .bind(name)
            .fetch_optional(pool)
            .await?;
            row.as_ref().map(queue_from_row).transpose()
        })
        .await
    }

    async fn list_queues(&self, applications: &AppScope<'_>) -> Result<Vec<QueueRecord>, Error> {
        applications.validate()?;
        let queues_table = self.tables.queues.as_str();
        let pool = &self.pool;
        let application_name = self.application_name.as_deref();

        with_retry(&self.retry_plan, "list_queues", move || async move {
            let mut q = sqlx::QueryBuilder::<sqlx::Postgres>::new("SELECT ");
            q.push(QUEUE_COLUMNS).push(" FROM ").push(queues_table);
            push_app_scope(&mut q, applications, application_name, |q, sql| {
                q.push(" WHERE ").push(sql);
            });
            q.push(" ORDER BY name");
            let rows = q.build().fetch_all(pool).await?;
            rows.iter().map(queue_from_row).collect()
        })
        .await
    }

    async fn update_queue(
        &self,
        name: &str,
        update: &QueueUpdate,
        validate: &(
             dyn for<'r, 's> Fn(&'r QueueRecord, &'s QueueRecord) -> Result<(), Error> + Send + Sync
         ),
    ) -> Result<UpdatedQueue, Error> {
        refuse_nul("name", name)?;
        let queues_table = self.tables.queues.as_str();
        let pool = &self.pool;

        with_retry(&self.retry_plan, "update_queue", move || async move {
            let mut tx = pool.begin().await?;

            // `FOR UPDATE` rather than a stricter isolation level: the row is held for the rest of
            // the transaction, so a peer planning against the same queue waits here instead of
            // racing to the `UPDATE` and having its whole attempt thrown away, as it would under
            // repeatable read and a retry on the serialization failure that follows.
            let row = sqlx::query(AssertSqlSafe(format!(
                "SELECT {QUEUE_COLUMNS} FROM {queues_table} WHERE name = $1 FOR UPDATE"
            )))
            .bind(name)
            .fetch_optional(&mut *tx)
            .await?;
            let Some(stored) = row.as_ref().map(queue_from_row).transpose()? else {
                return Err(Error::NotRegistered {
                    kind: "Queue".into(),
                    name: name.to_owned(),
                });
            };

            // Nothing to change leaves the row alone — including its `updated_at`, which would
            // otherwise record a write that changed nothing. Unvalidated on purpose: a caller who
            // asked for nothing is not asking to have the stored row judged.
            if update.is_empty() {
                tx.commit().await?;
                return Ok(UpdatedQueue {
                    before: stored.clone(),
                    after: stored,
                });
            }

            // The caller's verdict on the row as it would be, delivered while this transaction
            // still holds it. Rolling back is what makes a refusal mean something: nothing was
            // written, and nothing else moved the row while it was being judged.
            let merged = update.apply_to(&stored);
            validate(&stored, &merged)?;

            let mut q = sqlx::QueryBuilder::<sqlx::Postgres>::new("UPDATE ");
            q.push(queues_table).push(" SET ");
            let mut set = q.separated(", ");

            macro_rules! assign {
                ($field:expr, $column:literal) => {
                    if let Some(value) = $field {
                        set.push(concat!($column, " = "));
                        set.push_bind_unseparated(value);
                    }
                };
            }
            assign!(update.concurrency.set(), "concurrency");
            assign!(update.worker_concurrency.set(), "worker_concurrency");
            // Rewritten on every update, so a row stored `FALSE` before every queue ordered by
            // priority is brought in line the first time anything about it changes.
            set.push("priority_enabled = TRUE");
            // The `partition_queue` column is rewritten to agree with the per-partition limits
            // whenever one of them moves, for readers that still consult it. An update moving
            // none of them leaves it alone, so an unrelated change does not rewrite a row whose
            // flag another writer set.
            if !(update.partition_concurrency.is_leave()
                && update.partition_worker_concurrency.is_leave()
                && update.partition_rate_limit.is_leave())
            {
                set.push("partition_queue = ");
                set.push_bind_unseparated(merged.is_partitioned());
            }
            assign!(update.partition_concurrency.set(), "partition_concurrency");
            assign!(
                update.partition_worker_concurrency.set(),
                "partition_worker_concurrency"
            );
            assign!(
                update.polling_interval.set().map(|d| d.as_secs_f64()),
                "polling_interval_sec"
            );
            // One field, two columns — which is the point of pairing them: an update can set both
            // or clear both, and cannot leave half a limit behind.
            if let Some(limit) = update.rate_limit.set() {
                set.push("rate_limit_max = ");
                set.push_bind_unseparated(limit.map(|l| l.limit));
                set.push("rate_limit_period_sec = ");
                set.push_bind_unseparated(limit.map(|l| l.period.as_secs_f64()));
            }
            if let Some(limit) = update.partition_rate_limit.set() {
                set.push("partition_rate_limit_max = ");
                set.push_bind_unseparated(limit.map(|l| l.limit));
                set.push("partition_rate_limit_period_sec = ");
                set.push_bind_unseparated(limit.map(|l| l.period.as_secs_f64()));
            }
            set.push("updated_at = ").push_unseparated(NOW_MS_SQL);

            q.push(" WHERE name = ").push_bind(name);
            q.push(" RETURNING ").push(QUEUE_COLUMNS);
            let row = q.build().fetch_one(&mut *tx).await?;
            let written = queue_from_row(&row)?;

            tx.commit().await?;
            Ok(UpdatedQueue {
                before: stored,
                after: written,
            })
        })
        .await
    }

    async fn debounce_delayed_workflow(
        &self,
        request: &DebounceRequest<'_>,
        caller: Option<StepCaller<'_>>,
    ) -> Result<Debounce, Error> {
        request.validate()?;
        let workflow_table = self.tables.workflow_status.as_str();
        let input_table = self.tables.workflow_input.as_str();
        let application_name = request
            .application_name
            .or(self.application_name.as_deref());
        // `validate` has refused a period too long to store; the sum saturates, see
        // `now_ms_plus_sql`.
        let period_ms = duration_to_ms("period", request.period)?;
        let delay_until = now_ms_plus_sql("$4::bigint");
        let delay_until = delay_until.as_str();

        // Read once, outside the retry, so the duration spans every attempt rather than only the
        // one that landed. `run_transactional_step` stamps the completion on the far side of the
        // work.
        let started_at = Timestamp::now();

        with_retry(
            &self.retry_plan,
            "debounce_delayed_workflow",
            move || async move {
                // A replay reports what the first run decided, which the wrapper handles: bouncing
                // again would push a delay the first run already pushed, against a workflow that
                // may since have started.
                self.run_transactional_step(
                    caller,
                    step_names::DEBOUNCE,
                    started_at,
                    |mut tx| async move {
                        // The cap is what stops a steady stream of requests postponing the workflow
                        // forever: past the deadline, the delay stops moving. `CASE` rather than
                        // `LEAST`, so what a NULL deadline means — no cap — is spelled out rather
                        // than left to how `LEAST` treats a NULL argument.
                        //
                        // `is_debounced` and the workflow's identity are both in the guard. Without
                        // the identity, two unrelated workflows whose keys happen to concatenate
                        // the same way — or two configured instances of one class — would overwrite
                        // each other's inputs; without `is_debounced`, an ordinary deduplicated
                        // enqueue would be silently rescheduled.
                        //
                        // The new inputs are written separately, to `workflow_input`, once this
                        // has found the workflow — see below.
                        //
                        // `application_name` is claimed for the target the way its dequeue would:
                        // left unclaimed, every peer coalesces onto the one workflow and the last
                        // inputs win.
                        //
                        // These stay Rust comments. A `\` continuation strips the newline, so a
                        // `--` comment inside the string would comment out the rest of the
                        // statement.
                        //
                        // The new release is the period from now on the database clock, which the
                        // deadline was resolved against and the release sweep compares with. `now()`
                        // is the transaction's start, so a bounce that waits on the row's lock
                        // counts its period from before the wait. A retry after a lost
                        // acknowledgement bounces again with a later `now()`, which pushes the
                        // release to the period after the last bounce, as a debounce means; later
                        // than after the first by however long the retries took, which with no
                        // attempt limit can be a whole outage.
                        let bounced: Option<String> = sqlx::query_scalar(AssertSqlSafe(format!(
                            "UPDATE {workflow_table} \
                             SET delay_until_epoch_ms = CASE \
                                     WHEN debounce_deadline_epoch_ms IS NOT NULL \
                                      AND debounce_deadline_epoch_ms < {delay_until} \
                                     THEN debounce_deadline_epoch_ms \
                                     ELSE {delay_until} \
                                 END, \
                                 serialization = $5, \
                                 updated_at = {NOW_MS_SQL}, \
                                 application_name = COALESCE(application_name, $6) \
                             WHERE name = $1 AND queue_name = $2 AND deduplication_id = $3 \
                               AND NULLIF(class_name, '') IS NOT DISTINCT FROM $7 \
                               AND NULLIF(config_name, '') IS NOT DISTINCT FROM $8 \
                               AND status = 'DELAYED' AND is_debounced = TRUE \
                               AND {application_scope} \
                             RETURNING workflow_uuid",
                            application_scope = application_scope_sql(6),
                        )))
                        .bind(request.workflow.name())
                        .bind(request.queue_name)
                        .bind(request.deduplication_id)
                        .bind(period_ms)
                        .bind(request.serialization)
                        .bind(application_name)
                        // `IS NOT DISTINCT FROM`, so an absent class or instance matches the NULL
                        // the enqueue stored rather than matching nothing, as `=` would; and
                        // `NULLIF`, so a row that spells one `''` is absent too, as
                        // `QualifiedWorkflowName::from_row` reads it. The request's own parts are
                        // never `""`: a `QualifiedWorkflowName` holds none.
                        .bind(request.workflow.class_name())
                        .bind(request.workflow.config_name())
                        .fetch_optional(&mut *tx)
                        .await?;

                        if let Some(workflow_id) = bounced {
                            // The bounce replaces the held workflow's inputs, which readers find in
                            // `workflow_input` before the legacy column — so that is where they go,
                            // or a reader would go on running the inputs of the first request. An
                            // upsert, because a workflow enqueued before migration 109 has no row.
                            sqlx::query(AssertSqlSafe(format!(
                                "INSERT INTO {input_table} (workflow_uuid, inputs) VALUES ($1, $2) \
                                 ON CONFLICT (workflow_uuid) DO UPDATE SET inputs = EXCLUDED.inputs"
                            )))
                            .bind(&workflow_id)
                            .bind(request.inputs)
                            .execute(&mut *tx)
                            .await?;
                            return Ok((tx, Debounce::Bounced { workflow_id }));
                        }

                        // Deliberately unscoped: whatever blocked the update above is what the
                        // caller needs described, and a peer's workflow is the most useful case to
                        // be able to name.
                        type HolderRow = (
                            String,
                            bool,
                            Option<String>,
                            Option<String>,
                            Option<String>,
                            Option<String>,
                        );
                        let holder: Option<HolderRow> = sqlx::query_as(AssertSqlSafe(format!(
                            "SELECT workflow_uuid, is_debounced, name, class_name, config_name, \
                                    application_name \
                             FROM {workflow_table} \
                             WHERE queue_name = $1 AND deduplication_id = $2"
                        )))
                        .bind(request.queue_name)
                        .bind(request.deduplication_id)
                        .fetch_optional(&mut *tx)
                        .await?;

                        let outcome = match holder {
                            None => Debounce::Unheld,
                            Some((
                                workflow_id,
                                is_debounced,
                                workflow_name,
                                class_name,
                                config_name,
                                application_name,
                            )) => Debounce::Held(DebounceHolder {
                                workflow_id,
                                is_debounced,
                                workflow_name,
                                class_name,
                                config_name,
                                application_name,
                            }),
                        };
                        // Returned even when nothing bounced, so the wrapper records it: the step
                        // consumed its id either way, and a replay that re-ran it would report a
                        // holder that has since changed.
                        Ok((tx, outcome))
                    },
                )
                .await
            },
        )
        .await
    }

    async fn delete_queue(&self, name: &str) -> Result<(), Error> {
        refuse_nul("name", name)?;
        let queues_table = self.tables.queues.as_str();
        let pool = &self.pool;

        with_retry(&self.retry_plan, "delete_queue", move || async move {
            sqlx::query(AssertSqlSafe(format!(
                "DELETE FROM {queues_table} WHERE name = $1"
            )))
            .bind(name)
            .execute(pool)
            .await?;
            Ok(())
        })
        .await
    }

    async fn create_schedule(
        &self,
        schedule: &NewSchedule<'_>,
        caller: Option<StepCaller<'_>>,
    ) -> Result<(), Error> {
        schedule.validate()?;
        let schedules_table = self.tables.workflow_schedules.as_str();
        let application_name = schedule
            .application_name
            .or(self.application_name.as_deref());
        // Generated once, outside the retry: a retry after a lost commit acknowledgement must
        // find its own row rather than insert a second one under a fresh id.
        let schedule_id = schedule
            .schedule_id
            .map_or_else(|| uuid::Uuid::new_v4().to_string(), str::to_owned);
        let schedule_id = schedule_id.as_str();
        let started_at = Timestamp::now();

        with_retry(&self.retry_plan, "create_schedule", move || async move {
            self.run_transactional_step(
                caller,
                step_names::CREATE_SCHEDULE,
                started_at,
                |mut tx| async move {
                    // A peer holding the name is a collision this layer cannot resolve; this
                    // application holding it is one the caller can, so the two are different
                    // errors.
                    let owner = resolve_owning_application(
                        &mut tx,
                        schedules_table,
                        "schedule_name",
                        schedule.schedule_name,
                        application_name,
                        "Schedule",
                    )
                    .await?;

                    // A plain insert: the unique index refuses a name already taken, and there is
                    // nothing to do afterwards but say which index it was. The violated constraint
                    // also tells a colliding id apart from a colliding name.
                    let inserted = sqlx::query(AssertSqlSafe(format!(
                        "INSERT INTO {schedules_table} \
                         (schedule_id, schedule_name, workflow_name, workflow_class_name, \
                          schedule, status, context, last_fired_at, automatic_backfill, \
                          cron_timezone, queue_name, application_name) \
                         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)"
                    )))
                    .bind(schedule_id)
                    .bind(schedule.schedule_name)
                    .bind(schedule.workflow_name)
                    .bind(schedule.workflow_class_name)
                    .bind(schedule.schedule)
                    .bind(schedule.status.as_str())
                    .bind(schedule.context)
                    .bind(schedule.last_fired_at.map(Timestamp::to_iso8601))
                    .bind(schedule.automatic_backfill)
                    .bind(empty_to_none(schedule.cron_timezone))
                    .bind(empty_to_none(schedule.queue_name))
                    .bind(owner.as_deref())
                    .execute(&mut *tx)
                    .await;

                    match inserted {
                        Ok(_) => {
                            tracing::debug!(
                                schedule_name = schedule.schedule_name,
                                schedule_id,
                                "registered a schedule"
                            );
                            Ok((tx, ()))
                        }
                        Err(error) if is_unique_violation(&error) => {
                            let kind = match error.as_database_error().and_then(|e| e.constraint())
                            {
                                Some(c) if c.ends_with("_pkey") => "Schedule id",
                                _ => "Schedule",
                            };
                            Err(Error::AlreadyRegistered {
                                kind: kind.into(),
                                name: match kind {
                                    "Schedule id" => schedule_id.to_owned(),
                                    _ => schedule.schedule_name.to_owned(),
                                },
                            })
                        }
                        Err(error) => Err(error.into()),
                    }
                },
            )
            .await
        })
        .await
    }

    async fn upsert_schedule(
        &self,
        schedule: &NewSchedule<'_>,
        caller: Option<StepCaller<'_>>,
    ) -> Result<(), Error> {
        schedule.validate()?;
        let schedule_id = schedule
            .schedule_id
            .map_or_else(|| uuid::Uuid::new_v4().to_string(), str::to_owned);
        let schedule_id = schedule_id.as_str();
        let started_at = Timestamp::now();

        with_retry(&self.retry_plan, "upsert_schedule", move || async move {
            self.run_transactional_step(
                caller,
                step_names::UPSERT_SCHEDULE,
                started_at,
                |mut tx| async move {
                    self.upsert_schedule_on(&mut tx, schedule, schedule_id)
                        .await?;
                    Ok((tx, ()))
                },
            )
            .await
        })
        .await
    }

    async fn get_schedule(
        &self,
        name: &str,
        caller: Option<StepCaller<'_>>,
    ) -> Result<Option<ScheduleRecord>, Error> {
        refuse_nul("name", name)?;
        let schedules_table = self.tables.workflow_schedules.as_str();
        let started_at = Timestamp::now();

        with_retry(&self.retry_plan, "get_schedule", move || async move {
            // A read is a step too: a workflow that branches on a schedule has to see the same
            // schedule on replay, whatever an operator changed in between.
            self.run_single_statement_step(
                caller,
                step_names::GET_SCHEDULE,
                started_at,
                |mut conn| async move {
                    let row = sqlx::query(AssertSqlSafe(format!(
                        "SELECT {SCHEDULE_COLUMNS} FROM {schedules_table} WHERE schedule_name = $1"
                    )))
                    .bind(name)
                    .fetch_optional(&mut *conn)
                    .await?;
                    let schedule = row.as_ref().map(schedule_from_row).transpose()?;
                    Ok((conn, schedule))
                },
            )
            .await
        })
        .await
    }

    async fn apply_schedules(&self, schedules: &[NewSchedule<'_>]) -> Result<(), Error> {
        for schedule in schedules {
            schedule.validate()?;
        }
        let pool = &self.pool;
        // Identities for the rows this call may create, generated once for the same reason
        // `create_schedule` generates its one outside the retry.
        let ids: Vec<String> = schedules
            .iter()
            .map(|s| {
                s.schedule_id
                    .map_or_else(|| uuid::Uuid::new_v4().to_string(), str::to_owned)
            })
            .collect();
        let ids = ids.as_slice();

        with_retry(&self.retry_plan, "apply_schedules", move || async move {
            let mut tx = pool.begin().await?;
            for (schedule, schedule_id) in schedules.iter().zip(ids) {
                self.upsert_schedule_on(&mut tx, schedule, schedule_id)
                    .await?;
            }
            tx.commit().await?;
            tracing::debug!(count = schedules.len(), "applied schedules");
            Ok(())
        })
        .await
    }

    async fn list_schedules(
        &self,
        filter: &ScheduleFilter<'_>,
        caller: Option<StepCaller<'_>>,
    ) -> Result<Vec<ScheduleRecord>, Error> {
        filter.validate()?;
        let schedules_table = self.tables.workflow_schedules.as_str();
        let application_name = self.application_name.as_deref();
        let statuses: Vec<&str> = filter.statuses.iter().map(|s| s.as_str()).collect();
        let statuses = statuses.as_slice();
        let started_at = Timestamp::now();

        with_retry(&self.retry_plan, "list_schedules", move || async move {
            self.run_single_statement_step(
                caller,
                step_names::LIST_SCHEDULES,
                started_at,
                |mut conn| async move {
                    let mut q = sqlx::QueryBuilder::<sqlx::Postgres>::new("SELECT ");
                    q.push(SCHEDULE_COLUMNS)
                        .push(" FROM ")
                        .push(schedules_table)
                        .push(" WHERE TRUE");
                    if !statuses.is_empty() {
                        q.push(" AND status = ANY(").push_bind(statuses).push(")");
                    }
                    if !filter.workflow_names.is_empty() {
                        q.push(" AND workflow_name = ANY(")
                            .push_bind(&filter.workflow_names[..])
                            .push(")");
                    }
                    // A prefix match, so the pattern is built rather than bound whole: the
                    // caller's string is data, and `%` or `_` inside it must match itself.
                    if !filter.schedule_name_prefixes.is_empty() {
                        q.push(" AND (");
                        for (i, prefix) in filter.schedule_name_prefixes.iter().enumerate() {
                            if i > 0 {
                                q.push(" OR ");
                            }
                            q.push("schedule_name LIKE ")
                                .push_bind(format!("{}%", escape_like(prefix)));
                        }
                        q.push(")");
                    }
                    push_app_scope(&mut q, &filter.app_scope, application_name, |q, sql| {
                        q.push(" AND ").push(sql);
                    });
                    q.push(" ORDER BY schedule_name");
                    let rows = q.build().fetch_all(&mut *conn).await?;
                    let schedules: Vec<ScheduleRecord> = rows
                        .iter()
                        .map(schedule_from_row)
                        .collect::<Result<_, _>>()?;
                    Ok((conn, schedules))
                },
            )
            .await
        })
        .await
    }

    async fn update_schedule(
        &self,
        name: &str,
        update: &ScheduleUpdate<'_>,
        caller: Option<StepCaller<'_>>,
    ) -> Result<(), Error> {
        refuse_nul("name", name)?;
        update.validate()?;
        let schedules_table = self.tables.workflow_schedules.as_str();
        let started_at = Timestamp::now();

        with_retry(&self.retry_plan, "update_schedule", move || async move {
            self.run_single_statement_step(
                caller,
                step_names::UPDATE_SCHEDULE,
                started_at,
                |mut conn| async move {
                    // An empty update still has to say whether the schedule exists, so it becomes
                    // a read rather than an early return: silence would report a typo as success.
                    let changed = if update.is_empty() {
                        // Cast explicitly: a bare `1` is `INT8` on CockroachDB and `INT4` on
                        // PostgreSQL, and this decodes as one type.
                        sqlx::query_scalar::<_, i32>(AssertSqlSafe(format!(
                            "SELECT 1::int4 FROM {schedules_table} WHERE schedule_name = $1"
                        )))
                        .bind(name)
                        .fetch_optional(&mut *conn)
                        .await?
                        .is_some()
                    } else {
                        let mut q = sqlx::QueryBuilder::<sqlx::Postgres>::new("UPDATE ");
                        q.push(schedules_table).push(" SET ");
                        let mut separated = q.separated(", ");
                        if let Change::Set(schedule) = update.schedule {
                            separated
                                .push("schedule = ")
                                .push_bind_unseparated(schedule);
                        }
                        if let Change::Set(context) = update.context {
                            separated.push("context = ").push_bind_unseparated(context);
                        }
                        if let Change::Set(backfill) = update.automatic_backfill {
                            separated
                                .push("automatic_backfill = ")
                                .push_bind_unseparated(backfill);
                        }
                        if let Change::Set(timezone) = update.cron_timezone {
                            separated
                                .push("cron_timezone = ")
                                .push_bind_unseparated(empty_to_none(timezone));
                        }
                        if let Change::Set(queue_name) = update.queue_name {
                            separated
                                .push("queue_name = ")
                                .push_bind_unseparated(empty_to_none(queue_name));
                        }
                        q.push(" WHERE schedule_name = ").push_bind(name);
                        q.build().execute(&mut *conn).await?.rows_affected() > 0
                    };
                    if !changed {
                        return Err(Error::NotRegistered {
                            kind: "Schedule".into(),
                            name: name.to_owned(),
                        });
                    }
                    Ok((conn, ()))
                },
            )
            .await
        })
        .await
    }

    async fn set_schedule_status(
        &self,
        name: &str,
        status: ScheduleStatus,
        caller: Option<StepCaller<'_>>,
    ) -> Result<(), Error> {
        refuse_nul("name", name)?;
        let schedules_table = self.tables.workflow_schedules.as_str();
        // Pause and resume are two step names, so a replay of one is not mistaken for the other.
        // Both are shared with other SDKs on the same database.
        let step_name = match status {
            ScheduleStatus::Active => step_names::RESUME_SCHEDULE,
            ScheduleStatus::Paused => step_names::PAUSE_SCHEDULE,
        };
        let started_at = Timestamp::now();

        with_retry(
            &self.retry_plan,
            "set_schedule_status",
            move || async move {
                self.run_single_statement_step(
                    caller,
                    step_name,
                    started_at,
                    |mut conn| async move {
                        let updated = sqlx::query(AssertSqlSafe(format!(
                            "UPDATE {schedules_table} SET status = $2 WHERE schedule_name = $1"
                        )))
                        .bind(name)
                        .bind(status.as_str())
                        .execute(&mut *conn)
                        .await?
                        .rows_affected();
                        if updated == 0 {
                            return Err(Error::NotRegistered {
                                kind: "Schedule".into(),
                                name: name.to_owned(),
                            });
                        }
                        tracing::debug!(
                            schedule_name = name,
                            status = status.as_str(),
                            "set a schedule's status"
                        );
                        Ok((conn, ()))
                    },
                )
                .await
            },
        )
        .await
    }

    async fn update_schedule_last_fired_at(
        &self,
        name: &str,
        last_fired_at: Timestamp,
    ) -> Result<(), Error> {
        let schedules_table = self.tables.workflow_schedules.as_str();
        let pool = &self.pool;
        // Formatted once, outside the retry: every attempt records the same firing.
        let last_fired_at = last_fired_at.to_iso8601();
        let last_fired_at = last_fired_at.as_str();

        with_retry(
            &self.retry_plan,
            "update_schedule_last_fired_at",
            move || async move {
                sqlx::query(AssertSqlSafe(format!(
                    "UPDATE {schedules_table} SET last_fired_at = $2 WHERE schedule_name = $1"
                )))
                .bind(name)
                .bind(last_fired_at)
                .execute(pool)
                .await?;
                Ok(())
            },
        )
        .await
    }

    async fn take_background_job_lock(
        &self,
        job_name: &str,
        idle_timeout: Duration,
    ) -> Result<Option<Box<dyn super::BackgroundJobLock>>, Error> {
        if self.dialect().await? == migrations::Dialect::Cockroach {
            return Ok(Some(Box::new(GrantedBackgroundJobLock)));
        }
        let key = advisory_lock_key(&background_job_lock_name(
            &self.schema,
            self.application_name.as_deref(),
            job_name,
        ));
        let idle_ms = idle_timeout.as_millis();
        let mut tx = self
            .pool
            .begin_with("BEGIN ISOLATION LEVEL READ COMMITTED")
            .await?;
        // In the simple query protocol, with only integers in the text: a bound or prepared
        // statement leaves a portal, and its snapshot, behind it for as long as the transaction
        // idles, which would hold back vacuum and every concurrent index build for the whole hold.
        // The local idle timeout is what ends a frozen holder's session, and the lock with it.
        let row = sqlx::raw_sql(AssertSqlSafe(format!(
            "SELECT pg_try_advisory_xact_lock({key}) \
             FROM set_config('idle_in_transaction_session_timeout', '{idle_ms}', true)"
        )))
        .fetch_one(&mut *tx)
        .await?;
        let acquired: bool = row.try_get(0)?;
        if !acquired {
            if let Err(error) = tx.rollback().await {
                tracing::debug!(job_name, %error, "could not end a refused lock's transaction");
            }
            return Ok(None);
        }
        Ok(Some(Box::new(PostgresBackgroundJobLock {
            tx,
            job_name: job_name.to_owned(),
            idle_ms,
        })))
    }

    async fn delete_schedule(
        &self,
        name: &str,
        caller: Option<StepCaller<'_>>,
    ) -> Result<(), Error> {
        refuse_nul("name", name)?;
        let schedules_table = self.tables.workflow_schedules.as_str();
        let started_at = Timestamp::now();

        with_retry(&self.retry_plan, "delete_schedule", move || async move {
            self.run_single_statement_step(
                caller,
                step_names::DELETE_SCHEDULE,
                started_at,
                |mut conn| async move {
                    sqlx::query(AssertSqlSafe(format!(
                        "DELETE FROM {schedules_table} WHERE schedule_name = $1"
                    )))
                    .bind(name)
                    .execute(&mut *conn)
                    .await?;
                    Ok((conn, ()))
                },
            )
            .await
        })
        .await
    }

    async fn rename_application(
        &self,
        source: RenameFrom<'_>,
        new_name: &str,
        batching: RenameBatching,
    ) -> Result<ApplicationRowCounts, Error> {
        refuse_nuls("source", source.application())?;
        refuse_nul("new_name", new_name)?;
        if !is_valid_application_name(new_name) {
            return Err(Error::InvalidInput {
                field: "new_name".into(),
                detail: "must be 3 to 30 characters of lowercase letters, digits, dashes and \
                         underscores"
                    .to_owned(),
            });
        }
        if source.application() == Some(new_name) {
            return Err(Error::InvalidInput {
                field: "new_name".into(),
                detail: format!("{new_name:?} already holds that name"),
            });
        }
        if let RenameBatching::Batched(0) = batching {
            return Err(Error::InvalidInput {
                field: "batching".into(),
                detail: "a batch must hold at least one workflow".to_owned(),
            });
        }

        let workflow_table = self.tables.workflow_status.as_str();
        let steps_table = self.tables.operation_outputs.as_str();
        let queues_table = self.tables.queues.as_str();
        let schedules_table = self.tables.workflow_schedules.as_str();
        let versions_table = self.tables.application_versions.as_str();
        let pool = &self.pool;
        // `$1` is the new name, so the source lands on `$2`.
        let predicate = rename_source_predicate(source, 2);
        let (predicate, renamed_from) = (predicate.as_str(), source.application());

        // The atomic half. A rename that committed the queue but not the version registry would
        // leave the application dequeuing work whose version row it can no longer see, so these
        // four move together or not at all. Active means the statuses a dequeue or a sweep can
        // still act on; every other workflow is only read about.
        let counts = with_retry(&self.retry_plan, "rename_application", move || async move {
            let mut tx = pool.begin().await?;
            let mut moved = [0u64; 4];
            for (i, table) in [
                queues_table,
                schedules_table,
                versions_table,
                workflow_table,
            ]
            .into_iter()
            .enumerate()
            {
                // Only the workflow table needs narrowing; the other three have no status.
                let active = if table == workflow_table {
                    format!(" AND status IN ({})", active_sql())
                } else {
                    String::new()
                };
                moved[i] = sqlx::query(AssertSqlSafe(format!(
                    "UPDATE {table} SET application_name = $1 WHERE {predicate}{active}"
                )))
                .bind(new_name)
                .bind(renamed_from)
                .execute(&mut *tx)
                .await?
                .rows_affected();
            }
            tx.commit().await?;
            Ok(moved)
        })
        .await?;

        // The long tail, which runs outside that transaction and may take several of its own.
        // Terminal workflows and their steps scope only observability and garbage collection, so
        // nothing misreads a database in which they have not yet caught up.
        let terminal = self
            .rename_application_in_batches(workflow_table, source, new_name, batching)
            .await?;
        let step_rows = self
            .rename_application_in_batches(steps_table, source, new_name, batching)
            .await?;

        let counts = ApplicationRowCounts {
            queues: counts[0],
            schedules: counts[1],
            versions: counts[2],
            workflows: counts[3] + terminal,
            steps: step_rows,
        };
        tracing::debug!(
            queues = counts.queues,
            schedules = counts.schedules,
            versions = counts.versions,
            workflows = counts.workflows,
            steps = counts.steps,
            "renamed application"
        );
        Ok(counts)
    }

    async fn record_child_workflow(
        &self,
        parent_workflow_id: &str,
        child_workflow_id: &str,
        step_id: i32,
        step_name: &str,
        started_at: Option<Timestamp>,
        owner_xid: &str,
    ) -> Result<(), Error> {
        let pool = &self.pool;
        with_retry(
            &self.retry_plan,
            "record_child_workflow",
            move || async move {
                let mut tx = pool.begin().await?;
                self.check_owner_on(
                    &mut tx,
                    WorkflowOwner {
                        workflow_id: parent_workflow_id,
                        owner_xid,
                    },
                )
                .await?;
                self.record_child_workflow_on(
                    &mut tx,
                    parent_workflow_id,
                    child_workflow_id,
                    step_id,
                    step_name,
                    started_at,
                )
                .await?;
                tx.commit().await?;
                Ok(())
            },
        )
        .await
        .map_err(Error::unrecorded)
    }
}

impl PostgresSystemDatabase {
    /// [`set_event`](SystemDatabase::set_event)'s attempts: `Ok` is the call's answer, the write's
    /// or a replay's, and `Err` the failure that ended the last attempt, with `in_work` saying
    /// whether it fell in the write's own work.
    async fn set_event_attempts(
        &self,
        caller: StepCaller<'_>,
        key: &str,
        value: &str,
        serialization: Option<&str>,
        timing: StepTiming,
        in_work: &AtomicBool,
    ) -> Result<Result<(), Error>, Error> {
        let StepCaller {
            workflow_id,
            step_id,
            ..
        } = caller;
        let events = &self.tables.workflow_events;
        let history = &self.tables.workflow_events_history;
        let (events, history, pool) = (events.as_str(), history.as_str(), &self.pool);

        with_retry(&self.retry_plan, "set_event", move || async move {
            in_work.store(false, Ordering::Relaxed);
            let mut tx = pool.begin().await?;
            self.check_owner_on(&mut tx, caller.owner()).await?;

            // A replay that already published this key must not publish it again. A recorded
            // failure is returned again; anything else recorded is the write having happened.
            if let Some(step) = self
                .check_step_on(&mut tx, workflow_id, step_id, step_names::SET_EVENT)
                .await?
            {
                tracing::debug!(workflow_id, step_id, key, "replaying set_event");
                return Ok(
                    match Self::replayed_error(&step, caller, step_names::SET_EVENT) {
                        Some(recorded) => Err(recorded),
                        None => Ok(()),
                    },
                );
            }
            tracing::debug!(workflow_id, step_id, key, "running set_event");
            in_work.store(true, Ordering::Relaxed);
            test_hook!(crate::test_hooks::points::SET_EVENT, workflow_id)?;

            // The current value, which is what a reader sees.
            sqlx::query(AssertSqlSafe(format!(
                "INSERT INTO {events} (workflow_uuid, key, value, serialization) \
                 VALUES ($1, $2, $3, $4) \
                 ON CONFLICT (workflow_uuid, key) DO UPDATE \
                 SET value = EXCLUDED.value, serialization = EXCLUDED.serialization"
            )))
            .bind(workflow_id)
            .bind(key)
            .bind(value)
            .bind(serialization)
            .execute(&mut *tx)
            .await?;

            // The per-step history, which is what a fork copies forward.
            sqlx::query(AssertSqlSafe(format!(
                "INSERT INTO {history} (workflow_uuid, function_id, key, value, serialization) \
                 VALUES ($1, $2, $3, $4, $5) \
                 ON CONFLICT (workflow_uuid, key, function_id) DO UPDATE \
                 SET value = EXCLUDED.value, serialization = EXCLUDED.serialization"
            )))
            .bind(workflow_id)
            .bind(step_id)
            .bind(key)
            .bind(value)
            .bind(serialization)
            .execute(&mut *tx)
            .await?;

            in_work.store(false, Ordering::Relaxed);
            test_hook!(crate::test_hooks::points::PRIMITIVE_RECORD, workflow_id)?;
            self.record_step_on(
                &mut tx,
                workflow_id,
                step_id,
                step_names::SET_EVENT,
                Outcome::Output(None),
                None,
                Some(timing),
                None,
            )
            .await?;

            tx.commit().await?;
            // Committed, so a reader woken by this finds the row. No trigger does this (migration
            // 44 removes it), so the writer must — and after the commit, not inside it.
            self.notifier.signal(EVENTS_CHANNEL, workflow_id, key);
            Ok(Ok(()))
        })
        .await
    }

    /// [`recv`](SystemDatabase::recv)'s attempts: `Ok` is the call's answer — a message, the
    /// absence of one, a replay's, or a recorded deadline this build cannot read — and `Err` the
    /// failure that ended the last attempt, with `in_work` saying whether it fell in the receive's
    /// own work.
    async fn recv_attempts(
        &self,
        caller: StepCaller<'_>,
        timeout_step_id: i32,
        topic: Option<&str>,
        timeout: Duration,
        in_work: &AtomicBool,
    ) -> Result<Result<Option<EncodedValue>, Error>, Error> {
        let StepCaller {
            workflow_id,
            step_id,
            owner_xid,
            ..
        } = caller;
        let notifications_table = self.tables.notifications.as_str();
        let (pool, polling) = (&self.pool, &self.polling);
        // What `send_messages` stored. The default topic is a sentinel rather than SQL `NULL`,
        // because nothing equals `NULL` and this predicate would never match its own message.
        let stored_topic = topic.unwrap_or(NULL_TOPIC);

        // Two statements, unlike `get_event`'s one, and here the split is forced rather than
        // chosen: a message cannot be read without taking it, and taking it has to be atomic with
        // recording the step. So the poll asks only whether something is waiting, and the taking
        // follows a yes, below. `LIMIT 1` because this asks a yes/no question: without it the
        // statement returns a row per unconsumed message, once per interval, for as long as the
        // receiver waits — and a producer outrunning its consumer is exactly when that grows.
        // `LIMIT 1` rather than `SELECT EXISTS (…)` only because nothing has to be decoded — a bare
        // `1` types as `INT4` on PostgreSQL and `INT8` on CockroachDB, and a column never read
        // cannot be read wrongly.
        let probe = format!(
            "SELECT 1 FROM {notifications_table} \
             WHERE destination_uuid = $1 AND topic = $2 AND consumed = FALSE LIMIT 1"
        );
        // The oldest unconsumed message for the topic, marked consumed as it is read.
        //
        // **`AND consumed = FALSE` on the outer statement is not a restatement of the subquery.**
        // At READ COMMITTED two receivers resolve the subquery to the same oldest `message_uuid`;
        // one updates, the other blocks on the row lock and, when it is released, re-evaluates this
        // predicate against the committed version, matching nothing. Without it the loser's qual is
        // still true of the row the winner just took and its `RETURNING` hands the same message
        // back.
        //
        // **It is defence in depth rather than the arbitration**, because the taking and the step
        // record share a transaction: a loser that gets past this predicate still conflicts on the
        // step and rolls its consumption back. Worth keeping anyway — it makes the loser's `UPDATE`
        // a no-op instead of a redundant write, and it means correctness does not rest on the step
        // insert being the thing that fails.
        //
        // The destination and topic are *not* restated out here: `message_uuid` is the primary key,
        // so the row the subquery names already carries both and repeating them cannot exclude
        // anything.
        //
        // `consumed_by_function_id` is this recv's own step, not its timeout's: it is what a
        // rewind compares against its cut, and the cut is a step a replay re-runs from.
        let consume = format!(
            "UPDATE {notifications_table} SET consumed = TRUE, consumed_by_function_id = $3 \
             WHERE message_uuid = ( \
                 SELECT message_uuid FROM {notifications_table} \
                 WHERE destination_uuid = $1 AND topic = $2 AND consumed = FALSE \
                 ORDER BY created_at_epoch_ms ASC LIMIT 1 \
             ) AND consumed = FALSE \
             RETURNING message, serialization"
        );
        let (probe, consume) = (&probe, &consume);

        // A replay returns the message the first run took and does not take another. Including the
        // `None` a timeout produced — taking a message on replay would deliver, to one workflow,
        // two messages it only ever recorded one of — and a failure it recorded.
        if let Some(step) = self
            .check_step(workflow_id, step_id, step_names::RECV)
            .await?
        {
            tracing::debug!(
                workflow_id,
                step_id = step_id,
                topic = stored_topic,
                "replaying recv"
            );
            return Ok(replayed_read(step, caller, step_names::RECV));
        }

        // Before the first look: registering after looking would miss a message that landed in
        // between. Shared, not exclusive: two receives of one execution can wait here at once, and
        // so can an execution whose workflow was handed to a new one, beside the new owner. Both
        // wake, the consuming statement gives the message to one of them while the other goes
        // back to waiting, and a stale execution's consume is refused by the owner check.
        let mut subscription = self.notify.subscribe(message_key(workflow_id, topic));

        // Recorded before the wait and replayed on recovery, so a receive that waited fifty of its
        // sixty seconds and crashed has ten left rather than sixty.
        //
        // **A zero timeout records none**: it waits for nothing, so there is nothing to resume,
        // and it looks once. Its id stays taken, so the steps after it keep theirs, and a deadline
        // an earlier run recorded there is never read.
        let deadline = if timeout.is_zero() {
            None
        } else {
            match self
                .checkpoint_sleep(
                    workflow_id,
                    timeout_step_id,
                    timeout,
                    SleepKind::Deadline,
                    owner_xid,
                )
                .await
            {
                Ok(deadline) => Some(deadline),
                // The deadline's own checkpoint failures come back from it marked already, so any
                // other failure is a recorded deadline this build cannot read: the receive's
                // answer, as any step's unreadable record is.
                Err(unreadable) if unreadable.should_record() => return Ok(Err(unreadable)),
                Err(failed) => return Err(failed),
            }
        };
        // On the monotonic clock from here on: the deadline is an instant on the database's clock,
        // and this host's wall clock need not agree with it. With no deadline, the time is already
        // up.
        let until = deadline.map_or_else(crate::rt::now, WakeTime::arrives);
        // When the step began, for the step it records at the end, on the database's clock as the
        // deadline's reading carries it. With no deadline the take reads the clock itself.
        let started_at = deadline.map(|deadline| deadline.clock.now());

        /// What one take came back with.
        enum Take {
            /// The step's answer, recorded: the message this take consumed, what was already
            /// recorded at this step when the take began, or `None` once the deadline has passed.
            Answered(Result<Option<EncodedValue>, Error>),
            /// Nothing to consume and time still left. Nothing was recorded, so the wait goes on.
            Missed,
        }

        // Look, take if there is something to take, and otherwise wait a bounded interval and look
        // again — `get_event`'s loop, and for the same reason: with nothing pushing, this is what
        // delivers.
        //
        // **The take is inside the loop because a probe's yes is not a promise.** The probe
        // reserves nothing, and two receives of this workflow's topic can wait at once — a receive
        // joined or raced with another inside one execution, at different steps. Both see the one
        // message and one takes it. Were the other to record its empty take as the answer, it would
        // end with time still on its deadline, a message sent in that time would go to nobody, and
        // a replay would return the recorded `None` for good. So an empty take before the deadline
        // records nothing and the loop goes on, still subscribed; an empty result is recorded only
        // by a take at or past the deadline.
        loop {
            // The look is the receive's own work, and so is the take's consume below.
            in_work.store(true, Ordering::Relaxed);
            let has_message = with_retry(&self.retry_plan, "recv", move || async move {
                // Inside the retried region and dropped before the wait, so neither a backoff nor a
                // parked receiver holds a permit. See the `polling` field.
                let _permit = polling
                    .acquire()
                    .await
                    .expect("the polling limiter is never closed");
                test_hook!(crate::test_hooks::points::RECV_POLL, workflow_id)?;
                Ok(sqlx::query(AssertSqlSafe(probe.clone()))
                    .bind(workflow_id)
                    .bind(stored_topic)
                    .fetch_optional(pool)
                    .await?
                    .is_some())
            })
            .await?;
            in_work.store(false, Ordering::Relaxed);

            // Past the deadline and exactly on it are the same answer — no time left — and
            // `saturating_duration_since` reports both as zero. Leaving the zero case to the wait
            // below would spin, since a zero-length timeout returns at once and the next look is
            // another query.
            let remaining = until.saturating_duration_since(crate::rt::now());

            if has_message || remaining.is_zero() {
                // **One commit per take, and it has to be.** A message taken but not recorded is
                // gone: the row is marked consumed, so a replay finds no step, takes nothing, and
                // reports a timeout for a message that was delivered to nobody. A take that records
                // nothing has consumed nothing either, which is what lets it run more than once.
                //
                // **The owner check serialises takes.** Every take of this workflow opens by
                // locking its row, so two takes — two steps of one execution, or one step in two
                // executions — run one after the other. A take that waited on that lock reads the
                // steps and the messages only once the take before it has committed, so its step
                // check sees a same-step rival's record and adopts it, and its consume never
                // reaches for a message the other has taken.
                //
                // No isolation level is pinned. On PostgreSQL the default is `READ COMMITTED`, and
                // each statement sees what committed before it began, which is what the lock above
                // relies on. On CockroachDB the default is
                // `SERIALIZABLE`, which may abort the loser instead — `40001`, which the retry
                // policy replays as a conflict, so it comes back round and sees the winner's
                // commit as a PostgreSQL loser would.
                let take = with_retry(&self.retry_plan, "recv", move || async move {
                    in_work.store(false, Ordering::Relaxed);
                    let mut tx = pool.begin().await?;
                    // First, so a refusal rolls the consume back with it: the message stays for the
                    // workflow's new owner.
                    let clock = self.check_owner_on(&mut tx, caller.owner()).await?;
                    // On the deadline's reading where there is one, and otherwise on this check's,
                    // so a zero timeout's step is stamped on the database's clock too. Read per
                    // attempt: the step check below shares this transaction, so an attempt that
                    // committed and lost its acknowledgement is replayed by the next attempt's
                    // check and never reaches the write.
                    let completed_at = deadline.map_or(clock, |deadline| deadline.clock).now();
                    let timing = StepTiming {
                        started_at: started_at.unwrap_or(completed_at),
                        completed_at,
                    };

                    // The check that opened this call cannot stand in for this one: the wait
                    // between them is exactly when another execution of this workflow would have
                    // recorded its own answer. After the owner check and in the same transaction as
                    // the write, so a rival's take has either committed and is seen here, or waits
                    // for this one to finish.
                    if let Some(step) = self
                        .check_step_on(&mut tx, workflow_id, step_id, step_names::RECV)
                        .await?
                    {
                        tx.commit().await?;
                        tracing::debug!(workflow_id, step_id = step_id, "replaying recv");
                        return Ok(Take::Answered(replayed_read(
                            step,
                            caller,
                            step_names::RECV,
                        )));
                    }

                    in_work.store(true, Ordering::Relaxed);
                    let row = sqlx::query(AssertSqlSafe(consume.clone()))
                        .bind(workflow_id)
                        .bind(stored_topic)
                        .bind(step_id)
                        .fetch_optional(&mut *tx)
                        .await?;
                    let message = match row {
                        Some(row) => Some(EncodedValue {
                            value: row.try_get("message")?,
                            serialization: row.try_get("serialization")?,
                        }),
                        None => None,
                    };
                    test_hook!(crate::test_hooks::points::RECV_TAKE, workflow_id)?;
                    in_work.store(false, Ordering::Relaxed);
                    test_hook!(crate::test_hooks::points::PRIMITIVE_RECORD, workflow_id)?;

                    // Nothing to consume: the message the probe saw went to a take that ran
                    // first. Before the deadline that is no answer, so nothing is recorded and the
                    // wait goes on. The clock is asked now rather than before the take, since the
                    // owner check can wait on another take for as long as that one runs, and a take
                    // that started with time left may get here without any. Against the loop's own
                    // `until`, so the two never disagree about whether time is up.
                    if message.is_none() {
                        let time_left = until > crate::rt::now();
                        if time_left {
                            // Awaited, so the owner check's row lock is gone before the wait
                            // goes on, rather than left to the rollback a drop runs in the
                            // background as the connection goes back to the pool.
                            tx.rollback().await?;
                            tracing::debug!(
                                workflow_id,
                                step_id = step_id,
                                topic = stored_topic,
                                "recv found its message taken; waiting on"
                            );
                            return Ok(Take::Missed);
                        }
                    }

                    // The sender's own payload under the sender's own format, as `get_event`
                    // records the publisher's. A timeout records a NULL output.
                    //
                    // **A conflict here is reported, and the rollback is what makes that safe.**
                    // With the owner check first it can only be this execution recording the step
                    // twice, which is nondeterminism; dropping the transaction un-takes whatever
                    // this attempt took, so the message stays available.
                    self.record_step_on(
                        &mut tx,
                        workflow_id,
                        step_id,
                        step_names::RECV,
                        Outcome::Output(message.as_ref().map(|m| m.value.as_str())),
                        message.as_ref().and_then(|m| m.serialization.as_deref()),
                        Some(timing),
                        None,
                    )
                    .await?;
                    tx.commit().await?;
                    tracing::debug!(
                        workflow_id,
                        step_id = step_id,
                        topic = stored_topic,
                        received = message.is_some(),
                        "recv finished"
                    );
                    Ok(Take::Answered(Ok(message)))
                })
                .await?;
                if let Take::Answered(answer) = take {
                    return Ok(answer);
                }
                // Missed: straight back to the probe rather than to the wait. If another message
                // is already there it is this receive's; if none is, the probe says so and the
                // wait follows. The probe sees only committed consumes, so the message just lost
                // is not seen again.
                continue;
            }

            let _ = crate::rt::timeout(
                remaining.min(self.listener.poll_interval()),
                subscription.notified(),
            )
            .await;
        }
    }

    /// [`get_event`](SystemDatabase::get_event)'s attempts: `Ok` is the call's answer — a value,
    /// the absence of one, a replay's, or a recorded deadline this build cannot read — and `Err`
    /// the failure that ended the last attempt, with `in_work` saying whether it fell in the read's
    /// own work.
    async fn get_event_attempts(
        &self,
        workflow_id: &str,
        key: &str,
        timeout: Duration,
        caller: Option<GetEventCaller<'_>>,
        in_work: &AtomicBool,
    ) -> Result<Result<Option<EncodedValue>, Error>, Error> {
        let events_table = self.tables.workflow_events.as_str();
        let (pool, polling) = (&self.pool, &self.polling);
        // One statement, and the pass that finds a row is the one that answers the call. A miss
        // carries nothing back whatever the select list says, so asking only whether the key exists
        // would buy nothing and would leave the value still to be fetched.
        let select = format!(
            "SELECT value, serialization FROM {events_table} WHERE workflow_uuid = $1 AND key = $2"
        );
        let select = &select;

        // A replay returns what the first run saw and does not wait again. Including the `None` a
        // timeout produced: that is a result, and re-running the wait would let a value that
        // arrived late change a decision the workflow has already taken. So is a failure it
        // recorded.
        if let Some(caller) = caller
            && let Some(step) = self
                .check_step(caller.workflow_id, caller.step_id, step_names::GET_EVENT)
                .await?
        {
            tracing::debug!(
                workflow_id = caller.workflow_id,
                step_id = caller.step_id,
                key,
                "replaying get_event"
            );
            return Ok(replayed_read(
                step,
                caller.step_caller(),
                step_names::GET_EVENT,
            ));
        }

        // **Before the first look, never after.** A caller that looked first and registered second
        // would miss anything written in between and then wait out its whole timeout for a value
        // already in the table. The loop below delivers on its own; a wakeup only shortens it.
        let mut subscription = self.notify.subscribe(event_key(workflow_id, key));

        // Recorded whether or not the value turns out to be there already, so which steps a run
        // writes does not depend on how a race went. A recovery gets the original instant back, so
        // a read that waited fifty of its sixty seconds and crashed has ten left rather than sixty.
        //
        // Waited for on the monotonic clock: a recorded deadline is an instant on the database's
        // clock, and this host's wall clock need not agree with it. The reading that comes with it
        // also stamps the step this records, so the stamps are on the database's clock too.
        //
        // **A zero timeout records none**: it waits for nothing, so there is nothing to resume,
        // and it looks once. Its id stays taken, so the steps after it keep theirs, and a deadline
        // an earlier run recorded there is never read.
        let (until, clock) = match caller {
            Some(caller) if !timeout.is_zero() => {
                let deadline = match self
                    .checkpoint_sleep(
                        caller.workflow_id,
                        caller.timeout_step_id,
                        timeout,
                        SleepKind::Deadline,
                        caller.owner_xid,
                    )
                    .await
                {
                    Ok(deadline) => deadline,
                    // The deadline's own checkpoint failures come back from it marked already, so
                    // any other failure is a recorded deadline this build cannot read: the read's
                    // answer, as any step's unreadable record is.
                    Err(unreadable) if unreadable.should_record() => return Ok(Err(unreadable)),
                    Err(failed) => return Err(failed),
                };
                (Some(deadline.arrives()), Some(deadline.clock))
            }
            // Outside a workflow nothing is recorded, so the timeout is this process's alone. One
            // too large to represent is one that never elapses, which is what the caller asked for.
            // A zero timeout is up as it starts, in a workflow or not.
            _ => (crate::rt::now().checked_add(timeout), None),
        };
        // When the step began, for the step it records at the end — so a workflow's timeline shows
        // the wait, not the instant the answer was written down. With no deadline there was no
        // wait, and the record reads the clock itself.
        let started_at = clock.map(DatabaseTime::now);

        // Look, wait a bounded interval, look again. **This loop is what delivers** — a wakeup only
        // ever shortens the interval, so the wait is correct with nothing pushing at all, which is
        // every SDK's CockroachDB configuration and this crate's CI.
        // The looks are the read's own work.
        in_work.store(true, Ordering::Relaxed);
        let found = loop {
            let row = with_retry(&self.retry_plan, "get_event", move || async move {
                // Inside the retried region, so a look that is backing off is not holding a permit
                // through its backoff — and dropped before the wait below, so a caller parked
                // between looks holds nothing. See the `polling` field for why a cap on waiters
                // rather than on queries would deadlock.
                let _permit = polling
                    .acquire()
                    .await
                    .expect("the polling limiter is never closed");
                test_hook!(crate::test_hooks::points::GET_EVENT_POLL, workflow_id)?;
                Ok(sqlx::query(AssertSqlSafe(select.clone()))
                    .bind(workflow_id)
                    .bind(key)
                    .fetch_optional(pool)
                    .await?)
            })
            .await?;
            if let Some(row) = row {
                break Some(EncodedValue {
                    value: row.try_get("value")?,
                    serialization: row.try_get("serialization")?,
                });
            }

            // Past the deadline and exactly on it are the same answer — no time left — and
            // `saturating_duration_since` reports both as zero. Leaving the zero case to the wait
            // below would spin, since a zero-length timeout returns at once and the next look is
            // another query.
            let remaining = until.map_or(Duration::MAX, |until| {
                until.saturating_duration_since(crate::rt::now())
            });
            if remaining.is_zero() {
                break None;
            }
            // Wait to be woken, but not past whichever bound comes first. The interval caps it so
            // that a wakeup nothing sends — or one that is dropped — costs one interval rather than
            // the whole timeout; the remaining time caps it so a wait never overruns the deadline.
            // Elapsing is not an error here: both outcomes mean the same thing, which is look
            // again.
            let _ = crate::rt::timeout(
                remaining.min(self.listener.poll_interval()),
                subscription.notified(),
            )
            .await;
        };
        in_work.store(false, Ordering::Relaxed);
        // Nothing below waits, and the registration is only worth its map entry while something
        // does.
        drop(subscription);

        // **Outside a workflow this is the whole call.** There is no step to record, so there is
        // nothing for a transaction to be atomic with — and the last look the loop took is the
        // answer.
        let Some(caller) = caller else {
            tracing::debug!(
                workflow_id,
                key,
                found = found.is_some(),
                "get_event finished"
            );
            return Ok(Ok(found));
        };

        let found = found.as_ref();

        // Two statements, and they have to be one commit: whether to record and the recording. The
        // check that opened the call cannot stand in for this one, because the wait between them is
        // exactly when another execution of this workflow would have recorded its own answer.
        with_retry(&self.retry_plan, "get_event", move || async move {
            let mut tx = pool.begin().await?;
            let owner_clock = self
                .check_owner_on(
                    &mut tx,
                    WorkflowOwner {
                        workflow_id: caller.workflow_id,
                        owner_xid: caller.owner_xid,
                    },
                )
                .await?;
            // On the deadline's reading where there is one, and otherwise on this check's, so a
            // zero timeout's step is stamped on the database's clock too. Read per attempt: the
            // step check below shares this transaction, so an attempt that committed and lost its
            // acknowledgement is replayed by the next attempt's check and never reaches the write.
            let completed_at = clock.unwrap_or(owner_clock).now();
            let timing = StepTiming {
                started_at: started_at.unwrap_or(completed_at),
                completed_at,
            };
            if let Some(step) = self
                .check_step_on(
                    &mut tx,
                    caller.workflow_id,
                    caller.step_id,
                    step_names::GET_EVENT,
                )
                .await?
            {
                tx.commit().await?;
                tracing::debug!(
                    workflow_id = caller.workflow_id,
                    step_id = caller.step_id,
                    key,
                    "replaying get_event"
                );
                return Ok(replayed_read(
                    step,
                    caller.step_caller(),
                    step_names::GET_EVENT,
                ));
            }

            // The event's own encoded value under the event's own format, not a wrapper around the
            // pair — so the column holds what the publisher wrote and stays legible to whoever
            // reads the row, this crate included; other SDKs on the same database record the
            // step in this shape too. A timeout records a NULL output, the shared spelling of
            // "there was nothing".
            test_hook!(
                crate::test_hooks::points::PRIMITIVE_RECORD,
                caller.workflow_id
            )?;
            self.record_step_on(
                &mut tx,
                caller.workflow_id,
                caller.step_id,
                step_names::GET_EVENT,
                Outcome::Output(found.map(|v| v.value.as_str())),
                found.and_then(|v| v.serialization.as_deref()),
                Some(timing),
                None,
            )
            .await?;
            tx.commit().await?;
            tracing::debug!(
                workflow_id = caller.workflow_id,
                step_id = caller.step_id,
                key,
                found = found.is_some(),
                "get_event finished"
            );
            Ok(Ok(found.cloned()))
        })
        .await
    }

    /// [`write_stream`](SystemDatabase::write_stream)'s attempts: `Ok` is the call's answer, the
    /// write's or a replay's, and `Err` the failure that ended the last attempt, with `in_work`
    /// saying whether it fell in the write's own work.
    #[allow(clippy::too_many_arguments)]
    async fn write_stream_attempts(
        &self,
        caller: StepCaller<'_>,
        step_name: &'static str,
        key: &str,
        value: &str,
        serialization: Option<&str>,
        written_by: WrittenBy,
        timing: StepTiming,
        in_work: &AtomicBool,
    ) -> Result<Result<(), Error>, Error> {
        let StepCaller {
            workflow_id,
            step_id,
            ..
        } = caller;
        let streams_table = self.tables.streams.as_str();
        let pool = &self.pool;

        // The offset is computed by the insert, so two writers can pick the same one and collide
        // on the primary key. The loser recomputes against the winner's row and appends after it.
        let insert = format!(
            "INSERT INTO {streams_table} \
                (workflow_uuid, function_id, key, value, serialization, \"offset\") \
             SELECT $1, $2, $3, $4, $5, COALESCE( \
                (SELECT MAX(\"offset\") FROM {streams_table} \
                 WHERE workflow_uuid = $1 AND key = $3), -1) + 1"
        );
        let insert = &insert;

        with_retry(&self.retry_plan, "write_stream", move || async move {
            for attempt in 0..STREAM_OFFSET_ATTEMPTS {
                in_work.store(false, Ordering::Relaxed);
                let mut tx = pool.begin().await?;
                // A write made inside a step is checked as one made by the workflow is: either
                // way the execution writing it must still own the workflow.
                self.check_owner_on(&mut tx, caller.owner()).await?;

                // A replay must not append a second entry. Only a workflow-level write records a
                // step to find: one made inside a step is replayed by its step being replayed. A
                // recorded failure is returned again; anything else recorded is the write having
                // happened.
                if written_by == WrittenBy::Workflow
                    && let Some(step) = self
                        .check_step_on(&mut tx, workflow_id, step_id, step_name)
                        .await?
                {
                    tracing::debug!(workflow_id, step_id, key, "replaying stream write");
                    return Ok(match Self::replayed_error(&step, caller, step_name) {
                        Some(recorded) => Err(recorded),
                        None => Ok(()),
                    });
                }

                in_work.store(true, Ordering::Relaxed);
                test_hook!(crate::test_hooks::points::WRITE_STREAM, workflow_id)?;
                match sqlx::query(AssertSqlSafe(insert.clone()))
                    .bind(workflow_id)
                    .bind(step_id)
                    .bind(key)
                    .bind(value)
                    .bind(serialization)
                    .execute(&mut *tx)
                    .await
                {
                    Ok(_) => {}
                    // Another writer took the offset. Start again, against its row.
                    Err(e) if is_unique_violation(&e) => {
                        tracing::debug!(
                            workflow_id,
                            key,
                            attempt,
                            "stream offset taken; recomputing"
                        );
                        continue;
                    }
                    Err(e) if is_foreign_key_violation(&e) => {
                        return Err(Error::NonExistentWorkflow {
                            workflow_ids: vec![workflow_id.to_owned()],
                        });
                    }
                    Err(e) => return Err(e.into()),
                }

                in_work.store(false, Ordering::Relaxed);
                test_hook!(crate::test_hooks::points::PRIMITIVE_RECORD, workflow_id)?;
                if written_by == WrittenBy::Workflow {
                    self.record_step_on(
                        &mut tx,
                        workflow_id,
                        step_id,
                        step_name,
                        Outcome::Output(None),
                        None,
                        Some(timing),
                        None,
                    )
                    .await?;
                }

                tx.commit().await?;
                // Committed, so a reader woken by this finds the entry — including the sentinel a
                // close writes, which is how a reader learns the stream has ended. No trigger does
                // this (migration 43 removes it), so the writer must. The replay above returns
                // before here on purpose: it wrote nothing, so there is nothing new to look at.
                self.notifier.signal(STREAMS_CHANNEL, workflow_id, key);
                return Ok(Ok(()));
            }

            Err(Error::Backend(BackendError {
                message: format!(
                    "stream {key} on workflow {workflow_id} lost \
                     {STREAM_OFFSET_ATTEMPTS} offset races"
                ),
                sqlstate: None,
                kind: BackendErrorKind::Conflict,
            }))
        })
        .await
    }
}

impl PostgresSystemDatabase {
    /// The delivery both send methods share, with the step name each records passed in.
    ///
    /// Everything about a send but its recorded name is the same for one message and for many —
    /// the transaction, the fork fan-out, the replay skip, the duplicate-key check, the foreign
    /// key — so the two trait methods are a name apiece over this. Splitting them up there rather
    /// than inferring the name down here is what makes a one-message batch record `DBOS.sendBulk`.
    async fn deliver(
        &self,
        messages: &[Message<'_>],
        serialization: Option<&str>,
        caller: Option<StepCaller<'_>>,
        step_name: &'static str,
        send_to_forks: bool,
        owner: Option<WorkflowOwner<'_>>,
    ) -> Result<(), Error> {
        // An empty batch still records its step. The workflow spent a step id on this call, and a
        // step id that nothing occupies is a hole a replay has to guess about: the caller would
        // re-run the send, and a message list that came out empty once and non-empty the next
        // time would be delivered for real. Recording it makes the replay a replay.
        //
        // So only the insert is skipped for an empty list, never the step: returning early would
        // leave that hole, and an empty send is cheap to record.
        //
        // With nothing to send *and* no step to record, there is genuinely nothing to do.
        for message in messages {
            message.validate()?;
        }
        if messages.is_empty() && caller.is_none() {
            return Ok(());
        }
        // Two messages under one key would give two rows the same primary key, so the second
        // would be silently discarded as a duplicate of the first. A caller who did that does not
        // know they have sent one message, and the database cannot tell them. So a batch that
        // repeats a key is refused before anything is written.
        //
        // The *empty* key is refused too. Read as absent, it would quietly give the message a
        // generated id; read as a real key, one message would key on `"::destination"` and two
        // would collide. Refusing it picks neither reading of an input that means nothing, and
        // matches how this layer treats every other empty string.
        let mut keys = HashSet::with_capacity(messages.len());
        for message in messages {
            if let Some(key) = message.idempotency_key {
                if key.is_empty() {
                    return Err(Error::InvalidInput {
                        field: "idempotency_key".into(),
                        detail: "must be absent rather than empty".to_owned(),
                    });
                }
                if !keys.insert(key) {
                    return Err(Error::InvalidInput {
                        field: "idempotency_key".into(),
                        detail: format!("{key} is used by more than one message"),
                    });
                }
            }
        }

        // Fixed before the retry, like every other step token: ids generated per attempt would
        // make a retry after a lost commit acknowledgement deliver everything a second time.
        let fallback_ids: Vec<String> = messages
            .iter()
            .map(|_| uuid::Uuid::new_v4().to_string())
            .collect();
        let timing = StepTiming {
            started_at: Timestamp::now(),
            completed_at: Timestamp::now(),
        };

        let notifications_table = self.tables.notifications.as_str();
        let workflow_table = self.tables.workflow_status.as_str();
        let pool = &self.pool;
        let fallback_ids = &fallback_ids;

        // Whether the attempt that ended the retry failed in the send's own work, rather than in
        // the owner check, the replay check or the checkpoint around it. Each attempt clears it
        // first, so it speaks of the last attempt only.
        let in_work = AtomicBool::new(false);
        let in_work = &in_work;

        // `Ok` is the send's answer: delivered, or a replay's, which may be a recorded failure. `Err`
        // is a failure of this attempt.
        let failed = match with_retry(&self.retry_plan, "send_messages", move || async move {
            in_work.store(false, Ordering::Relaxed);
            let mut tx = pool.begin().await?;
            // The sending execution, from a workflow or from inside one of its steps, must still
            // own its workflow; a refusal rolls the delivery back.
            if let Some(owner) = owner {
                self.check_owner_on(&mut tx, owner).await?;
            }

            // A replay must not send again. A recorded failure is returned again; anything else
            // recorded is the send having happened.
            if let Some(caller) = caller
                && let Some(step) = self
                    .check_step_on(&mut tx, caller.workflow_id, caller.step_id, step_name)
                    .await?
            {
                tracing::debug!(
                    workflow_id = caller.workflow_id,
                    step_id = caller.step_id,
                    count = messages.len(),
                    "replaying send"
                );
                // **A recorded failure this build cannot read is the replay's answer too**, not
                // a failure of this attempt: every replay reads the same row and fails the same
                // way, so a workflow that returns it ends `ERROR`, as with any step's unreadable
                // record. Out here it would meet the tail below as a failure outside the send's
                // work, and be returned as unrecorded.
                return Ok(match Self::replayed_error(&step, caller, step_name) {
                    Some(recorded) => Err(recorded),
                    None => Ok(()),
                });
            }

            in_work.store(true, Ordering::Relaxed);
            for message in messages {
                test_hook!(
                    crate::test_hooks::points::SEND_MESSAGES,
                    message.destination_id
                )?;
            }

            // Inside the transaction, so the recipient set cannot go stale before the insert.
            let forks_of = if send_to_forks {
                let roots: Vec<&str> = messages.iter().map(|m| m.destination_id).collect();
                Self::descendant_forks(&mut tx, workflow_table, &roots).await?
            } else {
                HashMap::new()
            };

            let mut destination_ids = Vec::new();
            let mut topics = Vec::new();
            let mut payloads = Vec::new();
            let mut message_ids = Vec::new();
            for (message, fallback) in messages.iter().zip(fallback_ids) {
                let forks = forks_of
                    .get(message.destination_id)
                    .map(Vec::as_slice)
                    .unwrap_or_default();
                for destination in
                    std::iter::once(message.destination_id).chain(forks.iter().map(String::as_str))
                {
                    destination_ids.push(destination);
                    topics.push(message.topic.unwrap_or(NULL_TOPIC));
                    payloads.push(message.message);
                    // Scoped per recipient, so one send can fan out to a whole fork tree and
                    // still give each recipient a distinct, repeatable row — and so the id a
                    // destination sees does not depend on whether the send fanned out.
                    //
                    // **Both branches have to be scoped, not just the keyed one.** The insert ends
                    // `ON CONFLICT (message_uuid) DO NOTHING`, so an unscoped fallback shared by
                    // the destination and its forks would collide with itself and deliver to the
                    // destination alone — silently, since a discarded row is not an error. The
                    // fallback stays fixed across retries because it is generated once, above the
                    // retry, and suffixing it here does not change that.
                    message_ids.push(match message.idempotency_key {
                        Some(key) => format!("{key}::{destination}"),
                        None => format!("{fallback}::{destination}"),
                    });
                }
            }

            // Skipped when there is nothing to insert — an empty batch, which still has a step
            // to record below.
            let sent = if destination_ids.is_empty() {
                Ok(Default::default())
            } else {
                sqlx::query(AssertSqlSafe(format!(
                    "INSERT INTO {notifications_table} \
                        (destination_uuid, topic, message, message_uuid, serialization) \
                     SELECT * FROM unnest($1::text[], $2::text[], $3::text[], $4::text[]) \
                        AS m(destination_uuid, topic, message, message_uuid), \
                        (SELECT $5::text) AS s(serialization) \
                     ON CONFLICT (message_uuid) DO NOTHING"
                )))
                .bind(&destination_ids)
                .bind(&topics)
                .bind(&payloads)
                .bind(&message_ids)
                .bind(serialization)
                .execute(&mut *tx)
                .await
            };

            match sent {
                Ok(result) => {
                    tracing::debug!(
                        requested = messages.len(),
                        delivered = result.rows_affected(),
                        send_to_forks,
                        "sent messages"
                    );
                }
                // The foreign key is what catches an address that does not exist, so a message
                // can never be left pointing at nothing.
                Err(e) if is_foreign_key_violation(&e) => {
                    let mut missing: Vec<String> = messages
                        .iter()
                        .map(|m| m.destination_id.to_owned())
                        .collect();
                    missing.sort();
                    missing.dedup();
                    return Err(Error::NonExistentWorkflow {
                        workflow_ids: missing,
                    });
                }
                Err(e) => return Err(e.into()),
            }

            self.wake_suspended_receivers(&mut tx, &destination_ids, &topics)
                .await?;

            // Recorded last and in the same transaction: a step committed without its messages
            // would make a replay skip a send that never happened.
            in_work.store(false, Ordering::Relaxed);
            if let Some(caller) = caller {
                self.record_step_on(
                    &mut tx,
                    caller.workflow_id,
                    caller.step_id,
                    step_name,
                    Outcome::Output(None),
                    None,
                    Some(timing),
                    None,
                )
                .await?;
            }

            tx.commit().await?;
            Ok(Ok(()))
        })
        .await
        {
            Ok(answer) => return answer,
            Err(failed) => failed,
        };

        // **A failure of the send's own work is the send's answer**, recorded at the caller's step
        // so a replay gets it too: a destination that does not exist, or any other failure that is
        // neither transient nor a signal.
        let Some(caller) = caller else {
            return Err(failed);
        };
        Err(self
            .answer_failure(
                caller,
                step_name,
                failed,
                in_work.load(Ordering::Relaxed),
                timing.started_at,
            )
            .await)
    }
}

/// [`check_owner_on`](PostgresSystemDatabase::check_owner_on), against `workflow_table`: the quoted,
/// schema-qualified `workflow_status` table, whose row it locks with `lock`.
pub(crate) async fn check_owner_in_table(
    conn: &mut sqlx::PgConnection,
    workflow_table: &str,
    owner: WorkflowOwner<'_>,
    lock: &str,
) -> Result<DatabaseTime, Error> {
    // The clock in the outer select, over the locking one: in a flat locking `SELECT`
    // PostgreSQL evaluates the select list in the scan, below the lock, so the reading
    // would predate any wait for the lock and fall behind the database's clock by that wait.
    let current: Option<(Option<String>, String, i64)> = sqlx::query_as(AssertSqlSafe(format!(
        "SELECT owner_xid, status, {CLOCK_MS_SQL} FROM ( \
                 SELECT owner_xid, status FROM {workflow_table} \
                 WHERE workflow_uuid = $1 {lock} \
             ) locked"
    )))
    .bind(owner.workflow_id)
    .fetch_optional(&mut *conn)
    .await?;
    match current {
        Some((_, status, _)) if status == WorkflowState::Cancelled.as_str() => {
            Err(Error::WorkflowCancelled {
                workflow_id: owner.workflow_id.to_owned(),
            })
        }
        Some((Some(owner_xid), _, db_now)) if owner_xid == owner.owner_xid => {
            Ok(DatabaseTime::read(db_now))
        }
        _ => Err(Error::WorkflowConflict {
            workflow_id: owner.workflow_id.to_owned(),
        }),
    }
}

#[cfg(test)]
mod tests {
    use super::{
        AssertSqlSafe, BackoffSettings, NOW_MS_SQL, PgPool, PgSeverity, PollingConcurrency,
        PostgresSystemDatabase, RetryPlan, Settings, background_job_lock_name, classify_sqlstate,
        is_transport_failure, latest_version_sql, split_database, status_list_sql,
        step_listing_query, timed_out_sweep_sql, with_retry,
    };
    use crate::sysdb::lock_keys::advisory_lock_key;
    use crate::sysdb::types::{
        ChildStartFailed, EncodedValue, ErrorRecord, NewWorkflow, Outcome, StepCaller, StepCodec,
        StepTiming, Timestamp, WorkflowIdReusePolicy, WorkflowState, decode_step_value,
    };
    use crate::sysdb::{BackendError, BackendErrorKind, Error, SystemDatabase};
    use std::sync::atomic::{AtomicU32, AtomicUsize, Ordering};

    /// `workflow`, presenting `creator_xid` as its creator token.
    fn presenting<'a>(workflow: &NewWorkflow<'a>, creator_xid: &'a str) -> NewWorkflow<'a> {
        NewWorkflow {
            creator_xid: Some(creator_xid),
            ..workflow.clone()
        }
    }
    use std::time::Duration;
    use tokio::sync::Semaphore;

    /// A status list is literals spelled into the SQL, so a quote in a status is escaped rather
    /// than ending the literal.
    #[test]
    fn a_status_list_escapes_its_quotes() {
        assert_eq!(
            status_list_sql(&[WorkflowState::Pending, WorkflowState::Success]),
            "'PENDING', 'SUCCESS'"
        );
        assert_eq!(
            status_list_sql(&[WorkflowState::from("x') OR true --")]),
            "'x'') OR true --'"
        );
    }

    /// Only the codes that mean "lost to a peer, and rolled back" are conflicts: a serialization
    /// failure, a deadlock and a lock not available. The rest of class 40 is refused like any
    /// other error: `40002` failed a constraint at commit, and `40003` may have committed, so
    /// replaying either would be wrong. The rest of class 55 is no contention.
    #[test]
    fn only_lost_races_are_conflicts() {
        for code in ["40001", "40P01", "55P03"] {
            assert_eq!(
                classify_sqlstate(code, Some(PgSeverity::Error), None),
                BackendErrorKind::Conflict,
                "{code}"
            );
        }
        for code in ["40000", "40002", "40003", "55000", "55006"] {
            assert_eq!(
                classify_sqlstate(code, Some(PgSeverity::Error), None),
                BackendErrorKind::Permanent,
                "{code}"
            );
        }
    }

    /// A cancelled statement and a dropped database sit in connection classes, but asking again
    /// cannot help, so they are refused rather than retried, whatever the severity.
    #[test]
    fn the_connection_class_exceptions_are_permanent() {
        let cancellations = [
            Some("canceling statement due to statement timeout"),
            Some("canceling statement due to user request"),
            Some("query execution canceled due to statement timeout"),
            None,
        ];
        for severity in [Some(PgSeverity::Error), Some(PgSeverity::Fatal), None] {
            for message in cancellations {
                assert_eq!(
                    classify_sqlstate("57014", severity, message),
                    BackendErrorKind::Permanent,
                    "{severity:?} {message:?}"
                );
            }
            assert_eq!(
                classify_sqlstate("57P04", severity, None),
                BackendErrorKind::Permanent,
                "{severity:?}"
            );
        }
    }

    /// CockroachDB cuts off an in-flight statement with a bare `query execution canceled` when the
    /// node drains (or with `57P01`, depending on timing), and reconnecting reaches a live node.
    #[test]
    fn a_cockroach_session_cancel_is_a_connection_failure() {
        assert_eq!(
            classify_sqlstate(
                "57014",
                Some(PgSeverity::Error),
                Some("query execution canceled")
            ),
            BackendErrorKind::Connection
        );
    }

    /// A protocol violation the server raises as an error is a malformed request; one that ends
    /// the session is a pooler closing the connection, which reconnecting cures.
    #[test]
    fn a_protocol_violation_is_split_by_severity() {
        for severity in [Some(PgSeverity::Error), Some(PgSeverity::Log), None] {
            assert_eq!(
                classify_sqlstate("08P01", severity, None),
                BackendErrorKind::Permanent,
                "{severity:?}"
            );
        }
        for severity in [PgSeverity::Fatal, PgSeverity::Panic] {
            assert_eq!(
                classify_sqlstate("08P01", Some(severity), Some("query_wait_timeout")),
                BackendErrorKind::Connection,
                "{severity:?}"
            );
        }
    }

    /// The prefix classes are unchanged by the exact-code rules.
    #[test]
    fn connection_classes_match_by_prefix() {
        for code in ["08000", "08006", "08007", "53300", "57P01", "57P05"] {
            assert_eq!(
                classify_sqlstate(code, Some(PgSeverity::Error), None),
                BackendErrorKind::Connection,
                "{code}"
            );
        }
        assert_eq!(
            classify_sqlstate(
                "XXUUU",
                Some(PgSeverity::Error),
                Some("read tcp 10.0.0.1:26257->10.0.0.2:5432: i/o timeout")
            ),
            BackendErrorKind::Connection
        );
        assert_eq!(
            classify_sqlstate("XX000", Some(PgSeverity::Error), Some("internal error")),
            BackendErrorKind::Permanent
        );
        assert_eq!(
            classify_sqlstate("23505", Some(PgSeverity::Error), None),
            BackendErrorKind::Permanent
        );
    }

    /// A listing that doesn't load outputs never reads the payload columns, so large step
    /// outputs cost it nothing: they appear in the statement only as the names of nulls. With
    /// outputs on, both columns are read.
    #[test]
    fn a_step_listing_without_outputs_reads_no_payload_column() {
        let without = step_listing_query("steps", "wf", false, Some(10), Some(5))
            .sql()
            .as_str()
            .to_owned();
        let rest = without
            .replace("NULL::text AS output", "")
            .replace("NULL::text AS error", "");
        assert!(
            !rest.contains("output") && !rest.contains("error"),
            "{without}"
        );
        assert!(without.contains(" LIMIT $2 OFFSET $3"), "{without}");

        let with = step_listing_query("steps", "wf", true, None, None)
            .sql()
            .as_str()
            .to_owned();
        assert!(with.contains(", output, error FROM steps"), "{with}");
    }

    /// The message CockroachDB attaches to `XXUUU` when a client's connection dies mid-read,
    /// which is what makes that code a connection failure rather than an internal one.
    #[test]
    fn a_dead_socket_reads_as_a_transport_failure() {
        assert!(is_transport_failure(
            "read tcp 172.17.0.3:26257->172.17.0.1:37026: i/o timeout"
        ));
        assert!(is_transport_failure(
            "write tcp 172.17.0.3:26257->172.17.0.1:37026: broken pipe"
        ));
        assert!(is_transport_failure(
            "read tcp 10.0.0.2:26257->10.0.0.9:5432: connection reset by peer"
        ));
        assert!(is_transport_failure("use of closed network connection"));
    }

    /// Case is the server's business, not ours: the same failure is written either way depending
    /// on which layer formatted it.
    #[test]
    fn transport_text_matches_whatever_its_case() {
        assert!(is_transport_failure("read tcp: I/O timeout"));
    }

    /// The guard on the needles being narrow. `XXUUU` is a catch-all, so everything else carrying
    /// it is a genuine internal error, and calling one a connection failure would have
    /// `with_retry` retry it forever.
    #[test]
    fn a_real_internal_error_is_not_a_transport_failure() {
        assert!(!is_transport_failure(
            "internal error: expected LHS of assignment to be a variable"
        ));
        assert!(!is_transport_failure("index corrupted: duplicate key"));
        assert!(!is_transport_failure(""));
    }

    #[test]
    fn the_default_polling_cap_is_half_the_pool() {
        assert_eq!(PollingConcurrency::Default.permits(10), 5);
        assert_eq!(PollingConcurrency::Default.permits(21), 10);
    }

    /// Half of one is zero, which as a cap would block every poll forever rather than allow a
    /// small number of them.
    #[test]
    fn a_pool_too_small_to_halve_still_admits_one_poll() {
        assert_eq!(PollingConcurrency::Default.permits(1), 1);
        assert_eq!(PollingConcurrency::Default.permits(0), 1);
    }

    #[test]
    fn a_configured_polling_cap_is_taken_as_given() {
        let at_most = |n| PollingConcurrency::AtMost(std::num::NonZeroU32::new(n).unwrap());
        assert_eq!(at_most(3).permits(10), 3);
        // Above the pool size is the caller's business: this caps polling, the pool caps
        // connections.
        assert_eq!(at_most(100).permits(10), 100);
    }

    /// No cap is a permit count nothing will exhaust, not an absent semaphore.
    #[test]
    fn an_unlimited_polling_cap_never_runs_out() {
        assert_eq!(
            PollingConcurrency::Unlimited.permits(10),
            Semaphore::MAX_PERMITS
        );
    }

    #[test]
    fn splits_a_url_into_its_maintenance_form_and_database() {
        assert_eq!(
            split_database("postgresql://u:p@host:5432/dbos_sys"),
            Some((
                "postgresql://u:p@host:5432/postgres".to_owned(),
                "dbos_sys".to_owned()
            )),
        );
    }

    /// Query parameters survive, since they often carry the TLS mode needed to connect at all.
    #[test]
    fn query_parameters_are_kept_on_the_maintenance_url() {
        assert_eq!(
            split_database("postgresql://h/db?sslmode=require"),
            Some((
                "postgresql://h/postgres?sslmode=require".to_owned(),
                "db".to_owned()
            )),
        );
    }

    /// Nothing named means nothing to create.
    #[test]
    fn a_url_without_a_database_has_nothing_to_split() {
        assert_eq!(split_database("postgresql://host:5432/"), None);
        assert_eq!(split_database("postgresql://host:5432"), None);
    }

    const STEP: &str = "test.transactionalStep";

    /// The tag [`UnitCodec`] writes, and the only one it reads.
    const UNIT_TAG: &str = "unit_json";

    /// Plain JSON under [`UNIT_TAG`]: a codec whose tag no built-in encoding shares, so a row
    /// carrying it was tagged by the caller's codec rather than by this layer.
    #[derive(Debug)]
    struct UnitCodec;

    impl StepCodec for UnitCodec {
        fn encode(&self, value: serde_json::Value) -> Result<EncodedValue, Error> {
            Ok(EncodedValue {
                value: value.to_string(),
                serialization: Some(UNIT_TAG.to_owned()),
            })
        }

        fn decode(
            &self,
            value: &str,
            serialization: Option<&str>,
        ) -> Result<serde_json::Value, Error> {
            match serialization {
                Some(UNIT_TAG) => {
                    serde_json::from_str(value).map_err(|e| Error::Malformed(e.to_string()))
                }
                other => Err(Error::UnknownSerialization {
                    name: other.unwrap_or_default().to_owned(),
                }),
            }
        }
    }

    /// Step 0 of `wf-caller`, recorded through [`UnitCodec`].
    fn unit_caller() -> Option<StepCaller<'static>> {
        Some(StepCaller {
            workflow_id: "wf-caller",
            step_id: 0,
            codec: &UnitCodec,
            owner_xid: crate::context::TEST_OWNER,
        })
    }

    /// A migrated database holding one `PENDING` workflow, `wf-caller`, owned by
    /// [`TEST_OWNER`](crate::context::TEST_OWNER), for the runner to record steps against.
    async fn caller() -> (PostgresSystemDatabase, dbos_test_support::TestDatabase) {
        let db = dbos_test_support::test_database().await;
        let sys = PostgresSystemDatabase::from_pool(db.pool().await, &Settings::default());
        sys.init_workflow(
            &NewWorkflow {
                name: Some("checkout"),
                ..NewWorkflow::new("wf-caller")
            },
            None,
            WorkflowIdReusePolicy::ReturnExisting,
        )
        .await
        .expect("init_workflow failed");
        crate::context::own_for_test(&db, "wf-caller").await;
        (sys, db)
    }

    /// The SQLSTATE of a permanent backend failure, and `None` for anything else.
    fn sqlstate_of(error: &Error) -> Option<&str> {
        match error {
            Error::Backend(BackendError {
                sqlstate,
                kind: BackendErrorKind::Permanent,
                ..
            }) => sqlstate.as_deref(),
            _ => None,
        }
    }

    /// Renames `wf-caller` on the work's transaction, so a test can tell whether the work's
    /// writes were kept.
    async fn touch(
        sys: &PostgresSystemDatabase,
        tx: &mut sqlx::Transaction<'static, sqlx::Postgres>,
    ) -> Result<(), Error> {
        let workflow_table = sys.tables.workflow_status.as_str();
        sqlx::query(AssertSqlSafe(format!(
            "UPDATE {workflow_table} SET name = 'touched' WHERE workflow_uuid = 'wf-caller'"
        )))
        .execute(&mut **tx)
        .await?;
        Ok(())
    }

    async fn name_of_caller(sys: &PostgresSystemDatabase) -> Option<String> {
        sys.get_workflow("wf-caller")
            .await
            .unwrap()
            .expect("wf-caller exists")
            .name
    }

    /// A statement the server rejects as malformed fails at once rather than being retried.
    ///
    /// Binding one parameter to a statement that takes two is a protocol violation the server
    /// reports as `08P01`, a code in the connection class. Classified as a connection error,
    /// [`with_retry`] would ask again forever; the timeout is what catches that.
    #[tokio::test]
    async fn a_malformed_statement_is_refused_not_retried() {
        let db = dbos_test_support::test_database().await;
        let pool = &db.pool().await;
        let plan = RetryPlan::new(BackoffSettings::default());

        let outcome = crate::rt::timeout(
            std::time::Duration::from_secs(10),
            with_retry(&plan, "malformed", move || async move {
                let sum: i32 = sqlx::query_scalar("SELECT $1::INT4 + $2::INT4")
                    .bind(1_i32)
                    .fetch_one(pool)
                    .await?;
                Ok(sum)
            }),
        )
        .await
        .expect("a malformed statement returns instead of being retried");

        match outcome {
            Err(Error::Backend(backend)) => {
                assert_eq!(backend.kind, BackendErrorKind::Permanent, "{backend:?}");
                if db.backend() == dbos_test_support::Backend::Postgres {
                    assert_eq!(backend.sqlstate.as_deref(), Some("08P01"), "{backend:?}");
                }
            }
            other => panic!("expected a backend error, got {other:?}"),
        }
    }

    /// A statement cut off by `statement_timeout` fails at once rather than being retried.
    ///
    /// The cancellation is `57014`, in the operator-intervention class. Retried, the same timeout
    /// would cut off the same statement on every attempt and the call would never return; the
    /// timeout around it is what catches that.
    #[tokio::test]
    async fn a_statement_timeout_is_refused_not_retried() {
        let db = dbos_test_support::test_database().await;
        let pool = &db.pool().await;
        let plan = RetryPlan::new(BackoffSettings::default());

        let outcome = crate::rt::timeout(
            std::time::Duration::from_secs(10),
            with_retry(&plan, "statement_timeout", move || async move {
                let mut tx = pool.begin().await?;
                sqlx::query("SET LOCAL statement_timeout = '50ms'")
                    .execute(&mut *tx)
                    .await?;
                sqlx::query("SELECT pg_sleep(5)").execute(&mut *tx).await?;
                tx.commit().await?;
                Ok(())
            }),
        )
        .await
        .expect("a cancelled statement returns instead of being retried");

        match outcome {
            Err(Error::Backend(backend)) => {
                assert_eq!(backend.kind, BackendErrorKind::Permanent, "{backend:?}");
                assert_eq!(backend.sqlstate.as_deref(), Some("57014"), "{backend:?}");
            }
            other => panic!("expected a backend error, got {other:?}"),
        }
    }

    /// A permanent backend failure inside the work is recorded as the step's outcome, with none of
    /// the work's writes, and a replay raises it again without running the work.
    ///
    /// The failure is a real one from the server, a division by zero (`22012`), which nothing
    /// retries.
    #[tokio::test]
    async fn a_permanent_failure_in_the_work_is_recorded_and_replayed() {
        let (sys, _db) = caller().await;
        let sys = &sys;
        let ran = &AtomicU32::new(0);
        let run = || {
            sys.run_transactional_step(unit_caller(), STEP, Timestamp::now(), |mut tx| async move {
                ran.fetch_add(1, Ordering::SeqCst);
                touch(sys, &mut tx).await?;
                let quotient: i64 = sqlx::query_scalar("SELECT 1::BIGINT / 0::BIGINT")
                    .fetch_one(&mut *tx)
                    .await?;
                Ok((tx, quotient))
            })
        };

        let failed = run().await.unwrap_err();
        assert_eq!(sqlstate_of(&failed), Some("22012"), "{failed:?}");
        assert!(
            sys.check_step("wf-caller", 0, STEP)
                .await
                .unwrap()
                .is_some_and(|step| step.error.is_some()),
            "a permanent failure is recorded"
        );
        assert_eq!(name_of_caller(sys).await.as_deref(), Some("checkout"));

        assert_eq!(
            run().await.unwrap_err(),
            failed,
            "the replay raises the recorded failure"
        );
        assert_eq!(ran.load(Ordering::SeqCst), 1, "the replay runs no work");
    }

    /// A statement timeout (`57014`) is recorded like any other permanent failure: the workflow
    /// has seen it, and a replay that ran the work again could answer differently.
    #[tokio::test]
    async fn a_statement_timeout_in_the_work_is_recorded() {
        let (sys, _db) = caller().await;
        let sys = &sys;

        let failed = sys
            .run_transactional_step(unit_caller(), STEP, Timestamp::now(), |mut tx| async move {
                touch(sys, &mut tx).await?;
                sqlx::query("SET LOCAL statement_timeout = '50ms'")
                    .execute(&mut *tx)
                    .await?;
                sqlx::query("SELECT pg_sleep(1)").execute(&mut *tx).await?;
                Ok((tx, 0_i64))
            })
            .await
            .unwrap_err();

        assert_eq!(sqlstate_of(&failed), Some("57014"), "{failed:?}");
        assert!(
            sys.check_step("wf-caller", 0, STEP)
                .await
                .unwrap()
                .is_some_and(|step| step.error.is_some()),
            "a statement timeout is recorded"
        );
        assert_eq!(name_of_caller(sys).await.as_deref(), Some("checkout"));
    }

    /// Without a calling workflow, either runner returns the work's failure as it is.
    #[tokio::test]
    async fn a_failure_without_a_caller_is_returned_as_it_is() {
        let (sys, _db) = caller().await;
        let sys = &sys;

        let transactional = sys
            .run_transactional_step(None, STEP, Timestamp::now(), |mut tx| async move {
                let quotient: i64 = sqlx::query_scalar("SELECT 1::BIGINT / 0::BIGINT")
                    .fetch_one(&mut *tx)
                    .await?;
                Ok((tx, quotient))
            })
            .await
            .unwrap_err();
        assert_eq!(
            sqlstate_of(&transactional),
            Some("22012"),
            "{transactional:?}"
        );

        let single = sys
            .run_single_statement_step(None, STEP, Timestamp::now(), |mut conn| async move {
                let quotient: i64 = sqlx::query_scalar("SELECT 1::BIGINT / 0::BIGINT")
                    .fetch_one(&mut *conn)
                    .await?;
                Ok((conn, quotient))
            })
            .await
            .unwrap_err();
        assert_eq!(sqlstate_of(&single), Some("22012"), "{single:?}");
    }

    /// A single statement's permanent failure is recorded and replayed as a transactional step's
    /// is.
    #[tokio::test]
    async fn a_failed_single_statement_is_recorded_and_replayed() {
        let (sys, _db) = caller().await;
        let sys = &sys;
        let ran = &AtomicU32::new(0);
        let run = || {
            sys.run_single_statement_step(
                unit_caller(),
                STEP,
                Timestamp::now(),
                |mut conn| async move {
                    ran.fetch_add(1, Ordering::SeqCst);
                    let quotient: i64 = sqlx::query_scalar("SELECT 1::BIGINT / 0::BIGINT")
                        .fetch_one(&mut *conn)
                        .await?;
                    Ok((conn, quotient))
                },
            )
        };

        let failed = run().await.unwrap_err();
        assert_eq!(sqlstate_of(&failed), Some("22012"), "{failed:?}");
        assert!(
            sys.check_step("wf-caller", 0, STEP)
                .await
                .unwrap()
                .is_some_and(|step| step.error.is_some()),
            "a permanent failure is recorded"
        );
        assert_eq!(
            run().await.unwrap_err(),
            failed,
            "the replay raises the recorded failure"
        );
        assert_eq!(ran.load(Ordering::SeqCst), 1, "the replay runs no work");
    }

    /// A codec that cannot write anything, so every record a step makes through it fails.
    #[derive(Debug)]
    struct BrokenCodec;

    impl StepCodec for BrokenCodec {
        fn encode(&self, _value: serde_json::Value) -> Result<EncodedValue, Error> {
            Err(Error::Malformed("this codec writes nothing".to_owned()))
        }

        fn decode(
            &self,
            value: &str,
            serialization: Option<&str>,
        ) -> Result<serde_json::Value, Error> {
            UnitCodec.decode(value, serialization)
        }
    }

    /// **A record that fails returns its own failure**, whether the work succeeded or failed: the
    /// step stays unrecorded, the work's writes roll back, and the caller sees why the record
    /// failed, marked as unrecorded. Here the codec refuses the output or the error, and the
    /// stand-in recorded in its place too.
    #[tokio::test]
    async fn a_record_that_fails_returns_its_failure_and_records_nothing() {
        let (sys, _db) = caller().await;
        let sys = &sys;
        let broken = Some(StepCaller {
            codec: &BrokenCodec,
            ..unit_caller().unwrap()
        });

        let succeeded = sys
            .run_transactional_step(broken, STEP, Timestamp::now(), |mut tx| async move {
                touch(sys, &mut tx).await?;
                Ok((tx, 1_i64))
            })
            .await
            .unwrap_err();
        let failed = sys
            .run_single_statement_step(broken, STEP, Timestamp::now(), |mut conn| async move {
                let quotient: i64 = sqlx::query_scalar("SELECT 1::BIGINT / 0::BIGINT")
                    .fetch_one(&mut *conn)
                    .await?;
                Ok((conn, quotient))
            })
            .await
            .unwrap_err();

        for outcome in [succeeded, failed] {
            assert!(
                matches!(
                    &outcome,
                    Error::Unrecorded(inner) if matches!(**inner, Error::Malformed(_))
                ),
                "{outcome:?}"
            );
        }
        assert_eq!(
            sys.check_step("wf-caller", 0, STEP).await.unwrap(),
            None,
            "nothing is recorded"
        );
        assert_eq!(name_of_caller(sys).await.as_deref(), Some("checkout"));
    }

    /// **An error that can't be encoded, nor its stand-in, is not recorded** when a caller records
    /// it as a step's outcome itself, as a refused child start is: nothing is written, and the
    /// caller sees the encoding failure, marked as unrecorded.
    #[tokio::test]
    async fn an_error_its_codec_cannot_encode_is_not_recorded() {
        let (sys, _db) = caller().await;
        let broken = StepCaller {
            codec: &BrokenCodec,
            ..unit_caller().unwrap()
        };
        let refused = Error::InvalidInput {
            field: "queue".into(),
            detail: "is not registered".to_owned(),
        };
        let started_at = Timestamp::now();

        let outcome = sys
            .record_step_error(
                broken,
                STEP,
                &refused,
                ErrorRecord::Plain,
                StepTiming {
                    started_at,
                    completed_at: started_at,
                },
            )
            .await
            .unwrap_err();

        assert!(
            matches!(
                &outcome,
                Error::Unrecorded(inner) if matches!(**inner, Error::Malformed(_))
            ),
            "{outcome:?}"
        );
        assert_eq!(
            sys.check_step("wf-caller", 0, STEP).await.unwrap(),
            None,
            "nothing is recorded"
        );
    }

    /// A codec that refuses a number and an [`Error::InvalidInput`], and writes everything else as
    /// [`UnitCodec`] does: so a step's output or error is refused while the stand-in recorded in
    /// its place is not.
    #[derive(Debug)]
    struct PickyCodec;

    impl StepCodec for PickyCodec {
        fn encode(&self, value: serde_json::Value) -> Result<EncodedValue, Error> {
            if value.is_number() || value.to_string().contains("\"InvalidInput\":") {
                return Err(Error::Malformed(
                    "this codec refuses numbers and invalid inputs".to_owned(),
                ));
            }
            UnitCodec.encode(value)
        }

        fn decode(
            &self,
            value: &str,
            serialization: Option<&str>,
        ) -> Result<serde_json::Value, Error> {
            UnitCodec.decode(value, serialization)
        }
    }

    /// Step `step_id` of `wf-caller`, recorded through [`PickyCodec`].
    fn picky_caller(step_id: i32) -> StepCaller<'static> {
        StepCaller {
            workflow_id: "wf-caller",
            step_id,
            codec: &PickyCodec,
            owner_xid: crate::context::TEST_OWNER,
        }
    }

    /// The error recorded at step `step_id` of `wf-caller`, decoded.
    async fn recorded_error(sys: &PostgresSystemDatabase, step_id: i32) -> Error {
        let step = sys
            .check_step("wf-caller", step_id, STEP)
            .await
            .unwrap()
            .unwrap_or_else(|| panic!("step {step_id} is not recorded"));
        let recorded = step.error.as_deref().expect("an error is recorded");
        decode_step_value(&step, recorded, picky_caller(step_id), STEP, "an error").unwrap()
    }

    /// **An output the codec refuses is the step's failure, and is recorded as one**, in either
    /// runner: the work's writes roll back, the refusal is the step's error, and a replay returns
    /// it without running the work again, which could find an output the codec accepts.
    #[tokio::test]
    async fn an_output_its_codec_refuses_is_recorded_as_the_steps_error() {
        let (sys, _db) = caller().await;
        let sys = &sys;
        let ran = AtomicUsize::new(0);
        let ran = &ran;

        for replay in [false, true] {
            let transactional = sys
                .run_transactional_step(
                    Some(picky_caller(0)),
                    STEP,
                    Timestamp::now(),
                    |mut tx| async move {
                        ran.fetch_add(1, Ordering::SeqCst);
                        touch(sys, &mut tx).await?;
                        Ok((tx, 1_i64))
                    },
                )
                .await
                .unwrap_err();
            let single = sys
                .run_single_statement_step(
                    Some(picky_caller(1)),
                    STEP,
                    Timestamp::now(),
                    |mut conn| async move {
                        ran.fetch_add(1, Ordering::SeqCst);
                        let one: i64 = sqlx::query_scalar("SELECT 1::BIGINT")
                            .fetch_one(&mut *conn)
                            .await?;
                        Ok((conn, one))
                    },
                )
                .await
                .unwrap_err();

            let refused = Error::Malformed("this codec refuses numbers and invalid inputs".into());
            assert_eq!(transactional, refused, "replay: {replay}");
            assert_eq!(single, refused, "replay: {replay}");
            assert_eq!(recorded_error(sys, 0).await, refused);
            assert_eq!(recorded_error(sys, 1).await, refused);
            assert_eq!(ran.load(Ordering::SeqCst), 2, "the replay runs no work");
        }
        assert_eq!(
            name_of_caller(sys).await.as_deref(),
            Some("checkout"),
            "the refused step's writes rolled back"
        );
    }

    /// **An error the codec refuses is recorded as a stand-in that it accepts**, and the call
    /// answers with the stand-in, which is what a replay reads back: a step runner's failed work,
    /// an error a caller records itself (here as a failed child start), and a sleep's refusal.
    #[tokio::test]
    async fn an_error_its_codec_refuses_is_recorded_as_a_stand_in() {
        let (sys, _db) = caller().await;
        let sys = &sys;
        let invalid = || Error::InvalidInput {
            field: "queue".into(),
            detail: "is not registered".to_owned(),
        };
        let is_stand_in = |error: &Error| {
            matches!(error, Error::Malformed(message)
                if message.contains("this codec refuses")
                    && message.contains("the error was:")
                    && message.contains("is not registered"))
        };

        for replay in [false, true] {
            let failed = sys
                .run_transactional_step(
                    Some(picky_caller(0)),
                    STEP,
                    Timestamp::now(),
                    |_tx| async move { Err::<(_, ()), _>(invalid()) },
                )
                .await
                .unwrap_err();
            assert!(is_stand_in(&failed), "replay {replay}: {failed:?}");
            assert_eq!(recorded_error(sys, 0).await, failed);
        }

        let started_at = Timestamp::now();
        let stand_in = sys
            .record_step_error(
                picky_caller(1),
                STEP,
                &invalid(),
                ErrorRecord::ChildStart,
                StepTiming {
                    started_at,
                    completed_at: started_at,
                },
            )
            .await
            .unwrap()
            .expect("the codec refused the error, so a stand-in was recorded");
        assert!(is_stand_in(&stand_in), "{stand_in:?}");
        let step = sys.check_step("wf-caller", 1, STEP).await.unwrap().unwrap();
        let recorded: serde_json::Value =
            serde_json::from_str(step.error.as_deref().unwrap()).expect("recorded as plain JSON");
        let recorded =
            ChildStartFailed::recorded_error(&recorded).expect("recorded as a failed child start");
        assert_eq!(
            serde_json::from_value::<Error>(recorded.clone()).unwrap(),
            stand_in
        );

        let mut slept = Vec::new();
        for _ in 0..2 {
            slept.push(
                sys.record_sleep(picky_caller(2), Duration::MAX)
                    .await
                    .unwrap_err(),
            );
        }
        assert!(is_stand_in_of_duration(&slept[0]), "{:?}", slept[0]);
        assert_eq!(slept[0], slept[1], "the replay reads the stand-in back");
    }

    /// A stand-in for a sleep's refusal: the duration, refused, which [`PickyCodec`] refuses in
    /// turn.
    fn is_stand_in_of_duration(error: &Error) -> bool {
        matches!(error, Error::Malformed(message)
            if message.contains("this codec refuses")
                && message.contains("the error was:")
                && message.contains("duration"))
    }

    /// **A check or a commit that fails returns its own failure**, in either runner, marked as
    /// unrecorded: a permanent failure at the check runs no work, and one at the commit is
    /// returned without being taken for the step's answer.
    #[tokio::test]
    async fn a_check_or_a_commit_that_fails_returns_its_failure() {
        use crate::test_hooks::{fail_once, points};

        let db = dbos_test_support::test_database().await;
        let sys = PostgresSystemDatabase::from_pool(db.pool().await, &Settings::default());
        let sys = &sys;
        let injected = || {
            Error::Backend(BackendError {
                message: "injected by a test hook".to_owned(),
                sqlstate: None,
                kind: BackendErrorKind::Permanent,
            })
        };
        for (point, single) in [
            (points::STEP_CHECK, false),
            (points::STEP_CHECK, true),
            (points::STEP_RUNNER_COMMIT, false),
            (points::STEP_RUNNER_COMMIT, true),
        ] {
            let id = format!("{point}-{single}-{}", uuid::Uuid::new_v4());
            sys.init_workflow(
                &NewWorkflow::new(&id),
                None,
                WorkflowIdReusePolicy::ReturnExisting,
            )
            .await
            .expect("init_workflow failed");
            crate::context::own_for_test(&db, &id).await;
            let caller = Some(StepCaller {
                workflow_id: &id,
                step_id: 0,
                codec: &UnitCodec,
                owner_xid: crate::context::TEST_OWNER,
            });
            let ran = &AtomicU32::new(0);

            let failing = fail_once(point, &id, injected());
            let outcome = if single {
                sys.run_single_statement_step(caller, STEP, Timestamp::now(), |conn| async move {
                    ran.fetch_add(1, Ordering::SeqCst);
                    Ok((conn, 1_i64))
                })
                .await
            } else {
                sys.run_transactional_step(caller, STEP, Timestamp::now(), |tx| async move {
                    ran.fetch_add(1, Ordering::SeqCst);
                    Ok((tx, 1_i64))
                })
                .await
            };

            assert_eq!(failing.fired(), 1, "{point}");
            assert_eq!(
                outcome,
                Err(Error::Unrecorded(Box::new(injected()))),
                "{point}, single statement: {single}"
            );

            assert_eq!(
                ran.load(Ordering::SeqCst),
                u32::from(point == points::STEP_RUNNER_COMMIT),
                "{point}: the work runs only once the check has passed"
            );
        }
    }

    /// A conflict inside the work is retried, and the retry that succeeds is the one checkpoint.
    ///
    /// The first attempt writes and then loses a conflict. The second writes and succeeds. What
    /// is left is the second attempt's output, with no error, and a later call replays it without
    /// running the work again.
    #[tokio::test]
    async fn a_conflict_in_the_work_reruns_to_one_checkpoint() {
        let (sys, _db) = caller().await;
        let sys = &sys;
        let attempts = &AtomicU32::new(0);
        let started_at = Timestamp::now();

        let run = || {
            with_retry(&sys.retry_plan, STEP, move || async move {
                sys.run_transactional_step(unit_caller(), STEP, started_at, |mut tx| async move {
                    let attempt = attempts.fetch_add(1, Ordering::SeqCst);
                    touch(sys, &mut tx).await?;
                    if attempt == 0 {
                        return Err(Error::Backend(BackendError {
                            message: "could not serialize access".to_owned(),
                            sqlstate: Some("40001".to_owned()),
                            kind: BackendErrorKind::Conflict,
                        }));
                    }
                    Ok((tx, attempt))
                })
                .await
            })
        };

        assert_eq!(run().await.unwrap(), 1);
        assert_eq!(attempts.load(Ordering::SeqCst), 2);
        let step = sys
            .check_step("wf-caller", 0, STEP)
            .await
            .unwrap()
            .expect("the success is recorded");
        assert_eq!(step.output.as_deref(), Some("1"), "{step:?}");
        assert_eq!(
            step.serialization.as_deref(),
            Some(UNIT_TAG),
            "tagged by the caller's codec: {step:?}"
        );
        assert!(step.error.is_none(), "{step:?}");
        assert_eq!(name_of_caller(sys).await.as_deref(), Some("touched"));

        assert_eq!(
            run().await.unwrap(),
            1,
            "the replay returns the recorded output"
        );
        assert_eq!(
            attempts.load(Ordering::SeqCst),
            2,
            "the replay runs no work"
        );
    }

    /// A recorded refusal is encoded by the caller's codec, and a replay raises it again.
    #[tokio::test]
    async fn a_recorded_refusal_goes_through_the_callers_codec() {
        let (sys, _db) = caller().await;
        let sys = &sys;
        let refusal = || Error::InvalidInput {
            field: "workflow_ids".into(),
            detail: "refused".to_owned(),
        };
        let run = || {
            sys.run_transactional_step(unit_caller(), STEP, Timestamp::now(), |_tx| async move {
                Err::<(sqlx::Transaction<'static, sqlx::Postgres>, i64), _>(refusal())
            })
        };

        assert_eq!(run().await.unwrap_err(), refusal());
        let step = sys
            .check_step("wf-caller", 0, STEP)
            .await
            .unwrap()
            .expect("the refusal is recorded");
        assert_eq!(step.serialization.as_deref(), Some(UNIT_TAG), "{step:?}");
        assert_eq!(
            run().await.unwrap_err(),
            refusal(),
            "the replay raises the recorded refusal"
        );
    }

    /// A checkpoint under a tag the caller's codec cannot read is refused on replay, not guessed
    /// at, and the work does not run again.
    #[tokio::test]
    async fn a_checkpoint_under_an_unreadable_tag_is_refused() {
        let (sys, _db) = caller().await;
        let sys = &sys;
        sys.record_step(
            "wf-caller",
            0,
            STEP,
            Outcome::Output(Some("1")),
            Some("pickle"),
            None,
            crate::context::TEST_OWNER,
        )
        .await
        .unwrap();

        let ran = &AtomicU32::new(0);
        let outcome = sys
            .run_transactional_step(unit_caller(), STEP, Timestamp::now(), |tx| async move {
                ran.fetch_add(1, Ordering::SeqCst);
                Ok((tx, 2_i64))
            })
            .await;

        assert_eq!(
            outcome,
            Err(Error::UnknownSerialization {
                name: "pickle".to_owned()
            })
        );
        assert_eq!(ran.load(Ordering::SeqCst), 0, "the replay runs no work");
    }

    /// **A recorded sleep or deadline this build cannot read back is the call's answer**: a sleep,
    /// and the deadline a `get_event` or a `recv` waits under, all return the `Malformed`.
    #[tokio::test]
    async fn an_unreadable_recorded_sleep_is_the_answer_not_a_failure_to_record() {
        let (sys, _db) = caller().await;
        sys.record_step(
            "wf-caller",
            0,
            crate::sysdb::step_names::SLEEP,
            Outcome::Output(Some("not epoch milliseconds")),
            Some(crate::serialization::PORTABLE_JSON),
            None,
            crate::context::TEST_OWNER,
        )
        .await
        .unwrap();
        let malformed = |error: &Error| matches!(error, Error::Malformed(_));

        let slept = sys
            .record_sleep(unit_caller().unwrap(), std::time::Duration::from_secs(1))
            .await
            .unwrap_err();
        assert!(malformed(&slept), "{slept:?}");

        let read = sys
            .get_event(
                "wf-caller",
                "key",
                std::time::Duration::from_secs(1),
                Some(crate::sysdb::GetEventCaller {
                    workflow_id: "wf-caller",
                    step_id: 1,
                    timeout_step_id: 0,
                    codec: &UnitCodec,
                    owner_xid: crate::context::TEST_OWNER,
                }),
            )
            .await
            .unwrap_err();
        assert!(malformed(&read), "{read:?}");

        let received = sys
            .recv(
                StepCaller {
                    step_id: 2,
                    ..unit_caller().unwrap()
                },
                0,
                None,
                std::time::Duration::from_secs(1),
            )
            .await
            .unwrap_err();
        assert!(malformed(&received), "{received:?}");
    }

    /// **The timeout sweep reaches its rows through the deadline index**, and scans nothing.
    ///
    /// Finished workflows keep their past deadlines, so the planner expects many rows to match the
    /// deadline alone; the index's status predicate is what keeps the sweep off them. A batch
    /// smaller than that tempts the planner into a scan that stops early, and deadlines that don't
    /// follow the heap's order make index fetches look costly, so both are set up here.
    ///
    /// The plan with the values bound, as the sweep's executions are planned, must use the index
    /// and scan nothing. The generic plan must still reach the expired rows through the index:
    /// with no values, only the literal statuses let the planner prove the index's predicate. It
    /// isn't held to no scan: with the batch limit unknown, the planner may join the chosen ids
    /// back to this small table by scanning it, a plan that costs more than the custom one on any
    /// table large enough to matter.
    #[tokio::test]
    async fn the_timeout_sweep_plans_through_the_deadline_index() {
        let db = dbos_test_support::test_database().await;
        if db.backend() == dbos_test_support::Backend::Cockroach {
            return; // CockroachDB's plans have another shape and no generic-plan setting.
        }
        let pool = db.pool().await;
        let sys = PostgresSystemDatabase::from_pool(pool.clone(), &Settings::default());
        let table = sys.tables.workflow_status.as_str();
        // One row in twenty is active with a deadline an hour ahead; the rest finished with
        // deadlines a minute and more behind. Inserted in an order the deadlines don't follow.
        sqlx::query(AssertSqlSafe(format!(
            "INSERT INTO {table} (workflow_uuid, name, status, workflow_deadline_epoch_ms) \
             SELECT 'wf-plan-' || g, 'plan_probe', \
                    CASE WHEN g % 20 = 0 THEN 'PENDING' ELSE 'SUCCESS' END, \
                    CASE WHEN g % 20 = 0 THEN {NOW_MS_SQL} + 3600000 + g \
                         ELSE {NOW_MS_SQL} - 60000 - g END \
             FROM generate_series(1, 5000) g ORDER BY md5(g::text)"
        )))
        .execute(&pool)
        .await
        .expect("insert failed");
        sqlx::query(AssertSqlSafe(format!("ANALYZE {table}")))
            .execute(&pool)
            .await
            .unwrap();

        // Bound values are folded into the plan, so these are custom plans: one for every
        // application, and one with the name a launched executor always binds, which leaves the
        // application filter on the scan.
        let mut custom = Vec::new();
        for application_name in [None, Some("plan-app")] {
            let plan: Vec<String> = sqlx::query_scalar(AssertSqlSafe(format!(
                "EXPLAIN {}",
                timed_out_sweep_sql(table)
            )))
            .bind(application_name)
            .bind(10_i64)
            .fetch_all(&pool)
            .await
            .expect("EXPLAIN failed");
            custom.push((format!("custom, application {application_name:?}"), plan));
        }
        // The generic plan, which keeps `$1` and `$2` as placeholders: a prepared statement
        // forced to it, on one connection since both the setting and the statement belong to the
        // session. Not `EXPLAIN (GENERIC_PLAN)`, which PostgreSQL 15 lacks.
        let mut conn = pool.acquire().await.unwrap();
        let generic: Vec<String> = sqlx::raw_sql(AssertSqlSafe(format!(
            "SET plan_cache_mode = force_generic_plan; \
             PREPARE timeout_sweep_probe (text, bigint) AS {}; \
             EXPLAIN EXECUTE timeout_sweep_probe (NULL, 10); \
             DEALLOCATE timeout_sweep_probe; \
             RESET plan_cache_mode",
            timed_out_sweep_sql(table)
        )))
        .fetch_all(&mut *conn)
        .await
        .expect("explaining the generic plan failed")
        .iter()
        .map(|row| sqlx::Row::get::<String, _>(row, 0))
        .collect();
        let generic = ("generic".to_owned(), generic);
        for (kind, plan) in custom.iter().chain([&generic]) {
            let plan = plan.join("\n");
            // Followed by a space in every plan shape, so a prefix of the name does not pass.
            assert!(
                plan.contains("idx_workflow_status_deadline_v2 "),
                "{kind}: {plan}"
            );
            assert!(
                plan.lines().any(|line| line.contains("Index Cond")
                    && line.contains("workflow_deadline_epoch_ms")),
                "{kind}: the deadline is an index condition: {plan}"
            );
        }
        for (kind, plan) in &custom {
            let plan = plan.join("\n");
            assert!(!plan.contains("Seq Scan"), "{kind}: {plan}");
        }
    }

    /// A handle on `pool` acting for `application_name`.
    fn versions_handle(
        pool: &sqlx::PgPool,
        application_name: Option<&str>,
    ) -> PostgresSystemDatabase {
        PostgresSystemDatabase::from_pool(
            pool.clone(),
            &Settings {
                application_name,
                ..Settings::default()
            },
        )
    }

    /// Registers `3 * per_owner` versions through `sys`'s table, `version-1` upward, each
    /// timestamped and created at its number: the oldest third owned by `ours`, the middle third
    /// unclaimed, and the newest third `peer`'s. So `ours` sees `version-{2 * per_owner}` as its
    /// latest, and every version newer than that belongs to someone else.
    async fn register_versions(sys: &PostgresSystemDatabase, pool: &sqlx::PgPool, per_owner: i64) {
        let table = &sys.tables.application_versions;
        sqlx::query(AssertSqlSafe(format!(
            "INSERT INTO {table} \
               (version_id, version_name, version_timestamp, created_at, application_name) \
             SELECT g::text, 'version-' || g::text, g, g, \
                    CASE WHEN g <= $1 THEN 'ours' WHEN g <= 2 * $1 THEN NULL ELSE 'peer' END \
             FROM generate_series(1, 3 * $1) g"
        )))
        .bind(per_owner)
        .execute(pool)
        .await
        .expect("insert failed");
    }

    /// **Each application sees its own and unclaimed versions**, or every one when it has no
    /// name, and the dequeue agrees with the lookup on which is latest.
    #[tokio::test]
    async fn each_application_sees_its_own_and_unclaimed_versions() {
        let db = dbos_test_support::test_database().await;
        let pool = db.pool().await;
        register_versions(&versions_handle(&pool, None), &pool, 10).await;
        for (owner, expected) in [
            (Some("ours"), "version-20"),
            (Some("absent"), "version-20"),
            (Some("peer"), "version-30"),
            (None, "version-30"),
        ] {
            let sys = versions_handle(&pool, owner);
            let latest = sys
                .get_latest_application_version(None)
                .await
                .expect("lookup failed")
                .expect("a version is registered");
            assert_eq!(latest.version_name, expected, "{owner:?}");
            let mut conn = pool.acquire().await.unwrap();
            assert!(
                sys.is_latest_application_version(&mut conn, expected)
                    .await
                    .unwrap(),
                "{owner:?}: the dequeue agrees"
            );
            assert!(
                !sys.is_latest_application_version(&mut conn, "version-1")
                    .await
                    .unwrap(),
                "{owner:?}"
            );
        }
    }

    /// **The latest version is found without walking the version history**: the lookup reads one
    /// index entry per probe however many newer versions belong to a peer.
    ///
    /// Run with the values bound, as each lookup is, over 30,000 versions. Every scan must be an
    /// index scan returning at most one row and filtering none out, and the whole statement must
    /// touch only a handful of blocks; walking the timestamp index past the peer's 10,000 versions
    /// touches far more. Vacuumed first, so dead index entries a pooled database kept from an
    /// earlier lease don't count against it.
    #[tokio::test]
    async fn the_latest_version_is_found_without_walking_the_history() {
        let db = dbos_test_support::test_database().await;
        if db.backend() == dbos_test_support::Backend::Cockroach {
            return; // CockroachDB's plans have another shape.
        }
        let pool = db.pool().await;
        let unnamed = versions_handle(&pool, None);
        let table = &unnamed.tables.application_versions;
        register_versions(&unnamed, &pool, 10_000).await;
        // `VACUUM` refuses a transaction block, so it is sent unprepared.
        sqlx::raw_sql(AssertSqlSafe(format!("VACUUM ANALYZE {table}")))
            .execute(&pool)
            .await
            .unwrap();

        for (owner, expected) in [
            (Some("ours"), "version-20000"),
            (Some("absent"), "version-20000"),
            (Some("peer"), "version-30000"),
            (None, "version-30000"),
        ] {
            let latest = versions_handle(&pool, owner)
                .get_latest_application_version(None)
                .await
                .expect("lookup failed")
                .expect("a version is registered");
            assert_eq!(latest.version_name, expected, "{owner:?}");

            let explain = sqlx::query(AssertSqlSafe(format!(
                "EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) {}",
                latest_version_sql(table, owner.is_some())
            )));
            let explain = match owner {
                Some(owner) => explain.bind(owner),
                None => explain,
            };
            let row = explain.fetch_one(&pool).await.expect("EXPLAIN failed");
            // The plan comes back as `json`, read here as its text.
            let plan = sqlx::Row::try_get_raw(&row, 0).unwrap().as_str().unwrap();
            let plan: serde_json::Value = serde_json::from_str(plan).unwrap();
            let plan = &plan[0]["Plan"];
            let blocks = plan["Shared Hit Blocks"].as_u64().unwrap()
                + plan["Shared Read Blocks"].as_u64().unwrap();
            assert!(blocks < 32, "{owner:?}: {blocks} blocks: {plan:#}");

            fn nodes<'a>(node: &'a serde_json::Value, into: &mut Vec<&'a serde_json::Value>) {
                into.push(node);
                for child in node["Plans"].as_array().into_iter().flatten() {
                    nodes(child, into);
                }
            }
            let mut all = Vec::new();
            nodes(plan, &mut all);
            let scans: Vec<_> = all
                .into_iter()
                .filter(|node| node["Node Type"].as_str().unwrap().contains("Scan"))
                .collect();
            assert!(!scans.is_empty(), "{owner:?}: {plan:#}");
            for scan in scans {
                assert!(
                    scan["Node Type"].as_str().unwrap().contains("Index"),
                    "{owner:?}: {plan:#}"
                );
                let rows =
                    scan["Actual Rows"].as_f64().unwrap() * scan["Actual Loops"].as_f64().unwrap();
                assert!(rows <= 1.0, "{owner:?}: {plan:#}");
                assert_eq!(
                    scan["Rows Removed by Filter"].as_f64().unwrap_or(0.0),
                    0.0,
                    "{owner:?}: {plan:#}"
                );
            }
        }
    }

    /// **Promoting a version and registering it again keep its identity and creation time**, and a
    /// named handle can still look up a peer's latest without changing its own scope.
    #[tokio::test]
    async fn promotion_and_re_registration_keep_a_versions_identity() {
        let db = dbos_test_support::test_database().await;
        let pool = db.pool().await;
        let sys = versions_handle(&pool, Some("ours"));
        register_versions(&sys, &pool, 10).await;
        sys.promote_application_version("version-1", None)
            .await
            .expect("promotion failed");
        let promoted = sys
            .get_latest_application_version(None)
            .await
            .unwrap()
            .expect("a version is registered");
        assert_eq!(promoted.version_id, "1");
        assert_eq!(promoted.version_name, "version-1");
        assert_eq!(promoted.created_at, Timestamp::from_epoch_ms(1));
        assert_eq!(promoted.app_name.as_deref(), Some("ours"));

        sys.create_application_version("version-1", None)
            .await
            .expect("re-registration failed");
        assert_eq!(
            sys.get_latest_application_version(None).await.unwrap(),
            Some(promoted)
        );
        let peer = sys
            .get_latest_application_version(Some("peer"))
            .await
            .unwrap()
            .expect("the peer has versions");
        assert_eq!(peer.version_name, "version-30");
    }

    /// **An application that sees no versions has no latest**, and the dequeue counts any
    /// version as the latest, as it does on a database that has never seen a deploy.
    #[tokio::test]
    async fn an_application_seeing_no_versions_has_no_latest() {
        let db = dbos_test_support::test_database().await;
        let pool = db.pool().await;
        let sys = versions_handle(&pool, Some("absent"));
        register_versions(&sys, &pool, 10).await;
        let table = &sys.tables.application_versions;
        sqlx::query(AssertSqlSafe(format!(
            "DELETE FROM {table} WHERE application_name IS NULL"
        )))
        .execute(&pool)
        .await
        .unwrap();
        assert_eq!(
            sys.get_latest_application_version(None).await.unwrap(),
            None
        );
        let mut conn = pool.acquire().await.unwrap();
        assert!(
            sys.is_latest_application_version(&mut conn, "anything")
                .await
                .unwrap()
        );
    }

    /// An idle session ending inside a transaction is a lost connection, and asked again.
    #[test]
    fn an_idle_transaction_timeout_is_retried_as_a_lost_connection() {
        assert_eq!(
            classify_sqlstate("25P03", Some(PgSeverity::Fatal), None),
            BackendErrorKind::Connection
        );
    }

    /// **`connect` sets the idle-transaction timeout on its connections**: sixty seconds by
    /// default, a positive value under a millisecond as a millisecond, and the server's own setting
    /// for `ServerSetting`. Connection options that set it themselves keep their own, however they
    /// spell it; one that only mentions it in a value doesn't count, and a pool the caller built is
    /// left alone. Each is compared with the same server's reading of the value set directly, so
    /// how a backend formats the setting doesn't matter.
    #[tokio::test]
    async fn connect_sets_the_idle_transaction_timeout() {
        use super::IdleTransactionTimeout::{After, Default, ServerSetting};
        async fn show(pool: &sqlx::PgPool) -> String {
            sqlx::query_scalar("SHOW idle_in_transaction_session_timeout")
                .fetch_one(pool)
                .await
                .unwrap()
        }
        async fn connected(url: &str, timeout: super::IdleTransactionTimeout) -> String {
            let sys = PostgresSystemDatabase::connect(&super::Config {
                idle_transaction_timeout: timeout,
                migrate: false,
                ..super::Config::new(url)
            })
            .await
            .expect("connect failed");
            show(&sys.pool).await
        }
        let db = dbos_test_support::test_database().await;
        let with = |query: &str| {
            let separator = if db.url().contains('?') { '&' } else { '?' };
            format!("{}{separator}{query}", db.url())
        };
        // What the server reports for `millis` set directly, on a pool `connect` didn't make.
        let set_directly = async |millis: u64| {
            let url = with(&format!(
                "options=-c%20idle_in_transaction_session_timeout%3D{millis}"
            ));
            show(&sqlx::PgPool::connect(&url).await.unwrap()).await
        };
        let ms = std::time::Duration::from_millis;
        let server = show(&db.pool().await).await;

        assert_eq!(
            connected(db.url(), Default).await,
            set_directly(60_000).await
        );
        assert_eq!(
            connected(db.url(), After(ms(300))).await,
            set_directly(300).await
        );
        assert_eq!(
            connected(db.url(), After(std::time::Duration::from_micros(500))).await,
            set_directly(1).await,
            "under a millisecond is a millisecond"
        );
        assert_eq!(connected(db.url(), ServerSetting).await, server);

        let own = set_directly(1234).await;
        for options in [
            "options=-c%20idle_in_transaction_session_timeout%3D1234",
            "options=-c%20IDLE%5FIN%5FTRANSACTION%5FSESSION%5FTIMEOUT%3D1234",
            "options=--idle-in-transaction-session-timeout%3D1234",
        ] {
            assert_eq!(connected(&with(options), Default).await, own, "{options}");
        }
        // Neither of these sets the parameter, so the timeout is set: a bare query parameter is
        // not a connection option, and a value that names the parameter assigns another one.
        for query in [
            "idle_in_transaction_session_timeout=1234",
            "options=-c%20application_name%3Didle_in_transaction_session_timeout",
        ] {
            assert_eq!(
                connected(&with(query), After(ms(300))).await,
                set_directly(300).await,
                "{query}"
            );
        }

        let supplied = PostgresSystemDatabase::from_pool(db.pool().await, &Settings::default());
        assert_eq!(
            show(&supplied.pool).await,
            server,
            "a pool the caller built is left alone"
        );
    }

    /// The names an `options` string assigns, in each form the server reads, and nothing else.
    #[test]
    fn option_names_are_read_as_the_server_reads_them() {
        let names = |options| super::option_names(options).collect::<Vec<_>>();
        assert_eq!(
            names("-c a=1 -cB=2 --c-d=3 -c e\\ f=4"),
            ["a", "b", "c_d", "e f"]
        );
        assert_eq!(
            names("-c application_name=idle_in_transaction_session_timeout"),
            ["application_name"]
        );
        assert!(names("-B 100 stray -c").is_empty());
    }

    /// **A transaction left idle is ended by the server**, after the timeout `connect` sets on its
    /// connections, and the row lock it held goes with it. Checked on PostgreSQL; the setting
    /// itself is checked on both backends above.
    #[tokio::test]
    async fn connect_ends_transactions_left_idle() {
        let db = dbos_test_support::test_database().await;
        if db.backend() == dbos_test_support::Backend::Cockroach {
            return;
        }
        let sys = PostgresSystemDatabase::connect(&super::Config {
            idle_transaction_timeout: super::IdleTransactionTimeout::After(
                std::time::Duration::from_millis(300),
            ),
            migrate: false,
            ..super::Config::new(db.url())
        })
        .await
        .expect("connect failed");

        sys.init_workflow(
            &NewWorkflow::new("wf-idle"),
            None,
            WorkflowIdReusePolicy::ReturnExisting,
        )
        .await
        .unwrap();
        let table = sys.tables.workflow_status.as_str();
        let mut idle = sys.pool.begin().await.unwrap();
        sqlx::query(AssertSqlSafe(format!(
            "SELECT owner_xid FROM {table} WHERE workflow_uuid = 'wf-idle' FOR NO KEY UPDATE"
        )))
        .execute(&mut *idle)
        .await
        .unwrap();
        crate::rt::sleep(std::time::Duration::from_secs(1)).await;
        // The lock went with the session, so a hand-off goes through at once.
        let other = db.pool().await;
        crate::rt::timeout(
            std::time::Duration::from_secs(5),
            sqlx::query(AssertSqlSafe(format!(
                "UPDATE {table} SET owner_xid = NULL WHERE workflow_uuid = 'wf-idle'"
            )))
            .execute(&other),
        )
        .await
        .expect("the idle transaction still holds its lock")
        .unwrap();
        assert!(
            sqlx::query("SELECT 1").execute(&mut *idle).await.is_err(),
            "the idle transaction's session was ended"
        );
    }

    /// A retry of a debounced insert whose commit acknowledgement was lost finds its own row and
    /// leaves the input alone, so a debounce that bounced the row in between keeps its input and
    /// its tag.
    #[tokio::test]
    async fn a_retried_insert_keeps_the_input_a_bounce_wrote_since() {
        use crate::sysdb::PORTABLE_JSON;
        use crate::sysdb::types::{Debounce, DebounceRequest, QualifiedWorkflowName};
        use std::time::Duration;

        let db = dbos_test_support::test_database().await;
        let sys = PostgresSystemDatabase::from_pool(db.pool().await, &Settings::default());
        let hour = Duration::from_secs(3600);
        let wf = NewWorkflow {
            name: Some("digest"),
            queue_name: Some("orders"),
            deduplication_id: Some("digest-key"),
            is_debounced: true,
            delay: Some(hour),
            input: Some("\"first\""),
            serialization: Some("rust_serde"),
            ..NewWorkflow::new("wf-debounced")
        };

        let first = sys
            .init_workflow(
                &presenting(&wf, "creator"),
                None,
                WorkflowIdReusePolicy::ReturnExisting,
            )
            .await
            .expect("the insert failed");
        assert!(first.should_execute);

        let key = QualifiedWorkflowName::new("digest");
        let bounce = DebounceRequest {
            workflow: &key,
            queue_name: "orders",
            deduplication_id: "digest-key",
            period: hour,
            inputs: Some("\"later\""),
            serialization: Some(PORTABLE_JSON),
            application_name: None,
        };
        assert_eq!(
            sys.debounce_delayed_workflow(&bounce, None).await.unwrap(),
            Debounce::Bounced {
                workflow_id: "wf-debounced".to_owned()
            }
        );

        // The same token: the first attempt's commit landed, but its caller never heard.
        let retried = sys
            .init_workflow(
                &presenting(&wf, "creator"),
                None,
                WorkflowIdReusePolicy::ReturnExisting,
            )
            .await
            .expect("the retry failed");
        assert!(retried.should_execute, "the retry recognises its own row");

        let row = sys.get_workflow("wf-debounced").await.unwrap().unwrap();
        assert_eq!(
            row.input.as_deref(),
            Some("\"later\""),
            "the bounce's input"
        );
        assert_eq!(row.serialization.as_deref(), Some(PORTABLE_JSON));
    }

    /// `Reject` refuses another caller's workflow under the id, whatever its status, and writes
    /// nothing; it does not refuse a retry that finds this caller's own row after a lost commit
    /// acknowledgement. `ReturnExisting` joins.
    #[tokio::test]
    async fn a_rejecting_insert_refuses_another_callers_workflow_but_not_its_own_retry() {
        let db = dbos_test_support::test_database().await;
        let pool = db.pool().await;
        let sys = PostgresSystemDatabase::from_pool(pool.clone(), &Settings::default());
        let first = NewWorkflow {
            name: Some("charge"),
            input: Some("\"first\""),
            serialization: Some("rust_serde"),
            ..NewWorkflow::new("wf-taken")
        };
        let second = NewWorkflow {
            input: Some("\"second\""),
            ..first.clone()
        };
        let reject = WorkflowIdReusePolicy::Reject;

        // A fresh id is not in use.
        let created = sys
            .init_workflow(&presenting(&first, "creator"), None, reject)
            .await
            .expect("the insert failed");
        assert!(created.should_execute);

        // The same token, as a retry after a lost acknowledgement sends: its own row, not a reuse.
        let retried = sys
            .init_workflow(&presenting(&first, "creator"), None, reject)
            .await
            .expect("a retry of the insert that created the row is not a reuse");
        assert!(retried.should_execute, "the retry recognises its own row");

        // Another caller joins by default.
        let joined = sys
            .init_workflow(
                &presenting(&second, "joiner"),
                None,
                WorkflowIdReusePolicy::ReturnExisting,
            )
            .await
            .expect("the join failed");
        assert!(!joined.should_execute, "a joiner does not run the workflow");

        let before = sys.get_workflow("wf-taken").await.unwrap().unwrap();
        for status in [
            WorkflowState::Pending,
            WorkflowState::Success,
            WorkflowState::Error,
        ] {
            sqlx::query("UPDATE dbos.workflow_status SET status = $1 WHERE workflow_uuid = $2")
                .bind(status.as_str())
                .bind("wf-taken")
                .execute(&pool)
                .await
                .unwrap();
            let refused = sys
                .init_workflow(&presenting(&second, "rejecter"), None, reject)
                .await;
            assert_eq!(
                refused.map(|_| ()),
                Err(Error::WorkflowIdInUse {
                    workflow_id: "wf-taken".to_owned(),
                    status,
                    name: Some("charge".to_owned()),
                }),
            );
        }
        let after = sys.get_workflow("wf-taken").await.unwrap().unwrap();

        // A name another SDK stored as `''` is reported absent.
        sqlx::query("UPDATE dbos.workflow_status SET name = '' WHERE workflow_uuid = 'wf-taken'")
            .execute(&pool)
            .await
            .unwrap();
        let nameless = NewWorkflow {
            name: None,
            ..second.clone()
        };
        assert!(matches!(
            sys.init_workflow(&presenting(&nameless, "rejecter"), None, reject)
                .await,
            Err(Error::WorkflowIdInUse { name: None, .. })
        ));
        assert_eq!(
            after.input.as_deref(),
            Some("\"first\""),
            "the input is the first's"
        );
        assert_eq!(
            after.updated_at, before.updated_at,
            "a refusal writes nothing"
        );
    }

    /// Under `Reject`, a parent's own child that the parent no longer records (a rewind erased the
    /// step that started it) is adopted; one it still records, started again at another step, is
    /// a reuse, and so is any other parent's start of the id.
    #[tokio::test]
    async fn a_rejecting_child_start_adopts_only_its_parents_unrecorded_child() {
        use crate::sysdb::types::{InitWorkflowCaller, InitWorkflowParent, WorkflowInitResult};

        let db = dbos_test_support::test_database().await;
        let pool = db.pool().await;
        let sys = PostgresSystemDatabase::from_pool(pool.clone(), &Settings::default());
        let reject = WorkflowIdReusePolicy::Reject;
        let mut owners = std::collections::HashMap::new();
        for parent in ["parent-a", "parent-b"] {
            let created = sys
                .init_workflow(
                    &NewWorkflow::new(parent),
                    None,
                    WorkflowIdReusePolicy::ReturnExisting,
                )
                .await
                .unwrap();
            owners.insert(parent, created.creator_xid);
        }
        let child = NewWorkflow {
            name: Some("child"),
            ..NewWorkflow::new("the-child")
        };
        let at = |parent_workflow_id: &'static str, step_id| {
            Some(InitWorkflowParent::Caller(InitWorkflowCaller {
                parent_workflow_id,
                owner_xid: &owners[parent_workflow_id],
                step_id,
                step_name: "child",
                started_at: Timestamp::now(),
                codec: &UnitCodec,
                deduplication_joins: false,
            }))
        };
        let in_use = |result: Result<WorkflowInitResult, Error>| {
            matches!(result, Err(Error::WorkflowIdInUse { .. }))
        };

        sys.init_workflow(&presenting(&child, "first"), at("parent-a", 1), reject)
            .await
            .expect("a fresh id is not in use");
        assert!(
            in_use(
                sys.init_workflow(&presenting(&child, "again"), at("parent-a", 3), reject)
                    .await
            ),
            "the parent still records the child, so another start of the id is a reuse"
        );
        assert!(
            in_use(
                sys.init_workflow(&presenting(&child, "other"), at("parent-b", 1), reject)
                    .await
            ),
            "another parent's start is a reuse"
        );

        // What a rewind of `parent-a` to before the start leaves: the child, and no record of it.
        sqlx::query("DELETE FROM dbos.operation_outputs WHERE workflow_uuid = 'parent-a'")
            .execute(&pool)
            .await
            .unwrap();
        let adopted = sys
            .init_workflow(&presenting(&child, "replay"), at("parent-a", 1), reject)
            .await
            .expect("the replayed parent adopts its own child");
        assert!(!adopted.should_execute, "adopted, not run again");
        // The same call again, as a retry after the adoption's commit acknowledgement was lost
        // sends: its own record at its own step, which is not a reuse.
        let retried = sys
            .init_workflow(&presenting(&child, "replay"), at("parent-a", 1), reject)
            .await
            .expect("a retried adoption adopts again");
        assert!(!retried.should_execute);
        // At a step of its own: the refusal above is recorded at `parent-b`'s step 1.
        assert!(
            in_use(
                sys.init_workflow(&presenting(&child, "other"), at("parent-b", 2), reject)
                    .await
            ),
            "the adoption is the parent's alone"
        );
    }

    /// A plain `ENQUEUED` row of `queue`, under the partition key `key` when given.
    fn batch_row<'a>(
        workflow_id: &'a str,
        queue: &'a str,
        key: Option<&'a str>,
    ) -> NewWorkflow<'a> {
        NewWorkflow {
            name: Some("batched"),
            queue_name: Some(queue),
            queue_partition_key: key,
            input: Some("\"value\""),
            serialization: Some("rust_serde"),
            ..NewWorkflow::new(workflow_id)
        }
    }

    /// The ids `<prefix>-<i>` for each `i` of `range`.
    fn batch_ids(prefix: &str, range: std::ops::Range<usize>) -> Vec<String> {
        range.map(|i| format!("{prefix}-{i}")).collect()
    }

    /// Enqueues `<prefix>-<i>` for each `i` of `range` on `queue` under `key`, and returns how
    /// many it inserted.
    async fn enqueue_keyed(
        sys: &PostgresSystemDatabase,
        prefix: &str,
        range: std::ops::Range<usize>,
        queue: &str,
        key: &str,
    ) -> usize {
        let ids = batch_ids(prefix, range);
        let batch: Vec<NewWorkflow<'_>> = ids
            .iter()
            .map(|id| batch_row(id, queue, Some(key)))
            .collect();
        sys.enqueue_workflows(&batch).await.unwrap().len()
    }

    /// Each workflow's `created_at` under `prefix`, by id.
    async fn created_at_by_id(
        pool: &sqlx::PgPool,
        prefix: &str,
    ) -> std::collections::HashMap<String, i64> {
        sqlx::query_as::<_, (String, i64)>(
            "SELECT workflow_uuid, created_at FROM dbos.workflow_status WHERE workflow_uuid LIKE $1",
        )
        .bind(format!("{prefix}-%"))
        .fetch_all(pool)
        .await
        .unwrap()
        .into_iter()
        .collect()
    }

    /// The `created_at` of `<prefix>-<i>` for each `i` of `range`, in that order.
    async fn created_in_order(
        pool: &sqlx::PgPool,
        prefix: &str,
        range: std::ops::Range<usize>,
    ) -> Vec<i64> {
        let by_id = created_at_by_id(pool, prefix).await;
        batch_ids(prefix, range)
            .iter()
            .map(|id| *by_id.get(id).unwrap_or_else(|| panic!("no row {id}")))
            .collect()
    }

    /// The database's clock, in epoch milliseconds.
    async fn database_clock(pool: &sqlx::PgPool) -> i64 {
        sqlx::query_scalar("SELECT (EXTRACT(epoch FROM clock_timestamp()) * 1000)::bigint")
            .fetch_one(pool)
            .await
            .unwrap()
    }

    /// The cursor `sys` keeps for `queue` and `key`.
    fn cursor_of(sys: &PostgresSystemDatabase, queue: &str, key: &str) -> Option<i64> {
        sys.batch_cursors
            .lock()
            .unwrap()
            .get(&(queue.to_owned(), key.to_owned()))
            .copied()
    }

    /// Sets the cursor `sys` keeps for `queue` and `key`.
    fn set_cursor(sys: &PostgresSystemDatabase, queue: &str, key: &str, at: i64) {
        sys.batch_cursors
            .lock()
            .unwrap()
            .insert((queue.to_owned(), key.to_owned()), at);
    }

    /// An hour past this process's clock.
    fn an_hour_ahead() -> i64 {
        Timestamp::now().as_epoch_ms() + 3_600_000
    }

    /// **A redelivered batch inserts nothing, and a partly redelivered one only what is new.** An
    /// id given twice in one batch is one workflow, reported once.
    #[tokio::test]
    async fn a_redelivered_batch_inserts_only_what_is_new() {
        let db = dbos_test_support::test_database().await;
        let sys = PostgresSystemDatabase::from_pool(db.pool().await, &Settings::default());
        let ids = batch_ids("batch", 0..5);
        let enqueue = |ids: Vec<String>| {
            let sys = &sys;
            async move {
                let batch: Vec<NewWorkflow<'_>> = ids
                    .iter()
                    .map(|id| batch_row(id, "unpolled", None))
                    .collect();
                sys.enqueue_workflows(&batch).await.unwrap()
            }
        };

        assert_eq!(enqueue(ids.clone()).await, ids);
        assert!(
            enqueue(ids.clone()).await.is_empty(),
            "a redelivery inserted"
        );
        let mut partial = ids.clone();
        partial[0] = "batch-new".to_owned();
        assert_eq!(enqueue(partial).await, ["batch-new"]);
        assert_eq!(
            enqueue(vec!["twice".to_owned(), "twice".to_owned()]).await,
            ["twice"]
        );
        for id in ids
            .iter()
            .chain(["batch-new".to_owned(), "twice".to_owned()].iter())
        {
            let row = sys.get_workflow(id).await.unwrap().unwrap();
            assert_eq!(row.status, WorkflowState::Enqueued, "{id}");
        }
    }

    /// **An empty batch inserts nothing, and a row that would not start `ENQUEUED`, or carries a
    /// deduplication id or a debounce, is refused** with nothing of its batch written.
    #[tokio::test]
    async fn a_batch_refuses_rows_it_cannot_enqueue() {
        let db = dbos_test_support::test_database().await;
        let sys = PostgresSystemDatabase::from_pool(db.pool().await, &Settings::default());
        assert!(sys.enqueue_workflows(&[]).await.unwrap().is_empty());

        let good = batch_row("good", "unpolled", None);
        let bad = batch_row("bad", "unpolled", None);
        for (refused, field) in [
            (
                NewWorkflow {
                    queue_name: None,
                    ..bad.clone()
                },
                "queue_name",
            ),
            (
                NewWorkflow {
                    delay: Some(std::time::Duration::from_secs(60)),
                    ..bad.clone()
                },
                "delay",
            ),
            (
                NewWorkflow {
                    deduplication_id: Some("dedup"),
                    ..bad.clone()
                },
                "deduplication_id",
            ),
            (
                NewWorkflow {
                    is_debounced: true,
                    ..bad.clone()
                },
                "is_debounced",
            ),
            (
                NewWorkflow {
                    debounce_timeout: Some(std::time::Duration::from_secs(60)),
                    ..bad.clone()
                },
                "debounce_timeout",
            ),
            (
                NewWorkflow {
                    queue_name: Some(""),
                    ..bad.clone()
                },
                "queue_name",
            ),
        ] {
            let result = sys.enqueue_workflows(&[good.clone(), refused]).await;
            assert!(
                matches!(&result, Err(Error::InvalidInput { field: f, .. }) if f == field),
                "{field}: {result:?}"
            );
        }
        assert!(sys.get_workflow("good").await.unwrap().is_none());
    }

    /// **A row with no partition key takes the database's time and touches no cursor.**
    #[tokio::test]
    async fn unkeyed_rows_take_the_database_time_and_touch_no_cursor() {
        let db = dbos_test_support::test_database().await;
        let pool = db.pool().await;
        let sys = PostgresSystemDatabase::from_pool(pool.clone(), &Settings::default());
        let ids = batch_ids("none", 0..3);
        let batch: Vec<NewWorkflow<'_>> = ids
            .iter()
            .map(|id| batch_row(id, "unpolled", None))
            .collect();

        let before = database_clock(&pool).await;
        assert_eq!(sys.enqueue_workflows(&batch).await.unwrap(), ids);
        let after = database_clock(&pool).await;

        for id in &ids {
            let row = sys.get_workflow(id).await.unwrap().unwrap();
            assert_eq!(row.queue_partition_key, None);
            let created_at = row.created_at.as_epoch_ms();
            assert!(
                (before..=after).contains(&created_at),
                "{id}: {created_at} outside {before}..={after}"
            );
            assert_eq!(row.updated_at, row.created_at);
        }
        assert!(sys.batch_cursors.lock().unwrap().is_empty());
    }

    /// **A large batch over several keys is stamped in order within each key**, with no ties across
    /// the 500-row statement boundary, and each key's stamps start from the same time: the
    /// cursors are per key.
    #[tokio::test]
    async fn a_large_batch_is_monotonic_within_each_key() {
        let db = dbos_test_support::test_database().await;
        let pool = db.pool().await;
        let sys = PostgresSystemDatabase::from_pool(pool.clone(), &Settings::default());
        let (keys, per_key) = (3, 400);
        let key_names: Vec<String> = (0..keys).map(|k| format!("key-{k}")).collect();
        // Interleaved, so each key's rows span the batch.
        let ids: Vec<(String, usize)> = (0..per_key)
            .flat_map(|i| (0..keys).map(move |k| (format!("big-{k}-{i}"), k)))
            .collect();
        let batch: Vec<NewWorkflow<'_>> = ids
            .iter()
            .map(|(id, k)| batch_row(id, "unpolled", Some(&key_names[*k])))
            .collect();
        assert_eq!(
            sys.enqueue_workflows(&batch).await.unwrap().len(),
            keys * per_key
        );

        let by_id = created_at_by_id(&pool, "big").await;
        assert_eq!(by_id.len(), keys * per_key);
        for k in 0..keys {
            let created: Vec<i64> = (0..per_key)
                .map(|i| by_id[&format!("big-{k}-{i}")])
                .collect();
            assert!(
                created.windows(2).all(|pair| pair[0] < pair[1]),
                "key {k} is not strictly increasing in the order given"
            );
        }
        let (min, max) = (by_id.values().min().unwrap(), by_id.values().max().unwrap());
        assert_eq!(max - min, i64::try_from(per_key).unwrap() - 1);
    }

    /// **A fresh handle seeds a key's cursor from the database**, so rows enqueued after a restart
    /// sort after a backlog stamped ahead of the clock.
    #[tokio::test]
    async fn a_fresh_handle_reseeds_its_cursor_from_the_database() {
        let db = dbos_test_support::test_database().await;
        let pool = db.pool().await;
        let first = PostgresSystemDatabase::from_pool(pool.clone(), &Settings::default());
        assert_eq!(
            enqueue_keyed(&first, "restart", 0..5, "unpolled", "key").await,
            5
        );
        // The backlog an hour ahead: the database's clock alone can no longer order past it.
        sqlx::query(
            "UPDATE dbos.workflow_status \
             SET created_at = $1 + CAST(SUBSTRING(workflow_uuid FROM '[0-9]+$') AS BIGINT) \
             WHERE workflow_uuid LIKE 'restart-%'",
        )
        .bind(an_hour_ahead())
        .execute(&pool)
        .await
        .unwrap();

        let fresh = PostgresSystemDatabase::from_pool(pool.clone(), &Settings::default());
        assert_eq!(
            enqueue_keyed(&fresh, "restart", 5..10, "unpolled", "key").await,
            5
        );

        let ordered = created_in_order(&pool, "restart", 0..10).await;
        assert!(
            ordered.windows(2).all(|pair| pair[0] < pair[1]),
            "{ordered:?}"
        );
        assert!(ordered[5..].iter().min() > ordered[..5].iter().max());
    }

    /// **The cursor is kept per queue and key**: the same key on another queue does not inherit
    /// this queue's high-water mark.
    #[tokio::test]
    async fn the_cursor_is_kept_per_queue_and_key() {
        let db = dbos_test_support::test_database().await;
        let pool = db.pool().await;
        let first = PostgresSystemDatabase::from_pool(pool.clone(), &Settings::default());
        set_cursor(&first, "queue-a", "shared-key", an_hour_ahead());
        assert_eq!(
            enqueue_keyed(&first, "queue-a", 0..5, "queue-a", "shared-key").await,
            5
        );

        let fresh = PostgresSystemDatabase::from_pool(pool.clone(), &Settings::default());
        let before = database_clock(&pool).await;
        assert_eq!(
            enqueue_keyed(&fresh, "queue-b", 0..5, "queue-b", "shared-key").await,
            5
        );

        let a = created_in_order(&pool, "queue-a", 0..5).await;
        let b = created_in_order(&pool, "queue-b", 0..5).await;
        assert!(*b.iter().min().unwrap() >= before);
        assert!(b.iter().max() < a.iter().min(), "{b:?} not below {a:?}");
        assert!(cursor_of(&fresh, "queue-b", "shared-key").is_some());
        assert!(cursor_of(&fresh, "queue-a", "shared-key").is_none());
    }

    /// **The seed reads `PENDING` rows too**: recovery puts one back at its `created_at`, so a
    /// cursor seeded from `ENQUEUED` rows alone would stamp newer rows below it.
    #[tokio::test]
    async fn the_seed_reads_pending_rows() {
        let db = dbos_test_support::test_database().await;
        let pool = db.pool().await;
        let first = PostgresSystemDatabase::from_pool(pool.clone(), &Settings::default());
        set_cursor(&first, "unpolled", "key", an_hour_ahead());
        assert_eq!(
            enqueue_keyed(&first, "pending", 0..5, "unpolled", "key").await,
            5
        );
        sqlx::query(
            "UPDATE dbos.workflow_status SET status = 'PENDING', executor_id = 'other' \
             WHERE workflow_uuid LIKE 'pending-%'",
        )
        .execute(&pool)
        .await
        .unwrap();

        let fresh = PostgresSystemDatabase::from_pool(pool.clone(), &Settings::default());
        assert_eq!(
            enqueue_keyed(&fresh, "pending", 5..10, "unpolled", "key").await,
            5
        );

        let ordered = created_in_order(&pool, "pending", 0..10).await;
        assert!(
            ordered.windows(2).all(|pair| pair[0] < pair[1]),
            "{ordered:?}"
        );
        assert!(ordered[5..].iter().min() > ordered[..5].iter().max());
    }

    /// **A batch over two queues seeds only the (queue, key) pairs it holds**, not a pair that
    /// crosses one batch row's queue with another's key.
    #[tokio::test]
    async fn a_batch_over_two_queues_seeds_only_its_own_pairs() {
        let db = dbos_test_support::test_database().await;
        let pool = db.pool().await;
        let first = PostgresSystemDatabase::from_pool(pool.clone(), &Settings::default());
        let future = an_hour_ahead();
        set_cursor(&first, "queue-a", "key-b", future);
        assert_eq!(
            first
                .enqueue_workflows(&[batch_row("cross-offdiag", "queue-a", Some("key-b"))])
                .await
                .unwrap(),
            ["cross-offdiag"]
        );

        let fresh = PostgresSystemDatabase::from_pool(pool.clone(), &Settings::default());
        let before = database_clock(&pool).await;
        assert_eq!(
            fresh
                .enqueue_workflows(&[
                    batch_row("cross-diag-a", "queue-a", Some("key-a")),
                    batch_row("cross-diag-b", "queue-b", Some("key-b")),
                ])
                .await
                .unwrap(),
            ["cross-diag-a", "cross-diag-b"]
        );
        assert!(cursor_of(&fresh, "queue-a", "key-a").is_some());
        assert!(cursor_of(&fresh, "queue-b", "key-b").is_some());
        assert!(cursor_of(&fresh, "queue-a", "key-b").is_none());
        for (id, created_at) in created_at_by_id(&pool, "cross-diag").await {
            assert!((before..future).contains(&created_at), "{id}: {created_at}");
        }
    }

    /// **Every row of a batch is stamped from the database's clock, never this process's**, keyed
    /// or not: here the database's clock runs an hour behind.
    #[tokio::test]
    async fn a_batch_is_stamped_from_the_database_clock() {
        let Some(db) = dbos_test_support::skewed_database(-3600).await else {
            eprintln!("skipped on CockroachDB: its clock cannot be shifted");
            return;
        };
        let sys = PostgresSystemDatabase::connect(&super::Config {
            url: db.url(),
            max_connections: 5,
            use_listen_notify: false,
            idle_transaction_timeout: Default::default(),
            migrate: true,
            settings: Settings::default(),
        })
        .await
        .unwrap();
        let pool = db.pool().await;

        let before = database_clock(&pool).await;
        sys.enqueue_workflows(&[
            batch_row("skew-0", "unpolled", Some("key")),
            batch_row("skew-1", "unpolled", Some("key")),
            batch_row("skew-2", "unpolled", None),
        ])
        .await
        .unwrap();
        let after = database_clock(&pool).await;

        let process_now = Timestamp::now().as_epoch_ms();
        assert!(
            after < process_now - 1_800_000,
            "the database is not behind"
        );
        for (id, created_at) in created_at_by_id(&pool, "skew").await {
            assert!(
                (before..=after + 1).contains(&created_at),
                "{id}: {created_at} outside {before}..={after}"
            );
        }
        sys.close().await;
    }

    /// **A batch moves each key's cursor past the range it reserves**, whether or not its rows are
    /// inserted; a batch's first row of a key takes the cursor when it is ahead of the database's
    /// clock.
    #[tokio::test]
    async fn the_cursor_moves_past_each_reserved_range() {
        let db = dbos_test_support::test_database().await;
        let pool = db.pool().await;
        let sys = PostgresSystemDatabase::from_pool(pool.clone(), &Settings::default());

        assert_eq!(
            enqueue_keyed(&sys, "follow", 0..3, "unpolled", "key").await,
            3
        );
        let first = created_in_order(&pool, "follow", 0..3).await;
        assert_eq!(cursor_of(&sys, "unpolled", "key"), Some(first[2] + 1));

        let future = an_hour_ahead();
        set_cursor(&sys, "unpolled", "key", future);
        assert_eq!(
            enqueue_keyed(&sys, "follow", 3..5, "unpolled", "key").await,
            2
        );
        assert_eq!(
            created_in_order(&pool, "follow", 3..5).await,
            [future, future + 1]
        );
        assert_eq!(cursor_of(&sys, "unpolled", "key"), Some(future + 2));

        // A redelivery inserts nothing, and still reserves a range of its own.
        assert_eq!(
            enqueue_keyed(&sys, "follow", 3..5, "unpolled", "key").await,
            0
        );
        assert_eq!(cursor_of(&sys, "unpolled", "key"), Some(future + 4));
    }

    /// **A batch rolled back writes nothing and leaves a gap**: its range stays reserved, and the
    /// next batch starts after it.
    #[tokio::test]
    async fn a_rolled_back_batch_leaves_a_gap() {
        use crate::test_hooks::{fail_once, points};

        let db = dbos_test_support::test_database().await;
        let pool = db.pool().await;
        let sys = PostgresSystemDatabase::from_pool(pool.clone(), &Settings::default());
        let future = an_hour_ahead();
        set_cursor(&sys, "unpolled", "key", future);
        let id = format!("rolled-back-{}", uuid::Uuid::new_v4());
        let failing = fail_once(
            points::ENQUEUE_WORKFLOWS,
            &id,
            Error::Backend(BackendError {
                message: "injected by a test hook".to_owned(),
                sqlstate: None,
                kind: BackendErrorKind::Permanent,
            }),
        );
        let rolled_back = sys
            .enqueue_workflows(&[
                batch_row(&id, "unpolled", Some("key")),
                batch_row("rolled-back-other", "unpolled", Some("key")),
            ])
            .await;
        assert!(rolled_back.is_err(), "{rolled_back:?}");
        assert_eq!(failing.fired(), 1);
        assert!(created_at_by_id(&pool, "rolled-back").await.is_empty());
        assert_eq!(cursor_of(&sys, "unpolled", "key"), Some(future + 2));

        sys.enqueue_workflows(&[batch_row("rolled-back-after", "unpolled", Some("key"))])
            .await
            .unwrap();
        assert_eq!(
            created_at_by_id(&pool, "rolled-back").await["rolled-back-after"],
            future + 2
        );
    }

    /// **A batch whose commit landed unacknowledged returns its error and leaves the cursor past
    /// its rows**: the caller's retry reserves a new range, finds every row there and inserts
    /// nothing, and the next batch starts after both ranges.
    #[tokio::test]
    async fn a_lost_acknowledgement_leaves_a_gap_after_its_rows() {
        use crate::test_hooks::{fail_once, points};

        let db = dbos_test_support::test_database().await;
        let pool = db.pool().await;
        let sys = PostgresSystemDatabase::from_pool(pool.clone(), &Settings::default());
        let future = an_hour_ahead();
        set_cursor(&sys, "unpolled", "key", future);
        let id = format!("lost-ack-{}", uuid::Uuid::new_v4());
        let lost = fail_once(
            points::ENQUEUE_WORKFLOWS_COMMIT,
            &id,
            Error::Backend(BackendError {
                message: "injected by a test hook".to_owned(),
                sqlstate: None,
                kind: BackendErrorKind::Conflict,
            }),
        );
        let batch = [
            batch_row(&id, "unpolled", Some("key")),
            batch_row("lost-ack-other", "unpolled", Some("key")),
        ];
        let unacknowledged = sys.enqueue_workflows(&batch).await;
        assert!(
            matches!(&unacknowledged, Err(Error::Backend(_))),
            "the error reaches the caller, unretried: {unacknowledged:?}"
        );
        assert_eq!(lost.fired(), 1);
        assert_eq!(cursor_of(&sys, "unpolled", "key"), Some(future + 2));
        // The caller's retry finds every row there.
        let retried = sys.enqueue_workflows(&batch).await.unwrap();
        assert!(retried.is_empty(), "the retry found the rows already there");
        let landed = created_at_by_id(&pool, "lost-ack").await;
        assert_eq!(landed.len(), 2);
        let mut landed: Vec<i64> = landed.into_values().collect();
        landed.sort_unstable();
        assert_eq!(landed, [future, future + 1], "the first attempt's range");
        assert_eq!(
            cursor_of(&sys, "unpolled", "key"),
            Some(future + 4),
            "the retry's range is reserved too"
        );

        sys.enqueue_workflows(&[batch_row("lost-ack-after", "unpolled", Some("key"))])
            .await
            .unwrap();
        assert_eq!(
            created_at_by_id(&pool, "lost-ack").await["lost-ack-after"],
            future + 4
        );
    }

    /// **Two batches on one key at once get disjoint ranges**: the first holds its transaction
    /// open, after reserving, while the second reserves, inserts and commits.
    #[tokio::test]
    async fn concurrent_batches_on_one_key_get_disjoint_ranges() {
        use crate::test_hooks::{on, points};
        use std::sync::Arc;
        use tokio::sync::Notify;

        let db = dbos_test_support::test_database().await;
        let pool = db.pool().await;
        let sys = PostgresSystemDatabase::from_pool(pool.clone(), &Settings::default());
        // Ahead of the clock, so the ranges can only differ by the cursor.
        set_cursor(&sys, "unpolled", "key", an_hour_ahead());
        let held = format!("concurrent-a-{}", uuid::Uuid::new_v4());
        let (reached, release) = (Arc::new(Notify::new()), Arc::new(Notify::new()));
        let _hold = on(points::ENQUEUE_WORKFLOWS, &held, {
            let (reached, release) = (Arc::clone(&reached), Arc::clone(&release));
            move || {
                let (reached, release) = (Arc::clone(&reached), Arc::clone(&release));
                async move {
                    reached.notify_one();
                    release.notified().await;
                    Ok(())
                }
            }
        });

        let a_ids: Vec<String> = std::iter::once(held.clone())
            .chain((1..5).map(|i| format!("concurrent-a-{i}")))
            .collect();
        let b_ids = batch_ids("concurrent-b", 0..5);
        let first = async {
            let batch: Vec<NewWorkflow<'_>> = a_ids
                .iter()
                .map(|id| batch_row(id, "unpolled", Some("key")))
                .collect();
            sys.enqueue_workflows(&batch).await.unwrap().len()
        };
        let second = async {
            reached.notified().await;
            let batch: Vec<NewWorkflow<'_>> = b_ids
                .iter()
                .map(|id| batch_row(id, "unpolled", Some("key")))
                .collect();
            let inserted = sys.enqueue_workflows(&batch).await.unwrap().len();
            release.notify_one();
            inserted
        };
        assert_eq!(tokio::join!(first, second), (5, 5));

        let stamps = |ids: &[String], by_id: &std::collections::HashMap<String, i64>| {
            let mut stamps: Vec<i64> = ids.iter().map(|id| by_id[id]).collect();
            stamps.sort_unstable();
            stamps
        };
        let by_id = created_at_by_id(&pool, "concurrent").await;
        let (a, b) = (stamps(&a_ids, &by_id), stamps(&b_ids, &by_id));
        assert!(
            a.last() < b.first() || b.last() < a.first(),
            "the ranges overlap: {a:?} and {b:?}"
        );
    }

    /// **A batch row carries every column it is given**, `ENQUEUED` with no attempt counted and no
    /// owner; its `updated_at` and its input's `retention_timestamp` are its `created_at`.
    #[tokio::test]
    async fn a_batch_row_carries_its_columns() {
        let db = dbos_test_support::test_database().await;
        let pool = db.pool().await;
        let sys = PostgresSystemDatabase::from_pool(
            pool.clone(),
            &Settings {
                application_name: Some("batch-app"),
                ..Settings::default()
            },
        );
        let deadline = Timestamp::from_epoch_ms(an_hour_ahead());
        let full = NewWorkflow {
            class_name: Some("Class"),
            config_name: Some("config"),
            priority: 3,
            timeout: Some(std::time::Duration::from_secs(90)),
            deadline: Some(deadline),
            executor_id: Some("executor"),
            application_version: Some("v1"),
            application_id: Some("app-id"),
            authenticated_user: Some("alice"),
            authenticated_roles: vec!["admin", "ops"],
            assumed_role: Some("admin"),
            schedule_name: Some("schedule"),
            attributes: Some(r#"{"team": "kafka"}"#),
            ..batch_row("columns-full", "orders", Some("key"))
        };
        let bare = NewWorkflow {
            authenticated_user: Some(""),
            application_name: Some("other-app"),
            ..batch_row("columns-bare", "orders", None)
        };
        sys.enqueue_workflows(&[full, bare]).await.unwrap();

        let row = sys.get_workflow("columns-full").await.unwrap().unwrap();
        assert_eq!(row.status, WorkflowState::Enqueued);
        assert_eq!(row.name.as_deref(), Some("batched"));
        assert_eq!(row.class_name.as_deref(), Some("Class"));
        assert_eq!(row.config_name.as_deref(), Some("config"));
        assert_eq!(row.queue_name.as_deref(), Some("orders"));
        assert_eq!(row.queue_partition_key.as_deref(), Some("key"));
        assert_eq!(row.priority, 3);
        assert_eq!(row.timeout, Some(std::time::Duration::from_secs(90)));
        assert_eq!(row.deadline, Some(deadline));
        assert_eq!(row.executor_id.as_deref(), Some("executor"));
        assert_eq!(row.app_version.as_deref(), Some("v1"));
        assert_eq!(row.app_id.as_deref(), Some("app-id"));
        assert_eq!(row.app_name.as_deref(), Some("batch-app"), "the handle's");
        assert_eq!(row.authenticated_user.as_deref(), Some("alice"));
        assert_eq!(row.authenticated_roles, ["admin", "ops"]);
        assert_eq!(row.assumed_role.as_deref(), Some("admin"));
        assert_eq!(row.schedule_name.as_deref(), Some("schedule"));
        assert_eq!(row.attributes.as_deref(), Some(r#"{"team": "kafka"}"#));
        assert_eq!(row.serialization.as_deref(), Some("rust_serde"));
        assert_eq!(row.input.as_deref(), Some("\"value\""));
        assert_eq!(row.recovery_attempts, 0);
        assert_eq!(row.owner_xid, None);
        assert_eq!(row.parent_workflow_id, None);
        assert_eq!(row.deduplication_id, None);
        assert_eq!(row.delay_until, None);
        assert!(!row.is_debounced);

        let bare = sys.get_workflow("columns-bare").await.unwrap().unwrap();
        assert_eq!(bare.authenticated_user, None, "an empty user is none");
        assert_eq!(bare.app_name.as_deref(), Some("other-app"));
        assert_eq!(bare.queue_partition_key, None);

        let stamps: Vec<(String, i64, i64, i64)> = sqlx::query_as(
            "SELECT s.workflow_uuid, s.created_at, s.updated_at, i.retention_timestamp \
             FROM dbos.workflow_status s JOIN dbos.workflow_input i USING (workflow_uuid) \
             ORDER BY s.workflow_uuid",
        )
        .fetch_all(&pool)
        .await
        .unwrap();
        assert_eq!(stamps.len(), 2);
        for (id, created_at, updated_at, retention) in stamps {
            assert_eq!(updated_at, created_at, "{id}");
            assert_eq!(retention, created_at, "{id}");
        }
    }

    /// **A batch replaces an input row a deleted workflow left behind**, its `retention_timestamp`
    /// included, and leaves the input of a workflow that exists as it was recorded, the legacy
    /// column's included.
    #[tokio::test]
    async fn a_batch_replaces_a_leftover_input_and_keeps_an_existing_ones() {
        let db = dbos_test_support::test_database().await;
        let pool = db.pool().await;
        let sys = PostgresSystemDatabase::from_pool(pool.clone(), &Settings::default());
        sqlx::raw_sql(
            "INSERT INTO dbos.workflow_status \
               (workflow_uuid, status, name, inputs, created_at, updated_at) \
             VALUES ('legacy', 'SUCCESS', 'batched', 'recorded', 1, 1); \
             INSERT INTO dbos.workflow_input (workflow_uuid, inputs, retention_timestamp) \
             VALUES ('leftover', 'stale', 1)",
        )
        .execute(&pool)
        .await
        .unwrap();
        let inserted = sys
            .enqueue_workflows(&[
                batch_row("legacy", "unpolled", None),
                batch_row("leftover", "unpolled", None),
            ])
            .await
            .unwrap();
        assert_eq!(inserted, ["leftover"]);
        let inputs: Vec<(String, Option<String>, i64)> = sqlx::query_as(
            "SELECT workflow_uuid, inputs, retention_timestamp FROM dbos.workflow_input",
        )
        .fetch_all(&pool)
        .await
        .unwrap();
        let created_at = sys
            .get_workflow("leftover")
            .await
            .unwrap()
            .unwrap()
            .created_at
            .as_epoch_ms();
        assert_eq!(
            inputs,
            [(
                "leftover".to_owned(),
                Some("\"value\"".to_owned()),
                created_at
            )]
        );
        let legacy = sys.get_workflow("legacy").await.unwrap().unwrap();
        assert_eq!(legacy.input.as_deref(), Some("recorded"));
    }

    /// **A background job's lock is a plain name and its key the name's leading eight bytes**, so
    /// every executor of one application contends for the same lock. The keys are pinned against
    /// values computed outside this crate.
    #[test]
    fn background_job_lock_keys_are_the_shared_names_hashed() {
        for (schema, application, job, name, key) in [
            (
                "dbos",
                Some("my-app"),
                "background_jobs.1.0.0",
                "dbos.background_job.dbos.my-app.background_jobs.1.0.0",
                2199109408192301879,
            ),
            (
                "dbos",
                None,
                "background_jobs.v1",
                "dbos.background_job.dbos..background_jobs.v1",
                2961230287420097178,
            ),
            (
                "custom_schema",
                Some("app-é"),
                "test_jobs",
                "dbos.background_job.custom_schema.app-é.test_jobs",
                7400255221299851435,
            ),
        ] {
            let built = background_job_lock_name(schema, application, job);
            assert_eq!(built, name);
            assert_eq!(advisory_lock_key(&built), key, "{name}");
        }
    }

    /// Long enough that no test here loses its lock to it.
    const LOCK_IDLE_TIMEOUT: Duration = Duration::from_secs(5);

    /// Whether a test of the background-job lock cannot run, which it cannot on CockroachDB: there
    /// the lock is always granted and holds no session.
    fn skip_background_job_lock(db: &dbos_test_support::TestDatabase) -> bool {
        let skipping = db.backend() == dbos_test_support::Backend::Cockroach;
        if skipping {
            eprintln!("skipped on CockroachDB: it grants every advisory lock");
        }
        skipping
    }

    /// The sessions holding the background-job lock `job_name` of `sys`, as `(backend_xmin,
    /// state)`, the xmin read as text.
    async fn background_job_lock_sessions(
        sys: &PostgresSystemDatabase,
        pool: &PgPool,
        job_name: &str,
    ) -> Vec<(Option<String>, Option<String>)> {
        let key = advisory_lock_key(&background_job_lock_name(
            &sys.schema,
            sys.application_name.as_deref(),
            job_name,
        ));
        sqlx::query_as(
            "SELECT a.backend_xmin::text, a.state FROM pg_stat_activity a \
             JOIN pg_locks l ON l.pid = a.pid WHERE l.locktype = 'advisory' \
             AND l.granted AND l.classid::int8 = $1 AND l.objid::int8 = $2 AND l.objsubid = 1",
        )
        .bind((key >> 32) & 0xFFFF_FFFF)
        .bind(key & 0xFFFF_FFFF)
        .fetch_all(pool)
        .await
        .unwrap()
    }

    /// **One process holds a background job's lock at a time**: a second take is refused while it
    /// is held, renewing keeps it, and once it is released, or its handle dropped, the next take
    /// gets it.
    #[tokio::test]
    async fn a_background_job_lock_is_held_by_one_handle_at_a_time() {
        let db = dbos_test_support::test_database().await;
        let settings = Settings {
            application_name: Some("lock-app"),
            ..Settings::default()
        };
        let holder = PostgresSystemDatabase::from_pool(db.pool().await, &settings);
        let peer = PostgresSystemDatabase::from_pool(db.pool().await, &settings);
        let timeout = LOCK_IDLE_TIMEOUT;

        let mut held = holder
            .take_background_job_lock("lock_job", timeout)
            .await
            .unwrap()
            .expect("a free lock is granted");
        if skip_background_job_lock(&db) {
            return;
        }
        assert!(
            peer.take_background_job_lock("lock_job", timeout)
                .await
                .unwrap()
                .is_none(),
            "a held lock was granted twice"
        );
        // Another job's lock is its own.
        let other = peer
            .take_background_job_lock("other_job", timeout)
            .await
            .unwrap()
            .expect("a different job's lock is free");
        held.renew().await.expect("renewing a held lock failed");
        assert!(
            peer.take_background_job_lock("lock_job", timeout)
                .await
                .unwrap()
                .is_none()
        );
        held.release().await;
        let retaken = peer
            .take_background_job_lock("lock_job", timeout)
            .await
            .unwrap()
            .expect("a released lock is free");
        // Dropped unreleased, its rollback goes out as the connection returns to the pool.
        drop(retaken);
        let mut again = None;
        for _ in 0..50 {
            again = holder
                .take_background_job_lock("lock_job", timeout)
                .await
                .unwrap();
            if again.is_some() {
                break;
            }
            crate::rt::sleep(Duration::from_millis(20)).await;
        }
        assert!(again.is_some(), "a dropped lock was never freed");
        other.release().await;
    }

    /// **A holder that stops renewing loses the lock** once its idle timeout ends the session,
    /// and its next renewal fails, so a frozen process cannot keep it.
    #[tokio::test]
    async fn an_idle_background_job_lock_is_lost_to_its_timeout() {
        let db = dbos_test_support::test_database().await;
        if skip_background_job_lock(&db) {
            return;
        }
        let holder = PostgresSystemDatabase::from_pool(db.pool().await, &Settings::default());
        let peer = PostgresSystemDatabase::from_pool(db.pool().await, &Settings::default());
        let mut held = holder
            .take_background_job_lock("idle_job", Duration::from_millis(200))
            .await
            .unwrap()
            .expect("a free lock is granted");
        crate::rt::sleep(Duration::from_millis(700)).await;
        assert!(
            held.renew().await.is_err(),
            "renewing a lock whose session ended succeeded"
        );
        held.release().await;
        assert!(
            peer.take_background_job_lock("idle_job", Duration::from_secs(5))
                .await
                .unwrap()
                .is_some(),
            "the lock of an ended session was still held"
        );
    }

    /// **A held lock's idle session holds no snapshot**, even after many renewals, so it never
    /// holds back vacuum.
    #[tokio::test]
    async fn a_background_job_lock_session_holds_no_snapshot() {
        let db = dbos_test_support::test_database().await;
        if skip_background_job_lock(&db) {
            return;
        }
        let pool = db.pool().await;
        let sys = PostgresSystemDatabase::from_pool(pool.clone(), &Settings::default());
        let mut held = sys
            .take_background_job_lock("xmin_job", LOCK_IDLE_TIMEOUT)
            .await
            .unwrap()
            .expect("a free lock is granted");
        for _ in 0..8 {
            held.renew().await.unwrap();
        }
        let sessions = background_job_lock_sessions(&sys, &pool, "xmin_job").await;
        assert_eq!(
            sessions,
            [(None, Some("idle in transaction".to_owned()))],
            "the lock's session holds a snapshot"
        );
        held.release().await;
    }

    /// **A concurrent index build does not wait out a hold.** `CREATE INDEX CONCURRENTLY` waits
    /// for every transaction holding an older snapshot to end; the lock's transaction holds none.
    #[tokio::test]
    async fn a_concurrent_index_build_does_not_wait_on_a_background_job_lock() {
        let db = dbos_test_support::test_database().await;
        if skip_background_job_lock(&db) {
            return;
        }
        let pool = db.pool().await;
        let sys = PostgresSystemDatabase::from_pool(pool.clone(), &Settings::default());
        let mut conn = pool.acquire().await.unwrap();
        sqlx::raw_sql("SET statement_timeout = '10s'; CREATE TABLE cic_probe (id int)")
            .execute(&mut *conn)
            .await
            .unwrap();
        let mut held = sys
            .take_background_job_lock("cic_job", LOCK_IDLE_TIMEOUT)
            .await
            .unwrap()
            .expect("a free lock is granted");
        for _ in 0..8 {
            held.renew().await.unwrap();
        }
        let started = std::time::Instant::now();
        sqlx::raw_sql("CREATE INDEX CONCURRENTLY cic_probe_idx ON cic_probe (id)")
            .execute(&mut *conn)
            .await
            .unwrap();
        assert!(
            started.elapsed() < Duration::from_secs(3),
            "the index build waited {:?} on the lock",
            started.elapsed()
        );
        held.release().await;
        sqlx::raw_sql("DROP TABLE cic_probe; RESET statement_timeout")
            .execute(&mut *conn)
            .await
            .unwrap();
    }
}
