//! The system database surface, against real databases.

use dbos::sysdb::postgres::{Config, PostgresSystemDatabase, Settings};
use dbos::sysdb::retry::BackoffSettings;
use dbos::sysdb::types::{
    AppScope, AttributeUpdate, AwaitedOutcome, AwaitedStream, CHILD_START_FAILED, Change, Debounce,
    DebounceRequest, DequeueStop, Dequeued, EncodedValue, Fork, ForkOptions, ForkPoint,
    GetEventCaller, InitWorkflowCaller, InitWorkflowParent, Message, NewQueue, NewSchedule,
    NewWorkflow, OnExistingQueue, Outcome, OutcomeWrite, PollingConcurrency, QualifiedWorkflowName,
    QueueRecord, QueueUpdate, RateLimit, RenameBatching, RenameFrom, Rewind, RewindOptions,
    ScheduleFilter, ScheduleStatus, ScheduleUpdate, StepCaller, StepCodec, StepTiming, Timestamp,
    WorkflowDelay, WorkflowFilter, WorkflowIdReusePolicy, WorkflowState, WorkflowStatus, WrittenBy,
};
use dbos::sysdb::{
    BackendError, BackendErrorKind, DEFAULT_SCHEMA, Error, INTERNAL_QUEUE,
    PARTITIONED_DEQUEUE_BATCH_SIZE, PARTITIONED_DEQUEUE_SWEEP_CAP, PORTABLE_JSON, SystemDatabase,
};

use dbos_test_support as support;
use dbos_test_support::{Backend, GetWorkflow, owner_token, test_database};

fn workflow(id: &str) -> NewWorkflow<'_> {
    NewWorkflow {
        name: Some("checkout"),
        input: Some(r#"{"positionalArgs":[1],"namedArgs":{}}"#),
        serialization: Some(PORTABLE_JSON),
        executor_id: Some("local"),
        application_version: Some("v1"),
        ..NewWorkflow::new(id)
    }
}

/// A send's caller at `step_id` of `workflow_id`. The send checks ownership against the `owner` it
/// is given; only the record of a refusal presents this token, so the tests that need one build
/// the caller themselves.
fn sender(workflow_id: &str, step_id: i32) -> StepCaller<'_> {
    StepCaller {
        workflow_id,
        step_id,
        codec: &support::TestCodec,
        owner_xid: "",
    }
}

async fn sysdb() -> (PostgresSystemDatabase, support::TestDatabase) {
    let db = test_database().await;
    let pool = db.pool().await;
    (
        PostgresSystemDatabase::from_pool(pool, &Settings::default()),
        db,
    )
}

/// [`sysdb`] with settings of the test's own, such as a partitioned sweep's bounds at a size a test
/// can afford.
async fn sysdb_with(settings: &Settings<'_>) -> (PostgresSystemDatabase, support::TestDatabase) {
    let db = test_database().await;
    let pool = db.pool().await;
    (PostgresSystemDatabase::from_pool(pool, settings), db)
}

/// Batches of two partitions, so a sweep over three runs two batches.
fn two_per_batch() -> Settings<'static> {
    Settings {
        partition_batch_size: std::num::NonZeroUsize::new(2).unwrap(),
        ..Settings::default()
    }
}

/// A workflow round-trips through the database unchanged.
#[tokio::test]
async fn a_workflow_round_trips() {
    let (sys, _db) = sysdb().await;
    let written = sys
        .init_workflow(
            &workflow("wf-1"),
            None,
            WorkflowIdReusePolicy::ReturnExisting,
        )
        .await
        .expect("insert failed");
    assert_eq!(written.status, WorkflowState::Pending);
    assert_eq!(
        written.recovery_attempts, 1,
        "starting a workflow counts as an attempt; enqueueing would not",
    );
    assert!(written.should_execute);

    let read = sys
        .get_workflow("wf-1")
        .await
        .expect("read failed")
        .expect("the workflow should exist");
    assert_eq!(read.status, WorkflowState::Pending);
    assert_eq!(read.name.as_deref(), Some("checkout"));
    assert_eq!(read.serialization.as_deref(), Some(PORTABLE_JSON));
}

/// Payloads come back exactly as they went in.
///
/// This layer does not encode, decode, or validate them — that is what lets one workflow's
/// `rust_serde` bytes and another's `portable_json` share a table, and what a caller in another
/// language depends on.
#[tokio::test]
async fn payloads_are_stored_verbatim() {
    let (sys, _db) = sysdb().await;
    let mut r = workflow("wf-opaque");
    // Deliberately not valid JSON, to show nothing here parses it.
    r.input = Some("not json at all \u{1F600} '\"; --");
    sys.init_workflow(&r, None, WorkflowIdReusePolicy::ReturnExisting)
        .await
        .expect("insert failed");

    let read = sys.get_workflow("wf-opaque").await.unwrap().unwrap();
    assert_eq!(read.input.as_deref(), r.input);
}

/// A start stamps `created_at` and `updated_at` from the database clock, in the same transaction
/// as the input row: both at the transaction's start, and the input, through its column default,
/// when it is written, so never before them.
///
/// The retention sweep depends on it: it spares a payload only while its workflow's `created_at`
/// is no later than the payload's own stamp, so a `created_at` from a process clock running ahead
/// of the database would expose a live workflow's input to a peer's sweep.
#[tokio::test]
async fn a_start_stamps_its_row_and_input_from_the_database_clock() {
    let (sys, db) = sysdb().await;
    let pool = db.pool().await;
    sys.init_workflow(
        &workflow("wf-clock"),
        None,
        WorkflowIdReusePolicy::ReturnExisting,
    )
    .await
    .unwrap();

    let (created_at, updated_at, input_stamp): (i64, i64, i64) = sqlx::query_as(
        r#"SELECT s.created_at, s.updated_at, i.retention_timestamp
           FROM "dbos"."workflow_status" s
           JOIN "dbos"."workflow_input" i ON i.workflow_uuid = s.workflow_uuid
           WHERE s.workflow_uuid = $1"#,
    )
    .bind("wf-clock")
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(
        updated_at, created_at,
        "updated_at should be created_at's instant"
    );
    assert!(
        created_at <= input_stamp,
        "the input is stamped at {input_stamp}, before its workflow's created_at {created_at}"
    );
}

/// An unknown id reads as absent rather than erroring.
#[tokio::test]
async fn a_missing_workflow_reads_as_none() {
    let (sys, _db) = sysdb().await;
    assert!(sys.get_workflow("nobody-here").await.unwrap().is_none());
}

/// A row another SDK wrote with `''` for an absent class or config is the same workflow as one
/// submitted with neither, not a conflict; a real class still conflicts.
#[tokio::test]
async fn a_stored_empty_class_or_config_is_absent_when_resubmitting() {
    let (sys, db) = sysdb().await;
    sys.init_workflow(
        &workflow("wf-blank"),
        None,
        WorkflowIdReusePolicy::ReturnExisting,
    )
    .await
    .unwrap();
    let mut conn = db.admin_connection().await;
    sqlx::query(sqlx::AssertSqlSafe(
        "UPDATE dbos.workflow_status SET class_name = '', config_name = '' \
         WHERE workflow_uuid = 'wf-blank'",
    ))
    .execute(&mut conn)
    .await
    .unwrap();

    sys.init_workflow(
        &workflow("wf-blank"),
        None,
        WorkflowIdReusePolicy::ReturnExisting,
    )
    .await
    .expect("an empty class and config are absent");

    let classed = NewWorkflow {
        class_name: Some("Checkout"),
        ..workflow("wf-blank")
    };
    assert!(matches!(
        sys.init_workflow(&classed, None, WorkflowIdReusePolicy::ReturnExisting)
            .await,
        Err(Error::ConflictingWorkflow { .. })
    ));
}

/// Inserting the same id twice leaves the first row alone.
///
/// A retried enqueue must not reset a workflow that is already running or finished, so the
/// second insert reports what is actually stored rather than what it tried to store.
#[tokio::test]
async fn resubmitting_reconciles_and_a_different_function_is_rejected() {
    let (sys, _db) = sysdb().await;
    sys.init_workflow(
        &workflow("wf-dup"),
        None,
        WorkflowIdReusePolicy::ReturnExisting,
    )
    .await
    .unwrap();

    // The same id running a different function is a programming error, not a race.
    let mut different = workflow("wf-dup");
    different.name = Some("a-different-function");
    let err = sys
        .init_workflow(&different, None, WorkflowIdReusePolicy::ReturnExisting)
        .await
        .expect_err("a different function under the same id should be rejected");
    assert!(
        matches!(err, Error::ConflictingWorkflow { .. }),
        "expected a conflict, got {err:?}",
    );

    // Re-submitting the same workflow is fine, and the original row stands.
    let again = sys
        .init_workflow(
            &workflow("wf-dup"),
            None,
            WorkflowIdReusePolicy::ReturnExisting,
        )
        .await
        .expect("re-submitting the same workflow should succeed");
    assert_eq!(again.status, WorkflowState::Pending);
    let read = sys.get_workflow("wf-dup").await.unwrap().unwrap();
    assert_eq!(read.app_version.as_deref(), Some("v1"));
}

/// A fresh start counts one attempt, and submitting it again counts none, or a client retrying
/// its own start would burn through the dead-letter budget. Only a dequeue's claim counts more.
#[tokio::test]
async fn a_resubmission_counts_no_attempt() {
    let (sys, _db) = sysdb().await;
    let r = workflow("wf-attempts");

    let first = sys
        .init_workflow(&r, None, WorkflowIdReusePolicy::ReturnExisting)
        .await
        .unwrap();
    assert_eq!(first.recovery_attempts, 1);

    let plain = sys
        .init_workflow(&r, None, WorkflowIdReusePolicy::ReturnExisting)
        .await
        .unwrap();
    assert_eq!(
        plain.recovery_attempts, 1,
        "a re-submission is not an attempt"
    );
}

/// The initial status follows from the queue and the delay, and is not the caller's to choose.
///
/// A caller that could name the status could enqueue a workflow as `SUCCESS` and have it never
/// run.
#[tokio::test]
async fn the_initial_status_is_derived_from_the_queue_and_delay() {
    let (sys, _db) = sysdb().await;
    let cases = [
        (None, None, WorkflowState::Pending),
        (Some("orders"), None, WorkflowState::Enqueued),
        (
            Some("orders"),
            Some(std::time::Duration::from_secs(5)),
            WorkflowState::Delayed,
        ),
        // A delay without a queue is still PENDING: nothing dequeues it, so nothing waits.
        (
            None,
            Some(std::time::Duration::from_secs(5)),
            WorkflowState::Pending,
        ),
    ];
    for (index, (queue, delay, expected)) in cases.into_iter().enumerate() {
        // The id has to outlive the borrow: `NewWorkflow` holds `&str`.
        let id = format!("wf-status-{index}");
        let wf = NewWorkflow {
            queue_name: queue,
            delay,
            ..workflow(&id)
        };
        assert_eq!(
            wf.initial_status(),
            expected,
            "case {index} derived wrongly"
        );
        let init = sys
            .init_workflow(&wf, None, WorkflowIdReusePolicy::ReturnExisting)
            .await
            .unwrap();
        assert_eq!(init.status, expected, "case {index} stored wrongly");
    }
}

/// A queued workflow does not accrue attempts, because it is not running.
#[tokio::test]
async fn queued_workflows_do_not_accrue_attempts() {
    let (sys, _db) = sysdb().await;
    let mut r = workflow("wf-queued");
    r.queue_name = Some("orders");

    let first = sys
        .init_workflow(&r, None, WorkflowIdReusePolicy::ReturnExisting)
        .await
        .unwrap();
    assert_eq!(first.recovery_attempts, 0, "enqueueing is not an attempt");

    let again = sys
        .init_workflow(&r, None, WorkflowIdReusePolicy::ReturnExisting)
        .await
        .unwrap();
    assert_eq!(again.recovery_attempts, 0, "nor is enqueueing it again");
}

/// **Dead-lettering parks a workflow**, clearing its owner but keeping its queue, but only a
/// `PENDING` row with at least the attempts its caller read: a row a resume reset meanwhile is
/// left alone.
///
/// The limit is what stops a workflow that crashes its executor from taking down every executor
/// in turn. Parking is deliberate rather than an error state: the row stays, and can be resumed
/// once whatever made it fail is fixed.
#[tokio::test]
async fn dead_lettering_parks_a_pending_workflow_with_enough_attempts() {
    let (sys, db) = sysdb().await;
    sys.init_workflow(
        &workflow("wf-dlq"),
        None,
        WorkflowIdReusePolicy::ReturnExisting,
    )
    .await
    .unwrap();
    sqlx::query(
        r#"UPDATE "dbos"."workflow_status" SET recovery_attempts = 5, queue_name = 'q'
           WHERE workflow_uuid = 'wf-dlq'"#,
    )
    .execute(&db.pool().await)
    .await
    .unwrap();

    assert!(
        sys.dead_letter_workflows(&["wf-dlq"], 6)
            .await
            .unwrap()
            .is_empty(),
        "fewer attempts than the caller read: reset since, so left alone"
    );
    assert_eq!(
        sys.dead_letter_workflows(&["wf-dlq"], 5).await.unwrap(),
        ["wf-dlq"]
    );
    let read = sys.get_workflow("wf-dlq").await.unwrap().unwrap();
    assert_eq!(read.status, WorkflowState::MaxRecoveryAttemptsExceeded);
    assert_eq!(
        read.queue_name.as_deref(),
        Some("q"),
        "parking keeps the queue, for a later resume"
    );
    assert_eq!(read.owner_xid, None, "and the owner");
    assert!(
        sys.dead_letter_workflows(&["wf-dlq"], 5)
            .await
            .unwrap()
            .is_empty(),
        "a parked row is not PENDING, so it doesn't move again"
    );
}

/// **The dequeue claim is what counts against the recovery budget.**
///
/// Recovery re-enqueues rather than re-invoking, so this transition is the one every recovered
/// workflow makes; if the claim did not count, `recovery_attempts` would never move for a queued
/// workflow at all: no later write counts it.
#[tokio::test]
async fn the_dequeue_claim_counts_an_attempt() {
    let (sys, _db) = sysdb().await;
    sys.upsert_queue(&NewQueue::new("counted"), OnExistingQueue::Update)
        .await
        .unwrap();
    let enqueued = sys
        .init_workflow(
            &NewWorkflow {
                queue_name: Some("counted"),
                ..workflow("wf-counted")
            },
            None,
            WorkflowIdReusePolicy::ReturnExisting,
        )
        .await
        .expect("enqueue failed");
    assert_eq!(
        enqueued.recovery_attempts, 0,
        "enqueueing is not an attempt: nothing has run yet",
    );

    let queue = sys.get_queue("counted").await.unwrap().unwrap();
    let claimed = sys
        .start_queued_workflows(&queue, "local", "v1", "claim", None, 0, 0)
        .await
        .unwrap()
        .started();
    assert_eq!(claimed, ["wf-counted"]);

    let row = sys.get_workflow("wf-counted").await.unwrap().unwrap();
    assert_eq!(row.status, WorkflowState::Pending);
    assert_eq!(
        row.recovery_attempts, 1,
        "the claim that starts the workflow is the attempt",
    );
}

/// A claim that flips nothing charges nothing, which the `ENQUEUED` guard gives for free.
#[tokio::test]
async fn a_claim_that_wins_nothing_counts_nothing() {
    let (sys, _db) = sysdb().await;
    sys.upsert_queue(&NewQueue::new("raced"), OnExistingQueue::Update)
        .await
        .unwrap();
    sys.init_workflow(
        &NewWorkflow {
            queue_name: Some("raced"),
            ..workflow("wf-raced")
        },
        None,
        WorkflowIdReusePolicy::ReturnExisting,
    )
    .await
    .unwrap();
    let queue = sys.get_queue("raced").await.unwrap().unwrap();

    let winner = sys
        .start_queued_workflows(&queue, "winner", "v1", "claim", None, 0, 0)
        .await
        .unwrap()
        .started();
    assert_eq!(winner, ["wf-raced"]);
    // The row is `PENDING` now, so the loser's guard matches nothing.
    let loser = sys
        .start_queued_workflows(&queue, "loser", "v1", "claim", None, 0, 0)
        .await
        .unwrap()
        .started();
    assert!(loser.is_empty(), "the second claim should have won nothing");

    let row = sys.get_workflow("wf-raced").await.unwrap().unwrap();
    assert_eq!(
        row.recovery_attempts, 1,
        "a claim that ran nothing must not spend the budget",
    );
}

/// Re-enqueue and re-dequeue is what recovery looks like, and enough of it parks the workflow.
///
/// The end of the path this counting exists for: without it the loop below runs forever with
/// `recovery_attempts` stuck at zero, and `MAX_RECOVERY_ATTEMPTS_EXCEEDED` is unreachable.
#[tokio::test]
async fn repeated_recoveries_through_the_queue_park_the_workflow() {
    let (sys, _db) = sysdb().await;
    sys.upsert_queue(&NewQueue::new("parking"), OnExistingQueue::Update)
        .await
        .unwrap();
    let queued = NewWorkflow {
        queue_name: Some("parking"),
        ..workflow("wf-parked")
    };
    sys.init_workflow(&queued, None, WorkflowIdReusePolicy::ReturnExisting)
        .await
        .unwrap();
    let queue = sys.get_queue("parking").await.unwrap().unwrap();

    // A limit of one permits one recovery past the first dispatch (the check is
    // `recovery_attempts > limit + 1`), so the third claim is the one too many.
    const LIMIT: i64 = 1;
    let mut parked = false;
    for _ in 0..5 {
        let claimed = sys
            .start_queued_workflows(&queue, "local", "v1", "claim", None, 0, 0)
            .await
            .unwrap()
            .started();
        if claimed.is_empty() {
            break;
        }
        // What the dispatch does next: read the attempt the claim counted, and park the row
        // once it is past the limit.
        let attempts = sys
            .get_workflow("wf-parked")
            .await
            .unwrap()
            .unwrap()
            .recovery_attempts;
        if attempts > LIMIT + 1 {
            parked = !sys
                .dead_letter_workflows(&["wf-parked"], attempts)
                .await
                .unwrap()
                .is_empty();
            break;
        }
        // And what recovery does to a row whose executor is gone.
        sys.reenqueue_for_recovery(&["local"], Some("v1"), INTERNAL_QUEUE)
            .await
            .unwrap();
    }

    assert!(parked, "the workflow should have been parked");
    let read = sys.get_workflow("wf-parked").await.unwrap().unwrap();
    assert_eq!(read.status, WorkflowState::MaxRecoveryAttemptsExceeded);
    assert_eq!(read.recovery_attempts, LIMIT + 2);
}

/// **A start runs a workflow only if it created the row**, by this call or by an earlier attempt
/// of it. Any other start joins, whatever has become of the row: one whose owner a cancel or a
/// timeout cleared is still not a new caller's to run again.
///
/// `executor_id` cannot decide this, since it defaults to `"local"` and so collides between
/// processes on one machine. The creator token is per call, so two calls here are two callers
/// without saying so.
#[tokio::test]
async fn only_the_creator_runs_the_workflow() {
    let (sys, db) = sysdb().await;
    let r = workflow("wf-owned");

    let first = sys
        .init_workflow(&r, None, WorkflowIdReusePolicy::ReturnExisting)
        .await
        .unwrap();
    assert!(first.should_execute);

    let mut other = workflow("wf-owned");
    other.input = Some(r#"{"positionalArgs":[2],"namedArgs":{}}"#);
    let second = sys
        .init_workflow(&other, None, WorkflowIdReusePolicy::ReturnExisting)
        .await
        .unwrap();
    assert!(
        !second.should_execute,
        "another caller created this workflow, so running it would be a second execution",
    );

    // A row with no owner, as a cancel or a timeout leaves it.
    sqlx::query(
        r#"UPDATE "dbos"."workflow_status" SET owner_xid = NULL WHERE workflow_uuid = 'wf-owned'"#,
    )
    .execute(&db.pool().await)
    .await
    .unwrap();
    let third = sys
        .init_workflow(&other, None, WorkflowIdReusePolicy::ReturnExisting)
        .await
        .unwrap();
    assert!(!third.should_execute, "an ownerless row is still not ours");
    assert_eq!(
        sys.get_workflow("wf-owned").await.unwrap().unwrap().input,
        r.input.map(str::to_owned),
        "a start that joins leaves the row's input alone"
    );
}

/// **The tokens a start writes.** A row inserted `PENDING` is created and owned by the same
/// token, the one `init_workflow` returns; a queued or delayed one is created by it and owned by
/// nobody until a claim. A start that finds the row changes neither.
#[tokio::test]
async fn a_start_writes_its_creator_token_and_owns_only_a_pending_row() {
    let (sys, db) = sysdb().await;
    let pool = db.pool().await;
    let tokens = |id: &'static str| {
        let pool = pool.clone();
        async move {
            sqlx::query_as::<_, (Option<String>, Option<String>)>(
                r#"SELECT creator_xid, owner_xid FROM "dbos"."workflow_status"
                   WHERE workflow_uuid = $1"#,
            )
            .bind(id)
            .fetch_one(&pool)
            .await
            .unwrap()
        }
    };

    let started = sys
        .init_workflow(
            &workflow("wf-tokens"),
            None,
            WorkflowIdReusePolicy::ReturnExisting,
        )
        .await
        .unwrap();
    assert_eq!(
        tokens("wf-tokens").await,
        (
            Some(started.creator_xid.clone()),
            Some(started.creator_xid.clone())
        )
    );
    let joined = sys
        .init_workflow(
            &workflow("wf-tokens"),
            None,
            WorkflowIdReusePolicy::ReturnExisting,
        )
        .await
        .unwrap();
    assert_ne!(joined.creator_xid, started.creator_xid);
    assert_eq!(
        tokens("wf-tokens").await,
        (Some(started.creator_xid.clone()), Some(started.creator_xid)),
        "a start that finds the row changes neither token"
    );

    let enqueued = sys
        .init_workflow(
            &NewWorkflow {
                queue_name: Some("orders"),
                ..workflow("wf-tokens-queued")
            },
            None,
            WorkflowIdReusePolicy::ReturnExisting,
        )
        .await
        .unwrap();
    assert_eq!(
        tokens("wf-tokens-queued").await,
        (Some(enqueued.creator_xid), None)
    );
}

/// The first writer decides the payload format, and later attempts are told what it is.
#[tokio::test]
async fn the_stored_serialization_is_reported_back() {
    let (sys, _db) = sysdb().await;
    sys.init_workflow(
        &workflow("wf-fmt"),
        None,
        WorkflowIdReusePolicy::ReturnExisting,
    )
    .await
    .unwrap();

    let mut later = workflow("wf-fmt");
    later.serialization = Some("rust_serde");
    let outcome = sys
        .init_workflow(&later, None, WorkflowIdReusePolicy::ReturnExisting)
        .await
        .unwrap();

    assert_eq!(
        outcome.serialization.as_deref(),
        Some(PORTABLE_JSON),
        "the stored format wins; the payloads already there are in it",
    );
}

/// A caller that supplies no owner still gets one, and still owns what it created.
///
/// The identity has to exist for the guard to mean anything — without one, every attempt would
/// look like it belonged to nobody, and a second executor would happily run a workflow the
/// first is already running.
#[tokio::test]
async fn an_owner_is_generated_when_none_is_supplied() {
    let (sys, _db) = sysdb().await;
    let r = workflow("wf-auto-owner");

    let first = sys
        .init_workflow(&r, None, WorkflowIdReusePolicy::ReturnExisting)
        .await
        .unwrap();
    assert!(first.should_execute, "the creator owns what it created");

    // A second attempt generates a different identity, so it must not execute.
    let second = sys
        .init_workflow(&r, None, WorkflowIdReusePolicy::ReturnExisting)
        .await
        .unwrap();
    assert!(
        !second.should_execute,
        "a fresh attempt with a new identity must not claim a workflow someone else holds",
    );
}

/// Every field a caller can set is written, and comes back on the row.
///
/// [`NewWorkflow`] has 24 fields and most tests set a handful. Without this, a field could be
/// dropped from the `INSERT` and nothing would notice.
#[tokio::test]
async fn every_settable_field_round_trips() {
    let (sys, db) = sysdb().await;
    let written = NewWorkflow {
        class_name: Some("Checkout"),
        config_name: Some("primary"),
        queue_name: Some("orders"),
        deduplication_id: Some("dedup-key"),
        priority: 7,
        queue_partition_key: Some("eu-west"),
        delay: Some(std::time::Duration::from_secs(60)),
        is_debounced: true,
        debounce_timeout: Some(std::time::Duration::from_secs(120)),
        timeout: Some(std::time::Duration::from_secs(30)),
        deadline: Some(Timestamp::from_epoch_ms(1_700_000_030_000)),
        application_id: Some("app-1"),
        authenticated_user: Some("alice"),
        authenticated_roles: vec!["admin", "auditor"],
        assumed_role: Some("admin"),
        schedule_name: Some("nightly"),
        attributes: Some(r#"{"tenant": "acme"}"#),
        ..workflow("wf-all-fields")
    };
    // `parent_workflow_id` is the one settable column that is not on `NewWorkflow`: it belongs to
    // the start that records it, so it arrives with the caller and is asserted below like the
    // rest.
    sys.init_workflow(
        &workflow("wf-parent"),
        None,
        WorkflowIdReusePolicy::ReturnExisting,
    )
    .await
    .expect("the parent could not be created");
    let before = db_now_ms(&db).await;
    let init = sys
        .init_workflow(
            &written,
            Some(InitWorkflowParent::Caller(InitWorkflowCaller {
                parent_workflow_id: "wf-parent",
                step_id: 0,
                step_name: "checkout",
                started_at: Timestamp::now(),
                owner_xid: &owner_token(&sys, "wf-parent").await,
                codec: &support::TestCodec,
                deduplication_joins: false,
            })),
            WorkflowIdReusePolicy::ReturnExisting,
        )
        .await
        .expect("insert failed");

    // A queue plus a delay is DELAYED — derived here, not offered by the caller.
    assert_eq!(init.status, WorkflowState::Delayed);
    assert_eq!(init.deadline, written.deadline);

    let read = sys.get_workflow("wf-all-fields").await.unwrap().unwrap();

    assert_eq!(read.workflow_id, "wf-all-fields");
    assert_eq!(read.name.as_deref(), written.name);
    assert_eq!(read.class_name.as_deref(), written.class_name);
    assert_eq!(read.config_name.as_deref(), written.config_name);
    assert_eq!(read.input.as_deref(), written.input);
    assert_eq!(read.serialization.as_deref(), written.serialization);
    assert_eq!(read.queue_name.as_deref(), written.queue_name);
    assert_eq!(read.deduplication_id.as_deref(), written.deduplication_id);
    assert_eq!(read.priority, written.priority);
    assert_eq!(
        read.queue_partition_key.as_deref(),
        written.queue_partition_key
    );
    assert!(read.is_debounced);
    // Both durations come back as instants on one reading of the database clock.
    let debounce_deadline = read
        .debounce_deadline
        .expect("a debounce deadline")
        .as_epoch_ms();
    assert_eq!(
        debounce_deadline - read.delay_until.expect("a delay").as_epoch_ms(),
        60_000
    );
    assert_eq!(read.timeout, written.timeout);
    assert_eq!(read.deadline, written.deadline);
    assert_eq!(read.executor_id.as_deref(), written.executor_id);
    assert_eq!(read.app_version.as_deref(), written.application_version);
    assert_eq!(read.app_id.as_deref(), written.application_id);
    assert_eq!(
        read.authenticated_user.as_deref(),
        written.authenticated_user
    );
    // The roles round-trip as a list: the JSON encoding is this layer's, not the caller's.
    assert_eq!(read.authenticated_roles, written.authenticated_roles);
    assert_eq!(read.assumed_role.as_deref(), written.assumed_role);
    assert_eq!(read.parent_workflow_id.as_deref(), Some("wf-parent"));
    assert_eq!(read.schedule_name.as_deref(), written.schedule_name);
    // `jsonb` normalises whitespace, so compare the parsed shape rather than the text.
    assert!(
        read.attributes
            .as_deref()
            .unwrap_or_default()
            .contains("acme"),
        "attributes should survive, got {:?}",
        read.attributes,
    );

    // The delay is a duration in, an instant out, stamped against the database clock.
    let delay_until = read.delay_until.expect("a delay should have been stamped");
    let offset = delay_until.as_epoch_ms() - before;
    assert!(
        (60_000..70_000).contains(&offset),
        "delay_until should be ~60s after the insert on the database clock, was {offset}ms",
    );

    // Columns the caller cannot set, and which creation must therefore leave alone.
    assert_eq!(read.output, None);
    assert_eq!(read.error, None);
    assert_eq!(read.started_at, None);
    assert_eq!(read.completed_at, None);
    assert_eq!(read.forked_from, None);
    assert!(!read.was_forked_from);
    // Not on the record: the rate limiter's own bookkeeping.
    let rate_limited: bool = sqlx::query_scalar(
        "SELECT rate_limited FROM dbos.workflow_status WHERE workflow_uuid = 'wf-all-fields'",
    )
    .fetch_one(&db.pool().await)
    .await
    .unwrap();
    assert!(!rate_limited);
    assert!(
        read.owner_xid.is_none(),
        "a delayed workflow is owned by nobody until a claim"
    );
    assert!(read.created_at.as_epoch_ms() >= before);
    assert_eq!(read.created_at, read.updated_at);
}

/// The first outcome wins; a later one is reported as lost rather than applied.
///
/// Two executors can believe they own the same workflow, one having recovered it from the
/// other. Whichever finishes second must not overwrite the first result.
#[tokio::test]
async fn only_the_first_outcome_is_recorded() {
    let (sys, _db) = sysdb().await;
    sys.init_workflow(
        &workflow("wf-race"),
        None,
        WorkflowIdReusePolicy::ReturnExisting,
    )
    .await
    .unwrap();
    let owner = owner_token(&sys, "wf-race").await;

    let first = sys
        .record_workflow_outcome("wf-race", Outcome::Output(Some("\"winner\"")), &owner)
        .await
        .expect("the first write should succeed");
    assert_eq!(first, OutcomeWrite::Recorded);

    let second = sys
        .record_workflow_outcome("wf-race", Outcome::Error("\"loser\""), &owner)
        .await
        .expect("the second write should not error");
    assert_eq!(
        second,
        OutcomeWrite::AlreadyFinished,
        "the loser should learn it lost",
    );

    let read = sys.get_workflow("wf-race").await.unwrap().unwrap();
    assert_eq!(read.status, WorkflowState::Success);
    assert_eq!(read.output.as_deref(), Some("\"winner\""));
    assert_eq!(read.error, None, "the loser's error must not have landed");
    assert!(read.completed_at.is_some(), "completion should be stamped");
}

/// Recording an outcome for a workflow that does not exist reports the loss, not an error.
#[tokio::test]
async fn recording_an_outcome_for_a_missing_workflow_is_not_an_error() {
    let (sys, _db) = sysdb().await;
    let result = sys
        .record_workflow_outcome("never-existed", Outcome::Output(None), "any-execution")
        .await
        .expect("a missing row should not be an error");
    assert_eq!(result, OutcomeWrite::AlreadyFinished);
}

// ==================== await_workflow_result ====================

/// A brisk poll: these tests are about what a wait returns, not how often it looks.
const BRISK_POLL: std::time::Duration = std::time::Duration::from_millis(50);
/// Long enough to prove a wait is waiting, short enough not to pad the suite.
const BRIEFLY: std::time::Duration = std::time::Duration::from_millis(300);

/// Both outcomes a run can record come back as values, the failure included.
#[tokio::test]
async fn an_await_returns_a_recorded_outcome() {
    let (sys, _db) = sysdb().await;
    for id in ["wf-ok", "wf-bad"] {
        sys.init_workflow(&workflow(id), None, WorkflowIdReusePolicy::ReturnExisting)
            .await
            .unwrap();
    }

    sys.record_workflow_outcome(
        "wf-ok",
        Outcome::Output(Some("\"done\"")),
        &owner_token(&sys, "wf-ok").await,
    )
    .await
    .unwrap();
    assert_eq!(
        sys.await_workflow_result("wf-ok", BRISK_POLL, false)
            .await
            .unwrap(),
        AwaitedOutcome::Succeeded {
            output: Some("\"done\"".to_owned()),
            // Stamped by `init_workflow` from the workflow's own input encoding.
            serialization: Some(PORTABLE_JSON.to_owned()),
        }
    );

    // Not raised: this layer does not deserialize payloads, so a failure is data like any other.
    sys.record_workflow_outcome(
        "wf-bad",
        Outcome::Error("\"boom\""),
        &owner_token(&sys, "wf-bad").await,
    )
    .await
    .unwrap();
    assert_eq!(
        sys.await_workflow_result("wf-bad", BRISK_POLL, false)
            .await
            .unwrap(),
        AwaitedOutcome::Failed {
            error: "\"boom\"".to_owned(),
            serialization: Some(PORTABLE_JSON.to_owned()),
        }
    );
}

/// A void return is a success, not an absent result.
#[tokio::test]
async fn an_await_reports_a_void_return_as_a_success() {
    let (sys, _db) = sysdb().await;
    sys.init_workflow(
        &workflow("wf-void"),
        None,
        WorkflowIdReusePolicy::ReturnExisting,
    )
    .await
    .unwrap();
    sys.record_workflow_outcome(
        "wf-void",
        Outcome::Output(None),
        &owner_token(&sys, "wf-void").await,
    )
    .await
    .unwrap();

    assert!(matches!(
        sys.await_workflow_result("wf-void", BRISK_POLL, false)
            .await
            .unwrap(),
        AwaitedOutcome::Succeeded { output: None, .. }
    ));
}

/// A workflow still running is waited on, and the wait ends when the outcome lands.
#[tokio::test]
async fn an_await_waits_for_a_workflow_that_has_not_finished() {
    let (sys, db) = sysdb().await;
    sys.init_workflow(
        &workflow("wf-slow"),
        None,
        WorkflowIdReusePolicy::ReturnExisting,
    )
    .await
    .unwrap();

    // Recorded by another handle, as the awaiting process never is the running one.
    let finisher = PostgresSystemDatabase::from_pool(db.pool().await, &Settings::default());
    let finishing = tokio::spawn(async move {
        tokio::time::sleep(std::time::Duration::from_millis(400)).await;
        finisher
            .record_workflow_outcome(
                "wf-slow",
                Outcome::Output(Some("\"late\"")),
                &owner_token(&finisher, "wf-slow").await,
            )
            .await
            .unwrap();
    });

    let started = std::time::Instant::now();
    let settled = sys
        .await_workflow_result("wf-slow", BRISK_POLL, false)
        .await
        .unwrap();
    let waited = started.elapsed();
    finishing.await.unwrap();

    assert_eq!(
        settled,
        AwaitedOutcome::Succeeded {
            output: Some("\"late\"".to_owned()),
            serialization: Some(PORTABLE_JSON.to_owned()),
        }
    );
    assert!(
        waited >= BRIEFLY,
        "it cannot have read an outcome that had not been recorded"
    );
    assert!(
        waited < std::time::Duration::from_secs(5),
        "waited {waited:?}"
    );
}

/// A cap of one must not starve the waiters it is not currently admitting.
///
/// The whole design of the polling cap rests on a permit covering the *query* and never the wait.
/// Held across the interval sleep instead, one waiter on a workflow that never finishes would hold
/// the only permit for the life of the process, and every other waiter would block behind it — not
/// slowly, but forever.
///
/// The never-finishing waiter is the point, and it is what makes this a mutation test: hoisting
/// the permit out of the retried region must fail here. A variant where every workflow finishes
/// would not catch it — a permit held across the wait survives that comfortably, the waiters
/// merely serialising as each answer arrives.
#[tokio::test]
async fn a_waiter_that_never_finishes_does_not_starve_the_others() {
    let db = test_database().await;
    let sys = std::sync::Arc::new(PostgresSystemDatabase::from_pool(
        db.pool().await,
        &Settings {
            polling_concurrency: PollingConcurrency::AtMost(std::num::NonZeroU32::MIN),
            ..Settings::default()
        },
    ));

    const OTHERS: usize = 4;
    let ids: Vec<String> = (0..OTHERS).map(|i| format!("wf-capped-{i}")).collect();
    for id in std::iter::once(&"wf-never".to_owned()).chain(ids.iter()) {
        sys.init_workflow(&workflow(id), None, WorkflowIdReusePolicy::ReturnExisting)
            .await
            .unwrap();
    }

    // First, and given a head start, so it is the one holding the permit if the permit is held.
    let forever = {
        let sys = std::sync::Arc::clone(&sys);
        tokio::spawn(async move {
            sys.await_workflow_result("wf-never", BRISK_POLL, false)
                .await
        })
    };
    tokio::time::sleep(BRIEFLY).await;

    let waiting: Vec<_> = ids
        .iter()
        .map(|id| {
            let (sys, id) = (std::sync::Arc::clone(&sys), id.clone());
            tokio::spawn(async move { sys.await_workflow_result(&id, BRISK_POLL, false).await })
        })
        .collect();
    tokio::time::sleep(BRIEFLY).await;

    let finisher = PostgresSystemDatabase::from_pool(db.pool().await, &Settings::default());
    for id in &ids {
        finisher
            .record_workflow_outcome(
                id,
                Outcome::Output(Some("\"done\"")),
                &owner_token(&finisher, id).await,
            )
            .await
            .unwrap();
    }

    for (id, handle) in ids.iter().zip(waiting) {
        let settled = tokio::time::timeout(std::time::Duration::from_secs(20), handle)
            .await
            .unwrap_or_else(|_| panic!("{id} starved: a permit is being held across a wait"))
            .unwrap()
            .unwrap();
        assert_eq!(
            settled,
            AwaitedOutcome::Succeeded {
                output: Some("\"done\"".to_owned()),
                serialization: Some(PORTABLE_JSON.to_owned()),
            }
        );
    }

    // Still waiting, as it should be, and dropped rather than awaited.
    assert!(!forever.is_finished());
    forever.abort();
}

/// A wait on a closed handle reports rather than hanging, including one parked on a polling permit.
///
/// Run at a cap of one with the permit held by the waiter itself. Closing the pool is enough on its
/// own: every in-flight poll then fails for good and releases its permit, so the limiter needs
/// no close of its own.
#[tokio::test]
async fn a_wait_on_a_closed_handle_reports_rather_than_hanging() {
    let db = test_database().await;
    // One permit, and it is held by the waiter below, so the second wait can only be ended by the
    // close itself.
    let sys = std::sync::Arc::new(PostgresSystemDatabase::from_pool(
        db.pool().await,
        &Settings {
            polling_concurrency: PollingConcurrency::AtMost(std::num::NonZeroU32::MIN),
            ..Settings::default()
        },
    ));
    sys.init_workflow(
        &workflow("wf-closing"),
        None,
        WorkflowIdReusePolicy::ReturnExisting,
    )
    .await
    .unwrap();

    let waiting = {
        let sys = std::sync::Arc::clone(&sys);
        tokio::spawn(async move {
            sys.await_workflow_result("wf-closing", BRISK_POLL, false)
                .await
                .map(|_| ())
        })
    };
    // Parked rather than not yet scheduled.
    tokio::time::sleep(BRIEFLY).await;

    sys.close().await;
    let ended = tokio::time::timeout(std::time::Duration::from_secs(20), waiting)
        .await
        .expect("closing the handle left a waiter parked")
        .unwrap();
    assert!(
        ended.is_err(),
        "a wait on a closed handle must report rather than succeed"
    );
}

/// Cancellation is a terminal state no run reports, and it is a value rather than an error.
///
/// Reporting it as `Error::WorkflowCancelled` would say the *waiter* had been cancelled, not the
/// awaited workflow.
#[tokio::test]
async fn an_await_reports_a_cancelled_workflow_as_cancelled() {
    let (sys, _db) = sysdb().await;
    sys.init_workflow(
        &workflow("wf-doomed"),
        None,
        WorkflowIdReusePolicy::ReturnExisting,
    )
    .await
    .unwrap();
    sys.cancel_workflows(&["wf-doomed"], false, None, None)
        .await
        .unwrap();

    assert_eq!(
        sys.await_workflow_result("wf-doomed", BRISK_POLL, false)
            .await
            .unwrap(),
        AwaitedOutcome::Cancelled
    );
}

/// A parked workflow ends the wait too, carrying the attempt count.
///
/// It would otherwise be waited on forever: `MAX_RECOVERY_ATTEMPTS_EXCEEDED` is not terminal — the
/// workflow can still be resumed — but nothing is running to produce an outcome.
#[tokio::test]
async fn an_await_reports_a_parked_workflow_rather_than_waiting_for_it() {
    let (sys, db) = sysdb().await;
    sys.init_workflow(
        &workflow("wf-parked"),
        None,
        WorkflowIdReusePolicy::ReturnExisting,
    )
    .await
    .unwrap();
    sqlx::query(
        r#"UPDATE "dbos"."workflow_status" SET recovery_attempts = 4
           WHERE workflow_uuid = 'wf-parked'"#,
    )
    .execute(&db.pool().await)
    .await
    .unwrap();
    sys.dead_letter_workflows(&["wf-parked"], 4).await.unwrap();

    let settled = sys
        .await_workflow_result("wf-parked", BRISK_POLL, false)
        .await
        .unwrap();
    let AwaitedOutcome::Parked { recovery_attempts } = settled else {
        panic!("expected a parked workflow, got {settled:?}");
    };
    assert!(
        recovery_attempts > 2,
        "the count that passed the limit, got {recovery_attempts}"
    );
}

/// An absent row is waited through, unless the caller says it has already seen it.
///
/// By default a row that is not there is one that has not been inserted yet, so the wait is for it
/// to appear. `fail_if_missing` is the park-and-adopt caller saying it
/// inserted or read this row itself, which makes an absence a delete and polling on pointless.
#[tokio::test]
async fn an_absent_row_is_waited_through_unless_the_caller_says_otherwise() {
    let (sys, db) = sysdb().await;

    let err = sys
        .await_workflow_result("never-existed", BRISK_POLL, true)
        .await
        .expect_err("a caller that has seen the row is told it is gone");
    assert!(
        matches!(err, Error::NonExistentWorkflow { ref workflow_ids } if workflow_ids == &["never-existed"]),
        "got {err:?}"
    );

    // Enqueued by another process, after this one has already started waiting for it.
    let inserting = tokio::spawn({
        let sys = PostgresSystemDatabase::from_pool(db.pool().await, &Settings::default());
        async move {
            tokio::time::sleep(BRIEFLY).await;
            sys.init_workflow(
                &workflow("wf-later"),
                None,
                WorkflowIdReusePolicy::ReturnExisting,
            )
            .await
            .unwrap();
            sys.record_workflow_outcome(
                "wf-later",
                Outcome::Output(Some("\"arrived\"")),
                &owner_token(&sys, "wf-later").await,
            )
            .await
            .unwrap();
        }
    });

    // No loop, which is the point: the wait spans the row's creation as well as its completion.
    let settled = sys
        .await_workflow_result("wf-later", BRISK_POLL, false)
        .await
        .expect("the row appeared while this waited");
    inserting.await.unwrap();

    assert_eq!(
        settled,
        AwaitedOutcome::Succeeded {
            output: Some("\"arrived\"".to_owned()),
            serialization: Some(PORTABLE_JSON.to_owned()),
        }
    );
}

/// The trait is usable behind a pointer, which is what keeps a second backend droppable in.
#[tokio::test]
async fn the_trait_is_object_safe() {
    let (sys, _db) = sysdb().await;
    let dynamic: &dyn SystemDatabase = &sys;
    dynamic
        .init_workflow(
            &workflow("wf-dyn"),
            None,
            WorkflowIdReusePolicy::ReturnExisting,
        )
        .await
        .unwrap();
    assert!(dynamic.get_workflow("wf-dyn").await.unwrap().is_some());
}

/// A rejected statement comes back at once, with the SQLSTATE the database gave.
///
/// The timeout is the assertion that matters. `42P01 undefined_table` classified as a
/// connection failure would be retried for ever, and this test would hang rather than fail, so it
/// is given a deadline far shorter than the one-second first backoff.
#[tokio::test]
async fn a_rejected_statement_is_not_retried() {
    let db = test_database().await;
    let pool = db.pool().await;
    // Nothing has migrated this schema, so the table genuinely is not there.
    let sys = PostgresSystemDatabase::from_pool(
        pool,
        &Settings {
            schema: "no_such_schema",
            ..Settings::default()
        },
    );

    let result = tokio::time::timeout(
        std::time::Duration::from_millis(500),
        sys.get_workflow("wf-1"),
    )
    .await
    .expect("the failure was retried instead of being returned");

    match result {
        Err(Error::Backend(e)) => {
            assert_eq!(e.kind, BackendErrorKind::Other);
            assert_eq!(
                e.sqlstate.as_deref(),
                Some("42P01"),
                "the SQLSTATE should survive onto the error, got {e:?}",
            );
        }
        other => panic!("expected a backend error, got {other:?}"),
    }
}

/// A failure to reach the database is a connection failure.
///
/// Asked of the pool, since a call on the system database would block until the database came
/// back, which is the trade the retry layer exists to make.
///
/// A real unreachable address rather than a closed pool: the two look alike but are not alike. A
/// database on a port that stops answering may answer again, and waiting is the right thing; a
/// closed pool never reopens, so waiting is forever. See
/// [`operations_after_close_fail_rather_than_hang`].
#[tokio::test]
async fn an_unreachable_database_is_a_connection_failure() {
    let db = test_database().await;
    // Port 1 is reserved and nothing listens there.
    let unreachable = sqlx::postgres::PgPoolOptions::new()
        .max_connections(1)
        .acquire_timeout(std::time::Duration::from_secs(1))
        .connect_lazy_with(db.options().port(1));

    let failed = sqlx::query("SELECT 1")
        .execute(&unreachable)
        .await
        .expect_err("nothing listens there");

    match Error::from(failed) {
        Error::Backend(e) => assert_eq!(
            e.kind,
            BackendErrorKind::Connection,
            "an unreachable database may yet answer, so it is worth waiting for, got {e:?}",
        ),
        other => panic!("expected a connection error, got {other:?}"),
    }
}

/// A connection killed underneath a live pool is waited out, and the operation still succeeds.
///
/// This is the case the whole layer exists for, and the only one that exercises it end to end:
/// classification, the backoff, and sqlx replacing the dead connection on the second attempt.
/// `test_before_acquire(false)` is what makes it deterministic. sqlx otherwise validates a
/// pooled connection before handing it out, so a killed one is replaced silently and the retry
/// never engages — the test would pass while proving nothing.
#[tokio::test]
async fn a_killed_connection_is_waited_out() {
    const TAG: &str = "chaos-waited-out";
    let db = test_database().await;
    let pool = db
        .pool_options()
        .test_before_acquire(false)
        .connect_with(db.options().application_name(TAG))
        .await
        .expect("failed to connect");
    let sys = PostgresSystemDatabase::from_pool(
        pool,
        &Settings {
            backoff: BackoffSettings {
                // Capped, not just shortened. With the default 60s ceiling the delays double
                // past the deadline below — 50ms, 100ms, … 12.8s, 25.6s — which passes alone and
                // fails under the parallel Cockroach run, where more attempts miss before the
                // pool settles. Backoff *growth* is unit-tested in `retry`; this test is about
                // recovering at all.
                initial_backoff: std::time::Duration::from_millis(50),
                max_backoff: std::time::Duration::from_millis(200),
                ..BackoffSettings::default()
            },
            ..Settings::default()
        },
    );

    let wf = workflow("wf-chaos");
    sys.init_workflow(&wf, None, WorkflowIdReusePolicy::ReturnExisting)
        .await
        .expect("insert failed");

    // Every pooled connection is now dead, and the pool does not know it.
    db.kill_connections(TAG).await;

    let read = tokio::time::timeout(
        std::time::Duration::from_secs(20),
        sys.get_workflow("wf-chaos"),
    )
    .await
    .expect("the retry never recovered")
    .expect("the read should have succeeded on a later attempt");

    assert_eq!(
        read.expect("the workflow should still exist").workflow_id,
        "wf-chaos",
        "the row is durable; only the connection was lost",
    );
}

/// **A lock timeout fails the call at once**, with nothing written: another session holds the
/// workflow's row for as long as the test runs, so a call that retried would never return.
#[tokio::test]
async fn a_lock_timeout_is_returned_at_once() {
    let db = test_database().await;
    let holder = PostgresSystemDatabase::from_pool(db.pool().await, &Settings::default());
    holder
        .init_workflow(
            &workflow("wf-locked"),
            None,
            WorkflowIdReusePolicy::ReturnExisting,
        )
        .await
        .unwrap();
    let owner = owner_token(&holder, "wf-locked").await;
    let pool = db
        .pool_options()
        .connect_with(db.options().options([("lock_timeout", "100ms")]))
        .await
        .expect("failed to connect");
    let sys = PostgresSystemDatabase::from_pool(pool, &Settings::default());

    let locking = db.pool().await;
    let mut lock = locking.begin().await.unwrap();
    sqlx::query(
        r#"SELECT 1 FROM "dbos"."workflow_status" WHERE workflow_uuid = 'wf-locked' FOR UPDATE"#,
    )
    .execute(&mut *lock)
    .await
    .unwrap();

    let caller = support::step_caller("wf-locked", 0, &owner);
    let refused = tokio::time::timeout(
        std::time::Duration::from_secs(20),
        sys.set_event(caller, "key", "1", None),
    )
    .await
    .expect("the lock timeout was retried");
    assert!(
        matches!(
            &refused,
            Err(Error::Backend(BackendError { sqlstate, kind: BackendErrorKind::Other, .. }))
                if sqlstate.as_deref() == Some("55P03")
        ),
        "{refused:?}"
    );

    lock.rollback().await.unwrap();
    assert!(!is_recorded(&holder, "wf-locked", 0).await);
    assert_eq!(
        sys.set_event(caller, "key", "1", None).await,
        Ok(()),
        "the call made again, once the lock is free"
    );
}

/// The same kill, met by a query on the pool, which nothing retries, is a connection failure.
///
/// This is the guard on the test above. If `kill_connections` stopped landing — a driver change,
/// a Cockroach syntax drift — that test would still pass, having quietly proven nothing. This
/// one fails, because it asserts the error is really there to be retried.
#[tokio::test]
async fn a_killed_connection_is_a_connection_failure() {
    const TAG: &str = "chaos-unretried";
    let db = test_database().await;
    let pool = db
        .pool_options()
        .test_before_acquire(false)
        .connect_with(db.options().application_name(TAG))
        .await
        .expect("failed to connect");

    db.kill_connections(TAG).await;

    let failed = sqlx::query("SELECT 1")
        .execute(&pool)
        .await
        .expect_err("the connection kill did not land");
    match Error::from(failed) {
        Error::Backend(e) => assert_eq!(
            e.kind,
            BackendErrorKind::Connection,
            "a terminated backend should classify as a connection failure, got {e:?}",
        ),
        other => panic!("expected a connection error, got {other:?}"),
    }
}

/// **A login the server refuses is waited out**, as while a password is rotated: the call goes on
/// once the server accepts it. Connecting in the first place isn't, so a wrong password fails at
/// launch.
#[tokio::test]
async fn a_refused_login_is_waited_out() {
    use sqlx::Executor;

    let db = test_database().await;
    if matches!(db.backend(), Backend::Cockroach) {
        eprintln!("skipped on CockroachDB: the test server runs insecure, and checks no password");
        return;
    }
    let mut admin = db.admin_connection().await;
    // Unique, because roles belong to the server, which the tests share.
    let role = format!("rotated_{}", uuid::Uuid::new_v4().simple());
    admin
        .execute(sqlx::AssertSqlSafe(format!(
            "CREATE ROLE {role} SUPERUSER LOGIN PASSWORD 'before'"
        )))
        .await
        .unwrap();
    let options = db.options().username(&role).password("after");
    let pool = db.pool_options().connect_lazy_with(options.clone());

    let refused = sqlx::query("SELECT 1").execute(&pool).await;
    let refused = Error::from(refused.expect_err("the server accepted the wrong password"));
    assert!(
        matches!(
            &refused,
            Error::Backend(BackendError { sqlstate, kind: BackendErrorKind::Connection, .. })
                if sqlstate.as_deref() == Some("28P01")
        ),
        "{refused:?}"
    );

    let url = format!(
        "postgres://{role}:after@{}:{}/{}",
        options.get_host(),
        options.get_port(),
        options.get_database().unwrap()
    );
    let connected = tokio::time::timeout(
        std::time::Duration::from_secs(20),
        PostgresSystemDatabase::connect(&Config {
            url: &url,
            max_connections: 1,
            use_listen_notify: false,
            idle_transaction_timeout: Default::default(),
            migrate: false,
            settings: Settings::default(),
        }),
    )
    .await
    .expect("connecting with a wrong password waited");
    assert!(connected.is_err());

    let sys = PostgresSystemDatabase::from_pool(
        pool.clone(),
        &Settings {
            backoff: BackoffSettings {
                initial_backoff: std::time::Duration::from_millis(50),
                max_backoff: std::time::Duration::from_millis(200),
                ..BackoffSettings::default()
            },
            ..Settings::default()
        },
    );
    let wf = workflow("wf-rotated");
    let mut call =
        std::pin::pin!(sys.init_workflow(&wf, None, WorkflowIdReusePolicy::ReturnExisting));
    tokio::time::timeout(std::time::Duration::from_millis(500), call.as_mut())
        .await
        .expect_err("the call didn't wait for the login to be accepted");
    admin
        .execute(sqlx::AssertSqlSafe(format!(
            "ALTER ROLE {role} PASSWORD 'after'"
        )))
        .await
        .unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(20), call)
        .await
        .expect("the retry never recovered")
        .expect("the call should have succeeded once the login was accepted");

    pool.close().await;
    admin
        .execute(sqlx::AssertSqlSafe(format!("DROP ROLE {role}")))
        .await
        .unwrap();
}

/// **So is a login refused under a code that means something else of a statement**, here `55000`
/// from a database closed to connections.
#[tokio::test]
async fn a_database_closed_to_connections_is_waited_out() {
    use sqlx::{Connection, Executor};

    let db = test_database().await;
    if matches!(db.backend(), Backend::Cockroach) {
        eprintln!("skipped on CockroachDB: a database cannot be closed to connections there");
        return;
    }
    let options = db.options();
    let name = options.get_database().unwrap().to_owned();
    // From another database, because a session cannot close its own.
    let mut admin = sqlx::PgConnection::connect_with(&options.clone().database("postgres"))
        .await
        .unwrap();
    let allow = |allowed: bool| {
        sqlx::AssertSqlSafe(format!(
            "ALTER DATABASE \"{name}\" ALLOW_CONNECTIONS {allowed}"
        ))
    };
    admin.execute(allow(false)).await.unwrap();
    let pool = db.pool_options().connect_lazy_with(options);

    let refused = sqlx::query("SELECT 1").execute(&pool).await;
    let refused = Error::from(refused.expect_err("the server accepted a connection"));
    assert!(
        matches!(
            &refused,
            Error::Backend(BackendError { sqlstate, kind: BackendErrorKind::Connection, .. })
                if sqlstate.as_deref() == Some("55000")
        ),
        "{refused:?}"
    );

    let sys = PostgresSystemDatabase::from_pool(
        pool.clone(),
        &Settings {
            backoff: BackoffSettings {
                initial_backoff: std::time::Duration::from_millis(50),
                max_backoff: std::time::Duration::from_millis(200),
                ..BackoffSettings::default()
            },
            ..Settings::default()
        },
    );
    let wf = workflow("wf-closed");
    let mut call =
        std::pin::pin!(sys.init_workflow(&wf, None, WorkflowIdReusePolicy::ReturnExisting));
    tokio::time::timeout(std::time::Duration::from_millis(500), call.as_mut())
        .await
        .expect_err("the call didn't wait for the database to accept connections");
    admin.execute(allow(true)).await.unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(20), call)
        .await
        .expect("the call didn't return once the database accepted connections")
        .expect("the call should have succeeded");
    pool.close().await;
}

/// Seeds a fixed set of workflows for the filter tests, and returns the database holding them.
///
/// Five workflows chosen so that every filter has both a match and a non-match. Some columns are
/// then set with raw SQL: `forked_from`, `was_forked_from`, `completed_at`, and
/// `started_at_epoch_ms` are not settable at creation, but the filters on them are real.
async fn seeded() -> (PostgresSystemDatabase, support::TestDatabase) {
    let (sys, db) = sysdb().await;

    let seeds = [
        NewWorkflow {
            name: Some("checkout"),
            class_name: Some("Checkout"),
            config_name: Some("primary"),
            application_version: Some("v1"),
            executor_id: Some("alpha"),
            authenticated_user: Some("alice"),
            attributes: Some(r#"{"tenant": "acme", "tier": "gold"}"#),
            ..NewWorkflow::new("wf-a")
        },
        NewWorkflow {
            name: Some("refund"),
            application_version: Some("v2"),
            executor_id: Some("beta"),
            authenticated_user: Some("bob"),
            queue_name: Some("orders"),
            deduplication_id: Some("dedup-b"),
            schedule_name: Some("nightly"),
            attributes: Some(r#"{"tenant": "globex"}"#),
            ..NewWorkflow::new("wf-b")
        },
        NewWorkflow {
            name: Some("checkout"),
            queue_name: Some("orders"),
            delay: Some(std::time::Duration::from_secs(300)),
            is_debounced: true,
            deduplication_id: Some("dedup-c"),
            ..NewWorkflow::new("wf-c")
        },
        NewWorkflow {
            name: Some("audit"),
            queue_name: Some("reports"),
            ..NewWorkflow::new("wf-d")
        },
        // A `%` in the id, to prove a prefix filter treats it as text and not a wildcard.
        NewWorkflow {
            name: Some("audit"),
            ..NewWorkflow::new("other-100%-done")
        },
    ];
    // `wf-b` and `wf-d` are `wf-a`'s children, and a parent id arrives with the start that
    // records it — so those two are seeded with a caller, at two different steps of the same
    // parent. `wf-a` is first in the list, so it exists by the time either points at it.
    let children_of_a = [("wf-b", 0), ("wf-d", 1)];
    for wf in &seeds {
        let step_id = children_of_a
            .iter()
            .find(|(id, _)| *id == wf.workflow_id)
            .map(|(_, step_id)| *step_id);
        let owner = match step_id {
            Some(_) => Some(owner_token(&sys, "wf-a").await),
            None => None,
        };
        let caller = step_id
            .zip(owner.as_deref())
            .map(|(step_id, owner_xid)| InitWorkflowCaller {
                parent_workflow_id: "wf-a",
                step_id,
                step_name: wf.name.unwrap_or_default(),
                started_at: Timestamp::now(),
                owner_xid,
                codec: &support::TestCodec,
                deduplication_joins: false,
            });
        sys.init_workflow(
            wf,
            caller.map(InitWorkflowParent::Caller),
            WorkflowIdReusePolicy::ReturnExisting,
        )
        .await
        .expect("seed insert failed");
        // **A millisecond apart, deliberately.** `created_at` is a millisecond stamp and a
        // listing orders by it alone, so seeds inserted inside one millisecond tie — and tied
        // rows come back in an order the query does not fix, which is how an ordering assertion
        // over this fixture passes on a machine where a round trip is milliseconds and fails on
        // one where it is not. Waiting is a lower bound rather than a hope: the next insert
        // cannot be stamped in the same millisecond as this one, whatever the hardware.
        tokio::time::sleep(std::time::Duration::from_millis(2)).await;
    }

    // Columns no caller can set at creation.
    let mut conn = db.admin_connection().await;
    for (sql, id) in [
        (
            "UPDATE dbos.workflow_status SET forked_from = 'wf-a', was_forked_from = false WHERE workflow_uuid = $1",
            "wf-c",
        ),
        (
            "UPDATE dbos.workflow_status SET was_forked_from = true WHERE workflow_uuid = $1",
            "wf-a",
        ),
        (
            "UPDATE dbos.workflow_status SET completed_at = 5000, started_at_epoch_ms = 4000 WHERE workflow_uuid = $1",
            "wf-b",
        ),
        (
            "UPDATE dbos.workflow_status SET completed_at = 9000, started_at_epoch_ms = 8000 WHERE workflow_uuid = $1",
            "wf-d",
        ),
    ] {
        sqlx::query(sqlx::AssertSqlSafe(sql))
            .bind(id)
            .execute(&mut conn)
            .await
            .expect("seed update failed");
    }

    (sys, db)
}

/// Ids the filter selects, in the order the query returned them.
async fn ids(
    sys: &PostgresSystemDatabase,
    filter: &dbos::sysdb::types::WorkflowFilter<'_>,
) -> Vec<String> {
    sys.list_workflows(filter, None)
        .await
        .expect("list failed")
        .into_iter()
        .map(|r| r.workflow_id)
        .collect()
}

/// The filter a recovery sweep is keyed on: this executor's `PENDING` rows at this version.
///
/// There is no dedicated query for it. `AppScope::Unset` supplies the application scope,
/// which is the part that matters — `executor_id` defaults to `"local"`, so two applications on
/// one machine present the same executor here.
fn pending<'a>(executor_id: &'a str, application_version: &'a str) -> WorkflowFilter<'a> {
    WorkflowFilter {
        status: vec![WorkflowState::Pending],
        executor_ids: vec![executor_id],
        app_versions: vec![application_version],
        load_input: false,
        load_output: false,
        ..WorkflowFilter::default()
    }
}

/// Every filter narrows to what it claims to.
///
/// One test rather than twenty-odd, because the value here is coverage of the *set*: one missing
/// `WHERE` clause is exactly the kind of thing a per-filter test suite tends not to be written for.
#[tokio::test]
async fn every_filter_narrows() {
    use dbos::sysdb::types::WorkflowFilter as F;
    let (sys, _db) = seeded().await;

    let cases: Vec<(&str, F, &[&str])> = vec![
        (
            "no filter",
            F::default(),
            &["wf-a", "wf-b", "wf-c", "wf-d", "other-100%-done"],
        ),
        (
            "workflow_ids",
            F {
                workflow_ids: vec!["wf-a", "wf-d"],
                ..F::default()
            },
            &["wf-a", "wf-d"],
        ),
        (
            "workflow_id_prefixes",
            F {
                workflow_id_prefixes: vec!["wf-"],
                ..F::default()
            },
            &["wf-a", "wf-b", "wf-c", "wf-d"],
        ),
        // The `%` is data, not a wildcard: a naive LIKE would match every id here.
        (
            "prefix with a wildcard character",
            F {
                workflow_id_prefixes: vec!["other-100%"],
                ..F::default()
            },
            &["other-100%-done"],
        ),
        (
            "names",
            F {
                names: vec!["checkout"],
                ..F::default()
            },
            &["wf-a", "wf-c"],
        ),
        (
            "class_names",
            F {
                class_names: vec!["Checkout"],
                ..F::default()
            },
            &["wf-a"],
        ),
        (
            "config_names",
            F {
                config_names: vec!["primary"],
                ..F::default()
            },
            &["wf-a"],
        ),
        (
            "status",
            F {
                status: vec![WorkflowState::Delayed],
                ..F::default()
            },
            &["wf-c"],
        ),
        (
            "application_versions",
            F {
                app_versions: vec!["v2"],
                ..F::default()
            },
            &["wf-b"],
        ),
        (
            "executor_ids",
            F {
                executor_ids: vec!["alpha"],
                ..F::default()
            },
            &["wf-a"],
        ),
        (
            "authenticated_users",
            F {
                authenticated_users: vec!["bob"],
                ..F::default()
            },
            &["wf-b"],
        ),
        (
            "queue_names",
            F {
                queue_names: vec!["orders"],
                ..F::default()
            },
            &["wf-b", "wf-c"],
        ),
        (
            "queues_only",
            F {
                queues_only: true,
                ..F::default()
            },
            &["wf-b", "wf-c", "wf-d"],
        ),
        (
            "schedule_names",
            F {
                schedule_names: vec!["nightly"],
                ..F::default()
            },
            &["wf-b"],
        ),
        (
            "deduplication_ids",
            F {
                deduplication_ids: vec!["dedup-c"],
                ..F::default()
            },
            &["wf-c"],
        ),
        (
            "is_debounced",
            F {
                is_debounced: Some(true),
                ..F::default()
            },
            &["wf-c"],
        ),
        (
            "parent_workflow_ids",
            F {
                parent_workflow_ids: vec!["wf-a"],
                ..F::default()
            },
            &["wf-b", "wf-d"],
        ),
        (
            "has_parent",
            F {
                has_parent: Some(true),
                ..F::default()
            },
            &["wf-b", "wf-d"],
        ),
        (
            "has_parent = false",
            F {
                has_parent: Some(false),
                ..F::default()
            },
            &["wf-a", "wf-c", "other-100%-done"],
        ),
        (
            "forked_from",
            F {
                forked_from: vec!["wf-a"],
                ..F::default()
            },
            &["wf-c"],
        ),
        (
            "is_fork",
            F {
                is_fork: Some(true),
                ..F::default()
            },
            &["wf-c"],
        ),
        (
            "is_fork = false",
            F {
                is_fork: Some(false),
                ..F::default()
            },
            &["wf-a", "wf-b", "wf-d", "other-100%-done"],
        ),
        (
            "was_forked_from",
            F {
                was_forked_from: Some(true),
                ..F::default()
            },
            &["wf-a"],
        ),
        (
            "completed_after",
            F {
                completed_after: Some(Timestamp::from_epoch_ms(6000)),
                ..F::default()
            },
            &["wf-d"],
        ),
        (
            "completed_before",
            F {
                completed_before: Some(Timestamp::from_epoch_ms(6000)),
                ..F::default()
            },
            &["wf-b"],
        ),
        (
            "started_after",
            F {
                started_after: Some(Timestamp::from_epoch_ms(6000)),
                ..F::default()
            },
            &["wf-d"],
        ),
        (
            "started_before",
            F {
                started_before: Some(Timestamp::from_epoch_ms(6000)),
                ..F::default()
            },
            &["wf-b"],
        ),
        // Containment, not equality: `wf-a` has a second key beyond the one asked for.
        (
            "attributes",
            F {
                attributes: Some(r#"{"tenant": "acme"}"#),
                ..F::default()
            },
            &["wf-a"],
        ),
        (
            "combined filters are ANDed",
            F {
                names: vec!["checkout"],
                queues_only: true,
                ..F::default()
            },
            &["wf-c"],
        ),
    ];

    for (label, filter, expected) in cases {
        let mut got = ids(&sys, &filter).await;
        got.sort();
        let mut want: Vec<String> = expected.iter().map(|s| (*s).to_owned()).collect();
        want.sort();
        assert_eq!(got, want, "filter `{label}` selected the wrong workflows");
    }
}

/// **A queue listing with no status is the queue's live work.**
///
/// A workflow keeps its queue once it is cancelled or has finished, so `queues_only` alone would
/// list it beside the work still waiting. Naming a status brings the others back.
#[tokio::test]
async fn a_queue_listing_with_no_status_is_the_live_work() {
    use dbos::sysdb::types::WorkflowFilter as F;
    let (sys, db) = seeded().await;
    // `wf-b` becomes `PENDING`, `wf-c` stays `DELAYED`, `wf-d` is cancelled, a queued row that
    // has succeeded is added, and `wf-waiting` is `ENQUEUED`: the cancelled and the finished rows
    // are not live, and both keep their queue.
    sqlx::query(
        r#"UPDATE "dbos"."workflow_status" SET status = 'PENDING' WHERE workflow_uuid = 'wf-b'"#,
    )
    .execute(&db.pool().await)
    .await
    .unwrap();
    sys.cancel_workflows(&["wf-d"], false, None, None)
        .await
        .unwrap();
    sys.init_workflow(
        &NewWorkflow {
            queue_name: Some("orders"),
            ..NewWorkflow::new("wf-done")
        },
        None,
        WorkflowIdReusePolicy::ReturnExisting,
    )
    .await
    .unwrap();
    sys.init_workflow(
        &NewWorkflow {
            queue_name: Some("orders"),
            ..NewWorkflow::new("wf-waiting")
        },
        None,
        WorkflowIdReusePolicy::ReturnExisting,
    )
    .await
    .unwrap();
    sqlx::query(
        r#"UPDATE "dbos"."workflow_status" SET status = 'SUCCESS' WHERE workflow_uuid = 'wf-done'"#,
    )
    .execute(&db.pool().await)
    .await
    .unwrap();

    let queued = F {
        queues_only: true,
        ..F::default()
    };
    let mut live = ids(&sys, &queued).await;
    live.sort();
    assert_eq!(
        live,
        ["wf-b", "wf-c", "wf-waiting"],
        "a finished or cancelled row was listed"
    );

    for (status, expected) in [
        (WorkflowState::Cancelled, "wf-d"),
        (WorkflowState::Success, "wf-done"),
    ] {
        let named = F {
            queues_only: true,
            status: vec![status.clone()],
            ..F::default()
        };
        assert_eq!(ids(&sys, &named).await, [expected], "{status:?}");
    }
}

/// Ordering, limit, and offset page through the results.
#[tokio::test]
async fn results_are_ordered_and_pageable() {
    use dbos::sysdb::types::WorkflowFilter as F;
    let (sys, _db) = seeded().await;
    let only_wf = F {
        workflow_id_prefixes: vec!["wf-"],
        ..F::default()
    };

    // `seeded` waits between its inserts, so the creation stamps are distinct and in seed
    // order — oldest-first is insertion order, however fast the machine seeds.
    let ascending = ids(&sys, &only_wf).await;
    assert_eq!(ascending, ["wf-a", "wf-b", "wf-c", "wf-d"]);

    let descending = ids(
        &sys,
        &F {
            sort_desc: true,
            ..only_wf.clone()
        },
    )
    .await;
    assert_eq!(descending, ["wf-d", "wf-c", "wf-b", "wf-a"]);

    let page = ids(
        &sys,
        &F {
            limit: Some(2),
            offset: Some(1),
            ..only_wf.clone()
        },
    )
    .await;
    assert_eq!(
        page,
        ["wf-b", "wf-c"],
        "limit and offset should page in sort order"
    );

    // Offset without limit is legal, and is how a caller skips a known prefix.
    let rest = ids(
        &sys,
        &F {
            offset: Some(3),
            ..only_wf
        },
    )
    .await;
    assert_eq!(rest, ["wf-d"]);
}

/// Declining a payload leaves it absent rather than changing which rows come back.
#[tokio::test]
async fn payloads_can_be_left_unloaded() {
    use dbos::sysdb::types::WorkflowFilter as F;
    // `_db` rather than `db`: the lease has to outlive every query below. Dropping it early
    // returns the database to the pool while this test is still reading, so another test leases it
    // and `reset()`s it — deleting these rows underneath the assertions, which hangs the test
    // rather than failing it.
    let (sys, _db) = sysdb().await;
    let wf = NewWorkflow {
        input: Some(r#"{"positionalArgs":[1]}"#),
        ..NewWorkflow::new("wf-payload")
    };
    sys.init_workflow(&wf, None, WorkflowIdReusePolicy::ReturnExisting)
        .await
        .unwrap();
    sys.record_workflow_outcome(
        "wf-payload",
        Outcome::Output(Some("42")),
        &owner_token(&sys, "wf-payload").await,
    )
    .await
    .unwrap();

    let loaded = &sys.list_workflows(&F::default(), None).await.unwrap()[0];
    assert_eq!(loaded.input.as_deref(), Some(r#"{"positionalArgs":[1]}"#));
    assert_eq!(loaded.output.as_deref(), Some("42"));

    let bare = &sys
        .list_workflows(
            &F {
                load_input: false,
                load_output: false,
                ..F::default()
            },
            None,
        )
        .await
        .unwrap()[0];
    assert_eq!(bare.workflow_id, "wf-payload", "the row is still returned");
    assert_eq!(bare.input, None, "input was not asked for");
    assert_eq!(bare.output, None, "output was not asked for");
    assert_eq!(
        bare.status,
        WorkflowState::Success,
        "declining payloads must not affect any other column",
    );
}

/// Cancelling stops a workflow and keeps its queue, but clears the deduplication key.
#[tokio::test]
async fn cancelling_keeps_the_queue_and_clears_the_deduplication_key() {
    let (sys, _db) = sysdb().await;
    let wf = NewWorkflow {
        queue_name: Some("orders"),
        deduplication_id: Some("dedup-1"),
        ..NewWorkflow::new("wf-cancel")
    };
    sys.init_workflow(&wf, None, WorkflowIdReusePolicy::ReturnExisting)
        .await
        .unwrap();

    let cancelled = sys
        .cancel_workflows(&["wf-cancel"], false, None, None)
        .await
        .unwrap();
    assert_eq!(cancelled, ["wf-cancel"]);

    let read = sys.get_workflow("wf-cancel").await.unwrap().unwrap();
    assert_eq!(read.status, WorkflowState::Cancelled);
    assert_eq!(
        read.queue_name.as_deref(),
        Some("orders"),
        "a cancelled workflow keeps its queue, and still does not dequeue"
    );
    assert_eq!(
        read.deduplication_id, None,
        "the key must be released, or it blocks a later workflow forever",
    );
    assert!(read.completed_at.is_some());

    // The key is genuinely free again, and not merely absent from the row this test read.
    let holders = sys
        .list_workflows(
            &dbos::sysdb::types::WorkflowFilter {
                deduplication_ids: vec!["dedup-1"],
                ..Default::default()
            },
            None,
        )
        .await
        .unwrap();
    assert!(
        holders.is_empty(),
        "the deduplication key should be held by nobody",
    );
}

/// Cancelling an already-cancelled workflow changes nothing and reports nothing.
///
/// The guard excludes `CANCELLED` along with `SUCCESS` and `ERROR`, so a second call does not
/// rewrite `completed_at` and move the moment of cancellation. The return value is *the ids that
/// actually moved*, so re-reporting one would be a lie.
#[tokio::test]
async fn cancelling_twice_does_not_move_the_cancellation() {
    let (sys, _db) = sysdb().await;
    sys.init_workflow(
        &workflow("wf-twice-cancelled"),
        None,
        WorkflowIdReusePolicy::ReturnExisting,
    )
    .await
    .unwrap();

    let first = sys
        .cancel_workflows(&["wf-twice-cancelled"], false, None, None)
        .await
        .unwrap();
    assert_eq!(first, ["wf-twice-cancelled"]);
    let after_first = sys
        .get_workflow("wf-twice-cancelled")
        .await
        .unwrap()
        .unwrap();

    let second = sys
        .cancel_workflows(&["wf-twice-cancelled"], false, None, None)
        .await
        .unwrap();
    assert!(
        second.is_empty(),
        "nothing moved the second time, and the caller is told so",
    );

    let after_second = sys
        .get_workflow("wf-twice-cancelled")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        after_second.completed_at, after_first.completed_at,
        "the moment of cancellation must not drift on a repeat call",
    );
    assert_eq!(after_second.updated_at, after_first.updated_at);
    assert_eq!(after_second.status, WorkflowState::Cancelled);
}

/// A finished workflow keeps its result; cancelling it is a no-op rather than an error.
#[tokio::test]
async fn cancelling_a_finished_workflow_does_not_overwrite_it() {
    let (sys, _db) = sysdb().await;
    sys.init_workflow(
        &workflow("wf-done"),
        None,
        WorkflowIdReusePolicy::ReturnExisting,
    )
    .await
    .unwrap();
    sys.record_workflow_outcome(
        "wf-done",
        Outcome::Output(Some("42")),
        &owner_token(&sys, "wf-done").await,
    )
    .await
    .unwrap();

    let cancelled = sys
        .cancel_workflows(&["wf-done"], false, None, None)
        .await
        .unwrap();
    assert!(
        cancelled.is_empty(),
        "nothing moved, and the caller is told so",
    );

    let read = sys.get_workflow("wf-done").await.unwrap().unwrap();
    assert_eq!(read.status, WorkflowState::Success);
    assert_eq!(read.output.as_deref(), Some("42"), "the result survives");
}

/// The cascade reaches grandchildren, not just direct children.
///
/// A three-generation tree, because a two-generation one passes under a cascade that stops at
/// direct children, and so proves nothing about depth.
#[tokio::test]
async fn cancelling_children_descends_the_whole_tree() {
    let (sys, _db) = sysdb().await;
    for (id, parent) in [
        ("wf-root", None),
        ("wf-child", Some("wf-root")),
        ("wf-grandchild", Some("wf-child")),
        ("wf-unrelated", None),
    ] {
        // Parentage arrives with the start that records it, so a tree is seeded by creating
        // each generation as its parent's child.
        let owner = match parent {
            Some(parent_workflow_id) => Some(owner_token(&sys, parent_workflow_id).await),
            None => None,
        };
        let caller = parent
            .zip(owner.as_deref())
            .map(|(parent_workflow_id, owner_xid)| InitWorkflowCaller {
                parent_workflow_id,
                step_id: 0,
                step_name: "spawn",
                started_at: Timestamp::now(),
                owner_xid,
                codec: &support::TestCodec,
                deduplication_joins: false,
            });
        // The last generation is queued, to see the cascade leave it there. The others cannot
        // be: a generation's owner token is what the next one is seeded under.
        let queued = NewWorkflow {
            queue_name: (id == "wf-grandchild").then_some("tree-queue"),
            ..NewWorkflow::new(id)
        };
        sys.init_workflow(
            &queued,
            caller.map(InitWorkflowParent::Caller),
            WorkflowIdReusePolicy::ReturnExisting,
        )
        .await
        .unwrap();
    }

    let mut cancelled = sys
        .cancel_workflows(&["wf-root"], true, None, None)
        .await
        .unwrap();
    cancelled.sort();
    assert_eq!(cancelled, ["wf-child", "wf-grandchild", "wf-root"]);
    assert_eq!(
        sys.get_workflow("wf-grandchild")
            .await
            .unwrap()
            .unwrap()
            .queue_name
            .as_deref(),
        Some("tree-queue"),
        "a cascade keeps the queue of the descendants it cancels",
    );

    let untouched = sys.get_workflow("wf-unrelated").await.unwrap().unwrap();
    assert_eq!(
        untouched.status,
        WorkflowState::Pending,
        "the cascade must follow parentage, not cancel everything",
    );

    // Without the flag, only the root moves.
    sys.init_workflow(
        &workflow("wf-root2"),
        None,
        WorkflowIdReusePolicy::ReturnExisting,
    )
    .await
    .unwrap();
    sys.init_workflow(
        &NewWorkflow::new("wf-child2"),
        Some(InitWorkflowParent::Caller(InitWorkflowCaller {
            parent_workflow_id: "wf-root2",
            step_id: 0,
            step_name: "spawn",
            started_at: Timestamp::now(),
            owner_xid: &owner_token(&sys, "wf-root2").await,
            codec: &support::TestCodec,
            deduplication_joins: false,
        })),
        WorkflowIdReusePolicy::ReturnExisting,
    )
    .await
    .unwrap();
    let shallow = sys
        .cancel_workflows(&["wf-root2"], false, None, None)
        .await
        .unwrap();
    assert_eq!(shallow, ["wf-root2"]);
}

/// Resuming re-enqueues and clears the counters that would sink the next attempt.
#[tokio::test]
async fn resuming_clears_the_attempt_count_and_the_deadline() {
    let (sys, db) = sysdb().await;
    let wf = NewWorkflow {
        deadline: Some(Timestamp::from_epoch_ms(1_000)),
        ..workflow("wf-resume")
    };
    sys.init_workflow(&wf, None, WorkflowIdReusePolicy::ReturnExisting)
        .await
        .unwrap();
    // Recovered twice, so there is a count to clear.
    sqlx::query(
        r#"UPDATE "dbos"."workflow_status" SET recovery_attempts = 3
           WHERE workflow_uuid = 'wf-resume'"#,
    )
    .execute(&db.pool().await)
    .await
    .unwrap();

    let resumed = sys
        .resume_workflows(&["wf-resume"], None, None, None, None)
        .await
        .unwrap();
    assert_eq!(resumed, ["wf-resume"]);

    let read = sys.get_workflow("wf-resume").await.unwrap().unwrap();
    assert_eq!(read.status, WorkflowState::Enqueued);
    assert_eq!(
        read.queue_name.as_deref(),
        Some(dbos::sysdb::INTERNAL_QUEUE),
        "no queue named means the internal one",
    );
    assert_eq!(read.recovery_attempts, 0);
    assert_eq!(
        read.deadline, None,
        "a deadline set before parking would fail the fresh attempt at once",
    );
    assert_eq!(read.completed_at, None);

    // A named queue is honoured.
    sys.init_workflow(
        &workflow("wf-resume2"),
        None,
        WorkflowIdReusePolicy::ReturnExisting,
    )
    .await
    .unwrap();
    sys.resume_workflows(&["wf-resume2"], Some("orders"), None, None, None)
        .await
        .unwrap();
    let read = sys.get_workflow("wf-resume2").await.unwrap().unwrap();
    assert_eq!(read.queue_name.as_deref(), Some("orders"));
}

/// The queue, partition key and priority a row holds.
async fn queue_columns(
    sys: &PostgresSystemDatabase,
    id: &str,
) -> (Option<String>, Option<String>, i32) {
    let row = sys.get_workflow(id).await.unwrap().unwrap();
    (row.queue_name, row.queue_partition_key, row.priority)
}

fn columns(queue: &str, key: &str, priority: i32) -> (Option<String>, Option<String>, i32) {
    (Some(queue.to_owned()), Some(key.to_owned()), priority)
}

/// Enqueues a workflow on a partitioned queue, far enough in the future that nothing runs it.
async fn enqueue_delayed(sys: &PostgresSystemDatabase, id: &str) {
    let wf = NewWorkflow {
        queue_name: Some("keep-queue"),
        queue_partition_key: Some("p0"),
        priority: 3,
        delay: Some(std::time::Duration::from_secs(3600)),
        ..workflow(id)
    };
    sys.init_workflow(&wf, None, WorkflowIdReusePolicy::ReturnExisting)
        .await
        .unwrap();
}

/// **Cancel, resume and rewind change only the queue columns they are given.**
///
/// A cancelled workflow keeps its queue, partition key and priority, and a resume puts it back
/// where it was. A queue name moves only the queue, and a partition key only the key.
#[tokio::test]
async fn management_keeps_the_queue_a_workflow_was_on() {
    let (sys, _db) = sysdb().await;

    enqueue_delayed(&sys, "wf-keep").await;
    sys.cancel_workflows(&["wf-keep"], false, None, None)
        .await
        .unwrap();
    assert_eq!(
        queue_columns(&sys, "wf-keep").await,
        columns("keep-queue", "p0", 3)
    );

    sys.resume_workflows(&["wf-keep"], None, None, None, None)
        .await
        .unwrap();
    assert_eq!(
        queue_columns(&sys, "wf-keep").await,
        columns("keep-queue", "p0", 3)
    );

    // A key changes only the key.
    sys.cancel_workflows(&["wf-keep"], false, None, None)
        .await
        .unwrap();
    sys.resume_workflows(&["wf-keep"], None, Some("p1"), None, None)
        .await
        .unwrap();
    assert_eq!(
        queue_columns(&sys, "wf-keep").await,
        columns("keep-queue", "p1", 3)
    );

    // A queue changes only the queue.
    sys.cancel_workflows(&["wf-keep"], false, None, None)
        .await
        .unwrap();
    sys.resume_workflows(&["wf-keep"], Some("other-queue"), None, None, None)
        .await
        .unwrap();
    assert_eq!(
        queue_columns(&sys, "wf-keep").await,
        columns("other-queue", "p1", 3)
    );

    // A bulk resume puts each row back in its own partition.
    for (id, key) in [("wf-bulk-a", "a"), ("wf-bulk-b", "b")] {
        let wf = NewWorkflow {
            queue_name: Some("keep-queue"),
            queue_partition_key: Some(key),
            ..workflow(id)
        };
        sys.init_workflow(&wf, None, WorkflowIdReusePolicy::ReturnExisting)
            .await
            .unwrap();
    }
    sys.cancel_workflows(&["wf-bulk-a", "wf-bulk-b"], false, None, None)
        .await
        .unwrap();
    sys.resume_workflows(&["wf-bulk-a", "wf-bulk-b"], None, None, None, None)
        .await
        .unwrap();
    assert_eq!(
        queue_columns(&sys, "wf-bulk-a").await.1.as_deref(),
        Some("a")
    );
    assert_eq!(
        queue_columns(&sys, "wf-bulk-b").await.1.as_deref(),
        Some("b")
    );

    // A rewind of a cancelled workflow does the same.
    enqueue_delayed(&sys, "wf-rewound").await;
    sys.cancel_workflows(&["wf-rewound"], false, None, None)
        .await
        .unwrap();
    sys.rewind_workflows(
        &[Rewind {
            workflow_id: "wf-rewound",
            start_step: 0,
        }],
        &RewindOptions::default(),
        None,
    )
    .await
    .unwrap();
    assert_eq!(
        queue_columns(&sys, "wf-rewound").await,
        columns("keep-queue", "p0", 3)
    );

    sys.cancel_workflows(&["wf-rewound"], false, None, None)
        .await
        .unwrap();
    sys.rewind_workflows(
        &[Rewind {
            workflow_id: "wf-rewound",
            start_step: 0,
        }],
        &RewindOptions {
            queue_partition_key: Some("p2"),
            ..RewindOptions::default()
        },
        None,
    )
    .await
    .unwrap();
    assert_eq!(
        queue_columns(&sys, "wf-rewound").await,
        columns("keep-queue", "p2", 3)
    );

    sys.cancel_workflows(&["wf-rewound"], false, None, None)
        .await
        .unwrap();
    sys.rewind_workflows(
        &[Rewind {
            workflow_id: "wf-rewound",
            start_step: 0,
        }],
        &RewindOptions {
            queue_name: Some("other-queue"),
            ..RewindOptions::default()
        },
        None,
    )
    .await
    .unwrap();
    assert_eq!(
        queue_columns(&sys, "wf-rewound").await,
        columns("other-queue", "p2", 3)
    );
}

/// **A fork inherits its source's queue, partition key and priority**, and a queue or a key given
/// replaces only itself.
#[tokio::test]
async fn a_fork_inherits_the_queue_columns_of_its_source() {
    let (sys, _db) = sysdb().await;
    enqueue_delayed(&sys, "wf-source").await;

    let cases: [(Option<&str>, Option<&str>, &str, &str); 3] = [
        (None, None, "keep-queue", "p0"),
        (None, Some("f"), "keep-queue", "f"),
        (Some("other-queue"), None, "other-queue", "p0"),
    ];
    for (n, (queue, key, expected_queue, expected_key)) in cases.into_iter().enumerate() {
        let id = format!("wf-fork-{n}");
        let forks = [Fork {
            original_id: "wf-source",
            forked_id: Some(&id),
            start_step: 0,
        }];
        sys.fork_workflows(
            &forks,
            &ForkOptions {
                queue_name: queue,
                queue_partition_key: key,
                ..ForkOptions::default()
            },
            None,
        )
        .await
        .unwrap();
        assert_eq!(
            queue_columns(&sys, &id).await,
            columns(expected_queue, expected_key, 3),
            "fork case {n}"
        );
    }

    // A source with no queue is forked onto the internal one.
    sys.init_workflow(
        &workflow("wf-direct"),
        None,
        WorkflowIdReusePolicy::ReturnExisting,
    )
    .await
    .unwrap();
    let forks = [Fork {
        original_id: "wf-direct",
        forked_id: Some("wf-direct-fork"),
        start_step: 0,
    }];
    sys.fork_workflows(&forks, &ForkOptions::default(), None)
        .await
        .unwrap();
    let fork = sys.get_workflow("wf-direct-fork").await.unwrap().unwrap();
    assert_eq!(fork.queue_name.as_deref(), Some(INTERNAL_QUEUE));
    assert_eq!(fork.queue_partition_key, None);
}

/// **A resume refuses an empty queue name or partition key** rather than writing one: an empty
/// partition key is one the partitioned sweep refuses on every poll, so the row would sit
/// `ENQUEUED` with an error logged each time.
#[tokio::test]
async fn a_resume_refuses_an_empty_queue_or_partition_key() {
    let (sys, _db) = sysdb().await;
    enqueue_delayed(&sys, "wf-empty").await;
    sys.cancel_workflows(&["wf-empty"], false, None, None)
        .await
        .unwrap();

    for (queue, key, field) in [
        (Some(""), None, "queue_name"),
        (None, Some(""), "queue_partition_key"),
    ] {
        match sys
            .resume_workflows(&["wf-empty"], queue, key, None, None)
            .await
        {
            Err(Error::InvalidInput { field: named, .. }) => assert_eq!(named, field),
            other => panic!("expected {field} to be refused, got {other:?}"),
        }
    }
    let read = sys.get_workflow("wf-empty").await.unwrap().unwrap();
    assert_eq!(
        read.status,
        WorkflowState::Cancelled,
        "a refusal moves nothing"
    );
    assert_eq!(
        queue_columns(&sys, "wf-empty").await,
        columns("keep-queue", "p0", 3)
    );
}

/// Resuming an id that does not exist says so; cancelling one does not.
///
/// The asymmetry is deliberate. A zero-row update cannot tell "already finished"
/// from "never existed", and only one of the two operations cares about the difference.
#[tokio::test]
async fn resuming_a_missing_workflow_is_an_error_but_cancelling_one_is_not() {
    let (sys, _db) = sysdb().await;
    sys.init_workflow(
        &workflow("wf-real"),
        None,
        WorkflowIdReusePolicy::ReturnExisting,
    )
    .await
    .unwrap();

    match sys
        .resume_workflows(&["wf-real", "wf-ghost"], None, None, None, None)
        .await
    {
        Err(Error::NonExistentWorkflow { workflow_ids }) => {
            assert_eq!(workflow_ids, ["wf-ghost"], "only the missing id is named");
        }
        other => panic!("expected a non-existent-workflow error, got {other:?}"),
    }
    let read = sys.get_workflow("wf-real").await.unwrap().unwrap();
    assert_eq!(
        read.status,
        WorkflowState::Pending,
        "the batch is rejected before anything moves",
    );

    let cancelled = sys
        .cancel_workflows(&["wf-ghost"], false, None, None)
        .await
        .expect("cancelling a missing workflow is a no-op, not an error");
    assert!(cancelled.is_empty());
}

/// Attributes are replaced wholesale, and `None` clears them.
#[tokio::test]
async fn attributes_are_replaced_not_merged() {
    let (sys, _db) = sysdb().await;
    let wf = NewWorkflow {
        attributes: Some(r#"{"tenant": "acme", "tier": "gold"}"#),
        ..NewWorkflow::new("wf-attrs")
    };
    sys.init_workflow(&wf, None, WorkflowIdReusePolicy::ReturnExisting)
        .await
        .unwrap();

    sys.update_workflow_attributes(
        &["wf-attrs"],
        AttributeUpdate::Replace(Some(r#"{"tier": "silver"}"#)),
        None,
    )
    .await
    .unwrap();
    let read = sys.get_workflow("wf-attrs").await.unwrap().unwrap();
    let attributes = read.attributes.unwrap();
    assert!(attributes.contains("silver"));
    assert!(
        !attributes.contains("acme"),
        "a replacement drops keys the new value omits, got {attributes}",
    );

    sys.update_workflow_attributes(&["wf-attrs"], AttributeUpdate::Replace(None), None)
        .await
        .unwrap();
    let read = sys.get_workflow("wf-attrs").await.unwrap().unwrap();
    assert_eq!(read.attributes, None);
}

/// **A merge adds keys and keeps the rest.** A key it names takes the new value, `null` included,
/// and attributes that are absent or not an object count as an empty object.
#[tokio::test]
async fn merging_attributes_adds_keys_and_keeps_the_rest() {
    let (sys, db) = sysdb().await;
    sys.init_workflow(
        &NewWorkflow::new("wf-merge"),
        None,
        WorkflowIdReusePolicy::ReturnExisting,
    )
    .await
    .unwrap();
    let merge = |json: &'static str| {
        let sys = &sys;
        async move {
            sys.update_workflow_attributes(
                &["wf-merge"],
                AttributeUpdate::Merge {
                    set: json,
                    remove: &[],
                },
                None,
            )
            .await
            .unwrap();
            let read = sys.get_workflow("wf-merge").await.unwrap().unwrap();
            serde_json::from_str::<serde_json::Value>(&read.attributes.unwrap()).unwrap()
        }
    };

    assert_eq!(
        merge(r#"{"a": 1}"#).await,
        serde_json::json!({"a": 1}),
        "into none"
    );
    assert_eq!(
        merge(r#"{"b": 2}"#).await,
        serde_json::json!({"a": 1, "b": 2})
    );
    assert_eq!(
        merge(r#"{"a": 3, "c": null}"#).await,
        serde_json::json!({"a": 3, "b": 2, "c": null}),
        "a named key is overwritten, and null is stored, not a deletion"
    );

    // Not an object, as another implementation might have left it.
    sqlx::query("UPDATE dbos.workflow_status SET attributes = '[1, 2]' WHERE workflow_uuid = $1")
        .bind("wf-merge")
        .execute(&db.pool().await)
        .await
        .unwrap();
    assert_eq!(merge(r#"{"d": 4}"#).await, serde_json::json!({"d": 4}));

    // An empty map into none leaves an empty object, not none.
    sys.init_workflow(
        &NewWorkflow::new("wf-merge-empty"),
        None,
        WorkflowIdReusePolicy::ReturnExisting,
    )
    .await
    .unwrap();
    sys.update_workflow_attributes(
        &["wf-merge-empty"],
        AttributeUpdate::Merge {
            set: "{}",
            remove: &[],
        },
        None,
    )
    .await
    .unwrap();
    let read = sys.get_workflow("wf-merge-empty").await.unwrap().unwrap();
    assert_eq!(read.attributes.as_deref(), Some("{}"));

    let refused = sys
        .update_workflow_attributes(
            &["wf-merge"],
            AttributeUpdate::Merge {
                set: "[1]",
                remove: &[],
            },
            None,
        )
        .await;
    assert!(
        matches!(&refused, Err(Error::InvalidInput { field, .. }) if field == "attributes"),
        "{refused:?}"
    );
}

/// **An attribute update on an id no workflow has is refused**, replacing or merging, rather than
/// reported as done with nothing written. A workflow that exists is updated whatever its
/// attributes were, which the merge test above shows for one that had none.
#[tokio::test]
async fn updating_the_attributes_of_a_missing_workflow_is_refused() {
    let (sys, _db) = sysdb().await;
    for update in [
        AttributeUpdate::Replace(Some(r#"{"a": 1}"#)),
        AttributeUpdate::Replace(None),
        AttributeUpdate::Merge {
            set: r#"{"a": 1}"#,
            remove: &[],
        },
    ] {
        let refused = sys
            .update_workflow_attributes(&["wf-nobody-has"], update, None)
            .await;
        assert!(
            matches!(
                &refused,
                Err(Error::NonExistentWorkflow { workflow_ids })
                    if workflow_ids == &["wf-nobody-has"]
            ),
            "{update:?}: {refused:?}"
        );
    }
}

/// **A merge also deletes keys**, in the same write that sets others. Deleting a key that isn't
/// there is no error, and a value set replaces the key's whole value, stored as it was given.
#[tokio::test]
async fn merging_attributes_deletes_the_keys_it_removes() {
    let (sys, _db) = sysdb().await;
    let wf = NewWorkflow {
        attributes: Some(r#"{"stale": 1, "kept": 2, "nested": {"a": 1, "b": 2}}"#),
        ..NewWorkflow::new("wf-remove")
    };
    for wf in [&wf, &NewWorkflow::new("wf-remove-none")] {
        sys.init_workflow(wf, None, WorkflowIdReusePolicy::ReturnExisting)
            .await
            .unwrap();
    }

    sys.update_workflow_attributes(
        &["wf-remove", "wf-remove-none"],
        AttributeUpdate::Merge {
            set: r#"{"nested": {"c": 3}, "note": null, "big": 123456789012345678901234567890}"#,
            remove: &["stale", "never-there"],
        },
        None,
    )
    .await
    .unwrap();
    let read = sys.get_workflow("wf-remove").await.unwrap().unwrap();
    let attributes = read.attributes.unwrap();
    assert!(
        attributes.contains("123456789012345678901234567890"),
        "a large integer is stored as given, got {attributes}"
    );
    let mut attributes: serde_json::Value = serde_json::from_str(&attributes).unwrap();
    attributes.as_object_mut().unwrap().remove("big");
    assert_eq!(
        attributes,
        serde_json::json!({"kept": 2, "nested": {"c": 3}, "note": null})
    );

    // Only the keys named, and a removal alone leaves an object, even of nothing.
    for (id, remaining) in [("wf-remove", r#"{"kept": 2}"#), ("wf-remove-none", "{}")] {
        sys.update_workflow_attributes(
            &[id],
            AttributeUpdate::Merge {
                set: "{}",
                remove: &["nested", "note", "big"],
            },
            None,
        )
        .await
        .unwrap();
        let read = sys.get_workflow(id).await.unwrap().unwrap();
        assert_eq!(read.attributes.as_deref(), Some(remaining), "{id}");
    }

    let refused = sys
        .update_workflow_attributes(
            &["wf-remove"],
            AttributeUpdate::Merge {
                set: r#"{"kept": 3, "fine": 1}"#,
                remove: &["other", "kept"],
            },
            None,
        )
        .await;
    assert!(
        matches!(
            &refused,
            Err(Error::InvalidInput { field, detail })
                if field == "attributes" && detail == r#"keys both set and removed: ["kept"]"#
        ),
        "{refused:?}"
    );
    let read = sys.get_workflow("wf-remove").await.unwrap().unwrap();
    assert_eq!(read.attributes.as_deref(), Some(r#"{"kept": 2}"#));
}

/// **A merge removes a key whatever it is named**, and only that key: the names reach the database
/// as an array's elements, so nothing in one is read as the array's own syntax.
#[tokio::test]
async fn merging_attributes_removes_a_key_whatever_it_is_named() {
    let (sys, _db) = sysdb().await;
    let names = [
        "", " ", "it's", "a\"b", "a\\b", "a,b", "{a}", "NULL", "null", "$.a", "clé",
    ];
    let mut attributes: serde_json::Map<String, serde_json::Value> = names
        .iter()
        .map(|&name| (name.to_owned(), 1.into()))
        .collect();
    attributes.insert("a".to_owned(), 2.into());
    let attributes = serde_json::Value::Object(attributes).to_string();
    let wf = NewWorkflow {
        attributes: Some(&attributes),
        ..NewWorkflow::new("wf-odd-keys")
    };
    sys.init_workflow(&wf, None, WorkflowIdReusePolicy::ReturnExisting)
        .await
        .unwrap();

    for (removed, name) in names.iter().enumerate() {
        sys.update_workflow_attributes(
            &["wf-odd-keys"],
            AttributeUpdate::Merge {
                set: "{}",
                remove: &[name],
            },
            None,
        )
        .await
        .unwrap();
        let read = sys.get_workflow("wf-odd-keys").await.unwrap().unwrap();
        let left: serde_json::Map<String, serde_json::Value> =
            serde_json::from_str(&read.attributes.unwrap()).unwrap();
        assert!(!left.contains_key(*name), "{name:?} is still in {left:?}");
        assert_eq!(
            left.len(),
            names.len() - removed,
            "after {name:?}: {left:?}"
        );
    }
    let read = sys.get_workflow("wf-odd-keys").await.unwrap().unwrap();
    assert_eq!(read.attributes.as_deref(), Some(r#"{"a": 2}"#));
}

/// **Attributes that are not an object count as empty when keys are removed too**, rather than
/// losing the array's elements of that name or failing on a scalar.
#[tokio::test]
async fn merging_attributes_that_are_not_an_object_starts_from_none() {
    let (sys, db) = sysdb().await;
    let stored = [
        ("wf-array", r#"["a", "b"]"#),
        ("wf-string", r#""a""#),
        ("wf-number", "1"),
        ("wf-null", "null"),
    ];
    let pool = db.pool().await;
    for (id, attributes) in stored {
        sys.init_workflow(
            &NewWorkflow::new(id),
            None,
            WorkflowIdReusePolicy::ReturnExisting,
        )
        .await
        .unwrap();
        // As another implementation might have left it.
        sqlx::query(
            "UPDATE dbos.workflow_status SET attributes = $2::jsonb WHERE workflow_uuid = $1",
        )
        .bind(id)
        .bind(attributes)
        .execute(&pool)
        .await
        .unwrap();
    }

    sys.update_workflow_attributes(
        &stored.map(|(id, _)| id),
        AttributeUpdate::Merge {
            set: r#"{"c": 1}"#,
            remove: &["a"],
        },
        None,
    )
    .await
    .unwrap();
    for (id, _) in stored {
        let read = sys.get_workflow(id).await.unwrap().unwrap();
        assert_eq!(read.attributes.as_deref(), Some(r#"{"c": 1}"#), "{id}");
    }
}

/// **An attribute update of several workflows changes all of them or none.** One that names a
/// missing workflow is refused naming every missing one, in the order listed and once each, and
/// the workflows that exist keep their attributes.
#[tokio::test]
async fn updating_the_attributes_of_several_workflows_is_all_or_nothing() {
    let (sys, _db) = sysdb().await;
    for id in ["wf-batch-a", "wf-batch-b", "wf-batch-other"] {
        let wf = NewWorkflow {
            attributes: Some(r#"{"stale": 1}"#),
            ..NewWorkflow::new(id)
        };
        sys.init_workflow(&wf, None, WorkflowIdReusePolicy::ReturnExisting)
            .await
            .unwrap();
    }
    let attributes = async |id: &str| sys.get_workflow(id).await.unwrap().unwrap().attributes;
    let update = AttributeUpdate::Merge {
        set: r#"{"tier": 1}"#,
        remove: &["stale"],
    };

    let refused = sys
        .update_workflow_attributes(
            &["wf-z", "wf-batch-a", "wf-y", "wf-batch-b", "wf-z"],
            update,
            None,
        )
        .await;
    assert!(
        matches!(
            &refused,
            Err(Error::NonExistentWorkflow { workflow_ids }) if workflow_ids == &["wf-z", "wf-y"]
        ),
        "{refused:?}"
    );
    sys.update_workflow_attributes(&[], update, None)
        .await
        .unwrap();
    for id in ["wf-batch-a", "wf-batch-b"] {
        assert_eq!(attributes(id).await.as_deref(), Some(r#"{"stale": 1}"#));
    }

    sys.update_workflow_attributes(&["wf-batch-b", "wf-batch-a", "wf-batch-b"], update, None)
        .await
        .unwrap();
    for id in ["wf-batch-a", "wf-batch-b"] {
        assert_eq!(attributes(id).await.as_deref(), Some(r#"{"tier": 1}"#));
    }
    assert_eq!(
        attributes("wf-batch-other").await.as_deref(),
        Some(r#"{"stale": 1}"#)
    );
}

/// **Merges of different keys into one workflow all land, however they interleave**, which a read
/// followed by a replacement cannot promise. Run many times, since a lost update is a race.
#[tokio::test(flavor = "multi_thread")]
async fn concurrent_merges_of_different_keys_all_land() {
    let (sys, _db) = sysdb().await;
    let sys = std::sync::Arc::new(sys);
    const MERGERS: usize = 8;
    for round in 0..20 {
        let id = format!("wf-merge-race-{round}");
        sys.init_workflow(
            &NewWorkflow::new(&id),
            None,
            WorkflowIdReusePolicy::ReturnExisting,
        )
        .await
        .unwrap();
        let mut merges = tokio::task::JoinSet::new();
        for i in 0..MERGERS {
            let (sys, id) = (std::sync::Arc::clone(&sys), id.clone());
            merges.spawn(async move {
                let json = format!(r#"{{"k{i}": {i}}}"#);
                sys.update_workflow_attributes(
                    &[&id],
                    AttributeUpdate::Merge {
                        set: &json,
                        remove: &[],
                    },
                    None,
                )
                .await
            });
        }
        while let Some(merged) = merges.join_next().await {
            merged.unwrap().unwrap();
        }
        let read = sys.get_workflow(&id).await.unwrap().unwrap();
        let attributes: serde_json::Map<String, serde_json::Value> =
            serde_json::from_str(&read.attributes.unwrap()).unwrap();
        assert_eq!(
            attributes.len(),
            MERGERS,
            "round {round} lost a key: {attributes:?}"
        );
    }
}

/// **Updates of overlapping sets of workflows, listed in different orders, all land in every one**,
/// the keys they set and the keys they remove. One may wait for another, or be rolled back as a
/// deadlock's victim and run again, but none fails or loses another's change.
#[tokio::test(flavor = "multi_thread")]
async fn concurrent_attribute_updates_of_the_same_workflows_all_land() {
    let (sys, _db) = sysdb().await;
    let sys = std::sync::Arc::new(sys);
    const UPDATERS: usize = 8;
    for round in 0..10 {
        let ids: Vec<String> = (0..4)
            .map(|i| format!("wf-batch-race-{round}-{i}"))
            .collect();
        let stale: serde_json::Map<String, serde_json::Value> = (0..UPDATERS)
            .map(|i| (format!("stale{i}"), i.into()))
            .collect();
        let stale = serde_json::Value::Object(stale).to_string();
        for id in &ids {
            let wf = NewWorkflow {
                attributes: Some(&stale),
                ..NewWorkflow::new(id)
            };
            sys.init_workflow(&wf, None, WorkflowIdReusePolicy::ReturnExisting)
                .await
                .unwrap();
        }
        let mut updates = tokio::task::JoinSet::new();
        for i in 0..UPDATERS {
            let sys = std::sync::Arc::clone(&sys);
            let mut ids = ids.clone();
            ids.rotate_left(i % 4);
            if i % 2 == 1 {
                ids.reverse();
            }
            updates.spawn(async move {
                let ids: Vec<&str> = ids.iter().map(String::as_str).collect();
                let set = format!(r#"{{"k{i}": {i}}}"#);
                let remove = format!("stale{i}");
                sys.update_workflow_attributes(
                    &ids,
                    AttributeUpdate::Merge {
                        set: &set,
                        remove: &[&remove],
                    },
                    None,
                )
                .await
            });
        }
        while let Some(updated) = updates.join_next().await {
            updated.unwrap().unwrap();
        }
        let expected: serde_json::Map<String, serde_json::Value> =
            (0..UPDATERS).map(|i| (format!("k{i}"), i.into())).collect();
        for id in &ids {
            let read = sys.get_workflow(id).await.unwrap().unwrap();
            let attributes: serde_json::Map<String, serde_json::Value> =
                serde_json::from_str(&read.attributes.unwrap()).unwrap();
            assert_eq!(attributes, expected, "{id}");
        }
    }
}

/// Values the database would accept but no caller meant are rejected before they are written.
///
/// The cases here are the ones that would otherwise create a row nobody can act on: a workflow
/// with no id, a queue named `""`, or a timeout that expires before the workflow starts.
#[tokio::test]
async fn empty_and_zero_values_are_rejected() {
    let (sys, _db) = sysdb().await;
    let cases: Vec<(&str, NewWorkflow)> = vec![
        ("workflow_id", NewWorkflow::new("")),
        (
            "queue_name",
            NewWorkflow {
                queue_name: Some(""),
                ..NewWorkflow::new("wf-bad")
            },
        ),
        (
            "name",
            NewWorkflow {
                name: Some(""),
                ..NewWorkflow::new("wf-bad")
            },
        ),
        (
            "deduplication_id",
            NewWorkflow {
                deduplication_id: Some(""),
                ..NewWorkflow::new("wf-bad")
            },
        ),
        (
            "delay",
            NewWorkflow {
                delay: Some(std::time::Duration::ZERO),
                ..NewWorkflow::new("wf-bad")
            },
        ),
        (
            "timeout",
            NewWorkflow {
                timeout: Some(std::time::Duration::ZERO),
                ..NewWorkflow::new("wf-bad")
            },
        ),
    ];

    for (expected_field, wf) in cases {
        match sys
            .init_workflow(&wf, None, WorkflowIdReusePolicy::ReturnExisting)
            .await
        {
            Err(Error::InvalidInput { field, .. }) => assert_eq!(
                field, expected_field,
                "the wrong field was blamed for {expected_field}",
            ),
            other => panic!("expected {expected_field} to be rejected, got {other:?}"),
        }
    }

    // Nothing was written on the way to any of those errors.
    let all = sys
        .list_workflows(&dbos::sysdb::types::WorkflowFilter::default(), None)
        .await
        .unwrap();
    assert!(all.is_empty(), "a rejected workflow must leave no row");
}

/// An absent auth context is stored as NULL however the caller spelled it.
///
/// Other SDKs on the same database may write `""` rather than null. Storing both spellings would
/// make an `authenticated_user` filter miss rows another SDK wrote — so the empty string is
/// normalised rather than rejected, which is the one place empty is not an error.
#[tokio::test]
async fn empty_auth_fields_are_normalised_to_null() {
    let (sys, _db) = sysdb().await;
    let wf = NewWorkflow {
        authenticated_user: Some(""),
        assumed_role: Some(""),
        ..NewWorkflow::new("wf-auth")
    };
    sys.init_workflow(&wf, None, WorkflowIdReusePolicy::ReturnExisting)
        .await
        .expect("empty auth fields are normalised, not rejected");

    let read = sys.get_workflow("wf-auth").await.unwrap().unwrap();
    assert_eq!(read.authenticated_user, None);
    assert_eq!(read.assumed_role, None);
}

/// A step's result survives and is found again by position — the whole of durable execution.
#[tokio::test]
async fn a_step_result_round_trips() {
    let (sys, _db) = sysdb().await;
    sys.init_workflow(
        &workflow("wf-steps"),
        None,
        WorkflowIdReusePolicy::ReturnExisting,
    )
    .await
    .unwrap();

    assert_eq!(
        sys.check_step("wf-steps", 0, "charge").await.unwrap(),
        None,
        "a step that has not run has no result",
    );

    let timing = StepTiming {
        started_at: Timestamp::from_epoch_ms(1_000),
        completed_at: Timestamp::from_epoch_ms(2_000),
    };
    sys.record_step(
        "wf-steps",
        0,
        "charge",
        Outcome::Output(Some(r#"{"ok":true}"#)),
        Some(PORTABLE_JSON),
        Some(timing),
        &owner_token(&sys, "wf-steps").await,
    )
    .await
    .unwrap();

    let read = sys
        .check_step("wf-steps", 0, "charge")
        .await
        .unwrap()
        .expect("the step should be recorded");
    assert_eq!(read.output.as_deref(), Some(r#"{"ok":true}"#));
    assert_eq!(read.error, None);
    assert_eq!(read.serialization.as_deref(), Some(PORTABLE_JSON));
    assert_eq!(read.started_at, Some(Timestamp::from_epoch_ms(1_000)));
    assert_eq!(read.completed_at, Some(Timestamp::from_epoch_ms(2_000)));

    // A position with no row of its own reads as absent even though the workflow has steps.
    // The join is against `function_id`, so it must not fall back to any recorded step.
    assert_eq!(sys.check_step("wf-steps", 1, "refund").await.unwrap(), None,);
}

/// Re-recording with the same completion is this caller's own retry; a different one is a rival.
///
/// This is the reason `completed_at` is a parameter rather than read inside the call: the conflict
/// check compares the stored completion to the caller's, so it is fixed once, outside the retry.
#[tokio::test]
async fn a_step_recorded_twice_distinguishes_a_retry_from_a_rival() {
    let (sys, _db) = sysdb().await;
    sys.init_workflow(
        &workflow("wf-twice"),
        None,
        WorkflowIdReusePolicy::ReturnExisting,
    )
    .await
    .unwrap();

    // Held in a variable, which is exactly what makes the retry below idempotent.
    let timing = StepTiming {
        started_at: Timestamp::from_epoch_ms(4_000),
        completed_at: Timestamp::from_epoch_ms(5_000),
    };
    let first = Outcome::Output(Some("first"));
    sys.record_step(
        "wf-twice",
        0,
        "charge",
        first,
        None,
        Some(timing),
        &owner_token(&sys, "wf-twice").await,
    )
    .await
    .unwrap();

    // The same timing again: an acknowledgement was lost and the caller asked again.
    sys.record_step(
        "wf-twice",
        0,
        "charge",
        first,
        None,
        Some(timing),
        &owner_token(&sys, "wf-twice").await,
    )
    .await
    .expect("a caller's own retry must succeed");

    // A different completion is a second execution, which must not take the step.
    let rival_timing = StepTiming {
        started_at: Timestamp::from_epoch_ms(4_000),
        completed_at: Timestamp::from_epoch_ms(6_000),
    };
    match sys
        .record_step(
            "wf-twice",
            0,
            "charge",
            Outcome::Output(Some("second")),
            None,
            Some(rival_timing),
            &owner_token(&sys, "wf-twice").await,
        )
        .await
    {
        Err(Error::StepNondeterminism { step_id, .. }) => assert_eq!(step_id, 0),
        other => panic!("expected the rival to be rejected, got {other:?}"),
    }

    // The first result stands.
    let read = sys
        .check_step("wf-twice", 0, "charge")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(read.output.as_deref(), Some("first"));
}

/// A replay whose code changed finds the wrong step at a position, and says so.
#[tokio::test]
async fn a_step_recorded_under_another_name_is_rejected() {
    let (sys, _db) = sysdb().await;
    sys.init_workflow(
        &workflow("wf-drift"),
        None,
        WorkflowIdReusePolicy::ReturnExisting,
    )
    .await
    .unwrap();
    sys.record_step(
        "wf-drift",
        0,
        "charge",
        Outcome::Output(None),
        None,
        None,
        &owner_token(&sys, "wf-drift").await,
    )
    .await
    .unwrap();

    match sys.check_step("wf-drift", 0, "refund").await {
        Err(Error::UnexpectedStep {
            expected, recorded, ..
        }) => {
            assert_eq!(expected, "refund");
            assert_eq!(recorded, "charge");
        }
        other => panic!("expected a step-drift error, got {other:?}"),
    }
}

/// Whether `step_id` of `workflow_id` is recorded at all.
async fn is_recorded(sys: &PostgresSystemDatabase, workflow_id: &str, step_id: i32) -> bool {
    sys.list_workflow_steps(workflow_id, false, None, None, None)
        .await
        .unwrap()
        .iter()
        .any(|step| step.step_id == step_id)
}

/// A statement timeout, as a hook injects it.
fn injected_timeout() -> Error {
    Error::Backend(BackendError {
        message: "injected: canceling statement due to statement timeout".to_owned(),
        sqlstate: Some("57014".to_owned()),
        kind: BackendErrorKind::Other,
    })
}

/// **A durable primitive returns a failure of its own work and records nothing**, so making the call
/// again does the work: an event write, an event read and a receive from a workflow, and a
/// workflow-level stream write and close, each failing for good where its hook is.
#[tokio::test]
async fn a_primitives_failed_work_is_not_recorded() {
    use dbos::__test_hooks::{fail_once, points};

    let (sys, _db) = sysdb().await;
    // Unique, because hooks are process-wide.
    let wf = format!("wf-unrecorded-work-{}", uuid::Uuid::new_v4());
    sys.init_workflow(&workflow(&wf), None, WorkflowIdReusePolicy::ReturnExisting)
        .await
        .unwrap();
    let owner = owner_token(&sys, &wf).await;
    let caller = |step_id| support::step_caller(&wf, step_id, &owner);
    let short = std::time::Duration::from_millis(100);
    sys.send_message(
        &Message {
            destination_id: &wf,
            topic: None,
            message: "\"hello\"",
            idempotency_key: None,
        },
        None,
        None,
        false,
        None,
    )
    .await
    .unwrap();

    // Each call fails once in its work, leaves its step unrecorded, and then succeeds.
    let failing = fail_once(points::SET_EVENT, &wf, injected_timeout());
    let set = || sys.set_event(caller(0), "present", "1", None);
    assert_eq!(set().await, Err(injected_timeout()), "set_event");
    assert_eq!(failing.fired(), 1);
    drop(failing);
    assert!(!is_recorded(&sys, &wf, 0).await, "set_event");
    assert_eq!(set().await, Ok(()), "set_event");

    let reader = GetEventCaller {
        workflow_id: &wf,
        step_id: 1,
        timeout_step_id: 2,
        codec: &support::TestCodec,
        owner_xid: &owner,
    };
    let failing = fail_once(points::GET_EVENT_POLL, &wf, injected_timeout());
    let read = || sys.get_event(&wf, "present", short, Some(reader));
    assert_eq!(read().await, Err(injected_timeout()), "get_event");
    assert_eq!(failing.fired(), 1);
    drop(failing);
    assert!(!is_recorded(&sys, &wf, 1).await, "get_event");
    assert_eq!(read().await.unwrap().unwrap().value, "1", "get_event");

    let failing = fail_once(points::RECV_POLL, &wf, injected_timeout());
    let receive = || sys.recv(caller(3), 4, None, short);
    assert_eq!(receive().await, Err(injected_timeout()), "recv");
    assert_eq!(failing.fired(), 1);
    drop(failing);
    assert!(!is_recorded(&sys, &wf, 3).await, "recv");
    assert!(receive().await.unwrap().is_some(), "recv");

    let failing = fail_once(points::WRITE_STREAM, &wf, injected_timeout());
    let write = || sys.write_stream(caller(5), "stream", "1", None, WrittenBy::Workflow);
    assert_eq!(write().await, Err(injected_timeout()), "write_stream");
    assert_eq!(failing.fired(), 1);
    drop(failing);
    assert!(!is_recorded(&sys, &wf, 5).await, "write_stream");
    assert_eq!(write().await, Ok(()), "write_stream");

    let failing = fail_once(points::WRITE_STREAM, &wf, injected_timeout());
    let close = || sys.close_stream(caller(6), "stream", WrittenBy::Workflow);
    assert_eq!(close().await, Err(injected_timeout()), "close_stream");
    assert_eq!(failing.fired(), 1);
    drop(failing);
    assert!(!is_recorded(&sys, &wf, 6).await, "close_stream");
    assert_eq!(close().await, Ok(()), "close_stream");
}

/// **A receive whose take fails records nothing and leaves the message waiting**: the failed
/// transaction rolls the consume back, and making the call again takes the message.
#[tokio::test]
async fn a_recv_whose_take_fails_leaves_the_message() {
    use dbos::__test_hooks::{fail_once, points};

    let (sys, _db) = sysdb().await;
    let wf = format!("wf-take-{}", uuid::Uuid::new_v4());
    sys.init_workflow(&workflow(&wf), None, WorkflowIdReusePolicy::ReturnExisting)
        .await
        .unwrap();
    let owner = owner_token(&sys, &wf).await;
    let caller = support::step_caller(&wf, 0, &owner);
    let short = std::time::Duration::from_millis(100);
    sys.send_message(
        &Message {
            destination_id: &wf,
            topic: None,
            message: "\"hello\"",
            idempotency_key: None,
        },
        None,
        None,
        false,
        None,
    )
    .await
    .unwrap();

    let failing = fail_once(points::RECV_TAKE, &wf, injected_timeout());
    let received = sys.recv(caller, 1, None, short).await;
    assert_eq!(failing.fired(), 1);
    drop(failing);
    assert_eq!(received, Err(injected_timeout()));
    assert!(!is_recorded(&sys, &wf, 0).await);
    let messages = sys.get_all_notifications(&wf).await.unwrap();
    assert_eq!(messages.len(), 1);
    assert!(!messages[0].consumed, "the failed take took nothing");
    assert!(sys.recv(caller, 1, None, short).await.unwrap().is_some());
}

/// **A recorded deadline this build cannot read is a blocking read's answer**, for a receive and
/// an event read alike: every replay meets the same row, so the failure comes back as it is
/// rather than as a signal, which would leave the workflow for a recovery that fails the same way.
#[tokio::test]
async fn an_unreadable_recorded_deadline_is_a_blocking_reads_answer() {
    let (sys, _db) = sysdb().await;
    let wf = "wf-unreadable-deadline";
    sys.init_workflow(&workflow(wf), None, WorkflowIdReusePolicy::ReturnExisting)
        .await
        .unwrap();
    let owner = owner_token(&sys, wf).await;
    let short = std::time::Duration::from_millis(100);
    let (recv_step, recv_deadline, get_event_step, get_event_deadline) = (0, 1, 2, 3);
    for deadline in [recv_deadline, get_event_deadline] {
        sys.record_step(
            wf,
            deadline,
            dbos::sysdb::types::step_names::SLEEP,
            Outcome::Output(Some("not epoch milliseconds")),
            Some(PORTABLE_JSON),
            None,
            &owner,
        )
        .await
        .unwrap();
    }

    // Twice: the second is the replay, which meets the same row.
    for run in ["the first run", "the replay"] {
        let received = sys
            .recv(
                support::step_caller(wf, recv_step, &owner),
                recv_deadline,
                None,
                short,
            )
            .await;
        assert!(
            matches!(received, Err(Error::Malformed(_))),
            "recv, {run}: {received:?}"
        );
        let read = sys
            .get_event(
                wf,
                "absent",
                short,
                Some(GetEventCaller {
                    workflow_id: wf,
                    step_id: get_event_step,
                    timeout_step_id: get_event_deadline,
                    codec: &support::TestCodec,
                    owner_xid: &owner,
                }),
            )
            .await;
        assert!(
            matches!(read, Err(Error::Malformed(_))),
            "get_event, {run}: {read:?}"
        );
    }
}

/// **Where nothing is checkpointed, a primitive records nothing**: a read outside a workflow, and
/// a stream write inside a step, which is that step's work. Their failures come back as they are.
#[tokio::test]
async fn a_primitive_that_records_nothing_returns_its_failure_as_it_is() {
    use dbos::__test_hooks::{fail_once, points};

    let (sys, _db) = sysdb().await;
    let wf = format!("wf-unrecorded-{}", uuid::Uuid::new_v4());
    sys.init_workflow(&workflow(&wf), None, WorkflowIdReusePolicy::ReturnExisting)
        .await
        .unwrap();
    let owner = owner_token(&sys, &wf).await;
    let short = std::time::Duration::from_millis(100);

    let failing = fail_once(points::GET_EVENT_POLL, &wf, injected_timeout());
    let outside = sys.get_event(&wf, "absent", short, None).await;
    assert_eq!(failing.fired(), 1);
    drop(failing);
    assert_eq!(
        outside,
        Err(injected_timeout()),
        "outside a workflow nothing is checkpointed"
    );

    let failing = fail_once(points::WRITE_STREAM, &wf, injected_timeout());
    let inside_a_step = sys
        .write_stream(
            support::step_caller(&wf, 8, &owner),
            "stream",
            "1",
            None,
            WrittenBy::Step,
        )
        .await;
    assert_eq!(failing.fired(), 1);
    drop(failing);
    assert_eq!(
        inside_a_step,
        Err(injected_timeout()),
        "a write inside a step is that step's work"
    );

    assert!(
        sys.list_workflow_steps(&wf, true, None, None, None)
            .await
            .unwrap()
            .is_empty(),
        "nothing is recorded"
    );
}

/// **A replay that fails to read its step's record leaves the record alone.** The receive succeeded
/// and is recorded; a replay whose check fails returns that failure, not nondeterminism, and the
/// next replay returns the message.
#[tokio::test]
async fn a_replay_whose_check_fails_leaves_the_record() {
    use dbos::__test_hooks::{fail_once, points};

    let (sys, _db) = sysdb().await;
    let wf = format!("wf-failed-replay-{}", uuid::Uuid::new_v4());
    sys.init_workflow(&workflow(&wf), None, WorkflowIdReusePolicy::ReturnExisting)
        .await
        .unwrap();
    let owner = owner_token(&sys, &wf).await;
    let message = Message {
        destination_id: &wf,
        topic: None,
        message: "\"hello\"",
        idempotency_key: None,
    };
    sys.send_message(&message, None, None, false, None)
        .await
        .unwrap();
    let receive = || {
        sys.recv(
            support::step_caller(&wf, 0, &owner),
            1,
            None,
            std::time::Duration::ZERO,
        )
    };
    let first = receive().await.unwrap();
    assert!(first.is_some());

    let failing = fail_once(points::STEP_CHECK, &wf, injected_timeout());
    assert_eq!(receive().await, Err(injected_timeout()));
    assert_eq!(failing.fired(), 1);
    drop(failing);

    assert_eq!(receive().await, Ok(first));
}

/// **A failure of the checkpoint around a primitive's work is returned and not recorded**: the
/// replay check that opens a receive or an event read, the deadline either records, a durable
/// sleep's wake time, and the step record that follows each primitive's work fail for good here.
///
/// The work before that last failure rolls back: no event is written, no message taken and no
/// stream entry inserted.
#[tokio::test]
async fn a_primitives_checkpoint_failure_is_not_recorded() {
    use dbos::__test_hooks::{fail_once, points};

    let (sys, _db) = sysdb().await;
    let wf = format!("wf-checkpoint-{}", uuid::Uuid::new_v4());
    sys.init_workflow(&workflow(&wf), None, WorkflowIdReusePolicy::ReturnExisting)
        .await
        .unwrap();
    let owner = owner_token(&sys, &wf).await;
    let caller = |step_id| support::step_caller(&wf, step_id, &owner);
    let short = std::time::Duration::from_millis(100);
    let reader = |step_id| GetEventCaller {
        workflow_id: &wf,
        step_id,
        timeout_step_id: step_id + 1,
        codec: &support::TestCodec,
        owner_xid: &owner,
    };
    fn answered<T: std::fmt::Debug>(what: &str, result: Result<T, Error>) {
        match result {
            Err(failed) if failed == injected_timeout() => {}
            other => panic!("{what}: expected the timeout; got {other:?}"),
        }
    }

    let failing = fail_once(points::STEP_CHECK, &wf, injected_timeout());
    answered(
        "recv's replay check",
        sys.recv(caller(0), 1, None, short).await,
    );
    assert_eq!(failing.fired(), 1);
    drop(failing);

    let failing = fail_once(points::STEP_CHECK, &wf, injected_timeout());
    answered(
        "get_event's replay check",
        sys.get_event(&wf, "absent", short, Some(reader(2))).await,
    );
    assert_eq!(failing.fired(), 1);
    drop(failing);

    let failing = fail_once(points::CHECKPOINT_SLEEP, &wf, injected_timeout());
    answered("recv's deadline", sys.recv(caller(4), 5, None, short).await);
    assert_eq!(failing.fired(), 1);
    drop(failing);

    let failing = fail_once(points::CHECKPOINT_SLEEP, &wf, injected_timeout());
    answered(
        "get_event's deadline",
        sys.get_event(&wf, "absent", short, Some(reader(6))).await,
    );
    assert_eq!(failing.fired(), 1);
    drop(failing);

    let failing = fail_once(points::CHECKPOINT_SLEEP, &wf, injected_timeout());
    answered("a sleep", sys.record_sleep(caller(8), short).await);
    assert_eq!(failing.fired(), 1);
    drop(failing);

    // From here each call's work succeeds and the step record after it fails.
    let failing = fail_once(points::PRIMITIVE_RECORD, &wf, injected_timeout());
    answered(
        "set_event's record",
        sys.set_event(caller(9), "key", "1", None).await,
    );
    assert_eq!(failing.fired(), 1);
    drop(failing);

    sys.send_message(
        &Message {
            destination_id: &wf,
            topic: None,
            message: "\"hello\"",
            idempotency_key: None,
        },
        None,
        None,
        false,
        None,
    )
    .await
    .unwrap();
    let failing = fail_once(points::PRIMITIVE_RECORD, &wf, injected_timeout());
    answered(
        "recv's record",
        sys.recv(caller(10), 11, None, std::time::Duration::ZERO)
            .await,
    );
    assert_eq!(failing.fired(), 1);
    drop(failing);

    // A zero timeout records no deadline, so the read goes straight to its record.
    let failing = fail_once(points::PRIMITIVE_RECORD, &wf, injected_timeout());
    answered(
        "get_event's record",
        sys.get_event(&wf, "absent", std::time::Duration::ZERO, Some(reader(12)))
            .await,
    );
    assert_eq!(failing.fired(), 1);
    drop(failing);

    let failing = fail_once(points::PRIMITIVE_RECORD, &wf, injected_timeout());
    answered(
        "write_stream's record",
        sys.write_stream(caller(14), "stream", "1", None, WrittenBy::Workflow)
            .await,
    );
    assert_eq!(failing.fired(), 1);
    drop(failing);

    let failing = fail_once(points::PRIMITIVE_RECORD, &wf, injected_timeout());
    answered(
        "close_stream's record",
        sys.close_stream(caller(15), "stream", WrittenBy::Workflow)
            .await,
    );
    assert_eq!(failing.fired(), 1);
    drop(failing);

    let recorded = sys
        .list_workflow_steps(&wf, true, None, None, None)
        .await
        .unwrap();
    assert!(recorded.is_empty(), "{recorded:?}");
    assert_eq!(
        sys.get_event(&wf, "key", std::time::Duration::ZERO, None)
            .await
            .unwrap(),
        None,
        "set_event's write rolled back"
    );
    assert!(
        sys.recv(caller(16), 17, None, std::time::Duration::ZERO)
            .await
            .unwrap()
            .is_some(),
        "recv's take rolled back, so the message is still there"
    );
}

/// A cancelled workflow stops at its next step boundary rather than replaying.
#[tokio::test]
async fn a_cancelled_workflow_refuses_to_replay_steps() {
    let (sys, _db) = sysdb().await;
    sys.init_workflow(
        &workflow("wf-stopped"),
        None,
        WorkflowIdReusePolicy::ReturnExisting,
    )
    .await
    .unwrap();
    sys.cancel_workflows(&["wf-stopped"], false, None, None)
        .await
        .unwrap();

    match sys.check_step("wf-stopped", 0, "charge").await {
        Err(Error::WorkflowCancelled { workflow_id }) => assert_eq!(workflow_id, "wf-stopped"),
        other => panic!("expected a cancellation error, got {other:?}"),
    }

    // One with no row has been deleted, so it is no longer the execution's that asks.
    match sys.check_step("wf-ghost", 0, "charge").await {
        Err(Error::WorkflowConflict { workflow_id }) => assert_eq!(workflow_id, "wf-ghost"),
        other => panic!("expected a conflict, got {other:?}"),
    }
}

/// The patch read answers with the first step at or past a position, so a gap below a recorded
/// step reads as that step, and only a history that ends before the position reads as nothing.
/// It is a gate like `check_step`: a cancelled or missing workflow is refused, not read.
#[tokio::test]
async fn the_patch_read_finds_the_first_step_at_or_past_a_position() {
    let (sys, _db) = sysdb().await;
    sys.init_workflow(
        &workflow("wf-gap"),
        None,
        WorkflowIdReusePolicy::ReturnExisting,
    )
    .await
    .unwrap();
    let owner = owner_token(&sys, "wf-gap").await;
    // Positions 0 and 2, as a receive waiting on its timeout leaves them.
    for (step_id, name) in [(0, "charge"), (2, "DBOS.sleep")] {
        sys.record_step(
            "wf-gap",
            step_id,
            name,
            Outcome::Output(None),
            None,
            None,
            &owner,
        )
        .await
        .unwrap();
    }

    let at = async |step_id| sys.check_step_at_or_after("wf-gap", step_id).await.unwrap();
    assert_eq!(at(0).await, Some((0, "charge".to_owned())));
    assert_eq!(
        at(1).await,
        Some((2, "DBOS.sleep".to_owned())),
        "the gap reads past"
    );
    assert_eq!(at(3).await, None, "the history ends before 3");

    sys.cancel_workflows(&["wf-gap"], false, None, None)
        .await
        .unwrap();
    match sys.check_step_at_or_after("wf-gap", 1).await {
        Err(Error::WorkflowCancelled { workflow_id }) => assert_eq!(workflow_id, "wf-gap"),
        other => panic!("expected a cancellation error, got {other:?}"),
    }
    match sys.check_step_at_or_after("wf-ghost", 0).await {
        Err(Error::WorkflowConflict { workflow_id }) => assert_eq!(workflow_id, "wf-ghost"),
        other => panic!("expected a conflict, got {other:?}"),
    }
}

/// Steps come back in execution order, and payloads can be declined.
#[tokio::test]
async fn steps_are_listed_in_execution_order() {
    let (sys, _db) = sysdb().await;
    sys.init_workflow(
        &workflow("wf-list"),
        None,
        WorkflowIdReusePolicy::ReturnExisting,
    )
    .await
    .unwrap();
    // Recorded out of order, to prove the ordering comes from `step_id` and not insertion.
    for id in [2, 0, 1] {
        // Both have to outlive the borrow: `Outcome` holds `&str`.
        let (name, output) = (format!("step-{id}"), format!("out-{id}"));
        sys.record_step(
            "wf-list",
            id,
            &name,
            Outcome::Output(Some(&output)),
            None,
            None,
            &owner_token(&sys, "wf-list").await,
        )
        .await
        .unwrap();
    }

    let steps = sys
        .list_workflow_steps("wf-list", true, None, None, None)
        .await
        .unwrap();
    let ids: Vec<i32> = steps.iter().map(|s| s.step_id).collect();
    assert_eq!(ids, [0, 1, 2], "ordered by position, not by when recorded");
    assert_eq!(steps[1].step_name, "step-1");
    assert_eq!(steps[1].output.as_deref(), Some("out-1"));

    let bare = sys
        .list_workflow_steps("wf-list", false, None, None, None)
        .await
        .unwrap();
    assert_eq!(bare.len(), 3, "declining payloads returns the same rows");
    assert_eq!(bare[1].output, None);
    assert_eq!(bare[1].step_name, "step-1", "other columns still load");

    let page = sys
        .list_workflow_steps("wf-list", true, Some(1), Some(1), None)
        .await
        .unwrap();
    assert_eq!(page.len(), 1);
    assert_eq!(page[0].step_id, 1);
}

/// A refused child start is recorded at the parent's step, so a replay returns the refusal rather
/// than trying the start again; a deduplication refusal a joining caller answers is not.
///
/// The refused insert rolls back, so the record is a write of its own. Its error is encoded by the
/// caller's codec and reads back as the refusal it was.
#[tokio::test]
async fn a_refused_child_start_is_recorded_unless_the_caller_joins() {
    let (sys, _db) = sysdb().await;
    for id in ["wf-parent", "wf-taken"] {
        sys.init_workflow(&workflow(id), None, WorkflowIdReusePolicy::ReturnExisting)
            .await
            .unwrap();
    }
    let holder = NewWorkflow {
        queue_name: Some("orders"),
        deduplication_id: Some("cart-1"),
        ..workflow("wf-holder")
    };
    sys.init_workflow(&holder, None, WorkflowIdReusePolicy::ReturnExisting)
        .await
        .unwrap();
    let owner = owner_token(&sys, "wf-parent").await;
    let at = |step_id, deduplication_joins| InitWorkflowCaller {
        parent_workflow_id: "wf-parent",
        step_id,
        step_name: "checkout",
        started_at: Timestamp::now(),
        owner_xid: &owner,
        codec: &support::TestCodec,
        deduplication_joins,
    };

    // A taken id under `Reject`: refused, and the refusal is the step's recorded outcome.
    let refused = sys
        .init_workflow(
            &workflow("wf-taken"),
            Some(InitWorkflowParent::Caller(at(0, false))),
            WorkflowIdReusePolicy::Reject,
        )
        .await
        .unwrap_err();
    assert!(
        matches!(&refused, Error::WorkflowIdInUse { workflow_id, .. } if workflow_id == "wf-taken"),
        "{refused:?}"
    );
    let step = sys
        .check_step("wf-parent", 0, "checkout")
        .await
        .unwrap()
        .expect("the refusal is recorded at the parent's step");
    assert_eq!(step.child_workflow_id, None);
    let mut record = support::TestCodec
        .decode(
            step.error.as_deref().expect("an error is recorded"),
            step.serialization.as_deref(),
        )
        .unwrap();
    let record = record
        .as_object_mut()
        .filter(|record| record.len() == 1)
        .and_then(|record| record.remove(CHILD_START_FAILED))
        .unwrap_or_else(|| panic!("not recorded as a failed start"));
    let recorded: Error = serde_json::from_value(record).unwrap();
    assert_eq!(recorded, refused, "the record reads back as the refusal");

    // A held key, for a caller that joins its holder: refused, and nothing recorded, since the
    // caller records the holder it joins instead.
    let kid = NewWorkflow {
        queue_name: Some("orders"),
        deduplication_id: Some("cart-1"),
        ..workflow("wf-kid")
    };
    let deduplicated = sys
        .init_workflow(
            &kid,
            Some(InitWorkflowParent::Caller(at(1, true))),
            WorkflowIdReusePolicy::Reject,
        )
        .await
        .unwrap_err();
    assert!(
        matches!(deduplicated, Error::QueueDeduplicated { .. }),
        "{deduplicated:?}"
    );
    assert_eq!(
        sys.check_step("wf-parent", 1, "checkout").await.unwrap(),
        None
    );

    // The same key for a caller that does not join: the refusal is its answer, and recorded.
    sys.init_workflow(
        &kid,
        Some(InitWorkflowParent::Caller(at(2, false))),
        WorkflowIdReusePolicy::Reject,
    )
    .await
    .unwrap_err();
    assert!(
        sys.check_step("wf-parent", 2, "checkout")
            .await
            .unwrap()
            .is_some_and(|step| step.error.is_some()),
        "the deduplication refusal is recorded"
    );
}

/// A child's row and the parent's record of starting it are written together, or not at all.
///
/// **The pair is one durable act.** Written as two statements there would be a window between
/// them, and a crash or a dropped future landing in it would leave a child workflow that existed
/// with nothing in its parent pointing at it — and, worse, a lasting failure of the second write
/// would report "the start failed" over a child that was already `PENDING` and would run.
/// `init_workflow` takes the caller so both rows share a transaction.
#[tokio::test]
async fn a_child_and_its_start_record_are_one_write() {
    let (sys, _db) = sysdb().await;
    sys.init_workflow(
        &workflow("wf-parent"),
        None,
        WorkflowIdReusePolicy::ReturnExisting,
    )
    .await
    .unwrap();

    let start = InitWorkflowCaller {
        parent_workflow_id: "wf-parent",
        step_id: 0,
        step_name: "checkout",
        started_at: Timestamp::now(),
        owner_xid: &owner_token(&sys, "wf-parent").await,
        codec: &support::TestCodec,
        deduplication_joins: false,
    };
    sys.init_workflow(
        &workflow("wf-kid"),
        Some(InitWorkflowParent::Caller(start)),
        WorkflowIdReusePolicy::ReturnExisting,
    )
    .await
    .expect("the child was not created");

    // One value wrote both, so the child's back-pointer and the parent's record of it cannot name
    // different parents — there is only one place to say it.
    assert_eq!(
        sys.get_workflow("wf-kid")
            .await
            .unwrap()
            .expect("the child's own row is missing")
            .parent_workflow_id
            .as_deref(),
        Some("wf-parent"),
    );
    let step = sys
        .check_step("wf-parent", 0, "checkout")
        .await
        .unwrap()
        .expect("the start is recorded against the parent's step");
    assert_eq!(step.child_workflow_id.as_deref(), Some("wf-kid"));

    // The other half of "or not at all": a start whose record cannot be written leaves no child.
    // A second child at a position the parent has already used is nondeterminism, and the refusal
    // has to take the row down with it — otherwise the caller is told its start failed while the
    // workflow it created sits `PENDING`, waiting for a recovery to run it.
    let clash = InitWorkflowCaller {
        parent_workflow_id: "wf-parent",
        step_id: 0,
        step_name: "checkout",
        started_at: Timestamp::now(),
        owner_xid: &owner_token(&sys, "wf-parent").await,
        codec: &support::TestCodec,
        deduplication_joins: false,
    };
    match sys
        .init_workflow(
            &workflow("wf-second-kid"),
            Some(InitWorkflowParent::Caller(clash)),
            WorkflowIdReusePolicy::ReturnExisting,
        )
        .await
    {
        Err(Error::StepNondeterminism { step_id, .. }) => assert_eq!(step_id, 0),
        other => panic!("expected the clashing start to be refused, got {other:?}"),
    }
    assert!(
        sys.get_workflow("wf-second-kid").await.unwrap().is_none(),
        "the refused start left a child workflow behind, which is the state the transaction exists \
         to make unreachable",
    );

    // And the first child is untouched by the refusal.
    assert_eq!(
        sys.check_step("wf-parent", 0, "checkout")
            .await
            .unwrap()
            .and_then(|step| step.child_workflow_id),
        Some("wf-kid".to_owned()),
    );
}

/// A child workflow is found by the position that started it, even before it finishes.
#[tokio::test]
async fn a_child_workflow_is_recorded_against_its_step() {
    let (sys, _db) = sysdb().await;
    for id in ["wf-parent", "wf-kid"] {
        sys.init_workflow(&workflow(id), None, WorkflowIdReusePolicy::ReturnExisting)
            .await
            .unwrap();
    }

    assert_eq!(
        sys.check_step("wf-parent", 0, "run_child").await.unwrap(),
        None,
        "nothing has started a child at this position",
    );
    sys.record_child_workflow(
        "wf-parent",
        "wf-kid",
        0,
        "run_child",
        None,
        &owner_token(&sys, "wf-parent").await,
    )
    .await
    .unwrap();
    // Read back through the ordinary replay check: the child id is a field of the recorded step,
    // not a separate lookup.
    let step = sys
        .check_step("wf-parent", 0, "run_child")
        .await
        .unwrap()
        .expect("the launch is recorded as a step");
    assert_eq!(step.child_workflow_id.as_deref(), Some("wf-kid"));
    assert_eq!(step.output, None);
    assert_eq!(
        step.error, None,
        "the launch carries no result; the child's outcome lives on the child's row",
    );

    // Recording the same child again is a retry, and must succeed however much later it is —
    // the completion time will differ, and the child id is what decides.
    sys.record_child_workflow(
        "wf-parent",
        "wf-kid",
        0,
        "run_child",
        None,
        &owner_token(&sys, "wf-parent").await,
    )
    .await
    .expect("re-recording the same child is idempotent");

    // A different child at the same position is nondeterminism in the parent.
    match sys
        .record_child_workflow(
            "wf-parent",
            "wf-other",
            0,
            "run_child",
            None,
            &owner_token(&sys, "wf-parent").await,
        )
        .await
    {
        Err(Error::StepNondeterminism { step_id, .. }) => assert_eq!(step_id, 0),
        other => panic!("expected a conflicting child to be rejected, got {other:?}"),
    }

    // An empty child id would wedge the parent on replay, so it is refused.
    match sys
        .record_child_workflow(
            "wf-parent",
            "",
            2,
            "run_child",
            None,
            &owner_token(&sys, "wf-parent").await,
        )
        .await
    {
        Err(Error::InvalidInput { field, .. }) => assert_eq!(field, "child_workflow_id"),
        other => panic!("expected an empty child id to be rejected, got {other:?}"),
    }

    // A plain step at another position started no workflow.
    sys.record_step(
        "wf-parent",
        1,
        "charge",
        Outcome::Output(None),
        None,
        None,
        &owner_token(&sys, "wf-parent").await,
    )
    .await
    .unwrap();
    let step = sys
        .check_step("wf-parent", 1, "charge")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(step.child_workflow_id, None);
}

/// Recording a step claims the workflow for the executor that ran it.
#[tokio::test]
async fn recording_a_step_restamps_the_executor() {
    let db = test_database().await;
    let pool = db.pool().await;
    let original = PostgresSystemDatabase::from_pool(pool.clone(), &Settings::default());
    let wf = NewWorkflow {
        executor_id: Some("executor-a"),
        ..workflow("wf-takeover")
    };
    original
        .init_workflow(&wf, None, WorkflowIdReusePolicy::ReturnExisting)
        .await
        .unwrap();

    // A second process recovers the workflow and runs a step.
    let recovering = PostgresSystemDatabase::from_pool(
        pool,
        &Settings {
            executor_id: Some("executor-b"),
            ..Settings::default()
        },
    );
    recovering
        .record_step(
            "wf-takeover",
            0,
            "charge",
            Outcome::Output(None),
            None,
            None,
            &owner_token(&recovering, "wf-takeover").await,
        )
        .await
        .unwrap();

    let read = recovering
        .get_workflow("wf-takeover")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        read.executor_id.as_deref(),
        Some("executor-b"),
        "running a step is what makes an executor the owner",
    );
}
/// A step may be recorded with no timings at all.
///
/// A host calling across an FFI boundary may have no timings to offer, and inventing them here
/// would record a duration this layer never measured. Half a pair needs no test: `timing` is an
/// `Option<StepTiming>`, so a start without a finish does not compile.
#[tokio::test]
async fn a_step_may_be_recorded_without_timings() {
    let (sys, _db) = sysdb().await;
    sys.init_workflow(
        &workflow("wf-timing"),
        None,
        WorkflowIdReusePolicy::ReturnExisting,
    )
    .await
    .unwrap();

    sys.record_step(
        "wf-timing",
        0,
        "charge",
        Outcome::Output(None),
        None,
        None,
        &owner_token(&sys, "wf-timing").await,
    )
    .await
    .expect("a step without timings is legal");

    let read = sys
        .check_step("wf-timing", 0, "charge")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(read.started_at, None);
    assert_eq!(read.completed_at, None);

    // And a timed step keeps both halves.
    let timing = StepTiming {
        started_at: Timestamp::from_epoch_ms(1_000),
        completed_at: Timestamp::from_epoch_ms(2_000),
    };
    sys.record_step(
        "wf-timing",
        1,
        "refund",
        Outcome::Output(None),
        None,
        Some(timing),
        &owner_token(&sys, "wf-timing").await,
    )
    .await
    .unwrap();
    let read = sys
        .check_step("wf-timing", 1, "refund")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(read.started_at, Some(Timestamp::from_epoch_ms(1_000)));
    assert_eq!(read.completed_at, Some(Timestamp::from_epoch_ms(2_000)));
}

/// Without a completion time there is nothing to compare, so a duplicate is accepted.
///
/// This is the cost of recording a step with no timings, and it is worth pinning rather than
/// discovering: the retry-versus-rival detection is *bought* with the timestamp, not free.
#[tokio::test]
async fn an_untimed_step_cannot_detect_a_rival() {
    let (sys, _db) = sysdb().await;
    sys.init_workflow(
        &workflow("wf-untimed"),
        None,
        WorkflowIdReusePolicy::ReturnExisting,
    )
    .await
    .unwrap();

    let first = Outcome::Output(Some("first"));
    sys.record_step(
        "wf-untimed",
        0,
        "charge",
        first,
        None,
        None,
        &owner_token(&sys, "wf-untimed").await,
    )
    .await
    .unwrap();

    let rival = Outcome::Output(Some("second"));
    sys.record_step(
        "wf-untimed",
        0,
        "charge",
        rival,
        None,
        None,
        &owner_token(&sys, "wf-untimed").await,
    )
    .await
    .expect("with no completion time there is nothing to compare against");

    // The first result still stands: the insert conflicted and changed nothing.
    let read = sys
        .check_step("wf-untimed", 0, "charge")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        read.output.as_deref(),
        Some("first"),
        "the duplicate is ignored, not applied",
    );
}

/// A step that raised is recorded as an error, and a void one as an empty success.
///
/// The two are different `Outcome` variants and land in different columns, so a replay can
/// tell "returned nothing" from "threw" — which a single nullable payload could not.
#[tokio::test]
async fn a_step_records_either_an_output_or_an_error() {
    let (sys, _db) = sysdb().await;
    sys.init_workflow(
        &workflow("wf-outcome"),
        None,
        WorkflowIdReusePolicy::ReturnExisting,
    )
    .await
    .unwrap();

    let failed = Outcome::Error(r#"{"type":"ValueError"}"#);
    sys.record_step(
        "wf-outcome",
        0,
        "charge",
        failed,
        None,
        None,
        &owner_token(&sys, "wf-outcome").await,
    )
    .await
    .unwrap();
    let read = sys
        .check_step("wf-outcome", 0, "charge")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(read.output, None);
    assert_eq!(read.error.as_deref(), Some(r#"{"type":"ValueError"}"#));

    // The default outcome is a void success, which is not the same as a failure.
    sys.record_step(
        "wf-outcome",
        1,
        "notify",
        Outcome::Output(None),
        None,
        None,
        &owner_token(&sys, "wf-outcome").await,
    )
    .await
    .unwrap();
    let read = sys
        .check_step("wf-outcome", 1, "notify")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(read.output, None);
    assert_eq!(read.error, None, "a void return is a success, not an error");
}

/// An executor that loses the checkpoint does not claim the workflow.
///
/// Winning the step is what proves an executor is advancing the workflow. Claiming regardless
/// would leave the row attributed to a process that is not running it — which is what an
/// unconditional re-stamp does, and why the claim follows the insert rather than preceding it.
#[tokio::test]
async fn losing_the_checkpoint_does_not_claim_the_workflow() {
    let db = test_database().await;
    let pool = db.pool().await;
    let winner = PostgresSystemDatabase::from_pool(
        pool.clone(),
        &Settings {
            executor_id: Some("executor-a"),
            ..Settings::default()
        },
    );
    let loser = PostgresSystemDatabase::from_pool(
        pool,
        &Settings {
            executor_id: Some("executor-b"),
            ..Settings::default()
        },
    );

    winner
        .init_workflow(
            &workflow("wf-race-step"),
            None,
            WorkflowIdReusePolicy::ReturnExisting,
        )
        .await
        .unwrap();

    let winning = StepTiming {
        started_at: Timestamp::from_epoch_ms(1_000),
        completed_at: Timestamp::from_epoch_ms(2_000),
    };
    winner
        .record_step(
            "wf-race-step",
            0,
            "charge",
            Outcome::Output(Some("first")),
            None,
            Some(winning),
            &owner_token(&winner, "wf-race-step").await,
        )
        .await
        .unwrap();
    let read = winner.get_workflow("wf-race-step").await.unwrap().unwrap();
    assert_eq!(read.executor_id.as_deref(), Some("executor-a"));

    // A second executor records the same position with its own completion time, and loses.
    let losing = StepTiming {
        started_at: Timestamp::from_epoch_ms(1_000),
        completed_at: Timestamp::from_epoch_ms(3_000),
    };
    let result = loser
        .record_step(
            "wf-race-step",
            0,
            "charge",
            Outcome::Output(Some("second")),
            None,
            Some(losing),
            &owner_token(&loser, "wf-race-step").await,
        )
        .await;
    assert!(
        matches!(result, Err(Error::StepNondeterminism { .. })),
        "expected the loser to be rejected, got {result:?}",
    );

    let read = winner.get_workflow("wf-race-step").await.unwrap().unwrap();
    assert_eq!(
        read.executor_id.as_deref(),
        Some("executor-a"),
        "the loser must not take ownership of a workflow it is not advancing",
    );
}

/// Descendants come back at every depth, and the root is not one of them.
#[tokio::test]
async fn workflow_children_reach_the_whole_tree() {
    let (sys, _db) = sysdb().await;
    for (id, parent) in [
        ("wf-root", None),
        ("wf-child", Some("wf-root")),
        ("wf-grandchild", Some("wf-child")),
        ("wf-stranger", None),
    ] {
        // Parentage arrives with the start that records it, so a tree is seeded by creating
        // each generation as its parent's child.
        let owner = match parent {
            Some(parent_workflow_id) => Some(owner_token(&sys, parent_workflow_id).await),
            None => None,
        };
        let caller = parent
            .zip(owner.as_deref())
            .map(|(parent_workflow_id, owner_xid)| InitWorkflowCaller {
                parent_workflow_id,
                step_id: 0,
                step_name: "spawn",
                started_at: Timestamp::now(),
                owner_xid,
                codec: &support::TestCodec,
                deduplication_joins: false,
            });
        sys.init_workflow(
            &NewWorkflow::new(id),
            caller.map(InitWorkflowParent::Caller),
            WorkflowIdReusePolicy::ReturnExisting,
        )
        .await
        .unwrap();
    }

    let mut children = sys.get_workflow_children("wf-root").await.unwrap();
    children.sort();
    assert_eq!(children, ["wf-child", "wf-grandchild"]);
    assert!(
        sys.get_workflow_children("wf-stranger")
            .await
            .unwrap()
            .is_empty(),
    );
}

/// Deleting a workflow takes its steps with it, and optionally its descendants.
#[tokio::test]
async fn deleting_a_workflow_cascades_to_its_rows() {
    let (sys, _db) = sysdb().await;
    for (id, parent) in [("wf-gone", None), ("wf-gone-kid", Some("wf-gone"))] {
        // Parentage arrives with the start that records it, so a tree is seeded by creating
        // each generation as its parent's child.
        let owner = match parent {
            Some(parent_workflow_id) => Some(owner_token(&sys, parent_workflow_id).await),
            None => None,
        };
        let caller = parent
            .zip(owner.as_deref())
            .map(|(parent_workflow_id, owner_xid)| InitWorkflowCaller {
                parent_workflow_id,
                step_id: 0,
                step_name: "spawn",
                started_at: Timestamp::now(),
                owner_xid,
                codec: &support::TestCodec,
                deduplication_joins: false,
            });
        sys.init_workflow(
            &NewWorkflow::new(id),
            caller.map(InitWorkflowParent::Caller),
            WorkflowIdReusePolicy::ReturnExisting,
        )
        .await
        .unwrap();
    }
    // Step 1, because seeding `wf-gone-kid` as this workflow's child recorded the start at 0.
    sys.record_step(
        "wf-gone",
        1,
        "charge",
        Outcome::Output(None),
        None,
        None,
        &owner_token(&sys, "wf-gone").await,
    )
    .await
    .unwrap();

    // Without the flag the child survives, so the cascade is opt-in rather than implied.
    let deleted = sys
        .delete_workflows(&["wf-gone"], false, None)
        .await
        .unwrap();
    assert_eq!(deleted, 1);
    assert!(sys.get_workflow("wf-gone").await.unwrap().is_none());
    assert!(sys.get_workflow("wf-gone-kid").await.unwrap().is_some());

    // The step went with the row, though nothing cascades to it any more: the delete names
    // `operation_outputs` itself.
    let steps = sys
        .list_workflow_steps("wf-gone", true, None, None, None)
        .await
        .unwrap();
    assert!(
        steps.is_empty(),
        "operation_outputs should be deleted with the workflow"
    );

    // With the flag, descendants go too.
    for (id, parent) in [
        ("wf-p", None),
        ("wf-c", Some("wf-p")),
        ("wf-g", Some("wf-c")),
    ] {
        // Parentage arrives with the start that records it, so a tree is seeded by creating
        // each generation as its parent's child.
        let owner = match parent {
            Some(parent_workflow_id) => Some(owner_token(&sys, parent_workflow_id).await),
            None => None,
        };
        let caller = parent
            .zip(owner.as_deref())
            .map(|(parent_workflow_id, owner_xid)| InitWorkflowCaller {
                parent_workflow_id,
                step_id: 0,
                step_name: "spawn",
                started_at: Timestamp::now(),
                owner_xid,
                codec: &support::TestCodec,
                deduplication_joins: false,
            });
        sys.init_workflow(
            &NewWorkflow::new(id),
            caller.map(InitWorkflowParent::Caller),
            WorkflowIdReusePolicy::ReturnExisting,
        )
        .await
        .unwrap();
    }
    let deleted = sys.delete_workflows(&["wf-p"], true, None).await.unwrap();
    assert_eq!(deleted, 3, "the whole tree, at every depth");
}

/// Recovery finds this executor's abandoned work, scoped by application version.
#[tokio::test]
async fn pending_workflows_are_scoped_by_executor_and_version() {
    let (sys, _db) = sysdb().await;
    for (id, executor, version) in [
        ("wf-mine", "alpha", "v1"),
        ("wf-theirs", "beta", "v1"),
        ("wf-old-code", "alpha", "v0"),
    ] {
        let wf = NewWorkflow {
            executor_id: Some(executor),
            application_version: Some(version),
            ..NewWorkflow::new(id)
        };
        sys.init_workflow(&wf, None, WorkflowIdReusePolicy::ReturnExisting)
            .await
            .unwrap();
    }
    // A finished workflow is not pending, whoever ran it.
    let done = NewWorkflow {
        executor_id: Some("alpha"),
        application_version: Some("v1"),
        ..NewWorkflow::new("wf-finished")
    };
    sys.init_workflow(&done, None, WorkflowIdReusePolicy::ReturnExisting)
        .await
        .unwrap();
    sys.record_workflow_outcome(
        "wf-finished",
        Outcome::Output(None),
        &owner_token(&sys, "wf-finished").await,
    )
    .await
    .unwrap();

    let found = ids(&sys, &pending("alpha", "v1")).await;
    assert_eq!(
        found,
        ["wf-mine"],
        "another executor's work, another version's work, and finished work are all excluded",
    );
}

/// **Recovery's write: a `PENDING` row goes back to `ENQUEUED`, keeping its own queue.**
///
/// Only a workflow that was never queued lands on the recovery queue. One enqueued onto `orders`
/// belongs to `orders` — putting it on the internal queue instead would move it out from under
/// whatever limits it was enqueued against.
#[tokio::test]
async fn reenqueue_for_recovery_returns_workflows_to_their_own_queues() {
    let (sys, _db) = sysdb().await;
    sys.upsert_queue(&NewQueue::new("orders"), OnExistingQueue::Update)
        .await
        .unwrap();
    for (id, queue) in [("wf-was-queued", Some("orders")), ("wf-never-queued", None)] {
        let wf = NewWorkflow {
            executor_id: Some("alpha"),
            application_version: Some("v1"),
            queue_name: queue,
            ..NewWorkflow::new(id)
        };
        sys.init_workflow(&wf, None, WorkflowIdReusePolicy::ReturnExisting)
            .await
            .unwrap();
    }
    // The queued one is `ENQUEUED` already; claim it so both start from `PENDING`, which is the
    // state recovery is about.
    let queue = sys.get_queue("orders").await.unwrap().unwrap();
    let claimed = sys
        .start_queued_workflows(&queue, "alpha", "v1", "claim", None, 0, 0)
        .await
        .unwrap()
        .started();
    assert_eq!(claimed, ["wf-was-queued"]);

    let mut moved = sys
        .reenqueue_for_recovery(&["alpha"], Some("v1"), INTERNAL_QUEUE)
        .await
        .unwrap();
    moved.sort();
    assert_eq!(moved, ["wf-never-queued", "wf-was-queued"]);

    let was_queued = sys.get_workflow("wf-was-queued").await.unwrap().unwrap();
    assert_eq!(was_queued.status, WorkflowState::Enqueued);
    assert_eq!(
        was_queued.queue_name.as_deref(),
        Some("orders"),
        "a workflow that came off a queue goes back to that queue"
    );
    assert!(
        was_queued.started_at.is_none(),
        "the dead run's start time would make the queue wait look like execution"
    );

    let never_queued = sys.get_workflow("wf-never-queued").await.unwrap().unwrap();
    assert_eq!(never_queued.status, WorkflowState::Enqueued);
    assert_eq!(
        never_queued.queue_name.as_deref(),
        Some(INTERNAL_QUEUE),
        "a workflow that was never queued lands on the recovery queue"
    );
}

/// **A repeat is harmless, which is the point of the executor predicate.**
///
/// Once a live executor has claimed a re-enqueued workflow, the claim stamps its own id, so a
/// second sweep naming the dead executor matches nothing. Without this, a duplicate recovery
/// request would tear a running workflow off its runner and offer it to the fleet again.
#[tokio::test]
async fn reenqueue_for_recovery_leaves_a_workflow_a_live_executor_took() {
    let (sys, _db) = sysdb().await;
    let wf = NewWorkflow {
        executor_id: Some("dead"),
        application_version: Some("v1"),
        ..NewWorkflow::new("wf-taken-over")
    };
    sys.init_workflow(&wf, None, WorkflowIdReusePolicy::ReturnExisting)
        .await
        .unwrap();

    assert_eq!(
        sys.reenqueue_for_recovery(&["dead"], Some("v1"), INTERNAL_QUEUE)
            .await
            .unwrap(),
        ["wf-taken-over"],
    );

    // A live executor claims it off the internal queue.
    let internal = NewQueue::new(INTERNAL_QUEUE);
    sys.upsert_queue(&internal, OnExistingQueue::Update)
        .await
        .unwrap();
    let queue = sys.get_queue(INTERNAL_QUEUE).await.unwrap().unwrap();
    assert_eq!(
        sys.start_queued_workflows(&queue, "live", "v1", "claim", None, 0, 0)
            .await
            .unwrap()
            .started(),
        ["wf-taken-over"],
    );

    // The dead executor's sweep runs again, and finds nothing of its own.
    assert!(
        sys.reenqueue_for_recovery(&["dead"], Some("v1"), INTERNAL_QUEUE)
            .await
            .unwrap()
            .is_empty(),
        "a repeat sweep tore a running workflow off its executor"
    );
    assert_eq!(
        sys.get_workflow("wf-taken-over")
            .await
            .unwrap()
            .unwrap()
            .status,
        WorkflowState::Pending,
        "the workflow the live executor is running was disturbed"
    );
}

/// Scoped by executor and version: another executor's, another version's, and finished work are all
/// left alone.
#[tokio::test]
async fn reenqueue_for_recovery_is_scoped_by_executor_and_version() {
    let (sys, _db) = sysdb().await;
    for (id, executor, version) in [
        ("wf-mine", "alpha", "v1"),
        ("wf-theirs", "beta", "v1"),
        ("wf-old-code", "alpha", "v0"),
    ] {
        let wf = NewWorkflow {
            executor_id: Some(executor),
            application_version: Some(version),
            ..NewWorkflow::new(id)
        };
        sys.init_workflow(&wf, None, WorkflowIdReusePolicy::ReturnExisting)
            .await
            .unwrap();
    }
    let done = NewWorkflow {
        executor_id: Some("alpha"),
        application_version: Some("v1"),
        ..NewWorkflow::new("wf-finished")
    };
    sys.init_workflow(&done, None, WorkflowIdReusePolicy::ReturnExisting)
        .await
        .unwrap();
    sys.record_workflow_outcome(
        "wf-finished",
        Outcome::Output(None),
        &owner_token(&sys, "wf-finished").await,
    )
    .await
    .unwrap();

    assert_eq!(
        sys.reenqueue_for_recovery(&["alpha"], Some("v1"), INTERNAL_QUEUE)
            .await
            .unwrap(),
        ["wf-mine"],
    );
    assert!(
        sys.reenqueue_for_recovery(&[], Some("v1"), INTERNAL_QUEUE)
            .await
            .unwrap()
            .is_empty(),
        "naming no executors moved something",
    );
}

/// With no version, every version's work of the named executors moves, keeping its version. An
/// executor not named is left alone.
#[tokio::test]
async fn reenqueue_for_recovery_with_no_version_reaches_every_version() {
    let (sys, _db) = sysdb().await;
    for (id, executor, version) in [
        ("wf-alpha-v1", "alpha", "v1"),
        ("wf-alpha-v0", "alpha", "v0"),
        ("wf-beta-v0", "beta", "v0"),
        ("wf-gamma-v1", "gamma", "v1"),
    ] {
        let wf = NewWorkflow {
            executor_id: Some(executor),
            application_version: Some(version),
            ..NewWorkflow::new(id)
        };
        sys.init_workflow(&wf, None, WorkflowIdReusePolicy::ReturnExisting)
            .await
            .unwrap();
    }

    let mut moved = sys
        .reenqueue_for_recovery(&["alpha", "beta"], None, INTERNAL_QUEUE)
        .await
        .unwrap();
    moved.sort();
    assert_eq!(moved, ["wf-alpha-v0", "wf-alpha-v1", "wf-beta-v0"]);
    for (id, version) in [
        ("wf-alpha-v0", "v0"),
        ("wf-alpha-v1", "v1"),
        ("wf-beta-v0", "v0"),
    ] {
        let row = sys.get_workflow(id).await.unwrap().unwrap();
        assert_eq!(row.status, WorkflowState::Enqueued);
        assert_eq!(row.app_version.as_deref(), Some(version));
    }
    let unnamed = sys.get_workflow("wf-gamma-v1").await.unwrap().unwrap();
    assert_eq!(unnamed.status, WorkflowState::Pending);
}

/// A delay can be moved while the workflow is held, and not after it is released.
#[tokio::test]
async fn a_delay_can_be_moved_only_while_the_workflow_is_delayed() {
    let (sys, db) = sysdb().await;
    let wf = NewWorkflow {
        queue_name: Some("orders"),
        delay: Some(std::time::Duration::from_secs(3600)),
        ..NewWorkflow::new("wf-delayed")
    };
    sys.init_workflow(&wf, None, WorkflowIdReusePolicy::ReturnExisting)
        .await
        .unwrap();
    assert_eq!(
        sys.get_workflow("wf-delayed")
            .await
            .unwrap()
            .unwrap()
            .status,
        WorkflowState::Delayed,
    );

    sys.set_workflow_delay(
        "wf-delayed",
        WorkflowDelay::Until(Timestamp::from_epoch_ms(9_000_000)),
        None,
    )
    .await
    .unwrap();
    let read = sys.get_workflow("wf-delayed").await.unwrap().unwrap();
    assert_eq!(read.delay_until, Some(Timestamp::from_epoch_ms(9_000_000)));

    // A relative delay resolves against the database clock, not the caller's.
    let before = db_now_ms(&db).await;
    sys.set_workflow_delay(
        "wf-delayed",
        WorkflowDelay::For(std::time::Duration::from_secs(60)),
        None,
    )
    .await
    .unwrap();
    let after = db_now_ms(&db).await;
    let read = sys.get_workflow("wf-delayed").await.unwrap().unwrap();
    let release = read.delay_until.unwrap().as_epoch_ms();
    assert!(
        (before + 60_000..=after + 60_000).contains(&release),
        "expected 60s after the write on the database clock, got {release}",
    );

    // A workflow that is not DELAYED is left alone: pushing its delay out cannot recall it.
    sys.init_workflow(
        &workflow("wf-running"),
        None,
        WorkflowIdReusePolicy::ReturnExisting,
    )
    .await
    .unwrap();
    sys.set_workflow_delay(
        "wf-running",
        WorkflowDelay::Until(Timestamp::from_epoch_ms(9_000_000)),
        None,
    )
    .await
    .unwrap();
    let read = sys.get_workflow("wf-running").await.unwrap().unwrap();
    assert_eq!(read.delay_until, None, "a PENDING workflow is untouched");
    assert_eq!(read.status, WorkflowState::Pending);
}

/// Releasing a delayed workflow clears its debounce key, and only its debounce key.
///
/// The key is held only while the workflow is DELAYED. Once released the workflow is committed
/// to running, so a later debounce with the same key must start a fresh workflow rather than
/// bounce this one.
#[tokio::test]
async fn releasing_a_delayed_workflow_clears_only_the_debounce_key() {
    let (sys, db) = sysdb().await;
    for (id, debounced) in [("wf-debounced", true), ("wf-plain-dedup", false)] {
        let key = format!("key-{id}");
        let wf = NewWorkflow {
            queue_name: Some("orders"),
            delay: Some(std::time::Duration::from_secs(3600)),
            deduplication_id: Some(&key),
            is_debounced: debounced,
            ..NewWorkflow::new(id)
        };
        sys.init_workflow(&wf, None, WorkflowIdReusePolicy::ReturnExisting)
            .await
            .unwrap();
    }
    // A workflow whose delay has not expired must not move.
    let held = NewWorkflow {
        queue_name: Some("orders"),
        delay: Some(std::time::Duration::from_secs(3600)),
        ..NewWorkflow::new("wf-still-held")
    };
    sys.init_workflow(&held, None, WorkflowIdReusePolicy::ReturnExisting)
        .await
        .unwrap();

    // Bring the first two due without waiting an hour.
    let mut conn = db.admin_connection().await;
    sqlx::query(sqlx::AssertSqlSafe(
        "UPDATE dbos.workflow_status SET delay_until_epoch_ms = 1 \
         WHERE workflow_uuid IN ('wf-debounced', 'wf-plain-dedup')",
    ))
    .execute(&mut conn)
    .await
    .unwrap();

    let moved = sys.transition_delayed_workflows().await.unwrap();
    assert_eq!(moved, 2, "only the two whose delay expired");

    let debounced = sys.get_workflow("wf-debounced").await.unwrap().unwrap();
    assert_eq!(debounced.status, WorkflowState::Enqueued);
    assert_eq!(
        debounced.deduplication_id, None,
        "a debounce key is released with the workflow",
    );

    let plain = sys.get_workflow("wf-plain-dedup").await.unwrap().unwrap();
    assert_eq!(plain.status, WorkflowState::Enqueued);
    assert_eq!(
        plain.deduplication_id.as_deref(),
        Some("key-wf-plain-dedup"),
        "an ordinary deduplication id is not a debounce key and must survive",
    );

    let held = sys.get_workflow("wf-still-held").await.unwrap().unwrap();
    assert_eq!(held.status, WorkflowState::Delayed);
}

/// The release compares each delay with the database clock, the one the delay was resolved
/// against: a row due a moment before the database's `now()` is released, one due after it is not.
#[tokio::test]
async fn the_release_is_decided_by_the_database_clock() {
    let (sys, db) = sysdb().await;
    for id in ["wf-due", "wf-not-yet"] {
        let wf = NewWorkflow {
            queue_name: Some("orders"),
            delay: Some(std::time::Duration::from_secs(3600)),
            ..NewWorkflow::new(id)
        };
        sys.init_workflow(&wf, None, WorkflowIdReusePolicy::ReturnExisting)
            .await
            .unwrap();
    }
    let now = db_now_ms(&db).await;
    let pool = db.pool().await;
    for (id, at) in [("wf-due", now - 1), ("wf-not-yet", now + 60_000)] {
        sqlx::query(
            r#"UPDATE "dbos"."workflow_status" SET delay_until_epoch_ms = $2
               WHERE workflow_uuid = $1"#,
        )
        .bind(id)
        .bind(at)
        .execute(&pool)
        .await
        .unwrap();
    }

    assert_eq!(sys.transition_delayed_workflows().await.unwrap(), 1);
    let status = |id| {
        let sys = &sys;
        async move { sys.get_workflow(id).await.unwrap().unwrap().status }
    };
    assert_eq!(status("wf-due").await, WorkflowState::Enqueued);
    assert_eq!(status("wf-not-yet").await, WorkflowState::Delayed);
}

/// A migrated system database whose clock is `seconds` off this process's, or `None` on
/// CockroachDB, whose clock can't be shifted.
async fn skewed_sysdb(seconds: i64) -> Option<(PostgresSystemDatabase, support::TestDatabase)> {
    let db = support::skewed_database(seconds).await?;
    let pool = db.pool().await;
    dbos::sysdb::migrations::runner::run(&pool, DEFAULT_SCHEMA, true)
        .await
        .expect("migrating the skewed database failed");
    Some((
        PostgresSystemDatabase::from_pool(pool, &Settings::default()),
        db,
    ))
}

/// **Delays and debounce deadlines hold however far the database's clock is from this
/// process's.** The offset is an hour, far beyond any delay here, so an instant resolved or a
/// release decided on the process's clock would land an hour from where these expect it.
async fn delays_hold_with_the_database_clock_off_by(seconds: i64) {
    let Some((sys, db)) = skewed_sysdb(seconds).await else {
        return;
    };
    let minute = 60_000;
    let within = |what: &str, at: i64, from: (i64, i64), offset: i64| {
        assert!(
            (from.0 + offset..=from.1 + offset).contains(&at),
            "{what} at {at}, outside {}..={} on the database clock",
            from.0 + offset,
            from.1 + offset,
        );
    };

    // The insert: the delay and the debounce deadline, both from the database clock.
    let before = db_now_ms(&db).await;
    enqueue_debounced(
        &sys,
        "wf-debounced",
        "checkout",
        "cart-1",
        std::time::Duration::from_secs(60),
        Some(std::time::Duration::from_secs(600)),
    )
    .await;
    let after = db_now_ms(&db).await;
    let read = sys.get_workflow("wf-debounced").await.unwrap().unwrap();
    within(
        "the release",
        read.delay_until.unwrap().as_epoch_ms(),
        (before, after),
        minute,
    );
    within(
        "the debounce deadline",
        read.debounce_deadline.unwrap().as_epoch_ms(),
        (before, after),
        10 * minute,
    );

    // A bounce: the period from the bounce, on the same clock.
    let before = db_now_ms(&db).await;
    sys.debounce_delayed_workflow(
        &bounce("checkout", "cart-1", std::time::Duration::from_secs(120)),
        None,
    )
    .await
    .unwrap();
    let after = db_now_ms(&db).await;
    let read = sys.get_workflow("wf-debounced").await.unwrap().unwrap();
    within(
        "the bounced release",
        read.delay_until.unwrap().as_epoch_ms(),
        (before, after),
        2 * minute,
    );

    // Moving a delay: a relative one from the write, on the same clock.
    let before = db_now_ms(&db).await;
    sys.set_workflow_delay(
        "wf-debounced",
        WorkflowDelay::For(std::time::Duration::from_secs(180)),
        None,
    )
    .await
    .unwrap();
    let after = db_now_ms(&db).await;
    let read = sys.get_workflow("wf-debounced").await.unwrap().unwrap();
    within(
        "the moved release",
        read.delay_until.unwrap().as_epoch_ms(),
        (before, after),
        3 * minute,
    );

    // The release: a row due by the database clock goes, and one that is not stays, whatever this
    // process's clock says. With the database ahead, the first is an hour from due here; with it
    // behind, the second is long past due here. Either way one row would go the wrong way if the
    // release read this process's clock.
    for id in ["wf-due", "wf-not-due"] {
        let wf = NewWorkflow {
            queue_name: Some("orders"),
            delay: Some(std::time::Duration::from_secs(3600)),
            ..NewWorkflow::new(id)
        };
        sys.init_workflow(&wf, None, WorkflowIdReusePolicy::ReturnExisting)
            .await
            .unwrap();
    }
    let db_now = db_now_ms(&db).await;
    let pool = db.pool().await;
    for (id, at) in [("wf-due", db_now - 1_000), ("wf-not-due", db_now + minute)] {
        sqlx::query(
            r#"UPDATE "dbos"."workflow_status" SET delay_until_epoch_ms = $2
               WHERE workflow_uuid = $1"#,
        )
        .bind(id)
        .bind(at)
        .execute(&pool)
        .await
        .unwrap();
    }
    sys.transition_delayed_workflows().await.unwrap();
    let status = |id| {
        let sys = &sys;
        async move { sys.get_workflow(id).await.unwrap().unwrap().status }
    };
    assert_eq!(status("wf-due").await, WorkflowState::Enqueued);
    assert_eq!(status("wf-not-due").await, WorkflowState::Delayed);
    assert_eq!(
        status("wf-debounced").await,
        WorkflowState::Delayed,
        "a release three minutes out on the database clock stays"
    );
}

#[tokio::test]
async fn delays_hold_with_the_database_clock_ahead() {
    delays_hold_with_the_database_clock_off_by(3600).await;
}

#[tokio::test]
async fn delays_hold_with_the_database_clock_behind() {
    delays_hold_with_the_database_clock_off_by(-3600).await;
}

/// A second workflow cannot take a deduplication key another already holds on the same queue.
///
/// SQLSTATE 23505 is translated rather than left to surface as a generic database failure. The
/// only unique index this insert can violate is migration 27's partial one on
/// `(queue_name, deduplication_id)`, since `ON CONFLICT (workflow_uuid)` absorbs the other.
#[tokio::test]
async fn a_held_deduplication_key_is_reported_as_such() {
    let (sys, _db) = sysdb().await;
    let holder = NewWorkflow {
        queue_name: Some("orders"),
        deduplication_id: Some("only-once"),
        ..NewWorkflow::new("wf-holder")
    };
    sys.init_workflow(&holder, None, WorkflowIdReusePolicy::ReturnExisting)
        .await
        .unwrap();

    let rival = NewWorkflow {
        queue_name: Some("orders"),
        deduplication_id: Some("only-once"),
        ..NewWorkflow::new("wf-rival")
    };
    match sys
        .init_workflow(&rival, None, WorkflowIdReusePolicy::ReturnExisting)
        .await
    {
        Err(Error::QueueDeduplicated {
            workflow_id,
            queue_name,
            deduplication_id,
        }) => {
            assert_eq!(workflow_id, "wf-rival");
            assert_eq!(queue_name, "orders");
            assert_eq!(deduplication_id, "only-once");
        }
        other => panic!("expected a deduplication error, got {other:?}"),
    }

    // The same key on a different queue is a different key: the index is on the pair.
    let elsewhere = NewWorkflow {
        queue_name: Some("reports"),
        deduplication_id: Some("only-once"),
        ..NewWorkflow::new("wf-elsewhere")
    };
    sys.init_workflow(&elsewhere, None, WorkflowIdReusePolicy::ReturnExisting)
        .await
        .expect("a deduplication key is scoped to its queue");

    // Re-submitting the *holder* is not a collision — `ON CONFLICT (workflow_uuid)` absorbs it.
    sys.init_workflow(&holder, None, WorkflowIdReusePolicy::ReturnExisting)
        .await
        .expect("the holder may re-submit itself");
}

/// Roles cross as a list and are stored as JSON, which is this layer's encoding rather than the
/// caller's.
///
/// Unlike `input` and the outcome payloads — opaque bytes whose format the caller chooses — the
/// column is always a JSON array of strings, for every SDK sharing the database, so the sysdb owns
/// it.
#[tokio::test]
async fn authenticated_roles_are_encoded_by_this_layer() {
    let (sys, db) = sysdb().await;
    let wf = NewWorkflow {
        authenticated_roles: vec!["admin", "auditor \"quoted\""],
        ..NewWorkflow::new("wf-roles")
    };
    sys.init_workflow(&wf, None, WorkflowIdReusePolicy::ReturnExisting)
        .await
        .unwrap();

    let read = sys.get_workflow("wf-roles").await.unwrap().unwrap();
    assert_eq!(read.authenticated_roles, ["admin", "auditor \"quoted\""]);

    // The stored form is JSON, so another SDK reading this column sees what it expects.
    let mut conn = db.admin_connection().await;
    let stored: Option<String> = sqlx::query_scalar(sqlx::AssertSqlSafe(
        "SELECT authenticated_roles FROM dbos.workflow_status WHERE workflow_uuid = 'wf-roles'",
    ))
    .fetch_one(&mut conn)
    .await
    .unwrap();
    assert_eq!(
        stored.as_deref(),
        Some(r#"["admin","auditor \"quoted\""]"#),
        "quotes must be escaped, which is why this is not string concatenation",
    );

    // No roles is NULL, not `[]`, so "none" has one representation in the column.
    sys.init_workflow(
        &NewWorkflow::new("wf-no-roles"),
        None,
        WorkflowIdReusePolicy::ReturnExisting,
    )
    .await
    .unwrap();
    let stored: Option<String> = sqlx::query_scalar(sqlx::AssertSqlSafe(
        "SELECT authenticated_roles FROM dbos.workflow_status WHERE workflow_uuid = 'wf-no-roles'",
    ))
    .fetch_one(&mut conn)
    .await
    .unwrap();
    assert_eq!(stored, None);
    assert!(
        sys.get_workflow("wf-no-roles")
            .await
            .unwrap()
            .unwrap()
            .authenticated_roles
            .is_empty(),
        "a NULL column reads back as no roles",
    );
}

/// A roles column holding the JSON `null` or the empty string reads as no roles, rather than failing the
/// read and every listing that meets the row. A value that is not a list at all still fails.
#[tokio::test]
async fn a_roles_column_holding_null_or_an_empty_string_reads_as_no_roles() {
    use dbos::sysdb::types::WorkflowFilter as F;
    let (sys, db) = sysdb().await;
    let mut conn = db.admin_connection().await;
    let mut set_roles = async |id: &str, roles: &str| {
        sys.init_workflow(&workflow(id), None, WorkflowIdReusePolicy::ReturnExisting)
            .await
            .unwrap();
        sqlx::query(
            "UPDATE dbos.workflow_status SET authenticated_roles = $2 WHERE workflow_uuid = $1",
        )
        .bind(id)
        .bind(roles)
        .execute(&mut conn)
        .await
        .unwrap();
    };

    let empty = ["null", ""];
    for (i, roles) in empty.iter().enumerate() {
        let id = format!("wf-no-roles-{i}");
        set_roles(&id, roles).await;
        let read = sys.get_workflow(&id).await.unwrap().unwrap();
        assert!(
            read.authenticated_roles.is_empty(),
            "{roles:?} read as roles"
        );
    }
    let listed = sys.list_workflows(&F::default(), None).await.unwrap();
    assert_eq!(listed.len(), empty.len());
    assert!(listed.iter().all(|w| w.authenticated_roles.is_empty()));

    for (i, roles) in ["{}", "not json"].iter().enumerate() {
        let id = format!("wf-bad-roles-{i}");
        set_roles(&id, roles).await;
        assert!(
            matches!(sys.get_workflow(&id).await, Err(Error::Malformed(_))),
            "{roles:?} read as a list of roles"
        );
    }
}

/// An empty `authenticated_user` or `assumed_role` reads as `None`, as this layer writes an empty
/// one, so "no user" reads the same whoever wrote the row.
#[tokio::test]
async fn an_empty_user_and_role_read_as_none() {
    let (sys, db) = sysdb().await;
    sys.init_workflow(
        &workflow("wf-empty-user"),
        None,
        WorkflowIdReusePolicy::ReturnExisting,
    )
    .await
    .unwrap();
    let mut conn = db.admin_connection().await;
    sqlx::query(sqlx::AssertSqlSafe(
        "UPDATE dbos.workflow_status SET authenticated_user = '', assumed_role = '' \
         WHERE workflow_uuid = 'wf-empty-user'",
    ))
    .execute(&mut conn)
    .await
    .unwrap();

    let read = sys.get_workflow("wf-empty-user").await.unwrap().unwrap();
    assert_eq!(read.authenticated_user, None);
    assert_eq!(read.assumed_role, None);
}

/// A duplicate submission does not take the executor stamp from the executor that owns the work.
///
/// A re-stamp would hand `executor_id` to whoever submitted last. That misdirects recovery: the
/// recovery sweep keys on `executor_id`, so the owner's sweep would stop finding the workflow and
/// the submitter's would start. A start that finds the row changes nothing on it.
#[tokio::test]
async fn a_duplicate_submission_does_not_steal_the_executor_stamp() {
    let (sys, _db) = sysdb().await;
    let running = NewWorkflow {
        executor_id: Some("executor-a"),
        ..workflow("wf-owned-elsewhere")
    };
    sys.init_workflow(&running, None, WorkflowIdReusePolicy::ReturnExisting)
        .await
        .unwrap();

    // A second process submits the same id. It does not own the workflow, and is told so.
    let duplicate = NewWorkflow {
        executor_id: Some("executor-b"),
        ..workflow("wf-owned-elsewhere")
    };
    let result = sys
        .init_workflow(&duplicate, None, WorkflowIdReusePolicy::ReturnExisting)
        .await
        .unwrap();
    assert!(
        !result.should_execute,
        "another owner holds this workflow, so running it would be a second execution",
    );

    let read = sys
        .get_workflow("wf-owned-elsewhere")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        read.executor_id.as_deref(),
        Some("executor-a"),
        "the stamp must stay with the executor that is actually running it",
    );
    // Which is what keeps recovery pointed at the right executor.
    assert_eq!(
        ids(&sys, &pending("executor-a", "v1")).await,
        ["wf-owned-elsewhere"],
    );
    assert!(ids(&sys, &pending("executor-b", "v1")).await.is_empty());
}

/// Attributes must be a JSON object holding no NUL, on both the paths that can set them and in a
/// filter.
///
/// Since this layer takes the encoded form, the check has to be made rather than inherited from a
/// type — and it is not cosmetic: `attributes @> …` is containment against an object, so a stored
/// array or scalar would silently never match any filter, and the `JSONB` column refuses a NUL.
#[tokio::test]
async fn attributes_must_be_a_json_object() {
    let (sys, _db) = sysdb().await;
    sys.init_workflow(
        &workflow("wf-attr-ok"),
        None,
        WorkflowIdReusePolicy::ReturnExisting,
    )
    .await
    .unwrap();

    for bad in [
        r#"[1,2,3]"#,
        "42",
        r#""a string""#,
        "not json at all",
        r#"{"a": "b\u0000"}"#,
    ] {
        // At creation.
        let wf = NewWorkflow {
            attributes: Some(bad),
            ..NewWorkflow::new("wf-attr-bad")
        };
        match sys
            .init_workflow(&wf, None, WorkflowIdReusePolicy::ReturnExisting)
            .await
        {
            Err(Error::InvalidInput { field, .. }) => assert_eq!(field, "attributes"),
            other => panic!("expected {bad} to be rejected at creation, got {other:?}"),
        }

        // And on update.
        match sys
            .update_workflow_attributes(&["wf-attr-ok"], AttributeUpdate::Replace(Some(bad)), None)
            .await
        {
            Err(Error::InvalidInput { field, .. }) => assert_eq!(field, "attributes"),
            other => panic!("expected {bad} to be rejected on update, got {other:?}"),
        }

        // And in a filter.
        let filter = WorkflowFilter {
            attributes: Some(bad),
            ..WorkflowFilter::default()
        };
        match sys.list_workflows(&filter, None).await {
            Err(Error::InvalidInput { field, .. }) => assert_eq!(field, "attributes"),
            other => panic!("expected {bad} to be rejected in a filter, got {other:?}"),
        }
    }

    // An object is fine, and so is clearing.
    sys.update_workflow_attributes(
        &["wf-attr-ok"],
        AttributeUpdate::Replace(Some(r#"{"tenant":"acme"}"#)),
        None,
    )
    .await
    .unwrap();
    sys.update_workflow_attributes(&["wf-attr-ok"], AttributeUpdate::Replace(None), None)
        .await
        .unwrap();

    // Nothing was written on the way to any of those errors.
    assert!(sys.get_workflow("wf-attr-bad").await.unwrap().is_none());
}

/// The version registry is idempotent on the name and ordered by timestamp, not by creation.
#[tokio::test]
async fn application_versions_are_registered_once_and_ordered_by_timestamp() {
    let (sys, _db) = sysdb().await;
    assert_eq!(
        sys.get_latest_application_version(None).await.unwrap(),
        None,
        "an empty registry is what a fresh database looks like, not an error",
    );

    sys.create_application_version("v1", None).await.unwrap();
    sys.create_application_version("v2", None).await.unwrap();

    // Registering the same name again is a no-op, not a second row.
    sys.create_application_version("v1", None).await.unwrap();
    let all = sys.list_application_versions().await.unwrap();
    assert_eq!(all.len(), 2);

    let latest = sys
        .get_latest_application_version(None)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(latest.version_name, "v2", "highest timestamp wins");

    // Promoting v1 makes it current even though v2 was created later — which is the whole point
    // of ordering on `version_timestamp` rather than `created_at`.
    sys.promote_application_version("v1", None).await.unwrap();

    let latest = sys
        .get_latest_application_version(None)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(latest.version_name, "v1");

    let all = sys.list_application_versions().await.unwrap();
    assert_eq!(
        all.iter()
            .map(|v| v.version_name.as_str())
            .collect::<Vec<_>>(),
        ["v1", "v2"],
        "the list is latest-first, on the same ordering",
    );

    // The generated id is distinct from the name, and stable across a repeat registration.
    let v1 = &all[0];
    assert_ne!(v1.version_id, v1.version_name);
    sys.create_application_version("v1", None).await.unwrap();
    let again = sys
        .get_latest_application_version(None)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        again.version_id, v1.version_id,
        "re-registering must not mint a new id or reset the promotion",
    );
    assert_eq!(again.version_timestamp, latest.version_timestamp);
}

/// **A promotion stamps the database's clock, and wins over a version stamped ahead of it.**
///
/// A version stamped in the database's future, by a peer whose clock ran ahead or by an explicit
/// timestamp, would otherwise stay the latest until the database's clock passed it: a promotion
/// stamped with plain now would sort below it and change nothing.
#[tokio::test]
async fn a_promotion_stamps_the_database_clock_and_wins_over_a_future_stamp() {
    let (sys, db) = sysdb().await;
    let pool = db.pool().await;
    let db_now = async || sys.database_time().await.unwrap().now().as_epoch_ms();
    sys.create_application_version("v1", None).await.unwrap();
    sys.create_application_version("v2", None).await.unwrap();
    let stamp = |name: &'static str| {
        let sys = &sys;
        async move {
            sys.list_application_versions()
                .await
                .unwrap()
                .into_iter()
                .find(|version| version.version_name == name)
                .unwrap()
                .version_timestamp
                .as_epoch_ms()
        }
    };

    // With nothing ahead of the clock, the stamp is the database's now.
    let before = db_now().await;
    sys.promote_application_version("v1", None).await.unwrap();
    let after = db_now().await;
    let promoted = stamp("v1").await;
    assert!(
        (before - 5..=after + 5).contains(&promoted),
        "stamped {promoted}, not the database's now ({before}..={after})"
    );

    // A version an hour ahead of the database's clock is the latest, and a promotion still wins.
    let ahead = Timestamp::from_epoch_ms(after + 3_600_000);
    support::set_version_timestamp(&pool, "v2", ahead).await;
    sys.promote_application_version("v1", None).await.unwrap();
    let latest = sys
        .get_latest_application_version(None)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(latest.version_name, "v1");
    assert_eq!(
        latest.version_timestamp.as_epoch_ms(),
        ahead.as_epoch_ms() + 1
    );

    // A version stamped at the largest value saturates a promotion, which ties it rather than
    // failing with an overflow.
    support::set_version_timestamp(&pool, "v2", Timestamp::from_epoch_ms(i64::MAX)).await;
    sys.promote_application_version("v1", None)
        .await
        .expect("a pinned version should not make promotion overflow");
    assert_eq!(stamp("v1").await, i64::MAX);
}

/// **A nameless promotion wins over every application's versions, as its latest read sees them.**
///
/// A nameless handle's latest read spans every application, so promoting a version another
/// application owns has to beat a peer's stamp too, even one ahead of the database's clock;
/// otherwise the promotion reports success and the peer's version stays the latest it reads.
#[tokio::test]
async fn a_nameless_promotion_wins_over_every_applications_versions() {
    let db = test_database().await;
    let pool = db.pool().await;
    let named = |name: &'static str| {
        PostgresSystemDatabase::from_pool(
            pool.clone(),
            &Settings {
                application_name: Some(name),
                ..Settings::default()
            },
        )
    };
    let (alpha, beta) = (named("alpha"), named("beta"));
    let nameless = PostgresSystemDatabase::from_pool(pool.clone(), &Settings::default());

    alpha
        .create_application_version("alpha-v1", None)
        .await
        .unwrap();
    beta.create_application_version("beta-v1", None)
        .await
        .unwrap();
    let ahead = nameless.database_time().await.unwrap().now().as_epoch_ms() + 3_600_000;
    support::set_version_timestamp(&pool, "beta-v1", Timestamp::from_epoch_ms(ahead)).await;

    nameless
        .promote_application_version("alpha-v1", None)
        .await
        .unwrap();
    let latest = nameless
        .get_latest_application_version(None)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(latest.version_name, "alpha-v1");
    assert_eq!(
        latest.app_name.as_deref(),
        Some("alpha"),
        "the owner is kept"
    );
}

/// The bulk readers report everything a workflow was sent, published, and streamed.
///
/// Written with raw SQL rather than through the writers, so the read shape is pinned on its own:
/// the rows go in out of order, with mixed topics and formats, and the readers must sort and
/// report them regardless of who wrote them.
#[tokio::test]
async fn the_bulk_readers_return_notifications_events_and_streams() {
    let (sys, db) = sysdb().await;
    sys.init_workflow(
        &workflow("wf-bulk"),
        None,
        WorkflowIdReusePolicy::ReturnExisting,
    )
    .await
    .unwrap();
    let mut conn = db.admin_connection().await;

    for sql in [
        "INSERT INTO dbos.notifications (message_uuid, destination_uuid, topic, message, \
         serialization, created_at_epoch_ms, consumed) \
         VALUES ('msg-2', 'wf-bulk', 'orders', '\"second\"', 'portable_json', 2000, false), \
                ('msg-1', 'wf-bulk', NULL, '\"first\"', NULL, 1000, true), \
                ('msg-3', 'wf-bulk', '__null__topic__', '\"third\"', NULL, 3000, false)",
        "INSERT INTO dbos.workflow_events (workflow_uuid, key, value, serialization) \
         VALUES ('wf-bulk', 'progress', '50', 'portable_json'), ('wf-bulk', 'answer', '42', NULL)",
        "INSERT INTO dbos.streams (workflow_uuid, key, \"offset\", value, serialization, \
         function_id) \
         VALUES ('wf-bulk', 'log', 1, '\"b\"', NULL, 7), \
                ('wf-bulk', 'log', 0, '\"a\"', 'portable_json', 3), \
                ('wf-bulk', 'audit', 0, '\"x\"', NULL, 3)",
    ] {
        sqlx::query(sqlx::AssertSqlSafe(sql))
            .execute(&mut conn)
            .await
            .unwrap();
    }

    // Oldest first, and a consumed message is still reported.
    let notifications = sys.get_all_notifications("wf-bulk").await.unwrap();
    assert_eq!(notifications.len(), 3);
    assert_eq!(notifications[0].message_uuid, "msg-1");
    assert_eq!(notifications[0].message, "\"first\"");
    // A NULL topic and the sentinel every SDK writes for the default topic both read as none.
    assert_eq!(notifications[0].topic, None, "a NULL topic");
    assert_eq!(notifications[2].message_uuid, "msg-3");
    assert_eq!(notifications[2].topic, None, "the default topic's sentinel");
    assert!(
        notifications[0].consumed,
        "receiving marks rather than deletes, so this must still be visible",
    );
    assert_eq!(notifications[1].topic.as_deref(), Some("orders"));
    assert_eq!(
        notifications[1].serialization.as_deref(),
        Some(PORTABLE_JSON)
    );

    let events = sys.get_all_events("wf-bulk").await.unwrap();
    assert_eq!(
        events.iter().map(|e| e.key.as_str()).collect::<Vec<_>>(),
        ["answer", "progress"],
    );
    assert_eq!(events[0].value, "42");
    assert_eq!(events[0].serialization, None);

    // Grouped by key, then in stream order — which the insertion order deliberately is not.
    let entries = sys.get_all_stream_entries("wf-bulk").await.unwrap();
    assert_eq!(
        entries
            .iter()
            .map(|e| (e.key.as_str(), e.offset))
            .collect::<Vec<_>>(),
        [("audit", 0), ("log", 0), ("log", 1)],
    );
    assert_eq!(entries[1].value, "\"a\"");
    // The step that wrote each entry, which a fork uses to decide what to carry forward.
    assert_eq!(
        entries.iter().map(|e| e.step_id).collect::<Vec<_>>(),
        [3, 3, 7],
    );

    // A workflow with none of any reads as empty rather than failing.
    sys.init_workflow(
        &workflow("wf-quiet"),
        None,
        WorkflowIdReusePolicy::ReturnExisting,
    )
    .await
    .unwrap();
    assert!(
        sys.get_all_notifications("wf-quiet")
            .await
            .unwrap()
            .is_empty()
    );
    assert!(sys.get_all_events("wf-quiet").await.unwrap().is_empty());
    assert!(
        sys.get_all_stream_entries("wf-quiet")
            .await
            .unwrap()
            .is_empty()
    );
}

/// Publishing a key writes the current value, a history row, and the step — or none of them.
#[tokio::test]
async fn set_event_publishes_a_value_and_its_history() {
    let (sys, db) = sysdb().await;
    sys.init_workflow(
        &workflow("wf-publisher"),
        None,
        WorkflowIdReusePolicy::ReturnExisting,
    )
    .await
    .unwrap();

    sys.set_event(
        support::step_caller("wf-publisher", 0, &owner_token(&sys, "wf-publisher").await),
        "progress",
        "50",
        Some(PORTABLE_JSON),
    )
    .await
    .unwrap();

    let events = sys.get_all_events("wf-publisher").await.unwrap();
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].key, "progress");
    assert_eq!(events[0].value, "50");
    assert_eq!(events[0].serialization.as_deref(), Some(PORTABLE_JSON));

    // The literal pins the library's recorded step name, so an accidental rename fails this test
    // instead of silently changing Rust workflow replay compatibility.
    let step = sys
        .check_step("wf-publisher", 0, "DBOS.setEvent")
        .await
        .unwrap()
        .expect("setting an event is a step");
    assert_eq!(step.step_name, "DBOS.setEvent");

    // Setting the same key again from a later step replaces the value and adds history.
    sys.set_event(
        support::step_caller("wf-publisher", 1, &owner_token(&sys, "wf-publisher").await),
        "progress",
        "100",
        None,
    )
    .await
    .unwrap();
    let events = sys.get_all_events("wf-publisher").await.unwrap();
    assert_eq!(events.len(), 1, "the current value is one row per key");
    assert_eq!(events[0].value, "100");

    let mut conn = db.admin_connection().await;
    let history: Vec<(i32, String)> = sqlx::query_as(sqlx::AssertSqlSafe(
        "SELECT function_id, value FROM dbos.workflow_events_history \
         WHERE workflow_uuid = 'wf-publisher' AND key = 'progress' ORDER BY function_id",
    ))
    .fetch_all(&mut conn)
    .await
    .unwrap();
    assert_eq!(
        history,
        [(0, "50".to_owned()), (1, "100".to_owned())],
        "history keeps a row per step, which is what a fork copies forward",
    );
}

/// A replayed publish is skipped, not repeated and not reported as a failure.
#[tokio::test]
async fn replaying_set_event_does_not_republish() {
    let (sys, db) = sysdb().await;
    sys.init_workflow(
        &workflow("wf-replay"),
        None,
        WorkflowIdReusePolicy::ReturnExisting,
    )
    .await
    .unwrap();
    sys.set_event(
        support::step_caller("wf-replay", 0, &owner_token(&sys, "wf-replay").await),
        "answer",
        "42",
        None,
    )
    .await
    .unwrap();

    // The same step id again — what a replay does. The recorded step short-circuits it, so the
    // second value never lands.
    sys.set_event(
        support::step_caller("wf-replay", 0, &owner_token(&sys, "wf-replay").await),
        "answer",
        "99",
        None,
    )
    .await
    .expect("a replay is skipped, not an error");

    let events = sys.get_all_events("wf-replay").await.unwrap();
    assert_eq!(events[0].value, "42", "the replay must not overwrite");

    // And the step check and the write are one commit: nothing partial is left behind.
    let mut conn = db.admin_connection().await;
    let rows: (i64,) = sqlx::query_as(sqlx::AssertSqlSafe(
        "SELECT count(*) FROM dbos.workflow_events_history WHERE workflow_uuid = 'wf-replay'",
    ))
    .fetch_one(&mut conn)
    .await
    .unwrap();
    assert_eq!(rows.0, 1, "the replay added no history row either");
}

/// How long the blocking reads wait between looks, and so how long a value takes to arrive when
/// nothing wakes the reader.
const RECHECK: std::time::Duration = std::time::Duration::from_secs(1);

/// Publisher and reader, both initialised, sharing one handle.
async fn publisher_and_reader(sys: &PostgresSystemDatabase, publisher: &str, reader: &str) {
    for id in [publisher, reader] {
        sys.init_workflow(&workflow(id), None, WorkflowIdReusePolicy::ReturnExisting)
            .await
            .unwrap();
    }
}

/// A value already published comes back without a wait.
#[tokio::test]
async fn an_event_already_published_returns_at_once() {
    let (sys, _db) = sysdb().await;
    sys.init_workflow(
        &workflow("wf-publisher"),
        None,
        WorkflowIdReusePolicy::ReturnExisting,
    )
    .await
    .unwrap();
    sys.set_event(
        support::step_caller("wf-publisher", 0, &owner_token(&sys, "wf-publisher").await),
        "progress",
        "50",
        Some(PORTABLE_JSON),
    )
    .await
    .unwrap();

    let began = Timestamp::now();
    let found = sys
        .get_event("wf-publisher", "progress", RECHECK * 30, None)
        .await
        .unwrap();

    assert_eq!(
        found,
        Some(EncodedValue {
            value: "50".to_owned(),
            serialization: Some(PORTABLE_JSON.to_owned()),
        })
    );
    // The first look answers it, so no interval is spent. Generous, because the assertion is
    // "did not wait for the loop" rather than a latency budget.
    assert!(
        Timestamp::now().duration_since(began).unwrap() < RECHECK,
        "a value already there should not cost an interval",
    );
}

/// A value published *after* the wait began still arrives — which is the whole feature.
///
/// **Nothing wakes the reader.** The publisher writes through a handle of its own, so the
/// registry it signals on the way out is not the one the reader subscribed to; no listener is
/// running and no trigger fires into this process. What delivers is the re-query, exactly as it
/// does on CockroachDB in every SDK. If this passed only with the listener running, the transport
/// would have become load-bearing and the design gone wrong.
///
/// The shared-handle case has its own test,
/// `a_write_wakes_a_waiter_in_its_own_process_with_nothing_pushing`. Publishing through `sys` here
/// would quietly retest that one instead, and a re-query loop that had stopped working would
/// still pass.
#[tokio::test]
async fn a_value_published_during_the_wait_still_arrives() {
    let db = test_database().await;
    let sys = std::sync::Arc::new(PostgresSystemDatabase::from_pool(
        db.pool().await,
        &Settings::default(),
    ));
    // Two handles over one database, each with its own pool: separate registries, so the wake
    // `set_event` does on its way out lands where the reader is not subscribed and only the row
    // itself crosses between them.
    let publisher = PostgresSystemDatabase::from_pool(db.pool().await, &Settings::default());
    publisher_and_reader(&sys, "wf-publisher", "wf-reader").await;

    // **The read is driven here rather than raced against a sleeping publisher**, because a sleep
    // does not order the two. A spawned publisher can be scheduled, sleep out its whole delay and
    // write before the reader has been polled once — and a value already in the table is answered
    // by the *first* look, so the test would pass with the re-query loop deleted. Pinned here, the
    // read is polled throughout the gate below and is known not to have answered when it lifts.
    //
    // What the gate establishes directly is that the read did not *answer* in two whole intervals,
    // which is not quite the same as having taken a look. The step from one to the other is that
    // the pool is already warm — `publisher_and_reader` above ran its inserts through this very
    // handle — so the first look is a round trip on a live connection, issued microseconds into
    // the gate rather than after it. A read still pending two intervals later has therefore
    // looked, missed, and gone back round the loop at least once.
    let read = sys.get_event("wf-publisher", "progress", RECHECK * 600, None);
    let mut read = std::pin::pin!(read);
    tokio::select! {
        answered = &mut read => {
            panic!("the read answered before anything was published: {answered:?}")
        }
        () = tokio::time::sleep(RECHECK * 2) => {}
    }

    // The other half of the ordering, and this one is checked rather than assumed: the key is
    // absent at this instant, so every look the read has taken has looked at a table without it.
    let mut probe = db.admin_connection().await;
    let present: (i64,) = sqlx::query_as(sqlx::AssertSqlSafe(
        "SELECT count(*) FROM dbos.workflow_events \
         WHERE workflow_uuid = 'wf-publisher' AND key = 'progress'",
    ))
    .fetch_one(&mut probe)
    .await
    .unwrap();
    assert_eq!(
        present.0, 0,
        "the value was already published, so the first look could have answered the read",
    );

    // Timed from here, so what the bound below measures is the publish reaching the reader rather
    // than anything the gate above spent.
    let began = Timestamp::now();
    publisher
        .set_event(
            support::step_caller(
                "wf-publisher",
                0,
                &owner_token(&publisher, "wf-publisher").await,
            ),
            "progress",
            "\"done\"",
            Some(PORTABLE_JSON),
        )
        .await
        .unwrap();

    // The read is given ten minutes, so its deadline cannot be what ends the wait — only the loop
    // finding the value can be. Bounded at ten intervals so that a loop which has slowed to some
    // longer period fails here rather than passing: "eventually" is the regression.
    let found = tokio::time::timeout(RECHECK * 10, read)
        .await
        .expect("the wait loop never delivered a value that was published during it")
        .unwrap();
    assert!(
        Timestamp::now().duration_since(began).unwrap() < RECHECK * 5,
        "delivered, but far slower than the interval it is supposed to run at",
    );

    assert_eq!(
        found,
        Some(EncodedValue {
            value: "\"done\"".to_owned(),
            serialization: Some(PORTABLE_JSON.to_owned()),
        })
    );
}

/// Nothing published by the deadline is a value, not an error.
///
/// An absence is reported as a value because a caller that wants an error can make one from it, and
/// cannot go the other way.
#[tokio::test]
async fn a_read_that_finds_nothing_reports_absence() {
    let (sys, _db) = sysdb().await;
    sys.init_workflow(
        &workflow("wf-publisher"),
        None,
        WorkflowIdReusePolicy::ReturnExisting,
    )
    .await
    .unwrap();

    let found = sys
        .get_event("wf-publisher", "never-set", BRIEFLY, None)
        .await
        .unwrap();
    assert_eq!(found, None);

    // A workflow that does not exist reads the same way: this waits for a key, not for a workflow.
    let found = sys
        .get_event("wf-nobody", "progress", BRIEFLY, None)
        .await
        .unwrap();
    assert_eq!(found, None);
}

/// A read inside a workflow records the publisher's own payload, in the publisher's own format.
///
/// Not a wrapper around the pair: the column holds what was published, so the row stays legible to
/// an operator and to every other SDK sharing the database.
#[tokio::test]
async fn a_read_records_the_publishers_own_payload() {
    let (sys, _db) = sysdb().await;
    publisher_and_reader(&sys, "wf-publisher", "wf-reader").await;
    sys.set_event(
        support::step_caller("wf-publisher", 0, &owner_token(&sys, "wf-publisher").await),
        "progress",
        "50",
        Some("pickle"),
    )
    .await
    .unwrap();

    let caller = GetEventCaller {
        workflow_id: "wf-reader",
        step_id: 0,
        timeout_step_id: 1,
        codec: &support::TestCodec,
        owner_xid: &owner_token(&sys, "wf-reader").await,
    };
    sys.get_event("wf-publisher", "progress", RECHECK * 30, Some(caller))
        .await
        .unwrap();

    let step = sys
        .check_step("wf-reader", 0, "DBOS.getEvent")
        .await
        .unwrap()
        .expect("reading an event inside a workflow is a step");
    assert_eq!(step.output.as_deref(), Some("50"));
    assert_eq!(
        step.serialization.as_deref(),
        Some("pickle"),
        "the publisher's format travels with the value, not this layer's",
    );
}

/// A replay returns what the first run saw, whatever has been published since.
#[tokio::test]
async fn a_replayed_read_returns_what_the_first_run_saw() {
    let (sys, _db) = sysdb().await;
    publisher_and_reader(&sys, "wf-publisher", "wf-reader").await;
    sys.set_event(
        support::step_caller("wf-publisher", 0, &owner_token(&sys, "wf-publisher").await),
        "progress",
        "50",
        None,
    )
    .await
    .unwrap();

    let caller = GetEventCaller {
        workflow_id: "wf-reader",
        step_id: 0,
        timeout_step_id: 1,
        codec: &support::TestCodec,
        owner_xid: &owner_token(&sys, "wf-reader").await,
    };
    let first = sys
        .get_event("wf-publisher", "progress", RECHECK * 30, Some(caller))
        .await
        .unwrap();
    assert_eq!(first.as_ref().map(|v| v.value.as_str()), Some("50"));

    sys.set_event(
        support::step_caller("wf-publisher", 1, &owner_token(&sys, "wf-publisher").await),
        "progress",
        "100",
        None,
    )
    .await
    .unwrap();
    let replayed = sys
        .get_event("wf-publisher", "progress", RECHECK * 30, Some(caller))
        .await
        .unwrap();
    assert_eq!(
        replayed, first,
        "a replay must not see a value that arrived after the decision it fed",
    );
}

/// A timeout is a result too, so a replay of one does not wait again — or find a late value.
#[tokio::test]
async fn a_replayed_timeout_stays_a_timeout() {
    let (sys, _db) = sysdb().await;
    publisher_and_reader(&sys, "wf-publisher", "wf-reader").await;

    let caller = GetEventCaller {
        workflow_id: "wf-reader",
        step_id: 0,
        timeout_step_id: 1,
        codec: &support::TestCodec,
        owner_xid: &owner_token(&sys, "wf-reader").await,
    };
    assert_eq!(
        sys.get_event("wf-publisher", "progress", BRIEFLY, Some(caller))
            .await
            .unwrap(),
        None,
    );

    // The replay is asked for thirty intervals, with still nothing published — so an
    // implementation that looked again rather than replaying would sit here rather than answer,
    // and the bound is what catches it. Nothing is published yet on purpose: with a value in the
    // table the first look ends the wait, and waiting-when-it-should-not becomes invisible.
    let began = Timestamp::now();
    assert_eq!(
        tokio::time::timeout(
            RECHECK * 5,
            sys.get_event("wf-publisher", "progress", RECHECK * 30, Some(caller)),
        )
        .await
        .expect("a replay waited instead of returning the answer it had already recorded")
        .unwrap(),
        None,
    );
    assert!(
        Timestamp::now().duration_since(began).unwrap() < RECHECK,
        "a replay must not wait at all",
    );

    // And a value arriving after the fact does not change it.
    sys.set_event(
        support::step_caller("wf-publisher", 0, &owner_token(&sys, "wf-publisher").await),
        "progress",
        "50",
        None,
    )
    .await
    .unwrap();
    assert_eq!(
        sys.get_event("wf-publisher", "progress", RECHECK * 30, Some(caller))
            .await
            .unwrap(),
        None,
        "the recorded absence is the answer, not a fresh look",
    );
}

/// A replay does not go looking at the publisher's table at all.
///
/// The recorded answer is the answer, so a replay must survive the row it was read from being
/// gone — deleted with its workflow, or garbage-collected. An implementation that replayed by
/// looking again would find nothing and sit here for the ten minutes it was given.
#[tokio::test]
async fn a_replayed_read_does_not_depend_on_the_row_still_existing() {
    let (sys, db) = sysdb().await;
    publisher_and_reader(&sys, "wf-publisher", "wf-reader").await;
    sys.set_event(
        support::step_caller("wf-publisher", 0, &owner_token(&sys, "wf-publisher").await),
        "progress",
        "50",
        None,
    )
    .await
    .unwrap();

    let caller = GetEventCaller {
        workflow_id: "wf-reader",
        step_id: 0,
        timeout_step_id: 1,
        codec: &support::TestCodec,
        owner_xid: &owner_token(&sys, "wf-reader").await,
    };
    let timeout = std::time::Duration::from_secs(600);
    let first = sys
        .get_event("wf-publisher", "progress", timeout, Some(caller))
        .await
        .unwrap();
    assert_eq!(first.as_ref().map(|v| v.value.as_str()), Some("50"));

    // The published value goes away, while the deadline the first run checkpointed has ten minutes
    // left — so nothing but the recorded step can end this wait.
    let mut conn = db.admin_connection().await;
    sqlx::query(sqlx::AssertSqlSafe(
        "DELETE FROM dbos.workflow_events WHERE workflow_uuid = 'wf-publisher'",
    ))
    .execute(&mut conn)
    .await
    .unwrap();

    let replayed = tokio::time::timeout(
        RECHECK * 10,
        sys.get_event("wf-publisher", "progress", timeout, Some(caller)),
    )
    .await
    .expect("a replay went looking for a row it had already read")
    .unwrap();
    assert_eq!(replayed, first);
}

/// A rival execution that records the read while this one is waiting wins, and this one adopts it.
///
/// The check that opens the read cannot cover this: the rival's step lands *during* the wait. So
/// the final read checks again inside the transaction that records, which is what makes the two
/// executions agree rather than making the loser fail.
#[tokio::test]
async fn a_read_adopts_a_rivals_answer_rather_than_failing() {
    let db = test_database().await;
    let sys = std::sync::Arc::new(PostgresSystemDatabase::from_pool(
        db.pool().await,
        &Settings::default(),
    ));
    publisher_and_reader(&sys, "wf-publisher", "wf-reader").await;

    let reading = {
        let sys = std::sync::Arc::clone(&sys);
        tokio::spawn(async move {
            sys.get_event(
                "wf-publisher",
                "progress",
                RECHECK * 30,
                Some(GetEventCaller {
                    workflow_id: "wf-reader",
                    step_id: 0,
                    timeout_step_id: 1,
                    codec: &support::TestCodec,
                    owner_xid: &owner_token(&*sys, "wf-reader").await,
                }),
            )
            .await
        })
    };

    // While it waits: another execution of wf-reader records the step, and only then does the value
    // appear. So the wait ends on a value this call must not return.
    tokio::time::sleep(BRIEFLY).await;
    sys.record_step(
        "wf-reader",
        0,
        "DBOS.getEvent",
        Outcome::Output(Some("\"rival\"")),
        Some(PORTABLE_JSON),
        None,
        &owner_token(&*sys, "wf-reader").await,
    )
    .await
    .unwrap();
    sys.set_event(
        support::step_caller("wf-publisher", 0, &owner_token(&*sys, "wf-publisher").await),
        "progress",
        "\"mine\"",
        None,
    )
    .await
    .unwrap();

    let found = tokio::time::timeout(RECHECK * 20, reading)
        .await
        .expect("the read never finished")
        .unwrap()
        .expect("losing the race is not a failure");
    assert_eq!(
        found,
        Some(EncodedValue {
            value: "\"rival\"".to_owned(),
            serialization: Some(PORTABLE_JSON.to_owned()),
        }),
        "the recorded step is the workflow's answer, whoever wrote it",
    );
}

/// The deadline is checkpointed as a step that completes now, not one that completes at the
/// deadline.
///
/// A read that answers in milliseconds under a long timeout must not be recorded as having taken
/// the whole timeout, or every step aggregate and every Conductor timeline reports it that way.
/// The sleep tests cover the other stamping, which is what a real sleep gets.
#[tokio::test]
async fn a_read_records_a_deadline_it_may_abandon_rather_than_a_sleep() {
    let (sys, _db) = sysdb().await;
    publisher_and_reader(&sys, "wf-publisher", "wf-reader").await;
    sys.set_event(
        support::step_caller("wf-publisher", 0, &owner_token(&sys, "wf-publisher").await),
        "progress",
        "50",
        None,
    )
    .await
    .unwrap();

    let timeout = std::time::Duration::from_secs(600);
    sys.get_event(
        "wf-publisher",
        "progress",
        timeout,
        Some(GetEventCaller {
            workflow_id: "wf-reader",
            step_id: 0,
            timeout_step_id: 1,
            codec: &support::TestCodec,
            owner_xid: &owner_token(&sys, "wf-reader").await,
        }),
    )
    .await
    .unwrap();

    let sleep = sys
        .check_step("wf-reader", 1, "DBOS.sleep")
        .await
        .unwrap()
        .expect("the deadline is checkpointed even when the value is already there");
    let started = sleep.started_at.unwrap();
    let completed = sleep.completed_at.unwrap();
    let deadline: i64 = sleep.output.unwrap().parse().unwrap();

    assert!(
        deadline - started.as_epoch_ms() >= timeout.as_millis() as i64,
        "the recorded deadline is still ten minutes out; only the completion differs",
    );
    assert!(
        completed.duration_since(started).unwrap() < RECHECK,
        "a deadline is stamped complete now, not at the deadline: \
         started {started:?}, completed {completed:?}",
    );
}

/// A recovered read resumes the original deadline instead of restarting the timeout.
///
/// Set up the way a crash leaves it: the deadline step is already recorded and has already passed,
/// while the read itself never got as far as recording anything. A ten-minute timeout must then
/// expire at once rather than ten minutes from now.
#[tokio::test]
async fn a_recovered_read_resumes_the_original_deadline() {
    let (sys, _db) = sysdb().await;
    publisher_and_reader(&sys, "wf-publisher", "wf-reader").await;
    sys.record_sleep(
        support::step_caller("wf-reader", 1, &owner_token(&sys, "wf-reader").await),
        std::time::Duration::ZERO,
    )
    .await
    .unwrap();

    let began = Timestamp::now();
    let found = tokio::time::timeout(
        RECHECK * 10,
        sys.get_event(
            "wf-publisher",
            "progress",
            std::time::Duration::from_secs(600),
            Some(GetEventCaller {
                workflow_id: "wf-reader",
                step_id: 0,
                timeout_step_id: 1,
                codec: &support::TestCodec,
                owner_xid: &owner_token(&sys, "wf-reader").await,
            }),
        ),
    )
    .await
    .expect("the recovered deadline had already passed; the timeout was restarted instead")
    .unwrap();

    assert_eq!(found, None);
    assert!(
        Timestamp::now().duration_since(began).unwrap() < RECHECK * 5,
        "the recovered deadline had already passed; the timeout was restarted instead",
    );
}

/// A read inside a cancelled workflow stops at its next step boundary rather than waiting out its
/// timeout.
///
/// Free, rather than a per-interval status check: the replay check that opens every read is a join
/// against `workflow_status`, so a cancelled caller is reported by the query already being made.
#[tokio::test]
async fn a_cancelled_reader_stops_rather_than_waiting() {
    let (sys, _db) = sysdb().await;
    publisher_and_reader(&sys, "wf-publisher", "wf-reader").await;
    let owner = owner_token(&sys, "wf-reader").await;
    sys.cancel_workflows(&["wf-reader"], false, None, None)
        .await
        .unwrap();

    let err = tokio::time::timeout(
        RECHECK * 10,
        sys.get_event(
            "wf-publisher",
            "progress",
            std::time::Duration::from_secs(600),
            Some(GetEventCaller {
                workflow_id: "wf-reader",
                step_id: 0,
                timeout_step_id: 1,
                codec: &support::TestCodec,
                owner_xid: &owner,
            }),
        ),
    )
    .await
    .expect("a cancelled reader waited out its timeout instead of stopping")
    .expect_err("a cancelled workflow finds out at its next step boundary");
    assert!(
        matches!(err, Error::WorkflowCancelled { ref workflow_id } if workflow_id == "wf-reader"),
        "unexpected error: {err:?}",
    );
}

/// A read waiting at a cap of one does not hold its permit across the wait.
///
/// The failure this rules out is a deadlock built from safe parts: cap the concurrent *waiters*
/// rather than the concurrent queries and one pool's worth of blocked reads blocks every later one
/// until they time out. The first reader here waits for something nobody will ever publish, so if
/// it holds the permit it holds it for the full timeout.
#[tokio::test]
async fn a_capped_read_does_not_hold_its_permit_across_the_wait() {
    let db = test_database().await;
    let sys = std::sync::Arc::new(PostgresSystemDatabase::from_pool(
        db.pool().await,
        &Settings {
            polling_concurrency: PollingConcurrency::AtMost(std::num::NonZeroU32::MIN),
            ..Settings::default()
        },
    ));
    sys.init_workflow(
        &workflow("wf-publisher"),
        None,
        WorkflowIdReusePolicy::ReturnExisting,
    )
    .await
    .unwrap();
    sys.set_event(
        support::step_caller("wf-publisher", 0, &owner_token(&*sys, "wf-publisher").await),
        "published",
        "50",
        None,
    )
    .await
    .unwrap();

    // First, and given a head start, so it is the one holding the permit if the permit is held.
    let forever = {
        let sys = std::sync::Arc::clone(&sys);
        tokio::spawn(async move {
            sys.get_event("wf-publisher", "never-published", RECHECK * 60, None)
                .await
        })
    };
    tokio::time::sleep(BRIEFLY).await;

    let found = tokio::time::timeout(
        RECHECK * 10,
        sys.get_event("wf-publisher", "published", RECHECK * 30, None),
    )
    .await
    .expect("starved: a polling permit is being held across a wait")
    .unwrap();
    assert_eq!(found.map(|v| v.value), Some("50".to_owned()));

    // Still waiting, as it should be, and dropped rather than awaited.
    assert!(!forever.is_finished());
    forever.abort();
}

/// One message to `wf-receiver`, from a sender outside a workflow.
async fn send_to_receiver(sys: &PostgresSystemDatabase, topic: Option<&str>, message: &str) {
    sys.send_message(
        &Message {
            destination_id: "wf-receiver",
            topic,
            message,
            idempotency_key: None,
        },
        Some(PORTABLE_JSON),
        None,
        false,
        None,
    )
    .await
    .unwrap();
}

/// A message already waiting is taken without a wait, and taken means consumed.
#[tokio::test]
async fn a_message_already_waiting_is_taken_at_once() {
    let (sys, _db) = sysdb().await;
    sys.init_workflow(
        &workflow("wf-receiver"),
        None,
        WorkflowIdReusePolicy::ReturnExisting,
    )
    .await
    .unwrap();
    send_to_receiver(&sys, Some("orders"), "\"one\"").await;

    let began = Timestamp::now();
    let taken = sys
        .recv(
            support::step_caller("wf-receiver", 0, &owner_token(&sys, "wf-receiver").await),
            1,
            Some("orders"),
            RECHECK * 600,
        )
        .await
        .unwrap();

    assert_eq!(
        taken,
        Some(EncodedValue {
            value: "\"one\"".to_owned(),
            serialization: Some(PORTABLE_JSON.to_owned()),
        })
    );
    assert!(
        Timestamp::now().duration_since(began).unwrap() < RECHECK,
        "a message already there should not cost an interval",
    );

    // Marked rather than deleted, so what a workflow was sent stays visible to export and audit.
    let notifications = sys.get_all_notifications("wf-receiver").await.unwrap();
    assert_eq!(notifications.len(), 1);
    assert!(notifications[0].consumed, "receiving consumes the message");

    let step = sys
        .check_step("wf-receiver", 0, "DBOS.recv")
        .await
        .unwrap()
        .expect("receiving is a step");
    assert_eq!(step.output.as_deref(), Some("\"one\""));
    assert_eq!(
        step.serialization.as_deref(),
        Some(PORTABLE_JSON),
        "the sender's format travels with the message",
    );
}

/// A message sent *after* the wait began still arrives, with nothing pushing.
#[tokio::test]
async fn a_message_sent_during_the_wait_still_arrives() {
    let db = test_database().await;
    let sys = std::sync::Arc::new(PostgresSystemDatabase::from_pool(
        db.pool().await,
        &Settings::default(),
    ));
    sys.init_workflow(
        &workflow("wf-receiver"),
        None,
        WorkflowIdReusePolicy::ReturnExisting,
    )
    .await
    .unwrap();

    let sending = {
        let sys = std::sync::Arc::clone(&sys);
        tokio::spawn(async move {
            // Long enough that the receiver's first look has already found nothing.
            tokio::time::sleep(BRIEFLY).await;
            send_to_receiver(&sys, None, "\"late\"").await;
        })
    };

    // Ten minutes to receive in, so the deadline cannot be what ends the wait — only the loop
    // finding the message can be — and ten intervals to do it in.
    let began = Timestamp::now();
    let taken = tokio::time::timeout(
        RECHECK * 10,
        sys.recv(
            support::step_caller("wf-receiver", 0, &owner_token(&*sys, "wf-receiver").await),
            1,
            None,
            RECHECK * 600,
        ),
    )
    .await
    .expect("the wait loop never delivered a message that was sent during it")
    .unwrap();
    assert!(
        Timestamp::now().duration_since(began).unwrap() < RECHECK * 5,
        "delivered, but far slower than the interval it is supposed to run at",
    );

    sending.await.unwrap();
    assert_eq!(taken.map(|m| m.value), Some("\"late\"".to_owned()));
}

/// Nothing sent by the deadline is a value, not an error — and it is recorded as one.
#[tokio::test]
async fn a_recv_that_finds_nothing_reports_absence() {
    let (sys, _db) = sysdb().await;
    sys.init_workflow(
        &workflow("wf-receiver"),
        None,
        WorkflowIdReusePolicy::ReturnExisting,
    )
    .await
    .unwrap();

    assert_eq!(
        sys.recv(
            support::step_caller("wf-receiver", 0, &owner_token(&sys, "wf-receiver").await),
            1,
            Some("orders"),
            BRIEFLY
        )
        .await
        .unwrap(),
        None,
    );
    let step = sys
        .check_step("wf-receiver", 0, "DBOS.recv")
        .await
        .unwrap()
        .expect("a timeout is a result, and results are recorded");
    assert_eq!(step.output, None, "nothing received is a NULL output");

    // A message on another topic is not this receiver's, and the sentinel topic is its own topic
    // rather than a wildcard.
    send_to_receiver(&sys, None, "\"untopicked\"").await;
    assert_eq!(
        sys.recv(
            support::step_caller("wf-receiver", 2, &owner_token(&sys, "wf-receiver").await),
            3,
            Some("orders"),
            BRIEFLY
        )
        .await
        .unwrap(),
        None,
        "a message on the default topic is not a message on `orders`",
    );
}

/// Messages are taken oldest first, and each exactly once.
#[tokio::test]
async fn messages_are_taken_oldest_first() {
    let (sys, _db) = sysdb().await;
    sys.init_workflow(
        &workflow("wf-receiver"),
        None,
        WorkflowIdReusePolicy::ReturnExisting,
    )
    .await
    .unwrap();
    for message in ["\"one\"", "\"two\"", "\"three\""] {
        send_to_receiver(&sys, Some("orders"), message).await;
    }

    let mut taken = Vec::new();
    for step_id in [0, 2, 4] {
        taken.push(
            sys.recv(
                support::step_caller(
                    "wf-receiver",
                    step_id,
                    &owner_token(&sys, "wf-receiver").await,
                ),
                step_id + 1,
                Some("orders"),
                RECHECK * 600,
            )
            .await
            .unwrap()
            .map(|m| m.value),
        );
    }
    assert_eq!(
        taken,
        [
            Some("\"one\"".to_owned()),
            Some("\"two\"".to_owned()),
            Some("\"three\"".to_owned()),
        ],
        "FIFO, and no message twice",
    );
}

/// A replay returns the message the first run took, and does not take another.
#[tokio::test]
async fn a_replayed_recv_does_not_take_a_second_message() {
    let (sys, _db) = sysdb().await;
    sys.init_workflow(
        &workflow("wf-receiver"),
        None,
        WorkflowIdReusePolicy::ReturnExisting,
    )
    .await
    .unwrap();
    send_to_receiver(&sys, Some("orders"), "\"one\"").await;
    send_to_receiver(&sys, Some("orders"), "\"two\"").await;

    let first = sys
        .recv(
            support::step_caller("wf-receiver", 0, &owner_token(&sys, "wf-receiver").await),
            1,
            Some("orders"),
            RECHECK * 600,
        )
        .await
        .unwrap();
    let replayed = sys
        .recv(
            support::step_caller("wf-receiver", 0, &owner_token(&sys, "wf-receiver").await),
            1,
            Some("orders"),
            RECHECK * 600,
        )
        .await
        .unwrap();

    assert_eq!(replayed, first, "a replay returns, it does not receive");
    let consumed = sys
        .get_all_notifications("wf-receiver")
        .await
        .unwrap()
        .iter()
        .filter(|n| n.consumed)
        .count();
    assert_eq!(consumed, 1, "the replay must not have taken the second one");
}

/// A replay does not go looking for a message it has already been given.
///
/// The recorded answer is the answer, so a replay must return at once even when the queue is empty
/// — an implementation that looked again would sit here for the ten minutes it was given.
#[tokio::test]
async fn a_replayed_recv_does_not_wait_for_a_message_it_already_has() {
    let (sys, _db) = sysdb().await;
    sys.init_workflow(
        &workflow("wf-receiver"),
        None,
        WorkflowIdReusePolicy::ReturnExisting,
    )
    .await
    .unwrap();
    send_to_receiver(&sys, Some("orders"), "\"one\"").await;

    let timeout = RECHECK * 600;
    let first = sys
        .recv(
            support::step_caller("wf-receiver", 0, &owner_token(&sys, "wf-receiver").await),
            1,
            Some("orders"),
            timeout,
        )
        .await
        .unwrap();
    assert_eq!(first.as_ref().map(|m| m.value.as_str()), Some("\"one\""));

    // Nothing is waiting now, and the deadline the first run checkpointed has ten minutes left —
    // so only the recorded step can end this call.
    let began = Timestamp::now();
    let replayed = tokio::time::timeout(
        RECHECK * 10,
        sys.recv(
            support::step_caller("wf-receiver", 0, &owner_token(&sys, "wf-receiver").await),
            1,
            Some("orders"),
            timeout,
        ),
    )
    .await
    .expect("a replay waited for a message it had already received")
    .unwrap();
    assert_eq!(replayed, first);
    assert!(
        Timestamp::now().duration_since(began).unwrap() < RECHECK,
        "a replay must not wait at all",
    );
}

/// A rival execution that records the receive mid-wait wins, and this one takes no message.
///
/// The check that opens the call cannot cover this: the rival's step lands *during* the wait. So
/// the taking checks again inside the transaction that records, which is what keeps the message on
/// the queue rather than consuming it for a step nobody will record.
#[tokio::test]
async fn a_recv_defers_to_a_rival_that_recorded_first() {
    let db = test_database().await;
    let sys = std::sync::Arc::new(PostgresSystemDatabase::from_pool(
        db.pool().await,
        &Settings::default(),
    ));
    sys.init_workflow(
        &workflow("wf-receiver"),
        None,
        WorkflowIdReusePolicy::ReturnExisting,
    )
    .await
    .unwrap();

    let receiving = {
        let sys = std::sync::Arc::clone(&sys);
        tokio::spawn(async move {
            sys.recv(
                support::step_caller("wf-receiver", 0, &owner_token(&*sys, "wf-receiver").await),
                1,
                Some("orders"),
                RECHECK * 600,
            )
            .await
        })
    };

    // While it waits: another execution of wf-receiver records the step, and only then does a
    // message appear. So the wait ends on a message this call must not take.
    tokio::time::sleep(BRIEFLY).await;
    sys.record_step(
        "wf-receiver",
        0,
        "DBOS.recv",
        Outcome::Output(Some("\"rival\"")),
        Some(PORTABLE_JSON),
        None,
        &owner_token(&*sys, "wf-receiver").await,
    )
    .await
    .unwrap();
    send_to_receiver(&sys, Some("orders"), "\"mine\"").await;

    let taken = tokio::time::timeout(RECHECK * 20, receiving)
        .await
        .expect("the receive never finished")
        .unwrap()
        .expect("losing to a rival is not a failure");
    assert_eq!(
        taken.map(|m| m.value),
        Some("\"rival\"".to_owned()),
        "the recorded step is the workflow's answer, whoever wrote it",
    );

    let notifications = sys.get_all_notifications("wf-receiver").await.unwrap();
    assert!(
        notifications.iter().all(|n| !n.consumed),
        "the message must still be on the queue: nothing recorded having taken it",
    );
}

/// **Two receives on one (workflow, topic) in one process both wait**, and one message goes to
/// one of them: the other times out with nothing. These are two receives of one execution, at
/// different steps, as a receive joined with another would be; both are woken by the one send.
///
/// The loser keeps waiting after the winner takes the message, so it ends at its deadline; the
/// timeouts are short for that reason.
#[tokio::test]
async fn two_receivers_in_one_process_share_one_message() {
    let db = test_database().await;
    let sys = std::sync::Arc::new(PostgresSystemDatabase::from_pool(
        db.pool().await,
        &Settings::default(),
    ));
    sys.init_workflow(
        &workflow("wf-receiver"),
        None,
        WorkflowIdReusePolicy::ReturnExisting,
    )
    .await
    .unwrap();

    let first = {
        let sys = std::sync::Arc::clone(&sys);
        tokio::spawn(async move {
            sys.recv(
                support::step_caller("wf-receiver", 0, &owner_token(&*sys, "wf-receiver").await),
                1,
                Some("orders"),
                RECHECK * 5,
            )
            .await
        })
    };
    let second = {
        let sys = std::sync::Arc::clone(&sys);
        tokio::spawn(async move {
            sys.recv(
                support::step_caller("wf-receiver", 2, &owner_token(&*sys, "wf-receiver").await),
                3,
                Some("orders"),
                RECHECK * 5,
            )
            .await
        })
    };
    tokio::time::sleep(BRIEFLY).await;
    send_to_receiver(&sys, Some("orders"), "\"only\"").await;

    let answers = [
        first.await.unwrap().unwrap(),
        second.await.unwrap().unwrap(),
    ];
    assert_eq!(
        answers.iter().filter(|answer| answer.is_some()).count(),
        1,
        "one message, one receiver: {answers:?}"
    );
    let notifications = sys.get_all_notifications("wf-receiver").await.unwrap();
    assert_eq!(
        notifications.iter().filter(|n| n.consumed).count(),
        1,
        "{notifications:?}"
    );
}

/// Two receivers racing at the database consume one message between them, not two.
///
/// **The cross-process case** — two handles have two registries, as two executors recovering one
/// workflow would. What arbitrates here is the database: the consuming `UPDATE` re-evaluates
/// `consumed = FALSE` against the winner's committed row, and the losing transaction rolls back
/// whatever it took when its step write conflicts. Two messages are queued so that a loser going
/// back for a *different* one would be visible as a second consumed row.
///
/// **The loser has two legal outcomes, and which one it gets is a matter of timing.** Its
/// transaction opens with a `check_step` of its own: if the winner has committed by then, it
/// adopts that answer and returns the same message. If it has not, the loser reads no step, goes
/// on to the consuming `UPDATE`, and its own step write conflicts — `StepNondeterminism`, with
/// the consumption rolled back alongside it. `recv` reports that conflict rather than adopting,
/// deliberately and for the reasons written where it is raised, so both outcomes are accepted
/// here. Requiring the first would hold on an idle machine and fail on a loaded one, which is
/// where CI runs. Nothing is lost by accepting both, because the adopting path has a test of its
/// own that pins it without a race —
/// `a_recv_defers_to_a_rival_that_recorded_first`, which records the rival's step during the wait
/// rather than hoping the scheduler lands it there.
///
/// What holds either way is the count, and that is what the test is named for: one message
/// consumed between the two, and one answer, whether it was delivered once or twice.
///
/// **What this does not pin:** the `consumed = FALSE` predicate itself. Removing it and re-running
/// this test still passes, because the transaction covers the same case. The
/// predicate stays for the reasons given where it is written, but no test here can tell it apart,
/// and claiming otherwise would be worse than saying so.
#[tokio::test]
async fn two_receivers_cannot_take_the_same_message() {
    let db = test_database().await;
    // Two handles over one pool: separate registries, as two processes would have,
    // and both reach the database — which is the situation this test is about.
    let first = std::sync::Arc::new(PostgresSystemDatabase::from_pool(
        db.pool().await,
        &Settings::default(),
    ));
    let second = std::sync::Arc::new(PostgresSystemDatabase::from_pool(
        db.pool().await,
        &Settings::default(),
    ));
    first
        .init_workflow(
            &workflow("wf-receiver"),
            None,
            WorkflowIdReusePolicy::ReturnExisting,
        )
        .await
        .unwrap();
    send_to_receiver(&first, Some("orders"), "\"one\"").await;
    send_to_receiver(&first, Some("orders"), "\"two\"").await;

    let racing: Vec<_> = [first.clone(), second.clone()]
        .into_iter()
        .map(|sys| {
            tokio::spawn(async move {
                sys.recv(
                    support::step_caller(
                        "wf-receiver",
                        0,
                        &owner_token(&*sys, "wf-receiver").await,
                    ),
                    1,
                    Some("orders"),
                    RECHECK * 600,
                )
                .await
            })
        })
        .collect();

    let mut answers = Vec::new();
    for handle in racing {
        answers.push(
            tokio::time::timeout(RECHECK * 20, handle)
                .await
                .expect("a racing receiver never finished")
                .unwrap(),
        );
    }

    let (delivered, refused): (Vec<_>, Vec<_>) = answers.iter().partition(|answer| answer.is_ok());
    // The winner always records its step, so only its rival can be turned away — and only on that
    // write, the conflict whose rollback un-takes whatever it had consumed.
    assert!(
        refused.len() <= 1
            && refused
                .iter()
                .all(|answer| matches!(answer, Err(Error::StepNondeterminism { step_id: 0, .. }))),
        "at most one execution may lose the race, and only on its step write: {answers:?}",
    );
    let mut received = delivered.iter().map(|answer| answer.as_ref().unwrap());
    let first_answer = received.next().expect("nobody received the message");
    assert!(
        first_answer.is_some(),
        "a message was waiting, so the execution that recorded the step must hold it",
    );
    assert!(
        received.all(|answer| answer == first_answer),
        "an execution that adopted the recorded step must report what that step holds: {answers:?}",
    );
    let notifications = first.get_all_notifications("wf-receiver").await.unwrap();
    assert_eq!(
        notifications.iter().filter(|n| n.consumed).count(),
        1,
        "one message was received, so exactly one may be consumed: {notifications:?}",
    );
}

/// Whether to skip a test that stages a receive's take blocked on another transaction's lock.
///
/// The staging finds the blocked take through PostgreSQL's `pg_stat_activity.wait_event_type`,
/// which CockroachDB doesn't report.
fn skip_without_lock_waits(db: &support::TestDatabase) -> bool {
    let skipping = matches!(db.backend(), Backend::Cockroach);
    if skipping {
        eprintln!("skipped on CockroachDB: it doesn't report lock waits in pg_stat_activity");
    }
    skipping
}

/// Starts a receive of `wf-receiver`'s `orders` topic at step 0, and stages a rival take that wins
/// the message the receive sees: returns the receive and the rival's still-open transaction.
///
/// The rival is another receive of the workflow, at step 2, part-way through its take. Its
/// transaction locks the workflow's row as every take's owner check does, and then consumes the
/// message, so the receive's probe sees the message (the consume is not yet committed) while its
/// own take waits on that lock. This returns once it is waiting. Whatever the rival commits, the
/// receive's take reads only after.
///
/// The rival takes the lock only once the receive has recorded its deadline, because recording
/// the deadline takes the same lock, and a receive blocked there would not have seen the message.
/// The message is sent after the lock is taken, so the receive cannot take it first; sending from
/// outside a workflow does not wait on that lock.
async fn stage_a_take_behind_a_rival(
    sys: &std::sync::Arc<PostgresSystemDatabase>,
    pool: &sqlx::PgPool,
    owner: String,
    timeout: std::time::Duration,
) -> (
    tokio::task::JoinHandle<Result<Option<EncodedValue>, Error>>,
    sqlx::Transaction<'static, sqlx::Postgres>,
) {
    let receiving = {
        let sys = std::sync::Arc::clone(sys);
        tokio::spawn(async move {
            sys.recv(
                support::step_caller("wf-receiver", 0, &owner),
                1,
                Some("orders"),
                timeout,
            )
            .await
        })
    };
    let mut deadline_recorded = false;
    for _ in 0..200 {
        if sys
            .check_step("wf-receiver", 1, "DBOS.sleep")
            .await
            .unwrap()
            .is_some()
        {
            deadline_recorded = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    assert!(deadline_recorded, "the receive never recorded its deadline");

    let mut rival = pool.begin().await.unwrap();
    sqlx::query(
        "SELECT owner_xid FROM dbos.workflow_status WHERE workflow_uuid = 'wf-receiver' \
         FOR NO KEY UPDATE",
    )
    .execute(&mut *rival)
    .await
    .unwrap();
    send_to_receiver(sys, Some("orders"), "\"one\"").await;
    sqlx::query(
        "UPDATE dbos.notifications SET consumed = TRUE, consumed_by_function_id = 2 \
         WHERE destination_uuid = 'wf-receiver' AND topic = 'orders' AND consumed = FALSE",
    )
    .execute(&mut *rival)
    .await
    .unwrap();

    until_a_take_waits_on_the_owner_lock(pool).await;
    (receiving, rival)
}

/// Returns once a statement in this test's database is waiting on a lock while taking the owner
/// check's lock on a workflow's row: the receive's take, blocked on the rival.
///
/// Filtered to the current database because tests share a server.
async fn until_a_take_waits_on_the_owner_lock(pool: &sqlx::PgPool) {
    for _ in 0..200 {
        let waiting: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM pg_stat_activity \
             WHERE datname = current_database() AND wait_event_type = 'Lock' \
               AND query LIKE 'SELECT owner_xid%FOR NO KEY UPDATE%'",
        )
        .fetch_one(pool)
        .await
        .unwrap();
        if waiting > 0 {
            return;
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    panic!("the receive's take never waited on the rival's owner lock");
}

/// **A sleep whose owner check waits on the workflow's row lock wakes at the time it recorded.**
///
/// The wake time is the database's clock once the lock is held plus the duration, and the wait is
/// measured from that same reading. A reading taken before the lock wait would be behind the
/// database's clock by the wait, and the sleep would then wake that much after its recorded time.
#[tokio::test]
async fn a_sleep_that_waits_on_the_row_lock_wakes_at_its_recorded_time() {
    let db = test_database().await;
    if skip_without_lock_waits(&db) {
        return;
    }
    let pool = db.pool().await;
    let sys = std::sync::Arc::new(PostgresSystemDatabase::from_pool(
        pool.clone(),
        &Settings::default(),
    ));
    let id = "wf-locked-sleeper";
    sys.init_workflow(&workflow(id), None, WorkflowIdReusePolicy::ReturnExisting)
        .await
        .unwrap();
    let owner = owner_token(&*sys, id).await;

    let mut rival = pool.begin().await.unwrap();
    sqlx::query(
        "SELECT owner_xid FROM dbos.workflow_status WHERE workflow_uuid = 'wf-locked-sleeper' \
         FOR NO KEY UPDATE",
    )
    .execute(&mut *rival)
    .await
    .unwrap();
    let sleeping = tokio::spawn({
        let sys = std::sync::Arc::clone(&sys);
        async move {
            let wake = sys
                .record_sleep(
                    support::step_caller(id, 0, &owner),
                    std::time::Duration::from_secs(1),
                )
                .await
                .unwrap();
            tokio::time::sleep_until(wake.arrives().into()).await;
            wake.at
        }
    });
    until_a_take_waits_on_the_owner_lock(&pool).await;
    tokio::time::sleep(std::time::Duration::from_secs(2)).await;
    rival.commit().await.unwrap();

    let wake_at = sleeping.await.unwrap();
    let woke = sys.database_time().await.unwrap().now();
    let late = woke.as_epoch_ms() - wake_at.as_epoch_ms();
    assert!(
        (-100..500).contains(&late),
        "woke {late}ms after the recorded wake time, on the database's clock"
    );
}

/// **A receive whose message another receive took keeps waiting**, and the next message sent
/// before its deadline is its own.
///
/// The race is staged rather than hoped for: a rival at another step of the workflow holds the
/// owner lock and the message, the receive's probe sees the message, and its take waits on the
/// lock. When the rival commits, the take's consume finds nothing. With ten minutes left that is
/// no answer, so nothing may be recorded and the receive must still be waiting when the second
/// message comes.
#[tokio::test]
async fn a_recv_whose_message_another_receive_took_waits_for_the_next() {
    let db = test_database().await;
    if skip_without_lock_waits(&db) {
        return;
    }
    let pool = db.pool().await;
    let sys = std::sync::Arc::new(PostgresSystemDatabase::from_pool(
        db.pool().await,
        &Settings::default(),
    ));
    sys.init_workflow(
        &workflow("wf-receiver"),
        None,
        WorkflowIdReusePolicy::ReturnExisting,
    )
    .await
    .unwrap();
    let owner = owner_token(&*sys, "wf-receiver").await;
    let (receiving, rival) = stage_a_take_behind_a_rival(&sys, &pool, owner, RECHECK * 600).await;
    rival.commit().await.unwrap();

    tokio::time::sleep(BRIEFLY).await;
    if receiving.is_finished() {
        panic!(
            "a take that lost its message with time left ended the receive: {:?}",
            receiving.await,
        );
    }
    assert!(
        sys.check_step("wf-receiver", 0, "DBOS.recv")
            .await
            .unwrap()
            .is_none(),
        "an empty take before the deadline must record nothing",
    );

    send_to_receiver(&sys, Some("orders"), "\"two\"").await;
    let taken = tokio::time::timeout(RECHECK * 10, receiving)
        .await
        .expect("the receive never took the message sent within its deadline")
        .unwrap()
        .unwrap();
    assert_eq!(taken.map(|m| m.value), Some("\"two\"".to_owned()));
    let step = sys
        .check_step("wf-receiver", 0, "DBOS.recv")
        .await
        .unwrap()
        .expect("receiving is a step");
    assert_eq!(step.output.as_deref(), Some("\"two\""));
}

/// **A receive whose message is taken from it past its deadline records that nothing came**, and a
/// replay returns that without waiting.
///
/// The rival holds the owner lock until the deadline has gone by, so the receive's take finds the
/// message gone with no time left. That, and only that, is when an empty take is the answer.
///
/// This guards the deadline exit: a receive that lost its message must still end once its time is
/// up, rather than going back to wait.
#[tokio::test]
async fn a_recv_whose_message_was_taken_past_its_deadline_records_nothing_received() {
    let db = test_database().await;
    if skip_without_lock_waits(&db) {
        return;
    }
    let pool = db.pool().await;
    let sys = std::sync::Arc::new(PostgresSystemDatabase::from_pool(
        db.pool().await,
        &Settings::default(),
    ));
    sys.init_workflow(
        &workflow("wf-receiver"),
        None,
        WorkflowIdReusePolicy::ReturnExisting,
    )
    .await
    .unwrap();
    let owner = owner_token(&*sys, "wf-receiver").await;
    // Long enough for the staging to finish before the deadline, so the take is under way when it
    // passes.
    let timeout = RECHECK * 5;
    let (receiving, rival) = stage_a_take_behind_a_rival(&sys, &pool, owner.clone(), timeout).await;
    // The receive began before its take waited, so its deadline is behind this.
    tokio::time::sleep(timeout + BRIEFLY).await;
    rival.commit().await.unwrap();

    let taken = tokio::time::timeout(RECHECK * 10, receiving)
        .await
        .expect("the receive never finished after its deadline")
        .unwrap()
        .unwrap();
    assert_eq!(taken, None);
    let step = sys
        .check_step("wf-receiver", 0, "DBOS.recv")
        .await
        .unwrap()
        .expect("a timeout is a result, and results are recorded");
    assert_eq!(step.output, None, "nothing received is a NULL output");

    let began = Timestamp::now();
    let replayed = tokio::time::timeout(
        RECHECK * 10,
        sys.recv(
            support::step_caller("wf-receiver", 0, &owner),
            1,
            Some("orders"),
            RECHECK * 600,
        ),
    )
    .await
    .expect("a replay waited for a message instead of returning the recorded timeout")
    .unwrap();
    assert_eq!(replayed, None);
    assert!(
        Timestamp::now().duration_since(began).unwrap() < RECHECK,
        "a replay must not wait at all",
    );
}

/// **A waiting receive whose workflow has changed hands takes nothing**: its take is refused, and
/// the message stays for the new owner.
///
/// The receive is waiting when the workflow is handed over, and the message arrives after, so it
/// is the take's own owner check, not the one before the wait, that refuses it.
#[tokio::test]
async fn a_waiting_recv_whose_workflow_changed_hands_leaves_the_message() {
    let (sys, db) = sysdb().await;
    let pool = db.pool().await;
    let sys = std::sync::Arc::new(sys);
    sys.init_workflow(
        &workflow("wf-receiver"),
        None,
        WorkflowIdReusePolicy::ReturnExisting,
    )
    .await
    .unwrap();
    let owner = owner_token(&*sys, "wf-receiver").await;
    let receiving = {
        let sys = std::sync::Arc::clone(&sys);
        tokio::spawn(async move {
            sys.recv(
                support::step_caller("wf-receiver", 0, &owner),
                1,
                Some("orders"),
                RECHECK * 600,
            )
            .await
        })
    };
    let mut deadline_recorded = false;
    for _ in 0..200 {
        if sys
            .check_step("wf-receiver", 1, "DBOS.sleep")
            .await
            .unwrap()
            .is_some()
        {
            deadline_recorded = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    assert!(deadline_recorded, "the receive never recorded its deadline");

    sqlx::query(
        "UPDATE dbos.workflow_status SET owner_xid = 'new-owner' \
         WHERE workflow_uuid = 'wf-receiver'",
    )
    .execute(&pool)
    .await
    .unwrap();
    send_to_receiver(&sys, Some("orders"), "\"one\"").await;

    let taken = tokio::time::timeout(RECHECK * 10, receiving)
        .await
        .expect("the receive never tried to take the message")
        .unwrap();
    assert!(refused(taken, "wf-receiver"));
    assert!(
        sys.check_step("wf-receiver", 0, "DBOS.recv")
            .await
            .unwrap()
            .is_none(),
        "a refused take records nothing",
    );
    let unconsumed: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM dbos.notifications \
         WHERE destination_uuid = 'wf-receiver' AND topic = 'orders' AND consumed = FALSE",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(unconsumed, 1, "the message stays for the new owner");
}

/// A receive inside a cancelled workflow stops rather than waiting out its timeout.
#[tokio::test]
async fn a_cancelled_receiver_stops_rather_than_waiting() {
    let (sys, _db) = sysdb().await;
    sys.init_workflow(
        &workflow("wf-receiver"),
        None,
        WorkflowIdReusePolicy::ReturnExisting,
    )
    .await
    .unwrap();
    let owner = owner_token(&sys, "wf-receiver").await;
    sys.cancel_workflows(&["wf-receiver"], false, None, None)
        .await
        .unwrap();

    let err = tokio::time::timeout(
        RECHECK * 10,
        sys.recv(
            support::step_caller("wf-receiver", 0, &owner),
            1,
            Some("orders"),
            RECHECK * 600,
        ),
    )
    .await
    .expect("a cancelled receiver waited out its timeout instead of stopping")
    .expect_err("a cancelled workflow finds out at its next step boundary");
    assert!(
        matches!(err, Error::WorkflowCancelled { ref workflow_id } if workflow_id == "wf-receiver"),
        "unexpected error: {err:?}",
    );
}

/// A recovered receive resumes the original deadline instead of restarting the timeout.
#[tokio::test]
async fn a_recovered_recv_resumes_the_original_deadline() {
    let (sys, _db) = sysdb().await;
    sys.init_workflow(
        &workflow("wf-receiver"),
        None,
        WorkflowIdReusePolicy::ReturnExisting,
    )
    .await
    .unwrap();
    sys.record_sleep(
        support::step_caller("wf-receiver", 1, &owner_token(&sys, "wf-receiver").await),
        std::time::Duration::ZERO,
    )
    .await
    .unwrap();

    let began = Timestamp::now();
    let taken = tokio::time::timeout(
        RECHECK * 10,
        sys.recv(
            support::step_caller("wf-receiver", 0, &owner_token(&sys, "wf-receiver").await),
            1,
            Some("orders"),
            RECHECK * 600,
        ),
    )
    .await
    .expect("the recovered deadline had already passed; the timeout was restarted instead")
    .unwrap();

    assert_eq!(taken, None);
    assert!(
        Timestamp::now().duration_since(began).unwrap() < RECHECK * 5,
        "the recovered deadline had already passed; the timeout was restarted instead",
    );
}

/// A read with a zero timeout waits for nothing, so it records no deadline: the read's own step is
/// the only row, stamped, and the deadline's id is left empty.
#[tokio::test]
async fn a_zero_timeout_read_records_no_deadline() {
    let (sys, _db) = sysdb().await;
    publisher_and_reader(&sys, "wf-publisher", "wf-reader").await;
    let owner = owner_token(&sys, "wf-reader").await;

    let taken = sys
        .recv(
            support::step_caller("wf-reader", 0, &owner),
            1,
            None,
            std::time::Duration::ZERO,
        )
        .await
        .unwrap();
    assert_eq!(taken, None);
    let found = sys
        .get_event(
            "wf-publisher",
            "progress",
            std::time::Duration::ZERO,
            Some(GetEventCaller {
                workflow_id: "wf-reader",
                step_id: 2,
                timeout_step_id: 3,
                codec: &support::TestCodec,
                owner_xid: &owner,
            }),
        )
        .await
        .unwrap();
    assert_eq!(found, None);

    let steps = sys
        .list_workflow_steps("wf-reader", true, None, None, None)
        .await
        .unwrap();
    assert_eq!(
        steps
            .iter()
            .map(|s| (s.step_id, s.step_name.as_str(), s.output.as_deref()))
            .collect::<Vec<_>>(),
        [(0, "DBOS.recv", None), (2, "DBOS.getEvent", None)],
        "each read is recorded with what it found, and neither records a deadline",
    );
    for step in &steps {
        let (started, completed) = (step.started_at.unwrap(), step.completed_at.unwrap());
        assert!(
            completed >= started,
            "{} is stamped: started {started:?}, completed {completed:?}",
            step.step_name,
        );
    }
}

/// A read with a zero timeout never reads its deadline's id, so a deadline an earlier build
/// recorded there cannot make it wait.
///
/// Set up the way a crash under that build leaves it: a ten-minute deadline recorded, and the read
/// itself not. Reading the deadline would wait the ten minutes out.
#[tokio::test]
async fn a_zero_timeout_read_ignores_a_deadline_an_earlier_build_recorded() {
    let (sys, _db) = sysdb().await;
    publisher_and_reader(&sys, "wf-publisher", "wf-reader").await;
    let owner = owner_token(&sys, "wf-reader").await;
    let long = std::time::Duration::from_secs(600);
    for timeout_step_id in [1, 3] {
        sys.record_sleep(
            support::step_caller("wf-reader", timeout_step_id, &owner),
            long,
        )
        .await
        .unwrap();
    }

    let taken = tokio::time::timeout(
        RECHECK * 10,
        sys.recv(
            support::step_caller("wf-reader", 0, &owner),
            1,
            None,
            std::time::Duration::ZERO,
        ),
    )
    .await
    .expect("the receive waited for the recorded deadline")
    .unwrap();
    assert_eq!(taken, None);
    let found = tokio::time::timeout(
        RECHECK * 10,
        sys.get_event(
            "wf-publisher",
            "progress",
            std::time::Duration::ZERO,
            Some(GetEventCaller {
                workflow_id: "wf-reader",
                step_id: 2,
                timeout_step_id: 3,
                codec: &support::TestCodec,
                owner_xid: &owner,
            }),
        ),
    )
    .await
    .expect("the read waited for the recorded deadline")
    .unwrap();
    assert_eq!(found, None);

    let steps = sys
        .list_workflow_steps("wf-reader", true, None, None, None)
        .await
        .unwrap();
    assert_eq!(
        steps
            .iter()
            .map(|s| (s.step_id, s.step_name.as_str()))
            .collect::<Vec<_>>(),
        [
            (0, "DBOS.recv"),
            (1, "DBOS.sleep"),
            (2, "DBOS.getEvent"),
            (3, "DBOS.sleep"),
        ],
        "the reads are recorded beside the deadlines, which are left as they were",
    );
}

/// A receiver waiting at a cap of one does not hold its permit across the wait.
#[tokio::test]
async fn a_capped_recv_does_not_hold_its_permit_across_the_wait() {
    let db = test_database().await;
    let sys = std::sync::Arc::new(PostgresSystemDatabase::from_pool(
        db.pool().await,
        &Settings {
            polling_concurrency: PollingConcurrency::AtMost(std::num::NonZeroU32::MIN),
            ..Settings::default()
        },
    ));
    for id in ["wf-receiver", "wf-other"] {
        sys.init_workflow(&workflow(id), None, WorkflowIdReusePolicy::ReturnExisting)
            .await
            .unwrap();
    }
    sys.send_message(
        &Message {
            destination_id: "wf-other",
            topic: None,
            message: "\"here\"",
            idempotency_key: None,
        },
        Some(PORTABLE_JSON),
        None,
        false,
        None,
    )
    .await
    .unwrap();

    // First, and given a head start, so it is the one holding the permit if the permit is held.
    let forever = {
        let sys = std::sync::Arc::clone(&sys);
        tokio::spawn(async move {
            sys.recv(
                support::step_caller("wf-receiver", 0, &owner_token(&*sys, "wf-receiver").await),
                1,
                Some("never-sent"),
                RECHECK * 600,
            )
            .await
        })
    };
    tokio::time::sleep(BRIEFLY).await;

    let taken = tokio::time::timeout(
        RECHECK * 10,
        sys.recv(
            support::step_caller("wf-other", 0, &owner_token(&*sys, "wf-other").await),
            1,
            None,
            RECHECK * 600,
        ),
    )
    .await
    .expect("starved: a polling permit is being held across a wait")
    .unwrap();
    assert_eq!(taken.map(|m| m.value), Some("\"here\"".to_owned()));

    assert!(!forever.is_finished());
    forever.abort();
}

/// Whether to skip a test that needs a listener, which CockroachDB cannot have.
///
/// Not a gap in coverage: the *absence* of a listener is covered everywhere else, since every other
/// test in this file runs on both backends with none running, and that is the configuration
/// CockroachDB is always in.
fn skip_without_listen_notify(db: &support::TestDatabase) -> bool {
    let skipping = matches!(db.backend(), Backend::Cockroach);
    if skipping {
        eprintln!(
            "skipped on CockroachDB: it has no LISTEN/NOTIFY, so there is no listener to test"
        );
    }
    skipping
}

/// A handle with a listener running, once the listener has proved it delivers.
///
/// The wait matters: starting a listener spawns a task that connects and self-tests, so a caller
/// that raced it would see the short interval and could not tell push from polling.
async fn listening(pool: sqlx::PgPool) -> PostgresSystemDatabase {
    let sys = PostgresSystemDatabase::from_pool(pool, &Settings::default());
    assert!(
        sys.start_notifications().await,
        "PostgreSQL supports LISTEN/NOTIFY, so one should have started",
    );
    for _ in 0..100 {
        if sys.is_delivering() {
            return sys;
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    panic!("the listener never proved it delivers");
}

/// A listener delivers a message far sooner than the interval it licenses.
///
/// **This is the whole point of the listener and the only way to see it.** Once one is delivering,
/// a `recv` re-queries every *minute* rather than every second — so a message arriving in
/// milliseconds can only have come from a notification. Run it with the listener off and the same
/// call takes up to a second; run it with the interval switch broken and it takes up to a minute.
///
/// It is `recv` rather than `get_event` because migration 1's notifications trigger is the only
/// one the corpus leaves in place — 43 and 44 drop the events and streams triggers — and the
/// writer-side push that replaces them has tests of its own below.
#[tokio::test]
async fn a_listener_delivers_a_message_sooner_than_the_interval_allows() {
    let db = test_database().await;
    if skip_without_listen_notify(&db) {
        return;
    }
    let sys = std::sync::Arc::new(listening(db.pool().await).await);
    sys.init_workflow(
        &workflow("wf-receiver"),
        None,
        WorkflowIdReusePolicy::ReturnExisting,
    )
    .await
    .unwrap();

    let receiving = {
        let sys = std::sync::Arc::clone(&sys);
        tokio::spawn(async move {
            sys.recv(
                support::step_caller("wf-receiver", 0, &owner_token(&*sys, "wf-receiver").await),
                1,
                Some("orders"),
                RECHECK * 600,
            )
            .await
        })
    };
    // Long enough that the receiver's first look has already found nothing and it is parked on an
    // interval that will not come round for a minute.
    tokio::time::sleep(BRIEFLY).await;

    let sent = Timestamp::now();
    send_to_receiver(&sys, Some("orders"), "\"pushed\"").await;
    let taken = tokio::time::timeout(RECHECK * 20, receiving)
        .await
        .expect("the message never arrived")
        .unwrap()
        .unwrap();

    assert_eq!(taken.map(|m| m.value), Some("\"pushed\"".to_owned()));
    let waited = Timestamp::now().duration_since(sent).unwrap();
    assert!(
        waited < RECHECK,
        "took {waited:?} after the send, which is the re-query rather than the notification",
    );
}

/// A message that arrives with no notification is still found, on the next connect.
///
/// **`NOTIFY` is not queued for absent listeners**, so anything written while this process had no
/// connection is simply gone — and with the interval at a minute, the waiter would sit there long
/// past its own timeout. Waking every waiter on connect is what covers that, rather than relying
/// on the fallback poll to catch it.
///
/// **The gap is manufactured rather than raced for.** Killing the listener's connection and then
/// sending a message would prove nothing: `PgListener` reconnects in milliseconds, so the
/// notification arrives normally and the test passes even with the wake removed. Here the row is
/// inserted with triggers off, so no notification is ever sent for it, and only then is the
/// connection killed. Nothing but the wake on reconnect can end the wait inside a minute.
#[tokio::test]
async fn a_message_that_notified_nobody_is_found_on_reconnect() {
    const TAG: &str = "listener-outage";
    let db = test_database().await;
    if skip_without_listen_notify(&db) {
        return;
    }
    // Tagged so the listener's own connection can be found and killed; everything this handle
    // opens carries it.
    let pool = db
        .pool_options()
        .connect_with(db.options().application_name(TAG))
        .await
        .expect("failed to connect");
    let sys = std::sync::Arc::new(listening(pool).await);
    sys.init_workflow(
        &workflow("wf-receiver"),
        None,
        WorkflowIdReusePolicy::ReturnExisting,
    )
    .await
    .unwrap();

    let receiving = {
        let sys = std::sync::Arc::clone(&sys);
        tokio::spawn(async move {
            sys.recv(
                support::step_caller("wf-receiver", 0, &owner_token(&*sys, "wf-receiver").await),
                1,
                Some("orders"),
                RECHECK * 600,
            )
            .await
        })
    };
    // Parked, and — because a listener is delivering — parked for a minute rather than a second.
    tokio::time::sleep(BRIEFLY).await;

    // `session_replication_role = replica` suppresses user triggers for this session, so migration
    // 1's NOTIFY never fires for this row. The message is committed and waiting; nobody was told.
    let mut conn = db.admin_connection().await;
    sqlx::query(sqlx::AssertSqlSafe(
        "SET session_replication_role = replica",
    ))
    .execute(&mut conn)
    .await
    .unwrap();
    sqlx::query(sqlx::AssertSqlSafe(
        "INSERT INTO dbos.notifications (destination_uuid, topic, message, serialization) \
         VALUES ('wf-receiver', 'orders', '\"unannounced\"', 'portable_json')",
    ))
    .execute(&mut conn)
    .await
    .unwrap();

    // Now force the listener round its reconnect path. Its wake is the only thing that can tell
    // the waiter to look again before its own interval, which is fifty-nine seconds away.
    db.kill_connections(TAG).await;

    let taken = tokio::time::timeout(RECHECK * 30, receiving)
        .await
        .expect("the message was never found: nothing woke the waiter after the gap")
        .unwrap()
        .unwrap();
    assert_eq!(taken.map(|m| m.value), Some("\"unannounced\"".to_owned()));
}

/// Closing the handle stops the listener, without anything having to remember to.
///
/// **The pool is the whole shutdown mechanism.** `PgListener` is built with
/// `connect_with(&pool)`, so it watches the pool's close event: the wait it is parked in is
/// cancelled with `PoolClosed`, which the listener reads as "stop" rather than as an error to
/// reconnect through. So there is no separate stop-the-listener call to forget to make.
///
/// **The two assertions below are different claims and both are needed.** `close` returning is the
/// pool having every connection back, the listener's included, and the task having ended. That
/// second half is what `is_delivering` going false cannot show on its own: the transient error path
/// clears it too, so a listener that failed to recognise the shutdown — reconnecting against a
/// closed pool for the life of the process — would satisfy it.
#[tokio::test]
async fn closing_the_handle_stops_the_listener() {
    let db = test_database().await;
    if skip_without_listen_notify(&db) {
        return;
    }
    let sys = listening(db.pool().await).await;
    assert!(sys.is_delivering());

    // Returns only once every connection is back, the listener's included — so this call is also
    // the assertion that the listener does not hold one open forever.
    tokio::time::timeout(RECHECK * 10, sys.close())
        .await
        .expect("closing hung: the listener never released its connection");

    for _ in 0..100 {
        if !sys.is_delivering() {
            return;
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    panic!("the listener outlived the handle that owns it");
}

/// CockroachDB gets no listener, and says so rather than failing.
///
/// It has no `LISTEN`/`NOTIFY` at all, so a listener there would be a task erroring and retrying
/// forever. Waits re-query on their own interval instead, which is what delivers on that backend —
/// and is why every test in this file passes on it.
#[tokio::test]
async fn cockroach_gets_no_listener_and_reports_it() {
    let db = test_database().await;
    let sys = PostgresSystemDatabase::from_pool(db.pool().await, &Settings::default());
    let started = sys.start_notifications().await;

    match db.backend() {
        Backend::Cockroach => {
            assert!(!started, "CockroachDB has no LISTEN/NOTIFY to start one on");
            assert!(!sys.is_delivering());
        }
        Backend::Postgres => assert!(started),
    }
}

/// An event set in another process reaches a reader far sooner than its interval allows.
///
/// **The events counterpart of the message test above.** That one rides migration 1's surviving
/// trigger; here migration 44 has dropped the trigger, and the writer's own push is the only thing
/// that can put a notification on the wire. The reader is delivering, so its next look
/// is a minute away — arriving in milliseconds can only be the push.
///
/// Two handles over one database, each with its own pool and its own registry, which is what two
/// processes look like from in here: the reader cannot be woken by the writer's local wake, because
/// they share no registry.
#[tokio::test]
async fn an_event_set_elsewhere_arrives_sooner_than_the_interval_allows() {
    let db = test_database().await;
    if skip_without_listen_notify(&db) {
        return;
    }
    let reader = std::sync::Arc::new(listening(db.pool().await).await);
    let writer = PostgresSystemDatabase::from_pool(db.pool().await, &Settings::default());
    assert!(writer.start_notifications().await);
    assert!(
        writer.is_pushing(),
        "a writer that pushes nothing wakes nobody"
    );
    writer
        .init_workflow(
            &workflow("wf-publisher"),
            None,
            WorkflowIdReusePolicy::ReturnExisting,
        )
        .await
        .unwrap();

    let reading = {
        let reader = std::sync::Arc::clone(&reader);
        tokio::spawn(async move {
            reader
                .get_event("wf-publisher", "ready", RECHECK * 600, None)
                .await
        })
    };
    // Long enough that the reader's first look has already found nothing and it is parked on an
    // interval that will not come round for a minute.
    tokio::time::sleep(BRIEFLY).await;

    let published = Timestamp::now();
    writer
        .set_event(
            support::step_caller(
                "wf-publisher",
                0,
                &owner_token(&writer, "wf-publisher").await,
            ),
            "ready",
            "\"go\"",
            Some(PORTABLE_JSON),
        )
        .await
        .unwrap();
    let found = tokio::time::timeout(RECHECK * 20, reading)
        .await
        .expect("the event never arrived")
        .unwrap()
        .unwrap();

    assert_eq!(found.map(|v| v.value), Some("\"go\"".to_owned()));
    let waited = Timestamp::now().duration_since(published).unwrap();
    assert!(
        waited < RECHECK,
        "took {waited:?} after the write, which is a re-query rather than the push",
    );
}

/// A stream write puts a notification on the channel migration 43's dropped trigger published to.
///
/// **Read off the wire rather than through a waiter**, because there is no waiter to use: nothing
/// in this crate waits on a stream — the loop that would is the engine's. So the test listens on
/// the channel itself and asserts the payload, which is the contract a reader in another process
/// depends on: `id::key`, unescaped, exactly as the trigger wrote it.
#[tokio::test]
async fn a_stream_write_is_pushed_where_the_trigger_used_to_publish() {
    let db = test_database().await;
    if skip_without_listen_notify(&db) {
        return;
    }
    let mut wire = sqlx::postgres::PgListener::connect_with(&db.pool().await)
        .await
        .expect("failed to listen");
    wire.listen("dbos_streams_channel").await.unwrap();

    let sys = PostgresSystemDatabase::from_pool(db.pool().await, &Settings::default());
    assert!(sys.start_notifications().await);
    sys.init_workflow(
        &workflow("wf-producer"),
        None,
        WorkflowIdReusePolicy::ReturnExisting,
    )
    .await
    .unwrap();
    sys.write_stream(
        support::step_caller("wf-producer", 0, &owner_token(&sys, "wf-producer").await),
        "progress",
        "\"a\"",
        Some(PORTABLE_JSON),
        WrittenBy::Workflow,
    )
    .await
    .unwrap();

    let notification = tokio::time::timeout(RECHECK * 5, wire.recv())
        .await
        .expect("nothing was pushed for the write")
        .unwrap();
    assert_eq!(notification.payload(), "wf-producer::progress");
}

/// Closing a handle pushes what its coalescing window was still holding.
///
/// **Without the final flush this value would reach nobody**, and the test says so rather than
/// racing to say it: the window is five seconds here, so the ordinary flush cannot deliver inside
/// the three the assertion allows, and a stopped loop never delivers at all. The write is the last
/// thing the handle does, which is exactly the case a shutdown drops — a workflow that publishes
/// its result and exits.
#[tokio::test]
async fn a_close_pushes_what_the_window_was_still_holding() {
    let db = test_database().await;
    if skip_without_listen_notify(&db) {
        return;
    }
    let mut wire = sqlx::postgres::PgListener::connect_with(&db.pool().await)
        .await
        .expect("failed to listen");
    wire.listen("dbos_workflow_events_channel").await.unwrap();

    let sys = PostgresSystemDatabase::from_pool(
        db.pool().await,
        &Settings {
            notification_coalesce: Some(RECHECK * 5),
            ..Settings::default()
        },
    );
    assert!(sys.start_notifications().await);
    sys.init_workflow(
        &workflow("wf-publisher"),
        None,
        WorkflowIdReusePolicy::ReturnExisting,
    )
    .await
    .unwrap();
    sys.set_event(
        support::step_caller("wf-publisher", 0, &owner_token(&sys, "wf-publisher").await),
        "ready",
        "\"go\"",
        Some(PORTABLE_JSON),
    )
    .await
    .unwrap();

    sys.close().await;

    let notification = tokio::time::timeout(RECHECK * 3, wire.recv())
        .await
        .expect("the close dropped what the window was holding")
        .unwrap();
    assert_eq!(notification.payload(), "wf-publisher::ready");
}

/// A write wakes a waiter in its own process with nothing pushing at all.
///
/// **This is the one wakeup that works on every backend**, and the reason it is worth having: no
/// listener, no push, no round trip — the writer wakes the registry directly on its way out. On
/// CockroachDB it is the *only* thing that can shorten a wait, since there is no `LISTEN`/`NOTIFY`
/// to fall back on; that is why this test does not skip.
///
/// Hearing its own writes back off the wire instead would, on a backend with no wire, mean waiting
/// out the interval.
#[tokio::test]
async fn a_write_wakes_a_waiter_in_its_own_process_with_nothing_pushing() {
    let (sys, _db) = sysdb().await;
    let sys = std::sync::Arc::new(sys);
    assert!(
        !sys.is_pushing(),
        "no listener was started, so nothing pushes"
    );
    sys.init_workflow(
        &workflow("wf-publisher"),
        None,
        WorkflowIdReusePolicy::ReturnExisting,
    )
    .await
    .unwrap();

    let reading = {
        let sys = std::sync::Arc::clone(&sys);
        tokio::spawn(async move {
            sys.get_event("wf-publisher", "ready", RECHECK * 600, None)
                .await
        })
    };
    // Parked, and — with nothing delivering — parked for a second, so its own next look is most of
    // a second away from the write below.
    tokio::time::sleep(BRIEFLY).await;

    let published = Timestamp::now();
    sys.set_event(
        support::step_caller("wf-publisher", 0, &owner_token(&*sys, "wf-publisher").await),
        "ready",
        "\"go\"",
        Some(PORTABLE_JSON),
    )
    .await
    .unwrap();
    let found = tokio::time::timeout(RECHECK * 20, reading)
        .await
        .expect("the event never arrived")
        .unwrap()
        .unwrap();

    assert_eq!(found.map(|v| v.value), Some("\"go\"".to_owned()));
    let waited = Timestamp::now().duration_since(published).unwrap();
    assert!(
        waited < RECHECK / 2,
        "took {waited:?} after the write, which is the re-query rather than the wake",
    );
}

/// A replayed sleep wakes at the original instant, not a fresh one.
///
/// This is the whole point of checkpointing it: a workflow that slept an hour and crashed fifty
/// minutes in has ten minutes left, not sixty.
#[tokio::test]
async fn a_replayed_sleep_keeps_its_original_wake_time() {
    let (sys, db) = sysdb().await;
    sys.init_workflow(
        &workflow("wf-sleeper"),
        None,
        WorkflowIdReusePolicy::ReturnExisting,
    )
    .await
    .unwrap();

    // The database's clock, which the wake time is set on, not this host's.
    let before = sys.database_time().await.unwrap().now();
    let wake = sys
        .record_sleep(
            support::step_caller("wf-sleeper", 0, &owner_token(&sys, "wf-sleeper").await),
            std::time::Duration::from_secs(3600),
        )
        .await
        .unwrap()
        .at;
    let offset = wake.as_epoch_ms() - before.as_epoch_ms();
    assert!(
        (3_600_000..3_610_000).contains(&offset),
        "expected ~1h from now, got {offset}ms",
    );

    // The replay asks for the same duration again and must get the same instant back.
    let replayed = sys
        .record_sleep(
            support::step_caller("wf-sleeper", 0, &owner_token(&sys, "wf-sleeper").await),
            std::time::Duration::from_secs(3600),
        )
        .await
        .unwrap()
        .at;
    assert_eq!(replayed, wake, "a replay must not restart the clock");

    // Stored as epoch milliseconds in portable JSON, so anything can read it.
    let mut conn = db.admin_connection().await;
    let (output, serialization): (Option<String>, Option<String>) =
        sqlx::query_as(sqlx::AssertSqlSafe(
            "SELECT output, serialization FROM dbos.operation_outputs \
             WHERE workflow_uuid = 'wf-sleeper' AND function_id = 0",
        ))
        .fetch_one(&mut conn)
        .await
        .unwrap();
    assert_eq!(
        output.as_deref(),
        Some(wake.as_epoch_ms().to_string().as_str())
    );
    assert_eq!(serialization.as_deref(), Some(PORTABLE_JSON));
}

/// A sleep's step is stamped complete at the wake time, so its recorded duration is the sleep.
///
/// That timestamp is in the future when the row is written. Deliberate: nothing in execution or
/// recovery reads it, and a timeline should show an hour's sleep as an hour.
#[tokio::test]
async fn a_sleep_records_its_duration_as_the_sleep() {
    let (sys, _db) = sysdb().await;
    sys.init_workflow(
        &workflow("wf-waiter"),
        None,
        WorkflowIdReusePolicy::ReturnExisting,
    )
    .await
    .unwrap();

    // The database's clock, which the wake time is set on, not this host's.
    let before = sys.database_time().await.unwrap().now();
    let wake = sys
        .record_sleep(
            support::step_caller("wf-waiter", 0, &owner_token(&sys, "wf-waiter").await),
            std::time::Duration::from_secs(60),
        )
        .await
        .unwrap()
        .at;
    let step = sys
        .check_step("wf-waiter", 0, "DBOS.sleep")
        .await
        .unwrap()
        .unwrap();

    assert_eq!(step.completed_at, Some(wake));
    assert!(
        step.completed_at.unwrap().as_epoch_ms() > before.as_epoch_ms(),
        "the completion is stamped ahead of now, which is the point",
    );
    let started = step.started_at.expect("a sleep records when it began");
    assert!(started.as_epoch_ms() >= before.as_epoch_ms());
    assert_eq!(
        wake.as_epoch_ms() - started.as_epoch_ms(),
        60_000,
        "the recorded span is exactly the sleep",
    );
}

/// An operation issued after the handle is closed reports a failure instead of waiting for one.
///
/// A closed pool looks like every other connection failure, and the retry layer is built to wait
/// connection failures out — deliberately, since a database that is briefly unreachable comes
/// back. A closed pool never does. Classifying it as merely unreachable makes anything issued
/// after shutdown hang forever, which is the one outcome the retry layer must never produce.
#[tokio::test]
async fn operations_after_close_fail_rather_than_hang() {
    let (sys, _db) = sysdb().await;
    sys.init_workflow(
        &workflow("wf-closed"),
        None,
        WorkflowIdReusePolicy::ReturnExisting,
    )
    .await
    .unwrap();
    sys.close().await;

    let answered = tokio::time::timeout(
        std::time::Duration::from_secs(5),
        sys.get_workflow("wf-closed"),
    )
    .await
    .expect("a closed pool must answer, not block");

    match answered {
        Err(Error::Backend(e)) => assert_eq!(
            e.kind,
            BackendErrorKind::Other,
            "a closed pool cannot reopen, so waiting for it is waiting forever"
        ),
        other => panic!("expected a backend failure, got {other:?}"),
    }
}

/// Connecting without migrating checks that someone else did.
///
/// Opting out of migration says the database is someone else's to prepare. Trusting that blindly
/// turns a deployment mistake into a missing column on whichever statement happens to touch it
/// first — long after launch reported success, and with nothing pointing at the cause.
#[tokio::test]
async fn connecting_without_migrating_refuses_a_schema_that_is_not_ready() {
    let db = test_database().await;

    // A schema nothing has ever migrated.
    let config = Config {
        url: db.url(),
        migrate: false,
        settings: Settings {
            schema: "never_migrated",
            ..Settings::default()
        },
        ..Config::new(db.url())
    };
    let message = match PostgresSystemDatabase::connect(&config).await {
        Err(e) => e.to_string(),
        Ok(_) => panic!("an unmigrated schema should not connect"),
    };
    // Not the version number itself, which moves with every migration added — only that the
    // message names where the database is and what to do about it.
    assert!(
        message.contains("migration 0") && message.contains("migration enabled"),
        "the message should say how far the database got and what to do, got: {message}"
    );

    // And the schema the harness did migrate is accepted without being touched.
    let config = Config {
        migrate: false,
        ..Config::new(db.url())
    };
    assert!(
        PostgresSystemDatabase::connect(&config).await.is_ok(),
        "a migrated schema should connect without migrating"
    );
}

/// A fork inherits its source's identity, replays the steps below its start step, and is enqueued.
#[tokio::test]
async fn a_fork_carries_the_steps_below_its_start_step() {
    let (sys, _db) = sysdb().await;
    sys.init_workflow(
        &workflow("wf-src"),
        None,
        WorkflowIdReusePolicy::ReturnExisting,
    )
    .await
    .unwrap();
    for step_id in 0..4 {
        sys.record_step(
            "wf-src",
            step_id,
            &format!("step_{step_id}"),
            Outcome::Output(Some(&format!("\"out{step_id}\""))),
            None,
            None,
            &owner_token(&sys, "wf-src").await,
        )
        .await
        .unwrap();
    }

    let forks = [Fork {
        original_id: "wf-src",
        forked_id: Some("wf-fork"),
        start_step: 2,
    }];
    let ids = sys
        .fork_workflows(&forks, &ForkOptions::default(), None)
        .await
        .unwrap();
    assert_eq!(ids, ["wf-fork"]);

    // Enqueued rather than started, on the internal queue, pointing back at its source.
    let fork = sys.get_workflow("wf-fork").await.unwrap().unwrap();
    assert_eq!(fork.status, WorkflowState::Enqueued);
    assert_eq!(fork.queue_name.as_deref(), Some(INTERNAL_QUEUE));
    assert_eq!(fork.forked_from.as_deref(), Some("wf-src"));
    // Identity is inherited, so the fork runs the same function on the same input.
    let source = sys.get_workflow("wf-src").await.unwrap().unwrap();
    assert_eq!(fork.name, source.name);
    assert_eq!(fork.input, source.input);
    assert_eq!(fork.app_version, source.app_version);
    assert!(
        source.was_forked_from,
        "the source is marked as forked from"
    );

    // Steps 0 and 1 came across; 2 and 3 did not — those are the ones the fork will run.
    let steps = sys
        .list_workflow_steps("wf-fork", true, None, None, None)
        .await
        .unwrap();
    assert_eq!(
        steps
            .iter()
            .map(|s| (s.step_id, s.step_name.as_str(), s.output.as_deref()))
            .collect::<Vec<_>>(),
        [
            (0, "step_0", Some("\"out0\"")),
            (1, "step_1", Some("\"out1\"")),
        ],
    );
}

/// **A fork and the step recording it commit together**, so a replay forks nothing.
///
/// The rest of the management surface is idempotent — cancelling the same workflow twice reaches
/// the same end state — but a fork generates ids, so an execution that found no checkpoint would
/// write a *second* fork under a second id and run the work again. Two calls under the same
/// caller are what that replay looks like from here.
#[tokio::test]
async fn a_fork_records_its_step_and_replays_from_it() {
    let (sys, _db) = sysdb().await;
    sys.init_workflow(
        &workflow("wf-forked"),
        None,
        WorkflowIdReusePolicy::ReturnExisting,
    )
    .await
    .unwrap();
    sys.init_workflow(
        &workflow("wf-operator"),
        None,
        WorkflowIdReusePolicy::ReturnExisting,
    )
    .await
    .unwrap();

    let operator = owner_token(&sys, "wf-operator").await;
    let caller = Some(support::step_caller("wf-operator", 0, &operator));
    let first = sys
        .fork_workflows(&[Fork::new("wf-forked")], &ForkOptions::default(), caller)
        .await
        .unwrap();
    assert_eq!(first.len(), 1);

    // The checkpoint is a step of the workflow that asked, under the library's name.
    let steps = sys
        .list_workflow_steps("wf-operator", true, None, None, None)
        .await
        .unwrap();
    assert_eq!(
        steps
            .iter()
            .map(|s| (s.step_id, s.step_name.as_str()))
            .collect::<Vec<_>>(),
        [(0, "DBOS.forkWorkflow")],
    );

    // The replay: the recorded ids come back, and no second fork is written.
    let replayed = sys
        .fork_workflows(&[Fork::new("wf-forked")], &ForkOptions::default(), caller)
        .await
        .unwrap();
    assert_eq!(
        replayed, first,
        "the replay forked again instead of replaying its checkpoint"
    );
    let forks: Vec<String> = sys
        .list_workflows(&WorkflowFilter::default(), None)
        .await
        .unwrap()
        .into_iter()
        .filter(|w| w.forked_from.as_deref() == Some("wf-forked"))
        .map(|w| w.workflow_id)
        .collect();
    assert_eq!(forks, first, "the source was forked twice");
}

/// **A write and its checkpoint commit together, so a replay writes nothing** — and says what the
/// first execution said, not what a second one would.
///
/// Cancelling twice is harmless, which is why this can be tested by simply calling twice: a fresh
/// second cancel returns *no* ids, because the workflow is already `CANCELLED` and `cancel_batch`
/// excludes terminal rows. Getting the id back instead is the checkpoint answering.
#[tokio::test]
async fn a_cancel_records_its_step_and_replays_from_it() {
    let (sys, _db) = sysdb().await;
    sys.init_workflow(
        &workflow("wf-target"),
        None,
        WorkflowIdReusePolicy::ReturnExisting,
    )
    .await
    .unwrap();
    sys.init_workflow(
        &workflow("wf-operator"),
        None,
        WorkflowIdReusePolicy::ReturnExisting,
    )
    .await
    .unwrap();

    let operator = owner_token(&sys, "wf-operator").await;
    let caller = Some(support::step_caller("wf-operator", 0, &operator));
    let first = sys
        .cancel_workflows(&["wf-target"], false, None, caller)
        .await
        .unwrap();
    assert_eq!(first, ["wf-target"]);

    let steps = sys
        .list_workflow_steps("wf-operator", true, None, None, None)
        .await
        .unwrap();
    assert_eq!(
        steps
            .iter()
            .map(|s| (s.step_id, s.step_name.as_str()))
            .collect::<Vec<_>>(),
        [(0, "DBOS.cancelWorkflow")],
    );

    // Without the checkpoint this returns nothing: the row is already terminal.
    let fresh = sys
        .cancel_workflows(&["wf-target"], false, None, None)
        .await
        .unwrap();
    assert!(fresh.is_empty(), "a second cancel moved something");

    let replayed = sys
        .cancel_workflows(&["wf-target"], false, None, caller)
        .await
        .unwrap();
    assert_eq!(
        replayed, first,
        "the replay cancelled again instead of replaying its checkpoint"
    );
}

/// **`from_workflow` refuses only the calling workflow's own line**: itself, and with the cascade,
/// an ancestor whose tree it is inside. Its descendants, a sibling's tree and its parent on its own
/// are fair targets, and `None` checks nothing, as for a client.
///
/// Every refusal is asserted before any allowed call moves a row, and the refused calls each name
/// a bystander still `PENDING`, so a refusal that came after the work would show as a moved row.
#[tokio::test]
async fn from_workflow_refuses_only_the_callers_own_line() {
    let (sys, _db) = sysdb().await;
    // wf-top ── wf-mid ── wf-low
    //       └── wf-side
    for (id, parent) in [
        ("wf-top", None),
        ("wf-mid", Some(("wf-top", 0))),
        ("wf-low", Some(("wf-mid", 0))),
        ("wf-side", Some(("wf-top", 1))),
        ("wf-loner", None),
    ] {
        let owner = match parent {
            Some((parent_workflow_id, _)) => Some(owner_token(&sys, parent_workflow_id).await),
            None => None,
        };
        let caller =
            parent
                .zip(owner.as_deref())
                .map(
                    |((parent_workflow_id, step_id), owner_xid)| InitWorkflowCaller {
                        parent_workflow_id,
                        step_id,
                        step_name: "spawn",
                        started_at: Timestamp::now(),
                        owner_xid,
                        codec: &support::TestCodec,
                        deduplication_joins: false,
                    },
                );
        sys.init_workflow(
            &NewWorkflow::new(id),
            caller.map(InitWorkflowParent::Caller),
            WorkflowIdReusePolicy::ReturnExisting,
        )
        .await
        .unwrap();
    }
    let refused = |result: Result<Vec<String>, Error>, what: &str| match result {
        Err(Error::InvalidInput { field, .. }) => assert_eq!(field, "workflow_ids", "{what}"),
        other => panic!("{what} was not refused: {other:?}"),
    };
    let status = |id: &'static str| {
        let sys = &sys;
        async move { sys.get_workflow(id).await.unwrap().unwrap().status }
    };

    refused(
        sys.cancel_workflows(&["wf-top"], true, Some("wf-low"), None)
            .await,
        "a cascade through the grandparent",
    );
    refused(
        sys.cancel_workflows(&["wf-loner", "wf-low"], false, Some("wf-low"), None)
            .await,
        "a cancel of itself among others",
    );
    refused(
        sys.resume_workflows(&["wf-loner", "wf-low"], None, None, Some("wf-low"), None)
            .await,
        "a resume of itself among others",
    );
    for id in ["wf-top", "wf-mid", "wf-low", "wf-side", "wf-loner"] {
        assert_eq!(status(id).await, WorkflowState::Pending, "{id} moved");
    }

    let allowed = |result: Result<Vec<String>, Error>, what: &str| {
        let mut ids = result.unwrap_or_else(|error| panic!("{what} was refused: {error}"));
        ids.sort();
        ids
    };
    assert_eq!(
        allowed(
            sys.cancel_workflows(&["wf-side"], true, Some("wf-mid"), None)
                .await,
            "a cascade over a sibling's tree",
        ),
        ["wf-side"],
    );
    assert_eq!(
        allowed(
            sys.cancel_workflows(&["wf-low"], true, Some("wf-mid"), None)
                .await,
            "a cascade over its own descendants",
        ),
        ["wf-low"],
    );
    assert_eq!(
        allowed(
            sys.cancel_workflows(&["wf-top"], false, Some("wf-mid"), None)
                .await,
            "a cancel of its parent alone",
        ),
        ["wf-top"],
    );
    assert_eq!(
        allowed(
            sys.cancel_workflows(&["wf-mid"], false, None, None).await,
            "a cancel of itself with no from_workflow",
        ),
        ["wf-mid"],
    );
}

/// **A cascade over a cycle still finds the caller inside it and still ends**, though a
/// well-formed tree has no cycle, and a recorded call with nothing to target is still recorded.
#[tokio::test]
async fn from_workflow_survives_cycles_and_empty_targets() {
    let (sys, db) = sysdb().await;
    for id in ["wf-a", "wf-b", "wf-operator"] {
        sys.init_workflow(&workflow(id), None, WorkflowIdReusePolicy::ReturnExisting)
            .await
            .unwrap();
    }
    // Two rows naming each other, which the schema does not prevent.
    sqlx::query(
        r#"UPDATE "dbos"."workflow_status"
           SET parent_workflow_id = CASE workflow_uuid WHEN 'wf-a' THEN 'wf-b' ELSE 'wf-a' END
           WHERE workflow_uuid IN ('wf-a', 'wf-b')"#,
    )
    .execute(&db.pool().await)
    .await
    .unwrap();
    let within = |from| {
        tokio::time::timeout(
            std::time::Duration::from_secs(10),
            sys.cancel_workflows(&["wf-a"], true, Some(from), None),
        )
    };
    match within("wf-b")
        .await
        .expect("the walk did not end on a cycle")
    {
        Err(Error::InvalidInput { detail, .. }) => {
            assert!(
                detail.contains("cannot cancel the tree of wf-a"),
                "{detail}"
            )
        }
        other => panic!("the cascade over its own cycle was not refused: {other:?}"),
    }
    for id in ["wf-a", "wf-b"] {
        let row = sys.get_workflow(id).await.unwrap().unwrap();
        assert_eq!(row.status, WorkflowState::Pending, "{id} moved");
    }
    let mut cancelled = within("wf-operator")
        .await
        .expect("the cascade did not end on a cycle")
        .unwrap();
    cancelled.sort();
    assert_eq!(cancelled, ["wf-a", "wf-b"]);

    let operator = owner_token(&sys, "wf-operator").await;
    let caller = Some(support::step_caller("wf-operator", 0, &operator));
    let nothing = sys
        .cancel_workflows(&[], true, Some("wf-operator"), caller)
        .await
        .unwrap();
    assert!(nothing.is_empty());
    let steps = sys
        .list_workflow_steps("wf-operator", true, None, None, None)
        .await
        .unwrap();
    assert_eq!(steps.len(), 1, "the empty call was not recorded: {steps:?}");
}

/// **A read is checkpointed too, so a replay sees the rows the first execution saw.**
///
/// Go leaves its listings on the non-transactional wrapper; here they take the same one
/// transaction as the writes, which is what makes this hold — the workflow created between the two
/// calls is in the fresh listing and not in the replayed one.
#[tokio::test]
async fn a_listing_replays_the_rows_it_recorded() {
    let (sys, _db) = sysdb().await;
    sys.init_workflow(
        &workflow("wf-first"),
        None,
        WorkflowIdReusePolicy::ReturnExisting,
    )
    .await
    .unwrap();
    sys.init_workflow(
        &workflow("wf-operator"),
        None,
        WorkflowIdReusePolicy::ReturnExisting,
    )
    .await
    .unwrap();

    let operator = owner_token(&sys, "wf-operator").await;
    let caller = Some(support::step_caller("wf-operator", 0, &operator));
    let filter = WorkflowFilter {
        workflow_ids: vec!["wf-first", "wf-later"],
        ..WorkflowFilter::default()
    };
    let first = sys.list_workflows(&filter, caller).await.unwrap();
    assert_eq!(first.len(), 1, "only one of the two exists yet");

    sys.init_workflow(
        &workflow("wf-later"),
        None,
        WorkflowIdReusePolicy::ReturnExisting,
    )
    .await
    .unwrap();
    let fresh = sys.list_workflows(&filter, None).await.unwrap();
    assert_eq!(fresh.len(), 2, "the new workflow is really there");

    let replayed = sys.list_workflows(&filter, caller).await.unwrap();
    assert_eq!(
        replayed, first,
        "the replay read the table again instead of its checkpoint"
    );
}

/// **A status read leaves the payloads out, and a replay answers with what the first read
/// found**: the record as it was, or that there was none, whatever the table holds by then.
#[tokio::test]
async fn a_status_read_replays_the_record_it_recorded_without_its_payloads() {
    let (sys, _db) = sysdb().await;
    for id in ["wf-read", "wf-operator"] {
        sys.init_workflow(&workflow(id), None, WorkflowIdReusePolicy::ReturnExisting)
            .await
            .unwrap();
    }
    let operator = owner_token(&sys, "wf-operator").await;
    let read_at = |step_id| Some(support::step_caller("wf-operator", step_id, &operator));

    let first = sys
        .get_workflow_status("wf-read", read_at(0))
        .await
        .unwrap()
        .expect("the workflow is there");
    let whole = sys.get_workflow("wf-read").await.unwrap().unwrap();
    assert!(whole.input.is_some());
    assert_eq!(
        first,
        WorkflowStatus {
            input: None,
            ..whole
        }
    );
    let missing = sys
        .get_workflow_status("wf-later", read_at(1))
        .await
        .unwrap();
    assert_eq!(missing, None);

    sys.record_workflow_outcome(
        "wf-read",
        Outcome::Output(Some("\"done\"")),
        &owner_token(&sys, "wf-read").await,
    )
    .await
    .unwrap();
    sys.init_workflow(
        &workflow("wf-later"),
        None,
        WorkflowIdReusePolicy::ReturnExisting,
    )
    .await
    .unwrap();

    let fresh = sys
        .get_workflow_status("wf-read", None)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(fresh.status, WorkflowState::Success);
    assert_eq!((fresh.input, fresh.output, fresh.error), (None, None, None));
    let replayed = sys
        .get_workflow_status("wf-read", read_at(0))
        .await
        .unwrap();
    assert_eq!(replayed, Some(first), "the replay read the table again");
    let replayed = sys
        .get_workflow_status("wf-later", read_at(1))
        .await
        .unwrap();
    assert_eq!(replayed, None, "the replay read the table again");
}

/// A replayed `fork_from` resolves nothing, because the resolve is inside the transaction.
///
/// Proved by making a fresh resolve impossible: the source's steps are deleted between the two
/// calls, so a second lookup would fail with [`Error::NoForkPoint`]. The replay answers from its
/// checkpoint instead, which is the whole point of the checkpoint covering the lookup as well as
/// the write.
#[tokio::test]
async fn a_replayed_fork_from_does_not_resolve_the_fork_point_again() {
    let (sys, db) = sysdb().await;
    sys.init_workflow(
        &workflow("wf-resolved"),
        None,
        WorkflowIdReusePolicy::ReturnExisting,
    )
    .await
    .unwrap();
    sys.init_workflow(
        &workflow("wf-operator"),
        None,
        WorkflowIdReusePolicy::ReturnExisting,
    )
    .await
    .unwrap();
    sys.record_step(
        "wf-resolved",
        0,
        "step_0",
        Outcome::Output(Some("\"out\"")),
        None,
        None,
        &owner_token(&sys, "wf-resolved").await,
    )
    .await
    .unwrap();

    let operator = owner_token(&sys, "wf-operator").await;
    let caller = Some(support::step_caller("wf-operator", 0, &operator));
    let first = sys
        .fork_from(
            &["wf-resolved"],
            ForkPoint::LastStep,
            &ForkOptions::default(),
            caller,
        )
        .await
        .unwrap();

    // Nothing left to resolve from: the source's own history is gone, and the fork's copy of it
    // lives under the fork's id rather than the source's.
    let mut conn = db.admin_connection().await;
    sqlx::query(sqlx::AssertSqlSafe(
        "DELETE FROM dbos.operation_outputs WHERE workflow_uuid = 'wf-resolved'",
    ))
    .execute(&mut conn)
    .await
    .unwrap();
    let fresh = sys
        .fork_from(
            &["wf-resolved"],
            ForkPoint::LastStep,
            &ForkOptions::default(),
            None,
        )
        .await;
    assert!(
        matches!(fresh, Err(Error::NoForkPoint { .. })),
        "expected the lookup to be impossible now, got {fresh:?}"
    );

    let replayed = sys
        .fork_from(
            &["wf-resolved"],
            ForkPoint::LastStep,
            &ForkOptions::default(),
            caller,
        )
        .await
        .unwrap();
    assert_eq!(
        replayed, first,
        "the replay looked the fork point up again instead of replaying its checkpoint"
    );
}

/// A fork's events are rebuilt from the history, so it does not see a value set after its start.
///
/// The source's `workflow_events` row holds whatever was published *last*. Copying that would
/// hand the fork a value from its own future — the point it is being forked to redo.
#[tokio::test]
async fn a_fork_sees_the_event_values_as_of_its_start_step() {
    let (sys, _db) = sysdb().await;
    sys.init_workflow(
        &workflow("wf-events"),
        None,
        WorkflowIdReusePolicy::ReturnExisting,
    )
    .await
    .unwrap();
    // The same key set three times, at steps 0, 1 and 2.
    for (step_id, value) in [(0, "\"first\""), (1, "\"second\""), (2, "\"third\"")] {
        sys.set_event(
            support::step_caller("wf-events", step_id, &owner_token(&sys, "wf-events").await),
            "progress",
            value,
            None,
        )
        .await
        .unwrap();
    }

    let forks = [Fork {
        original_id: "wf-events",
        forked_id: Some("wf-events-fork"),
        start_step: 2,
    }];
    sys.fork_workflows(&forks, &ForkOptions::default(), None)
        .await
        .unwrap();

    let events = sys.get_all_events("wf-events-fork").await.unwrap();
    assert_eq!(events.len(), 1, "one key, at its value as of step 2");
    assert_eq!(events[0].key, "progress");
    assert_eq!(
        events[0].value, "\"second\"",
        "the value set at step 2 is the fork's future, not its past"
    );

    // The source keeps the value it actually reached.
    let source_events = sys.get_all_events("wf-events").await.unwrap();
    assert_eq!(source_events[0].value, "\"third\"");
}

/// Forking is all-or-nothing: one missing source leaves nothing written.
#[tokio::test]
async fn forking_a_missing_workflow_writes_nothing() {
    let (sys, _db) = sysdb().await;
    sys.init_workflow(
        &workflow("wf-present"),
        None,
        WorkflowIdReusePolicy::ReturnExisting,
    )
    .await
    .unwrap();

    let forks = [
        Fork {
            original_id: "wf-present",
            forked_id: Some("wf-would-be"),
            start_step: 1,
        },
        Fork {
            original_id: "wf-absent",
            forked_id: Some("wf-never"),
            start_step: 1,
        },
    ];
    match sys
        .fork_workflows(&forks, &ForkOptions::default(), None)
        .await
    {
        Err(Error::NonExistentWorkflow { workflow_ids }) => {
            assert_eq!(workflow_ids, ["wf-absent"], "names which one is missing")
        }
        other => panic!("expected a missing-workflow error, got {other:?}"),
    }
    assert!(
        sys.get_workflow("wf-would-be").await.unwrap().is_none(),
        "the fork that could have been made must not have been"
    );
}

/// A fork with no id supplied gets one, and the options land on the row.
#[tokio::test]
async fn a_fork_can_have_its_id_generated_and_its_placement_chosen() {
    let (sys, _db) = sysdb().await;
    sys.init_workflow(
        &workflow("wf-opts"),
        None,
        WorkflowIdReusePolicy::ReturnExisting,
    )
    .await
    .unwrap();

    let ids = sys
        .fork_workflows(
            &[Fork::new("wf-opts")],
            &ForkOptions {
                application_version: Some("v2"),
                queue_name: Some("reprocess"),
                queue_partition_key: Some("eu"),
                timeout: Some(std::time::Duration::from_secs(30)),
                replacement_children: &[],
            },
            None,
        )
        .await
        .unwrap();
    assert_eq!(ids.len(), 1);
    assert!(!ids[0].is_empty(), "an id should have been generated");

    let fork = sys.get_workflow(&ids[0]).await.unwrap().unwrap();
    assert_eq!(fork.app_version.as_deref(), Some("v2"));
    assert_eq!(fork.queue_name.as_deref(), Some("reprocess"));
    assert_eq!(fork.queue_partition_key.as_deref(), Some("eu"));
    assert_eq!(fork.timeout, Some(std::time::Duration::from_secs(30)));
}

/// An empty option is refused rather than overwriting what it was meant to leave alone.
///
/// `application_version` is `COALESCE`d against the source's, so an empty string would *win* over
/// the inheritance it was supposed to trigger — stamping the fork with no version and hiding it
/// from version-scoped recovery.
#[tokio::test]
async fn a_fork_option_that_is_empty_rather_than_absent_is_refused() {
    let (sys, _db) = sysdb().await;
    sys.init_workflow(
        &workflow("wf-blank"),
        None,
        WorkflowIdReusePolicy::ReturnExisting,
    )
    .await
    .unwrap();

    for (field, options) in [
        (
            "application_version",
            ForkOptions {
                application_version: Some(""),
                ..ForkOptions::default()
            },
        ),
        (
            "queue_name",
            ForkOptions {
                queue_name: Some(""),
                ..ForkOptions::default()
            },
        ),
        (
            "timeout",
            ForkOptions {
                timeout: Some(std::time::Duration::ZERO),
                ..ForkOptions::default()
            },
        ),
    ] {
        let result = sys
            .fork_workflows(&[Fork::new("wf-blank")], &options, None)
            .await;
        match result {
            Err(Error::InvalidInput { field: f, detail }) => {
                assert_eq!(f, field);
                if field == "timeout" {
                    // The rule a workflow's own timeout is held to.
                    assert_eq!(detail, "must be a positive, non-zero duration");
                }
            }
            other => panic!("expected {field} to be refused, got {other:?}"),
        }
    }

    // An empty id is refused too: it is one nothing could look up.
    let result = sys
        .fork_workflows(
            &[Fork {
                original_id: "wf-blank",
                forked_id: Some(""),
                start_step: 0,
            }],
            &ForkOptions::default(),
            None,
        )
        .await;
    assert!(matches!(
        result,
        Err(Error::InvalidInput { ref field, .. }) if field == "forked_id"
    ));
}

/// One child replaced twice is refused, rather than duplicating the step that names it.
///
/// The replacements are applied by joining against them, so a child named twice matches a copied
/// step twice. Without this the primary key on `(workflow_uuid, function_id)` would report it as
/// a constraint violation, which says nothing about the map that caused it.
#[tokio::test]
async fn replacing_one_child_twice_is_refused() {
    let (sys, _db) = sysdb().await;
    sys.init_workflow(
        &workflow("wf-dup"),
        None,
        WorkflowIdReusePolicy::ReturnExisting,
    )
    .await
    .unwrap();
    sys.record_child_workflow(
        "wf-dup",
        "child",
        0,
        "spawn",
        None,
        &owner_token(&sys, "wf-dup").await,
    )
    .await
    .unwrap();

    let result = sys
        .fork_workflows(
            &[Fork {
                original_id: "wf-dup",
                forked_id: Some("wf-dup-fork"),
                start_step: 1,
            }],
            &ForkOptions {
                replacement_children: &[("child", "fork-a"), ("child", "fork-b")],
                ..ForkOptions::default()
            },
            None,
        )
        .await;
    match result {
        Err(Error::InvalidInput { field, detail }) => {
            assert_eq!(field, "replacement_children");
            assert!(detail.contains("child"), "should name it, got: {detail}");
        }
        other => panic!("expected the duplicate to be refused, got {other:?}"),
    }
    assert!(sys.get_workflow("wf-dup-fork").await.unwrap().is_none());
}

/// A timeout too large to store is reported rather than quietly becoming a different one, by
/// both ways of forking.
#[tokio::test]
async fn a_fork_timeout_that_cannot_be_stored_is_refused() {
    let (sys, _db) = sysdb().await;
    sys.init_workflow(
        &workflow("wf-huge"),
        None,
        WorkflowIdReusePolicy::ReturnExisting,
    )
    .await
    .unwrap();
    let options = ForkOptions {
        timeout: Some(std::time::Duration::MAX),
        ..ForkOptions::default()
    };

    let result = sys
        .fork_workflows(&[Fork::new("wf-huge")], &options, None)
        .await;
    assert!(
        matches!(
            result,
            Err(Error::InvalidInput { ref field, .. }) if field == "timeout"
        ),
        "expected the timeout to be refused, got {result:?}"
    );

    let result = sys
        .fork_from(&["wf-huge"], ForkPoint::Step(0), &options, None)
        .await;
    assert!(
        matches!(
            result,
            Err(Error::InvalidInput { ref field, .. }) if field == "timeout"
        ),
        "expected fork_from to refuse the timeout, got {result:?}"
    );
}

/// A workflow timeout or delay too long to be milliseconds in an `i64` is refused rather than
/// truncated, and the refusal writes nothing. One that fits but carries the database's `now` past
/// the largest instant is not refused: it saturates there, a release that never comes.
#[tokio::test]
async fn a_workflow_timeout_or_delay_that_cannot_be_stored_is_refused() {
    let (sys, _db) = sysdb().await;
    let cases = [
        (
            "timeout",
            NewWorkflow {
                timeout: Some(std::time::Duration::MAX),
                ..workflow("wf-huge-timeout")
            },
        ),
        (
            "delay",
            NewWorkflow {
                queue_name: Some("orders"),
                delay: Some(std::time::Duration::MAX),
                ..workflow("wf-huge-delay")
            },
        ),
    ];

    for (expected_field, wf) in cases {
        match sys
            .init_workflow(&wf, None, WorkflowIdReusePolicy::ReturnExisting)
            .await
        {
            Err(Error::InvalidInput { field, .. }) => assert_eq!(
                field, expected_field,
                "the wrong field was blamed for {}",
                wf.workflow_id,
            ),
            other => panic!("expected {} to be refused, got {other:?}", wf.workflow_id),
        }
    }

    let all = sys
        .list_workflows(&WorkflowFilter::default(), None)
        .await
        .unwrap();
    assert!(all.is_empty(), "a refused workflow must leave no row");

    let overflowing = NewWorkflow {
        queue_name: Some("orders"),
        delay: Some(std::time::Duration::from_millis(i64::MAX as u64)),
        ..workflow("wf-overflowing-delay")
    };
    sys.init_workflow(&overflowing, None, WorkflowIdReusePolicy::ReturnExisting)
        .await
        .unwrap();
    let read = sys
        .get_workflow("wf-overflowing-delay")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(read.status, WorkflowState::Delayed);
    assert_eq!(read.delay_until, Some(Timestamp::from_epoch_ms(i64::MAX)));
}

/// A relative delay too long to be milliseconds in an `i64` is refused, and the row keeps the delay
/// it had. One that fits but carries the database's `now` past the largest instant is accepted and
/// saturates there, a release that never comes.
#[tokio::test]
async fn a_moved_delay_that_cannot_be_stored_is_refused() {
    let (sys, _db) = sysdb().await;
    let wf = NewWorkflow {
        queue_name: Some("orders"),
        delay: Some(std::time::Duration::from_secs(3600)),
        ..NewWorkflow::new("wf-delayed")
    };
    sys.init_workflow(&wf, None, WorkflowIdReusePolicy::ReturnExisting)
        .await
        .unwrap();
    let before = sys.get_workflow("wf-delayed").await.unwrap().unwrap();

    let result = sys
        .set_workflow_delay(
            "wf-delayed",
            WorkflowDelay::For(std::time::Duration::MAX),
            None,
        )
        .await;
    assert!(
        matches!(
            result,
            Err(Error::InvalidInput { ref field, .. }) if field == "delay"
        ),
        "expected the delay to be refused, got {result:?}"
    );

    let after = sys.get_workflow("wf-delayed").await.unwrap().unwrap();
    assert_eq!(
        after.delay_until, before.delay_until,
        "a refused delay moved the row"
    );
    assert_eq!(after.status, WorkflowState::Delayed);

    sys.set_workflow_delay(
        "wf-delayed",
        WorkflowDelay::For(std::time::Duration::from_millis(i64::MAX as u64)),
        None,
    )
    .await
    .expect("a delay that fits in milliseconds is accepted");
    let saturated = sys.get_workflow("wf-delayed").await.unwrap().unwrap();
    assert_eq!(
        saturated.delay_until,
        Some(Timestamp::from_epoch_ms(i64::MAX))
    );
    assert_eq!(saturated.status, WorkflowState::Delayed);
}

/// A durable sleep whose wake time cannot be stored is refused, and records the refusal rather
/// than a wake time.
///
/// A replay reads back whatever the first run recorded, so recording a wrapped wake time would
/// wake the workflow at the wrong instant on every execution.
#[tokio::test]
async fn a_sleep_that_cannot_be_stored_is_refused() {
    let (sys, _db) = sysdb().await;
    sys.init_workflow(
        &workflow("wf-sleeper"),
        None,
        WorkflowIdReusePolicy::ReturnExisting,
    )
    .await
    .unwrap();
    let owner = owner_token(&sys, "wf-sleeper").await;

    let result = sys
        .record_sleep(
            support::step_caller("wf-sleeper", 0, &owner),
            std::time::Duration::MAX,
        )
        .await;
    assert!(
        matches!(
            result,
            Err(Error::InvalidInput { ref field, .. }) if field == "duration"
        ),
        "expected the sleep to be refused, got {result:?}"
    );
    let step = sys
        .check_step("wf-sleeper", 0, "DBOS.sleep")
        .await
        .unwrap()
        .expect("the refusal is recorded");
    assert!(
        step.error.is_some() && step.output.is_none(),
        "recorded as the sleep's error, with no wake time: {step:?}"
    );
}

/// A recorded sleep replays its recorded wake time, even when recomputing it now would overflow.
///
/// Whether `now + duration` fits depends on the clock, so the refusal must not be decided again
/// on a replay: the record is looked for first, and a first run that recorded a wake time is
/// answered by it. Planted directly, as a first run near the edge would have left it, with a
/// duration that fits in milliseconds but whose sum with today's clock does not.
#[tokio::test]
async fn a_recorded_sleep_replays_even_when_recomputing_it_would_overflow() {
    let (sys, _db) = sysdb().await;
    sys.init_workflow(
        &workflow("wf-replayed-sleeper"),
        None,
        WorkflowIdReusePolicy::ReturnExisting,
    )
    .await
    .unwrap();
    let owner = owner_token(&sys, "wf-replayed-sleeper").await;
    let recorded = i64::MAX - 1_000;
    sys.record_step(
        "wf-replayed-sleeper",
        0,
        "DBOS.sleep",
        Outcome::Output(Some(&recorded.to_string())),
        Some(PORTABLE_JSON),
        None,
        &owner,
    )
    .await
    .unwrap();

    let overflowing = std::time::Duration::from_millis(i64::MAX as u64);
    let wake_at = sys
        .record_sleep(
            support::step_caller("wf-replayed-sleeper", 0, &owner),
            overflowing,
        )
        .await
        .expect("a recorded sleep should replay rather than be refused")
        .at;
    assert_eq!(wake_at, Timestamp::from_epoch_ms(recorded));

    // The same duration with no record behind it is refused.
    let refused = sys
        .record_sleep(
            support::step_caller("wf-replayed-sleeper", 1, &owner),
            overflowing,
        )
        .await;
    assert!(
        matches!(
            refused,
            Err(Error::InvalidInput { ref field, .. }) if field == "duration"
        ),
        "expected the unrecorded sleep to be refused, got {refused:?}"
    );
}

/// A sleep refused for a wake time too far out records the refusal, and a replay gets it back.
///
/// Whether `now + duration` fits depends on the clock, so a recovery on a host whose clock is
/// behind could let through the sleep the first run refused, and a workflow that caught the
/// refusal would take the other branch. Shown here with a replay whose duration fits outright: the
/// position answers with what the first run recorded, not with what this call would decide.
#[tokio::test]
async fn a_refused_sleep_replays_its_refusal_even_when_recomputing_it_would_fit() {
    let (sys, _db) = sysdb().await;
    sys.init_workflow(
        &workflow("wf-refused-sleeper"),
        None,
        WorkflowIdReusePolicy::ReturnExisting,
    )
    .await
    .unwrap();
    let owner = owner_token(&sys, "wf-refused-sleeper").await;

    let overflowing = std::time::Duration::from_millis(i64::MAX as u64);
    let refused = sys
        .record_sleep(
            support::step_caller("wf-refused-sleeper", 0, &owner),
            overflowing,
        )
        .await;
    let Err(Error::InvalidInput { field, detail }) = refused else {
        panic!("expected the first run to be refused, got {refused:?}");
    };
    assert_eq!(field, "duration");

    let steps = sys
        .list_workflow_steps("wf-refused-sleeper", true, None, None, None)
        .await
        .unwrap();
    assert_eq!(steps.len(), 1, "the refusal is recorded: {steps:?}");
    assert!(
        steps[0].error.is_some() && steps[0].output.is_none(),
        "recorded as the sleep's error, with no wake time: {:?}",
        steps[0]
    );

    let replayed = sys
        .record_sleep(
            support::step_caller("wf-refused-sleeper", 0, &owner),
            std::time::Duration::from_secs(1),
        )
        .await;
    assert!(
        matches!(
            &replayed,
            Err(Error::InvalidInput { field: replayed_field, detail: replayed_detail })
                if *replayed_field == field && *replayed_detail == detail
        ),
        "expected the replay to return the recorded refusal, got {replayed:?}"
    );
}

/// A deadline too far out to store is one that never elapses, not a refusal.
///
/// The read asked to wait as long as it takes, and the largest instant there is says exactly
/// that — the answer the same read gets outside a workflow, where no deadline is recorded.
#[tokio::test]
async fn a_read_deadline_too_far_out_to_store_never_elapses() {
    let (sys, _db) = sysdb().await;
    publisher_and_reader(&sys, "wf-publisher", "wf-reader").await;
    sys.set_event(
        support::step_caller("wf-publisher", 0, &owner_token(&sys, "wf-publisher").await),
        "progress",
        "50",
        None,
    )
    .await
    .unwrap();

    let found = sys
        .get_event(
            "wf-publisher",
            "progress",
            std::time::Duration::MAX,
            Some(GetEventCaller {
                workflow_id: "wf-reader",
                step_id: 0,
                timeout_step_id: 1,
                codec: &support::TestCodec,
                owner_xid: &owner_token(&sys, "wf-reader").await,
            }),
        )
        .await
        .unwrap();
    assert!(found.is_some(), "the published value should have been read");

    let deadline: i64 = sys
        .check_step("wf-reader", 1, "DBOS.sleep")
        .await
        .unwrap()
        .expect("the deadline is checkpointed")
        .output
        .unwrap()
        .parse()
        .unwrap();
    assert_eq!(
        deadline,
        i64::MAX,
        "the deadline should be held at the largest instant"
    );
}

/// Forking a parent rewrites the children it recorded, so it adopts the forked ones.
///
/// Also the guard for the `start_step > 0` boundary: forking from step 1 must carry step 0. A
/// `step > 1` filter would drop it, so the assertion that one step came across is load-bearing.
#[tokio::test]
async fn a_fork_can_rewrite_the_children_it_replays() {
    let (sys, _db) = sysdb().await;
    sys.init_workflow(
        &workflow("wf-parent"),
        None,
        WorkflowIdReusePolicy::ReturnExisting,
    )
    .await
    .unwrap();
    sys.record_child_workflow(
        "wf-parent",
        "child-original",
        0,
        "spawn",
        None,
        &owner_token(&sys, "wf-parent").await,
    )
    .await
    .unwrap();
    // An ordinary step beside it: with a non-empty map, `r.original = NULL` matches nothing, so
    // this must come across with its `child_workflow_id` still null rather than picking one up.
    sys.record_step(
        "wf-parent",
        1,
        "charge",
        Outcome::Output(Some("\"ok\"")),
        None,
        None,
        &owner_token(&sys, "wf-parent").await,
    )
    .await
    .unwrap();

    sys.fork_workflows(
        &[Fork {
            original_id: "wf-parent",
            forked_id: Some("wf-parent-fork"),
            start_step: 2,
        }],
        &ForkOptions {
            replacement_children: &[("child-original", "child-forked")],
            ..ForkOptions::default()
        },
        None,
    )
    .await
    .unwrap();

    let steps = sys
        .list_workflow_steps("wf-parent-fork", true, None, None, None)
        .await
        .unwrap();
    assert_eq!(steps.len(), 2, "both steps came across");
    assert_eq!(
        steps[0].child_workflow_id.as_deref(),
        Some("child-forked"),
        "the replayed step should point at the fork's own child"
    );
    assert_eq!(
        steps[1].child_workflow_id, None,
        "a step that spawned nothing must not acquire a child from the map"
    );
    assert_eq!(steps[1].output.as_deref(), Some("\"ok\""));
}

/// Sets up a workflow whose step 1 failed and whose step 2 succeeded afterwards.
async fn workflow_with_a_failure(sys: &PostgresSystemDatabase, id: &str) {
    sys.init_workflow(&workflow(id), None, WorkflowIdReusePolicy::ReturnExisting)
        .await
        .unwrap();
    sys.record_step(
        id,
        0,
        "validate",
        Outcome::Output(Some("\"ok\"")),
        None,
        None,
        &owner_token(sys, id).await,
    )
    .await
    .unwrap();
    sys.record_step(
        id,
        1,
        "charge",
        Outcome::Error("card declined"),
        None,
        None,
        &owner_token(sys, id).await,
    )
    .await
    .unwrap();
    sys.record_step(
        id,
        2,
        "notify",
        Outcome::Output(Some("\"sent\"")),
        None,
        None,
        &owner_token(sys, id).await,
    )
    .await
    .unwrap();
}

/// Forking from the failure restarts at the step that failed, not the last one recorded.
#[tokio::test]
async fn forking_from_the_failure_restarts_at_the_failed_step() {
    let (sys, _db) = sysdb().await;
    workflow_with_a_failure(&sys, "wf-failed").await;

    let ids = sys
        .fork_from(
            &["wf-failed"],
            ForkPoint::LastFailure,
            &ForkOptions::default(),
            None,
        )
        .await
        .unwrap();

    // Step 1 failed, so the fork starts there: only step 0 comes across, and the fork will run
    // the failing step again.
    let steps = sys
        .list_workflow_steps(&ids[0], true, None, None, None)
        .await
        .unwrap();
    assert_eq!(
        steps
            .iter()
            .map(|s| (s.step_id, s.step_name.as_str()))
            .collect::<Vec<_>>(),
        [(0, "validate")],
    );
}

/// With no failure recorded, forking from the failure falls back to the last step.
///
/// The fallback is what makes it useful on a workflow killed mid-step: nothing recorded an error,
/// but there is still a place to resume from.
#[tokio::test]
async fn forking_from_the_failure_of_a_workflow_that_never_failed_uses_its_last_step() {
    let (sys, _db) = sysdb().await;
    sys.init_workflow(
        &workflow("wf-clean"),
        None,
        WorkflowIdReusePolicy::ReturnExisting,
    )
    .await
    .unwrap();
    for (step_id, name) in [(0, "one"), (1, "two")] {
        sys.record_step(
            "wf-clean",
            step_id,
            name,
            Outcome::Output(Some("\"ok\"")),
            None,
            None,
            &owner_token(&sys, "wf-clean").await,
        )
        .await
        .unwrap();
    }

    let ids = sys
        .fork_from(
            &["wf-clean"],
            ForkPoint::LastFailure,
            &ForkOptions::default(),
            None,
        )
        .await
        .unwrap();
    let steps = sys
        .list_workflow_steps(&ids[0], true, None, None, None)
        .await
        .unwrap();
    assert_eq!(steps.len(), 1, "resumes at step 1, so only step 0 replays");
    assert_eq!(steps[0].step_name, "one");
}

/// Each fork point picks a different step, and a named step is found by name.
#[tokio::test]
async fn each_fork_point_resolves_to_its_own_step() {
    let (sys, _db) = sysdb().await;
    workflow_with_a_failure(&sys, "wf-points").await;

    for (point, expected_replayed) in [
        (ForkPoint::LastStep, 2),            // step 2 re-runs, 0 and 1 replay
        (ForkPoint::StepNamed("charge"), 1), // step 1 re-runs, 0 replays
        (ForkPoint::Step(0), 0),             // nothing replays
    ] {
        let ids = sys
            .fork_from(&["wf-points"], point, &ForkOptions::default(), None)
            .await
            .unwrap();
        let steps = sys
            .list_workflow_steps(&ids[0], true, None, None, None)
            .await
            .unwrap();
        assert_eq!(
            steps.len(),
            expected_replayed,
            "{point:?} should leave {expected_replayed} steps to replay"
        );
    }
}

/// A workflow with nothing at the requested point is reported, and nothing is forked.
#[tokio::test]
async fn forking_from_a_point_that_does_not_exist_is_refused() {
    let (sys, _db) = sysdb().await;
    workflow_with_a_failure(&sys, "wf-has-steps").await;
    sys.init_workflow(
        &workflow("wf-no-steps"),
        None,
        WorkflowIdReusePolicy::ReturnExisting,
    )
    .await
    .unwrap();

    // No steps at all.
    match sys
        .fork_from(
            &["wf-has-steps", "wf-no-steps"],
            ForkPoint::LastStep,
            &ForkOptions::default(),
            None,
        )
        .await
    {
        Err(Error::NoForkPoint {
            workflow_ids,
            step_name,
        }) => {
            assert_eq!(workflow_ids, ["wf-no-steps"]);
            assert_eq!(step_name, None);
        }
        other => panic!("expected a missing fork point, got {other:?}"),
    }

    // A step name nothing matches, which reports the name so the caller can see the typo.
    match sys
        .fork_from(
            &["wf-has-steps"],
            ForkPoint::StepNamed("refund"),
            &ForkOptions::default(),
            None,
        )
        .await
    {
        Err(Error::NoForkPoint {
            workflow_ids,
            step_name,
        }) => {
            assert_eq!(workflow_ids, ["wf-has-steps"]);
            assert_eq!(step_name.as_deref(), Some("refund"));
        }
        other => panic!("expected a missing step name, got {other:?}"),
    }

    // The workflow that did have a fork point was not forked either.
    let forks = sys
        .list_workflows(
            &dbos::sysdb::types::WorkflowFilter {
                forked_from: vec!["wf-has-steps"],
                ..Default::default()
            },
            None,
        )
        .await
        .unwrap();
    assert!(forks.is_empty(), "a refused batch forks nothing");
}

/// A batch resolves each workflow against its own history, and answers in the caller's order.
///
/// The reason to fork a batch at all: two workflows that failed at different steps must each
/// resume at their own. `GROUP BY` does not preserve the order the ids were given in, so the
/// returned ids lining up with the inputs is a property of the mapping, not of the query.
#[tokio::test]
async fn a_batch_resolves_each_workflow_separately_and_keeps_the_order() {
    let (sys, _db) = sysdb().await;

    // Fails at step 1 of 3.
    sys.init_workflow(
        &workflow("wf-alpha"),
        None,
        WorkflowIdReusePolicy::ReturnExisting,
    )
    .await
    .unwrap();
    for (step_id, outcome) in [
        (0, Outcome::Output(Some("\"ok\""))),
        (1, Outcome::Error("boom")),
        (2, Outcome::Output(Some("\"ok\""))),
    ] {
        sys.record_step(
            "wf-alpha",
            step_id,
            "s",
            outcome,
            None,
            None,
            &owner_token(&sys, "wf-alpha").await,
        )
        .await
        .unwrap();
    }

    // Fails at step 3 of 4, so it must resolve to a different step than wf-alpha.
    sys.init_workflow(
        &workflow("wf-beta"),
        None,
        WorkflowIdReusePolicy::ReturnExisting,
    )
    .await
    .unwrap();
    for (step_id, outcome) in [
        (0, Outcome::Output(Some("\"ok\""))),
        (1, Outcome::Output(Some("\"ok\""))),
        (2, Outcome::Output(Some("\"ok\""))),
        (3, Outcome::Error("boom")),
    ] {
        sys.record_step(
            "wf-beta",
            step_id,
            "s",
            outcome,
            None,
            None,
            &owner_token(&sys, "wf-beta").await,
        )
        .await
        .unwrap();
    }

    let ids = sys
        .fork_from(
            &["wf-alpha", "wf-beta"],
            ForkPoint::LastFailure,
            &ForkOptions::default(),
            None,
        )
        .await
        .unwrap();
    assert_eq!(ids.len(), 2);

    // Position 0 answers for wf-alpha, position 1 for wf-beta. Were the mapping to transpose
    // them, the step counts below would swap too — which is what makes this an assertion and
    // not a restatement of the call.
    let alpha = sys.get_workflow(&ids[0]).await.unwrap().unwrap();
    let beta = sys.get_workflow(&ids[1]).await.unwrap().unwrap();
    assert_eq!(alpha.forked_from.as_deref(), Some("wf-alpha"));
    assert_eq!(beta.forked_from.as_deref(), Some("wf-beta"));

    // wf-alpha failed at step 1, so only step 0 replays; wf-beta failed at 3, so 0..=2 do.
    let alpha_steps = sys
        .list_workflow_steps(&ids[0], true, None, None, None)
        .await
        .unwrap();
    let beta_steps = sys
        .list_workflow_steps(&ids[1], true, None, None, None)
        .await
        .unwrap();
    assert_eq!(alpha_steps.len(), 1, "wf-alpha resumes at its own step 1");
    assert_eq!(beta_steps.len(), 3, "wf-beta resumes at its own step 3");
}

/// A message reaches its destination, under the sentinel topic when none is given.
#[tokio::test]
async fn a_message_is_delivered_to_its_destination() {
    let (sys, db) = sysdb().await;
    sys.init_workflow(
        &workflow("wf-dest"),
        None,
        WorkflowIdReusePolicy::ReturnExisting,
    )
    .await
    .unwrap();

    sys.send_messages(
        &[
            Message {
                destination_id: "wf-dest",
                topic: Some("approvals"),
                message: "\"yes\"",
                idempotency_key: None,
            },
            Message {
                destination_id: "wf-dest",
                topic: None,
                message: "\"untopicked\"",
                idempotency_key: None,
            },
        ],
        Some(PORTABLE_JSON),
        None,
        false,
        None,
    )
    .await
    .unwrap();

    let sent = sys.get_all_notifications("wf-dest").await.unwrap();
    assert_eq!(sent.len(), 2);
    let topic_of = |message: &str| {
        sent.iter()
            .find(|n| n.message == message)
            .unwrap_or_else(|| panic!("{message} was not delivered"))
            .topic
            .clone()
    };
    assert_eq!(topic_of("\"yes\"").as_deref(), Some("approvals"));
    assert_eq!(topic_of("\"untopicked\""), None, "read back as no topic");
    // But filed under the sentinel, not NULL: a receiver selects on equality, and nothing equals
    // NULL.
    let stored: Option<String> = sqlx::query_scalar(
        r#"SELECT topic FROM "dbos"."notifications"
           WHERE destination_uuid = 'wf-dest' AND message = '"untopicked"'"#,
    )
    .fetch_one(&db.pool().await)
    .await
    .unwrap();
    assert_eq!(stored.as_deref(), Some(dbos::sysdb::NULL_TOPIC));
}

/// An idempotency key makes a repeated send a no-op.
#[tokio::test]
async fn a_keyed_message_is_delivered_once_however_often_it_is_sent() {
    let (sys, _db) = sysdb().await;
    sys.init_workflow(
        &workflow("wf-once"),
        None,
        WorkflowIdReusePolicy::ReturnExisting,
    )
    .await
    .unwrap();

    let message = Message {
        destination_id: "wf-once",
        topic: Some("t"),
        message: "\"payload\"",
        idempotency_key: Some("order-42"),
    };
    for _ in 0..3 {
        sys.send_message(&message, None, None, false, None)
            .await
            .unwrap();
    }

    assert_eq!(sys.get_all_notifications("wf-once").await.unwrap().len(), 1);
}

/// One key used by two messages is refused rather than silently dropping one.
#[tokio::test]
async fn two_messages_under_one_key_are_refused() {
    let (sys, _db) = sysdb().await;
    sys.init_workflow(
        &workflow("wf-clash"),
        None,
        WorkflowIdReusePolicy::ReturnExisting,
    )
    .await
    .unwrap();

    let result = sys
        .send_messages(
            &[
                Message {
                    destination_id: "wf-clash",
                    topic: None,
                    message: "\"a\"",
                    idempotency_key: Some("same"),
                },
                Message {
                    destination_id: "wf-clash",
                    topic: None,
                    message: "\"b\"",
                    idempotency_key: Some("same"),
                },
            ],
            None,
            None,
            false,
            None,
        )
        .await;
    match result {
        Err(Error::InvalidInput { field, detail }) => {
            assert_eq!(field, "idempotency_key");
            assert!(detail.contains("same"), "should name it, got: {detail}");
        }
        other => panic!("expected the clash to be refused, got {other:?}"),
    }
    assert!(
        sys.get_all_notifications("wf-clash")
            .await
            .unwrap()
            .is_empty()
    );
}

/// Sending from a workflow records a step, and a replay sends nothing more.
#[tokio::test]
async fn a_replayed_send_does_not_send_again() {
    let (sys, _db) = sysdb().await;
    for id in ["wf-sender", "wf-receiver"] {
        sys.init_workflow(&workflow(id), None, WorkflowIdReusePolicy::ReturnExisting)
            .await
            .unwrap();
    }

    let caller = sender("wf-sender", 0);
    let message = Message {
        destination_id: "wf-receiver",
        topic: None,
        // No idempotency key: the step is the only thing preventing a second delivery, which is
        // what this test is about.
        message: "\"hello\"",
        idempotency_key: None,
    };

    sys.send_message(&message, None, Some(caller), false, None)
        .await
        .unwrap();
    sys.send_message(&message, None, Some(caller), false, None)
        .await
        .unwrap();

    assert_eq!(
        sys.get_all_notifications("wf-receiver")
            .await
            .unwrap()
            .len(),
        1,
        "the replay should have found the step recorded and sent nothing"
    );
    let steps = sys
        .list_workflow_steps("wf-sender", true, None, None, None)
        .await
        .unwrap();
    assert_eq!(steps.len(), 1);
    // The name every SDK sharing the database records for a single send, so a step listing reads
    // the same whichever SDK wrote it.
    assert_eq!(steps[0].step_name, "DBOS.send");
}

/// Sending to a workflow that does not exist is refused, and delivers nothing.
#[tokio::test]
async fn sending_to_a_missing_workflow_is_refused() {
    let (sys, _db) = sysdb().await;
    sys.init_workflow(
        &workflow("wf-real"),
        None,
        WorkflowIdReusePolicy::ReturnExisting,
    )
    .await
    .unwrap();

    let result = sys
        .send_messages(
            &[
                Message {
                    destination_id: "wf-real",
                    topic: None,
                    message: "\"a\"",
                    idempotency_key: None,
                },
                Message {
                    destination_id: "wf-ghost",
                    topic: None,
                    message: "\"b\"",
                    idempotency_key: None,
                },
            ],
            None,
            None,
            false,
            None,
        )
        .await;
    assert!(matches!(result, Err(Error::NonExistentWorkflow { .. })));
    assert!(
        sys.get_all_notifications("wf-real")
            .await
            .unwrap()
            .is_empty(),
        "the deliverable message must not have been delivered either"
    );
}

/// **A send from a workflow to a missing workflow records the refusal at its step**, so a replay
/// returns it rather than sending again, even once the destination exists.
#[tokio::test]
async fn a_refused_send_is_recorded_and_replayed() {
    let (sys, _db) = sysdb().await;
    sys.init_workflow(
        &workflow("wf-sender"),
        None,
        WorkflowIdReusePolicy::ReturnExisting,
    )
    .await
    .unwrap();
    let owner = owner_token(&sys, "wf-sender").await;
    let caller = StepCaller {
        workflow_id: "wf-sender",
        step_id: 0,
        codec: &support::TestCodec,
        owner_xid: &owner,
    };
    let message = Message {
        destination_id: "wf-later",
        topic: None,
        message: "\"hello\"",
        idempotency_key: None,
    };

    let refused = sys
        .send_message(&message, None, Some(caller), false, None)
        .await
        .unwrap_err();
    assert!(
        matches!(&refused, Error::NonExistentWorkflow { workflow_ids } if workflow_ids == &["wf-later"]),
        "{refused:?}"
    );
    let step = sys
        .check_step("wf-sender", 0, "DBOS.send")
        .await
        .unwrap()
        .expect("the refusal is recorded at the sender's step");
    let recorded: Error = serde_json::from_value(
        support::TestCodec
            .decode(
                step.error.as_deref().expect("an error is recorded"),
                step.serialization.as_deref(),
            )
            .unwrap(),
    )
    .unwrap();
    assert_eq!(recorded, refused, "the record reads back as the refusal");

    // The destination exists now, but the replay returns the recorded refusal and sends nothing.
    sys.init_workflow(
        &workflow("wf-later"),
        None,
        WorkflowIdReusePolicy::ReturnExisting,
    )
    .await
    .unwrap();
    let replayed = sys
        .send_message(&message, None, Some(caller), false, None)
        .await
        .unwrap_err();
    assert_eq!(replayed, refused);
    assert!(
        sys.get_all_notifications("wf-later")
            .await
            .unwrap()
            .is_empty(),
        "the replay sent nothing"
    );
}

/// **A replayed send whose recorded failure this build cannot read answers with that failure**,
/// as any step's unreadable record does, rather than as a signal:
/// every replay reads the same row, so a workflow that returns it ends `ERROR` instead of waiting
/// on a recovery that would fail the same way.
#[tokio::test]
async fn a_replayed_send_whose_record_cannot_be_read_answers_with_that() {
    let (sys, _db) = sysdb().await;
    sys.init_workflow(
        &workflow("wf-unreadable-sender"),
        None,
        WorkflowIdReusePolicy::ReturnExisting,
    )
    .await
    .unwrap();
    let owner = owner_token(&sys, "wf-unreadable-sender").await;
    let now = Timestamp::now();
    sys.record_step(
        "wf-unreadable-sender",
        0,
        "DBOS.send",
        Outcome::Error("\"recorded elsewhere\""),
        Some("no-such-format"),
        Some(StepTiming {
            started_at: now,
            completed_at: now,
        }),
        &owner,
    )
    .await
    .unwrap();
    let caller = StepCaller {
        workflow_id: "wf-unreadable-sender",
        step_id: 0,
        codec: &support::TestCodec,
        owner_xid: &owner,
    };
    let message = Message {
        destination_id: "wf-unreadable-sender",
        topic: None,
        message: "\"hello\"",
        idempotency_key: None,
    };

    let replayed = sys
        .send_message(&message, None, Some(caller), false, None)
        .await
        .unwrap_err();
    assert!(
        matches!(&replayed, Error::UnknownSerialization { name } if name == "no-such-format"),
        "{replayed:?}"
    );
    assert!(
        sys.get_all_notifications("wf-unreadable-sender")
            .await
            .unwrap()
            .is_empty(),
        "the replay sent nothing"
    );
}

/// **A send that meets a database failure returns it and records nothing**, from a workflow or from
/// outside one. Only a missing destination is recorded. A replay sends the message.
///
/// The failure is a statement timeout, SQLSTATE 57014, injected inside the send's transaction
/// before the insert.
#[tokio::test]
async fn a_send_whose_work_fails_records_nothing() {
    let (sys, _db) = sysdb().await;
    let sender_id = format!("wf-failed-sender-{}", uuid::Uuid::new_v4());
    let destination_id = format!("wf-failed-destination-{}", uuid::Uuid::new_v4());
    for id in [&sender_id, &destination_id] {
        sys.init_workflow(&workflow(id), None, WorkflowIdReusePolicy::ReturnExisting)
            .await
            .unwrap();
    }
    let owner = owner_token(&sys, &sender_id).await;
    let caller = StepCaller {
        workflow_id: &sender_id,
        step_id: 0,
        codec: &support::TestCodec,
        owner_xid: &owner,
    };
    let message = Message {
        destination_id: &destination_id,
        topic: None,
        message: "\"hello\"",
        idempotency_key: None,
    };
    let timeout = || {
        Error::Backend(BackendError {
            message: "injected: canceling statement due to statement timeout".to_owned(),
            sqlstate: Some("57014".to_owned()),
            kind: BackendErrorKind::Other,
        })
    };

    // Outside a workflow there is no step to record at: the failure comes back, and nothing more.
    let failing = dbos::__test_hooks::fail_once(
        dbos::__test_hooks::points::SEND_MESSAGES,
        &destination_id,
        timeout(),
    );
    let outside = sys
        .send_message(&message, None, None, false, None)
        .await
        .unwrap_err();
    assert_eq!(outside, timeout());
    assert_eq!(failing.fired(), 1);
    drop(failing);

    let failing = dbos::__test_hooks::fail_once(
        dbos::__test_hooks::points::SEND_MESSAGES,
        &destination_id,
        timeout(),
    );
    let failed = sys
        .send_messages(&[message], None, Some(caller), false, None)
        .await
        .unwrap_err();
    assert_eq!(failed, timeout());
    assert_eq!(failing.fired(), 1);
    drop(failing);
    assert!(!is_recorded(&sys, &sender_id, 0).await);

    sys.send_messages(&[message], None, Some(caller), false, None)
        .await
        .unwrap();
    assert_eq!(
        sys.get_all_notifications(&destination_id)
            .await
            .unwrap()
            .len(),
        1,
        "the replay sent the message"
    );
}

/// With `send_to_forks`, a message reaches every workflow forked from its destination.
#[tokio::test]
async fn a_message_can_follow_a_workflow_to_its_forks() {
    let (sys, _db) = sysdb().await;
    sys.init_workflow(
        &workflow("wf-root"),
        None,
        WorkflowIdReusePolicy::ReturnExisting,
    )
    .await
    .unwrap();

    // A fork, and a fork of that fork: the walk must reach both.
    let child = sys
        .fork_workflows(&[Fork::new("wf-root")], &ForkOptions::default(), None)
        .await
        .unwrap()
        .remove(0);
    let grandchild = sys
        .fork_workflows(&[Fork::new(&child)], &ForkOptions::default(), None)
        .await
        .unwrap()
        .remove(0);

    sys.send_message(
        &Message {
            destination_id: "wf-root",
            topic: Some("t"),
            message: "\"broadcast\"",
            idempotency_key: Some("key"),
        },
        None,
        None,
        true,
        None,
    )
    .await
    .unwrap();

    for id in ["wf-root", &child, &grandchild] {
        assert_eq!(
            sys.get_all_notifications(id).await.unwrap().len(),
            1,
            "{id} should have received the broadcast"
        );
    }

    // Without the flag, only the destination hears it.
    sys.send_message(
        &Message {
            destination_id: "wf-root",
            topic: Some("t"),
            message: "\"direct\"",
            idempotency_key: Some("key2"),
        },
        None,
        None,
        false,
        None,
    )
    .await
    .unwrap();
    assert_eq!(sys.get_all_notifications("wf-root").await.unwrap().len(), 2);
    assert_eq!(sys.get_all_notifications(&child).await.unwrap().len(), 1);

    // **Without an idempotency key the fan-out must still reach every fork.** The row id is
    // derived per recipient on both branches, and it has to be: the insert ends
    // `ON CONFLICT (message_uuid) DO NOTHING`, so one id shared by the destination and its forks
    // would collide with itself and deliver to the destination alone — silently, because a
    // discarded row is not an error. Every send above names a key, so this one must not.
    sys.send_message(
        &Message {
            destination_id: "wf-root",
            topic: Some("t"),
            message: "\"unkeyed\"",
            idempotency_key: None,
        },
        None,
        None,
        true,
        None,
    )
    .await
    .unwrap();
    for (id, expected) in [
        ("wf-root", 3),
        (child.as_str(), 2),
        (grandchild.as_str(), 2),
    ] {
        assert_eq!(
            sys.get_all_notifications(id).await.unwrap().len(),
            expected,
            "{id} should have received the unkeyed broadcast"
        );
    }
}

/// An empty batch still records its step, so a replay stays a replay.
///
/// The workflow spent a step id on the call. Leaving it unoccupied would make the replay re-run
/// the send — and a message list that came out empty once and non-empty the next time would then
/// be delivered for real, which is the one thing the step is there to prevent.
#[tokio::test]
async fn sending_no_messages_still_records_the_step() {
    let (sys, _db) = sysdb().await;
    sys.init_workflow(
        &workflow("wf-empty"),
        None,
        WorkflowIdReusePolicy::ReturnExisting,
    )
    .await
    .unwrap();

    sys.send_messages(&[], None, Some(sender("wf-empty", 0)), false, None)
        .await
        .unwrap();

    let steps = sys
        .list_workflow_steps("wf-empty", true, None, None, None)
        .await
        .unwrap();
    assert_eq!(steps.len(), 1, "the step id must not be left unoccupied");
    assert_eq!(steps[0].step_id, 0);
    // A single send carries exactly one message, so an empty batch came from the bulk API.
    assert_eq!(steps[0].step_name, "DBOS.sendBulk");

    // And it replays: a second call finds the step and does not record a second one.
    sys.send_messages(&[], None, Some(sender("wf-empty", 0)), false, None)
        .await
        .unwrap();
    assert_eq!(
        sys.list_workflow_steps("wf-empty", true, None, None, None)
            .await
            .unwrap()
            .len(),
        1
    );

    // With no step to record either, there is nothing to do and nothing is written.
    sys.send_messages(&[], None, None, false, None)
        .await
        .unwrap();
    assert_eq!(
        sys.list_workflow_steps("wf-empty", true, None, None, None)
            .await
            .unwrap()
            .len(),
        1
    );
}

/// A batch records the bulk step name, a single message the plain one.
///
/// The size does not enter into it: a batch of one records `DBOS.sendBulk`, because the caller
/// reached for the batch API.
#[tokio::test]
async fn the_recorded_step_name_follows_the_surface_not_the_size() {
    let (sys, _db) = sysdb().await;
    for id in ["wf-namer", "wf-a", "wf-b"] {
        sys.init_workflow(&workflow(id), None, WorkflowIdReusePolicy::ReturnExisting)
            .await
            .unwrap();
    }
    let to = |destination_id| Message {
        destination_id,
        topic: None,
        message: "\"m\"",
        idempotency_key: None,
    };

    sys.send_message(&to("wf-a"), None, Some(sender("wf-namer", 0)), false, None)
        .await
        .unwrap();
    // One message, but reached through the batch API.
    sys.send_messages(
        &[to("wf-b")],
        None,
        Some(sender("wf-namer", 1)),
        false,
        None,
    )
    .await
    .unwrap();
    sys.send_messages(
        &[to("wf-a"), to("wf-b")],
        None,
        Some(sender("wf-namer", 2)),
        false,
        None,
    )
    .await
    .unwrap();

    let steps = sys
        .list_workflow_steps("wf-namer", true, None, None, None)
        .await
        .unwrap();
    assert_eq!(
        steps
            .iter()
            .map(|s| (s.step_id, s.step_name.as_str()))
            .collect::<Vec<_>>(),
        [(0, "DBOS.send"), (1, "DBOS.sendBulk"), (2, "DBOS.sendBulk")],
        "the name is the surface the caller reached for, and a batch of one is still a batch",
    );
}

/// Outside a workflow with no key, nothing makes a repeated send idempotent — and that is the
/// point of the other two mechanisms.
///
/// The contrast worth pinning: the same call that delivers once inside a workflow, or once with
/// an idempotency key, delivers every time without either.
#[tokio::test]
async fn an_unprotected_send_outside_a_workflow_delivers_every_time() {
    let (sys, _db) = sysdb().await;
    sys.init_workflow(
        &workflow("wf-unprotected"),
        None,
        WorkflowIdReusePolicy::ReturnExisting,
    )
    .await
    .unwrap();

    let message = Message {
        destination_id: "wf-unprotected",
        topic: None,
        message: "\"again\"",
        idempotency_key: None,
    };
    for _ in 0..3 {
        sys.send_message(&message, None, None, false, None)
            .await
            .unwrap();
    }

    assert_eq!(
        sys.get_all_notifications("wf-unprotected")
            .await
            .unwrap()
            .len(),
        3,
        "no step and no key means no idempotency"
    );
}

/// A replay that reached for a different send API is caught, rather than sending a second time.
///
/// The step name is the *surface*, so a workflow that sent one way and replays sending the other is
/// asking for a step that does not match what it recorded. That is nondeterminism in the workflow,
/// and being told about it is better than the alternative — a replay that silently delivers again
/// because it looked like a different step.
///
/// **A changed batch *size* is not caught, and that is deliberate.** Inferring the name from the
/// count would give sends an argument-level determinism check no other step in the crate has. A
/// replay whose batch grew finds its recorded step and delivers nothing, exactly as a step whose
/// arguments changed does everywhere else.
#[tokio::test]
async fn a_replay_that_changed_its_send_surface_is_refused() {
    let (sys, _db) = sysdb().await;
    for id in ["wf-varying", "wf-x", "wf-y"] {
        sys.init_workflow(&workflow(id), None, WorkflowIdReusePolicy::ReturnExisting)
            .await
            .unwrap();
    }
    let to = |destination_id| Message {
        destination_id,
        topic: None,
        message: "\"m\"",
        idempotency_key: None,
    };

    // The original run sends one message, recording `DBOS.send`.
    sys.send_message(
        &to("wf-x"),
        None,
        Some(sender("wf-varying", 0)),
        false,
        None,
    )
    .await
    .unwrap();

    // The replay sends two, which would record `DBOS.sendBulk` at the same step id.
    let result = sys
        .send_messages(
            &[to("wf-x"), to("wf-y")],
            None,
            Some(sender("wf-varying", 0)),
            false,
            None,
        )
        .await;
    match result {
        Err(Error::UnexpectedStep {
            step_id,
            expected,
            recorded,
            ..
        }) => {
            assert_eq!(step_id, 0);
            assert_eq!(expected, "DBOS.sendBulk");
            assert_eq!(recorded, "DBOS.send");
        }
        other => panic!("expected the changed batch to be caught, got {other:?}"),
    }

    // And nothing extra was delivered.
    assert_eq!(sys.get_all_notifications("wf-x").await.unwrap().len(), 1);
    assert!(sys.get_all_notifications("wf-y").await.unwrap().is_empty());
}

/// A run of values reads back with the producer's status, from one snapshot.
#[tokio::test]
async fn a_stream_offset_reads_back_with_its_producers_status() {
    let (sys, _db) = sysdb().await;
    sys.init_workflow(
        &workflow("wf-stream"),
        None,
        WorkflowIdReusePolicy::ReturnExisting,
    )
    .await
    .unwrap();
    sys.write_stream(
        support::step_caller("wf-stream", 0, &owner_token(&sys, "wf-stream").await),
        "progress",
        "\"a\"",
        Some(PORTABLE_JSON),
        WrittenBy::Workflow,
    )
    .await
    .unwrap();

    let read = sys
        .read_stream_values("wf-stream", "progress", 0, 10)
        .await
        .unwrap();
    assert_eq!(read.status, WorkflowState::Pending);
    assert_eq!(
        read.values,
        [EncodedValue {
            value: "\"a\"".to_owned(),
            serialization: Some(PORTABLE_JSON.to_owned()),
        }]
    );
}

/// Nothing at the offset still reports the status, which is what a reader waits on.
///
/// The `LEFT JOIN` is what makes this possible: a reader that got no row at all could not tell
/// "not written yet" from "no such workflow", and those are the two answers it has to act on
/// differently.
#[tokio::test]
async fn an_empty_offset_still_reports_whether_the_producer_is_running() {
    let (sys, _db) = sysdb().await;
    sys.init_workflow(
        &workflow("wf-stream"),
        None,
        WorkflowIdReusePolicy::ReturnExisting,
    )
    .await
    .unwrap();

    // Nothing written at all, and no such key either — both are simply empty offsets.
    for (key, offset) in [("progress", 0), ("never-written", 0), ("progress", 7)] {
        let read = sys
            .read_stream_values("wf-stream", key, offset, 10)
            .await
            .unwrap();
        assert!(read.values.is_empty(), "key {key} offset {offset}");
        assert_eq!(read.status, WorkflowState::Pending);
    }

    // And the status is the *current* one, so a reader sees the producer stop.
    sys.record_workflow_outcome(
        "wf-stream",
        Outcome::Output(Some("\"done\"")),
        &owner_token(&sys, "wf-stream").await,
    )
    .await
    .unwrap();
    let read = sys
        .read_stream_values("wf-stream", "progress", 0, 10)
        .await
        .unwrap();
    assert_eq!(read.status, WorkflowState::Success);
    assert!(read.values.is_empty());
}

/// A stream nobody can write to is an error, not an empty stream.
#[tokio::test]
async fn reading_a_stream_of_a_missing_workflow_is_refused() {
    let (sys, _db) = sysdb().await;
    let err = sys
        .read_stream_values("wf-nobody", "progress", 0, 10)
        .await
        .expect_err("there is no workflow to wait on");
    assert!(
        matches!(err, Error::NonExistentWorkflow { ref workflow_ids }
            if workflow_ids == &["wf-nobody".to_owned()]),
        "unexpected error: {err:?}",
    );
}

/// The closing sentinel comes back as a value; recognising it is the loop's job, not this layer's.
#[tokio::test]
async fn a_closed_stream_reports_its_sentinel_like_any_other_value() {
    let (sys, _db) = sysdb().await;
    sys.init_workflow(
        &workflow("wf-stream"),
        None,
        WorkflowIdReusePolicy::ReturnExisting,
    )
    .await
    .unwrap();
    sys.write_stream(
        support::step_caller("wf-stream", 0, &owner_token(&sys, "wf-stream").await),
        "progress",
        "\"a\"",
        Some(PORTABLE_JSON),
        WrittenBy::Workflow,
    )
    .await
    .unwrap();
    sys.close_stream(
        support::step_caller("wf-stream", 1, &owner_token(&sys, "wf-stream").await),
        "progress",
        WrittenBy::Workflow,
    )
    .await
    .unwrap();

    assert_eq!(
        sys.read_stream_values("wf-stream", "progress", 1, 10)
            .await
            .unwrap()
            .values,
        [EncodedValue {
            value: dbos::sysdb::STREAM_CLOSED.to_owned(),
            serialization: Some(PORTABLE_JSON.to_owned()),
        }],
        "the sentinel is a value at an offset like any other",
    );
    // And it is the last one: nothing follows a close.
    assert!(
        sys.read_stream_values("wf-stream", "progress", 2, 10)
            .await
            .unwrap()
            .values
            .is_empty(),
    );
}

/// A page is the run of values from its offset, at most `limit` long, and pages tile the stream.
///
/// Read in pages of two, the stream comes back whole and in order — the close included, since
/// recognising it is the reader's job — and a page past the end is empty.
#[tokio::test]
async fn the_pages_of_a_stream_read_back_as_the_stream() {
    let (sys, _db) = sysdb().await;
    sys.init_workflow(
        &workflow("wf-stream"),
        None,
        WorkflowIdReusePolicy::ReturnExisting,
    )
    .await
    .unwrap();
    for (step_id, value) in [(0, "\"a\""), (1, "\"b\""), (2, "\"c\"")] {
        sys.write_stream(
            support::step_caller("wf-stream", step_id, &owner_token(&sys, "wf-stream").await),
            "progress",
            value,
            Some(PORTABLE_JSON),
            WrittenBy::Workflow,
        )
        .await
        .unwrap();
    }
    sys.close_stream(
        support::step_caller("wf-stream", 3, &owner_token(&sys, "wf-stream").await),
        "progress",
        WrittenBy::Workflow,
    )
    .await
    .unwrap();

    let mut read = Vec::new();
    let mut offset = 0;
    loop {
        let page = sys
            .read_stream_values("wf-stream", "progress", offset, 2)
            .await
            .unwrap()
            .values;
        assert!(page.len() <= 2, "a page is at most its limit");
        if page.is_empty() {
            break;
        }
        offset += i32::try_from(page.len()).unwrap();
        read.extend(page.into_iter().map(|v| v.value));
    }
    assert_eq!(
        read,
        ["\"a\"", "\"b\"", "\"c\"", dbos::sysdb::STREAM_CLOSED]
    );
}

/// A page of fewer than one value is refused rather than read as some other size.
#[tokio::test]
async fn a_stream_page_below_one_is_refused() {
    let (sys, _db) = sysdb().await;
    finished_stream_writer(&sys, "wf-stream", &["\"a\""], false).await;

    for limit in [0, -1] {
        match sys
            .read_stream_values("wf-stream", "progress", 0, limit)
            .await
        {
            Err(Error::InvalidInput { field, .. }) => assert_eq!(field, "limit"),
            other => panic!("limit {limit} was not refused: {other:?}"),
        }
    }
}

/// A blocking read returns what is already there without waiting, the run after it included.
#[tokio::test]
async fn awaiting_a_written_offset_returns_at_once() {
    let (sys, _db) = sysdb().await;
    finished_stream_writer(&sys, "wf-ready", &["\"a\"", "\"b\""], false).await;

    let awaited = tokio::time::timeout(
        RECHECK,
        sys.await_stream_values(
            "wf-ready",
            "progress",
            0,
            10,
            None,
            std::time::Duration::from_secs(60),
        ),
    )
    .await
    .expect("a written offset should not wait")
    .unwrap();
    let AwaitedStream::Values(values) = awaited else {
        panic!("expected values, got {awaited:?}");
    };
    assert_eq!(
        values.iter().map(|v| v.value.as_str()).collect::<Vec<_>>(),
        ["\"a\"", "\"b\""]
    );
}

/// A finished producer with nothing at the offset ends the stream rather than waiting for it.
///
/// The polling interval is the whole timeout here: ending must not take a wait at all once the
/// status is terminal, beyond the one more look it is owed.
#[tokio::test]
async fn awaiting_past_a_finished_producer_ends_the_stream() {
    let (sys, _db) = sysdb().await;
    finished_stream_writer(&sys, "wf-done", &["\"a\""], false).await;

    let awaited = tokio::time::timeout(
        RECHECK,
        sys.await_stream_values(
            "wf-done",
            "progress",
            1,
            10,
            None,
            std::time::Duration::from_secs(60),
        ),
    )
    .await
    .expect("a finished producer should end the stream without waiting")
    .unwrap();
    assert_eq!(awaited, AwaitedStream::Ended);
}

/// A running producer with nothing at the offset times out at the deadline, and not before.
#[tokio::test]
async fn awaiting_a_running_producer_times_out_at_the_deadline() {
    let (sys, _db) = sysdb().await;
    sys.init_workflow(
        &workflow("wf-slow"),
        None,
        WorkflowIdReusePolicy::ReturnExisting,
    )
    .await
    .unwrap();

    let wait = std::time::Duration::from_millis(300);
    let deadline = Timestamp::now().checked_add(wait).unwrap();
    let awaited = sys
        .await_stream_values(
            "wf-slow",
            "progress",
            0,
            10,
            Some(deadline),
            std::time::Duration::from_millis(50),
        )
        .await
        .unwrap();
    assert_eq!(awaited, AwaitedStream::TimedOut);
    // On the clock the deadline was set on. It counts whole milliseconds, so an `Instant` started
    // beside it can measure slightly less than the wait.
    assert!(Timestamp::now() >= deadline, "timed out early");
}

/// A value written while a reader waits wakes it, well inside its polling interval.
///
/// The interval is a minute and the wait is allowed five seconds, so only the writer's notification
/// can end it in time. Postgres only: CockroachDB has no listener, and every other stream test there
/// covers the polling path.
#[tokio::test]
async fn a_write_wakes_a_waiting_read() {
    let db = test_database().await;
    if skip_without_listen_notify(&db) {
        return;
    }
    let sys = std::sync::Arc::new(listening(db.pool().await).await);
    sys.init_workflow(
        &workflow("wf-live"),
        None,
        WorkflowIdReusePolicy::ReturnExisting,
    )
    .await
    .unwrap();

    let reader = {
        let sys = std::sync::Arc::clone(&sys);
        tokio::spawn(async move {
            sys.await_stream_values(
                "wf-live",
                "progress",
                0,
                10,
                None,
                std::time::Duration::from_secs(60),
            )
            .await
        })
    };
    tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    sys.write_stream(
        support::step_caller("wf-live", 0, &owner_token(&*sys, "wf-live").await),
        "progress",
        "\"late\"",
        Some(PORTABLE_JSON),
        WrittenBy::Workflow,
    )
    .await
    .unwrap();

    let awaited = tokio::time::timeout(std::time::Duration::from_secs(5), reader)
        .await
        .expect("the write never woke the waiting read")
        .unwrap()
        .unwrap();
    let AwaitedStream::Values(values) = awaited else {
        panic!("expected the value, got {awaited:?}");
    };
    assert_eq!(values[0].value, "\"late\"");
}

/// Every value at offsets `0..`, until the first empty one, as stored.
async fn stream_values(sys: &PostgresSystemDatabase, workflow_id: &str, key: &str) -> Vec<String> {
    sys.read_stream_values(workflow_id, key, 0, 1000)
        .await
        .unwrap()
        .values
        .into_iter()
        .map(|v| v.value)
        .collect()
}

/// A workflow that wrote `values` to `progress`, one step each, closed it if asked, and finished.
async fn finished_stream_writer(
    sys: &PostgresSystemDatabase,
    workflow_id: &str,
    values: &[&str],
    close: bool,
) {
    sys.init_workflow(
        &workflow(workflow_id),
        None,
        WorkflowIdReusePolicy::ReturnExisting,
    )
    .await
    .unwrap();
    for (step_id, value) in (0..).zip(values) {
        sys.write_stream(
            support::step_caller(workflow_id, step_id, &owner_token(sys, workflow_id).await),
            "progress",
            value,
            Some(PORTABLE_JSON),
            WrittenBy::Workflow,
        )
        .await
        .unwrap();
    }
    if close {
        let step_id = i32::try_from(values.len()).unwrap();
        sys.close_stream(
            support::step_caller(workflow_id, step_id, &owner_token(sys, workflow_id).await),
            "progress",
            WrittenBy::Workflow,
        )
        .await
        .unwrap();
    }
    sys.record_workflow_outcome(
        workflow_id,
        Outcome::Output(None),
        &owner_token(sys, workflow_id).await,
    )
    .await
    .unwrap();
}

/// **A rewind keeps every stream entry, and the re-run appends after them.**
///
/// An offset is an address a reader may already hold, so the entries the discarded steps wrote
/// stay where they are. The re-run's writes, at the same steps, land at the next offsets.
#[tokio::test]
async fn a_rewind_keeps_stream_entries_and_the_rerun_appends_after_them() {
    let (sys, db) = sysdb().await;
    finished_stream_writer(&sys, "wf-rewind-stream", &["\"a\"", "\"b\""], false).await;

    sys.rewind_workflows(
        &[Rewind {
            workflow_id: "wf-rewind-stream",
            start_step: 0,
        }],
        &RewindOptions::default(),
        None,
    )
    .await
    .unwrap();
    assert_eq!(
        stream_values(&sys, "wf-rewind-stream", "progress").await,
        ["\"a\"", "\"b\""],
        "the rewind removed entries"
    );

    // The re-run, once claimed, writes at steps 0 and 1 again, whose checkpoints the rewind
    // deleted.
    claim_as(&db, "wf-rewind-stream", "rerun").await;
    for (step_id, value) in [(0, "\"a2\""), (1, "\"b2\"")] {
        sys.write_stream(
            support::step_caller("wf-rewind-stream", step_id, "rerun"),
            "progress",
            value,
            Some(PORTABLE_JSON),
            WrittenBy::Workflow,
        )
        .await
        .unwrap();
    }
    assert_eq!(
        stream_values(&sys, "wf-rewind-stream", "progress").await,
        ["\"a\"", "\"b\"", "\"a2\"", "\"b2\""],
        "the re-run appends at offsets 2 and 3"
    );
}

/// **A rewind past a stream's close reopens it**, and the re-run's entry follows the old one.
#[tokio::test]
async fn a_rewind_past_a_close_reopens_the_stream() {
    let (sys, db) = sysdb().await;
    finished_stream_writer(&sys, "wf-reopened", &["\"a\""], true).await;
    assert_eq!(
        stream_values(&sys, "wf-reopened", "progress").await,
        ["\"a\"", dbos::sysdb::STREAM_CLOSED],
    );

    sys.rewind_workflows(
        &[Rewind {
            workflow_id: "wf-reopened",
            start_step: 0,
        }],
        &RewindOptions::default(),
        None,
    )
    .await
    .unwrap();
    assert_eq!(
        stream_values(&sys, "wf-reopened", "progress").await,
        ["\"a\""],
        "the close is gone and the entry is kept"
    );

    claim_as(&db, "wf-reopened", "rerun").await;
    sys.write_stream(
        support::step_caller("wf-reopened", 0, "rerun"),
        "progress",
        "\"a2\"",
        Some(PORTABLE_JSON),
        WrittenBy::Workflow,
    )
    .await
    .unwrap();
    assert_eq!(
        stream_values(&sys, "wf-reopened", "progress").await,
        ["\"a\"", "\"a2\""],
    );
}

/// **A cut above a stream's close leaves the close where it is.**
#[tokio::test]
async fn a_rewind_above_a_close_keeps_it() {
    let (sys, _db) = sysdb().await;
    finished_stream_writer(&sys, "wf-still-closed", &["\"a\""], true).await;

    // The close is step 1, so a cut at 2 is above it.
    sys.rewind_workflows(
        &[Rewind {
            workflow_id: "wf-still-closed",
            start_step: 2,
        }],
        &RewindOptions::default(),
        None,
    )
    .await
    .unwrap();
    assert_eq!(
        stream_values(&sys, "wf-still-closed", "progress").await,
        ["\"a\"", dbos::sysdb::STREAM_CLOSED],
    );
}

/// **A value that looks like the close under another serialization is not a close**, and a rewind
/// keeps it.
#[tokio::test]
async fn a_rewind_deletes_only_a_close_labelled_as_one() {
    let (sys, _db) = sysdb().await;
    sys.init_workflow(
        &workflow("wf-lookalike"),
        None,
        WorkflowIdReusePolicy::ReturnExisting,
    )
    .await
    .unwrap();
    sys.write_stream(
        support::step_caller("wf-lookalike", 0, &owner_token(&sys, "wf-lookalike").await),
        "progress",
        dbos::sysdb::STREAM_CLOSED,
        Some("some_other_json"),
        WrittenBy::Workflow,
    )
    .await
    .unwrap();
    sys.record_workflow_outcome(
        "wf-lookalike",
        Outcome::Output(None),
        &owner_token(&sys, "wf-lookalike").await,
    )
    .await
    .unwrap();

    sys.rewind_workflows(
        &[Rewind {
            workflow_id: "wf-lookalike",
            start_step: 0,
        }],
        &RewindOptions::default(),
        None,
    )
    .await
    .unwrap();
    assert_eq!(
        stream_values(&sys, "wf-lookalike", "progress").await,
        [dbos::sysdb::STREAM_CLOSED],
    );
}

/// **An empty option is refused rather than written**, and nothing changes.
///
/// An empty version would replace the workflow's own with one no executor runs.
#[tokio::test]
async fn a_rewind_refuses_an_empty_option() {
    let (sys, _db) = sysdb().await;
    finished_stream_writer(&sys, "wf-empty-option", &[], false).await;

    let refused = sys
        .rewind_workflows(
            &[Rewind {
                workflow_id: "wf-empty-option",
                start_step: 0,
            }],
            &RewindOptions {
                application_version: Some(""),
                ..RewindOptions::default()
            },
            None,
        )
        .await
        .unwrap_err();
    assert!(
        matches!(&refused, Error::InvalidInput { field, .. } if field == "application_version"),
        "{refused:?}"
    );
    let refused = sys
        .rewind_workflows(
            &[Rewind {
                workflow_id: "wf-empty-option",
                start_step: -1,
            }],
            &RewindOptions::default(),
            None,
        )
        .await
        .unwrap_err();
    assert!(
        matches!(&refused, Error::InvalidInput { field, .. } if field == "start_step"),
        "{refused:?}"
    );
    assert_eq!(
        sys.get_workflow("wf-empty-option")
            .await
            .unwrap()
            .unwrap()
            .status,
        WorkflowState::Success
    );
}

/// **A rewind that waits on another's lock of the workflow reads the status it left.**
///
/// The rival stands in for a second rewind of the same workflow, part-way through its
/// transaction: it holds the row, and commits the `ENQUEUED` a rewind leaves. A rewind that read
/// the status without the lock would pass its check on the stale `SUCCESS`, and its guarded
/// re-enqueue would then match nothing: `RewindInterrupted`. Locked, it waits, reads `ENQUEUED`,
/// and is refused for it.
#[tokio::test]
async fn a_rewind_waits_for_a_concurrent_one_and_is_refused() {
    let db = test_database().await;
    if skip_without_lock_waits(&db) {
        return;
    }
    let pool = db.pool().await;
    let sys = std::sync::Arc::new(PostgresSystemDatabase::from_pool(
        pool.clone(),
        &Settings::default(),
    ));
    let id = "wf-rewound-twice";
    finished_stream_writer(&sys, id, &[], false).await;

    let mut rival = pool.begin().await.unwrap();
    sqlx::query("SELECT status FROM dbos.workflow_status WHERE workflow_uuid = $1 FOR UPDATE")
        .bind(id)
        .execute(&mut *rival)
        .await
        .unwrap();

    let rewinding = {
        let sys = std::sync::Arc::clone(&sys);
        tokio::spawn(async move {
            sys.rewind_workflows(
                &[Rewind {
                    workflow_id: id,
                    start_step: 0,
                }],
                &RewindOptions::default(),
                None,
            )
            .await
        })
    };
    let mut waiting = false;
    for _ in 0..200 {
        let waits: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM pg_stat_activity \
             WHERE datname = current_database() AND wait_event_type = 'Lock'",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        if waits > 0 {
            waiting = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    assert!(waiting, "the rewind never waited on the rival's lock");

    sqlx::query("UPDATE dbos.workflow_status SET status = 'ENQUEUED' WHERE workflow_uuid = $1")
        .bind(id)
        .execute(&mut *rival)
        .await
        .unwrap();
    rival.commit().await.unwrap();

    let err = rewinding.await.unwrap().unwrap_err();
    let Error::WorkflowNotRewindable { status, .. } = err else {
        panic!("expected WorkflowNotRewindable, got {err:?}");
    };
    assert_eq!(status, "ENQUEUED");
}

/// A read waiting at a cap of one does not hold its permit across the calls around it.
///
/// The loop is above this layer, so unlike `recv` and `get_event` the permit is taken and released
/// inside a single call — but the property that matters is the same: a reader parked between
/// offsets must not be holding one.
#[tokio::test]
async fn capped_stream_reads_do_not_block_each_other() {
    let db = test_database().await;
    let sys = std::sync::Arc::new(PostgresSystemDatabase::from_pool(
        db.pool().await,
        &Settings {
            polling_concurrency: PollingConcurrency::AtMost(std::num::NonZeroU32::MIN),
            ..Settings::default()
        },
    ));
    sys.init_workflow(
        &workflow("wf-stream"),
        None,
        WorkflowIdReusePolicy::ReturnExisting,
    )
    .await
    .unwrap();
    sys.write_stream(
        support::step_caller("wf-stream", 0, &owner_token(&*sys, "wf-stream").await),
        "progress",
        "\"a\"",
        None,
        WrittenBy::Workflow,
    )
    .await
    .unwrap();

    let readers: Vec<_> = (0..8)
        .map(|_| {
            let sys = std::sync::Arc::clone(&sys);
            tokio::spawn(async move { sys.read_stream_values("wf-stream", "progress", 0, 1).await })
        })
        .collect();
    for reader in readers {
        let read = tokio::time::timeout(RECHECK * 20, reader)
            .await
            .expect("a reader starved behind the polling cap")
            .unwrap()
            .unwrap();
        assert_eq!(read.values[0].value, "\"a\"");
    }
}

/// Stream entries land at consecutive offsets, in the order they were written.
#[tokio::test]
async fn stream_writes_are_appended_in_order() {
    let (sys, _db) = sysdb().await;
    sys.init_workflow(
        &workflow("wf-stream"),
        None,
        WorkflowIdReusePolicy::ReturnExisting,
    )
    .await
    .unwrap();

    for (step_id, value) in [(0, "\"a\""), (1, "\"b\""), (2, "\"c\"")] {
        sys.write_stream(
            support::step_caller("wf-stream", step_id, &owner_token(&sys, "wf-stream").await),
            "progress",
            value,
            Some(PORTABLE_JSON),
            WrittenBy::Workflow,
        )
        .await
        .unwrap();
    }

    let entries = sys.get_all_stream_entries("wf-stream").await.unwrap();
    assert_eq!(
        entries
            .iter()
            .map(|e| (e.offset, e.value.as_str()))
            .collect::<Vec<_>>(),
        [(0, "\"a\""), (1, "\"b\""), (2, "\"c\"")],
    );
    // Two keys are independent streams, each numbered from zero.
    sys.write_stream(
        support::step_caller("wf-stream", 3, &owner_token(&sys, "wf-stream").await),
        "other",
        "\"z\"",
        None,
        WrittenBy::Workflow,
    )
    .await
    .unwrap();
    let other = sys.get_all_stream_entries("wf-stream").await.unwrap();
    let zero_offsets = other.iter().filter(|e| e.offset == 0).count();
    assert_eq!(zero_offsets, 2, "each key numbers its own entries");
}

/// A workflow-level write is a step, so a replay appends nothing.
#[tokio::test]
async fn a_replayed_stream_write_does_not_append_again() {
    let (sys, _db) = sysdb().await;
    sys.init_workflow(
        &workflow("wf-replay"),
        None,
        WorkflowIdReusePolicy::ReturnExisting,
    )
    .await
    .unwrap();

    for _ in 0..3 {
        sys.write_stream(
            support::step_caller("wf-replay", 0, &owner_token(&sys, "wf-replay").await),
            "k",
            "\"once\"",
            None,
            WrittenBy::Workflow,
        )
        .await
        .unwrap();
    }

    assert_eq!(
        sys.get_all_stream_entries("wf-replay").await.unwrap().len(),
        1
    );
    let steps = sys
        .list_workflow_steps("wf-replay", true, None, None, None)
        .await
        .unwrap();
    assert_eq!(steps.len(), 1);
    assert_eq!(steps[0].step_name, "DBOS.writeStream");
}

/// A write from inside a step records no step of its own, so it appends every time.
///
/// That is the difference between the two writers, and it is deliberate: the enclosing step is
/// the durable unit, so a step that reruns rewrites its entries rather than replaying them.
#[tokio::test]
async fn a_write_from_inside_a_step_records_nothing_of_its_own() {
    let (sys, _db) = sysdb().await;
    sys.init_workflow(
        &workflow("wf-instep"),
        None,
        WorkflowIdReusePolicy::ReturnExisting,
    )
    .await
    .unwrap();

    for _ in 0..3 {
        sys.write_stream(
            support::step_caller("wf-instep", 0, &owner_token(&sys, "wf-instep").await),
            "k",
            "\"each\"",
            None,
            WrittenBy::Step,
        )
        .await
        .unwrap();
    }

    assert_eq!(
        sys.get_all_stream_entries("wf-instep").await.unwrap().len(),
        3
    );
    assert!(
        sys.list_workflow_steps("wf-instep", true, None, None, None)
            .await
            .unwrap()
            .is_empty(),
        "the enclosing step is the durable unit, not this write"
    );
}

/// Closing appends the sentinel, and records itself as a close rather than a write.
#[tokio::test]
async fn closing_a_stream_appends_the_sentinel() {
    let (sys, _db) = sysdb().await;
    sys.init_workflow(
        &workflow("wf-close"),
        None,
        WorkflowIdReusePolicy::ReturnExisting,
    )
    .await
    .unwrap();

    sys.write_stream(
        support::step_caller("wf-close", 0, &owner_token(&sys, "wf-close").await),
        "k",
        "\"value\"",
        None,
        WrittenBy::Workflow,
    )
    .await
    .unwrap();
    sys.close_stream(
        support::step_caller("wf-close", 1, &owner_token(&sys, "wf-close").await),
        "k",
        WrittenBy::Workflow,
    )
    .await
    .unwrap();

    let entries = sys.get_all_stream_entries("wf-close").await.unwrap();
    assert_eq!(entries.len(), 2);
    assert_eq!(entries[1].offset, 1);
    assert_eq!(
        entries[1].value,
        dbos::sysdb::STREAM_CLOSED,
        "closing is an ordinary append of the sentinel"
    );
    // Labelled portable JSON, and it is: decoding by the label gives back the sentinel.
    assert_eq!(entries[1].serialization.as_deref(), Some(PORTABLE_JSON));
    assert_eq!(
        serde_json::from_str::<String>(&entries[1].value).unwrap(),
        "__DBOS_STREAM_CLOSED__",
    );

    // Recorded as a close, which is what tells a replay it was closing rather than writing.
    let steps = sys
        .list_workflow_steps("wf-close", true, None, None, None)
        .await
        .unwrap();
    assert_eq!(
        steps
            .iter()
            .map(|s| s.step_name.as_str())
            .collect::<Vec<_>>(),
        ["DBOS.writeStream", "DBOS.closeStream"],
    );

    // And closing twice is a replay, not a second sentinel.
    sys.close_stream(
        support::step_caller("wf-close", 1, &owner_token(&sys, "wf-close").await),
        "k",
        WrittenBy::Workflow,
    )
    .await
    .unwrap();
    assert_eq!(
        sys.get_all_stream_entries("wf-close").await.unwrap().len(),
        2
    );
}

/// The sentinel's text under another label is a value, not a close.
///
/// Another JSON-based serializer encodes the user string `__DBOS_STREAM_CLOSED__` to exactly the
/// sentinel's text, so only the label tells the two apart.
#[tokio::test]
async fn the_sentinel_text_under_another_label_is_an_ordinary_write() {
    let (sys, _db) = sysdb().await;
    sys.init_workflow(
        &workflow("wf-lookalike"),
        None,
        WorkflowIdReusePolicy::ReturnExisting,
    )
    .await
    .unwrap();

    sys.write_stream(
        support::step_caller("wf-lookalike", 0, &owner_token(&sys, "wf-lookalike").await),
        "k",
        dbos::sysdb::STREAM_CLOSED,
        Some("rust_serde"),
        WrittenBy::Workflow,
    )
    .await
    .unwrap();

    let steps = sys
        .list_workflow_steps("wf-lookalike", true, None, None, None)
        .await
        .unwrap();
    assert_eq!(
        steps
            .iter()
            .map(|s| s.step_name.as_str())
            .collect::<Vec<_>>(),
        ["DBOS.writeStream"],
    );
}

/// Writing to a workflow that does not exist is refused.
#[tokio::test]
async fn writing_a_stream_for_a_missing_workflow_is_refused() {
    let (sys, _db) = sysdb().await;
    let result = sys
        .write_stream(
            support::step_caller("wf-nowhere", 0, "any-execution"),
            "k",
            "\"v\"",
            None,
            WrittenBy::Step,
        )
        .await;
    // No execution owns a row that isn't there, so the owner check refuses it first.
    assert!(matches!(result, Err(Error::WorkflowConflict { .. })));
}

/// A handle that names its application stamps that name on everything it writes.
///
/// The column is what makes a row *owned*, and nothing else can supply it: a row's owner is
/// decided by whoever wrote it, not by a later caller. Every table in the shared series that
/// this layer writes is checked, because a table left unstamped is a table an ownership
/// predicate silently excludes.
#[tokio::test]
async fn a_named_handle_stamps_its_application_on_what_it_writes() {
    let db = test_database().await;
    let pool = db.pool().await;
    let alpha = PostgresSystemDatabase::from_pool(
        pool.clone(),
        &Settings {
            application_name: Some("alpha"),
            ..Settings::default()
        },
    );
    let anonymous = PostgresSystemDatabase::from_pool(pool.clone(), &Settings::default());

    for (sys, id) in [(&alpha, "wf-alpha"), (&anonymous, "wf-nobody")] {
        sys.init_workflow(&workflow(id), None, WorkflowIdReusePolicy::ReturnExisting)
            .await
            .unwrap();
        sys.record_step(
            id,
            0,
            "a_step",
            Outcome::Output(Some("\"out\"")),
            None,
            None,
            &owner_token(sys, id).await,
        )
        .await
        .unwrap();
        sys.record_child_workflow(
            id,
            &format!("{id}-child"),
            1,
            "a_child",
            None,
            &owner_token(sys, id).await,
        )
        .await
        .unwrap();
    }

    for (id, expected) in [("wf-alpha", Some("alpha")), ("wf-nobody", None)] {
        let owner: Option<String> = sqlx::query_scalar(
            r#"SELECT "application_name" FROM "dbos"."workflow_status" WHERE "workflow_uuid" = $1"#,
        )
        .bind(id)
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(owner.as_deref(), expected, "{id}: workflow owner");

        // Both steps, in one query: a step and a child launch take different insert paths.
        let owners: Vec<Option<String>> = sqlx::query_scalar(
            r#"SELECT "application_name" FROM "dbos"."operation_outputs"
               WHERE "workflow_uuid" = $1 ORDER BY "function_id""#,
        )
        .bind(id)
        .fetch_all(&pool)
        .await
        .unwrap();
        assert_eq!(
            owners.iter().map(|o| o.as_deref()).collect::<Vec<_>>(),
            [expected, expected],
            "{id}: step owners",
        );
    }
}

/// A second submission of a running workflow does not take it over.
///
/// The insert is the only place ownership is decided, so `application_name` is deliberately
/// absent from the conflict update — the same reasoning that keeps `executor_id` from being
/// handed to whoever submitted last. A workflow that changed hands mid-run would have its
/// remaining steps recorded under one application and its earlier ones under another.
#[tokio::test]
async fn a_resubmission_does_not_re_own_a_claimed_workflow() {
    let db = test_database().await;
    let pool = db.pool().await;
    let alpha = PostgresSystemDatabase::from_pool(
        pool.clone(),
        &Settings {
            application_name: Some("alpha"),
            ..Settings::default()
        },
    );
    let beta = PostgresSystemDatabase::from_pool(
        pool.clone(),
        &Settings {
            application_name: Some("beta"),
            ..Settings::default()
        },
    );

    alpha
        .init_workflow(
            &workflow("wf-contested"),
            None,
            WorkflowIdReusePolicy::ReturnExisting,
        )
        .await
        .unwrap();
    beta.init_workflow(
        &workflow("wf-contested"),
        None,
        WorkflowIdReusePolicy::ReturnExisting,
    )
    .await
    .unwrap();

    let owner: Option<String> = sqlx::query_scalar(
        r#"SELECT "application_name" FROM "dbos"."workflow_status" WHERE "workflow_uuid" = $1"#,
    )
    .bind("wf-contested")
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(
        owner.as_deref(),
        Some("alpha"),
        "the first writer keeps the workflow",
    );
}

/// A fork runs on its source's application, and claims a source nobody owns.
///
/// It has to: a fork replays the steps its source recorded, so the application that recorded
/// them is the one that can interpret them. Claiming an unclaimed source is what a dequeue would
/// do anyway, and leaving it unclaimed would let every application coalesce onto the one fork.
#[tokio::test]
async fn a_fork_inherits_its_sources_application() {
    let db = test_database().await;
    let pool = db.pool().await;
    let alpha = PostgresSystemDatabase::from_pool(
        pool.clone(),
        &Settings {
            application_name: Some("alpha"),
            ..Settings::default()
        },
    );
    let beta = PostgresSystemDatabase::from_pool(
        pool.clone(),
        &Settings {
            application_name: Some("beta"),
            ..Settings::default()
        },
    );
    let anonymous = PostgresSystemDatabase::from_pool(pool.clone(), &Settings::default());

    // One source owned by alpha, one owned by nobody, each with a step to copy across.
    for (sys, id) in [(&alpha, "wf-owned"), (&anonymous, "wf-unowned")] {
        sys.init_workflow(&workflow(id), None, WorkflowIdReusePolicy::ReturnExisting)
            .await
            .unwrap();
        sys.record_step(
            id,
            0,
            "a_step",
            Outcome::Output(Some("\"out\"")),
            None,
            None,
            &owner_token(sys, id).await,
        )
        .await
        .unwrap();
    }

    // Beta does the forking in both cases, and gets a different answer each time.
    beta.fork_workflows(
        &[
            Fork {
                original_id: "wf-owned",
                forked_id: Some("fork-of-owned"),
                start_step: 1,
            },
            Fork {
                original_id: "wf-unowned",
                forked_id: Some("fork-of-unowned"),
                start_step: 1,
            },
        ],
        &ForkOptions::default(),
        None,
    )
    .await
    .unwrap();

    for (fork_id, expected) in [
        ("fork-of-owned", "alpha"),  // the source's owner wins
        ("fork-of-unowned", "beta"), // nobody owned it, so the forker claims it
    ] {
        let owner: Option<String> = sqlx::query_scalar(
            r#"SELECT "application_name" FROM "dbos"."workflow_status" WHERE "workflow_uuid" = $1"#,
        )
        .bind(fork_id)
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(
            owner.as_deref(),
            Some(expected),
            "{fork_id}: workflow owner"
        );

        // The copied steps take the same owner as the status row — one owner per fork.
        let step_owner: Option<String> = sqlx::query_scalar(
            r#"SELECT "application_name" FROM "dbos"."operation_outputs"
               WHERE "workflow_uuid" = $1"#,
        )
        .bind(fork_id)
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(
            step_owner.as_deref(),
            Some(expected),
            "{fork_id}: step owner"
        );
    }
}

/// Recovery finds only this application's workflows, and the unclaimed ones.
///
/// The sharpest case in the feature, and it is correctness rather than filtering: `executor_id`
/// defaults to `"local"`, so two applications on one machine present the same executor to this
/// query. Unscoped, each would find the other's PENDING workflows, decide they were its own to
/// restart, and run functions it has never heard of.
#[tokio::test]
async fn recovery_does_not_reach_across_applications() {
    let db = test_database().await;
    let pool = db.pool().await;
    let named = |name: &'static str| {
        PostgresSystemDatabase::from_pool(
            pool.clone(),
            &Settings {
                application_name: Some(name),
                ..Settings::default()
            },
        )
    };
    let (alpha, beta) = (named("alpha"), named("beta"));
    let anonymous = PostgresSystemDatabase::from_pool(pool.clone(), &Settings::default());

    // The same executor id and version throughout — that is the collision being guarded against.
    for (sys, id) in [
        (&alpha, "wf-alpha"),
        (&beta, "wf-beta"),
        (&anonymous, "wf-nobody"),
    ] {
        sys.init_workflow(&workflow(id), None, WorkflowIdReusePolicy::ReturnExisting)
            .await
            .unwrap();
    }

    let mut found = ids(&alpha, &pending("local", "v1")).await;
    found.sort();
    assert_eq!(
        found,
        ["wf-alpha", "wf-nobody"],
        "alpha recovers its own and the unclaimed, never beta's",
    );

    // A handle with no application of its own is not scoped to anything, so it sees all three.
    let mut all = ids(&anonymous, &pending("local", "v1")).await;
    all.sort();
    assert_eq!(all, ["wf-alpha", "wf-beta", "wf-nobody"]);
}

/// Listing defaults to the caller's own application; naming an id is an identity read.
///
/// The two halves of the same field. A search that has not said whose workflows it wants means
/// its own — otherwise an unfiltered dashboard shows a peer's work. But a workflow id is a global
/// address, so a lookup by id answers about that exact workflow whoever owns it, and
/// `AppScope::Any` says "every application" out loud.
#[tokio::test]
async fn listing_scopes_to_the_caller_unless_it_names_ids_or_applications() {
    let db = test_database().await;
    let pool = db.pool().await;
    let named = |name: &'static str| {
        PostgresSystemDatabase::from_pool(
            pool.clone(),
            &Settings {
                application_name: Some(name),
                ..Settings::default()
            },
        )
    };
    let (alpha, beta) = (named("alpha"), named("beta"));
    let anonymous = PostgresSystemDatabase::from_pool(pool.clone(), &Settings::default());

    for (sys, id) in [
        (&alpha, "wf-alpha"),
        (&beta, "wf-beta"),
        (&anonymous, "wf-nobody"),
    ] {
        sys.init_workflow(&workflow(id), None, WorkflowIdReusePolicy::ReturnExisting)
            .await
            .unwrap();
    }

    let ids = |found: Vec<WorkflowStatus>| {
        let mut ids: Vec<String> = found.into_iter().map(|w| w.workflow_id).collect();
        ids.sort();
        ids
    };

    // A search: alpha's own, plus the unclaimed.
    assert_eq!(
        ids(alpha
            .list_workflows(&WorkflowFilter::default(), None)
            .await
            .unwrap()),
        ["wf-alpha", "wf-nobody"],
    );

    // Said out loud: everyone's.
    assert_eq!(
        ids(alpha
            .list_workflows(
                &WorkflowFilter {
                    app_scope: AppScope::Any,
                    ..WorkflowFilter::default()
                },
                None
            )
            .await
            .unwrap()),
        ["wf-alpha", "wf-beta", "wf-nobody"],
    );

    // Named: that application's, plus the unclaimed.
    assert_eq!(
        ids(alpha
            .list_workflows(
                &WorkflowFilter {
                    app_scope: AppScope::Named(vec!["beta"]),
                    ..WorkflowFilter::default()
                },
                None
            )
            .await
            .unwrap()),
        ["wf-beta", "wf-nobody"],
    );

    // An id is an address: alpha asks for beta's workflow by id and gets it.
    assert_eq!(
        ids(alpha
            .list_workflows(
                &WorkflowFilter {
                    workflow_ids: vec!["wf-beta"],
                    ..WorkflowFilter::default()
                },
                None
            )
            .await
            .unwrap()),
        ["wf-beta"],
    );

    // A prefix is a search, not an address, so it stays scoped.
    assert_eq!(
        ids(alpha
            .list_workflows(
                &WorkflowFilter {
                    workflow_id_prefixes: vec!["wf-"],
                    ..WorkflowFilter::default()
                },
                None
            )
            .await
            .unwrap()),
        ["wf-alpha", "wf-nobody"],
    );

    // And a nameless handle has nothing to scope to, so its default search sees everything.
    assert_eq!(
        ids(anonymous
            .list_workflows(&WorkflowFilter::default(), None)
            .await
            .unwrap()),
        ["wf-alpha", "wf-beta", "wf-nobody"],
    );
}

/// The owner is readable through the surface, not just through the column.
#[tokio::test]
async fn a_workflow_reports_the_application_that_owns_it() {
    let db = test_database().await;
    let pool = db.pool().await;
    let alpha = PostgresSystemDatabase::from_pool(
        pool.clone(),
        &Settings {
            application_name: Some("alpha"),
            ..Settings::default()
        },
    );
    let anonymous = PostgresSystemDatabase::from_pool(pool.clone(), &Settings::default());

    alpha
        .init_workflow(
            &workflow("wf-owned"),
            None,
            WorkflowIdReusePolicy::ReturnExisting,
        )
        .await
        .unwrap();
    anonymous
        .init_workflow(
            &workflow("wf-unowned"),
            None,
            WorkflowIdReusePolicy::ReturnExisting,
        )
        .await
        .unwrap();

    let owned = alpha.get_workflow("wf-owned").await.unwrap().unwrap();
    assert_eq!(owned.app_name.as_deref(), Some("alpha"));
    let unowned = alpha.get_workflow("wf-unowned").await.unwrap().unwrap();
    assert_eq!(
        unowned.app_name, None,
        "unclaimed reads back as unclaimed rather than as this handle's own",
    );
}

/// A delayed workflow is released by its own application, never by a peer.
#[tokio::test]
async fn releasing_delayed_workflows_stays_within_an_application() {
    let db = test_database().await;
    let pool = db.pool().await;
    let named = |name: &'static str| {
        PostgresSystemDatabase::from_pool(
            pool.clone(),
            &Settings {
                application_name: Some(name),
                ..Settings::default()
            },
        )
    };
    let (alpha, beta) = (named("alpha"), named("beta"));

    // Both delayed, then both moved into the past, so only the scope decides which is released.
    for (sys, id) in [(&alpha, "wf-alpha"), (&beta, "wf-beta")] {
        let wf = NewWorkflow {
            queue_name: Some("orders"),
            delay: Some(std::time::Duration::from_secs(3600)),
            ..NewWorkflow::new(id)
        };
        sys.init_workflow(&wf, None, WorkflowIdReusePolicy::ReturnExisting)
            .await
            .unwrap();
        sys.set_workflow_delay(id, WorkflowDelay::Until(Timestamp::from_epoch_ms(1)), None)
            .await
            .unwrap();
    }

    assert_eq!(
        alpha.transition_delayed_workflows().await.unwrap(),
        1,
        "alpha releases only its own",
    );
    assert_eq!(
        beta.get_workflow("wf-beta").await.unwrap().unwrap().status,
        WorkflowState::Delayed,
        "beta's workflow is untouched",
    );
    assert_eq!(beta.transition_delayed_workflows().await.unwrap(), 1);
}

/// Each application sees its own latest version, and a peer's deploy cannot demote it.
///
/// "Latest" is what a dequeue compares a workflow's recorded version against, so this is not a
/// display concern: if a peer's newer registration counted as this application's latest, every
/// workflow this application had already enqueued would stop matching and stay stranded.
#[tokio::test]
async fn a_peers_deploy_does_not_become_this_applications_latest() {
    let db = test_database().await;
    let pool = db.pool().await;
    let named = |name: &'static str| {
        PostgresSystemDatabase::from_pool(
            pool.clone(),
            &Settings {
                application_name: Some(name),
                ..Settings::default()
            },
        )
    };
    let (alpha, beta) = (named("alpha"), named("beta"));

    alpha
        .create_application_version("alpha-v1", None)
        .await
        .unwrap();
    beta.create_application_version("beta-v1", None)
        .await
        .unwrap();
    // Registered last, so an unscoped "latest" would return it to both.
    beta.create_application_version("beta-v2", None)
        .await
        .unwrap();

    let latest = alpha
        .get_latest_application_version(None)
        .await
        .unwrap()
        .expect("alpha has a version");
    assert_eq!(latest.version_name, "alpha-v1");
    assert_eq!(latest.app_name.as_deref(), Some("alpha"));

    // And the listing is scoped the same way.
    let names: Vec<String> = alpha
        .list_application_versions()
        .await
        .unwrap()
        .into_iter()
        .map(|v| v.version_name)
        .collect();
    assert_eq!(names, ["alpha-v1"]);
}

/// A version registered by another application is refused rather than taken.
///
/// Version names address a row across every application sharing the database, so this is not the
/// library's to resolve: taking it would retime a peer's deploy, and ignoring the write would
/// leave this application pointing at a version it does not own.
#[tokio::test]
async fn registering_a_peers_version_name_is_refused() {
    let db = test_database().await;
    let pool = db.pool().await;
    let named = |name: &'static str| {
        PostgresSystemDatabase::from_pool(
            pool.clone(),
            &Settings {
                application_name: Some(name),
                ..Settings::default()
            },
        )
    };
    let (alpha, beta) = (named("alpha"), named("beta"));

    alpha
        .create_application_version("v1.0.0", None)
        .await
        .unwrap();

    let result = beta.create_application_version("v1.0.0", None).await;
    match result {
        Err(Error::RegisteredByAnother {
            ref kind,
            ref name,
            ref holder,
            ref claimant,
        }) => {
            assert_eq!(kind.as_ref(), "Application version");
            assert_eq!(name, "v1.0.0");
            assert_eq!(holder, "alpha");
            assert_eq!(claimant.as_deref(), Some("beta"));
            // The message has to carry the remedy: nothing here can be acted on from code.
            let text = result.as_ref().unwrap_err().to_string();
            assert!(text.contains("already registered"), "got {text}");
            assert!(text.contains("was renamed"), "got {text}");
        }
        other => panic!("expected a registration conflict, got {other:?}"),
    }

    // Promotion is refused for the same reason, and alpha's timestamp is untouched.
    let before = alpha
        .get_latest_application_version(None)
        .await
        .unwrap()
        .unwrap()
        .version_timestamp;
    let promote = beta.promote_application_version("v1.0.0", None).await;
    assert!(matches!(promote, Err(Error::RegisteredByAnother { .. })));
    assert_eq!(
        alpha
            .get_latest_application_version(None)
            .await
            .unwrap()
            .unwrap()
            .version_timestamp,
        before,
    );

    // Re-registering under the same name is not a conflict; it is the ordinary restart path.
    alpha
        .create_application_version("v1.0.0", None)
        .await
        .unwrap();
}

/// An unclaimed version is claimed in place, keeping the timestamp that decides which is current.
///
/// The row an older SDK left behind is the case: recreating the version would reset the timestamp
/// and silently promote it, so the claim is an `UPDATE` guarded on the row being unowned.
#[tokio::test]
async fn an_unclaimed_version_is_claimed_where_it_stands() {
    let db = test_database().await;
    let pool = db.pool().await;
    let anonymous = PostgresSystemDatabase::from_pool(pool.clone(), &Settings::default());
    let alpha = PostgresSystemDatabase::from_pool(
        pool.clone(),
        &Settings {
            application_name: Some("alpha"),
            ..Settings::default()
        },
    );

    // Stands in for a row written before any implementation had application names.
    anonymous
        .create_application_version("v1", None)
        .await
        .unwrap();
    support::set_version_timestamp(&pool, "v1", Timestamp::from_epoch_ms(5_000_000)).await;
    let unclaimed = anonymous
        .get_latest_application_version(None)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(unclaimed.app_name, None);

    alpha.create_application_version("v1", None).await.unwrap();

    let claimed = alpha
        .get_latest_application_version(None)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(claimed.app_name.as_deref(), Some("alpha"));
    assert_eq!(
        claimed.version_id, unclaimed.version_id,
        "claimed in place rather than recreated",
    );
    assert_eq!(
        claimed.version_timestamp, unclaimed.version_timestamp,
        "the timestamp that decides which version is current is untouched",
    );

    // A nameless writer leaves the owner alone rather than clearing it.
    anonymous
        .create_application_version("v1", None)
        .await
        .unwrap();
    assert_eq!(
        alpha
            .get_latest_application_version(None)
            .await
            .unwrap()
            .unwrap()
            .app_name
            .as_deref(),
        Some("alpha"),
    );
}

/// A handle can act for an application other than its own, on every method that takes a target.
///
/// This is the client's case: a tool with no application of its own — or one acting on behalf of
/// another — names the target per call rather than being configured as it. The handle's name is
/// only the default.
#[tokio::test]
async fn a_named_target_overrides_the_handles_own_application() {
    let db = test_database().await;
    let pool = db.pool().await;
    let alpha = PostgresSystemDatabase::from_pool(
        pool.clone(),
        &Settings {
            application_name: Some("alpha"),
            ..Settings::default()
        },
    );
    let client = PostgresSystemDatabase::from_pool(pool.clone(), &Settings::default());

    // A nameless client registers a version *for* beta.
    client
        .create_application_version("beta-v1", Some("beta"))
        .await
        .unwrap();
    // And alpha, which has its own name, registers one for beta too — the target wins over it.
    alpha
        .create_application_version("beta-v2", Some("beta"))
        .await
        .unwrap();

    // Neither landed on alpha: its own view is empty.
    assert!(
        alpha
            .get_latest_application_version(None)
            .await
            .unwrap()
            .is_none(),
        "alpha registered nothing for itself",
    );

    // Read back by naming beta, from a handle that is not beta.
    let latest = alpha
        .get_latest_application_version(Some("beta"))
        .await
        .unwrap()
        .expect("beta has versions");
    assert_eq!(latest.app_name.as_deref(), Some("beta"));

    // Promotion is targeted the same way: promote beta-v1 past beta-v2 from alpha's handle.
    alpha
        .promote_application_version("beta-v1", Some("beta"))
        .await
        .unwrap();
    assert_eq!(
        alpha
            .get_latest_application_version(Some("beta"))
            .await
            .unwrap()
            .unwrap()
            .version_name,
        "beta-v1",
        "an older version promoted past a newer one is what a rollback looks like",
    );

    // Naming a peer does not let a handle take a version another application holds.
    alpha
        .create_application_version("shared", None)
        .await
        .unwrap();
    let stolen = client
        .create_application_version("shared", Some("beta"))
        .await;
    assert!(matches!(stolen, Err(Error::RegisteredByAnother { .. })));
}

/// A workflow can be enqueued for an application other than the writing handle's.
///
/// The client enqueue: the target is on the creation input, not the handle, because only the
/// insert decides a workflow's owner and a client may write for several applications in turn.
#[tokio::test]
async fn a_workflow_can_be_enqueued_for_another_application() {
    let db = test_database().await;
    let pool = db.pool().await;
    let alpha = PostgresSystemDatabase::from_pool(
        pool.clone(),
        &Settings {
            application_name: Some("alpha"),
            ..Settings::default()
        },
    );

    // Named on the input, so it overrides alpha.
    let mut for_beta = workflow("wf-for-beta");
    for_beta.application_name = Some("beta");
    alpha
        .init_workflow(&for_beta, None, WorkflowIdReusePolicy::ReturnExisting)
        .await
        .unwrap();
    // Unnamed on the input, so it falls back to the handle.
    alpha
        .init_workflow(
            &workflow("wf-for-alpha"),
            None,
            WorkflowIdReusePolicy::ReturnExisting,
        )
        .await
        .unwrap();

    for (id, expected) in [("wf-for-beta", "beta"), ("wf-for-alpha", "alpha")] {
        assert_eq!(
            alpha
                .get_workflow(id)
                .await
                .unwrap()
                .unwrap()
                .app_name
                .as_deref(),
            Some(expected),
        );
    }

    // And alpha's recovery sweep leaves beta's workflow alone, even though alpha wrote it.
    assert_eq!(ids(&alpha, &pending("local", "v1")).await, ["wf-for-alpha"]);
}

/// Two applications racing to claim one unclaimed version: exactly one gets it.
///
/// The claim is `UPDATE … WHERE version_name = $2 AND application_name IS NULL`, and that guard is
/// the whole of the safety here — not the surrounding transaction, which at READ COMMITTED does
/// not stop the row changing under it. What does is Postgres re-evaluating the `WHERE` after the
/// blocked writer unblocks: it re-reads the committed row, finds `application_name` no longer
/// null, and matches nothing.
///
/// Drop the `IS NULL` guard and both writes land, the later one silently overwriting the earlier —
/// which every serial test would still pass. This is what notices.
#[tokio::test]
async fn two_applications_cannot_both_claim_one_version() {
    let db = test_database().await;
    let pool = db.pool().await;
    let named = |name: &'static str| {
        PostgresSystemDatabase::from_pool(
            pool.clone(),
            &Settings {
                application_name: Some(name),
                ..Settings::default()
            },
        )
    };
    let (alpha, beta) = (named("alpha"), named("beta"));
    let anonymous = PostgresSystemDatabase::from_pool(pool.clone(), &Settings::default());

    // An unclaimed version, as a pre-ownership SDK would have left it.
    anonymous
        .create_application_version("contested", None)
        .await
        .unwrap();

    let (a, b) = tokio::join!(
        alpha.create_application_version("contested", None),
        beta.create_application_version("contested", None),
    );

    assert_eq!(
        [a.is_ok(), b.is_ok()].iter().filter(|ok| **ok).count(),
        1,
        "exactly one application may hold a version name; got alpha={a:?} beta={b:?}",
    );

    // The loser is refused rather than silently ignored.
    let loser = if a.is_err() { &a } else { &b };
    assert!(
        matches!(loser, Err(Error::RegisteredByAnother { .. })),
        "the loser should be told why, got {loser:?}",
    );

    // And the row belongs to whichever won, not to whoever wrote last.
    let owner: Option<String> = sqlx::query_scalar(
        r#"SELECT "application_name" FROM "dbos"."application_versions" WHERE "version_name" = $1"#,
    )
    .bind("contested")
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(
        owner.as_deref(),
        Some(if a.is_ok() { "alpha" } else { "beta" })
    );
}

/// Inserts a queue and a schedule directly, so the owner can be any value rather than a handle's.
async fn register_queue_and_schedule(pool: &sqlx::PgPool, suffix: &str, owner: Option<&str>) {
    sqlx::query(r#"INSERT INTO "dbos"."queues" ("name", "application_name") VALUES ($1, $2)"#)
        .bind(format!("queue-{suffix}"))
        .bind(owner)
        .execute(pool)
        .await
        .unwrap();
    sqlx::query(
        r#"INSERT INTO "dbos"."workflow_schedules"
           ("schedule_id", "schedule_name", "workflow_name", "schedule", "context", "application_name")
           VALUES ($1, $2, 'nightly', '0 0 * * *', '{}', $3)"#,
    )
    .bind(format!("sched-id-{suffix}"))
    .bind(format!("sched-{suffix}"))
    .bind(owner)
    .execute(pool)
    .await
    .unwrap();
}

async fn owner_of(pool: &sqlx::PgPool, table: &str, key_column: &str, key: &str) -> Option<String> {
    sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        r#"SELECT "application_name" FROM "dbos"."{table}" WHERE "{key_column}" = $1"#
    )))
    .bind(key)
    .fetch_one(pool)
    .await
    .unwrap()
}

/// A rename re-owns every kind of row an application holds.
#[tokio::test]
async fn a_rename_moves_every_kind_of_row() {
    let db = test_database().await;
    let pool = db.pool().await;
    let alpha = PostgresSystemDatabase::from_pool(
        pool.clone(),
        &Settings {
            application_name: Some("alpha"),
            ..Settings::default()
        },
    );

    register_queue_and_schedule(&pool, "a", Some("alpha")).await;
    alpha.create_application_version("v1", None).await.unwrap();

    // One workflow active and one terminal, so both halves of the rename are exercised.
    alpha
        .init_workflow(
            &workflow("wf-running"),
            None,
            WorkflowIdReusePolicy::ReturnExisting,
        )
        .await
        .unwrap();
    alpha
        .init_workflow(
            &workflow("wf-done"),
            None,
            WorkflowIdReusePolicy::ReturnExisting,
        )
        .await
        .unwrap();
    alpha
        .record_step(
            "wf-done",
            0,
            "a_step",
            Outcome::Output(Some("\"x\"")),
            None,
            None,
            &owner_token(&alpha, "wf-done").await,
        )
        .await
        .unwrap();
    alpha
        .record_workflow_outcome(
            "wf-done",
            Outcome::Output(Some("\"done\"")),
            &owner_token(&alpha, "wf-done").await,
        )
        .await
        .unwrap();

    let counts = alpha
        .rename_application(
            RenameFrom::Application("alpha"),
            "alpha-renamed",
            RenameBatching::default(),
        )
        .await
        .unwrap();

    assert_eq!(
        counts,
        dbos::sysdb::types::ApplicationRowCounts {
            queues: 1,
            schedules: 1,
            versions: 1,
            workflows: 2, // one active, one terminal
            steps: 1,
        },
    );

    for (table, key_column, key) in [
        ("queues", "name", "queue-a"),
        ("workflow_schedules", "schedule_name", "sched-a"),
        ("application_versions", "version_name", "v1"),
        ("workflow_status", "workflow_uuid", "wf-running"),
        ("workflow_status", "workflow_uuid", "wf-done"),
        ("operation_outputs", "workflow_uuid", "wf-done"),
    ] {
        assert_eq!(
            owner_of(&pool, table, key_column, key).await.as_deref(),
            Some("alpha-renamed"),
            "{table}.{key} did not move",
        );
    }
}

/// Unclaimed rows move only when the source asks for them.
///
/// The one place in this feature where `IS NULL` does not ride along with an ownership predicate:
/// an unclaimed row belongs to every application, so taking it from all of them is a decision.
#[tokio::test]
async fn a_rename_takes_unclaimed_rows_only_when_asked() {
    let db = test_database().await;
    let pool = db.pool().await;
    let named = |name: &'static str| {
        PostgresSystemDatabase::from_pool(
            pool.clone(),
            &Settings {
                application_name: Some(name),
                ..Settings::default()
            },
        )
    };
    let alpha = named("alpha");
    let anonymous = PostgresSystemDatabase::from_pool(pool.clone(), &Settings::default());

    alpha
        .init_workflow(
            &workflow("wf-alpha"),
            None,
            WorkflowIdReusePolicy::ReturnExisting,
        )
        .await
        .unwrap();
    anonymous
        .init_workflow(
            &workflow("wf-nobody"),
            None,
            WorkflowIdReusePolicy::ReturnExisting,
        )
        .await
        .unwrap();

    // Naming the application alone leaves the unclaimed workflow where it is.
    let counts = alpha
        .rename_application(
            RenameFrom::Application("alpha"),
            "alpha-two",
            RenameBatching::Unbatched,
        )
        .await
        .unwrap();
    assert_eq!(counts.workflows, 1);
    assert_eq!(
        owner_of(&pool, "workflow_status", "workflow_uuid", "wf-nobody").await,
        None,
        "an unclaimed row is not swept up by a plain rename",
    );

    // Asking for them adopts it.
    let counts = alpha
        .rename_application(
            RenameFrom::Unclaimed,
            "alpha-two",
            RenameBatching::Unbatched,
        )
        .await
        .unwrap();
    assert_eq!(counts.workflows, 1);
    assert_eq!(
        owner_of(&pool, "workflow_status", "workflow_uuid", "wf-nobody")
            .await
            .as_deref(),
        Some("alpha-two"),
    );
}

/// Batching moves every row, including the ones a watermark would otherwise skip.
///
/// The batch size is deliberately smaller than the workflow count, so the loop runs several
/// passes and the half-open ranges have to tile the key space exactly. A gap loses rows silently.
#[tokio::test]
async fn a_batched_rename_loses_no_rows() {
    let db = test_database().await;
    let pool = db.pool().await;
    let alpha = PostgresSystemDatabase::from_pool(
        pool.clone(),
        &Settings {
            application_name: Some("alpha"),
            ..Settings::default()
        },
    );

    // Seven terminal workflows, each with two steps: enough for four passes at a batch of two,
    // and enough steps per key to catch a batch that splits one workflow across two ranges.
    for i in 0..7 {
        let id = format!("wf-{i:02}");
        alpha
            .init_workflow(&workflow(&id), None, WorkflowIdReusePolicy::ReturnExisting)
            .await
            .unwrap();
        for step in 0..2 {
            alpha
                .record_step(
                    &id,
                    step,
                    "a_step",
                    Outcome::Output(Some("\"x\"")),
                    None,
                    None,
                    &owner_token(&alpha, &id).await,
                )
                .await
                .unwrap();
        }
        alpha
            .record_workflow_outcome(
                &id,
                Outcome::Output(Some("\"done\"")),
                &owner_token(&alpha, &id).await,
            )
            .await
            .unwrap();
    }

    let counts = alpha
        .rename_application(
            RenameFrom::Application("alpha"),
            "alpha-batched",
            RenameBatching::Batched(2),
        )
        .await
        .unwrap();

    assert_eq!(counts.workflows, 7, "every workflow moved");
    assert_eq!(counts.steps, 14, "every step moved");

    let stragglers: i64 = sqlx::query_scalar(
        r#"SELECT count(*) FROM "dbos"."workflow_status" WHERE "application_name" = 'alpha'"#,
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(stragglers, 0, "no workflow was left behind by the batching");
}

/// A rename validates its target name and refuses a no-op.
#[tokio::test]
async fn a_rename_refuses_a_bad_target_name() {
    let (sys, _db) = sysdb().await;

    for bad in ["ab", "Has-Capitals", "has spaces", &"x".repeat(257)] {
        let result = sys
            .rename_application(
                RenameFrom::Application("alpha"),
                bad,
                RenameBatching::Unbatched,
            )
            .await;
        assert!(
            matches!(
                result,
                Err(Error::InvalidInput { ref field, .. }) if field == "new_name"
            ),
            "{bad:?} should be rejected, got {result:?}",
        );
    }

    // Renaming an application to the name it already holds is a no-op worth refusing.
    let result = sys
        .rename_application(
            RenameFrom::Application("alpha"),
            "alpha",
            RenameBatching::Unbatched,
        )
        .await;
    assert!(matches!(
        result,
        Err(Error::InvalidInput { ref field, .. }) if field == "new_name"
    ));
}

/// A queue round-trips through the registry, including both of its fractional-second periods.
///
/// `rate_limit_period_sec` and `polling_interval_sec` are `DOUBLE PRECISION` seconds where every
/// other duration in the schema is integer milliseconds, so this checks the unit as much as the
/// storage — a value that survived as `1` rather than `1.5` would pass a coarser assertion.
#[tokio::test]
async fn a_queue_round_trips_through_the_registry() {
    let (sys, _db) = sysdb().await;

    let queue = NewQueue {
        concurrency: Some(8),
        worker_concurrency: Some(2),
        rate_limit: Some(RateLimit {
            limit: 100,
            period: std::time::Duration::from_millis(1_500),
        }),
        polling_interval: std::time::Duration::from_millis(250),
        ..NewQueue::new("orders")
    };
    assert!(
        sys.upsert_queue(&queue, OnExistingQueue::Update)
            .await
            .unwrap()
            .created(),
        "the first registration creates the row",
    );

    let read = sys.get_queue("orders").await.unwrap().expect("registered");
    assert_eq!(read.name, "orders");
    assert_eq!(read.concurrency, Some(8));
    assert_eq!(read.worker_concurrency, Some(2));
    assert_eq!(
        read.rate_limit,
        Some(RateLimit {
            limit: 100,
            period: std::time::Duration::from_millis(1_500),
        }),
    );
    assert_eq!(read.polling_interval, std::time::Duration::from_millis(250));

    assert!(sys.get_queue("no-such-queue").await.unwrap().is_none());
}

/// Of concurrent first registrations, exactly one reports creating the queue, and every other one
/// reports the row it found. A read before the write could not promise this, since a lock on a row
/// that does not exist yet holds nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_first_registrations_create_the_queue_once() {
    let (sys, _db) = sysdb().await;
    let sys = std::sync::Arc::new(sys);

    for round in 0..5 {
        let name = format!("contended-{round}");
        let mut registrations = tokio::task::JoinSet::new();
        for n in 0..8 {
            let sys = std::sync::Arc::clone(&sys);
            let name = name.clone();
            registrations.spawn(async move {
                sys.upsert_queue(
                    &NewQueue {
                        concurrency: Some(n + 1),
                        ..NewQueue::new(&name)
                    },
                    OnExistingQueue::Update,
                )
                .await
                .expect("registration failed")
            });
        }
        let upserted = registrations.join_all().await;
        assert_eq!(
            upserted.iter().filter(|u| u.created()).count(),
            1,
            "{name}: one registration creates the queue, the rest find it",
        );
    }
}

/// Re-registering reports that the queue already existed, and honours what to do with it.
#[tokio::test]
async fn re_registering_a_queue_reports_it_existed() {
    let (sys, _db) = sysdb().await;

    let first = NewQueue {
        concurrency: Some(1),
        ..NewQueue::new("orders")
    };
    assert!(
        sys.upsert_queue(&first, OnExistingQueue::Update)
            .await
            .unwrap()
            .created()
    );

    let second = NewQueue {
        concurrency: Some(9),
        ..NewQueue::new("orders")
    };
    let upserted = sys
        .upsert_queue(&second, OnExistingQueue::Update)
        .await
        .unwrap();
    assert_eq!(
        upserted.before.map(|row| row.concurrency),
        Some(Some(1)),
        "the second registration finds the first one's row",
    );
    assert_eq!(
        upserted.after.concurrency,
        Some(9),
        "and returns what it wrote"
    );
    assert_eq!(
        sys.get_queue("orders").await.unwrap().unwrap().concurrency,
        Some(9),
        "Update overwrites the stored limits",
    );

    let third = NewQueue {
        concurrency: Some(3),
        ..NewQueue::new("orders")
    };
    let upserted = sys
        .upsert_queue(&third, OnExistingQueue::Leave)
        .await
        .unwrap();
    assert!(!upserted.created());
    assert_eq!(
        upserted.after.concurrency,
        Some(9),
        "Leave returns what is stored, not what was asked for",
    );
    assert_eq!(
        sys.get_queue("orders").await.unwrap().unwrap().concurrency,
        Some(9),
        "Leave keeps what is stored",
    );
}

/// A queue name held by another application is refused, in either mode.
///
/// The name addresses one row across every application sharing the database, so registering over
/// it would point this application at a peer's work. Ownership moves only by rename.
#[tokio::test]
async fn a_peers_queue_name_is_refused() {
    let db = test_database().await;
    let pool = db.pool().await;
    let named = |name: &'static str| {
        PostgresSystemDatabase::from_pool(
            pool.clone(),
            &Settings {
                application_name: Some(name),
                ..Settings::default()
            },
        )
    };
    let (alpha, beta) = (named("alpha"), named("beta"));

    alpha
        .upsert_queue(&NewQueue::new("orders"), OnExistingQueue::Update)
        .await
        .unwrap();

    for mode in [OnExistingQueue::Update, OnExistingQueue::Leave] {
        let result = beta.upsert_queue(&NewQueue::new("orders"), mode).await;
        match result {
            Err(Error::RegisteredByAnother {
                kind,
                ref holder,
                ref claimant,
                ..
            }) => {
                assert_eq!(kind, "Queue");
                assert_eq!(holder, "alpha");
                assert_eq!(claimant.as_deref(), Some("beta"));
            }
            other => panic!("{mode:?} should be refused, got {other:?}"),
        }
    }

    // Alpha's own row is untouched, and alpha may still re-register it.
    assert_eq!(
        sys_owner(&pool, "orders").await.as_deref(),
        Some("alpha"),
        "a refused registration changes nothing",
    );
    alpha
        .upsert_queue(&NewQueue::new("orders"), OnExistingQueue::Update)
        .await
        .unwrap();

    // A nameless writer leaves the owner alone rather than clearing it.
    let anonymous = PostgresSystemDatabase::from_pool(pool.clone(), &Settings::default());
    anonymous
        .upsert_queue(&NewQueue::new("orders"), OnExistingQueue::Update)
        .await
        .unwrap();
    assert_eq!(sys_owner(&pool, "orders").await.as_deref(), Some("alpha"));
}

async fn sys_owner(pool: &sqlx::PgPool, queue: &str) -> Option<String> {
    sqlx::query_scalar(r#"SELECT "application_name" FROM "dbos"."queues" WHERE "name" = $1"#)
        .bind(queue)
        .fetch_one(pool)
        .await
        .unwrap()
}

/// Listing scopes to the caller's application; reading one by name does not.
#[tokio::test]
async fn listing_queues_scopes_but_reading_one_does_not() {
    let db = test_database().await;
    let pool = db.pool().await;
    let named = |name: &'static str| {
        PostgresSystemDatabase::from_pool(
            pool.clone(),
            &Settings {
                application_name: Some(name),
                ..Settings::default()
            },
        )
    };
    let (alpha, beta) = (named("alpha"), named("beta"));
    let anonymous = PostgresSystemDatabase::from_pool(pool.clone(), &Settings::default());

    for (sys, name) in [
        (&alpha, "alpha-queue"),
        (&beta, "beta-queue"),
        (&anonymous, "nobodys-queue"),
    ] {
        sys.upsert_queue(&NewQueue::new(name), OnExistingQueue::Update)
            .await
            .unwrap();
    }

    let names = |queues: Vec<dbos::sysdb::types::QueueRecord>| {
        queues.into_iter().map(|q| q.name).collect::<Vec<_>>()
    };

    assert_eq!(
        names(alpha.list_queues(&AppScope::Unset).await.unwrap()),
        ["alpha-queue", "nobodys-queue"],
        "a search defaults to this application's own plus the unclaimed",
    );
    assert_eq!(
        names(alpha.list_queues(&AppScope::Any).await.unwrap()),
        ["alpha-queue", "beta-queue", "nobodys-queue"],
    );
    assert_eq!(
        names(
            alpha
                .list_queues(&AppScope::Named(vec!["beta"]))
                .await
                .unwrap()
        ),
        ["beta-queue", "nobodys-queue"],
    );

    // Addressed by name, so alpha reads beta's queue rather than being told it does not exist.
    assert_eq!(
        alpha.get_queue("beta-queue").await.unwrap().unwrap().name,
        "beta-queue",
    );

    // Deleting removes only the registration.
    alpha.delete_queue("alpha-queue").await.unwrap();
    assert!(alpha.get_queue("alpha-queue").await.unwrap().is_none());
    // Deleting one that is not there is not an error.
    alpha.delete_queue("alpha-queue").await.unwrap();
}

/// A queue carrying half a rate limit reads as having none.
///
/// The two columns are only meaningful together and no public API writes one alone, so reaching
/// this state takes direct SQL. It is read as no limit rather than reported; why, and the safety
/// cost — an unthrottled queue that says nothing — are explained on the reader, `queue_from_row`.
#[tokio::test]
async fn half_a_rate_limit_reads_as_none() {
    let (sys, db) = sysdb().await;
    let pool = db.pool().await;

    sqlx::query(
        r#"INSERT INTO "dbos"."queues" ("name", "rate_limit_max") VALUES ('half-limit', 10)"#,
    )
    .execute(&pool)
    .await
    .unwrap();

    let queue = sys.get_queue("half-limit").await.unwrap().expect("exists");
    assert_eq!(queue.rate_limit, None);
}

/// Whether to skip a test that asserts a dequeue returned every workflow enqueued.
///
/// **`SKIP LOCKED` under-delivers on CockroachDB.** It skips rows whose write intents are still
/// unresolved, which a just-enqueued workflow's are, so a dequeue comes back short and the work
/// waits for the next poll — 11 of 15 rounds in a stress run. Nothing in the test can prevent it:
/// a row is readable while still being skippable, so reading it first only narrows the window.
///
/// Skipped rather than loosened, because the assertion is the point: a test that asserts a limit
/// being enforced rather than a count being complete never sees the behaviour.
///
/// Remove this once CockroachDB's lock mode is settled — see the explanation of the lock mode in
/// `start_queued_workflows`.
fn skip_dequeue_completeness(db: &support::TestDatabase) -> bool {
    let skipping = matches!(db.backend(), Backend::Cockroach);
    if skipping {
        eprintln!("skipped on CockroachDB: SKIP LOCKED may under-deliver");
    }
    skipping
}

/// The claim race cannot be made on CockroachDB, so its test skips there.
///
/// Under `SERIALIZABLE` a resume that commits between the sweep's candidate query and its locking
/// read makes that read fail with a retry error, which the sweep returns instead of dropping the
/// head. It is the database refusing the race, not a place the sweep is exposed.
fn skip_on_cockroach_for_the_claim_race(db: &support::TestDatabase) -> bool {
    let skipping = matches!(db.backend(), Backend::Cockroach);
    if skipping {
        eprintln!("skipped on CockroachDB: a serializable read refuses the race");
    }
    skipping
}

/// The workflows a claim started, for a test that expects it to start some (or none) and not to
/// stop. A stop fails the test here rather than reading as an empty list.
trait Started {
    fn started(self) -> Vec<String>;
}

impl Started for Dequeued {
    fn started(self) -> Vec<String> {
        match self {
            Dequeued::Started(workflow_ids) => workflow_ids,
            Dequeued::Stopped(stop) => panic!("the claim stopped ({stop:?}) where it was to start"),
        }
    }
}

/// Enqueues a workflow on `queue`, optionally with a priority and a timeout.
async fn enqueue(
    sys: &PostgresSystemDatabase,
    id: &str,
    queue: &str,
    priority: i32,
    timeout: Option<std::time::Duration>,
) {
    let wf = NewWorkflow {
        queue_name: Some(queue),
        priority,
        timeout,
        application_version: Some("v1"),
        ..NewWorkflow::new(id)
    };
    sys.init_workflow(&wf, None, WorkflowIdReusePolicy::ReturnExisting)
        .await
        .unwrap();
}

/// A timeout that fits in milliseconds but lies within `now` of the largest `bigint`.
///
/// Every layer that validates a timeout accepts it, so a row can carry it whoever wrote it; only
/// the deadline the database adds it to `now` for cannot be stored.
const FAR_TIMEOUT: std::time::Duration = std::time::Duration::from_millis(i64::MAX as u64 - 1000);

/// Claims from `queue` until `expected` workflows have started, or a few polls have passed.
///
/// Polled rather than asked once because a claim may under-deliver on CockroachDB, which is not
/// what these tests are about.
async fn claim_all(
    sys: &PostgresSystemDatabase,
    queue: &QueueRecord,
    expected: usize,
) -> Vec<String> {
    let mut started = Vec::new();
    for _ in 0..5 {
        started.extend(
            sys.start_queued_workflows(queue, "exec-1", "v1", "claim", None, 0, 0)
                .await
                .expect("a claim failed")
                .started(),
        );
        if started.len() >= expected {
            break;
        }
    }
    started.sort();
    started
}

/// A stored timeout too far out to add to `now` gives a deadline that never elapses, and does not
/// fail the claim it is part of.
///
/// Plain `+` raises `bigint out of range` for this row, and in a claim that rolls back the whole
/// batch: the row stays `ENQUEUED`, and every later poll fails the same way, so the ordinary
/// workflow queued beside it never starts either.
#[tokio::test]
async fn a_claim_saturates_a_deadline_too_far_out_to_store() {
    let (sys, _db) = sysdb().await;
    sys.upsert_queue(&NewQueue::new("far"), OnExistingQueue::Update)
        .await
        .unwrap();
    enqueue(&sys, "wf-far", "far", 0, Some(FAR_TIMEOUT)).await;
    enqueue(
        &sys,
        "wf-ordinary",
        "far",
        0,
        Some(std::time::Duration::from_secs(60)),
    )
    .await;

    let queue = sys.get_queue("far").await.unwrap().unwrap();
    let before = Timestamp::now();
    assert_eq!(
        claim_all(&sys, &queue, 2).await,
        ["wf-far", "wf-ordinary"],
        "both rows should be claimed, the ordinary one included",
    );

    let far = sys.get_workflow("wf-far").await.unwrap().unwrap();
    assert_eq!(far.status, WorkflowState::Pending);
    assert_eq!(
        far.deadline,
        Some(Timestamp::from_epoch_ms(i64::MAX)),
        "a deadline too far out to store is held at the largest instant",
    );
    let ordinary = sys.get_workflow("wf-ordinary").await.unwrap().unwrap();
    assert_eq!(ordinary.status, WorkflowState::Pending);
    let offset = ordinary
        .deadline
        .expect("a deadline from the timeout")
        .as_epoch_ms()
        - before.as_epoch_ms();
    assert!(
        (50_000..70_000).contains(&offset),
        "an ordinary timeout still becomes now plus the timeout, got {offset}ms",
    );
}

/// The partition sweep's claim saturates the same way.
#[tokio::test]
async fn a_partition_sweep_saturates_a_deadline_too_far_out_to_store() {
    let (sys, _db) = sysdb().await;
    let queue = partitioned_queue(&sys, "far-partitioned").await;
    for (id, partition, timeout) in [
        ("wf-far", "alpha", FAR_TIMEOUT),
        ("wf-ordinary", "beta", std::time::Duration::from_secs(60)),
    ] {
        let wf = NewWorkflow {
            queue_name: Some("far-partitioned"),
            queue_partition_key: Some(partition),
            timeout: Some(timeout),
            application_version: Some("v1"),
            ..NewWorkflow::new(id)
        };
        sys.init_workflow(&wf, None, WorkflowIdReusePolicy::ReturnExisting)
            .await
            .unwrap();
    }

    let mut started = Vec::new();
    for _ in 0..5 {
        started.extend(
            sys.start_queued_partitioned_workflows(&queue, "exec-1", "v1", "claim", None)
                .await
                .expect("a sweep failed"),
        );
        if started.len() >= 2 {
            break;
        }
    }
    started.sort();
    assert_eq!(started, ["wf-far", "wf-ordinary"]);

    let far = sys.get_workflow("wf-far").await.unwrap().unwrap();
    assert_eq!(far.deadline, Some(Timestamp::from_epoch_ms(i64::MAX)));
    let ordinary = sys.get_workflow("wf-ordinary").await.unwrap().unwrap();
    assert!(
        ordinary.deadline.unwrap() < Timestamp::from_epoch_ms(i64::MAX),
        "an ordinary timeout is not saturated",
    );
}

/// A workflow started at once turns the same timeout into the same never-elapsing deadline at its
/// insert, rather than failing the insert.
#[tokio::test]
async fn a_start_saturates_a_deadline_too_far_out_to_store() {
    let (sys, _db) = sysdb().await;
    let started = sys
        .init_workflow(
            &NewWorkflow {
                timeout: Some(FAR_TIMEOUT),
                ..workflow("wf-far-direct")
            },
            None,
            WorkflowIdReusePolicy::ReturnExisting,
        )
        .await
        .expect("a timeout that fits in milliseconds should be accepted");
    assert_eq!(started.deadline, Some(Timestamp::from_epoch_ms(i64::MAX)));
    let row = sys.get_workflow("wf-far-direct").await.unwrap().unwrap();
    assert_eq!(row.deadline, Some(Timestamp::from_epoch_ms(i64::MAX)));
    assert_eq!(row.timeout, Some(FAR_TIMEOUT));
}

/// A dequeue takes enqueued workflows in priority then age order, and starts them.
#[tokio::test]
async fn a_dequeue_starts_workflows_in_order() {
    let (sys, db) = sysdb().await;
    if skip_dequeue_completeness(&db) {
        return;
    }
    let queue = NewQueue::new("orders");
    sys.upsert_queue(&queue, OnExistingQueue::Update)
        .await
        .unwrap();
    let registered = sys.get_queue("orders").await.unwrap().unwrap();

    // Enqueued oldest first, but the priorities invert that for two of them.
    enqueue(&sys, "wf-low", "orders", 10, None).await;
    enqueue(&sys, "wf-high", "orders", 1, None).await;
    enqueue(&sys, "wf-also-high", "orders", 1, None).await;

    let started = sys
        .start_queued_workflows(&registered, "exec-1", "v1", "claim", None, 0, 0)
        .await
        .unwrap()
        .started();
    assert_eq!(
        started,
        ["wf-high", "wf-also-high", "wf-low"],
        "priority first, then age within a priority",
    );

    let read = sys.get_workflow("wf-high").await.unwrap().unwrap();
    assert_eq!(read.status, WorkflowState::Pending);
    assert_eq!(read.executor_id.as_deref(), Some("exec-1"));
    assert!(read.started_at.is_some());

    // Nothing is left to take.
    assert!(
        sys.start_queued_workflows(&registered, "exec-1", "v1", "claim", None, 0, 0)
            .await
            .unwrap()
            .started()
            .is_empty()
    );
}

/// A dequeue sets a deadline from the workflow's timeout, and leaves one already set alone.
#[tokio::test]
async fn a_dequeue_sets_the_deadline_from_the_timeout() {
    let (sys, db) = sysdb().await;
    if skip_dequeue_completeness(&db) {
        return;
    }
    sys.upsert_queue(&NewQueue::new("orders"), OnExistingQueue::Update)
        .await
        .unwrap();
    let registered = sys.get_queue("orders").await.unwrap().unwrap();

    enqueue(
        &sys,
        "wf-timed",
        "orders",
        0,
        Some(std::time::Duration::from_secs(60)),
    )
    .await;
    enqueue(&sys, "wf-untimed", "orders", 0, None).await;

    let before = Timestamp::now();
    sys.start_queued_workflows(&registered, "exec-1", "v1", "claim", None, 0, 0)
        .await
        .unwrap();

    let timed = sys.get_workflow("wf-timed").await.unwrap().unwrap();
    let deadline = timed
        .deadline
        .expect("a timeout becomes a deadline on dequeue");
    let offset = deadline.as_epoch_ms() - before.as_epoch_ms();
    assert!(
        (60_000..=65_000).contains(&offset),
        "the deadline is the start plus the timeout, got {offset}ms",
    );
    assert_eq!(
        sys.get_workflow("wf-untimed")
            .await
            .unwrap()
            .unwrap()
            .deadline,
        None,
        "a workflow with no timeout gets no deadline",
    );
}

/// Worker concurrency bounds a dequeue by what this process is already running.
#[tokio::test]
async fn worker_concurrency_bounds_a_dequeue() {
    let (sys, db) = sysdb().await;
    if skip_dequeue_completeness(&db) {
        return;
    }
    let queue = NewQueue {
        worker_concurrency: Some(2),
        ..NewQueue::new("orders")
    };
    sys.upsert_queue(&queue, OnExistingQueue::Update)
        .await
        .unwrap();
    let registered = sys.get_queue("orders").await.unwrap().unwrap();

    for i in 0..5 {
        enqueue(&sys, &format!("wf-{i}"), "orders", 0, None).await;
    }

    assert_eq!(
        sys.start_queued_workflows(&registered, "exec-1", "v1", "claim", None, 0, 0)
            .await
            .unwrap()
            .started()
            .len(),
        2,
        "a free worker takes its whole allowance",
    );
    assert_eq!(
        sys.start_queued_workflows(&registered, "exec-1", "v1", "claim", None, 1, 0)
            .await
            .unwrap()
            .started()
            .len(),
        1,
        "one already running leaves room for one",
    );
    assert_eq!(
        sys.start_queued_workflows(&registered, "exec-1", "v1", "claim", None, 2, 0)
            .await
            .unwrap(),
        Dequeued::Stopped(DequeueStop::WorkerConcurrency),
        "a full worker takes nothing",
    );
}

/// Global concurrency counts what every executor has running, not just this one.
#[tokio::test]
async fn concurrency_counts_across_executors() {
    let (sys, db) = sysdb().await;
    // Both assertions below are exact counts, so an under-delivering dequeue breaks them: too few
    // started, and then the second executor finds the slack the first one left.
    if skip_dequeue_completeness(&db) {
        return;
    }
    let queue = NewQueue {
        concurrency: Some(2),
        ..NewQueue::new("orders")
    };
    sys.upsert_queue(&queue, OnExistingQueue::Update)
        .await
        .unwrap();
    let registered = sys.get_queue("orders").await.unwrap().unwrap();

    for i in 0..4 {
        enqueue(&sys, &format!("wf-{i}"), "orders", 0, None).await;
    }

    // A different executor takes the first two, and they are still PENDING.
    assert_eq!(
        sys.start_queued_workflows(&registered, "exec-other", "v1", "claim", None, 0, 0)
            .await
            .unwrap()
            .started()
            .len(),
        2,
    );
    // This one is told nothing is available, even with nothing running locally.
    assert_eq!(
        sys.start_queued_workflows(&registered, "exec-1", "v1", "claim", None, 0, 0)
            .await
            .unwrap(),
        Dequeued::Stopped(DequeueStop::Concurrency),
        "the limit is global, so a second executor sees none free",
    );
}

/// A rate limit stops a dequeue once the window is full, and refills once it passes.
#[tokio::test]
async fn a_rate_limit_bounds_starts_per_window() {
    let (sys, db) = sysdb().await;
    if skip_dequeue_completeness(&db) {
        return;
    }
    let queue = NewQueue {
        rate_limit: Some(RateLimit {
            limit: 2,
            period: std::time::Duration::from_millis(400),
        }),
        ..NewQueue::new("orders")
    };
    sys.upsert_queue(&queue, OnExistingQueue::Update)
        .await
        .unwrap();
    let registered = sys.get_queue("orders").await.unwrap().unwrap();

    for i in 0..5 {
        enqueue(&sys, &format!("wf-{i}"), "orders", 0, None).await;
    }

    assert_eq!(
        sys.start_queued_workflows(&registered, "exec-1", "v1", "claim", None, 0, 0)
            .await
            .unwrap()
            .started()
            .len(),
        2,
        "the window allows two",
    );
    assert_eq!(
        sys.start_queued_workflows(&registered, "exec-1", "v1", "claim", None, 0, 0)
            .await
            .unwrap(),
        Dequeued::Stopped(DequeueStop::RateLimit),
        "and no more until it passes",
    );

    tokio::time::sleep(std::time::Duration::from_millis(500)).await;
    assert_eq!(
        sys.start_queued_workflows(&registered, "exec-1", "v1", "claim", None, 0, 0)
            .await
            .unwrap()
            .started()
            .len(),
        2,
        "a fresh window allows two more",
    );
}

/// A per-partition rate limit bounds each key's own window, and the keys do not share it.
///
/// The regression this guards: a queue limited only per partition has no queue-wide rate limit,
/// so a claim that decides `rate_limited` from the queue-wide column alone flags nothing, the
/// window counts nothing, and the limit admits everything forever.
#[tokio::test]
async fn a_partition_rate_limit_bounds_each_key_separately() {
    let (sys, db) = sysdb().await;
    if skip_dequeue_completeness(&db) {
        return;
    }
    let queue = NewQueue {
        partition_rate_limit: Some(RateLimit {
            limit: 2,
            period: std::time::Duration::from_millis(400),
        }),
        ..NewQueue::new("orders")
    };
    sys.upsert_queue(&queue, OnExistingQueue::Update)
        .await
        .unwrap();
    let registered = sys.get_queue("orders").await.unwrap().unwrap();

    for partition in ["a", "b"] {
        for i in 0..3 {
            enqueue_partitioned(&sys, &format!("wf-{partition}-{i}"), "orders", partition).await;
        }
    }

    let dequeue = async |partition: &str| match sys
        .start_queued_workflows(&registered, "exec-1", "v1", "claim", Some(partition), 0, 0)
        .await
        .unwrap()
    {
        Dequeued::Started(workflow_ids) => workflow_ids.len(),
        Dequeued::Stopped(DequeueStop::PartitionRateLimit) => 0,
        Dequeued::Stopped(stop) => panic!("stopped by {stop:?}, not the partition's window"),
    };

    assert_eq!(dequeue("a").await, 2, "the window allows two");
    assert_eq!(dequeue("a").await, 0, "and no more until it passes");
    assert_eq!(dequeue("b").await, 2, "another key has its own window");

    tokio::time::sleep(std::time::Duration::from_millis(500)).await;
    assert_eq!(dequeue("a").await, 1, "a fresh window allows the last one");
}

/// A dequeue takes only this application's workflows, and claims the unclaimed ones.
///
/// The claim rides on the same statement that starts the workflow, so an unclaimed workflow
/// belongs to whichever application dequeued it and nothing can take it back.
#[tokio::test]
async fn a_dequeue_claims_what_it_starts() {
    let db = test_database().await;
    if skip_dequeue_completeness(&db) {
        return;
    }
    let pool = db.pool().await;
    let named = |name: &'static str| {
        PostgresSystemDatabase::from_pool(
            pool.clone(),
            &Settings {
                application_name: Some(name),
                ..Settings::default()
            },
        )
    };
    let (alpha, beta) = (named("alpha"), named("beta"));
    let anonymous = PostgresSystemDatabase::from_pool(pool.clone(), &Settings::default());

    alpha
        .upsert_queue(&NewQueue::new("orders"), OnExistingQueue::Update)
        .await
        .unwrap();
    let registered = alpha.get_queue("orders").await.unwrap().unwrap();

    enqueue(&alpha, "wf-alpha", "orders", 0, None).await;
    enqueue(&beta, "wf-beta", "orders", 0, None).await;
    enqueue(&anonymous, "wf-nobody", "orders", 0, None).await;

    let mut started = alpha
        .start_queued_workflows(&registered, "exec-1", "v1", "claim", None, 0, 0)
        .await
        .unwrap()
        .started();
    started.sort();
    assert_eq!(
        started,
        ["wf-alpha", "wf-nobody"],
        "alpha takes its own and the unclaimed, never beta's",
    );

    assert_eq!(
        alpha
            .get_workflow("wf-nobody")
            .await
            .unwrap()
            .unwrap()
            .app_name
            .as_deref(),
        Some("alpha"),
        "starting an unclaimed workflow claims it",
    );
    assert_eq!(
        alpha.get_workflow("wf-beta").await.unwrap().unwrap().status,
        WorkflowState::Enqueued,
        "beta's workflow is untouched",
    );
}

/// An unversioned workflow is taken only by an executor running the latest version.
#[tokio::test]
async fn unversioned_work_goes_to_the_latest_version() {
    let (sys, db) = sysdb().await;
    if skip_dequeue_completeness(&db) {
        return;
    }
    sys.upsert_queue(&NewQueue::new("orders"), OnExistingQueue::Update)
        .await
        .unwrap();
    let registered = sys.get_queue("orders").await.unwrap().unwrap();
    sys.create_application_version("v2", None).await.unwrap();

    let unversioned = NewWorkflow {
        queue_name: Some("orders"),
        ..NewWorkflow::new("wf-unversioned")
    };
    sys.init_workflow(&unversioned, None, WorkflowIdReusePolicy::ReturnExisting)
        .await
        .unwrap();

    // An executor on a superseded version leaves it alone.
    assert!(
        sys.start_queued_workflows(&registered, "exec-old", "v1", "claim", None, 0, 0)
            .await
            .unwrap()
            .started()
            .is_empty(),
        "only the latest version adopts unversioned work",
    );
    assert_eq!(
        sys.start_queued_workflows(&registered, "exec-new", "v2", "claim", None, 0, 0)
            .await
            .unwrap()
            .started(),
        ["wf-unversioned"],
    );
}

/// **A claim from a partitioned queue needs a partition key.**
///
/// The per-partition limits are counted within a key, so a claim with none would take from every
/// partition at once, past the limit of each.
#[tokio::test]
async fn a_claim_from_a_partitioned_queue_needs_a_key() {
    let (sys, _db) = sysdb().await;
    let name = unique_queue("keyless-claim");
    let queue = partitioned_queue(&sys, name).await;
    enqueue_partitioned(&sys, "wf-keyless-a", name, "a").await;
    enqueue_partitioned(&sys, "wf-keyless-b", name, "a").await;

    let result = sys
        .start_queued_workflows(&queue, "exec-1", "v1", "claim", None, 0, 0)
        .await;
    assert!(
        matches!(
            result,
            Err(Error::InvalidInput { ref field, .. }) if field == "partition_key"
        ),
        "got {result:?}",
    );
    assert_eq!(
        sys.get_workflow("wf-keyless-a")
            .await
            .unwrap()
            .unwrap()
            .status,
        WorkflowState::Enqueued,
        "the refusal claimed nothing"
    );
}

/// An empty partition key is refused rather than matching nothing.
///
/// `NewWorkflow` and `ForkOptions` both reject one on the way in, so no row can hold it. A
/// dequeue that accepted it would select nothing and look like an idle partition.
#[tokio::test]
async fn an_empty_partition_key_is_refused() {
    let (sys, db) = sysdb().await;
    if skip_dequeue_completeness(&db) {
        return;
    }
    sys.upsert_queue(&NewQueue::new("orders"), OnExistingQueue::Update)
        .await
        .unwrap();
    let registered = sys.get_queue("orders").await.unwrap().unwrap();

    let result = sys
        .start_queued_workflows(&registered, "exec-1", "v1", "claim", Some(""), 0, 0)
        .await;
    assert!(
        matches!(
            result,
            Err(Error::InvalidInput { ref field, .. }) if field == "partition_key"
        ),
        "got {result:?}",
    );

    // And absent still means every partition.
    enqueue(&sys, "wf-1", "orders", 0, None).await;
    assert_eq!(
        sys.start_queued_workflows(&registered, "exec-1", "v1", "claim", None, 0, 0)
            .await
            .unwrap()
            .started(),
        ["wf-1"],
    );
}

/// A period too large for a `Duration` is reported, not a panic.
///
/// `rate_limit_period_sec` and `polling_interval_sec` are `DOUBLE PRECISION`, so a row can hold a
/// value no `Duration` can represent. `Duration::from_secs_f64` panics on one, which a library
/// must never do on stored data.
#[tokio::test]
async fn an_unrepresentable_period_is_malformed() {
    let (sys, db) = sysdb().await;
    let pool = db.pool().await;

    sqlx::query(
        r#"INSERT INTO "dbos"."queues" ("name", "polling_interval_sec") VALUES ('huge', 1e300)"#,
    )
    .execute(&pool)
    .await
    .unwrap();

    match sys.get_queue("huge").await {
        Err(Error::Malformed(message)) => {
            assert!(message.contains("polling_interval_sec"), "got {message}");
        }
        other => panic!("expected a malformed row, got {other:?}"),
    }
}

/// Registers a partitioned queue that a sweep will accept.
async fn partitioned_queue(sys: &PostgresSystemDatabase, name: &'static str) -> QueueRecord {
    let queue = NewQueue {
        partition_concurrency: Some(1),
        ..NewQueue::new(name)
    };
    sys.upsert_queue(&queue, OnExistingQueue::Update)
        .await
        .unwrap();
    sys.get_queue(name).await.unwrap().unwrap()
}

/// Enqueues into a partition.
async fn enqueue_partitioned(sys: &PostgresSystemDatabase, id: &str, queue: &str, partition: &str) {
    let wf = NewWorkflow {
        queue_name: Some(queue),
        queue_partition_key: Some(partition),
        application_version: Some("v1"),
        ..NewWorkflow::new(id)
    };
    sys.init_workflow(&wf, None, WorkflowIdReusePolicy::ReturnExisting)
        .await
        .unwrap();
}

/// A per-partition concurrency limit is counted within its key, not across the queue.
#[tokio::test]
async fn partition_concurrency_bounds_a_dequeue() {
    let (sys, db) = sysdb().await;
    if skip_dequeue_completeness(&db) {
        return;
    }
    let queue = NewQueue {
        partition_concurrency: Some(2),
        ..NewQueue::new("orders")
    };
    sys.upsert_queue(&queue, OnExistingQueue::Update)
        .await
        .unwrap();
    let registered = sys.get_queue("orders").await.unwrap().unwrap();

    for partition in ["alpha", "beta"] {
        for n in 0..3 {
            enqueue_partitioned(&sys, &format!("wf-{partition}-{n}"), "orders", partition).await;
        }
    }

    // Two from the partition asked for, and the other partition's three are untouched by it.
    let alpha = sys
        .start_queued_workflows(&registered, "exec-1", "v1", "claim", Some("alpha"), 0, 0)
        .await
        .unwrap()
        .started();
    assert_eq!(alpha.len(), 2, "the partition's limit, not the queue's");

    let beta = sys
        .start_queued_workflows(&registered, "exec-1", "v1", "claim", Some("beta"), 0, 0)
        .await
        .unwrap()
        .started();
    assert_eq!(
        beta.len(),
        2,
        "a full partition does not spend another partition's budget"
    );

    // Alpha is at its limit now, so a second call for it takes nothing.
    assert_eq!(
        sys.start_queued_workflows(&registered, "exec-1", "v1", "claim", Some("alpha"), 0, 0)
            .await
            .unwrap(),
        Dequeued::Stopped(DequeueStop::PartitionConcurrency),
    );
}

/// Both scopes are enforced together: the queue-wide limit bounds the sum of the partitions.
///
/// The point of carrying both. A per-partition limit says how much any one key may take; the
/// queue-wide one says how much the queue may take altogether, and the second partition here is
/// bounded by what the first left rather than by its own allowance.
#[tokio::test]
async fn the_queue_wide_limit_bounds_the_sum_of_the_partitions() {
    let (sys, db) = sysdb().await;
    if skip_dequeue_completeness(&db) {
        return;
    }
    let queue = NewQueue {
        concurrency: Some(3),
        partition_concurrency: Some(2),
        ..NewQueue::new("orders")
    };
    sys.upsert_queue(&queue, OnExistingQueue::Update)
        .await
        .unwrap();
    let registered = sys.get_queue("orders").await.unwrap().unwrap();

    for partition in ["alpha", "beta"] {
        for n in 0..3 {
            enqueue_partitioned(&sys, &format!("wf-{partition}-{n}"), "orders", partition).await;
        }
    }

    let alpha = sys
        .start_queued_workflows(&registered, "exec-1", "v1", "claim", Some("alpha"), 0, 0)
        .await
        .unwrap()
        .started();
    assert_eq!(alpha.len(), 2, "its own per-partition allowance");

    // Beta's allowance is 2, but the queue has only one left of its 3.
    let beta = sys
        .start_queued_workflows(&registered, "exec-1", "v1", "claim", Some("beta"), 0, 0)
        .await
        .unwrap()
        .started();
    assert_eq!(
        beta.len(),
        1,
        "the queue-wide limit counts every partition's PENDING rows, not just this key's"
    );

    assert_eq!(
        sys.start_queued_workflows(&registered, "exec-1", "v1", "claim", Some("beta"), 0, 0)
            .await
            .unwrap(),
        Dequeued::Stopped(DequeueStop::Concurrency),
        "the queue is at its limit whichever partition asks",
    );
}

/// Puts a workflow on `queue` that is already running, as a peer's claim would have left it.
///
/// Written directly rather than claimed, so the test does not depend on a claim delivering
/// completely — which is what lets the stop-reason tests below run on CockroachDB too.
async fn running_on_queue(
    sys: &PostgresSystemDatabase,
    db: &support::TestDatabase,
    id: &str,
    queue: &str,
    partition: Option<&str>,
) {
    sys.init_workflow(&workflow(id), None, WorkflowIdReusePolicy::ReturnExisting)
        .await
        .unwrap();
    sqlx::query(
        r#"UPDATE "dbos"."workflow_status"
           SET queue_name = $2, queue_partition_key = $3, rate_limited = TRUE,
               started_at_epoch_ms = (EXTRACT(epoch FROM now()) * 1000)::bigint
           WHERE workflow_uuid = $1"#,
    )
    .bind(id)
    .bind(queue)
    .bind(partition)
    .execute(&db.pool().await)
    .await
    .unwrap();
}

/// The pending count is the queue's `PENDING` rows alone: not its waiting ones, and not another
/// queue's running ones.
#[tokio::test]
async fn counting_a_queues_pending_workflows_counts_only_its_running_rows() {
    let (sys, db) = sysdb().await;
    sys.upsert_queue(&NewQueue::new("orders"), OnExistingQueue::Update)
        .await
        .unwrap();
    assert_eq!(
        sys.count_pending_queue_workflows("orders").await.unwrap(),
        0
    );

    running_on_queue(&sys, &db, "wf-running-a", "orders", Some("alpha")).await;
    running_on_queue(&sys, &db, "wf-running-b", "orders", Some("beta")).await;
    running_on_queue(&sys, &db, "wf-elsewhere", "invoices", None).await;
    enqueue_partitioned(&sys, "wf-waiting", "orders", "alpha").await;

    assert_eq!(
        sys.count_pending_queue_workflows("orders").await.unwrap(),
        2
    );
}

/// A partition claim on a queue whose global concurrency is spent says so, and names a limit that
/// spans the partitions — every other key would come back the same.
#[tokio::test]
async fn a_partition_claim_names_a_spent_queue_wide_concurrency_limit() {
    let (sys, db) = sysdb().await;
    let queue = NewQueue {
        concurrency: Some(1),
        partition_concurrency: Some(1),
        ..NewQueue::new("orders")
    };
    sys.upsert_queue(&queue, OnExistingQueue::Update)
        .await
        .unwrap();
    let registered = sys.get_queue("orders").await.unwrap().unwrap();

    running_on_queue(&sys, &db, "wf-running", "orders", Some("alpha")).await;
    enqueue_partitioned(&sys, "wf-waiting", "orders", "beta").await;

    let claimed = sys
        .start_queued_workflows(&registered, "exec-1", "v1", "claim", Some("beta"), 0, 0)
        .await
        .unwrap();
    assert_eq!(claimed, Dequeued::Stopped(DequeueStop::Concurrency));
    assert!(DequeueStop::Concurrency.spans_partitions());
}

/// A spent queue-wide rate limit is reported the same way, before anything is selected.
#[tokio::test]
async fn a_partition_claim_names_a_spent_queue_wide_rate_limit() {
    let (sys, db) = sysdb().await;
    let queue = NewQueue {
        rate_limit: Some(RateLimit {
            limit: 1,
            period: std::time::Duration::from_secs(3600),
        }),
        partition_concurrency: Some(1),
        ..NewQueue::new("orders")
    };
    sys.upsert_queue(&queue, OnExistingQueue::Update)
        .await
        .unwrap();
    let registered = sys.get_queue("orders").await.unwrap().unwrap();

    running_on_queue(&sys, &db, "wf-started", "orders", Some("alpha")).await;
    enqueue_partitioned(&sys, "wf-waiting", "orders", "beta").await;

    let claimed = sys
        .start_queued_workflows(&registered, "exec-1", "v1", "claim", Some("beta"), 0, 0)
        .await
        .unwrap();
    assert_eq!(claimed, Dequeued::Stopped(DequeueStop::RateLimit));
    assert!(DequeueStop::RateLimit.spans_partitions());
}

/// A full partition is reported as the partition's own limit, which says nothing about the next
/// key, so a walk carries on past it.
#[tokio::test]
async fn a_full_partition_is_named_as_a_limit_of_that_partition_alone() {
    let (sys, db) = sysdb().await;
    let queue = NewQueue {
        concurrency: Some(10),
        partition_concurrency: Some(1),
        ..NewQueue::new("orders")
    };
    sys.upsert_queue(&queue, OnExistingQueue::Update)
        .await
        .unwrap();
    let registered = sys.get_queue("orders").await.unwrap().unwrap();

    running_on_queue(&sys, &db, "wf-running", "orders", Some("alpha")).await;
    enqueue_partitioned(&sys, "wf-waiting", "orders", "alpha").await;

    let claimed = sys
        .start_queued_workflows(&registered, "exec-1", "v1", "claim", Some("alpha"), 0, 0)
        .await
        .unwrap();
    assert_eq!(
        claimed,
        Dequeued::Stopped(DequeueStop::PartitionConcurrency)
    );
    assert!(!DequeueStop::PartitionConcurrency.spans_partitions());
}

/// A worker already at its limit is named too, without a query, and spans the partitions: it is
/// this process's running count across the whole queue.
#[tokio::test]
async fn a_full_worker_is_named_as_the_stop() {
    let (sys, _db) = sysdb().await;
    let queue = NewQueue {
        worker_concurrency: Some(1),
        partition_concurrency: Some(1),
        ..NewQueue::new("orders")
    };
    sys.upsert_queue(&queue, OnExistingQueue::Update)
        .await
        .unwrap();
    let registered = sys.get_queue("orders").await.unwrap().unwrap();
    enqueue_partitioned(&sys, "wf-waiting", "orders", "alpha").await;

    let claimed = sys
        .start_queued_workflows(&registered, "exec-1", "v1", "claim", Some("alpha"), 1, 0)
        .await
        .unwrap();
    assert_eq!(claimed, Dequeued::Stopped(DequeueStop::WorkerConcurrency));
    assert!(DequeueStop::WorkerConcurrency.spans_partitions());
}

/// The two worker limits are answered locally, each at its own scope.
#[tokio::test]
async fn both_worker_limits_are_counted_at_their_own_scope() {
    let (sys, db) = sysdb().await;
    if skip_dequeue_completeness(&db) {
        return;
    }
    let queue = NewQueue {
        worker_concurrency: Some(3),
        partition_worker_concurrency: Some(2),
        ..NewQueue::new("orders")
    };
    sys.upsert_queue(&queue, OnExistingQueue::Update)
        .await
        .unwrap();
    let registered = sys.get_queue("orders").await.unwrap().unwrap();
    for n in 0..4 {
        enqueue_partitioned(&sys, &format!("wf-{n}"), "orders", "alpha").await;
    }

    // Nothing running: the per-partition worker limit is the tighter of the two.
    let claimed = sys
        .start_queued_workflows(&registered, "exec-1", "v1", "claim", Some("alpha"), 0, 0)
        .await
        .unwrap()
        .started();
    assert_eq!(claimed.len(), 2, "bounded by partition_worker_concurrency");

    // One already running in this partition leaves it one, even though the queue-wide worker
    // limit would still allow three.
    let claimed = sys
        .start_queued_workflows(&registered, "exec-1", "v1", "claim", Some("alpha"), 0, 1)
        .await
        .unwrap()
        .started();
    assert_eq!(claimed.len(), 1, "the partition-local count is subtracted");

    // Three already running queue-wide leaves nothing, whatever the partition has room for.
    assert_eq!(
        sys.start_queued_workflows(&registered, "exec-1", "v1", "claim", Some("alpha"), 3, 0)
            .await
            .unwrap(),
        Dequeued::Stopped(DequeueStop::WorkerConcurrency),
        "the queue-wide worker limit still binds",
    );
}

/// A sweep bounded by the caller's budget spreads over the partitions instead of taking the
/// lowest keys every time.
///
/// **The starvation guard.** An unbounded sweep reaches every partition, so key order costs
/// nothing. One the budget cuts short does not, and ordering by key would leave the tail of a
/// large partition set permanently unserved under sustained load — so the bounded sweep probes in
/// random order. Asserting randomness directly would be flaky; what is asserted is the property
/// that matters, that repeated bounded sweeps do not all start from the same key.
#[tokio::test]
async fn a_bounded_sweep_does_not_always_take_the_lowest_keys() {
    let (sys, db) = sysdb().await;
    if skip_dequeue_completeness(&db) {
        return;
    }
    let queue = partitioned_queue(&sys, "orders").await;

    // Twelve partitions, one workflow each, and a budget of one. Every sweep can claim exactly
    // one head, and the claimed row leaves its partition ineligible for the next.
    for n in 0..12 {
        enqueue_partitioned(&sys, &format!("wf-{n:02}"), "orders", &format!("p-{n:02}")).await;
    }

    let mut first_of_each = Vec::new();
    for _ in 0..6 {
        let claimed = sys
            .start_queued_partitioned_workflows(&queue, "exec-1", "v1", "claim", Some(1))
            .await
            .unwrap();
        assert_eq!(claimed.len(), 1, "the budget bounds the sweep to one head");
        first_of_each.push(claimed[0].clone());
    }

    // Ordered by key, this would be exactly wf-00..wf-05. The guard is that it is not.
    let in_key_order: Vec<String> = (0..6).map(|n| format!("wf-{n:02}")).collect();
    assert_ne!(
        first_of_each, in_key_order,
        "a bounded sweep took the partitions in key order, which starves the tail"
    );
    assert_eq!(
        first_of_each
            .iter()
            .collect::<std::collections::HashSet<_>>()
            .len(),
        6,
        "each sweep claimed a partition the previous ones had not"
    );
}

/// The partitions of a queue are the distinct keys with work waiting, each once.
#[tokio::test]
async fn queue_partitions_are_the_keys_with_work() {
    let (sys, _db) = sysdb().await;
    partitioned_queue(&sys, "orders").await;

    enqueue_partitioned(&sys, "wf-a1", "orders", "alpha").await;
    enqueue_partitioned(&sys, "wf-a2", "orders", "alpha").await;
    enqueue_partitioned(&sys, "wf-b1", "orders", "beta").await;
    // Unpartitioned work on the same queue is not a partition.
    enqueue(&sys, "wf-none", "orders", 0, None).await;

    assert_eq!(
        sys.get_queue_partitions("orders").await.unwrap(),
        ["alpha", "beta"],
        "each key once, in order, and no null key",
    );
    assert!(sys.get_queue_partitions("other").await.unwrap().is_empty());
}

/// **A head moved to another partition between the sweep's choice and its claim is not claimed.**
///
/// A resume can change an `ENQUEUED` row's partition key. The sweep chooses each partition's head
/// and then claims them, and a head that landed in `k1` in between was chosen for `p0`: starting
/// it would put it beside `k1`'s own `PENDING` row, in a partition whose running check never saw
/// it. The claim matches each head with the key it was chosen under, so the moved one is dropped.
///
/// The resume is made by a hook at the point between the two, so the window is exactly that one.
#[tokio::test]
async fn a_head_resumed_into_another_partition_mid_sweep_is_not_claimed() {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};

    let (sys, db) = sysdb().await;
    if skip_on_cockroach_for_the_claim_race(&db) {
        return;
    }
    // Hooks are keyed by queue name across the whole binary, so this one is not shared. The helper
    // wants a `'static` name, and a test that leaks one string loses nothing.
    let orders: &'static str =
        Box::leak(format!("race-orders-{}", uuid::Uuid::new_v4()).into_boxed_str());
    let queue = partitioned_queue(&sys, orders).await;

    // `k1` already has a running workflow, which is what makes it full.
    enqueue_partitioned(&sys, "wf-k1-running", orders, "k1").await;
    assert_eq!(
        sys.start_queued_partitioned_workflows(&queue, "exec-1", "v1", "claim", None)
            .await
            .unwrap(),
        ["wf-k1-running"],
    );
    enqueue_partitioned(&sys, "wf-moving", orders, "p0").await;

    let other = Arc::new(PostgresSystemDatabase::from_pool(
        db.pool().await,
        &Settings::default(),
    ));
    let moved = Arc::new(AtomicBool::new(false));
    let hook = dbos::__test_hooks::on(dbos::__test_hooks::points::PARTITION_CLAIM, orders, {
        let (other, moved) = (Arc::clone(&other), Arc::clone(&moved));
        move || {
            let (other, moved) = (Arc::clone(&other), Arc::clone(&moved));
            async move {
                // Once: the sweep may be replayed, and the move has happened by then.
                if !moved.swap(true, Ordering::SeqCst) {
                    other
                        .resume_workflows(&["wf-moving"], None, Some("k1"), None, None)
                        .await?;
                }
                Ok(())
            }
        }
    });

    let started = sys
        .start_queued_partitioned_workflows(&queue, "exec-1", "v1", "claim", None)
        .await
        .unwrap();

    assert!(hook.fired() >= 1, "the sweep never reached the claim");
    assert!(
        started.is_empty(),
        "claimed {started:?}, a head that was no longer in the partition it was chosen for"
    );
    let moving = sys.get_workflow("wf-moving").await.unwrap().unwrap();
    assert_eq!(moving.status, WorkflowState::Enqueued);
    assert_eq!(moving.queue_partition_key.as_deref(), Some("k1"));
    let running: Vec<_> = sys
        .list_workflows(
            &WorkflowFilter {
                queue_names: vec![orders],
                status: vec![WorkflowState::Pending],
                ..Default::default()
            },
            None,
        )
        .await
        .unwrap()
        .into_iter()
        .map(|row| (row.workflow_id, row.queue_partition_key))
        .collect();
    assert_eq!(
        running,
        [("wf-k1-running".to_owned(), Some("k1".to_owned()))],
        "`k1` has one running workflow, not two"
    );
}

/// A queue name no other test uses, which a hooked test needs: hooks are keyed by queue name
/// across the whole binary. Leaked because the helpers want a `'static` name, and a test that
/// leaks one string loses nothing.
fn unique_queue(prefix: &str) -> &'static str {
    Box::leak(format!("{prefix}-{}", uuid::Uuid::new_v4()).into_boxed_str())
}

/// What a claim can fail with after its commit landed: the connection dropped before the answer, or
/// the server answered that it doesn't know the result.
fn answers_lost_at_commit() -> [Error; 2] {
    [
        (None, BackendErrorKind::Connection),
        (Some("40003"), BackendErrorKind::Other),
    ]
    .map(|(sqlstate, kind)| {
        Error::Backend(BackendError {
            message: "injected after the claim committed".to_owned(),
            sqlstate: sqlstate.map(str::to_owned),
            kind,
        })
    })
}

/// **A claim that committed returns its rows even when the answer to the commit was lost.** They
/// are `PENDING` by then, so claiming again passes them by, and this queue, which runs one at a
/// time, would start nothing more until the executor restarts.
#[tokio::test]
async fn a_claim_whose_answer_was_lost_returns_the_rows_it_took() {
    let (sys, db) = sysdb_with(&two_per_batch()).await;
    if skip_dequeue_completeness(&db) {
        return;
    }
    for lost in answers_lost_at_commit() {
        let name = unique_queue("lost-claim");
        sys.upsert_queue(
            &NewQueue {
                concurrency: Some(1),
                ..NewQueue::new(name)
            },
            OnExistingQueue::Update,
        )
        .await
        .unwrap();
        let queue = sys.get_queue(name).await.unwrap().unwrap();
        let (first, second) = (format!("{name}-1"), format!("{name}-2"));
        enqueue_row(&sys, &first, name, None, 1, "v1").await;
        enqueue_row(&sys, &second, name, None, 2, "v1").await;

        let case = format!("{lost:?}");
        let hook = dbos::__test_hooks::fail_once(
            dbos::__test_hooks::points::QUEUE_CLAIM_COMMIT,
            name,
            lost,
        );
        let claimed = sys
            .start_queued_workflows(&queue, "exec-1", "v1", "claim-1", None, 0, 0)
            .await
            .unwrap();
        assert_eq!(claimed, Dequeued::Started(vec![first.clone()]), "{case}");
        assert_eq!(hook.fired(), 1, "{case}: it claimed again");
        let row = sys.get_workflow(&first).await.unwrap().unwrap();
        assert_eq!(row.recovery_attempts, 1, "{case}");

        // Another claim's rows are not this one's.
        assert_eq!(
            sys.start_queued_workflows(&queue, "exec-1", "v1", "claim-2", None, 0, 0)
                .await
                .unwrap(),
            Dequeued::Stopped(DequeueStop::Concurrency),
            "{case}"
        );
    }
}

/// The same for a partitioned sweep, whose batches share one token: a batch whose answer was lost
/// returns its own rows, and none an earlier batch already returned.
#[tokio::test]
async fn a_sweep_whose_answer_was_lost_returns_each_row_once() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};

    let (sys, db) = sysdb_with(&two_per_batch()).await;
    if skip_dequeue_completeness(&db) {
        return;
    }
    for lost in answers_lost_at_commit() {
        let name = unique_queue("lost-sweep");
        let queue = partitioned_queue(&sys, name).await;
        // Batches of two, so the second of three is the one that fails.
        let ids: Vec<String> = (0..5).map(|i| format!("{name}-{i}")).collect();
        for (i, id) in ids.iter().enumerate() {
            enqueue_row(&sys, id, name, Some(&format!("p{i}")), 0, "v1").await;
        }

        let case = format!("{lost:?}");
        let (hits, lost) = (
            Arc::new(AtomicUsize::new(0)),
            Arc::new(Mutex::new(Some(lost))),
        );
        let hook = dbos::__test_hooks::on(
            dbos::__test_hooks::points::QUEUE_CLAIM_COMMIT,
            name,
            move || {
                let failure = match hits.fetch_add(1, Ordering::SeqCst) {
                    1 => lost.lock().unwrap().take(),
                    _ => None,
                };
                async move { failure.map_or(Ok(()), Err) }
            },
        );
        let started = sys
            .start_queued_partitioned_workflows(&queue, "exec-1", "v1", "claim", None)
            .await
            .unwrap();
        assert_eq!(started, ids, "{case}");
        assert_eq!(hook.fired(), 3, "{case}: a batch claimed again");
    }
}

/// A claim that failed without committing anything reports its own failure.
#[tokio::test]
async fn a_failed_claim_that_took_nothing_is_still_an_error() {
    let (sys, _db) = sysdb().await;
    let name = unique_queue("failed-claim");
    sys.upsert_queue(&NewQueue::new(name), OnExistingQueue::Update)
        .await
        .unwrap();
    let queue = sys.get_queue(name).await.unwrap().unwrap();
    enqueue_row(&sys, name, name, None, 0, "v1").await;

    let _hook = dbos::__test_hooks::fail_once(
        dbos::__test_hooks::points::QUEUE_CLAIM,
        name,
        Error::Backend(BackendError {
            message: "injected before the claim".to_owned(),
            sqlstate: Some("42501".to_owned()),
            kind: BackendErrorKind::Other,
        }),
    );
    let failed = sys
        .start_queued_workflows(&queue, "exec-1", "v1", "claim", None, 0, 0)
        .await
        .unwrap_err();
    assert!(
        matches!(&failed, Error::Backend(e) if e.sqlstate.as_deref() == Some("42501")),
        "{failed:?}"
    );
    let row = sys.get_workflow(name).await.unwrap().unwrap();
    assert_eq!(row.status, WorkflowState::Enqueued);
}

/// Enqueues one workflow with the priority, version and partition key given.
async fn enqueue_row(
    sys: &PostgresSystemDatabase,
    id: &str,
    queue: &str,
    partition: Option<&str>,
    priority: i32,
    version: &str,
) {
    let wf = NewWorkflow {
        queue_name: Some(queue),
        queue_partition_key: partition,
        priority,
        application_version: Some(version),
        ..NewWorkflow::new(id)
    };
    sys.init_workflow(&wf, None, WorkflowIdReusePolicy::ReturnExisting)
        .await
        .unwrap();
}

/// How many of a queue's workflows are `PENDING`, by partition key.
async fn pending_by_partition(
    db: &support::TestDatabase,
    queue: &str,
) -> std::collections::BTreeMap<Option<String>, i64> {
    sqlx::query_as::<_, (Option<String>, i64)>(
        r#"SELECT queue_partition_key, count(*) FROM "dbos"."workflow_status"
           WHERE queue_name = $1 AND status = 'PENDING' GROUP BY queue_partition_key"#,
    )
    .bind(queue)
    .fetch_all(&db.pool().await)
    .await
    .unwrap()
    .into_iter()
    .collect()
}

/// Whether a claim failed because CockroachDB's `SERIALIZABLE` refused it, which is how that
/// backend, taking no claim locks, stops two claimers spending one budget.
fn refused_by_serializable(error: &Error) -> bool {
    matches!(error, Error::Backend(backend) if backend.sqlstate.as_deref() == Some("40001"))
}

/// Whether a budgeted claim on CockroachDB lost its race: refused by `SERIALIZABLE`, or, on some
/// versions, by its `FOR UPDATE NOWAIT` finding the head locked (`55P03`).
fn lost_budgeted_claim(error: &Error) -> bool {
    refused_by_serializable(error)
        || matches!(error, Error::Backend(backend) if backend.sqlstate.as_deref() == Some("55P03"))
}

/// The limits a claimer that misses a new head is tested under.
enum MissedHead {
    /// `concurrency = 1`, and the new head outranks the one the paused claimer took.
    HigherPriority,
    /// `concurrency = 1`, and the new head is another application version's, which the paused
    /// claimer does not select.
    OtherVersion,
    /// `partition_concurrency = 1` with a partition rate limit, which keeps the queue off the
    /// batched sweep, and the new head outranks the paused claimer's in the same partition.
    PartitionHigherPriority,
    /// A partitioned queue with `concurrency = 1`, and the new head is in another partition: two
    /// claimers on different keys still spend one queue-wide budget, so they must take the same
    /// lock, the queue's.
    CrossPartition,
}

/// **Two claimers that pick different heads do not both spend one budget.**
///
/// Claimer B selects and locks its head, and is held there by a hook before it marks the head
/// `PENDING`. A head B cannot see is enqueued — it outranks B's, or only another version claims it
/// — and claimer A claims through another handle. A locks a different row than B, so no row lock
/// makes the two collide: without a lock on the budget itself both commit, and a limit of one
/// runs two workflows. The claim lock makes A wait its turn instead: it claims nothing, and says
/// why.
async fn a_claimer_missing_a_new_head_does_not_overspend(case: MissedHead) {
    use std::sync::{Arc, Mutex};

    let (sys, db) = sysdb().await;
    let name = unique_queue("claim-lock");
    let (queue, partition, partition_a) = match case {
        MissedHead::HigherPriority | MissedHead::OtherVersion => (
            NewQueue {
                concurrency: Some(1),
                ..NewQueue::new(name)
            },
            None,
            None,
        ),
        MissedHead::CrossPartition => (
            NewQueue {
                concurrency: Some(1),
                partition_concurrency: Some(1),
                ..NewQueue::new(name)
            },
            Some("p0"),
            Some("p1"),
        ),
        MissedHead::PartitionHigherPriority => (
            NewQueue {
                partition_concurrency: Some(1),
                partition_rate_limit: Some(RateLimit {
                    limit: 100,
                    period: std::time::Duration::from_secs(60),
                }),
                ..NewQueue::new(name)
            },
            Some("p"),
            Some("p"),
        ),
    };
    sys.upsert_queue(&queue, OnExistingQueue::Update)
        .await
        .unwrap();
    let queue = sys.get_queue(name).await.unwrap().unwrap();
    let version_b = "v1";
    let version_a = match case {
        MissedHead::OtherVersion => "v2",
        _ => version_b,
    };
    enqueue_row(&sys, "wf-head-b", name, partition, 5, version_b).await;

    let other = Arc::new(PostgresSystemDatabase::from_pool(
        db.pool().await,
        &Settings::default(),
    ));
    let claimed_a = Arc::new(Mutex::new(None));
    let hook = dbos::__test_hooks::on(dbos::__test_hooks::points::QUEUE_CLAIM, name, {
        let (other, claimed_a, queue) = (Arc::clone(&other), Arc::clone(&claimed_a), queue.clone());
        move || {
            let (other, claimed_a, queue) =
                (Arc::clone(&other), Arc::clone(&claimed_a), queue.clone());
            async move {
                // Once: A's own claim reaches this point too, and must run straight through.
                if claimed_a.lock().unwrap().is_some() {
                    return Ok(());
                }
                *claimed_a.lock().unwrap() = Some(Ok(Dequeued::Started(Vec::new())));
                enqueue_row(&other, "wf-head-a", name, partition_a, 1, version_a).await;
                let result = other
                    .start_queued_workflows(
                        &queue,
                        "exec-a",
                        version_a,
                        "claim-a",
                        partition_a,
                        0,
                        0,
                    )
                    .await;
                *claimed_a.lock().unwrap() = Some(result);
                Ok(())
            }
        }
    });

    let claimed_b = sys
        .start_queued_workflows(&queue, "exec-b", version_b, "claim-b", partition, 0, 0)
        .await;
    assert!(hook.fired() >= 1, "claimer B never reached its claim");
    drop(hook);
    let claimed_a = claimed_a
        .lock()
        .unwrap()
        .take()
        .expect("claimer A never ran");

    let partition = partition.map(str::to_owned);
    let pending = pending_by_partition(&db, name).await;
    if matches!(db.backend(), Backend::Cockroach) {
        // No claim lock there: `SERIALIZABLE` refuses whichever claimer would overspend.
        for result in [&claimed_a, &claimed_b] {
            if let Err(error) = result {
                assert!(lost_budgeted_claim(error), "{error}");
            }
        }
        assert!(
            pending.values().sum::<i64>() <= 1,
            "a limit of one admitted {pending:?}"
        );
        return;
    }

    assert_eq!(
        pending,
        [(partition, 1)].into(),
        "a limit of one admitted one"
    );
    let expected_stop = match case {
        MissedHead::PartitionHigherPriority => DequeueStop::PartitionClaimLock,
        _ => DequeueStop::ClaimLock,
    };
    assert_eq!(
        claimed_a.unwrap(),
        Dequeued::Stopped(expected_stop),
        "claimer A should have found the budget's lock held"
    );
    assert_eq!(claimed_b.unwrap().started(), ["wf-head-b"]);
    assert_eq!(
        sys.get_workflow("wf-head-a").await.unwrap().unwrap().status,
        WorkflowState::Enqueued
    );
}

#[tokio::test]
async fn a_claimer_missing_a_higher_priority_head_does_not_overspend() {
    a_claimer_missing_a_new_head_does_not_overspend(MissedHead::HigherPriority).await;
}

#[tokio::test]
async fn a_claimer_missing_another_versions_head_does_not_overspend() {
    a_claimer_missing_a_new_head_does_not_overspend(MissedHead::OtherVersion).await;
}

#[tokio::test]
async fn a_partition_claimer_missing_a_higher_priority_head_does_not_overspend() {
    a_claimer_missing_a_new_head_does_not_overspend(MissedHead::PartitionHigherPriority).await;
}

#[tokio::test]
async fn claimers_on_different_partitions_share_the_queue_wide_lock() {
    a_claimer_missing_a_new_head_does_not_overspend(MissedHead::CrossPartition).await;
}

/// **Two sweeps that pick different heads in one partition do not both start them.**
///
/// Sweep B is held by a hook at `point`. A head that outranks B's in `p0` is enqueued, with
/// another in `p1`, and sweep A runs through another handle: it sees the new head as `p0`'s, a
/// different row than B's. Without a lock on the partition itself both commit, and a partition
/// limited to one runs two workflows.
///
/// - Held at [`PARTITION_CLAIM`], B has picked its head under `p0`'s lock, so A passes `p0` by and
///   claims only `p1`, and B claims its head.
/// - Held at [`PARTITION_LOCKS`], B has no lock yet, so A claims both new heads, and B, picking
///   `p0`'s head again under the lock, finds A's claim running there and claims nothing.
///
/// [`PARTITION_CLAIM`]: dbos::__test_hooks::points::PARTITION_CLAIM
/// [`PARTITION_LOCKS`]: dbos::__test_hooks::points::PARTITION_LOCKS
async fn a_sweep_missing_a_new_head_never_coadmits(point: &'static str) {
    use std::sync::{Arc, Mutex};

    let (sys, db) = sysdb().await;
    let name = unique_queue("sweep-new-head");
    let queue = partitioned_queue(&sys, name).await;
    enqueue_row(&sys, "wf-old-head", name, Some("p0"), 5, "v1").await;

    let other = Arc::new(PostgresSystemDatabase::from_pool(
        db.pool().await,
        &Settings::default(),
    ));
    let swept_a = Arc::new(Mutex::new(None));
    let hook = dbos::__test_hooks::on(point, name, {
        let (other, swept_a, queue) = (Arc::clone(&other), Arc::clone(&swept_a), queue.clone());
        move || {
            let (other, swept_a, queue) = (Arc::clone(&other), Arc::clone(&swept_a), queue.clone());
            async move {
                // Once: A's own sweep reaches this point too, and must run straight through.
                if swept_a.lock().unwrap().is_some() {
                    return Ok(());
                }
                *swept_a.lock().unwrap() = Some(Ok(Vec::new()));
                enqueue_row(&other, "wf-new-head", name, Some("p0"), 1, "v1").await;
                enqueue_row(&other, "wf-other-head", name, Some("p1"), 5, "v1").await;
                let result = other
                    .start_queued_partitioned_workflows(&queue, "exec-a", "v1", "claim-a", None)
                    .await;
                *swept_a.lock().unwrap() = Some(result);
                Ok(())
            }
        }
    });

    let swept_b = sys
        .start_queued_partitioned_workflows(&queue, "exec-b", "v1", "claim-b", None)
        .await;
    assert!(hook.fired() >= 1, "sweep B never reached the hook");
    drop(hook);
    let swept_a = swept_a.lock().unwrap().take().expect("sweep A never ran");

    let pending = pending_by_partition(&db, name).await;
    for (partition, count) in &pending {
        assert!(
            *count <= 1,
            "partition {partition:?} runs {count} workflows"
        );
    }
    if matches!(db.backend(), Backend::Cockroach) {
        // No partition lock there: `SERIALIZABLE` refuses the sweep that would co-admit. Which
        // heads each sweep then claims is not exact either, since a `SKIP LOCKED` there can pass
        // over a row enqueued moments ago.
        for result in [&swept_a, &swept_b] {
            if let Err(error) = result {
                assert!(refused_by_serializable(error), "{error}");
            }
        }
        return;
    }
    let (expected_a, expected_b): (&[&str], &[&str]) =
        if point == dbos::__test_hooks::points::PARTITION_CLAIM {
            (&["wf-other-head"], &["wf-old-head"])
        } else {
            (&["wf-new-head", "wf-other-head"], &[])
        };
    assert_eq!(swept_a.unwrap(), expected_a);
    assert_eq!(swept_b.unwrap(), expected_b);
    assert_eq!(
        pending,
        [(Some("p0".to_owned()), 1), (Some("p1".to_owned()), 1)].into()
    );
}

#[tokio::test]
async fn a_sweep_missing_a_new_head_while_holding_the_partition_lock_never_coadmits() {
    a_sweep_missing_a_new_head_never_coadmits(dbos::__test_hooks::points::PARTITION_CLAIM).await;
}

#[tokio::test]
async fn a_sweep_missing_a_new_head_before_the_partition_lock_never_coadmits() {
    a_sweep_missing_a_new_head_never_coadmits(dbos::__test_hooks::points::PARTITION_LOCKS).await;
}

/// Enqueues one workflow on each of `count` partitions of `queue`, named `p000`, `p001` and so on,
/// returning their ids in partition order.
async fn enqueue_across_partitions(
    sys: &PostgresSystemDatabase,
    queue: &str,
    count: usize,
) -> Vec<String> {
    let mut ids = Vec::with_capacity(count);
    for n in 0..count {
        let id = format!("wf-{n:03}");
        enqueue_row(sys, &id, queue, Some(&format!("p{n:03}")), 0, "v1").await;
        ids.push(id);
    }
    ids
}

/// **A sweep claims at most its cap's worth of partitions, in key order, and the next sweep the
/// rest.**
///
/// The cap is a bound on one sweep's work, not on what is dequeued: a partition past it waits for
/// the next poll, and the partitions this sweep claimed are passed by then, as their heads run.
#[tokio::test]
async fn a_sweep_claims_at_most_its_cap_and_the_next_one_the_rest() {
    let (sys, db) = sysdb_with(&Settings {
        partition_sweep_cap: 3,
        ..Settings::default()
    })
    .await;
    if skip_dequeue_completeness(&db) {
        return;
    }
    let name = unique_queue("sweep-cap");
    let queue = partitioned_queue(&sys, name).await;
    let ids = enqueue_across_partitions(&sys, name, 5).await;

    let first = sys
        .start_queued_partitioned_workflows(&queue, "exec-1", "v1", "claim", None)
        .await
        .unwrap();
    assert_eq!(first, ids[..3], "the cap's worth, the lowest keys first");

    let second = sys
        .start_queued_partitioned_workflows(&queue, "exec-1", "v1", "claim", None)
        .await
        .unwrap();
    assert_eq!(second, ids[3..], "the rest, on the next sweep");
}

/// **The tighter of the cap and the caller's budget bounds a sweep, and decides its order.**
///
/// Under the cap the sweep reaches every partition it may, so it takes them in key order. When the
/// budget is tighter it does not, and taking the lowest keys every time would starve the rest, so
/// it takes them at random.
#[tokio::test]
async fn the_tighter_of_the_cap_and_the_budget_bounds_a_sweep() {
    let (sys, db) = sysdb_with(&Settings {
        partition_sweep_cap: 3,
        ..Settings::default()
    })
    .await;
    if skip_dequeue_completeness(&db) {
        return;
    }
    let name = unique_queue("sweep-cap-or-budget");
    let queue = partitioned_queue(&sys, name).await;
    let ids = enqueue_across_partitions(&sys, name, 6).await;

    // A budget looser than the cap: the cap binds, in key order.
    let capped = sys
        .start_queued_partitioned_workflows(&queue, "exec-1", "v1", "claim", Some(5))
        .await
        .unwrap();
    assert_eq!(capped, ids[..3]);

    // A budget tighter than the cap: the budget binds, from what is left.
    let budgeted = sys
        .start_queued_partitioned_workflows(&queue, "exec-1", "v1", "claim", Some(2))
        .await
        .unwrap();
    assert_eq!(budgeted.len(), 2);
    assert!(
        budgeted.iter().all(|id| ids[3..].contains(id)),
        "claimed {budgeted:?}, which the first sweep already had"
    );
}

/// A handle with default settings sweeps with the crate's bounds.
#[test]
fn the_default_sweep_bounds_are_the_crates_constants() {
    let settings = Settings::default();
    assert_eq!(settings.partition_sweep_cap, PARTITIONED_DEQUEUE_SWEEP_CAP);
    assert_eq!(
        settings.partition_batch_size,
        PARTITIONED_DEQUEUE_BATCH_SIZE
    );
}

/// An error a hook makes a sweep fail with, which nothing retries.
fn injected_failure() -> Error {
    Error::Backend(BackendError {
        message: "injected by a test hook".to_owned(),
        sqlstate: None,
        kind: BackendErrorKind::Other,
    })
}

/// **A batch that fails after an earlier one committed still returns the committed claims.**
///
/// Each batch commits on its own, so the first batch's heads are `PENDING` by the time the second
/// fails. Returning the failure instead would leave them claimed and never dispatched, gating
/// their partitions until recovery. The sweep stops at the failure, and the next one claims the
/// rest, its partitions' locks having been released with the failed batch.
#[tokio::test]
async fn a_failed_batch_keeps_the_claims_of_the_batches_before_it() {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    let (sys, db) = sysdb_with(&two_per_batch()).await;
    if skip_dequeue_completeness(&db) {
        return;
    }
    let name = unique_queue("sweep-batch-fails");
    let queue = partitioned_queue(&sys, name).await;
    // One partition more than a batch of two holds, so the sweep runs two batches.
    let ids = enqueue_across_partitions(&sys, name, 3).await;

    let batches = Arc::new(AtomicUsize::new(0));
    let hook = dbos::__test_hooks::on(dbos::__test_hooks::points::PARTITION_CLAIM, name, {
        let batches = Arc::clone(&batches);
        move || {
            let second = batches.fetch_add(1, Ordering::SeqCst) == 1;
            async move {
                if second {
                    return Err(injected_failure());
                }
                Ok(())
            }
        }
    });
    let started = sys
        .start_queued_partitioned_workflows(&queue, "exec-1", "v1", "claim", None)
        .await
        .expect("the first batch's claims should be returned, not the second's failure");
    assert_eq!(hook.fired(), 2);
    drop(hook);
    assert_eq!(started, ids[..2]);
    let last = ids.last().unwrap();
    assert_eq!(
        sys.get_workflow(last).await.unwrap().unwrap().status,
        WorkflowState::Enqueued,
        "the failed batch claimed nothing"
    );

    // The failed batch's locks went with its transaction. That connection is returned to the
    // pool, and rolled back, in the background, so the next sweep may need a moment to find them.
    let mut next = Vec::new();
    for _ in 0..20 {
        next = sys
            .start_queued_partitioned_workflows(&queue, "exec-1", "v1", "claim", None)
            .await
            .unwrap();
        if !next.is_empty() {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    assert_eq!(next, [last.as_str()]);
}

/// **A batch that loses its connection ends the sweep like any other failure**: the sweep returns
/// what earlier batches claimed, and the next one claims the rest.
#[tokio::test]
async fn a_batch_that_loses_its_connection_ends_the_sweep() {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    let (sys, db) = sysdb_with(&two_per_batch()).await;
    if skip_dequeue_completeness(&db) {
        return;
    }
    let name = unique_queue("sweep-batch-loses-connection");
    let queue = partitioned_queue(&sys, name).await;
    let ids = enqueue_across_partitions(&sys, name, 3).await;

    // The second batch loses its connection before it claims the last partition.
    let batches = Arc::new(AtomicUsize::new(0));
    let hook = dbos::__test_hooks::on(dbos::__test_hooks::points::PARTITION_CLAIM, name, {
        let batches = Arc::clone(&batches);
        move || {
            let second = batches.fetch_add(1, Ordering::SeqCst) == 1;
            async move {
                if second {
                    return Err(Error::Backend(BackendError {
                        message: "connection lost, injected by a test hook".to_owned(),
                        sqlstate: None,
                        kind: BackendErrorKind::Connection,
                    }));
                }
                Ok(())
            }
        }
    });
    let started = sys
        .start_queued_partitioned_workflows(&queue, "exec-1", "v1", "claim", None)
        .await
        .expect("the first batch's claims should be returned, not the second's failure");
    assert_eq!(hook.fired(), 2, "the failed batch was retried");
    drop(hook);
    assert_eq!(started, ids[..2]);
    let last = sys.get_workflow(&ids[2]).await.unwrap().unwrap();
    assert_eq!(last.status, WorkflowState::Enqueued);
}

/// **A sweep's search for partitions runs once**: a conflict or a lost connection there is returned,
/// for the poll loop to answer, and nothing is claimed.
#[tokio::test]
async fn a_failed_search_for_partitions_fails_the_sweep() {
    let (sys, _db) = sysdb().await;
    for (case, sqlstate, kind) in [
        ("conflict", Some("40001"), BackendErrorKind::Conflict),
        ("connection", None, BackendErrorKind::Connection),
    ] {
        let name = unique_queue(&format!("sweep-search-{case}"));
        let queue = partitioned_queue(&sys, name).await;
        let ids = enqueue_across_partitions(&sys, name, 1).await;
        let failure = Error::Backend(BackendError {
            message: format!("injected: {case}"),
            sqlstate: sqlstate.map(str::to_owned),
            kind,
        });
        let hook = dbos::__test_hooks::fail_once(
            dbos::__test_hooks::points::PARTITION_WALK,
            name,
            failure.clone(),
        );
        let failed = sys
            .start_queued_partitioned_workflows(&queue, "exec-1", "v1", "claim", None)
            .await
            .expect_err("the search was made again");
        assert_eq!(failed, failure);
        assert_eq!(hook.fired(), 1, "{case}");
        let row = sys.get_workflow(&ids[0]).await.unwrap().unwrap();
        assert_eq!(row.status, WorkflowState::Enqueued, "{case}");
    }
}

/// A batch that fails before any batch committed fails the sweep, which claimed nothing, and the
/// next sweep claims every partition.
#[tokio::test]
async fn a_failed_first_batch_fails_the_sweep() {
    let (sys, db) = sysdb().await;
    if skip_dequeue_completeness(&db) {
        return;
    }
    let name = unique_queue("sweep-first-batch-fails");
    let queue = partitioned_queue(&sys, name).await;
    let ids = enqueue_across_partitions(&sys, name, 2).await;

    let hook = dbos::__test_hooks::fail_once(
        dbos::__test_hooks::points::PARTITION_CLAIM,
        name,
        injected_failure(),
    );
    let failed = sys
        .start_queued_partitioned_workflows(&queue, "exec-1", "v1", "claim", None)
        .await;
    assert!(
        matches!(&failed, Err(Error::Backend(backend)) if backend.message.contains("injected")),
        "{failed:?}"
    );
    assert_eq!(hook.fired(), 1);
    drop(hook);
    for id in &ids {
        assert_eq!(
            sys.get_workflow(id).await.unwrap().unwrap().status,
            WorkflowState::Enqueued
        );
    }

    let mut next = Vec::new();
    for _ in 0..20 {
        next = sys
            .start_queued_partitioned_workflows(&queue, "exec-1", "v1", "claim", None)
            .await
            .unwrap();
        if !next.is_empty() {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    assert_eq!(next, ids);
}

/// A sweep takes one workflow per partition, and will not take a second while the first runs.
#[tokio::test]
async fn a_sweep_takes_one_head_per_partition() {
    let (sys, db) = sysdb().await;
    if skip_dequeue_completeness(&db) {
        return;
    }
    let queue = partitioned_queue(&sys, "orders").await;

    for partition in ["alpha", "beta"] {
        for n in 0..2 {
            enqueue_partitioned(&sys, &format!("wf-{partition}-{n}"), "orders", partition).await;
        }
    }

    let mut started = sys
        .start_queued_partitioned_workflows(&queue, "exec-1", "v1", "claim", None)
        .await
        .unwrap();
    started.sort();
    assert_eq!(
        started,
        ["wf-alpha-0", "wf-beta-0"],
        "the head of each partition, never two from one",
    );

    // The PENDING head gates its partition, so a second sweep takes nothing.
    assert!(
        sys.start_queued_partitioned_workflows(&queue, "exec-1", "v1", "claim", None)
            .await
            .unwrap()
            .is_empty(),
        "a partition whose head is running is not eligible",
    );

    // Once the head finishes, the next one becomes available.
    sys.record_workflow_outcome(
        "wf-alpha-0",
        Outcome::Output(Some("\"done\"")),
        &owner_token(&sys, "wf-alpha-0").await,
    )
    .await
    .unwrap();
    assert_eq!(
        sys.start_queued_partitioned_workflows(&queue, "exec-1", "v1", "claim", None)
            .await
            .unwrap(),
        ["wf-alpha-1"],
    );
}

/// A sweep refuses a queue whose settings make its admission control unsound.
#[tokio::test]
async fn a_sweep_refuses_an_unsuitable_queue() {
    let (sys, _db) = sysdb().await;

    let unsuitable = [
        // Not partitioned at all.
        NewQueue {
            concurrency: Some(1),
            ..NewQueue::new("plain")
        },
        // Partitioned and single, but rate limited queue-wide — which needs the counting a sweep
        // omits.
        NewQueue {
            partition_concurrency: Some(1),
            rate_limit: Some(RateLimit {
                limit: 5,
                period: std::time::Duration::from_secs(1),
            }),
            ..NewQueue::new("limited")
        },
        // A per-partition limit above one has to be counted, ...
        NewQueue {
            partition_concurrency: Some(2),
            ..NewQueue::new("wide-partition")
        },
        // ... a queue-wide limit beside it is a second population to count, ...
        NewQueue {
            concurrency: Some(4),
            partition_concurrency: Some(1),
            ..NewQueue::new("also-global")
        },
        // ... and a per-partition rate limit is a window, which the sweep never opens.
        NewQueue {
            partition_concurrency: Some(1),
            partition_rate_limit: Some(RateLimit {
                limit: 5,
                period: std::time::Duration::from_secs(1),
            }),
            ..NewQueue::new("partition-limited")
        },
    ];

    for queue in unsuitable {
        sys.upsert_queue(&queue, OnExistingQueue::Update)
            .await
            .unwrap();
        let registered = sys.get_queue(queue.name).await.unwrap().unwrap();
        let result = sys
            .start_queued_partitioned_workflows(&registered, "exec-1", "v1", "claim", None)
            .await;
        assert!(
            matches!(
                result,
                Err(Error::InvalidInput { ref field, .. }) if field == "queue"
            ),
            "{} should be refused, got {result:?}",
            queue.name,
        );
    }
}

/// A sweep takes only this application's partitions, and claims what it starts.
#[tokio::test]
async fn a_sweep_stays_within_an_application() {
    let db = test_database().await;
    if skip_dequeue_completeness(&db) {
        return;
    }
    let pool = db.pool().await;
    let alpha = PostgresSystemDatabase::from_pool(
        pool.clone(),
        &Settings {
            application_name: Some("alpha"),
            ..Settings::default()
        },
    );
    let beta = PostgresSystemDatabase::from_pool(
        pool.clone(),
        &Settings {
            application_name: Some("beta"),
            ..Settings::default()
        },
    );
    let queue = partitioned_queue(&alpha, "orders").await;

    enqueue_partitioned(&alpha, "wf-alpha", "orders", "p1").await;
    enqueue_partitioned(&beta, "wf-beta", "orders", "p2").await;

    assert_eq!(
        alpha.get_queue_partitions("orders").await.unwrap(),
        ["p1"],
        "beta's partition is not alpha's to poll",
    );
    assert_eq!(
        alpha
            .start_queued_partitioned_workflows(&queue, "exec-1", "v1", "claim", None)
            .await
            .unwrap(),
        ["wf-alpha"],
    );
    assert_eq!(
        alpha.get_workflow("wf-beta").await.unwrap().unwrap().status,
        WorkflowState::Enqueued,
    );
}

/// An update changes the fields it names and leaves the rest, including clearing to NULL.
#[tokio::test]
async fn an_update_changes_only_what_it_names() {
    let (sys, _db) = sysdb().await;
    let queue = NewQueue {
        concurrency: Some(4),
        worker_concurrency: Some(2),
        rate_limit: Some(RateLimit {
            limit: 10,
            period: std::time::Duration::from_secs(1),
        }),
        polling_interval: std::time::Duration::from_millis(500),
        ..NewQueue::new("orders")
    };
    sys.upsert_queue(&queue, OnExistingQueue::Update)
        .await
        .unwrap();

    // Set one field, clear another, leave the rest alone.
    sys.update_queue(
        "orders",
        &QueueUpdate {
            concurrency: Change::Set(Some(9)),
            worker_concurrency: Change::Set(None),
            ..QueueUpdate::default()
        },
        &|_, _| Ok(()),
    )
    .await
    .unwrap();

    let read = sys.get_queue("orders").await.unwrap().unwrap();
    assert_eq!(read.concurrency, Some(9), "named and set");
    assert_eq!(read.worker_concurrency, None, "named and cleared");
    assert_eq!(
        read.rate_limit,
        Some(RateLimit {
            limit: 10,
            period: std::time::Duration::from_secs(1),
        }),
        "not named, so untouched",
    );
    assert_eq!(read.polling_interval, std::time::Duration::from_millis(500));
}

/// A rate limit moves as one value: both columns or neither.
#[tokio::test]
async fn an_update_moves_a_rate_limit_whole() {
    let (sys, db) = sysdb().await;
    let pool = db.pool().await;
    let queue = NewQueue {
        rate_limit: Some(RateLimit {
            limit: 10,
            period: std::time::Duration::from_secs(1),
        }),
        ..NewQueue::new("orders")
    };
    sys.upsert_queue(&queue, OnExistingQueue::Update)
        .await
        .unwrap();

    sys.update_queue(
        "orders",
        &QueueUpdate {
            rate_limit: Change::Set(Some(RateLimit {
                limit: 3,
                period: std::time::Duration::from_millis(250),
            })),
            ..QueueUpdate::default()
        },
        &|_, _| Ok(()),
    )
    .await
    .unwrap();
    assert_eq!(
        sys.get_queue("orders").await.unwrap().unwrap().rate_limit,
        Some(RateLimit {
            limit: 3,
            period: std::time::Duration::from_millis(250),
        }),
    );

    // Clearing takes both columns, so no half-limit can be left behind.
    sys.update_queue(
        "orders",
        &QueueUpdate {
            rate_limit: Change::Set(None),
            ..QueueUpdate::default()
        },
        &|_, _| Ok(()),
    )
    .await
    .unwrap();
    assert_eq!(
        sys.get_queue("orders").await.unwrap().unwrap().rate_limit,
        None
    );
    let columns: (Option<i32>, Option<f64>) = sqlx::query_as(
        r#"SELECT "rate_limit_max", "rate_limit_period_sec" FROM "dbos"."queues" WHERE "name" = $1"#,
    )
    .bind("orders")
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(columns, (None, None), "both columns cleared, not one");
}

/// An update naming nothing touches the row at all, including its `updated_at`.
#[tokio::test]
async fn an_empty_update_is_a_no_op() {
    let (sys, db) = sysdb().await;
    let pool = db.pool().await;
    sys.upsert_queue(&NewQueue::new("orders"), OnExistingQueue::Update)
        .await
        .unwrap();

    let before: i64 =
        sqlx::query_scalar(r#"SELECT "updated_at" FROM "dbos"."queues" WHERE "name" = $1"#)
            .bind("orders")
            .fetch_one(&pool)
            .await
            .unwrap();

    tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    sys.update_queue("orders", &QueueUpdate::default(), &|_, _| Ok(()))
        .await
        .unwrap();

    let after: i64 =
        sqlx::query_scalar(r#"SELECT "updated_at" FROM "dbos"."queues" WHERE "name" = $1"#)
            .bind("orders")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(before, after, "an empty update records no write");
}

/// A refusal rolls the transaction back, so the row the validator judged is the row that stays.
///
/// The point of validating inside the write's transaction rather than before it: nothing lands,
/// and nothing else moved the row while it was being judged.
#[tokio::test]
async fn a_refused_update_writes_nothing() {
    let (sys, db) = sysdb().await;
    let pool = db.pool().await;
    sys.upsert_queue(&NewQueue::new("orders"), OnExistingQueue::Update)
        .await
        .unwrap();

    let before: i64 =
        sqlx::query_scalar(r#"SELECT "updated_at" FROM "dbos"."queues" WHERE "name" = $1"#)
            .bind("orders")
            .fetch_one(&pool)
            .await
            .unwrap();

    tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    let error = sys
        .update_queue(
            "orders",
            &QueueUpdate {
                concurrency: Change::Set(Some(4)),
                ..QueueUpdate::default()
            },
            &|_, merged| {
                // The row as it would be, not the row as it is — which is the whole reason the
                // caller is handed something rather than asked to look the queue up itself.
                assert_eq!(
                    merged.concurrency,
                    Some(4),
                    "the merged row is what is judged"
                );
                Err(Error::InvalidInput {
                    field: "concurrency".into(),
                    detail: "refused by the caller".to_owned(),
                })
            },
        )
        .await
        .unwrap_err();
    assert!(
        matches!(&error, Error::InvalidInput { field, .. } if field == "concurrency"),
        "the caller's own refusal comes back, got {error:?}"
    );

    let read = sys.get_queue("orders").await.unwrap().unwrap();
    assert_eq!(read.concurrency, None, "the refused write did not land");
    let after: i64 =
        sqlx::query_scalar(r#"SELECT "updated_at" FROM "dbos"."queues" WHERE "name" = $1"#)
            .bind("orders")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(before, after, "not even `updated_at` moved");
}

/// A name that matches nothing is refused rather than passing for success.
///
/// The row has to be read to validate against it, so its absence is known here rather than
/// inferred from a row count — the same answer `update_schedule` gives.
#[tokio::test]
async fn updating_a_queue_that_is_not_registered_is_refused() {
    let (sys, _db) = sysdb().await;

    let error = sys
        .update_queue(
            "orders",
            &QueueUpdate {
                concurrency: Change::Set(Some(4)),
                ..QueueUpdate::default()
            },
            &|_, _| Ok(()),
        )
        .await
        .unwrap_err();
    assert!(
        matches!(&error, Error::NotRegistered { kind, name } if kind == "Queue" && name == "orders"),
        "got {error:?}"
    );
}

/// The lookup answers who holds a key, so a losing enqueue can adopt the winner.
#[tokio::test]
async fn the_deduplication_key_holder_is_read_by_queue_and_key() {
    let (sys, _db) = sysdb().await;
    let wf = NewWorkflow {
        queue_name: Some("orders"),
        deduplication_id: Some("cart-1"),
        application_version: Some("v1"),
        ..NewWorkflow::new("wf-holder")
    };
    sys.init_workflow(&wf, None, WorkflowIdReusePolicy::ReturnExisting)
        .await
        .unwrap();

    assert_eq!(
        sys.get_deduplication_key_holder("orders", "cart-1")
            .await
            .unwrap()
            .as_deref(),
        Some("wf-holder")
    );

    // The key is scoped to its queue, and an unheld key is `None` rather than an error — the
    // caller retries its insert instead of reporting a conflict it can no longer see.
    assert_eq!(
        sys.get_deduplication_key_holder("shipping", "cart-1")
            .await
            .unwrap(),
        None
    );
    assert_eq!(
        sys.get_deduplication_key_holder("orders", "cart-2")
            .await
            .unwrap(),
        None
    );
}

/// Finishing releases the key, so the next submission under it succeeds.
///
/// Reaching a terminal status means going through `PENDING`, and the only route there is a dequeue
/// — `init_workflow`'s conflict path does not touch `status`, and `resume` enqueues rather than
/// starts. So this inherits the dequeue's CockroachDB caveat despite being a test about neither.
#[tokio::test]
async fn finishing_releases_the_deduplication_key() {
    let (sys, db) = sysdb().await;
    if skip_dequeue_completeness(&db) {
        return;
    }
    sys.upsert_queue(&NewQueue::new("orders"), OnExistingQueue::Update)
        .await
        .unwrap();
    let held = NewWorkflow {
        queue_name: Some("orders"),
        deduplication_id: Some("cart-1"),
        application_version: Some("v1"),
        ..NewWorkflow::new("wf-first")
    };
    sys.init_workflow(&held, None, WorkflowIdReusePolicy::ReturnExisting)
        .await
        .unwrap();

    // It has to reach a terminal status through `PENDING`, which is where the outcome lands. Both
    // steps are asserted rather than assumed: a dequeue that returned nothing leaves the workflow
    // `ENQUEUED`, the outcome write finds no `PENDING` row and reports `AlreadyFinished`, and the
    // key assertion below then fails for a reason that has nothing to do with deduplication.
    let registered = sys.get_queue("orders").await.unwrap().unwrap();
    assert_eq!(
        sys.start_queued_workflows(&registered, "exec-1", "v1", "claim", None, 0, 0)
            .await
            .unwrap()
            .started(),
        ["wf-first"],
    );
    assert_eq!(
        sys.record_workflow_outcome(
            "wf-first",
            Outcome::Output(Some("\"done\"")),
            &owner_token(&sys, "wf-first").await
        )
        .await
        .unwrap(),
        OutcomeWrite::Recorded,
    );

    assert_eq!(
        sys.get_deduplication_key_holder("orders", "cart-1")
            .await
            .unwrap(),
        None,
        "a finished workflow no longer holds its key"
    );

    // And the key is genuinely free: the unique index spans every status, so this insert would
    // fail if the finished row still carried it.
    let next = NewWorkflow {
        queue_name: Some("orders"),
        deduplication_id: Some("cart-1"),
        application_version: Some("v1"),
        ..NewWorkflow::new("wf-next")
    };
    sys.init_workflow(&next, None, WorkflowIdReusePolicy::ReturnExisting)
        .await
        .unwrap();
    assert_eq!(
        sys.get_deduplication_key_holder("orders", "cart-1")
            .await
            .unwrap()
            .as_deref(),
        Some("wf-next")
    );
}

/// The names a filter returns, which is what most of the listing assertions are about.
async fn schedule_names(sys: &PostgresSystemDatabase, filter: &ScheduleFilter<'_>) -> Vec<String> {
    sys.list_schedules(filter, None)
        .await
        .unwrap()
        .into_iter()
        .map(|s| s.schedule_name)
        .collect()
}

/// A schedule round-trips through the database unchanged.
#[tokio::test]
async fn a_schedule_round_trips() {
    let (sys, _db) = sysdb().await;
    let schedule = NewSchedule {
        schedule_id: Some("sch-1"),
        workflow_class_name: Some("Reports"),
        context: r#"{"tenant":"acme"}"#,
        last_fired_at: Some(Timestamp::from_epoch_ms(1_786_492_800_000)),
        automatic_backfill: true,
        cron_timezone: Some("Europe/London"),
        queue_name: Some("reports"),
        ..NewSchedule::new("nightly", "generate_report", "0 0 * * *")
    };
    sys.create_schedule(&schedule, None).await.unwrap();

    let stored = sys.get_schedule("nightly", None).await.unwrap().unwrap();
    assert_eq!(stored.schedule_id, "sch-1");
    assert_eq!(stored.schedule_name, "nightly");
    assert_eq!(stored.workflow_name, "generate_report");
    assert_eq!(stored.workflow_class_name.as_deref(), Some("Reports"));
    assert_eq!(stored.schedule, "0 0 * * *");
    assert_eq!(stored.status, ScheduleStatus::Active);
    assert_eq!(stored.context, r#"{"tenant":"acme"}"#);
    assert_eq!(
        stored.last_fired_at,
        Some(Timestamp::from_epoch_ms(1_786_492_800_000)),
        "the instant survives the column's ISO-8601 encoding"
    );
    assert!(stored.automatic_backfill);
    assert_eq!(stored.cron_timezone.as_deref(), Some("Europe/London"));
    assert_eq!(stored.queue_name.as_deref(), Some("reports"));

    assert_eq!(sys.get_schedule("no-such", None).await.unwrap(), None);
}

/// A value another implementation wrote reads back as the same instant this one would write.
#[tokio::test]
async fn a_peers_last_fired_at_spelling_is_read_as_an_instant() {
    let db = test_database().await;
    let pool = db.pool().await;
    let sys = PostgresSystemDatabase::from_pool(pool.clone(), &Settings::default());
    sys.create_schedule(
        &NewSchedule::new("nightly", "generate_report", "0 0 * * *"),
        None,
    )
    .await
    .unwrap();

    // The column is text, so each implementation writes its own spelling of the same instant,
    // and Conductor writes an explicit numeric offset rather than `Z` on purpose.
    for stored in [
        "2026-08-12T00:00:00.000Z",
        "2026-08-12T00:00:00Z",
        "2026-08-12T00:00:00+00:00",
        "2026-08-12T00:00:00.000000000Z",
        "2026-08-12T01:30:00+01:30",
    ] {
        sqlx::query(
            r#"UPDATE "dbos"."workflow_schedules" SET "last_fired_at" = $1
               WHERE "schedule_name" = $2"#,
        )
        .bind(stored)
        .bind("nightly")
        .execute(&pool)
        .await
        .unwrap();

        assert_eq!(
            sys.get_schedule("nightly", None)
                .await
                .unwrap()
                .unwrap()
                .last_fired_at,
            Some(Timestamp::from_epoch_ms(1_786_492_800_000)),
            "{stored:?} is the same instant"
        );
    }

    // A value that is not an instant at all is reported rather than read as never-fired.
    sqlx::query(
        r#"UPDATE "dbos"."workflow_schedules" SET "last_fired_at" = 'yesterday'
           WHERE "schedule_name" = $1"#,
    )
    .bind("nightly")
    .execute(&pool)
    .await
    .unwrap();
    assert!(matches!(
        sys.get_schedule("nightly", None).await,
        Err(Error::Malformed(_))
    ));
}

/// An id is generated when the caller supplies none, and it survives re-registration.
#[tokio::test]
async fn a_schedule_keeps_its_identity_across_a_re_apply() {
    let (sys, _db) = sysdb().await;
    sys.create_schedule(
        &NewSchedule::new("nightly", "generate_report", "0 0 * * *"),
        None,
    )
    .await
    .unwrap();
    let first = sys.get_schedule("nightly", None).await.unwrap().unwrap();
    assert!(!first.schedule_id.is_empty(), "an id is generated");

    // The definition moves; the identity and the runtime state do not.
    sys.set_schedule_status("nightly", ScheduleStatus::Paused, None)
        .await
        .unwrap();
    sys.update_schedule_last_fired_at("nightly", Timestamp::from_epoch_ms(1_786_492_800_000))
        .await
        .unwrap();
    sys.upsert_schedule(
        &NewSchedule {
            workflow_class_name: Some("Reports"),
            ..NewSchedule::new("nightly", "generate_report", "*/5 * * * *")
        },
        None,
    )
    .await
    .unwrap();

    let after = sys.get_schedule("nightly", None).await.unwrap().unwrap();
    assert_eq!(after.schedule_id, first.schedule_id, "the identity is kept");
    assert_eq!(after.schedule, "*/5 * * * *", "the definition moved");
    assert_eq!(after.workflow_class_name.as_deref(), Some("Reports"));
    assert_eq!(
        after.status,
        ScheduleStatus::Paused,
        "a redeployment does not resume a paused schedule"
    );
    assert_eq!(
        after.last_fired_at,
        Some(Timestamp::from_epoch_ms(1_786_492_800_000)),
        "nor forget where it had got to"
    );
}

/// Registering a name this application already holds is an error, not an update.
#[tokio::test]
async fn creating_a_schedule_twice_is_refused() {
    let (sys, _db) = sysdb().await;
    let schedule = NewSchedule::new("nightly", "generate_report", "0 0 * * *");
    sys.create_schedule(&schedule, None).await.unwrap();

    assert!(matches!(
        sys.create_schedule(&schedule, None).await,
        Err(Error::AlreadyRegistered { ref kind, ref name, .. }) if kind == "Schedule" && name == "nightly"
    ));

    // The id has its own unique index, and a collision on it is reported as itself rather than
    // as a name collision.
    let taken = sys.get_schedule("nightly", None).await.unwrap().unwrap();
    assert!(matches!(
        sys.create_schedule(
            &NewSchedule {
                schedule_id: Some(&taken.schedule_id),
                ..NewSchedule::new("hourly", "sweep", "0 * * * *")
            },
            None
        )
        .await,
        Err(Error::AlreadyRegistered { ref kind, .. }) if kind == "Schedule id"
    ));

    // The upsert is the way to re-register, and it leaves one row behind.
    sys.upsert_schedule(&schedule, None).await.unwrap();
    assert_eq!(
        sys.list_schedules(&ScheduleFilter::default(), None)
            .await
            .unwrap()
            .len(),
        1
    );
}

/// A peer's name is a collision the pre-check names, and a race is one it cannot.
#[tokio::test]
async fn a_creation_losing_to_a_peer_reports_what_it_can_see() {
    let db = test_database().await;
    let pool = db.pool().await;
    let alpha = PostgresSystemDatabase::from_pool(
        pool.clone(),
        &Settings {
            application_name: Some("alpha"),
            ..Settings::default()
        },
    );

    // Beta takes the name *while alpha is mid-call*: under READ COMMITTED alpha's resolve reads a
    // snapshot from before beta committed, so the insert is the first thing that can see it. On a
    // SERIALIZABLE backend the resolve gets another look — see the assertion at the end.
    // Beta's uncommitted insert makes the interleaving deterministic — alpha blocks on the unique
    // index until beta commits, rather than racing it.
    let mut beta_tx = pool.begin().await.unwrap();
    sqlx::query(
        r#"INSERT INTO "dbos"."workflow_schedules"
           (schedule_id, schedule_name, workflow_name, schedule, status, context, application_name)
           VALUES ($1, $2, $3, $4, 'ACTIVE', 'null', 'beta')"#,
    )
    .bind("sch-beta")
    .bind("nightly")
    .bind("generate_report")
    .bind("0 0 * * *")
    .execute(&mut *beta_tx)
    .await
    .unwrap();

    let racing = tokio::spawn(async move {
        alpha
            .create_schedule(
                &NewSchedule::new("nightly", "generate_report", "0 0 * * *"),
                None,
            )
            .await
    });
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;
    let started_waiting = std::time::Instant::now();
    beta_tx.commit().await.unwrap();
    assert!(
        started_waiting.elapsed() < std::time::Duration::from_millis(300),
        "beta's commit should be what releases alpha, not the other way round"
    );

    // **Which collision it reports depends on the isolation level, and both are true.**
    //
    // Under PostgreSQL's `READ COMMITTED` the resolve has already taken its snapshot, so the unique
    // index is the first thing to see beta — and an index does not know whose row it protected. So
    // the error says only that the name is taken; naming the holder would mean a second query on a
    // fresh transaction after every failure.
    //
    // CockroachDB is `SERIALIZABLE`: the conflict makes the statement retry, the resolve runs again
    // against a snapshot that now includes beta, and it can name the holder. Strictly the better
    // answer, and the same code produces both — so what is asserted is that the collision is
    // reported, not which sentence it uses.
    let outcome = racing.await.unwrap();
    assert!(
        matches!(
            outcome,
            Err(Error::AlreadyRegistered { ref kind, .. } | Error::RegisteredByAnother { ref kind, .. })
                if kind == "Schedule"
        ),
        "a peer that commits mid-call is a collision either way, got {outcome:?}"
    );

    // Committed before the call, the same collision is named exactly: the pre-check sees it.
    let alpha = PostgresSystemDatabase::from_pool(
        pool.clone(),
        &Settings {
            application_name: Some("alpha"),
            ..Settings::default()
        },
    );
    assert!(matches!(
        alpha
            .create_schedule(
                &NewSchedule::new("nightly", "generate_report", "0 0 * * *"),
                None
            )
            .await,
        Err(Error::RegisteredByAnother { ref kind, ref holder, .. }) if kind == "Schedule" && holder == "beta"
    ));
}

/// A peer's schedule name is a collision this layer cannot resolve.
#[tokio::test]
async fn a_schedule_name_held_by_another_application_is_refused() {
    let db = test_database().await;
    let pool = db.pool().await;
    let alpha = PostgresSystemDatabase::from_pool(
        pool.clone(),
        &Settings {
            application_name: Some("alpha"),
            ..Settings::default()
        },
    );
    let beta = PostgresSystemDatabase::from_pool(
        pool.clone(),
        &Settings {
            application_name: Some("beta"),
            ..Settings::default()
        },
    );

    let schedule = NewSchedule::new("nightly", "generate_report", "0 0 * * *");
    alpha.create_schedule(&schedule, None).await.unwrap();
    assert_eq!(
        alpha
            .get_schedule("nightly", None)
            .await
            .unwrap()
            .unwrap()
            .application_name
            .as_deref(),
        Some("alpha")
    );

    for result in [
        beta.create_schedule(&schedule, None).await,
        beta.upsert_schedule(&schedule, None).await,
    ] {
        assert!(matches!(
            result,
            Err(Error::RegisteredByAnother { ref kind, ref holder, .. }) if kind == "Schedule" && holder == "alpha"
        ));
    }

    // An anonymous handle claims an unclaimed row rather than colliding with it.
    let anonymous = PostgresSystemDatabase::from_pool(pool.clone(), &Settings::default());
    anonymous
        .create_schedule(&NewSchedule::new("hourly", "sweep", "0 * * * *"), None)
        .await
        .unwrap();
    beta.upsert_schedule(&NewSchedule::new("hourly", "sweep", "0 * * * *"), None)
        .await
        .unwrap();
    assert_eq!(
        beta.get_schedule("hourly", None)
            .await
            .unwrap()
            .unwrap()
            .application_name
            .as_deref(),
        Some("beta")
    );
}

/// Applying a set of schedules is one transaction, so a collision moves none of them.
#[tokio::test]
async fn applying_schedules_is_all_or_nothing() {
    let db = test_database().await;
    let pool = db.pool().await;
    let alpha = PostgresSystemDatabase::from_pool(
        pool.clone(),
        &Settings {
            application_name: Some("alpha"),
            ..Settings::default()
        },
    );
    let beta = PostgresSystemDatabase::from_pool(
        pool.clone(),
        &Settings {
            application_name: Some("beta"),
            ..Settings::default()
        },
    );
    alpha
        .create_schedule(
            &NewSchedule::new("nightly", "generate_report", "0 0 * * *"),
            None,
        )
        .await
        .unwrap();

    // Beta declares two, the second of which alpha already holds.
    let result = beta
        .apply_schedules(&[
            NewSchedule::new("hourly", "sweep", "0 * * * *"),
            NewSchedule::new("nightly", "generate_report", "0 0 * * *"),
        ])
        .await;
    assert!(matches!(
        result,
        Err(Error::RegisteredByAnother { ref holder, .. }) if holder == "alpha"
    ));
    assert_eq!(
        beta.get_schedule("hourly", None).await.unwrap(),
        None,
        "the first schedule rolled back with the second"
    );

    // Without the collision, both land, and re-applying is a no-op.
    let declared = [
        NewSchedule::new("hourly", "sweep", "0 * * * *"),
        NewSchedule::new("weekly", "archive", "0 0 * * 0"),
    ];
    beta.apply_schedules(&declared).await.unwrap();
    beta.apply_schedules(&declared).await.unwrap();
    assert_eq!(
        schedule_names(&beta, &ScheduleFilter::default()).await,
        ["hourly", "weekly"]
    );
    assert!(
        beta.apply_schedules(&[]).await.is_ok(),
        "applying nothing is not an error"
    );

    // Runtime state on a declaration is taken at face value rather than refused: it seeds a fresh
    // row and the conflict clause keeps the stored value on an existing one. Deciding whether a
    // declaration should carry it at all belongs to whatever builds the declaration.
    let paused = NewSchedule {
        status: ScheduleStatus::Paused,
        last_fired_at: Some(Timestamp::from_epoch_ms(1_786_492_800_000)),
        ..NewSchedule::new("paused-decl", "run", "0 0 * * *")
    };
    let declared_paused = [paused];
    beta.apply_schedules(&declared_paused).await.unwrap();
    let seeded = beta
        .get_schedule("paused-decl", None)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(seeded.status, ScheduleStatus::Paused);
    assert_eq!(
        seeded.last_fired_at,
        Some(Timestamp::from_epoch_ms(1_786_492_800_000))
    );

    beta.set_schedule_status("paused-decl", ScheduleStatus::Active, None)
        .await
        .unwrap();
    beta.apply_schedules(&declared_paused).await.unwrap();
    assert_eq!(
        beta.get_schedule("paused-decl", None)
            .await
            .unwrap()
            .unwrap()
            .status,
        ScheduleStatus::Active,
        "re-applying does not pause a schedule an operator resumed"
    );
}

/// Every filter narrows, and a prefix match treats wildcards as ordinary characters.
#[tokio::test]
async fn schedules_are_listed_by_status_workflow_and_prefix() {
    let (sys, _db) = sysdb().await;
    for (name, workflow_name) in [
        ("report-nightly", "generate_report"),
        ("report-weekly", "generate_report"),
        ("sweep-hourly", "sweep"),
        ("100%-odd", "sweep"),
    ] {
        sys.create_schedule(&NewSchedule::new(name, workflow_name, "0 0 * * *"), None)
            .await
            .unwrap();
    }
    sys.set_schedule_status("report-weekly", ScheduleStatus::Paused, None)
        .await
        .unwrap();

    assert_eq!(
        schedule_names(&sys, &ScheduleFilter::default()).await,
        [
            "100%-odd",
            "report-nightly",
            "report-weekly",
            "sweep-hourly"
        ],
        "an empty filter returns the table, ordered by name"
    );
    assert_eq!(
        schedule_names(
            &sys,
            &ScheduleFilter {
                statuses: vec![ScheduleStatus::Paused],
                ..Default::default()
            }
        )
        .await,
        ["report-weekly"]
    );
    assert_eq!(
        schedule_names(
            &sys,
            &ScheduleFilter {
                workflow_names: vec!["sweep"],
                ..Default::default()
            }
        )
        .await,
        ["100%-odd", "sweep-hourly"]
    );
    assert_eq!(
        schedule_names(
            &sys,
            &ScheduleFilter {
                schedule_name_prefixes: vec!["report-", "sweep-"],
                ..Default::default()
            }
        )
        .await,
        ["report-nightly", "report-weekly", "sweep-hourly"],
        "prefixes are an OR, not an AND"
    );
    // `%` is a character in a name, not a wildcard: were it one, this would match everything.
    assert_eq!(
        schedule_names(
            &sys,
            &ScheduleFilter {
                schedule_name_prefixes: vec!["100%"],
                ..Default::default()
            }
        )
        .await,
        ["100%-odd"]
    );
    // The filters compose.
    assert_eq!(
        schedule_names(
            &sys,
            &ScheduleFilter {
                statuses: vec![ScheduleStatus::Active],
                workflow_names: vec!["generate_report"],
                ..Default::default()
            }
        )
        .await,
        ["report-nightly"]
    );
}

/// A listing is a search, so it defaults to this application's schedules plus the unclaimed.
#[tokio::test]
async fn a_schedule_listing_defaults_to_its_own_application() {
    let db = test_database().await;
    let pool = db.pool().await;
    let alpha = PostgresSystemDatabase::from_pool(
        pool.clone(),
        &Settings {
            application_name: Some("alpha"),
            ..Settings::default()
        },
    );
    let beta = PostgresSystemDatabase::from_pool(
        pool.clone(),
        &Settings {
            application_name: Some("beta"),
            ..Settings::default()
        },
    );
    let anonymous = PostgresSystemDatabase::from_pool(pool.clone(), &Settings::default());

    alpha
        .create_schedule(&NewSchedule::new("alpha-job", "run", "0 0 * * *"), None)
        .await
        .unwrap();
    beta.create_schedule(&NewSchedule::new("beta-job", "run", "0 0 * * *"), None)
        .await
        .unwrap();
    anonymous
        .create_schedule(&NewSchedule::new("nobody-job", "run", "0 0 * * *"), None)
        .await
        .unwrap();

    let scoped = |app_scope| ScheduleFilter {
        app_scope,
        ..Default::default()
    };
    assert_eq!(
        schedule_names(&alpha, &scoped(AppScope::Unset)).await,
        ["alpha-job", "nobody-job"],
        "its own plus the unclaimed"
    );
    assert_eq!(
        schedule_names(&alpha, &scoped(AppScope::Any)).await,
        ["alpha-job", "beta-job", "nobody-job"]
    );
    assert_eq!(
        schedule_names(&alpha, &scoped(AppScope::Named(vec!["beta"]))).await,
        ["beta-job", "nobody-job"]
    );
    assert_eq!(
        schedule_names(&anonymous, &scoped(AppScope::Unset)).await,
        ["alpha-job", "beta-job", "nobody-job"],
        "an unnamed handle has no application to narrow to"
    );

    // A schedule is addressed by name, so an id-keyed read crosses applications.
    assert!(
        alpha
            .get_schedule("beta-job", None)
            .await
            .unwrap()
            .is_some()
    );
}

/// An update moves the definition and leaves the runtime state alone.
#[tokio::test]
async fn updating_a_schedule_touches_only_its_definition() {
    let (sys, _db) = sysdb().await;
    sys.create_schedule(
        &NewSchedule {
            cron_timezone: Some("Europe/London"),
            queue_name: Some("reports"),
            ..NewSchedule::new("nightly", "generate_report", "0 0 * * *")
        },
        None,
    )
    .await
    .unwrap();
    sys.set_schedule_status("nightly", ScheduleStatus::Paused, None)
        .await
        .unwrap();
    sys.update_schedule_last_fired_at("nightly", Timestamp::from_epoch_ms(1_786_492_800_000))
        .await
        .unwrap();
    let before = sys.get_schedule("nightly", None).await.unwrap().unwrap();

    sys.update_schedule(
        "nightly",
        &ScheduleUpdate {
            schedule: Change::Set("*/5 * * * *"),
            automatic_backfill: Change::Set(true),
            // Both nullable columns clear, which is why they are `Change<Option<_>>`.
            cron_timezone: Change::Set(None),
            queue_name: Change::Set(None),
            ..Default::default()
        },
        None,
    )
    .await
    .unwrap();

    let after = sys.get_schedule("nightly", None).await.unwrap().unwrap();
    assert_eq!(after.schedule, "*/5 * * * *");
    assert!(after.automatic_backfill);
    assert_eq!(after.cron_timezone, None);
    assert_eq!(after.queue_name, None);
    assert_eq!(
        after.context, before.context,
        "unnamed fields are untouched"
    );
    assert_eq!(after.schedule_id, before.schedule_id);
    assert_eq!(after.status, ScheduleStatus::Paused);
    assert_eq!(after.last_fired_at, before.last_fired_at);
}

/// A schedule created, applied or updated with an empty queue name or time zone stores `NULL`, so
/// each column has one spelling for none and reads back as written.
#[tokio::test]
async fn an_empty_schedule_queue_or_zone_is_stored_as_null() {
    let (sys, db) = sysdb().await;
    let mut conn = db.admin_connection().await;
    let mut stored = async |name: &str| -> (Option<String>, Option<String>) {
        sqlx::query_as(
            "SELECT queue_name, cron_timezone FROM dbos.workflow_schedules \
             WHERE schedule_name = $1",
        )
        .bind(name)
        .fetch_one(&mut conn)
        .await
        .unwrap()
    };
    let empty = |name| NewSchedule {
        queue_name: Some(""),
        cron_timezone: Some(""),
        ..NewSchedule::new(name, "generate_report", "0 0 * * *")
    };

    sys.create_schedule(&empty("created"), None).await.unwrap();
    assert_eq!(stored("created").await, (None, None));

    sys.apply_schedules(&[empty("applied")]).await.unwrap();
    assert_eq!(stored("applied").await, (None, None));

    sys.create_schedule(
        &NewSchedule {
            queue_name: Some("reports"),
            cron_timezone: Some("Europe/London"),
            ..NewSchedule::new("updated", "generate_report", "0 0 * * *")
        },
        None,
    )
    .await
    .unwrap();
    sys.update_schedule(
        "updated",
        &ScheduleUpdate {
            queue_name: Change::Set(Some("")),
            cron_timezone: Change::Set(Some("")),
            ..Default::default()
        },
        None,
    )
    .await
    .unwrap();
    assert_eq!(stored("updated").await, (None, None));
}

/// A write addressed to a name nothing holds is an error rather than a silent no-op.
#[tokio::test]
async fn addressing_a_missing_schedule_is_refused() {
    let (sys, _db) = sysdb().await;
    let missing = |result: Result<(), Error>| matches!(result, Err(Error::NotRegistered { ref kind, ref name, .. }) if kind == "Schedule" && name == "ghost");

    assert!(missing(
        sys.update_schedule(
            "ghost",
            &ScheduleUpdate {
                schedule: Change::Set("0 0 * * *"),
                ..Default::default()
            },
            None,
        )
        .await
    ));
    // An empty update still reports the name, or a typo would read as success.
    assert!(missing(
        sys.update_schedule("ghost", &ScheduleUpdate::default(), None)
            .await
    ));
    assert!(missing(
        sys.set_schedule_status("ghost", ScheduleStatus::Paused, None)
            .await
    ));

    // The two that race a concurrent delete stay silent, so the scheduler loop has nothing to
    // absorb when an operator removes a schedule between firing and recording it.
    sys.update_schedule_last_fired_at("ghost", Timestamp::from_epoch_ms(1_786_492_800_000))
        .await
        .unwrap();
    sys.delete_schedule("ghost", None).await.unwrap();

    // An empty update against a schedule that does exist changes nothing and succeeds.
    sys.create_schedule(
        &NewSchedule::new("nightly", "generate_report", "0 0 * * *"),
        None,
    )
    .await
    .unwrap();
    let before = sys.get_schedule("nightly", None).await.unwrap().unwrap();
    sys.update_schedule("nightly", &ScheduleUpdate::default(), None)
        .await
        .unwrap();
    assert_eq!(
        sys.get_schedule("nightly", None).await.unwrap().unwrap(),
        before
    );
}

/// Pausing and resuming move only the status, and deleting removes the row.
#[tokio::test]
async fn a_schedule_pauses_resumes_and_deletes() {
    let (sys, _db) = sysdb().await;
    sys.create_schedule(
        &NewSchedule::new("nightly", "generate_report", "0 0 * * *"),
        None,
    )
    .await
    .unwrap();
    sys.update_schedule_last_fired_at("nightly", Timestamp::from_epoch_ms(1_786_492_800_000))
        .await
        .unwrap();

    sys.set_schedule_status("nightly", ScheduleStatus::Paused, None)
        .await
        .unwrap();
    let paused = sys.get_schedule("nightly", None).await.unwrap().unwrap();
    assert_eq!(paused.status, ScheduleStatus::Paused);
    assert_eq!(
        paused.last_fired_at,
        Some(Timestamp::from_epoch_ms(1_786_492_800_000)),
        "pausing does not forget where it had got to"
    );

    sys.set_schedule_status("nightly", ScheduleStatus::Active, None)
        .await
        .unwrap();
    assert_eq!(
        sys.get_schedule("nightly", None)
            .await
            .unwrap()
            .unwrap()
            .status,
        ScheduleStatus::Active
    );

    sys.delete_schedule("nightly", None).await.unwrap();
    assert_eq!(sys.get_schedule("nightly", None).await.unwrap(), None);
}

/// A schedule write driven by a workflow step is replayed from its checkpoint, not redone.
#[tokio::test]
async fn a_schedule_step_replays_rather_than_repeating() {
    let (sys, _db) = sysdb().await;
    sys.init_workflow(
        &workflow("wf-caller"),
        None,
        WorkflowIdReusePolicy::ReturnExisting,
    )
    .await
    .unwrap();

    sys.create_schedule(
        &NewSchedule::new("nightly", "generate_report", "0 0 * * *"),
        Some(support::step_caller(
            "wf-caller",
            0,
            &owner_token(&sys, "wf-caller").await,
        )),
    )
    .await
    .unwrap();
    let recorded = sys
        .check_step("wf-caller", 0, "DBOS.createSchedule")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        recorded.step_name, "DBOS.createSchedule",
        "the write and its checkpoint committed together"
    );
    // A method returning nothing still records something: the JSON `null`, not a NULL column.
    // Whether a step ran is answered by the row existing, never by its output being empty.
    assert_eq!(recorded.output.as_deref(), Some("null"));
    assert_eq!(recorded.error, None);

    // Replaying returns the first run's outcome. Without the step, this second create would be
    // `AlreadyRegistered` — the name is taken, by the first run.
    sys.create_schedule(
        &NewSchedule::new("nightly", "generate_report", "0 0 * * *"),
        Some(support::step_caller(
            "wf-caller",
            0,
            &owner_token(&sys, "wf-caller").await,
        )),
    )
    .await
    .unwrap();

    // A read replays its recorded answer rather than the current row, so a workflow branching on
    // a schedule sees the same one however an operator has since changed it.
    let first = sys
        .get_schedule(
            "nightly",
            Some(support::step_caller(
                "wf-caller",
                1,
                &owner_token(&sys, "wf-caller").await,
            )),
        )
        .await
        .unwrap()
        .unwrap();
    sys.update_schedule(
        "nightly",
        &ScheduleUpdate {
            schedule: Change::Set("*/5 * * * *"),
            ..Default::default()
        },
        None,
    )
    .await
    .unwrap();
    assert_eq!(
        sys.get_schedule(
            "nightly",
            Some(support::step_caller(
                "wf-caller",
                1,
                &owner_token(&sys, "wf-caller").await
            ))
        )
        .await
        .unwrap()
        .unwrap(),
        first,
        "the replay is the recorded schedule, not the changed one"
    );
    assert_eq!(
        sys.get_schedule("nightly", None)
            .await
            .unwrap()
            .unwrap()
            .schedule,
        "*/5 * * * *",
        "and the change did land"
    );

    // A read that found nothing records `null` too, and replays as the `None` it was — not as an
    // absent step, which is the same JSON and a different meaning.
    assert_eq!(
        sys.get_schedule(
            "no-such",
            Some(support::step_caller(
                "wf-caller",
                4,
                &owner_token(&sys, "wf-caller").await
            ))
        )
        .await
        .unwrap(),
        None
    );
    sys.create_schedule(&NewSchedule::new("no-such", "run", "0 0 * * *"), None)
        .await
        .unwrap();
    assert_eq!(
        sys.get_schedule(
            "no-such",
            Some(support::step_caller(
                "wf-caller",
                4,
                &owner_token(&sys, "wf-caller").await
            ))
        )
        .await
        .unwrap(),
        None,
        "the replay is the recorded absence, not the schedule that now exists"
    );
    sys.delete_schedule("no-such", None).await.unwrap();

    // A listing replays as a whole, empty included.
    let listed = sys
        .list_schedules(
            &ScheduleFilter::default(),
            Some(support::step_caller(
                "wf-caller",
                2,
                &owner_token(&sys, "wf-caller").await,
            )),
        )
        .await
        .unwrap();
    sys.delete_schedule("nightly", None).await.unwrap();
    assert_eq!(
        sys.list_schedules(
            &ScheduleFilter::default(),
            Some(support::step_caller(
                "wf-caller",
                2,
                &owner_token(&sys, "wf-caller").await
            ))
        )
        .await
        .unwrap(),
        listed
    );
    assert!(
        sys.list_schedules(
            &ScheduleFilter::default(),
            Some(support::step_caller(
                "wf-caller",
                3,
                &owner_token(&sys, "wf-caller").await
            ))
        )
        .await
        .unwrap()
        .is_empty(),
        "a fresh step sees the deletion"
    );
}

/// Pausing and resuming record different steps, so one never replays as the other.
#[tokio::test]
async fn pausing_and_resuming_are_distinct_steps() {
    let (sys, _db) = sysdb().await;
    sys.init_workflow(
        &workflow("wf-caller"),
        None,
        WorkflowIdReusePolicy::ReturnExisting,
    )
    .await
    .unwrap();
    sys.create_schedule(
        &NewSchedule::new("nightly", "generate_report", "0 0 * * *"),
        None,
    )
    .await
    .unwrap();

    sys.set_schedule_status(
        "nightly",
        ScheduleStatus::Paused,
        Some(support::step_caller(
            "wf-caller",
            0,
            &owner_token(&sys, "wf-caller").await,
        )),
    )
    .await
    .unwrap();
    sys.set_schedule_status(
        "nightly",
        ScheduleStatus::Active,
        Some(support::step_caller(
            "wf-caller",
            1,
            &owner_token(&sys, "wf-caller").await,
        )),
    )
    .await
    .unwrap();

    assert_eq!(
        sys.check_step("wf-caller", 0, "DBOS.pauseSchedule")
            .await
            .unwrap()
            .map(|s| s.step_name),
        Some("DBOS.pauseSchedule".to_owned())
    );
    assert_eq!(
        sys.check_step("wf-caller", 1, "DBOS.resumeSchedule")
            .await
            .unwrap()
            .map(|s| s.step_name),
        Some("DBOS.resumeSchedule".to_owned())
    );
}

/// The four writes the replay test above does not drive: each replays rather than repeating.
///
/// Every case changes the row out from under the recorded step first, so a replay that re-ran the
/// work would be visible — and in the update's case would fail outright, the schedule having been
/// deleted between the two calls.
#[tokio::test]
async fn every_schedule_write_replays_from_its_checkpoint() {
    let (sys, _db) = sysdb().await;
    sys.init_workflow(
        &workflow("wf-caller"),
        None,
        WorkflowIdReusePolicy::ReturnExisting,
    )
    .await
    .unwrap();
    let schedule = |cron| NewSchedule::new("nightly", "generate_report", cron);
    let cron = async |sys: &PostgresSystemDatabase| {
        sys.get_schedule("nightly", None)
            .await
            .unwrap()
            .map(|s| s.schedule)
    };

    // Upsert. The replay must not put the definition back.
    sys.upsert_schedule(
        &schedule("0 0 * * *"),
        Some(support::step_caller(
            "wf-caller",
            0,
            &owner_token(&sys, "wf-caller").await,
        )),
    )
    .await
    .unwrap();
    sys.update_schedule(
        "nightly",
        &ScheduleUpdate {
            schedule: Change::Set("*/5 * * * *"),
            ..Default::default()
        },
        None,
    )
    .await
    .unwrap();
    sys.upsert_schedule(
        &schedule("0 0 * * *"),
        Some(support::step_caller(
            "wf-caller",
            0,
            &owner_token(&sys, "wf-caller").await,
        )),
    )
    .await
    .unwrap();
    assert_eq!(
        cron(&sys).await.as_deref(),
        Some("*/5 * * * *"),
        "the replayed upsert wrote nothing"
    );

    // Update. Its replay succeeds against a schedule that no longer exists, which re-running
    // could not do: the row is gone, and an addressed write to a missing name is refused.
    sys.update_schedule(
        "nightly",
        &ScheduleUpdate {
            schedule: Change::Set("*/10 * * * *"),
            ..Default::default()
        },
        Some(support::step_caller(
            "wf-caller",
            1,
            &owner_token(&sys, "wf-caller").await,
        )),
    )
    .await
    .unwrap();
    assert_eq!(cron(&sys).await.as_deref(), Some("*/10 * * * *"));
    sys.delete_schedule("nightly", None).await.unwrap();
    sys.update_schedule(
        "nightly",
        &ScheduleUpdate {
            schedule: Change::Set("*/10 * * * *"),
            ..Default::default()
        },
        Some(support::step_caller(
            "wf-caller",
            1,
            &owner_token(&sys, "wf-caller").await,
        )),
    )
    .await
    .unwrap();

    // Status. The replay must not pause a schedule an operator has since resumed.
    sys.create_schedule(&schedule("0 0 * * *"), None)
        .await
        .unwrap();
    sys.set_schedule_status(
        "nightly",
        ScheduleStatus::Paused,
        Some(support::step_caller(
            "wf-caller",
            2,
            &owner_token(&sys, "wf-caller").await,
        )),
    )
    .await
    .unwrap();
    sys.set_schedule_status("nightly", ScheduleStatus::Active, None)
        .await
        .unwrap();
    sys.set_schedule_status(
        "nightly",
        ScheduleStatus::Paused,
        Some(support::step_caller(
            "wf-caller",
            2,
            &owner_token(&sys, "wf-caller").await,
        )),
    )
    .await
    .unwrap();
    assert_eq!(
        sys.get_schedule("nightly", None)
            .await
            .unwrap()
            .unwrap()
            .status,
        ScheduleStatus::Active,
        "the replayed pause left the resumed schedule alone"
    );

    // Delete. The replay must not remove the schedule registered since.
    sys.delete_schedule(
        "nightly",
        Some(support::step_caller(
            "wf-caller",
            3,
            &owner_token(&sys, "wf-caller").await,
        )),
    )
    .await
    .unwrap();
    sys.create_schedule(&schedule("0 0 * * *"), None)
        .await
        .unwrap();
    sys.delete_schedule(
        "nightly",
        Some(support::step_caller(
            "wf-caller",
            3,
            &owner_token(&sys, "wf-caller").await,
        )),
    )
    .await
    .unwrap();
    assert!(
        cron(&sys).await.is_some(),
        "the replayed delete removed nothing"
    );

    // Four steps for four ids, and nothing from the calls that passed no caller — a `None` is not
    // a step at some other position, it is no step at all.
    let steps = sys
        .list_workflow_steps("wf-caller", true, None, None, None)
        .await
        .unwrap();
    let names: Vec<&str> = steps.iter().map(|s| s.step_name.as_str()).collect();
    assert_eq!(
        names,
        [
            "DBOS.upsertSchedule",
            "DBOS.updateSchedule",
            "DBOS.pauseSchedule",
            "DBOS.deleteSchedule",
        ]
    );
    // All four return nothing, so each records the JSON `null` rather than a NULL column.
    assert!(steps.iter().all(|s| s.output.as_deref() == Some("null")));
}

/// A refused step records its refusal, and a replay gives it back rather than running again.
#[tokio::test]
async fn a_refused_schedule_step_records_its_refusal() {
    let (sys, _db) = sysdb().await;
    sys.init_workflow(
        &workflow("wf-caller"),
        None,
        WorkflowIdReusePolicy::ReturnExisting,
    )
    .await
    .unwrap();
    sys.create_schedule(
        &NewSchedule::new("nightly", "generate_report", "0 0 * * *"),
        None,
    )
    .await
    .unwrap();

    // The name is taken, so the create is refused. The work rolls back, and the refusal is then
    // recorded as the step's outcome.
    assert!(matches!(
        sys.create_schedule(
            &NewSchedule::new("nightly", "generate_report", "0 0 * * *"),
            Some(support::step_caller(
                "wf-caller",
                0,
                &owner_token(&sys, "wf-caller").await
            ))
        )
        .await,
        Err(Error::AlreadyRegistered { .. })
    ));
    let step = sys
        .check_step("wf-caller", 0, "DBOS.createSchedule")
        .await
        .unwrap()
        .expect("the refusal is recorded");
    assert!(step.output.is_none(), "{step:?}");
    assert!(step.error.is_some(), "{step:?}");

    // The name is freed. The same step replays its refusal and creates nothing, so the workflow
    // takes the branch it took the first time.
    sys.delete_schedule("nightly", None).await.unwrap();
    assert!(matches!(
        sys.create_schedule(
            &NewSchedule::new("nightly", "generate_report", "0 0 * * *"),
            Some(support::step_caller(
                "wf-caller",
                0,
                &owner_token(&sys, "wf-caller").await
            )),
        )
        .await,
        Err(Error::AlreadyRegistered { .. })
    ));
    assert!(sys.get_schedule("nightly", None).await.unwrap().is_none());
}

/// Enqueues a debounced workflow holding `key`, released at `delay_until`.
async fn enqueue_debounced(
    sys: &PostgresSystemDatabase,
    id: &str,
    name: &str,
    key: &str,
    delay: std::time::Duration,
    debounce_timeout: Option<std::time::Duration>,
) {
    let wf = NewWorkflow {
        name: Some(name),
        queue_name: Some("orders"),
        deduplication_id: Some(key),
        is_debounced: true,
        delay: Some(delay),
        debounce_timeout,
        input: Some("\"first\""),
        application_version: Some("v1"),
        ..NewWorkflow::new(id)
    };
    sys.init_workflow(&wf, None, WorkflowIdReusePolicy::ReturnExisting)
        .await
        .unwrap();
}

/// A bounce's period where its length does not matter to the test.
const AN_HOUR: std::time::Duration = std::time::Duration::from_secs(3600);

/// The database clock, in epoch milliseconds: what delays and debounce deadlines resolve against.
async fn db_now_ms(db: &support::TestDatabase) -> i64 {
    sqlx::query_scalar("SELECT (EXTRACT(epoch FROM now()) * 1000)::bigint")
        .fetch_one(&db.pool().await)
        .await
        .unwrap()
}

fn bounce<'a>(name: &str, key: &'a str, period: std::time::Duration) -> DebounceRequest<'a> {
    bounce_as(
        Box::leak(Box::new(QualifiedWorkflowName::new(name))),
        key,
        period,
    )
}

fn bounce_as<'a>(
    workflow: &'a QualifiedWorkflowName,
    key: &'a str,
    period: std::time::Duration,
) -> DebounceRequest<'a> {
    DebounceRequest {
        workflow,
        queue_name: "orders",
        deduplication_id: key,
        period,
        inputs: Some("\"later\""),
        serialization: None,
        application_name: None,
    }
}

/// A debounced insert that meets a workflow by id is refused, but one that meets the holder of its
/// own key there lost the race for that key, and is told so.
///
/// Two debounces pinned to one id can both find the key free; the second insert then lands on the
/// first's row by id rather than on the deduplication index. Answered as a lost deduplication, the
/// second debounce bounces again and coalesces, as it would have had the two not overlapped.
#[tokio::test]
async fn a_debounced_insert_that_meets_its_keys_holder_by_id_lost_the_key() {
    let (sys, db) = sysdb().await;
    enqueue_debounced(&sys, "wf-pinned", "digest", "cart-1", AN_HOUR, None).await;
    let racing = |key| NewWorkflow {
        name: Some("digest"),
        queue_name: Some("orders"),
        deduplication_id: Some(key),
        is_debounced: true,
        delay: Some(AN_HOUR),
        input: Some("\"second\""),
        application_version: Some("v1"),
        ..NewWorkflow::new("wf-pinned")
    };

    match sys
        .init_workflow(
            &racing("cart-1"),
            None,
            WorkflowIdReusePolicy::ReturnExisting,
        )
        .await
    {
        Err(Error::QueueDeduplicated {
            workflow_id,
            queue_name,
            deduplication_id,
        }) => {
            assert_eq!(workflow_id, "wf-pinned");
            assert_eq!(queue_name, "orders");
            assert_eq!(deduplication_id, "cart-1");
        }
        other => panic!("expected the key reported as held, got {other:?}"),
    }
    // Under another key, the id names a workflow this debounce never fed.
    assert!(matches!(
        sys.init_workflow(
            &racing("cart-2"),
            None,
            WorkflowIdReusePolicy::ReturnExisting
        )
        .await,
        Err(Error::ConflictingWorkflow { .. })
    ));
    let held = sys.get_workflow("wf-pinned").await.unwrap().unwrap();
    assert_eq!(
        held.input.as_deref(),
        Some("\"first\""),
        "neither insert wrote"
    );

    // Released, the row no longer holds the key, and the id is plain conflict again.
    let mut conn = db.admin_connection().await;
    sqlx::query(sqlx::AssertSqlSafe(
        "UPDATE dbos.workflow_status SET delay_until_epoch_ms = 1 \
         WHERE workflow_uuid = 'wf-pinned'",
    ))
    .execute(&mut conn)
    .await
    .unwrap();
    assert_eq!(sys.transition_delayed_workflows().await.unwrap(), 1);
    assert!(matches!(
        sys.init_workflow(
            &racing("cart-1"),
            None,
            WorkflowIdReusePolicy::ReturnExisting
        )
        .await,
        Err(Error::ConflictingWorkflow { .. })
    ));
}

/// Enqueues a debounced workflow belonging to a configured instance of a class.
async fn enqueue_debounced_instance(
    sys: &PostgresSystemDatabase,
    id: &str,
    class_name: &str,
    config_name: &str,
    key: &str,
) {
    let wf = NewWorkflow {
        name: Some("checkout"),
        class_name: Some(class_name),
        config_name: Some(config_name),
        queue_name: Some("orders"),
        deduplication_id: Some(key),
        is_debounced: true,
        delay: Some(std::time::Duration::from_secs(3600)),
        input: Some("\"first\""),
        application_version: Some("v1"),
        ..NewWorkflow::new(id)
    };
    sys.init_workflow(&wf, None, WorkflowIdReusePolicy::ReturnExisting)
        .await
        .unwrap();
}

/// The class and instance are part of the identity, so one instance never bounces another's.
#[tokio::test]
async fn a_bounce_matches_the_class_and_configured_instance() {
    let (sys, _db) = sysdb().await;
    enqueue_debounced_instance(&sys, "wf-east", "Checkout", "east", "cart-1").await;

    // Same name and class, a different instance: a collision, not a bounce.
    let west_key = QualifiedWorkflowName::instance("checkout", "Checkout", "west");
    let west = bounce_as(&west_key, "cart-1", AN_HOUR);
    match sys.debounce_delayed_workflow(&west, None).await.unwrap() {
        Debounce::Held(holder) => {
            assert_eq!(holder.workflow_id, "wf-east");
            assert_eq!(holder.class_name.as_deref(), Some("Checkout"));
            assert_eq!(holder.config_name.as_deref(), Some("east"));
        }
        other => panic!("expected the east instance reported as the holder, got {other:?}"),
    }

    // An unclassed bounce is a third identity again, not a match for either.
    assert!(matches!(
        sys.debounce_delayed_workflow(&bounce("checkout", "cart-1", AN_HOUR), None)
            .await
            .unwrap(),
        Debounce::Held(_)
    ));

    // The east instance's own bounce lands.
    let east_key = QualifiedWorkflowName::instance("checkout", "Checkout", "east");
    let east = bounce_as(&east_key, "cart-1", AN_HOUR);
    assert_eq!(
        sys.debounce_delayed_workflow(&east, None).await.unwrap(),
        Debounce::Bounced {
            workflow_id: "wf-east".to_owned()
        }
    );
}

/// A row that spells an absent class or instance `''` rather than NULL is the same workflow as
/// one that stores NULL, so a bounce whose key has neither extends it.
#[tokio::test]
async fn a_bounce_extends_a_row_that_spells_an_absent_class_or_instance_empty() {
    let (sys, db) = sysdb().await;
    enqueue_debounced(
        &sys,
        "wf-blank",
        "checkout",
        "cart-1",
        std::time::Duration::from_secs(60),
        None,
    )
    .await;
    enqueue_debounced(
        &sys,
        "wf-method",
        "refund",
        "cart-2",
        std::time::Duration::from_secs(60),
        None,
    )
    .await;
    // Another writer's spelling, which this layer refuses to write itself.
    sqlx::query(
        r#"UPDATE "dbos"."workflow_status" SET class_name = '', config_name = ''
           WHERE workflow_uuid = 'wf-blank'"#,
    )
    .execute(&db.pool().await)
    .await
    .unwrap();
    sqlx::query(
        r#"UPDATE "dbos"."workflow_status" SET class_name = 'Checkout', config_name = ''
           WHERE workflow_uuid = 'wf-method'"#,
    )
    .execute(&db.pool().await)
    .await
    .unwrap();

    let before = db_now_ms(&db).await;
    assert_eq!(
        sys.debounce_delayed_workflow(&bounce("checkout", "cart-1", AN_HOUR), None)
            .await
            .unwrap(),
        Debounce::Bounced {
            workflow_id: "wf-blank".to_owned()
        },
    );
    let method = QualifiedWorkflowName::method("refund", "Checkout");
    assert_eq!(
        sys.debounce_delayed_workflow(&bounce_as(&method, "cart-2", AN_HOUR), None)
            .await
            .unwrap(),
        Debounce::Bounced {
            workflow_id: "wf-method".to_owned()
        },
    );
    let release = sys
        .get_workflow("wf-blank")
        .await
        .unwrap()
        .unwrap()
        .delay_until
        .unwrap()
        .as_epoch_ms();
    assert!(
        release >= before + AN_HOUR.as_millis() as i64,
        "the bounce pushed the release an hour out, to {release}"
    );
}

/// A bounce pushes the release out and replaces the inputs.
#[tokio::test]
async fn a_bounce_extends_the_delay_and_replaces_the_inputs() {
    let (sys, db) = sysdb().await;
    enqueue_debounced(
        &sys,
        "wf-debounced",
        "checkout",
        "cart-1",
        std::time::Duration::from_secs(60),
        None,
    )
    .await;

    // The period counts from the bounce, on the database clock.
    let before = db_now_ms(&db).await;
    assert_eq!(
        sys.debounce_delayed_workflow(&bounce("checkout", "cart-1", AN_HOUR), None)
            .await
            .unwrap(),
        Debounce::Bounced {
            workflow_id: "wf-debounced".to_owned()
        },
    );
    let after = db_now_ms(&db).await;

    let read = sys.get_workflow("wf-debounced").await.unwrap().unwrap();
    let release = read.delay_until.unwrap().as_epoch_ms();
    let hour = AN_HOUR.as_millis() as i64;
    assert!(
        (before + hour..=after + hour).contains(&release),
        "released at {release}, outside {}..={}",
        before + hour,
        after + hour
    );
    assert_eq!(read.input.as_deref(), Some("\"later\""));
    assert_eq!(read.status, WorkflowState::Delayed);
}

/// The debounce deadline caps how far a bounce can push the release.
///
/// Without the cap a steady stream of requests postpones the workflow forever.
#[tokio::test]
async fn a_bounce_cannot_push_past_the_debounce_deadline() {
    let (sys, _db) = sysdb().await;
    enqueue_debounced(
        &sys,
        "wf-capped",
        "checkout",
        "cart-1",
        std::time::Duration::from_secs(60),
        Some(std::time::Duration::from_secs(120)),
    )
    .await;

    sys.debounce_delayed_workflow(&bounce("checkout", "cart-1", AN_HOUR), None)
        .await
        .unwrap();

    let read = sys.get_workflow("wf-capped").await.unwrap().unwrap();
    assert!(read.debounce_deadline.is_some());
    assert_eq!(
        read.delay_until, read.debounce_deadline,
        "the deadline caps the push, so the workflow still runs",
    );
}

/// The insert resolves the delay and the debounce deadline from one reading of the database
/// clock, so a delay longer than the debounce timeout is released at the deadline exactly, and a
/// shorter one lands exactly the difference before it.
#[tokio::test]
async fn an_insert_resolves_the_delay_and_the_debounce_deadline_from_one_clock_reading() {
    let (sys, db) = sysdb().await;
    let before = db_now_ms(&db).await;
    enqueue_debounced(
        &sys,
        "wf-short",
        "checkout",
        "cart-1",
        std::time::Duration::from_secs(60),
        Some(std::time::Duration::from_secs(3600)),
    )
    .await;
    enqueue_debounced(
        &sys,
        "wf-long",
        "checkout",
        "cart-2",
        std::time::Duration::from_secs(7200),
        Some(std::time::Duration::from_secs(600)),
    )
    .await;
    let after = db_now_ms(&db).await;

    let short = sys.get_workflow("wf-short").await.unwrap().unwrap();
    let (release, deadline) = (
        short.delay_until.unwrap().as_epoch_ms(),
        short.debounce_deadline.unwrap().as_epoch_ms(),
    );
    assert_eq!(deadline - release, 3_540_000, "the two share one reading");
    assert!(
        (before + 60_000..=after + 60_000).contains(&release),
        "released at {release}, not 60s after the insert on the database clock"
    );

    let long = sys.get_workflow("wf-long").await.unwrap().unwrap();
    assert_eq!(long.delay_until, long.debounce_deadline, "capped exactly");
    assert!(
        (before + 600_000..=after + 600_000)
            .contains(&long.debounce_deadline.unwrap().as_epoch_ms()),
        "the deadline is the timeout after the insert on the database clock"
    );
}

/// A key held by a different workflow is reported rather than overwritten.
#[tokio::test]
async fn a_key_collision_reports_the_holder() {
    let (sys, _db) = sysdb().await;
    enqueue_debounced(
        &sys,
        "wf-held",
        "checkout",
        "cart-1",
        std::time::Duration::from_secs(60),
        None,
    )
    .await;

    // Same key, different workflow — the `"a" + "b-c"` against `"a-b" + "c"` case.
    let result = sys
        .debounce_delayed_workflow(&bounce("refund", "cart-1", AN_HOUR), None)
        .await
        .unwrap();
    match result {
        Debounce::Held(holder) => {
            assert_eq!(holder.workflow_id, "wf-held");
            assert!(holder.is_debounced);
            assert_eq!(holder.workflow_name.as_deref(), Some("checkout"));
        }
        other => panic!("expected the holder to be reported, got {other:?}"),
    }

    // And the holder's inputs are untouched.
    assert_eq!(
        sys.get_workflow("wf-held")
            .await
            .unwrap()
            .unwrap()
            .input
            .as_deref(),
        Some("\"first\""),
    );
}

/// An unheld key reports that nothing holds it, so the caller starts fresh.
#[tokio::test]
async fn an_unheld_key_is_reported_as_unheld() {
    let (sys, _db) = sysdb().await;
    sys.upsert_queue(&NewQueue::new("orders"), OnExistingQueue::Update)
        .await
        .unwrap();

    assert_eq!(
        sys.debounce_delayed_workflow(&bounce("checkout", "never-used", AN_HOUR), None)
            .await
            .unwrap(),
        Debounce::Unheld,
    );
}

/// A bounce never extends a peer's workflow, and claims an unclaimed one.
#[tokio::test]
async fn a_bounce_stays_within_an_application() {
    let db = test_database().await;
    let pool = db.pool().await;
    let named = |name: &'static str| {
        PostgresSystemDatabase::from_pool(
            pool.clone(),
            &Settings {
                application_name: Some(name),
                ..Settings::default()
            },
        )
    };
    let (alpha, beta) = (named("alpha"), named("beta"));
    let anonymous = PostgresSystemDatabase::from_pool(pool.clone(), &Settings::default());

    enqueue_debounced(
        &beta,
        "wf-beta",
        "checkout",
        "beta-key",
        std::time::Duration::from_secs(60),
        None,
    )
    .await;
    enqueue_debounced(
        &anonymous,
        "wf-nobody",
        "checkout",
        "free-key",
        std::time::Duration::from_secs(60),
        None,
    )
    .await;

    // Beta's is reported, not extended.
    let result = alpha
        .debounce_delayed_workflow(&bounce("checkout", "beta-key", AN_HOUR), None)
        .await
        .unwrap();
    match result {
        Debounce::Held(holder) => {
            assert_eq!(holder.application_name.as_deref(), Some("beta"));
        }
        other => panic!("expected beta reported as the holder, got {other:?}"),
    }

    // The unclaimed one is extended and claimed in the same statement.
    assert_eq!(
        alpha
            .debounce_delayed_workflow(&bounce("checkout", "free-key", AN_HOUR), None)
            .await
            .unwrap(),
        Debounce::Bounced {
            workflow_id: "wf-nobody".to_owned()
        },
    );
    assert_eq!(
        alpha
            .get_workflow("wf-nobody")
            .await
            .unwrap()
            .unwrap()
            .app_name
            .as_deref(),
        Some("alpha"),
        "bouncing an unclaimed workflow claims it, as its dequeue would",
    );
}

/// A bounce from inside a workflow records a step, and a replay reports the first run's decision.
///
/// The step and the bounce commit together, so a crash cannot leave one without the other. On
/// replay the delay must not move again: the first run already pushed it, and the workflow it
/// pushed may since have started.
#[tokio::test]
async fn a_bounce_inside_a_workflow_is_a_step_and_replays() {
    let (sys, _db) = sysdb().await;
    sys.init_workflow(
        &workflow("wf-caller"),
        None,
        WorkflowIdReusePolicy::ReturnExisting,
    )
    .await
    .unwrap();
    enqueue_debounced(
        &sys,
        "wf-debounced",
        "checkout",
        "cart-1",
        std::time::Duration::from_secs(60),
        None,
    )
    .await;

    let first = sys
        .debounce_delayed_workflow(
            &bounce("checkout", "cart-1", AN_HOUR),
            Some(support::step_caller(
                "wf-caller",
                0,
                &owner_token(&sys, "wf-caller").await,
            )),
        )
        .await
        .unwrap();
    assert_eq!(
        first,
        Debounce::Bounced {
            workflow_id: "wf-debounced".to_owned()
        },
    );

    // Recorded as a step, so a replay has something to read.
    let steps = sys
        .list_workflow_steps("wf-caller", true, None, None, None)
        .await
        .unwrap();
    assert_eq!(
        steps
            .iter()
            .map(|s| s.step_name.as_str())
            .collect::<Vec<_>>(),
        ["DBOS.debounceDelayedWorkflow"],
    );

    // Move the delay out from under the replay: if it bounced again, this would be overwritten.
    sys.set_workflow_delay(
        "wf-debounced",
        WorkflowDelay::Until(Timestamp::from_epoch_ms(1)),
        None,
    )
    .await
    .unwrap();

    let replayed = sys
        .debounce_delayed_workflow(
            &bounce("checkout", "cart-1", 2 * AN_HOUR),
            Some(support::step_caller(
                "wf-caller",
                0,
                &owner_token(&sys, "wf-caller").await,
            )),
        )
        .await
        .unwrap();
    assert_eq!(replayed, first, "a replay reports the first run's decision");
    assert_eq!(
        sys.get_workflow("wf-debounced")
            .await
            .unwrap()
            .unwrap()
            .delay_until,
        Some(Timestamp::from_epoch_ms(1)),
        "and does not bounce again",
    );
}

/// A held key replays as held, with the holder it originally reported.
#[tokio::test]
async fn a_replayed_bounce_reports_the_original_holder() {
    let (sys, db) = sysdb().await;
    sys.init_workflow(
        &workflow("wf-caller"),
        None,
        WorkflowIdReusePolicy::ReturnExisting,
    )
    .await
    .unwrap();
    enqueue_debounced(
        &sys,
        "wf-held",
        "checkout",
        "cart-1",
        std::time::Duration::from_secs(60),
        None,
    )
    .await;

    let first = sys
        .debounce_delayed_workflow(
            &bounce("refund", "cart-1", AN_HOUR),
            Some(support::step_caller(
                "wf-caller",
                0,
                &owner_token(&sys, "wf-caller").await,
            )),
        )
        .await
        .unwrap();
    assert!(matches!(first, Debounce::Held(_)), "got {first:?}");

    // The holder is dequeued and finishes, so a fresh bounce would now report the key unheld.
    claim_as(&db, "wf-held", "claim").await;
    sys.record_workflow_outcome("wf-held", Outcome::Output(Some("\"done\"")), "claim")
        .await
        .unwrap();

    let replayed = sys
        .debounce_delayed_workflow(
            &bounce("refund", "cart-1", AN_HOUR),
            Some(support::step_caller(
                "wf-caller",
                0,
                &owner_token(&sys, "wf-caller").await,
            )),
        )
        .await
        .unwrap();
    assert_eq!(
        replayed, first,
        "the recorded holder is reported, not one re-read after it changed",
    );
}

// --- Payload tables (migration 109) ------------------------------------------------------------

/// How many rows `table` holds for `workflow_id`.
async fn rows_for(pool: &sqlx::PgPool, table: &str, workflow_id: &str) -> i64 {
    sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        r#"SELECT count(*) FROM "dbos"."{table}" WHERE workflow_uuid = $1"#
    )))
    .bind(workflow_id)
    .fetch_one(pool)
    .await
    .unwrap()
}

/// The legacy `workflow_status` payload columns for `workflow_id`.
async fn legacy_payloads(
    pool: &sqlx::PgPool,
    workflow_id: &str,
) -> (Option<String>, Option<String>, Option<String>) {
    sqlx::query_as(
        r#"SELECT inputs, output, error FROM "dbos"."workflow_status" WHERE workflow_uuid = $1"#,
    )
    .bind(workflow_id)
    .fetch_one(pool)
    .await
    .unwrap()
}

/// Inserts a finished workflow row the way the other SDKs now write one: no payload on
/// `workflow_status`, the input in `workflow_input` and the outcome in `workflow_output`.
async fn seed_payload_table_row(pool: &sqlx::PgPool, workflow_id: &str) {
    sqlx::query(
        r#"INSERT INTO "dbos"."workflow_status" (workflow_uuid, status, name, serialization)
           VALUES ($1, 'SUCCESS', 'checkout', 'portable_json')"#,
    )
    .bind(workflow_id)
    .execute(pool)
    .await
    .unwrap();
    sqlx::query(r#"INSERT INTO "dbos"."workflow_input" (workflow_uuid, inputs) VALUES ($1, $2)"#)
        .bind(workflow_id)
        .bind(r#"{"positionalArgs":[7],"namedArgs":{}}"#)
        .execute(pool)
        .await
        .unwrap();
    sqlx::query(
        r#"INSERT INTO "dbos"."workflow_output" (workflow_uuid, output, error)
           VALUES ($1, $2, NULL)"#,
    )
    .bind(workflow_id)
    .bind("\"shipped\"")
    .execute(pool)
    .await
    .unwrap();
}

/// A row whose payloads live only in the new tables — what the other SDKs now write —
/// reads back through every reader: the single read, the list, and the result wait.
#[tokio::test]
async fn payloads_in_the_payload_tables_are_read() {
    let (sys, db) = sysdb().await;
    let pool = db.pool().await;
    seed_payload_table_row(&pool, "wf-peer").await;

    let read = sys.get_workflow("wf-peer").await.unwrap().unwrap();
    assert_eq!(
        read.input.as_deref(),
        Some(r#"{"positionalArgs":[7],"namedArgs":{}}"#)
    );
    assert_eq!(read.output.as_deref(), Some("\"shipped\""));
    assert_eq!(read.error, None);

    let listed = &sys
        .list_workflows(&WorkflowFilter::default(), None)
        .await
        .unwrap()[0];
    assert_eq!(listed.input, read.input);
    assert_eq!(listed.output, read.output);

    match sys
        .await_workflow_result("wf-peer", BRISK_POLL, true)
        .await
        .unwrap()
    {
        AwaitedOutcome::Succeeded { output, .. } => {
            assert_eq!(output.as_deref(), Some("\"shipped\""));
        }
        other => panic!("expected a success, got {other:?}"),
    }
}

/// Rows written before migration 109 — payloads on `workflow_status`, nothing in the new tables —
/// still read back through every reader: the single read, the list with and without payloads, and
/// the result wait, for both a success and a failure.
#[tokio::test]
async fn payloads_in_the_legacy_columns_are_still_read() {
    let (sys, db) = sysdb().await;
    let pool = db.pool().await;
    sqlx::query(
        r#"INSERT INTO "dbos"."workflow_status" (workflow_uuid, status, name, inputs, output)
           VALUES ('wf-legacy-ok', 'SUCCESS', 'checkout', '"old input"', '"old output"')"#,
    )
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query(
        r#"INSERT INTO "dbos"."workflow_status" (workflow_uuid, status, name, inputs, error)
           VALUES ('wf-legacy-err', 'ERROR', 'checkout', '"old input"', '"old error"')"#,
    )
    .execute(&pool)
    .await
    .unwrap();

    let ok = sys.get_workflow("wf-legacy-ok").await.unwrap().unwrap();
    assert_eq!(ok.input.as_deref(), Some("\"old input\""));
    assert_eq!(ok.output.as_deref(), Some("\"old output\""));
    assert_eq!(ok.error, None);
    let err = sys.get_workflow("wf-legacy-err").await.unwrap().unwrap();
    assert_eq!(err.input.as_deref(), Some("\"old input\""));
    assert_eq!(err.output, None);
    assert_eq!(err.error.as_deref(), Some("\"old error\""));

    let listed = sys
        .list_workflows(&WorkflowFilter::default(), None)
        .await
        .unwrap();
    for (id, expected) in [("wf-legacy-ok", &ok), ("wf-legacy-err", &err)] {
        let row = listed
            .iter()
            .find(|w| w.workflow_id == id)
            .unwrap_or_else(|| panic!("{id} was not listed"));
        assert_eq!(row.input, expected.input, "{id}");
        assert_eq!(row.output, expected.output, "{id}");
        assert_eq!(row.error, expected.error, "{id}");
    }

    // Declining the payloads still declines them: the fallback does not leak the legacy columns
    // into a list that asked for none.
    let bare = sys
        .list_workflows(
            &WorkflowFilter {
                load_input: false,
                load_output: false,
                ..WorkflowFilter::default()
            },
            None,
        )
        .await
        .unwrap();
    assert!(
        bare.iter()
            .all(|w| w.input.is_none() && w.output.is_none() && w.error.is_none()),
        "declined payloads came back: {bare:?}"
    );

    match sys
        .await_workflow_result("wf-legacy-ok", BRISK_POLL, true)
        .await
        .unwrap()
    {
        AwaitedOutcome::Succeeded { output, .. } => {
            assert_eq!(output.as_deref(), Some("\"old output\""));
        }
        other => panic!("expected a success, got {other:?}"),
    }
    match sys
        .await_workflow_result("wf-legacy-err", BRISK_POLL, true)
        .await
        .unwrap()
    {
        AwaitedOutcome::Failed { error, .. } => assert_eq!(error, "\"old error\""),
        other => panic!("expected a failure, got {other:?}"),
    }
}

/// When both layouts hold a value, the payload table's wins: the legacy column is only a fallback
/// for rows the new tables know nothing about.
#[tokio::test]
async fn the_payload_tables_win_over_the_legacy_columns() {
    let (sys, db) = sysdb().await;
    let pool = db.pool().await;
    sqlx::query(
        r#"INSERT INTO "dbos"."workflow_status" (workflow_uuid, status, name, inputs, output)
           VALUES ('wf-both', 'SUCCESS', 'checkout', '"legacy input"', '"legacy output"')"#,
    )
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query(
        r#"INSERT INTO "dbos"."workflow_input" (workflow_uuid, inputs) VALUES ('wf-both', '"new input"')"#,
    )
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query(
        r#"INSERT INTO "dbos"."workflow_output" (workflow_uuid, output) VALUES ('wf-both', '"new output"')"#,
    )
    .execute(&pool)
    .await
    .unwrap();

    let read = sys.get_workflow("wf-both").await.unwrap().unwrap();
    assert_eq!(read.input.as_deref(), Some("\"new input\""));
    assert_eq!(read.output.as_deref(), Some("\"new output\""));
}

/// Starting a workflow and finishing it write the payloads to the new tables and nothing to the
/// legacy columns, so a peer that reads only the new tables sees them.
#[tokio::test]
async fn payloads_are_written_to_the_payload_tables() {
    let (sys, db) = sysdb().await;
    let pool = db.pool().await;
    sys.init_workflow(
        &workflow("wf-new"),
        None,
        WorkflowIdReusePolicy::ReturnExisting,
    )
    .await
    .unwrap();
    assert_eq!(rows_for(&pool, "workflow_input", "wf-new").await, 1);
    assert_eq!(legacy_payloads(&pool, "wf-new").await, (None, None, None));

    let outcome = sys
        .record_workflow_outcome(
            "wf-new",
            Outcome::Output(Some("\"done\"")),
            &owner_token(&sys, "wf-new").await,
        )
        .await
        .unwrap();
    assert_eq!(outcome, OutcomeWrite::Recorded);
    let stored: (Option<String>, Option<String>) = sqlx::query_as(
        r#"SELECT output, error FROM "dbos"."workflow_output" WHERE workflow_uuid = 'wf-new'"#,
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(stored, (Some("\"done\"".to_owned()), None));
    assert_eq!(legacy_payloads(&pool, "wf-new").await, (None, None, None));

    // And a failure, whose error takes the same route.
    sys.init_workflow(
        &workflow("wf-new-failed"),
        None,
        WorkflowIdReusePolicy::ReturnExisting,
    )
    .await
    .unwrap();
    sys.record_workflow_outcome(
        "wf-new-failed",
        Outcome::Error("\"boom\""),
        &owner_token(&sys, "wf-new-failed").await,
    )
    .await
    .unwrap();
    let stored: (Option<String>, Option<String>) = sqlx::query_as(
        r#"SELECT output, error FROM "dbos"."workflow_output" WHERE workflow_uuid = 'wf-new-failed'"#,
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(stored, (None, Some("\"boom\"".to_owned())));
    assert_eq!(
        legacy_payloads(&pool, "wf-new-failed").await,
        (None, None, None)
    );
}

/// Resubmitting an existing workflow leaves its recorded input alone: that is the input it ran
/// with, and a replay has to see it.
#[tokio::test]
async fn a_resubmission_does_not_replace_the_input() {
    let (sys, _db) = sysdb().await;
    sys.init_workflow(
        &workflow("wf-same"),
        None,
        WorkflowIdReusePolicy::ReturnExisting,
    )
    .await
    .unwrap();
    let again = NewWorkflow {
        input: Some("\"something else\""),
        ..workflow("wf-same")
    };
    sys.init_workflow(&again, None, WorkflowIdReusePolicy::ReturnExisting)
        .await
        .unwrap();

    let read = sys.get_workflow("wf-same").await.unwrap().unwrap();
    assert_eq!(read.input, workflow("wf-same").input.map(str::to_owned));
}

/// A `workflow_input` row left behind by a status row that is gone does not leak into a fresh
/// workflow started under the same id.
#[tokio::test]
async fn a_fresh_start_replaces_an_orphaned_input() {
    let (sys, db) = sysdb().await;
    let pool = db.pool().await;
    sqlx::query(
        r#"INSERT INTO "dbos"."workflow_input" (workflow_uuid, inputs)
           VALUES ('wf-reused', '"stale"')"#,
    )
    .execute(&pool)
    .await
    .unwrap();

    sys.init_workflow(
        &workflow("wf-reused"),
        None,
        WorkflowIdReusePolicy::ReturnExisting,
    )
    .await
    .unwrap();
    let read = sys.get_workflow("wf-reused").await.unwrap().unwrap();
    assert_eq!(read.input, workflow("wf-reused").input.map(str::to_owned));
}

/// An outcome the status guard refuses writes no payload: the workflow is no longer this run's
/// to finish, and the winner's result is the only one readers should find.
#[tokio::test]
async fn a_refused_outcome_writes_no_payload() {
    let (sys, db) = sysdb().await;
    let pool = db.pool().await;
    sys.init_workflow(
        &workflow("wf-cancelled"),
        None,
        WorkflowIdReusePolicy::ReturnExisting,
    )
    .await
    .unwrap();
    let owner = owner_token(&sys, "wf-cancelled").await;
    sys.cancel_workflows(&["wf-cancelled"], false, None, None)
        .await
        .unwrap();

    let outcome = sys
        .record_workflow_outcome("wf-cancelled", Outcome::Output(Some("\"late\"")), &owner)
        .await
        .unwrap();
    assert_eq!(outcome, OutcomeWrite::AlreadyFinished);
    assert_eq!(rows_for(&pool, "workflow_output", "wf-cancelled").await, 0);
}

/// A workflow that failed under the legacy layout and then succeeded reports its new output and
/// no error: readers fall back column by column, so the old error must not survive.
#[tokio::test]
async fn a_new_outcome_hides_a_legacy_one() {
    let (sys, db) = sysdb().await;
    let pool = db.pool().await;
    // Pending again and claimed by its second run, but still carrying the error its first run
    // wrote to the legacy column.
    sqlx::query(
        r#"INSERT INTO "dbos"."workflow_status" (workflow_uuid, status, name, error, owner_xid)
           VALUES ('wf-retried', 'PENDING', 'checkout', '"first run failed"', 'second-run')"#,
    )
    .execute(&pool)
    .await
    .unwrap();

    sys.record_workflow_outcome(
        "wf-retried",
        Outcome::Output(Some("\"second run\"")),
        "second-run",
    )
    .await
    .unwrap();
    let read = sys.get_workflow("wf-retried").await.unwrap().unwrap();
    assert_eq!(read.output.as_deref(), Some("\"second run\""));
    assert_eq!(read.error, None, "the legacy error must not show through");
}

/// A fork carries its source's input into `workflow_input` under the fork's id, whether the
/// source's input is in the new table or only in the legacy column.
#[tokio::test]
async fn a_fork_copies_the_input_to_the_payload_table() {
    let (sys, db) = sysdb().await;
    let pool = db.pool().await;
    seed_payload_table_row(&pool, "wf-src-new").await;
    sqlx::query(
        r#"INSERT INTO "dbos"."workflow_status" (workflow_uuid, status, name, inputs)
           VALUES ('wf-src-old', 'SUCCESS', 'checkout', '"legacy input"')"#,
    )
    .execute(&pool)
    .await
    .unwrap();

    let forks = [
        Fork {
            forked_id: Some("wf-fork-new"),
            ..Fork::new("wf-src-new")
        },
        Fork {
            forked_id: Some("wf-fork-old"),
            ..Fork::new("wf-src-old")
        },
    ];
    sys.fork_workflows(&forks, &ForkOptions::default(), None)
        .await
        .unwrap();

    for (fork, expected) in [
        ("wf-fork-new", r#"{"positionalArgs":[7],"namedArgs":{}}"#),
        ("wf-fork-old", "\"legacy input\""),
    ] {
        assert_eq!(rows_for(&pool, "workflow_input", fork).await, 1, "{fork}");
        assert_eq!(legacy_payloads(&pool, fork).await.0, None, "{fork}");
        let read = sys.get_workflow(fork).await.unwrap().unwrap();
        assert_eq!(read.input.as_deref(), Some(expected), "{fork}");
    }
}

/// Deleting a workflow removes its payload rows and steps too. None of the three cascades from
/// `workflow_status` any more, so the delete has to name them.
#[tokio::test]
async fn deleting_a_workflow_removes_its_payloads_and_steps() {
    let (sys, db) = sysdb().await;
    let pool = db.pool().await;
    sys.init_workflow(
        &workflow("wf-doomed-payload"),
        None,
        WorkflowIdReusePolicy::ReturnExisting,
    )
    .await
    .unwrap();
    sys.record_step(
        "wf-doomed-payload",
        0,
        "charge",
        Outcome::Output(None),
        None,
        None,
        &owner_token(&sys, "wf-doomed-payload").await,
    )
    .await
    .unwrap();
    sys.record_workflow_outcome(
        "wf-doomed-payload",
        Outcome::Output(Some("1")),
        &owner_token(&sys, "wf-doomed-payload").await,
    )
    .await
    .unwrap();

    sys.delete_workflows(&["wf-doomed-payload"], false, None)
        .await
        .unwrap();
    for table in [
        "workflow_status",
        "workflow_input",
        "workflow_output",
        "operation_outputs",
    ] {
        assert_eq!(
            rows_for(&pool, table, "wf-doomed-payload").await,
            0,
            "{table} kept a row"
        );
    }
}

/// A bounce writes the new inputs where readers look first, and leaves the legacy column alone.
#[tokio::test]
async fn a_bounce_writes_the_inputs_to_the_payload_table() {
    let (sys, db) = sysdb().await;
    let pool = db.pool().await;
    let delay = std::time::Duration::from_secs(3600);
    enqueue_debounced(&sys, "wf-held", "checkout", "key-1", delay, None).await;

    let bounced = sys
        .debounce_delayed_workflow(&bounce("checkout", "key-1", delay), None)
        .await
        .unwrap();
    assert!(matches!(bounced, Debounce::Bounced { .. }));

    let stored: Option<String> = sqlx::query_scalar(
        r#"SELECT inputs FROM "dbos"."workflow_input" WHERE workflow_uuid = 'wf-held'"#,
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(stored.as_deref(), Some("\"later\""));
    assert_eq!(legacy_payloads(&pool, "wf-held").await.0, None);
}

/// **The timeout sweep cancels every expired active workflow of its application, whoever runs
/// it, and nothing else.**
///
/// The rows it must reach are the ones nothing else would time out: a queued workflow no worker
/// polls for, a delayed one whose release is still ahead, and a `PENDING` one whose executor died,
/// both claimed by this application and unclaimed. The rows it must leave are another
/// application's, an unexpired one, one with no deadline, and a finished one.
#[tokio::test]
async fn the_timeout_sweep_cancels_expired_workflows_nobody_is_running() {
    let db = test_database().await;
    let pool = db.pool().await;
    let named = |name: Option<&'static str>| {
        PostgresSystemDatabase::from_pool(
            pool.clone(),
            &Settings {
                application_name: name,
                ..Settings::default()
            },
        )
    };
    let (alpha, beta, anonymous) = (named(Some("alpha")), named(Some("beta")), named(None));
    let expired = Some(Timestamp::from_epoch_ms(1_000));
    let unexpired = Some(Timestamp::from_epoch_ms(i64::MAX / 2));

    let rows: [(&PostgresSystemDatabase, NewWorkflow); 8] = [
        (
            &alpha,
            NewWorkflow {
                queue_name: Some("unpolled"),
                deadline: expired,
                ..workflow("wf-queued")
            },
        ),
        (
            &alpha,
            NewWorkflow {
                queue_name: Some("unpolled"),
                delay: Some(std::time::Duration::from_secs(3600)),
                deadline: expired,
                ..workflow("wf-delayed")
            },
        ),
        (
            &alpha,
            NewWorkflow {
                executor_id: Some("dead-executor"),
                deadline: expired,
                ..workflow("wf-orphan")
            },
        ),
        (
            &anonymous,
            NewWorkflow {
                executor_id: Some("dead-executor"),
                deadline: expired,
                ..workflow("wf-orphan-unclaimed")
            },
        ),
        (
            &beta,
            NewWorkflow {
                deadline: expired,
                ..workflow("wf-peer")
            },
        ),
        (
            &alpha,
            NewWorkflow {
                deadline: unexpired,
                ..workflow("wf-unexpired")
            },
        ),
        (&alpha, workflow("wf-no-deadline")),
        (
            &alpha,
            NewWorkflow {
                deadline: expired,
                ..workflow("wf-done")
            },
        ),
    ];
    for (sys, wf) in &rows {
        sys.init_workflow(wf, None, WorkflowIdReusePolicy::ReturnExisting)
            .await
            .unwrap();
    }
    alpha
        .record_workflow_outcome(
            "wf-done",
            Outcome::Output(Some("1")),
            &owner_token(&alpha, "wf-done").await,
        )
        .await
        .unwrap();
    assert_eq!(
        alpha
            .get_workflow("wf-delayed")
            .await
            .unwrap()
            .unwrap()
            .status,
        WorkflowState::Delayed
    );

    let mut cancelled = alpha.cancel_timed_out_workflows(1000).await.unwrap();
    cancelled.sort();
    assert_eq!(
        cancelled,
        [
            "wf-delayed",
            "wf-orphan",
            "wf-orphan-unclaimed",
            "wf-queued"
        ]
    );
    for id in &cancelled {
        let row = alpha.get_workflow(id).await.unwrap().unwrap();
        assert_eq!(row.status, WorkflowState::Cancelled, "{id}");
        let expected =
            (id.as_str() == "wf-queued" || id.as_str() == "wf-delayed").then_some("unpolled");
        assert_eq!(row.queue_name.as_deref(), expected, "{id} keeps its queue");
        assert_eq!(row.owner_xid, None, "{id} has no owner left");
        assert!(row.completed_at.is_some(), "{id} is stamped complete");
    }
    for (id, status) in [
        ("wf-peer", WorkflowState::Pending),
        ("wf-unexpired", WorkflowState::Pending),
        ("wf-no-deadline", WorkflowState::Pending),
        ("wf-done", WorkflowState::Success),
    ] {
        assert_eq!(
            alpha.get_workflow(id).await.unwrap().unwrap().status,
            status,
            "{id} is left alone"
        );
    }
    assert!(
        alpha
            .cancel_timed_out_workflows(1000)
            .await
            .unwrap()
            .is_empty(),
        "a second pass finds nothing"
    );
}

/// The timeout sweep takes the oldest deadlines first, and no more than its limit in one pass.
#[tokio::test]
async fn the_timeout_sweep_takes_the_oldest_deadlines_first_up_to_its_limit() {
    let (sys, _db) = sysdb().await;
    for (id, deadline) in [
        ("wf-third", 3_000),
        ("wf-first", 1_000),
        ("wf-second", 2_000),
    ] {
        sys.init_workflow(
            &NewWorkflow {
                deadline: Some(Timestamp::from_epoch_ms(deadline)),
                ..workflow(id)
            },
            None,
            WorkflowIdReusePolicy::ReturnExisting,
        )
        .await
        .unwrap();
    }

    let mut first = sys.cancel_timed_out_workflows(2).await.unwrap();
    first.sort();
    assert_eq!(first, ["wf-first", "wf-second"]);
    assert_eq!(
        sys.cancel_timed_out_workflows(2).await.unwrap(),
        ["wf-third"]
    );
}

/// **A run's own timeout cancel lands only while the run still owns the workflow.** A run that has
/// lost it leaves the timeout to the sweep and to the new owner, as it does every other write; the
/// owner's cancel goes through once the database's clock is past the deadline.
#[tokio::test]
async fn a_timeout_cancel_lands_only_for_the_owner() {
    let (sys, db) = sysdb().await;
    let past = NewWorkflow {
        deadline: Some(Timestamp::from_epoch_ms(1_000)),
        ..workflow("wf-expired")
    };
    sys.init_workflow(&past, None, WorkflowIdReusePolicy::ReturnExisting)
        .await
        .unwrap();
    // As a claimed queue row is: running, and still named for its queue.
    sqlx::query(
        r#"UPDATE "dbos"."workflow_status" SET queue_name = 'q' WHERE workflow_uuid = 'wf-expired'"#,
    )
    .execute(&db.pool().await)
    .await
    .unwrap();
    let row = sys.get_workflow("wf-expired").await.unwrap().unwrap();
    let owner = row.owner_xid.expect("a started row is owned");

    assert!(
        !sys.cancel_if_timed_out("wf-expired", "a-stale-run")
            .await
            .unwrap(),
        "a run that lost the workflow cancelled it"
    );
    let row = sys.get_workflow("wf-expired").await.unwrap().unwrap();
    assert_eq!(row.status, WorkflowState::Pending);

    assert!(sys.cancel_if_timed_out("wf-expired", &owner).await.unwrap());
    let row = sys.get_workflow("wf-expired").await.unwrap().unwrap();
    assert_eq!(row.status, WorkflowState::Cancelled);
    assert_eq!(row.owner_xid, None, "the cancel clears the owner");
    assert_eq!(row.queue_name.as_deref(), Some("q"), "and keeps the queue");
}

/// **The owner token through a workflow's life.** A claim writes its own token, a different one
/// per claim; an outcome write lands only for the current owner; and every hand-off (a cancel, a
/// resume, recovery's re-enqueue, and the outcome itself) clears it, so the execution that held
/// it is refused at its next write.
#[tokio::test]
async fn the_owner_token_follows_claims_and_is_cleared_by_every_hand_off() {
    let (sys, _db) = sysdb().await;
    sys.upsert_queue(&NewQueue::new("owned"), OnExistingQueue::Update)
        .await
        .unwrap();
    let queue = sys.get_queue("owned").await.unwrap().unwrap();
    let queued = NewWorkflow {
        queue_name: Some("owned"),
        executor_id: Some("local"),
        application_version: Some("v1"),
        ..workflow("wf-token")
    };
    sys.init_workflow(&queued, None, WorkflowIdReusePolicy::ReturnExisting)
        .await
        .unwrap();
    assert_eq!(
        workflow_owner(&sys, "wf-token").await,
        None,
        "nobody owns a queued workflow"
    );

    sys.start_queued_workflows(&queue, "local", "v1", "claim-1", None, 0, 0)
        .await
        .unwrap();
    assert_eq!(
        workflow_owner(&sys, "wf-token").await.as_deref(),
        Some("claim-1")
    );

    sys.reenqueue_for_recovery(&["local"], Some("v1"), INTERNAL_QUEUE)
        .await
        .unwrap();
    assert_eq!(
        workflow_owner(&sys, "wf-token").await,
        None,
        "recovery's re-enqueue clears it"
    );

    // Back on its own queue, which recovery keeps.
    sys.start_queued_workflows(&queue, "local", "v1", "claim-2", None, 0, 0)
        .await
        .unwrap();
    assert_eq!(
        workflow_owner(&sys, "wf-token").await.as_deref(),
        Some("claim-2"),
        "each claim writes its own token"
    );

    assert_eq!(
        sys.record_workflow_outcome("wf-token", Outcome::Output(Some("1")), "claim-1")
            .await
            .unwrap(),
        OutcomeWrite::AlreadyFinished,
        "a superseded execution's outcome is refused"
    );
    assert_eq!(
        sys.get_workflow("wf-token").await.unwrap().unwrap().status,
        WorkflowState::Pending
    );

    sys.resume_workflows(&["wf-token"], Some("owned"), None, None, None)
        .await
        .unwrap();
    assert_eq!(
        workflow_owner(&sys, "wf-token").await,
        None,
        "a resume clears it"
    );

    sys.start_queued_workflows(&queue, "local", "v1", "claim-3", None, 0, 0)
        .await
        .unwrap();
    assert_eq!(
        sys.record_workflow_outcome("wf-token", Outcome::Output(Some("1")), "claim-3")
            .await
            .unwrap(),
        OutcomeWrite::Recorded
    );
    assert_eq!(
        workflow_owner(&sys, "wf-token").await,
        None,
        "the outcome clears it"
    );

    sys.init_workflow(
        &workflow("wf-token-cancel"),
        None,
        WorkflowIdReusePolicy::ReturnExisting,
    )
    .await
    .unwrap();
    sys.cancel_workflows(&["wf-token-cancel"], false, None, None)
        .await
        .unwrap();
    assert_eq!(
        sys.get_workflow("wf-token-cancel")
            .await
            .unwrap()
            .unwrap()
            .owner_xid,
        None,
        "a cancel clears it"
    );
}

/// The row's `owner_xid`.
async fn workflow_owner(sys: &PostgresSystemDatabase, workflow_id: &str) -> Option<String> {
    sys.get_workflow(workflow_id)
        .await
        .unwrap()
        .unwrap()
        .owner_xid
}

/// Hands `workflow_id` to the execution holding `owner_xid`, as the claim that dequeues it would.
async fn claim_as(db: &support::TestDatabase, workflow_id: &str, owner_xid: &str) {
    sqlx::query(r#"UPDATE "dbos"."workflow_status" SET owner_xid = $1 WHERE workflow_uuid = $2"#)
        .bind(owner_xid)
        .bind(workflow_id)
        .execute(&db.pool().await)
        .await
        .unwrap();
}

/// Whether `result` is the fence refusing `workflow_id`.
fn refused<T: std::fmt::Debug>(result: Result<T, Error>, workflow_id: &str) -> bool {
    matches!(result, Err(Error::WorkflowConflict { workflow_id: ref id }) if id == workflow_id)
}

/// **The owner check says why it refused.** A cancelled row answers `WorkflowCancelled`, whichever
/// execution asks; once a resume has taken it out of `CANCELLED`, the same stale execution is told
/// `WorkflowConflict`, because it has been superseded, and the write lands in neither case.
#[tokio::test]
async fn the_owner_check_tells_a_cancel_from_a_hand_off() {
    let (sys, db) = sysdb().await;
    let id = "wf-why-refused";
    sys.init_workflow(&workflow(id), None, WorkflowIdReusePolicy::ReturnExisting)
        .await
        .unwrap();
    let stale = owner_token(&sys, id).await;
    let write = async || {
        sys.record_step(
            id,
            0,
            "late",
            Outcome::Output(Some("1")),
            None,
            None,
            &stale,
        )
        .await
    };

    sys.cancel_workflows(&[id], false, None, None)
        .await
        .unwrap();
    assert!(
        matches!(write().await, Err(Error::WorkflowCancelled { workflow_id: ref w }) if w == id),
        "a cancelled row"
    );

    sys.resume_workflows(&[id], None, None, None, None)
        .await
        .unwrap();
    assert!(refused(write().await, id), "a resumed row");

    let steps = sys
        .list_workflow_steps(id, false, None, None, None)
        .await
        .unwrap();
    assert!(steps.is_empty(), "{steps:?}");

    // A writer that cancels without clearing the owner: the status decides, not the token.
    let id = "wf-cancelled-still-owned";
    sys.init_workflow(&workflow(id), None, WorkflowIdReusePolicy::ReturnExisting)
        .await
        .unwrap();
    let holder = owner_token(&sys, id).await;
    sqlx::query(
        r#"UPDATE "dbos"."workflow_status" SET status = 'CANCELLED' WHERE workflow_uuid = $1"#,
    )
    .bind(id)
    .execute(&db.pool().await)
    .await
    .unwrap();
    let write = sys
        .record_step(
            id,
            0,
            "late",
            Outcome::Output(Some("1")),
            None,
            None,
            &holder,
        )
        .await;
    assert!(
        matches!(write, Err(Error::WorkflowCancelled { workflow_id: ref w }) if w == id),
        "{write:?}"
    );
}

/// **Every write a workflow makes is refused once its execution no longer owns it**, and writes
/// nothing: steps, child starts and their records, sends (from the workflow and from inside a
/// step), a consume, events, stream writes and closes, sleeps, a checkpointed management call and
/// a checkpointed read. The current owner's token goes on writing.
#[tokio::test]
async fn a_stale_execution_writes_nothing() {
    let (sys, db) = sysdb().await;
    let pool = db.pool().await;
    let id = "wf-stale";
    sys.init_workflow(&workflow(id), None, WorkflowIdReusePolicy::ReturnExisting)
        .await
        .unwrap();
    sqlx::query(
        r#"UPDATE "dbos"."workflow_status" SET owner_xid = 'current' WHERE workflow_uuid = $1"#,
    )
    .bind(id)
    .execute(&pool)
    .await
    .unwrap();
    sys.init_workflow(
        &workflow("wf-mailbox"),
        None,
        WorkflowIdReusePolicy::ReturnExisting,
    )
    .await
    .unwrap();
    sys.init_workflow(
        &workflow("wf-bystander"),
        None,
        WorkflowIdReusePolicy::ReturnExisting,
    )
    .await
    .unwrap();
    // A message waiting for the stale execution's recv, which must stay unconsumed.
    sys.send_message(
        &Message {
            destination_id: id,
            topic: None,
            message: "\"waiting\"",
            idempotency_key: None,
        },
        Some(PORTABLE_JSON),
        None,
        false,
        None,
    )
    .await
    .unwrap();

    let stale = "stale";
    let timing = Some(StepTiming {
        started_at: Timestamp::now(),
        completed_at: Timestamp::now(),
    });
    assert!(refused(
        sys.record_step(
            id,
            0,
            "step",
            Outcome::Output(Some("1")),
            None,
            timing,
            stale
        )
        .await,
        id
    ));
    assert!(refused(
        sys.record_child_result(
            id,
            1,
            "wf-child",
            Outcome::Output(Some("1")),
            None,
            timing,
            stale
        )
        .await,
        id
    ));
    assert!(refused(
        sys.record_child_workflow(id, "wf-child", 2, "child", None, stale)
            .await,
        id
    ));
    assert!(refused(
        sys.init_workflow(
            &workflow("wf-child"),
            Some(InitWorkflowParent::Caller(InitWorkflowCaller {
                parent_workflow_id: id,
                step_id: 3,
                step_name: "child",
                started_at: Timestamp::now(),
                owner_xid: stale,
                codec: &support::TestCodec,
                deduplication_joins: false,
            })),
            WorkflowIdReusePolicy::ReturnExisting,
        )
        .await,
        id
    ));
    let message = Message {
        destination_id: "wf-mailbox",
        topic: None,
        message: "\"hello\"",
        idempotency_key: None,
    };
    let stale_owner = Some(dbos::sysdb::types::WorkflowOwner {
        workflow_id: id,
        owner_xid: "stale",
    });
    assert!(refused(
        sys.send_message(
            &message,
            Some(PORTABLE_JSON),
            Some(sender(id, 4)),
            false,
            stale_owner
        )
        .await,
        id
    ));
    // From inside a step: nothing is recorded, but the sender is still checked.
    assert!(refused(
        sys.send_messages(&[message], Some(PORTABLE_JSON), None, false, stale_owner)
            .await,
        id
    ));
    assert!(refused(
        sys.recv(
            support::step_caller(id, 5, stale),
            6,
            None,
            std::time::Duration::from_millis(10)
        )
        .await,
        id
    ));
    assert!(refused(
        sys.set_event(
            support::step_caller(id, 7, stale),
            "key",
            "1",
            Some(PORTABLE_JSON)
        )
        .await,
        id
    ));
    assert!(refused(
        sys.write_stream(
            support::step_caller(id, 8, stale),
            "key",
            "1",
            Some(PORTABLE_JSON),
            WrittenBy::Workflow
        )
        .await,
        id
    ));
    assert!(refused(
        sys.close_stream(support::step_caller(id, 9, stale), "key", WrittenBy::Step)
            .await,
        id
    ));
    assert!(refused(
        sys.record_sleep(
            support::step_caller(id, 10, stale),
            std::time::Duration::ZERO
        )
        .await,
        id
    ));
    assert!(refused(
        sys.cancel_workflows(
            &["wf-bystander"],
            false,
            Some(id),
            Some(support::step_caller(id, 11, stale)),
        )
        .await,
        id
    ));
    assert!(refused(
        sys.get_event(
            "wf-bystander",
            "key",
            std::time::Duration::from_millis(10),
            Some(GetEventCaller {
                workflow_id: id,
                step_id: 12,
                timeout_step_id: 13,
                codec: &support::TestCodec,
                owner_xid: stale,
            }),
        )
        .await,
        id
    ));

    let count = |sql: &'static str| {
        let pool = pool.clone();
        async move {
            sqlx::query_scalar::<_, i64>(sql)
                .fetch_one(&pool)
                .await
                .unwrap()
        }
    };
    assert_eq!(
        count(
            r#"SELECT COUNT(*) FROM "dbos"."operation_outputs" WHERE workflow_uuid = 'wf-stale'"#
        )
        .await,
        0,
        "no step was recorded"
    );
    assert!(
        sys.get_workflow("wf-child").await.unwrap().is_none(),
        "no child was created"
    );
    assert_eq!(
        count(
            r#"SELECT COUNT(*) FROM "dbos"."notifications" WHERE destination_uuid = 'wf-mailbox'"#
        )
        .await,
        0,
        "nothing was sent"
    );
    assert_eq!(
        count(
            r#"SELECT COUNT(*) FROM "dbos"."notifications"
               WHERE destination_uuid = 'wf-stale' AND consumed_by_function_id IS NULL"#
        )
        .await,
        1,
        "the waiting message is still there for the new owner"
    );
    assert_eq!(
        count(r#"SELECT COUNT(*) FROM "dbos"."workflow_events" WHERE workflow_uuid = 'wf-stale'"#)
            .await,
        0,
        "no event was set"
    );
    assert_eq!(
        count(r#"SELECT COUNT(*) FROM "dbos"."streams" WHERE workflow_uuid = 'wf-stale'"#).await,
        0,
        "nothing was streamed"
    );
    assert_eq!(
        sys.get_workflow("wf-bystander")
            .await
            .unwrap()
            .unwrap()
            .status,
        WorkflowState::Pending,
        "the management call didn't run"
    );

    // The current owner writes as before, and an unowned row refuses everyone.
    sys.record_step(
        id,
        0,
        "step",
        Outcome::Output(Some("1")),
        None,
        timing,
        "current",
    )
    .await
    .expect("the owner's write is refused");
    sqlx::query(r#"UPDATE "dbos"."workflow_status" SET owner_xid = NULL WHERE workflow_uuid = $1"#)
        .bind(id)
        .execute(&pool)
        .await
        .unwrap();
    assert!(refused(
        sys.record_step(
            id,
            14,
            "step",
            Outcome::Output(Some("1")),
            None,
            timing,
            "current"
        )
        .await,
        id
    ));
    assert!(refused(
        sys.record_step(
            "wf-missing",
            0,
            "step",
            Outcome::Output(None),
            None,
            timing,
            "x"
        )
        .await,
        "wf-missing"
    ));
}

/// **The lock the owner check takes holds a hand-off back until the write commits**, so a hand-off
/// issued meanwhile can't land between the check and the write. The lock is taken by hand here,
/// with the check's own statement, because no write can be paused between its check and its
/// commit from outside; that every fenced write takes it first is what the stale-write test shows.
#[tokio::test]
async fn a_hand_off_waits_for_an_owner_checked_write_to_commit() {
    let (sys, db) = sysdb().await;
    if db.backend() == Backend::Cockroach {
        // The lock is the same there (`FOR NO KEY UPDATE` is taken as `FOR UPDATE`), but a
        // conflicting transaction is aborted and retried rather than made to wait, so there is no
        // wait to observe.
        return;
    }
    sys.init_workflow(
        &workflow("wf-locked"),
        None,
        WorkflowIdReusePolicy::ReturnExisting,
    )
    .await
    .unwrap();
    let pool = db.pool().await;
    let mut checked = pool.begin().await.unwrap();
    sqlx::query(
        r#"SELECT owner_xid FROM "dbos"."workflow_status" WHERE workflow_uuid = 'wf-locked'
           FOR NO KEY UPDATE"#,
    )
    .execute(&mut *checked)
    .await
    .unwrap();

    let cancel = sys.cancel_workflows(&["wf-locked"], false, None, None);
    let mut cancel = std::pin::pin!(cancel);
    assert!(
        tokio::time::timeout(std::time::Duration::from_millis(300), &mut cancel)
            .await
            .is_err(),
        "the cancel didn't wait for the lock"
    );
    checked.commit().await.unwrap();
    let cancelled = tokio::time::timeout(std::time::Duration::from_secs(5), cancel)
        .await
        .expect("the cancel never ran")
        .unwrap();
    assert_eq!(cancelled, ["wf-locked"]);
}

// --- Suspended workflows ---------------------------------------------------------------------
//
// Suspending takes the enterprise crate, so the rows here are written by hand, as it would leave
// them: `SUSPENDED`, with the topic a receive waits on in `suspend_key` and its
// timeout in `delay_until_epoch_ms`.

/// Starts `id` and then sets its row to `status` by hand, with `delay_until_epoch_ms` set to
/// `delay_until`.
async fn start_and_set_status(
    sys: &PostgresSystemDatabase,
    db: &support::TestDatabase,
    id: &str,
    status: &str,
    delay_until: i64,
) {
    sys.init_workflow(&workflow(id), None, WorkflowIdReusePolicy::ReturnExisting)
        .await
        .unwrap();
    sqlx::query(
        r#"UPDATE "dbos"."workflow_status"
           SET status = $2, delay_until_epoch_ms = $3, owner_xid = NULL
           WHERE workflow_uuid = $1"#,
    )
    .bind(id)
    .bind(status)
    .bind(delay_until)
    .execute(&db.pool().await)
    .await
    .unwrap();
}

/// `id`'s `delay_until_epoch_ms`.
async fn delay_until(db: &support::TestDatabase, id: &str) -> Option<i64> {
    sqlx::query_scalar(
        r#"SELECT delay_until_epoch_ms FROM "dbos"."workflow_status" WHERE workflow_uuid = $1"#,
    )
    .bind(id)
    .fetch_one(&db.pool().await)
    .await
    .unwrap()
}

/// **A suspended workflow is active.** It reads back as `SUSPENDED`, is listed by default and
/// as a queue's live work, keeps a wait for its result or for the first of a set open, and is
/// refused by a rewind as any running workflow is.
#[tokio::test]
async fn a_suspended_workflow_is_active() {
    use dbos::sysdb::types::WorkflowFilter as F;
    let (sys, db) = sysdb().await;
    start_and_set_status(&sys, &db, "wf-suspended", "SUSPENDED", i64::MAX).await;
    sqlx::query(
        r#"UPDATE "dbos"."workflow_status" SET queue_name = 'orders'
           WHERE workflow_uuid = 'wf-suspended'"#,
    )
    .execute(&db.pool().await)
    .await
    .unwrap();

    let row = sys.get_workflow("wf-suspended").await.unwrap().unwrap();
    assert_eq!(row.status, WorkflowState::Suspended);
    assert!(row.status.is_active());

    assert_eq!(ids(&sys, &F::default()).await, ["wf-suspended"]);
    let queued = F {
        queues_only: true,
        ..F::default()
    };
    assert_eq!(ids(&sys, &queued).await, ["wf-suspended"], "live work");

    assert!(
        tokio::time::timeout(
            BRIEFLY,
            sys.await_workflow_result("wf-suspended", BRISK_POLL, true)
        )
        .await
        .is_err(),
        "the wait for its result ended"
    );
    assert!(
        tokio::time::timeout(
            BRIEFLY,
            sys.await_first_workflow_id(&["wf-suspended"], BRISK_POLL)
        )
        .await
        .is_err(),
        "the wait for the first of a set ended"
    );
    assert!(
        tokio::time::timeout(
            BRIEFLY,
            sys.await_workflow_ids(&["wf-suspended"], BRISK_POLL)
        )
        .await
        .is_err(),
        "the wait for every one of a set ended"
    );

    let err = sys
        .rewind_workflows(
            &[Rewind {
                workflow_id: "wf-suspended",
                start_step: 0,
            }],
            &RewindOptions::default(),
            None,
        )
        .await
        .expect_err("a suspended workflow was rewound");
    let Error::WorkflowNotRewindable { status, .. } = err else {
        panic!("expected WorkflowNotRewindable, got {err:?}");
    };
    assert_eq!(status, "SUSPENDED");
}

/// **A suspended producer keeps its stream open.** A reader with nothing at its offset waits to
/// its deadline, as it would on a running producer, rather than reading the stream as ended.
#[tokio::test]
async fn awaiting_a_suspended_producer_times_out_at_the_deadline() {
    let (sys, db) = sysdb().await;
    start_and_set_status(&sys, &db, "wf-suspended", "SUSPENDED", i64::MAX).await;

    let wait = std::time::Duration::from_millis(300);
    let deadline = Timestamp::now().checked_add(wait).unwrap();
    let awaited = sys
        .await_stream_values(
            "wf-suspended",
            "progress",
            0,
            10,
            Some(deadline),
            std::time::Duration::from_millis(50),
        )
        .await
        .unwrap();
    assert_eq!(awaited, AwaitedStream::TimedOut);
    // On the clock the deadline was set on. It counts whole milliseconds, so an `Instant` started
    // beside it can measure slightly less than the wait.
    assert!(Timestamp::now() >= deadline, "timed out early");
}

/// **A suspended workflow times out at its deadline**, and the sweep clears its `suspend_key`.
#[tokio::test]
async fn a_suspended_workflow_is_swept_at_its_deadline() {
    let (sys, db) = sysdb().await;
    sys.init_workflow(
        &NewWorkflow {
            deadline: Some(Timestamp::from_epoch_ms(1_000)),
            ..workflow("wf-expired")
        },
        None,
        WorkflowIdReusePolicy::ReturnExisting,
    )
    .await
    .unwrap();
    sqlx::query(
        r#"UPDATE "dbos"."workflow_status"
           SET status = 'SUSPENDED', suspend_key = 'approvals', owner_xid = NULL
           WHERE workflow_uuid = 'wf-expired'"#,
    )
    .execute(&db.pool().await)
    .await
    .unwrap();

    assert_eq!(
        sys.cancel_timed_out_workflows(10).await.unwrap(),
        ["wf-expired"]
    );
    let row = sys.get_workflow("wf-expired").await.unwrap().unwrap();
    assert_eq!(row.status, WorkflowState::Cancelled);
    assert_eq!(
        suspend_key(&db, "wf-expired").await,
        None,
        "the key was kept"
    );
}

/// **A status this build does not know reads as its stored string**, and is neither active nor
/// finished. A listing and a read of the workflow return it, a status filter naming it finds it,
/// a wait for its result, for a set it is in, and a reader of its stream keep waiting, and a
/// rewind refuses it as possibly running.
#[tokio::test]
async fn an_unknown_status_reads_as_its_stored_string() {
    use dbos::sysdb::types::WorkflowFilter as F;
    let (sys, db) = sysdb().await;
    start_and_set_status(&sys, &db, "wf-newer", "SOMETHING_NEWER", 0).await;

    let row = sys.get_workflow("wf-newer").await.unwrap().unwrap();
    let WorkflowState::Unknown(stored) = &row.status else {
        panic!("expected Unknown, got {:?}", row.status);
    };
    assert_eq!(stored.as_str(), "SOMETHING_NEWER");
    assert!(!row.status.is_active());
    let listed = sys.list_workflows(&F::default(), None).await.unwrap();
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].status, row.status);

    let named = F {
        status: vec![WorkflowState::from("SOMETHING_NEWER")],
        ..F::default()
    };
    assert_eq!(ids(&sys, &named).await, ["wf-newer"]);

    assert!(
        tokio::time::timeout(
            BRIEFLY,
            sys.await_workflow_result("wf-newer", BRISK_POLL, true)
        )
        .await
        .is_err(),
        "the wait for its result ended"
    );
    assert!(
        tokio::time::timeout(
            BRIEFLY,
            sys.await_first_workflow_id(&["wf-newer"], BRISK_POLL)
        )
        .await
        .is_err(),
        "the wait for the first of a set ended"
    );
    assert!(
        tokio::time::timeout(BRIEFLY, sys.await_workflow_ids(&["wf-newer"], BRISK_POLL))
            .await
            .is_err(),
        "the wait for every one of a set ended"
    );
    let deadline = Timestamp::now()
        .checked_add(std::time::Duration::from_millis(300))
        .unwrap();
    let awaited = sys
        .await_stream_values(
            "wf-newer",
            "progress",
            0,
            10,
            Some(deadline),
            std::time::Duration::from_millis(50),
        )
        .await
        .unwrap();
    assert_eq!(awaited, AwaitedStream::TimedOut, "the stream read as ended");

    let err = sys
        .rewind_workflows(
            &[Rewind {
                workflow_id: "wf-newer",
                start_step: 0,
            }],
            &RewindOptions::default(),
            None,
        )
        .await
        .expect_err("a workflow in an unknown status was rewound");
    let Error::WorkflowNotRewindable { status, .. } = err else {
        panic!("expected WorkflowNotRewindable, got {err:?}");
    };
    assert_eq!(status, "SOMETHING_NEWER");
}

/// **A send wakes the receivers suspended on its topics**, and nothing else: a `SUSPENDED`
/// destination waiting on the topic is made due at once, while one waiting on another topic, and a
/// destination that is not suspended, keep their delay. A send with no topic wakes a receive
/// waiting on the default topic.
#[tokio::test]
async fn a_send_wakes_the_receivers_suspended_on_its_topics() {
    let (sys, db) = sysdb().await;
    const LATER: i64 = 4_000_000_000_000;
    for (id, status, key) in [
        ("wf-waiting", "SUSPENDED", "approvals"),
        ("wf-elsewhere", "SUSPENDED", "invoices"),
        ("wf-running", "PENDING", "approvals"),
        ("wf-untopicked", "SUSPENDED", dbos::sysdb::NULL_TOPIC),
    ] {
        start_and_set_status(&sys, &db, id, status, LATER).await;
        sqlx::query(
            r#"UPDATE "dbos"."workflow_status" SET suspend_key = $2
               WHERE workflow_uuid = $1"#,
        )
        .bind(id)
        .bind(key)
        .execute(&db.pool().await)
        .await
        .unwrap();
    }

    let to = |destination_id| Message {
        destination_id,
        topic: Some("approvals"),
        message: "\"yes\"",
        idempotency_key: None,
    };
    sys.send_messages(
        &[to("wf-waiting"), to("wf-elsewhere"), to("wf-running")],
        Some(PORTABLE_JSON),
        None,
        false,
        None,
    )
    .await
    .unwrap();
    assert_eq!(delay_until(&db, "wf-waiting").await, Some(0), "not woken");
    assert_eq!(
        delay_until(&db, "wf-elsewhere").await,
        Some(LATER),
        "woken on another topic"
    );
    assert_eq!(
        delay_until(&db, "wf-running").await,
        Some(LATER),
        "a row that is not suspended was changed"
    );
    assert_eq!(
        delay_until(&db, "wf-untopicked").await,
        Some(LATER),
        "a workflow nothing was sent to was woken"
    );

    sys.send_message(
        &Message {
            destination_id: "wf-untopicked",
            topic: None,
            message: "\"yes\"",
            idempotency_key: None,
        },
        Some(PORTABLE_JSON),
        None,
        false,
        None,
    )
    .await
    .unwrap();
    assert_eq!(
        delay_until(&db, "wf-untopicked").await,
        Some(0),
        "a send with no topic did not wake a receive on the default topic"
    );
}

/// `id`'s `suspend_key`.
async fn suspend_key(db: &support::TestDatabase, id: &str) -> Option<String> {
    sqlx::query_scalar(
        r#"SELECT suspend_key FROM "dbos"."workflow_status" WHERE workflow_uuid = $1"#,
    )
    .bind(id)
    .fetch_one(&db.pool().await)
    .await
    .unwrap()
}

/// Sets `id` to `SUSPENDED` waiting on `key`, with its delay at `delay_until`. Starts it first if
/// it does not exist.
async fn suspend(
    sys: &PostgresSystemDatabase,
    db: &support::TestDatabase,
    id: &str,
    key: &str,
    delay_until: i64,
) {
    start_and_set_status(sys, db, id, "SUSPENDED", delay_until).await;
    sqlx::query(r#"UPDATE "dbos"."workflow_status" SET suspend_key = $2 WHERE workflow_uuid = $1"#)
        .bind(id)
        .bind(key)
        .execute(&db.pool().await)
        .await
        .unwrap();
}

/// A message to `destination_id` on `approvals`.
fn approval(destination_id: &str) -> Message<'_> {
    Message {
        destination_id,
        topic: Some("approvals"),
        message: "\"yes\"",
        idempotency_key: None,
    }
}

/// **A send from a workflow wakes as a client's does, once**: the send and its wake commit with
/// the step, so a replay of the step, which finds it recorded, neither delivers again nor wakes the
/// receiver again. A send from inside a step, which names its owner rather than a step of its own,
/// wakes too.
#[tokio::test]
async fn a_send_from_a_workflow_wakes_once() {
    let (sys, db) = sysdb().await;
    const LATER: i64 = 4_000_000_000_000;
    sys.init_workflow(
        &workflow("wf-sender"),
        None,
        WorkflowIdReusePolicy::ReturnExisting,
    )
    .await
    .unwrap();
    suspend(&sys, &db, "wf-waiting", "approvals", LATER).await;

    let caller = Some(sender("wf-sender", 1));
    sys.send_message(
        &approval("wf-waiting"),
        Some(PORTABLE_JSON),
        caller,
        false,
        None,
    )
    .await
    .unwrap();
    assert_eq!(delay_until(&db, "wf-waiting").await, Some(0), "not woken");

    // The receiver ran, found its message, and suspended again.
    suspend(&sys, &db, "wf-waiting", "approvals", LATER).await;
    sys.send_message(
        &approval("wf-waiting"),
        Some(PORTABLE_JSON),
        caller,
        false,
        None,
    )
    .await
    .unwrap();
    assert_eq!(
        delay_until(&db, "wf-waiting").await,
        Some(LATER),
        "a replayed send woke the receiver again"
    );
    assert_eq!(
        sys.get_all_notifications("wf-waiting").await.unwrap().len(),
        1,
        "a replayed send delivered again"
    );

    let owner_xid = owner_token(&sys, "wf-sender").await;
    let owner = dbos::sysdb::types::WorkflowOwner {
        workflow_id: "wf-sender",
        owner_xid: &owner_xid,
    };
    sys.send_message(
        &approval("wf-waiting"),
        Some(PORTABLE_JSON),
        None,
        false,
        Some(owner),
    )
    .await
    .unwrap();
    assert_eq!(
        delay_until(&db, "wf-waiting").await,
        Some(0),
        "a send from a step did not wake"
    );
}

/// **A send to a workflow's forks wakes a fork suspended on its topic**, as it wakes the workflow
/// the send names.
#[tokio::test]
async fn a_send_to_forks_wakes_a_suspended_fork() {
    let (sys, db) = sysdb().await;
    const LATER: i64 = 4_000_000_000_000;
    sys.init_workflow(
        &workflow("wf-root"),
        None,
        WorkflowIdReusePolicy::ReturnExisting,
    )
    .await
    .unwrap();
    suspend(&sys, &db, "wf-fork", "approvals", LATER).await;
    sqlx::query(
        r#"UPDATE "dbos"."workflow_status" SET forked_from = 'wf-root'
           WHERE workflow_uuid = 'wf-fork'"#,
    )
    .execute(&db.pool().await)
    .await
    .unwrap();

    sys.send_message(&approval("wf-root"), Some(PORTABLE_JSON), None, true, None)
        .await
        .unwrap();
    assert_eq!(
        delay_until(&db, "wf-fork").await,
        Some(0),
        "the fork was not woken"
    );
}

/// **Every write that takes a workflow out of `SUSPENDED` without running it clears its
/// `suspend_key`**: cancel, resume, and rewind (of a cancelled row still holding a key). A fork
/// never inherits its source's key. The timeout sweep's clearing
/// is checked where it sweeps one.
#[tokio::test]
async fn cancel_resume_and_rewind_clear_suspend_key() {
    let (sys, db) = sysdb().await;
    const LATER: i64 = 4_000_000_000_000;

    suspend(&sys, &db, "wf-cancelled", "approvals", LATER).await;
    sys.cancel_workflows(&["wf-cancelled"], false, None, None)
        .await
        .unwrap();
    assert_eq!(
        sys.get_workflow("wf-cancelled")
            .await
            .unwrap()
            .unwrap()
            .status,
        WorkflowState::Cancelled
    );
    assert_eq!(
        suspend_key(&db, "wf-cancelled").await,
        None,
        "cancel kept it"
    );

    suspend(&sys, &db, "wf-resumed", "approvals", LATER).await;
    sys.resume_workflows(&["wf-resumed"], None, None, None, None)
        .await
        .unwrap();
    assert_eq!(
        sys.get_workflow("wf-resumed")
            .await
            .unwrap()
            .unwrap()
            .status,
        WorkflowState::Enqueued
    );
    assert_eq!(suspend_key(&db, "wf-resumed").await, None, "resume kept it");

    start_and_set_status(&sys, &db, "wf-rewound", "CANCELLED", 0).await;
    sqlx::query(
        r#"UPDATE "dbos"."workflow_status" SET suspend_key = 'approvals'
           WHERE workflow_uuid = 'wf-rewound'"#,
    )
    .execute(&db.pool().await)
    .await
    .unwrap();
    sys.rewind_workflows(
        &[Rewind {
            workflow_id: "wf-rewound",
            start_step: 0,
        }],
        &RewindOptions::default(),
        None,
    )
    .await
    .unwrap();
    assert_eq!(suspend_key(&db, "wf-rewound").await, None, "rewind kept it");

    suspend(&sys, &db, "wf-source", "approvals", LATER).await;
    let forks = [Fork {
        original_id: "wf-source",
        forked_id: Some("wf-source-fork"),
        start_step: 0,
    }];
    sys.fork_workflows(&forks, &ForkOptions::default(), None)
        .await
        .unwrap();
    assert_eq!(
        suspend_key(&db, "wf-source-fork").await,
        None,
        "the fork inherited it"
    );
}

/// **A run's own timeout cancel clears `suspend_key`**, as the sweep's does, so a row cancelled
/// while `SUSPENDED` keeps no key.
#[tokio::test]
async fn a_timeout_cancel_clears_suspend_key() {
    let (sys, db) = sysdb().await;
    sys.init_workflow(
        &NewWorkflow {
            deadline: Some(Timestamp::from_epoch_ms(1_000)),
            ..workflow("wf-expired")
        },
        None,
        WorkflowIdReusePolicy::ReturnExisting,
    )
    .await
    .unwrap();
    sqlx::query(
        r#"UPDATE "dbos"."workflow_status" SET suspend_key = 'approvals'
           WHERE workflow_uuid = 'wf-expired'"#,
    )
    .execute(&db.pool().await)
    .await
    .unwrap();
    let owner = owner_token(&sys, "wf-expired").await;

    assert!(sys.cancel_if_timed_out("wf-expired", &owner).await.unwrap());
    let row = sys.get_workflow("wf-expired").await.unwrap().unwrap();
    assert_eq!(row.status, WorkflowState::Cancelled);
    assert_eq!(
        suspend_key(&db, "wf-expired").await,
        None,
        "the key was kept"
    );
}

// --- Workflows suspended awaiting a result ---------------------------------------------------
//
// Written by hand like the suspended receivers above: a workflow awaiting others' results lists
// itself in each one's `result_waiter_ids`, and is `SUSPENDED` with no wake time under the result
// key of the one it awaits, or the wait-first key for several.

/// Appends `waiter` to the `result_waiter_ids` of each of `targets`.
async fn list_waiter(db: &support::TestDatabase, waiter: &str, targets: &[&str]) {
    sqlx::query(
        r#"UPDATE "dbos"."workflow_status"
           SET result_waiter_ids = array_append(COALESCE(result_waiter_ids, ARRAY[]::TEXT[]), $1)
           WHERE workflow_uuid = ANY($2)"#,
    )
    .bind(waiter)
    .bind(targets)
    .execute(&db.pool().await)
    .await
    .unwrap();
}

/// Starts `waiter` and suspends it awaiting `targets`, listed in each.
async fn suspend_awaiting(
    sys: &PostgresSystemDatabase,
    db: &support::TestDatabase,
    waiter: &str,
    targets: &[&str],
) {
    sys.init_workflow(
        &workflow(waiter),
        None,
        WorkflowIdReusePolicy::ReturnExisting,
    )
    .await
    .unwrap();
    let key = match targets {
        [target] => format!("__dbos_result__:{target}"),
        _ => "__dbos_wait_first__".to_owned(),
    };
    sqlx::query(
        r#"UPDATE "dbos"."workflow_status"
           SET status = 'SUSPENDED', suspend_key = $2, delay_until_epoch_ms = NULL,
               owner_xid = NULL
           WHERE workflow_uuid = $1"#,
    )
    .bind(waiter)
    .bind(key)
    .execute(&db.pool().await)
    .await
    .unwrap();
    list_waiter(db, waiter, targets).await;
}

/// Asserts that each of `waiters` in `due` is due now, with a delay of 0, and every other one has
/// none.
async fn assert_woken(db: &support::TestDatabase, waiters: &[&str], due: &[&str]) {
    for waiter in waiters {
        let expected = due.contains(waiter).then_some(0);
        assert_eq!(delay_until(db, waiter).await, expected, "{waiter}");
    }
}

/// **Every write that finishes a workflow wakes the workflows suspended awaiting its result**:
/// success, error, a cancel and the cancel of a child in its cascade, the dead letter, the
/// timeout sweep and a run's own timeout cancel each make due every listed waiter, whether it
/// awaits that workflow alone or the first of several, and no other workflow's waiter.
#[tokio::test]
async fn finishing_a_workflow_wakes_the_workflows_suspended_awaiting_its_result() {
    let (sys, db) = sysdb().await;
    for target in [
        "wf-succeeds",
        "wf-fails",
        "wf-cancelled",
        "wf-child",
        "wf-dead-lettered",
    ] {
        sys.init_workflow(
            &workflow(target),
            None,
            WorkflowIdReusePolicy::ReturnExisting,
        )
        .await
        .unwrap();
    }
    for target in ["wf-times-out", "wf-swept"] {
        sys.init_workflow(
            &NewWorkflow {
                deadline: Some(Timestamp::from_epoch_ms(1_000)),
                ..workflow(target)
            },
            None,
            WorkflowIdReusePolicy::ReturnExisting,
        )
        .await
        .unwrap();
    }
    for setup in [
        r#"UPDATE "dbos"."workflow_status" SET parent_workflow_id = 'wf-cancelled'
           WHERE workflow_uuid = 'wf-child'"#,
        r#"UPDATE "dbos"."workflow_status" SET recovery_attempts = 5
           WHERE workflow_uuid = 'wf-dead-lettered'"#,
    ] {
        sqlx::query(setup).execute(&db.pool().await).await.unwrap();
    }

    let waiters = [
        ("wf-awaits-success", vec!["wf-succeeds"]),
        ("wf-also-awaits-success", vec!["wf-succeeds"]),
        ("wf-awaits-first", vec!["wf-succeeds", "wf-fails"]),
        ("wf-awaits-error", vec!["wf-fails"]),
        ("wf-awaits-cancel", vec!["wf-cancelled"]),
        ("wf-awaits-child", vec!["wf-child"]),
        ("wf-awaits-dead-letter", vec!["wf-dead-lettered"]),
        ("wf-awaits-timeout", vec!["wf-times-out"]),
        ("wf-awaits-sweep", vec!["wf-swept"]),
    ];
    for (waiter, targets) in &waiters {
        suspend_awaiting(&sys, &db, waiter, targets).await;
    }
    let waiters: Vec<&str> = waiters.iter().map(|(waiter, _)| *waiter).collect();
    // The waiters woken so far: after each finish, its own and no others.
    let mut due: Vec<&str> = Vec::new();

    let owner = owner_token(&sys, "wf-succeeds").await;
    assert_eq!(
        sys.record_workflow_outcome("wf-succeeds", Outcome::Output(Some("1")), &owner)
            .await
            .unwrap(),
        OutcomeWrite::Recorded
    );
    due.extend([
        "wf-awaits-success",
        "wf-also-awaits-success",
        "wf-awaits-first",
    ]);
    assert_woken(&db, &waiters, &due).await;

    let owner = owner_token(&sys, "wf-fails").await;
    assert_eq!(
        sys.record_workflow_outcome("wf-fails", Outcome::Error("\"boom\""), &owner)
            .await
            .unwrap(),
        OutcomeWrite::Recorded
    );
    due.push("wf-awaits-error");
    assert_woken(&db, &waiters, &due).await;

    let mut cancelled = sys
        .cancel_workflows(&["wf-cancelled"], true, None, None)
        .await
        .unwrap();
    cancelled.sort();
    assert_eq!(cancelled, ["wf-cancelled", "wf-child"]);
    due.extend(["wf-awaits-cancel", "wf-awaits-child"]);
    assert_woken(&db, &waiters, &due).await;

    assert_eq!(
        sys.dead_letter_workflows(&["wf-dead-lettered"], 5)
            .await
            .unwrap(),
        ["wf-dead-lettered"]
    );
    due.push("wf-awaits-dead-letter");
    assert_woken(&db, &waiters, &due).await;

    let owner = owner_token(&sys, "wf-times-out").await;
    assert!(
        sys.cancel_if_timed_out("wf-times-out", &owner)
            .await
            .unwrap()
    );
    due.push("wf-awaits-timeout");
    assert_woken(&db, &waiters, &due).await;

    assert_eq!(
        sys.cancel_timed_out_workflows(10).await.unwrap(),
        ["wf-swept"]
    );
    due.push("wf-awaits-sweep");
    assert_woken(&db, &waiters, &due).await;
}

/// **A finish wakes only the listed waiters still suspended on its result**, or on the first of a
/// set. A listed waiter that is running, suspended on a receive, or suspended awaiting another
/// workflow alone keeps its delay, and a workflow suspended under the finished workflow's key
/// without being listed is not looked for. A listed waiter now awaiting the first of another set
/// is woken, spuriously, since the wait-first key names no workflows. A `NULL` entry in the list
/// is ignored rather than failing the finish.
#[tokio::test]
async fn a_finish_wakes_only_the_listed_waiters_suspended_on_its_result() {
    let (sys, db) = sysdb().await;
    const LATER: i64 = 4_000_000_000_000;
    sys.init_workflow(
        &workflow("wf-target"),
        None,
        WorkflowIdReusePolicy::ReturnExisting,
    )
    .await
    .unwrap();
    suspend_awaiting(&sys, &db, "wf-awaiting", &["wf-target"]).await;
    start_and_set_status(&sys, &db, "wf-running", "PENDING", LATER).await;
    suspend(&sys, &db, "wf-receiving", "approvals", LATER).await;
    list_waiter(&db, "wf-running", &["wf-target"]).await;
    list_waiter(&db, "wf-receiving", &["wf-target"]).await;
    sys.init_workflow(
        &workflow("wf-other"),
        None,
        WorkflowIdReusePolicy::ReturnExisting,
    )
    .await
    .unwrap();
    suspend_awaiting(&sys, &db, "wf-moved-on", &["wf-other"]).await;
    list_waiter(&db, "wf-moved-on", &["wf-target"]).await;
    sys.init_workflow(
        &workflow("wf-another"),
        None,
        WorkflowIdReusePolicy::ReturnExisting,
    )
    .await
    .unwrap();
    suspend_awaiting(
        &sys,
        &db,
        "wf-first-of-another",
        &["wf-other", "wf-another"],
    )
    .await;
    list_waiter(&db, "wf-first-of-another", &["wf-target"]).await;
    suspend_awaiting(&sys, &db, "wf-unlisted", &["wf-target"]).await;
    sqlx::query(
        r#"UPDATE "dbos"."workflow_status"
           SET result_waiter_ids =
               array_append(array_remove(result_waiter_ids, 'wf-unlisted'), NULL)
           WHERE workflow_uuid = 'wf-target'"#,
    )
    .execute(&db.pool().await)
    .await
    .unwrap();

    assert_eq!(
        sys.cancel_workflows(&["wf-target"], false, None, None)
            .await
            .unwrap(),
        ["wf-target"]
    );
    assert_eq!(delay_until(&db, "wf-awaiting").await, Some(0), "not woken");
    assert_eq!(
        delay_until(&db, "wf-first-of-another").await,
        Some(0),
        "a waiter now awaiting the first of another set was not woken"
    );
    assert_eq!(
        delay_until(&db, "wf-running").await,
        Some(LATER),
        "a running waiter was changed"
    );
    assert_eq!(
        delay_until(&db, "wf-receiving").await,
        Some(LATER),
        "a waiter suspended on a receive was woken"
    );
    assert_eq!(
        delay_until(&db, "wf-moved-on").await,
        None,
        "a waiter awaiting another workflow was woken"
    );
    assert_eq!(
        delay_until(&db, "wf-unlisted").await,
        None,
        "a workflow not listed was woken"
    );
    let running = sys.get_workflow("wf-running").await.unwrap().unwrap();
    assert_eq!(running.status, WorkflowState::Pending);
}
