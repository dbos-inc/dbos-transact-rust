//! The background jobs: work one process of each application version does for every process of it.
//!
//! Every executor runs this loop, and whichever holds the background-jobs lock runs the jobs, once
//! per interval:
//!
//! - **Releasing delayed workflows.** A `DELAYED` row whose delay has expired becomes `ENQUEUED`,
//!   so the next dequeue finds it. See
//!   [`transition_delayed_workflows`](crate::sysdb::SystemDatabase::transition_delayed_workflows).
//! - **The workflow-timeout sweep.** It cancels the application's active workflows whose
//!   deadline has passed, whoever owns them and whichever active status they are in, so a
//!   workflow nobody is running still times out: an `ENQUEUED` or `DELAYED` child that inherited
//!   its parent's deadline, a workflow another executor suspended, or a `PENDING` workflow whose
//!   executor died. See
//!   [`cancel_timed_out_workflows`](crate::sysdb::SystemDatabase::cancel_timed_out_workflows).
//!   A workflow running in this process usually doesn't wait for the sweep: its own timer ends
//!   the body at the deadline, and the execution records the timeout itself once the database's
//!   clock agrees it has passed. Only when that clock hasn't yet does the execution wait for the
//!   sweep. See `run_until_deadline` and `time_out` in the workflow module.
//!
//! - **Re-enqueueing suspended workflows**, where [suspend mode](crate::Config::suspend_mode) is on.
//!   A `SUSPENDED` row whose wake time has passed, or that a message made due, becomes `ENQUEUED`.
//!
//! **One lock per application version**, so each version that is running has a holder, and the
//! newest code always runs the jobs; they tolerate two versions running them at once. The loop
//! records whether its process holds the lock in the executor's [`BackgroundLease`].
//!
//! **The holder keeps the lock in one idle transaction**, renewed in place between passes, so it
//! is never free while held. After [`HOLD`] it releases the lock and takes it again at once,
//! which gives a peer its chance; a holder that froze loses it to the transaction's idle timeout.
//! The others try again after about an interval. On CockroachDB, which grants every advisory lock,
//! every process holds it.
//!
//! A [`Role::Monitor`]: it outlives shutdown's drain, because a workflow still running may be
//! waiting on the sweep to record its timeout, and a draining holder is still the one its peers
//! wait on. It is aborted after the drain, which drops the held lock: its transaction rolls back as
//! its connection goes back to the pool, and a peer takes over within an interval.

use std::future::Future;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::task::Poll;
use std::time::Duration;

use tracing::Instrument;

use crate::dequeue::random_unit;
use crate::enterprise::SuspendBackend;
use crate::instance::Executor;
use crate::sysdb::{BackgroundJobLock, Error, SystemDatabase};
use crate::workflow::{Role, spawn_tracked};

/// How often the holder runs the jobs.
const DEFAULT_INTERVAL: Duration = Duration::from_secs(1);

/// How long a holder keeps one lock transaction before releasing the lock and taking it again.
const HOLD: Duration = Duration::from_secs(60);

/// How long the held lock may sit idle before the database ends the holder's session, releasing it.
const LOCK_IDLE_TIMEOUT: Duration = Duration::from_secs(5);

/// The most workflows one statement of the timeout sweep cancels. A full batch means more may be
/// waiting, so the sweep goes again at once.
const SWEEP_BATCH: i64 = 1000;

/// The interval [`set_interval`] chose, in milliseconds, or 0 for [`DEFAULT_INTERVAL`].
static INTERVAL_MS: AtomicU64 = AtomicU64::new(0);

/// Sets the interval every background-jobs loop started from now on runs at, in this process. For
/// tests, which would otherwise wait up to a second for each timeout or delay they check; zero
/// restores the default. Not public API: reached through `dbos::__private`.
pub fn set_interval(interval: Duration) {
    INTERVAL_MS.store(
        u64::try_from(interval.as_millis()).unwrap_or(u64::MAX),
        Ordering::Relaxed,
    );
}

/// The interval a loop started now runs at.
fn interval() -> Duration {
    match INTERVAL_MS.load(Ordering::Relaxed) {
        0 => DEFAULT_INTERVAL,
        ms => Duration::from_millis(ms),
    }
}

/// The background-jobs lock's job name for an application version: one lock per version.
pub(crate) fn lock_name(app_version: &str) -> String {
    format!("background_jobs.{app_version}")
}

/// Whether this process holds the background-jobs lock, as far as its loop knows.
///
/// Set when the loop takes the lock, cleared when a take is refused or fails, when a renewal
/// fails, and when the loop ends. It stays set from a release to the retake that follows it, and
/// past a renewal the database would refuse, until the loop tries it: two holders for a moment
/// only duplicate work the jobs tolerate.
#[derive(Debug, Default)]
pub(crate) struct BackgroundLease(AtomicBool);

impl BackgroundLease {
    /// Whether the lock is held.
    pub(crate) fn held(&self) -> bool {
        self.0.load(Ordering::SeqCst)
    }

    pub(crate) fn take(&self) {
        self.0.store(true, Ordering::SeqCst);
    }

    pub(crate) fn lose(&self) {
        self.0.store(false, Ordering::SeqCst);
    }
}

/// Clears a lease when dropped, which is how the loop ends: aborted, mid-wait or mid-job.
struct LoseOnDrop<'a>(&'a BackgroundLease);

impl Drop for LoseOnDrop<'_> {
    fn drop(&mut self) {
        self.0.lose();
    }
}

type JobFuture = Pin<Box<dyn Future<Output = Result<(), Error>> + Send>>;

/// One job, run once per pass by the holder.
pub(crate) struct Job {
    /// The `job` field a failure is logged with.
    name: &'static str,
    /// The message a failure is logged with.
    failure: &'static str,
    run: Box<dyn Fn() -> JobFuture + Send + Sync>,
}

impl Job {
    pub(crate) fn new<F, Fut>(name: &'static str, run: F) -> Self
    where
        F: Fn() -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<(), Error>> + Send + 'static,
    {
        Self {
            name,
            failure: "a background job failed",
            run: Box::new(move || Box::pin(run())),
        }
    }

    /// Logs a failure with `failure` as its message.
    pub(crate) fn logged_as(self, failure: &'static str) -> Self {
        Self { failure, ..self }
    }

    /// Runs the job once. A failure, a panic included, is logged and costs nothing else.
    pub(crate) async fn run_contained(&self) {
        match catch_panic(async { (self.run)().await }).await {
            Ok(Ok(())) => {}
            Ok(Err(error)) => {
                tracing::warn!(job = self.name, %error, "{}", self.failure);
            }
            Err(detail) => {
                tracing::warn!(job = self.name, "{}: it {detail}", self.failure);
            }
        }
    }
}

/// A set of jobs, the lock they run under, and the pace they run at.
pub(crate) struct BackgroundJobs {
    /// The lock's job name. See [`lock_name`].
    pub(crate) lock_name: String,
    /// How often the holder runs the jobs, and about how often the others try the lock.
    pub(crate) interval: Duration,
    /// How long one lock transaction is kept. See [`HOLD`].
    pub(crate) hold: Duration,
    /// How long the lock may sit idle before the database ends its session.
    pub(crate) idle_timeout: Duration,
    /// Run in this order on each pass.
    pub(crate) jobs: Vec<Job>,
}

/// Starts this executor's background-jobs loop: the delayed release, the timeout sweep and, with
/// suspend mode on, the re-enqueueing of suspended workflows, under its version's lock, setting the
/// executor's lease. Called once, by `launch`.
pub(crate) fn spawn(executor: Arc<Executor>) {
    let mut jobs = vec![release_delayed(&executor), sweep_timeouts(&executor)];
    if let Some(backend) = executor.suspend_backend() {
        jobs.push(wake_suspended(Arc::clone(backend)));
    }
    let background_jobs = BackgroundJobs {
        lock_name: lock_name(executor.app_version()),
        interval: interval(),
        hold: HOLD,
        idle_timeout: LOCK_IDLE_TIMEOUT,
        jobs,
    };
    spawn_tracked(
        &executor,
        Role::Monitor,
        "background jobs".to_owned(),
        {
            let executor = Arc::clone(&executor);
            async move {
                background_jobs
                    .run(executor.sysdb(), executor.background_lease())
                    .await;
            }
        }
        .instrument(tracing::info_span!("background_jobs")),
    );
}

/// Moves `DELAYED` workflows whose delay has expired to `ENQUEUED`.
fn release_delayed(executor: &Arc<Executor>) -> Job {
    let executor = Arc::clone(executor);
    Job::new("delayed_workflows", move || {
        let executor = Arc::clone(&executor);
        async move {
            let moved = executor.sysdb().transition_delayed_workflows().await?;
            if moved > 0 {
                tracing::debug!(workflows = moved, "delayed workflows are now enqueued");
            }
            Ok(())
        }
    })
}

/// Re-enqueues the application's suspended workflows that are due.
fn wake_suspended(backend: Arc<dyn SuspendBackend>) -> Job {
    Job::new("suspended_workflows", move || {
        let backend = Arc::clone(&backend);
        async move {
            let woken = backend.transition_suspended_workflows().await?;
            if woken > 0 {
                tracing::debug!(workflows = woken, "suspended workflows are now enqueued");
            }
            Ok(())
        }
    })
}

/// Cancels the application's active workflows past their deadline, a batch at a time until a
/// batch comes back short.
fn sweep_timeouts(executor: &Arc<Executor>) -> Job {
    let executor = Arc::clone(executor);
    Job::new("workflow_timeout", move || {
        let executor = Arc::clone(&executor);
        async move {
            loop {
                let cancelled = executor
                    .sysdb()
                    .cancel_timed_out_workflows(SWEEP_BATCH)
                    .await?;
                for workflow_id in &cancelled {
                    tracing::debug!(
                        workflow_id,
                        "the workflow exceeded its deadline and is cancelled"
                    );
                }
                if (cancelled.len() as i64) < SWEEP_BATCH {
                    return Ok(());
                }
            }
        }
    })
}

impl BackgroundJobs {
    /// Tries the lock, holding it and running the jobs while it has it, until the task is aborted.
    ///
    /// A failed take or a lost lock is logged and tried again after about an interval, jittered
    /// so that processes started together do not try together forever. A holder whose hold ended
    /// tries again at once, and so keeps the jobs unless a peer was quicker.
    pub(crate) async fn run(&self, sysdb: &dyn SystemDatabase, lease: &BackgroundLease) {
        let _lose = LoseOnDrop(lease);
        loop {
            let held = match sysdb
                .take_background_job_lock(&self.lock_name, self.idle_timeout)
                .await
            {
                Ok(Some(lock)) => {
                    lease.take();
                    match self.hold(lock).await {
                        Ok(()) => true,
                        Err(error) => {
                            lease.lose();
                            tracing::warn!(
                                lock = self.lock_name,
                                %error,
                                "lost the background jobs' lock"
                            );
                            false
                        }
                    }
                }
                Ok(None) => {
                    lease.lose();
                    false
                }
                Err(error) => {
                    lease.lose();
                    tracing::warn!(
                        lock = self.lock_name,
                        %error,
                        "could not take the background jobs' lock"
                    );
                    false
                }
            };
            if !held {
                crate::rt::sleep(self.interval.mul_f64(0.9 + 0.2 * random_unit())).await;
            }
        }
    }

    /// Runs the jobs once per interval while holding `lock`, renewing it before each next pass,
    /// until the hold has lasted [`hold`](Self::hold); then releases it. Fails, releasing it,
    /// when a renewal fails.
    async fn hold(&self, mut lock: Box<dyn BackgroundJobLock>) -> Result<(), Error> {
        let hold_until = crate::rt::now() + self.hold;
        let outcome = loop {
            // Timed from the pass's start, so slow jobs cannot shorten the interval.
            let started = crate::rt::now();
            for job in &self.jobs {
                // A panic is that job's failure too, so it costs neither the jobs after it nor the
                // loop.
                job.run_contained().await;
            }
            let elapsed = crate::rt::now().saturating_duration_since(started);
            crate::rt::sleep(self.interval.saturating_sub(elapsed)).await;
            if crate::rt::now() >= hold_until {
                break Ok(());
            }
            if let Err(error) = lock.renew().await {
                break Err(error);
            }
        };
        lock.release().await;
        outcome
    }
}

/// Runs the future `work`, with a panic out of it as an error. One that panicked is dropped, which
/// rolls back a transaction it held.
async fn catch_panic<Fut: Future>(work: Fut) -> Result<Fut::Output, String> {
    let mut work = std::pin::pin!(work);
    std::future::poll_fn(
        |cx| match catch_unwind(AssertUnwindSafe(|| work.as_mut().poll(cx))) {
            Ok(polled) => polled.map(Ok),
            Err(payload) => Poll::Ready(Err(panic_detail(&*payload))),
        },
    )
    .await
}

fn panic_detail(payload: &(dyn std::any::Any + Send)) -> String {
    let message = payload
        .downcast_ref::<&str>()
        .copied()
        .or_else(|| payload.downcast_ref::<String>().map(String::as_str));
    match message {
        Some(message) => format!("panicked: {message}"),
        None => "panicked".to_owned(),
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use std::sync::Mutex;
    use std::time::Instant;

    use super::*;
    use crate::sysdb::postgres::{PostgresSystemDatabase, Settings};

    /// Whether a test of the lock cannot run, which it cannot on CockroachDB: every process holds
    /// it there.
    fn skip_lock(db: &dbos_test_support::TestDatabase) -> bool {
        let skipping = db.backend() == dbos_test_support::Backend::Cockroach;
        if skipping {
            eprintln!("skipped on CockroachDB: it grants every advisory lock");
        }
        skipping
    }

    fn handle(pool: sqlx::PgPool) -> Arc<PostgresSystemDatabase> {
        Arc::new(PostgresSystemDatabase::from_pool(
            pool,
            &Settings {
                application_name: Some("jobs-app"),
                ..Settings::default()
            },
        ))
    }

    /// Waits up to five seconds for `condition`, and fails the test if it never holds.
    pub(crate) async fn eventually(what: &str, mut condition: impl FnMut() -> bool) {
        for _ in 0..100 {
            if condition() {
                return;
            }
            crate::rt::sleep(Duration::from_millis(50)).await;
        }
        panic!("timed out waiting for {what}");
    }

    /// Waits up to `within` for `peer` to find the lock `job_name` held, or free.
    async fn eventually_lock(
        peer: &dyn SystemDatabase,
        job_name: &str,
        held: bool,
        within: Duration,
    ) {
        let deadline = Instant::now() + within;
        loop {
            let taken = peer
                .take_background_job_lock(job_name, LOCK_IDLE_TIMEOUT)
                .await
                .unwrap();
            let found_held = taken.is_none();
            if let Some(lock) = taken {
                lock.release().await;
            }
            if found_held == held {
                return;
            }
            assert!(
                Instant::now() < deadline,
                "the lock {job_name} was not {} within {within:?}",
                if held { "held" } else { "free" }
            );
            crate::rt::sleep(Duration::from_millis(100)).await;
        }
    }

    /// **The loop stops with the executor.** Shutdown aborts the monitors once the drain is over,
    /// and the background-jobs loop is one of them.
    #[tokio::test]
    async fn the_background_jobs_stop_on_shutdown() {
        let db = dbos_test_support::test_database().await;
        let dbos = crate::DBOS::new(crate::Config {
            migrate: false,
            app_version: Some("1.0.0".to_owned()),
            ..crate::Config::new("jobs-stop-app", db.url())
        });
        dbos.register_workflow("noop", |()| async { Ok::<_, crate::Error>(()) })
            .unwrap();
        dbos.launch().await.expect("launch failed");
        let executor = dbos.executor("test").expect("launched");
        let running = |executor: &Executor| {
            executor
                .tasks(Role::Monitor)
                .running()
                .into_iter()
                .filter(|label| label == "background jobs")
                .count()
        };
        assert_eq!(running(&executor), 1, "no background-jobs loop is running");
        eventually("the lease to be taken", || {
            executor.background_lease().held()
        })
        .await;
        let postgres = db.backend() != dbos_test_support::Backend::Cockroach;
        let peer = PostgresSystemDatabase::from_pool(
            db.pool().await,
            &Settings {
                application_name: Some("jobs-stop-app"),
                ..Settings::default()
            },
        );
        if postgres {
            eventually_lock(&peer, &lock_name("1.0.0"), true, Duration::from_secs(5)).await;
        }

        dbos.shutdown().await;
        assert_eq!(running(&executor), 0, "the loop outlived shutdown");
        assert!(
            !executor.background_lease().held(),
            "a stopped loop kept its lease"
        );
        // Well under the idle timeout, so only shutdown's release can free the lock in time.
        if postgres {
            eventually_lock(&peer, &lock_name("1.0.0"), false, Duration::from_secs(2)).await;
        }
    }

    /// **Each application version has its own lock**, so each running version runs the jobs. Two
    /// executors of one application, on two versions, both lead, and the
    /// locks they hold are the ones their versions name.
    #[tokio::test]
    async fn each_application_version_has_its_own_lock() {
        let db = dbos_test_support::test_database().await;
        if skip_lock(&db) {
            return;
        }
        let mut launched = Vec::new();
        for version in ["v1", "v2"] {
            let dbos = crate::DBOS::new(crate::Config {
                migrate: false,
                app_version: Some(version.to_owned()),
                ..crate::Config::new("jobs-app", db.url())
            });
            dbos.register_workflow("noop", |()| async { Ok::<_, crate::Error>(()) })
                .unwrap();
            dbos.launch().await.expect("launch failed");
            launched.push(dbos);
        }
        for dbos in &launched {
            let executor = dbos.executor("test").expect("launched");
            eventually("both versions to lead", || {
                executor.background_lease().held()
            })
            .await;
        }
        let peer = handle(db.pool().await);
        for (name, free) in [
            ("background_jobs.v1", false),
            ("background_jobs.v2", false),
            ("background_jobs.v3", true),
        ] {
            let taken = peer
                .take_background_job_lock(name, LOCK_IDLE_TIMEOUT)
                .await
                .unwrap();
            assert_eq!(taken.is_some(), free, "{name}");
        }
        for dbos in launched {
            dbos.shutdown().await;
        }
    }

    /// **The jobs run once per interval across processes.** Two loops share one lock: whichever
    /// holds it runs the jobs, so their passes start at least an interval apart; a failing job
    /// does not stop the next; the holder's lease is held while its jobs run; and when the holder
    /// stops, its lease is lost and the other takes over with the lease.
    #[tokio::test]
    async fn the_background_jobs_run_once_per_interval_across_processes() {
        let db = dbos_test_support::test_database().await;
        if skip_lock(&db) {
            return;
        }
        let interval = Duration::from_millis(200);
        // (loop, when its job ran)
        let runs: Arc<Mutex<Vec<(&'static str, Instant)>>> = Arc::default();
        // Recorded rather than asserted, as the loop logs a job's failure and goes on.
        let unheld: Arc<Mutex<Vec<&'static str>>> = Arc::default();
        let leases: [Arc<BackgroundLease>; 2] = Default::default();
        let mut tasks = Vec::new();
        for (index, name) in ["local", "peer"].into_iter().enumerate() {
            let sysdb = handle(db.pool().await);
            let lease = Arc::clone(&leases[index]);
            let (runs, unheld) = (Arc::clone(&runs), Arc::clone(&unheld));
            let job_lease = Arc::clone(&lease);
            let background_jobs = BackgroundJobs {
                lock_name: "test_jobs".to_owned(),
                interval,
                hold: HOLD,
                idle_timeout: LOCK_IDLE_TIMEOUT,
                jobs: vec![
                    Job::new("failing", || async {
                        Err(Error::Malformed("injected job failure".to_owned()))
                    }),
                    Job::new("job", move || {
                        if !job_lease.held() {
                            unheld.lock().unwrap().push(name);
                        }
                        runs.lock().unwrap().push((name, Instant::now()));
                        async { Ok(()) }
                    }),
                ],
            };
            tasks.push(crate::rt::spawn(async move {
                background_jobs.run(&*sysdb, &lease).await;
            }));
        }

        eventually("eight passes", || runs.lock().unwrap().len() >= 8).await;
        let seen = runs.lock().unwrap().clone();
        assert!(unheld.lock().unwrap().is_empty(), "{:?}", unheld.lock());
        // Each pass starts an interval after the one before; the bounds allow for timer slack.
        let starts: Vec<Instant> = seen.iter().map(|(_, at)| *at).collect();
        let span = *starts.last().unwrap() - starts[0];
        assert!(
            span >= interval.mul_f64(0.9 * (starts.len() - 1) as f64),
            "{seen:?}"
        );
        assert!(
            starts
                .windows(2)
                .all(|pair| pair[1] - pair[0] >= interval / 2),
            "{seen:?}"
        );

        let holder = seen.last().unwrap().0;
        let (holder_index, other_index, other) = if holder == "local" {
            (0, 1, "peer")
        } else {
            (1, 0, "local")
        };
        let stopped = tasks.remove(holder_index);
        stopped.abort();
        let _ = stopped.await;
        assert!(
            !leases[holder_index].held(),
            "a stopped holder kept its lease"
        );

        eventually("the other loop to take over", || {
            runs.lock().unwrap().last().unwrap().0 == other && leases[other_index].held()
        })
        .await;
        for task in tasks {
            task.abort();
            let _ = task.await;
        }
    }

    /// **A job that panics is that job's failure**, and logged as one: the job after it in the pass
    /// still runs, it runs again on the next pass, and the loop goes on holding the lock and the
    /// lease.
    #[tokio::test]
    async fn a_job_that_panics_costs_neither_the_loop_nor_the_lock() {
        let db = dbos_test_support::test_database().await;
        let log = crate::log_capture::capture();
        let (panicked, after) = (Arc::new(AtomicU64::new(0)), Arc::new(AtomicU64::new(0)));
        let unheld = Arc::new(AtomicBool::new(false));
        let lease = Arc::new(BackgroundLease::default());
        let background_jobs = BackgroundJobs {
            lock_name: "panicking_jobs".to_owned(),
            interval: Duration::from_millis(100),
            hold: HOLD,
            idle_timeout: LOCK_IDLE_TIMEOUT,
            jobs: vec![
                Job::new("panicking", {
                    let panicked = Arc::clone(&panicked);
                    move || {
                        panicked.fetch_add(1, Ordering::SeqCst);
                        async { panic!("injected job panic") }
                    }
                }),
                Job::new("after", {
                    let (after, unheld, lease) =
                        (Arc::clone(&after), Arc::clone(&unheld), Arc::clone(&lease));
                    move || {
                        if !lease.held() {
                            unheld.store(true, Ordering::SeqCst);
                        }
                        after.fetch_add(1, Ordering::SeqCst);
                        async { Ok(()) }
                    }
                }),
            ],
        };
        let holder = handle(db.pool().await);
        let task = crate::rt::spawn({
            let lease = Arc::clone(&lease);
            async move { background_jobs.run(&*holder, &lease).await }
        });

        eventually("three passes", || after.load(Ordering::SeqCst) >= 3).await;
        assert!(!task.is_finished(), "the loop ended");
        assert!(panicked.load(Ordering::SeqCst) >= 3, "the job ran once");
        assert!(
            !unheld.load(Ordering::SeqCst),
            "the lease went with a panic"
        );
        assert!(lease.held());
        if db.backend() != dbos_test_support::Backend::Cockroach {
            let peer = handle(db.pool().await);
            let taken = peer
                .take_background_job_lock("panicking_jobs", LOCK_IDLE_TIMEOUT)
                .await
                .unwrap();
            assert!(taken.is_none(), "the lock went with a panic");
        }
        let logged = log.matching(
            tracing::Level::WARN,
            "a background job failed: it panicked: injected job panic",
        );
        assert!(logged.len() >= 3, "{:?}", log.events());
        assert!(
            logged
                .iter()
                .all(|event| event.field("job") == Some("panicking")),
            "{logged:?}"
        );
        task.abort();
        let _ = task.await;
    }

    /// **The lease is lost while a peer holds the lock**, and taken once the peer lets it go. The
    /// lease starts held, as a hold that just ended leaves it until the retake: the refused retake
    /// is what clears it.
    #[tokio::test]
    async fn the_lease_is_lost_while_a_peer_holds_the_lock() {
        let db = dbos_test_support::test_database().await;
        if skip_lock(&db) {
            return;
        }
        let peer = handle(db.pool().await);
        let held = peer
            .take_background_job_lock("contended_jobs", LOCK_IDLE_TIMEOUT)
            .await
            .unwrap()
            .expect("the lock is free");
        let runs = Arc::new(AtomicU64::new(0));
        let lease = Arc::new(BackgroundLease::default());
        lease.take();
        let background_jobs = BackgroundJobs {
            lock_name: "contended_jobs".to_owned(),
            interval: Duration::from_millis(100),
            hold: HOLD,
            idle_timeout: LOCK_IDLE_TIMEOUT,
            jobs: vec![Job::new("job", {
                let runs = Arc::clone(&runs);
                move || {
                    runs.fetch_add(1, Ordering::SeqCst);
                    async { Ok(()) }
                }
            })],
        };
        let loser = handle(db.pool().await);
        let task = crate::rt::spawn({
            let lease = Arc::clone(&lease);
            async move { background_jobs.run(&*loser, &lease).await }
        });

        eventually("the refused take to clear the lease", || !lease.held()).await;
        // Several refused tries later, still lost, and no job ran.
        crate::rt::sleep(Duration::from_millis(500)).await;
        assert!(!lease.held(), "a refused take set the lease");
        assert_eq!(runs.load(Ordering::SeqCst), 0, "a job ran without the lock");

        held.release().await;
        eventually("the lease to be taken", || lease.held()).await;
        eventually("a pass", || runs.load(Ordering::SeqCst) > 0).await;
        task.abort();
        let _ = task.await;
        assert!(!lease.held(), "an aborted loop kept its lease");
    }

    /// **The lease is lost when a renewal fails**, until the loop takes the lock again. The first
    /// pass idles past the lock's idle timeout, so the database ends the holder's session and the
    /// renewal after it fails; the loop then waits about an interval before its next take.
    #[tokio::test]
    async fn the_lease_is_lost_when_a_renewal_fails() {
        let db = dbos_test_support::test_database().await;
        if skip_lock(&db) {
            return;
        }
        let idle_timeout = Duration::from_millis(1500);
        let passes = Arc::new(AtomicU64::new(0));
        let lease = Arc::new(BackgroundLease::default());
        let background_jobs = BackgroundJobs {
            lock_name: "renewal_jobs".to_owned(),
            interval: Duration::from_millis(500),
            hold: HOLD,
            idle_timeout,
            jobs: vec![Job::new("job", {
                let passes = Arc::clone(&passes);
                move || {
                    let first = passes.fetch_add(1, Ordering::SeqCst) == 0;
                    async move {
                        if first {
                            crate::rt::sleep(Duration::from_secs(2)).await;
                        }
                        Ok(())
                    }
                }
            })],
        };
        let holder = handle(db.pool().await);
        let task = crate::rt::spawn({
            let lease = Arc::clone(&lease);
            async move { background_jobs.run(&*holder, &lease).await }
        });

        eventually("the lease to be taken", || lease.held()).await;
        eventually("the failed renewal to clear the lease", || !lease.held()).await;
        assert_eq!(
            passes.load(Ordering::SeqCst),
            1,
            "the lease was lost after a later pass"
        );
        eventually("the lease to be taken again", || lease.held()).await;
        eventually("a pass on the new hold", || {
            passes.load(Ordering::SeqCst) > 1
        })
        .await;
        task.abort();
        let _ = task.await;
    }

    /// **A holder keeps one lock session across intervals**, renewing it in place past the idle
    /// timeout, so a peer trying as fast as it can never finds the lock free mid-hold.
    #[tokio::test]
    async fn the_background_jobs_hold_one_lock_session_across_intervals() {
        let db = dbos_test_support::test_database().await;
        if skip_lock(&db) {
            return;
        }
        // Shorter than the peer's watch, so a hold that went idle instead of renewing would lose
        // its session mid-test, and twenty intervals long, so a stalled runner does not.
        let idle_timeout = Duration::from_secs(2);
        let runs = Arc::new(AtomicU64::new(0));
        let lease = Arc::new(BackgroundLease::default());
        let background_jobs = BackgroundJobs {
            lock_name: "hold_jobs".to_owned(),
            interval: Duration::from_millis(100),
            hold: Duration::from_secs(5),
            idle_timeout,
            jobs: vec![Job::new("job", {
                let runs = Arc::clone(&runs);
                move || {
                    runs.fetch_add(1, Ordering::SeqCst);
                    async { Ok(()) }
                }
            })],
        };
        let holder = handle(db.pool().await);
        let task = crate::rt::spawn({
            let lease = Arc::clone(&lease);
            async move { background_jobs.run(&*holder, &lease).await }
        });
        eventually("the lease to be taken", || lease.held()).await;

        let peer = handle(db.pool().await);
        let deadline = Instant::now() + Duration::from_secs(3);
        while Instant::now() < deadline {
            let taken = peer
                .take_background_job_lock("hold_jobs", idle_timeout)
                .await
                .unwrap();
            assert!(taken.is_none(), "a peer took the lock mid-hold");
            assert!(lease.held());
        }
        assert!(
            runs.load(Ordering::SeqCst) >= 10,
            "{} passes",
            runs.load(Ordering::SeqCst)
        );
        task.abort();
        let _ = task.await;
    }
}
