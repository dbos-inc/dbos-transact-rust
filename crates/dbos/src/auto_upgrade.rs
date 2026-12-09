//! The auto-upgrade loop: the enterprise crate's pass, run once per interval.

use std::sync::Arc;
use std::time::Duration;

use tracing::Instrument;

use crate::background_jobs::Job;
use crate::enterprise::AutoUpgradePass;
use crate::instance::Executor;
use crate::registry::{QualifiedWorkflowName, RegistrySnapshot};
use crate::workflow::{Role, spawn_tracked};
use crate::{Config, Enterprise, Result};

/// The registrations auto upgrade covers, sorted: those that enrolled, and, with `default` on,
/// those that did not opt out.
pub(crate) fn enrolled(workflows: &RegistrySnapshot, default: bool) -> Vec<QualifiedWorkflowName> {
    let mut enrolled: Vec<QualifiedWorkflowName> = workflows
        .iter()
        .filter(|(_, workflow)| workflow.auto_upgrade.unwrap_or(default))
        .map(|(name, _)| name.clone())
        .collect();
    enrolled.sort_by(|a, b| {
        (a.name(), a.class_name(), a.config_name()).cmp(&(
            b.name(),
            b.class_name(),
            b.config_name(),
        ))
    });
    enrolled
}

/// The enterprise crate that builds the pass, when any workflow enrolled.
pub(crate) fn enterprise(
    config: &Config,
    enrolled: &[QualifiedWorkflowName],
) -> Result<Option<Enterprise>> {
    if enrolled.is_empty() {
        return Ok(None);
    }
    // The entitlement check passes on DBOS Cloud without the crate.
    config.enterprise.clone().map(Some).ok_or_else(|| {
        crate::enterprise::missing_crate(crate::entitlements::AUTO_UPGRADE.description)
    })
}

/// Starts the executor's auto-upgrade loop, if it has a pass. Called once, by `launch`.
pub(crate) fn spawn(executor: &Arc<Executor>, interval: Duration) {
    let Some(pass) = executor.auto_upgrade() else {
        return;
    };
    let task = spawn_tracked(
        executor,
        Role::Monitor,
        "auto upgrade".to_owned(),
        run(pass_job(Arc::clone(pass)), interval).instrument(tracing::info_span!("auto_upgrade")),
    );
    executor.hold_auto_upgrade_task(task);
}

fn pass_job(pass: Arc<dyn AutoUpgradePass>) -> Job {
    Job::new("auto_upgrade", move || {
        let pass = Arc::clone(&pass);
        async move { pass.run().await.map(drop) }
    })
    .logged_as("Auto-upgrade pass failed")
}

/// Runs the pass at once, then once per `interval` after each pass ends, until aborted.
async fn run(job: Job, interval: Duration) {
    tracing::debug!(?interval, "Starting auto-upgrade");
    loop {
        job.run_contained().await;
        crate::rt::sleep(interval).await;
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

    use super::*;
    use crate::background_jobs::tests::eventually;
    use crate::enterprise::{
        AutoUpgradeOptions, ConductorConnection, ConductorOptions, EnterpriseEngine,
        EnterpriseProvider, EntitlementAnswer, EntitlementFailure, EntitlementRequest,
    };
    use crate::{Config, DBOS, Enterprise, Error, WorkflowOptions};

    const INTERVAL: Duration = Duration::from_millis(50);

    /// A stand-in for the enterprise crate: answers the entitlement check, recording the key
    /// each request carries, and builds a [`Recording`] pass.
    #[derive(Clone, Default)]
    struct StandIn(Arc<Shared>);

    #[derive(Default)]
    struct Shared {
        not_entitled: AtomicBool,       // answers `autoUpgrade: false`
        refusal: Mutex<Option<String>>, // the factory fails with this
        blocks_from: AtomicU64,         // a run from this one on never ends; 0 for none
        bearers: Mutex<Vec<String>>,
        passes: Mutex<Vec<Arc<Recording>>>,
        conductors: AtomicU64,
    }

    impl StandIn {
        fn enterprise(&self) -> Enterprise {
            Enterprise::new(self.clone())
        }

        fn bearers(&self) -> Vec<String> {
            self.0.bearers.lock().unwrap().clone()
        }

        fn passes(&self) -> Vec<Arc<Recording>> {
            self.0.passes.lock().unwrap().clone()
        }

        fn pass(&self) -> Arc<Recording> {
            let passes = self.passes();
            assert_eq!(passes.len(), 1, "one pass built");
            Arc::clone(&passes[0])
        }
    }

    #[async_trait::async_trait]
    impl EnterpriseProvider for StandIn {
        fn conductor(
            &self,
            _: EnterpriseEngine,
            _: ConductorOptions,
        ) -> crate::Result<Box<dyn ConductorConnection>> {
            self.0.conductors.fetch_add(1, Ordering::SeqCst);
            Ok(Box::new(Idle))
        }

        async fn request_entitlements(
            &self,
            request: EntitlementRequest,
        ) -> std::result::Result<EntitlementAnswer, EntitlementFailure> {
            let bearer = request
                .headers
                .iter()
                .find(|header| header.name == "Authorization")
                .map(|header| header.value.clone())
                .unwrap_or_default();
            self.0.bearers.lock().unwrap().push(bearer);
            let entitled = !self.0.not_entitled.load(Ordering::SeqCst);
            Ok(EntitlementAnswer {
                status: 200,
                error_code: None,
                body: format!(r#"{{"entitlements": {{"autoUpgrade": {entitled}}}}}"#),
            })
        }

        fn auto_upgrade(
            &self,
            engine: EnterpriseEngine,
            options: AutoUpgradeOptions,
        ) -> crate::Result<Box<dyn AutoUpgradePass>> {
            if let Some(refusal) = self.0.refusal.lock().unwrap().clone() {
                return Err(Error::Config(refusal));
            }
            let pass = Arc::new(Recording {
                options,
                engine,
                blocks_from: self.0.blocks_from.load(Ordering::SeqCst),
                runs: AtomicU64::new(0),
                saw_the_lease: AtomicBool::new(false),
                dropped_in_flight: AtomicBool::new(false),
            });
            self.0.passes.lock().unwrap().push(Arc::clone(&pass));
            Ok(Box::new(Built(pass)))
        }
    }

    struct Idle;

    #[async_trait::async_trait]
    impl ConductorConnection for Idle {
        fn start(&mut self) {}

        async fn stop(&mut self) {}
    }

    /// A pass that records what it was built with and each run.
    struct Recording {
        options: AutoUpgradeOptions,
        engine: EnterpriseEngine,
        blocks_from: u64,
        runs: AtomicU64,
        saw_the_lease: AtomicBool,
        dropped_in_flight: AtomicBool,
    }

    impl Recording {
        fn runs(&self) -> u64 {
            self.runs.load(Ordering::SeqCst)
        }
    }

    struct Built(Arc<Recording>);

    /// Sets its flag when dropped, which is how a run in flight ends when its task is aborted.
    struct SetOnDrop<'a>(&'a AtomicBool);

    impl Drop for SetOnDrop<'_> {
        fn drop(&mut self) {
            self.0.store(true, Ordering::SeqCst);
        }
    }

    #[async_trait::async_trait]
    impl AutoUpgradePass for Built {
        async fn run(&self) -> std::result::Result<u64, crate::sysdb::Error> {
            let pass = &self.0;
            let run = pass.runs.fetch_add(1, Ordering::SeqCst) + 1;
            if pass.engine.holds_background_jobs_lock() {
                pass.saw_the_lease.store(true, Ordering::SeqCst);
            }
            if pass.blocks_from != 0 && run >= pass.blocks_from {
                let _dropped = SetOnDrop(&pass.dropped_in_flight);
                std::future::pending::<()>().await;
            }
            Ok(0)
        }
    }

    /// A configuration whose enterprise key a self-hosted Conductor checks, through `stand_in`.
    fn config(app_name: &str, url: &str, stand_in: Option<&StandIn>) -> Config {
        Config {
            migrate: false,
            app_version: Some(format!("{app_name}-1.0.0")),
            transact_enterprise_key: Some("enterprise-key".to_owned()),
            conductor_url: Some("ws://127.0.0.1:9/conductor/v1alpha1".to_owned()),
            auto_upgrade_interval: Some(INTERVAL),
            enterprise: stand_in.map(StandIn::enterprise),
            ..Config::new(app_name, url)
        }
    }

    fn noop(dbos: &DBOS, name: &str, auto_upgrade: Option<bool>) {
        dbos.register_workflow_with(
            name,
            WorkflowOptions {
                auto_upgrade,
                ..WorkflowOptions::default()
            },
            |()| async { Ok::<_, Error>(()) },
        )
        .unwrap();
    }

    fn loop_running(dbos: &DBOS) -> bool {
        dbos.executor("test")
            .unwrap()
            .tasks(Role::Monitor)
            .running()
            .contains(&"auto upgrade".to_owned())
    }

    /// Refused before anything connects, so the database URL reaches nothing.
    const NOWHERE: &str = "postgres://127.0.0.1:9/nothing";

    /// **The flag needs a key**, and the refusal fails launch: a launch with the flag off then
    /// works.
    #[tokio::test]
    async fn the_flag_without_a_key_is_refused_at_launch() {
        let db = dbos_test_support::test_database().await;
        let stand_in = StandIn::default();
        let dbos = DBOS::new(Config {
            auto_upgrade: true,
            transact_enterprise_key: None,
            conductor_url: None,
            ..config("au-no-key-app", db.url(), Some(&stand_in))
        });
        noop(&dbos, "inherits", None);
        let err = dbos.launch().await.unwrap_err();
        assert!(matches!(err, Error::Config(_)), "{err}");
        assert!(
            err.to_string()
                .contains("Auto-upgrading workflows requires a DBOS key"),
            "{err}"
        );
        assert!(!dbos.is_launched());
        assert!(stand_in.bearers().is_empty());
        assert!(stand_in.passes().is_empty());

        let plain = DBOS::new(config("au-no-key-app", db.url(), None));
        noop(&plain, "inherits", None);
        plain
            .launch()
            .await
            .expect("a launch with the flag off failed");
        plain.shutdown().await;
    }

    /// **The flag needs the enterprise crate**, named with the line that registers it.
    #[tokio::test]
    async fn the_flag_without_the_enterprise_crate_is_refused_naming_it() {
        let dbos = DBOS::new(Config {
            auto_upgrade: true,
            ..config("au-no-crate-app", NOWHERE, None)
        });
        noop(&dbos, "inherits", None);
        let err = dbos.launch().await.unwrap_err();
        assert!(matches!(err, Error::Config(_)), "{err}");
        let message = err.to_string();
        assert!(
            message.contains("Auto-upgrading workflows needs the dbos-enterprise crate"),
            "{message}"
        );
        assert!(
            message.contains("enterprise: Some(dbos_enterprise::enterprise())"),
            "{message}"
        );
    }

    /// **On DBOS Cloud the pass still needs the enterprise crate**: the entitlement check passes
    /// there without it, and building the pass does not.
    #[tokio::test]
    async fn on_dbos_cloud_the_pass_still_needs_the_enterprise_crate() {
        let config = Config {
            auto_upgrade: true,
            ..config("au-cloud-app", NOWHERE, None)
        };
        let dbos = DBOS::new(config.clone());
        noop(&dbos, "inherits", None);
        let cloud = crate::identity::Environment {
            cloud: true,
            app_name: Some("au-cloud-app".to_owned()),
            app_version: Some("1.0.0".to_owned()),
            ..crate::identity::Environment::default()
        };
        let Err(err) = Executor::start(&config, &cloud, dbos.registry().snapshot(), None).await
        else {
            panic!("an executor started on DBOS Cloud without the enterprise crate");
        };
        assert!(matches!(err, Error::Config(_)), "{err}");
        assert!(
            err.to_string()
                .contains("Auto-upgrading workflows needs the dbos-enterprise crate"),
            "{err}"
        );
    }

    /// **An enrolled workflow needs a key too**, with the flag off: no request is sent and no
    /// pass is built.
    #[tokio::test]
    async fn an_enrolled_workflow_without_a_key_is_refused_at_launch() {
        let stand_in = StandIn::default();
        let dbos = DBOS::new(Config {
            transact_enterprise_key: None,
            conductor_url: None,
            ..config("au-enrolled-no-key-app", NOWHERE, Some(&stand_in))
        });
        noop(&dbos, "wants_upgrade", Some(true));
        let err = dbos.launch().await.unwrap_err();
        assert!(
            err.to_string()
                .contains("Auto-upgrading workflows requires a DBOS key"),
            "{err}"
        );
        assert!(stand_in.bearers().is_empty());
        assert!(stand_in.passes().is_empty());
    }

    /// **An enrolled workflow needs the enterprise crate**, refused before any request.
    #[tokio::test]
    async fn an_enrolled_workflow_without_the_enterprise_crate_is_refused_naming_it() {
        let dbos = DBOS::new(config("au-enrolled-no-crate-app", NOWHERE, None));
        noop(&dbos, "wants_upgrade", Some(true));
        let err = dbos.launch().await.unwrap_err();
        assert!(matches!(err, Error::Config(_)), "{err}");
        assert!(
            err.to_string()
                .contains("Auto-upgrading workflows needs the dbos-enterprise crate"),
            "{err}"
        );
    }

    /// **An organization not entitled is refused**, whether the flag or a workflow turned the
    /// feature on: one request carrying the key, and no pass.
    #[tokio::test]
    async fn an_organization_not_entitled_is_refused_with_one_request() {
        for (app_name, flag, enrolled) in [
            ("au-flag-not-entitled-app", true, None),
            ("au-enrolled-not-entitled-app", false, Some(true)),
        ] {
            let stand_in = StandIn::default();
            stand_in.0.not_entitled.store(true, Ordering::SeqCst);
            let dbos = DBOS::new(Config {
                auto_upgrade: flag,
                ..config(app_name, NOWHERE, Some(&stand_in))
            });
            noop(&dbos, "wants_upgrade", enrolled);
            let err = dbos.launch().await.unwrap_err();
            assert!(matches!(err, Error::Entitlement(_)), "{app_name}: {err}");
            assert!(
                err.to_string().contains("not entitled to autoUpgrade"),
                "{app_name}: {err}"
            );
            assert_eq!(stand_in.bearers(), ["Bearer enterprise-key"], "{app_name}");
            assert!(stand_in.passes().is_empty(), "{app_name}");
            assert!(!dbos.is_launched(), "{app_name}");
        }
    }

    /// **The enterprise key is the one sent, once**, with both keys set; and the enterprise key
    /// alone, with no Conductor connection, is enough to run the loop.
    #[tokio::test]
    async fn the_enterprise_key_is_checked_once_and_is_enough() {
        let db = dbos_test_support::test_database().await;
        let stand_in = StandIn::default();
        let dbos = DBOS::new(Config {
            auto_upgrade: true,
            conductor_key: Some("conductor-key".to_owned()),
            ..config("au-both-keys-app", db.url(), Some(&stand_in))
        });
        noop(&dbos, "inherits", None);
        dbos.launch().await.expect("launch failed");
        assert_eq!(stand_in.bearers(), ["Bearer enterprise-key"]);
        assert_eq!(stand_in.0.conductors.load(Ordering::SeqCst), 1);
        assert!(loop_running(&dbos));
        dbos.shutdown().await;

        let stand_in = StandIn::default();
        let dbos = DBOS::new(Config {
            auto_upgrade: true,
            ..config("au-enterprise-key-app", db.url(), Some(&stand_in))
        });
        noop(&dbos, "inherits", None);
        dbos.launch().await.expect("launch failed");
        assert_eq!(stand_in.bearers(), ["Bearer enterprise-key"]);
        assert_eq!(stand_in.0.conductors.load(Ordering::SeqCst), 0);
        assert!(loop_running(&dbos));
        let pass = stand_in.pass();
        eventually("a pass", || pass.runs() > 0).await;
        dbos.shutdown().await;
    }

    /// **Enrollment is per registration, on the full identity**: with the flag off only the
    /// registrations that enrolled, with it on every one that did not opt out. A free function,
    /// a method and a configured instance sharing a name are enrolled apart, as are two
    /// configured instances of one method.
    #[test]
    fn workflows_enroll_by_their_own_flag_then_by_the_config() {
        let dbos = DBOS::new(Config::new("au-enrollment-app", NOWHERE));
        noop(&dbos, "opted_in", Some(true));
        noop(&dbos, "opted_out", Some(false));
        noop(&dbos, "inherits", None);
        noop(&dbos, "bump", Some(true));
        let method = QualifiedWorkflowName::method("bump", "Jobs");
        let opted_out = QualifiedWorkflowName::instance("bump", "Worker", "w1");
        let (a, b) = (
            QualifiedWorkflowName::instance("run", "Worker", "a"),
            QualifiedWorkflowName::instance("run", "Worker", "b"),
        );
        for (name, flag) in [
            (&method, None),
            (&opted_out, Some(false)),
            (&a, None),
            (&b, None),
        ] {
            dbos.register_workflow_with(
                name,
                WorkflowOptions {
                    auto_upgrade: flag,
                    ..WorkflowOptions::default()
                },
                |()| async { Ok::<_, Error>(()) },
            )
            .unwrap();
        }
        let snapshot = dbos.registry().snapshot();

        assert_eq!(
            enrolled(&snapshot, false),
            [
                QualifiedWorkflowName::new("bump"),
                QualifiedWorkflowName::new("opted_in"),
            ]
        );
        assert_eq!(
            enrolled(&snapshot, true),
            [
                QualifiedWorkflowName::new("bump"),
                method,
                QualifiedWorkflowName::new("inherits"),
                QualifiedWorkflowName::new("opted_in"),
                a,
                b,
            ]
        );
    }

    /// **Nothing enrolled, nothing done**: no entitlement check, no pass, no loop.
    #[tokio::test]
    async fn with_nothing_enrolled_no_loop_starts_and_nothing_is_checked() {
        let db = dbos_test_support::test_database().await;
        let stand_in = StandIn::default();
        let dbos = DBOS::new(config("au-nothing-enrolled-app", db.url(), Some(&stand_in)));
        noop(&dbos, "opted_out", Some(false));
        noop(&dbos, "inherits", None);
        dbos.launch().await.expect("launch failed");
        assert!(stand_in.bearers().is_empty());
        assert!(stand_in.passes().is_empty());
        assert!(!loop_running(&dbos));
        dbos.shutdown().await;
    }

    /// **The flag with every workflow opted out** is still checked, and starts no loop.
    #[tokio::test]
    async fn the_flag_with_every_workflow_opted_out_is_checked_and_starts_no_loop() {
        let db = dbos_test_support::test_database().await;
        let stand_in = StandIn::default();
        let dbos = DBOS::new(Config {
            auto_upgrade: true,
            ..config("au-all-opted-out-app", db.url(), Some(&stand_in))
        });
        noop(&dbos, "opted_out", Some(false));
        dbos.launch().await.expect("launch failed");
        assert_eq!(stand_in.bearers(), ["Bearer enterprise-key"]);
        assert!(stand_in.passes().is_empty());
        assert!(!loop_running(&dbos));
        dbos.shutdown().await;
    }

    /// **The loop runs the pass until shutdown**: one pass, built with the configured grace
    /// period and an engine listing the enrolled registrations, run on the configured interval,
    /// seeing the background-jobs lease, and never run again after shutdown.
    #[tokio::test]
    async fn the_loop_runs_the_pass_until_shutdown() {
        let db = dbos_test_support::test_database().await;
        let stand_in = StandIn::default();
        let dbos = DBOS::new(Config {
            auto_upgrade: true,
            auto_upgrade_grace_period: Duration::from_millis(7500),
            ..config("au-loop-app", db.url(), Some(&stand_in))
        });
        noop(&dbos, "inherits", None);
        noop(&dbos, "opted_out", Some(false));
        dbos.launch().await.expect("launch failed");
        let pass = stand_in.pass();
        assert_eq!(
            pass.options,
            AutoUpgradeOptions {
                grace_period: Duration::from_millis(7500)
            }
        );
        assert_eq!(
            pass.engine.auto_upgrade_workflows(),
            [QualifiedWorkflowName::new("inherits")]
        );
        assert!(loop_running(&dbos));
        let started = crate::rt::now();
        eventually("three passes", || pass.runs() >= 3).await;
        assert!(
            crate::rt::now() - started >= INTERVAL * 3 / 2,
            "the passes did not wait out the interval"
        );
        eventually("a pass under the lease", || {
            pass.saw_the_lease.load(Ordering::SeqCst)
        })
        .await;

        let executor = dbos.executor("test").unwrap();
        dbos.shutdown().await;
        assert!(
            !executor
                .tasks(Role::Monitor)
                .running()
                .contains(&"auto upgrade".to_owned())
        );
        let runs = pass.runs();
        crate::rt::sleep(INTERVAL * 4).await;
        assert_eq!(pass.runs(), runs, "a pass ran after shutdown");
        assert_eq!(stand_in.passes().len(), 1);
    }

    /// **No grace period by default.**
    #[tokio::test]
    async fn the_pass_is_built_with_no_grace_period_by_default() {
        let db = dbos_test_support::test_database().await;
        let stand_in = StandIn::default();
        let dbos = DBOS::new(Config {
            auto_upgrade: true,
            auto_upgrade_interval: None,
            ..config("au-defaults-app", db.url(), Some(&stand_in))
        });
        noop(&dbos, "inherits", None);
        dbos.launch().await.expect("launch failed");
        assert_eq!(stand_in.pass().options.grace_period, Duration::ZERO);
        dbos.shutdown().await;
    }

    /// **Passes go on through the drain**: a workflow still running when shutdown starts sees more
    /// passes while the drain waits on it, the loop still running; once the drain is over no
    /// pass runs.
    #[tokio::test]
    async fn passes_go_on_while_shutdown_drains_and_stop_after() {
        let db = dbos_test_support::test_database().await;
        let stand_in = StandIn::default();
        let dbos = DBOS::new(Config {
            auto_upgrade: true,
            ..config("au-drain-app", db.url(), Some(&stand_in))
        });
        let started = Arc::new(AtomicBool::new(false));
        // (more passes ran during the drain, the loop was still running)
        let seen: Arc<Mutex<Vec<(bool, bool)>>> = Arc::default();
        let launched: Arc<Mutex<Option<Arc<Executor>>>> = Arc::default();
        let still_running = dbos
            .register_workflow("still_running", {
                let (stand_in, started, seen, launched) = (
                    stand_in.clone(),
                    Arc::clone(&started),
                    Arc::clone(&seen),
                    Arc::clone(&launched),
                );
                move |()| {
                    let (stand_in, started, seen, launched) = (
                        stand_in.clone(),
                        Arc::clone(&started),
                        Arc::clone(&seen),
                        Arc::clone(&launched),
                    );
                    async move {
                        let executor = launched.lock().unwrap().clone().expect("launched");
                        let pass = stand_in.pass();
                        started.store(true, Ordering::SeqCst);
                        while !executor.is_stopping() {
                            crate::rt::sleep(Duration::from_millis(10)).await;
                        }
                        let runs = pass.runs();
                        // Gives up well before the drain does, so a loop stopped before it is caught.
                        for _ in 0..500 {
                            if pass.runs() >= runs + 3 {
                                break;
                            }
                            crate::rt::sleep(Duration::from_millis(10)).await;
                        }
                        let running = executor
                            .tasks(Role::Monitor)
                            .running()
                            .contains(&"auto upgrade".to_owned());
                        seen.lock()
                            .unwrap()
                            .push((pass.runs() >= runs + 3, running));
                        Ok::<_, Error>(())
                    }
                }
            })
            .unwrap();
        dbos.launch().await.expect("launch failed");
        let executor = dbos.executor("test").unwrap();
        *launched.lock().unwrap() = Some(Arc::clone(&executor));
        let pass = stand_in.pass();
        eventually("a pass", || pass.runs() > 0).await;
        still_running.start(()).await.expect("start failed");
        eventually("the workflow to start", || started.load(Ordering::SeqCst)).await;

        dbos.shutdown_with(crate::ShutdownOptions {
            workflow_completion_timeout: Duration::from_secs(30),
        })
        .await;
        assert_eq!(*seen.lock().unwrap(), [(true, true)]);
        let runs = pass.runs();
        crate::rt::sleep(INTERVAL * 4).await;
        assert_eq!(pass.runs(), runs, "a pass ran after the drain");
    }

    /// **Shutdown ends a pass in flight**, by dropping it, and no pass runs after.
    #[tokio::test]
    async fn shutdown_ends_a_pass_in_flight() {
        let db = dbos_test_support::test_database().await;
        let stand_in = StandIn::default();
        stand_in.0.blocks_from.store(2, Ordering::SeqCst);
        let dbos = DBOS::new(Config {
            auto_upgrade: true,
            ..config("au-in-flight-app", db.url(), Some(&stand_in))
        });
        noop(&dbos, "inherits", None);
        dbos.launch().await.expect("launch failed");
        let pass = stand_in.pass();
        eventually("a pass in flight", || pass.runs() >= 2).await;
        assert!(!pass.dropped_in_flight.load(Ordering::SeqCst));

        crate::rt::timeout(Duration::from_secs(10), dbos.shutdown())
            .await
            .expect("shutdown waited on the pass in flight");
        assert!(pass.dropped_in_flight.load(Ordering::SeqCst));
        crate::rt::sleep(INTERVAL * 4).await;
        assert_eq!(pass.runs(), 2, "a pass ran after shutdown");
    }

    /// **A factory that fails fails launch**, with its error, and leaves nothing behind: the
    /// same instance then launches.
    #[tokio::test]
    async fn a_failed_factory_fails_launch() {
        let db = dbos_test_support::test_database().await;
        let stand_in = StandIn::default();
        *stand_in.0.refusal.lock().unwrap() = Some("no lease".to_owned());
        let dbos = DBOS::new(Config {
            auto_upgrade: true,
            ..config("au-factory-app", db.url(), Some(&stand_in))
        });
        noop(&dbos, "inherits", None);
        let err = dbos.launch().await.unwrap_err();
        assert!(
            matches!(&err, Error::Config(message) if message == "no lease"),
            "{err}"
        );
        assert!(!dbos.is_launched());

        *stand_in.0.refusal.lock().unwrap() = None;
        dbos.launch().await.expect("the relaunch failed");
        assert!(loop_running(&dbos));
        dbos.shutdown().await;
    }

    /// **A pass that fails or panics does not stop the loop**, and is logged as a warning in the
    /// references' words. The loop's start is logged at debug.
    #[tokio::test]
    async fn a_pass_that_fails_does_not_stop_the_loop() {
        let log = crate::log_capture::capture();
        let runs = Arc::new(AtomicU64::new(0));
        struct Failing(Arc<AtomicU64>);
        #[async_trait::async_trait]
        impl AutoUpgradePass for Failing {
            async fn run(&self) -> std::result::Result<u64, crate::sysdb::Error> {
                if self.0.fetch_add(1, Ordering::SeqCst).is_multiple_of(2) {
                    Err(crate::sysdb::Error::Malformed(
                        "injected pass failure".to_owned(),
                    ))
                } else {
                    panic!("injected pass panic")
                }
            }
        }
        let task = crate::rt::spawn(run(
            pass_job(Arc::new(Failing(Arc::clone(&runs)))),
            Duration::from_millis(10),
        ));
        eventually("four passes", || runs.load(Ordering::SeqCst) >= 4).await;
        assert!(!task.is_finished(), "the loop ended");
        task.abort();
        let _ = task.await;
        let started = log.matching(tracing::Level::DEBUG, "Starting auto-upgrade");
        assert_eq!(started.len(), 1, "{:?}", log.events());
        assert_eq!(started[0].field("interval"), Some("10ms"), "{started:?}");
        let failed = log.matching(tracing::Level::WARN, "Auto-upgrade pass failed");
        assert!(
            failed.iter().any(|event| event.message
                == "Auto-upgrade pass failed: it panicked: injected pass panic"),
            "{failed:?}"
        );
        assert!(
            failed.iter().any(|event| event
                .field("error")
                .is_some_and(|e| e.contains("injected pass failure"))),
            "{failed:?}"
        );
        assert!(
            failed
                .iter()
                .all(|event| event.field("job") == Some("auto_upgrade")),
            "{failed:?}"
        );
        assert!(
            log.matching(tracing::Level::WARN, "a background job failed")
                .is_empty(),
            "{:?}",
            log.events()
        );
    }
}
