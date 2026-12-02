//! Alerts from DBOS Conductor, and the handler an application receives them with.

use std::collections::HashMap;
use std::future::Future;
use std::sync::Arc;

use crate::Result;
use crate::instance::DBOS;
use crate::registry::BoxFuture;

/// What an alert handler fails with: any error, reported to Conductor as its text.
type HandlerError = Box<dyn std::error::Error + Send + Sync>;

/// An alert DBOS Conductor sent this executor, as an [alert handler](DBOS::set_alert_handler)
/// receives it.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct Alert {
    /// The alert's name.
    pub name: String,
    /// The alert's message.
    pub message: String,
    /// More about the alert, as string pairs.
    pub metadata: HashMap<String, String>,
}

impl Alert {
    /// Builds an alert. `Alert` is `#[non_exhaustive]`, so code outside this crate, such as a
    /// test of an alert handler, builds one with this rather than a struct literal.
    pub fn new(name: String, message: String, metadata: HashMap<String, String>) -> Self {
        Self {
            name,
            message,
            metadata,
        }
    }
}

/// The application's alert handler, as [`set_alert_handler`](DBOS::set_alert_handler) stored it.
#[derive(Clone)]
pub struct AlertHandler(
    Arc<dyn Fn(Alert) -> BoxFuture<'static, std::result::Result<(), HandlerError>> + Send + Sync>,
);

impl AlertHandler {
    fn new<F, Fut>(handler: F) -> Self
    where
        F: Fn(Alert) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = std::result::Result<(), HandlerError>> + Send + 'static,
    {
        Self(Arc::new(move |alert| Box::pin(handler(alert))))
    }

    /// Runs the handler on `alert`. A panic in the handler propagates to the caller.
    pub async fn call(&self, alert: Alert) -> std::result::Result<(), HandlerError> {
        (self.0)(alert).await
    }
}

impl std::fmt::Debug for AlertHandler {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AlertHandler").finish_non_exhaustive()
    }
}

impl DBOS {
    /// Sets the handler for alerts DBOS Conductor sends this executor.
    ///
    /// The Conductor client calls it once for each alert, one alert at a time. An error the
    /// handler returns, or a panic, is reported back to Conductor as the alert's failure. With no
    /// handler set, the client logs each alert instead. Alerts arrive only while this executor is
    /// connected to Conductor, through the `dbos-enterprise` crate on
    /// [`Config::enterprise`](crate::Config::enterprise).
    ///
    /// ```no_run
    /// # fn example(dbos: &dbos::DBOS) -> dbos::Result<()> {
    /// dbos.set_alert_handler(|alert: dbos::Alert| async move {
    ///     tracing::warn!(name = alert.name, metadata = ?alert.metadata, "{}", alert.message);
    ///     Ok(())
    /// })?;
    /// # Ok(()) }
    /// ```
    ///
    /// **Keep it short.** A handler that doesn't return holds every later alert, and each alert
    /// waiting behind it takes one of the slots the client serves Conductor's requests with, so
    /// enough of them leave the executor answering every request as busy. A handler still running
    /// at shutdown is cancelled. Work that takes time belongs in a workflow the handler starts.
    ///
    /// **Do not capture the [`DBOS`] instance in `handler`.** The instance stores the handler, so
    /// a captured handle is a cycle, and the instance, its executor and its connection pool are
    /// then never freed. Capture a [`WorkflowRef`](crate::WorkflowRef) to start a workflow
    /// instead:
    ///
    /// ```no_run
    /// # fn example(dbos: &dbos::DBOS) -> dbos::Result<()> {
    /// let page = dbos.register_workflow("page", |name: String| async move {
    ///     tracing::warn!("paging the on-call engineer about {name}");
    ///     Ok::<_, dbos::Error>(())
    /// })?;
    /// dbos.set_alert_handler(move |alert: dbos::Alert| {
    ///     let page = page.clone();
    ///     async move {
    ///         page.start(alert.name).await?;
    ///         Ok(())
    ///     }
    /// })?;
    /// # Ok(()) }
    /// ```
    ///
    /// Fails with [`Error::AlreadyLaunched`](crate::Error::AlreadyLaunched) after
    /// [`launch`](DBOS::launch), and with [`Error::Config`](crate::Error::Config) when a handler is
    /// already set: an instance has one.
    pub fn set_alert_handler<F, Fut>(&self, handler: F) -> Result<()>
    where
        F: Fn(Alert) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = std::result::Result<(), Box<dyn std::error::Error + Send + Sync>>>
            + Send
            + 'static,
    {
        self.registry()
            .set_alert_handler(AlertHandler::new(handler))
    }
}

#[cfg(test)]
mod tests {
    use std::borrow::Cow;
    use std::sync::Mutex;

    use super::*;
    use crate::{Config, Error};

    fn dbos() -> DBOS {
        DBOS::new(Config::new("alert-test", "postgres://unused"))
    }

    fn alert(name: &str) -> Alert {
        Alert::new(
            name.to_owned(),
            "the queue is backed up".to_owned(),
            HashMap::from([("queue".to_owned(), "orders".to_owned())]),
        )
    }

    #[tokio::test]
    async fn the_handler_set_receives_each_alert_and_reports_its_error() {
        let dbos = dbos();
        let seen = Arc::new(Mutex::new(Vec::new()));
        let recorded = Arc::clone(&seen);
        dbos.set_alert_handler(move |alert: Alert| {
            let recorded = Arc::clone(&recorded);
            async move {
                let fails = alert.name == "fails";
                recorded.lock().unwrap().push(alert);
                if fails {
                    return Err("the pager is down".into());
                }
                Ok(())
            }
        })
        .unwrap();

        let handler = dbos.registry().alert_handler().expect("a handler is set");
        handler.call(alert("backlog")).await.unwrap();
        let err = handler.call(alert("fails")).await.unwrap_err();
        assert_eq!(err.to_string(), "the pager is down");
        assert_eq!(*seen.lock().unwrap(), [alert("backlog"), alert("fails")]);
    }

    #[test]
    fn an_instance_has_one_handler() {
        let dbos = dbos();
        dbos.set_alert_handler(|_| async { Ok(()) }).unwrap();
        match dbos.set_alert_handler(|_| async { Ok(()) }) {
            Err(Error::Config(message)) => {
                assert!(message.contains("already set"), "{message}");
            }
            other => panic!("expected Config, got {other:?}"),
        }
    }

    #[test]
    fn without_a_handler_there_is_none_to_call() {
        assert!(dbos().registry().alert_handler().is_none());
    }

    /// Launch freezes the handler with the workflows, and a failed launch or a shutdown keeps it,
    /// shown with the registry's own freeze (`snapshot`) and release (`thaw`), which launch and
    /// shutdown call.
    #[test]
    fn a_launched_instance_refuses_a_handler_and_a_relaunch_keeps_the_one_set() {
        let dbos = dbos();
        dbos.registry().snapshot();
        let err = dbos.set_alert_handler(|_| async { Ok(()) }).unwrap_err();
        assert!(
            matches!(
                err,
                Error::AlreadyLaunched {
                    operation: Cow::Borrowed("set_alert_handler")
                }
            ),
            "{err}"
        );
        assert!(dbos.registry().alert_handler().is_none());

        dbos.registry().thaw();
        dbos.set_alert_handler(|_| async { Ok(()) }).unwrap();
        dbos.registry().snapshot();
        dbos.registry().thaw();
        assert!(dbos.registry().alert_handler().is_some());
    }
}
