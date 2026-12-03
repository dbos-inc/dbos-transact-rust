//! The entitlement check every Transact Enterprise feature passes before launch starts anything:
//! DBOS Conductor must report the key's organization entitled to the feature.
//!
//! Transact Enterprise (the `dbos-enterprise` crate) is proprietary, not MIT-licensed like this
//! crate. Its licence (<https://www.dbos.dev/conductor-license>) forbids modifying it, and makes
//! disabling or circumventing the check here a material breach.
//!
//! Every rule of the check lives here. Its one HTTP request goes through
//! [`EnterpriseProvider::request_entitlements`], which the enterprise crate answers over the socket
//! its Conductor client connects with, so this crate carries no HTTP stack of its own.

use std::collections::HashMap;
use std::time::Duration;

use crate::config::Config;
use crate::enterprise::{
    EnterpriseProvider, EntitlementFailure, EntitlementRequest, RequestHeader,
};
use crate::identity::{Environment, default_conductor_url, non_blank};
use crate::{Error, Result};

/// A Transact Enterprise feature.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Feature {
    /// The name Conductor reports the entitlement under, in camelCase.
    pub entitlement: &'static str,
    /// What the feature does, as messages name it.
    pub description: &'static str,
}


/// The enterprise features `config` turns on. Each entitled feature adds its switch here when it
/// lands, so the check runs for it at launch.
pub(crate) fn enabled_features(config: &Config) -> Vec<Feature> {
    let _ = config;
    Vec::new()
}

/// Refuses to go on unless Conductor reports the organization entitled to every feature in
/// `features`. A self-hosted Conductor may answer without a key. DBOS's hosted Conductor fails
/// open, with a warning, when it cannot answer; any other fails closed. DBOS Cloud passes without
/// a check.
///
/// A licence control: the Transact Enterprise licence makes disabling or circumventing it a
/// material breach.
///
/// Fails with [`Error::Config`] for a configuration that cannot be checked (an invalid Conductor
/// URL, no key, a key that is not one), and with [`Error::Entitlement`] for every refusal or
/// outage Conductor answers with.
pub(crate) async fn require(
    features: &[Feature],
    config: &Config,
    env: &Environment,
) -> Result<()> {
    if features.is_empty() || env.cloud {
        return Ok(());
    }
    // The request goes through the enterprise crate, which every entitled feature needs anyway.
    let Some(enterprise) = &config.enterprise else {
        return Err(crate::enterprise::missing_crate(&join(features, |f| {
            f.description
        })));
    };
    check(features, config, env, enterprise.provider()).await
}


fn join(features: &[Feature], name: impl Fn(&Feature) -> &'static str) -> String {
    features.iter().map(name).collect::<Vec<_>>().join(" and ")
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};

    use super::*;
    use crate::enterprise::{
        ConductorConnection, ConductorOptions, EnterpriseEngine, EntitlementAnswer,
    };
    use crate::log_capture::Capture;

    const SOME_FEATURE: Feature = Feature {
        entitlement: "someFeature",
        description: "Some feature",
    };
    const OTHER_FEATURE: Feature = Feature {
        entitlement: "otherFeature",
        description: "Doing another thing",
    };
    const HOSTED_CONDUCTOR_URL: &str = "wss://cloud.dbos.dev/conductor/v1alpha1";
    /// A self-hosted Conductor, which the fake answers for.
    const SELF_HOSTED: &str = "ws://127.0.0.1:8090";
    const SELF_HOSTED_ROUTE: &str = "http://127.0.0.1:8090/v2/entitlements";

    type Reply = std::result::Result<EntitlementAnswer, EntitlementFailure>;

    /// A stand-in for the enterprise crate's transport: answers every request with `reply`, and
    /// records each request it was asked to send.
    #[derive(Clone)]
    struct Fake {
        reply: Reply,
        asked: Arc<Mutex<Vec<EntitlementRequest>>>,
    }

    impl Fake {
        fn replying(reply: Reply) -> Self {
            Self {
                reply,
                asked: Arc::default(),
            }
        }

        fn answering(status: u16, error_code: Option<&str>, body: &str) -> Self {
            Self::replying(Ok(EntitlementAnswer {
                status,
                error_code: error_code.map(str::to_owned),
                body: body.to_owned(),
            }))
        }

        /// Entitled to `someFeature`.
        fn entitled() -> Self {
            Self::entitling(r#"{"someFeature": true}"#)
        }

        fn entitling(json: &str) -> Self {
            Self::answering(200, None, &format!(r#"{{"entitlements": {json}}}"#))
        }

        /// A problem-detail refusal, as Conductor sends one.
        fn rejecting(status: u16, detail: &str) -> Self {
            Self::rejecting_with(status, detail, None)
        }

        fn rejecting_with(status: u16, detail: &str, error_code: Option<&str>) -> Self {
            Self::answering(
                status,
                error_code,
                &format!(r#"{{"title": "Rejected", "status": {status}, "detail": "{detail}"}}"#),
            )
        }

        fn failing(reason: &str) -> Self {
            Self::replying(Err(EntitlementFailure::InFlight {
                reason: reason.to_owned(),
            }))
        }

        fn asked(&self) -> Vec<EntitlementRequest> {
            self.asked.lock().unwrap().clone()
        }

        fn urls(&self) -> Vec<String> {
            self.asked()
                .into_iter()
                .map(|request| request.url)
                .collect()
        }

        fn authorizations(&self) -> Vec<Option<String>> {
            self.asked()
                .iter()
                .map(|request| header(request, "Authorization"))
                .collect()
        }
    }

    #[async_trait::async_trait]
    impl EnterpriseProvider for Fake {
        fn conductor(
            &self,
            _: EnterpriseEngine,
            _: ConductorOptions,
        ) -> Result<Box<dyn ConductorConnection>> {
            Err(Error::Config("no Conductor here".to_owned()))
        }

        async fn request_entitlements(&self, request: EntitlementRequest) -> Reply {
            self.asked.lock().unwrap().push(request);
            self.reply.clone()
        }
    }

    fn header(request: &EntitlementRequest, name: &str) -> Option<String> {
        request
            .headers
            .iter()
            .find(|header| header.name == name)
            .map(|header| header.value.clone())
    }

    fn config(
        enterprise_key: Option<&str>,
        conductor_key: Option<&str>,
        conductor_url: Option<&str>,
    ) -> Config {
        Config {
            transact_enterprise_key: enterprise_key.map(str::to_owned),
            conductor_key: conductor_key.map(str::to_owned),
            conductor_url: conductor_url.map(str::to_owned),
            ..Config::new("app", "postgres://localhost/app")
        }
    }

    fn domain(dbos_domain: Option<&str>) -> Environment {
        Environment {
            dbos_domain: dbos_domain.map(str::to_owned),
            ..Environment::default()
        }
    }

    /// Checks `features` against the self-hosted Conductor the fake answers for.
    async fn check_with(
        features: &[Feature],
        enterprise_key: Option<&str>,
        conductor_key: Option<&str>,
        http: &Fake,
    ) -> Result<()> {
        let config = config(enterprise_key, conductor_key, Some(SELF_HOSTED));
        check(features, &config, &Environment::default(), http).await
    }

    /// Checks the one feature with the enterprise key alone, against the self-hosted Conductor.
    async fn self_hosted(enterprise_key: Option<&str>, http: &Fake) -> Result<()> {
        check_with(&[SOME_FEATURE], enterprise_key, None, http).await
    }

    /// Checks the one feature with an enterprise key against DBOS's hosted Conductor.
    async fn hosted(dbos_domain: Option<&str>, http: &Fake) -> Result<()> {
        let config = config(Some("enterprise-key"), None, None);
        check(&[SOME_FEATURE], &config, &domain(dbos_domain), http).await
    }

    /// The message of a refusal and whether it is a configuration error, failing on success.
    fn refused(result: Result<()>) -> Refusal {
        match result {
            Err(Error::Config(message)) => Refusal {
                message,
                config: true,
            },
            Err(Error::Entitlement(message)) => Refusal {
                message,
                config: false,
            },
            other => panic!("expected a refusal, got {other:?}"),
        }
    }

    #[derive(Debug)]
    struct Refusal {
        message: String,
        /// [`Error::Config`] rather than [`Error::Entitlement`].
        config: bool,
    }

    impl Refusal {
        fn has(&self, text: &str) -> &Self {
            assert!(self.message.contains(text), "{:?} in {self:?}", text);
            self
        }

        fn lacks(&self, text: &str) -> &Self {
            assert!(!self.message.contains(text), "{:?} not in {self:?}", text);
            self
        }

        /// A configuration mistake: [`Error::Config`], without the licence notice.
        fn is_config(&self) -> &Self {
            assert!(self.config, "{self:?}");
            self.lacks("DBOS Conductor Software License")
        }

        /// Conductor's refusal: [`Error::Entitlement`], with the licence notice.
        fn is_entitlement(&self) -> &Self {
            assert!(!self.config, "{self:?}");
            self.has(LICENSE_NOTICE)
        }
    }

    /// What a check returned, and the warnings it logged.
    struct Logged {
        result: Result<()>,
        warnings: Vec<String>,
    }

    /// Runs `check` with a capturing subscriber.
    async fn logged(check: impl Future<Output = Result<()>>) -> Logged {
        let events = Arc::new(Mutex::new(Vec::new()));
        let result = {
            let _guard = tracing::subscriber::set_default(Capture(Arc::clone(&events)));
            check.await
        };
        let warnings = events
            .lock()
            .unwrap()
            .iter()
            .filter(|event| event.starts_with("WARN"))
            .cloned()
            .collect();
        Logged { result, warnings }
    }

    fn registered(http: &Fake, conductor_url: Option<&str>) -> Config {
        Config {
            enterprise: Some(crate::Enterprise::new(http.clone())),
            ..config(None, None, conductor_url)
        }
    }

    #[tokio::test]
    async fn dbos_cloud_passes_without_a_check() {
        let http = Fake::entitled();
        let cloud = Environment {
            cloud: true,
            ..Environment::default()
        };
        require(
            &[SOME_FEATURE],
            &registered(&http, Some(SELF_HOSTED)),
            &cloud,
        )
        .await
        .unwrap();
        // Without the enterprise crate too: nothing is asked of it.
        require(&[SOME_FEATURE], &config(None, None, None), &cloud)
            .await
            .unwrap();
        assert_eq!(http.urls(), Vec::<String>::new());
    }

    #[tokio::test]
    async fn no_feature_needs_no_check() {
        let http = Fake::entitled();
        for url in [Some(SELF_HOSTED), None] {
            require(&[], &registered(&http, url), &Environment::default())
                .await
                .unwrap();
        }
        require(&[], &config(None, None, None), &Environment::default())
            .await
            .unwrap();
        assert_eq!(http.urls(), Vec::<String>::new());
    }

    #[tokio::test]
    async fn an_enabled_feature_asks_the_registered_enterprise_crate() {
        let http = Fake::entitled();
        require(
            &[SOME_FEATURE],
            &registered(&http, Some(SELF_HOSTED)),
            &Environment::default(),
        )
        .await
        .unwrap();
        assert_eq!(http.urls(), [SELF_HOSTED_ROUTE]);
    }

    #[tokio::test]
    async fn an_enabled_feature_without_the_enterprise_crate_names_the_crate_and_the_line() {
        let config = config(Some("enterprise-key"), None, None);
        refused(require(&[SOME_FEATURE], &config, &Environment::default()).await)
            .has("Some feature needs the dbos-enterprise crate")
            .has("enterprise: Some(dbos_enterprise::enterprise())")
            .is_config();
    }

    #[test]
    fn a_default_config_turns_on_no_enterprise_feature() {
        assert_eq!(
            enabled_features(&Config::new("app", "postgres://localhost/app")),
            Vec::<Feature>::new()
        );
    }
}
