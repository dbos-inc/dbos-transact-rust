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

/// The entitlement route, beside the Conductor's websocket route.
const ENTITLEMENTS_PATH: &str = "/v2/entitlements";
/// How long the whole exchange may take, body included.
const TIMEOUT: Duration = Duration::from_secs(10);
/// The hosted Conductor's entitlement route, which identifies it however its URL is written.
const HOSTED_ROUTE: &str = "https://cloud.dbos.dev/conductor/v2/entitlements";
const KEY_HINT: &str = "Set `transact_enterprise_key` or `conductor_key` in the Config.";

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

async fn check(
    features: &[Feature],
    config: &Config,
    env: &Environment,
    http: &dyn EnterpriseProvider,
) -> Result<()> {
    if features.is_empty() {
        return Ok(());
    }
    let names = join(features, |f| f.description);
    let entitlements = join(features, |f| f.entitlement);
    // Blank is unset, and surrounding whitespace (a trailing newline from a secret file) is not
    // part of the value, as for the Conductor client.
    let key = non_blank(config.transact_enterprise_key.as_deref())
        .or_else(|| non_blank(config.conductor_key.as_deref()));
    let conductor_url = non_blank(config.conductor_url.as_deref());
    let target = conductor_url.map_or_else(|| default_conductor_url(env), str::to_owned);
    // The URL is not quoted: it may carry credentials.
    let url = entitlement_url(&target).map_err(|reason| {
        Error::Config(format!(
            "{names} requires an entitled DBOS key, but the Conductor URL is invalid: {reason}"
        ))
    })?;
    // DBOS's hosted Conductor however its URL is written (a trailing slash, upper case), by the
    // route the check asks.
    let hosted = url.eq_ignore_ascii_case(HOSTED_ROUTE);
    // Only a Conductor named explicitly is asked without a key, and never DBOS's hosted one.
    if key.is_none() && (conductor_url.is_none() || hosted) {
        return Err(Error::Config(format!(
            "{names} requires a DBOS key. {KEY_HINT}"
        )));
    }
    // A DBOS key is printable ASCII. Anything else is refused here, unquoted, rather than by the
    // transport, whose message could quote the key.
    if key.is_some_and(|key| !key.bytes().all(|b| b > 0x20 && b < 0x7f)) {
        return Err(Error::Config(format!(
            "{names} requires a DBOS key, but the configured key is not one: it contains a \
             character other than printable ASCII."
        )));
    }
    let mut headers = vec![
        RequestHeader {
            name: "User-Agent",
            value: format!("dbos-transact-rust/{}", env!("CARGO_PKG_VERSION")),
        },
        RequestHeader {
            name: "Accept",
            value: "application/json".to_owned(),
        },
    ];
    if let Some(key) = key {
        headers.push(RequestHeader {
            name: "Authorization",
            value: format!("Bearer {key}"),
        });
    }
    let request = EntitlementRequest {
        url: url.clone(),
        headers,
        timeout: TIMEOUT,
    };

/// The entitlement route of the Conductor at `conductor_url`, over HTTP(S), or why the URL cannot
/// be used, in words that never quote it.
fn entitlement_url(conductor_url: &str) -> std::result::Result<String, String> {
    // The parser's own reasons are fixed texts that never quote the URL.
    let url = url::Url::parse(conductor_url).map_err(|error| match error {
        // No scheme at all, as in "cloud.dbos.dev/conductor".
        url::ParseError::RelativeUrlWithoutBase => "it is not an absolute URL".to_owned(),
        other => other.to_string(),
    })?;
    if !url.has_authority() {
        return Err("it is not an absolute URL".to_owned());
    }
    let scheme = match url.scheme() {
        // The Conductor client is a WebSocket client, which takes only these.
        "wss" => "https",
        "ws" => "http",
        _ => return Err("its scheme is not ws or wss".to_owned()),
    };
    // Any host the parser takes is used, an underscore in it included, as in a container's
    // service name.
    let Some(host) = url.host_str().filter(|host| !host.is_empty()) else {
        return Err("its host is not valid".to_owned());
    };
    // A raw '/' in a password can parse as a port and a path ("user:2024/pass@host"), so the host
    // is wrong and the rest of the password sits in the path. A Conductor URL never has '@' after
    // its authority.
    if [Some(url.path()), url.query(), url.fragment()]
        .into_iter()
        .flatten()
        .any(|part| part.contains('@'))
    {
        return Err("it has an '@' after its host".to_owned());
    }
    // Without any user:password@, which would otherwise be sent and quoted in errors.
    let authority = match url.port() {
        Some(port) => format!("{host}:{port}"),
        None => host.to_owned(),
    };
    // The hosted websocket URL carries an API version; routes sit beside it.
    let path = url.path().trim_end_matches('/');
    let path = path.strip_suffix("/v1alpha1").unwrap_or(path);
    Ok(format!("{scheme}://{authority}{path}{ENTITLEMENTS_PATH}"))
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

    #[test]
    fn the_entitlement_route_sits_beside_the_conductor_url() {
        assert_eq!(entitlement_url(HOSTED_CONDUCTOR_URL).unwrap(), HOSTED_ROUTE);
        assert_eq!(
            entitlement_url("wss://cloud.dbos.dev/conductor/v1alpha1/").unwrap(),
            HOSTED_ROUTE
        );
        // Credentials in the URL are dropped, so they are never sent or quoted in errors.
        assert_eq!(
            entitlement_url("wss://user:secret@conductor.example.com:8443/conductor/v1alpha1")
                .unwrap(),
            "https://conductor.example.com:8443/conductor/v2/entitlements"
        );
        assert_eq!(
            entitlement_url("ws://user:secret@[::1]:8090").unwrap(),
            "http://[::1]:8090/v2/entitlements"
        );
        // A self-hosted Conductor serves its routes from the root.
        assert_eq!(
            entitlement_url("ws://localhost:8090").unwrap(),
            "http://localhost:8090/v2/entitlements"
        );
        assert_eq!(
            entitlement_url("wss://conductor.example.com/").unwrap(),
            "https://conductor.example.com/v2/entitlements"
        );
        // A query and a fragment are dropped too.
        assert_eq!(
            entitlement_url("ws://localhost:8090/v1alpha1?token=secret#part").unwrap(),
            "http://localhost:8090/v2/entitlements"
        );
    }

    #[tokio::test]
    async fn an_invalid_conductor_url_is_refused() {
        // A host and port with no scheme, and a host and path with none.
        for url in ["localhost:8090", "cloud.dbos.dev/conductor"] {
            let http = Fake::entitled();
            let config = config(Some("enterprise-key"), None, Some(url));
            refused(check(&[SOME_FEATURE], &config, &Environment::default(), &http).await)
                .has("the Conductor URL is invalid: it is not an absolute URL")
                .lacks(url)
                .is_config();
            assert_eq!(http.urls(), Vec::<String>::new());
        }
    }

    #[tokio::test]
    async fn an_invalid_conductor_url_is_never_quoted() {
        let refused_as_invalid = [
            // No scheme, so the user name reads as one.
            "user:secret@host",
            "htp://user:secret@host",
            // A raw '/' in the password: the parser reads "user:pa" as the whole authority.
            "ws://user:pa/secret@127.0.0.1:1/x",
            // A raw '/' after digits: "user:2024" parses as a host and port, and the rest as a
            // path.
            "wss://user:2024/secret@conductor.example.com/conductor/v1alpha1",
            "ws://user:/secret@127.0.0.1:1",
            // Not a WebSocket URL, which the Conductor client cannot use.
            "https://user:secret@conductor.example.com",
        ];
        // The parser takes these, with everything before the host's last '@' as credentials,
        // which the route drops.
        let parsed = [
            // An unencoded % in the password.
            "wss://user:p%zzsecret@host/conductor/v1alpha1",
            // A space in the password.
            "wss://user:pa secret@host/conductor/v1alpha1",
            // A raw '@' in the password.
            "wss://user:p@secret@host/conductor/v1alpha1",
        ];
        for url in refused_as_invalid.into_iter().chain(parsed) {
            let http = Fake::rejecting(401, "invalid API key");
            let config = config(Some("enterprise-key"), None, Some(url));
            let refusal =
                refused(check(&[SOME_FEATURE], &config, &Environment::default(), &http).await);
            refusal.lacks("secret").lacks("user");
            for asked in http.urls() {
                assert!(
                    !asked.contains("secret") && !asked.contains("user"),
                    "{asked}"
                );
            }
            if refused_as_invalid.contains(&url) {
                refusal.has("the Conductor URL is invalid").is_config();
                assert_eq!(http.urls(), Vec::<String>::new(), "{url}");
            } else {
                assert_eq!(
                    http.urls(),
                    ["https://host/conductor/v2/entitlements"],
                    "{url}"
                );
            }
        }
    }

    #[tokio::test]
    async fn the_default_conductor_follows_the_dbos_domain() {
        for (dbos_domain, route) in [
            (None, HOSTED_ROUTE),
            (Some(" "), HOSTED_ROUTE),
            (
                Some("staging.dbos.dev"),
                "https://staging.dbos.dev/conductor/v2/entitlements",
            ),
            (
                Some(" staging.dbos.dev\n"),
                "https://staging.dbos.dev/conductor/v2/entitlements",
            ),
        ] {
            let http = Fake::entitled();
            hosted(dbos_domain, &http).await.unwrap();
            assert_eq!(http.urls(), [route], "{dbos_domain:?}");
        }
    }

    #[tokio::test]
    async fn an_entitled_key_unlocks_enterprise_features() {
        let http = Fake::entitled();
        check_with(&[SOME_FEATURE], Some("enterprise-key"), None, &http)
            .await
            .unwrap();
        check_with(&[SOME_FEATURE], None, Some("conductor-key"), &http)
            .await
            .unwrap();
        // The enterprise key is checked when both are set.
        check_with(
            &[SOME_FEATURE],
            Some("enterprise-key"),
            Some("conductor-key"),
            &http,
        )
        .await
        .unwrap();
        assert_eq!(http.urls(), [SELF_HOSTED_ROUTE; 3]);
        assert_eq!(
            http.authorizations(),
            [
                Some("Bearer enterprise-key".to_owned()),
                Some("Bearer conductor-key".to_owned()),
                Some("Bearer enterprise-key".to_owned()),
            ]
        );
    }

    #[tokio::test]
    async fn a_blank_enterprise_key_falls_back_to_the_conductor_key() {
        let http = Fake::entitled();
        for blank in [" ", ""] {
            check_with(&[SOME_FEATURE], Some(blank), Some("conductor-key"), &http)
                .await
                .unwrap();
        }
        assert_eq!(
            http.authorizations(),
            vec![Some("Bearer conductor-key".to_owned()); 2]
        );
    }

    #[tokio::test]
    async fn surrounding_whitespace_is_not_part_of_the_key() {
        // As read from a secret file that ends in a newline.
        let http = Fake::entitled();
        check_with(&[SOME_FEATURE], Some("enterprise-key\n"), None, &http)
            .await
            .unwrap();
        check_with(&[SOME_FEATURE], None, Some(" conductor-key\r\n"), &http)
            .await
            .unwrap();
        assert_eq!(
            http.authorizations(),
            [
                Some("Bearer enterprise-key".to_owned()),
                Some("Bearer conductor-key".to_owned()),
            ]
        );
    }

    #[tokio::test]
    async fn a_key_that_is_not_printable_ascii_is_refused_without_quoting_it() {
        for key in [
            "enterprise\nkey",
            "enterprise\tkey",
            "enterprise\u{7f}key",
            "enterprise\u{80}key",
            "enterprise\u{ff}key",
            "enterprise\u{20ac}key",
            "enterprise\u{100}key",
            "enterprise key",
        ] {
            let http = Fake::entitled();
            refused(self_hosted(Some(key), &http).await)
                .has("other than printable ASCII")
                .lacks("enterprise")
                .is_config();
            // Against the hosted Conductor too, where an outage would start anyway.
            let config = config(Some(key), None, None);
            refused(check(&[SOME_FEATURE], &config, &Environment::default(), &http).await)
                .lacks("enterprise")
                .is_config();
            assert_eq!(http.urls(), Vec::<String>::new(), "{key:?}");
        }
    }

    #[tokio::test]
    async fn a_url_the_transport_would_refuse_in_flight_is_invalid() {
        // A port out of range, which the parser refuses before any request.
        let http = Fake::entitled();
        let config = config(Some("enterprise-key"), None, Some("ws://127.0.0.1:70000"));
        refused(check(&[SOME_FEATURE], &config, &Environment::default(), &http).await)
            .has("the Conductor URL is invalid: invalid port number")
            .is_config();
        assert_eq!(http.urls(), Vec::<String>::new());
    }

    #[tokio::test]
    async fn a_host_with_an_underscore_is_asked() {
        // Such as a container's service name.
        let http = Fake::entitled();
        let config = config(Some("enterprise-key"), None, Some("ws://conductor_1:8090"));
        check(&[SOME_FEATURE], &config, &Environment::default(), &http)
            .await
            .unwrap();
        assert_eq!(http.urls(), ["http://conductor_1:8090/v2/entitlements"]);
    }

    #[tokio::test]
    async fn the_hosted_conductor_is_recognized_however_its_url_is_written() {
        for url in [
            "wss://cloud.dbos.dev/conductor/v1alpha1/",
            "WSS://Cloud.DBOS.dev/conductor/v1alpha1",
            "wss://cloud.dbos.dev/conductor",
            // The parser lowers the scheme and the host, but not the path.
            "wss://cloud.dbos.dev/CONDUCTOR/v1alpha1",
        ] {
            // Never asked without a key.
            let http = Fake::entitled();
            let keyless = config(None, None, Some(url));
            let refusal =
                refused(check(&[SOME_FEATURE], &keyless, &Environment::default(), &http).await);
            assert!(
                refusal
                    .message
                    .starts_with("Some feature requires a DBOS key."),
                "{refusal:?}"
            );
            refusal.is_config();
            assert_eq!(http.urls(), Vec::<String>::new(), "{url}");
            // And its outage starts anyway, as for the default URL.
            let http = Fake::failing("connection refused");
            let keyed = config(Some("enterprise-key"), None, Some(url));
            let Logged { result, warnings } = logged(check(
                &[SOME_FEATURE],
                &keyed,
                &Environment::default(),
                &http,
            ))
            .await;
            result.unwrap();
            assert_eq!(warnings.len(), 1, "{url}: {warnings:?}");
            assert!(warnings[0].contains("starting anyway"), "{warnings:?}");
        }
    }

    #[tokio::test]
    async fn a_blank_conductor_url_means_the_hosted_one() {
        for url in ["", " ", "\n"] {
            let http = Fake::entitled();
            let config = config(Some("enterprise-key"), None, Some(url));
            check(&[SOME_FEATURE], &config, &Environment::default(), &http)
                .await
                .unwrap();
            assert_eq!(http.urls(), [HOSTED_ROUTE], "{url:?}");
        }
    }

    #[tokio::test]
    async fn enterprise_features_require_a_key() {
        // DBOS's hosted Conductor, implicit or named, is never asked without a key.
        let http = Fake::entitled();
        for url in [None, Some(HOSTED_CONDUCTOR_URL)] {
            let config = config(None, None, url);
            let refusal =
                refused(check(&[SOME_FEATURE], &config, &Environment::default(), &http).await);
            assert_eq!(
                refusal.message,
                "Some feature requires a DBOS key. Set `transact_enterprise_key` or \
                 `conductor_key` in the Config."
            );
            refusal.is_config();
        }
        assert_eq!(http.urls(), Vec::<String>::new());
    }

    #[tokio::test]
    async fn a_self_hosted_conductor_is_asked_without_a_key() {
        // Without OAuth, a self-hosted Conductor grants every feature to any caller.
        let http = Fake::entitled();
        self_hosted(None, &http).await.unwrap();
        assert_eq!(http.urls(), [SELF_HOSTED_ROUTE]);
        assert_eq!(http.authorizations(), [None::<String>]);
        // With OAuth, it wants a key.
        let http = Fake::rejecting(401, "this endpoint requires a DBOS API key");
        refused(self_hosted(None, &http).await)
            .has("requires a DBOS key: Conductor at")
            .has("(HTTP 401): this endpoint requires a DBOS API key")
            .has("Set `transact_enterprise_key`")
            .is_config();
    }

    #[tokio::test]
    async fn conductor_credentials_never_reach_errors() {
        let http = Fake::rejecting(401, "invalid API key");
        let config = config(
            Some("enterprise-key"),
            None,
            Some("ws://user:secret@127.0.0.1:8090"),
        );
        refused(check(&[SOME_FEATURE], &config, &Environment::default(), &http).await)
            .has("rejected the key (HTTP 401)")
            .lacks("secret")
            .lacks("user")
            .is_entitlement();
        assert_eq!(http.urls(), [SELF_HOSTED_ROUTE]);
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

    #[tokio::test]
    async fn the_request_names_the_sdk() {
        let http = Fake::entitled();
        self_hosted(Some("enterprise-key"), &http).await.unwrap();
        let [request] = http.asked().try_into().expect("one request");
        assert_eq!(
            header(&request, "User-Agent"),
            Some(format!("dbos-transact-rust/{}", env!("CARGO_PKG_VERSION")))
        );
        assert_eq!(
            header(&request, "Accept").as_deref(),
            Some("application/json")
        );
        assert_eq!(
            header(&request, "Authorization").as_deref(),
            Some("Bearer enterprise-key")
        );
        assert_eq!(request.headers.len(), 3, "{request:?}");
        // One deadline over the whole exchange.
        assert_eq!(request.timeout, Duration::from_secs(10));
    }
}
