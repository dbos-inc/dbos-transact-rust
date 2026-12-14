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

/// Auto upgrade, turned on by [`Config::auto_upgrade`] or by a workflow that enrolls.
pub(crate) const AUTO_UPGRADE: Feature = Feature {
    entitlement: "autoUpgrade",
    description: "Auto-upgrading workflows",
};

/// Suspend mode, turned on by [`Config::suspend_mode`].
pub(crate) const SUSPEND: Feature = Feature {
    entitlement: "suspendWorkflows",
    description: "Suspending workflows",
};

/// External storage, turned on by [`Config::external_stores`].
pub(crate) const EXTERNAL_STORAGE: Feature = Feature {
    entitlement: "externalStorage",
    description: "Using external storage",
};

/// The entitlement route, beside the Conductor's websocket route.
const ENTITLEMENTS_PATH: &str = "/v2/entitlements";
/// How long the whole exchange may take, body included.
const TIMEOUT: Duration = Duration::from_secs(10);
/// The hosted Conductor's entitlement route, which identifies it however its URL is written.
const HOSTED_ROUTE: &str = "https://cloud.dbos.dev/conductor/v2/entitlements";
/// Conductor's machine-readable error code, in `X-DBOS-Error`, for an organization past its plan
/// limit.
const PAST_LIMIT: &str = "past_limit";
/// From the hosted Conductor, these mean it could not answer, not that it refused the key.
const HOSTED_UNAVAILABLE: [u16; 5] = [403, 407, 408, 425, 429];
const LICENSE_NOTICE: &str = "Transact Enterprise is licensed under the DBOS Conductor Software \
                              License (https://www.dbos.dev/conductor-license), which makes \
                              disabling or circumventing this check a material breach.";
const KEY_HINT: &str = "Set `transact_enterprise_key` or `conductor_key` in the Config.";

/// The enterprise features `config` turns on. Each entitled feature adds its switch here when it
/// lands, so the check runs for it at launch.
pub(crate) fn enabled_features(config: &Config) -> Vec<Feature> {
    let mut features = Vec::new();
    if config.auto_upgrade {
        features.push(AUTO_UPGRADE);
    }
    if config.suspend_mode {
        features.push(SUSPEND);
    }
    if !config.external_stores.is_empty() {
        features.push(EXTERNAL_STORAGE);
    }
    features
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
    provider: &dyn EnterpriseProvider,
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

    let failure = match provider.request_entitlements(request).await {
        // Not an outage, so it never fails open. Whatever the transport made of the request
        // (it could quote a header) is not passed on.
        Err(EntitlementFailure::NotSent) => {
            return Err(refusal(format!(
                "{names} requires an entitled DBOS key, but the entitlement request to Conductor \
                 at {url} could not be sent."
            )));
        }
        Err(EntitlementFailure::InFlight { reason }) if reason.is_empty() => {
            "the exchange failed".to_owned()
        }
        Err(EntitlementFailure::InFlight { reason }) => redact(&reason, key),
        Ok(answer) if (200..300).contains(&answer.status) => {
            match parse_entitlements(&answer.body) {
                Ok(granted) => {
                    let missing: Vec<Feature> = features
                        .iter()
                        .filter(|f| !granted.get(f.entitlement).copied().unwrap_or(false))
                        .copied()
                        .collect();
                    if missing.is_empty() {
                        return Ok(());
                    }
                    return Err(refusal(format!(
                        "Your DBOS organization is not entitled to {} ({}): its plan does not \
                         include it. Contact DBOS to enable it.",
                        join(&missing, |f| f.entitlement),
                        join(&missing, |f| f.description),
                    )));
                }
                Err(malformed) => malformed.to_owned(),
            }
        }
        Ok(answer) => {
            let status = answer.status;
            // Conductor's own words, but never the key, should an answer echo it.
            let detail = problem_detail(&answer.body).map(|detail| redact(&detail, key));
            let reason = detail
                .as_deref()
                .map_or_else(String::new, |detail| format!(": {detail}"));
            if status == 403 && answer.error_code.as_deref() == Some(PAST_LIMIT) {
                return Err(refusal(format!(
                    "Your DBOS organization is past its plan limit, so it is not entitled to \
                     {entitlements} ({names}). Upgrade its plan to continue."
                )));
            }
            if hosted && HOSTED_UNAVAILABLE.contains(&status) {
                // An outage, handled below.
            } else if status == 404 && detail.is_none() {
                // A bare 404 is a missing route: a Conductor predating per-feature entitlements.
                return Err(refusal(format!(
                    "{names} requires an entitled DBOS key, but Conductor at {url} has no \
                     entitlements route (HTTP 404). Upgrade Conductor, or check its URL."
                )));
            } else if status == 401 && key.is_none() {
                return Err(Error::Config(format!(
                    "{names} requires a DBOS key: Conductor at {url} refused to check without \
                     one (HTTP 401){reason}. {KEY_HINT}"
                )));
            } else if status == 401 {
                // An unknown key, or a user credential instead of an API key.
                return Err(refusal(format!(
                    "{names} requires a valid DBOS key. Conductor at {url} rejected the key \
                     (HTTP 401){reason}"
                )));
            } else if status < 500 {
                // Any other refusal, such as the key's organization being gone, or a redirect.
                return Err(refusal(format!(
                    "{names} requires an entitled DBOS key, but Conductor at {url} refused the \
                     check (HTTP {status}){reason}"
                )));
            }
            format!("HTTP {status}{reason}")
        }
    };
    if hosted {
        tracing::warn!(
            "Could not verify the DBOS key's entitlements with Conductor at {url} ({failure}); \
             starting anyway."
        );
        return Ok(());
    }
    // Any other Conductor fails closed, so an unreachable URL cannot stand in for a key.
    Err(refusal(format!(
        "{names} requires an entitled DBOS key, but checking it with Conductor at {url} failed \
         ({failure}). Retry once Conductor is reachable."
    )))
}

/// `text` with every occurrence of `key` masked, for a diagnostic.
fn redact(text: &str, key: Option<&str>) -> String {
    match key {
        Some(key) => text.replace(key, "***"),
        None => text.to_owned(),
    }
}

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

/// What a 2xx answer grants: only a JSON `true` does. An answer that is not an entitlement list is
/// malformed, which counts as Conductor failing to answer, and the error says how.
fn parse_entitlements(body: &str) -> std::result::Result<HashMap<String, bool>, &'static str> {
    // Nothing at all, or JSON whitespace alone, is a document with no entitlements rather than
    // one that is not JSON.
    if body.trim_matches([' ', '\t', '\r', '\n']).is_empty() {
        return Err("the response has no entitlements");
    }
    let parsed: serde_json::Value =
        serde_json::from_str(body).map_err(|_| "the response is not JSON")?;
    let Some(serde_json::Value::Object(entitlements)) = parsed.get("entitlements") else {
        return Err("the response has no entitlements");
    };
    // Anything but true grants nothing.
    Ok(entitlements
        .iter()
        .map(|(name, value)| (name.clone(), *value == serde_json::Value::Bool(true)))
        .collect())
}

/// The reason Conductor gave in its JSON error body, `detail` or else `message`, or `None` if it
/// sent none.
fn problem_detail(body: &str) -> Option<String> {
    // Not JSON: a bare router answer, such as "404 page not found".
    let parsed: serde_json::Value = serde_json::from_str(body).ok()?;
    let object = parsed.as_object()?;
    ["detail", "message"].into_iter().find_map(|field| {
        let text = match object.get(field)? {
            serde_json::Value::Null => return None,
            serde_json::Value::String(text) => text.clone(),
            other => other.to_string(),
        };
        (!text.is_empty()).then_some(text)
    })
}

/// A refusal from Conductor, which ends with the licence notice.
fn refusal(message: String) -> Error {
    Error::Entitlement(format!("{message} {LICENSE_NOTICE}"))
}

fn join(features: &[Feature], name: impl Fn(&Feature) -> &'static str) -> String {
    features.iter().map(name).collect::<Vec<_>>().join(" and ")
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};

    use super::*;
    use crate::enterprise::EntitlementAnswer;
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
        provider: &Fake,
    ) -> Result<()> {
        let config = config(enterprise_key, conductor_key, Some(SELF_HOSTED));
        check(features, &config, &Environment::default(), provider).await
    }

    /// Checks the one feature with the enterprise key alone, against the self-hosted Conductor.
    async fn self_hosted(enterprise_key: Option<&str>, provider: &Fake) -> Result<()> {
        check_with(&[SOME_FEATURE], enterprise_key, None, provider).await
    }

    /// Checks the one feature with an enterprise key against DBOS's hosted Conductor.
    async fn hosted(dbos_domain: Option<&str>, provider: &Fake) -> Result<()> {
        let config = config(Some("enterprise-key"), None, None);
        check(&[SOME_FEATURE], &config, &domain(dbos_domain), provider).await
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
            .filter(|event| event.level == tracing::Level::WARN)
            .map(|event| event.message.clone())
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
            let provider = Fake::entitled();
            let config = config(Some("enterprise-key"), None, Some(url));
            refused(check(&[SOME_FEATURE], &config, &Environment::default(), &provider).await)
                .has("the Conductor URL is invalid: it is not an absolute URL")
                .lacks(url)
                .is_config();
            assert_eq!(provider.urls(), Vec::<String>::new());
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
            let provider = Fake::rejecting(401, "invalid API key");
            let config = config(Some("enterprise-key"), None, Some(url));
            let refusal =
                refused(check(&[SOME_FEATURE], &config, &Environment::default(), &provider).await);
            refusal.lacks("secret").lacks("user");
            for asked in provider.urls() {
                assert!(
                    !asked.contains("secret") && !asked.contains("user"),
                    "{asked}"
                );
            }
            if refused_as_invalid.contains(&url) {
                refusal.has("the Conductor URL is invalid").is_config();
                assert_eq!(provider.urls(), Vec::<String>::new(), "{url}");
            } else {
                assert_eq!(
                    provider.urls(),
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
            let provider = Fake::entitled();
            hosted(dbos_domain, &provider).await.unwrap();
            assert_eq!(provider.urls(), [route], "{dbos_domain:?}");
        }
    }

    #[tokio::test]
    async fn an_entitled_key_unlocks_enterprise_features() {
        let provider = Fake::entitled();
        check_with(&[SOME_FEATURE], Some("enterprise-key"), None, &provider)
            .await
            .unwrap();
        check_with(&[SOME_FEATURE], None, Some("conductor-key"), &provider)
            .await
            .unwrap();
        // The enterprise key is checked when both are set.
        check_with(
            &[SOME_FEATURE],
            Some("enterprise-key"),
            Some("conductor-key"),
            &provider,
        )
        .await
        .unwrap();
        assert_eq!(provider.urls(), [SELF_HOSTED_ROUTE; 3]);
        assert_eq!(
            provider.authorizations(),
            [
                Some("Bearer enterprise-key".to_owned()),
                Some("Bearer conductor-key".to_owned()),
                Some("Bearer enterprise-key".to_owned()),
            ]
        );
    }

    #[tokio::test]
    async fn a_blank_enterprise_key_falls_back_to_the_conductor_key() {
        let provider = Fake::entitled();
        for blank in [" ", ""] {
            check_with(
                &[SOME_FEATURE],
                Some(blank),
                Some("conductor-key"),
                &provider,
            )
            .await
            .unwrap();
        }
        assert_eq!(
            provider.authorizations(),
            vec![Some("Bearer conductor-key".to_owned()); 2]
        );
    }

    #[tokio::test]
    async fn surrounding_whitespace_is_not_part_of_the_key() {
        // As read from a secret file that ends in a newline.
        let provider = Fake::entitled();
        check_with(&[SOME_FEATURE], Some("enterprise-key\n"), None, &provider)
            .await
            .unwrap();
        check_with(&[SOME_FEATURE], None, Some(" conductor-key\r\n"), &provider)
            .await
            .unwrap();
        assert_eq!(
            provider.authorizations(),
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
            let provider = Fake::entitled();
            refused(self_hosted(Some(key), &provider).await)
                .has("other than printable ASCII")
                .lacks("enterprise")
                .is_config();
            // Against the hosted Conductor too, where an outage would start anyway.
            let config = config(Some(key), None, None);
            refused(check(&[SOME_FEATURE], &config, &Environment::default(), &provider).await)
                .lacks("enterprise")
                .is_config();
            assert_eq!(provider.urls(), Vec::<String>::new(), "{key:?}");
        }
    }

    #[tokio::test]
    async fn a_request_the_transport_refuses_fails_closed_even_when_hosted() {
        // Not an outage, so the hosted Conductor's fail-open does not apply.
        let provider = Fake::replying(Err(EntitlementFailure::NotSent));
        let Logged { result, warnings } = logged(hosted(None, &provider)).await;
        refused(result)
            .has(&format!(
                "the entitlement request to Conductor at {HOSTED_ROUTE} could not be sent."
            ))
            .is_entitlement();
        assert_eq!(warnings, Vec::<String>::new());
    }

    /// The enterprise crate's provider before it sends the request: launch cannot start an
    /// entitled feature on it, even against the hosted Conductor.
    #[tokio::test]
    async fn a_provider_without_a_transport_fails_closed() {
        struct NoTransport;
        impl EnterpriseProvider for NoTransport {}
        let config = config(Some("enterprise-key"), None, None);
        refused(
            check(
                &[SOME_FEATURE],
                &config,
                &Environment::default(),
                &NoTransport,
            )
            .await,
        )
        .has("could not be sent")
        .is_entitlement();
    }

    #[tokio::test]
    async fn a_url_the_transport_would_refuse_in_flight_is_invalid() {
        // A port out of range, which the parser refuses before any request.
        let provider = Fake::entitled();
        let config = config(Some("enterprise-key"), None, Some("ws://127.0.0.1:70000"));
        refused(check(&[SOME_FEATURE], &config, &Environment::default(), &provider).await)
            .has("the Conductor URL is invalid: invalid port number")
            .is_config();
        assert_eq!(provider.urls(), Vec::<String>::new());
    }

    #[tokio::test]
    async fn a_host_with_an_underscore_is_asked() {
        // Such as a container's service name.
        let provider = Fake::entitled();
        let config = config(Some("enterprise-key"), None, Some("ws://conductor_1:8090"));
        check(&[SOME_FEATURE], &config, &Environment::default(), &provider)
            .await
            .unwrap();
        assert_eq!(provider.urls(), ["http://conductor_1:8090/v2/entitlements"]);
    }

    #[tokio::test]
    async fn a_malformed_answer_from_the_hosted_conductor_starts_anyway() {
        // What the transport reports for an answer it cannot read, such as a bad Content-Length.
        let provider = Fake::failing("the answer's Content-Length is not a number");
        let Logged { result, warnings } = logged(hosted(None, &provider)).await;
        result.unwrap();
        assert_eq!(provider.urls(), [HOSTED_ROUTE]);
        assert_eq!(warnings.len(), 1, "{warnings:?}");
        assert!(warnings[0].contains("starting anyway"), "{warnings:?}");
    }

    #[tokio::test]
    async fn an_answer_that_echoes_the_key_never_quotes_it() {
        let provider = Fake::rejecting(401, "invalid API key: enterprise-key");
        refused(self_hosted(Some("enterprise-key"), &provider).await)
            .has("rejected the key (HTTP 401): invalid API key: ***")
            .lacks("enterprise-key")
            .is_entitlement();
        let provider = Fake::rejecting(503, "no org for enterprise-key");
        refused(self_hosted(Some("enterprise-key"), &provider).await)
            .has("failed (HTTP 503: no org for ***)")
            .lacks("enterprise-key")
            .is_entitlement();
    }

    #[tokio::test]
    async fn a_transport_failure_that_echoes_the_key_never_quotes_it() {
        let provider = Fake::failing("bad answer to enterprise-key");
        // Another Conductor fails closed, without the key in its message.
        refused(self_hosted(Some("enterprise-key"), &provider).await)
            .has("failed (bad answer to ***)")
            .lacks("enterprise-key")
            .is_entitlement();
        // The hosted one warns, without the key in its warning.
        let Logged { result, warnings } = logged(hosted(None, &provider)).await;
        result.unwrap();
        assert_eq!(warnings.len(), 1, "{warnings:?}");
        assert!(warnings[0].contains("bad answer to ***"), "{warnings:?}");
        assert!(!warnings[0].contains("enterprise-key"), "{warnings:?}");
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
            let provider = Fake::entitled();
            let keyless = config(None, None, Some(url));
            let refusal = refused(
                check(
                    &[SOME_FEATURE],
                    &keyless,
                    &Environment::default(),
                    &provider,
                )
                .await,
            );
            assert!(
                refusal
                    .message
                    .starts_with("Some feature requires a DBOS key."),
                "{refusal:?}"
            );
            refusal.is_config();
            assert_eq!(provider.urls(), Vec::<String>::new(), "{url}");
            // And its outage starts anyway, as for the default URL.
            let provider = Fake::failing("connection refused");
            let keyed = config(Some("enterprise-key"), None, Some(url));
            let Logged { result, warnings } = logged(check(
                &[SOME_FEATURE],
                &keyed,
                &Environment::default(),
                &provider,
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
            let provider = Fake::entitled();
            let config = config(Some("enterprise-key"), None, Some(url));
            check(&[SOME_FEATURE], &config, &Environment::default(), &provider)
                .await
                .unwrap();
            assert_eq!(provider.urls(), [HOSTED_ROUTE], "{url:?}");
        }
    }

    #[tokio::test]
    async fn each_feature_needs_its_own_entitlement() {
        let provider =
            Fake::entitling(r#"{"someFeature": true, "otherFeature": false, "sharding": true}"#);
        self_hosted(Some("enterprise-key"), &provider)
            .await
            .unwrap();
        let refusal = refused(
            check_with(
                &[SOME_FEATURE, OTHER_FEATURE],
                Some("enterprise-key"),
                None,
                &provider,
            )
            .await,
        );
        // Names only what the org lacks, by entitlement and by what it does.
        refusal
            .has("Your DBOS organization is not entitled to otherFeature (Doing another thing)")
            .has("plan does not include it")
            .lacks("someFeature")
            .lacks("enterprise-key")
            .is_entitlement();
        // One request answers for every feature.
        assert_eq!(provider.urls().len(), 2);
    }

    #[tokio::test]
    async fn several_missing_features_are_named_together() {
        let provider = Fake::entitling("{}");
        refused(
            check_with(
                &[SOME_FEATURE, OTHER_FEATURE],
                Some("enterprise-key"),
                None,
                &provider,
            )
            .await,
        )
        .has("not entitled to someFeature and otherFeature (Some feature and Doing another thing)")
        .is_entitlement();
    }

    #[tokio::test]
    async fn a_past_limit_org_is_told_to_upgrade() {
        // Conductor refuses a past-limit org outright, tagging the 403 with a code.
        let provider = Fake::rejecting_with(
            403,
            "your DBOS account is past the free trial limit",
            Some("past_limit"),
        );
        refused(self_hosted(Some("enterprise-key"), &provider).await)
            .has("past its plan limit, so it is not entitled to someFeature (Some feature)")
            .has("Upgrade its plan")
            .is_entitlement();
        // The code, not the status or the prose, marks it: a bare 403 is another refusal.
        let provider = Fake::rejecting(403, "your DBOS account is past the free trial limit");
        refused(self_hosted(Some("enterprise-key"), &provider).await)
            .has("refused the check (HTTP 403)")
            .lacks("Upgrade its plan")
            .is_entitlement();
    }

    #[tokio::test]
    async fn an_entitlement_conductor_does_not_report_is_not_granted() {
        // A Conductor older than the feature doesn't list it, which grants nothing.
        for json in [r#"{"autoUpgrade": true}"#, r#"{"someFeature": "yes"}"#] {
            let provider = Fake::entitling(json);
            refused(self_hosted(Some("enterprise-key"), &provider).await)
                .has("not entitled to someFeature")
                .is_entitlement();
        }
    }

    #[tokio::test]
    async fn enterprise_features_require_a_key() {
        // DBOS's hosted Conductor, implicit or named, is never asked without a key.
        let provider = Fake::entitled();
        for url in [None, Some(HOSTED_CONDUCTOR_URL)] {
            let config = config(None, None, url);
            let refusal =
                refused(check(&[SOME_FEATURE], &config, &Environment::default(), &provider).await);
            assert_eq!(
                refusal.message,
                "Some feature requires a DBOS key. Set `transact_enterprise_key` or \
                 `conductor_key` in the Config."
            );
            refusal.is_config();
        }
        assert_eq!(provider.urls(), Vec::<String>::new());
    }

    #[tokio::test]
    async fn a_self_hosted_conductor_is_asked_without_a_key() {
        // Without OAuth, a self-hosted Conductor grants every feature to any caller.
        let provider = Fake::entitled();
        self_hosted(None, &provider).await.unwrap();
        assert_eq!(provider.urls(), [SELF_HOSTED_ROUTE]);
        assert_eq!(provider.authorizations(), [None::<String>]);
        // With OAuth, it wants a key.
        let provider = Fake::rejecting(401, "this endpoint requires a DBOS API key");
        refused(self_hosted(None, &provider).await)
            .has("requires a DBOS key: Conductor at")
            .has("(HTTP 401): this endpoint requires a DBOS API key")
            .has("Set `transact_enterprise_key`")
            .is_config();
    }

    #[tokio::test]
    async fn conductor_credentials_never_reach_errors() {
        let provider = Fake::rejecting(401, "invalid API key");
        let config = config(
            Some("enterprise-key"),
            None,
            Some("ws://user:secret@127.0.0.1:8090"),
        );
        refused(check(&[SOME_FEATURE], &config, &Environment::default(), &provider).await)
            .has("rejected the key (HTTP 401)")
            .lacks("secret")
            .lacks("user")
            .is_entitlement();
        assert_eq!(provider.urls(), [SELF_HOSTED_ROUTE]);
    }

    #[tokio::test]
    async fn a_rejected_key_is_refused() {
        for detail in [
            "invalid API key",
            // A user credential, which the route refuses in favor of an API key.
            "this endpoint requires a DBOS API key",
        ] {
            let provider = Fake::rejecting(401, detail);
            refused(self_hosted(Some("enterprise-key"), &provider).await)
                .has("requires a valid DBOS key.")
                .has(&format!("rejected the key (HTTP 401): {detail}"))
                .lacks("enterprise-key")
                .is_entitlement();
        }
    }

    #[tokio::test]
    async fn any_other_refusal_quotes_conductor() {
        for (status, detail) in [
            (403, "forbidden"),
            (404, "organization not found"),
            (409, "conflict"),
        ] {
            let provider = Fake::rejecting(status, detail);
            refused(self_hosted(Some("enterprise-key"), &provider).await)
                .has(&format!("refused the check (HTTP {status}): {detail}"))
                .lacks("rejected the key")
                .lacks("enterprise-key")
                .is_entitlement();
        }
    }

    #[tokio::test]
    async fn the_detail_is_detail_else_message() {
        for (body, quoted) in [
            (r#"{"message": "from message"}"#, ": from message"),
            (
                r#"{"detail": "", "message": "from message"}"#,
                ": from message",
            ),
            (
                r#"{"detail": null, "message": "from message"}"#,
                ": from message",
            ),
            (r#"{"detail": {"code": 7}}"#, r#": {"code":7}"#),
        ] {
            let provider = Fake::answering(409, None, body);
            refused(self_hosted(Some("enterprise-key"), &provider).await)
                .has(&format!("refused the check (HTTP 409){quoted}"));
        }
        // A body that is not a JSON object has none.
        for body in ["[\"detail\"]", "conflict", r#""detail""#] {
            let provider = Fake::answering(409, None, body);
            refused(self_hosted(Some("enterprise-key"), &provider).await)
                .has("refused the check (HTTP 409) ");
        }
    }

    #[tokio::test]
    async fn a_conductor_without_the_route_is_refused() {
        // An older Conductor's router answers an unknown route with no problem detail.
        let provider = Fake::answering(404, None, "404 page not found");
        refused(self_hosted(Some("enterprise-key"), &provider).await)
            .has("has no entitlements route (HTTP 404)")
            .is_entitlement();
    }

    #[tokio::test]
    async fn a_redirect_is_refused() {
        // The transport never follows one: it would carry the key to whatever host it names.
        let provider = Fake::answering(302, None, "");
        refused(self_hosted(Some("enterprise-key"), &provider).await)
            .has("refused the check (HTTP 302)")
            .is_entitlement();
    }

    #[tokio::test]
    async fn a_malformed_answer_counts_as_an_outage() {
        for (body, failure) in [
            ("[]", "the response has no entitlements"),
            (
                r#"{"entitlements": null}"#,
                "the response has no entitlements",
            ),
            (r#"{"entitled": true}"#, "the response has no entitlements"),
            ("not json", "the response is not JSON"),
            ("", "the response has no entitlements"),
            (" \n", "the response has no entitlements"),
            (
                r#"{"entitlements": {}} trailing"#,
                "the response is not JSON",
            ),
        ] {
            let provider = Fake::answering(200, None, body);
            refused(self_hosted(Some("enterprise-key"), &provider).await)
                .has(&format!(
                    "failed ({failure}). Retry once Conductor is reachable."
                ))
                .is_entitlement();
        }
    }

    #[tokio::test]
    async fn an_unreachable_conductor_blocks_startup() {
        let provider = Fake::rejecting(503, "unavailable");
        refused(self_hosted(Some("enterprise-key"), &provider).await)
            .has(&format!(
                "checking it with Conductor at {SELF_HOSTED_ROUTE}"
            ))
            .has("failed (HTTP 503: unavailable)")
            .is_entitlement();
        // A failure without a problem detail is reported by status alone.
        let provider = Fake::answering(502, None, "Bad Gateway");
        refused(self_hosted(Some("enterprise-key"), &provider).await)
            .has("failed (HTTP 502).")
            .is_entitlement();
        // What the transport reports for a port nothing listens on.
        let provider = Fake::failing("connection refused");
        refused(self_hosted(Some("enterprise-key"), &provider).await)
            .has("checking it with Conductor")
            .has("failed (connection refused)")
            .lacks("enterprise-key")
            .is_entitlement();
        // A failure the transport gives no words for still says what happened.
        let provider = Fake::failing("");
        refused(self_hosted(Some("enterprise-key"), &provider).await)
            .has("failed (the exchange failed)")
            .is_entitlement();
    }

    #[tokio::test]
    async fn a_hosted_conductor_outage_does_not_block_startup() {
        let provider = Fake::failing("connection refused");
        // No Conductor URL means DBOS's hosted one, whose outage only warns.
        let Logged { result, warnings } = logged(hosted(None, &provider)).await;
        result.unwrap();
        assert_eq!(warnings.len(), 1, "{warnings:?}");
        assert!(
            warnings[0].contains(&format!(
                "Could not verify the DBOS key's entitlements with Conductor at {HOSTED_ROUTE} \
                 (connection refused); starting anyway."
            )),
            "{warnings:?}"
        );
        assert!(!warnings[0].contains("enterprise-key"), "{warnings:?}");
        assert_eq!(provider.urls(), [HOSTED_ROUTE]);
        // Another domain is not DBOS's hosted Conductor, so its outage still refuses.
        refused(hosted(Some("unreachable.example.com"), &provider).await)
            .has("Retry once Conductor is reachable")
            .is_entitlement();
    }

    #[tokio::test]
    async fn hosted_throttling_and_proxies_count_as_outages() {
        // From the hosted Conductor these mean it couldn't answer, not that it refused the key, so
        // startup warns and goes on as for any hosted outage.
        for status in [403, 407, 408, 425, 429, 500, 503] {
            let provider = Fake::answering(status, None, "");
            let Logged { result, warnings } = logged(hosted(None, &provider)).await;
            result.unwrap();
            assert_eq!(warnings.len(), 1, "{status}: {warnings:?}");
            assert!(
                warnings[0].contains(&format!("(HTTP {status})")),
                "{warnings:?}"
            );
        }
    }

    #[tokio::test]
    async fn hosted_refusals_still_refuse() {
        let provider = Fake::answering(403, Some("past_limit"), "");
        refused(hosted(None, &provider).await)
            .has("past its plan limit")
            .is_entitlement();
        let provider = Fake::answering(401, None, "");
        refused(hosted(None, &provider).await)
            .has("rejected the key (HTTP 401)")
            .is_entitlement();
    }

    #[tokio::test]
    async fn another_conductors_throttling_still_refuses() {
        let provider = Fake::rejecting(429, "slow down");
        refused(self_hosted(Some("enterprise-key"), &provider).await)
            .has("refused the check (HTTP 429): slow down")
            .is_entitlement();
    }

    fn registered(provider: &Fake, conductor_url: Option<&str>) -> Config {
        Config {
            enterprise: Some(crate::Enterprise::new(provider.clone())),
            ..config(None, None, conductor_url)
        }
    }

    #[tokio::test]
    async fn dbos_cloud_passes_without_a_check() {
        let provider = Fake::entitled();
        let cloud = Environment {
            cloud: true,
            ..Environment::default()
        };
        require(
            &[SOME_FEATURE],
            &registered(&provider, Some(SELF_HOSTED)),
            &cloud,
        )
        .await
        .unwrap();
        // Without the enterprise crate too: nothing is asked of it.
        require(&[SOME_FEATURE], &config(None, None, None), &cloud)
            .await
            .unwrap();
        assert_eq!(provider.urls(), Vec::<String>::new());
    }

    #[tokio::test]
    async fn no_feature_needs_no_check() {
        let provider = Fake::entitled();
        for url in [Some(SELF_HOSTED), None] {
            require(&[], &registered(&provider, url), &Environment::default())
                .await
                .unwrap();
        }
        require(&[], &config(None, None, None), &Environment::default())
            .await
            .unwrap();
        assert_eq!(provider.urls(), Vec::<String>::new());
    }

    #[tokio::test]
    async fn an_enabled_feature_asks_the_registered_enterprise_crate() {
        let provider = Fake::entitled();
        require(
            &[SOME_FEATURE],
            &registered(&provider, Some(SELF_HOSTED)),
            &Environment::default(),
        )
        .await
        .unwrap();
        assert_eq!(provider.urls(), [SELF_HOSTED_ROUTE]);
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

    #[test]
    fn the_auto_upgrade_flag_turns_on_auto_upgrade() {
        let config = Config {
            auto_upgrade: true,
            ..Config::new("app", "postgres://localhost/app")
        };
        assert_eq!(enabled_features(&config), [AUTO_UPGRADE]);
        assert_eq!(AUTO_UPGRADE.entitlement, "autoUpgrade");
        assert_eq!(AUTO_UPGRADE.description, "Auto-upgrading workflows");
    }

    #[test]
    fn the_suspend_mode_flag_turns_on_suspend_mode() {
        let config = Config {
            suspend_mode: true,
            ..Config::new("app", "postgres://localhost/app")
        };
        assert_eq!(enabled_features(&config), [SUSPEND]);
        assert_eq!(SUSPEND.entitlement, "suspendWorkflows");
    }

    #[test]
    fn external_stores_turn_on_external_storage() {
        use crate::external_storage::tests::stores;

        let config = |auto_upgrade: bool, external_stores| Config {
            auto_upgrade,
            external_stores,
            ..Config::new("app", "postgres://localhost/app")
        };
        assert_eq!(
            enabled_features(&config(false, stores(&["store"]))),
            [EXTERNAL_STORAGE]
        );
        // An empty list configures no store, so it needs no entitlement.
        assert_eq!(
            enabled_features(&config(false, stores(&[]))),
            Vec::<Feature>::new()
        );
        assert_eq!(EXTERNAL_STORAGE.entitlement, "externalStorage");
        assert_eq!(EXTERNAL_STORAGE.description, "Using external storage");
        // Every feature has its own entitlement.
        let all = enabled_features(&Config {
            suspend_mode: true,
            ..config(true, stores(&["store"]))
        });
        assert_eq!(all, [AUTO_UPGRADE, SUSPEND, EXTERNAL_STORAGE]);
        let names: std::collections::HashSet<_> = all.iter().map(|f| f.entitlement).collect();
        assert_eq!(names.len(), all.len());
    }

    #[tokio::test]
    async fn the_request_names_the_sdk() {
        let provider = Fake::entitled();
        self_hosted(Some("enterprise-key"), &provider)
            .await
            .unwrap();
        let [request] = provider.asked().try_into().expect("one request");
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
