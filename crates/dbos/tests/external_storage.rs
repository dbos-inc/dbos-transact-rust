//! External objects through a stand-in for the enterprise crate's storage: what core encodes,
//! checks and records before the storage sees a call, and what it hands the storage.

#![deny(clippy::disallowed_methods, clippy::disallowed_types)]

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use dbos::__enterprise::{
    EnterpriseProvider, EntitlementAnswer, EntitlementFailure, EntitlementRequest,
    ExternalObjectLoadInput, ExternalObjectStoreInput, ExternalStorage, ExternalStorageOptions,
    IsActiveWorkflow, PostgresAccess, async_trait,
};
use dbos::sysdb::SystemDatabase;
use dbos::sysdb::postgres::{PostgresSystemDatabase, Settings};
use dbos::{
    Bytes, Client, ClientConfig, ClientConnection, ClientDatabase,
    ClientStoreExternalObjectOptions, Config, DBOS, Enterprise, Error, ExternalBytes,
    ExternalObjectRef, ExternalStore, ExternalStores, StoreExternalObjectOptions,
};
use dbos_test_support::{TestDatabase, test_database};

const DEADLINE: Duration = Duration::from_secs(60);

/// A store that holds nothing: the stand-in storage keeps the bytes itself.
struct Named(&'static str);

#[async_trait]
impl ExternalStore for Named {
    fn store_id(&self) -> &str {
        self.0
    }
    async fn put(&self, _: &str, _: Bytes) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        Ok(())
    }
    async fn get(
        &self,
        _: &str,
    ) -> Result<Option<Bytes>, Box<dyn std::error::Error + Send + Sync>> {
        Ok(None)
    }
    async fn delete(&self, _: &[String]) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        Ok(())
    }
}

fn stores(ids: &[&'static str]) -> ExternalStores {
    ids.iter()
        .map(|id| Arc::new(Named(id)) as Arc<dyn ExternalStore>)
        .collect()
}

/// What the stand-in saw.
#[derive(Default)]
struct Seen {
    stored: Mutex<Vec<ExternalObjectStoreInput>>,
    objects: Mutex<HashMap<String, Bytes>>,
    loads: Mutex<Vec<Option<String>>>,
    released: Mutex<Vec<String>>,
    /// Whether a release panics, once it is noted.
    release_panics: bool,
    is_active: Mutex<Option<IsActiveWorkflow>>,
    factory_calls: Mutex<u32>,
}

impl Seen {
    fn stored(&self) -> Vec<ExternalObjectStoreInput> {
        self.stored.lock().unwrap().clone()
    }
    fn is_active(&self, workflow_id: &str) -> bool {
        (self
            .is_active
            .lock()
            .unwrap()
            .as_ref()
            .expect("no is-active function"))(workflow_id)
    }
}

struct StandIn(Arc<Seen>);

#[async_trait]
impl ExternalStorage for StandIn {
    async fn store(&self, input: ExternalObjectStoreInput) -> dbos::Result<ExternalObjectRef> {
        let key = match &input.key {
            Some(key) => format!("{}/{key}", input.owner_workflow_id),
            None => format!("object-{}", self.0.stored.lock().unwrap().len()),
        };
        self.0
            .objects
            .lock()
            .unwrap()
            .insert(key.clone(), input.data.clone());
        let object = ExternalObjectRef::new(
            "stand-in".to_owned(),
            key,
            input.data.len() as u64,
            String::new(),
            input.serialization.clone(),
            input.encoding.to_owned(),
        );
        self.0.stored.lock().unwrap().push(input);
        Ok(object)
    }

    async fn load(&self, input: ExternalObjectLoadInput<'_>) -> dbos::Result<()> {
        self.0
            .loads
            .lock()
            .unwrap()
            .push(input.caller_workflow_id.clone());
        let data = self
            .0
            .objects
            .lock()
            .unwrap()
            .get(&input.object.key)
            .cloned();
        let data = data.ok_or_else(|| Error::ExternalObjectMissing {
            store_id: input.object.store.clone(),
            key: input.object.key.clone(),
        })?;
        (input.decode)(&data)
    }

    fn release_workflow(&self, workflow_id: &str) {
        self.0.released.lock().unwrap().push(workflow_id.to_owned());
        assert!(!self.0.release_panics, "told to panic");
    }
}

/// An enterprise crate whose storage is the stand-in, or fails to build with `refusal`, and which
/// reports the organization entitled to external storage unless `entitled` is false.
struct Provider {
    seen: Arc<Seen>,
    refusal: Option<&'static str>,
    entitled: bool,
    requests: Arc<Mutex<Vec<EntitlementRequest>>>,
}

impl Provider {
    fn new(seen: &Arc<Seen>) -> Self {
        Self {
            seen: Arc::clone(seen),
            refusal: None,
            entitled: true,
            requests: Arc::default(),
        }
    }
}

#[async_trait]
impl EnterpriseProvider for Provider {
    fn conductor(
        &self,
        _: dbos::__enterprise::EnterpriseEngine,
        _: dbos::__enterprise::ConductorOptions,
    ) -> dbos::Result<Box<dyn dbos::__enterprise::ConductorConnection>> {
        Err(Error::Config("no Conductor here".to_owned()))
    }

    async fn request_entitlements(
        &self,
        request: EntitlementRequest,
    ) -> Result<EntitlementAnswer, EntitlementFailure> {
        self.requests.lock().unwrap().push(request);
        Ok(EntitlementAnswer {
            status: 200,
            error_code: None,
            body: format!(
                r#"{{"entitlements": {{"externalStorage": {}}}}}"#,
                self.entitled
            ),
        })
    }

    fn external_storage(
        &self,
        _: PostgresAccess,
        options: ExternalStorageOptions,
    ) -> dbos::Result<Arc<dyn ExternalStorage>> {
        *self.seen.factory_calls.lock().unwrap() += 1;
        if let Some(refusal) = self.refusal {
            return Err(Error::Config(refusal.to_owned()));
        }
        assert_eq!(
            options
                .stores
                .iter()
                .map(|store| store.store_id())
                .collect::<Vec<_>>(),
            ["stand-in"]
        );
        *self.seen.is_active.lock().unwrap() = options.is_active_workflow;
        Ok(Arc::new(StandIn(Arc::clone(&self.seen))))
    }
}

fn config(db: &TestDatabase, provider: Provider) -> Config {
    Config {
        migrate: false,
        app_version: Some("1.0.0".to_owned()),
        transact_enterprise_key: Some("enterprise-key".to_owned()),
        conductor_url: Some("ws://127.0.0.1:9/conductor/v1alpha1".to_owned()),
        external_stores: stores(&["stand-in"]),
        enterprise: Some(Enterprise::new(provider)),
        ..Config::new("external-app", db.url())
    }
}

/// An application with no store configured.
fn config_without_stores(db: &TestDatabase) -> Config {
    Config {
        migrate: false,
        app_version: Some("1.0.0".to_owned()),
        ..Config::new("external-app", db.url())
    }
}

fn client_config(
    url: &str,
    external_stores: ExternalStores,
    enterprise: Option<Enterprise>,
) -> ClientConfig {
    ClientConfig {
        connection: ClientConnection::Database(ClientDatabase {
            external_stores,
            enterprise,
            ..ClientDatabase::new(url)
        }),
        ..ClientConfig::new(url)
    }
}

/// A step a workflow recorded.
#[derive(Debug, PartialEq)]
struct Step {
    id: i32,
    name: String,
    output: Option<String>,
}

/// The workflow's steps, with the outputs when `outputs` is set.
async fn steps(db: &TestDatabase, workflow_id: &str, outputs: bool) -> Vec<Step> {
    PostgresSystemDatabase::from_pool(db.pool().await, &Settings::default())
        .list_workflow_steps(workflow_id, true, None, None, None)
        .await
        .unwrap()
        .into_iter()
        .map(|step| Step {
            id: step.step_id,
            name: step.step_name,
            output: step.output.filter(|_| outputs),
        })
        .collect()
}

fn step(id: i32, name: &str) -> Step {
    Step {
        id,
        name: name.to_owned(),
        output: None,
    }
}

fn untyped(value: serde_json::Value) -> ExternalObjectRef<Vec<u8>> {
    serde_json::from_value(value).unwrap()
}

/// With stores and no enterprise crate, launch fails naming the crate, and so does a client before
/// it connects to anything.
#[dbos_test_support::test]
async fn stores_without_the_enterprise_crate_fail_launch_and_connect() {
    let dbos = DBOS::new(Config {
        app_version: Some("1.0.0".to_owned()),
        external_stores: stores(&["stand-in"]),
        transact_enterprise_key: Some("key".to_owned()),
        ..Config::new("external-app", "postgres://127.0.0.1:9/nothing")
    });
    let error = dbos.launch().await.unwrap_err();
    assert!(
        matches!(&error, Error::Config(message) if message.contains("needs the dbos-enterprise crate")),
        "{error}"
    );
    // Port 9 answers nothing: a connection attempt would fail otherwise.
    let error = Client::connect(client_config(
        "postgres://127.0.0.1:9/nothing",
        stores(&["stand-in"]),
        None,
    ))
    .await
    .unwrap_err();
    assert!(
        matches!(&error, Error::Config(message)
            if message.contains("external storage needs the dbos-enterprise crate")
                && message.contains("ClientDatabase")),
        "{error}"
    );
}

/// A storage factory's refusal fails launch and connect with its own error.
#[dbos_test_support::test]
async fn a_storage_factory_s_refusal_fails_launch_and_connect() {
    let db = test_database().await;
    let seen = Arc::new(Seen::default());
    let dbos = DBOS::new(config(
        &db,
        Provider {
            refusal: Some("no storage"),
            ..Provider::new(&seen)
        },
    ));
    let error = dbos.launch().await.unwrap_err();
    assert!(
        matches!(&error, Error::Config(message) if message == "no storage"),
        "{error}"
    );
    let refusing = Enterprise::new(Provider {
        refusal: Some("refused"),
        ..Provider::new(&seen)
    });
    let error = Client::connect(client_config(
        db.url(),
        stores(&["stand-in"]),
        Some(refusing),
    ))
    .await
    .unwrap_err();
    assert!(
        matches!(&error, Error::Config(message) if message == "refused"),
        "{error}"
    );
}

/// External storage is an entitled feature: without a key launch fails before the storage is
/// built, and an organization Conductor reports not entitled is refused after one request.
#[dbos_test_support::test]
async fn external_storage_needs_an_entitled_key() {
    let db = test_database().await;
    let seen = Arc::new(Seen::default());
    // An explicitly named Conductor is asked without a key, so the default one is left in place.
    let dbos = DBOS::new(Config {
        transact_enterprise_key: None,
        conductor_url: None,
        ..config(&db, Provider::new(&seen))
    });
    let error = dbos.launch().await.unwrap_err();
    assert!(
        error
            .to_string()
            .contains("Using external storage requires a DBOS key"),
        "{error}"
    );
    let provider = Provider {
        entitled: false,
        ..Provider::new(&seen)
    };
    let requests = Arc::clone(&provider.requests);
    let error = DBOS::new(config(&db, provider)).launch().await.unwrap_err();
    assert!(
        matches!(&error, Error::Entitlement(message) if message.contains("not entitled to externalStorage")),
        "{error}"
    );
    let requests = requests.lock().unwrap();
    assert_eq!(requests.len(), 1);
    assert!(
        requests[0].url.ends_with("/v2/entitlements"),
        "{}",
        requests[0].url
    );
    assert!(
        requests[0]
            .headers
            .iter()
            .any(|header| header.name == "Authorization" && header.value == "Bearer enterprise-key"),
        "{:?}",
        requests[0].headers
    );
    assert_eq!(*seen.factory_calls.lock().unwrap(), 0);
}

/// Two stores under one ID fail launch and connect.
#[dbos_test_support::test]
async fn stores_need_their_own_ids_at_launch_and_connect() {
    let db = test_database().await;
    let seen = Arc::new(Seen::default());
    let error = DBOS::new(Config {
        external_stores: stores(&["shared", "shared"]),
        ..config(&db, Provider::new(&seen))
    })
    .launch()
    .await
    .unwrap_err();
    assert!(
        error.to_string().contains("these repeat: shared"),
        "{error}"
    );
    let enterprise = Enterprise::new(Provider::new(&seen));
    let error = Client::connect(client_config(
        db.url(),
        stores(&["shared", "shared"]),
        Some(enterprise),
    ))
    .await
    .unwrap_err();
    assert!(
        error.to_string().contains("these repeat: shared"),
        "{error}"
    );
}

/// With no store configured, a store and a load are refused as not configured.
#[dbos_test_support::test]
async fn without_stores_external_objects_are_not_configured() {
    let db = test_database().await;
    let dbos = DBOS::new(config_without_stores(&db));
    dbos.launch().await.unwrap();
    let stored = dbos
        .store_external_object_with(
            "value",
            StoreExternalObjectOptions {
                owner: Some("owner".to_owned()),
                ..Default::default()
            },
        )
        .await;
    assert!(
        matches!(stored, Err(Error::ExternalStoreNotConfigured { .. })),
        "{stored:?}"
    );
    let object = untyped(serde_json::json!({
        "version": 1, "store": "s3://bucket", "key": "key", "size": 0, "sha256": "",
        "serialization": "bytes", "encoding": "raw",
    }));
    let loaded = dbos.load_external_object(&object).await;
    assert!(
        matches!(&loaded, Err(error @ Error::ExternalStoreNotConfigured { .. })
            if error.to_string() == "External objects require external_stores in the Config or the ClientDatabase"),
        "{loaded:?}"
    );
    dbos.shutdown().await;
}

/// A store in a workflow is the step `DBOS.storeExternalObject`, and the storage gets the encoded
/// bytes, the owner, the key, the cache flag, and the calling execution. A load in the body is
/// refused, a load in a step reads through the storage for the workflow, and the storage is told
/// once the workflow's execution here has ended.
#[dbos_test_support::test]
async fn a_workflow_s_store_is_a_step_and_its_execution_is_tracked() {
    let db = test_database().await;
    let seen = Arc::new(Seen::default());
    let dbos = DBOS::new(config(&db, Provider::new(&seen)));
    let probe = Arc::clone(&seen);
    let workflow = dbos
        .register_workflow("stores", move |()| {
            let seen = Arc::clone(&probe);
            async move {
                let workflow_id = dbos::workflow_id().unwrap();
                assert!(seen.is_active(&workflow_id));
                let object = dbos::store_external_object_with(
                    &serde_json::json!({"a": 1}),
                    StoreExternalObjectOptions {
                        key: Some("k".to_owned()),
                        ..Default::default()
                    },
                )
                .await?;
                let refused = dbos::load_external_object(&object).await;
                assert!(
                    matches!(refused, Err(Error::InWorkflowBody { .. })),
                    "{refused:?}"
                );
                let value = dbos::step("load", || async {
                    dbos::load_external_object(&object).await
                })
                .await?;
                Ok::<_, Error>(value)
            }
        })
        .unwrap();
    dbos.launch().await.unwrap();
    let handle = workflow.start(()).await.unwrap();
    let workflow_id = handle.workflow_id().to_owned();
    let value = dbos::__rt::timeout(DEADLINE, handle.result())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(value, serde_json::json!({"a": 1}));
    assert_eq!(
        steps(&db, &workflow_id, false).await,
        [step(0, "DBOS.storeExternalObject"), step(1, "load")]
    );
    let stored = seen.stored();
    assert_eq!(stored.len(), 1);
    let input = &stored[0];
    assert_eq!(&input.data[..], br#"{"a":1}"#);
    assert_eq!(
        (input.serialization.as_str(), input.encoding),
        ("rust_serde", "utf8")
    );
    assert_eq!(input.owner_workflow_id, workflow_id);
    assert_eq!(input.key.as_deref(), Some("k"));
    assert!(input.cache);
    let caller = input.caller.as_ref().expect("no caller");
    assert_eq!(caller.workflow_id, workflow_id);
    assert!(!caller.owner_xid.is_empty());
    assert_eq!(*seen.loads.lock().unwrap(), [Some(workflow_id.clone())]);
    // The release follows the execution's end, which the outcome does not wait for.
    dbos::__rt::timeout(DEADLINE, async {
        while seen.released.lock().unwrap().is_empty() {
            dbos::__rt::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(
        *seen.released.lock().unwrap(),
        std::slice::from_ref(&workflow_id)
    );
    assert!(!seen.is_active(&workflow_id));
    dbos.shutdown().await;
}

/// A workflow abandoned after its store is recovered by the relaunch, whose launch builds the
/// storage before it recovers: the store replays its ref without storing again, and the step after
/// it loads through the storage.
#[dbos_test_support::test]
async fn a_workflow_abandoned_after_its_store_is_recovered_at_launch() {
    let db = test_database().await;
    let seen = Arc::new(Seen::default());
    let reached_gate = Arc::new(tokio::sync::Notify::new());
    let release_gate = Arc::new(tokio::sync::Notify::new());
    let dbos = DBOS::new(config(&db, Provider::new(&seen)));
    let workflow = {
        let (reached, release) = (Arc::clone(&reached_gate), Arc::clone(&release_gate));
        dbos.register_workflow("abandoned", move |()| {
            let (reached, release) = (Arc::clone(&reached), Arc::clone(&release));
            async move {
                let object = dbos::store_external_object("payload").await?;
                reached.notify_one();
                release.notified().await;
                let length = dbos::step("length", || async {
                    Ok::<_, Error>(dbos::load_external_object(&object).await?.len())
                })
                .await?;
                Ok::<_, Error>(length)
            }
        })
        .unwrap()
    };
    dbos.launch().await.unwrap();
    let handle = workflow.start(()).await.unwrap();
    let workflow_id = handle.workflow_id().to_owned();
    dbos::__rt::timeout(DEADLINE, reached_gate.notified())
        .await
        .expect("the workflow never reached its gate");
    dbos.shutdown().await;
    assert_eq!(seen.stored().len(), 1);
    assert_eq!(
        steps(&db, &workflow_id, false).await,
        [step(0, "DBOS.storeExternalObject")]
    );

    dbos.launch().await.expect("relaunch failed");
    assert_eq!(*seen.factory_calls.lock().unwrap(), 2);
    dbos::__rt::timeout(DEADLINE, reached_gate.notified())
        .await
        .expect("the recovered workflow never reached its gate again");
    release_gate.notify_one();
    let length = dbos::__rt::timeout(
        DEADLINE,
        dbos.retrieve_workflow::<usize, Error>(&workflow_id)
            .unwrap()
            .result(),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(length, "payload".len());
    assert_eq!(seen.stored().len(), 1, "the recovery stored again");
    assert_eq!(*seen.loads.lock().unwrap(), [Some(workflow_id)]);
    dbos.shutdown().await;
}

/// With no store configured, a workflow's store is still its `DBOS.storeExternalObject` step, which
/// records the refusal as its error. Recovered by an application that has a store, the step
/// replays the refusal without storing, and the step after it keeps its ID.
#[dbos_test_support::test]
async fn a_workflow_s_store_without_a_store_is_its_step_s_error() {
    let db = test_database().await;
    let seen = Arc::new(Seen::default());
    let reached_gate = Arc::new(tokio::sync::Notify::new());
    let release_gate = Arc::new(tokio::sync::Notify::new());
    let register = |dbos: &DBOS| {
        let (reached, release) = (Arc::clone(&reached_gate), Arc::clone(&release_gate));
        dbos.register_workflow("unconfigured", move |()| {
            let (reached, release) = (Arc::clone(&reached), Arc::clone(&release));
            async move {
                let refused: Result<_, Error> = dbos::store_external_object("value").await;
                dbos::step("after", || async { Ok::<_, Error>(1) }).await?;
                reached.notify_one();
                release.notified().await;
                Ok::<_, Error>(match refused {
                    Ok(_) => "stored".to_owned(),
                    Err(error) => format!("{error:?}"),
                })
            }
        })
        .unwrap()
    };
    let assert_recorded = |recorded: Vec<(i32, String, Option<String>)>| {
        assert_eq!(
            recorded
                .iter()
                .map(|(id, name, error)| (*id, name.as_str(), error.is_some()))
                .collect::<Vec<_>>(),
            [(0, "DBOS.storeExternalObject", true), (1, "after", false)]
        );
        let error = recorded[0].2.as_deref().unwrap();
        assert!(error.contains("ExternalStoreNotConfigured"), "{error}");
    };

    let without_stores = DBOS::new(config_without_stores(&db));
    let workflow = register(&without_stores);
    without_stores.launch().await.unwrap();
    let handle = workflow.start(()).await.unwrap();
    let workflow_id = handle.workflow_id().to_owned();
    let recorded = || async {
        PostgresSystemDatabase::from_pool(db.pool().await, &Settings::default())
            .list_workflow_steps(&workflow_id, true, None, None, None)
            .await
            .unwrap()
            .into_iter()
            .map(|step| (step.step_id, step.step_name, step.error))
            .collect::<Vec<_>>()
    };
    dbos::__rt::timeout(DEADLINE, reached_gate.notified())
        .await
        .expect("the workflow never reached its gate");
    without_stores.shutdown().await;
    assert_recorded(recorded().await);

    let dbos = DBOS::new(config(&db, Provider::new(&seen)));
    register(&dbos);
    dbos.launch().await.unwrap();
    dbos::__rt::timeout(DEADLINE, reached_gate.notified())
        .await
        .expect("the recovered workflow never reached its gate");
    release_gate.notify_one();
    let outcome = dbos::__rt::timeout(
        DEADLINE,
        dbos.retrieve_workflow::<String, Error>(&workflow_id)
            .unwrap()
            .result(),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(outcome.contains("ExternalStoreNotConfigured"), "{outcome}");
    assert!(seen.stored().is_empty(), "the recovery stored");
    assert_recorded(recorded().await);
    dbos.shutdown().await;
}

/// A workflow whose store is recorded replays its ref when it is recovered by an application
/// with no store configured.
#[dbos_test_support::test]
async fn a_recorded_store_replays_without_a_store() {
    let db = test_database().await;
    let seen = Arc::new(Seen::default());
    let reached_gate = Arc::new(tokio::sync::Notify::new());
    let release_gate = Arc::new(tokio::sync::Notify::new());
    let register = |dbos: &DBOS| {
        let (reached, release) = (Arc::clone(&reached_gate), Arc::clone(&release_gate));
        dbos.register_workflow("stored-before", move |()| {
            let (reached, release) = (Arc::clone(&reached), Arc::clone(&release));
            async move {
                let object = dbos::store_external_object("payload").await?;
                reached.notify_one();
                release.notified().await;
                Ok::<_, Error>(object.key.clone())
            }
        })
        .unwrap()
    };

    let dbos = DBOS::new(config(&db, Provider::new(&seen)));
    let workflow = register(&dbos);
    dbos.launch().await.unwrap();
    let handle = workflow.start(()).await.unwrap();
    let workflow_id = handle.workflow_id().to_owned();
    dbos::__rt::timeout(DEADLINE, reached_gate.notified())
        .await
        .expect("the workflow never reached its gate");
    dbos.shutdown().await;
    assert_eq!(seen.stored().len(), 1);

    let without_stores = DBOS::new(config_without_stores(&db));
    register(&without_stores);
    without_stores.launch().await.unwrap();
    dbos::__rt::timeout(DEADLINE, reached_gate.notified())
        .await
        .expect("the recovered workflow never reached its gate");
    release_gate.notify_one();
    let key = dbos::__rt::timeout(
        DEADLINE,
        without_stores
            .retrieve_workflow::<String, Error>(&workflow_id)
            .unwrap()
            .result(),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(key, "object-0");
    assert_eq!(seen.stored().len(), 1);
    without_stores.shutdown().await;
}

/// An empty owner or store ID is refused before anything reaches the storage, in a workflow too,
/// where an empty owner is not the calling workflow and the refusal takes no step ID: the next
/// step gets the one it would have taken.
#[dbos_test_support::test]
async fn an_empty_owner_or_store_id_is_refused() {
    let db = test_database().await;
    let seen = Arc::new(Seen::default());
    let dbos = DBOS::new(config(&db, Provider::new(&seen)));
    let workflow = dbos
        .register_workflow("empty-owner", |()| async {
            let refused: dbos::Result<_> = dbos::store_external_object_with(
                "v",
                StoreExternalObjectOptions {
                    owner: Some(String::new()),
                    ..Default::default()
                },
            )
            .await;
            dbos::step("after", || async { Ok::<_, Error>(()) }).await?;
            Ok::<_, Error>(refused.unwrap_err().to_string())
        })
        .unwrap();
    dbos.launch().await.unwrap();
    let handle = workflow.start(()).await.unwrap();
    let workflow_id = handle.workflow_id().to_owned();
    let message = dbos::__rt::timeout(DEADLINE, handle.result())
        .await
        .unwrap()
        .unwrap();
    assert!(
        message.contains("a workflow ID must be a non-empty string"),
        "{message}"
    );
    assert_eq!(steps(&db, &workflow_id, false).await, [step(0, "after")]);
    for (owner, store_id, expected) in [
        ("", None, "a workflow ID must be a non-empty string"),
        ("owner", Some(""), "a store ID must be a non-empty string"),
    ] {
        let refused = dbos
            .store_external_object_with(
                "v",
                StoreExternalObjectOptions {
                    owner: Some(owner.to_owned()),
                    store_id: store_id.map(str::to_owned),
                    ..Default::default()
                },
            )
            .await;
        assert!(
            matches!(&refused, Err(Error::InvalidArgument { detail, .. }) if detail.contains(expected)),
            "{refused:?}"
        );
    }
    // Outside a workflow an owner is required.
    let refused = dbos.store_external_object("v").await;
    assert!(
        matches!(&refused, Err(Error::InvalidArgument { detail, .. }) if detail.contains("requires an owner")),
        "{refused:?}"
    );
    assert!(seen.stored().is_empty());
    dbos.shutdown().await;
}

/// Bytes store as `bytes`/`raw` and load as bytes; a ref naming a serialization this crate cannot
/// decode is refused by the decode, whatever the bytes are.
#[dbos_test_support::test]
async fn bytes_load_as_bytes_and_a_foreign_format_is_refused() {
    let db = test_database().await;
    let seen = Arc::new(Seen::default());
    let dbos = DBOS::new(config(&db, Provider::new(&seen)));
    dbos.launch().await.unwrap();
    let stored = dbos
        .store_external_object_with(
            ExternalBytes(b"raw"),
            StoreExternalObjectOptions {
                owner: Some("owner".to_owned()),
                serialization: dbos::SerializationFormat::Portable,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(
        (stored.serialization.as_str(), stored.encoding.as_str()),
        ("bytes", "raw")
    );
    assert_eq!(dbos.load_external_object(&stored).await.unwrap(), b"raw");
    let mut pickled = stored.clone();
    pickled.serialization = "py_pickle".to_owned();
    let refused = dbos.load_external_object(&pickled).await.unwrap_err();
    assert!(
        refused
            .to_string()
            .contains("Unsupported external object encoding raw (serialization py_pickle)"),
        "{refused}"
    );
    let as_text = dbos
        .load_external_object(&stored.clone().cast::<str>())
        .await;
    assert!(
        matches!(as_text, Err(Error::Deserialization { .. })),
        "{as_text:?}"
    );
    dbos.shutdown().await;
}

/// A client's store needs no workflow and no entitlement: the storage gets no caller, so nothing
/// is checked or cached for one, and its factory no is-active function. From a workflow body it
/// is the step `DBOSClient.storeExternalObject`, which a fork replays without storing again; its
/// load there is refused without taking a step ID, and in a step it reads.
#[dbos_test_support::test]
async fn a_client_stores_for_an_owner_and_records_its_store_in_a_workflow() {
    let db = test_database().await;
    let seen = Arc::new(Seen::default());
    let provider = Provider::new(&seen);
    let requests = Arc::clone(&provider.requests);
    let client = Client::connect(client_config(
        db.url(),
        stores(&["stand-in"]),
        Some(Enterprise::new(provider)),
    ))
    .await
    .unwrap();
    assert_eq!(*seen.factory_calls.lock().unwrap(), 1);
    assert!(seen.is_active.lock().unwrap().is_none());
    let object = client
        .store_external_object("owner", "value")
        .await
        .unwrap();
    assert_eq!(client.load_external_object(&object).await.unwrap(), "value");
    // A client needs the enterprise crate, and no entitlement.
    assert!(requests.lock().unwrap().is_empty());
    assert!(seen.stored()[0].caller.is_none());
    assert_eq!(seen.stored()[0].owner_workflow_id, "owner");
    let refused = client
        .store_external_object_with(
            "owner",
            "value",
            ClientStoreExternalObjectOptions {
                store_id: Some(String::new()),
                ..Default::default()
            },
        )
        .await;
    assert!(
        matches!(refused, Err(Error::InvalidArgument { .. })),
        "{refused:?}"
    );

    let dbos = DBOS::new(config(&db, Provider::new(&seen)));
    let inner = client.clone();
    let workflow = dbos
        .register_workflow("client-store", move |()| {
            let client = inner.clone();
            async move {
                let object = client.store_external_object("other-app", "input").await?;
                let refused = client.load_external_object(&object).await;
                assert!(
                    matches!(refused, Err(Error::InWorkflowBody { .. })),
                    "{refused:?}"
                );
                let loaded = dbos::step("load", || async {
                    client.load_external_object(&object).await
                })
                .await?;
                Ok::<_, Error>((object, loaded))
            }
        })
        .unwrap();
    dbos.launch().await.unwrap();
    let handle = workflow.start(()).await.unwrap();
    let workflow_id = handle.workflow_id().to_owned();
    let (object, loaded) = dbos::__rt::timeout(DEADLINE, handle.result())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(loaded, "input");
    let recorded = steps(&db, &workflow_id, true).await;
    assert_eq!(
        recorded
            .iter()
            .map(|step| (step.id, step.name.as_str()))
            .collect::<Vec<_>>(),
        [(0, "DBOSClient.storeExternalObject"), (1, "load")]
    );
    // The step's output is the ref.
    let output = recorded[0]
        .output
        .as_deref()
        .expect("the store recorded no output");
    assert_eq!(
        serde_json::from_str::<ExternalObjectRef<str>>(output).unwrap(),
        object
    );
    assert!(seen.stored().iter().all(|input| input.caller.is_none()));
    let stored = seen.stored().len();
    let fork = dbos
        .fork::<(ExternalObjectRef<str>, String), Error>(&workflow_id, 1)
        .await
        .unwrap();
    let forked = dbos::__rt::timeout(DEADLINE, fork.result())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(forked, (object, "input".to_owned()));
    assert_eq!(seen.stored().len(), stored, "the fork stored again");
    dbos.shutdown().await;
    client.close().await;
}

/// A client's store from a workflow body that has no store to use is its
/// `DBOSClient.storeExternalObject` step, which records the refusal as its error. An argument the
/// client refuses, an empty owner or store ID, is refused before the step and costs no step ID.
#[dbos_test_support::test]
async fn a_client_s_store_without_a_store_is_its_step_s_error_and_a_refused_argument_no_step() {
    let db = test_database().await;
    let seen = Arc::new(Seen::default());
    let bare = Client::connect(client_config(db.url(), ExternalStores::default(), None))
        .await
        .unwrap();
    let with_stores = Client::connect(client_config(
        db.url(),
        stores(&["stand-in"]),
        Some(Enterprise::new(Provider::new(&seen))),
    ))
    .await
    .unwrap();
    let dbos = DBOS::new(config(&db, Provider::new(&seen)));
    let (inner_bare, inner_stores) = (bare.clone(), with_stores.clone());
    let workflow = dbos
        .register_workflow("client-refusals", move |()| {
            let (bare, with_stores) = (inner_bare.clone(), inner_stores.clone());
            async move {
                let refusals = [
                    bare.store_external_object("owner", "value").await,
                    with_stores.store_external_object("", "value").await,
                    with_stores
                        .store_external_object_with(
                            "owner",
                            "value",
                            ClientStoreExternalObjectOptions {
                                store_id: Some(String::new()),
                                ..Default::default()
                            },
                        )
                        .await,
                ];
                with_stores.store_external_object("owner", "value").await?;
                Ok::<_, Error>(
                    refusals
                        .into_iter()
                        .map(|refused| match refused {
                            Err(Error::InvalidArgument { detail, .. }) => detail,
                            other => format!("{other:?}"),
                        })
                        .collect::<Vec<_>>(),
                )
            }
        })
        .unwrap();
    dbos.launch().await.unwrap();
    let handle = workflow.start(()).await.unwrap();
    let workflow_id = handle.workflow_id().to_owned();
    let messages = dbos::__rt::timeout(DEADLINE, handle.result())
        .await
        .unwrap()
        .unwrap();
    let expected = [
        "ExternalStoreNotConfigured",
        "a workflow ID must be a non-empty string",
        "a store ID must be a non-empty string",
    ];
    for (message, expected) in messages.iter().zip(expected) {
        assert!(message.contains(expected), "{message}");
    }
    let recorded = PostgresSystemDatabase::from_pool(db.pool().await, &Settings::default())
        .list_workflow_steps(&workflow_id, true, None, None, None)
        .await
        .unwrap();
    assert_eq!(
        recorded
            .iter()
            .map(|step| (step.step_id, step.step_name.as_str(), step.error.is_some()))
            .collect::<Vec<_>>(),
        [
            (0, "DBOSClient.storeExternalObject", true),
            (1, "DBOSClient.storeExternalObject", false),
        ]
    );
    // Recorded as the error itself: the not-configured error has no message of its own.
    let error = recorded[0].error.as_deref().unwrap();
    assert!(error.contains("ExternalStoreNotConfigured"), "{error}");
    assert_eq!(seen.stored().len(), 1);
    dbos.shutdown().await;
    bare.close().await;
    with_stores.close().await;
}

/// **A storage that panics on a release costs the workflow nothing**: its outcome is recorded by
/// then, and the caller gets it.
#[dbos_test_support::test]
async fn a_panicking_release_keeps_the_workflows_outcome() {
    let db = test_database().await;
    let seen = Arc::new(Seen {
        release_panics: true,
        ..Seen::default()
    });
    let dbos = DBOS::new(config(&db, Provider::new(&seen)));
    let workflow = dbos
        .register_workflow("returns", |_: ()| async { Ok::<u32, Error>(7) })
        .unwrap();
    dbos.launch().await.unwrap();

    let handle = workflow.start(()).await.unwrap();
    let workflow_id = handle.workflow_id().to_owned();
    let result = dbos::__rt::timeout(DEADLINE, handle.result())
        .await
        .unwrap();
    assert!(matches!(result, Ok(7)), "{result:?}");
    assert_eq!(*seen.released.lock().unwrap(), [workflow_id]);

    dbos.shutdown().await;
}
