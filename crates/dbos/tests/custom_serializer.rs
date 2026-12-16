//! A custom serializer, against a real database: what it writes, what reads it back, and what
//! happens to its rows when it is added or taken away.

use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;

use serde::{Deserialize, Serialize};
use serde_json::json;

use dbos::{
    Client, ClientConfig, Config, CustomSerializer, DBOS, EngineOnly, Error, Payload, PayloadSlot,
    QueueConflict, QueueOptions, ReadStreamOptions, ScheduleSpec, ScheduledWorkflowInput,
    SerializationFormat, Serializer, SetEventOptions, StartOptions, WorkflowOptions,
};
use dbos_test_support::{TestDatabase, test_database};

const DEADLINE: Duration = Duration::from_secs(60);
const QUEUE: &str = "ledgerq";
const NAME: &str = "backwards_json";

/// JSON, written backwards: text no built-in reader can make sense of, which is what an encrypting
/// serializer's would look like.
#[derive(Debug)]
struct Backwards;

impl CustomSerializer for Backwards {
    fn name(&self) -> &str {
        NAME
    }

    fn serialize(
        &self,
        value: Payload<'_>,
    ) -> Result<String, Box<dyn std::error::Error + Send + Sync>> {
        Ok(serde_json::to_string(&value)?.chars().rev().collect())
    }

    fn deserialize(
        &self,
        text: &str,
        into: PayloadSlot<'_>,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let json: String = text.chars().rev().collect();
        let mut deserializer = serde_json::Deserializer::from_str(&json);
        into.fill(&mut deserializer)?;
        Ok(deserializer.end()?)
    }
}

/// Reads a row [`Backwards`] wrote.
fn forwards<T: serde::de::DeserializeOwned>(text: &str) -> T {
    serde_json::from_str(&text.chars().rev().collect::<String>()).unwrap()
}

/// `u128::MAX` is past what a `serde_json::Value` holds, so it arrives whole only if the
/// serializer sees the real type.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct Ledger {
    account: String,
    cents: u128,
}

fn ledger() -> Ledger {
    Ledger {
        account: "acct-7".to_owned(),
        cents: u128::MAX,
    }
}

#[derive(Debug, PartialEq, thiserror::Error, Serialize, Deserialize)]
#[error("the card was declined after {attempts} attempts")]
struct CardDeclined {
    attempts: u32,
}

fn config(app_name: &str, db: &TestDatabase, serializer: Serializer) -> Config {
    Config {
        migrate: false,
        app_version: Some(format!("{app_name}-1.0.0")),
        serializer,
        ..Config::new(app_name, db.url())
    }
}

async fn client(db: &TestDatabase, serializer: Serializer) -> Client {
    Client::connect(ClientConfig {
        serializer,
        ..ClientConfig::new(db.url())
    })
    .await
    .expect("connect failed")
}

async fn row(db: &TestDatabase, sql: &str, workflow_id: &str) -> (Option<String>, Option<String>) {
    sqlx::query_as(sqlx::AssertSqlSafe(sql.to_owned()))
        .bind(workflow_id)
        .fetch_one(&db.pool().await)
        .await
        .unwrap()
}

/// Every payload a workflow writes goes through the serializer and comes back as it went in: the
/// input a client enqueued, a step's result, an event, a stream value, a message, the result.
#[tokio::test]
async fn every_payload_goes_through_the_custom_serializer() {
    let db = test_database().await;
    let dbos = DBOS::new(config("custom-all", &db, Serializer::custom(Backwards)));
    dbos.register_workflow("ledger", |ledger: Ledger| async move {
        let looked_up = dbos::step("lookup", || {
            let ledger = ledger.clone();
            async move { Ok(ledger) }
        })
        .await?;
        dbos::set_event("ledger", &looked_up).await?;
        dbos::write_stream("ledger", &looked_up).await?;
        dbos::close_stream("ledger").await?;
        let received = dbos::recv::<Ledger, EngineOnly>(None, DEADLINE)
            .await?
            .expect("the message arrives");
        assert_eq!(received, looked_up);
        Ok::<_, Error>(received)
    })
    .unwrap();
    dbos.launch().await.expect("launch failed");
    dbos.register_queue(
        QUEUE,
        QueueOptions::default(),
        QueueConflict::UpdateIfLatestVersion,
    )
    .await
    .unwrap();
    let client = client(&db, Serializer::custom(Backwards)).await;

    let handle = client
        .enqueue::<_, Ledger, EngineOnly>("ledger", QUEUE, ledger())
        .await
        .unwrap();
    let id = handle.workflow_id().to_owned();
    client.send(&id, &ledger()).await.unwrap();
    let result = tokio::time::timeout(DEADLINE, handle.result())
        .await
        .expect("the workflow finishes")
        .unwrap();
    assert_eq!(result, ledger());

    // What the rows hold is the serializer's text, under its name.
    let (input, tag) = row(
        &db,
        r#"SELECT i.inputs, s.serialization FROM "dbos"."workflow_input" i
           JOIN "dbos"."workflow_status" s USING (workflow_uuid) WHERE workflow_uuid = $1"#,
        &id,
    )
    .await;
    assert_eq!(tag.as_deref(), Some(NAME));
    assert_eq!(forwards::<Ledger>(&input.unwrap()), ledger());
    let (output, tag) = row(
        &db,
        r#"SELECT o.output, s.serialization FROM "dbos"."workflow_output" o
           JOIN "dbos"."workflow_status" s USING (workflow_uuid) WHERE workflow_uuid = $1"#,
        &id,
    )
    .await;
    assert_eq!(tag.as_deref(), Some(NAME));
    assert_eq!(forwards::<Ledger>(&output.unwrap()), ledger());
    for sql in [
        r#"SELECT output, serialization FROM "dbos"."operation_outputs"
           WHERE workflow_uuid = $1 AND function_name = 'lookup'"#,
        r#"SELECT value, serialization FROM "dbos"."workflow_events"
           WHERE workflow_uuid = $1 AND key = 'ledger'"#,
        r#"SELECT value, serialization FROM "dbos"."streams"
           WHERE workflow_uuid = $1 AND key = 'ledger' AND "offset" = 0"#,
        r#"SELECT output, serialization FROM "dbos"."operation_outputs"
           WHERE workflow_uuid = $1 AND function_name = 'DBOS.recv'"#,
    ] {
        let (value, tag) = row(&db, sql, &id).await;
        assert_eq!(tag.as_deref(), Some(NAME), "{sql}");
        assert_eq!(forwards::<Ledger>(&value.unwrap()), ledger(), "{sql}");
    }

    // And the reads outside the workflow decode it.
    assert_eq!(
        client
            .get_event::<Ledger>(&id, "ledger", Duration::ZERO)
            .await
            .unwrap(),
        Some(ledger())
    );
    let mut values = client.read_stream::<Ledger>(&id, "ledger", ReadStreamOptions::default());
    assert_eq!(values.next().await.unwrap(), Some(ledger()));
    assert_eq!(values.next().await.unwrap(), None);
    dbos.shutdown().await;
}

/// A management call made from a workflow records its result through the custom serializer, and
/// a replay reads it back through it.
///
/// The listing is the system database's own value, which it hands over as JSON data, so the
/// serializer sees a JSON value here rather than an application type.
#[tokio::test]
async fn a_management_checkpoint_goes_through_the_custom_serializer() {
    let db = test_database().await;
    let dbos = DBOS::new(config(
        "custom-management",
        &db,
        Serializer::custom(Backwards),
    ));
    let lister = dbos
        .register_workflow("lister", {
            let dbos = dbos.clone();
            move |id: String| {
                let dbos = dbos.clone();
                async move {
                    let rows = dbos
                        .list_workflows(&dbos::sysdb::types::WorkflowFilter {
                            workflow_ids: vec![&id],
                            ..Default::default()
                        })
                        .await?;
                    Ok::<Vec<String>, Error>(
                        rows.into_iter()
                            .map(|r| r.status.as_str().to_owned())
                            .collect(),
                    )
                }
            }
        })
        .unwrap();
    dbos.launch().await.expect("launch failed");

    let id = "custom-lister";
    let seen = lister
        .run_with(
            id.to_owned(),
            dbos::RunOptions {
                workflow_id: Some(id),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(seen, ["PENDING"]);

    let (output, tag) = row(
        &db,
        r#"SELECT output, serialization FROM "dbos"."operation_outputs"
           WHERE workflow_uuid = $1 AND function_name = 'DBOS.listWorkflows'"#,
        id,
    )
    .await;
    assert_eq!(tag.as_deref(), Some(NAME));
    let listed: Vec<serde_json::Value> = forwards(&output.unwrap());
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0]["workflow_id"], json!(id));

    // A fork replays the listing from its copy, which a re-run would see as SUCCESS.
    let forked = dbos.fork::<Vec<String>, EngineOnly>(id, 1).await.unwrap();
    assert_eq!(
        tokio::time::timeout(DEADLINE, forked.result())
            .await
            .expect("the fork finishes")
            .unwrap(),
        ["PENDING"]
    );
    dbos.shutdown().await;
}

/// A workflow's error, and a step's, are encoded whole and come back as the application's own type.
#[tokio::test]
async fn an_error_round_trips_through_the_custom_serializer() {
    let db = test_database().await;
    let dbos = DBOS::new(config("custom-error", &db, Serializer::custom(Backwards)));
    let declines = dbos
        .register_workflow("declines", |(): ()| async {
            dbos::step("charge", || async {
                Err::<(), _>(Error::Application(CardDeclined { attempts: 3 }))
            })
            .await
        })
        .unwrap();
    dbos.launch().await.expect("launch failed");

    let handle = declines.start(()).await.unwrap();
    let id = handle.workflow_id().to_owned();
    let error = handle.result().await.unwrap_err();
    assert!(
        matches!(&error, Error::Application(CardDeclined { attempts: 3 })),
        "{error:?}"
    );

    let (error, tag) = row(
        &db,
        r#"SELECT o.error, s.serialization FROM "dbos"."workflow_output" o
           JOIN "dbos"."workflow_status" s USING (workflow_uuid) WHERE workflow_uuid = $1"#,
        &id,
    )
    .await;
    assert_eq!(tag.as_deref(), Some(NAME));
    let error: serde_json::Value = forwards(&error.unwrap());
    assert_eq!(error["Application"]["attempts"], 3, "{error}");
    let (error, tag) = row(
        &db,
        r#"SELECT error, serialization FROM "dbos"."operation_outputs"
           WHERE workflow_uuid = $1 AND function_name = 'charge'"#,
        &id,
    )
    .await;
    assert_eq!(tag.as_deref(), Some(NAME));
    assert!(error.is_some());
    dbos.shutdown().await;
}

/// Asking for a built-in encoding by name still gets it, whatever is configured.
#[tokio::test]
async fn native_and_portable_still_write_the_built_ins() {
    let db = test_database().await;
    let dbos = DBOS::new(config(
        "custom-builtins",
        &db,
        Serializer::custom(Backwards),
    ));
    let native = dbos
        .register_workflow_with(
            "native",
            WorkflowOptions {
                serialization: SerializationFormat::Native,
                ..Default::default()
            },
            |(): ()| async {
                dbos::set_event("inherited", &1).await?;
                dbos::set_event_with(
                    "portable",
                    &2,
                    SetEventOptions {
                        serialization: SerializationFormat::Portable,
                    },
                )
                .await?;
                Ok::<_, Error>(())
            },
        )
        .unwrap();
    dbos.launch().await.expect("launch failed");

    let handle = native.start(()).await.unwrap();
    let id = handle.workflow_id().to_owned();
    handle.result().await.unwrap();

    let tag = |sql: &'static str| {
        let db = &db;
        let id = id.clone();
        async move { row(db, sql, &id).await.1 }
    };
    assert_eq!(
        tag(
            r#"SELECT i.inputs, s.serialization FROM "dbos"."workflow_input" i
           JOIN "dbos"."workflow_status" s USING (workflow_uuid) WHERE workflow_uuid = $1"#
        )
        .await
        .as_deref(),
        Some("rust_serde")
    );
    assert_eq!(
        tag(r#"SELECT value, serialization FROM "dbos"."workflow_events"
               WHERE workflow_uuid = $1 AND key = 'inherited'"#)
        .await
        .as_deref(),
        Some("rust_serde")
    );
    assert_eq!(
        tag(r#"SELECT value, serialization FROM "dbos"."workflow_events"
               WHERE workflow_uuid = $1 AND key = 'portable'"#)
        .await
        .as_deref(),
        Some("portable_json")
    );
    dbos.shutdown().await;
}

/// Adding a serializer leaves the rows written before it readable; taking it away leaves its own
/// rows unreadable, by name, rather than misread.
#[tokio::test]
async fn rows_outlive_a_change_of_serializer() {
    let db = test_database().await;
    let dbos = DBOS::new(config("custom-change", &db, Serializer::RustSerde));
    let echo = dbos
        .register_workflow("echo", |ledger: Ledger| async move {
            dbos::set_event("ledger", &ledger).await?;
            Ok::<_, Error>(ledger)
        })
        .unwrap();
    dbos.launch().await.expect("launch failed");
    let handle = echo.start(ledger()).await.unwrap();
    let before = handle.workflow_id().to_owned();
    handle.result().await.unwrap();
    dbos.shutdown().await;

    let dbos = DBOS::new(config("custom-change", &db, Serializer::custom(Backwards)));
    let echo = dbos
        .register_workflow("echo", |ledger: Ledger| async move {
            dbos::set_event("ledger", &ledger).await?;
            Ok::<_, Error>(ledger)
        })
        .unwrap();
    dbos.launch().await.expect("launch failed");
    let handle = echo.start(ledger()).await.unwrap();
    let after = handle.workflow_id().to_owned();
    handle.result().await.unwrap();
    // The row written before the serializer was added reads as it did.
    assert_eq!(
        dbos.retrieve_workflow::<Ledger, EngineOnly>(&before)
            .unwrap()
            .result()
            .await
            .unwrap(),
        ledger()
    );
    dbos.shutdown().await;

    let without = client(&db, Serializer::RustSerde).await;
    assert_eq!(
        without
            .retrieve_workflow::<Ledger, EngineOnly>(&before)
            .result()
            .await
            .unwrap(),
        ledger()
    );
    let error = without
        .retrieve_workflow::<Ledger, EngineOnly>(&after)
        .result()
        .await
        .unwrap_err();
    assert!(
        matches!(&error, Error::UnknownSerialization { name } if name == NAME),
        "{error:?}"
    );
    let error = without
        .get_event::<Ledger>(&after, "ledger", Duration::ZERO)
        .await
        .unwrap_err();
    assert!(
        matches!(&error, Error::UnknownSerialization { name } if name == NAME),
        "{error:?}"
    );
}

/// A name a reader could not tell from a built-in one, or from no name, or one a text column cannot
/// store, is refused before anything is written.
#[tokio::test]
async fn a_built_in_empty_or_unstorable_name_is_refused() {
    #[derive(Debug)]
    struct Named(&'static str);

    impl CustomSerializer for Named {
        fn name(&self) -> &str {
            self.0
        }

        fn serialize(
            &self,
            _: Payload<'_>,
        ) -> Result<String, Box<dyn std::error::Error + Send + Sync>> {
            unreachable!("never configured")
        }

        fn deserialize(
            &self,
            _: &str,
            _: PayloadSlot<'_>,
        ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
            unreachable!("never configured")
        }
    }

    let db = test_database().await;
    for name in ["rust_serde", "portable_json", "", "with\0nul"] {
        let dbos = DBOS::new(config(
            "custom-refused",
            &db,
            Serializer::custom(Named(name)),
        ));
        let error = dbos.launch().await.unwrap_err();
        assert!(matches!(&error, Error::Config(_)), "{name}: {error:?}");
        let error = Client::connect(ClientConfig {
            serializer: Serializer::custom(Named(name)),
            ..ClientConfig::new(db.url())
        })
        .await
        .unwrap_err();
        assert!(matches!(&error, Error::Config(_)), "{name}: {error:?}");
    }
}

/// A workflow recovered after a crash replays every record it wrote under the serializer — a step,
/// a message, an event read, a stream read, a child's result, and a portable child's error with
/// its code — without running anything a second time.
#[tokio::test]
async fn a_recovered_workflow_replays_what_it_recorded() {
    let db = test_database().await;
    let dbos = DBOS::new(config(
        "custom-recovery",
        &db,
        Serializer::custom(Backwards),
    ));
    let runs = Arc::new(AtomicU32::new(0));
    let reached = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());

    let sealed_child = {
        let runs = Arc::clone(&runs);
        dbos.register_workflow("sealed_child", move |(): ()| {
            runs.fetch_add(1, Ordering::SeqCst);
            async { Ok::<_, Error>(ledger()) }
        })
        .unwrap()
    };
    let portable_child = {
        let runs = Arc::clone(&runs);
        dbos.register_workflow_with(
            "portable_child",
            WorkflowOptions {
                serialization: SerializationFormat::Portable,
                ..Default::default()
            },
            move |(): ()| {
                runs.fetch_add(1, Ordering::SeqCst);
                async {
                    Err::<(), Error>(Error::Portable {
                        name: "CardDeclined".to_owned(),
                        message: "declined".to_owned(),
                        code: Some(json!(7)),
                        data: None,
                    })
                }
            },
        )
        .unwrap()
    };
    let parent = {
        let (runs, reached, release) = (
            Arc::clone(&runs),
            Arc::clone(&reached),
            Arc::clone(&release),
        );
        dbos.register_workflow("parent", move |(): ()| {
            let (runs, reached, release) = (
                Arc::clone(&runs),
                Arc::clone(&reached),
                Arc::clone(&release),
            );
            let (sealed_child, portable_child) = (sealed_child.clone(), portable_child.clone());
            async move {
                let id = dbos::workflow_id().expect("inside a workflow");
                let looked_up = dbos::step("lookup", || {
                    let runs = Arc::clone(&runs);
                    async move {
                        runs.fetch_add(1, Ordering::SeqCst);
                        Ok(ledger())
                    }
                })
                .await?;
                let child = sealed_child.run(()).await?;
                let code = match portable_child.run(()).await {
                    Err(Error::Portable { code, .. }) => code,
                    other => panic!("the portable child's error should arrive portable: {other:?}"),
                };
                let received = dbos::recv::<Ledger, EngineOnly>(None, DEADLINE)
                    .await?
                    .expect("the message arrives");
                dbos::set_event("ledger", &looked_up).await?;
                let event = dbos::get_event::<Ledger, EngineOnly>(&id, "ledger", Duration::ZERO)
                    .await?
                    .expect("the event is set");
                dbos::write_stream("ledger", &looked_up).await?;
                let streamed = dbos::read_stream_value::<Ledger, EngineOnly>(
                    &id,
                    "ledger",
                    0,
                    ReadStreamOptions::default(),
                )
                .await?;
                reached.notify_one();
                release.notified().await;
                assert_eq!([&child, &received, &event, &streamed], [&looked_up; 4]);
                Ok::<_, Error>((looked_up, code))
            }
        })
        .unwrap()
    };
    dbos.launch().await.expect("launch failed");

    let handle = parent.start(()).await.unwrap();
    let id = handle.workflow_id().to_owned();
    client(&db, Serializer::custom(Backwards))
        .await
        .send(&id, &ledger())
        .await
        .unwrap();
    tokio::time::timeout(DEADLINE, reached.notified())
        .await
        .expect("the workflow never reached its gate");
    assert_eq!(
        runs.load(Ordering::SeqCst),
        3,
        "the step and both children ran once"
    );

    // Abandoned at the gate, and recovered by the relaunch: everything before the gate replays.
    dbos.shutdown().await;
    dbos.launch().await.expect("relaunch failed");
    tokio::time::timeout(DEADLINE, reached.notified())
        .await
        .expect("the recovered workflow never reached its gate");
    release.notify_one();

    let (result, code) = tokio::time::timeout(
        DEADLINE,
        dbos.retrieve_workflow::<(Ledger, Option<serde_json::Value>), EngineOnly>(&id)
            .unwrap()
            .result(),
    )
    .await
    .expect("the workflow finishes")
    .unwrap();
    assert_eq!(result, ledger());
    assert_eq!(code, Some(json!(7)));
    assert_eq!(runs.load(Ordering::SeqCst), 3, "nothing ran a second time");
    dbos.shutdown().await;
}

/// A schedule's context is written by the configured serializer, and a scheduled run is called
/// with it. The column carries no tag, so a context written before the serializer was configured
/// is read with it too, and does not decode.
#[tokio::test]
async fn a_schedules_context_goes_through_the_serializer() {
    let db = test_database().await;
    let dbos = DBOS::new(config(
        "custom-schedule",
        &db,
        Serializer::custom(Backwards),
    ));
    let report = dbos
        .register_workflow("report", |input: ScheduledWorkflowInput<Vec<String>>| async move {
            Ok::<_, Error>(input.context)
        })
        .unwrap();
    dbos.launch().await.expect("launch failed");
    let regions = vec!["emea".to_owned(), "apac".to_owned()];
    let far = "0 0 1 1 *";

    dbos.create_schedule(&ScheduleSpec::new("sealed", &report, far, &regions).unwrap())
        .await
        .unwrap();
    // Written by a process without the serializer, as a schedule from before it was configured.
    client(&db, Serializer::RustSerde)
        .await
        .create_schedule(&ScheduleSpec::new("plain", &report, far, &regions).unwrap())
        .await
        .unwrap();

    let stored = |name: &'static str| {
        let db = &db;
        async move {
            sqlx::query_scalar::<_, String>(
                r#"SELECT context FROM "dbos"."workflow_schedules" WHERE schedule_name = $1"#,
            )
            .bind(name)
            .fetch_one(&db.pool().await)
            .await
            .unwrap()
        }
    };
    assert_eq!(forwards::<Vec<String>>(&stored("sealed").await), regions);
    assert_eq!(stored("plain").await, r#"["emea","apac"]"#);

    let schedule = dbos
        .get_schedule("sealed")
        .await
        .unwrap()
        .expect("it exists");
    assert_eq!(schedule.decode_context::<Vec<String>>().unwrap(), regions);
    let run = dbos
        .trigger_schedule::<Vec<String>, EngineOnly>("sealed")
        .await
        .unwrap();
    let ran = tokio::time::timeout(DEADLINE, run.result())
        .await
        .expect("the run finishes")
        .unwrap();
    assert_eq!(ran, regions);

    // The plain context is read with the custom serializer, which cannot make sense of it.
    let plain = dbos
        .get_schedule("plain")
        .await
        .unwrap()
        .expect("it exists");
    let err = plain.decode_context::<Vec<String>>().unwrap_err();
    assert!(matches!(&err, Error::Deserialization { .. }), "{err}");
    let err = dbos
        .trigger_schedule::<Vec<String>, EngineOnly>("plain")
        .await
        .unwrap_err();
    assert!(matches!(&err, Error::Deserialization { .. }), "{err}");

    // Without the serializer, its own context cannot be read.
    let without = client(&db, Serializer::RustSerde).await;
    let schedule = without
        .get_schedule("sealed")
        .await
        .unwrap()
        .expect("it exists");
    assert!(schedule.decode_context::<Vec<String>>().is_err());
    dbos.shutdown().await;
}

/// MessagePack, as hex: a format that is not human-readable, in which serde types such as
/// `Ipv4Addr` take a different shape than in JSON.
#[derive(Debug)]
struct MessagePack;

impl CustomSerializer for MessagePack {
    fn name(&self) -> &str {
        "msgpack_hex"
    }

    fn serialize(
        &self,
        value: Payload<'_>,
    ) -> Result<String, Box<dyn std::error::Error + Send + Sync>> {
        let bytes = rmp_serde::to_vec(&value)?;
        Ok(bytes.iter().map(|byte| format!("{byte:02x}")).collect())
    }

    fn deserialize(
        &self,
        text: &str,
        into: PayloadSlot<'_>,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let bytes = (0..text.len())
            .step_by(2)
            .map(|at| u8::from_str_radix(&text[at..at + 2], 16))
            .collect::<Result<Vec<u8>, _>>()?;
        into.fill(&mut rmp_serde::Deserializer::new(bytes.as_slice()))
    }
}

/// A context whose type serializes differently in a binary format reads back as itself, both
/// listed and in the run a tick starts.
#[tokio::test]
async fn a_schedules_context_survives_a_format_that_is_not_human_readable() {
    let db = test_database().await;
    let dbos = DBOS::new(config(
        "binary-schedule",
        &db,
        Serializer::custom(MessagePack),
    ));
    let ping = dbos
        .register_workflow(
            "ping",
            |input: ScheduledWorkflowInput<std::net::Ipv4Addr>| async move {
                Ok::<_, Error>(input.context)
            },
        )
        .unwrap();
    dbos.launch().await.expect("launch failed");
    let address = std::net::Ipv4Addr::new(10, 0, 0, 1);

    dbos.create_schedule(&ScheduleSpec::new("ping", &ping, "0 0 1 1 *", &address).unwrap())
        .await
        .unwrap();
    let schedule = dbos.get_schedule("ping").await.unwrap().expect("it exists");
    assert_eq!(
        schedule.decode_context::<std::net::Ipv4Addr>().unwrap(),
        address
    );

    let run = dbos
        .trigger_schedule::<std::net::Ipv4Addr, EngineOnly>("ping")
        .await
        .unwrap();
    let ran = tokio::time::timeout(DEADLINE, run.result())
        .await
        .expect("the run finishes")
        .unwrap();
    assert_eq!(ran, address);
    dbos.shutdown().await;
}

/// The one value [`Picky`] will not write.
const FORBIDDEN: &str = "forbidden";

/// [`Backwards`], except that it refuses the string [`FORBIDDEN`]: a serializer that fails on one
/// value and writes every other, errors included.
#[derive(Debug)]
struct Picky;

impl CustomSerializer for Picky {
    fn name(&self) -> &str {
        NAME
    }

    fn serialize(
        &self,
        value: Payload<'_>,
    ) -> Result<String, Box<dyn std::error::Error + Send + Sync>> {
        let json = serde_json::to_string(&value)?;
        if json == serde_json::to_string(FORBIDDEN)? {
            return Err(format!("{FORBIDDEN} is not to be written").into());
        }
        Ok(json.chars().rev().collect())
    }

    fn deserialize(
        &self,
        text: &str,
        into: PayloadSlot<'_>,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        Backwards.deserialize(text, into)
    }
}

/// **A result the custom serializer refuses is the workflow's error**, written by that serializer:
/// the row ends ERROR, and the caller and a replay of the same id read back the refusal without the
/// body running again.
#[tokio::test]
async fn a_result_the_custom_serializer_refuses_is_recorded_as_the_workflows_error() {
    let db = test_database().await;
    let dbos = DBOS::new(config("custom-refuses", &db, Serializer::custom(Picky)));
    let runs = Arc::new(AtomicU32::new(0));
    let forbidden = dbos
        .register_workflow("forbidden", {
            let runs = Arc::clone(&runs);
            move |(): ()| {
                runs.fetch_add(1, Ordering::SeqCst);
                async { Ok::<_, Error>(FORBIDDEN.to_owned()) }
            }
        })
        .unwrap();
    dbos.launch().await.expect("launch failed");

    let refused = |error: &Error| {
        matches!(
            error,
            Error::Serialization { what, message, .. }
                if what == "result" && message == "forbidden is not to be written"
        )
    };

    let handle = forbidden.start(()).await.unwrap();
    let id = handle.workflow_id().to_owned();
    let error = tokio::time::timeout(DEADLINE, handle.result())
        .await
        .expect("the workflow finishes")
        .unwrap_err();
    assert!(refused(&error), "{error:?}");

    let (status, tag) = row(
        &db,
        r#"SELECT status, serialization FROM "dbos"."workflow_status" WHERE workflow_uuid = $1"#,
        &id,
    )
    .await;
    assert_eq!(status.as_deref(), Some("ERROR"));
    assert_eq!(tag.as_deref(), Some(NAME));

    let replayed = forbidden
        .start_with(
            (),
            StartOptions {
                workflow_id: Some(&id),
                ..Default::default()
            },
        )
        .await
        .expect("the replay's start failed")
        .result()
        .await
        .unwrap_err();
    assert!(refused(&replayed), "{replayed:?}");
    assert_eq!(runs.load(Ordering::SeqCst), 1, "the body ran again");
    dbos.shutdown().await;
}

/// [`Backwards`], except that it panics on [`FORBIDDEN`] holding a lock, and so on every value after
/// that: the lock is poisoned.
#[derive(Debug, Default)]
struct Poisoned(std::sync::Mutex<()>);

impl CustomSerializer for Poisoned {
    fn name(&self) -> &str {
        NAME
    }

    fn serialize(
        &self,
        value: Payload<'_>,
    ) -> Result<String, Box<dyn std::error::Error + Send + Sync>> {
        let _key = self.0.lock().unwrap();
        let json = serde_json::to_string(&value)?;
        assert_ne!(json, serde_json::to_string(FORBIDDEN)?);
        Ok(json.chars().rev().collect())
    }

    fn deserialize(
        &self,
        text: &str,
        into: PayloadSlot<'_>,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        Backwards.deserialize(text, into)
    }
}

/// **A custom serializer that panics has refused the value**, so the workflow ends `ERROR` even when
/// it panics on the error recorded in the result's place: the row holds the fixed marker, and the
/// body does not run again.
#[tokio::test]
async fn a_custom_serializer_that_panics_still_ends_the_workflow() {
    let db = test_database().await;
    let dbos = DBOS::new(config(
        "custom-panics",
        &db,
        Serializer::custom(Poisoned::default()),
    ));
    let runs = Arc::new(AtomicU32::new(0));
    let forbidden = dbos
        .register_workflow("forbidden", {
            let runs = Arc::clone(&runs);
            move |(): ()| {
                runs.fetch_add(1, Ordering::SeqCst);
                async { Ok::<_, Error>(FORBIDDEN.to_owned()) }
            }
        })
        .unwrap();
    dbos.launch().await.expect("launch failed");

    let handle = forbidden.start(()).await.unwrap();
    let id = handle.workflow_id().to_owned();
    let error = tokio::time::timeout(DEADLINE, handle.result())
        .await
        .expect("the workflow finishes")
        .unwrap_err();
    // The marker is no text of the serializer's, so it reads back as an error that doesn't decode.
    assert!(
        matches!(&error, Error::Deserialization { what, .. } if what == "error"),
        "{error:?}"
    );
    let (status, _) = row(
        &db,
        r#"SELECT status, serialization FROM "dbos"."workflow_status" WHERE workflow_uuid = $1"#,
        &id,
    )
    .await;
    assert_eq!(status.as_deref(), Some("ERROR"));
    let executor = dbos.executor_id().unwrap();
    let recovered = dbos.recover_workflows(&[executor.as_str()]).await.unwrap();
    assert!(recovered.is_empty(), "{recovered:?}");
    assert_eq!(runs.load(Ordering::SeqCst), 1, "the body ran again");
    dbos.shutdown().await;
}

/// **A step result the custom serializer refuses is the step's error**, written by that serializer
/// under the step's id; a fork past the step reads the refusal back without entering its body.
#[tokio::test]
async fn a_step_result_the_custom_serializer_refuses_is_recorded_as_the_steps_error() {
    let db = test_database().await;
    let dbos = DBOS::new(config(
        "custom-refuses-step",
        &db,
        Serializer::custom(Picky),
    ));
    let runs = Arc::new(AtomicU32::new(0));
    let workflow = dbos
        .register_workflow("handles_it", {
            let runs = Arc::clone(&runs);
            move |(): ()| {
                let runs = Arc::clone(&runs);
                async move {
                    let refused = dbos::step("forbidden", || {
                        let runs = Arc::clone(&runs);
                        async move {
                            runs.fetch_add(1, Ordering::SeqCst);
                            Ok::<_, Error>(FORBIDDEN.to_owned())
                        }
                    })
                    .await;
                    match refused {
                        Err(Error::Serialization { what, message, .. }) => {
                            Ok::<_, Error>((what.into_owned(), message))
                        }
                        other => Err(Error::Config(format!("not refused: {other:?}"))),
                    }
                }
            }
        })
        .unwrap();
    dbos.launch().await.expect("launch failed");

    let handle = workflow.start(()).await.unwrap();
    let id = handle.workflow_id().to_owned();
    let first = tokio::time::timeout(DEADLINE, handle.result())
        .await
        .expect("the workflow finishes")
        .expect("the workflow failed");
    assert_eq!(
        first,
        (
            "step result".to_owned(),
            "forbidden is not to be written".to_owned()
        )
    );

    let (error, tag) = row(
        &db,
        r#"SELECT error, serialization FROM "dbos"."operation_outputs"
           WHERE workflow_uuid = $1 AND function_id = 0"#,
        &id,
    )
    .await;
    assert!(
        error.is_some(),
        "the refusal is recorded as the step's error"
    );
    assert_eq!(tag.as_deref(), Some(NAME));

    let forked = dbos
        .fork::<(String, String), EngineOnly>(&id, 1)
        .await
        .expect("fork failed");
    let replayed = forked.result().await.expect("the fork failed");
    assert_eq!(replayed, first, "the replay took a different branch");
    assert_eq!(runs.load(Ordering::SeqCst), 1, "the step ran again");
    dbos.shutdown().await;
}

/// [`Backwards`], except that it refuses every JSON object, which every error is natively — the
/// error itself and the stand-in offered for it alike — while a workflow's `()` input and its
/// tuple result still write.
#[derive(Debug)]
struct NoErrors;

impl CustomSerializer for NoErrors {
    fn name(&self) -> &str {
        NAME
    }

    fn serialize(
        &self,
        value: Payload<'_>,
    ) -> Result<String, Box<dyn std::error::Error + Send + Sync>> {
        let json = serde_json::to_string(&value)?;
        if json.starts_with('{') {
            return Err("no objects".into());
        }
        Ok(json.chars().rev().collect())
    }

    fn deserialize(
        &self,
        text: &str,
        into: PayloadSlot<'_>,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        Backwards.deserialize(text, into)
    }
}

/// **A step error the custom serializer refuses, stand-in and all, records a fixed marker**, so
/// the step's position still ends without anything of the error stored unencoded. The body is
/// handed what a replay reads back from the marker — an error that does not decode — on its first
/// run too, and a fork past the step takes the same branch without entering its body.
#[tokio::test]
async fn a_step_error_the_custom_serializer_refuses_records_a_fixed_marker() {
    let db = test_database().await;
    let dbos = DBOS::new(config(
        "custom-refuses-errors",
        &db,
        Serializer::custom(NoErrors),
    ));
    let runs = Arc::new(AtomicU32::new(0));
    let workflow = dbos
        .register_workflow("handles_it", {
            let runs = Arc::clone(&runs);
            move |(): ()| {
                let runs = Arc::clone(&runs);
                async move {
                    let refused = dbos::step("declined", || {
                        let runs = Arc::clone(&runs);
                        async move {
                            runs.fetch_add(1, Ordering::SeqCst);
                            Err::<(), _>(Error::Application(CardDeclined { attempts: 3 }))
                        }
                    })
                    .await;
                    match refused {
                        Err(Error::Deserialization { what, .. }) => {
                            Ok::<_, Error>(("Deserialization".to_owned(), what.into_owned()))
                        }
                        other => Err(Error::Config(format!("not the marker: {other:?}"))),
                    }
                }
            }
        })
        .unwrap();
    dbos.launch().await.expect("launch failed");

    let handle = workflow.start(()).await.unwrap();
    let id = handle.workflow_id().to_owned();
    let first = tokio::time::timeout(DEADLINE, handle.result())
        .await
        .expect("the workflow finishes")
        .expect("the workflow failed");
    assert_eq!(first, ("Deserialization".to_owned(), "error".to_owned()));

    let (error, tag) = row(
        &db,
        r#"SELECT error, serialization FROM "dbos"."operation_outputs"
           WHERE workflow_uuid = $1 AND function_id = 0"#,
        &id,
    )
    .await;
    // Fixed text: nothing of the error reaches the column.
    assert_eq!(
        error.as_deref(),
        Some("the error could not be encoded by its serializer")
    );
    assert_eq!(tag.as_deref(), Some(NAME));

    let forked = dbos
        .fork::<(String, String), EngineOnly>(&id, 1)
        .await
        .expect("fork failed");
    let replayed = forked.result().await.expect("the fork failed");
    assert_eq!(replayed, first, "the replay took a different branch");
    assert_eq!(runs.load(Ordering::SeqCst), 1, "the step ran again");
    dbos.shutdown().await;
}

const WRITTEN_WITH_NUL: &str = "nul";

/// [`Backwards`], except that it writes the string [`WRITTEN_WITH_NUL`] with a NUL byte in it: text the
/// serializer produces without complaint, and that PostgreSQL refuses to store in a text column.
#[derive(Debug)]
struct WritesNul;

impl CustomSerializer for WritesNul {
    fn name(&self) -> &str {
        NAME
    }

    fn serialize(
        &self,
        value: Payload<'_>,
    ) -> Result<String, Box<dyn std::error::Error + Send + Sync>> {
        let json = serde_json::to_string(&value)?;
        if json == serde_json::to_string(WRITTEN_WITH_NUL)? {
            return Ok(format!("\0{}", json.chars().rev().collect::<String>()));
        }
        Ok(json.chars().rev().collect())
    }

    fn deserialize(
        &self,
        text: &str,
        into: PayloadSlot<'_>,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        Backwards.deserialize(text, into)
    }
}

/// Whether `error` is the refusal of a NUL byte in what the serializer wrote for `what`.
fn refused_for_nul(error: &Error, expected: &str) -> bool {
    matches!(
        error,
        Error::Serialization { what, message, .. }
            if what == expected && message.contains("NUL")
    )
}

/// **A result whose encoding holds a NUL byte is the workflow's error**, as a result the serializer
/// refuses is: the database cannot store it, so the row ends ERROR with the refusal rather than
/// staying PENDING for recovery to run the body again, and a replay reads the refusal back.
#[tokio::test]
async fn a_result_encoded_with_a_nul_byte_is_recorded_as_the_workflows_error() {
    let db = test_database().await;
    let dbos = DBOS::new(config("custom-nul", &db, Serializer::custom(WritesNul)));
    let runs = Arc::new(AtomicU32::new(0));
    let nul = dbos
        .register_workflow("nul", {
            let runs = Arc::clone(&runs);
            move |(): ()| {
                runs.fetch_add(1, Ordering::SeqCst);
                async { Ok::<_, Error>(WRITTEN_WITH_NUL.to_owned()) }
            }
        })
        .unwrap();
    dbos.launch().await.expect("launch failed");

    let handle = nul.start(()).await.unwrap();
    let id = handle.workflow_id().to_owned();
    let error = tokio::time::timeout(DEADLINE, handle.result())
        .await
        .expect("the workflow finishes")
        .unwrap_err();
    assert!(refused_for_nul(&error, "result"), "{error:?}");

    let (status, tag) = row(
        &db,
        r#"SELECT status, serialization FROM "dbos"."workflow_status" WHERE workflow_uuid = $1"#,
        &id,
    )
    .await;
    assert_eq!(status.as_deref(), Some("ERROR"));
    assert_eq!(tag.as_deref(), Some(NAME));

    let replayed = nul
        .start_with(
            (),
            StartOptions {
                workflow_id: Some(&id),
                ..Default::default()
            },
        )
        .await
        .expect("the replay's start failed")
        .result()
        .await
        .unwrap_err();
    assert!(refused_for_nul(&replayed, "result"), "{replayed:?}");
    assert_eq!(runs.load(Ordering::SeqCst), 1, "the body ran again");
    dbos.shutdown().await;
}

/// **A step result whose encoding holds a NUL byte is the step's error**, recorded under the step's
/// id, rather than a failed write that leaves the workflow for recovery to run again.
#[tokio::test]
async fn a_step_result_encoded_with_a_nul_byte_is_recorded_as_the_steps_error() {
    let db = test_database().await;
    let dbos = DBOS::new(config(
        "custom-nul-step",
        &db,
        Serializer::custom(WritesNul),
    ));
    let runs = Arc::new(AtomicU32::new(0));
    let workflow = dbos
        .register_workflow("handles_it", {
            let runs = Arc::clone(&runs);
            move |(): ()| {
                let runs = Arc::clone(&runs);
                async move {
                    let refused = dbos::step("nul", || {
                        let runs = Arc::clone(&runs);
                        async move {
                            runs.fetch_add(1, Ordering::SeqCst);
                            Ok::<_, Error>(WRITTEN_WITH_NUL.to_owned())
                        }
                    })
                    .await;
                    match refused {
                        Err(error) if refused_for_nul(&error, "step result") => {
                            Ok::<_, Error>("refused".to_owned())
                        }
                        other => Err(Error::Config(format!("not refused: {other:?}"))),
                    }
                }
            }
        })
        .unwrap();
    dbos.launch().await.expect("launch failed");

    let handle = workflow.start(()).await.unwrap();
    let id = handle.workflow_id().to_owned();
    let first = tokio::time::timeout(DEADLINE, handle.result())
        .await
        .expect("the workflow finishes")
        .expect("the workflow failed");
    assert_eq!(first, "refused");

    let (error, tag) = row(
        &db,
        r#"SELECT error, serialization FROM "dbos"."operation_outputs"
           WHERE workflow_uuid = $1 AND function_id = 0"#,
        &id,
    )
    .await;
    assert!(
        error.is_some(),
        "the refusal is recorded as the step's error"
    );
    assert_eq!(tag.as_deref(), Some(NAME));

    let forked = dbos
        .fork::<String, EngineOnly>(&id, 1)
        .await
        .expect("fork failed");
    let replayed = forked.result().await.expect("the fork failed");
    assert_eq!(replayed, first, "the replay took a different branch");
    assert_eq!(runs.load(Ordering::SeqCst), 1, "the step ran again");
    dbos.shutdown().await;
}

/// [`Backwards`], except that it refuses a system database's backend failure: a serializer that
/// cannot write the error an await's poll failed with, and writes the stand-in offered for it.
#[derive(Debug)]
struct RefusesBackendFailures;

impl CustomSerializer for RefusesBackendFailures {
    fn name(&self) -> &str {
        NAME
    }

    fn serialize(
        &self,
        value: Payload<'_>,
    ) -> Result<String, Box<dyn std::error::Error + Send + Sync>> {
        let json = serde_json::to_string(&value)?;
        if json.starts_with(r#"{"SystemDatabase":{"Backend""#) {
            return Err("a backend failure is not to be written".into());
        }
        Ok(json.chars().rev().collect())
    }

    fn deserialize(
        &self,
        text: &str,
        into: PayloadSlot<'_>,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        Backwards.deserialize(text, into)
    }
}

/// **An await's failure the custom serializer refuses is answered with the stand-in recorded for
/// it**, on the first run as on a replay, so a parent that handles it takes the same branch both
/// times.
#[tokio::test]
async fn an_await_failure_the_custom_serializer_refuses_answers_with_its_stand_in() {
    use dbos::__test_hooks::{fail_once, points};
    use dbos::sysdb::{BackendError, BackendErrorKind};

    let db = test_database().await;
    let dbos = DBOS::new(config(
        "custom-refuses-await",
        &db,
        Serializer::custom(RefusesBackendFailures),
    ));
    // Never started, so only the injected failure ends the wait.
    let awaited = format!("never-started-{}", uuid::Uuid::new_v4());
    let parent = dbos
        .register_workflow("handles_it", {
            let awaited = awaited.clone();
            move |(): ()| {
                let awaited = awaited.clone();
                async move {
                    let polled = dbos::retrieve_workflow::<u32, EngineOnly>(&awaited)?
                        .result()
                        .await;
                    match polled {
                        Err(Error::Serialization { what, .. }) => Ok::<_, Error>(what.into_owned()),
                        other => Err(Error::Config(format!("not the stand-in: {other:?}"))),
                    }
                }
            }
        })
        .unwrap();
    dbos.launch().await.expect("launch failed");

    let failing = fail_once(
        points::AWAIT_WORKFLOW_RESULT,
        &awaited,
        dbos::sysdb::Error::Backend(BackendError {
            message: "injected: canceling statement due to statement timeout".to_owned(),
            sqlstate: Some("57014".to_owned()),
            kind: BackendErrorKind::Permanent,
        }),
    );
    let handle = parent.start(()).await.unwrap();
    let id = handle.workflow_id().to_owned();
    let first = tokio::time::timeout(DEADLINE, handle.result())
        .await
        .expect("the workflow finishes")
        .expect("the workflow failed");
    assert_eq!(failing.fired(), 1);
    assert_eq!(first, "error");

    // The awaited workflow never exists, so a replay that waited again would wait forever.
    let forked = dbos
        .fork::<String, EngineOnly>(&id, 1)
        .await
        .expect("fork failed");
    let replayed = tokio::time::timeout(Duration::from_secs(10), forked.result())
        .await
        .expect("the replay waited again")
        .expect("the fork failed");
    assert_eq!(replayed, first, "the replay took a different branch");
    dbos.shutdown().await;
}

/// [`Backwards`], except that it refuses any payload whose JSON holds `needle`: a serializer that
/// fails on one shape of value and writes every other, errors included.
#[derive(Debug)]
struct Refuses(&'static str);

impl CustomSerializer for Refuses {
    fn name(&self) -> &str {
        NAME
    }

    fn serialize(
        &self,
        value: Payload<'_>,
    ) -> Result<String, Box<dyn std::error::Error + Send + Sync>> {
        let json = serde_json::to_string(&value)?;
        if json.contains(self.0) {
            return Err(format!("{} is not to be written", self.0).into());
        }
        Ok(json.chars().rev().collect())
    }

    fn deserialize(
        &self,
        text: &str,
        into: PayloadSlot<'_>,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        Backwards.deserialize(text, into)
    }
}

/// **A management call's result the custom serializer refuses is the call's recorded error**, so
/// a workflow that handles it takes the same branch on a replay. Here the serializer refuses a
/// listing that shows a workflow `PENDING`; a replay that listed again would find the workflow
/// finished, a listing the serializer accepts.
#[tokio::test]
async fn a_management_result_the_custom_serializer_refuses_is_recorded_as_its_error() {
    let db = test_database().await;
    let dbos = DBOS::new(config(
        "custom-refuses-listing",
        &db,
        Serializer::custom(Refuses("\"PENDING\"")),
    ));
    let lister = dbos
        .register_workflow("lister", {
            let dbos = dbos.clone();
            move |id: String| {
                let dbos = dbos.clone();
                async move {
                    let listed = dbos
                        .list_workflows(&dbos::sysdb::types::WorkflowFilter {
                            workflow_ids: vec![&id],
                            ..Default::default()
                        })
                        .await;
                    Ok::<String, Error>(match listed {
                        Ok(rows) => format!("listed {}", rows[0].status.as_str()),
                        Err(error) => format!("refused: {error}"),
                    })
                }
            }
        })
        .unwrap();
    dbos.launch().await.expect("launch failed");

    let id = format!("custom-refused-lister-{}", uuid::Uuid::new_v4());
    let first = lister
        .run_with(
            id.clone(),
            dbos::RunOptions {
                workflow_id: Some(&id),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert!(first.starts_with("refused: "), "{first}");
    assert!(
        first.contains("\"PENDING\" is not to be written"),
        "{first}"
    );

    let (error, tag) = row(
        &db,
        r#"SELECT error, serialization FROM "dbos"."operation_outputs"
           WHERE workflow_uuid = $1 AND function_name = 'DBOS.listWorkflows'"#,
        &id,
    )
    .await;
    assert!(
        error.is_some(),
        "the refusal is recorded as the call's error"
    );
    assert_eq!(tag.as_deref(), Some(NAME));

    let forked = dbos.fork::<String, EngineOnly>(&id, 1).await.unwrap();
    let replayed = tokio::time::timeout(DEADLINE, forked.result())
        .await
        .expect("the fork finishes")
        .unwrap();
    assert_eq!(replayed, first, "the replay took a different branch");
    dbos.shutdown().await;
}

/// **A stream read's timeout the custom serializer refuses is recorded as a stand-in**, and the
/// read answers with what a replay reads back from it. The stream gets a value after the read
/// times out, so a replay that read again would find it.
#[tokio::test]
async fn a_stream_timeout_the_custom_serializer_refuses_is_recorded_as_a_stand_in() {
    let db = test_database().await;
    let dbos = DBOS::new(config(
        "custom-refuses-timeout",
        &db,
        Serializer::custom(Refuses("\"StreamTimeout\"")),
    ));
    let writer = dbos
        .register_workflow("writer", |(): ()| async move {
            let _go: Option<String> = dbos::recv(None, DEADLINE).await?;
            dbos::write_stream::<_, EngineOnly>("k", &"value".to_owned()).await?;
            Ok::<(), Error>(())
        })
        .unwrap();
    let reader = dbos
        .register_workflow("reader", |writer: String| async move {
            let read = dbos::read_stream_value::<String, EngineOnly>(
                &writer,
                "k",
                0,
                ReadStreamOptions {
                    timeout: Some(Duration::from_millis(300)),
                    ..Default::default()
                },
            )
            .await;
            Ok::<String, Error>(match read {
                Ok(value) => format!("read {value}"),
                Err(error) => format!("failed: {error}"),
            })
        })
        .unwrap();
    dbos.launch().await.expect("launch failed");

    let writing = writer.start(()).await.unwrap();
    let writer_id = writing.workflow_id().to_owned();
    let id = format!("custom-refused-reader-{}", uuid::Uuid::new_v4());
    let first = reader
        .run_with(
            writer_id.clone(),
            dbos::RunOptions {
                workflow_id: Some(&id),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert!(first.starts_with("failed: "), "{first}");
    assert!(first.contains("the error was:"), "a stand-in: {first}");

    dbos.send(&writer_id, &"go").await.unwrap();
    tokio::time::timeout(DEADLINE, writing.result())
        .await
        .expect("the writer finishes")
        .unwrap();

    let forked = dbos.fork::<String, EngineOnly>(&id, 1).await.unwrap();
    let replayed = tokio::time::timeout(DEADLINE, forked.result())
        .await
        .expect("the fork finishes")
        .unwrap();
    assert_eq!(replayed, first, "the replay took a different branch");
    dbos.shutdown().await;
}
