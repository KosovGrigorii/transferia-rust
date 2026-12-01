#![allow(
    clippy::expect_used,
    clippy::panic,
    clippy::unwrap_used,
    reason = "test assertions intentionally fail fast"
)]

use std::sync::Arc;
use std::time::Duration;

use arrow::array::{
    Array as _, ArrayRef, BinaryArray, BooleanArray, Date32Array, Float64Array, Int64Array,
    Int8Array, StringArray, TimestampMicrosecondArray, UInt32Array,
};
use arrow::datatypes::{DataType, Field, Schema, TimeUnit};
use arrow::record_batch::RecordBatch;
use testcontainers::core::{IntoContainerPort as _, WaitFor};
use testcontainers::runners::AsyncRunner as _;
use testcontainers::{GenericImage, ImageExt as _};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;
use transferia_connector_postgres::metrics::{MetricsRegistry, SinkCounters};
use transferia_connector_postgres::postgres::{PostgresSinkConnector, PostgresSourceConnector};
use transferia_core::data::message::SourceBatch;
use transferia_core::data::schema::{DatasetSchema, SchemaColumn};
use transferia_core::data::system_columns::SystemColumns;
use transferia_core::delivery::{
    DatasetRole, DeliveryDiscovery, DeliveryDiscoveryRequest, DiscoveredDataset, SchemaOrigin,
    SourceTopology,
};
use transferia_core::memory::PipelineMemory;
use transferia_core::sink::{Delivery, DeliveryId, DeliveryMeta, SinkBatch, SinkEvent, SinkIo};
use transferia_core::source::Source as _;
use transferia_registry::{
    SinkBuildContext, SinkConnector as _, SinkPrepare, SourceBuildContext, SourceConnector as _,
    SourceDiscoveryContext,
};

const POSTGRES_IMAGE: &str = "postgres";
const POSTGRES_TAG: &str = "17.6-bookworm";

#[tokio::test]
async fn native_table_preview_is_bounded_lossless_and_read_only() -> anyhow::Result<()> {
    let postgres = GenericImage::new(POSTGRES_IMAGE, POSTGRES_TAG)
        .with_exposed_port(5_432.tcp())
        .with_wait_for(WaitFor::message_on_stderr(
            "database system is ready to accept connections",
        ))
        .with_env_var("POSTGRES_PASSWORD", "test")
        .with_env_var("POSTGRES_DB", "transferia")
        .start()
        .await?;
    let host = reachable_host(&postgres.get_host().await?);
    let port = postgres.get_host_port_ipv4(5_432.tcp()).await?;
    let client = connect_with_retry(&format!(
        "host={host} port={port} user=postgres password=test dbname=transferia"
    ))
    .await?;
    client.batch_execute(r#"
        CREATE SCHEMA "sample""schema";
        CREATE TABLE "sample""schema"."events""quoted" (id bigint, at timestamptz(6), payload bytea);
        INSERT INTO "sample""schema"."events""quoted"
          SELECT 9007199254740993, '2024-01-01 00:00:00.123456+00'::timestamptz, decode('00ff', 'hex') FROM generate_series(1,3);
        CREATE TABLE sample_audit (id bigint);
        CREATE TABLE "sample""schema".wide_sample (payload bytea);
        INSERT INTO "sample""schema".wide_sample VALUES (decode(repeat('ff', 65536), 'hex'));
        CREATE FUNCTION sample_mutation() RETURNS bigint LANGUAGE plpgsql SECURITY DEFINER AS $$
          BEGIN INSERT INTO sample_audit VALUES (1); RETURN 1; END $$;
        CREATE VIEW "sample""schema".write_attempt AS SELECT sample_mutation() AS id;
        CREATE FUNCTION sample_slow_value() RETURNS bigint LANGUAGE plpgsql AS $$
          BEGIN PERFORM pg_sleep(10); RETURN 1; END $$;
        CREATE VIEW "sample""schema".slow_sample AS SELECT sample_slow_value() AS id;
        CREATE USER sample_reader PASSWORD 'read-only-test';
        GRANT USAGE ON SCHEMA "sample""schema" TO sample_reader;
        GRANT SELECT ON ALL TABLES IN SCHEMA "sample""schema" TO sample_reader;
    "#).await?;
    let mut builder = transferia_registry::RegistryBuilder::new();
    transferia_connector_postgres::register(&mut builder, &Arc::new(MetricsRegistry::new()))?;
    let registry = builder.build();
    let config = serde_yaml::to_value(serde_json::json!({
        "host": host, "port": port, "database": "transferia", "username": "sample_reader", "password": "read-only-test",
        "trusted_plaintext": true, "tables": {"type":"all"}
    }))?;
    let checked = registry
        .check_connection(
            "postgres",
            transferia_registry::EndpointRole::Source,
            config.clone(),
        )
        .await?;
    assert!(matches!(
        checked.status,
        transferia_registry::ConnectionCheckStatus::Verified
    ));
    assert!(
        checked.tables.is_none(),
        "Check connection must not enumerate tables"
    );
    let source = registry.build_source("postgres", config.clone())?;
    let metadata = source
        .metadata_reader(transferia_delivery_contracts::DeliveryType::Batch)?
        .expect("database source supports metadata");
    let tables = metadata.list_tables(CancellationToken::new()).await?;
    assert!(tables.contains(&transferia_registry::TableIdentity {
        namespace: "sample\"schema".into(),
        name: "events\"quoted".into(),
    }));
    let sample = registry
        .sample_source_table(
            "postgres",
            config.clone(),
            transferia_registry::TableIdentity {
                namespace: "sample\"schema".into(),
                name: "events\"quoted".into(),
            },
            transferia_registry::TableSampleLimits {
                row_limit: 1,
                max_bytes: 1024 * 1024,
                timeout_ms: 30_000,
            },
            CancellationToken::new(),
        )
        .await?;
    assert_eq!(sample.namespace.as_deref(), Some("sample\"schema"));
    assert_eq!(sample.table.as_ref(), "events\"quoted");
    assert_eq!(sample.batch.num_rows(), 1);
    assert_eq!(sample.batch.num_columns(), 3);
    assert_eq!(
        sample
            .batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(0),
        9_007_199_254_740_993
    );
    assert_eq!(
        sample
            .batch
            .column(1)
            .as_any()
            .downcast_ref::<TimestampMicrosecondArray>()
            .unwrap()
            .value(0),
        1_704_067_200_123_456
    );
    assert_eq!(
        sample
            .batch
            .column(2)
            .as_any()
            .downcast_ref::<BinaryArray>()
            .unwrap()
            .value(0),
        &[0, 255]
    );
    assert_eq!(
        client
            .query_one("SELECT count(*) FROM pg_replication_slots", &[])
            .await?
            .get::<_, i64>(0),
        0
    );
    let error = registry
        .sample_source_table(
            "postgres",
            config.clone(),
            transferia_registry::TableIdentity {
                namespace: "sample\"schema".into(),
                name: "write_attempt".into(),
            },
            transferia_registry::TableSampleLimits {
                row_limit: 1,
                max_bytes: 1024 * 1024,
                timeout_ms: 30_000,
            },
            CancellationToken::new(),
        )
        .await
        .unwrap_err();
    assert!(format!("{error:#}").contains("read-only"), "{error:#}");
    assert_eq!(
        client
            .query_one("SELECT count(*) FROM sample_audit", &[])
            .await?
            .get::<_, i64>(0),
        0
    );
    for format in ["binary", "text"] {
        let mut config = config.clone();
        config["copy_to_format"] = serde_yaml::Value::String(format.into());
        let error = registry
            .sample_source_table(
                "postgres",
                config,
                transferia_registry::TableIdentity {
                    namespace: "sample\"schema".into(),
                    name: "wide_sample".into(),
                },
                transferia_registry::TableSampleLimits {
                    row_limit: 1,
                    max_bytes: 4096,
                    timeout_ms: 30_000,
                },
                CancellationToken::new(),
            )
            .await
            .unwrap_err();
        assert!(
            format!("{error:#}").contains("max_sample_bytes"),
            "{format}: {error:#}"
        );
    }
    let error = tokio::time::timeout(
        Duration::from_secs(3),
        registry.sample_source_table(
            "postgres",
            config,
            transferia_registry::TableIdentity {
                namespace: "sample\"schema".into(),
                name: "slow_sample".into(),
            },
            transferia_registry::TableSampleLimits {
                row_limit: 1,
                max_bytes: 1024 * 1024,
                timeout_ms: 100,
            },
            CancellationToken::new(),
        ),
    )
    .await?
    .unwrap_err();
    assert!(
        format!("{error:#}").contains("statement timeout"),
        "{error:#}"
    );
    tokio::time::timeout(Duration::from_secs(2), async {
        while client.query_one("SELECT count(*) FROM pg_stat_activity WHERE usename = 'sample_reader' AND state = 'active'", &[])
            .await?.get::<_, i64>(0) != 0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        Ok::<_, anyhow::Error>(())
    }).await??;
    Ok(())
}

#[derive(Debug, PartialEq)]
struct SnapshotRow {
    id: i64,
    char_value: i8,
    oid_value: u32,
    flag: bool,
    ratio: f64,
    name: Option<String>,
    payload: Vec<u8>,
    day: i32,
    created_at: i64,
    observed_at: i64,
}

#[tokio::test]
async fn binary_and_text_copy_are_wire_and_value_equivalent() -> anyhow::Result<()> {
    let postgres = GenericImage::new(POSTGRES_IMAGE, POSTGRES_TAG)
        .with_exposed_port(5_432.tcp())
        .with_wait_for(WaitFor::message_on_stderr(
            "database system is ready to accept connections",
        ))
        .with_env_var("POSTGRES_PASSWORD", "test")
        .with_env_var("POSTGRES_DB", "transferia")
        .start()
        .await?;
    let host = reachable_host(&postgres.get_host().await?);
    let port = postgres.get_host_port_ipv4(5_432.tcp()).await?;
    let connection =
        format!("host={host} port={port} user=postgres password=test dbname=transferia");
    let client = connect_with_retry(&connection).await?;
    client
        .batch_execute(
            r#"
            CREATE TABLE copy_source (
                id bigint NOT NULL,
                char_value "char" NOT NULL,
                oid_value oid NOT NULL,
                flag boolean NOT NULL,
                ratio double precision NOT NULL,
                name text,
                payload bytea NOT NULL,
                day date NOT NULL,
                created_at timestamp(6) without time zone NOT NULL,
                observed_at timestamp(6) with time zone NOT NULL
            );
            INSERT INTO copy_source VALUES
                (2, '\377'::"char", 4000000000::oid, false, -1.25,
                 E'literal\\N\ttab\nline\\tail', decode('00ff09', 'hex'),
                 DATE '2024-01-01', TIMESTAMP '2024-01-01 00:00:00.123456',
                 TIMESTAMPTZ '2024-01-01 03:00:00.123456+03'),
                (1, ''::"char", 42::oid, true, 1.5, NULL, decode('', 'hex'),
                 DATE '1970-01-01', TIMESTAMP '1969-12-31 23:59:59.999999',
                 TIMESTAMPTZ '1969-12-31 23:59:59.999999+00');
            "#,
        )
        .await?;

    let binary = read_snapshot(&host, port, "binary").await?;
    let text = read_snapshot(&host, port, "text").await?;
    assert_eq!(binary, text);
    assert_eq!(
        binary,
        vec![
            SnapshotRow {
                id: 1,
                char_value: 0,
                oid_value: 42,
                flag: true,
                ratio: 1.5,
                name: None,
                payload: Vec::new(),
                day: 0,
                created_at: -1,
                observed_at: -1,
            },
            SnapshotRow {
                id: 2,
                char_value: -1,
                oid_value: 4_000_000_000,
                flag: false,
                ratio: -1.25,
                name: Some("literal\\N\ttab\nline\\tail".to_owned()),
                payload: vec![0, 255, 9],
                day: 19_723,
                created_at: 1_704_067_200_123_456,
                observed_at: 1_704_067_200_123_456,
            },
        ]
    );

    write_sink_batch(&host, port, "copy_binary_target", "binary").await?;
    write_sink_batch(&host, port, "copy_text_target", "text").await?;
    let binary = stored_sink_rows(&client, "copy_binary_target").await?;
    let text = stored_sink_rows(&client, "copy_text_target").await?;
    assert_eq!(binary, text);
    assert_eq!(
        binary,
        vec![
            (
                0,
                42,
                String::new(),
                None,
                "1970-01-01".to_owned(),
                "1969-12-31 23:59:59.999999".to_owned(),
                "1969-12-31 23:59:59.999999".to_owned(),
                1.5,
                true,
            ),
            (
                -1,
                4_000_000_000,
                "00ff09".to_owned(),
                Some("literal\\N\ttab\nline\\tail".to_owned()),
                "2024-01-01".to_owned(),
                "2024-01-01 00:00:00.123456".to_owned(),
                "2024-01-01 00:00:00.123456".to_owned(),
                -1.25,
                false,
            ),
        ]
    );
    Ok(())
}

async fn read_snapshot(host: &str, port: u16, format: &str) -> anyhow::Result<Vec<SnapshotRow>> {
    let connector = PostgresSourceConnector::from_config(
        serde_yaml::from_str(&format!(
            "host: '{host}'\nport: {port}\ndatabase: transferia\nusername: postgres\npassword: test\ntrusted_plaintext: true\ntables:\n  type: selected\n  rules:\n    - include: public.copy_source\nbatch_rows: 1\ncopy_to_format: {format}\nreplication:\n  plugin: {{ type: pgoutput, publication: must_not_be_used_for_batch }}\n"
        ))?,
        Arc::new(MetricsRegistry::new()),
    )?;
    connector
        .delivery_discovery(SourceDiscoveryContext {
            request: DeliveryDiscoveryRequest {
                keep_system_columns: false,
            },
            cancellation: CancellationToken::new(),
            delivery_type: transferia_delivery_contracts::DeliveryType::Batch,
        })
        .await?;
    let mut source = connector
        .build_source(SourceBuildContext {
            partition_id: 0,
            delivery_type: transferia_delivery_contracts::DeliveryType::Batch,
            phase: transferia_registry::SourcePhase::Snapshot,
            replay_identity: None,
            cancellation: CancellationToken::new(),
            memory: PipelineMemory::new(16 * 1024 * 1024),
            durable: transferia_test_support::durable_context(),
        })
        .await?;
    let mut rows = Vec::new();
    loop {
        match source.read_batch().await? {
            SourceBatch::Typed { tables, commit_marker, source_rows, .. } => {
                if let Some(marker) = commit_marker { source.commit_offsets(&[marker]).await?; }
                if tables.is_empty() { assert_eq!(source_rows, 0); continue; }
                assert_eq!(tables.len(), 1);
                let batch = &tables[0].batch;
                let ids = array::<Int64Array>(batch, 0);
                let chars = array::<Int8Array>(batch, 1);
                let oids = array::<UInt32Array>(batch, 2);
                let flags = array::<BooleanArray>(batch, 3);
                let ratios = array::<Float64Array>(batch, 4);
                let names = array::<StringArray>(batch, 5);
                let payloads = array::<BinaryArray>(batch, 6);
                let days = array::<Date32Array>(batch, 7);
                let created_at = array::<TimestampMicrosecondArray>(batch, 8);
                let observed_at = array::<TimestampMicrosecondArray>(batch, 9);
                assert_eq!(batch.schema().field(7).data_type(), &DataType::Date32);
                assert_eq!(
                    batch.schema().field(8).data_type(),
                    &DataType::Timestamp(TimeUnit::Microsecond, None)
                );
                assert_eq!(
                    batch.schema().field(9).data_type(),
                    &DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()))
                );
                for row in 0..batch.num_rows() {
                    rows.push(SnapshotRow {
                        id: ids.value(row),
                        char_value: chars.value(row),
                        oid_value: oids.value(row),
                        flag: flags.value(row),
                        ratio: ratios.value(row),
                        name: (!names.is_null(row)).then(|| names.value(row).to_owned()),
                        payload: payloads.value(row).to_vec(),
                        day: days.value(row),
                        created_at: created_at.value(row),
                        observed_at: observed_at.value(row),
                    });
                }
            }
            SourceBatch::Finished => break,
            SourceBatch::Dataset { .. } | SourceBatch::Raw { .. } => {
                panic!("PostgreSQL snapshot must emit typed batches")
            }
        }
    }
    source.shutdown().await?;
    rows.sort_by_key(|row| row.id);
    Ok(rows)
}

async fn write_sink_batch(host: &str, port: u16, table: &str, format: &str) -> anyhow::Result<()> {
    write_record_batch(host, port, table, format, sink_batch()?).await
}

async fn write_record_batch(host: &str, port: u16, table: &str, format: &str, batch: RecordBatch) -> anyhow::Result<()> {
    write_record_batch_after_change(host, port, table, format, batch, None, None).await
}

async fn write_record_batch_after_change(host: &str, port: u16, table: &str, format: &str, batch: RecordBatch, source_schema: Option<DatasetSchema>, after_prepare_sql: Option<&str>) -> anyhow::Result<()> {
    let schema = source_schema.unwrap_or_else(|| DatasetSchema::new(batch.schema().fields().iter().map(|field|
        SchemaColumn::new(field.name().clone(), field.data_type().clone(), field.is_nullable())).collect()));
    let discovery = Arc::new(DeliveryDiscovery {
        source_name: Arc::from("copy-format-e2e"),
        source_topology: SourceTopology::StaticPartitions(vec![0]),
        schema_origin: SchemaOrigin::SourceNative,
        keep_system_columns: false,
        datasets: vec![DiscoveredDataset {
            namespace: None,
            update_policy: transferia_core::delivery::UpdatePolicy::Strict,
            role: DatasetRole::Main,
            name: Arc::from(table),
            incoming_schema: schema.clone(),
            stored_schema: schema,
            system_columns: Vec::new(),
        }],
        performance_advice: Vec::new(),
    });
    let connector = PostgresSinkConnector::from_config(serde_yaml::from_str(&format!(
        "host: '{host}'\nport: {port}\ndatabase: transferia\nusername: postgres\npassword: test\ntrusted_plaintext: true\ncreate_tables: true\ncopy_from_format: {format}\n"
    ))?)?;
    connector.limits().validate_discovery(&discovery)?;
    connector
        .prepare(
            SinkPrepare::from_discovery(&discovery, true, "copy-format-e2e", None)?
                .expect("one dataset"),
        )
        .await?;
    let memory = PipelineMemory::new(16 * 1024 * 1024);
    let sink = connector
        .build_sink(SinkBuildContext {
            partition_id: 0,
            delivery_name: "test delivery".into(),
            replay_identity: None,
            finite_source: true,
            counters: Arc::new(SinkCounters::new()),
            keep_system_columns: false,
            discovery,
            durable: transferia_test_support::durable_context(),
        })
        .await?;
    if let Some(sql) = after_prepare_sql {
        connect_with_retry(&format!("host={host} port={port} user=postgres password=test dbname=transferia")).await?.batch_execute(sql).await?;
    }
    let bytes = batch.get_array_memory_size();
    let (deliveries, delivery_rx) = mpsc::channel(1);
    let (events, mut event_rx) = mpsc::channel(1);
    let task = tokio::spawn(sink.run(SinkIo {
        deliveries: delivery_rx,
        events,
        memory: memory.clone(),
        cancellation: CancellationToken::new(),
    }));
    deliveries
        .send(Delivery {
            id: DeliveryId::new(1),
            outputs: vec![SinkBatch {
                table: Arc::from(table),
                is_dlq: false,
                schema: std::sync::Arc::new(transferia_core::DatasetSchema::from_arrow((batch).schema().as_ref()).expect("valid batch schema")),
                namespace: None,
                batch,
                byte_size: bytes,
                memory: memory.reserve_transform(bytes),
                system_columns: SystemColumns::default(),
            }],
            meta: DeliveryMeta { source_messages: 2, timing: None },
        })
        .await?;
    drop(deliveries);
    let event = tokio::time::timeout(Duration::from_secs(30), event_rx.recv()).await?;
    let result = task.await?;
    if result.is_err() { assert!(event.is_none(), "failed delivery must never acknowledge commit"); }
    result?;
    assert_eq!(event, Some(SinkEvent::CommittedThrough(DeliveryId::new(1))));
    Ok(())
}

fn sink_batch() -> anyhow::Result<RecordBatch> {
    Ok(RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("char_value", DataType::Int8, false),
            Field::new("oid_value", DataType::UInt32, false),
            Field::new("payload", DataType::Binary, false),
            Field::new("name", DataType::Utf8, true),
            Field::new("day", DataType::Date32, false),
            Field::new(
                "created_at",
                DataType::Timestamp(TimeUnit::Microsecond, None),
                false,
            ),
            Field::new(
                "observed_at",
                DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
                false,
            ),
            Field::new("ratio", DataType::Float64, false),
            Field::new("flag", DataType::Boolean, false),
        ])),
        vec![
            Arc::new(Int8Array::from(vec![0, -1])) as ArrayRef,
            Arc::new(UInt32Array::from(vec![42, 4_000_000_000])) as ArrayRef,
            Arc::new(BinaryArray::from(vec![
                b"".as_slice(),
                b"\0\xff\t".as_slice(),
            ])) as ArrayRef,
            Arc::new(StringArray::from(vec![
                None,
                Some("literal\\N\ttab\nline\\tail"),
            ])) as ArrayRef,
            Arc::new(Date32Array::from(vec![0, 19_723])) as ArrayRef,
            Arc::new(TimestampMicrosecondArray::from(vec![
                -1,
                1_704_067_200_123_456,
            ])) as ArrayRef,
            Arc::new(
                TimestampMicrosecondArray::from(vec![-1, 1_704_067_200_123_456])
                    .with_timezone("UTC"),
            ) as ArrayRef,
            Arc::new(Float64Array::from(vec![1.5, -1.25])) as ArrayRef,
            Arc::new(BooleanArray::from(vec![true, false])) as ArrayRef,
        ],
    )?)
}

type StoredRow = (
    i32,
    i64,
    String,
    Option<String>,
    String,
    String,
    String,
    f64,
    bool,
);

async fn stored_sink_rows(
    client: &tokio_postgres::Client,
    table: &str,
) -> anyhow::Result<Vec<StoredRow>> {
    let statement = format!(
        "SELECT char_value::integer, oid_value::bigint, encode(payload, 'hex'), name, day::text, created_at::text, (observed_at AT TIME ZONE 'UTC')::text, ratio, flag FROM \"{table}\" ORDER BY oid_value"
    );
    client
        .query(&statement, &[])
        .await?
        .into_iter()
        .map(|row| {
            Ok((
                row.try_get(0)?,
                row.try_get(1)?,
                row.try_get(2)?,
                row.try_get(3)?,
                row.try_get(4)?,
                row.try_get(5)?,
                row.try_get(6)?,
                row.try_get(7)?,
                row.try_get(8)?,
            ))
        })
        .collect()
}

fn array<T: arrow::array::Array + 'static>(batch: &RecordBatch, index: usize) -> &T {
    batch.column(index).as_any().downcast_ref().unwrap()
}

fn reachable_host(host: &impl ToString) -> String {
    match host.to_string().as_str() {
        "localhost" => "127.0.0.1".to_owned(),
        host => host.to_owned(),
    }
}

async fn connect_with_retry(connection: &str) -> anyhow::Result<tokio_postgres::Client> {
    tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            if let Ok((client, connection)) =
                tokio_postgres::connect(connection, tokio_postgres::NoTls).await
            {
                tokio::spawn(async move {
                    drop(connection.await);
                });
                return client;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .map_err(|_| anyhow::anyhow!("PostgreSQL testcontainer did not become ready"))
}

#[tokio::test]
async fn numeric_snapshot_roundtrips_through_real_binary_and_text_sinks() -> anyhow::Result<()> {
    use arrow::array::Decimal128Array;
    use transferia_delivery_contracts::DeliveryType;
    let postgres = GenericImage::new(POSTGRES_IMAGE, POSTGRES_TAG)
        .with_exposed_port(5_432.tcp())
        .with_wait_for(WaitFor::message_on_stderr("database system is ready to accept connections"))
        .with_env_var("POSTGRES_PASSWORD", "test").with_env_var("POSTGRES_DB", "transferia")
        .start().await?;
    let host = reachable_host(&postgres.get_host().await?);
    let port = postgres.get_host_port_ipv4(5_432.tcp()).await?;
    let client = connect_with_retry(&format!("host={host} port={port} user=postgres password=test dbname=transferia")).await?;
    client.batch_execute("CREATE DOMAIN exact_amount AS numeric(24,4); CREATE DOMAIN nested_amount AS exact_amount; \
        CREATE TABLE numeric_source (id bigint, unsigned_value numeric(20,0), fraction nested_amount, rounded numeric(4,-3)); \
        INSERT INTO numeric_source VALUES \
        (1,18446744073709551615,-12345678901234567890.0123,12000), \
        (2,NULL,0.0001,-9999000), (3,0,NULL,NULL); \
        CREATE TABLE numeric_unbounded (value numeric); \
        CREATE TABLE numeric_wide (value numeric(60,10)); \
        CREATE TABLE numeric_special (value numeric(20,0)); INSERT INTO numeric_special VALUES ('NaN');").await?;
    let config = |table: &str, format: &str, policy: &str| format!(
        "host: '{host}'\nport: {port}\ndatabase: transferia\nusername: postgres\npassword: test\ntrusted_plaintext: true\ntables:\n  type: selected\n  rules:\n    - include: public.{table}\nbatch_rows: 100\nmax_snapshot_parts: 1\ncopy_to_format: {format}\nunsupported_types: {policy}\n");
    for source_format in ["binary", "text"] {
        let connector = PostgresSourceConnector::from_config(serde_yaml::from_str(&config("numeric_source", source_format, "fail"))?, Arc::new(MetricsRegistry::new()))?;
        let discovery = connector.delivery_discovery(SourceDiscoveryContext {
            request: DeliveryDiscoveryRequest { keep_system_columns: false }, cancellation: CancellationToken::new(), delivery_type: DeliveryType::Batch,
        }).await?;
        assert_eq!(discovery.datasets[0].stored_schema.columns[1].data_type, DataType::Decimal128(20,0));
        assert_eq!(discovery.datasets[0].stored_schema.columns[2].data_type, DataType::Decimal128(24,4));
        assert_eq!(discovery.datasets[0].stored_schema.columns[3].data_type, DataType::Decimal128(4,-3));
        // The separately batched metadata path must agree with runtime discovery,
        // including a domain over a NUMERIC domain.
        let metadata = connector.metadata_reader(DeliveryType::Batch)?.unwrap();
        let identities = vec![transferia_registry::TableIdentity { namespace: "public".into(), name: "numeric_source".into() }];
        let loaded = metadata.load_tables(identities.clone(), CancellationToken::new()).await?;
        assert!(loaded.values().all(Result::is_ok));
        let cached = metadata.discovery(identities, DeliveryDiscoveryRequest { keep_system_columns: false }, CancellationToken::new()).await?;
        assert_eq!(cached.datasets[0].stored_schema, discovery.datasets[0].stored_schema);
        let preview = metadata.sample_table(transferia_registry::TableIdentity { namespace: "public".into(), name: "numeric_source".into() },
            transferia_registry::TableSampleLimits { row_limit: 3, max_bytes: 1024 * 1024, timeout_ms: 30_000 }, CancellationToken::new()).await?;
        assert_eq!(preview.batch.schema().field(1).data_type(), &DataType::Decimal128(20,0));
        assert_eq!(preview.batch.schema().field(2).data_type(), &DataType::Decimal128(24,4));
        let mut source = connector.build_source(SourceBuildContext {
            partition_id: 0, delivery_type: DeliveryType::Batch, phase: transferia_registry::SourcePhase::Snapshot,
            replay_identity: None, cancellation: CancellationToken::new(), memory: PipelineMemory::new(16 * 1024 * 1024),
            durable: transferia_test_support::durable_context(),
        }).await?;
        let mut output = Vec::new();
        loop {
            match source.read_batch().await? {
                SourceBatch::Typed { tables, commit_marker, .. } => {
                    for table in tables { output.push(table.batch.project(&[0,1,2,3])?); }
                    if let Some(marker) = commit_marker { source.commit_offsets(&[marker]).await?; }
                }
                SourceBatch::Finished => break,
                _ => panic!("expected typed NUMERIC snapshot"),
            }
        }
        source.shutdown().await?;
        let batch = arrow::compute::concat_batches(&output[0].schema(), &output)?;
        assert_eq!(batch.num_rows(), 3);
        assert!(batch.column(1).as_any().downcast_ref::<Decimal128Array>().is_some());
        for sink_format in ["binary", "text"] {
            let table = format!("numeric_{source_format}_{sink_format}");
            write_record_batch_after_change(&host, port, &table, sink_format, batch.clone(),
                Some(discovery.datasets[0].stored_schema.clone()), None).await?;
            let difference: i64 = client.query_one(&format!(
                "SELECT count(*) FROM ((SELECT * FROM numeric_source EXCEPT ALL SELECT * FROM {table}) UNION ALL \
                 (SELECT * FROM {table} EXCEPT ALL SELECT * FROM numeric_source)) differences"), &[]).await?.get(0);
            assert_eq!(difference, 0, "{source_format} -> {sink_format} must preserve exact NUMERIC values and NULLs");
        }
    }
    verify_numeric_destination_guards(&host, port, &client).await?;
    for table in ["numeric_unbounded", "numeric_wide"] {
        let connector = PostgresSourceConnector::from_config(serde_yaml::from_str(&config(table,"binary","fail"))?, Arc::new(MetricsRegistry::new()))?;
        assert!(connector.delivery_discovery(SourceDiscoveryContext {
            request: DeliveryDiscoveryRequest { keep_system_columns: false }, cancellation: CancellationToken::new(), delivery_type: DeliveryType::Batch,
        }).await.is_err());
        let connector = PostgresSourceConnector::from_config(serde_yaml::from_str(&config(table,"binary","to_string"))?, Arc::new(MetricsRegistry::new()))?;
        let discovery = connector.delivery_discovery(SourceDiscoveryContext {
            request: DeliveryDiscoveryRequest { keep_system_columns: false }, cancellation: CancellationToken::new(), delivery_type: DeliveryType::Batch,
        }).await?;
        assert_eq!(discovery.datasets[0].stored_schema.columns[0].data_type, DataType::Utf8);
    }
    let connector = PostgresSourceConnector::from_config(serde_yaml::from_str(&config("numeric_special","binary","fail"))?, Arc::new(MetricsRegistry::new()))?;
    connector.delivery_discovery(SourceDiscoveryContext {
        request: DeliveryDiscoveryRequest { keep_system_columns: false }, cancellation: CancellationToken::new(), delivery_type: DeliveryType::Batch,
    }).await?;
    let mut source = connector.build_source(SourceBuildContext {
        partition_id: 0, delivery_type: DeliveryType::Batch, phase: transferia_registry::SourcePhase::Snapshot,
        replay_identity: None, cancellation: CancellationToken::new(), memory: PipelineMemory::new(16 * 1024 * 1024),
        durable: transferia_test_support::durable_context(),
    }).await?;
    assert!(source.read_batch().await.is_err(), "NaN cannot silently become a finite decimal");
    source.shutdown().await?;
    Ok(())
}

async fn verify_numeric_destination_guards(host: &str, port: u16, client: &tokio_postgres::Client) -> anyhow::Result<()> {
    use arrow::array::Decimal128Array;
    client.batch_execute("CREATE TABLE wrong_numeric_target (amount numeric(20,0)); CREATE TABLE narrow_numeric_target (amount numeric(20,2)); \
        CREATE TABLE drift_numeric_target (amount numeric(20,4)); CREATE TABLE exact_numeric_target (amount numeric(20,0));").await?;
    let text = RecordBatch::try_new(Arc::new(Schema::new(vec![Field::new("amount", DataType::Utf8, true)])),
        vec![Arc::new(StringArray::from(vec![Some("18446744073709551615")]))])?;
    let decimal = |precision, scale, value| -> anyhow::Result<RecordBatch> {
        Ok(RecordBatch::try_new(Arc::new(Schema::new(vec![Field::new("amount", DataType::Decimal128(precision, scale), true)])),
            vec![Arc::new(Decimal128Array::from(vec![Some(value)]).with_precision_and_scale(precision, scale)?)])?)
    };
    for format in ["binary", "text"] {
        let error = write_record_batch(host, port, "wrong_numeric_target", format, text.clone()).await.unwrap_err();
        assert!(!format!("{error:#}").contains("invalid sign"), "incompatible schema must fail before COPY");
        assert!(write_record_batch(host, port, "narrow_numeric_target", format, decimal(20,4,12345)?).await.is_err());
    }
    assert!(write_record_batch_after_change(host, port, "drift_numeric_target", "binary", decimal(20,4,12345)?, None,
        Some("ALTER TABLE drift_numeric_target ALTER COLUMN amount TYPE numeric(20,2)")).await.is_err());
    for table in ["wrong_numeric_target", "narrow_numeric_target", "drift_numeric_target"] {
        assert_eq!(client.query_one(&format!("SELECT count(*) FROM {table}"), &[]).await?.get::<_, i64>(0), 0);
    }
    write_record_batch(host, port, "exact_numeric_target", "binary", decimal(20,0,18_446_744_073_709_551_615)?).await?;
    assert_eq!(client.query_one("SELECT amount::text FROM exact_numeric_target", &[]).await?.get::<_, String>(0), "18446744073709551615");
    Ok(())
}
