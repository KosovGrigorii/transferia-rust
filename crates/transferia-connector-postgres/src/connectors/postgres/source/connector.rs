use std::collections::HashMap;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use super::config::UnsupportedTypePolicy;
use anyhow::Context as _;
use futures_util::future::BoxFuture;
use serde::{Deserialize, Serialize};

use super::config::{PostgresSourceConfig, TableConfig};
use crate::connectors::postgres::common::{
    connect, connect_owned, quote_identifier, validate_identifier,
};
use crate::connectors::postgres::src_batch::planning::{prepare_table, PreparedTable};
use crate::connectors::postgres::src_batch::queue::SnapshotQueue;
use crate::connectors::postgres::src_batch::{ExportedSnapshot, PostgresSource, SnapshotGuard};
use crate::connectors::postgres::src_batch_and_stream::{
    AmbiguousReplicationSlotCreation, ReplicationSlotBootstrap, SnapshotStreamPreparation,
    SnapshotStreamTracker,
};
use crate::connectors::postgres::src_stream::{
    is_replication_contract_violation, is_replication_safety_violation,
    replication_safety_violation, validate_pgoutput_publication, LogicalDecoder,
    PostgresReplicationSource, PostgresSourceIdentity, ReplicationLease,
};
use crate::metrics::{MetricsRegistry, SourceCounters};
use crate::parsers::ParserPlan;
use transferia_connector_support::external_request::observe_external_request;
use transferia_core::data::schema::{
    DatasetSchema, SchemaColumn, SYSTEM_ROLE_EVENT_TIMESTAMP_MS, SYSTEM_ROLE_EVENT_TIMESTAMP_NS,
    SYSTEM_ROLE_EVENT_TIMESTAMP_US, SYSTEM_ROLE_SOURCE_DATABASE, SYSTEM_ROLE_SOURCE_SCHEMA,
    SYSTEM_ROLE_SOURCE_TABLE, SYSTEM_ROLE_SOURCE_TIMESTAMP_MS, SYSTEM_ROLE_SOURCE_TIMESTAMP_NS,
    SYSTEM_ROLE_SOURCE_TIMESTAMP_US, SYSTEM_ROLE_SOURCE_TRANSACTION_ID,
};
use transferia_core::data::system_columns::SystemColumnKind;
use transferia_core::delivery::{
    DatasetRole, DeliveryDiscovery, DiscoveredDataset, SchemaOrigin, SourceTopology,
};
use transferia_core::source::Source;
use transferia_delivery_contracts::semantics::{
    EndpointDescriptor, SourceBehavior, SourceDeliveryModes, SourceDescriptor,
};
use transferia_delivery_contracts::DeliveryType;
use transferia_registry::durable::{
    CompareExchangeResult, DurableContext, DurableLease, DurableStorage,
};
use transferia_registry::{
    PreparedSourceExecution, SourceBuildContext, SourceConnector, SourceDiscoveryContext,
    SourceExecutionContext, SourceExecutionPhase, SourcePhase,
};

pub const POSTGRES_REPLICATION_SYSTEM_COLUMNS: &[SystemColumnKind] = &[
    SystemColumnKind::Topic,
    SystemColumnKind::Partition,
    SystemColumnKind::Offset,
    SystemColumnKind::MessageIndex,
    SystemColumnKind::ChangeOperation,
    SystemColumnKind::ChangedColumns,
];

pub struct PostgresSourceMetadataColumn {
    pub(crate) name: &'static str,

    pub(crate) role: &'static str,

    pub(crate) data_type: arrow::datatypes::DataType,
}

pub const POSTGRES_SOURCE_METADATA_COLUMNS: &[PostgresSourceMetadataColumn] = &[
    PostgresSourceMetadataColumn {
        name: "_system_source_database",
        role: SYSTEM_ROLE_SOURCE_DATABASE,
        data_type: arrow::datatypes::DataType::Utf8,
    },
    PostgresSourceMetadataColumn {
        name: "_system_source_schema",
        role: SYSTEM_ROLE_SOURCE_SCHEMA,
        data_type: arrow::datatypes::DataType::Utf8,
    },
    PostgresSourceMetadataColumn {
        name: "_system_source_table",
        role: SYSTEM_ROLE_SOURCE_TABLE,
        data_type: arrow::datatypes::DataType::Utf8,
    },
    PostgresSourceMetadataColumn {
        name: "_system_source_transaction_id",
        role: SYSTEM_ROLE_SOURCE_TRANSACTION_ID,
        data_type: arrow::datatypes::DataType::UInt64,
    },
    PostgresSourceMetadataColumn {
        name: "_system_source_timestamp_ms",
        role: SYSTEM_ROLE_SOURCE_TIMESTAMP_MS,
        data_type: arrow::datatypes::DataType::Int64,
    },
    PostgresSourceMetadataColumn {
        name: "_system_source_timestamp_us",
        role: SYSTEM_ROLE_SOURCE_TIMESTAMP_US,
        data_type: arrow::datatypes::DataType::Int64,
    },
    PostgresSourceMetadataColumn {
        name: "_system_source_timestamp_ns",
        role: SYSTEM_ROLE_SOURCE_TIMESTAMP_NS,
        data_type: arrow::datatypes::DataType::Int64,
    },
    PostgresSourceMetadataColumn {
        name: "_system_event_timestamp_ms",
        role: SYSTEM_ROLE_EVENT_TIMESTAMP_MS,
        data_type: arrow::datatypes::DataType::Int64,
    },
    PostgresSourceMetadataColumn {
        name: "_system_event_timestamp_us",
        role: SYSTEM_ROLE_EVENT_TIMESTAMP_US,
        data_type: arrow::datatypes::DataType::Int64,
    },
    PostgresSourceMetadataColumn {
        name: "_system_event_timestamp_ns",
        role: SYSTEM_ROLE_EVENT_TIMESTAMP_NS,
        data_type: arrow::datatypes::DataType::Int64,
    },
];

const POSTGRES_SNAPSHOT_SYSTEM_COLUMNS: &[SystemColumnKind] = &[
    SystemColumnKind::Topic,
    SystemColumnKind::Partition,
    SystemColumnKind::Offset,
    SystemColumnKind::MessageIndex,
];

#[derive(Clone)]
pub struct DiscoveredTable {
    pub(crate) config: TableConfig,
    pub(crate) schema: DatasetSchema,
    pub(crate) type_oids: Vec<u32>,
    pub(crate) replica_identity_full: bool,
    pub(crate) replica_identity: String,
    pub(crate) relation_oid: u32,
}

pub struct PostgresSourceConnector {
    config: PostgresSourceConfig,
    parser_plan: ParserPlan,
    metrics: Arc<MetricsRegistry>,
    discovered: tokio::sync::OnceCell<Arc<Vec<DiscoveredTable>>>,
    resolved_tables: tokio::sync::OnceCell<Vec<TableConfig>>,
    exported_snapshot: tokio::sync::OnceCell<Arc<ExportedSnapshot>>,
    snapshot_plan: tokio::sync::OnceCell<Arc<SnapshotExecution>>,
    snapshot_stream: tokio::sync::OnceCell<Arc<SnapshotStreamExecution>>,
    stream_start_lsn: tokio::sync::OnceCell<Option<u64>>,
    replication_ownership: tokio::sync::OnceCell<HeldReplicationOwnership>,

    delivery_type: OnceLock<DeliveryType>,
    counters: Mutex<HashMap<i64, Arc<SourceCounters>>>,
}

struct HeldReplicationOwnership {
    delivery_id: Arc<str>,

    delivery_storage: Arc<dyn DurableStorage>,

    resource_storage: Arc<dyn DurableStorage>,

    source_identity: PostgresSourceIdentity,

    client: Arc<tokio::sync::Mutex<tokio_postgres::Client>>,

    postgres_lease: Arc<ReplicationLease>,

    decoder: LogicalDecoder,

    _lease: DurableLease,
}

#[derive(Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
struct PersistedReplicationResourceOwner {
    version: u8,

    delivery_id: String,

    source: PostgresSourceIdentity,

    slot: String,
}

const REPLICATION_RESOURCE_OWNER_VERSION: u8 = 1;

struct SnapshotStreamExecution {
    tracker: tokio::sync::Mutex<SnapshotStreamTracker>,

    replay_identity: Arc<str>,

    snapshot: Mutex<Option<Arc<ExportedSnapshot>>>,

    tables: Arc<Vec<DiscoveredTable>>,

    start_lsn: Mutex<Option<u64>>,

    source_identity: PostgresSourceIdentity,
}

/// Fixed runtime lanes consume table-local queues. Queue refinement never
/// changes runtime partition identity or the snapshot-to-stream phase barrier.
struct SnapshotExecution {
    snapshot: Arc<ExportedSnapshot>,
    tables: Arc<Vec<DiscoveredTable>>,
    prepared: Vec<Arc<PreparedTable>>,
    queues: Vec<Arc<SnapshotQueue>>,
    lanes: Vec<(usize, u32)>,
}

impl SnapshotExecution {
    fn topology(&self) -> anyhow::Result<SourceTopology> {
        Ok(SourceTopology::CoLocatedStaticPartitions(
            (0..self.lanes.len())
                .map(i64::try_from)
                .collect::<Result<_, _>>()?,
        ))
    }
}

impl PostgresSourceConnector {
    pub fn from_config(
        config: PostgresSourceConfig,
        metrics: Arc<MetricsRegistry>,
    ) -> anyhow::Result<Self> {
        config.validate()?;
        Ok(Self {
            config,
            parser_plan: ParserPlan::native_source(),
            metrics,
            discovered: tokio::sync::OnceCell::new(),
            resolved_tables: tokio::sync::OnceCell::new(),
            exported_snapshot: tokio::sync::OnceCell::new(),
            snapshot_plan: tokio::sync::OnceCell::new(),
            snapshot_stream: tokio::sync::OnceCell::new(),
            stream_start_lsn: tokio::sync::OnceCell::new(),
            replication_ownership: tokio::sync::OnceCell::new(),
            delivery_type: OnceLock::new(),
            counters: Mutex::new(HashMap::new()),
        })
    }

    async fn resolved_tables(&self) -> anyhow::Result<&[TableConfig]> {
        let tables = self
            .resolved_tables
            .get_or_try_init(|| async {
                let catalog = super::super::common::list_tables(&self.config.connection).await?;
                Ok::<_, anyhow::Error>(
                    self.config
                        .resolve_tables(catalog)?
                        .into_iter()
                        .map(|table| TableConfig {
                            schema: table.namespace,
                            name: table.name,
                        })
                        .collect(),
                )
            })
            .await?;
        Ok(tables.as_slice())
    }

    async fn ensure_replication_resource_ownership(
        &self,
        durable: &DurableContext,
        cancellation: &tokio_util::sync::CancellationToken,
    ) -> anyhow::Result<&HeldReplicationOwnership> {
        let replication = &self.config.replication;
        let slot = super::super::src_stream::replication_slot(&durable.delivery_id)?;
        let held = self
            .replication_ownership
            .get_or_try_init(|| async {
                let mut identity_client = connect(&self.config.connection).await?;
                let preflight_tables =
                    discover_replication_validation_tables(&identity_client, self.resolved_tables().await?).await?;
                if let super::super::src_stream::ReplicationPlugin::Pgoutput { publication } = &replication.plugin {
                    validate_pgoutput_publication(&identity_client, publication, &preflight_tables, false).await?;
                }
                let source_identity = identify_source(
                    &self.config.connection,
                    &identity_client,
                    cancellation,
                    Duration::from_millis(replication.bootstrap_timeout_ms),
                )
                .await?;
                let resource_key = replication_resource_key(&source_identity, slot);
                let postgres_lease = Arc::new(ReplicationLease::acquire(
                    &self.config.connection, &resource_key, Duration::from_millis(replication.bootstrap_timeout_ms),
                ).await?);
                let lease = durable
                    .resource_storage
                    .acquire_execution_lease(&resource_key)
                    .await?;
                persist_replication_resource_owner(
                    durable,
                    &resource_key,
                    &source_identity,
                    slot,
                )
                .await?;
                let decoder = tokio::select! {
                    () = cancellation.cancelled() => anyhow::bail!("PostgreSQL plugin preparation cancelled"),
                    result = tokio::time::timeout(
                        Duration::from_millis(replication.bootstrap_timeout_ms),
                        super::super::src_stream::resolve_plugin(
                            &mut identity_client, &replication.plugin, slot, &resource_key, &preflight_tables,
                        ),
                    ) => result.map_err(|_| anyhow::anyhow!("PostgreSQL plugin/publication preparation timed out"))??,
                };
                Ok::<_, anyhow::Error>(HeldReplicationOwnership {
                    decoder,
                    delivery_id: Arc::clone(&durable.delivery_id),
                    delivery_storage: Arc::clone(&durable.storage),
                    resource_storage: Arc::clone(&durable.resource_storage),
                    source_identity,
                    client: Arc::new(tokio::sync::Mutex::new(identity_client)),
                    postgres_lease,
                    _lease: lease,
                })
            })
            .await?;
        anyhow::ensure!(
            held.delivery_id == durable.delivery_id
                && Arc::ptr_eq(&held.delivery_storage, &durable.storage)
                && Arc::ptr_eq(&held.resource_storage, &durable.resource_storage),
            "PostgreSQL source connector cannot be reused with a different durable execution context"
        );
        held.postgres_lease.ensure_held().await?;
        Ok(held)
    }

    fn bind_delivery_type(&self, delivery_type: DeliveryType) -> anyhow::Result<()> {
        self.config.unsupported_type_policy(delivery_type)?;
        anyhow::ensure!(
            *self.delivery_type.get_or_init(|| delivery_type) == delivery_type,
            "PostgreSQL source connector cannot be reused for a different delivery type"
        );
        Ok(())
    }

    async fn discovered_tables(
        &self,
        delivery_type: DeliveryType,
    ) -> anyhow::Result<Arc<Vec<DiscoveredTable>>> {
        self.bind_delivery_type(delivery_type)?;
        self.discovered
            .get_or_try_init(|| async {
                if delivery_type == DeliveryType::Batch {
                    // Validation discovers metadata only. Readers create the shared
                    // snapshot at execution time and revalidate the schema in it.
                    let client = connect(&self.config.connection).await?;
                    discover_validation_tables(
                        &client,
                        self.resolved_tables().await?,
                        self.config.unsupported_type_policy(delivery_type)?,
                    )
                    .await
                    .map(Arc::new)
                } else {
                    let client = connect(&self.config.connection).await?;
                    let tables =
                        discover_replication_validation_tables(&client, self.resolved_tables().await?).await?;
                    if let super::super::src_stream::ReplicationPlugin::Pgoutput { publication } =
                        &self.config.replication.plugin
                    {
                        validate_pgoutput_publication(&client, publication, &tables, false).await?;
                    }
                    Ok(Arc::new(tables))
                }
            })
            .await
            .map(Arc::clone)
    }

    fn counters(&self, partition: i64) -> Arc<SourceCounters> {
        Arc::clone(
            self.counters
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .entry(partition)
                .or_insert_with(|| Arc::new(SourceCounters::new())),
        )
    }

    async fn exported_snapshot(&self) -> anyhow::Result<Arc<ExportedSnapshot>> {
        self.exported_snapshot
            .get_or_try_init(|| async {
                ExportedSnapshot::create(&self.config.connection, self.resolved_tables().await?, self.snapshot_cleanup_timeout()).await
            })
            .await
            .map(Arc::clone)
    }

    // The existing PostgreSQL operation budget also bounds snapshot cleanup.
    // This is independent of runtime concurrency and the maximum part count.
    fn snapshot_cleanup_timeout(&self) -> Duration {
        Duration::from_millis(self.config.replication.bootstrap_timeout_ms)
    }

    async fn prepare_snapshot_plan(
        &self,
        snapshot: Arc<ExportedSnapshot>,
        tables: Arc<Vec<DiscoveredTable>>,
    ) -> anyhow::Result<Arc<SnapshotExecution>> {
        self.snapshot_plan.get_or_try_init(|| async {
            let client = snapshot.client().await?;
            let mut prepared = Vec::with_capacity(tables.len());
            let mut queues = Vec::with_capacity(tables.len());
            let mut lanes = Vec::new();
            for (table_index, table) in tables.iter().enumerate() {
                snapshot.verify_relation(&table.config.schema, &table.config.name, table.relation_oid)?;
                let plan = Arc::new(prepare_table(&client, table, self.config.max_snapshot_parts).await?);
                let lane_count = plan.decision().lanes();
                let queue = SnapshotQueue::new(plan.chunks().to_vec(), lane_count, self.config.max_snapshot_parts)?;
                for lane in 0..lane_count { lanes.push((table_index, lane)); }
                prepared.push(plan);
                queues.push(queue);
            }
            drop(client);
            tracing::info!(tables = tables.len(), lanes = lanes.len(),
                max_parts_per_table = ?self.config.max_snapshot_parts,
                "PostgreSQL snapshot queues prepared; runtime lanes share pending table parts");
            Ok(Arc::new(SnapshotExecution { snapshot, tables, prepared, queues, lanes }))
        }).await.map(Arc::clone)
    }

    async fn batch_snapshot_plan(&self) -> anyhow::Result<Arc<SnapshotExecution>> {
        if let Some(plan) = self.snapshot_plan.get() { return Ok(Arc::clone(plan)); }
        let snapshot = self.exported_snapshot().await?;
        let client = snapshot.client().await?;
        let tables = Arc::new(observe_external_request("postgres", "discover_snapshot_tables", discover_tables(
            &client, self.resolved_tables().await?, self.config.unsupported_type_policy(DeliveryType::Batch)?
        )).await?);
        drop(client);
        self.prepare_snapshot_plan(snapshot, tables).await
    }

    async fn snapshot_stream_execution(
        &self,
        durable: transferia_registry::durable::DurableContext,
        cancellation: tokio_util::sync::CancellationToken,
        source_identity: PostgresSourceIdentity,
        replay_identity: Arc<str>,
    ) -> anyhow::Result<Arc<SnapshotStreamExecution>> {
        let replication = &self.config.replication;
        let ownership = self
            .ensure_replication_resource_ownership(&durable, &cancellation)
            .await?;
        let decoder = &ownership.decoder;
        let slot = super::super::src_stream::replication_slot(&durable.delivery_id)?.to_owned();
        let slot = slot.as_str();
        let initialized_replay_identity = Arc::clone(&replay_identity);
        self.snapshot_stream
            .get_or_try_init(|| async move {
                let identity_client = connect(&self.config.connection).await?;
                let preflight_tables =
                    discover_replication_validation_tables(&identity_client, self.resolved_tables().await?).await?;
                if let LogicalDecoder::Pgoutput { publication } = decoder {
                    validate_pgoutput_publication(
                        &identity_client,
                        publication,
                        &preflight_tables,
                        matches!(replication.plugin, super::super::src_stream::ReplicationPlugin::Auto),
                    )
                    .await?;
                }
                let slot_exists = replication_slot_exists(&identity_client, slot).await?;
                let preparation = SnapshotStreamTracker::claim_or_resume(
                    decoder,
                    self.resolved_tables().await?,
                    &source_identity,
                    durable,
                    slot_exists,
                    &initialized_replay_identity,
                )
                .await?;
                match preparation {
                    SnapshotStreamPreparation::Create(mut tracker) => {
                        let guard = SnapshotGuard::acquire(
                            &self.config.connection, self.resolved_tables().await?, self.snapshot_cleanup_timeout()
                        ).await?;
                        let bootstrap = ReplicationSlotBootstrap::create(
                            &self.config.connection,
                            slot,
                            decoder.plugin(),
                            &source_identity.system(),
                            &cancellation,
                            Duration::from_millis(replication.bootstrap_timeout_ms),
                        )
                        .await
                        .map_err(|error| {
                            if error
                                .downcast_ref::<AmbiguousReplicationSlotCreation>()
                                .is_some()
                            {
                                anyhow::anyhow!(
                                    "PostgreSQL exact replication-slot snapshot bootstrap has an ambiguous CREATE result; inspect and deliberately remove the exact configured slot before retrying if it exists: {error}"
                                )
                            } else {
                                anyhow::anyhow!(
                                    "PostgreSQL exact replication-slot snapshot bootstrap failed without an ambiguous CREATE result; retry is allowed only after the connector proves the configured slot is absent: {error}"
                                )
                            }
                        })?;
                        let snapshot = ExportedSnapshot::from_replication_slot(
                            &self.config.connection,
                            bootstrap,
                            guard,
                            self.snapshot_cleanup_timeout(),
                        )
                        .await?;
                        let snapshot_client = snapshot.client().await?;
                        let tables = Arc::new(
                            discover_replication_tables(&snapshot_client, self.resolved_tables().await?)
                                .await?,
                        );
                        if let LogicalDecoder::Pgoutput { publication } = decoder {
                            validate_pgoutput_publication(
                                &*snapshot_client,
                                publication,
                                &tables,
                                matches!(replication.plugin, super::super::src_stream::ReplicationPlugin::Auto),
                            )
                            .await?;
                        }
                        let snapshot_database_oid = database_oid(&snapshot_client).await?;
                        anyhow::ensure!(
                            snapshot_database_oid == source_identity.database_oid,
                            "PostgreSQL database identity changed while establishing the exact snapshot boundary"
                        );
                        drop(snapshot_client);
                        tracker
                            .mark_snapshot_ready(u64::try_from(snapshot.lsn)?, &tables)
                            .await?;
                        Ok(Arc::new(SnapshotStreamExecution {
                            tracker: tokio::sync::Mutex::new(tracker),
                            replay_identity: Arc::clone(&initialized_replay_identity),
                            snapshot: Mutex::new(Some(snapshot)),
                            tables,
                            start_lsn: Mutex::new(None),
                            source_identity,
                        }))
                    }
                    SnapshotStreamPreparation::Streaming { tracker, start_lsn } => {
                        let tables = Arc::new(preflight_tables);
                        tracker.validate_authoritative_tables(&tables)?;
                        Ok(Arc::new(SnapshotStreamExecution {
                            tracker: tokio::sync::Mutex::new(tracker),
                            replay_identity: Arc::clone(&initialized_replay_identity),
                            snapshot: Mutex::new(None),
                            tables,
                            start_lsn: Mutex::new(Some(start_lsn)),
                            source_identity,
                        }))
                    }
                }
            })
            .await
            .map(Arc::clone)
            .and_then(|execution| {
                if execution.replay_identity.as_ref() == replay_identity.as_ref() {
                    Ok(execution)
                } else {
                    Err(replication_safety_violation(anyhow::anyhow!(
                        "PostgreSQL batch_and_stream connector was prepared under a different replay-affecting delivery configuration"
                    )))
                }
            })
    }

    async fn prepare_stream_start(
        &self,
        ownership: &HeldReplicationOwnership,
        cancellation: &tokio_util::sync::CancellationToken,
    ) -> anyhow::Result<()> {
        let replication = &self.config.replication;
        let slot = super::super::src_stream::replication_slot(&ownership.delivery_id)?;
        self.stream_start_lsn
            .get_or_try_init(|| async {
                ownership.postgres_lease.ensure_held().await?;
                let connection = ownership.client.lock().await;
                let slot_exists =
                    replication_slot_exists(&connection, slot).await?;
                drop(connection);
                if slot_exists {
                    return Ok::<Option<u64>, anyhow::Error>(None);
                }
                let bootstrap = ReplicationSlotBootstrap::create(
                    &self.config.connection,
                    slot,
                    ownership.decoder.plugin(),
                    &ownership.source_identity.system(),
                    cancellation,
                    Duration::from_millis(replication.bootstrap_timeout_ms),
                )
                .await
                .map_err(|error| {
                    if error
                        .downcast_ref::<AmbiguousReplicationSlotCreation>()
                        .is_some()
                    {
                        anyhow::anyhow!(
                            "PostgreSQL stream slot creation has an ambiguous result; inspect the exact configured slot and deliberately reset it before retrying: {error}"
                        )
                    } else {
                        error
                    }
                })?;
                let start_lsn = bootstrap.consistent_lsn;
                drop(bootstrap);
                Ok(Some(start_lsn))
            })
            .await?;
        Ok(())
    }
}

fn replication_resource_key(source: &PostgresSourceIdentity, slot: &str) -> String {
    format!(
        "postgres-replication-{}-{}-{slot}",
        source.system_identifier, source.database_oid
    )
}

async fn persist_replication_resource_owner(
    durable: &DurableContext,
    resource_key: &str,
    source: &PostgresSourceIdentity,
    slot: &str,
) -> anyhow::Result<()> {
    let expected = PersistedReplicationResourceOwner {
        version: REPLICATION_RESOURCE_OWNER_VERSION,
        delivery_id: durable.delivery_id.to_string(),
        source: source.clone(),
        slot: slot.to_owned(),
    };
    if let Some(current) = durable.resource_storage.read(resource_key).await? {
        return validate_replication_resource_owner(&current.payload, &expected);
    }

    let payload = serde_json::to_vec(&expected)?;
    match durable
        .resource_storage
        .compare_exchange(resource_key, None, &payload)
        .await?
    {
        CompareExchangeResult::Applied(_) => Ok(()),
        CompareExchangeResult::Conflict(Some(current)) => {
            validate_replication_resource_owner(&current.payload, &expected)
        }
        CompareExchangeResult::Conflict(None) => anyhow::bail!(
            "PostgreSQL replication resource ownership changed while it was being claimed"
        ),
    }
}

fn validate_replication_resource_owner(
    payload: &[u8],
    expected: &PersistedReplicationResourceOwner,
) -> anyhow::Result<()> {
    let actual: PersistedReplicationResourceOwner = serde_json::from_slice(payload)?;
    anyhow::ensure!(
        actual.version == REPLICATION_RESOURCE_OWNER_VERSION,
        "unsupported PostgreSQL replication resource owner version {}",
        actual.version
    );
    anyhow::ensure!(
        actual.source == expected.source && actual.slot == expected.slot,
        "PostgreSQL replication resource ownership does not match its exact source identity and slot"
    );
    anyhow::ensure!(
        actual.delivery_id == expected.delivery_id,
        "PostgreSQL replication slot '{}' on the exact source is already owned by delivery '{}' and cannot be claimed by delivery '{}'",
        expected.slot,
        actual.delivery_id,
        expected.delivery_id
    );
    Ok(())
}

async fn database_oid(client: &tokio_postgres::Client) -> anyhow::Result<u32> {
    let row = observe_external_request(
        "postgres",
        "identify_database",
        client.query_typed_one(
            "SELECT oid FROM pg_catalog.pg_database WHERE datname = current_database()",
            &[],
        ),
    )
    .await?;
    let oid: u32 = row.get(0);
    anyhow::ensure!(oid != 0, "PostgreSQL returned an invalid database OID");
    Ok(oid)
}

async fn replication_slot_exists(
    client: &tokio_postgres::Client,
    slot: &str,
) -> anyhow::Result<bool> {
    let row = observe_external_request(
        "postgres",
        "inspect_replication_slot",
        client.query_typed_one(
            "SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_replication_slots WHERE slot_name = $1)",
            &[(&slot, tokio_postgres::types::Type::TEXT)],
        ),
    )
    .await?;
    Ok(row.get(0))
}

async fn identify_source(
    connection: &crate::connectors::postgres::common::PostgresConnectionConfig,
    client: &tokio_postgres::Client,
    cancellation: &tokio_util::sync::CancellationToken,
    timeout: Duration,
) -> anyhow::Result<PostgresSourceIdentity> {
    let database_oid = database_oid(client).await?;
    let system =
        ReplicationSlotBootstrap::identify_system(connection, cancellation, timeout).await?;
    anyhow::ensure!(
        system.database == connection.database,
        "PostgreSQL IDENTIFY_SYSTEM returned a different database"
    );
    Ok(PostgresSourceIdentity {
        system_identifier: system.system_identifier,
        database: system.database,
        database_oid,
    })
}

pub(super) fn classify_replication_connector_error(error: anyhow::Error) -> anyhow::Error {
    if is_replication_contract_violation(&error) || is_replication_safety_violation(&error) {
        anyhow::Error::new(transferia_core::failure::DataPlaneFailure::fatal(error))
    } else {
        error
    }
}

pub(super) fn require_replication_replay_identity(
    replay_identity: Option<Arc<str>>,
) -> anyhow::Result<Arc<str>> {
    let replay_identity = replay_identity.ok_or_else(|| {
        replication_safety_violation(anyhow::anyhow!(
            "PostgreSQL replication requires a non-secret replay identity bound to the complete replay-affecting delivery configuration"
        ))
    })?;
    if replay_identity.is_empty() {
        return Err(replication_safety_violation(anyhow::anyhow!(
            "PostgreSQL replication replay identity must not be empty"
        )));
    }
    Ok(replay_identity)
}

pub(super) async fn discover_validation_tables(
    client: &tokio_postgres::Client,
    configured: &[TableConfig],
    policy: UnsupportedTypePolicy,
) -> anyhow::Result<Vec<DiscoveredTable>> {
    // Keep Parse/Describe/Bind on one backend through transaction poolers.
    // This metadata-only transaction never exports or retains a snapshot.
    client
        .batch_execute("BEGIN TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
        .await?;
    let result = discover_tables(client, configured, policy).await;
    let rollback = client.batch_execute("ROLLBACK").await;
    let tables = result?;
    rollback?;
    Ok(tables)
}

async fn discover_tables(
    client: &tokio_postgres::Client,
    configured: &[TableConfig],
    policy: UnsupportedTypePolicy,
) -> anyhow::Result<Vec<DiscoveredTable>> {
    let mut tables = Vec::with_capacity(configured.len());
    for table in configured {
        tables.push(
            discover_table(client, table.clone(), policy)
                .await
                .map_err(|error| {
                    let diagnostic = error
                        .chain()
                        .find_map(|cause| cause.downcast_ref::<tokio_postgres::Error>())
                        .and_then(tokio_postgres::Error::as_db_error)
                        .map_or_else(
                            || format!("{error:#}"),
                            |database| {
                                format!(
                                    "{} (SQLSTATE {})",
                                    database.message(),
                                    database.code().code()
                                )
                            },
                        );
                    anyhow::anyhow!(
                        "PostgreSQL table '{}.{}' schema discovery failed: {diagnostic}",
                        table.schema,
                        table.name
                    )
                })?,
        );
    }
    Ok(tables)
}

// Called only on an idle connection. Snapshot discovery uses the existing
// exported transaction and must never commit/replace that snapshot.
async fn discover_replication_validation_tables(
    client: &tokio_postgres::Client,
    configured: &[TableConfig],
) -> anyhow::Result<Vec<DiscoveredTable>> {
    let tables = discover_validation_tables(client, configured, UnsupportedTypePolicy::Fail).await?;
    validate_replication_table_identities(&tables)?;
    Ok(tables)
}

async fn discover_replication_tables(
    client: &tokio_postgres::Client,
    configured: &[TableConfig],
) -> anyhow::Result<Vec<DiscoveredTable>> {
    let tables = discover_tables(client, configured, UnsupportedTypePolicy::Fail).await?;
    validate_replication_table_identities(&tables)?;
    Ok(tables)
}

pub(super) fn validate_replication_table_identities(
    tables: &[DiscoveredTable],
) -> anyhow::Result<()> {
    for table in tables {
        let name = format!("{}.{}", table.config.schema, table.config.name);
        match table.replica_identity.as_str() {
            "f" => {}
            "d" => anyhow::ensure!(
                table.schema.columns.iter().any(|column| column.primary_key),
                "PostgreSQL replication table '{name}' uses DEFAULT replica identity but has no primary key; configure REPLICA IDENTITY FULL so updates and deletes retain an exact old row identity"
            ),
            "i" => anyhow::bail!(
                "PostgreSQL replication table '{name}' uses REPLICA IDENTITY USING INDEX, which can differ from the declared primary key and cannot preserve primary-key row identity; use the primary-key DEFAULT identity or REPLICA IDENTITY FULL"
            ),
            "n" => anyhow::bail!(
                "PostgreSQL replication table '{name}' uses REPLICA IDENTITY NOTHING and cannot preserve old row identity; use the primary-key DEFAULT identity or REPLICA IDENTITY FULL"
            ),
            other => anyhow::bail!(
                "PostgreSQL replication table '{name}' returned unsupported replica identity '{other}'"
            ),
        }
    }
    Ok(())
}

fn build_delivery_discovery(
    replication: bool,
    delivery_type: DeliveryType,
    request: transferia_core::delivery::DeliveryDiscoveryRequest,
    tables: &[DiscoveredTable],
) -> anyhow::Result<DeliveryDiscovery> {
    let system_columns = if replication {
        POSTGRES_REPLICATION_SYSTEM_COLUMNS
    } else {
        POSTGRES_SNAPSHOT_SYSTEM_COLUMNS
    };
    let discovered_system_columns = system_columns
        .iter()
        .copied()
        .map(Into::into)
        .collect::<Vec<_>>();
    let datasets =
        tables
            .iter()
            .map(|table| {
                let mut incoming = incoming_user_schema(&table.schema);
                if replication {
                    if table.replica_identity_full {
                        incoming
                            .columns
                            .extend(table.schema.columns.iter().enumerate().map(
                                |(index, column)| {
                                    SchemaColumn::new(
                                        old_value_column_name(index),
                                        column.data_type.clone(),
                                        true,
                                    )
                                    .with_old_value_of(column.name.clone())
                                },
                            ));
                    } else {
                        incoming.columns.extend(
                            table
                                .schema
                                .columns
                                .iter()
                                .enumerate()
                                .filter(|(_, column)| column.primary_key)
                                .map(|(index, column)| {
                                    SchemaColumn::new(
                                        old_key_column_name(index),
                                        column.data_type.clone(),
                                        true,
                                    )
                                    .with_old_key_of(column.name.clone())
                                }),
                        );
                    }
                }
                incoming
                    .columns
                    .extend(POSTGRES_SOURCE_METADATA_COLUMNS.iter().map(|column| {
                        SchemaColumn::new(column.name.to_owned(), column.data_type.clone(), false)
                            .with_system_role(column.role)
                    }));
                incoming.columns.extend(system_columns.iter().map(|kind| {
                    SchemaColumn::new(kind.default_name().to_owned(), kind.data_type(), false)
                }));
                let mut stored = table.schema.clone();
                if request.keep_system_columns {
                    stored.columns.extend(
                        system_columns
                            .iter()
                            .filter(|kind| {
                                !matches!(
                                    kind,
                                    SystemColumnKind::ChangeOperation
                                        | SystemColumnKind::ChangedColumns
                                )
                            })
                            .map(|kind| {
                                SchemaColumn::new(
                                    kind.default_name().to_owned(),
                                    kind.data_type(),
                                    false,
                                )
                            }),
                    );
                }
                DiscoveredDataset {
                    namespace: Some(Arc::from(table.config.schema.as_str())),
                    update_policy: transferia_core::delivery::UpdatePolicy::Strict,
                    role: DatasetRole::Main,
                    name: Arc::from(table.config.name.as_str()),
                    incoming_schema: incoming,
                    stored_schema: stored,
                    system_columns: discovered_system_columns.clone(),
                }
            })
            .collect();
    let table_partitions = || {
        (0..tables.len())
            .map(i64::try_from)
            .collect::<Result<Vec<_>, _>>()
    };
    let source_topology = match (replication, delivery_type) {
        (false, DeliveryType::Batch) | (true, DeliveryType::BatchAndStream) => {
            SourceTopology::CoLocatedStaticPartitions(table_partitions()?)
        }
        (true, DeliveryType::Stream) => SourceTopology::StaticPartitions(vec![0]),
        _ => anyhow::bail!(
            "PostgreSQL source configuration does not support delivery type '{}'",
            delivery_type.label()
        ),
    };
    Ok(DeliveryDiscovery {
        source_name: Arc::from("postgres"),
        source_topology,
        schema_origin: SchemaOrigin::SourceNative,
        keep_system_columns: request.keep_system_columns,
        datasets,
        performance_advice: Vec::new(),
    })
}

struct PostgresMetadataReader {
    config: PostgresSourceConfig,
    delivery_type: DeliveryType,
    state: tokio::sync::Mutex<PostgresMetadataState>,
}

struct PostgresMetadataState {
    client: Option<super::super::common::OwnedConnection>,
    tables: std::collections::BTreeMap<transferia_registry::TableIdentity, DiscoveredTable>,
}

impl transferia_registry::SourceMetadataReader for PostgresMetadataReader {
    fn list_tables(
        &self,
        cancellation: tokio_util::sync::CancellationToken,
    ) -> BoxFuture<'_, anyhow::Result<Vec<transferia_registry::TableIdentity>>> {
        Box::pin(async move {
            tokio::select! {
                biased;
                () = cancellation.cancelled() => anyhow::bail!("Table discovery cancelled"),
                result = super::super::common::list_tables(&self.config.connection) => result,
            }
        })
    }

    fn sample_table(
        &self,
        table: transferia_registry::TableIdentity,
        limits: transferia_registry::TableSampleLimits,
        cancellation: tokio_util::sync::CancellationToken,
    ) -> BoxFuture<'_, anyhow::Result<transferia_core::TableData>> {
        Box::pin(async move {
            let cached = tokio::select! {
                biased;
                () = cancellation.cancelled() => anyhow::bail!("PostgreSQL metadata read cancelled"),
                cached = self.state.lock() => cached,
            };
            let discovered = cached
                .tables
                .get(&table)
                .cloned()
                .ok_or_else(|| anyhow::anyhow!("Load this table's schema before preview"))?;
            drop(cached);
            super::super::src_batch::sample_with_metadata(
                self.config.clone(),
                self.delivery_type,
                table,
                limits,
                cancellation,
                Some(discovered),
            )
            .await
        })
    }
    fn includes_table(&self, table: &transferia_registry::TableIdentity, hide: bool) -> bool {
        !hide || (table.namespace != "information_schema" && !table.namespace.starts_with("pg_"))
    }

    fn load_tables(
        &self,
        tables: Vec<transferia_registry::TableIdentity>,
        cancellation: tokio_util::sync::CancellationToken,
    ) -> BoxFuture<
        '_,
        anyhow::Result<
            std::collections::BTreeMap<transferia_registry::TableIdentity, Result<(), String>>,
        >,
    > {
        Box::pin(async move {
            let mut state = tokio::select! {
                biased;
                () = cancellation.cancelled() => anyhow::bail!("PostgreSQL metadata loading cancelled"),
                state = self.state.lock() => state,
            };
            let mut results = std::collections::BTreeMap::new();
            let missing = tables
                .into_iter()
                .filter(|table| {
                    if state.tables.contains_key(table) {
                        results.insert(table.clone(), Ok(()));
                        false
                    } else {
                        true
                    }
                })
                .collect::<Vec<_>>();
            if missing.is_empty() {
                return Ok(results);
            }
            // A cancelled query drops its connection, never leaves an open
            // metadata transaction to contaminate the next request.
            let client = match state.client.take().filter(|client| !client.is_closed()) {
                Some(client) => client,
                None => tokio::select! {
                    () = cancellation.cancelled() => anyhow::bail!("PostgreSQL metadata loading cancelled"),
                    result = observe_external_request("postgres", "connect_metadata", super::super::common::connect_owned(&self.config.connection)) => result?,
                },
            };
            let result = tokio::select! {
                biased;
                () = cancellation.cancelled() => anyhow::bail!("PostgreSQL metadata loading cancelled"),
                result = super::metadata::discover_tables(&client, &missing, self.config.unsupported_type_policy(self.delivery_type)?) => result,
            };
            let tables = result?;
            state.client = Some(client);
            for (table, discovered) in tables {
                let discovered = discovered.and_then(|discovered| {
                    if self.delivery_type != DeliveryType::Batch {
                        validate_replication_table_identities(std::slice::from_ref(&discovered))?;
                    }
                    Ok(discovered)
                });
                results.insert(
                    table.clone(),
                    discovered
                        .map(|discovered| {
                            state.tables.insert(table, discovered);
                        })
                        .map_err(|error| format!("{error:#}")),
                );
            }
            drop(state);
            Ok(results)
        })
    }

    fn discovery(
        &self,
        selected: Vec<transferia_registry::TableIdentity>,
        request: transferia_core::delivery::DeliveryDiscoveryRequest,
        cancellation: tokio_util::sync::CancellationToken,
    ) -> BoxFuture<'_, anyhow::Result<DeliveryDiscovery>> {
        Box::pin(async move {
            let state = tokio::select! {
                biased;
                () = cancellation.cancelled() => anyhow::bail!("PostgreSQL metadata validation cancelled"),
                state = self.state.lock() => state,
            };
            let tables = selected
                .iter()
                .map(|table| {
                    state.tables.get(table).cloned().ok_or_else(|| {
                        anyhow::anyhow!("Metadata is not loaded for {}", table.qualified_name())
                    })
                })
                .collect::<anyhow::Result<Vec<_>>>()?;
            let replication = self.delivery_type != DeliveryType::Batch;
            if replication {
                validate_replication_table_identities(&tables)?;
                if let super::super::src_stream::ReplicationPlugin::Pgoutput { publication } =
                    &self.config.replication.plugin
                {
                    tokio::select! {
                        () = cancellation.cancelled() => anyhow::bail!("PostgreSQL metadata validation cancelled"),
                        result = async {
                            let client = observe_external_request("postgres", "connect_metadata_validation", super::super::common::connect_owned(&self.config.connection)).await?;
                            validate_pgoutput_publication(&*client, publication, &tables, false).await
                        } => result?,
                    }
                }
            }
            build_delivery_discovery(replication, self.delivery_type, request, &tables)
        })
    }
}

impl SourceConnector for PostgresSourceConnector {
    fn metadata_reader(
        &self,
        delivery_type: DeliveryType,
    ) -> anyhow::Result<Option<Arc<dyn transferia_registry::SourceMetadataReader>>> {
        self.bind_delivery_type(delivery_type)?;
        Ok(Some(Arc::new(PostgresMetadataReader {
            config: self.config.clone(),
            delivery_type,
            state: tokio::sync::Mutex::new(PostgresMetadataState {
                client: None,
                tables: std::collections::BTreeMap::new(),
            }),
        })))
    }
    fn compatibility(
        &self,
        delivery_type: transferia_delivery_contracts::DeliveryType,
    ) -> EndpointDescriptor {
        EndpointDescriptor::Postgres(SourceDescriptor {
            behavior: if delivery_type == DeliveryType::Batch {
                SourceBehavior::FiniteAppendOnlyRows
            } else {
                SourceBehavior::ChangelogRows
            },
            delivery_modes: SourceDeliveryModes::BATCH_AND_STREAM,
        })
    }

    fn delivery_discovery(
        &self,
        context: SourceDiscoveryContext,
    ) -> BoxFuture<'_, anyhow::Result<DeliveryDiscovery>> {
        Box::pin(async move {
            let SourceDiscoveryContext {
                request,
                cancellation,
                delivery_type,
            } = context;
            let tables = tokio::select! { biased; () = cancellation.cancelled() => anyhow::bail!("PostgreSQL discovery cancelled"), tables = self.discovered_tables(delivery_type) => tables? };
            build_delivery_discovery(
                delivery_type != DeliveryType::Batch,
                delivery_type,
                request,
                &tables,
            )
        })
    }

    fn prepare_execution(
        &self,
        context: SourceExecutionContext,
    ) -> BoxFuture<'_, anyhow::Result<Option<PreparedSourceExecution>>> {
        Box::pin(async move {
            self.bind_delivery_type(context.delivery_type)?;
            let replay_identity = if context.delivery_type == DeliveryType::Batch {
                None
            } else {
                Some(
                    require_replication_replay_identity(context.replay_identity.clone())
                        .map_err(classify_replication_connector_error)?,
                )
            };
            let replication_ownership = if context.delivery_type == DeliveryType::Batch {
                None
            } else {
                Some(
                    self.ensure_replication_resource_ownership(
                        &context.durable,
                        &context.cancellation,
                    )
                    .await?,
                )
            };
            let source_identity =
                replication_ownership.map(|ownership| ownership.source_identity.clone());
            if context.delivery_type == DeliveryType::Stream {
                let ownership = replication_ownership.ok_or_else(|| {
                    replication_safety_violation(anyhow::anyhow!(
                        "PostgreSQL replication resource ownership is missing"
                    ))
                })?;
                self.prepare_stream_start(ownership, &context.cancellation)
                    .await
                    .map_err(classify_replication_connector_error)?;
                return Ok(None);
            }
            if context.delivery_type == DeliveryType::Batch {
                let result = tokio::select! {
                    biased;
                    () = context.cancellation.cancelled() => Err(anyhow::anyhow!("PostgreSQL snapshot planning cancelled")),
                    result = self.batch_snapshot_plan() => result,
                };
                let plan = match result {
                    Ok(plan) => plan,
                    Err(error) => {
                        if let Some(snapshot) = self.exported_snapshot.get() {
                            if let Err(cleanup_error) = snapshot.abort(self.snapshot_cleanup_timeout()).await {
                                tracing::error!(error = %cleanup_error, "Snapshot abort released connections but found invalid ownership state");
                            }
                        }
                        return Err(error);
                    }
                };
                let mut discovery = build_delivery_discovery(false, DeliveryType::Batch, context.request, &plan.tables)?;
                discovery.source_topology = plan.topology()?;
                let remaining_phases = self.execution_phases(DeliveryType::Batch, &discovery)?;
                return Ok(Some(PreparedSourceExecution { discovery, remaining_phases }));
            }
            let source_identity = source_identity.ok_or_else(|| {
                anyhow::anyhow!("PostgreSQL replication configuration is missing")
            })?;
            let replay_identity = replay_identity.ok_or_else(|| {
                classify_replication_connector_error(replication_safety_violation(anyhow::anyhow!(
                    "PostgreSQL batch_and_stream replay identity is missing after validation"
                )))
            })?;
            let initialized = tokio::select! {
                biased;
                () = context.cancellation.cancelled() => Err(anyhow::anyhow!("PostgreSQL snapshot initialization cancelled")),
                result = self.snapshot_stream_execution(
                    context.durable,
                    context.cancellation.clone(),
                    source_identity,
                    replay_identity,
                ) => result,
            };
            let execution = match initialized {
                Ok(execution) => execution,
                Err(error) => {
                    let snapshot = self.snapshot_stream.get().and_then(|execution| {
                        execution.snapshot.lock().unwrap_or_else(std::sync::PoisonError::into_inner).clone()
                    });
                    if let Some(snapshot) = snapshot {
                        if let Err(cleanup_error) = snapshot.abort(self.snapshot_cleanup_timeout()).await {
                            tracing::error!(error = %cleanup_error, "Snapshot abort released connections but found invalid ownership state");
                        }
                    }
                    return Err(classify_replication_connector_error(error));
                }
            };
            let mut discovery = build_delivery_discovery(
                true,
                DeliveryType::BatchAndStream,
                context.request,
                &execution.tables,
            )?;
            let streaming = execution
                .start_lsn
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .is_some();
            if !streaming {
                let snapshot = execution.snapshot.lock()
                    .map_err(|_| anyhow::anyhow!("PostgreSQL snapshot state is poisoned"))?
                    .clone().ok_or_else(|| anyhow::anyhow!("PostgreSQL snapshot owner is unavailable"))?;
                let result = tokio::select! {
                    biased;
                    () = context.cancellation.cancelled() => Err(anyhow::anyhow!("PostgreSQL snapshot planning cancelled")),
                    result = self.prepare_snapshot_plan(Arc::clone(&snapshot), Arc::clone(&execution.tables)) => result,
                };
                let plan = match result {
                    Ok(plan) => plan,
                    Err(error) => {
                        if let Err(cleanup_error) = snapshot.abort(self.snapshot_cleanup_timeout()).await {
                            tracing::error!(error = %cleanup_error, "Snapshot abort released connections but found invalid ownership state");
                        }
                        return Err(error);
                    }
                };
                discovery.source_topology = plan.topology()?;
            }
            let mut remaining_phases = self.execution_phases(DeliveryType::BatchAndStream, &discovery)?;
            if streaming {
                remaining_phases.remove(0);
            }
            Ok(Some(PreparedSourceExecution {
                discovery,
                remaining_phases,
            }))
        })
    }

    fn execution_phases(
        &self,
        delivery_type: DeliveryType,
        discovery: &DeliveryDiscovery,
    ) -> anyhow::Result<Vec<SourceExecutionPhase>> {
        Ok(match delivery_type {
            DeliveryType::Batch => vec![SourceExecutionPhase {
                phase: SourcePhase::Snapshot,
                topology: discovery.source_topology.clone(),
                finite: true,
            }],
            DeliveryType::Stream => vec![SourceExecutionPhase {
                phase: SourcePhase::Stream,
                topology: discovery.source_topology.clone(),
                finite: false,
            }],
            DeliveryType::BatchAndStream => vec![
                SourceExecutionPhase {
                    phase: SourcePhase::Snapshot,
                    topology: discovery.source_topology.clone(),
                    finite: true,
                },
                SourceExecutionPhase {
                    phase: SourcePhase::Stream,
                    topology: SourceTopology::CoLocatedStaticPartitions(vec![0]),
                    finite: false,
                },
            ],
        })
    }

    fn complete_execution_phase(
        &self,
        phase: SourcePhase,
        _durable: transferia_registry::durable::DurableContext,
        _cancellation: tokio_util::sync::CancellationToken,
    ) -> BoxFuture<'_, anyhow::Result<()>> {
        Box::pin(async move {
            if phase != SourcePhase::Snapshot {
                return Ok(());
            }
            let plan = self.snapshot_plan.get().ok_or_else(|| anyhow::anyhow!("PostgreSQL snapshot queues were not prepared"))?;
            for queue in &plan.queues { queue.ensure_complete()?; }
            if self.delivery_type.get() == Some(&DeliveryType::Batch) {
                return plan.snapshot.close(Duration::from_millis(self.config.replication.bootstrap_timeout_ms)).await;
            }
            let replication = &self.config.replication;
            let execution = self
                .snapshot_stream
                .get()
                .ok_or_else(|| {
                    replication_safety_violation(anyhow::anyhow!(
                        "PostgreSQL batch_and_stream execution was not prepared"
                    ))
                })
                .map_err(classify_replication_connector_error)?;
            let start_lsn = {
                let mut tracker = execution.tracker.lock().await;
                match tracker.streaming_lsn() {
                    Some(lsn) => lsn,
                    None => tracker
                        .mark_streaming()
                        .await
                        .map_err(classify_replication_connector_error)?,
                }
            };
            *execution
                .start_lsn
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(start_lsn);
            let snapshot = execution
                .snapshot
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .clone();
            if let Some(snapshot) = snapshot {
                snapshot
                    .close(Duration::from_millis(
                        replication.bootstrap_timeout_ms,
                    ))
                    .await?;
                execution
                    .snapshot
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .take();
            }
            Ok(())
        })
    }

    fn build_source(
        &self,
        context: SourceBuildContext,
    ) -> BoxFuture<'_, anyhow::Result<Box<dyn Source>>> {
        let cancellation = context.cancellation.clone();
        let snapshot = context.phase == SourcePhase::Snapshot;
        let build = async move {
            self.bind_delivery_type(context.delivery_type)?;
            let partition_id = context.partition_id;
            let replay_identity = if context.delivery_type == DeliveryType::Batch {
                None
            } else {
                Some(
                    require_replication_replay_identity(context.replay_identity.clone())
                        .map_err(classify_replication_connector_error)?,
                )
            };
            let replication_ownership = if context.delivery_type == DeliveryType::Batch {
                None
            } else {
                Some(
                    self.ensure_replication_resource_ownership(
                        &context.durable,
                        &context.cancellation,
                    )
                    .await?,
                )
            };
            let snapshot_stream = if context.delivery_type == DeliveryType::BatchAndStream {
                Some(
                    self.snapshot_stream
                        .get()
                        .ok_or_else(|| {
                            replication_safety_violation(anyhow::anyhow!(
                                "PostgreSQL batch_and_stream execution was not prepared"
                            ))
                        })
                        .map_err(classify_replication_connector_error)?,
                )
            } else {
                None
            };
            if let Some(execution) = snapshot_stream {
                let expected_replay_identity = replay_identity.as_deref().ok_or_else(|| {
                    classify_replication_connector_error(replication_safety_violation(
                        anyhow::anyhow!(
                            "PostgreSQL batch_and_stream replay identity is missing after validation"
                        ),
                    ))
                })?;
                if execution.replay_identity.as_ref() != expected_replay_identity {
                    return Err(classify_replication_connector_error(
                        replication_safety_violation(anyhow::anyhow!(
                            "PostgreSQL batch_and_stream source was built under a different replay-affecting delivery configuration"
                        )),
                    ));
                }
            }
            let tables = match snapshot_stream {
                Some(execution) => Arc::clone(&execution.tables),
                None => self.discovered_tables(context.delivery_type).await?,
            };
            let counters = self.counters(partition_id);
            self.metrics
                .register_source(partition_id, Arc::clone(&counters));
            if context.delivery_type != DeliveryType::Batch {
                let replication = &self.config.replication;
                let replay_identity = replay_identity.ok_or_else(|| {
                    classify_replication_connector_error(replication_safety_violation(
                        anyhow::anyhow!(
                            "PostgreSQL replication replay identity is missing after validation"
                        ),
                    ))
                })?;
                if context.phase == SourcePhase::Stream {
                    anyhow::ensure!(
                        partition_id == 0,
                        "PostgreSQL replication has exactly one stream partition"
                    );
                    let start_lsn = snapshot_stream
                        .map(|execution| {
                            execution
                                .start_lsn
                                .lock()
                                .unwrap_or_else(std::sync::PoisonError::into_inner)
                                .ok_or_else(|| {
                                    replication_safety_violation(anyhow::anyhow!(
                                        "PostgreSQL snapshot phase has not committed its WAL handoff"
                                    ))
                                })
                        })
                        .transpose()
                        .map_err(classify_replication_connector_error)?
                        .or_else(|| self.stream_start_lsn.get().copied().flatten());
                    let source_identity = match snapshot_stream {
                        Some(execution) => execution.source_identity.clone(),
                        None => replication_ownership
                            .map(|ownership| ownership.source_identity.clone())
                            .ok_or_else(|| {
                                replication_safety_violation(anyhow::anyhow!(
                                    "PostgreSQL replication resource ownership is missing"
                                ))
                            })
                            .map_err(classify_replication_connector_error)?,
                    };
                    let client = replication_ownership
                        .map(|ownership| Arc::clone(&ownership.client))
                        .ok_or_else(|| {
                            replication_safety_violation(anyhow::anyhow!(
                                "PostgreSQL replication execution lease is missing"
                            ))
                        })
                        .map_err(classify_replication_connector_error)?;
                    let source = PostgresReplicationSource::new(
                        client,
                        Arc::clone(
                            &replication_ownership
                                .ok_or_else(|| {
                                    anyhow::anyhow!("PostgreSQL replication ownership is missing")
                                })?
                                .postgres_lease,
                        ),
                        replication.clone(),
                        replication_ownership
                            .ok_or_else(|| {
                                anyhow::anyhow!("PostgreSQL replication ownership is missing")
                            })?
                            .decoder
                            .clone(),
                        source_identity,
                        Arc::from(self.config.connection.database.as_str()),
                        tables.as_ref().clone(),
                        counters,
                        context.cancellation,
                        context.durable,
                        start_lsn,
                        replay_identity,
                    )
                    .await
                    .map_err(classify_replication_connector_error)?;
                    return Ok(
                        Box::new(source.observe_statistics(self.config.connection.clone()))
                            as Box<dyn Source>,
                    );
                }
                anyhow::ensure!(
                    context.delivery_type == DeliveryType::BatchAndStream
                        && context.phase == SourcePhase::Snapshot,
                    "PostgreSQL replication configuration supports snapshot reads only in batch_and_stream mode"
                );
            }
            let execution = match snapshot_stream {
                Some(stream) => {
                    anyhow::ensure!(stream.snapshot.lock().map_err(|_| anyhow::anyhow!("PostgreSQL snapshot owner state is poisoned"))?.is_some(),
                        "PostgreSQL snapshot owner is unavailable; completed snapshots cannot be replayed");
                    self.snapshot_plan.get().cloned().ok_or_else(|| {
                        anyhow::anyhow!("PostgreSQL snapshot queues were not prepared")
                    })?
                }
                None => self.batch_snapshot_plan().await?,
            };
            let (table_index, lane) = *execution
                .lanes
                .get(usize::try_from(partition_id)?)
                .ok_or_else(|| {
                    anyhow::anyhow!("PostgreSQL snapshot lane {partition_id} does not exist")
                })?;
            let table = execution.tables[table_index].clone();
            let client = observe_external_request("postgres", "connect_snapshot_lane", connect_owned(&self.config.connection)).await?
                .with_cancellation_timeout(self.snapshot_cleanup_timeout())?;
            Ok(Box::new(
                PostgresSource::new(
                    client,
                    Arc::clone(&execution.snapshot),
                    partition_id,
                    Arc::clone(&execution.queues[table_index]),
                    lane,
                    Arc::clone(&execution.prepared[table_index]),
                    table,
                    self.config.connection.database.clone(),
                    self.config.batch_rows,
                    self.config.copy_to_format,
                    self.config.unsupported_type_policy(context.delivery_type)?,
                    counters,
                    snapshot_stream.is_some(),
                )
                .await?,
            ) as Box<dyn Source>)
        };
        Box::pin(async move {
            if snapshot {
                // Construction can block before the pipeline owns a Source.
                // Dropping this future releases an unpublished lane and lets
                // its OwnedConnection send bounded PostgreSQL cancellation.
                tokio::select! {
                    biased;
                    () = cancellation.cancelled() => anyhow::bail!("PostgreSQL snapshot source construction cancelled"),
                    result = build => result,
                }
            } else {
                build.await
            }
        })
    }

    fn build_speedtest_source(
        &self,
        context: SourceBuildContext,
    ) -> BoxFuture<'_, anyhow::Result<Box<dyn Source>>> {
        if context.delivery_type != DeliveryType::Batch {
            return Box::pin(async {
                anyhow::bail!(
                    "PostgreSQL replication speedtest requires an isolated replication slot"
                )
            });
        }
        self.build_source(context)
    }

    fn parser(&self) -> Arc<dyn transferia_delivery_contracts::parser::ParserFactory> {
        self.parser_plan.parser()
    }

    fn parses_rows(&self) -> bool {
        self.parser_plan.parses_rows()
    }
}

pub fn incoming_user_schema(stored: &DatasetSchema) -> DatasetSchema {
    // Snapshot and CDC expose one stable Arrow user schema. CDC needs nullable
    // incoming fields for unchanged TOAST values; snapshots use the same
    // representation so consumers cannot distinguish the modes by data fields.
    let mut incoming = stored.clone();
    for column in &mut incoming.columns {
        column.nullable = true;
    }
    incoming
}

pub async fn discover_table(
    client: &tokio_postgres::Client,
    table: TableConfig,
    policy: UnsupportedTypePolicy,
) -> anyhow::Result<DiscoveredTable> {
    let query = format!(
        "SELECT * FROM {}.{} LIMIT 0",
        quote_identifier(&table.schema),
        quote_identifier(&table.name)
    );
    let statement = client.prepare(&query).await.with_context(|| {
        format!(
            "cannot inspect PostgreSQL table '{}.{}'",
            table.schema, table.name
        )
    })?;
    anyhow::ensure!(
        !statement.columns().is_empty(),
        "PostgreSQL table '{}.{}' has no columns",
        table.schema,
        table.name
    );
    if policy == UnsupportedTypePolicy::ToString {
        let projection =
            super::super::src_batch::source_select_projection(statement.columns(), policy)?;
        client
            .prepare(&format!(
                "SELECT {projection} FROM {}.{} LIMIT 0",
                quote_identifier(&table.schema),
                quote_identifier(&table.name)
            ))
            .await
            .context("cannot prepare explicit PostgreSQL to_string projection")?;
    }
    let nullability = client.query(
        "SELECT column_name, is_nullable OPERATOR(pg_catalog.=) 'YES' FROM information_schema.columns WHERE table_schema OPERATOR(pg_catalog.=) $1 AND table_name OPERATOR(pg_catalog.=) $2",
        &[&table.schema, &table.name],
    ).await?.into_iter().map(|row| (row.get::<_, String>(0), row.get::<_, bool>(1))).collect::<HashMap<_, _>>();
    let physical_types = client
        .query(
            "SELECT a.attname, a.atttypid, EXISTS (\
                 SELECT 1 FROM pg_catalog.pg_index AS i \
                 WHERE i.indrelid OPERATOR(pg_catalog.=) c.oid AND i.indisprimary AND a.attnum OPERATOR(pg_catalog.=) ANY(i.indkey)\
             ) AS primary_key, a.attlen, pg_catalog.format_type(a.atttypid, a.atttypmod) AS source_type, \
             (WITH RECURSIVE resolved(oid, modifier) AS ( \
                 SELECT a.atttypid, a.atttypmod UNION ALL \
                 SELECT t.typbasetype, CASE WHEN r.modifier OPERATOR(pg_catalog.>=) 0 THEN r.modifier ELSE t.typtypmod END \
                 FROM resolved r JOIN pg_catalog.pg_type t ON t.oid OPERATOR(pg_catalog.=) r.oid WHERE t.typbasetype OPERATOR(pg_catalog.<>) 0 \
              ) SELECT r.modifier FROM resolved r JOIN pg_catalog.pg_type t ON t.oid OPERATOR(pg_catalog.=) r.oid WHERE t.typbasetype OPERATOR(pg_catalog.=) 0) AS effective_typmod \
             FROM pg_catalog.pg_attribute AS a \
             JOIN pg_catalog.pg_class AS c ON c.oid OPERATOR(pg_catalog.=) a.attrelid \
             JOIN pg_catalog.pg_namespace AS n ON n.oid OPERATOR(pg_catalog.=) c.relnamespace \
             WHERE n.nspname OPERATOR(pg_catalog.=) $1 AND c.relname OPERATOR(pg_catalog.=) $2 \
               AND a.attnum OPERATOR(pg_catalog.>) 0 AND NOT a.attisdropped \
             ORDER BY a.attnum",
            &[&table.schema, &table.name],
        )
        .await?;
    let relation = client
        .query_one(
            "SELECT c.oid, c.relreplident::pg_catalog.text FROM pg_catalog.pg_class AS c JOIN pg_catalog.pg_namespace AS n ON n.oid OPERATOR(pg_catalog.=) c.relnamespace WHERE n.nspname OPERATOR(pg_catalog.=) $1 AND c.relname OPERATOR(pg_catalog.=) $2",
            &[&table.schema, &table.name],
        )
        .await?;
    let relation_oid = relation.get::<_, u32>(0);
    let replica_identity = relation.get::<_, String>(1);
    anyhow::ensure!(
        matches!(replica_identity.as_str(), "d" | "n" | "f" | "i"),
        "PostgreSQL table '{}.{}' returned unsupported replica identity '{}'",
        table.schema,
        table.name,
        replica_identity,
    );
    anyhow::ensure!(
        physical_types.len() == statement.columns().len(),
        "PostgreSQL physical schema for '{}.{}' has {} columns, query declared {}",
        table.schema,
        table.name,
        physical_types.len(),
        statement.columns().len()
    );
    let columns = statement
        .columns()
        .iter()
        .zip(&physical_types)
        .map(|(column, physical)| {
            validate_identifier("column", column.name())?;
            let nullable = *nullability.get(column.name()).ok_or_else(|| {
                anyhow::anyhow!(
                    "missing nullability metadata for column '{}'",
                    column.name()
                )
            })?;
            let mut schema_column = SchemaColumn::new(
                column.name().to_owned(),
                policy.arrow_type_with_modifier(column.type_(), physical.try_get("effective_typmod")?).with_context(|| {
                    format!("column '{}' type '{}'", column.name(), column.type_())
                })?,
                nullable,
            )
            .with_constraints(physical.get::<_, bool>(2), false, None);
            // pgoutput only emits unchanged TOAST for varlena (attlen = -1).
            // Fixed-width domains/enums/extensions are covered by the catalog,
            // independent of our Arrow conversion or any current datum size.
            schema_column.always_present_on_update = physical.try_get::<_, i16>(3)? > 0;
            schema_column.source_type = Some(physical.try_get("source_type")?);
            Ok(schema_column)
        })
        .collect::<anyhow::Result<Vec<_>>>()?;
    let type_oids = physical_types
        .iter()
        .zip(statement.columns())
        .map(|(row, column)| {
            let name: String = row.get(0);
            anyhow::ensure!(
                name == column.name(),
                "PostgreSQL physical/query schema order differs at '{}' versus '{}'",
                name,
                column.name()
            );
            Ok(row.get::<_, u32>(1))
        })
        .collect::<anyhow::Result<Vec<_>>>()?;
    assemble_metadata_table(table, columns, type_oids, replica_identity, relation_oid)
}

pub(super) fn assemble_metadata_table(
    table: TableConfig,
    mut columns: Vec<SchemaColumn>,
    type_oids: Vec<u32>,
    replica_identity: String,
    relation_oid: u32,
) -> anyhow::Result<DiscoveredTable> {
    anyhow::ensure!(
        !columns.is_empty() && columns.len() == type_oids.len(),
        "PostgreSQL table '{}.{}' has incomplete column metadata",
        table.schema,
        table.name
    );
    anyhow::ensure!(
        matches!(replica_identity.as_str(), "d" | "n" | "f" | "i"),
        "PostgreSQL table '{}.{}' returned unsupported replica identity '{}'",
        table.schema,
        table.name,
        replica_identity
    );
    for index in 0..columns.len() {
        for reserved in [old_value_column_name(index), old_key_column_name(index)] {
            anyhow::ensure!(
                columns.iter().all(|column| column.name != reserved),
                "PostgreSQL table '{}.{}' column '{}' conflicts with a reserved CDC control column name",
                table.schema,
                table.name,
                reserved,
            );
        }
    }
    // Both individual and batched discovery pass this boundary. The guarantee
    // describes normalized CDC output, not physical new-tuple TOAST eligibility.
    for column in &mut columns {
        column.update_value_presence = if replica_identity == "f" || column.always_present_on_update
        {
            transferia_core::ValuePresence::Guaranteed
        } else {
            transferia_core::ValuePresence::MayBeAbsent
        };
        column.delete_value_presence =
            if replica_identity == "f" || (replica_identity == "d" && column.primary_key) {
                transferia_core::ValuePresence::Guaranteed
            } else {
                transferia_core::ValuePresence::MayBeAbsent
            };
    }
    Ok(DiscoveredTable {
        config: table,
        schema: DatasetSchema::new(columns),
        type_oids,
        replica_identity_full: replica_identity == "f",
        replica_identity,
        relation_oid,
    })
}

pub fn old_value_column_name(index: usize) -> String {
    format!("_system_old_value_{index}")
}

pub fn old_key_column_name(index: usize) -> String {
    format!("_system_old_key_{index}")
}
