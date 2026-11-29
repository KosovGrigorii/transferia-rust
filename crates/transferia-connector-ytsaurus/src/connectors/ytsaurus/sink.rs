use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use arrow::array::{
    Array, ArrayRef, BinaryArray, Date32Array, LargeBinaryArray, LargeStringArray, StringArray,
    TimestampMicrosecondBuilder, TimestampSecondArray,
};
use arrow::compute;
use arrow::datatypes::{DataType, Schema, TimeUnit};
use arrow::ipc::writer::StreamWriter;
use arrow::record_batch::RecordBatch;
use futures_util::future::BoxFuture;
use futures_util::stream::{self, StreamExt as _};
use sha2::{Digest as _, Sha256};
use tokio::sync::mpsc;
use uuid::Uuid;

use super::client::{classify_http_failure, YTsaurusClient};
use super::config::{
    YTsaurusBigValuePolicy, YTsaurusOptimizeFor, YTsaurusPrimaryKeySemantics, YTsaurusSinkConfig,
};
use super::native_rpc::{NativeDynamicWriter, NativeRowModification};
use super::schema::{
    arrow_to_yt, parse_schema, schema_to_yt, schemas_equal, sorted_unique_schema_to_yt,
    storage_data_types_equal, validate_column_name, MAX_COLUMNS, YT_DATE_UPPER_BOUND_DAYS,
    YT_TIMESTAMP_UPPER_BOUND_MICROSECONDS,
};
use super::yt_wire::encode_wire_batch;
use crate::metrics::SinkCounters;
use transferia_core::delivery::{
    validate_batch_against_discovery, validate_stored_projection, ArrowTypeFamily,
    DeliveryDiscovery, NameSyntax, PerformanceAdvice, PerformanceAdviceSeverity, SinkLimits,
    SinkLimitsDescription, TextLimit,
};
use transferia_core::failure::DataPlaneFailure;
use transferia_core::sink::{Delivery, Sink, SinkEvent, SinkIo};
use transferia_core::{project_sink_batch, ProjectedSinkBatch, SystemColumnKind};
use transferia_delivery_contracts::semantics::{EndpointDescriptor, YTsaurusSinkMode};
use transferia_registry::{
    SinkBuildContext, SinkConnector, SinkPrepare, SinkSpeedtestIsolation,
    SinkSpeedtestIsolationSafety, SnapshotDatasetRowCount, SnapshotRowCountStrategy,
    SpeedtestPhysicalTarget,
};

const MAX_STATIC_ROW_WEIGHT: usize = 128 * 1024 * 1024;
const MAX_DYNAMIC_VALUE_BYTES: usize = 16 * 1024 * 1024;

pub struct YTsaurusSinkConnector {
    config: Arc<YTsaurusSinkConfig>,
    client: YTsaurusClient,
    table_attributes: Arc<BTreeMap<String, serde_json::Value>>,
    writer_spec: Arc<BTreeMap<String, serde_json::Value>>,
    speedtest_scope: Option<Arc<YTsaurusSpeedtestScope>>,
}

pub(super) struct YTsaurusSpeedtestScope {
    pub(super) root: Arc<str>,
    pub(super) owner: Arc<str>,
    pub(super) create_mutation_id: Arc<str>,
    pub(super) remove_mutation_id: Arc<str>,
    pub(super) datasets: BTreeSet<Arc<str>>,
    pub(super) physical_targets: BTreeSet<(Arc<str>, Arc<str>)>,
    pub(super) creation_attempted: AtomicBool,
    pub(super) cleaned: AtomicBool,
}

pub(super) trait YTsaurusSpeedtestClient {
    fn create_root<'a>(
        &'a self,
        path: &'a str,
        owner: &'a str,
        mutation_id: &'a str,
    ) -> BoxFuture<'a, anyhow::Result<()>>;

    fn root_attributes<'a>(
        &'a self,
        path: &'a str,
    ) -> BoxFuture<'a, anyhow::Result<serde_json::Value>>;

    fn remove_root<'a>(
        &'a self,
        path: &'a str,
        revision: u64,
        mutation_id: &'a str,
    ) -> BoxFuture<'a, anyhow::Result<()>>;

    fn root_exists<'a>(&'a self, path: &'a str) -> BoxFuture<'a, anyhow::Result<bool>>;
}

pub(super) trait YTsaurusRowCountClient: Sync {
    fn node_exists<'a>(&'a self, path: &'a str) -> BoxFuture<'a, anyhow::Result<bool>>;

    fn row_count<'a>(&'a self, path: &'a str) -> BoxFuture<'a, anyhow::Result<serde_json::Value>>;
}

impl YTsaurusSpeedtestClient for YTsaurusClient {
    fn create_root<'a>(
        &'a self,
        path: &'a str,
        owner: &'a str,
        mutation_id: &'a str,
    ) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(self.create_speedtest_directory(path, owner, mutation_id))
    }

    fn root_attributes<'a>(
        &'a self,
        path: &'a str,
    ) -> BoxFuture<'a, anyhow::Result<serde_json::Value>> {
        Box::pin(async move { self.get_json(&format!("{path}/@")).await })
    }

    fn remove_root<'a>(
        &'a self,
        path: &'a str,
        revision: u64,
        mutation_id: &'a str,
    ) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(self.remove_speedtest_root(path, revision, mutation_id))
    }

    fn root_exists<'a>(&'a self, path: &'a str) -> BoxFuture<'a, anyhow::Result<bool>> {
        Box::pin(self.node_exists(path))
    }
}

impl YTsaurusRowCountClient for YTsaurusClient {
    fn node_exists<'a>(&'a self, path: &'a str) -> BoxFuture<'a, anyhow::Result<bool>> {
        Box::pin(Self::node_exists(self, path))
    }

    fn row_count<'a>(&'a self, path: &'a str) -> BoxFuture<'a, anyhow::Result<serde_json::Value>> {
        Box::pin(async move {
            self.get_json(&super::attribute_path(path, "row_count"))
                .await
        })
    }
}

impl YTsaurusSinkConnector {
    pub fn from_config(config: YTsaurusSinkConfig) -> anyhow::Result<Self> {
        config.validate()?;
        let client = YTsaurusClient::new_with_proxy_role(&config.connection, config.proxy_role())?;
        let table_attributes = Arc::new(config.parsed_table_attributes()?);
        let writer_spec = Arc::new(config.parsed_writer_spec()?);
        Ok(Self {
            config: Arc::new(config),
            client,
            table_attributes,
            writer_spec,
            speedtest_scope: None,
        })
    }

    pub(super) fn table_attributes_for_transfer(
        &self,
        transfer_id: &str,
    ) -> BTreeMap<String, serde_json::Value> {
        let mut attributes = self.table_attributes.as_ref().clone();
        attributes.insert(
            "_transfer_id".to_owned(),
            serde_json::Value::String(transfer_id.to_owned()),
        );
        if let Some(account) = &self.config.account {
            attributes.insert(
                "account".to_owned(),
                serde_json::Value::String(account.clone()),
            );
        }
        attributes
    }
}

impl SinkLimits for YTsaurusSinkConfig {
    fn description(&self) -> SinkLimitsDescription {
        SinkLimitsDescription {
            sink: "ytsaurus",
            dataset_name: None,
            column_name: Some(TextLimit {
                syntax: NameSyntax::AnyNonEmptyUtf8,
                max_utf8_bytes: None,
            }),
            supported_arrow_types: vec![
                ArrowTypeFamily::Utf8,
                ArrowTypeFamily::Binary,
                ArrowTypeFamily::SignedInteger,
                ArrowTypeFamily::UnsignedInteger,
                ArrowTypeFamily::FloatingPoint,
                ArrowTypeFamily::Boolean,
                ArrowTypeFamily::Date32,
                ArrowTypeFamily::Date64,
                ArrowTypeFamily::Timestamp,
            ],
            object_key: None,
        }
    }

    fn validate_discovery(&self, discovery: &DeliveryDiscovery) -> anyhow::Result<()> {
        anyhow::ensure!(
            !discovery.datasets.is_empty(),
            "YTsaurus sink requires at least one dataset"
        );
        let mut names = HashSet::new();
        let mut static_unique_sorted = false;
        for dataset in &discovery.datasets {
            anyhow::ensure!(
                names.insert(dataset.name.as_ref()),
                "delivery discovery repeats dataset '{}'",
                dataset.name
            );
            self.path_for_dataset(&dataset.name)?;
            validate_stored_projection(discovery, dataset)?;
            let changelog = dataset
                .system_columns
                .iter()
                .any(|column| column.kind == SystemColumnKind::ChangeOperation);
            anyhow::ensure!(
                !changelog || !self.static_tables(),
                "static YTsaurus tables cannot preserve changelog operations"
            );
            anyhow::ensure!(
                !dataset.stored_schema.columns.is_empty(),
                "YTsaurus table for dataset '{}' cannot have an empty schema",
                dataset.name
            );
            anyhow::ensure!(
                dataset.stored_schema.columns.len() <= MAX_COLUMNS,
                "YTsaurus table for dataset '{}' exceeds {MAX_COLUMNS} columns",
                dataset.name
            );
            for column in &dataset.stored_schema.columns {
                validate_column_name(&column.name)?;
                arrow_to_yt(&column.data_type)?;
            }
            let has_primary_key = dataset
                .stored_schema
                .columns
                .iter()
                .any(|column| column.primary_key);
            if self.static_tables()
                && self.primary_key_semantics() == YTsaurusPrimaryKeySemantics::UniqueSorted
                && has_primary_key
            {
                static_unique_sorted = true;
                anyhow::ensure!(
                    self.replace_tables(),
                    "unique sorted primary-key semantics require replace_tables=true so the completed snapshot can atomically replace the destination"
                );
                sorted_unique_schema_to_yt(&dataset.stored_schema)?;
            }
            if !self.static_tables() {
                anyhow::ensure!(
                    self.primary_key_semantics() == YTsaurusPrimaryKeySemantics::UniqueSorted,
                    "dynamic YTsaurus tables require unique_sorted primary-key semantics because duplicate keys are overwritten"
                );
                anyhow::ensure!(
                    has_primary_key,
                    "dynamic YTsaurus table for dataset '{}' requires at least one primary-key column",
                    dataset.name
                );
                sorted_unique_schema_to_yt(&dataset.stored_schema)?;
                validate_initial_tablet_count(
                    self.initial_tablet_count().ok_or_else(|| {
                        anyhow::anyhow!("dynamic table has no initial tablet count")
                    })?,
                    &dataset.stored_schema,
                    &dataset.name,
                )?;
            }
        }
        if static_unique_sorted {
            anyhow::ensure!(
                discovery
                    .source_topology
                    .static_partitions()
                    .is_some_and(|partitions| partitions.len() == 1),
                "unique sorted YTsaurus primary-key semantics require exactly one finite source partition so one atomic replacement contains the complete snapshot"
            );
        }
        if !self.static_tables()
            && self.stages_dynamic_snapshots()
            && discovery.source_topology.static_partitions().is_some()
        {
            anyhow::ensure!(
                self.replace_tables(),
                "dynamic snapshot delivery through static staging replaces the destination and requires replace_tables=true"
            );
            anyhow::ensure!(
                discovery
                    .source_topology
                    .static_partitions()
                    .is_some_and(|partitions| partitions.len() == 1),
                "dynamic snapshot delivery through static staging requires exactly one finite source partition"
            );
        }
        Ok(())
    }

    fn validate_batch(
        &self,
        discovery: &DeliveryDiscovery,
        batch: &transferia_core::sink::SinkBatch,
    ) -> anyhow::Result<()> {
        validate_batch_against_discovery(discovery, batch)?;
        self.path_for_dataset(&batch.table)?;
        validate_temporal_values(&batch.batch)?;
        if self.big_value_policy() == YTsaurusBigValuePolicy::Fail {
            validate_row_weight(&batch.batch, self.static_tables())?;
        }
        Ok(())
    }
}

impl SinkConnector for YTsaurusSinkConnector {
    fn delivery_modes(&self) -> &'static [transferia_delivery_contracts::DeliveryType] {
        use transferia_delivery_contracts::DeliveryType;
        if self.config.static_tables() {
            &[DeliveryType::Batch]
        } else {
            &[
                DeliveryType::Batch,
                DeliveryType::Stream,
                DeliveryType::BatchAndStream,
            ]
        }
    }

    fn compatibility(&self) -> EndpointDescriptor {
        EndpointDescriptor::YTsaurusSink(if self.config.static_tables() {
            YTsaurusSinkMode::Static
        } else {
            YTsaurusSinkMode::Dynamic
        })
    }

    fn performance_advice(&self) -> Vec<PerformanceAdvice> {
        if self.config.dynamic_write().is_none() || self.config.proxy_role().is_some() {
            return Vec::new();
        }
        vec![PerformanceAdvice {
            code: "YT_SHARED_RPC_PROXIES".to_owned(),
            severity: PerformanceAdviceSeverity::Info,
            summary: "No dedicated YTsaurus RPC proxy role is selected".to_owned(),
            explanation: "Dynamic-table writes use the cluster's default RPC proxy pool, which may be shared and contended.".to_owned(),
            remediation: "Provision a dedicated RPC proxy role and select it in the YTsaurus destination advanced settings when sustained write throughput matters.".to_owned(),
            config_paths: vec!["sink.ytsaurus.tables.proxy_role".to_owned()],
        }]
    }

    fn limits(&self) -> &dyn SinkLimits {
        self.config.as_ref()
    }

    fn destination_type(
        &self,
        column: &transferia_core::data::schema::SchemaColumn,
    ) -> anyhow::Result<String> {
        let data_type = arrow_to_yt(&column.data_type)?;
        Ok(if column.nullable {
            format!("optional<{data_type}>")
        } else {
            data_type.to_owned()
        })
    }

    fn snapshot_row_count_strategy(&self) -> Option<SnapshotRowCountStrategy> {
        (self.config.replace_tables()
            && self.config.big_value_policy() == YTsaurusBigValuePolicy::Fail)
            .then_some(SnapshotRowCountStrategy::ReplacedTotal)
    }

    fn snapshot_row_counts<'a>(
        &'a self,
        discovery: &'a DeliveryDiscovery,
    ) -> BoxFuture<'a, anyhow::Result<Vec<SnapshotDatasetRowCount>>> {
        Box::pin(snapshot_ytsaurus_row_counts(
            &self.client,
            &self.config,
            discovery,
        ))
    }

    fn prepare(&self, request: SinkPrepare) -> BoxFuture<'_, anyhow::Result<()>> {
        Box::pin(async move {
            let table_attributes = self.table_attributes_for_transfer(&request.transfer_id);
            if let Some(scope) = &self.speedtest_scope {
                validate_ytsaurus_connector_scope(&self.config, scope)?;
                prepare_ytsaurus_speedtest_root(&self.client, scope).await?;
            } else {
                self.client.create_directory(self.config.path()).await?;
            }
            let stage_dynamic_snapshot = !self.config.static_tables()
                && self.config.stages_dynamic_snapshots()
                && request.finite_source;
            anyhow::ensure!(
                !stage_dynamic_snapshot || self.config.replace_tables(),
                "dynamic snapshot delivery through static staging requires replace_tables=true"
            );
            for dataset in request.datasets {
                let unique_sorted = self.config.primary_key_semantics()
                    == YTsaurusPrimaryKeySemantics::UniqueSorted
                    && dataset
                        .schema
                        .columns
                        .iter()
                        .any(|column| column.primary_key);
                if unique_sorted && self.config.static_tables() {
                    sorted_unique_schema_to_yt(&dataset.schema)?;
                    continue;
                }
                if stage_dynamic_snapshot {
                    sorted_unique_schema_to_yt(&dataset.schema)?;
                    continue;
                }
                let path = self.config.path_for_dataset(&dataset.table)?;
                if self.config.replace_tables() {
                    self.client.remove_table(&path).await?;
                    if self.config.static_tables() {
                        let schema = schema_to_yt(&dataset.schema)?;
                        self.client
                            .create_table(
                                &path,
                                &schema,
                                self.config.static_optimize_for().ok_or_else(|| {
                                    anyhow::anyhow!("static table has no optimize_for config")
                                })?,
                                self.config.primary_medium(),
                                &table_attributes,
                            )
                            .await?;
                    } else {
                        let write = self
                            .config
                            .dynamic_write()
                            .ok_or_else(|| anyhow::anyhow!("dynamic table has no write config"))?;
                        let schema = sorted_unique_schema_to_yt(&dataset.schema)?;
                        self.client
                            .create_dynamic_table(
                                &path,
                                &schema,
                                self.config.dynamic_atomicity().ok_or_else(|| {
                                    anyhow::anyhow!("dynamic table has no atomicity config")
                                })?,
                                self.config.primary_medium(),
                                &table_attributes,
                                self.config.tablet_cell_bundle(),
                                write.dynamic_store_overflow_threshold,
                                self.config.dynamic_table_ttl_ms(),
                            )
                            .await?;
                        let initial_tablet_count =
                            self.config.initial_tablet_count().ok_or_else(|| {
                                anyhow::anyhow!("dynamic table has no initial tablet count")
                            })?;
                        if initial_tablet_count > 1 {
                            self.client
                                .reshard_table_uniform(&path, initial_tablet_count)
                                .await?;
                        }
                        self.client
                            .mount_table(
                                &path,
                                Duration::from_millis(self.config.connection.timeout_ms),
                            )
                            .await?;
                    }
                } else {
                    let dynamic = self
                        .client
                        .get_json(&super::attribute_path(&path, "dynamic"))
                        .await?;
                    anyhow::ensure!(
                        dynamic == serde_json::Value::Bool(!self.config.static_tables()),
                        "YTsaurus sink table '{path}' has a different static/dynamic mode than the configured destination"
                    );
                    if let Some(atomicity) = self.config.dynamic_atomicity() {
                        let existing_atomicity = self
                            .client
                            .get_json(&super::attribute_path(&path, "atomicity"))
                            .await?;
                        anyhow::ensure!(
                            existing_atomicity == serde_json::Value::String(atomicity.as_str().to_owned()),
                            "YTsaurus dynamic sink table '{path}' has atomicity {existing_atomicity}, but the destination requires '{}'",
                            atomicity.as_str()
                        );
                    }
                    let existing_primary_medium = self
                        .client
                        .get_json(&super::attribute_path(&path, "primary_medium"))
                        .await?;
                    anyhow::ensure!(
                        existing_primary_medium
                            == serde_json::Value::String(self.config.primary_medium().to_owned()),
                        "YTsaurus sink table '{path}' uses primary medium {existing_primary_medium}, but the destination requires '{}'",
                        self.config.primary_medium()
                    );
                    let existing = parse_schema(
                        self.client
                            .get_json(&super::attribute_path(&path, "schema"))
                            .await?,
                    )?;
                    anyhow::ensure!(
                        if self.config.static_tables() {
                            schemas_equal(&existing, &dataset.schema)
                        } else {
                            dynamic_schemas_equal(&existing, &dataset.schema)
                        },
                        "YTsaurus sink table '{path}' schema differs from discovered dataset '{}'",
                        dataset.table
                    );
                    if !self.config.static_tables() {
                        let state = self
                            .client
                            .get_json(&super::attribute_path(&path, "tablet_state"))
                            .await?;
                        anyhow::ensure!(
                            state == serde_json::Value::String("mounted".to_owned()),
                            "YTsaurus dynamic sink table '{path}' must be mounted"
                        );
                    }
                }
            }
            Ok(())
        })
    }

    fn prepare_runtime(
        &self,
        request: SinkPrepare,
        previous: Option<transferia_core::DiscoveredDataset>,
    ) -> BoxFuture<'_, anyhow::Result<()>> {
        Box::pin(async move {
            anyhow::ensure!(previous.is_none(), "YTsaurus does not support runtime changes to an admitted schema");
            anyhow::ensure!(!self.config.replace_tables(),
                "runtime YTsaurus dataset admission requires replace_tables=false; startup replacement must not delete an existing runtime target");
            self.prepare(request).await
        })
    }

    fn build_sink(
        &self,
        context: SinkBuildContext,
    ) -> BoxFuture<'_, anyhow::Result<Box<dyn Sink>>> {
        Box::pin(async move {
            if let Some(scope) = &self.speedtest_scope {
                validate_ytsaurus_connector_scope(&self.config, scope)?;
                verify_ytsaurus_speedtest_root(&self.client, scope).await?;
            }
            let static_unique_sorted = context.discovery.datasets.iter().any(|dataset| {
                self.config.static_tables()
                    && self.config.primary_key_semantics()
                        == YTsaurusPrimaryKeySemantics::UniqueSorted
                    && dataset
                        .stored_schema
                        .columns
                        .iter()
                        .any(|column| column.primary_key)
            });
            anyhow::ensure!(
                !static_unique_sorted || context.finite_source,
                "unique sorted YTsaurus primary-key semantics require a finite snapshot source"
            );
            let stage_dynamic_snapshot = !self.config.static_tables()
                && self.config.stages_dynamic_snapshots()
                && context.finite_source;
            anyhow::ensure!(
                !stage_dynamic_snapshot || self.config.replace_tables(),
                "dynamic snapshot delivery through static staging requires replace_tables=true"
            );
            let dynamic_writer = if stage_dynamic_snapshot {
                None
            } else if let Some(write) = self.config.dynamic_write() {
                let endpoints = self.client.discover_rpc_endpoints().await?;
                Some(Arc::new(NativeDynamicWriter::new(
                    &endpoints,
                    self.client.token(),
                    self.config
                        .dynamic_atomicity()
                        .ok_or_else(|| anyhow::anyhow!("dynamic table has no atomicity config"))?,
                    write.transaction_concurrency,
                    Duration::from_millis(write.transaction_timeout_ms),
                    Duration::from_millis(write.retry_initial_ms),
                    Duration::from_millis(write.retry_max_ms),
                    &context.counters,
                )?))
            } else {
                None
            };
            let limits: Arc<dyn SinkLimits> = Arc::clone(&self.config) as Arc<dyn SinkLimits>;
            let table_attributes =
                Arc::new(self.table_attributes_for_transfer(context.durable.delivery_id.as_ref()));
            Ok(Box::new(YTsaurusSink {
                client: self.client.clone(),
                dynamic_writer,
                config: Arc::clone(&self.config),
                table_attributes,
                writer_spec: Arc::clone(&self.writer_spec),
                counters: context.counters,
                discovery: context.discovery,
                limits,
                stage_dynamic_snapshot,
                delivery_id: context.durable.delivery_id,
                partition_id: context.partition_id,
                attempt_id: Uuid::new_v4(),
                speedtest_scope: self.speedtest_scope.clone(),
            }) as Box<dyn Sink>)
        })
    }

    fn isolate_speedtest(
        self: Arc<Self>,
        discovery: Arc<DeliveryDiscovery>,
        isolation_id: String,
    ) -> BoxFuture<'static, anyhow::Result<SinkSpeedtestIsolation>> {
        Box::pin(async move {
            let scratch_root = speedtest_scratch_root(self.config.path(), &isolation_id)?;
            let isolated_config = self.config.clone_for_speedtest(scratch_root.clone())?;
            let table_names = discovery
                .datasets
                .iter()
                .map(|dataset| (Arc::clone(&dataset.name), Arc::clone(&dataset.name)))
                .collect::<BTreeMap<_, _>>();
            let physical_targets = discovery
                .datasets
                .iter()
                .map(|dataset| {
                    Ok(SpeedtestPhysicalTarget {
                        production: Arc::from(self.config.path_for_dataset(&dataset.name)?),
                        scratch: Arc::from(isolated_config.path_for_dataset(&dataset.name)?),
                    })
                })
                .collect::<anyhow::Result<Vec<_>>>()?;
            let scope = Arc::new(YTsaurusSpeedtestScope {
                root: Arc::from(scratch_root),
                owner: Arc::from(Uuid::new_v4().simple().to_string()),
                create_mutation_id: Arc::from(yt_guid(*Uuid::new_v4().as_bytes())),
                remove_mutation_id: Arc::from(yt_guid(*Uuid::new_v4().as_bytes())),
                datasets: discovery
                    .datasets
                    .iter()
                    .map(|dataset| Arc::clone(&dataset.name))
                    .collect(),
                physical_targets: physical_target_set(&physical_targets),
                creation_attempted: AtomicBool::new(false),
                cleaned: AtomicBool::new(false),
            });
            let mut connector = Self::from_config(isolated_config)?;
            connector.speedtest_scope = Some(scope);
            let connector: Arc<dyn SinkConnector> = Arc::new(connector);
            SinkSpeedtestIsolation::scratch(
                connector,
                discovery.as_ref(),
                discovery.as_ref().clone(),
                table_names,
                physical_targets,
            )
        })
    }

    fn cleanup_speedtest<'a>(
        &'a self,
        isolation: &'a SinkSpeedtestIsolation,
    ) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            let scope = self.speedtest_scope.as_ref().ok_or_else(|| {
                anyhow::anyhow!(
                    "refusing to clean a YTsaurus speedtest with a production connector"
                )
            })?;
            validate_speedtest_cleanup_scope(&self.config, isolation, scope)?;
            if !scope.creation_attempted.load(Ordering::Acquire)
                || scope.cleaned.load(Ordering::Acquire)
            {
                return Ok(());
            }
            cleanup_ytsaurus_speedtest_root(&self.client, scope).await
        })
    }
}

pub(super) fn exact_ytsaurus_row_count(value: &serde_json::Value) -> anyhow::Result<u64> {
    value.as_u64().ok_or_else(|| {
        anyhow::anyhow!(
            "YTsaurus row_count attribute is not a non-negative integer representable as u64"
        )
    })
}

pub(super) async fn snapshot_ytsaurus_row_counts(
    client: &impl YTsaurusRowCountClient,
    config: &YTsaurusSinkConfig,
    discovery: &DeliveryDiscovery,
) -> anyhow::Result<Vec<SnapshotDatasetRowCount>> {
    let mut counts = Vec::with_capacity(discovery.datasets.len());
    for dataset in &discovery.datasets {
        let path = config.path_for_dataset(&dataset.name)?;
        if !client.node_exists(&path).await? {
            counts.push(SnapshotDatasetRowCount {
                role: dataset.role,
                table: Arc::clone(&dataset.name),
                target: Arc::from(path),
                exists: false,
                rows: 0,
            });
            continue;
        }
        let value = client.row_count(&path).await?;
        counts.push(SnapshotDatasetRowCount {
            role: dataset.role,
            table: Arc::clone(&dataset.name),
            target: Arc::from(path),
            exists: true,
            rows: exact_ytsaurus_row_count(&value)?,
        });
    }
    Ok(counts)
}

const SPEEDTEST_OWNER_ATTRIBUTE: &str = "transferia_speedtest_owner";

pub(super) fn speedtest_root_proof(
    attributes: &serde_json::Value,
    expected_owner: &str,
) -> anyhow::Result<u64> {
    let attributes = attributes.as_object().ok_or_else(|| {
        anyhow::anyhow!("YTsaurus speedtest root attributes are not a JSON object")
    })?;
    let owner = attributes
        .get(SPEEDTEST_OWNER_ATTRIBUTE)
        .and_then(serde_json::Value::as_str)
        .ok_or_else(|| anyhow::anyhow!("YTsaurus speedtest root owner marker is missing"))?;
    anyhow::ensure!(
        owner == expected_owner,
        "YTsaurus speedtest root is owned by a different operation"
    );
    attributes
        .get("revision")
        .and_then(serde_json::Value::as_u64)
        .ok_or_else(|| anyhow::anyhow!("YTsaurus speedtest root revision is missing or invalid"))
}

pub(super) async fn prepare_ytsaurus_speedtest_root<C: YTsaurusSpeedtestClient + Sync>(
    client: &C,
    scope: &YTsaurusSpeedtestScope,
) -> anyhow::Result<()> {
    scope.creation_attempted.store(true, Ordering::Release);
    let create_error = client
        .create_root(&scope.root, &scope.owner, &scope.create_mutation_id)
        .await
        .err();
    verify_ytsaurus_speedtest_root(client, scope)
        .await
        .map_err(|proof_error| match create_error {
            Some(create_error) => anyhow::anyhow!(
                "YTsaurus speedtest root creation failed and ownership could not be proven: create={create_error:#}; proof={proof_error:#}"
            ),
            None => proof_error,
        })?;
    Ok(())
}

pub(super) async fn cleanup_ytsaurus_speedtest_root<C: YTsaurusSpeedtestClient + Sync>(
    client: &C,
    scope: &YTsaurusSpeedtestScope,
) -> anyhow::Result<()> {
    if scope.cleaned.load(Ordering::Acquire) {
        return Ok(());
    }
    match client.root_exists(&scope.root).await {
        Ok(false) => {
            scope.cleaned.store(true, Ordering::Release);
            return Ok(());
        }
        Ok(true) => {}
        Err(error) => {
            anyhow::bail!(
                "refusing to remove YTsaurus speedtest root '{}' because its existence could not be read: {error:#}",
                scope.root
            );
        }
    }
    let revision = verify_ytsaurus_speedtest_root(client, scope).await?;
    if let Err(error) = client
        .remove_root(&scope.root, revision, &scope.remove_mutation_id)
        .await
    {
        return match client.root_exists(&scope.root).await {
            Ok(false) => {
                scope.cleaned.store(true, Ordering::Release);
                Ok(())
            }
            Ok(true) => Err(anyhow::anyhow!(
                "failed to remove the still-present YTsaurus speedtest root '{}': {error:#}",
                scope.root
            )),
            Err(probe_error) => Err(anyhow::anyhow!(
                "failed to remove YTsaurus speedtest root '{}' and could not prove that it is absent: remove={error:#}; probe={probe_error:#}",
                scope.root
            )),
        };
    }
    scope.cleaned.store(true, Ordering::Release);
    Ok(())
}

async fn verify_ytsaurus_speedtest_root<C: YTsaurusSpeedtestClient + Sync>(
    client: &C,
    scope: &YTsaurusSpeedtestScope,
) -> anyhow::Result<u64> {
    let attributes = client.root_attributes(&scope.root).await?;
    speedtest_root_proof(&attributes, &scope.owner).map_err(|error| {
        anyhow::anyhow!(
            "refusing to use YTsaurus speedtest root '{}': {error:#}",
            scope.root
        )
    })
}

const SPEEDTEST_ROOT_PREFIX: &str = ".transferia-speedtest-";

pub(super) fn validate_speedtest_isolation_id(value: &str) -> anyhow::Result<()> {
    anyhow::ensure!(
        value.len() == 32
            && value
                .bytes()
                .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte)),
        "YTsaurus speedtest isolation ID must contain exactly 32 lowercase hexadecimal characters"
    );
    Ok(())
}

pub(super) fn speedtest_scratch_root(
    production_root: &str,
    isolation_id: &str,
) -> anyhow::Result<String> {
    validate_speedtest_isolation_id(isolation_id)?;
    super::config::validate_path(production_root)?;
    let normalized = production_root.trim_end_matches('/');
    let (parent, _) = normalized.rsplit_once('/').ok_or_else(|| {
        anyhow::anyhow!("YTsaurus destination path '{production_root}' has no parent")
    })?;
    let root = format!("{parent}/{SPEEDTEST_ROOT_PREFIX}{isolation_id}");
    super::config::validate_path(&root)?;
    anyhow::ensure!(
        root != normalized,
        "YTsaurus speedtest root must not alias the production destination"
    );
    Ok(root)
}

pub(super) fn is_speedtest_scratch_root(path: &str) -> bool {
    let Some(segment) = path.trim_end_matches('/').rsplit('/').next() else {
        return false;
    };
    segment
        .strip_prefix(SPEEDTEST_ROOT_PREFIX)
        .is_some_and(|id| validate_speedtest_isolation_id(id).is_ok())
}

pub(super) fn is_within_speedtest_root(root: &str, path: &str) -> bool {
    is_speedtest_scratch_root(root)
        && path
            .strip_prefix(root.trim_end_matches('/'))
            .is_some_and(|suffix| suffix.starts_with('/') && suffix.len() > 1)
}

pub(super) fn physical_target_set(
    targets: &[SpeedtestPhysicalTarget],
) -> BTreeSet<(Arc<str>, Arc<str>)> {
    targets
        .iter()
        .map(|target| (Arc::clone(&target.production), Arc::clone(&target.scratch)))
        .collect()
}

pub(super) fn validate_speedtest_cleanup_scope(
    config: &YTsaurusSinkConfig,
    isolation: &SinkSpeedtestIsolation,
    scope: &YTsaurusSpeedtestScope,
) -> anyhow::Result<()> {
    anyhow::ensure!(
        isolation.safety() == SinkSpeedtestIsolationSafety::Scratch,
        "refusing to clean a YTsaurus speedtest isolation without scratch safety"
    );
    validate_ytsaurus_connector_scope(config, scope)?;
    let datasets = isolation
        .discovery
        .datasets
        .iter()
        .map(|dataset| Arc::clone(&dataset.name))
        .collect::<BTreeSet<_>>();
    anyhow::ensure!(
        datasets == scope.datasets,
        "refusing to clean a YTsaurus speedtest root: isolated discovery does not match the connector-owned dataset set"
    );
    anyhow::ensure!(
        physical_target_set(isolation.physical_targets()) == scope.physical_targets,
        "refusing to clean a YTsaurus speedtest root: physical target proof does not match the connector-owned scratch set"
    );
    let expected_scratch = scope
        .datasets
        .iter()
        .map(|dataset| config.path_for_dataset(dataset).map(Arc::<str>::from))
        .collect::<anyhow::Result<BTreeSet<_>>>()?;
    let actual_scratch = scope
        .physical_targets
        .iter()
        .map(|(_, scratch)| Arc::clone(scratch))
        .collect::<BTreeSet<_>>();
    anyhow::ensure!(
        actual_scratch == expected_scratch,
        "refusing to clean a YTsaurus speedtest root: scratch targets escape the owned root"
    );
    anyhow::ensure!(
        actual_scratch
            .iter()
            .all(|path| is_within_speedtest_root(&scope.root, path)),
        "refusing to clean a YTsaurus speedtest root: a scratch target is not its descendant"
    );
    Ok(())
}

fn validate_ytsaurus_connector_scope(
    config: &YTsaurusSinkConfig,
    scope: &YTsaurusSpeedtestScope,
) -> anyhow::Result<()> {
    anyhow::ensure!(
        config.replace_tables(),
        "refusing to use a YTsaurus speedtest connector without isolated replacement semantics"
    );
    anyhow::ensure!(
        config.path() == scope.root.as_ref() && is_speedtest_scratch_root(&scope.root),
        "refusing to use a YTsaurus path outside the connector-owned speedtest namespace"
    );
    let expected_scratch = scope
        .datasets
        .iter()
        .map(|dataset| config.path_for_dataset(dataset).map(Arc::<str>::from))
        .collect::<anyhow::Result<BTreeSet<_>>>()?;
    let owned_scratch = scope
        .physical_targets
        .iter()
        .map(|(_, scratch)| Arc::clone(scratch))
        .collect::<BTreeSet<_>>();
    anyhow::ensure!(
        expected_scratch == owned_scratch,
        "refusing to use a YTsaurus speedtest connector whose target set escapes its owned root"
    );
    Ok(())
}

pub(super) fn validate_initial_tablet_count(
    tablet_count: usize,
    schema: &transferia_core::data::schema::DatasetSchema,
    dataset: &str,
) -> anyhow::Result<()> {
    if tablet_count == 1 {
        return Ok(());
    }
    let first_key = schema
        .columns
        .iter()
        .find(|column| column.primary_key)
        .ok_or_else(|| {
            anyhow::anyhow!(
                "dynamic YTsaurus table for dataset '{dataset}' has no primary-key column"
            )
        })?;
    anyhow::ensure!(
        matches!(
            first_key.data_type,
            DataType::Int8
                | DataType::Int16
                | DataType::Int32
                | DataType::Int64
                | DataType::UInt8
                | DataType::UInt16
                | DataType::UInt32
                | DataType::UInt64
        ),
        "dynamic YTsaurus initial_tablet_count={tablet_count} for dataset '{dataset}' requires an integral first primary-key column; '{}' has Arrow type {:?}",
        first_key.name,
        first_key.data_type
    );
    Ok(())
}

struct YTsaurusSink {
    client: YTsaurusClient,
    dynamic_writer: Option<Arc<NativeDynamicWriter>>,
    config: Arc<YTsaurusSinkConfig>,
    table_attributes: Arc<BTreeMap<String, serde_json::Value>>,
    writer_spec: Arc<BTreeMap<String, serde_json::Value>>,
    counters: Arc<SinkCounters>,
    discovery: Arc<DeliveryDiscovery>,
    limits: Arc<dyn SinkLimits>,
    stage_dynamic_snapshot: bool,
    delivery_id: Arc<str>,
    partition_id: i64,
    attempt_id: Uuid,
    speedtest_scope: Option<Arc<YTsaurusSpeedtestScope>>,
}

impl YTsaurusSink {
    fn primary_keys(&self, table: &str) -> anyhow::Result<Vec<String>> {
        let dataset = self
            .discovery
            .datasets
            .iter()
            .find(|dataset| dataset.name.as_ref() == table)
            .ok_or_else(|| anyhow::anyhow!("YTsaurus discovery has no dataset '{table}'"))?;
        Ok(dataset
            .stored_schema
            .columns
            .iter()
            .filter(|column| column.primary_key)
            .map(|column| column.name.clone())
            .collect())
    }

    fn unique_sorted(&self, table: &str) -> anyhow::Result<bool> {
        Ok(
            self.config.primary_key_semantics() == YTsaurusPrimaryKeySemantics::UniqueSorted
                && !self.primary_keys(table)?.is_empty(),
        )
    }

    fn has_staged_tables(&self) -> bool {
        (self.config.static_tables() || self.stage_dynamic_snapshot)
            && self.config.primary_key_semantics() == YTsaurusPrimaryKeySemantics::UniqueSorted
            && self.discovery.datasets.iter().any(|dataset| {
                dataset
                    .stored_schema
                    .columns
                    .iter()
                    .any(|column| column.primary_key)
            })
    }

    fn internal_table_path(&self, table: &str, purpose: &str) -> anyhow::Result<String> {
        self.config.path_for_dataset(table)?;
        let mut digest = Sha256::new();
        digest.update(self.delivery_id.as_bytes());
        digest.update(self.partition_id.to_le_bytes());
        digest.update(self.attempt_id.as_bytes());
        digest.update(table.as_bytes());
        let digest = format!("{:x}", digest.finalize());
        Ok(format!(
            "{}/.transferia-{purpose}-{}-{table}",
            self.config.path().trim_end_matches('/'),
            &digest[..16]
        ))
    }

    fn staging_path(&self, table: &str) -> anyhow::Result<String> {
        self.internal_table_path(table, "stage")
    }

    fn sorted_path(&self, table: &str) -> anyhow::Result<String> {
        self.internal_table_path(table, "sorted")
    }

    fn sort_mutation_id(&self, table: &str) -> String {
        let mut digest = Sha256::new();
        digest.update(b"transferia-ytsaurus-unique-sort");
        digest.update(self.delivery_id.as_bytes());
        digest.update(self.partition_id.to_le_bytes());
        digest.update(self.attempt_id.as_bytes());
        digest.update(table.as_bytes());
        let bytes = digest.finalize();
        let mut id = [0_u8; 16];
        id.copy_from_slice(&bytes[..16]);
        yt_guid(id)
    }

    async fn prepare_unique_staging(&self) -> anyhow::Result<()> {
        let optimize_for = self
            .config
            .static_optimize_for()
            .unwrap_or(YTsaurusOptimizeFor::Lookup);
        for dataset in &self.discovery.datasets {
            if !self.unique_sorted(&dataset.name)? {
                continue;
            }
            let staging = self.staging_path(&dataset.name)?;
            let sorted = self.sorted_path(&dataset.name)?;
            let staging_schema = schema_to_yt(&dataset.stored_schema)?;
            let sorted_schema = sorted_unique_schema_to_yt(&dataset.stored_schema)?;
            self.client.remove_table(&staging).await?;
            self.client.remove_table(&sorted).await?;
            self.client
                .create_table(
                    &staging,
                    &staging_schema,
                    optimize_for,
                    self.config.primary_medium(),
                    &self.table_attributes,
                )
                .await?;
            self.client
                .create_table(
                    &sorted,
                    &sorted_schema,
                    optimize_for,
                    self.config.primary_medium(),
                    &self.table_attributes,
                )
                .await?;
        }
        Ok(())
    }

    async fn finalize_unique_tables(&self) -> anyhow::Result<()> {
        for dataset in &self.discovery.datasets {
            if !self.unique_sorted(&dataset.name)? {
                continue;
            }
            let staging = self.staging_path(&dataset.name)?;
            let sorted = self.sorted_path(&dataset.name)?;
            let destination = self.config.path_for_dataset(&dataset.name)?;
            self.client
                .sort_table_unique(
                    &staging,
                    &sorted,
                    &self.primary_keys(&dataset.name)?,
                    &self.sort_mutation_id(&dataset.name),
                    Duration::from_millis(self.config.primary_key_sort_timeout_ms),
                    self.config.dynamic_snapshot_operation_pool(),
                )
                .await?;
            if self.stage_dynamic_snapshot {
                let write = self.config.dynamic_write().ok_or_else(|| {
                    anyhow::anyhow!("dynamic table has no transaction configuration")
                })?;
                self.client
                    .convert_static_table_to_dynamic(
                        &sorted,
                        self.config.dynamic_atomicity().ok_or_else(|| {
                            anyhow::anyhow!("dynamic table has no atomicity config")
                        })?,
                        self.config.primary_medium(),
                        &self.table_attributes,
                        self.config.tablet_cell_bundle(),
                        write.dynamic_store_overflow_threshold,
                        self.config.dynamic_table_ttl_ms(),
                    )
                    .await?;
                let initial_tablet_count = self
                    .config
                    .initial_tablet_count()
                    .ok_or_else(|| anyhow::anyhow!("dynamic table has no initial tablet count"))?;
                if initial_tablet_count > 1 {
                    self.client
                        .reshard_table_uniform(&sorted, initial_tablet_count)
                        .await?;
                }
                self.client.move_table(&sorted, &destination).await?;
                self.client
                    .mount_table(
                        &destination,
                        Duration::from_millis(self.config.connection.timeout_ms),
                    )
                    .await?;
            } else {
                self.client.move_table(&sorted, &destination).await?;
            }
            self.client.remove_table(&staging).await?;
        }
        Ok(())
    }

    async fn write_table_batches(
        &self,
        table: &str,
        batches: Vec<RecordBatch>,
    ) -> anyhow::Result<()> {
        if let Some(writer) = self.dynamic_writer.as_ref() {
            return self.write_dynamic_batches(writer, table, batches).await;
        }
        let final_path = self.config.path_for_dataset(table)?;
        let destination_path = if self.unique_sorted(table)? {
            self.staging_path(table)?
        } else {
            final_path.clone()
        };
        let concurrency = self.config.write_concurrency.min(batches.len());
        if concurrency <= 1 {
            let payload = encode_arrow_batches(&batches)?;
            let rows = self
                .counters
                .observer()
                .is_enabled()
                .then(|| batches.iter().map(|batch| batch.num_rows() as u64).sum());
            let result = self
                .client
                .write_table(
                    &destination_path,
                    "arrow",
                    payload,
                    self.config.write_row_buffer_bytes,
                    &self.config.table_writer,
                    &self.writer_spec,
                )
                .await;
            if result.is_ok() {
                if let Some(rows) = rows {
                    observe_static_rows_accepted(self.counters.observer(), &final_path, rows);
                }
            }
            return result;
        }

        let shard_size = batches.len().div_ceil(concurrency);
        let shards = batches
            .chunks(shard_size)
            .map(<[RecordBatch]>::to_vec)
            .collect::<Vec<_>>();
        let session = self
            .client
            .start_distributed_write(
                &destination_path,
                shards.len(),
                self.config.connection.timeout_ms,
            )
            .await?;
        let (session, cookies) = session.into_parts();
        let results = stream::iter(shards.into_iter().zip(cookies))
            .map(|(shard, cookie)| {
                let client = self.client.clone();
                let table_writer = self.config.table_writer.clone();
                let writer_spec = Arc::clone(&self.writer_spec);
                let row_buffer_bytes = self.config.write_row_buffer_bytes;
                let observer = self.counters.observer().clone();
                let accepted_path = final_path.as_str();
                async move {
                    let payload = encode_arrow_batches(&shard)?;
                    let result = client
                        .write_table_fragment(
                            cookie,
                            "arrow",
                            payload,
                            row_buffer_bytes,
                            &table_writer,
                            &writer_spec,
                        )
                        .await;
                    if result.is_ok() && observer.is_enabled() {
                        observe_static_rows_accepted(
                            &observer,
                            accepted_path,
                            shard.iter().map(|batch| batch.num_rows() as u64).sum(),
                        );
                    }
                    result
                }
            })
            .buffered(concurrency)
            .collect::<Vec<_>>()
            .await
            .into_iter()
            .collect::<anyhow::Result<Vec<_>>>()?;
        self.client.finish_distributed_write(session, results).await
    }

    async fn write_dynamic_batches(
        &self,
        writer: &Arc<NativeDynamicWriter>,
        table: &str,
        batches: Vec<RecordBatch>,
    ) -> anyhow::Result<()> {
        let config = self
            .config
            .dynamic_write()
            .ok_or_else(|| anyhow::anyhow!("dynamic YTsaurus writer has no transaction config"))?;
        let destination_path = self.config.path_for_dataset(table)?;
        let mut chunks = Vec::new();
        for batch in batches {
            let mut offset = 0;
            while offset < batch.num_rows() {
                let length = config.transaction_rows.min(batch.num_rows() - offset);
                chunks.push(batch.slice(offset, length));
                offset += length;
            }
        }
        let concurrency = config.transaction_concurrency.min(chunks.len());
        stream::iter(chunks)
            .map(|batch| {
                let writer = Arc::clone(writer);
                let path = destination_path.clone();
                let require_sync_replica = config.require_sync_replica;
                let observer = self.counters.observer().clone();
                async move {
                    let row_count = batch.num_rows();
                    let encoded = tokio::task::spawn_blocking(move || encode_wire_batch(&batch))
                        .await
                        .map_err(|error| {
                            anyhow::anyhow!("YTsaurus wire encoder task failed: {error}")
                        })??;
                    writer
                        .write_rows(
                            &path,
                            row_count,
                            &encoded.column_names,
                            encoded.payload,
                            require_sync_replica,
                            NativeRowModification::Write,
                        )
                        .await?;
                    observe_static_rows_accepted(&observer, &path, row_count as u64);
                    Ok::<(), anyhow::Error>(())
                }
            })
            .buffer_unordered(concurrency.max(1))
            .collect::<Vec<_>>()
            .await
            .into_iter()
            .collect::<anyhow::Result<Vec<_>>>()?;
        Ok(())
    }

    async fn write_dynamic_changelog_run(
        &self,
        writer: &Arc<NativeDynamicWriter>,
        table: &str,
        batch: RecordBatch,
        operation: transferia_core::ChangeOperation,
    ) -> anyhow::Result<()> {
        let config = self
            .config
            .dynamic_write()
            .ok_or_else(|| anyhow::anyhow!("dynamic YTsaurus writer has no transaction config"))?;
        let path = self.config.path_for_dataset(table)?;
        let modification = dynamic_row_modification(operation);
        // Runs are deliberately sequential. A primary key may occur more than
        // once in one source transaction, so concurrent chunks could reorder
        // its final state.
        for offset in (0..batch.num_rows()).step_by(config.transaction_rows) {
            let length = config.transaction_rows.min(batch.num_rows() - offset);
            let chunk = batch.slice(offset, length);
            let encoded = tokio::task::spawn_blocking(move || encode_wire_batch(&chunk))
                .await
                .map_err(|error| anyhow::anyhow!("YTsaurus wire encoder task failed: {error}"))??;
            writer
                .write_rows(
                    &path,
                    length,
                    &encoded.column_names,
                    encoded.payload,
                    config.require_sync_replica,
                    modification,
                )
                .await?;
            observe_static_rows_accepted(self.counters.observer(), &path, length as u64);
        }
        Ok(())
    }

    async fn write_deliveries(&self, deliveries: &[Delivery]) -> anyhow::Result<()> {
        let observation = self
            .counters
            .observer()
            .write_deliveries(deliveries);
        for delivery in deliveries {
            for batch in &delivery.outputs {
                self.limits
                    .validate_batch(&self.discovery, batch)
                    .map_err(DataPlaneFailure::fatal)?;
            }
        }
        if let Some(scope) = &self.speedtest_scope {
            verify_ytsaurus_speedtest_root(&self.client, scope).await?;
        }
        let mut tables = Vec::<(Arc<str>, Vec<RecordBatch>, u64, u64)>::new();
        for delivery in deliveries {
            for batch in &delivery.outputs {
                if batch.rows() == 0 {
                    continue;
                }
                match project_sink_batch(&self.discovery, batch)? {
                    ProjectedSinkBatch::AppendOnly(stored) => {
                        let stored = self.apply_big_value_policy(&batch.table, stored)?;
                        if stored.num_rows() == 0 {
                            continue;
                        }
                        let index = tables
                            .iter()
                            .position(|(table, _, _, _)| table.as_ref() == batch.table.as_ref())
                            .unwrap_or_else(|| {
                                tables.push((Arc::clone(&batch.table), Vec::new(), 0, 0));
                                tables.len() - 1
                            });
                        let table = &mut tables[index];
                        let stored_rows = stored.num_rows() as u64;
                        let stored_bytes = stored.get_array_memory_size() as u64;
                        table.1.push(stored);
                        table.2 = table.2.saturating_add(stored_rows);
                        table.3 = table.3.saturating_add(stored_bytes);
                    }
                    ProjectedSinkBatch::Changelog(changelog) => {
                        anyhow::ensure!(
                            !self.config.static_tables(),
                            "static YTsaurus tables cannot preserve changelog operations"
                        );
                        let writer = self.dynamic_writer.as_ref().ok_or_else(|| {
                            anyhow::anyhow!("dynamic YTsaurus changelog writer is unavailable")
                        })?;
                        for run in changelog.collapsed_runs()? {
                            let stored = self.apply_big_value_policy(&batch.table, run.batch)?;
                            if stored.num_rows() == 0 {
                                continue;
                            }
                            let rows = stored.num_rows() as u64;
                            let bytes = stored.get_array_memory_size() as u64;
                            let started = Instant::now();
                            self.write_dynamic_changelog_run(
                                writer,
                                &batch.table,
                                stored,
                                run.operation,
                            )
                            .await?;
                            self.counters.add_busy(started.elapsed());
                            self.counters.add_rows(rows);
                            self.counters.add_bytes(bytes);
                            self.counters.add_flush();
                        }
                    }
                }
            }
        }
        for (table, batches, rows, bytes) in tables {
            let started = Instant::now();
            self.write_table_batches(&table, batches)
                .await
                .map_err(classify_http_failure)?;
            self.counters.add_busy(started.elapsed());
            self.counters.add_rows(rows);
            self.counters.add_bytes(bytes);
            self.counters.add_flush();
        }
        observation.finish(crate::metrics::observation::Outcome::Succeeded);
        Ok(())
    }

    fn apply_big_value_policy(
        &self,
        table: &str,
        stored: RecordBatch,
    ) -> anyhow::Result<RecordBatch> {
        let original_rows = stored.num_rows();
        let stored = match self.config.big_value_policy() {
            YTsaurusBigValuePolicy::Fail => stored,
            YTsaurusBigValuePolicy::Drop => {
                drop_oversized_rows(&stored, self.config.static_tables())?
            }
        };
        let dropped = original_rows.saturating_sub(stored.num_rows());
        if dropped > 0 {
            tracing::warn!(
                table,
                dropped_rows = dropped,
                "explicit YTsaurus oversized-value policy dropped source rows"
            );
        }
        Ok(stored)
    }

    async fn flush_pending(
        &self,
        pending: &mut Vec<Delivery>,
        events: &mpsc::Sender<SinkEvent>,
        deferred_commit: &mut Option<transferia_core::sink::DeliveryId>,
    ) -> anyhow::Result<()> {
        let Some(last) = pending.last() else {
            return Ok(());
        };
        let id = last.id;
        let source_messages = pending
            .iter()
            .map(|delivery| delivery.meta.source_messages)
            .sum();
        self.write_deliveries(pending).await?;
        self.counters.add_source_messages(source_messages);
        if self.has_staged_tables() {
            *deferred_commit = Some(id);
        } else {
            events
                .send(SinkEvent::CommittedThrough(id))
                .await
                .map_err(|_| anyhow::anyhow!("YTsaurus sink event receiver closed"))?;
        }
        pending.clear();
        self.counters.set_buffered_bytes(0);
        Ok(())
    }
}

/// Accepted rows belong to the final provider destination, even when the
/// current write uses a unique-sort staging table awaiting finalization.
pub(super) fn observe_static_rows_accepted(
    observer: &crate::metrics::observation::ObservationHandle,
    final_path: &str,
    rows: u64,
) {
    observer.record(crate::metrics::observation::Observation::SinkRowsAccepted {
        table: final_path,
        namespace: None,
        rows,
    });
}

pub(super) const fn dynamic_row_modification(
    operation: transferia_core::ChangeOperation,
) -> NativeRowModification {
    match operation {
        transferia_core::ChangeOperation::Create
        | transferia_core::ChangeOperation::SnapshotRead => NativeRowModification::Write,
        transferia_core::ChangeOperation::Update => NativeRowModification::Modify,
        transferia_core::ChangeOperation::Delete => NativeRowModification::Delete,
    }
}

pub(super) fn yt_guid(bytes: [u8; 16]) -> String {
    let first = u32::from_le_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]);
    let second = u32::from_le_bytes([bytes[4], bytes[5], bytes[6], bytes[7]]);
    let third = u32::from_le_bytes([bytes[8], bytes[9], bytes[10], bytes[11]]);
    let fourth = u32::from_le_bytes([bytes[12], bytes[13], bytes[14], bytes[15]]);
    format!("{fourth:x}-{third:x}-{second:x}-{first:x}")
}

impl Sink for YTsaurusSink {
    fn update_discovery(&mut self, discovery: std::sync::Arc<transferia_core::DeliveryDiscovery>) -> transferia_core::failure::DataPlaneResult<()> {
        self.discovery = discovery;
        Ok(())
    }

    fn run_session(
        &mut self,
        mut io: SinkIo,
    ) -> BoxFuture<'_, transferia_core::failure::DataPlaneResult<()>> {
        Box::pin(async move {
            let staged = self.has_staged_tables();
            let result: anyhow::Result<()> = async {
                let mut pending = Vec::<Delivery>::new();
                let mut buffered_bytes = 0_usize;
                let mut deferred_commit = None;
                if self.has_staged_tables() {
                    if let Some(scope) = &self.speedtest_scope {
                        verify_ytsaurus_speedtest_root(&self.client, scope).await?;
                    }
                    self.prepare_unique_staging().await?;
                }
                loop {
                    let delivery = if pending.is_empty() {
                        tokio::select! {
                            biased;
                            () = io.cancellation.cancelled() => None,
                            delivery = io.deliveries.recv() => delivery,
                        }
                    } else {
                        tokio::select! {
                            biased;
                            () = io.cancellation.cancelled() => None,
                            delivery = tokio::time::timeout(
                                Duration::from_millis(self.config.write_flush_interval_ms),
                                io.deliveries.recv(),
                            ) => match delivery {
                                Ok(delivery) => delivery,
                                Err(_) => {
                                    self.flush_pending(
                                        &mut pending,
                                        &io.events,
                                        &mut deferred_commit,
                                    )
                                    .await?;
                                    buffered_bytes = 0;
                                    continue;
                                }
                            },
                        }
                    };
                    let Some(delivery) = delivery else {
                        if io.cancellation.is_cancelled() {
                            self.counters.set_buffered_bytes(0);
                            return Ok(());
                        }
                        self.flush_pending(&mut pending, &io.events, &mut deferred_commit)
                            .await?;
                        if self.has_staged_tables() {
                            if let Some(scope) = &self.speedtest_scope {
                                verify_ytsaurus_speedtest_root(&self.client, scope).await?;
                            }
                            self.finalize_unique_tables().await.map_err(|error| {
                                anyhow::Error::from(DataPlaneFailure::fatal(error))
                            })?;
                            if let Some(id) = deferred_commit {
                                io.events
                                    .send(SinkEvent::CommittedThrough(id))
                                    .await
                                    .map_err(|_| {
                                        anyhow::anyhow!(
                                            "YTsaurus sink event receiver closed after primary-key finalization"
                                        )
                                    })?;
                            }
                        }
                        break;
                    };
                    buffered_bytes = buffered_bytes.saturating_add(
                        delivery
                            .outputs
                            .iter()
                            .map(transferia_core::SinkBatch::bytes)
                            .sum::<usize>(),
                    );
                    pending.push(delivery);
                    self.counters.set_buffered_bytes(buffered_bytes as u64);
                    let write_target_bytes = self
                        .config
                        .dynamic_write()
                        .map_or(self.config.write_target_bytes, |write| write.buffer_bytes);
                    if buffered_bytes < write_target_bytes {
                        continue;
                    }
                    self.flush_pending(&mut pending, &io.events, &mut deferred_commit)
                        .await?;
                    buffered_bytes = 0;
                }
                Ok(())
            }
            .await;
            if staged {
                result.map_err(DataPlaneFailure::fatal_or_passthrough)
            } else {
                result.map_err(DataPlaneFailure::retryable_or_passthrough)
            }
        })
    }
}

fn dynamic_schemas_equal(
    existing: &transferia_core::data::schema::DatasetSchema,
    expected: &transferia_core::data::schema::DatasetSchema,
) -> bool {
    existing.columns.len() == expected.columns.len()
        && expected.columns.iter().all(|expected_column| {
            existing.columns.iter().any(|existing_column| {
                existing_column.name == expected_column.name
                    && storage_data_types_equal(
                        &existing_column.data_type,
                        &expected_column.data_type,
                    )
                    && existing_column.nullable == expected_column.nullable
                    && existing_column.primary_key == expected_column.primary_key
            })
        })
}

#[cfg(test)]
pub(super) fn encode_arrow(batch: &RecordBatch) -> anyhow::Result<Vec<u8>> {
    encode_arrow_batches(std::slice::from_ref(batch))
}

pub(super) fn encode_arrow_batches(batches: &[RecordBatch]) -> anyhow::Result<Vec<u8>> {
    let batch = batches
        .first()
        .ok_or_else(|| anyhow::anyhow!("cannot encode an empty Arrow batch list"))?;
    let batches = batches
        .iter()
        .map(widen_timestamp_seconds)
        .collect::<anyhow::Result<Vec<_>>>()?;
    // YTsaurus maps the physical Arrow type to its table schema and rejects
    // Arrow extension annotations (for example `arrow.json`) even when their
    // storage type is a supported lossless Utf8 value.  Keep application
    // metadata in discovery, but send only the physical wire schema expected by
    // YTsaurus. Second-resolution timestamps are widened exactly to YTsaurus'
    // native microsecond representation; values and nullability are unchanged.
    let fields = batches[0]
        .schema()
        .fields()
        .iter()
        .map(|field| {
            let mut metadata = field.metadata().clone();
            metadata.retain(|key, _| !key.starts_with("ARROW:extension:"));
            field.as_ref().clone().with_metadata(metadata)
        })
        .collect::<Vec<_>>();
    let wire_schema = Arc::new(Schema::new_with_metadata(
        fields,
        batch.schema().metadata().clone(),
    ));
    let mut output =
        Vec::with_capacity(batches.iter().map(RecordBatch::get_array_memory_size).sum());
    {
        let mut writer = StreamWriter::try_new(&mut output, &wire_schema)?;
        for batch in &batches {
            let wire_batch =
                RecordBatch::try_new(Arc::clone(&wire_schema), batch.columns().to_vec())?;
            writer.write(&wire_batch)?;
        }
        writer.finish()?;
    }
    Ok(output)
}

pub(super) fn validate_temporal_values(batch: &RecordBatch) -> anyhow::Result<()> {
    for column in batch.columns() {
        match column.data_type() {
            DataType::Date32 => {
                let values = column
                    .as_any()
                    .downcast_ref::<Date32Array>()
                    .ok_or_else(|| anyhow::anyhow!("Arrow array type does not match schema"))?;
                anyhow::ensure!(
                    values
                        .iter()
                        .flatten()
                        .all(|days| (0..YT_DATE_UPPER_BOUND_DAYS).contains(&days)),
                    "YTsaurus date is outside the supported day range"
                );
            }
            DataType::Timestamp(TimeUnit::Second, None) => {
                let values = column
                    .as_any()
                    .downcast_ref::<TimestampSecondArray>()
                    .ok_or_else(|| anyhow::anyhow!("Arrow array type does not match schema"))?;
                for value in values.iter().flatten() {
                    let microseconds = value.checked_mul(1_000_000).ok_or_else(|| {
                        anyhow::anyhow!(
                            "YTsaurus timestamp seconds value cannot be widened to microseconds"
                        )
                    })?;
                    anyhow::ensure!(
                        (0..YT_TIMESTAMP_UPPER_BOUND_MICROSECONDS).contains(&microseconds),
                        "YTsaurus timestamp is outside the supported microsecond range"
                    );
                }
            }
            DataType::Timestamp(TimeUnit::Microsecond, None) => {
                let values = column
                    .as_any()
                    .downcast_ref::<arrow::array::TimestampMicrosecondArray>()
                    .ok_or_else(|| anyhow::anyhow!("Arrow array type does not match schema"))?;
                anyhow::ensure!(
                    values.iter().flatten().all(|value| {
                        (0..YT_TIMESTAMP_UPPER_BOUND_MICROSECONDS).contains(&value)
                    }),
                    "YTsaurus timestamp is outside the supported microsecond range"
                );
            }
            _ => {}
        }
    }
    Ok(())
}

fn widen_timestamp_seconds(batch: &RecordBatch) -> anyhow::Result<RecordBatch> {
    let mut changed = false;
    let mut fields = Vec::with_capacity(batch.num_columns());
    let mut columns = Vec::<ArrayRef>::with_capacity(batch.num_columns());
    for (field, column) in batch.schema().fields().iter().zip(batch.columns()) {
        if field.data_type() == &DataType::Timestamp(TimeUnit::Second, None) {
            changed = true;
            let values = column
                .as_any()
                .downcast_ref::<TimestampSecondArray>()
                .ok_or_else(|| anyhow::anyhow!("Arrow array type does not match schema"))?;
            let mut widened = TimestampMicrosecondBuilder::with_capacity(values.len());
            for value in values {
                match value {
                    Some(value) => {
                        let microseconds = value.checked_mul(1_000_000).ok_or_else(|| {
                            anyhow::anyhow!(
                                "YTsaurus timestamp seconds value cannot be widened to microseconds"
                            )
                        })?;
                        anyhow::ensure!(
                            (0..YT_TIMESTAMP_UPPER_BOUND_MICROSECONDS).contains(&microseconds),
                            "YTsaurus timestamp is outside the supported microsecond range"
                        );
                        widened.append_value(microseconds);
                    }
                    None => widened.append_null(),
                }
            }
            fields.push(
                arrow::datatypes::Field::new(
                    field.name(),
                    DataType::Timestamp(TimeUnit::Microsecond, None),
                    field.is_nullable(),
                )
                .with_metadata(field.metadata().clone()),
            );
            columns.push(Arc::new(widened.finish()));
        } else {
            fields.push(field.as_ref().clone());
            columns.push(Arc::clone(column));
        }
    }
    if !changed {
        return Ok(batch.clone());
    }
    Ok(RecordBatch::try_new(
        Arc::new(Schema::new_with_metadata(
            fields,
            batch.schema().metadata().clone(),
        )),
        columns,
    )?)
}

pub(super) fn validate_row_weight(batch: &RecordBatch, static_tables: bool) -> anyhow::Result<()> {
    for row in 0..batch.num_rows() {
        if row_exceeds_limits(batch, row, static_tables)? {
            let max_value_bytes = max_value_bytes(static_tables);
            anyhow::bail!(
                "YTsaurus row {row} exceeds the {MAX_STATIC_ROW_WEIGHT}-byte row limit or contains a value larger than the {max_value_bytes}-byte table limit"
            );
        }
    }
    Ok(())
}

pub(super) fn drop_oversized_rows(
    batch: &RecordBatch,
    static_tables: bool,
) -> anyhow::Result<RecordBatch> {
    let keep = (0..batch.num_rows())
        .map(|row| row_exceeds_limits(batch, row, static_tables).map(|exceeds| !exceeds))
        .collect::<anyhow::Result<Vec<_>>>()?;
    if keep.iter().all(|keep| *keep) {
        return Ok(batch.clone());
    }
    compute::filter_record_batch(batch, &arrow::array::BooleanArray::from(keep)).map_err(Into::into)
}

const fn max_value_bytes(static_tables: bool) -> usize {
    if static_tables {
        MAX_STATIC_ROW_WEIGHT
    } else {
        MAX_DYNAMIC_VALUE_BYTES
    }
}

fn row_exceeds_limits(
    batch: &RecordBatch,
    row: usize,
    static_tables: bool,
) -> anyhow::Result<bool> {
    let max_value_bytes = max_value_bytes(static_tables);
    let mut weight = 0_usize;
    for array in batch.columns() {
        if array.is_null(row) {
            continue;
        }
        let value_bytes = match array.data_type() {
            DataType::Boolean | DataType::Int8 | DataType::UInt8 => 1,
            DataType::Int16 | DataType::UInt16 => 2,
            DataType::Int32 | DataType::UInt32 | DataType::Float32 | DataType::Date32 => 4,
            DataType::Int64
            | DataType::UInt64
            | DataType::Float64
            | DataType::Date64
            | DataType::Timestamp(TimeUnit::Second | TimeUnit::Microsecond, None) => 8,
            DataType::Utf8 => array
                .as_any()
                .downcast_ref::<StringArray>()
                .ok_or_else(|| anyhow::anyhow!("Arrow array type does not match schema"))?
                .value_length(row) as usize,
            DataType::Binary => array
                .as_any()
                .downcast_ref::<BinaryArray>()
                .ok_or_else(|| anyhow::anyhow!("Arrow array type does not match schema"))?
                .value_length(row) as usize,
            DataType::LargeUtf8 => array
                .as_any()
                .downcast_ref::<LargeStringArray>()
                .ok_or_else(|| anyhow::anyhow!("Arrow array type does not match schema"))?
                .value_length(row) as usize,
            DataType::LargeBinary => array
                .as_any()
                .downcast_ref::<LargeBinaryArray>()
                .ok_or_else(|| anyhow::anyhow!("Arrow array type does not match schema"))?
                .value_length(row) as usize,
            other => anyhow::bail!("Arrow type {other:?} is not supported by YTsaurus sink"),
        };
        if value_bytes > max_value_bytes {
            return Ok(true);
        }
        weight = weight.saturating_add(value_bytes);
        if weight > MAX_STATIC_ROW_WEIGHT {
            return Ok(true);
        }
    }
    Ok(false)
}
