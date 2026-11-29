use std::collections::BTreeMap;
use std::sync::Arc;

use futures_util::future::BoxFuture;
use futures_util::SinkExt as _;

use super::{copy_binary, copy_text};
use crate::connectors::postgres::common::{quote_identifier, PostgresCopyFormat};
use crate::metrics::observation::{Observation, ObservationError, ObservationHandle};
use crate::metrics::SinkCounters;
use transferia_core::delivery::{DeliveryDiscovery, SinkLimits};
use transferia_core::failure::DataPlaneFailure;
use transferia_core::sink::{Delivery, Sink, SinkEvent, SinkIo};
use transferia_core::{project_sink_batch, ProjectedSinkBatch};

pub struct PostgresSink {
    client: tokio_postgres::Client,
    counters: Arc<SinkCounters>,
    discovery: Arc<DeliveryDiscovery>,
    limits: Arc<dyn SinkLimits>,

    copy_format: PostgresCopyFormat,
}

/// Provider-processed rows, published only when their owning transaction commits.
/// COPY confirms its row count. CDC counts the provider's collapsed operations,
/// including deletes and conflict no-ops, not SQL affected rows.
struct PendingTableRows<'a> {
    observer: ObservationHandle,
    counts: Option<BTreeMap<(Option<&'a str>, &'a str), u128>>,
}

impl<'a> PendingTableRows<'a> {
    fn new(observer: &ObservationHandle) -> Self {
        Self {
            observer: observer.clone(),
            counts: observer.is_enabled().then(BTreeMap::new),
        }
    }

    fn accepted(&mut self, namespace: Option<&'a str>, table: &'a str, rows: u64) {
        if let Some(counts) = &mut self.counts {
            *counts.entry((namespace, table)).or_default() += u128::from(rows);
        }
    }

    fn committed(self) {
        if let Some(counts) = self.counts {
            for ((namespace, table), rows) in counts {
                match u64::try_from(rows) {
                    Ok(rows) => self.observer.record(Observation::SinkRowsAccepted {
                        table,
                        namespace,
                        rows,
                    }),
                    Err(_) => self
                        .observer
                        .report_error(ObservationError::InvalidMeasurement),
                }
            }
        }
    }
}

impl PostgresSink {
    pub fn new(
        client: tokio_postgres::Client,
        counters: Arc<SinkCounters>,
        discovery: Arc<DeliveryDiscovery>,
        limits: Arc<dyn SinkLimits>,
        copy_format: PostgresCopyFormat,
    ) -> Self {
        Self {
            client,
            counters,
            discovery,
            limits,
            copy_format,
        }
    }

    async fn write_delivery(&mut self, delivery: &Delivery) -> anyhow::Result<()> {
        let observation = self.counters.observer().write_deliveries([delivery]);
        let mut table_rows = PendingTableRows::new(self.counters.observer());
        for batch in &delivery.outputs {
            self.limits
                .validate_batch(&self.discovery, batch)
                .map_err(DataPlaneFailure::fatal)?;
        }
        let projected = delivery
            .outputs
            .iter()
            .map(|batch| project_sink_batch(&self.discovery, batch))
            .collect::<anyhow::Result<Vec<_>>>()?;
        let started = std::time::Instant::now();
        let transaction = self.client.transaction().await?;
        // Validate all destinations before the first COPY. The relation locks
        // remain held through commit, so concurrent DDL cannot invalidate the
        // checked wire types or introduce a rounding typmod during this write.
        let tables = delivery.outputs.iter().map(|batch| batch.table.as_ref())
            .collect::<std::collections::BTreeSet<_>>();
        for table in tables {
            let dataset = self
                .discovery
                .datasets
                .iter()
                .find(|dataset| dataset.name.as_ref() == table)
                .ok_or_else(|| {
                    DataPlaneFailure::fatal(anyhow::anyhow!(
                        "PostgreSQL delivery contains undiscovered table '{table}'"
                    ))
                })?;
            super::schema::validate_destination(&transaction, table, &dataset.stored_schema)
                .await?;
        }
        let mut flushes = 0;
        for (batch_index, (batch, projected)) in delivery.outputs.iter().zip(projected).enumerate()
        {
            match projected {
                ProjectedSinkBatch::AppendOnly(stored) => {
                    if stored.num_rows() > 0 {
                        copy_batch(&transaction, &batch.table, &stored, self.copy_format).await?;
                        // copy_batch validates the server's COPY count against
                        // the stored rows before returning success.
                        table_rows.accepted(
                            batch.namespace.as_deref(),
                            &batch.table,
                            stored.num_rows() as u64,
                        );
                        flushes += 1;
                    }
                }
                ProjectedSinkBatch::Changelog(changelog) => {
                    let runs = if self.counters.observer().is_enabled() {
                        changelog.collapsed_runs_with_provenance()?
                    } else {
                        changelog.collapsed_runs()?
                    };
                    let logical_rows = self
                        .counters
                        .observer()
                        .is_enabled()
                        .then(|| accepted_changelog_rows(&changelog, &runs));
                    for (run_index, run) in runs.into_iter().enumerate() {
                        if run.batch.num_rows() == 0 {
                            continue;
                        }
                        let staging = format!(
                            "__transferia_{}_{}_{}",
                            delivery.id.get(),
                            batch_index,
                            run_index
                        );
                        create_staging_table(
                            &transaction,
                            &batch.table,
                            &staging,
                            run.operation,
                            &run.batch,
                        )
                        .await?;
                        copy_batch(&transaction, &staging, &run.batch, self.copy_format).await?;
                        match run.operation {
                            transferia_core::ChangeOperation::Create
                            | transferia_core::ChangeOperation::SnapshotRead => {
                                upsert_from_staging(
                                    &transaction,
                                    &batch.table,
                                    &staging,
                                    &run.batch,
                                    &changelog.primary_keys,
                                )
                                .await?;
                            }
                            transferia_core::ChangeOperation::Update => {
                                update_from_staging(
                                    &transaction,
                                    &batch.table,
                                    &staging,
                                    &run.batch,
                                    &changelog.primary_keys,
                                )
                                .await?;
                            }
                            transferia_core::ChangeOperation::Delete => {
                                delete_from_staging(
                                    &transaction,
                                    &batch.table,
                                    &staging,
                                    &changelog.primary_keys,
                                )
                                .await?;
                            }
                        }
                        flushes += 1;
                    }
                    if let Some(logical_rows) = logical_rows {
                        match logical_rows {
                            Ok(rows) => table_rows.accepted(
                                batch.namespace.as_deref(),
                                &batch.table,
                                rows as u64,
                            ),
                            Err(error) => self.counters.observer().report_error(error),
                        }
                    }
                }
            }
        }
        transaction.commit().await?;
        table_rows.committed();
        observation.finish(crate::metrics::observation::Outcome::Succeeded);
        self.counters.add_busy(started.elapsed());
        self.counters.add_rows(
            delivery
                .outputs
                .iter()
                .map(|batch| batch.rows() as u64)
                .sum(),
        );
        self.counters.add_bytes(
            delivery
                .outputs
                .iter()
                .map(|batch| batch.bytes() as u64)
                .sum(),
        );
        for _ in 0..flushes {
            self.counters.add_flush();
        }
        Ok(())
    }
}

fn accepted_changelog_rows(
    changelog: &transferia_core::ChangelogBatch,
    runs: &[transferia_core::ChangelogRun],
) -> Result<usize, ObservationError> {
    if changelog.operations().iter().all(|operation| {
        matches!(
            operation,
            transferia_core::ChangeOperation::Create
                | transferia_core::ChangeOperation::SnapshotRead
        )
    }) {
        // Insert-only input is not deduplicated by the legacy producer's count.
        return Ok(changelog.rows().num_rows());
    }
    let mut origins = std::collections::BTreeSet::new();
    for run in runs {
        origins.extend(
            run.logical_event_positions()
                .ok_or(ObservationError::Unavailable)?
                .iter()
                .copied(),
        );
    }
    Ok(origins.len())
}

async fn create_staging_table(
    transaction: &tokio_postgres::Transaction<'_>,
    table: &str,
    staging: &str,
    operation: transferia_core::ChangeOperation,
    batch: &arrow::record_batch::RecordBatch,
) -> anyhow::Result<()> {
    let query = match operation {
        transferia_core::ChangeOperation::Create
        | transferia_core::ChangeOperation::SnapshotRead => format!(
            "CREATE TEMP TABLE {} (LIKE {} INCLUDING DEFAULTS) ON COMMIT DROP",
            quote_identifier(staging),
            quote_identifier(table)
        ),
        transferia_core::ChangeOperation::Update | transferia_core::ChangeOperation::Delete => {
            format!(
                "CREATE TEMP TABLE {} ON COMMIT DROP AS SELECT {} FROM {} WITH NO DATA",
                quote_identifier(staging),
                batch
                    .schema()
                    .fields()
                    .iter()
                    .map(|field| quote_identifier(field.name()))
                    .collect::<Vec<_>>()
                    .join(", "),
                quote_identifier(table)
            )
        }
    };
    transaction.batch_execute(&query).await?;
    Ok(())
}

async fn update_from_staging(
    transaction: &tokio_postgres::Transaction<'_>,
    table: &str,
    staging: &str,
    batch: &arrow::record_batch::RecordBatch,
    primary_keys: &[String],
) -> anyhow::Result<()> {
    let updates = batch
        .schema()
        .fields()
        .iter()
        .filter(|field| !primary_keys.iter().any(|key| key == field.name()))
        .map(|field| {
            let column = quote_identifier(field.name());
            format!("{column} = staged.{column}")
        })
        .collect::<Vec<_>>();
    let predicate = primary_keys
        .iter()
        .map(|key| {
            let key = quote_identifier(key);
            format!("target.{key} = staged.{key}")
        })
        .collect::<Vec<_>>()
        .join(" AND ");
    let affected = if updates.is_empty() {
        let row = transaction
            .query_one(
                &format!(
                    "SELECT count(*)::bigint FROM {} AS target JOIN {} AS staged ON {predicate}",
                    quote_identifier(table),
                    quote_identifier(staging)
                ),
                &[],
            )
            .await?;
        u64::try_from(row.get::<_, i64>(0))?
    } else {
        transaction
            .execute(
                &format!(
                    "UPDATE {} AS target SET {} FROM {} AS staged WHERE {predicate}",
                    quote_identifier(table),
                    updates.join(", "),
                    quote_identifier(staging)
                ),
                &[],
            )
            .await?
    };
    anyhow::ensure!(
        affected == batch.num_rows() as u64,
        "PostgreSQL UPDATE matched {affected} rows, expected {}; destination state is incomplete",
        batch.num_rows()
    );
    Ok(())
}

async fn copy_batch(
    transaction: &tokio_postgres::Transaction<'_>,
    table: &str,
    batch: &arrow::record_batch::RecordBatch,
    format: PostgresCopyFormat,
) -> anyhow::Result<()> {
    let columns = batch
        .schema()
        .fields()
        .iter()
        .map(|field| quote_identifier(field.name()))
        .collect::<Vec<_>>()
        .join(", ");
    let (wire_format, payload) = match format {
        PostgresCopyFormat::Binary => (
            "BINARY",
            copy_binary::encode(batch).map_err(DataPlaneFailure::fatal)?,
        ),
        PostgresCopyFormat::Text => (
            "TEXT",
            copy_text::encode(batch).map_err(DataPlaneFailure::fatal)?,
        ),
    };
    let query = format!(
        "COPY {} ({columns}) FROM STDIN (FORMAT {wire_format})",
        quote_identifier(table)
    );
    let sink = transaction.copy_in(&query).await?;
    tokio::pin!(sink);
    sink.as_mut().send(payload).await?;
    let rows = sink.as_mut().finish().await?;
    anyhow::ensure!(
        rows == batch.num_rows() as u64,
        "PostgreSQL COPY inserted {rows} rows, expected {}",
        batch.num_rows()
    );
    Ok(())
}

async fn upsert_from_staging(
    transaction: &tokio_postgres::Transaction<'_>,
    table: &str,
    staging: &str,
    batch: &arrow::record_batch::RecordBatch,
    primary_keys: &[String],
) -> anyhow::Result<()> {
    let columns = batch
        .schema()
        .fields()
        .iter()
        .map(|field| quote_identifier(field.name()))
        .collect::<Vec<_>>();
    let updates = batch
        .schema()
        .fields()
        .iter()
        .filter(|field| !primary_keys.iter().any(|key| key == field.name()))
        .map(|field| {
            let column = quote_identifier(field.name());
            format!("{column} = EXCLUDED.{column}")
        })
        .collect::<Vec<_>>();
    let conflict = if updates.is_empty() {
        "DO NOTHING".to_owned()
    } else {
        format!("DO UPDATE SET {}", updates.join(", "))
    };
    transaction
        .execute(
            &format!(
                "INSERT INTO {} ({}) SELECT {} FROM {} ON CONFLICT ({}) {conflict}",
                quote_identifier(table),
                columns.join(", "),
                columns.join(", "),
                quote_identifier(staging),
                primary_keys
                    .iter()
                    .map(|key| quote_identifier(key))
                    .collect::<Vec<_>>()
                    .join(", ")
            ),
            &[],
        )
        .await?;
    Ok(())
}

async fn delete_from_staging(
    transaction: &tokio_postgres::Transaction<'_>,
    table: &str,
    staging: &str,
    primary_keys: &[String],
) -> anyhow::Result<()> {
    let predicate = primary_keys
        .iter()
        .map(|key| {
            let key = quote_identifier(key);
            format!("target.{key} = staged.{key}")
        })
        .collect::<Vec<_>>()
        .join(" AND ");
    transaction
        .execute(
            &format!(
                "DELETE FROM {} AS target USING {} AS staged WHERE {predicate}",
                quote_identifier(table),
                quote_identifier(staging)
            ),
            &[],
        )
        .await?;
    Ok(())
}

impl Sink for PostgresSink {
    fn update_discovery(&mut self, discovery: std::sync::Arc<transferia_core::DeliveryDiscovery>) -> transferia_core::failure::DataPlaneResult<()> {
        self.discovery = discovery;
        Ok(())
    }

    fn run_session(
        &mut self,
        mut io: SinkIo,
    ) -> BoxFuture<'_, transferia_core::failure::DataPlaneResult<()>> {
        Box::pin(async move {
            let result: anyhow::Result<()> = async {
                while let Some(delivery) = tokio::select! { biased; () = io.cancellation.cancelled() => None, delivery = io.deliveries.recv() => delivery }
                {
                    let id = delivery.id;
                    let source_messages = delivery.meta.source_messages;
                    self.write_delivery(&delivery).await?;
                    self.counters.add_source_messages(source_messages);
                    io.events
                        .send(SinkEvent::CommittedThrough(id))
                        .await
                        .map_err(|_| anyhow::anyhow!("PostgreSQL sink event receiver closed"))?;
                }
                Ok(())
            }
            .await;
            result.map_err(DataPlaneFailure::retryable_or_passthrough)
        })
    }
}

#[cfg(test)]
#[path = "tests/writer_observation.rs"]
mod tests;
