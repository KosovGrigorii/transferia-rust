use std::collections::VecDeque;
use std::fmt;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;

use anyhow::Context as _;
use arrow::record_batch::RecordBatch;
use tokio::sync::mpsc;
use tokio::time::{sleep, Duration};
use tokio_util::sync::CancellationToken;

use transferia_core::data::message::{Message, SourceBatch};
use transferia_core::data::table_data::TableData;
use transferia_core::failure::{DataPlaneFailure, DataPlaneResult};
use transferia_core::memory::{MemoryReservation, PipelineMemory};
use transferia_core::sink::{
    Delivery, DeliveryId, DeliveryMeta, DeliveryTiming, Sink, SinkBatch, SinkEvent, SinkIo,
};
use transferia_core::source::{CommitMarker, Source};
use transferia_delivery_contracts::metrics::observation::{
    MiddlewareKind, Observation, ObservationError, ObservationHandle, Outcome,
};
use transferia_delivery_contracts::metrics::ParseCounters;
use transferia_delivery_contracts::middleware::Middleware;
use transferia_delivery_contracts::parser::{ParserFactory, ParserSession};

mod admission;
mod row_count;
use admission::DeliveryOutput;
pub use admission::{DatasetAdmission, DatasetStage};

pub use row_count::{OutputDatasetRowCount, OutputRowCounts};

const CHANNEL_CAPACITY: usize = 8;
const INITIAL_BACKOFF_MS: u64 = 10;
const MAX_BACKOFF_MS: u64 = 30_000;

/// Monotonic source-commit progress shared across retries of one partition.
#[derive(Default)]
pub struct PipelineProgress {
    observation: ObservationHandle,
    committed_groups: AtomicU64,
    finite_source_drained: AtomicBool,
}

impl PipelineProgress {
    #[must_use]
    pub const fn new() -> Self {
        Self {
            observation: ObservationHandle::disabled(),
            committed_groups: AtomicU64::new(0),
            finite_source_drained: AtomicBool::new(false),
        }
    }

    #[must_use]
    pub fn with_observer(observation: ObservationHandle) -> Self {
        Self {
            observation,
            ..Self::new()
        }
    }

    #[must_use]
    pub fn checkpoint(&self) -> u64 {
        self.committed_groups.load(Ordering::Acquire)
    }

    #[must_use]
    pub fn advanced_since(&self, checkpoint: u64) -> bool {
        self.checkpoint() > checkpoint
    }

    fn record_source_commit(&self) {
        self.committed_groups.fetch_add(1, Ordering::AcqRel);
    }

    fn record_finite_source_drained(&self) {
        self.finite_source_drained.store(true, Ordering::Release);
    }

    /// Reports whether EOF was observed only after every emitted delivery was durably committed.
    #[must_use]
    pub fn finite_source_drained(&self) -> bool {
        self.finite_source_drained.load(Ordering::Acquire)
    }
}

struct ReadEnvelope {
    id: DeliveryId,
    payload: ReadPayload,
    memory: Vec<MemoryReservation>,
    meta: DeliveryMeta,
}

enum ReadPayload {
    Dataset(Box<transferia_core::DiscoveredDataset>),
    Raw(Vec<Message>),
    Typed(Vec<TableData>),
}

struct CommitEntry {
    id: DeliveryId,
    marker: Option<CommitMarker>,
    push: Option<AcceptedPush>,
}

/// Metadata shares the existing outstanding-delivery ledger. No independent
/// queue or retained batch is introduced. An abandoned entry emits no success.
struct AcceptedPush {
    observer: ObservationHandle,
    timing: Arc<DeliveryTiming>,
    write_acknowledged: bool,
}

fn arrow_batch_bytes(batch: &RecordBatch) -> usize {
    batch
        .columns()
        .iter()
        .map(|column| column.get_array_memory_size())
        .sum()
}

async fn apply_middlewares(
    mut data: TableData,
    middlewares: &[Box<dyn Middleware>],
    observation: &ObservationHandle,
    timing: Option<&DeliveryTiming>,
) -> anyhow::Result<TableData> {
    if data.is_dlq {
        return Ok(data);
    }
    let started = timing.filter(|_| !middlewares.is_empty()).map(|_| std::time::Instant::now());
    let mut transformation_input = None;
    for middleware in middlewares {
        let observed = observation.is_enabled()
            && middleware.applies_to(data.namespace.as_deref(), &data.table);
        let input_rows = data.batch.num_rows() as u64;
        let kind = observation
            .is_enabled()
            .then(|| middleware.observation_kind());
        if kind == Some(MiddlewareKind::Filter) {
            if let Some(input_rows) = transformation_input.take() {
                observation.record(Observation::TransformationFinished {
                    input_rows,
                    output_rows: Some(data.batch.num_rows() as u64),
                    outcome: Outcome::Succeeded,
                });
            }
        } else if observed && transformation_input.is_none() {
            transformation_input = Some(input_rows);
        }
        let result = middleware.process(data).await;
        if observed && kind == Some(MiddlewareKind::Filter) {
            observation.record(Observation::FilterFinished {
                input_rows,
                output_rows: result
                    .as_ref()
                    .ok()
                    .map(|output| output.batch.num_rows() as u64),
                outcome: if result.is_ok() {
                    Outcome::Succeeded
                } else {
                    Outcome::Failed
                },
            });
        }
        if result.is_err() {
            if let Some(input_rows) = transformation_input.take() {
                observation.record(Observation::TransformationFinished {
                    input_rows,
                    output_rows: None,
                    outcome: Outcome::Failed,
                });
            }
        }
        data = result?;
    }
    if let Some(input_rows) = transformation_input {
        observation.record(Observation::TransformationFinished {
            input_rows,
            output_rows: Some(data.batch.num_rows() as u64),
            outcome: Outcome::Succeeded,
        });
    }
    if let Some(started) = started {
        if timing.is_some_and(|timing| !timing.add_middleware(started.elapsed())) {
            observation.report_error(ObservationError::InvalidMeasurement);
        }
    }
    Ok(data)
}

fn make_sink_batch(
    data: TableData,
    byte_size: usize,
    reservation: MemoryReservation,
) -> Option<SinkBatch> {
    if data.batch.num_rows() == 0 {
        return None;
    }
    Some(SinkBatch {
        table: data.table,
        is_dlq: data.is_dlq,
        schema: data.schema,
        namespace: data.namespace,
        batch: data.batch,
        byte_size,
        memory: reservation,
        system_columns: data.system_columns,
    })
}

#[expect(
    clippy::unreachable,
    reason = "typed and raw variants are separated before parser dispatch"
)]
async fn parser_loop(
    mut input: mpsc::Receiver<ReadEnvelope>,
    output: DeliveryOutput,
    parser_factory: Arc<dyn ParserFactory>,
    middlewares: Arc<Vec<Box<dyn Middleware>>>,
    memory: PipelineMemory,
    counters: Arc<ParseCounters>,
    output_row_counts: Option<Arc<OutputRowCounts>>,
    cancellation: CancellationToken,
    observation: ObservationHandle,
) -> anyhow::Result<()> {
    if observation.is_enabled() {
        for middleware in middlewares.iter() {
            observation.record(Observation::MiddlewareInitialized {
                kind: middleware.observation_kind(),
            });
        }
    }
    let mut parser: Option<Box<dyn ParserSession>> = None;
    let mut downstream_pressured = false;
    let memory_limit_bytes = memory.limit();
    while !cancellation.is_cancelled() {
        if downstream_pressured {
            let capacity_available = tokio::select! {
                () = memory.wait_transform_below_limit() => true,
                () = cancellation.cancelled() => false,
            };
            if !capacity_available {
                return Ok(());
            }
        }
        let envelope = tokio::select! {
            biased;
            () = cancellation.cancelled() => return Ok(()),
            envelope = input.recv() => envelope,
        };
        let Some(envelope) = envelope else {
            return Ok(());
        };

        if let ReadPayload::Dataset(dataset) = envelope.payload {
            if let Some(row_counts) = &output_row_counts {
                row_counts.observe_delivery(envelope.id, &[])?;
            }
            output.admit(envelope.id, *dataset, envelope.meta.timing, &observation).await?;
            continue;
        }
        if let ReadPayload::Typed(tables) = envelope.payload {
            let mut outputs = Vec::with_capacity(tables.len());
            let mut output_bytes = 0_usize;
            let mut output_rows = 0_u64;
            for table in tables {
                let table = apply_middlewares(table, middlewares.as_slice(), &observation, envelope.meta.timing.as_deref()).await?;
                let bytes = arrow_batch_bytes(&table.batch);
                output_bytes = output_bytes.saturating_add(bytes);
                output_rows = output_rows.saturating_add(table.batch.num_rows() as u64);
                outputs.push((table, bytes));
            }
            let output_memory = if outputs.is_empty() {
                None
            } else {
                let reservation = tokio::select! {
                    reservation = memory.admit_active_transform(output_bytes) => Some(reservation),
                    () = cancellation.cancelled() => None,
                };
                let Some(reservation) = reservation else {
                    return Ok(());
                };
                drop(envelope.memory);
                Some(reservation.finish(output_bytes))
            };
            counters.add_rows(output_rows);
            counters.add_arrow_bytes(output_bytes as u64);
            counters.add_source_messages(envelope.meta.source_messages);
            let outputs = outputs
                .into_iter()
                .filter_map(|(table, bytes)| {
                    output_memory
                        .as_ref()
                        .and_then(|memory| make_sink_batch(table, bytes, memory.clone()))
                })
                .collect::<Vec<_>>();
            if let Some(row_counts) = &output_row_counts {
                if matches!(&output, DeliveryOutput::Evolving(_)) {
                    row_counts.admit_datasets(outputs.iter().map(|batch| (Arc::clone(&batch.table), batch.is_dlq)))?;
                }
                row_counts.observe_delivery(envelope.id, &outputs)?;
            }
            if output
                .send(Delivery {
                    id: envelope.id,
                    outputs,
                    meta: envelope.meta,
                }, &observation)
                .await
                .is_err()
            {
                return Ok(());
            }
            downstream_pressured = memory.is_transform_pressured();
            continue;
        }
        let ReadPayload::Raw(messages) = envelope.payload else {
            unreachable!();
        };
        let envelope = ReadEnvelope {
            id: envelope.id,
            payload: ReadPayload::Raw(messages),
            memory: envelope.memory,
            meta: envelope.meta,
        };

        // Keep each partition's mutable parser session logically affine while
        // lending it to Tokio's bounded blocking pool only for CPU work. Idle
        // partitions retain no OS thread (and do not even construct a session
        // until their first delivery).
        let parser_factory = Arc::clone(&parser_factory);
        let estimate_task = tokio::task::spawn_blocking(move || {
            let parser =
                parser.unwrap_or_else(|| parser_factory.create_session(memory_limit_bytes));
            let ReadPayload::Raw(messages) = &envelope.payload else {
                unreachable!();
            };
            let output_bound = parser.output_memory_bound(messages);
            (parser, envelope, output_bound)
        });
        let (active_parser, envelope, output_bound) =
            parser_worker_result("estimate", estimate_task.await)?;
        let ReadEnvelope {
            id,
            payload,
            memory: source_memory,
            meta,
        } = envelope;
        let ReadPayload::Raw(messages) = payload else {
            unreachable!();
        };
        let admission_bound = output_bound;
        let parse_memory = if messages.is_empty() {
            None
        } else {
            tokio::select! {
                reservation = memory.admit_active_transform(admission_bound) => Some(reservation),
                () = cancellation.cancelled() => None,
            }
        };
        if !messages.is_empty() && parse_memory.is_none() {
            return Ok(());
        }
        let parse_task = tokio::task::spawn_blocking(move || {
            let mut parser = active_parser;
            let started = std::time::Instant::now();
            let parsed = parser
                .parse_into(messages)
                .map(|(valid, dlq)| (valid, dlq, started.elapsed()))
                .map_err(|error| {
                    anyhow::anyhow!("parser failed for delivery {}: {error}", id.get())
                });
            // Keep admission live until the blocking parser work is joined.
            (parser, parse_memory, source_memory, parsed)
        });
        let (active_parser, parse_memory, source_memory, parsed) =
            parser_worker_result("parse", parse_task.await)?;
        parser = Some(active_parser);
        let (valid, dlq, parse_busy) = parsed?;
        if observation.is_enabled() {
            observation.record(Observation::SourceItems {
                counts: transferia_delivery_contracts::metrics::observation::ItemCounts {
                    rows: valid
                        .iter()
                        .map(|table| table.batch.num_rows() as u64)
                        .sum::<u64>()
                        + dlq
                            .as_ref()
                            .map_or(0, |table| table.batch.num_rows() as u64),
                    dataset_admissions: 0,
                },
            });
        }
        // Parsing materializes owned Arrow arrays, so the source buffers can be
        // released before middleware allocates any additional output.
        drop(source_memory);
        let mut transformed = Vec::with_capacity(valid.len());
        let mut valid_bytes = 0_usize;
        let mut valid_rows = 0_usize;
        for table in valid {
            let table = apply_middlewares(table, middlewares.as_slice(), &observation, meta.timing.as_deref())
                .await
                .map_err(|error| {
                    anyhow::anyhow!("middleware failed for delivery {}: {error}", id.get())
                })?;
            let bytes = arrow_batch_bytes(&table.batch);
            valid_bytes = valid_bytes.saturating_add(bytes);
            valid_rows = valid_rows.saturating_add(table.batch.num_rows());
            transformed.push((table, bytes));
        }
        counters.add_parse_busy(parse_busy);
        counters.add_rows(valid_rows as u64);
        let dlq_bytes = dlq
            .as_ref()
            .map_or(0, |batch| arrow_batch_bytes(&batch.batch));
        counters.add_arrow_bytes(valid_bytes as u64);
        counters.add_source_messages(meta.source_messages);
        if let Some(dlq) = &dlq {
            counters.add_dlq_rows(dlq.batch.num_rows() as u64);
        }

        let output_bytes = valid_bytes.saturating_add(dlq_bytes);
        let has_output = valid_rows > 0
            || dlq.as_ref().is_some_and(|batch| batch.batch.num_rows() > 0);
        if has_output && output_bytes > output_bound {
            tracing::warn!(
                delivery_id = id.get(),
                actual_bytes = output_bytes,
                estimated_bytes = output_bound,
                "parser output exceeded its admission estimate; accounting exact output",
            );
        }
        let output_memory = match (has_output, parse_memory) {
            (true, Some(reservation)) => Some(reservation.finish(output_bytes)),
            (false, Some(reservation)) => {
                drop(reservation);
                None
            }
            (false, None) => None,
            (true, None) => Some(memory.reserve_transform(output_bytes)),
        };
        let mut outputs = Vec::with_capacity(transformed.len() + usize::from(dlq.is_some()));
        for (table, bytes) in transformed {
            if let Some(batch) = output_memory.as_ref().and_then(|memory| make_sink_batch(table, bytes, memory.clone())) {
                outputs.push(batch);
            }
        }
        if let Some(dlq) = dlq {
            if let Some(batch) = output_memory
                .as_ref()
                .and_then(|memory| make_sink_batch(dlq, dlq_bytes, memory.clone()))
            {
                outputs.push(batch);
            }
        }
        drop(output_memory);
        if let Some(row_counts) = &output_row_counts {
            if matches!(&output, DeliveryOutput::Evolving(_)) {
                row_counts.admit_datasets(outputs.iter().map(|batch| (Arc::clone(&batch.table), batch.is_dlq)))?;
            }
            row_counts.observe_delivery(id, &outputs)?;
        }
        if output.send(Delivery { id, outputs, meta }, &observation).await.is_err() {
            return Ok(());
        }
        downstream_pressured = memory.is_transform_pressured();
    }
    Ok(())
}

#[derive(Debug)]
struct ParserInfrastructureFailure(anyhow::Error);

impl fmt::Display for ParserInfrastructureFailure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

impl std::error::Error for ParserInfrastructureFailure {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(self.0.as_ref())
    }
}

fn parser_worker_result<T>(
    operation: &'static str,
    result: Result<T, tokio::task::JoinError>,
) -> anyhow::Result<T> {
    result.map_err(|error| {
        ParserInfrastructureFailure(anyhow::anyhow!(
            "parser {operation} blocking task failed: {error}"
        ))
        .into()
    })
}

async fn commit_through(
    source: &mut Box<dyn Source>,
    ledger: &mut VecDeque<CommitEntry>,
    committed: DeliveryId,
    progress: &PipelineProgress,
    output_row_counts: Option<&OutputRowCounts>,
) -> anyhow::Result<()> {
    let valid_range = ledger
        .front()
        .zip(ledger.back())
        .is_some_and(|(first, last)| first.id <= committed && committed <= last.id);
    if !valid_range {
        return Err(DataPlaneFailure::fatal(anyhow::anyhow!(
            "sink committed unknown delivery {}; outstanding range is {:?}..={:?}",
            committed.get(),
            ledger.front().map(|entry| entry.id.get()),
            ledger.back().map(|entry| entry.id.get())
        ))
        .into());
    }
    let committed_entries = ledger
        .iter()
        .take_while(|entry| entry.id <= committed)
        .count();
    if let Some(row_counts) = output_row_counts {
        row_counts.validate_commit_through(committed)?;
    }
    let markers = ledger
        .iter()
        .take(committed_entries)
        .filter_map(|entry| {
            entry.marker.clone().map(|marker| match &entry.push {
                Some(push) => marker.with_timing(push.timing.clone()),
                None => marker,
            })
        })
        .collect::<Vec<_>>();
    for entry in ledger.iter_mut().take(committed_entries) {
        if let Some(push) = &mut entry.push {
            if !push.write_acknowledged {
                if let Some(elapsed) = push.observer.push_elapsed(&push.timing) {
                    push.observer.record(Observation::SourceWriteAcknowledged { elapsed });
                }
                push.write_acknowledged = true;
            }
        }
    }
    if !markers.is_empty() {
        source.commit_offsets(&markers).await.with_context(|| {
            format!("source commit failed through delivery {}", committed.get())
        })?;
        progress.record_source_commit();
        // Destination success is necessary but insufficient: observe the
        // source-owned operation only after its actual checkpoint succeeds.
        for entry in ledger.iter_mut().take(committed_entries) {
            if entry.marker.is_some() {
                if let Some(push) = entry.push.take() {
                    if let Some(elapsed) = push.observer.push_elapsed(&push.timing) {
                        push.observer.record(Observation::SourceHandoffFinished {
                            elapsed,
                            outcome: Outcome::Succeeded,
                        });
                    }
                }
            }
        }
    }
    if let Some(row_counts) = output_row_counts {
        row_counts.commit_through(committed)?;
    }
    for _ in 0..committed_entries {
        ledger
            .pop_front()
            .ok_or_else(|| anyhow::anyhow!("commit ledger underflow"))?;
    }
    Ok(())
}

async fn reserve_source_memory_with_events(
    source: &mut Box<dyn Source>,
    ledger: &mut VecDeque<CommitEntry>,
    events: &mut mpsc::Receiver<SinkEvent>,
    memory: &PipelineMemory,
    bytes: usize,
    cancellation: &CancellationToken,
    progress: &PipelineProgress,
    output_row_counts: Option<&OutputRowCounts>,
) -> anyhow::Result<Option<MemoryReservation>> {
    let reservation = memory.reserve(bytes);
    tokio::pin!(reservation);
    loop {
        tokio::select! {
            biased;
            () = cancellation.cancelled() => return Ok(None),
            event = events.recv() => {
                let event = event.ok_or_else(|| anyhow::anyhow!(
                    "sink event stream closed while reserving source memory"
                ))?;
                let SinkEvent::CommittedThrough(id) = event;
                commit_through(source, ledger, id, progress, output_row_counts).await?;
            }
            reservation = &mut reservation => return Ok(Some(reservation)),
        }
    }
}

async fn reader_loop(
    mut source: Box<dyn Source>,
    output: mpsc::Sender<ReadEnvelope>,
    events: mpsc::Receiver<SinkEvent>,
    memory: PipelineMemory,
    cancellation: CancellationToken,
    progress: Arc<PipelineProgress>,
    output_row_counts: Option<Arc<OutputRowCounts>>,
) -> anyhow::Result<()> {
    let pipeline_result = reader_loop_inner(
        &mut source,
        output,
        events,
        memory,
        cancellation,
        progress,
        output_row_counts,
    )
    .await;
    let shutdown_result = source.shutdown().await.map_err(anyhow::Error::new);
    match (pipeline_result, shutdown_result) {
        (Ok(_completion), Ok(())) => Ok(()),
        (Ok(completion), Err(_shutdown_error)) => {
            // Shutdown is a resource-release barrier, not a second durability
            // decision. At finite EOF the ledger has already been drained and
            // every source marker has been committed; turning a later session
            // close failure into a retry would replay already-committed rows.
            // Cancellation similarly remains the primary outcome. Do not log
            // the connector error because an SDK error may contain credentials.
            tracing::warn!(
                completion = completion.as_str(),
                "source shutdown failed after the pipeline outcome was decided; preserving that outcome"
            );
            Ok(())
        }
        (Err(pipeline_error), Ok(())) => Err(pipeline_error),
        (Err(pipeline_error), Err(_shutdown_error)) => {
            tracing::warn!("source shutdown failed while handling an earlier pipeline failure");
            Err(pipeline_error)
        }
    }
}

#[derive(Clone, Copy)]
enum ReaderCompletion {
    Cancelled,
    FiniteSourceDrained,
}

impl ReaderCompletion {
    const fn as_str(self) -> &'static str {
        match self {
            Self::Cancelled => "cancelled",
            Self::FiniteSourceDrained => "finite_source_drained",
        }
    }
}

#[expect(
    clippy::unreachable,
    reason = "Finished is handled immediately before exhaustive payload extraction"
)]
async fn reader_loop_inner(
    source: &mut Box<dyn Source>,
    output: mpsc::Sender<ReadEnvelope>,
    mut events: mpsc::Receiver<SinkEvent>,
    memory: PipelineMemory,
    cancellation: CancellationToken,
    progress: Arc<PipelineProgress>,
    output_row_counts: Option<Arc<OutputRowCounts>>,
) -> anyhow::Result<ReaderCompletion> {
    let mut ledger = VecDeque::new();
    let mut next_id = DeliveryId::new(1);
    let mut backoff_ms = INITIAL_BACKOFF_MS;
    loop {
        // `Source::read_batch` is not required to be cancellation-safe. A source may
        // already have removed records from its transport into a call-local buffer
        // before the future becomes ready. Selecting a sink commit event against that
        // future would drop the buffer and silently lose those records. Only explicit
        // pipeline cancellation may abandon an in-flight read; source progress has not
        // been committed in that case, so a later run can replay it.
        let read = tokio::select! {
            () = cancellation.cancelled() => return Ok(ReaderCompletion::Cancelled),
            read = source.read_batch() => read,
        };

        let batch = read?;
        if matches!(&batch, SourceBatch::Dataset { .. }) {
            progress.observation.record(Observation::SourceItems {
                counts: transferia_delivery_contracts::metrics::observation::ItemCounts {
                    rows: 0,
                    dataset_admissions: 1,
                },
            });
        }
        while let Ok(SinkEvent::CommittedThrough(id)) = events.try_recv() {
            commit_through(
                source,
                &mut ledger,
                id,
                progress.as_ref(),
                output_row_counts.as_deref(),
            )
            .await?;
        }
        if matches!(batch, SourceBatch::Finished) {
            // Close the parser input before waiting for the durability ledger.
            // Finite sources need the parser and sink to observe EOF so that
            // open sink buffers can be flushed and committed.
            drop(output);
            while !ledger.is_empty() {
                let event = tokio::select! {
                    () = cancellation.cancelled() => return Ok(ReaderCompletion::Cancelled),
                    event = events.recv() => event.ok_or_else(|| {
                        anyhow::anyhow!("sink event stream closed before source completion")
                    })?,
                };
                let SinkEvent::CommittedThrough(id) = event;
                commit_through(
                    source,
                    &mut ledger,
                    id,
                    progress.as_ref(),
                    output_row_counts.as_deref(),
                )
                .await?;
            }
            tracing::info!(
                deliveries = next_id.get().saturating_sub(1),
                "finite source durability ledger drained"
            );
            progress.record_finite_source_drained();
            return Ok(ReaderCompletion::FiniteSourceDrained);
        }
        let (payload, mut batch_memory, mut marker, source_payload_bytes, source_messages) =
            match batch {
                SourceBatch::Dataset {
                    dataset,
                    commit_marker,
                    memory,
                } => (
                    ReadPayload::Dataset(dataset),
                    memory,
                    Some(commit_marker),
                    0,
                    0,
                ),
                SourceBatch::Raw {
                    messages,
                    commit_marker,
                    memory,
                } => {
                    let bytes = messages
                        .iter()
                        .map(|message| message.value.len() as u64)
                        .sum::<u64>();
                    let source_messages = messages.len() as u64;
                    (
                        ReadPayload::Raw(messages),
                        memory,
                        commit_marker,
                        bytes,
                        source_messages,
                    )
                }
                SourceBatch::Typed {
                    tables,
                    source_rows,
                    commit_marker,
                    memory,
                } => {
                    let bytes = tables
                        .iter()
                        .map(|table| arrow_batch_bytes(&table.batch) as u64)
                        .sum();
                    (
                        ReadPayload::Typed(tables),
                        memory,
                        commit_marker,
                        bytes,
                        source_rows,
                    )
                }
                SourceBatch::Finished => unreachable!(),
            };
        let payload_is_empty = match &payload {
            ReadPayload::Dataset(_) => false,
            ReadPayload::Raw(messages) => messages.is_empty(),
            ReadPayload::Typed(tables) => tables.iter().all(|table| table.batch.num_rows() == 0),
        };
        if payload_is_empty && marker.is_none() {
            tokio::select! {
                () = cancellation.cancelled() => return Ok(ReaderCompletion::Cancelled),
                event = events.recv() => {
                    if let Some(SinkEvent::CommittedThrough(id)) = event {
                        commit_through(
                            source,
                            &mut ledger,
                            id,
                            progress.as_ref(),
                            output_row_counts.as_deref(),
                        )
                        .await?;
                    }
                }
                () = sleep(Duration::from_millis(backoff_ms)) => {}
            }
            backoff_ms = backoff_ms.saturating_mul(2).min(MAX_BACKOFF_MS);
            continue;
        }
        backoff_ms = INITIAL_BACKOFF_MS;
        let meta = DeliveryMeta {
            source_messages,
            timing: (progress.observation.is_enabled() && marker.is_some())
                .then(|| Arc::new(DeliveryTiming::default())),
        };
        if batch_memory.is_empty() && source_payload_bytes > 0 {
            let Some(reservation) = reserve_source_memory_with_events(
                source,
                &mut ledger,
                &mut events,
                &memory,
                source_payload_bytes as usize,
                &cancellation,
                progress.as_ref(),
                output_row_counts.as_deref(),
            )
            .await?
            else {
                return Ok(ReaderCompletion::Cancelled);
            };
            batch_memory.push(reservation);
        }
        let push = marker.as_ref().and(meta.timing.as_ref()).map(|timing| AcceptedPush {
            observer: progress.observation.clone(),
            timing: timing.clone(),
            write_acknowledged: false,
        });
        ledger.push_back(CommitEntry {
            id: next_id,
            marker: marker.take(),
            push,
        });
        let admission_barrier = matches!(&payload, ReadPayload::Dataset(_));
        let envelope = ReadEnvelope {
            id: next_id,
            payload,
            memory: batch_memory,
            meta,
        };
        next_id = next_id.next();

        let mut pending = Some(envelope);
        while pending.is_some() {
            tokio::select! {
                () = cancellation.cancelled() => return Ok(ReaderCompletion::Cancelled),
                event = events.recv() => {
                    let event = event.ok_or_else(|| anyhow::anyhow!("sink event stream closed"))?;
                    let SinkEvent::CommittedThrough(id) = event;
                    commit_through(
                        source,
                        &mut ledger,
                        id,
                        progress.as_ref(),
                        output_row_counts.as_deref(),
                    )
                    .await?;
                }
                permit = output.reserve() => {
                    let permit = permit.map_err(|_| anyhow::anyhow!("parser input closed"))?;
                    let envelope = pending.take().ok_or_else(|| anyhow::anyhow!("missing pending read"))?;
                    permit.send(envelope);
                }
            }
        }
        if admission_barrier {
            while !ledger.is_empty() {
                let event = tokio::select! {
                    () = cancellation.cancelled() => return Ok(ReaderCompletion::Cancelled),
                    event = events.recv() => event.ok_or_else(|| anyhow::anyhow!("sink closed during dataset admission"))?,
                };
                let SinkEvent::CommittedThrough(id) = event;
                commit_through(
                    source,
                    &mut ledger,
                    id,
                    progress.as_ref(),
                    output_row_counts.as_deref(),
                )
                .await?;
            }
        }
    }
}

struct ComponentOutcome {
    result: DataPlaneResult<()>,
    infrastructure_failure: bool,
}

#[derive(Clone, Copy)]
enum FirstComponent {
    Reader,
    Sink,
    Parser,
}

fn data_plane_component_outcome(
    name: &'static str,
    result: Result<DataPlaneResult<()>, tokio::task::JoinError>,
) -> ComponentOutcome {
    match result {
        Ok(outcome) => ComponentOutcome {
            result: outcome.map_err(|error| error.context(format!("{name} failed"))),
            infrastructure_failure: false,
        },
        Err(error) => ComponentOutcome {
            result: Err(DataPlaneFailure::retryable(anyhow::anyhow!(
                "{name} task panicked: {error}"
            ))),
            infrastructure_failure: true,
        },
    }
}

fn anyhow_component_outcome(
    name: &'static str,
    result: Result<anyhow::Result<()>, tokio::task::JoinError>,
) -> ComponentOutcome {
    data_plane_component_outcome(
        name,
        result.map(|outcome| {
            outcome.map_err(|error| {
                DataPlaneFailure::retryable_or_passthrough(error).context(format!("{name} failed"))
            })
        }),
    )
}

fn parser_component_outcome(
    result: Result<anyhow::Result<()>, tokio::task::JoinError>,
) -> ComponentOutcome {
    match result {
        Ok(Ok(())) => ComponentOutcome {
            result: Ok(()),
            infrastructure_failure: false,
        },
        Ok(Err(error))
            if error
                .downcast_ref::<ParserInfrastructureFailure>()
                .is_some() =>
        {
            ComponentOutcome {
                result: Err(DataPlaneFailure::retryable(error)),
                infrastructure_failure: true,
            }
        }
        Ok(Err(error)) => ComponentOutcome {
            result: Err(DataPlaneFailure::fatal(error)),
            infrastructure_failure: false,
        },
        Err(error) => ComponentOutcome {
            result: Err(DataPlaneFailure::retryable(anyhow::anyhow!(
                "parser task panicked: {error}"
            ))),
            infrastructure_failure: true,
        },
    }
}

fn prefer_component_failure(
    outcomes: impl IntoIterator<Item = DataPlaneResult<()>>,
) -> DataPlaneResult<()> {
    let mut first_retryable = None;
    for outcome in outcomes {
        let Err(error) = outcome else {
            continue;
        };
        if !error.is_retryable() {
            return Err(error);
        }
        first_retryable.get_or_insert(error);
    }
    first_retryable.map_or(Ok(()), Err)
}

pub async fn run_partition_pipeline(
    source: Box<dyn Source>,
    parser: Arc<dyn ParserFactory>,
    middlewares: Arc<Vec<Box<dyn Middleware>>>,
    sink: Box<dyn Sink>,
    memory: PipelineMemory,
    cancel_token: CancellationToken,
    partition_id: i64,
    parse_counters: Arc<ParseCounters>,
) -> DataPlaneResult<()> {
    run_partition_pipeline_with_progress(
        source,
        parser,
        middlewares,
        sink,
        memory,
        cancel_token,
        partition_id,
        parse_counters,
        Arc::new(PipelineProgress::new()),
    )
    .await
}

pub async fn run_partition_pipeline_with_progress(
    source: Box<dyn Source>,
    parser: Arc<dyn ParserFactory>,
    middlewares: Arc<Vec<Box<dyn Middleware>>>,
    sink: Box<dyn Sink>,
    memory: PipelineMemory,
    cancel_token: CancellationToken,
    _partition_id: i64,
    parse_counters: Arc<ParseCounters>,
    progress: Arc<PipelineProgress>,
) -> DataPlaneResult<()> {
    run_partition_pipeline_with_progress_and_row_counts(
        source,
        parser,
        middlewares,
        sink,
        memory,
        cancel_token,
        _partition_id,
        parse_counters,
        progress,
        None,
        None,
    )
    .await
}

#[allow(
    clippy::too_many_arguments,
    reason = "the pipeline boundary receives independently owned runtime components and observers"
)]
pub async fn run_partition_pipeline_with_progress_and_row_counts(
    source: Box<dyn Source>,
    parser: Arc<dyn ParserFactory>,
    middlewares: Arc<Vec<Box<dyn Middleware>>>,
    sink: Box<dyn Sink>,
    memory: PipelineMemory,
    cancel_token: CancellationToken,
    _partition_id: i64,
    parse_counters: Arc<ParseCounters>,
    progress: Arc<PipelineProgress>,
    output_row_counts: Option<Arc<OutputRowCounts>>,
    admission: Option<Box<dyn DatasetAdmission>>,
) -> DataPlaneResult<()> {
    let local = cancel_token.child_token();
    let (read_tx, read_rx) = mpsc::channel(CHANNEL_CAPACITY);
    let (event_tx, event_rx) = mpsc::channel(CHANNEL_CAPACITY);
    let (delivery_output, mut sink_task) = if let Some(admission) = admission {
        let (sender, receiver) = mpsc::channel(CHANNEL_CAPACITY);
        (
            DeliveryOutput::Evolving(sender),
            tokio::spawn(admission::run(
                sink,
                admission,
                receiver,
                event_tx,
                memory.clone(),
                local.clone(),
            )),
        )
    } else {
        let (sender, receiver) = mpsc::channel(CHANNEL_CAPACITY);
        (
            DeliveryOutput::Fixed(sender),
            tokio::spawn(sink.run(SinkIo {
                deliveries: receiver,
                events: event_tx,
                memory: memory.clone(),
                cancellation: local.clone(),
            })),
        )
    };

    let parser_token = local.clone();
    let observation = progress.observation.clone();
    let parser_memory = memory.clone();
    let mut parser_task = tokio::spawn(parser_loop(
        read_rx,
        delivery_output,
        parser,
        middlewares,
        parser_memory,
        parse_counters,
        output_row_counts.clone(),
        parser_token,
        observation,
    ));

    let reader_token = local.clone();
    let reader_memory = memory.clone();
    let mut reader_task = tokio::spawn(async move {
        reader_loop(
            source,
            read_tx,
            event_rx,
            reader_memory,
            reader_token,
            progress,
            output_row_counts,
        )
        .await
    });
    let mut reader_outcome = None;
    let mut sink_outcome = None;
    let mut parser_outcome = None;
    let mut first_component = None;
    let mut external_cancelled = false;
    while first_component.is_none() && !external_cancelled {
        tokio::select! {
            biased;
            () = cancel_token.cancelled() => external_cancelled = true,
            result = &mut reader_task, if reader_outcome.is_none() => {
                let outcome = anyhow_component_outcome("reader", result);
                first_component = Some(FirstComponent::Reader);
                reader_outcome = Some(outcome);
            }
            result = &mut sink_task, if sink_outcome.is_none() => {
                let outcome = data_plane_component_outcome("sink", result);
                if outcome.result.is_err() {
                    first_component = Some(FirstComponent::Sink);
                }
                sink_outcome = Some(outcome);
            }
            result = &mut parser_task, if parser_outcome.is_none() => {
                let outcome = parser_component_outcome(result);
                if outcome.result.is_err() {
                    first_component = Some(FirstComponent::Parser);
                }
                parser_outcome = Some(outcome);
            }
        }
    }

    local.cancel();
    if reader_outcome.is_none() {
        // Sources own remote resources such as database sessions. Their
        // cancellation path is required to be bounded internally, and must be
        // awaited rather than aborted so `Source::shutdown` always completes.
        reader_outcome = Some(anyhow_component_outcome("reader", reader_task.await));
    }
    // Sinks own external writes and must quiesce their I/O before the caller may
    // clean up connector-owned scratch state. Their cancellation paths are
    // bounded by connector configuration, so forcibly aborting this task would
    // allow accepted remote writes to race destination cleanup.
    if sink_outcome.is_none() {
        sink_outcome = Some(data_plane_component_outcome("sink", sink_task.await));
    }
    // A parser can own blocking work and its memory admission. Await it so no
    // detached computation can outlive the delivery or mutate later state.
    if parser_outcome.is_none() {
        parser_outcome = Some(parser_component_outcome(parser_task.await));
    }

    let missing_outcome = || ComponentOutcome {
        result: Err(DataPlaneFailure::retryable(anyhow::anyhow!(
            "missing component outcome"
        ))),
        infrastructure_failure: true,
    };
    let mut reader_outcome = Some(reader_outcome.unwrap_or_else(missing_outcome));
    let mut sink_outcome = Some(sink_outcome.unwrap_or_else(missing_outcome));
    let mut parser_outcome = Some(parser_outcome.unwrap_or_else(missing_outcome));
    let mut outcomes = Vec::with_capacity(3);
    match first_component {
        Some(FirstComponent::Reader) => {
            outcomes.push(reader_outcome.take().unwrap_or_else(missing_outcome));
        }
        Some(FirstComponent::Sink) => {
            outcomes.push(sink_outcome.take().unwrap_or_else(missing_outcome));
        }
        Some(FirstComponent::Parser) => {
            outcomes.push(parser_outcome.take().unwrap_or_else(missing_outcome));
        }
        None => {}
    }
    outcomes.extend(reader_outcome);
    outcomes.extend(sink_outcome);
    outcomes.extend(parser_outcome);

    if external_cancelled {
        return outcomes
            .into_iter()
            .find(|outcome| outcome.infrastructure_failure)
            .map_or(Ok(()), |outcome| outcome.result);
    }
    prefer_component_failure(outcomes.into_iter().map(|outcome| outcome.result))
}

#[cfg(test)]
mod tests;
