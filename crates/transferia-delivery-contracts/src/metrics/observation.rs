//! Optional synchronous runtime facts. No metric names, wire format or destination.
//!
//! Callbacks must be bounded, perform no I/O and never retain borrowed user data.
//! A callback error is diagnostic only: it cannot change delivery or checkpointing.

use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime};

use arrow::record_batch::RecordBatch;
use transferia_core::sink::{Delivery, DeliveryTiming, PushElapsed, SinkBatch};
use transferia_core::{DatasetSchema, DiscoveredDataset, SystemColumns, TableData};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ObservationContext {
    pub delivery_id: Arc<str>,
    pub pipeline_index: usize,
    pub worker_index: u32,
    pub partition_id: Option<i64>,
    pub attempt: u64,
}

#[derive(Clone, Copy, Debug)]
pub struct ObservationTime {
    pub wall: SystemTime,
    pub monotonic: Instant,
}

impl ObservationTime {
    #[must_use]
    pub fn now() -> Self {
        Self {
            wall: SystemTime::now(),
            monotonic: Instant::now(),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PhaseKind {
    Snapshot,
    Stream,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Outcome {
    Succeeded,
    Failed,
    Cancelled,
}

#[derive(Clone, Copy)]
pub struct BatchView<'a> {
    pub namespace: Option<&'a str>,
    pub table: &'a str,
    pub batch: &'a RecordBatch,
    pub schema: &'a DatasetSchema,
    pub system_columns: &'a SystemColumns,
    pub is_dlq: bool,
}

impl<'a> From<&'a SinkBatch> for BatchView<'a> {
    fn from(data: &'a SinkBatch) -> Self {
        Self {
            namespace: data.namespace.as_deref(),
            table: &data.table,
            batch: &data.batch,
            schema: &data.schema,
            system_columns: &data.system_columns,
            is_dlq: data.is_dlq,
        }
    }
}

impl<'a> From<&'a TableData> for BatchView<'a> {
    fn from(data: &'a TableData) -> Self {
        Self {
            namespace: data.namespace.as_deref(),
            table: &data.table,
            batch: &data.batch,
            schema: &data.schema,
            system_columns: &data.system_columns,
            is_dlq: data.is_dlq,
        }
    }
}

pub enum ObservedInput<'a> {
    /// Original logical input rows, before destination projection/collapse.
    Rows(BatchView<'a>),
    DatasetAdmission(&'a DiscoveredDataset),
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ItemCounts {
    pub rows: u64,
    pub dataset_admissions: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MiddlewareKind {
    Filter,
    Transformer,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SourceByteKind {
    TransportPayload,
    MessageValue,
    EstimatedRawRows,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SourceMemoryKind {
    RetainedLog,
    UnacknowledgedMessageValues,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SinkWriteBoundary {
    Logical,
    Buffered,
    Uploaded,
}

/// An estimate is not row coverage and must never control source execution.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum RowEstimate {
    Exact(u64),
    Estimated(f64),
}

pub enum Observation<'a> {
    PhaseStarted {
        phase: PhaseKind,
        at: ObservationTime,
    },
    PhaseFinished {
        phase: PhaseKind,
        outcome: Outcome,
        at: ObservationTime,
    },
    AttemptStarted {
        phase: PhaseKind,
        at: ObservationTime,
    },
    AttemptFinished {
        phase: PhaseKind,
        outcome: Outcome,
        at: ObservationTime,
    },
    SourceBytes {
        kind: SourceByteKind,
        bytes: u64,
    },
    SourceItems {
        counts: ItemCounts,
    },
    /// Native snapshot rows scanned before value conversion. A consumer may
    /// apply its source-specific receiver-layout accounting policy. This is
    /// neither wire bytes nor Arrow allocation size.
    SourceSnapshotRows {
        columns: usize,
        rows: u64,
    },
    /// Native decoded source values before middleware and synthetic routing
    /// columns. Source-specific native-value size policy belongs to the observer.
    SourceDecodedRows {
        batch: &'a RecordBatch,
        schema: &'a DatasetSchema,
    },
    /// A resolved middleware installed for execution, before the first row.
    MiddlewareInitialized {
        kind: MiddlewareKind,
    },
    FilterFinished {
        input_rows: u64,
        output_rows: Option<u64>,
        outcome: Outcome,
    },
    /// One maximal adjacent transformer chain during execution. Filters end a
    /// chain and are not included. Unknown error output remains None.
    TransformationFinished {
        input_rows: u64,
        output_rows: Option<u64>,
        outcome: Outcome,
    },
    SinkWriteFinished {
        boundary: SinkWriteBoundary,
        inputs: &'a [ObservedInput<'a>],
        started: ObservationTime,
        finished: ObservationTime,
        outcome: Outcome,
    },
    SinkRowsAccepted {
        table: &'a str,
        namespace: Option<&'a str>,
        rows: u64,
    },
    /// Accepted source delivery through successful source checkpoint. Only a
    /// real, successfully committed source marker produces this observation.
    /// Failed/abandoned writes and marker-free deliveries emit nothing here.
    SourceHandoffFinished {
        elapsed: PushElapsed,
        outcome: Outcome,
    },
    /// Downstream durability has been validated; source checkpoint is ready but
    /// has not yet run. A later checkpoint failure does not retract this fact.
    SourceWriteAcknowledged {
        elapsed: PushElapsed,
    },
    /// A real source commit request was accepted by its local sender. This is
    /// not a server acknowledgement or a new durability guarantee. Missing
    /// timing still identifies the milestone but cannot invent a duration.
    SourceCommitEnqueued {
        elapsed: Option<PushElapsed>,
    },
    SnapshotEstimate {
        table: &'a str,
        namespace: Option<&'a str>,
        estimate: RowEstimate,
    },
    SnapshotRowsCompleted {
        table: &'a str,
        namespace: Option<&'a str>,
        rows: u64,
    },
    SourceMemory {
        kind: SourceMemoryKind,
        /// None invalidates this attempt's measurement until its lifetime ends.
        bytes: Option<u64>,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ObservationError {
    InvalidMeasurement,
    CapacityExceeded,
    Unavailable,
}

impl std::fmt::Display for ObservationError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{self:?}")
    }
}
impl std::error::Error for ObservationError {}

/// Optional source statistics use their own connection and shutdown lifetime.
#[derive(Clone, Copy, Debug)]
pub struct SourceStatisticsConfig {
    interval: Duration,

    timeout: Duration,
}

impl SourceStatisticsConfig {
    pub fn new(interval: Duration, timeout: Duration) -> Result<Self, ObservationError> {
        let now = Instant::now();
        if interval.is_zero()
            || timeout.is_zero()
            || now.checked_add(interval).is_none()
            || now.checked_add(timeout).is_none()
        {
            return Err(ObservationError::InvalidMeasurement);
        }
        Ok(Self { interval, timeout })
    }
    #[must_use]
    pub const fn interval(self) -> Duration {
        self.interval
    }
    #[must_use]
    pub const fn timeout(self) -> Duration {
        self.timeout
    }
}

pub trait MetricsObserver: Send + Sync {
    fn observe(
        &self,
        context: &ObservationContext,
        event: Observation<'_>,
    ) -> Result<(), ObservationError>;

    fn source_statistics(&self) -> Option<SourceStatisticsConfig> {
        None
    }
}

/// Cheap disabled branch; context allocation occurs only for enabled execution.
#[derive(Clone, Default)]
pub struct ObservationHandle(Option<Arc<HandleInner>>);

struct HandleInner {
    observer: Arc<dyn MetricsObserver>,
    context: ObservationContext,
    errors: Arc<AtomicU64>,
    worker: AtomicU32,
    attempt: AtomicU64,
}

impl ObservationHandle {
    pub const fn disabled() -> Self {
        Self(None)
    }
    #[must_use]
    pub fn new(observer: Arc<dyn MetricsObserver>, context: ObservationContext) -> Self {
        let worker = AtomicU32::new(context.worker_index);
        let attempt = AtomicU64::new(context.attempt);
        Self(Some(Arc::new(HandleInner {
            observer,
            context,
            errors: Arc::new(AtomicU64::new(0)),
            worker,
            attempt,
        })))
    }
    #[must_use]
    pub fn scoped(&self, worker_index: u32, partition_id: Option<i64>, attempt: u64) -> Self {
        Self(self.0.as_ref().map(|inner| {
            let mut context = inner.context.clone();
            context.worker_index = worker_index;
            context.partition_id = partition_id;
            context.attempt = attempt;
            Arc::new(HandleInner {
                observer: inner.observer.clone(),
                context,
                errors: inner.errors.clone(),
                worker: AtomicU32::new(worker_index),
                attempt: AtomicU64::new(attempt),
            })
        }))
    }
    #[must_use]
    pub fn is_enabled(&self) -> bool {
        self.0.is_some()
    }
    /// Called only between fully joined attempts, never while old I/O survives.
    pub fn set_scope(&self, worker: u32, attempt: u64) {
        if let Some(inner) = &self.0 {
            inner.worker.store(worker, Ordering::Relaxed);
            inner.attempt.store(attempt, Ordering::Relaxed);
        }
    }
    #[must_use]
    pub fn source_statistics(&self) -> Option<SourceStatisticsConfig> {
        self.0
            .as_ref()
            .and_then(|inner| inner.observer.source_statistics())
    }
    pub fn record(&self, event: Observation<'_>) {
        let Some(inner) = &self.0 else {
            return;
        };
        let mut context = inner.context.clone();
        context.worker_index = inner.worker.load(Ordering::Relaxed);
        context.attempt = inner.attempt.load(Ordering::Relaxed);
        if let Err(kind) = inner.observer.observe(&context, event) {
            self.diagnostic(kind);
        }
    }
    #[must_use]
    pub fn start_write(&self) -> Option<ObservationTime> {
        self.is_enabled().then(ObservationTime::now)
    }
    pub fn write_deliveries<'a>(
        &self,
        deliveries: impl IntoIterator<Item = &'a Delivery>,
    ) -> SinkWriteScope<'a> {
        let started = self.start_write();
        let mut inputs = Vec::new();
        let mut timings = Vec::new();
        if started.is_some() {
            for delivery in deliveries {
                inputs.extend(delivery.outputs.iter().map(|batch| ObservedInput::Rows(BatchView::from(batch))));
                timings.extend(delivery.meta.timing.as_deref());
            }
        }
        SinkWriteScope {
            handle: self.clone(),
            inputs,
            started,
            timings,
        }
    }
    pub fn write_metadata<'a>(
        &self,
        batches: impl IntoIterator<Item = &'a BatchMetadata>,
        timing: Option<&'a DeliveryTiming>,
    ) -> SinkWriteScope<'a> {
        let started = self.start_write();
        let inputs = if started.is_some() {
            batches
                .into_iter()
                .map(|batch| ObservedInput::Rows(batch.view()))
                .collect()
        } else {
            Vec::new()
        };
        SinkWriteScope {
            handle: self.clone(),
            inputs,
            started,
            timings: timing.into_iter().collect(),
        }
    }

    /// Buffered writers keep only source time/operation columns, never user
    /// columns or memory leases. Metadata lives no longer than the buffered rows.
    pub fn capture(&self, batch: &SinkBatch) -> Option<BatchMetadata> {
        if !self.is_enabled() {
            return None;
        }
        match BatchMetadata::capture(batch) {
            Ok(metadata) => Some(metadata),
            Err(_) => {
                self.diagnostic(ObservationError::InvalidMeasurement);
                None
            }
        }
    }

    fn diagnostic(&self, kind: ObservationError) {
        let Some(inner) = &self.0 else {
            return;
        };
        let failures = inner.errors.fetch_add(1, Ordering::Relaxed).wrapping_add(1);
        if failures.is_power_of_two() {
            tracing::warn!(?kind, failures, "metrics observer callback failed");
        }
    }

    /// A connector could not produce an observation. This uses the same bounded
    /// diagnostic counter as rejected callbacks and never fails application work.
    pub fn report_error(&self, kind: ObservationError) {
        self.diagnostic(kind);
    }
    pub fn finish_write(
        &self,
        inputs: &[ObservedInput<'_>],
        started: Option<ObservationTime>,
        outcome: Outcome,
        timing: Option<&DeliveryTiming>,
    ) {
        if let Some(started) = started {
            let finished = ObservationTime::now();
            if outcome == Outcome::Succeeded {
                self.finish_timing(timing, finished.monotonic);
            }
            self.record(Observation::SinkWriteFinished {
                boundary: SinkWriteBoundary::Logical,
                inputs,
                started,
                finished,
                outcome,
            });
        }
    }

    pub fn finish_timing(&self, timing: Option<&DeliveryTiming>, at: Instant) {
        if timing.is_some_and(|timing| !timing.finish_write(at)) {
            self.report_error(ObservationError::InvalidMeasurement);
        }
    }

    pub fn push_elapsed(&self, timing: &DeliveryTiming) -> Option<PushElapsed> {
        let elapsed = timing.elapsed(Instant::now());
        if elapsed.is_none() {
            self.report_error(ObservationError::InvalidMeasurement);
        }
        elapsed
    }

    /// Original metadata attached to an existing actor delivery entry. No user
    /// columns, leases or independent delivery registry are retained.
    pub fn track_write(&self, delivery: &Delivery, boundary: SinkWriteBoundary) -> Option<Box<TrackedWrite>> {
        let started = self.start_write()?;
        if boundary == SinkWriteBoundary::Buffered {
            self.report_error(ObservationError::InvalidMeasurement);
            return None;
        }
        let inputs = delivery.outputs.iter().map(BatchMetadata::capture)
            .collect::<anyhow::Result<Vec<_>>>();
        let Ok(inputs) = inputs else {
            self.report_error(ObservationError::InvalidMeasurement);
            return None;
        };
        Some(Box::new(TrackedWrite {
            handle: self.clone(), inputs, started: Some(started),
            timing: delivery.meta.timing.clone(), boundary,
            buffered: false, remaining_uploaded: 0, replayed: false,
        }))
    }

    pub fn phase(&self, phase: PhaseKind) -> ObservationScope {
        ObservationScope::new(self.clone(), phase, false)
    }

    pub fn attempt(&self, phase: PhaseKind) -> ObservationScope {
        ObservationScope::new(self.clone(), phase, true)
    }
}

/// Buffered-write observation metadata, not an application batch. Only semantic
/// source timestamps and row operation are retained. A present zero is preserved.
#[derive(Clone)]
pub struct BatchMetadata {
    table: Arc<str>,
    namespace: Option<Arc<str>>,
    is_dlq: bool,
    batch: RecordBatch,
    schema: Arc<DatasetSchema>,
    system_columns: SystemColumns,
}
impl BatchMetadata {
    fn capture(input: &SinkBatch) -> anyhow::Result<Self> {
        use transferia_core::SystemColumnKind;
        anyhow::ensure!(
            input.schema.columns.len() == input.batch.num_columns(),
            "observation schema does not match batch"
        );
        let indices = input
            .schema
            .columns
            .iter()
            .enumerate()
            .filter_map(|(index, column)| {
                let time = matches!(
                    column.system_role.as_deref(),
                    Some("source.timestamp_ms" | "source.timestamp_us" | "source.timestamp_ns")
                );
                let system = input.system_columns.iter().any(|system| {
                    system.index == index
                        && matches!(
                            system.kind,
                            SystemColumnKind::WriteTimestampMs | SystemColumnKind::ChangeOperation
                        )
                });
                (time || system).then_some(index)
            })
            .collect::<Vec<_>>();
        let schema = Arc::new(arrow::datatypes::Schema::new(
            indices
                .iter()
                .map(|index| input.batch.schema().field(*index).clone())
                .collect::<Vec<_>>(),
        ));
        let batch = RecordBatch::try_new_with_options(
            schema,
            indices
                .iter()
                .map(|index| input.batch.column(*index).clone())
                .collect(),
            &arrow::record_batch::RecordBatchOptions::new().with_row_count(Some(input.rows())),
        )?;
        let system_columns = SystemColumns::new(
            input
                .system_columns
                .iter()
                .filter_map(|column| {
                    indices
                        .iter()
                        .position(|index| *index == column.index)
                        .map(|index| transferia_core::SystemColumn {
                            index,
                            ..column.clone()
                        })
                })
                .collect::<Vec<_>>(),
        );
        Ok(Self {
            table: input.table.clone(),
            namespace: input.namespace.clone(),
            is_dlq: input.is_dlq,
            schema: Arc::new(DatasetSchema::from_arrow(batch.schema().as_ref())?),
            batch,
            system_columns,
        })
    }
    #[must_use]
    pub fn view(&self) -> BatchView<'_> {
        BatchView {
            namespace: self.namespace.as_deref(),
            table: &self.table,
            batch: &self.batch,
            schema: &self.schema,
            system_columns: &self.system_columns,
            is_dlq: self.is_dlq,
        }
    }
}

/// Borrows inputs only while the connector already owns its write operation.
/// Early error exits report failure; successful completion is always explicit.
pub struct SinkWriteScope<'a> {
    handle: ObservationHandle,
    inputs: Vec<ObservedInput<'a>>,
    started: Option<ObservationTime>,
    timings: Vec<&'a DeliveryTiming>,
}
impl SinkWriteScope<'_> {
    pub fn finish(mut self, outcome: Outcome) {
        if outcome == Outcome::Succeeded {
            let now = Instant::now();
            for timing in &self.timings {
                self.handle.finish_timing(Some(timing), now);
            }
        }
        self.handle
            .finish_write(&self.inputs, self.started.take(), outcome, None);
    }
}
impl Drop for SinkWriteScope<'_> {
    fn drop(&mut self) {
        self.handle
            .finish_write(&self.inputs, self.started.take(), Outcome::Failed, None);
    }
}

/// Telemetry payload for the existing delivery tracker, never a second business
/// completion counter. Upload coverage is needed only for S3's pre-journal stage.
pub struct TrackedWrite {
    handle: ObservationHandle,
    inputs: Vec<BatchMetadata>,
    started: Option<ObservationTime>,
    timing: Option<Arc<DeliveryTiming>>,
    boundary: SinkWriteBoundary,
    buffered: bool,
    remaining_uploaded: usize,
    replayed: bool,
}

impl TrackedWrite {
    pub(crate) fn initialize(&mut self, units: usize) {
        self.remaining_uploaded = units;
    }

    fn record(&self, boundary: SinkWriteBoundary, outcome: Outcome, finished: ObservationTime) {
        if let Some(started) = self.started {
            let inputs = self.inputs.iter().map(|input| ObservedInput::Rows(input.view())).collect::<Vec<_>>();
            self.handle.record(Observation::SinkWriteFinished { boundary, inputs: &inputs, started, finished, outcome });
        }
    }

    pub(crate) fn logical_finished(&mut self) -> bool {
        if self.boundary != SinkWriteBoundary::Logical {
            return false;
        }
        let finished = ObservationTime::now();
        self.handle.finish_timing(self.timing.as_deref(), finished.monotonic);
        self.record(self.boundary, Outcome::Succeeded, finished);
        self.started = None;
        true
    }

    pub(crate) fn buffered(&mut self) -> bool {
        if self.boundary == SinkWriteBoundary::Uploaded && !self.buffered {
            self.record(SinkWriteBoundary::Buffered, Outcome::Succeeded, ObservationTime::now());
            self.buffered = true;
        }
        self.remaining_uploaded == 0 && self.finish_uploaded()
    }

    pub(crate) fn uploaded(&mut self, units: usize, replayed: bool) -> bool {
        let Some(remaining) = self.remaining_uploaded.checked_sub(units) else {
            self.handle.report_error(ObservationError::InvalidMeasurement);
            return true;
        };
        self.remaining_uploaded = remaining;
        self.replayed |= replayed;
        if remaining != 0 || !self.buffered {
            return false;
        }
        self.finish_uploaded()
    }

    fn finish_uploaded(&mut self) -> bool {
        let finished = ObservationTime::now();
        self.handle.finish_timing(self.timing.as_deref(), finished.monotonic);
        if !self.replayed {
            self.record(SinkWriteBoundary::Uploaded, Outcome::Succeeded, finished);
        }
        self.started = None;
        true
    }

    pub(crate) fn abandon(&mut self, outcome: Outcome) {
        if self.started.is_none() {
            return;
        }
        let finished = ObservationTime::now();
        if self.boundary == SinkWriteBoundary::Uploaded && !self.buffered {
            self.record(SinkWriteBoundary::Buffered, outcome, finished);
        }
        self.record(self.boundary, outcome, finished);
        self.started = None;
    }
}

impl Drop for TrackedWrite {
    fn drop(&mut self) {
        self.abandon(Outcome::Failed);
    }
}

/// An observation lifetime only; it never owns or cancels application work.
pub struct ObservationScope {
    handle: ObservationHandle,
    phase: PhaseKind,
    attempt: bool,
    finished: bool,
}

impl ObservationScope {
    fn new(handle: ObservationHandle, phase: PhaseKind, attempt: bool) -> Self {
        if handle.is_enabled() {
            let at = ObservationTime::now();
            handle.record(if attempt {
                Observation::AttemptStarted { phase, at }
            } else {
                Observation::PhaseStarted { phase, at }
            });
        }
        Self {
            handle,
            phase,
            attempt,
            finished: false,
        }
    }
    pub fn finish(mut self, outcome: Outcome) {
        self.complete(outcome);
    }
    fn complete(&mut self, outcome: Outcome) {
        if !self.finished && self.handle.is_enabled() {
            let phase = self.phase;
            let at = ObservationTime::now();
            self.handle.record(if self.attempt {
                Observation::AttemptFinished { phase, outcome, at }
            } else {
                Observation::PhaseFinished { phase, outcome, at }
            });
        }
        self.finished = true;
    }
}
impl Drop for ObservationScope {
    fn drop(&mut self) {
        self.complete(if std::thread::panicking() {
            Outcome::Failed
        } else {
            Outcome::Cancelled
        });
    }
}

#[cfg(test)]
#[path = "tests/observation.rs"]
mod tests;
