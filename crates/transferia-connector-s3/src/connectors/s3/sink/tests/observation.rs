use super::*;
use crate::metrics::{observation::*, MetricsRegistry};

#[derive(Default)]
pub(super) struct Writes {
    events: Mutex<Vec<(SinkWriteBoundary, Outcome, u64)>>,
    pub(super) accepted: AtomicUsize,
}
impl MetricsObserver for Writes {
    fn observe(&self, _: &ObservationContext, event: Observation<'_>) -> Result<(), ObservationError> {
        match event {
            Observation::SinkWriteFinished { boundary, inputs, outcome, .. } => {
                let rows = inputs.iter().map(|input| match input {
                    ObservedInput::Rows(batch) => batch.batch.num_rows() as u64,
                    ObservedInput::DatasetAdmission(_) => 0,
                }).sum();
                self.events.lock().unwrap().push((boundary, outcome, rows));
            }
            Observation::SinkRowsAccepted { rows, .. } => { self.accepted.fetch_add(rows as usize, Ordering::Relaxed); }
            _ => {}
        }
        Ok(())
    }
}
impl Writes {
    pub(super) fn successes(&self, boundary: SinkWriteBoundary) -> Vec<u64> {
        self.events.lock().unwrap().iter().filter_map(|(at, outcome, rows)| {
            (*at == boundary && *outcome == Outcome::Succeeded).then_some(*rows)
        }).collect()
    }
}
pub(super) fn observed_counters() -> (Arc<SinkCounters>, Arc<Writes>) {
    let writes = Arc::new(Writes::default());
    let registry = MetricsRegistry::with_observer(ObservationHandle::new(writes.clone(), ObservationContext {
        delivery_id: "delivery".into(), pipeline_index: 0, worker_index: 0,
        partition_id: Some(3), attempt: 1,
    }));
    let counters = Arc::new(SinkCounters::new());
    registry.register_sink(3, counters.clone());
    (counters, writes)
}

struct AcceptedRows {
    rows: AtomicUsize,
    accepted: Notify,
}
impl MetricsObserver for AcceptedRows {
    fn observe(
        &self,
        _: &ObservationContext,
        event: Observation<'_>,
    ) -> Result<(), ObservationError> {
        if let Observation::SinkRowsAccepted { rows, .. } = event {
            self.rows.fetch_add(rows as usize, Ordering::Relaxed);
            self.accepted.notify_one();
        }
        Ok(())
    }
}

#[tokio::test]
async fn rows_are_accepted_by_buffer_before_rotation_or_upload() {
    let observed = Arc::new(AcceptedRows {
        rows: AtomicUsize::new(0),
        accepted: Notify::new(),
    });
    let registry = MetricsRegistry::with_observer(ObservationHandle::new(
        observed.clone(),
        ObservationContext {
            delivery_id: "delivery".into(),
            pipeline_index: 0,
            worker_index: 0,
            partition_id: Some(3),
            attempt: 1,
        },
    ));
    let counters = Arc::new(SinkCounters::new());
    registry.register_sink(3, counters.clone());
    let uploader = FakeUploader::immediate(0);
    let memory = PipelineMemory::new(1 << 20);
    let sink = S3Sink::new(
        config_with_rotation(100, "", ""),
        uploader.clone(),
        counters,
        false,
        3,
        test_discovery(false),
        durable_storage(),
    )
    .unwrap();
    let (input, receiver) = mpsc::channel(1);
    let (events, mut acknowledgements) = mpsc::channel(1);
    let task = tokio::spawn(Box::new(sink).run(SinkIo {
        deliveries: receiver,
        events,
        memory: memory.clone(),
        cancellation: CancellationToken::new(),
    }));
    input
        .send(delivery(&memory, 1, 0, 1000, false).await)
        .await
        .unwrap();
    observed.accepted.notified().await;
    assert_eq!(observed.rows.load(Ordering::Relaxed), 1);
    assert_eq!(uploader.attempts.load(Ordering::Relaxed), 0);
    assert!(acknowledgements.try_recv().is_err());
    drop(input);
    task.await.unwrap().unwrap();
    assert_eq!(
        observed.rows.load(Ordering::Relaxed),
        1,
        "upload/close must not count accepted rows again"
    );
}

#[tokio::test]
async fn parquet_logical_write_requires_all_existing_upload_jobs() {
    use super::super::parquet::S3ParquetSink;
    for fail in [false, true] {
        let objects = Arc::new(Mutex::new(BTreeMap::new()));
        let gate = Arc::new(Semaphore::new(0));
        let plans = if fail {
            vec![ReplayUploadPlan::Success, ReplayUploadPlan::Retryable]
        } else {
            vec![ReplayUploadPlan::Gated(gate.clone()), ReplayUploadPlan::Gated(gate.clone())]
        };
        let uploader = PersistentReplayUploader::new(objects.clone(), plans);
        let memory = PipelineMemory::new(1 << 20);
        let (counters, writes) = observed_counters();
        let mut config = config("");
        config.format = serde_json::from_value(serde_json::json!({"type":"parquet"})).unwrap();
        let sink = S3ParquetSink::new(config, uploader.clone(), counters, 3, false, test_discovery(false));
        let (tx, deliveries) = mpsc::channel(1);
        let (events, mut acknowledgements) = mpsc::channel(1);
        let task = tokio::spawn(Box::new(sink).run(SinkIo {
            deliveries, events, memory: memory.clone(), cancellation: CancellationToken::new(),
        }));
        let mut input = delivery(&memory, 1, 0, 1000, false).await;
        input.outputs.extend(delivery(&memory, 1, 1, 1001, true).await.outputs);
        tx.send(input).await.unwrap();
        drop(tx);
        uploader.wait_for_attempts(1).await;
        if fail {
            uploader.wait_for_attempts(2).await;
            assert_eq!(objects.lock().unwrap().len(), 1, "the first object succeeded before the later failure");
            assert!(writes.successes(SinkWriteBoundary::Logical).is_empty());
            assert!(acknowledgements.try_recv().is_err());
        } else {
            assert!(writes.successes(SinkWriteBoundary::Logical).is_empty());
            assert!(acknowledgements.try_recv().is_err());
            gate.add_permits(2);
        }
        assert_eq!(task.await.unwrap().is_err(), fail);
        assert_eq!(writes.successes(SinkWriteBoundary::Logical), if fail { Vec::new() } else { vec![2] });
        assert!(writes.accepted.load(Ordering::Relaxed) > 0);
        assert_eq!(acknowledgements.try_recv().ok(), (!fail).then_some(SinkEvent::CommittedThrough(DeliveryId::new(1))));
    }
}
