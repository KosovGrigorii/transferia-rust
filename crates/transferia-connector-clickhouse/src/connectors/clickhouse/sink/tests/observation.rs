use super::*;
use crate::metrics::{observation::*, MetricsRegistry};

#[derive(Default)]
struct Writes {
    writes: Mutex<Vec<(Outcome, u64)>>,
    accepted: Mutex<Vec<(Option<String>, String, u64)>>,
    timestamps: Mutex<Vec<Option<i64>>>,
}

impl MetricsObserver for Writes {
    fn observe(
        &self,
        _: &ObservationContext,
        event: Observation<'_>,
    ) -> Result<(), ObservationError> {
        match event {
            Observation::SinkRowsAccepted { namespace, table, rows } => {
                self.accepted.lock().unwrap().push((namespace.map(str::to_owned), table.to_owned(), rows));
            }
            Observation::SinkWriteFinished { inputs, outcome, .. } => {
                let mut rows = 0;
                for input in inputs {
                    if let ObservedInput::Rows(batch) = input {
                        rows += batch.batch.num_rows() as u64;
                        if let Some(index) = batch.schema.columns.iter().position(|column| {
                            column.system_role.as_deref() == Some(transferia_core::data::schema::SYSTEM_ROLE_SOURCE_TIMESTAMP_NS)
                        }) {
                            let timestamps = batch.batch.column(index).as_any().downcast_ref::<Int64Array>().unwrap();
                            self.timestamps.lock().unwrap().extend(timestamps.iter());
                        }
                    }
                }
                self.writes.lock().unwrap().push((outcome, rows));
            }
            _ => {}
        }
        Ok(())
    }
}

fn observed_counters() -> (Arc<SinkCounters>, Arc<Writes>) {
    let writes = Arc::new(Writes::default());
    let registry = MetricsRegistry::with_observer(ObservationHandle::new(
        writes.clone(),
        ObservationContext {
            delivery_id: Arc::from("delivery"),
            pipeline_index: 0,
            worker_index: 0,
            partition_id: None,
            attempt: 1,
        },
    ));
    let counters = Arc::new(SinkCounters::new());
    registry.register_sink(0, counters.clone());
    (counters, writes)
}

#[tokio::test(start_paused = true)]
async fn write_observation_covers_retry_loop_and_precedes_source_ack() {
    let (counters, writes) = observed_counters();
    let memory = PipelineMemory::new(1_000_000);
    let (transport, state) = FakeTransport::new(false, [Plan::Transient, Plan::Success]);
    let (tx, mut events, cancellation, task) = spawn_sink(transport, memory.clone(), counters);
    tx.send(delivery(&memory, 1, &["events"])).await.unwrap();
    wait_calls(&state, 1).await;
    assert!(writes.writes.lock().unwrap().is_empty());
    tokio::time::advance(Duration::from_millis(12)).await;
    assert_eq!(
        events.recv().await,
        Some(SinkEvent::CommittedThrough(DeliveryId::new(1)))
    );
    // No source exists in this test: its checkpoint cannot have succeeded yet.
    assert_eq!(*writes.writes.lock().unwrap(), vec![(Outcome::Succeeded, 1)]);
    cancellation.cancel();
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn collapsed_changelog_emits_one_original_logical_write_with_original_times() {
    let (counters, observed) = observed_counters();
    let mut input = changelog_sink_batch(&["u", "u"], &[1, 1], &[10, 11], &[42, 42])
        .await
        .unwrap();
    assert_eq!(input.rows(), 2);
    let mut fields = input
        .batch
        .schema()
        .fields()
        .iter()
        .cloned()
        .collect::<Vec<_>>();
    fields.push(Arc::new(
        Field::new("source_commit_ns", DataType::Int64, false).with_metadata(
            std::collections::HashMap::from([(
                transferia_core::data::schema::META_SYSTEM_ROLE.to_owned(),
                transferia_core::data::schema::SYSTEM_ROLE_SOURCE_TIMESTAMP_NS.to_owned(),
            )]),
        ),
    ));
    let mut arrays = input.batch.columns().to_vec();
    arrays.push(Arc::new(Int64Array::from(vec![0, 17])));
    input.batch = RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays).unwrap();
    input.schema = Arc::new(DatasetSchema::from_arrow(input.batch.schema().as_ref()).unwrap());
    input.byte_size = input.batch.get_array_memory_size();
    let mut discovery = changelog_discovery();
    discovery.datasets[0].incoming_schema = input.schema.as_ref().clone();
    let (transport, state) = FakeTransport::new(false, []);
    let (tx, mut events, cancellation, task) = spawn_sink_with_discovery(
        config(),
        transport,
        PipelineMemory::new(1_000_000),
        counters,
        Arc::new(discovery),
    );
    tx.send(changelog_delivery(1, input)).await.unwrap();
    assert_eq!(
        events.recv().await,
        Some(SinkEvent::CommittedThrough(DeliveryId::new(1)))
    );
    assert_eq!(state.calls.load(Ordering::Acquire), 1);
    assert_eq!(
        *observed.accepted.lock().unwrap(),
        vec![(Some("default".to_owned()), "events".to_owned(), 2)]
    );
    assert_eq!(
        *observed.writes.lock().unwrap(),
        vec![(Outcome::Succeeded, 2)]
    );
    assert_eq!(*observed.timestamps.lock().unwrap(), vec![Some(0), Some(17)]);
    cancellation.cancel();
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn later_physical_failure_reports_one_failed_logical_write_without_partial_histogram_success()
{
    let (counters, writes) = observed_counters();
    let input = changelog_sink_batch(&["u", "u", "d"], &[1, 1, 2], &[10, 11, 20], &[42, 42, 42])
        .await
        .unwrap();
    let (transport, state) = FakeTransport::new(false, [Plan::Success, Plan::Permanent]);
    let (tx, _events, _cancellation, task) = spawn_sink_with_discovery(
        config(),
        transport,
        PipelineMemory::new(1_000_000),
        counters,
        Arc::new(changelog_discovery()),
    );
    tx.send(changelog_delivery(1, input)).await.unwrap();
    assert!(task.await.unwrap().is_err());
    assert_eq!(state.calls.load(Ordering::Acquire), 2);
    assert_eq!(*writes.writes.lock().unwrap(), vec![(Outcome::Failed, 3)]);
}
