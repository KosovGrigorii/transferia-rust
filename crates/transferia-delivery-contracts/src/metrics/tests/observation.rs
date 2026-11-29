use super::*;

struct RejectingObserver(AtomicU64);
impl MetricsObserver for RejectingObserver {
    fn observe(&self, _: &ObservationContext, _: Observation<'_>) -> Result<(), ObservationError> {
        self.0.fetch_add(1, Ordering::Relaxed);
        Err(ObservationError::CapacityExceeded)
    }
}

#[test]
fn disabled_handle_and_observer_errors_do_not_require_delivery_error_handling() {
    let disabled = ObservationHandle::default();
    assert!(!disabled.is_enabled());
    assert!(disabled.start_write().is_none());
    disabled.record(Observation::SourceItems {
        counts: ItemCounts::default(),
    });
    let observer = Arc::new(RejectingObserver(AtomicU64::new(0)));
    let handle = ObservationHandle::new(
        observer.clone(),
        ObservationContext {
            delivery_id: Arc::from("delivery"),
            pipeline_index: 2,
            worker_index: 0,
            partition_id: None,
            attempt: 0,
        },
    )
    .scoped(1, Some(3), 4);
    handle.record(Observation::SourceItems {
        counts: ItemCounts {
            rows: 2,
            dataset_admissions: 0,
        },
    });
    assert_eq!(observer.0.load(Ordering::Relaxed), 1);
}

#[test]
fn statistics_policy_rejects_invalid_timing_before_startup() {
    assert!(SourceStatisticsConfig::new(Duration::ZERO, Duration::from_secs(1)).is_err());
    assert!(SourceStatisticsConfig::new(Duration::from_secs(1), Duration::ZERO).is_err());
}

#[test]
fn buffered_metadata_preserves_zero_and_absence_without_retaining_user_columns() {
    use arrow::array::{Array, Int64Array};
    use arrow::datatypes::{DataType, Field, Schema};
    use std::collections::HashMap;
    use transferia_core::data::schema::{
        META_SYSTEM_ROLE, SYSTEM_ROLE_SOURCE_TIMESTAMP_MS, SYSTEM_ROLE_SOURCE_TIMESTAMP_NS,
        SYSTEM_ROLE_SOURCE_TIMESTAMP_US,
    };
    let roles = [
        SYSTEM_ROLE_SOURCE_TIMESTAMP_MS,
        SYSTEM_ROLE_SOURCE_TIMESTAMP_US,
        SYSTEM_ROLE_SOURCE_TIMESTAMP_NS,
    ];
    let fields = std::iter::once(Field::new("value", DataType::Int64, false))
        .chain(roles.iter().enumerate().map(|(index, role)| {
            Field::new(format!("commit_{index}"), DataType::Int64, true).with_metadata(
                HashMap::from([(META_SYSTEM_ROLE.to_owned(), (*role).to_owned())]),
            )
        }))
        .collect::<Vec<_>>();
    let schema = Arc::new(Schema::new(fields));
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(vec![1, 2])),
            Arc::new(Int64Array::from(vec![Some(0), None])),
            Arc::new(Int64Array::from(vec![Some(0), None])),
            Arc::new(Int64Array::from(vec![Some(0), None])),
        ],
    )
    .unwrap();
    let input = SinkBatch {
        schema: Arc::new(DatasetSchema::from_arrow(batch.schema().as_ref()).unwrap()),
        namespace: Some(Arc::from("schema")),
        table: Arc::from("events"),
        is_dlq: false,
        byte_size: batch.get_array_memory_size(),
        batch,
        memory: transferia_core::PipelineMemory::new(1024).reserve_transform(16),
        system_columns: SystemColumns::default(),
    };
    let metadata = BatchMetadata::capture(&input).unwrap();
    let view = metadata.view();
    assert_eq!(view.batch.num_columns(), 3);
    assert_eq!(view.batch.num_rows(), 2);
    assert_eq!(
        view.schema
            .columns
            .iter()
            .map(|column| column.system_role.as_deref())
            .collect::<Vec<_>>(),
        roles.map(Some)
    );
    assert!(view
        .schema
        .columns
        .iter()
        .all(|column| column.data_type == DataType::Int64));
    let values = view
        .batch
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    assert!(!values.is_null(0));
    assert_eq!(values.value(0), 0);
    assert!(values.is_null(1));
}

#[test]
fn lifecycle_keeps_phase_active_across_failed_attempts_and_closes_cancelled_scope() {
    struct Lifecycle(std::sync::Mutex<Vec<(&'static str, u64, Outcome)>>);
    impl MetricsObserver for Lifecycle {
        fn observe(
            &self,
            context: &ObservationContext,
            event: Observation<'_>,
        ) -> Result<(), ObservationError> {
            let recorded = match event {
                Observation::PhaseStarted { .. } => {
                    Some(("phase-start", context.attempt, Outcome::Succeeded))
                }
                Observation::PhaseFinished { outcome, .. } => {
                    Some(("phase-end", context.attempt, outcome))
                }
                Observation::AttemptFinished { outcome, .. } => {
                    Some(("attempt-end", context.attempt, outcome))
                }
                _ => None,
            };
            if let Some(event) = recorded {
                self.0.lock().unwrap().push(event);
            }
            Ok(())
        }
    }
    let observer = Arc::new(Lifecycle(std::sync::Mutex::new(Vec::new())));
    let handle = ObservationHandle::new(
        observer.clone(),
        ObservationContext {
            delivery_id: Arc::from("delivery"),
            pipeline_index: 0,
            worker_index: 0,
            partition_id: Some(0),
            attempt: 0,
        },
    );
    let phase = handle.phase(PhaseKind::Stream);
    handle.set_scope(0, 1);
    handle.attempt(PhaseKind::Stream).finish(Outcome::Failed);
    handle.set_scope(0, 2);
    drop(handle.attempt(PhaseKind::Stream));
    phase.finish(Outcome::Cancelled);
    assert_eq!(
        *observer.0.lock().unwrap(),
        vec![
            ("phase-start", 0, Outcome::Succeeded),
            ("attempt-end", 1, Outcome::Failed),
            ("attempt-end", 2, Outcome::Cancelled),
            ("phase-end", 2, Outcome::Cancelled),
        ]
    );
}
