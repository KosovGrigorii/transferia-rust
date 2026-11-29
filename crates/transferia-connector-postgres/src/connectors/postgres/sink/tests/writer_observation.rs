use super::*;
use arrow::array::{Int64Array, StringArray};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use crate::metrics::observation::{MetricsObserver, ObservationContext};
use std::sync::Mutex;
use transferia_core::data::schema::{DatasetSchema, SchemaColumn, META_CHANGE_OPERATION};
use transferia_core::{PipelineMemory, SinkBatch, SystemColumn, SystemColumnKind, SystemColumns};

#[derive(Default)]
struct AcceptedRows(Mutex<BTreeMap<(Option<String>, String), u64>>);

impl MetricsObserver for AcceptedRows {
    fn observe(&self, _: &ObservationContext, event: Observation<'_>) -> Result<(), ObservationError> {
        if let Observation::SinkRowsAccepted { table, namespace, rows } = event {
            self.0.lock().unwrap().insert((namespace.map(str::to_owned), table.to_owned()), rows);
        }
        Ok(())
    }
}

fn observer(events: Arc<AcceptedRows>) -> ObservationHandle {
    ObservationHandle::new(events, ObservationContext {
        delivery_id: "delivery".into(), pipeline_index: 0, worker_index: 0,
        partition_id: Some(0), attempt: 1,
    })
}

#[test]
fn pending_counts_publish_only_when_committed_with_exact_table_identity() {
    let events = Arc::new(AcceptedRows::default());
    let handle = observer(events.clone());
    let mut abandoned = PendingTableRows::new(&handle);
    abandoned.accepted(Some("schema"), "events", 3);
    drop(abandoned); // This proves helper abandonment, not a SQL COMMIT failure.
    assert!(events.0.lock().unwrap().is_empty());
    let mut pending = PendingTableRows::new(&handle);
    pending.accepted(Some("schema.with.dot"), "events", 3);
    pending.accepted(Some("schema.with.dot"), "events", 2);
    pending.accepted(None, "events", 1);
    assert!(events.0.lock().unwrap().is_empty());
    pending.committed();
    assert_eq!(*events.0.lock().unwrap(), BTreeMap::from([
        ((Some("schema.with.dot".to_owned()), "events".to_owned()), 5),
        ((None, "events".to_owned()), 1),
    ]));
}

fn cdc_input(operations: &[&str], ids: Vec<i64>, old_ids: Vec<Option<i64>>) -> SinkBatch {
    let columns = [
        SchemaColumn::new("id".into(), DataType::Int64, false).with_constraints(true, false, None),
        SchemaColumn::new("value".into(), DataType::Int64, false),
        SchemaColumn::new("operation".into(), DataType::Utf8, false),
        SchemaColumn::new("offset".into(), DataType::Int64, false),
        SchemaColumn::new("old_id".into(), DataType::Int64, true).with_old_key_of("id".into()),
    ];
    let mut fields = columns.iter().map(|column| {
        Field::new(&column.name, column.data_type.clone(), column.nullable)
            .with_metadata(column.arrow_metadata())
    }).collect::<Vec<_>>();
    fields[2] = fields[2].clone().with_metadata([(META_CHANGE_OPERATION.to_owned(), "true".to_owned())].into());
    let rows = ids.len();
    let batch = RecordBatch::try_new(Arc::new(Schema::new(fields)), vec![
        Arc::new(Int64Array::from(ids)), Arc::new(Int64Array::from(vec![10; rows])),
        Arc::new(StringArray::from(operations.to_vec())), Arc::new(Int64Array::from(vec![42; rows])),
        Arc::new(Int64Array::from(old_ids)),
    ]).unwrap();
    SinkBatch {
        namespace: Some("schema".into()), table: "events".into(), is_dlq: false,
        schema: Arc::new(DatasetSchema::from_arrow(batch.schema().as_ref()).unwrap()),
        byte_size: batch.get_array_memory_size(),
        memory: PipelineMemory::new(4096).reserve_transform(batch.get_array_memory_size()), batch,
        system_columns: SystemColumns::new(vec![
            SystemColumn { kind: SystemColumnKind::ChangeOperation, index: 2, name: "operation".into() },
            SystemColumn { kind: SystemColumnKind::Offset, index: 3, name: "offset".into() },
        ]),
    }
}

#[test]
fn cdc_counts_collapse_survivors_deduplicate_key_expansion_and_keep_insert_only_policy() {
    for (operations, ids, old_ids, physical, logical) in [
        (&["u", "u"][..], vec![1, 1], vec![Some(1), Some(1)], Some(1_usize), 1_u64),
        (&["u"][..], vec![2], vec![Some(1)], Some(2), 1),
        (&["c", "c"][..], vec![1, 1], vec![None, None], None, 2),
    ] {
        let input = cdc_input(operations, ids, old_ids);
        let discovery = DeliveryDiscovery {
            source_name: "source".into(), source_topology: transferia_core::SourceTopology::StaticPartitions(vec![0]),
            schema_origin: transferia_core::SchemaOrigin::SourceNative, keep_system_columns: false,
            datasets: vec![input.dataset(false).unwrap()], performance_advice: Vec::new(),
        };
        let ProjectedSinkBatch::Changelog(changelog) = project_sink_batch(&discovery, &input).unwrap() else {
            panic!("expected changelog input");
        };
        let runs = changelog.collapsed_runs_with_provenance().unwrap();
        if let Some(expected) = physical {
            assert_eq!(runs.iter().map(|run| run.batch.num_rows()).sum::<usize>(), expected);
        }
        let events = Arc::new(AcceptedRows::default());
        let mut pending = PendingTableRows::new(&observer(events.clone()));
        pending.accepted(input.namespace.as_deref(), &input.table, accepted_changelog_rows(&changelog, &runs).unwrap() as u64);
        pending.committed();
        assert_eq!(*events.0.lock().unwrap(), BTreeMap::from([
            ((Some("schema".to_owned()), "events".to_owned()), logical),
        ]));
    }
}
