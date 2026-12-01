use super::*;
use crate::metrics::observation::{MetricsObserver, ObservationContext, ObservationError};
use crate::metrics::{MetricsRegistry, SourceCounters};
use object_store::{path::Path, ObjectStore};
use std::sync::atomic::{AtomicU64, Ordering};

#[derive(Default)]
struct ReadBytes(AtomicU64);
impl MetricsObserver for ReadBytes {
    fn observe(
        &self,
        _: &ObservationContext,
        event: Observation<'_>,
    ) -> std::result::Result<(), ObservationError> {
        if let Observation::SourceBytes { bytes, .. } = event {
            self.0.fetch_add(bytes, Ordering::Relaxed);
        }
        Ok(())
    }
}

fn observer(events: Arc<ReadBytes>) -> ObservationHandle {
    ObservationHandle::new(
        events,
        ObservationContext {
            delivery_id: "delivery".into(),
            pipeline_index: 0,
            worker_index: 0,
            partition_id: Some(0),
            attempt: 1,
        },
    )
}

#[tokio::test]
async fn returned_ranges_count_bytes_including_repeated_ranges() {
    let events = Arc::new(ReadBytes::default());
    let store = Arc::new(object_store::memory::InMemory::new());
    let path = Path::from("input.parquet");
    store
        .put(&path, Bytes::from_static(b"abcdefgh").into())
        .await
        .unwrap();
    let mut reader = ObservedParquetReader::new(
        ParquetObjectReader::new(store, path),
        observer(events.clone()),
    );
    assert_eq!(
        reader.get_bytes(0..4).await.unwrap(),
        Bytes::from_static(b"abcd")
    );
    reader.get_bytes(0..4).await.unwrap();
    reader.get_byte_ranges(vec![1..3, 1..3]).await.unwrap();
    assert_eq!(events.0.load(Ordering::Relaxed), 12);
}

#[tokio::test]
async fn ordinary_streaming_get_does_not_publish_range_byte_metrics() {
    use super::super::S3Source;
    use transferia_core::Source;
    let events = Arc::new(ReadBytes::default());
    let metrics = MetricsRegistry::with_observer(observer(events.clone()));
    let counters = Arc::new(SourceCounters::new());
    metrics.register_source(0, counters.clone());
    let store = Arc::new(object_store::memory::InMemory::new());
    let path = Path::from("input.json");
    store
        .put(&path, Bytes::from_static(b"{\"id\":1}\n").into())
        .await
        .unwrap();
    let mut source = S3Source::new(
        store,
        Arc::new(vec![path]),
        std::time::Duration::from_secs(1),
        tokio_util::sync::CancellationToken::new(),
        transferia_core::PipelineMemory::new(4096),
        counters,
        None,
    );
    let batch = source.read_batch().await.unwrap();
    assert!(matches!(batch, transferia_core::SourceBatch::Raw { .. }));
    assert_eq!(events.0.load(Ordering::Relaxed), 0);
}
