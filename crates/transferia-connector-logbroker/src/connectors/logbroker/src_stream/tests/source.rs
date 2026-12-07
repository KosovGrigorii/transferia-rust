use super::*;
use crate::metrics::{observation::*, MetricsRegistry};
use std::sync::Mutex;
use ydb_grpc::ydb_proto::topic::stream_read_message::{read_response, ReadResponse};

#[derive(Default)]
struct MemoryEvents(Mutex<Vec<Option<u64>>>);
impl MetricsObserver for MemoryEvents {
    fn observe(&self, _: &ObservationContext, event: Observation<'_>) -> Result<(), ObservationError> {
        if let Observation::SourceMemory { kind: SourceMemoryKind::UnacknowledgedMessageValues, bytes } = event {
            self.0.lock().unwrap().push(bytes);
        }
        Ok(())
    }
}

#[tokio::test]
async fn decoded_values_remain_outstanding_through_buffer_consumption_until_commit() {
    let events = Arc::new(MemoryEvents::default());
    let registry = MetricsRegistry::with_observer(ObservationHandle::new(events.clone(), ObservationContext {
        delivery_id: "delivery".into(), pipeline_index: 0, worker_index: 0,
        partition_id: Some(0), attempt: 1,
    }));
    let counters = Arc::new(SourceCounters::new());
    registry.register_source(0, counters.clone());
    let (outgoing, mut requests) = mpsc::channel(8);
    let incoming = tonic::Streaming::new_empty(
        tonic_prost::ProstCodec::<FromClient, FromServer>::raw_decoder(Default::default()),
        tonic::body::Body::empty(),
    );
    let memory = PipelineMemory::new(4096);
    let mut source = YdbTopicSource {
        outgoing, incoming, buffered_batches: VecDeque::new(), topic_filters: HashMap::new(),
        topic_names: [("first","account/first"),("second","account/second")].into_iter().map(|(wire,logical)|(Arc::from(wire),Arc::from(logical))).collect::<HashMap<_,_>>().into(),
        partition_sessions: [(1, "first"), (2, "second")].into_iter().map(|(id, topic)| (id, PartitionSessionState {
            topic_path: topic.into(), partition_id: id, committed_offset: 0, read_through: 0,
            pending_graceful_stop: false, invalidated: false,
        })).collect(),
        allow_ttl_rewind: false, cancellation: CancellationToken::new(), memory: memory.clone(), counters,
        pending_credit: 0, uncommitted_batches: 0, pending_payload_bytes: Some(0),
    };
    let response = |offset| ReadResponse {
        bytes_size: 64,
        partition_data: [(1, b"abc".as_slice()), (2, b"defgh".as_slice())].into_iter().map(|(id, value)| read_response::PartitionData {
            partition_session_id: id,
            batches: vec![Batch {
                codec: Codec::Raw.into(), producer_id: "key-excluded".into(),
                message_data: vec![read_response::MessageData {
                    offset, data: value.to_vec(),
                    metadata_items: vec![ydb_grpc::ydb_proto::topic::MetadataItem { key: "header-excluded".into(), value: vec![0; 20] }],
                    ..Default::default()
                }],
                ..Default::default()
            }],
        }).collect(),
    };
    let SessionEvent::Batch(first) = source.decode_response(response(0)).await.unwrap() else { panic!("expected data") };
    let SourceBatch::Raw { messages, .. } = &first else { panic!("expected raw data") };
    assert_eq!(messages[0].meta.topic.as_deref(),Some("account/first"));
    assert_eq!(events.0.lock().unwrap().last(), Some(&Some(8)));
    let second = source.read_batch().await.unwrap();
    let markers = [first, second].into_iter().map(|batch| {
        let SourceBatch::Raw { commit_marker, .. } = batch else { panic!("expected raw data") };
        commit_marker.unwrap()
    }).collect::<Vec<_>>();
    assert_eq!(memory.source_used(), 0, "parser consumption releases reservations, not acknowledgement bytes");
    source.commit_offsets(&markers[..1]).await.unwrap();
    assert_eq!(events.0.lock().unwrap().last(), Some(&Some(5)));
    assert_eq!(source.pending_credit, 64);
    source.commit_offsets(&markers[1..]).await.unwrap();
    assert_eq!(events.0.lock().unwrap().last(), Some(&Some(0)));
    assert_eq!(source.pending_credit, 0);
    assert!(matches!(requests.try_recv().unwrap().client_message, Some(ClientMessage::CommitOffsetRequest(_))));

    // A bad telemetry subtotal cannot fail the valid commit or fabricate zero.
    let SessionEvent::Batch(first) = source.decode_response(response(1)).await.unwrap() else { panic!("expected data") };
    let SourceBatch::Raw { commit_marker: Some(marker), .. } = first else { panic!("expected marker") };
    let original = marker.value::<YdbTopicCommitMarker>().unwrap();
    let marker = CommitMarker::new(YdbTopicCommitMarker { partitions: original.partitions.iter().map(|part| PartitionCommitMarker {
        topic_path: part.topic_path.clone(), partition_id: part.partition_id,
        partition_session_id: part.partition_session_id, ranges: part.ranges.clone(),
    }).collect(), payload_bytes: Some(100) });
    source.commit_offsets(&[marker]).await.unwrap();
    source.observe_memory();
    assert_eq!(events.0.lock().unwrap().last(), Some(&None));
}
