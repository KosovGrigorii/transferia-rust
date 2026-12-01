#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    reason = "test assertions intentionally fail fast"
)]

use std::convert::Infallible;
use std::net::Ipv4Addr;
use std::sync::{Arc, Mutex};

use arrow::array::{ArrayRef, Int64Array, StringArray};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use bytes::{Buf, Bytes, BytesMut};
use futures_util::stream;
use http_body_util::{BodyExt as _, StreamBody};
use hyper::body::{Frame, Incoming};
use hyper::server::conn::http2;
use hyper::service::service_fn;
use hyper::{Request, Response, StatusCode};
use tokio::net::TcpListener;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

use transferia_connector_logbroker::logbroker::pqv1::PqV1SinkConnector;
use transferia_connector_logbroker::logbroker::proto::pers_queue::v1::{
    streaming_write_client_message, streaming_write_server_message, Codec,
    StreamingWriteClientMessage, StreamingWriteServerMessage,
};
use transferia_core::data::system_columns::SystemColumns;
use transferia_core::delivery::{DeliveryDiscovery, SchemaOrigin};
use transferia_core::memory::PipelineMemory;
use transferia_core::sink::{Delivery, DeliveryId, DeliveryMeta, SinkBatch, SinkEvent, SinkIo};
use transferia_delivery_contracts::metrics::SinkCounters;
use transferia_registry::{SinkBuildContext, SinkConnector as _};

const TOKEN: &str = "pq-sink-token";
const TOPIC: &str = "/Root/output-topic";
const SUCCESS: i32 = 400_000;
type TestBody = http_body_util::combinators::UnsyncBoxBody<Bytes, Infallible>;

#[tokio::test]
async fn pqv1_sink_serializes_json_and_commits_only_after_real_grpc_ack() -> anyhow::Result<()> {
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    let address = listener.local_addr()?;
    let observed = Arc::new(Mutex::new(Vec::new()));
    let server_observed = Arc::clone(&observed);
    let server = tokio::spawn(async move {
        let mut tasks = Vec::new();
        for expected_identity in ["events", "other"] {
            let (stream, _) = listener.accept().await.unwrap();
            let io = hyper_util::rt::TokioIo::new(stream);
            let server_observed = Arc::clone(&server_observed);
            let service = service_fn(move |request| {
                let observed = Arc::clone(&server_observed);
                async move { Ok::<_, Infallible>(handle_write(request, observed, expected_identity)) }
            });
            tasks.push(tokio::spawn(async move {
                drop(
                    http2::Builder::new(hyper_util::rt::TokioExecutor::new())
                        .serve_connection(io, service)
                        .await,
                );
            }));
        }
        for task in tasks {
            task.await.unwrap();
        }
    });

    let connector = PqV1SinkConnector::from_config(serde_yaml::from_str(&format!("host: '{}'\nport: {}\ntopic_path: '{TOPIC}'\npartition_group_id: 0\ntrusted_plaintext: true\nnetwork_timeout_ms: 5000\nauth:\n  type: access_token\n  token: {TOKEN}\nserializer:\n  type: json\n", address.ip(), address.port()))?)?;
    let discovery = Arc::new(DeliveryDiscovery {
        source_name: Arc::from("typed-e2e"),
        source_topology: transferia_core::delivery::SourceTopology::StaticPartitions(vec![0]),
        schema_origin: SchemaOrigin::ParserRuntime,
        keep_system_columns: false,
        datasets: Vec::new(),
        performance_advice: Vec::new(),
    });
    connector.limits().validate_discovery(&discovery)?;
    let sink = connector
        .build_sink(SinkBuildContext {
            delivery_name: "test delivery".into(),
            durable: transferia_test_support::durable_context(),
            partition_id: 0,
            replay_identity: None,
            finite_source: false,
            counters: Arc::new(SinkCounters::new()),
            keep_system_columns: false,
            discovery,
        })
        .await?;
    let memory = PipelineMemory::new(1024 * 1024);
    let batch = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8, true),
        ])),
        vec![
            Arc::new(Int64Array::from(vec![1, 2])) as ArrayRef,
            Arc::new(StringArray::from(vec![Some("one"), None])) as ArrayRef,
        ],
    )?;
    let bytes = batch.get_array_memory_size();
    let (delivery_tx, delivery_rx) = mpsc::channel(1);
    let (event_tx, mut event_rx) = mpsc::channel(1);
    let actor = tokio::spawn(sink.run(SinkIo {
        deliveries: delivery_rx,
        events: event_tx,
        memory: memory.clone(),
        cancellation: CancellationToken::new(),
    }));
    delivery_tx
        .send(Delivery {
            id: DeliveryId::new(1),
            outputs: ["events", "other"].into_iter().map(|table| SinkBatch {
                table: Arc::from(table),
                is_dlq: false,
                schema: std::sync::Arc::new(transferia_core::DatasetSchema::from_arrow((batch).schema().as_ref()).expect("valid batch schema")),
                namespace: None,
                batch: batch.clone(),
                byte_size: bytes,
                memory: memory.reserve_transform(bytes),
                system_columns: SystemColumns::default(),
            }).collect(),
            meta: DeliveryMeta { source_messages: 2, timing: None },
        })
        .await?;
    drop(delivery_tx);
    assert_eq!(
        event_rx.recv().await,
        Some(SinkEvent::CommittedThrough(DeliveryId::new(1)))
    );
    actor.await??;
    server.await?;
    let mut actual = observed.lock().unwrap().clone();
    actual.sort();
    let mut expected = vec![
        b"{\"id\":1,\"name\":\"one\"}\n".to_vec(),
        b"{\"id\":2,\"name\":null}\n".to_vec(),
    ];
    expected.extend(expected.clone());
    expected.sort();
    assert_eq!(actual, expected);
    Ok(())
}

fn handle_write(
    request: Request<Incoming>,
    observed: Arc<Mutex<Vec<Vec<u8>>>>,
    expected_identity: &'static str,
) -> Response<TestBody> {
    assert_eq!(
        request.uri().path(),
        "/Ydb.PersQueue.V1.PersQueueService/StreamingWrite"
    );
    assert_eq!(request.headers().get("x-ydb-auth-ticket").unwrap(), TOKEN);
    let (response_tx, response_rx) = mpsc::unbounded_channel::<Result<Frame<Bytes>, Infallible>>();
    tokio::spawn(async move {
        process_requests(request.into_body(), response_tx, observed, expected_identity).await;
    });
    Response::builder()
        .status(StatusCode::OK)
        .header("content-type", "application/grpc")
        .body(
            StreamBody::new(stream::unfold(response_rx, |mut receiver| async move {
                receiver.recv().await.map(|frame| (frame, receiver))
            }))
            .boxed_unsync(),
        )
        .unwrap()
}

async fn process_requests(
    mut body: Incoming,
    response_tx: mpsc::UnboundedSender<Result<Frame<Bytes>, Infallible>>,
    observed: Arc<Mutex<Vec<Vec<u8>>>>,
    expected_identity: &'static str,
) {
    let mut buffered = BytesMut::new();
    let mut next_sequence = 1;
    while let Some(Ok(frame)) = body.frame().await {
        let Ok(data) = frame.into_data() else {
            continue;
        };
        buffered.extend_from_slice(&data);
        while let Some(message) = decode_grpc::<StreamingWriteClientMessage>(&mut buffered) {
            match message.client_message {
                Some(streaming_write_client_message::ClientMessage::InitRequest(init)) => {
                    assert_eq!(init.topic, TOPIC);
                    assert_eq!(init.message_group_id, expected_identity);
                    send(
                        &response_tx,
                        &StreamingWriteServerMessage {
                            status: SUCCESS,
                            issues: Vec::new(),
                            server_message: Some(
                                streaming_write_server_message::ServerMessage::InitResponse(
                                    streaming_write_server_message::InitResponse {
                                        last_sequence_number: 0,
                                        topic: TOPIC.into(),
                                        block_format_version: 0,
                                        supported_codecs: vec![Codec::Raw as i32],
                                        ..Default::default()
                                    },
                                ),
                            ),
                        },
                    );
                }
                Some(streaming_write_client_message::ClientMessage::WriteRequest(write)) => {
                    assert_eq!(write.sequence_numbers, vec![next_sequence]);
                    next_sequence += 1;
                    observed.lock().unwrap().extend(write.blocks_data);
                    send(
                        &response_tx,
                        &StreamingWriteServerMessage {
                            status: SUCCESS,
                            issues: Vec::new(),
                            server_message: Some(
                                streaming_write_server_message::ServerMessage::BatchWriteResponse(
                                    streaming_write_server_message::BatchWriteResponse {
                                        sequence_numbers: write.sequence_numbers,
                                        offsets: vec![1],
                                        already_written: vec![false],
                                        partition_id: 0,
                                        write_statistics: None,
                                    },
                                ),
                            ),
                        },
                    );
                }
                _ => panic!("unexpected PQ write message"),
            }
        }
    }
}

fn send(
    tx: &mpsc::UnboundedSender<Result<Frame<Bytes>, Infallible>>,
    message: &StreamingWriteServerMessage,
) {
    tx.send(Ok(Frame::data(grpc_frame(message)))).unwrap();
}
fn grpc_frame(message: &impl prost::Message) -> Bytes {
    let payload = message.encode_to_vec();
    let mut frame = Vec::with_capacity(payload.len() + 5);
    frame.push(0);
    frame.extend_from_slice(&u32::try_from(payload.len()).unwrap().to_be_bytes());
    frame.extend_from_slice(&payload);
    Bytes::from(frame)
}
fn decode_grpc<T: prost::Message + Default>(buffer: &mut BytesMut) -> Option<T> {
    if buffer.len() < 5 {
        return None;
    }
    let len = usize::try_from(u32::from_be_bytes(buffer[1..5].try_into().unwrap())).unwrap();
    if buffer.len() < 5 + len {
        return None;
    }
    buffer.advance(5);
    Some(T::decode(buffer.split_to(len)).unwrap())
}
