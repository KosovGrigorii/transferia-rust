use super::*;
use transferia_delivery_contracts::metrics::observation::*;

#[derive(Default)]
pub(super) struct Events {
    initialized: std::sync::Mutex<Vec<MiddlewareKind>>,
    pub(super) pushes: std::sync::Mutex<Vec<(Outcome, transferia_core::PushElapsed)>>,
    writes: std::sync::Mutex<Vec<Outcome>>,
    pub(super) write_acks: std::sync::Mutex<Vec<transferia_core::PushElapsed>>,
    chains: std::sync::Mutex<Vec<(u64, Option<u64>, Outcome)>>,
    filters: std::sync::Mutex<Vec<(u64, Option<u64>)>>,
}

pub(super) fn completed_timing(age: std::time::Duration) -> Arc<DeliveryTiming> {
    let timing = Arc::new(DeliveryTiming::default());
    assert!(timing.dispatch(std::time::Instant::now().checked_sub(age).unwrap()));
    assert!(timing.finish_write(std::time::Instant::now()));
    timing
}

pub(super) fn observer(events: Arc<dyn MetricsObserver>) -> ObservationHandle {
    ObservationHandle::new(events, ObservationContext {
        delivery_id: "delivery".into(), pipeline_index: 0, worker_index: 0,
        partition_id: Some(0), attempt: 1,
    })
}
impl MetricsObserver for Events {
    fn observe(
        &self,
        _: &ObservationContext,
        event: Observation<'_>,
    ) -> Result<(), ObservationError> {
        match event {
            Observation::SourceWriteAcknowledged { elapsed } => {
                self.write_acks.lock().unwrap().push(elapsed)
            }
            Observation::MiddlewareInitialized { kind } => {
                self.initialized.lock().unwrap().push(kind)
            }
            Observation::SourceHandoffFinished { outcome, elapsed } => {
                self.pushes.lock().unwrap().push((outcome, elapsed))
            }
            Observation::SinkWriteFinished { outcome, .. } => {
                self.writes.lock().unwrap().push(outcome)
            }
            Observation::TransformationFinished { input_rows, output_rows, outcome } => {
                self.chains.lock().unwrap().push((input_rows, output_rows, outcome));
            }
            Observation::FilterFinished { input_rows, output_rows, .. } => {
                self.filters.lock().unwrap().push((input_rows, output_rows));
            }
            _ => {}
        }
        Ok(())
    }
}

struct OneBatchSource {
    sent: bool,
    fail_commit: bool,
}

impl Source for OneBatchSource {
    fn read_batch(&mut self) -> futures_util::future::BoxFuture<'_, DataPlaneResult<SourceBatch>> {
        Box::pin(async move {
            if self.sent {
                return Ok(SourceBatch::Finished);
            }
            self.sent = true;
            let (tables, _) = OverestimatedSession
                .parse_into(Vec::new())
                .map_err(DataPlaneFailure::fatal)?;
            Ok(SourceBatch::Typed {
                tables,
                source_rows: 1,
                commit_marker: Some(CommitMarker::new(1_i64)),
                memory: Vec::new(),
            })
        })
    }
    fn commit_offsets<'a>(
        &'a mut self,
        _: &'a [CommitMarker],
    ) -> futures_util::future::BoxFuture<'a, DataPlaneResult<()>> {
        Box::pin(async move {
            if self.fail_commit {
                return Err(DataPlaneFailure::retryable(anyhow::anyhow!(
                    "checkpoint failed"
                )));
            }
            Ok(())
        })
    }
}

struct ObservedSink {
    observer: ObservationHandle,
    fail: bool,
}
impl Sink for ObservedSink {
    fn update_discovery(
        &mut self,
        _: Arc<transferia_core::DeliveryDiscovery>,
    ) -> DataPlaneResult<()> {
        Ok(())
    }
    fn run_session(
        &mut self,
        mut io: SinkIo,
    ) -> futures_util::future::BoxFuture<'_, DataPlaneResult<()>> {
        Box::pin(async move {
            while let Some(delivery) = io.deliveries.recv().await {
                let scope = self.observer.write_deliveries([&delivery]);
                if self.fail {
                    return Err(DataPlaneFailure::fatal(anyhow::anyhow!("write failed")));
                }
                scope.finish(Outcome::Succeeded);
                io.events
                    .send(SinkEvent::CommittedThrough(delivery.id))
                    .await
                    .map_err(|error| DataPlaneFailure::fatal(error.into()))?;
            }
            Ok(())
        })
    }
}

#[tokio::test]
async fn source_push_completes_only_after_destination_and_actual_source_checkpoint() {
    for (write_fails, checkpoint_fails) in [(true, false), (false, true), (false, false)] {
        let events = Arc::new(Events::default());
        let handle = observer(events.clone());
        let progress = Arc::new(PipelineProgress::with_observer(handle.clone()));
        let result = run_partition_pipeline_with_progress(
            Box::new(OneBatchSource {
                sent: false,
                fail_commit: checkpoint_fails,
            }),
            Arc::new(OverestimatedFactory),
            Arc::new(vec![Box::new(Resize {
                rows: 1,
                kind: MiddlewareKind::Transformer,
            })]),
            Box::new(ObservedSink {
                observer: handle,
                fail: write_fails,
            }),
            PipelineMemory::new(4096),
            CancellationToken::new(),
            0,
            Arc::new(ParseCounters::new()),
            progress,
        )
        .await;
        assert_eq!(result.is_ok(), !write_fails && !checkpoint_fails);
        assert_eq!(
            *events.initialized.lock().unwrap(),
            vec![MiddlewareKind::Transformer]
        );
        let pushes = events.pushes.lock().unwrap();
        if write_fails || checkpoint_fails {
            assert!(
                pushes.is_empty(),
                "failed writes/checkpoints must not publish successful source push time"
            );
        } else {
            assert_eq!(pushes.len(), 1);
            assert_eq!(pushes[0].0, Outcome::Succeeded);
        }
        if !write_fails {
            assert_eq!(events.write_acks.lock().unwrap().len(), 1);
            assert_eq!(*events.writes.lock().unwrap(), vec![Outcome::Succeeded]);
        } else {
            assert!(events.write_acks.lock().unwrap().is_empty());
        }
    }
}

#[tokio::test]
async fn grouped_source_ack_reports_each_accepted_push_age_not_checkpoint_rpc_time() {
    let events = Arc::new(Events::default());
    let observer = observer(events.clone()).scoped(1, Some(3), 2);
    let mut source: Box<dyn Source> = Box::new(RecordingSource {
        groups: Arc::new(std::sync::Mutex::new(Vec::new())),
        fail_commit: false,
        fail_shutdown: false,
        shutdowns: Arc::new(AtomicU64::new(0)),
    });
    let mut ledger = VecDeque::from(
        [10_u64, 5]
            .into_iter()
            .enumerate()
            .map(|(index, age)| CommitEntry {
                id: DeliveryId::new(index as u64 + 1),
                marker: Some(CommitMarker::new(index as i64)),
                push: Some(AcceptedPush {
                    observer: observer.clone(),
                    timing: completed_timing(std::time::Duration::from_secs(age)),
                    write_acknowledged: false,
                }),
            })
            .collect::<Vec<_>>(),
    );
    commit_through(
        &mut source,
        &mut ledger,
        DeliveryId::new(2),
        &PipelineProgress::with_observer(observer),
        None,
    )
    .await
    .unwrap();
    let pushes = events.pushes.lock().unwrap();
    assert_eq!(pushes.len(), 2);
    assert!(pushes
        .iter()
        .all(|(outcome, _)| *outcome == Outcome::Succeeded));
    assert!(pushes[0].1.buffered >= std::time::Duration::from_secs(10));
    assert!(pushes[1].1.buffered >= std::time::Duration::from_secs(5));
    assert!(ledger.is_empty());
}

#[derive(Clone)]
struct TimedParser {
    delay: Duration,
    finished: Arc<std::sync::Mutex<Option<std::time::Instant>>>,
}
impl ParserFactory for TimedParser {
    fn create_session(self: Arc<Self>, _: usize) -> Box<dyn ParserSession> {
        Box::new(self.as_ref().clone())
    }
}
impl ParserSession for TimedParser {
    fn output_memory_bound(&self, messages: &[Message]) -> usize {
        OverestimatedSession.output_memory_bound(messages)
    }
    fn parse_into(&mut self, messages: Vec<Message>) -> anyhow::Result<(Vec<TableData>, Option<TableData>)> {
        std::thread::sleep(self.delay);
        let result = OverestimatedSession.parse_into(messages);
        *self.finished.lock().unwrap() = Some(std::time::Instant::now());
        result
    }
}

struct TimedMiddleware {
    finished: Arc<tokio::sync::Notify>,
    elapsed: Arc<std::sync::Mutex<Duration>>,
}
#[async_trait::async_trait]
impl Middleware for TimedMiddleware {
    async fn output_schema(&self, schema: &transferia_core::DatasetSchema) -> anyhow::Result<transferia_core::DatasetSchema> {
        Ok(schema.clone())
    }
    async fn process(&self, data: TableData) -> anyhow::Result<TableData> {
        let started = std::time::Instant::now();
        sleep(Duration::from_millis(20)).await;
        *self.elapsed.lock().unwrap() = started.elapsed();
        self.finished.notify_one();
        Ok(data)
    }
}

#[tokio::test]
async fn push_origins_exclude_parsing_and_reservation_include_middleware_and_distinguish_sync() {
    // Three distinct boundaries, without a source/destination cross product.
    for (parse_delay, middleware) in [(20, false), (0, true), (0, false)] {
        let events = Arc::new(Events::default());
        let observer = observer(events);
        let timing = Arc::new(DeliveryTiming::default());
        let parsed = Arc::new(std::sync::Mutex::new(None));
        let middleware_done = Arc::new(tokio::sync::Notify::new());
        let middleware_elapsed = Arc::new(std::sync::Mutex::new(Duration::ZERO));
        let steps: Vec<Box<dyn Middleware>> = if middleware {
            vec![Box::new(TimedMiddleware { finished: middleware_done.clone(), elapsed: middleware_elapsed.clone() })]
        } else { Vec::new() };
        let memory = PipelineMemory::new(4096);
        let (input, receiver) = mpsc::channel(1);
        let (output, mut deliveries) = mpsc::channel(1);
        output.send(Delivery { id: DeliveryId::new(0), outputs: Vec::new(), meta: DeliveryMeta::default() }).await.unwrap();
        let task = tokio::spawn(parser_loop(
            receiver, DeliveryOutput::Fixed(output),
            Arc::new(TimedParser { delay: Duration::from_millis(parse_delay), finished: parsed.clone() }),
            Arc::new(steps), memory, Arc::new(ParseCounters::new()), None,
            CancellationToken::new(), observer.clone(),
        ));
        input.send(ReadEnvelope {
            id: DeliveryId::new(1), payload: ReadPayload::Raw(Vec::new()), memory: Vec::new(),
            meta: DeliveryMeta { source_messages: 1, timing: Some(timing.clone()) },
        }).await.unwrap();
        drop(input);
        let reservation_started = if middleware {
            middleware_done.notified().await;
            let elapsed = *middleware_elapsed.lock().unwrap();
            let started = std::time::Instant::now();
            sleep(elapsed * 2).await; // Block dispatch, after real middleware completion.
            Some(started)
        } else { None };
        deliveries.recv().await.unwrap(); // Release the downstream reservation.
        let delivery = deliveries.recv().await.unwrap();
        assert!(Arc::ptr_eq(delivery.meta.timing.as_ref().unwrap(), &timing));
        let write = observer.write_deliveries([&delivery]);
        let write_started = std::time::Instant::now();
        sleep(Duration::from_millis(20)).await;
        let persisted = std::time::Instant::now();
        write.finish(Outcome::Succeeded);
        let now = std::time::Instant::now();
        let elapsed = timing.elapsed(now).unwrap();
        let buffered_origin = now.checked_sub(elapsed.buffered).unwrap();
        let sync_origin = now.checked_sub(elapsed.synchronous).unwrap();
        assert!(buffered_origin >= parsed.lock().unwrap().unwrap(), "parser work is excluded");
        assert!(sync_origin >= persisted, "sync timing starts after logical write completion");
        assert!(buffered_origin < write_started);
        if middleware {
            assert!(elapsed.buffered - elapsed.synchronous >= *middleware_elapsed.lock().unwrap());
            assert!(buffered_origin >= reservation_started.unwrap(), "downstream reservation is excluded");
        }
        task.await.unwrap().unwrap();
    }
}

struct FailingTransform;
#[async_trait::async_trait]
impl Middleware for FailingTransform {
    async fn output_schema(
        &self,
        _: &transferia_core::DatasetSchema,
    ) -> anyhow::Result<transferia_core::DatasetSchema> {
        anyhow::bail!("injected planning failure")
    }
    async fn process(&self, _: TableData) -> anyhow::Result<TableData> {
        anyhow::bail!("injected transform failure")
    }
}

#[tokio::test]
async fn failed_transform_reports_input_and_absent_output_at_execution() {
    let events = Arc::new(Events::default());
    let handle = observer(events.clone());
    let mut parser = OverestimatedSession;
    let (mut tables, _) = parser.parse_into(Vec::new()).unwrap();
    let steps: Vec<Box<dyn Middleware>> = vec![Box::new(FailingTransform)];
    assert!(steps[0].output_schema(&tables[0].schema).await.is_err());
    assert!(
        events.chains.lock().unwrap().is_empty(),
        "planning failure must not invent a dropped-row result"
    );
    assert!(apply_middlewares(tables.remove(0), &steps, &handle, None)
        .await
        .is_err());
    assert_eq!(*events.chains.lock().unwrap(), vec![(1, None, Outcome::Failed)]);
}

struct Resize {
    rows: usize,
    kind: MiddlewareKind,
}
#[async_trait::async_trait]
impl Middleware for Resize {
    fn observation_kind(&self) -> MiddlewareKind {
        self.kind
    }
    async fn output_schema(
        &self,
        schema: &transferia_core::DatasetSchema,
    ) -> anyhow::Result<transferia_core::DatasetSchema> {
        Ok(schema.clone())
    }
    async fn process(&self, mut data: TableData) -> anyhow::Result<TableData> {
        data.batch = RecordBatch::try_new(
            data.batch.schema(),
            vec![Arc::new(Int64Array::from(vec![1_i64; self.rows]))],
        )?;
        Ok(data)
    }
}

#[tokio::test]
async fn transformer_drop_is_net_chain_reduction_not_sum_of_step_reductions() {
    let events = Arc::new(Events::default());
    let observer = observer(events.clone());
    let (mut tables, _) = OverestimatedSession.parse_into(Vec::new()).unwrap();
    let input = Resize {
        rows: 10,
        kind: MiddlewareKind::Transformer,
    }
    .process(tables.remove(0))
    .await
    .unwrap();
    let steps: Vec<Box<dyn Middleware>> = vec![
        Box::new(Resize {
            rows: 5,
            kind: MiddlewareKind::Transformer,
        }),
        Box::new(Resize {
            rows: 10,
            kind: MiddlewareKind::Transformer,
        }),
    ];
    let output = apply_middlewares(input, &steps, &observer, None).await.unwrap();
    assert_eq!(output.batch.num_rows(), 10);
    assert_eq!(
        *events.chains.lock().unwrap(),
        vec![(10, Some(10), Outcome::Succeeded)]
    );
    assert!(events.filters.lock().unwrap().is_empty());
}

#[tokio::test]
async fn filter_is_observed_separately_and_splits_transformer_chains() {
    let events = Arc::new(Events::default());
    let observer = observer(events.clone());
    let (mut tables, _) = OverestimatedSession.parse_into(Vec::new()).unwrap();
    let input = Resize {
        rows: 10,
        kind: MiddlewareKind::Transformer,
    }
    .process(tables.remove(0))
    .await
    .unwrap();
    let steps: Vec<Box<dyn Middleware>> = vec![
        Box::new(Resize {
            rows: 5,
            kind: MiddlewareKind::Transformer,
        }),
        Box::new(Resize {
            rows: 3,
            kind: MiddlewareKind::Filter,
        }),
        Box::new(Resize {
            rows: 4,
            kind: MiddlewareKind::Transformer,
        }),
    ];
    assert_eq!(
        apply_middlewares(input, &steps, &observer, None)
            .await
            .unwrap()
            .batch
            .num_rows(),
        4
    );
    assert_eq!(
        *events.chains.lock().unwrap(),
        vec![
            (10, Some(5), Outcome::Succeeded),
            (3, Some(4), Outcome::Succeeded)
        ]
    );
    assert_eq!(*events.filters.lock().unwrap(), vec![(5, Some(3))]);
}
