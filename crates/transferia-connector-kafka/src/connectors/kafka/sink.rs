use std::sync::Arc;

use futures_util::future::BoxFuture;
use futures_util::stream::{FuturesUnordered, StreamExt as _};
use rdkafka::producer::{FutureProducer, FutureRecord};

use super::KafkaSinkConfig;
use crate::metrics::SinkCounters;
use crate::serializer::DeliverySerializer;
use transferia_core::delivery::{DeliveryDiscovery, SinkLimits};
use transferia_core::failure::DataPlaneFailure;
use transferia_core::sink::{Delivery, Sink, SinkEvent, SinkIo};
use transferia_registry::SinkBuildContext;

pub(super) struct KafkaSink {
    config: Arc<KafkaSinkConfig>,
    producer: FutureProducer,
    serializer: DeliverySerializer,
    counters: Arc<SinkCounters>,
    discovery: Arc<DeliveryDiscovery>,
}

struct AcceptedGroup {
    namespace: Option<Arc<str>>,
    table: Arc<str>,
    remaining: usize,
    messages: usize,
}

fn acknowledge_group(
    groups: &mut Option<Vec<AcceptedGroup>>,
    id: usize,
    observer: &crate::metrics::observation::ObservationHandle,
) {
    let Some(groups) = groups else {
        return;
    };
    let Some(group) = groups.get_mut(id) else {
        observer.report_error(crate::metrics::observation::ObservationError::InvalidMeasurement);
        return;
    };
    let Some(remaining) = group.remaining.checked_sub(1) else {
        observer.report_error(crate::metrics::observation::ObservationError::InvalidMeasurement);
        return;
    };
    group.remaining = remaining;
    if remaining == 0 {
        observer.record(crate::metrics::observation::Observation::SinkRowsAccepted {
            namespace: group.namespace.as_deref(),
            table: &group.table,
            rows: group.messages as u64,
        });
    }
}

impl KafkaSink {
    pub(super) fn new(
        config: Arc<KafkaSinkConfig>,
        producer: FutureProducer,
        serializer: DeliverySerializer,
        context: SinkBuildContext,
    ) -> Self {
        Self {
            config,
            producer,
            serializer,
            counters: context.counters,
            discovery: context.discovery,
        }
    }

    async fn write(&mut self, delivery: &Delivery) -> anyhow::Result<()> {
        let observation = self.counters.observer().write_deliveries([delivery]);
        let serialized = self
            .serializer
            .serialize(
                delivery,
                &self.discovery,
                self.config.as_ref() as &dyn SinkLimits,
                4 * 1024 * 1024,
            )
            .await?;
        let payload_bytes = serialized.payload_bytes()?;
        let timeout = super::config::timeout(self.config.request_timeout_ms);
        let mut pending = FuturesUnordered::new();
        let mut groups = self
            .counters
            .observer()
            .is_enabled()
            .then(Vec::<AcceptedGroup>::new);
        for batch in serialized.batches {
            let group_id = if let Some(groups) = &mut groups {
                let id = groups.len();
                groups.push(AcceptedGroup {
                    namespace: batch.namespace.clone(),
                    table: batch.table.clone(),
                    remaining: batch.messages.len(),
                    messages: batch.messages.len(),
                });
                id
            } else {
                0
            };
            let topic: Arc<str> = self.config.topic.topic_for_table(&batch.table).into();
            for message in batch.messages {
                let producer = self.producer.clone();
                let topic = Arc::clone(&topic);
                let partition = self.config.partition;
                pending.push(async move {
                    let mut record = FutureRecord::<[u8], [u8]>::to(topic.as_ref());
                    if let Some(key) = &message.key {
                        record = record.key(key);
                    }
                    if let Some(value) = &message.value {
                        record = record.payload(value);
                    }
                    if let Some(partition) = partition {
                        record = record.partition(partition);
                    }
                    producer
                        .send(record, timeout)
                        .await
                        .map_err(|(error, _)| anyhow::anyhow!("Kafka delivery failed: {error}"))?;
                    Ok::<usize, anyhow::Error>(group_id)
                });
                if pending.len() >= self.config.max_in_flight {
                    if let Some(group) = pending.next().await.transpose()? {
                        acknowledge_group(&mut groups, group, self.counters.observer());
                    }
                }
            }
        }
        while let Some(result) = pending.next().await {
            acknowledge_group(&mut groups, result?, self.counters.observer());
        }
        self.counters.add_rows(serialized.source_rows);
        observation.finish(crate::metrics::observation::Outcome::Succeeded);
        self.counters.add_bytes(payload_bytes);
        self.counters.add_flush();
        Ok(())
    }
}

impl Sink for KafkaSink {
    fn update_discovery(&mut self, discovery: std::sync::Arc<transferia_core::DeliveryDiscovery>) -> transferia_core::failure::DataPlaneResult<()> {
        self.discovery = discovery;
        Ok(())
    }

    fn run_session(
        &mut self,
        mut io: SinkIo,
    ) -> BoxFuture<'_, transferia_core::failure::DataPlaneResult<()>> {
        Box::pin(async move {
            loop {
                let delivery = tokio::select! {
                    biased;
                    () = io.cancellation.cancelled() => return Ok(()),
                    delivery = io.deliveries.recv() => delivery,
                };
                let Some(delivery) = delivery else {
                    return Ok(());
                };
                self.write(&delivery)
                    .await
                    .map_err(DataPlaneFailure::retryable)?;
                io.events
                    .send(SinkEvent::CommittedThrough(delivery.id))
                    .await
                    .map_err(|_| {
                        DataPlaneFailure::fatal(anyhow::anyhow!("Kafka sink event receiver closed"))
                    })?;
            }
        })
    }
}
