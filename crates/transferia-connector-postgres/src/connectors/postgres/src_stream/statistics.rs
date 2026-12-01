//! Optional statistics connection. It never borrows the replication/lease client.
use crate::connectors::postgres::common::{
    connect_owned, OwnedConnection, PostgresConnectionConfig,
};
use crate::metrics::observation::{Observation, ObservationHandle, SourceMemoryKind};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use transferia_connector_support::external_request::observe_external_request;

pub(super) struct StatisticsTask {
    cancellation: CancellationToken,
    task: Option<JoinHandle<()>>,
}

impl StatisticsTask {
    pub(super) fn start(
        connection: PostgresConnectionConfig,
        slot: String,
        observer: ObservationHandle,
        parent: &CancellationToken,
    ) -> Option<Self> {
        let policy = observer.source_statistics()?;
        let cancellation = parent.child_token();
        let stopping = cancellation.clone();
        let task = tokio::spawn(async move {
            let mut interval = tokio::time::interval(policy.interval());
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            let mut client: Option<OwnedConnection> = None;
            let mut failures = 0_u64;
            loop {
                tokio::select! { biased; () = stopping.cancelled() => break, _ = interval.tick() => {} }
                let result = async {
                    if client.is_none() {
                        client = Some(
                            observe_external_request(
                                "postgres",
                                "statistics.connect",
                                connect_owned(&connection),
                            )
                            .await?
                            .with_cancellation_timeout(policy.timeout())?,
                        );
                    }
                    let connection = client
                        .as_ref()
                        .ok_or_else(|| anyhow::anyhow!("statistics connection unavailable"))?;
                    let row = observe_external_request("postgres", "statistics.retained_log", connection.query_opt(
                        "SELECT pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn)::bigint FROM pg_replication_slots WHERE slot_name = $1",
                        &[&slot],
                    )).await?;
                    let bytes = row
                        .map(|row| row.try_get::<_, Option<i64>>(0))
                        .transpose()?
                        .flatten();
                    bytes
                        .map(u64::try_from)
                        .transpose()
                        .map_err(anyhow::Error::from)
                };
                let result = tokio::select! {
                    biased;
                    () = stopping.cancelled() => break,
                    result = tokio::time::timeout(policy.timeout(), result) => result,
                };
                match result {
                    Ok(Ok(Some(bytes))) => observer.record(Observation::SourceMemory {
                        kind: SourceMemoryKind::RetainedLog,
                        bytes: Some(bytes),
                    }),
                    Ok(Ok(None)) => {}
                    _ => {
                        // Cancel a timed-out server query before closing its socket.
                        // This connection is never reused after an uncertain query.
                        let cancellation_failed = if let Some(mut client) = client.take() {
                            client.cancel().await.is_err()
                        } else {
                            false
                        };
                        failures = failures.saturating_add(1);
                        if failures.is_power_of_two() {
                            tracing::warn!(
                                failures,
                                cancellation_failed,
                                "source statistics unavailable"
                            );
                        }
                    }
                }
            }
            if let Some(mut client) = client {
                if client.cancel().await.is_err() {
                    tracing::warn!("source statistics shutdown cancellation failed");
                }
            }
        });
        Some(Self {
            cancellation,
            task: Some(task),
        })
    }

    pub(super) async fn shutdown(mut self) {
        self.cancellation.cancel();
        if let Some(task) = self.task.take() {
            if task.await.is_err() {
                tracing::warn!("source statistics task failed");
            }
        }
    }
}

impl Drop for StatisticsTask {
    fn drop(&mut self) {
        self.cancellation.cancel();
        if let Some(task) = self.task.take() {
            task.abort();
        }
    }
}
