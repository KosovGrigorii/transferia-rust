//! Observe the bytes returned by Parquet range reads, not file size, Arrow
//! allocations or the ordinary streaming GET path.
use crate::metrics::observation::{Observation, ObservationHandle, SourceByteKind};
use bytes::Bytes;
use futures_util::future::BoxFuture;
use parquet::arrow::arrow_reader::ArrowReaderOptions;
use parquet::arrow::async_reader::{AsyncFileReader, MetadataSuffixFetch, ParquetObjectReader};
use parquet::errors::Result;
use parquet::file::metadata::{PageIndexPolicy, ParquetMetaData, ParquetMetaDataReader};
use std::ops::Range;
use std::sync::Arc;

pub(super) struct ObservedParquetReader {
    inner: ParquetObjectReader,
    observer: ObservationHandle,
}

impl ObservedParquetReader {
    pub(super) fn new(inner: ParquetObjectReader, observer: ObservationHandle) -> Self {
        Self { inner, observer }
    }
    fn returned(&self, bytes: &Bytes) {
        self.observer.record(Observation::SourceBytes {
            kind: SourceByteKind::TransportPayload,
            bytes: bytes.len() as u64,
        });
    }
}

impl AsyncFileReader for ObservedParquetReader {
    fn get_bytes(&mut self, range: Range<u64>) -> BoxFuture<'_, Result<Bytes>> {
        Box::pin(async move {
            let bytes = self.inner.get_bytes(range).await?;
            self.returned(&bytes);
            Ok(bytes)
        })
    }
    fn get_byte_ranges(&mut self, ranges: Vec<Range<u64>>) -> BoxFuture<'_, Result<Vec<Bytes>>> {
        Box::pin(async move {
            let bytes = self.inner.get_byte_ranges(ranges).await?;
            for range in &bytes {
                self.returned(range);
            }
            Ok(bytes)
        })
    }
    fn get_metadata<'a>(
        &'a mut self,
        options: Option<&'a ArrowReaderOptions>,
    ) -> BoxFuture<'a, Result<Arc<ParquetMetaData>>> {
        if !self.observer.is_enabled() {
            return self.inner.get_metadata(options);
        }
        Box::pin(async move {
            // The source uses the default stream builder (no encryption/index
            // overrides). Use the same suffix-loading path as ParquetObjectReader
            // so footer ranges are observed as well, without an extra HEAD.
            let metadata = ParquetMetaDataReader::new()
                .with_metadata_options(options.map(|options| options.metadata_options().clone()))
                .with_page_index_policy(PageIndexPolicy::from(
                    options.is_some_and(|options| options.page_index()),
                ))
                .load_via_suffix_and_finish(self)
                .await?;
            Ok(Arc::new(metadata))
        })
    }
}

impl MetadataSuffixFetch for &mut ObservedParquetReader {
    fn fetch_suffix(&mut self, suffix: usize) -> BoxFuture<'_, Result<Bytes>> {
        Box::pin(async move {
            let mut inner = &mut self.inner;
            let bytes = MetadataSuffixFetch::fetch_suffix(&mut inner, suffix).await?;
            self.returned(&bytes);
            Ok(bytes)
        })
    }
}

#[cfg(test)]
#[path = "tests/observed_parquet.rs"]
mod tests;
