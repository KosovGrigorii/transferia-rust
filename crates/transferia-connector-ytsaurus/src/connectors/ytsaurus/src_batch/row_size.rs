//! Schema-based String32/primitive row-size estimate, independent of Arrow
//! allocations, null bitmaps, buffer capacity and selected read transport.
use crate::metrics::observation::ObservationError;
use arrow::array::{BinaryArray, LargeBinaryArray, LargeStringArray, StringArray};
use arrow::record_batch::RecordBatch;
use transferia_core::DatasetSchema;

pub(super) struct RowSizeEstimator {
    baseline: u64,
    variable_columns: Vec<usize>,
}

impl RowSizeEstimator {
    pub(super) fn new(schema: &DatasetSchema) -> Result<Self, ObservationError> {
        let mut baseline = 0_u64;
        let mut variable_columns = Vec::new();
        for (index, column) in schema.columns.iter().enumerate() {
            let fixed = match column.source_type.as_deref() {
                Some("boolean" | "int8" | "uint8") => 1,
                Some("int16" | "uint16") => 2,
                Some("int32" | "uint32") => 4,
                Some(
                    "int64" | "uint64" | "interval" | "float" | "double" | "date" | "datetime"
                    | "timestamp",
                ) => 8,
                Some("string" | "utf8") => {
                    variable_columns.push(index);
                    4
                }
                _ => return Err(ObservationError::Unavailable),
            };
            baseline = baseline
                .checked_add(fixed + u64::from(column.nullable))
                .ok_or(ObservationError::InvalidMeasurement)?;
        }
        Ok(Self {
            baseline,
            variable_columns,
        })
    }

    pub(super) fn estimate(&self, batch: &RecordBatch) -> Result<u64, ObservationError> {
        macro_rules! content_bytes {
            ($array:expr) => {
                $array.iter().flatten().try_fold(0_u64, |total, value| {
                    total
                        .checked_add(value.len() as u64)
                        .ok_or(ObservationError::InvalidMeasurement)
                })
            };
        }
        let mut bytes = self
            .baseline
            .checked_mul(batch.num_rows() as u64)
            .ok_or(ObservationError::InvalidMeasurement)?;
        for index in &self.variable_columns {
            let array = batch
                .columns()
                .get(*index)
                .ok_or(ObservationError::InvalidMeasurement)?;
            let value = array.as_any();
            let content = if let Some(array) = value.downcast_ref::<BinaryArray>() {
                content_bytes!(array)
            } else if let Some(array) = value.downcast_ref::<StringArray>() {
                content_bytes!(array)
            } else if let Some(array) = value.downcast_ref::<LargeBinaryArray>() {
                content_bytes!(array)
            } else if let Some(array) = value.downcast_ref::<LargeStringArray>() {
                content_bytes!(array)
            } else {
                return Err(ObservationError::Unavailable);
            }?;
            bytes = bytes
                .checked_add(content)
                .ok_or(ObservationError::InvalidMeasurement)?;
        }
        Ok(bytes)
    }
}

#[cfg(test)]
#[path = "tests/row_size.rs"]
mod tests;
