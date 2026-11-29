use super::*;
use arrow::array::{BooleanArray, Float32Array, Int16Array};
use arrow::datatypes::{DataType, Field, Schema};
use std::sync::Arc;
use transferia_core::SchemaColumn;

#[test]
fn estimate_uses_declared_wire_widths_nullable_tags_and_value_lengths() {
    let schema = DatasetSchema::new(vec![
        SchemaColumn::new("b".into(), DataType::Boolean, true).with_source_type("boolean"),
        SchemaColumn::new("i".into(), DataType::Int16, false).with_source_type("int16"),
        SchemaColumn::new("f".into(), DataType::Float32, false).with_source_type("float"),
        SchemaColumn::new("s".into(), DataType::Binary, true).with_source_type("string"),
        SchemaColumn::new("t".into(), DataType::Utf8, false).with_source_type("utf8"),
    ]);
    let batch = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("b", DataType::Boolean, true),
            Field::new("i", DataType::Int16, false),
            Field::new("f", DataType::Float32, false),
            Field::new("s", DataType::Binary, true),
            Field::new("t", DataType::Utf8, false),
        ])),
        vec![
            Arc::new(BooleanArray::from(vec![Some(true), None])),
            Arc::new(Int16Array::from(vec![1, 2])),
            Arc::new(Float32Array::from(vec![1.0, 2.0])),
            Arc::new(BinaryArray::from(vec![Some(b"abc".as_slice()), None])),
            Arc::new(StringArray::from(vec!["é", ""])),
        ],
    )
    .unwrap();
    // Each row: bool 1+nullable tag 1, int16 2, float-as-double 8,
    // String32 length prefix 4+nullable tag 1, required Utf8 prefix 4.
    // NULL retains the schema baseline; Utf8 counts bytes, not characters.
    assert_eq!(
        RowSizeEstimator::new(&schema)
            .unwrap()
            .estimate(&batch)
            .unwrap(),
        2 * 21 + 3 + 2
    );
}

#[test]
fn unsupported_source_type_is_not_replaced_with_arrow_memory_size() {
    let schema = DatasetSchema::new(vec![SchemaColumn::new(
        "value".into(),
        DataType::Int64,
        false,
    )]);
    assert!(matches!(
        RowSizeEstimator::new(&schema),
        Err(ObservationError::Unavailable)
    ));
}
