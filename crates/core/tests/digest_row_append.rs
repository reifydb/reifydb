// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use arrow_array::RecordBatch;
use reifydb_codec::row::{
	bytes::EncodedBytes,
	shape::{RowFamily, RowShape, RowShapeField},
};
use reifydb_core::value::batch::encoded::from_encoded_bytes;
use reifydb_value::value::{
	Value, column_view::ColumnView, digest::Digest, row_number::RowNumber, value_type::ValueType,
};

const ACCURACY: u32 = 10_000;

fn digest_type(inner: ValueType, accuracy: u32) -> ValueType {
	ValueType::Digest {
		inner: Box::new(inner),
		accuracy,
	}
}

fn digest_value(inner: ValueType, accuracy: u32, values: &[i32]) -> Value {
	let mut digest = Digest::new(inner, accuracy).unwrap();
	for value in values {
		digest.add_value(&Value::Int32(*value)).unwrap();
	}
	Value::Digest(Box::new(digest))
}

fn shape_of(fields: &[(&str, ValueType)]) -> RowShape {
	RowShape::new(
		RowFamily::Table,
		fields.iter().map(|(name, ty)| RowShapeField::unconstrained(*name, ty.clone())).collect(),
	)
}

fn encode_rows(shape: &RowShape, rows: &[Vec<Value>]) -> Vec<EncodedBytes> {
	rows.iter()
		.map(|values| {
			let mut row = shape.allocate_table();
			shape.set_values(&mut row, values);
			EncodedBytes::from(row.freeze())
		})
		.collect()
}

fn column(columns: &RecordBatch, index: usize) -> ColumnView<'_> {
	ColumnView::try_from((columns.column(index), columns.schema_ref().field(index))).unwrap()
}

#[test]
fn a_scan_decode_of_digest_rows_keeps_the_digest_type_under_the_option() {
	// A scan that decoded a digest column as another type would lose the accuracy the merge relies on.
	let ty = digest_type(ValueType::Int32, ACCURACY);
	let shape = shape_of(&[("d", ty.clone())]);
	let rows = vec![vec![digest_value(ValueType::Int32, ACCURACY, &[1, 2, 3])], vec![Value::none_of(ty.clone())]];
	let encoded = encode_rows(&shape, &rows);

	let scanned = from_encoded_bytes(&shape, &[RowNumber(1), RowNumber(2)], &encoded).unwrap();
	assert_eq!(column(&scanned, 0).get_type(), ValueType::Option(Box::new(ty.clone())));
	assert_eq!(column(&scanned, 0).get_value(0), rows[0][0]);
	assert!(matches!(column(&scanned, 0).get_value(1), Value::None { .. }));
}
