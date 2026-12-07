// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::str::FromStr;

use arrow_array::ArrayRef;
use arrow_buffer::{BooleanBuffer, NullBuffer};
use arrow_schema::FieldRef;
use reifydb_value::value::{
	Value,
	column_view::{ColumnView, ViewData},
	constraint::{precision::Precision, scale::Scale},
	decimal::Decimal,
	value_type::ValueType,
};

use super::*;
use crate::value::column::{factory, nulls::with_nulls};

fn concat(parts: &[(FieldRef, ArrayRef)]) -> (FieldRef, ArrayRef) {
	let (first, rest) = parts.split_first().unwrap();
	let mut builder = ColumnBuilder::from_view(&ColumnView::try_from(first).unwrap());
	for part in rest {
		builder.extend(&ColumnView::try_from(part).unwrap()).unwrap();
	}
	builder.finish("c")
}

#[test]
fn concat_keeps_a_nullable_column_nullable_across_chunks() {
	let first = with_nulls(factory::int32("c", [1, 2]), NullBuffer::new_valid(2)).unwrap();
	let second = factory::int32("c", [3, 4]);

	let joined = concat(&[first, second]);
	let joined = ColumnView::try_from(&joined).unwrap();

	assert_eq!(joined.len(), 4);
	assert!(joined.is_nullable());
	assert_eq!(joined.get_type(), ValueType::Option(Box::new(ValueType::Int32)));
	assert_eq!(joined.get_value(3), Value::Int32(4));
}

#[test]
fn concat_carries_the_none_rows_of_every_chunk() {
	let first = masked(factory::int32("c", [1, 0]), BooleanBuffer::from(vec![true, false]));
	let second = masked(factory::int32("c", [0, 4]), BooleanBuffer::from(vec![false, true]));

	let joined = concat(&[first, second]);
	let joined = ColumnView::try_from(&joined).unwrap();

	assert_eq!(joined.get_value(0), Value::Int32(1));
	assert_eq!(joined.get_value(1), Value::none_of(ValueType::Int32));
	assert_eq!(joined.get_value(2), Value::none_of(ValueType::Int32));
	assert_eq!(joined.get_value(3), Value::Int32(4));
}

#[test]
fn concat_keeps_the_decimal_precision_and_scale() {
	let first = factory::decimal("c", Precision::new(9), Scale::new(2), [Decimal::from_str("1.25").unwrap()]);
	let second = factory::decimal("c", Precision::new(9), Scale::new(2), [Decimal::from_str("2.50").unwrap()]);

	let joined = concat(&[first, second]);
	let joined = ColumnView::try_from(&joined).unwrap();

	let ViewData::Decimal(array) = &joined.data else {
		panic!("expected a decimal column");
	};
	assert_eq!(array.precision(), Precision::new(9));
	assert_eq!(array.scale(), Scale::new(2));
	assert_eq!(joined.len(), 2);
}

fn masked(column: (FieldRef, ArrayRef), bitvec: impl Into<BooleanBuffer>) -> (FieldRef, ArrayRef) {
	let bitvec = bitvec.into();
	match bitvec.has_false() {
		true => with_nulls(column, NullBuffer::new(bitvec)).unwrap(),
		false => column,
	}
}
