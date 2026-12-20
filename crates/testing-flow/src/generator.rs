// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::shape::{RowFamily, RowShape, RowShapeField};
use reifydb_core::interface::change::Change;
use reifydb_testing_chaos::operator::event::Row;
use reifydb_testing_sdk::builders::{TestChangeBuilder, TestRowBuilder};
use reifydb_value::value::{Value, datetime::DateTime, row_number::RowNumber, value_type::ValueType};

pub fn shape() -> RowShape {
	RowShape::new(
		RowFamily::Table,
		vec![
			RowShapeField::of("g".to_string(), ValueType::Int32),
			RowShapeField::of("v".to_string(), ValueType::Int64),
		],
	)
}

pub fn row(number: RowNumber, group: i32, value: i64, at: DateTime) -> Row {
	TestRowBuilder::new(number, at)
		.with_shape(shape())
		.with_values(vec![Value::Int32(group), Value::Int64(value)])
		.build()
}

pub fn insert(rows: Vec<Row>) -> Change {
	let mut builder = TestChangeBuilder::new();
	for row in rows {
		builder = builder.insert(row);
	}
	builder.build()
}

pub fn remove(rows: Vec<Row>) -> Change {
	let mut builder = TestChangeBuilder::new();
	for row in rows {
		builder = builder.remove(row);
	}
	builder.build()
}

pub fn update(pairs: Vec<(Row, Row)>) -> Change {
	let mut builder = TestChangeBuilder::new();
	for (pre, post) in pairs {
		builder = builder.update(pre, post);
	}
	builder.build()
}
