// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

mod http;
mod ws;

use reifydb_routine_abi::value_call::collect_batch;
use arrow_array::RecordBatch;
use std::{collections::HashMap, sync::Arc};

use reifydb_client::{ColumnView, Frame, Params, Value, ValueType};

pub fn option(inner: ValueType) -> ValueType {
	ValueType::Option(Box::new(inner))
}

pub fn ordinal(value: Value) -> Params {
	Params::Ordinal(Arc::new(vec![value]))
}

pub fn named(value: Value) -> Params {
	Params::Named(Arc::new(HashMap::from([("v".to_string(), value)])))
}

pub fn named_as(name: &str, value: Value) -> Params {
	Params::Named(Arc::new(HashMap::from([(name.to_string(), value)])))
}

pub fn list_of_records(rows: Vec<Vec<(&str, Value)>>) -> Value {
	Value::List(
		rows.into_iter()
			.map(|fields| {
				Value::Record(
					fields.into_iter().map(|(name, value)| (name.to_string(), value)).collect(),
				)
			})
			.collect(),
	)
}

/// The echoed column must come back with the parameter's type, not just a value that
/// prints the same, so the type is asserted separately from the single row.
pub fn assert_echoed(frames: &[Frame], expected_type: ValueType, expected: Value) {
	assert_eq!(frames.len(), 1, "expected one frame, got {}", frames.len());
	let batch = &batch_from_frame(&frames[0]);
	let column =
		ColumnView::try_from((batch.column(0), batch.schema_ref().field(0))).expect("the first column reads");
	assert_eq!(column.field.name(), "v");
	assert_eq!(column.len(), 1);
	assert_eq!(column.get_type(), expected_type);
	assert_eq!(column.get_value(0), expected);
}

fn batch_from_frame(frame: &Frame) -> RecordBatch {
	collect_batch(&frame.layout, &frame.rows).unwrap()
}
