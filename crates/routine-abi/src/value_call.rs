// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::mem::discriminant;

use arrow_array::RecordBatch;
use reifydb_codec::row::view::{Row, RowSlot};
use reifydb_core::value::{batch::batch, column::builder::ColumnBuilder};
use reifydb_value::{
	reifydb_assertions,
	value::{Value, value_type::ValueType},
};

use crate::{Function, Prepared, context::FunctionContext, error::RoutineError};

pub fn result_type(function: &dyn Function, input_types: &[ValueType]) -> ValueType {
	let args: Vec<(ValueType, bool)> = input_types
		.iter()
		.map(|value_type| (value_type.inner_type().clone(), value_type.is_option()))
		.collect();
	function.return_type_of(&args)
}

pub fn rows_batch(output: &[(String, ValueType)], rows: &[Row]) -> Result<RecordBatch, RoutineError> {
	let mut columns = Vec::with_capacity(output.len());
	for (index, (name, value_type)) in output.iter().enumerate() {
		let mut builder = ColumnBuilder::with_capacity(value_type.clone(), rows.len());
		for row in rows {
			builder.push_value(row.value(RowSlot::Overlay(index as u16)));
		}
		columns.push(builder.finish(name));
	}
	Ok(batch(columns)?)
}

pub fn call_value(
	function: &dyn Function,
	ctx: &mut FunctionContext<'_>,
	args: &[Value],
	prepared: Option<&Prepared>,
	declared: &ValueType,
) -> Result<Value, RoutineError> {
	if function.propagates_options() && args.iter().any(|value| matches!(value, Value::None { .. })) {
		return Ok(Value::none_of(declared.inner_type().clone()));
	}
	let value = function.execute_prepared_value(ctx, args, prepared)?;
	assert_declared(function, &value, declared);
	Ok(value)
}

#[cfg_attr(not(reifydb_assertions), allow(unused_variables))]
fn assert_declared(function: &dyn Function, value: &Value, declared: &ValueType) {
	reifydb_assertions! {
		let inner = declared.inner_type();
		if *inner != ValueType::Any {
			match value {
				Value::None { .. } => assert!(
					declared.is_option(),
					"routine {} answered a none, the plan declared {declared:?}",
					function.info().name
				),
				defined => assert_eq!(
					discriminant(&defined.get_type()),
					discriminant(inner),
					"routine {} answered {defined:?}, the plan declared {declared:?}",
					function.info().name
				),
			}
		}
	}
}
