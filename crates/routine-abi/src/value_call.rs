// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::mem::discriminant;

use arrow_array::{ArrayRef, RecordBatch};
use arrow_schema::FieldRef;
use reifydb_codec::row::view::{Row, RowOverlayIndex, RowSlot};
use reifydb_core::value::{
	batch::batch,
	column::{builder::ColumnBuilder, factory::none},
};
use reifydb_value::{
	reifydb_assertions,
	value::{
		Value,
		system_columns::{SystemColumn, with_system_column},
		value_type::ValueType,
	},
};

use crate::{Function, Prepared, Procedure, context::FunctionContext, error::RoutineError, output::ProcedureOutput};

pub fn result_type(function: &dyn Function, input_types: &[ValueType]) -> ValueType {
	let args: Vec<(ValueType, bool)> = input_types
		.iter()
		.map(|value_type| (value_type.inner_type().clone(), value_type.is_option()))
		.collect();
	function.return_type_of(&args)
}

pub fn rows_batch(output: &[(String, ValueType)], rows: &[Row]) -> Result<RecordBatch, RoutineError> {
	overlay_batch(output.iter().enumerate(), rows)
}

pub fn procedure_batch(procedure: &dyn Procedure, output: ProcedureOutput) -> Result<RecordBatch, RoutineError> {
	assert_declared_columns(procedure, &output)?;
	let row_numbers = output.columns.iter().position(|(name, _)| name == SystemColumn::RowNumbers.name());
	let user = output.columns.iter().enumerate().filter(|(index, _)| Some(*index) != row_numbers);
	let batch = overlay_batch(user, &output.rows)?;
	match row_numbers {
		Some(index) => {
			let (_, array) = overlay_column(index, &output.columns[index], &output.rows)?;
			Ok(with_system_column(batch, SystemColumn::RowNumbers, array)?)
		}
		None => Ok(batch),
	}
}

fn overlay_batch<'c>(
	columns: impl Iterator<Item = (usize, &'c (String, ValueType))>,
	rows: &[Row],
) -> Result<RecordBatch, RoutineError> {
	let columns = columns
		.map(|(index, column)| overlay_column(index, column, rows))
		.collect::<Result<Vec<_>, RoutineError>>()?;
	Ok(batch(columns)?)
}

fn overlay_column(
	index: usize,
	(name, value_type): &(String, ValueType),
	rows: &[Row],
) -> Result<(FieldRef, ArrayRef), RoutineError> {
	let slot = RowSlot::Overlay(RowOverlayIndex::try_from(index)?);
	let is_untyped_none = *value_type.inner_type() == ValueType::Any
		&& rows.iter().all(|row| matches!(row.value(slot), Value::None { .. }));
	if is_untyped_none {
		return Ok(none(name, rows.len()));
	}
	let mut builder = ColumnBuilder::with_capacity(value_type.clone(), rows.len());
	for row in rows {
		builder.push_value(row.value(slot));
	}
	Ok(builder.finish(name))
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
	let value = function.execute_prepared(ctx, args, prepared)?;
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

#[cfg_attr(not(reifydb_assertions), allow(unused_variables))]
fn assert_declared_columns(procedure: &dyn Procedure, output: &ProcedureOutput) -> Result<(), RoutineError> {
	reifydb_assertions! {
		if let Some(declared) = procedure.output() {
			let name = &procedure.info().name;
			let answered_names: Vec<&str> = output.columns.iter().map(|(column, _)| column.as_str()).collect();
			let declared_names: Vec<&str> = declared.iter().map(|(column, _)| column.as_str()).collect();
			assert_eq!(
				answered_names, declared_names,
				"procedure {name} answered columns {answered_names:?}, it declared {declared_names:?}"
			);
			for (index, ((column, answered), (_, declared))) in output.columns.iter().zip(&declared).enumerate() {
				let inner = declared.inner_type();
				if *inner == ValueType::Any {
					continue;
				}
				assert_eq!(
					discriminant(answered.inner_type()),
					discriminant(inner),
					"procedure {name} answered column {column} as {answered:?}, it declared {declared:?}"
				);
				let slot = RowSlot::Overlay(RowOverlayIndex::try_from(index)?);
				let answered_none = output.rows.iter().any(|row| matches!(row.value(slot), Value::None { .. }));
				assert!(
					!answered_none || declared.is_option(),
					"procedure {name} answered a none in column {column}, it declared {declared:?}"
				);
			}
		}
	}
	Ok(())
}
