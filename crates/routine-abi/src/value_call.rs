// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#[cfg(reifydb_assertions)]
use std::mem::discriminant;

use reifydb_codec::row::{
	layout::RowLayout,
	view::{Row, RowOverlayIndex, RowSlot},
};
use reifydb_value::{
	error::ValueError,
	reifydb_assertions,
	value::{Value, value_type::ValueType},
};

use crate::{Function, Prepared, Procedure, context::FunctionContext, error::RoutineError, output::ProcedureOutput};

pub fn result_type(function: &dyn Function, input_types: &[ValueType]) -> ValueType {
	let args: Vec<(ValueType, bool)> = input_types
		.iter()
		.map(|value_type| (value_type.inner_type().clone(), value_type.is_option()))
		.collect();
	function.return_type_of(&args)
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
pub fn assert_declared_columns(procedure: &dyn Procedure, output: &ProcedureOutput) -> Result<(), RoutineError> {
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

pub fn border_layout(layout: &RowLayout) -> Result<RowLayout, ValueError> {
	RowLayout::overlay(layout.columns().iter().map(|column| (column.name.clone(), column.field_type.clone())))
}

pub fn rows_layout(layout: &RowLayout, rows: &[Row]) -> Result<RowLayout, ValueError> {
	let bare = rows.first().is_some_and(|row| row.bases().is_empty());
	let slotted = layout.columns().iter().any(|column| !matches!(column.slot, RowSlot::Overlay(_)));
	match bare && slotted {
		true => border_layout(layout),
		false => Ok(layout.clone()),
	}
}

pub fn storage_value(value: Value) -> Value {
	match value {
		Value::Enum(variant) => Value::Utf8(variant.variant),
		other => other,
	}
}
