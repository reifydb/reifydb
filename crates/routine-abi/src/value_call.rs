// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#[cfg(reifydb_assertions)]
use std::mem::discriminant;

#[cfg(reifydb_assertions)]
use reifydb_codec::row::view::RowOverlayIndex;
use reifydb_codec::row::{
	layout::RowLayout,
	view::{Row, RowSlot},
};
#[cfg(reifydb_assertions)]
use reifydb_value::value::value_type::ValueType;
use reifydb_value::{
	error::ValueError,
	reifydb_assertions,
	value::{Value, value_type::type_spec::TypeSpec},
};

use crate::{Function, Prepared, Procedure, context::FunctionContext, error::RoutineError, output::ProcedureOutput};

pub fn result_type(function: &dyn Function, input_types: &[TypeSpec]) -> TypeSpec {
	function.return_type_of(input_types)
}

pub fn call_value(
	function: &dyn Function,
	ctx: &mut FunctionContext<'_>,
	args: &[Value],
	prepared: Option<&Prepared>,
	declared: &TypeSpec,
) -> Result<Value, RoutineError> {
	if function.propagates_options() && args.iter().any(|value| matches!(value, Value::None { .. })) {
		return Ok(Value::none_of(declared.value_type.clone()));
	}
	let value = function.execute_prepared(ctx, args, prepared)?;
	assert_declared(function, &value, declared);
	Ok(value)
}

#[cfg_attr(not(reifydb_assertions), allow(unused_variables))]
fn assert_declared(function: &dyn Function, value: &Value, declared: &TypeSpec) {
	reifydb_assertions! {
		let inner = &declared.value_type;
		if *inner != ValueType::Any {
			match value {
				Value::None { .. } => assert!(
					declared.optional,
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
				let inner = &declared.value_type;
				if *inner == ValueType::Any {
					continue;
				}
				assert_eq!(
					discriminant(&answered.value_type),
					discriminant(inner),
					"procedure {name} answered column {column} as {answered:?}, it declared {declared:?}"
				);
				let slot = RowSlot::Overlay(RowOverlayIndex::try_from(index)?);
				let answered_none = output.rows.iter().any(|row| matches!(row.value(slot), Value::None { .. }));
				assert!(
					!answered_none || declared.optional,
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
		Value::Enum(variant, _) => Value::Utf8(variant.variant),
		other => other,
	}
}
