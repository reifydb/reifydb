// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::LazyLock;

use reifydb_codec::row::{
	layout::{LayoutColumn, RowLayout},
	view::Row,
};
use reifydb_core::interface::catalog::{
	ephemeral_subscription::EphemeralSubscriptionInspectorRef, id::ephemeral_subscription::EphemeralSubscriptionId,
};
use reifydb_routine_abi::{
	Procedure, Routine, RoutineInfo, context::ProcedureContext, error::RoutineError, output::ProcedureOutput,
};
use reifydb_value::{
	fragment::Fragment,
	params::Params,
	value::{Value, value_type::ValueType},
};

static INFO: LazyLock<RoutineInfo> = LazyLock::new(|| RoutineInfo::new("subscription::ephemeral::inspect"));

pub struct InspectEphemeralSubscription;

impl Default for InspectEphemeralSubscription {
	fn default() -> Self {
		Self::new()
	}
}

impl InspectEphemeralSubscription {
	pub fn new() -> Self {
		Self
	}
}

impl Procedure for InspectEphemeralSubscription {
	fn output(&self) -> Option<Vec<(String, ValueType)>> {
		None
	}
}

impl<'a, 'tx> Routine<ProcedureContext<'a, 'tx>> for InspectEphemeralSubscription {
	fn info(&self) -> &RoutineInfo {
		&INFO
	}

	fn return_type(&self, _input_types: &[ValueType]) -> ValueType {
		ValueType::Any
	}

	fn execute(
		&self,
		ctx: &mut ProcedureContext<'a, 'tx>,
		_args: &[Value],
	) -> Result<ProcedureOutput, RoutineError> {
		let ephemeral_subscription_id_value = match ctx.params {
			Params::Ordinal(args) if args.len() == 1 => match &args[0] {
				Value::Uint64(id) => *id,
				Value::Utf8(s) => {
					s.parse::<u64>().map_err(|_| RoutineError::ProcedureExecutionFailed {
						procedure: Fragment::internal("subscription::ephemeral::inspect"),
						reason: "Invalid ephemeral_subscription_id format".to_string(),
					})?
				}
				_ => {
					return Err(RoutineError::ProcedureExecutionFailed {
						procedure: Fragment::internal("subscription::ephemeral::inspect"),
						reason: "ephemeral_subscription_id must be of type u64 or utf8"
							.to_string(),
					});
				}
			},
			_ => {
				return Err(RoutineError::ProcedureArityMismatch {
					procedure: Fragment::internal("subscription::ephemeral::inspect"),
					expected: 1,
					actual: match ctx.params {
						Params::Ordinal(args) => args.len(),
						_ => 0,
					},
				});
			}
		};

		let ephemeral_subscription_id = EphemeralSubscriptionId(ephemeral_subscription_id_value);

		let inspector =
			ctx.ioc.resolve::<EphemeralSubscriptionInspectorRef>()
				.expect("EphemeralSubscriptionInspector not registered in IoC");

		match inspector.inspect(ephemeral_subscription_id)? {
			Some((layout, rows)) => Ok(inspected_output(&layout, rows)),
			None => Ok(ProcedureOutput::empty()),
		}
	}
}

fn inspected_output(layout: &RowLayout, rows: Vec<Row>) -> ProcedureOutput {
	let columns = layout.columns().iter().map(|column| (column.name.clone(), output_type(column, &rows))).collect();
	ProcedureOutput {
		columns,
		rows,
	}
}

fn output_type(column: &LayoutColumn, rows: &[Row]) -> ValueType {
	let declared = column.field_type.value_type.clone().unwrap_or(ValueType::Any);
	let values: Vec<Value> = rows.iter().map(|row| row.value(column.slot)).collect();
	let defined = match *declared.inner_type() == ValueType::Any {
		true => values
			.iter()
			.find(|value| !matches!(value, Value::None { .. }))
			.map_or(ValueType::Any, Value::get_type),
		false => declared.inner_type().clone(),
	};
	let optional = declared.is_option() || values.iter().any(|value| matches!(value, Value::None { .. }));
	match optional {
		true => ValueType::Option(Box::new(defined)),
		false => defined,
	}
}
