// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::LazyLock;

use arrow_array::RecordBatch;
use reifydb_core::interface::catalog::{id::subscription::SubscriptionId, subscription::SubscriptionInspectorRef};
use reifydb_routine_abi::{
	Procedure, Routine, RoutineInfo, context::ProcedureContext, error::RoutineError, output::ProcedureOutput,
};
use reifydb_value::{
	error::ValueError,
	fragment::Fragment,
	params::Params,
	value::{Value, column_view::ColumnView, value_type::ValueType},
};

use crate::procedure::overlay_row;

static INFO: LazyLock<RoutineInfo> = LazyLock::new(|| RoutineInfo::new("subscription::inspect"));

pub struct InspectSubscription;

impl Default for InspectSubscription {
	fn default() -> Self {
		Self::new()
	}
}

impl InspectSubscription {
	pub fn new() -> Self {
		Self
	}
}

impl Procedure for InspectSubscription {
	fn output(&self) -> Option<Vec<(String, ValueType)>> {
		None
	}
}

impl<'a, 'tx> Routine<ProcedureContext<'a, 'tx>> for InspectSubscription {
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
		let subscription_id_value = match ctx.params {
			Params::Ordinal(args) if args.len() == 1 => match &args[0] {
				Value::Uint64(id) => *id,
				Value::Utf8(s) => {
					s.parse::<u64>().map_err(|_| RoutineError::ProcedureExecutionFailed {
						procedure: Fragment::internal("subscription::inspect"),
						reason: "Invalid subscription_id format".to_string(),
					})?
				}
				_ => {
					return Err(RoutineError::ProcedureExecutionFailed {
						procedure: Fragment::internal("subscription::inspect"),
						reason: "subscription_id must be of type u64 or utf8".to_string(),
					});
				}
			},
			_ => {
				return Err(RoutineError::ProcedureArityMismatch {
					procedure: Fragment::internal("subscription::inspect"),
					expected: 1,
					actual: match ctx.params {
						Params::Ordinal(args) => args.len(),
						_ => 0,
					},
				});
			}
		};

		let subscription_id = SubscriptionId(subscription_id_value);

		let inspector =
			ctx.ioc.resolve::<SubscriptionInspectorRef>()
				.expect("SubscriptionInspector not registered in IoC");

		match inspector.inspect(subscription_id)? {
			Some(columns) => Ok(inspected_output(&columns)?),
			None => Ok(ProcedureOutput::empty()),
		}
	}
}

fn inspected_output(batch: &RecordBatch) -> Result<ProcedureOutput, ValueError> {
	let views = batch
		.schema_ref()
		.fields()
		.iter()
		.zip(batch.columns())
		.map(|(field, array)| ColumnView::try_from((array, field.as_ref())))
		.collect::<Result<Vec<_>, _>>()?;
	let columns = batch
		.schema_ref()
		.fields()
		.iter()
		.zip(&views)
		.map(|(field, view)| (field.name().to_string(), view.get_type()))
		.collect();
	let rows = (0..batch.num_rows()).map(|row| overlay_row(views.iter().map(|view| view.get_value(row)))).collect();
	Ok(ProcedureOutput {
		columns,
		rows,
	})
}
