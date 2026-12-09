// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::LazyLock;

use arrow_array::{ArrayRef, RecordBatch};
use arrow_schema::FieldRef;
use reifydb_core::{
	interface::catalog::{
		ephemeral_subscription::EphemeralSubscriptionInspectorRef,
		id::ephemeral_subscription::EphemeralSubscriptionId,
	},
	value::batch::empty_batch,
};
use reifydb_routine_abi::{Routine, RoutineInfo, context::ProcedureContext, error::RoutineError};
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
		_args: &[(FieldRef, ArrayRef)],
	) -> Result<RecordBatch, RoutineError> {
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
			Some(columns) => Ok(columns),
			None => Ok(empty_batch()),
		}
	}
}
