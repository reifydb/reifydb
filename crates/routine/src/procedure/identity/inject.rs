// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::LazyLock;

use reifydb_routine_abi::{
	Procedure, Routine, RoutineInfo,
	context::ProcedureContext,
	error::{ArgumentType, RoutineError},
	output::ProcedureOutput,
};
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::{
	fragment::Fragment,
	params::Params,
	value::{
		Value,
		value_type::{ValueType, type_spec::TypeSpec},
	},
};

use crate::procedure::{named_columns, single_row_output};

static INFO: LazyLock<RoutineInfo> = LazyLock::new(|| RoutineInfo::new("identity::inject"));

pub struct IdentityInject;

impl Default for IdentityInject {
	fn default() -> Self {
		Self::new()
	}
}

impl IdentityInject {
	pub fn new() -> Self {
		Self
	}
}

impl Procedure for IdentityInject {
	fn output(&self) -> Option<Vec<(String, TypeSpec)>> {
		Some(named_columns(&[("identity_id", TypeSpec::bare(ValueType::IdentityId))]))
	}
}

impl<'a, 'tx> Routine<ProcedureContext<'a, 'tx>> for IdentityInject {
	fn info(&self) -> &RoutineInfo {
		&INFO
	}

	fn return_type(&self, _input_types: &[ValueType]) -> ValueType {
		ValueType::IdentityId
	}

	fn execute(
		&self,
		ctx: &mut ProcedureContext<'a, 'tx>,
		_args: &[Value],
	) -> Result<ProcedureOutput, RoutineError> {
		if !matches!(ctx.tx, Transaction::Test(..)) {
			return Err(RoutineError::ProcedureExecutionFailed {
				procedure: Fragment::internal("identity::inject"),
				reason: "must run in a test transaction".to_string(),
			});
		}

		let identity_id = match ctx.params {
			Params::Ordinal(args) if args.len() == 1 => match &args[0] {
				Value::IdentityId(id) => *id,
				other => {
					return Err(RoutineError::ProcedureInvalidArgumentType {
						procedure: Fragment::internal("identity::inject"),
						argument_index: 0,
						expected: vec![ValueType::IdentityId],
						actual: ArgumentType::of(other),
					});
				}
			},
			Params::Ordinal(args) => {
				return Err(RoutineError::ProcedureArityMismatch {
					procedure: Fragment::internal("identity::inject"),
					expected: 1,
					actual: args.len(),
				});
			}
			_ => {
				return Err(RoutineError::ProcedureArityMismatch {
					procedure: Fragment::internal("identity::inject"),
					expected: 1,
					actual: 0,
				});
			}
		};

		Ok(single_row_output([("identity_id", Value::IdentityId(identity_id))]))
	}
}
