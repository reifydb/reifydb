// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::LazyLock;

use reifydb_model::interface::catalog::queue::AttemptOutcome;
use reifydb_routine_abi::{
	Procedure, Routine, RoutineInfo, context::ProcedureContext, error::RoutineError, output::ProcedureOutput,
};
use reifydb_value::value::{
	Value,
	value_type::{ValueType, type_spec::TypeSpec},
};
use tracing::{field::Empty, instrument};

use crate::procedure::{
	identity::set_attribute::extract_args,
	queue::{
		ack::{optional_utf8_arg, outcome_columns, record_outcome},
		require_command_transaction, utf8_arg,
	},
};

const PROCEDURE: &str = "queue::kill";

static INFO: LazyLock<RoutineInfo> = LazyLock::new(|| RoutineInfo::new("queue::kill"));

pub struct QueueKill;

impl Default for QueueKill {
	fn default() -> Self {
		Self::new()
	}
}

impl QueueKill {
	pub fn new() -> Self {
		Self
	}
}

impl Procedure for QueueKill {
	fn output(&self) -> Option<Vec<(String, TypeSpec)>> {
		Some(outcome_columns())
	}
}

impl<'a, 'tx> Routine<ProcedureContext<'a, 'tx>> for QueueKill {
	fn info(&self) -> &RoutineInfo {
		&INFO
	}

	fn return_type(&self, _input_types: &[ValueType]) -> ValueType {
		ValueType::Any
	}

	#[instrument(name = "queue::kill", level = "debug", skip_all, fields(status = Empty))]
	fn execute(
		&self,
		ctx: &mut ProcedureContext<'a, 'tx>,
		_args: &[Value],
	) -> Result<ProcedureOutput, RoutineError> {
		require_command_transaction(PROCEDURE, ctx.tx)?;

		let args = extract_args(PROCEDURE, ctx.params, 2)?;
		let raw_token = utf8_arg(PROCEDURE, &args[0], 0)?;
		let response = optional_utf8_arg(PROCEDURE, &args[1], 1)?;

		record_outcome(PROCEDURE, AttemptOutcome::Dead, ctx, &raw_token, response)
	}
}
