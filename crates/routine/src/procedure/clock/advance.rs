// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::LazyLock;

use reifydb_routine_abi::{
	Procedure, Routine, RoutineInfo,
	context::ProcedureContext,
	error::{ArgumentType, RoutineError},
	output::ProcedureOutput,
};
use reifydb_runtime::context::clock::Clock;
use reifydb_value::{
	fragment::Fragment,
	params::Params,
	value::{
		Value,
		value_type::{ValueType, type_spec::TypeSpec},
	},
};

use crate::procedure::{
	clock::{
		NANOS_PER_MILLI,
		set::{extract_millis, move_clock},
	},
	named_columns, single_row_output,
};

const EXPECTED_ADVANCE_TYPES: &[ValueType] = &[
	ValueType::Duration,
	ValueType::Int8,
	ValueType::Int16,
	ValueType::Int32,
	ValueType::Int64,
	ValueType::Int128,
	ValueType::Uint8,
	ValueType::Uint16,
	ValueType::Uint32,
	ValueType::Uint64,
	ValueType::Uint128,
];

static INFO: LazyLock<RoutineInfo> = LazyLock::new(|| RoutineInfo::new("clock::advance"));

pub struct ClockAdvanceProcedure;

impl Default for ClockAdvanceProcedure {
	fn default() -> Self {
		Self::new()
	}
}

impl ClockAdvanceProcedure {
	pub fn new() -> Self {
		Self
	}
}

impl Procedure for ClockAdvanceProcedure {
	fn output(&self) -> Option<Vec<(String, TypeSpec)>> {
		Some(named_columns(&[("clock", TypeSpec::bare(ValueType::DateTime))]))
	}
}

impl<'a, 'tx> Routine<ProcedureContext<'a, 'tx>> for ClockAdvanceProcedure {
	fn info(&self) -> &RoutineInfo {
		&INFO
	}

	fn return_type(&self, _input_types: &[ValueType]) -> ValueType {
		ValueType::DateTime
	}

	fn execute(
		&self,
		ctx: &mut ProcedureContext<'a, 'tx>,
		_args: &[Value],
	) -> Result<ProcedureOutput, RoutineError> {
		let arg = match ctx.params {
			Params::Ordinal(args) if args.len() == 1 => &args[0],
			Params::Ordinal(args) => {
				return Err(RoutineError::ProcedureArityMismatch {
					procedure: Fragment::internal("clock::advance"),
					expected: 1,
					actual: args.len(),
				});
			}
			_ => {
				return Err(RoutineError::ProcedureArityMismatch {
					procedure: Fragment::internal("clock::advance"),
					expected: 1,
					actual: 0,
				});
			}
		};

		match &ctx.runtime_context.clock {
			Clock::Mock(mock) => {
				let now = mock.now();
				let target = match arg {
					Value::Duration(dur) => i128::from(now.add_duration(dur)?.to_nanos()),
					other => {
						let millis = extract_millis(other).ok_or_else(|| {
							RoutineError::ProcedureInvalidArgumentType {
								procedure: Fragment::internal("clock::advance"),
								argument_index: 0,
								expected: EXPECTED_ADVANCE_TYPES.to_vec(),
								actual: ArgumentType::of(other),
							}
						})?;
						millis.saturating_mul(NANOS_PER_MILLI)
							.saturating_add(i128::from(now.to_nanos()))
					}
				};
				move_clock(mock, "clock::advance", target)?;
				let dt = mock.now();
				Ok(single_row_output([("clock", Value::DateTime(dt))]))
			}
			Clock::Real => Err(RoutineError::ProcedureExecutionFailed {
				procedure: Fragment::internal("clock::advance"),
				reason: "clock::advance can only be used with a mock clock".to_string(),
			}),
		}
	}
}
