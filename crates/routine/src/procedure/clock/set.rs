// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::LazyLock;

use reifydb_routine_abi::{
	Procedure, Routine, RoutineInfo,
	context::ProcedureContext,
	error::{ArgumentType, RoutineError},
	output::ProcedureOutput,
};
use reifydb_runtime::context::clock::{Clock, MockClock};
use reifydb_value::{
	fragment::Fragment,
	params::Params,
	value::{
		Value,
		datetime::DateTime,
		value_type::{ValueType, type_spec::TypeSpec},
	},
};

use crate::procedure::{clock::NANOS_PER_MILLI, named_columns, single_row_output};

const EXPECTED_SET_TYPES: &[ValueType] = &[
	ValueType::DateTime,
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

static INFO: LazyLock<RoutineInfo> = LazyLock::new(|| RoutineInfo::new("clock::set"));

pub struct ClockSetProcedure;

impl Default for ClockSetProcedure {
	fn default() -> Self {
		Self::new()
	}
}

impl ClockSetProcedure {
	pub fn new() -> Self {
		Self
	}
}

impl Procedure for ClockSetProcedure {
	fn output(&self) -> Option<Vec<(String, TypeSpec)>> {
		Some(named_columns(&[("clock", TypeSpec::bare(ValueType::DateTime))]))
	}
}

impl<'a, 'tx> Routine<ProcedureContext<'a, 'tx>> for ClockSetProcedure {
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
					procedure: Fragment::internal("clock::set"),
					expected: 1,
					actual: args.len(),
				});
			}
			_ => {
				return Err(RoutineError::ProcedureArityMismatch {
					procedure: Fragment::internal("clock::set"),
					expected: 1,
					actual: 0,
				});
			}
		};

		match &ctx.runtime_context.clock {
			Clock::Mock(mock) => {
				match arg {
					Value::DateTime(dt) => {
						move_clock(mock, "clock::set", i128::from(dt.to_nanos()))?
					}
					Value::Duration(dur) => {
						let target = DateTime::default().add_duration(dur)?;
						move_clock(mock, "clock::set", i128::from(target.to_nanos()))?;
					}
					other => {
						let millis = extract_millis(other).ok_or_else(|| {
							RoutineError::ProcedureInvalidArgumentType {
								procedure: Fragment::internal("clock::set"),
								argument_index: 0,
								expected: EXPECTED_SET_TYPES.to_vec(),
								actual: ArgumentType::of(other),
							}
						})?;
						move_clock(mock, "clock::set", millis.saturating_mul(NANOS_PER_MILLI))?;
					}
				}
				let dt = mock.now();
				Ok(single_row_output([("clock", Value::DateTime(dt))]))
			}
			Clock::Real => Err(RoutineError::ProcedureExecutionFailed {
				procedure: Fragment::internal("clock::set"),
				reason: "clock::set can only be used with a mock clock".to_string(),
			}),
		}
	}
}

pub(crate) fn move_clock(clock: &MockClock, procedure: &str, nanos: i128) -> Result<(), RoutineError> {
	let refused = |reason: &str| RoutineError::ProcedureExecutionFailed {
		procedure: Fragment::internal(procedure),
		reason: reason.to_string(),
	};
	if nanos < 0 {
		return Err(refused("clock cannot be set before Unix epoch"));
	}
	let nanos = i64::try_from(nanos).map_err(|_| refused("clock cannot be set after 2262-04-11"))?;
	clock.set_nanos(nanos.unsigned_abs());
	Ok(())
}

pub(crate) fn extract_millis(value: &Value) -> Option<i128> {
	match value {
		Value::Int8(v) => Some(i128::from(*v)),
		Value::Int16(v) => Some(i128::from(*v)),
		Value::Int32(v) => Some(i128::from(*v)),
		Value::Int64(v) => Some(i128::from(*v)),
		Value::Int128(v) => Some(*v),
		Value::Uint8(v) => Some(i128::from(*v)),
		Value::Uint16(v) => Some(i128::from(*v)),
		Value::Uint32(v) => Some(i128::from(*v)),
		Value::Uint64(v) => Some(i128::from(*v)),
		Value::Uint128(v) => Some(i128::try_from(*v).unwrap_or(i128::MAX)),
		_ => None,
	}
}
