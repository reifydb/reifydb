// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_routine_abi::{
	Arity, Function, FunctionKind, Routine, RoutineInfo, context::FunctionContext, error::RoutineError,
};
use reifydb_value::{
	fragment::Fragment,
	value::{
		Value,
		date::Date,
		value_type::{ValueType, type_spec::TypeSpec},
	},
};

pub struct DateTimeWeek {
	info: RoutineInfo,
}

impl Default for DateTimeWeek {
	fn default() -> Self {
		Self::new()
	}
}

impl DateTimeWeek {
	pub fn new() -> Self {
		Self {
			info: RoutineInfo::new("datetime::week"),
		}
	}
}

fn iso_week_number(date: &Date) -> Result<i32, RoutineError> {
	let days = date.to_days_since_epoch();

	let dow = ((days % 7 + 3) % 7 + 7) % 7 + 1;

	let thursday = days + (4 - dow);

	let thursday_year = {
		let d = Date::from_days_since_epoch(thursday).ok_or_else(|| RoutineError::FunctionExecutionFailed {
			function: Fragment::internal("datetime::week"),
			reason: "failed to compute date from days since epoch".to_string(),
		})?;
		d.year()
	};
	let jan1 = Date::new(thursday_year, 1, 1).ok_or_else(|| RoutineError::FunctionExecutionFailed {
		function: Fragment::internal("datetime::week"),
		reason: "failed to construct Jan 1 date".to_string(),
	})?;
	let jan1_days = jan1.to_days_since_epoch();

	Ok((thursday - jan1_days) / 7 + 1)
}

impl<'a> Routine<FunctionContext<'a>> for DateTimeWeek {
	fn info(&self) -> &RoutineInfo {
		&self.info
	}

	fn return_type(&self, _input_types: &[ValueType]) -> ValueType {
		ValueType::Int32
	}

	fn execute(&self, ctx: &mut FunctionContext<'a>, args: &[Value]) -> Result<Value, RoutineError> {
		match &args[0] {
			Value::DateTime(dt) => Ok(Value::Int32(iso_week_number(&dt.date())?)),
			other => Err(RoutineError::FunctionInvalidArgumentType {
				function: ctx.fragment.clone(),
				argument_index: 0,
				expected: vec![ValueType::DateTime],
				actual: TypeSpec::bare(other.get_type()),
			}),
		}
	}
}

impl Function for DateTimeWeek {
	fn kinds(&self) -> &[FunctionKind] {
		&[FunctionKind::Scalar]
	}

	fn arity(&self) -> Arity {
		Arity::Exact(1)
	}
}
