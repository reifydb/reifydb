// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_routine_abi::{
	Arity, Function, FunctionKind, Routine, RoutineInfo, context::FunctionContext, error::RoutineError,
};
use reifydb_value::value::{
	Value,
	date::{Date, month_days::MonthDays},
	datetime::DateTime,
	value_type::{ValueType, type_spec::TypeSpec},
};

pub struct DateTimeSubtract {
	info: RoutineInfo,
}

impl Default for DateTimeSubtract {
	fn default() -> Self {
		Self::new()
	}
}

impl DateTimeSubtract {
	pub fn new() -> Self {
		Self {
			info: RoutineInfo::new("datetime::subtract"),
		}
	}
}

impl<'a> Routine<FunctionContext<'a>> for DateTimeSubtract {
	fn info(&self) -> &RoutineInfo {
		&self.info
	}

	fn return_type(&self, _input_types: &[ValueType]) -> ValueType {
		ValueType::DateTime
	}

	fn execute(&self, ctx: &mut FunctionContext<'a>, args: &[Value]) -> Result<Value, RoutineError> {
		match (&args[0], &args[1]) {
			(Value::DateTime(dt), Value::Duration(dur)) => {
				let date = dt.date();
				let time = dt.time();
				let mut year = date.year();
				let mut month = date.month() as i32;
				let mut day = date.day();

				let total_months = month as i64 - dur.get_months() as i64;
				year += (total_months - 1).div_euclid(12) as i32;
				month = (total_months - 1).rem_euclid(12) as i32 + 1;

				let day_max = MonthDays::new(days_in_month(year, month as u32));
				if day > day_max.days() {
					day = day_max.days();
				}

				let base_date = Date::new(year, month as u32, day).ok_or_else(|| {
					RoutineError::FunctionExecutionFailed {
						function: ctx.fragment.clone(),
						reason: "datetime out of range".to_string(),
					}
				})?;
				let base_days = base_date.to_days_since_epoch() as i64 - dur.get_days() as i64;
				let time_nanos = time.to_nanos_since_midnight() as i64 - dur.get_nanos();
				let total_nanos = base_days as i128 * 86_400_000_000_000i128 + time_nanos as i128;
				i64::try_from(total_nanos)
					.map(|nanos| Value::DateTime(DateTime::from_nanos(nanos)))
					.map_err(|_| RoutineError::FunctionExecutionFailed {
						function: ctx.fragment.clone(),
						reason: "datetime out of range".to_string(),
					})
			}
			(Value::DateTime(_), other) => Err(RoutineError::FunctionInvalidArgumentType {
				function: ctx.fragment.clone(),
				argument_index: 1,
				expected: vec![ValueType::Duration],
				actual: TypeSpec::bare(other.get_type()),
			}),
			(other, _) => Err(RoutineError::FunctionInvalidArgumentType {
				function: ctx.fragment.clone(),
				argument_index: 0,
				expected: vec![ValueType::DateTime],
				actual: TypeSpec::bare(other.get_type()),
			}),
		}
	}
}

impl Function for DateTimeSubtract {
	fn kinds(&self) -> &[FunctionKind] {
		&[FunctionKind::Scalar]
	}

	fn arity(&self) -> Arity {
		Arity::Exact(2)
	}
}

fn days_in_month(year: i32, month: u32) -> u32 {
	match month {
		1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
		4 | 6 | 9 | 11 => 30,
		2 => {
			if (year % 4 == 0 && year % 100 != 0) || (year % 400 == 0) {
				29
			} else {
				28
			}
		}
		_ => 0,
	}
}
