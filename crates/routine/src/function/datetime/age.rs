// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_routine_abi::{
	Arity, Function, FunctionKind, Routine, RoutineInfo, context::FunctionContext, error::RoutineError,
};
use reifydb_value::value::{
	Value,
	date::Date,
	duration::Duration,
	value_type::{ValueType, type_spec::TypeSpec},
};

pub struct DateTimeAge {
	info: RoutineInfo,
}

impl Default for DateTimeAge {
	fn default() -> Self {
		Self::new()
	}
}

impl DateTimeAge {
	pub fn new() -> Self {
		Self {
			info: RoutineInfo::new("datetime::age"),
		}
	}
}

impl<'a> Routine<FunctionContext<'a>> for DateTimeAge {
	fn info(&self) -> &RoutineInfo {
		&self.info
	}

	fn return_type(&self, _input_types: &[ValueType]) -> ValueType {
		ValueType::Duration
	}

	fn execute(&self, ctx: &mut FunctionContext<'a>, args: &[Value]) -> Result<Value, RoutineError> {
		match (&args[0], &args[1]) {
			(Value::DateTime(dt1), Value::DateTime(dt2)) => {
				let nanos1 = dt1.time().to_nanos_since_midnight() as i64;
				let nanos2 = dt2.time().to_nanos_since_midnight() as i64;

				let mut nanos_diff = nanos1 - nanos2;
				let mut days_borrow: i32 = 0;

				if nanos_diff < 0 {
					days_borrow = 1;
					nanos_diff += 86_400_000_000_000;
				}

				let date1 = dt1.date();
				let date2 = dt2.date();

				let y1 = date1.year();
				let m1 = date1.month() as i32;
				let day1 = date1.day() as i32;

				let y2 = date2.year();
				let m2 = date2.month() as i32;
				let day2 = date2.day() as i32;

				let mut years = y1 - y2;
				let mut months = m1 - m2;
				let mut days = day1 - day2 - days_borrow;

				if days < 0 {
					months -= 1;
					let borrow_month = if m1 - 1 < 1 {
						12
					} else {
						m1 - 1
					};
					let borrow_year = if m1 - 1 < 1 {
						y1 - 1
					} else {
						y1
					};
					days += Date::days_in_month(borrow_year, borrow_month as u32) as i32;
				}

				if months < 0 {
					years -= 1;
					months += 12;
				}

				let total_months = years * 12 + months;
				Ok(Value::Duration(Duration::new(total_months, days, nanos_diff)?))
			}
			(Value::DateTime(_), other) => Err(RoutineError::FunctionInvalidArgumentType {
				function: ctx.fragment.clone(),
				argument_index: 1,
				expected: vec![ValueType::DateTime],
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

impl Function for DateTimeAge {
	fn kinds(&self) -> &[FunctionKind] {
		&[FunctionKind::Scalar]
	}

	fn arity(&self) -> Arity {
		Arity::Exact(2)
	}
}
