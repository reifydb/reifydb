// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::LazyLock;

use reifydb_routine::function::{
	date::{
		day::DateDay, day_of_week::DateDayOfWeek, day_of_year::DateDayOfYear, month::DateMonth,
		quarter::DateQuarter, week::DateWeek, year::DateYear,
	},
	time::{hour::TimeHour, minute::TimeMinute, nanosecond::TimeNanosecond, second::TimeSecond},
};
use reifydb_routine_abi::{
	Function,
	context::FunctionContext,
	error::RoutineError,
	value_call::{call_value, result_type},
};
use reifydb_runtime::context::{RuntimeContext, statement::StatementContext};
use reifydb_value::{
	fragment::Fragment,
	value::{
		Value,
		date::Date,
		identity::IdentityId,
		time::Time,
		value_type::{ValueType, type_spec::TypeSpec},
	},
};

fn spec_of(value: &Value) -> TypeSpec {
	TypeSpec {
		value_type: value.get_type(),
		optional: value.is_none(),
	}
}

fn ctx(name: &str) -> FunctionContext<'static> {
	static RUNTIME: LazyLock<RuntimeContext> = LazyLock::new(|| RuntimeContext::testing(0, 0));
	static STATEMENT: LazyLock<StatementContext> = LazyLock::new(|| StatementContext {
		time: RUNTIME.clock.now(),
	});
	FunctionContext {
		fragment: Fragment::internal(name),
		identity: IdentityId::root(),
		runtime_context: &RUNTIME,
		statement: &STATEMENT,
		input_types: &[],
	}
}

fn call(function: &dyn Function, name: &str, arg: &Value) -> Result<Value, RoutineError> {
	let args = [arg.clone()];
	let specs: Vec<TypeSpec> = args.iter().map(spec_of).collect();
	let declared = result_type(function, &specs);
	call_value(function, &mut ctx(name), &args, None, &declared)
}

fn date(days: impl IntoIterator<Item = Date>) -> Vec<Value> {
	days.into_iter().map(Value::Date).collect()
}

fn time(times: impl IntoIterator<Item = Time>) -> Vec<Value> {
	times.into_iter().map(Value::Time).collect()
}

fn date_fields() -> Vec<(&'static str, Box<dyn Function>)> {
	vec![
		("date::year", Box::new(DateYear::new())),
		("date::month", Box::new(DateMonth::new())),
		("date::day", Box::new(DateDay::new())),
		("date::day_of_year", Box::new(DateDayOfYear::new())),
		("date::day_of_week", Box::new(DateDayOfWeek::new())),
		("date::quarter", Box::new(DateQuarter::new())),
		("date::week", Box::new(DateWeek::new())),
	]
}

fn time_fields() -> Vec<(&'static str, Box<dyn Function>)> {
	vec![
		("time::hour", Box::new(TimeHour::new())),
		("time::minute", Box::new(TimeMinute::new())),
		("time::second", Box::new(TimeSecond::new())),
		("time::nanosecond", Box::new(TimeNanosecond::new())),
	]
}

fn answers(function: &dyn Function, name: &str, args: Vec<Value>) -> Vec<String> {
	args.iter().map(|arg| call(function, name, arg).unwrap().to_string()).collect()
}

#[test]
fn date_and_time_field_functions_answer_a_non_nullable_int32() {
	// The extraction kernel always attaches a none mask; keeping it turns every field into an optional type.
	let dates = date([Date::new(2024, 3, 17).unwrap(), Date::new(1970, 1, 1).unwrap()]);
	let times = time([Time::new(13, 45, 6, 123_456_789).unwrap(), Time::new(0, 0, 0, 0).unwrap()]);

	for (name, routine) in date_fields() {
		assert_eq!(
			result_type(routine.as_ref(), &[TypeSpec::bare(ValueType::Date)]),
			TypeSpec::bare(ValueType::Int32),
			"{name} declared over a date"
		);
		for value in &dates {
			let answer = call(routine.as_ref(), name, value).unwrap();
			assert_eq!(answer.get_type(), ValueType::Int32, "{name} over a non nullable date column");
		}
	}

	for (name, routine) in time_fields() {
		assert_eq!(
			result_type(routine.as_ref(), &[TypeSpec::bare(ValueType::Time)]),
			TypeSpec::bare(ValueType::Int32),
			"{name} declared over a time"
		);
		for value in &times {
			let answer = call(routine.as_ref(), name, value).unwrap();
			assert_eq!(answer.get_type(), ValueType::Int32, "{name} over a non nullable time column");
		}
	}
}

#[test]
fn date_fields_answer_the_calendar_parts_of_the_date() {
	// Picking a neighbouring part from the kernel is silent: every answer stays a plausible small integer.
	let dates = date([Date::new(2024, 3, 17).unwrap()]);

	assert_eq!(answers(&DateYear::new(), "date::year", dates.clone()), vec!["2024"]);
	assert_eq!(answers(&DateMonth::new(), "date::month", dates.clone()), vec!["3"]);
	assert_eq!(answers(&DateDay::new(), "date::day", dates.clone()), vec!["17"]);
	assert_eq!(answers(&DateDayOfYear::new(), "date::day_of_year", dates.clone()), vec!["77"]);
	assert_eq!(answers(&DateQuarter::new(), "date::quarter", dates.clone()), vec!["1"]);
	assert_eq!(answers(&DateWeek::new(), "date::week", dates), vec!["11"]);
}

#[test]
fn date_day_of_week_numbers_monday_one_through_sunday_seven_across_the_epoch() {
	// The kernel offers five different day of week numberings; the wrong one shifts every answer by a constant.
	let days: Vec<Date> = (-1..=7).map(|d| Date::from_days_since_epoch(d).unwrap()).collect();

	let got = answers(&DateDayOfWeek::new(), "date::day_of_week", date(days));

	assert_eq!(got, vec!["3", "4", "5", "6", "7", "1", "2", "3", "4"]);
}

#[test]
fn time_fields_answer_the_part_of_their_own_unit_not_of_the_whole_day() {
	// A nanosecond of the day rather than of the second overflows an int32 and answers a negative number.
	let times = time([Time::new(13, 45, 6, 123_456_789).unwrap()]);

	assert_eq!(answers(&TimeHour::new(), "time::hour", times.clone()), vec!["13"]);
	assert_eq!(answers(&TimeMinute::new(), "time::minute", times.clone()), vec!["45"]);
	assert_eq!(answers(&TimeSecond::new(), "time::second", times.clone()), vec!["6"]);
	assert_eq!(answers(&TimeNanosecond::new(), "time::nanosecond", times), vec!["123456789"]);
}

#[test]
fn date_year_of_a_year_past_two_hundred_sixty_two_thousand_is_not_silently_none() {
	// The kernel cannot represent a date this far out and answers none for it; our own date type accepts it.
	let far = Date::from_days_since_epoch(200_000_000).unwrap();
	let expected = far.year().to_string();

	let got = answers(&DateYear::new(), "date::year", date([far]));

	assert_ne!(got, vec!["none".to_string()], "a date our own type accepts must stay queryable");
	assert_eq!(got, vec![expected]);
}

#[test]
fn a_date_column_mixing_an_in_range_and_an_out_of_range_row_answers_both() {
	// A per row fallback that overwrites the kernel's rows, or skips them, corrupts the rows it did answer.
	let dates = date([
		Date::new(2024, 3, 17).unwrap(),
		Date::from_days_since_epoch(200_000_000).unwrap(),
		Date::new(1970, 1, 1).unwrap(),
	]);
	let expected = vec![
		"2024".to_string(),
		Date::from_days_since_epoch(200_000_000).unwrap().year().to_string(),
		"1970".to_string(),
	];

	let results: Vec<Value> =
		dates.iter().map(|value| call(&DateYear::new(), "date::year", value).unwrap()).collect();

	for answer in &results {
		assert_eq!(answer.get_type(), ValueType::Int32);
	}
	assert_eq!(results.iter().map(Value::to_string).collect::<Vec<_>>(), expected);
}
