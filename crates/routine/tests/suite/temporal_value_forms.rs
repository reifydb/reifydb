// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{cell::RefCell, collections::VecDeque, sync::LazyLock, thread};

use reifydb_routine::function::{
	clock::now::Now,
	date::{
		add::DateAdd, age::DateAge, day::DateDay, day_of_week::DateDayOfWeek, day_of_year::DateDayOfYear,
		days_in_month::DateDaysInMonth, diff::DateDiff, end_of_month::DateEndOfMonth, format::DateFormat,
		is_leap_year::DateIsLeapYear, month::DateMonth, new::DateNew, now::DateNow, quarter::DateQuarter,
		start_of_month::DateStartOfMonth, start_of_year::DateStartOfYear, subtract::DateSubtract,
		trunc::DateTrunc, week::DateWeek, year::DateYear,
	},
	datetime::{
		add::DateTimeAdd, age::DateTimeAge, date::DateTimeDate, day::DateTimeDay,
		day_of_week::DateTimeDayOfWeek, day_of_year::DateTimeDayOfYear, diff::DateTimeDiff,
		epoch::DateTimeEpoch, epoch_millis::DateTimeEpochMillis, format::DateTimeFormat,
		from_epoch::DateTimeFromEpoch, from_epoch_millis::DateTimeFromEpochMillis, hour::DateTimeHour,
		minute::DateTimeMinute, month::DateTimeMonth, nanosecond::DateTimeNanosecond, new::DateTimeNew,
		now::DateTimeNow, quarter::DateTimeQuarter, second::DateTimeSecond, subtract::DateTimeSubtract,
		time::DateTimeTime, trunc::DateTimeTrunc, week::DateTimeWeek, year::DateTimeYear,
	},
	duration::{
		add::DurationAdd, days::DurationDays, format::DurationFormat, get_days::DurationGetDays,
		get_months::DurationGetMonths, get_nanos::DurationGetNanos, hours::DurationHours,
		humanize::DurationHumanize, millis::DurationMillis, minutes::DurationMinutes, months::DurationMonths,
		negate::DurationNegate, scale::DurationScale, seconds::DurationSeconds, subtract::DurationSubtract,
		trunc::DurationTrunc, weeks::DurationWeeks, years::DurationYears,
	},
	time::{
		add::TimeAdd, age::TimeAge, diff::TimeDiff, format::TimeFormat, hour::TimeHour, minute::TimeMinute,
		nanosecond::TimeNanosecond, new::TimeNew, now::TimeNow, second::TimeSecond, subtract::TimeSubtract,
		trunc::TimeTrunc,
	},
};
use reifydb_routine_abi::{Routine, context::FunctionContext};
use reifydb_runtime::context::{RuntimeContext, statement::StatementContext};
use reifydb_value::{
	fragment::Fragment,
	value::{
		Value,
		date::Date,
		datetime::DateTime,
		duration::Duration,
		identity::IdentityId,
		time::Time,
		value_type::{ValueType, type_spec::TypeSpec},
	},
};

const CLOCK_MILLIS: u64 = 1_700_000_000_123;

type Subject = Box<dyn Routine<FunctionContext<'static>>>;
type Answer = Result<(ValueType, Value), String>;

fn ctx(name: &str) -> FunctionContext<'static> {
	static RUNTIME: LazyLock<RuntimeContext> = LazyLock::new(|| RuntimeContext::testing(CLOCK_MILLIS, 0));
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

thread_local! {
	static COLUMN_ANSWERS: RefCell<VecDeque<&'static str>> = const { RefCell::new(VecDeque::new()) };
}

struct ColumnAnswers;

impl Drop for ColumnAnswers {
	fn drop(&mut self) {
		// An answer left unread means a call the column form answered is no longer compared.
		let left = COLUMN_ANSWERS.with(|answers| answers.borrow_mut().drain(..).count());
		if !thread::panicking() {
			assert_eq!(left, 0, "column answers left unread");
		}
	}
}

fn column_answers(answers: &[&'static str]) -> ColumnAnswers {
	COLUMN_ANSWERS.with(|queue| queue.borrow_mut().extend(answers.iter().copied()));
	ColumnAnswers
}

fn column_answer() -> &'static str {
	COLUMN_ANSWERS
		.with(|answers| answers.borrow_mut().pop_front())
		.expect("a column answer for every compared call")
}

fn value_form(routine: &Subject, args: &[Value]) -> Answer {
	let name = routine.info().name.clone();
	match routine.execute(&mut ctx(&name), args) {
		Ok(value) => Ok((value.get_type(), value)),
		Err(error) => Err(format!("{error:?}")),
	}
}

fn both(routine: &Subject, args: &[Value]) -> Answer {
	let per_value = value_form(routine, args);
	assert_eq!(
		format!("{per_value:?}"),
		column_answer(),
		"{} differs from the column form for {args:?}",
		routine.info().name
	);
	per_value
}

fn answer(routine: impl Routine<FunctionContext<'static>> + 'static, args: &[Value]) -> Value {
	let routine: Subject = Box::new(routine);
	both(&routine, args).unwrap().1
}

fn failure(routine: impl Routine<FunctionContext<'static>> + 'static, args: &[Value]) -> String {
	let routine: Subject = Box::new(routine);
	both(&routine, args).unwrap_err()
}

fn date(year: i32, month: u32, day: u32) -> Value {
	Value::Date(Date::new(year, month, day).unwrap())
}

fn time(hour: u32, minute: u32, second: u32, nano: u32) -> Value {
	Value::Time(Time::new(hour, minute, second, nano).unwrap())
}

#[allow(clippy::too_many_arguments)]
fn datetime(year: i32, month: u32, day: u32, hour: u32, minute: u32, second: u32, nano: u32) -> Value {
	Value::DateTime(DateTime::new(year, month, day, hour, minute, second, nano).unwrap())
}

fn duration(months: i32, days: i32, nanos: i64) -> Value {
	Value::Duration(Duration::new(months, days, nanos).unwrap())
}

fn text(value: &str) -> Value {
	Value::Utf8(value.to_string())
}

fn date_parts() -> Vec<Subject> {
	vec![
		Box::new(DateDay::new()),
		Box::new(DateMonth::new()),
		Box::new(DateYear::new()),
		Box::new(DateQuarter::new()),
		Box::new(DateDayOfWeek::new()),
		Box::new(DateDayOfYear::new()),
		Box::new(DateWeek::new()),
		Box::new(DateDaysInMonth::new()),
		Box::new(DateIsLeapYear::new()),
		Box::new(DateEndOfMonth::new()),
		Box::new(DateStartOfMonth::new()),
		Box::new(DateStartOfYear::new()),
	]
}

fn datetime_parts() -> Vec<Subject> {
	vec![
		Box::new(DateTimeDate::new()),
		Box::new(DateTimeTime::new()),
		Box::new(DateTimeDay::new()),
		Box::new(DateTimeHour::new()),
		Box::new(DateTimeMinute::new()),
		Box::new(DateTimeMonth::new()),
		Box::new(DateTimeNanosecond::new()),
		Box::new(DateTimeSecond::new()),
		Box::new(DateTimeYear::new()),
		Box::new(DateTimeQuarter::new()),
		Box::new(DateTimeDayOfWeek::new()),
		Box::new(DateTimeDayOfYear::new()),
		Box::new(DateTimeWeek::new()),
		Box::new(DateTimeEpoch::new()),
		Box::new(DateTimeEpochMillis::new()),
	]
}

fn time_parts() -> Vec<Subject> {
	vec![
		Box::new(TimeHour::new()),
		Box::new(TimeMinute::new()),
		Box::new(TimeSecond::new()),
		Box::new(TimeNanosecond::new()),
	]
}

fn samples() -> Vec<(Subject, Vec<Value>)> {
	let a_date = date(2024, 2, 29);
	let a_time = time(12, 34, 56, 789);
	let a_datetime = datetime(2024, 2, 29, 12, 34, 56, 789);
	let a_duration = duration(14, 3, 3_723_000_000_456);
	let mut samples: Vec<(Subject, Vec<Value>)> = Vec::new();
	for routine in date_parts() {
		samples.push((routine, vec![a_date.clone()]));
	}
	for routine in datetime_parts() {
		samples.push((routine, vec![a_datetime.clone()]));
	}
	for routine in time_parts() {
		samples.push((routine, vec![a_time.clone()]));
	}
	let integer_makers: Vec<Subject> = vec![
		Box::new(DurationDays::new()),
		Box::new(DurationHours::new()),
		Box::new(DurationMillis::new()),
		Box::new(DurationMinutes::new()),
		Box::new(DurationMonths::new()),
		Box::new(DurationSeconds::new()),
		Box::new(DurationWeeks::new()),
		Box::new(DurationYears::new()),
		Box::new(DateTimeFromEpoch::new()),
		Box::new(DateTimeFromEpochMillis::new()),
	];
	for routine in integer_makers {
		samples.push((routine, vec![Value::Int64(90)]));
	}
	let duration_parts: Vec<Subject> = vec![
		Box::new(DurationGetDays::new()),
		Box::new(DurationGetMonths::new()),
		Box::new(DurationGetNanos::new()),
		Box::new(DurationHumanize::new()),
		Box::new(DurationNegate::new()),
	];
	for routine in duration_parts {
		samples.push((routine, vec![a_duration.clone()]));
	}
	let pairs: Vec<(Subject, Vec<Value>)> = vec![
		(Box::new(DateAdd::new()), vec![a_date.clone(), a_duration.clone()]),
		(Box::new(DateSubtract::new()), vec![a_date.clone(), a_duration.clone()]),
		(Box::new(DateAge::new()), vec![a_date.clone(), date(2020, 3, 31)]),
		(Box::new(DateDiff::new()), vec![a_date.clone(), date(2020, 3, 31)]),
		(Box::new(DateFormat::new()), vec![a_date.clone(), text("%Y-%m-%d")]),
		(Box::new(DateTrunc::new()), vec![a_date.clone(), text("month")]),
		(Box::new(DateNew::new()), vec![Value::Int32(2024), Value::Int32(2), Value::Int32(29)]),
		(Box::new(DateTimeAdd::new()), vec![a_datetime.clone(), a_duration.clone()]),
		(Box::new(DateTimeSubtract::new()), vec![a_datetime.clone(), a_duration.clone()]),
		(Box::new(DateTimeAge::new()), vec![a_datetime.clone(), datetime(2020, 3, 31, 23, 0, 0, 0)]),
		(Box::new(DateTimeDiff::new()), vec![a_datetime.clone(), datetime(2020, 3, 31, 23, 0, 0, 0)]),
		(Box::new(DateTimeFormat::new()), vec![a_datetime.clone(), text("%Y-%m-%d %H:%M:%S")]),
		(Box::new(DateTimeTrunc::new()), vec![a_datetime.clone(), text("hour")]),
		(Box::new(DateTimeNew::new()), vec![a_date.clone(), a_time.clone()]),
		(Box::new(DurationAdd::new()), vec![a_duration.clone(), duration(1, 1, 1)]),
		(Box::new(DurationSubtract::new()), vec![a_duration.clone(), duration(1, 1, 1)]),
		(Box::new(DurationFormat::new()), vec![a_duration.clone(), text("%Y %M %D %h:%m:%s.%f")]),
		(Box::new(DurationScale::new()), vec![a_duration.clone(), Value::Int64(3)]),
		(Box::new(DurationTrunc::new()), vec![a_duration.clone(), text("hour")]),
		(Box::new(TimeAdd::new()), vec![a_time.clone(), a_duration.clone()]),
		(Box::new(TimeSubtract::new()), vec![a_time.clone(), a_duration.clone()]),
		(Box::new(TimeAge::new()), vec![a_time.clone(), time(23, 0, 0, 0)]),
		(Box::new(TimeDiff::new()), vec![a_time.clone(), time(23, 0, 0, 0)]),
		(Box::new(TimeFormat::new()), vec![a_time.clone(), text("%H:%M:%S.%f")]),
		(Box::new(TimeTrunc::new()), vec![a_time.clone(), text("minute")]),
		(Box::new(TimeNew::new()), vec![Value::Int32(1), Value::Int32(2), Value::Int32(3), Value::Int32(4)]),
	];
	samples.extend(pairs);
	samples
}

#[test]
fn every_temporal_routine_answers_a_valid_row_like_its_column_form() {
	// A value form that drops a field or answers another type than the column form changes query results.
	// Column form answers at 9e0748cb71, one per compared call in call order.
	let _column = column_answers(&[
		"Ok((Int32, Int32(29)))",
		"Ok((Int32, Int32(2)))",
		"Ok((Int32, Int32(2024)))",
		"Ok((Int32, Int32(1)))",
		"Ok((Int32, Int32(4)))",
		"Ok((Int32, Int32(60)))",
		"Ok((Int32, Int32(9)))",
		"Ok((Int32, Int32(29)))",
		"Ok((Bool, Bool(true)))",
		"Ok((Date, Date(Date { days_since_epoch: 19782 })))",
		"Ok((Date, Date(Date { days_since_epoch: 19754 })))",
		"Ok((Date, Date(Date { days_since_epoch: 19723 })))",
		"Ok((Date, Date(Date { days_since_epoch: 19782 })))",
		"Ok((Time, Time(Time { nanos_since_midnight: 45296000000789 })))",
		"Ok((Int32, Int32(29)))",
		"Ok((Int32, Int32(12)))",
		"Ok((Int32, Int32(34)))",
		"Ok((Int32, Int32(2)))",
		"Ok((Int32, Int32(789)))",
		"Ok((Int32, Int32(56)))",
		"Ok((Int32, Int32(2024)))",
		"Ok((Int32, Int32(1)))",
		"Ok((Int32, Int32(4)))",
		"Ok((Int32, Int32(60)))",
		"Ok((Int32, Int32(9)))",
		"Ok((Int64, Int64(1709210096)))",
		"Ok((Int64, Int64(1709210096000)))",
		"Ok((Int32, Int32(12)))",
		"Ok((Int32, Int32(34)))",
		"Ok((Int32, Int32(56)))",
		"Ok((Int32, Int32(789)))",
		"Ok((Duration, Duration(Duration { months: 0, days: 90, nanos: 0 })))",
		"Ok((Duration, Duration(Duration { months: 0, days: 3, nanos: 64800000000000 })))",
		"Ok((Duration, Duration(Duration { months: 0, days: 0, nanos: 90000000 })))",
		"Ok((Duration, Duration(Duration { months: 0, days: 0, nanos: 5400000000000 })))",
		"Ok((Duration, Duration(Duration { months: 90, days: 0, nanos: 0 })))",
		"Ok((Duration, Duration(Duration { months: 0, days: 0, nanos: 90000000000 })))",
		"Ok((Duration, Duration(Duration { months: 0, days: 630, nanos: 0 })))",
		"Ok((Duration, Duration(Duration { months: 1080, days: 0, nanos: 0 })))",
		"Ok((DateTime, DateTime(DateTime { nanos: 90000000000 })))",
		"Ok((DateTime, DateTime(DateTime { nanos: 90000000 })))",
		"Ok((Int32, Int32(3)))",
		"Ok((Int32, Int32(14)))",
		"Ok((Int64, Int64(3723000000456)))",
		"Ok((Utf8, Utf8(\"1y2mo3d1h2m3s456ns\")))",
		"Ok((Duration, Duration(Duration { months: -14, days: -3, nanos: -3723000000456 })))",
		"Ok((Date, Date(Date { days_since_epoch: 20210 })))",
		"Ok((Date, Date(Date { days_since_epoch: 19352 })))",
		"Ok((Duration, Duration(Duration { months: 46, days: 29, nanos: 0 })))",
		"Ok((Duration, Duration(Duration { months: 0, days: 1430, nanos: 0 })))",
		"Ok((Utf8, Utf8(\"2024-02-29\")))",
		"Ok((Date, Date(Date { days_since_epoch: 19754 })))",
		"Ok((Date, Date(Date { days_since_epoch: 19782 })))",
		"Ok((DateTime, DateTime(DateTime { nanos: 1746193019000001245 })))",
		"Ok((DateTime, DateTime(DateTime { nanos: 1672054373000000333 })))",
		"Ok((Duration, Duration(Duration { months: 46, days: 28, nanos: 48896000000789 })))",
		"Ok((Duration, Duration(Duration { months: 0, days: 1429, nanos: 48896000000789 })))",
		"Ok((Utf8, Utf8(\"2024-02-29 12:34:56\")))",
		"Ok((DateTime, DateTime(DateTime { nanos: 1709208000000000000 })))",
		"Ok((DateTime, DateTime(DateTime { nanos: 1709210096000000789 })))",
		"Ok((Duration, Duration(Duration { months: 15, days: 4, nanos: 3723000000457 })))",
		"Ok((Duration, Duration(Duration { months: 13, days: 2, nanos: 3723000000455 })))",
		"Ok((Utf8, Utf8(\"1 2 3 1:2:3.000000456\")))",
		"Ok((Duration, Duration(Duration { months: 42, days: 9, nanos: 11169000001368 })))",
		"Ok((Duration, Duration(Duration { months: 14, days: 3, nanos: 3600000000000 })))",
		"Ok((Time, Time(Time { nanos_since_midnight: 49019000001245 })))",
		"Ok((Time, Time(Time { nanos_since_midnight: 41573000000333 })))",
		"Ok((Duration, Duration(Duration { months: 0, days: 0, nanos: -37503999999211 })))",
		"Ok((Duration, Duration(Duration { months: 0, days: 0, nanos: -37503999999211 })))",
		"Ok((Utf8, Utf8(\"12:34:56.000000789\")))",
		"Ok((Time, Time(Time { nanos_since_midnight: 45240000000000 })))",
		"Ok((Time, Time(Time { nanos_since_midnight: 3723000000004 })))",
	]);
	let samples = samples();
	assert_eq!(samples.len(), 72, "a temporal routine is missing from the sample table");
	for (routine, args) in &samples {
		let (value_type, _) = both(routine, args).unwrap();
		assert_eq!(
			TypeSpec::bare(value_type),
			routine.return_type_of(
				&args.iter().map(|arg| TypeSpec::bare(arg.get_type())).collect::<Vec<_>>()
			),
			"{} must answer exactly its declared type",
			routine.info().name
		);
	}
}

#[test]
fn every_temporal_routine_rejects_a_wrong_argument_with_the_column_error() {
	// The error must name the same argument index, expected list and actual type, otherwise FUNCTION_004 drifts.
	// Column form answers at 9e0748cb71, one per compared call in call order.
	let _column = column_answers(&[
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"date::day\\\" }, argument_index: 0, expected: [Date], actual: TypeSpec { value_type: Bool, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"date::month\\\" }, argument_index: 0, expected: [Date], actual: TypeSpec { value_type: Bool, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"date::year\\\" }, argument_index: 0, expected: [Date], actual: TypeSpec { value_type: Bool, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"date::quarter\\\" }, argument_index: 0, expected: [Date], actual: TypeSpec { value_type: Bool, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"date::day_of_week\\\" }, argument_index: 0, expected: [Date], actual: TypeSpec { value_type: Bool, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"date::day_of_year\\\" }, argument_index: 0, expected: [Date], actual: TypeSpec { value_type: Bool, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"date::week\\\" }, argument_index: 0, expected: [Date], actual: TypeSpec { value_type: Bool, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"date::days_in_month\\\" }, argument_index: 0, expected: [Date], actual: TypeSpec { value_type: Bool, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"date::is_leap_year\\\" }, argument_index: 0, expected: [Date], actual: TypeSpec { value_type: Bool, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"date::end_of_month\\\" }, argument_index: 0, expected: [Date], actual: TypeSpec { value_type: Bool, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"date::start_of_month\\\" }, argument_index: 0, expected: [Date], actual: TypeSpec { value_type: Bool, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"date::start_of_year\\\" }, argument_index: 0, expected: [Date], actual: TypeSpec { value_type: Bool, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"datetime::date\\\" }, argument_index: 0, expected: [DateTime], actual: TypeSpec { value_type: Bool, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"datetime::time\\\" }, argument_index: 0, expected: [DateTime], actual: TypeSpec { value_type: Bool, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"datetime::day\\\" }, argument_index: 0, expected: [DateTime], actual: TypeSpec { value_type: Bool, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"datetime::hour\\\" }, argument_index: 0, expected: [DateTime], actual: TypeSpec { value_type: Bool, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"datetime::minute\\\" }, argument_index: 0, expected: [DateTime], actual: TypeSpec { value_type: Bool, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"datetime::month\\\" }, argument_index: 0, expected: [DateTime], actual: TypeSpec { value_type: Bool, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"datetime::nanosecond\\\" }, argument_index: 0, expected: [DateTime], actual: TypeSpec { value_type: Bool, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"datetime::second\\\" }, argument_index: 0, expected: [DateTime], actual: TypeSpec { value_type: Bool, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"datetime::year\\\" }, argument_index: 0, expected: [DateTime], actual: TypeSpec { value_type: Bool, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"datetime::quarter\\\" }, argument_index: 0, expected: [DateTime], actual: TypeSpec { value_type: Bool, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"datetime::day_of_week\\\" }, argument_index: 0, expected: [DateTime], actual: TypeSpec { value_type: Bool, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"datetime::day_of_year\\\" }, argument_index: 0, expected: [DateTime], actual: TypeSpec { value_type: Bool, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"datetime::week\\\" }, argument_index: 0, expected: [DateTime], actual: TypeSpec { value_type: Bool, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"datetime::epoch\\\" }, argument_index: 0, expected: [DateTime], actual: TypeSpec { value_type: Bool, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"datetime::epoch_millis\\\" }, argument_index: 0, expected: [DateTime], actual: TypeSpec { value_type: Bool, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"time::hour\\\" }, argument_index: 0, expected: [Time], actual: TypeSpec { value_type: Bool, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"time::minute\\\" }, argument_index: 0, expected: [Time], actual: TypeSpec { value_type: Bool, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"time::second\\\" }, argument_index: 0, expected: [Time], actual: TypeSpec { value_type: Bool, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"time::nanosecond\\\" }, argument_index: 0, expected: [Time], actual: TypeSpec { value_type: Bool, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"duration::days\\\" }, argument_index: 0, expected: [Int8, Int16, Int32, Int64, Int128, Uint8, Uint16, Uint32, Uint64, Uint128], actual: TypeSpec { value_type: Bool, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"duration::hours\\\" }, argument_index: 0, expected: [Int8, Int16, Int32, Int64, Int128, Uint8, Uint16, Uint32, Uint64, Uint128], actual: TypeSpec { value_type: Bool, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"duration::millis\\\" }, argument_index: 0, expected: [Int8, Int16, Int32, Int64, Int128, Uint8, Uint16, Uint32, Uint64, Uint128], actual: TypeSpec { value_type: Bool, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"duration::minutes\\\" }, argument_index: 0, expected: [Int8, Int16, Int32, Int64, Int128, Uint8, Uint16, Uint32, Uint64, Uint128], actual: TypeSpec { value_type: Bool, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"duration::months\\\" }, argument_index: 0, expected: [Int8, Int16, Int32, Int64, Int128, Uint8, Uint16, Uint32, Uint64, Uint128], actual: TypeSpec { value_type: Bool, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"duration::seconds\\\" }, argument_index: 0, expected: [Int8, Int16, Int32, Int64, Int128, Uint8, Uint16, Uint32, Uint64, Uint128], actual: TypeSpec { value_type: Bool, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"duration::weeks\\\" }, argument_index: 0, expected: [Int8, Int16, Int32, Int64, Int128, Uint8, Uint16, Uint32, Uint64, Uint128], actual: TypeSpec { value_type: Bool, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"duration::years\\\" }, argument_index: 0, expected: [Int8, Int16, Int32, Int64, Int128, Uint8, Uint16, Uint32, Uint64, Uint128], actual: TypeSpec { value_type: Bool, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"datetime::from_epoch\\\" }, argument_index: 0, expected: [Int8, Int16, Int32, Int64, Int128, Uint8, Uint16, Uint32, Uint64, Uint128], actual: TypeSpec { value_type: Bool, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"datetime::from_epoch_millis\\\" }, argument_index: 0, expected: [Int8, Int16, Int32, Int64, Int128, Uint8, Uint16, Uint32, Uint64, Uint128], actual: TypeSpec { value_type: Bool, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"duration::get_days\\\" }, argument_index: 0, expected: [Duration], actual: TypeSpec { value_type: Bool, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"duration::get_months\\\" }, argument_index: 0, expected: [Duration], actual: TypeSpec { value_type: Bool, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"duration::get_nanos\\\" }, argument_index: 0, expected: [Duration], actual: TypeSpec { value_type: Bool, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"duration::humanize\\\" }, argument_index: 0, expected: [Duration], actual: TypeSpec { value_type: Bool, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"duration::negate\\\" }, argument_index: 0, expected: [Duration], actual: TypeSpec { value_type: Bool, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"date::add\\\" }, argument_index: 0, expected: [Date], actual: TypeSpec { value_type: Bool, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"date::add\\\" }, argument_index: 1, expected: [Duration], actual: TypeSpec { value_type: Bool, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"date::subtract\\\" }, argument_index: 0, expected: [Date], actual: TypeSpec { value_type: Bool, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"date::subtract\\\" }, argument_index: 1, expected: [Duration], actual: TypeSpec { value_type: Bool, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"date::age\\\" }, argument_index: 0, expected: [Date], actual: TypeSpec { value_type: Bool, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"date::age\\\" }, argument_index: 1, expected: [Date], actual: TypeSpec { value_type: Bool, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"date::diff\\\" }, argument_index: 0, expected: [Date], actual: TypeSpec { value_type: Bool, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"date::diff\\\" }, argument_index: 1, expected: [Date], actual: TypeSpec { value_type: Bool, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"date::format\\\" }, argument_index: 0, expected: [Date], actual: TypeSpec { value_type: Bool, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"date::format\\\" }, argument_index: 1, expected: [Utf8], actual: TypeSpec { value_type: Bool, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"date::trunc\\\" }, argument_index: 0, expected: [Date], actual: TypeSpec { value_type: Bool, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"date::trunc\\\" }, argument_index: 1, expected: [Utf8], actual: TypeSpec { value_type: Bool, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"date::new\\\" }, argument_index: 0, expected: [Int8, Int16, Int32, Int64, Int128, Uint8, Uint16, Uint32, Uint64, Uint128], actual: TypeSpec { value_type: Bool, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"date::new\\\" }, argument_index: 1, expected: [Int8, Int16, Int32, Int64, Int128, Uint8, Uint16, Uint32, Uint64, Uint128], actual: TypeSpec { value_type: Bool, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"date::new\\\" }, argument_index: 2, expected: [Int8, Int16, Int32, Int64, Int128, Uint8, Uint16, Uint32, Uint64, Uint128], actual: TypeSpec { value_type: Bool, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"datetime::add\\\" }, argument_index: 0, expected: [DateTime], actual: TypeSpec { value_type: Bool, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"datetime::add\\\" }, argument_index: 1, expected: [Duration], actual: TypeSpec { value_type: Bool, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"datetime::subtract\\\" }, argument_index: 0, expected: [DateTime], actual: TypeSpec { value_type: Bool, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"datetime::subtract\\\" }, argument_index: 1, expected: [Duration], actual: TypeSpec { value_type: Bool, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"datetime::age\\\" }, argument_index: 0, expected: [DateTime], actual: TypeSpec { value_type: Bool, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"datetime::age\\\" }, argument_index: 1, expected: [DateTime], actual: TypeSpec { value_type: Bool, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"datetime::diff\\\" }, argument_index: 0, expected: [DateTime], actual: TypeSpec { value_type: Bool, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"datetime::diff\\\" }, argument_index: 1, expected: [DateTime], actual: TypeSpec { value_type: Bool, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"datetime::format\\\" }, argument_index: 0, expected: [DateTime], actual: TypeSpec { value_type: Bool, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"datetime::format\\\" }, argument_index: 1, expected: [Utf8], actual: TypeSpec { value_type: Bool, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"datetime::trunc\\\" }, argument_index: 0, expected: [DateTime], actual: TypeSpec { value_type: Bool, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"datetime::trunc\\\" }, argument_index: 1, expected: [Utf8], actual: TypeSpec { value_type: Bool, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"datetime::new\\\" }, argument_index: 0, expected: [Date], actual: TypeSpec { value_type: Bool, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"datetime::new\\\" }, argument_index: 1, expected: [Time], actual: TypeSpec { value_type: Bool, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"duration::add\\\" }, argument_index: 0, expected: [Duration], actual: TypeSpec { value_type: Bool, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"duration::add\\\" }, argument_index: 1, expected: [Duration], actual: TypeSpec { value_type: Bool, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"duration::subtract\\\" }, argument_index: 0, expected: [Duration], actual: TypeSpec { value_type: Bool, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"duration::subtract\\\" }, argument_index: 1, expected: [Duration], actual: TypeSpec { value_type: Bool, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"duration::format\\\" }, argument_index: 0, expected: [Duration], actual: TypeSpec { value_type: Bool, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"duration::format\\\" }, argument_index: 1, expected: [Utf8], actual: TypeSpec { value_type: Bool, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"duration::scale\\\" }, argument_index: 0, expected: [Duration], actual: TypeSpec { value_type: Bool, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"duration::scale\\\" }, argument_index: 1, expected: [Int8, Int16, Int32, Int64, Int128, Uint8, Uint16, Uint32, Uint64, Uint128], actual: TypeSpec { value_type: Bool, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"duration::trunc\\\" }, argument_index: 0, expected: [Duration], actual: TypeSpec { value_type: Bool, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"duration::trunc\\\" }, argument_index: 1, expected: [Utf8], actual: TypeSpec { value_type: Bool, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"time::add\\\" }, argument_index: 0, expected: [Time], actual: TypeSpec { value_type: Bool, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"time::add\\\" }, argument_index: 1, expected: [Duration], actual: TypeSpec { value_type: Bool, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"time::subtract\\\" }, argument_index: 0, expected: [Time], actual: TypeSpec { value_type: Bool, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"time::subtract\\\" }, argument_index: 1, expected: [Duration], actual: TypeSpec { value_type: Bool, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"time::age\\\" }, argument_index: 0, expected: [Time], actual: TypeSpec { value_type: Bool, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"time::age\\\" }, argument_index: 1, expected: [Time], actual: TypeSpec { value_type: Bool, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"time::diff\\\" }, argument_index: 0, expected: [Time], actual: TypeSpec { value_type: Bool, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"time::diff\\\" }, argument_index: 1, expected: [Time], actual: TypeSpec { value_type: Bool, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"time::format\\\" }, argument_index: 0, expected: [Time], actual: TypeSpec { value_type: Bool, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"time::format\\\" }, argument_index: 1, expected: [Utf8], actual: TypeSpec { value_type: Bool, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"time::trunc\\\" }, argument_index: 0, expected: [Time], actual: TypeSpec { value_type: Bool, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"time::trunc\\\" }, argument_index: 1, expected: [Utf8], actual: TypeSpec { value_type: Bool, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"time::new\\\" }, argument_index: 0, expected: [Int8, Int16, Int32, Int64, Int128, Uint8, Uint16, Uint32, Uint64, Uint128], actual: TypeSpec { value_type: Bool, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"time::new\\\" }, argument_index: 1, expected: [Int8, Int16, Int32, Int64, Int128, Uint8, Uint16, Uint32, Uint64, Uint128], actual: TypeSpec { value_type: Bool, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"time::new\\\" }, argument_index: 2, expected: [Int8, Int16, Int32, Int64, Int128, Uint8, Uint16, Uint32, Uint64, Uint128], actual: TypeSpec { value_type: Bool, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"time::new\\\" }, argument_index: 3, expected: [Int8, Int16, Int32, Int64, Int128, Uint8, Uint16, Uint32, Uint64, Uint128], actual: TypeSpec { value_type: Bool, optional: false } }\")",
	]);
	for (routine, args) in &samples() {
		for wrong in 0..args.len() {
			let mut bad = args.clone();
			bad[wrong] = Value::Bool(true);
			let error = both(routine, &bad).unwrap_err();
			assert!(
				error.contains("FunctionInvalidArgumentType"),
				"{} argument {wrong}: {error}",
				routine.info().name
			);
			assert!(
				error.contains(&format!("argument_index: {wrong}")),
				"{} argument {wrong}: {error}",
				routine.info().name
			);
		}
	}
}

#[test]
fn every_two_argument_routine_blames_the_first_argument_when_both_are_wrong() {
	// The column form checks argument 0 first; a value form that checks argument 1 first reports the wrong index.
	// Column form answers at 9e0748cb71, one per compared call in call order.
	let _column = column_answers(&[
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"date::add\\\" }, argument_index: 0, expected: [Date], actual: TypeSpec { value_type: Bool, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"date::subtract\\\" }, argument_index: 0, expected: [Date], actual: TypeSpec { value_type: Bool, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"date::age\\\" }, argument_index: 0, expected: [Date], actual: TypeSpec { value_type: Bool, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"date::diff\\\" }, argument_index: 0, expected: [Date], actual: TypeSpec { value_type: Bool, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"date::format\\\" }, argument_index: 0, expected: [Date], actual: TypeSpec { value_type: Bool, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"date::trunc\\\" }, argument_index: 0, expected: [Date], actual: TypeSpec { value_type: Bool, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"date::new\\\" }, argument_index: 0, expected: [Int8, Int16, Int32, Int64, Int128, Uint8, Uint16, Uint32, Uint64, Uint128], actual: TypeSpec { value_type: Bool, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"datetime::add\\\" }, argument_index: 0, expected: [DateTime], actual: TypeSpec { value_type: Bool, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"datetime::subtract\\\" }, argument_index: 0, expected: [DateTime], actual: TypeSpec { value_type: Bool, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"datetime::age\\\" }, argument_index: 0, expected: [DateTime], actual: TypeSpec { value_type: Bool, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"datetime::diff\\\" }, argument_index: 0, expected: [DateTime], actual: TypeSpec { value_type: Bool, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"datetime::format\\\" }, argument_index: 0, expected: [DateTime], actual: TypeSpec { value_type: Bool, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"datetime::trunc\\\" }, argument_index: 0, expected: [DateTime], actual: TypeSpec { value_type: Bool, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"datetime::new\\\" }, argument_index: 0, expected: [Date], actual: TypeSpec { value_type: Bool, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"duration::add\\\" }, argument_index: 0, expected: [Duration], actual: TypeSpec { value_type: Bool, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"duration::subtract\\\" }, argument_index: 0, expected: [Duration], actual: TypeSpec { value_type: Bool, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"duration::format\\\" }, argument_index: 0, expected: [Duration], actual: TypeSpec { value_type: Bool, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"duration::scale\\\" }, argument_index: 0, expected: [Duration], actual: TypeSpec { value_type: Bool, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"duration::trunc\\\" }, argument_index: 0, expected: [Duration], actual: TypeSpec { value_type: Bool, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"time::add\\\" }, argument_index: 0, expected: [Time], actual: TypeSpec { value_type: Bool, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"time::subtract\\\" }, argument_index: 0, expected: [Time], actual: TypeSpec { value_type: Bool, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"time::age\\\" }, argument_index: 0, expected: [Time], actual: TypeSpec { value_type: Bool, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"time::diff\\\" }, argument_index: 0, expected: [Time], actual: TypeSpec { value_type: Bool, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"time::format\\\" }, argument_index: 0, expected: [Time], actual: TypeSpec { value_type: Bool, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"time::trunc\\\" }, argument_index: 0, expected: [Time], actual: TypeSpec { value_type: Bool, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"time::new\\\" }, argument_index: 0, expected: [Int8, Int16, Int32, Int64, Int128, Uint8, Uint16, Uint32, Uint64, Uint128], actual: TypeSpec { value_type: Bool, optional: false } }\")",
	]);
	for (routine, args) in &samples() {
		if args.len() < 2 {
			continue;
		}
		let bad = vec![Value::Bool(true); args.len()];
		let error = both(routine, &bad).unwrap_err();
		assert!(error.contains("argument_index: 0"), "{}: {error}", routine.info().name);
	}
}

#[test]
fn date_parts_match_the_column_kernel_on_calendar_edges() {
	// The value form computes calendar parts itself; a wrong offset must not hide behind the column kernel.
	// Column form answers at 9e0748cb71, one per compared call in call order.
	let _column = column_answers(&[
		"Ok((Int32, Int32(1)))",
		"Ok((Int32, Int32(31)))",
		"Ok((Int32, Int32(29)))",
		"Ok((Int32, Int32(31)))",
		"Ok((Int32, Int32(31)))",
		"Ok((Int32, Int32(3)))",
		"Ok((Int32, Int32(31)))",
		"Ok((Int32, Int32(1)))",
		"Ok((Int32, Int32(1)))",
		"Ok((Int32, Int32(31)))",
		"Ok((Int32, Int32(15)))",
		"Ok((Int32, Int32(15)))",
		"Ok((Int32, Int32(20)))",
		"Ok((Int32, Int32(5)))",
		"Ok((Int32, Int32(30)))",
		"Ok((Int32, Int32(1)))",
		"Ok((Int32, Int32(12)))",
		"Ok((Int32, Int32(2)))",
		"Ok((Int32, Int32(12)))",
		"Ok((Int32, Int32(12)))",
		"Ok((Int32, Int32(1)))",
		"Ok((Int32, Int32(12)))",
		"Ok((Int32, Int32(3)))",
		"Ok((Int32, Int32(1)))",
		"Ok((Int32, Int32(12)))",
		"Ok((Int32, Int32(6)))",
		"Ok((Int32, Int32(7)))",
		"Ok((Int32, Int32(6)))",
		"Ok((Int32, Int32(7)))",
		"Ok((Int32, Int32(6)))",
		"Ok((Int32, Int32(1970)))",
		"Ok((Int32, Int32(1969)))",
		"Ok((Int32, Int32(2024)))",
		"Ok((Int32, Int32(2024)))",
		"Ok((Int32, Int32(2023)))",
		"Ok((Int32, Int32(2021)))",
		"Ok((Int32, Int32(2018)))",
		"Ok((Int32, Int32(1900)))",
		"Ok((Int32, Int32(1)))",
		"Ok((Int32, Int32(9999)))",
		"Ok((Int32, Int32(-4000)))",
		"Ok((Int32, Int32(1001990)))",
		"Ok((Int32, Int32(-998051)))",
		"Ok((Int32, Int32(1001990)))",
		"Ok((Int32, Int32(-998051)))",
		"Ok((Int32, Int32(1)))",
		"Ok((Int32, Int32(4)))",
		"Ok((Int32, Int32(1)))",
		"Ok((Int32, Int32(4)))",
		"Ok((Int32, Int32(4)))",
		"Ok((Int32, Int32(1)))",
		"Ok((Int32, Int32(4)))",
		"Ok((Int32, Int32(1)))",
		"Ok((Int32, Int32(1)))",
		"Ok((Int32, Int32(4)))",
		"Ok((Int32, Int32(2)))",
		"Ok((Int32, Int32(3)))",
		"Ok((Int32, Int32(2)))",
		"Ok((Int32, Int32(3)))",
		"Ok((Int32, Int32(2)))",
		"Ok((Int32, Int32(4)))",
		"Ok((Int32, Int32(3)))",
		"Ok((Int32, Int32(4)))",
		"Ok((Int32, Int32(2)))",
		"Ok((Int32, Int32(7)))",
		"Ok((Int32, Int32(7)))",
		"Ok((Int32, Int32(1)))",
		"Ok((Int32, Int32(4)))",
		"Ok((Int32, Int32(1)))",
		"Ok((Int32, Int32(5)))",
		"Ok((Int32, Int32(4)))",
		"Ok((Int32, Int32(7)))",
		"Ok((Int32, Int32(1)))",
		"Ok((Int32, Int32(4)))",
		"Ok((Int32, Int32(4)))",
		"Ok((Int32, Int32(1)))",
		"Ok((Int32, Int32(365)))",
		"Ok((Int32, Int32(60)))",
		"Ok((Int32, Int32(366)))",
		"Ok((Int32, Int32(365)))",
		"Ok((Int32, Int32(3)))",
		"Ok((Int32, Int32(365)))",
		"Ok((Int32, Int32(60)))",
		"Ok((Int32, Int32(1)))",
		"Ok((Int32, Int32(365)))",
		"Ok((Int32, Int32(167)))",
		"Ok((Int32, Int32(196)))",
		"Ok((Int32, Int32(171)))",
		"Ok((Int32, Int32(186)))",
		"Ok((Int32, Int32(181)))",
		"Ok((Int32, Int32(1)))",
		"Ok((Int32, Int32(1)))",
		"Ok((Int32, Int32(9)))",
		"Ok((Int32, Int32(1)))",
		"Ok((Int32, Int32(52)))",
		"Ok((Int32, Int32(53)))",
		"Ok((Int32, Int32(1)))",
		"Ok((Int32, Int32(9)))",
		"Ok((Int32, Int32(1)))",
		"Ok((Int32, Int32(52)))",
		"Ok((Int32, Int32(24)))",
		"Ok((Int32, Int32(28)))",
		"Ok((Int32, Int32(25)))",
		"Ok((Int32, Int32(27)))",
		"Ok((Int32, Int32(26)))",
		"Ok((Int32, Int32(31)))",
		"Ok((Int32, Int32(31)))",
		"Ok((Int32, Int32(29)))",
		"Ok((Int32, Int32(31)))",
		"Ok((Int32, Int32(31)))",
		"Ok((Int32, Int32(31)))",
		"Ok((Int32, Int32(31)))",
		"Ok((Int32, Int32(31)))",
		"Ok((Int32, Int32(31)))",
		"Ok((Int32, Int32(31)))",
		"Ok((Int32, Int32(30)))",
		"Ok((Int32, Int32(31)))",
		"Ok((Int32, Int32(30)))",
		"Ok((Int32, Int32(31)))",
		"Ok((Int32, Int32(30)))",
		"Ok((Bool, Bool(false)))",
		"Ok((Bool, Bool(false)))",
		"Ok((Bool, Bool(true)))",
		"Ok((Bool, Bool(true)))",
		"Ok((Bool, Bool(false)))",
		"Ok((Bool, Bool(false)))",
		"Ok((Bool, Bool(false)))",
		"Ok((Bool, Bool(false)))",
		"Ok((Bool, Bool(false)))",
		"Ok((Bool, Bool(false)))",
		"Ok((Bool, Bool(true)))",
		"Ok((Bool, Bool(false)))",
		"Ok((Bool, Bool(false)))",
		"Ok((Bool, Bool(false)))",
		"Ok((Bool, Bool(false)))",
		"Ok((Date, Date(Date { days_since_epoch: 30 })))",
		"Ok((Date, Date(Date { days_since_epoch: -1 })))",
		"Ok((Date, Date(Date { days_since_epoch: 19782 })))",
		"Ok((Date, Date(Date { days_since_epoch: 20088 })))",
		"Ok((Date, Date(Date { days_since_epoch: 19722 })))",
		"Ok((Date, Date(Date { days_since_epoch: 18658 })))",
		"Ok((Date, Date(Date { days_since_epoch: 17896 })))",
		"Ok((Date, Date(Date { days_since_epoch: -25478 })))",
		"Ok((Date, Date(Date { days_since_epoch: -719132 })))",
		"Ok((Date, Date(Date { days_since_epoch: 2932896 })))",
		"Ok((Date, Date(Date { days_since_epoch: -2180317 })))",
		"Ok((Date, Date(Date { days_since_epoch: 365250016 })))",
		"Ok((Date, Date(Date { days_since_epoch: -365249990 })))",
		"Ok((Date, Date(Date { days_since_epoch: 365250016 })))",
		"Ok((Date, Date(Date { days_since_epoch: -365249990 })))",
		"Ok((Date, Date(Date { days_since_epoch: 0 })))",
		"Ok((Date, Date(Date { days_since_epoch: -31 })))",
		"Ok((Date, Date(Date { days_since_epoch: 19754 })))",
		"Ok((Date, Date(Date { days_since_epoch: 20058 })))",
		"Ok((Date, Date(Date { days_since_epoch: 19692 })))",
		"Ok((Date, Date(Date { days_since_epoch: 18628 })))",
		"Ok((Date, Date(Date { days_since_epoch: 17866 })))",
		"Ok((Date, Date(Date { days_since_epoch: -25508 })))",
		"Ok((Date, Date(Date { days_since_epoch: -719162 })))",
		"Ok((Date, Date(Date { days_since_epoch: 2932866 })))",
		"Ok((Date, Date(Date { days_since_epoch: -2180346 })))",
		"Ok((Date, Date(Date { days_since_epoch: 365249986 })))",
		"Ok((Date, Date(Date { days_since_epoch: -365250019 })))",
		"Ok((Date, Date(Date { days_since_epoch: 365249986 })))",
		"Ok((Date, Date(Date { days_since_epoch: -365250019 })))",
		"Ok((Date, Date(Date { days_since_epoch: 0 })))",
		"Ok((Date, Date(Date { days_since_epoch: -365 })))",
		"Ok((Date, Date(Date { days_since_epoch: 19723 })))",
		"Ok((Date, Date(Date { days_since_epoch: 19723 })))",
		"Ok((Date, Date(Date { days_since_epoch: 19358 })))",
		"Ok((Date, Date(Date { days_since_epoch: 18628 })))",
		"Ok((Date, Date(Date { days_since_epoch: 17532 })))",
		"Ok((Date, Date(Date { days_since_epoch: -25567 })))",
		"Ok((Date, Date(Date { days_since_epoch: -719162 })))",
		"Ok((Date, Date(Date { days_since_epoch: 2932532 })))",
		"Ok((Date, Date(Date { days_since_epoch: -2180498 })))",
		"Ok((Date, Date(Date { days_since_epoch: 365249805 })))",
		"Ok((Date, Date(Date { days_since_epoch: -365250170 })))",
		"Ok((Date, Date(Date { days_since_epoch: 365249805 })))",
		"Ok((Date, Date(Date { days_since_epoch: -365250170 })))",
		"Ok((Int32, Int32(4)))",
		"Ok((Int32, Int32(3)))",
		"Ok((Int32, Int32(7)))",
		"Ok((Int32, Int32(53)))",
		"Ok((Int32, Int32(1)))",
		"Ok((Int32, Int32(366)))",
		"Ok((Int32, Int32(1)))",
		"Ok((Int32, Int32(2)))",
		"Ok((Int32, Int32(28)))",
		"Ok((Bool, Bool(true)))",
		"Ok((Date, Date(Date { days_since_epoch: 19782 })))",
		"Ok((Date, Date(Date { days_since_epoch: 19754 })))",
		"Ok((Date, Date(Date { days_since_epoch: 19723 })))",
	]);
	let edges = [
		date(1970, 1, 1),
		date(1969, 12, 31),
		date(2024, 2, 29),
		date(2024, 12, 31),
		date(2023, 12, 31),
		date(2021, 1, 3),
		date(2018, 12, 31),
		date(1900, 3, 1),
		date(1, 1, 1),
		date(9999, 12, 31),
		date(-4000, 6, 15),
		Value::Date(Date::from_days_since_epoch(365_250_000).unwrap()),
		Value::Date(Date::from_days_since_epoch(-365_250_000).unwrap()),
		Value::Date(Date::from_days_since_epoch(365_249_990).unwrap()),
		Value::Date(Date::from_days_since_epoch(-365_249_990).unwrap()),
	];
	for routine in &date_parts() {
		for edge in &edges {
			let _ = both(routine, std::slice::from_ref(edge));
		}
	}
	assert_eq!(answer(DateDayOfWeek::new(), &[date(1970, 1, 1)]), Value::Int32(4));
	assert_eq!(answer(DateDayOfWeek::new(), &[date(1969, 12, 31)]), Value::Int32(3));
	assert_eq!(answer(DateDayOfWeek::new(), &[date(2024, 12, 29)]), Value::Int32(7));
	assert_eq!(answer(DateWeek::new(), &[date(2021, 1, 3)]), Value::Int32(53));
	assert_eq!(answer(DateWeek::new(), &[date(2018, 12, 31)]), Value::Int32(1));
	assert_eq!(answer(DateDayOfYear::new(), &[date(2024, 12, 31)]), Value::Int32(366));
	assert_eq!(answer(DateQuarter::new(), &[date(2024, 3, 31)]), Value::Int32(1));
	assert_eq!(answer(DateQuarter::new(), &[date(2024, 4, 1)]), Value::Int32(2));
	assert_eq!(answer(DateDaysInMonth::new(), &[date(1900, 2, 1)]), Value::Int32(28));
	assert_eq!(answer(DateIsLeapYear::new(), &[date(2000, 1, 1)]), Value::Bool(true));
	assert_eq!(answer(DateEndOfMonth::new(), &[date(2024, 2, 10)]), date(2024, 2, 29));
	assert_eq!(answer(DateStartOfMonth::new(), &[date(2024, 2, 10)]), date(2024, 2, 1));
	assert_eq!(answer(DateStartOfYear::new(), &[date(2024, 2, 10)]), date(2024, 1, 1));
}

#[test]
fn datetime_parts_match_the_column_form_before_the_epoch() {
	// Negative nanos round toward the earlier instant; truncating toward zero gives the next second or day.
	// Column form answers at 9e0748cb71, one per compared call in call order.
	let _column = column_answers(&[
		"Ok((Date, Date(Date { days_since_epoch: -1 })))",
		"Ok((Date, Date(Date { days_since_epoch: 0 })))",
		"Ok((Date, Date(Date { days_since_epoch: 18630 })))",
		"Ok((Date, Date(Date { days_since_epoch: 17896 })))",
		"Ok((Date, Date(Date { days_since_epoch: -98557 })))",
		"Ok((Date, Date(Date { days_since_epoch: 106751 })))",
		"Ok((Date, Date(Date { days_since_epoch: -106752 })))",
		"Ok((Date, Date(Date { days_since_epoch: 106751 })))",
		"Ok((Time, Time(Time { nanos_since_midnight: 86399500000000 })))",
		"Ok((Time, Time(Time { nanos_since_midnight: 0 })))",
		"Ok((Time, Time(Time { nanos_since_midnight: 1 })))",
		"Ok((Time, Time(Time { nanos_since_midnight: 86399999999999 })))",
		"Ok((Time, Time(Time { nanos_since_midnight: 22028000000009 })))",
		"Ok((Time, Time(Time { nanos_since_midnight: 85636000000000 })))",
		"Ok((Time, Time(Time { nanos_since_midnight: 763145224192 })))",
		"Ok((Time, Time(Time { nanos_since_midnight: 85636854775807 })))",
		"Ok((Int32, Int32(31)))",
		"Ok((Int32, Int32(1)))",
		"Ok((Int32, Int32(3)))",
		"Ok((Int32, Int32(31)))",
		"Ok((Int32, Int32(28)))",
		"Ok((Int32, Int32(11)))",
		"Ok((Int32, Int32(21)))",
		"Ok((Int32, Int32(11)))",
		"Ok((Int32, Int32(23)))",
		"Ok((Int32, Int32(0)))",
		"Ok((Int32, Int32(0)))",
		"Ok((Int32, Int32(23)))",
		"Ok((Int32, Int32(6)))",
		"Ok((Int32, Int32(23)))",
		"Ok((Int32, Int32(0)))",
		"Ok((Int32, Int32(23)))",
		"Ok((Int32, Int32(59)))",
		"Ok((Int32, Int32(0)))",
		"Ok((Int32, Int32(0)))",
		"Ok((Int32, Int32(59)))",
		"Ok((Int32, Int32(7)))",
		"Ok((Int32, Int32(47)))",
		"Ok((Int32, Int32(12)))",
		"Ok((Int32, Int32(47)))",
		"Ok((Int32, Int32(12)))",
		"Ok((Int32, Int32(1)))",
		"Ok((Int32, Int32(1)))",
		"Ok((Int32, Int32(12)))",
		"Ok((Int32, Int32(2)))",
		"Ok((Int32, Int32(4)))",
		"Ok((Int32, Int32(9)))",
		"Ok((Int32, Int32(4)))",
		"Ok((Int32, Int32(500000000)))",
		"Ok((Int32, Int32(0)))",
		"Ok((Int32, Int32(1)))",
		"Ok((Int32, Int32(999999999)))",
		"Ok((Int32, Int32(9)))",
		"Ok((Int32, Int32(0)))",
		"Ok((Int32, Int32(145224192)))",
		"Ok((Int32, Int32(854775807)))",
		"Ok((Int32, Int32(59)))",
		"Ok((Int32, Int32(0)))",
		"Ok((Int32, Int32(0)))",
		"Ok((Int32, Int32(59)))",
		"Ok((Int32, Int32(8)))",
		"Ok((Int32, Int32(16)))",
		"Ok((Int32, Int32(43)))",
		"Ok((Int32, Int32(16)))",
		"Ok((Int32, Int32(1969)))",
		"Ok((Int32, Int32(1970)))",
		"Ok((Int32, Int32(2021)))",
		"Ok((Int32, Int32(2018)))",
		"Ok((Int32, Int32(1700)))",
		"Ok((Int32, Int32(2262)))",
		"Ok((Int32, Int32(1677)))",
		"Ok((Int32, Int32(2262)))",
		"Ok((Int32, Int32(4)))",
		"Ok((Int32, Int32(1)))",
		"Ok((Int32, Int32(1)))",
		"Ok((Int32, Int32(4)))",
		"Ok((Int32, Int32(1)))",
		"Ok((Int32, Int32(2)))",
		"Ok((Int32, Int32(3)))",
		"Ok((Int32, Int32(2)))",
		"Ok((Int32, Int32(3)))",
		"Ok((Int32, Int32(4)))",
		"Ok((Int32, Int32(7)))",
		"Ok((Int32, Int32(1)))",
		"Ok((Int32, Int32(7)))",
		"Ok((Int32, Int32(5)))",
		"Ok((Int32, Int32(2)))",
		"Ok((Int32, Int32(5)))",
		"Ok((Int32, Int32(365)))",
		"Ok((Int32, Int32(1)))",
		"Ok((Int32, Int32(3)))",
		"Ok((Int32, Int32(365)))",
		"Ok((Int32, Int32(59)))",
		"Ok((Int32, Int32(101)))",
		"Ok((Int32, Int32(264)))",
		"Ok((Int32, Int32(101)))",
		"Ok((Int32, Int32(1)))",
		"Ok((Int32, Int32(1)))",
		"Ok((Int32, Int32(53)))",
		"Ok((Int32, Int32(1)))",
		"Ok((Int32, Int32(8)))",
		"Ok((Int32, Int32(15)))",
		"Ok((Int32, Int32(38)))",
		"Ok((Int32, Int32(15)))",
		"Ok((Int64, Int64(-1)))",
		"Ok((Int64, Int64(0)))",
		"Ok((Int64, Int64(1609632000)))",
		"Ok((Int64, Int64(1546300799)))",
		"Ok((Int64, Int64(-8515302772)))",
		"Ok((Int64, Int64(9223372036)))",
		"Ok((Int64, Int64(-9223372037)))",
		"Ok((Int64, Int64(9223372036)))",
		"Ok((Int64, Int64(-500)))",
		"Ok((Int64, Int64(0)))",
		"Ok((Int64, Int64(1609632000000)))",
		"Ok((Int64, Int64(1546300799999)))",
		"Ok((Int64, Int64(-8515302772000)))",
		"Ok((Int64, Int64(9223372036000)))",
		"Ok((Int64, Int64(-9223372036855)))",
		"Ok((Int64, Int64(9223372036854)))",
		"Ok((Int32, Int32(1969)))",
		"Ok((Int32, Int32(23)))",
		"Ok((Int32, Int32(500000000)))",
		"Ok((Int32, Int32(3)))",
		"Ok((Date, Date(Date { days_since_epoch: -1 })))",
		"Ok((Time, Time(Time { nanos_since_midnight: 86399500000000 })))",
		"Ok((Int32, Int32(53)))",
		"Ok((Int32, Int32(4)))",
		"Ok((Int32, Int32(60)))",
	]);
	let edges = [
		datetime(1969, 12, 31, 23, 59, 59, 500_000_000),
		datetime(1970, 1, 1, 0, 0, 0, 0),
		datetime(2021, 1, 3, 0, 0, 0, 1),
		datetime(2018, 12, 31, 23, 59, 59, 999_999_999),
		datetime(1700, 2, 28, 6, 7, 8, 9),
		datetime(2262, 4, 11, 23, 47, 16, 0),
		Value::DateTime(DateTime::from_nanos(i64::MIN)),
		Value::DateTime(DateTime::from_nanos(i64::MAX)),
	];
	for routine in &datetime_parts() {
		for edge in &edges {
			let _ = both(routine, std::slice::from_ref(edge));
		}
	}
	let before = datetime(1969, 12, 31, 23, 59, 59, 500_000_000);
	assert_eq!(answer(DateTimeYear::new(), std::slice::from_ref(&before)), Value::Int32(1969));
	assert_eq!(answer(DateTimeHour::new(), std::slice::from_ref(&before)), Value::Int32(23));
	assert_eq!(answer(DateTimeNanosecond::new(), std::slice::from_ref(&before)), Value::Int32(500_000_000));
	assert_eq!(answer(DateTimeDayOfWeek::new(), std::slice::from_ref(&before)), Value::Int32(3));
	assert_eq!(answer(DateTimeDate::new(), std::slice::from_ref(&before)), date(1969, 12, 31));
	assert_eq!(answer(DateTimeTime::new(), std::slice::from_ref(&before)), time(23, 59, 59, 500_000_000));
	assert_eq!(answer(DateTimeWeek::new(), &[datetime(2021, 1, 3, 0, 0, 0, 1)]), Value::Int32(53));
	assert_eq!(answer(DateTimeQuarter::new(), &[datetime(2021, 10, 1, 0, 0, 0, 0)]), Value::Int32(4));
	assert_eq!(answer(DateTimeDayOfYear::new(), &[datetime(2021, 3, 1, 0, 0, 0, 0)]), Value::Int32(60));
}

#[test]
fn time_parts_answer_the_field_not_the_running_total() {
	// The nanosecond part is the sub second remainder; answering nanos since midnight overflows an Int32.
	// Column form answers at 9e0748cb71, one per compared call in call order.
	let _column = column_answers(&[
		"Ok((Int32, Int32(0)))",
		"Ok((Int32, Int32(23)))",
		"Ok((Int32, Int32(12)))",
		"Ok((Int32, Int32(0)))",
		"Ok((Int32, Int32(59)))",
		"Ok((Int32, Int32(34)))",
		"Ok((Int32, Int32(0)))",
		"Ok((Int32, Int32(59)))",
		"Ok((Int32, Int32(56)))",
		"Ok((Int32, Int32(0)))",
		"Ok((Int32, Int32(999999999)))",
		"Ok((Int32, Int32(789)))",
		"Ok((Int32, Int32(12)))",
		"Ok((Int32, Int32(34)))",
		"Ok((Int32, Int32(56)))",
		"Ok((Int32, Int32(789)))",
		"Ok((Int32, Int32(999999999)))",
	]);
	let edges = [time(0, 0, 0, 0), time(23, 59, 59, 999_999_999), time(12, 34, 56, 789)];
	for routine in &time_parts() {
		for edge in &edges {
			both(routine, std::slice::from_ref(edge)).unwrap();
		}
	}
	assert_eq!(answer(TimeHour::new(), &[time(12, 34, 56, 789)]), Value::Int32(12));
	assert_eq!(answer(TimeMinute::new(), &[time(12, 34, 56, 789)]), Value::Int32(34));
	assert_eq!(answer(TimeSecond::new(), &[time(12, 34, 56, 789)]), Value::Int32(56));
	assert_eq!(answer(TimeNanosecond::new(), &[time(12, 34, 56, 789)]), Value::Int32(789));
	assert_eq!(answer(TimeNanosecond::new(), &[time(23, 59, 59, 999_999_999)]), Value::Int32(999_999_999));
}

#[test]
fn date_new_answers_none_type_and_range_in_the_column_order() {
	// date::new does not propagate options: it must type check first, then range check, then answer none.
	// Column form answers at 9e0748cb71, one per compared call in call order.
	let _column = column_answers(&[
		"Ok((Date, Date(Date { days_since_epoch: 19782 })))",
		"Ok((Date, Date(Date { days_since_epoch: 19782 })))",
		"Ok((Date, Date(Date { days_since_epoch: 19782 })))",
		"Ok((Date, None { inner: Date }))",
		"Ok((Date, None { inner: Date }))",
		"Ok((Date, None { inner: Date }))",
		"Err(\"FunctionExecutionFailed { function: Internal { text: \\\"date::new\\\" }, reason: \\\"invalid date: 2023-2-29\\\" }\")",
		"Err(\"FunctionExecutionFailed { function: Internal { text: \\\"date::new\\\" }, reason: \\\"invalid date: 2024-0-29\\\" }\")",
		"Err(\"FunctionExecutionFailed { function: Internal { text: \\\"date::new\\\" }, reason: \\\"invalid date: 2024-2--1\\\" }\")",
		"Err(\"Wrapped(ValueError(Diagnostic { code: \\\"NUMBER_002\\\", rql: None, message: \\\"number out of range\\\", column: None, fragment: Internal { text: \\\"date::new\\\" }, label: Some(\\\"value 'date::new' exceeds the valid range for type Int32 (-2_147_483_648 to 2_147_483_647)\\\"), help: Some(\\\"use a value within range -2_147_483_648 to 2_147_483_647 or use a wider type\\\"), notes: [\\\"valid range: -2_147_483_648 to 2_147_483_647\\\"], cause: None, operator_chain: None }))\")",
		"Err(\"Wrapped(ValueError(Diagnostic { code: \\\"NUMBER_002\\\", rql: None, message: \\\"number out of range\\\", column: None, fragment: Internal { text: \\\"date::new\\\" }, label: Some(\\\"value 'date::new' exceeds the valid range for type Int32 (-2_147_483_648 to 2_147_483_647)\\\"), help: Some(\\\"use a value within range -2_147_483_648 to 2_147_483_647 or use a wider type\\\"), notes: [\\\"valid range: -2_147_483_648 to 2_147_483_647\\\"], cause: None, operator_chain: None }))\")",
		"Err(\"Wrapped(ValueError(Diagnostic { code: \\\"NUMBER_002\\\", rql: None, message: \\\"number out of range\\\", column: None, fragment: Internal { text: \\\"date::new\\\" }, label: Some(\\\"value 'date::new' exceeds the valid range for type Int32 (-2_147_483_648 to 2_147_483_647)\\\"), help: Some(\\\"use a value within range -2_147_483_648 to 2_147_483_647 or use a wider type\\\"), notes: [\\\"valid range: -2_147_483_648 to 2_147_483_647\\\"], cause: None, operator_chain: None }))\")",
		"Err(\"Wrapped(ValueError(Diagnostic { code: \\\"NUMBER_002\\\", rql: None, message: \\\"number out of range\\\", column: None, fragment: Internal { text: \\\"date::new\\\" }, label: Some(\\\"value 'date::new' exceeds the valid range for type Int32 (-2_147_483_648 to 2_147_483_647)\\\"), help: Some(\\\"use a value within range -2_147_483_648 to 2_147_483_647 or use a wider type\\\"), notes: [\\\"valid range: -2_147_483_648 to 2_147_483_647\\\"], cause: None, operator_chain: None }))\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"date::new\\\" }, argument_index: 1, expected: [Int8, Int16, Int32, Int64, Int128, Uint8, Uint16, Uint32, Uint64, Uint128], actual: TypeSpec { value_type: Utf8, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"date::new\\\" }, argument_index: 1, expected: [Int8, Int16, Int32, Int64, Int128, Uint8, Uint16, Uint32, Uint64, Uint128], actual: TypeSpec { value_type: Utf8, optional: false } }\")",
	]);
	let two = Value::Int32(2);
	let day = Value::Int32(29);
	assert_eq!(answer(DateNew::new(), &[Value::Int32(2024), two.clone(), day.clone()]), date(2024, 2, 29));
	assert_eq!(answer(DateNew::new(), &[Value::Int64(2024), Value::Uint8(2), Value::Int16(29)]), date(2024, 2, 29));
	assert_eq!(
		answer(DateNew::new(), &[Value::Uint128(2024), Value::Int128(2), Value::Uint64(29)]),
		date(2024, 2, 29)
	);
	assert_eq!(
		answer(DateNew::new(), &[Value::none_of(ValueType::Int32), two.clone(), day.clone()]),
		Value::none_of(ValueType::Date)
	);
	assert_eq!(
		answer(DateNew::new(), &[Value::Int32(2024), Value::none(), day.clone()]),
		Value::none_of(ValueType::Date)
	);
	assert_eq!(
		answer(DateNew::new(), &[Value::none(), Value::none(), Value::none_of(ValueType::Uint8)]),
		Value::none_of(ValueType::Date)
	);

	let invalid = failure(DateNew::new(), &[Value::Int32(2023), two.clone(), day.clone()]);
	assert!(invalid.contains("invalid date: 2023-2-29"), "{invalid}");
	let zero_month = failure(DateNew::new(), &[Value::Int32(2024), Value::Int32(0), day.clone()]);
	assert!(zero_month.contains("invalid date: 2024-0-29"), "{zero_month}");
	let negative_day = failure(DateNew::new(), &[Value::Int32(2024), two.clone(), Value::Int32(-1)]);
	assert!(negative_day.contains("invalid date: 2024-2--1"), "{negative_day}");

	let range_before_none = failure(DateNew::new(), &[Value::Int64(i64::MAX), Value::none(), day.clone()]);
	assert!(!range_before_none.contains("invalid date"), "{range_before_none}");
	failure(DateNew::new(), &[Value::Int32(1), Value::Uint32(u32::MAX), day.clone()]);
	failure(DateNew::new(), &[Value::Int32(1), two.clone(), Value::Uint128(u128::MAX)]);
	failure(DateNew::new(), &[Value::Int128(i128::MIN), two.clone(), day.clone()]);

	let type_before_range = failure(DateNew::new(), &[Value::Int64(i64::MAX), text("2"), day.clone()]);
	assert!(type_before_range.contains("argument_index: 1"), "{type_before_range}");
	let typed_none = failure(DateNew::new(), &[Value::Int32(1), Value::none_of(ValueType::Utf8), day.clone()]);
	assert!(typed_none.contains("argument_index: 1"), "{typed_none}");
	assert!(typed_none.contains("actual: TypeSpec { value_type: Utf8, optional: false }"), "{typed_none}");
}

#[test]
fn date_new_reads_an_any_value_like_the_column_cast() {
	// An Any value is cast by the column form; a value form that rejects it changes rows read from Any columns.
	// Column form answers at 9e0748cb71, one per compared call in call order.
	let _column = column_answers(&[
		"Ok((Date, Date(Date { days_since_epoch: 19782 })))",
		"Ok((Date, Date(Date { days_since_epoch: 19782 })))",
	]);
	let routine: Subject = Box::new(DateNew::new());
	let wrapped = [Value::Any(Box::new(Value::Int32(2024))), Value::Int32(2), Value::Int32(29)];
	let _ = both(&routine, &wrapped);
	let wrapped_text = [Value::Int32(2024), Value::Any(Box::new(text("2"))), Value::Int32(29)];
	let _ = both(&routine, &wrapped_text);
}

#[test]
fn integer_arguments_narrow_with_the_column_errors() {
	// An integer that does not fit must raise the same out of range text; wrapping it gives a wrong duration.
	// Column form answers at 9e0748cb71, one per compared call in call order.
	let _column = column_answers(&[
		"Err(\"FunctionExecutionFailed { function: Internal { text: \\\"duration::days\\\" }, reason: \\\"340282366920938463463374607431768211455 is out of range for Int64\\\" }\")",
		"Err(\"FunctionExecutionFailed { function: Internal { text: \\\"duration::seconds\\\" }, reason: \\\"9223372036854775808 is out of range for Int64\\\" }\")",
		"Err(\"FunctionExecutionFailed { function: Internal { text: \\\"duration::millis\\\" }, reason: \\\"18446744073709551615 is out of range for Int64\\\" }\")",
		"Err(\"FunctionExecutionFailed { function: Internal { text: \\\"datetime::from_epoch\\\" }, reason: \\\"9223372036854775808 is out of range for Int64\\\" }\")",
		"Ok((Duration, Duration(Duration { months: 0, days: 7, nanos: 0 })))",
		"Ok((Duration, Duration(Duration { months: 0, days: -14, nanos: 0 })))",
		"Ok((Duration, Duration(Duration { months: 24, days: 0, nanos: 0 })))",
		"Ok((Duration, Duration(Duration { months: -5, days: 0, nanos: 0 })))",
		"Ok((Duration, Duration(Duration { months: 0, days: 0, nanos: 7200000000000 })))",
		"Ok((Duration, Duration(Duration { months: 0, days: 0, nanos: 60000000000 })))",
		"Ok((DateTime, DateTime(DateTime { nanos: -1000000000 })))",
		"Ok((DateTime, DateTime(DateTime { nanos: 1000000 })))",
		"Err(\"Wrapped(ValueError(Diagnostic { code: \\\"TEMPORAL_024\\\", rql: None, message: \\\"duration overflow\\\", column: None, fragment: None, label: Some(\\\"9223372036854775807 days overflows Duration range\\\"), help: Some(\\\"ensure duration values are within representable range\\\"), notes: [\\\"months and days are stored as i32 (max ±2,147,483,647)\\\", \\\"sub-day time is stored as nanoseconds in i64\\\"], cause: None, operator_chain: None }))\")",
		"Err(\"Wrapped(ValueError(Diagnostic { code: \\\"TEMPORAL_024\\\", rql: None, message: \\\"duration overflow\\\", column: None, fragment: None, label: Some(\\\"9223372036854775807 years overflows Duration range\\\"), help: Some(\\\"ensure duration values are within representable range\\\"), notes: [\\\"months and days are stored as i32 (max ±2,147,483,647)\\\", \\\"sub-day time is stored as nanoseconds in i64\\\"], cause: None, operator_chain: None }))\")",
		"Err(\"Wrapped(ValueError(Diagnostic { code: \\\"TEMPORAL_024\\\", rql: None, message: \\\"duration overflow\\\", column: None, fragment: None, label: Some(\\\"-9223372036854775808 weeks overflows Duration range\\\"), help: Some(\\\"ensure duration values are within representable range\\\"), notes: [\\\"months and days are stored as i32 (max ±2,147,483,647)\\\", \\\"sub-day time is stored as nanoseconds in i64\\\"], cause: None, operator_chain: None }))\")",
		"Err(\"Wrapped(ValueError(Diagnostic { code: \\\"TEMPORAL_026\\\", rql: None, message: \\\"datetime overflow\\\", column: None, fragment: None, label: Some(\\\"9223372036854775807 seconds overflows DateTime range\\\"), help: Some(\\\"ensure datetime values are within representable range\\\"), notes: [\\\"DateTime is stored as nanoseconds since Unix epoch (i64)\\\", \\\"valid range: 1677-09-21T00:12:43.145224192Z to 2262-04-11T23:47:16.854775807Z\\\"], cause: None, operator_chain: None }))\")",
		"Err(\"Wrapped(ValueError(Diagnostic { code: \\\"TEMPORAL_026\\\", rql: None, message: \\\"datetime overflow\\\", column: None, fragment: None, label: Some(\\\"-9223372036854775808 milliseconds overflows DateTime range\\\"), help: Some(\\\"ensure datetime values are within representable range\\\"), notes: [\\\"DateTime is stored as nanoseconds since Unix epoch (i64)\\\", \\\"valid range: 1677-09-21T00:12:43.145224192Z to 2262-04-11T23:47:16.854775807Z\\\"], cause: None, operator_chain: None }))\")",
	]);
	let huge = failure(DurationDays::new(), &[Value::Uint128(u128::MAX)]);
	assert!(huge.contains("340282366920938463463374607431768211455 is out of range for Int64"), "{huge}");
	let above = failure(DurationSeconds::new(), &[Value::Int128(i64::MAX as i128 + 1)]);
	assert!(above.contains("9223372036854775808 is out of range for Int64"), "{above}");
	let unsigned = failure(DurationMillis::new(), &[Value::Uint64(u64::MAX)]);
	assert!(unsigned.contains("18446744073709551615 is out of range for Int64"), "{unsigned}");
	let fitting_wide = failure(DateTimeFromEpoch::new(), &[Value::Uint128(i64::MAX as u128 + 1)]);
	assert!(fitting_wide.contains("9223372036854775808 is out of range for Int64"), "{fitting_wide}");

	assert_eq!(answer(DurationDays::new(), &[Value::Uint128(7)]), duration(0, 7, 0));
	assert_eq!(answer(DurationWeeks::new(), &[Value::Int8(-2)]), duration(0, -14, 0));
	assert_eq!(answer(DurationYears::new(), &[Value::Uint16(2)]), duration(24, 0, 0));
	assert_eq!(answer(DurationMonths::new(), &[Value::Int128(-5)]), duration(-5, 0, 0));
	assert_eq!(answer(DurationHours::new(), &[Value::Uint32(2)]), duration(0, 0, 7_200_000_000_000));
	assert_eq!(answer(DurationMinutes::new(), &[Value::Int16(1)]), duration(0, 0, 60_000_000_000));
	assert_eq!(answer(DateTimeFromEpoch::new(), &[Value::Int8(-1)]), datetime(1969, 12, 31, 23, 59, 59, 0));
	assert_eq!(
		answer(DateTimeFromEpochMillis::new(), &[Value::Uint8(1)]),
		datetime(1970, 1, 1, 0, 0, 0, 1_000_000)
	);

	failure(DurationDays::new(), &[Value::Int64(i64::MAX)]);
	failure(DurationYears::new(), &[Value::Int64(i64::MAX)]);
	failure(DurationWeeks::new(), &[Value::Int64(i64::MIN)]);
	failure(DateTimeFromEpoch::new(), &[Value::Int64(i64::MAX)]);
	failure(DateTimeFromEpochMillis::new(), &[Value::Int64(i64::MIN)]);
}

#[test]
fn time_new_checks_every_type_before_any_range() {
	// The column form type checks all arguments first; reading argument 0 first reports a range error instead.
	// Column form answers at 9e0748cb71, one per compared call in call order.
	let _column = column_answers(&[
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"time::new\\\" }, argument_index: 1, expected: [Int8, Int16, Int32, Int64, Int128, Uint8, Uint16, Uint32, Uint64, Uint128], actual: TypeSpec { value_type: Utf8, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"time::new\\\" }, argument_index: 3, expected: [Int8, Int16, Int32, Int64, Int128, Uint8, Uint16, Uint32, Uint64, Uint128], actual: TypeSpec { value_type: Utf8, optional: false } }\")",
		"Err(\"FunctionExecutionFailed { function: Internal { text: \\\"time::new\\\" }, reason: \\\"9223372036854775807 is out of range for Int32\\\" }\")",
		"Err(\"FunctionExecutionFailed { function: Internal { text: \\\"time::new\\\" }, reason: \\\"24:0:0.0 is not a time of day\\\" }\")",
		"Err(\"FunctionExecutionFailed { function: Internal { text: \\\"time::new\\\" }, reason: \\\"1:-1:0.0 is not a time of day\\\" }\")",
		"Err(\"FunctionExecutionFailed { function: Internal { text: \\\"time::new\\\" }, reason: \\\"1:2:3.1000000000 is not a time of day\\\" }\")",
		"Ok((Time, Time(Time { nanos_since_midnight: 3723000000000 })))",
		"Ok((Time, Time(Time { nanos_since_midnight: 86399999999999 })))",
	]);
	let type_first = failure(TimeNew::new(), &[Value::Int64(i64::MAX), text("x"), Value::Int32(0)]);
	assert!(type_first.contains("FunctionInvalidArgumentType"), "{type_first}");
	assert!(type_first.contains("argument_index: 1"), "{type_first}");
	let fourth = failure(TimeNew::new(), &[Value::Int64(i64::MAX), Value::Int32(0), Value::Int32(0), text("x")]);
	assert!(fourth.contains("argument_index: 3"), "{fourth}");

	let range = failure(TimeNew::new(), &[Value::Int64(i64::MAX), Value::Int32(0), Value::Int32(0)]);
	assert!(range.contains("9223372036854775807 is out of range for Int32"), "{range}");
	let hour = failure(TimeNew::new(), &[Value::Int32(24), Value::Int32(0), Value::Int32(0)]);
	assert!(hour.contains("24:0:0.0 is not a time of day"), "{hour}");
	let negative = failure(TimeNew::new(), &[Value::Int32(1), Value::Int8(-1), Value::Int32(0)]);
	assert!(negative.contains("1:-1:0.0 is not a time of day"), "{negative}");
	let nanos = failure(
		TimeNew::new(),
		&[Value::Int32(1), Value::Int32(2), Value::Int32(3), Value::Int64(1_000_000_000)],
	);
	assert!(nanos.contains("1:2:3.1000000000 is not a time of day"), "{nanos}");

	assert_eq!(answer(TimeNew::new(), &[Value::Uint8(1), Value::Int64(2), Value::Uint128(3)]), time(1, 2, 3, 0));
	assert_eq!(
		answer(
			TimeNew::new(),
			&[Value::Int32(23), Value::Int32(59), Value::Int32(59), Value::Uint32(999_999_999)]
		),
		time(23, 59, 59, 999_999_999)
	);
}

#[test]
fn shifts_clamp_wrap_and_fail_like_the_column_form() {
	// Month arithmetic clamps the day and time arithmetic wraps at midnight; an unclamped day gives no date.
	// Column form answers at 9e0748cb71, one per compared call in call order.
	let _column = column_answers(&[
		"Ok((Date, Date(Date { days_since_epoch: 19782 })))",
		"Ok((Date, Date(Date { days_since_epoch: 19357 })))",
		"Ok((Date, Date(Date { days_since_epoch: 20090 })))",
		"Ok((Date, Date(Date { days_since_epoch: 19782 })))",
		"Ok((Date, Date(Date { days_since_epoch: 19722 })))",
		"Ok((Date, Date(Date { days_since_epoch: 20162 })))",
		"Ok((Date, Date(Date { days_since_epoch: 0 })))",
		"Ok((Date, Date(Date { days_since_epoch: 0 })))",
		"Ok((Date, Date(Date { days_since_epoch: 0 })))",
		"Ok((Date, Date(Date { days_since_epoch: 0 })))",
		"Ok((Time, Time(Time { nanos_since_midnight: 3600000000000 })))",
		"Ok((Time, Time(Time { nanos_since_midnight: 82800000000005 })))",
		"Ok((Time, Time(Time { nanos_since_midnight: 82800000000000 })))",
		"Ok((Time, Time(Time { nanos_since_midnight: 7200000000000 })))",
		"Ok((DateTime, DateTime(DateTime { nanos: 1709251200000000000 })))",
		"Ok((DateTime, DateTime(DateTime { nanos: 1709163000000000000 })))",
		"Err(\"FunctionExecutionFailed { function: Internal { text: \\\"datetime::add\\\" }, reason: \\\"datetime overflow\\\" }\")",
		"Err(\"FunctionExecutionFailed { function: Internal { text: \\\"datetime::subtract\\\" }, reason: \\\"datetime out of range\\\" }\")",
		"Err(\"FunctionExecutionFailed { function: Internal { text: \\\"datetime::diff\\\" }, reason: \\\"datetime difference out of range\\\" }\")",
		"Ok((Duration, Duration(Duration { months: 7014, days: 21, nanos: 84873709551615 })))",
	]);
	assert_eq!(answer(DateAdd::new(), &[date(2024, 1, 31), duration(1, 0, 0)]), date(2024, 2, 29));
	assert_eq!(answer(DateAdd::new(), &[date(2024, 1, 31), duration(-13, 0, 0)]), date(2022, 12, 31));
	assert_eq!(answer(DateAdd::new(), &[date(2024, 12, 31), duration(0, 1, 86_400_000_000_000)]), date(2025, 1, 2));
	assert_eq!(answer(DateSubtract::new(), &[date(2024, 3, 31), duration(1, 0, 0)]), date(2024, 2, 29));
	assert_eq!(answer(DateSubtract::new(), &[date(2024, 1, 1), duration(0, 1, 0)]), date(2023, 12, 31));
	assert_eq!(answer(DateSubtract::new(), &[date(2024, 1, 15), duration(-14, 0, 0)]), date(2025, 3, 15));
	let last = Value::Date(Date::from_days_since_epoch(365_250_000).unwrap());
	let first = Value::Date(Date::from_days_since_epoch(-365_250_000).unwrap());
	assert_eq!(answer(DateAdd::new(), &[last.clone(), duration(0, 1, 0)]), Value::Date(Date::default()));
	assert_eq!(answer(DateSubtract::new(), &[first.clone(), duration(0, 1, 0)]), Value::Date(Date::default()));
	let _ = both(&(Box::new(DateAdd::new()) as Subject), &[last, duration(12, 0, 0)]);
	let _ = both(&(Box::new(DateSubtract::new()) as Subject), &[first, duration(12, 0, 0)]);

	assert_eq!(answer(TimeAdd::new(), &[time(23, 0, 0, 0), duration(0, 0, 7_200_000_000_000)]), time(1, 0, 0, 0));
	assert_eq!(answer(TimeAdd::new(), &[time(23, 0, 0, 5), duration(9, 3, 0)]), time(23, 0, 0, 5));
	assert_eq!(
		answer(TimeSubtract::new(), &[time(1, 0, 0, 0), duration(0, 0, 7_200_000_000_000)]),
		time(23, 0, 0, 0)
	);
	assert_eq!(
		answer(TimeSubtract::new(), &[time(1, 0, 0, 0), duration(0, 0, -3_600_000_000_000)]),
		time(2, 0, 0, 0)
	);

	assert_eq!(
		answer(DateTimeAdd::new(), &[datetime(2024, 1, 31, 23, 0, 0, 0), duration(1, 0, 3_600_000_000_000)]),
		datetime(2024, 3, 1, 0, 0, 0, 0)
	);
	assert_eq!(
		answer(
			DateTimeSubtract::new(),
			&[datetime(2024, 3, 31, 0, 30, 0, 0), duration(1, 0, 3_600_000_000_000)]
		),
		datetime(2024, 2, 28, 23, 30, 0, 0)
	);
	let late = Value::DateTime(DateTime::from_nanos(i64::MAX));
	let early = Value::DateTime(DateTime::from_nanos(i64::MIN));
	failure(DateTimeAdd::new(), &[late.clone(), duration(0, 1, 0)]);
	let below = failure(DateTimeSubtract::new(), &[early.clone(), duration(0, 1, 0)]);
	assert!(below.contains("datetime out of range"), "{below}");
	let span = failure(DateTimeDiff::new(), &[late.clone(), early.clone()]);
	assert!(span.contains("datetime difference out of range"), "{span}");
	let _ = both(&(Box::new(DateTimeAge::new()) as Subject), &[late, early]);
}

#[test]
fn ages_and_differences_borrow_like_the_column_form() {
	// A negative day or nanosecond remainder borrows from the next larger unit; skipping the borrow is off by one.
	// Column form answers at 9e0748cb71, one per compared call in call order.
	let _column = column_answers(&[
		"Ok((Duration, Duration(Duration { months: 1, days: 15, nanos: 0 })))",
		"Ok((Duration, Duration(Duration { months: -3, days: 30, nanos: 0 })))",
		"Ok((Duration, Duration(Duration { months: 0, days: 29, nanos: 0 })))",
		"Ok((Duration, Duration(Duration { months: 0, days: -29, nanos: 0 })))",
		"Ok((Duration, Duration(Duration { months: 0, days: 0, nanos: 82800000000000 })))",
		"Ok((Duration, Duration(Duration { months: 11, days: 0, nanos: 86399999999999 })))",
		"Ok((Duration, Duration(Duration { months: 0, days: 0, nanos: 2000000000 })))",
		"Ok((Duration, Duration(Duration { months: 0, days: 0, nanos: -3600000000000 })))",
		"Ok((Duration, Duration(Duration { months: 0, days: 0, nanos: 3600000000001 })))",
	]);
	assert_eq!(answer(DateAge::new(), &[date(2024, 3, 1), date(2024, 1, 15)]), duration(1, 15, 0));
	assert_eq!(answer(DateAge::new(), &[date(2023, 12, 31), date(2024, 3, 1)]), duration(-3, 30, 0));
	assert_eq!(answer(DateDiff::new(), &[date(2024, 3, 1), date(2024, 2, 1)]), duration(0, 29, 0));
	assert_eq!(answer(DateDiff::new(), &[date(2024, 2, 1), date(2024, 3, 1)]), duration(0, -29, 0));
	assert_eq!(
		answer(DateTimeAge::new(), &[datetime(2024, 3, 1, 1, 0, 0, 0), datetime(2024, 2, 29, 2, 0, 0, 0)]),
		duration(0, 0, 82_800_000_000_000)
	);
	assert_eq!(
		answer(DateTimeAge::new(), &[datetime(2024, 1, 1, 0, 0, 0, 0), datetime(2023, 1, 31, 0, 0, 0, 1)]),
		duration(11, 0, 86_399_999_999_999)
	);
	assert_eq!(
		answer(DateTimeDiff::new(), &[datetime(1970, 1, 1, 0, 0, 1, 0), datetime(1969, 12, 31, 23, 59, 59, 0)]),
		duration(0, 0, 2_000_000_000)
	);
	assert_eq!(answer(TimeAge::new(), &[time(1, 0, 0, 0), time(2, 0, 0, 0)]), duration(0, 0, -3_600_000_000_000));
	assert_eq!(answer(TimeDiff::new(), &[time(2, 0, 0, 1), time(1, 0, 0, 0)]), duration(0, 0, 3_600_000_000_001));
}

#[test]
fn formats_and_truncations_keep_their_texts_and_errors() {
	// A format or precision the routine does not know is an error with a fixed text, never an empty answer.
	// Column form answers at 9e0748cb71, one per compared call in call order.
	let _column = column_answers(&[
		"Ok((Utf8, Utf8(\"2024-03-01 061 %\")))",
		"Err(\"FunctionExecutionFailed { function: Internal { text: \\\"date::format\\\" }, reason: \\\"invalid format specifier: '%H'\\\" }\")",
		"Err(\"FunctionExecutionFailed { function: Internal { text: \\\"date::format\\\" }, reason: \\\"unexpected end of format string after '%'\\\" }\")",
		"Ok((Utf8, Utf8(\"2024-03-01T04:05:06.123|123456|123456789|061\")))",
		"Err(\"FunctionExecutionFailed { function: Internal { text: \\\"datetime::format\\\" }, reason: \\\"invalid format specifier: '%3' (expected '%3f')\\\" }\")",
		"Ok((Utf8, Utf8(\"04-05-06 000000\")))",
		"Err(\"FunctionExecutionFailed { function: Internal { text: \\\"time::format\\\" }, reason: \\\"invalid format specifier: '%6' (expected '%6f')\\\" }\")",
		"Ok((Utf8, Utf8(\"2 2 4 2 3 4 000000005\")))",
		"Err(\"FunctionExecutionFailed { function: Internal { text: \\\"duration::format\\\" }, reason: \\\"invalid format specifier: '%y'\\\" }\")",
		"Ok((Utf8, Utf8(\"1.50s\")))",
		"Ok((Utf8, Utf8(\"0s\")))",
		"Ok((Utf8, Utf8(\"-1.00d\")))",
		"Ok((Date, Date(Date { days_since_epoch: 19723 })))",
		"Ok((Date, Date(Date { days_since_epoch: 19783 })))",
		"Err(\"FunctionExecutionFailed { function: Internal { text: \\\"date::trunc\\\" }, reason: \\\"invalid precision: 'day'\\\" }\")",
		"Ok((DateTime, DateTime(DateTime { nanos: 1704067200000000000 })))",
		"Ok((DateTime, DateTime(DateTime { nanos: 1709251200000000000 })))",
		"Ok((DateTime, DateTime(DateTime { nanos: 1709251200000000000 })))",
		"Ok((DateTime, DateTime(DateTime { nanos: 1709265600000000000 })))",
		"Ok((DateTime, DateTime(DateTime { nanos: 1709265900000000000 })))",
		"Ok((DateTime, DateTime(DateTime { nanos: 1709265906000000000 })))",
		"Err(\"FunctionExecutionFailed { function: Internal { text: \\\"datetime::trunc\\\" }, reason: \\\"invalid precision: 'millis'\\\" }\")",
		"Ok((Time, Time(Time { nanos_since_midnight: 14400000000000 })))",
		"Ok((Time, Time(Time { nanos_since_midnight: 14700000000000 })))",
		"Ok((Time, Time(Time { nanos_since_midnight: 14706000000000 })))",
		"Err(\"FunctionExecutionFailed { function: Internal { text: \\\"time::trunc\\\" }, reason: \\\"invalid precision: 'day'\\\" }\")",
		"Ok((Duration, Duration(Duration { months: 24, days: 0, nanos: 0 })))",
		"Ok((Duration, Duration(Duration { months: 26, days: 0, nanos: 0 })))",
		"Ok((Duration, Duration(Duration { months: 26, days: 4, nanos: 0 })))",
		"Ok((Duration, Duration(Duration { months: 26, days: 4, nanos: 7200000000000 })))",
		"Ok((Duration, Duration(Duration { months: 26, days: 4, nanos: 7380000000000 })))",
		"Ok((Duration, Duration(Duration { months: 26, days: 4, nanos: 7384000000000 })))",
		"Ok((Duration, Duration(Duration { months: 26, days: 4, nanos: 7384123000000 })))",
		"Err(\"FunctionExecutionFailed { function: Internal { text: \\\"duration::trunc\\\" }, reason: \\\"invalid precision: 'week'\\\" }\")",
	]);
	assert_eq!(answer(DateFormat::new(), &[date(2024, 3, 1), text("%Y-%m-%d %j %%")]), text("2024-03-01 061 %"));
	let unknown = failure(DateFormat::new(), &[date(2024, 3, 1), text("%H")]);
	assert!(unknown.contains("invalid format specifier: '%H'"), "{unknown}");
	let dangling = failure(DateFormat::new(), &[date(2024, 3, 1), text("%Y%")]);
	assert!(dangling.contains("unexpected end of format string after '%'"), "{dangling}");

	let instant = datetime(2024, 3, 1, 4, 5, 6, 123_456_789);
	assert_eq!(
		answer(DateTimeFormat::new(), &[instant.clone(), text("%Y-%m-%dT%H:%M:%S.%3f|%6f|%f|%j")]),
		text("2024-03-01T04:05:06.123|123456|123456789|061")
	);
	let partial = failure(DateTimeFormat::new(), &[instant.clone(), text("%3x")]);
	assert!(partial.contains("invalid format specifier: '%3' (expected '%3f')"), "{partial}");
	assert_eq!(answer(TimeFormat::new(), &[time(4, 5, 6, 7), text("%H-%M-%S %6f")]), text("04-05-06 000000"));
	let micros = failure(TimeFormat::new(), &[time(4, 5, 6, 7), text("%6")]);
	assert!(micros.contains("invalid format specifier: '%6' (expected '%6f')"), "{micros}");
	assert_eq!(
		answer(DurationFormat::new(), &[duration(26, 3, 93_784_000_000_005), text("%Y %M %D %h %m %s %f")]),
		text("2 2 4 2 3 4 000000005")
	);
	let years = failure(DurationFormat::new(), &[duration(1, 1, 1), text("%y")]);
	assert!(years.contains("invalid format specifier: '%y'"), "{years}");
	assert_eq!(answer(DurationHumanize::new(), &[duration(0, 0, 1_500_000_000)]), text("1.50s"));
	assert_eq!(answer(DurationHumanize::new(), &[duration(0, 0, 0)]), text("0s"));
	assert_eq!(answer(DurationHumanize::new(), &[duration(0, -1, 0)]), text("-1.00d"));

	assert_eq!(answer(DateTrunc::new(), &[date(2024, 3, 15), text("year")]), date(2024, 1, 1));
	assert_eq!(answer(DateTrunc::new(), &[date(2024, 3, 15), text("month")]), date(2024, 3, 1));
	let day = failure(DateTrunc::new(), &[date(2024, 3, 15), text("day")]);
	assert!(day.contains("invalid precision: 'day'"), "{day}");
	for (precision, expected) in [
		("year", datetime(2024, 1, 1, 0, 0, 0, 0)),
		("month", datetime(2024, 3, 1, 0, 0, 0, 0)),
		("day", datetime(2024, 3, 1, 0, 0, 0, 0)),
		("hour", datetime(2024, 3, 1, 4, 0, 0, 0)),
		("minute", datetime(2024, 3, 1, 4, 5, 0, 0)),
		("second", datetime(2024, 3, 1, 4, 5, 6, 0)),
	] {
		assert_eq!(answer(DateTimeTrunc::new(), &[instant.clone(), text(precision)]), expected, "{precision}");
	}
	let millis = failure(DateTimeTrunc::new(), &[instant, text("millis")]);
	assert!(millis.contains("invalid precision: 'millis'"), "{millis}");
	for (precision, expected) in
		[("hour", time(4, 0, 0, 0)), ("minute", time(4, 5, 0, 0)), ("second", time(4, 5, 6, 0))]
	{
		assert_eq!(answer(TimeTrunc::new(), &[time(4, 5, 6, 7), text(precision)]), expected, "{precision}");
	}
	let daily = failure(TimeTrunc::new(), &[time(4, 5, 6, 7), text("day")]);
	assert!(daily.contains("invalid precision: 'day'"), "{daily}");
	let whole = duration(26, 3, 93_784_123_456_789);
	for (precision, expected) in [
		("year", duration(24, 0, 0)),
		("month", duration(26, 0, 0)),
		("day", duration(26, 4, 0)),
		("hour", duration(26, 3, 93_600_000_000_000)),
		("minute", duration(26, 3, 93_780_000_000_000)),
		("second", duration(26, 3, 93_784_000_000_000)),
		("millis", duration(26, 3, 93_784_123_000_000)),
	] {
		assert_eq!(answer(DurationTrunc::new(), &[whole.clone(), text(precision)]), expected, "{precision}");
	}
	let weekly = failure(DurationTrunc::new(), &[whole, text("week")]);
	assert!(weekly.contains("invalid precision: 'week'"), "{weekly}");
}

#[test]
fn duration_arithmetic_fails_on_overflow_like_the_column_form() {
	// Duration arithmetic is checked; a wrapping add or multiply answers a wrong span instead of an error.
	// Column form answers at 9e0748cb71, one per compared call in call order.
	let _column = column_answers(&[
		"Ok((Duration, Duration(Duration { months: 11, days: 22, nanos: 33 })))",
		"Ok((Duration, Duration(Duration { months: -9, days: -18, nanos: -27 })))",
		"Ok((Duration, Duration(Duration { months: -3, days: -6, nanos: -9 })))",
		"Ok((Duration, Duration(Duration { months: 2, days: 4, nanos: 6 })))",
		"Ok((Duration, Duration(Duration { months: -1, days: 2, nanos: 3 })))",
		"Ok((Int32, Int32(1)))",
		"Ok((Int32, Int32(-2)))",
		"Ok((Int64, Int64(-3)))",
		"Err(\"Wrapped(ValueError(Diagnostic { code: \\\"TEMPORAL_024\\\", rql: None, message: \\\"duration overflow\\\", column: None, fragment: None, label: Some(\\\"the months component overflows Duration range\\\"), help: Some(\\\"ensure duration values are within representable range\\\"), notes: [\\\"months and days are stored as i32 (max ±2,147,483,647)\\\", \\\"sub-day time is stored as nanoseconds in i64\\\"], cause: None, operator_chain: None }))\")",
		"Err(\"Wrapped(ValueError(Diagnostic { code: \\\"TEMPORAL_024\\\", rql: None, message: \\\"duration overflow\\\", column: None, fragment: None, label: Some(\\\"the months component overflows Duration range\\\"), help: Some(\\\"ensure duration values are within representable range\\\"), notes: [\\\"months and days are stored as i32 (max ±2,147,483,647)\\\", \\\"sub-day time is stored as nanoseconds in i64\\\"], cause: None, operator_chain: None }))\")",
		"Err(\"Wrapped(ValueError(Diagnostic { code: \\\"TEMPORAL_024\\\", rql: None, message: \\\"duration overflow\\\", column: None, fragment: None, label: Some(\\\"the months component overflows Duration range\\\"), help: Some(\\\"ensure duration values are within representable range\\\"), notes: [\\\"months and days are stored as i32 (max ±2,147,483,647)\\\", \\\"sub-day time is stored as nanoseconds in i64\\\"], cause: None, operator_chain: None }))\")",
		"Err(\"FunctionExecutionFailed { function: Internal { text: \\\"duration::scale\\\" }, reason: \\\"340282366920938463463374607431768211455 is out of range for Int64\\\" }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"duration::scale\\\" }, argument_index: 0, expected: [Duration], actual: TypeSpec { value_type: Utf8, optional: false } }\")",
	]);
	assert_eq!(answer(DurationAdd::new(), &[duration(1, 2, 3), duration(10, 20, 30)]), duration(11, 22, 33));
	assert_eq!(answer(DurationSubtract::new(), &[duration(1, 2, 3), duration(10, 20, 30)]), duration(-9, -18, -27));
	assert_eq!(answer(DurationScale::new(), &[duration(1, 2, 3), Value::Int8(-3)]), duration(-3, -6, -9));
	assert_eq!(answer(DurationScale::new(), &[duration(1, 2, 3), Value::Uint128(2)]), duration(2, 4, 6));
	assert_eq!(answer(DurationNegate::new(), &[duration(1, -2, -3)]), duration(-1, 2, 3));
	assert_eq!(answer(DurationGetMonths::new(), &[duration(1, -2, -3)]), Value::Int32(1));
	assert_eq!(answer(DurationGetDays::new(), &[duration(1, -2, -3)]), Value::Int32(-2));
	assert_eq!(answer(DurationGetNanos::new(), &[duration(1, -2, -3)]), Value::Int64(-3));

	let most = Value::Duration(Duration::new(i32::MAX, 0, 0).unwrap());
	let _ = both(&(Box::new(DurationAdd::new()) as Subject), &[most.clone(), duration(1, 0, 0)]);
	let _ = both(&(Box::new(DurationSubtract::new()) as Subject), &[duration(-2, 0, 0), most.clone()]);
	let _ = both(&(Box::new(DurationScale::new()) as Subject), &[most, Value::Int64(2)]);
	let scalar = failure(DurationScale::new(), &[duration(1, 0, 0), Value::Uint128(u128::MAX)]);
	assert!(scalar.contains("is out of range for Int64"), "{scalar}");
	let order = failure(DurationScale::new(), &[text("x"), Value::Uint128(u128::MAX)]);
	assert!(order.contains("argument_index: 0"), "{order}");
}

#[test]
fn now_routines_read_the_runtime_clock_once_per_value() {
	// The value form of a now routine must answer the clock of the context, typed as declared, with no argument.
	// Column form answers at 9e0748cb71, one per compared call in call order.
	let _column = column_answers(&[
		"Ok((Int64, Int64(1700000000123)))",
		"Ok((DateTime, DateTime(DateTime { nanos: 1700000000123000000 })))",
		"Ok((Date, Date(Date { days_since_epoch: 19675 })))",
		"Ok((Time, Time(Time { nanos_since_midnight: 80000123000000 })))",
	]);
	let instant = DateTime::from_epoch_millis(CLOCK_MILLIS as i64).unwrap();
	assert_eq!(answer(Now::new(), &[]), Value::Int64(CLOCK_MILLIS as i64));
	assert_eq!(answer(DateTimeNow::new(), &[]), Value::DateTime(instant));
	assert_eq!(answer(DateNow::new(), &[]), Value::Date(instant.date()));
	assert_eq!(answer(TimeNow::new(), &[]), Value::Time(instant.time()));
}
