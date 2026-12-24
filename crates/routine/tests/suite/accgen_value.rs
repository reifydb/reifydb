// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{cell::RefCell, collections::VecDeque, sync::LazyLock, thread};

use reifydb_codec::row::view::{RowOverlayIndex, RowSlot};
use reifydb_model::value::group::GroupId;
use reifydb_routine::function::{
	math::{avg::Avg, count::Count, max::Max, min::Min, sum::Sum},
	series::GenerateSeries,
	stats::{approx_percentile::ApproxPercentile, digest::StatsDigest},
};
use reifydb_routine_abi::{
	Function, Generator, LiteralArgument, LiteralKind,
	context::{FunctionContext, GeneratorContext},
};
use reifydb_runtime::context::{RuntimeContext, statement::StatementContext};
use reifydb_value::{
	fragment::Fragment,
	value::{
		Value,
		constraint::{precision::Precision, scale::Scale},
		decimal::Decimal,
		duration::Duration,
		identity::IdentityId,
		value_type::{ValueType, type_spec::TypeSpec},
	},
};

type Finalized = Result<(TypeSpec, Vec<(GroupId, Value)>), String>;

fn ctx() -> FunctionContext<'static> {
	static RUNTIME: LazyLock<RuntimeContext> = LazyLock::new(|| RuntimeContext::testing(0, 0));
	static STATEMENT: LazyLock<StatementContext> = LazyLock::new(|| StatementContext {
		time: RUNTIME.clock.now(),
	});
	FunctionContext {
		fragment: Fragment::internal("call"),
		identity: IdentityId::root(),
		runtime_context: &RUNTIME,
		statement: &STATEMENT,
		input_types: &[],
	}
}

fn optional(value_type: ValueType) -> TypeSpec {
	TypeSpec::optional(value_type)
}

fn decimal_type(precision: u8, scale: u8) -> ValueType {
	ValueType::decimal(Precision::new(precision), Scale::new(scale))
}

fn decimal(text: &str) -> Value {
	Value::Decimal(Decimal::parse(text).expect("the test decimal parses"))
}

fn column(spec: TypeSpec, values: &[Value]) -> Vec<Value> {
	// A none of an untyped column cannot go through a typed builder, so it is built as the untyped column.
	if spec.value_type == ValueType::Any {
		return none(values.len());
	}
	values.to_vec()
}

fn none(len: usize) -> Vec<Value> {
	vec![Value::none(); len]
}

fn accuracy() -> Vec<LiteralArgument> {
	vec![LiteralArgument {
		kind: LiteralKind::Number,
		fragment: Fragment::internal("0.01"),
	}]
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

fn per_row(function: &dyn Function, literals: &[LiteralArgument], column: &[Value], groups: &[u32]) -> Finalized {
	// The per-value form sees the same rows one at a time, in row order.
	let mut accumulator = function.accumulator(&mut ctx(), literals).unwrap().expect("an aggregate");
	for (row, group) in groups.iter().enumerate() {
		accumulator.update(GroupId(*group), &[column[row].clone()]).map_err(|error| format!("{error:?}"))?;
	}
	accumulator.finalize().map_err(|error| format!("{error:?}"))
}

fn per_value(function: &dyn Function, args: &[Value]) -> Result<(ValueType, Value), String> {
	let value = function.execute(&mut ctx(), args).map_err(|error| format!("{error:?}"))?;
	Ok((value.get_type(), value))
}

fn digest_of(values: &[Value]) -> Value {
	let mut accumulator = StatsDigest::new().accumulator(&mut ctx(), &accuracy()).unwrap().expect("an aggregate");
	for value in values {
		accumulator.update(GroupId(0), std::slice::from_ref(value)).unwrap();
	}
	let (_, mut digests) = accumulator.finalize().unwrap();
	digests.remove(0).1
}

fn duration(seconds: i64) -> Value {
	Value::Duration(Duration::from_seconds(seconds).expect("the test duration is in range"))
}

#[test]
fn accumulators_answer_per_row_what_they_answer_per_batch() {
	// A per-row form that types a none, wraps the result type, orders groups or merges differently changes results.
	// Column form answers at 9e0748cb71, one per compared call in call order.
	let _column = column_answers(&[
		"Ok((TypeSpec { value_type: Int64, optional: false }, [(GroupId(0), Int64(2)), (GroupId(1), Int64(0))]))",
		"Ok((TypeSpec { value_type: Int64, optional: false }, [(GroupId(0), Int64(2)), (GroupId(1), Int64(0))]))",
		"Ok((TypeSpec { value_type: Int64, optional: false }, [(GroupId(0), Int64(2)), (GroupId(1), Int64(2))]))",
		"Ok((TypeSpec { value_type: Int64, optional: false }, [(GroupId(0), Int64(2))]))",
		"Ok((TypeSpec { value_type: Int64, optional: false }, [(GroupId(0), Int64(0)), (GroupId(2), Int64(2))]))",
		"Ok((TypeSpec { value_type: Int64, optional: false }, [(GroupId(0), Int64(2))]))",
		"Ok((TypeSpec { value_type: Int64, optional: false }, [(GroupId(0), Int64(2)), (GroupId(1), Int64(0))]))",
		"Ok((TypeSpec { value_type: Int64, optional: false }, [(GroupId(0), Int64(2)), (GroupId(1), Int64(1))]))",
		"Ok((TypeSpec { value_type: Int64, optional: false }, [(GroupId(0), Int64(2))]))",
		"Ok((TypeSpec { value_type: Int64, optional: false }, [(GroupId(0), Int64(0))]))",
		"Ok((TypeSpec { value_type: Int64, optional: false }, [(GroupId(0), Int64(0)), (GroupId(1), Int64(0))]))",
		"Ok((TypeSpec { value_type: Int64, optional: true }, [(GroupId(0), Int64(-2)), (GroupId(1), None { inner: Int64 })]))",
		"Ok((TypeSpec { value_type: Int64, optional: true }, [(GroupId(0), Int64(-2)), (GroupId(1), None { inner: Int64 })]))",
		"Ok((TypeSpec { value_type: Int16, optional: false }, [(GroupId(0), Int16(109)), (GroupId(1), Int16(97))]))",
		"Ok((TypeSpec { value_type: Uint128, optional: false }, [(GroupId(0), Uint128(36893488147419103230))]))",
		"Ok((TypeSpec { value_type: Float64, optional: true }, [(GroupId(0), None { inner: Float64 }), (GroupId(2), Float64(OrderedF64(-0.75)))]))",
		"Ok((TypeSpec { value_type: Float32, optional: false }, [(GroupId(0), Float32(OrderedF32(1.75)))]))",
		"Ok((TypeSpec { value_type: Decimal { precision: Precision(76), scale: Scale(2) }, optional: true }, [(GroupId(0), Decimal(Decimal { unscaled: 125, scale: 2, precision: 76 })), (GroupId(1), None { inner: Decimal { precision: Precision(76), scale: Scale(2) } })]))",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"call\\\" }, argument_index: 0, expected: [Int8, Int16, Int32, Int64, Int128, Uint8, Uint16, Uint32, Uint64, Uint128, Float32, Float64, Decimal { precision: Precision(76), scale: Scale(10) }], actual: TypeSpec { value_type: Duration, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"call\\\" }, argument_index: 0, expected: [Int8, Int16, Int32, Int64, Int128, Uint8, Uint16, Uint32, Uint64, Uint128, Float32, Float64, Decimal { precision: Precision(76), scale: Scale(10) }], actual: TypeSpec { value_type: Utf8, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"call\\\" }, argument_index: 0, expected: [Int8, Int16, Int32, Int64, Int128, Uint8, Uint16, Uint32, Uint64, Uint128, Float32, Float64, Decimal { precision: Precision(76), scale: Scale(10) }], actual: TypeSpec { value_type: Utf8, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"call\\\" }, argument_index: 0, expected: [Int8, Int16, Int32, Int64, Int128, Uint8, Uint16, Uint32, Uint64, Uint128, Float32, Float64, Decimal { precision: Precision(76), scale: Scale(10) }], actual: TypeSpec { value_type: Any, optional: false } }\")",
		"Ok((TypeSpec { value_type: Int32, optional: true }, [(GroupId(0), Int32(-7)), (GroupId(1), None { inner: Int32 })]))",
		"Ok((TypeSpec { value_type: Int32, optional: true }, [(GroupId(0), Int32(-7)), (GroupId(1), None { inner: Int32 })]))",
		"Ok((TypeSpec { value_type: Int8, optional: false }, [(GroupId(0), Int8(9)), (GroupId(1), Int8(-3))]))",
		"Ok((TypeSpec { value_type: Uint64, optional: false }, [(GroupId(0), Uint64(18446744073709551615))]))",
		"Ok((TypeSpec { value_type: Float64, optional: true }, [(GroupId(0), None { inner: Float64 }), (GroupId(2), Float64(OrderedF64(-2.25)))]))",
		"Ok((TypeSpec { value_type: Float32, optional: false }, [(GroupId(0), Float32(OrderedF32(0.25)))]))",
		"Ok((TypeSpec { value_type: Decimal { precision: Precision(3), scale: Scale(2) }, optional: true }, [(GroupId(0), Decimal(Decimal { unscaled: -25, scale: 2, precision: 3 })), (GroupId(1), None { inner: Decimal { precision: Precision(3), scale: Scale(2) } })]))",
		"Ok((TypeSpec { value_type: Duration, optional: false }, [(GroupId(0), Duration(Duration { months: 0, days: 0, nanos: 5000000000 })), (GroupId(1), Duration(Duration { months: 0, days: 0, nanos: 2000000000 }))]))",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"call\\\" }, argument_index: 0, expected: [Int8, Int16, Int32, Int64, Int128, Uint8, Uint16, Uint32, Uint64, Uint128, Float32, Float64, Decimal { precision: Precision(76), scale: Scale(10) }], actual: TypeSpec { value_type: Utf8, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"call\\\" }, argument_index: 0, expected: [Int8, Int16, Int32, Int64, Int128, Uint8, Uint16, Uint32, Uint64, Uint128, Float32, Float64, Decimal { precision: Precision(76), scale: Scale(10) }], actual: TypeSpec { value_type: Utf8, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"call\\\" }, argument_index: 0, expected: [Int8, Int16, Int32, Int64, Int128, Uint8, Uint16, Uint32, Uint64, Uint128, Float32, Float64, Decimal { precision: Precision(76), scale: Scale(10) }], actual: TypeSpec { value_type: Any, optional: false } }\")",
		"Ok((TypeSpec { value_type: Int32, optional: true }, [(GroupId(0), Int32(5)), (GroupId(1), None { inner: Int32 })]))",
		"Ok((TypeSpec { value_type: Int32, optional: true }, [(GroupId(0), Int32(5)), (GroupId(1), None { inner: Int32 })]))",
		"Ok((TypeSpec { value_type: Int8, optional: false }, [(GroupId(0), Int8(100)), (GroupId(1), Int8(100))]))",
		"Ok((TypeSpec { value_type: Uint64, optional: false }, [(GroupId(0), Uint64(18446744073709551615))]))",
		"Ok((TypeSpec { value_type: Float64, optional: true }, [(GroupId(0), None { inner: Float64 }), (GroupId(2), Float64(OrderedF64(1.5)))]))",
		"Ok((TypeSpec { value_type: Float32, optional: false }, [(GroupId(0), Float32(OrderedF32(1.5)))]))",
		"Ok((TypeSpec { value_type: Decimal { precision: Precision(3), scale: Scale(2) }, optional: true }, [(GroupId(0), Decimal(Decimal { unscaled: 150, scale: 2, precision: 3 })), (GroupId(1), None { inner: Decimal { precision: Precision(3), scale: Scale(2) } })]))",
		"Ok((TypeSpec { value_type: Duration, optional: false }, [(GroupId(0), Duration(Duration { months: 0, days: 0, nanos: 9000000000 })), (GroupId(1), Duration(Duration { months: 0, days: 0, nanos: 2000000000 }))]))",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"call\\\" }, argument_index: 0, expected: [Int8, Int16, Int32, Int64, Int128, Uint8, Uint16, Uint32, Uint64, Uint128, Float32, Float64, Decimal { precision: Precision(76), scale: Scale(10) }], actual: TypeSpec { value_type: Utf8, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"call\\\" }, argument_index: 0, expected: [Int8, Int16, Int32, Int64, Int128, Uint8, Uint16, Uint32, Uint64, Uint128, Float32, Float64, Decimal { precision: Precision(76), scale: Scale(10) }], actual: TypeSpec { value_type: Utf8, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"call\\\" }, argument_index: 0, expected: [Int8, Int16, Int32, Int64, Int128, Uint8, Uint16, Uint32, Uint64, Uint128, Float32, Float64, Decimal { precision: Precision(76), scale: Scale(10) }], actual: TypeSpec { value_type: Any, optional: false } }\")",
		"Ok((TypeSpec { value_type: Decimal { precision: Precision(76), scale: Scale(6) }, optional: true }, [(GroupId(0), Decimal(Decimal { unscaled: -1000000, scale: 6, precision: 76 })), (GroupId(1), None { inner: Decimal { precision: Precision(76), scale: Scale(6) } })]))",
		"Ok((TypeSpec { value_type: Decimal { precision: Precision(76), scale: Scale(6) }, optional: true }, [(GroupId(0), Decimal(Decimal { unscaled: -1000000, scale: 6, precision: 76 })), (GroupId(1), None { inner: Decimal { precision: Precision(76), scale: Scale(6) } })]))",
		"Ok((TypeSpec { value_type: Decimal { precision: Precision(76), scale: Scale(6) }, optional: false }, [(GroupId(0), Decimal(Decimal { unscaled: 54500000, scale: 6, precision: 76 })), (GroupId(1), Decimal(Decimal { unscaled: 48500000, scale: 6, precision: 76 }))]))",
		"Ok((TypeSpec { value_type: Decimal { precision: Precision(76), scale: Scale(6) }, optional: false }, [(GroupId(0), Decimal(Decimal { unscaled: 18446744073709551615000000, scale: 6, precision: 76 }))]))",
		"Ok((TypeSpec { value_type: Float64, optional: true }, [(GroupId(0), None { inner: Float64 }), (GroupId(2), Float64(OrderedF64(-0.375)))]))",
		"Ok((TypeSpec { value_type: Float32, optional: false }, [(GroupId(0), Float32(OrderedF32(0.875)))]))",
		"Ok((TypeSpec { value_type: Decimal { precision: Precision(76), scale: Scale(6) }, optional: true }, [(GroupId(0), Decimal(Decimal { unscaled: 625000, scale: 6, precision: 76 })), (GroupId(1), None { inner: Decimal { precision: Precision(76), scale: Scale(6) } })]))",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"call\\\" }, argument_index: 0, expected: [Int8, Int16, Int32, Int64, Int128, Uint8, Uint16, Uint32, Uint64, Uint128, Float32, Float64, Decimal { precision: Precision(76), scale: Scale(10) }], actual: TypeSpec { value_type: Duration, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"call\\\" }, argument_index: 0, expected: [Int8, Int16, Int32, Int64, Int128, Uint8, Uint16, Uint32, Uint64, Uint128, Float32, Float64, Decimal { precision: Precision(76), scale: Scale(10) }], actual: TypeSpec { value_type: Utf8, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"call\\\" }, argument_index: 0, expected: [Int8, Int16, Int32, Int64, Int128, Uint8, Uint16, Uint32, Uint64, Uint128, Float32, Float64, Decimal { precision: Precision(76), scale: Scale(10) }], actual: TypeSpec { value_type: Utf8, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"call\\\" }, argument_index: 0, expected: [Int8, Int16, Int32, Int64, Int128, Uint8, Uint16, Uint32, Uint64, Uint128, Float32, Float64, Decimal { precision: Precision(76), scale: Scale(10) }], actual: TypeSpec { value_type: Any, optional: false } }\")",
		"Ok((TypeSpec { value_type: Digest { inner: TypeSpec { value_type: Int32, optional: false }, accuracy: 10000 }, optional: true }, [(GroupId(0), Digest(Digest { inner: Int32, accuracy: 10000, value_type: Digest { inner: TypeSpec { value_type: Int32, optional: false }, accuracy: 10000 }, negative: {98: 1}, zero: 0, positive: {81: 1}, negative_infinity: 0, positive_infinity: 0 })), (GroupId(1), None { inner: Digest { inner: TypeSpec { value_type: Int32, optional: false }, accuracy: 10000 } })]))",
		"Ok((TypeSpec { value_type: Digest { inner: TypeSpec { value_type: Int32, optional: false }, accuracy: 10000 }, optional: true }, [(GroupId(0), Digest(Digest { inner: Int32, accuracy: 10000, value_type: Digest { inner: TypeSpec { value_type: Int32, optional: false }, accuracy: 10000 }, negative: {98: 1}, zero: 0, positive: {81: 1}, negative_infinity: 0, positive_infinity: 0 })), (GroupId(1), None { inner: Digest { inner: TypeSpec { value_type: Int32, optional: false }, accuracy: 10000 } })]))",
		"Ok((TypeSpec { value_type: Digest { inner: TypeSpec { value_type: Int8, optional: false }, accuracy: 10000 }, optional: false }, [(GroupId(0), Digest(Digest { inner: Int8, accuracy: 10000, value_type: Digest { inner: TypeSpec { value_type: Int8, optional: false }, accuracy: 10000 }, negative: {}, zero: 0, positive: {110: 1, 231: 1}, negative_infinity: 0, positive_infinity: 0 })), (GroupId(1), Digest(Digest { inner: Int8, accuracy: 10000, value_type: Digest { inner: TypeSpec { value_type: Int8, optional: false }, accuracy: 10000 }, negative: {55: 1}, zero: 0, positive: {231: 1}, negative_infinity: 0, positive_infinity: 0 }))]))",
		"Ok((TypeSpec { value_type: Digest { inner: TypeSpec { value_type: Uint64, optional: false }, accuracy: 10000 }, optional: false }, [(GroupId(0), Digest(Digest { inner: Uint64, accuracy: 10000, value_type: Digest { inner: TypeSpec { value_type: Uint64, optional: false }, accuracy: 10000 }, negative: {}, zero: 0, positive: {2218: 2}, negative_infinity: 0, positive_infinity: 0 }))]))",
		"Ok((TypeSpec { value_type: Digest { inner: TypeSpec { value_type: Float64, optional: false }, accuracy: 10000 }, optional: true }, [(GroupId(0), None { inner: Digest { inner: TypeSpec { value_type: Float64, optional: false }, accuracy: 10000 } }), (GroupId(2), Digest(Digest { inner: Float64, accuracy: 10000, value_type: Digest { inner: TypeSpec { value_type: Float64, optional: false }, accuracy: 10000 }, negative: {41: 1}, zero: 0, positive: {21: 1}, negative_infinity: 0, positive_infinity: 0 }))]))",
		"Ok((TypeSpec { value_type: Digest { inner: TypeSpec { value_type: Float32, optional: false }, accuracy: 10000 }, optional: false }, [(GroupId(0), Digest(Digest { inner: Float32, accuracy: 10000, value_type: Digest { inner: TypeSpec { value_type: Float32, optional: false }, accuracy: 10000 }, negative: {}, zero: 0, positive: {-69: 1, 21: 1}, negative_infinity: 0, positive_infinity: 0 }))]))",
		"Err(\"Wrapped(ValueError(Diagnostic { code: \\\"AGGREGATE_016\\\", rql: None, message: \\\"call not supported for Decimal(3, 2)\\\", column: None, fragment: Internal { text: \\\"call\\\" }, label: Some(\\\"unsupported input type\\\"), help: Some(\\\"Use an int, float or duration input; other types have no natural zero or no buckets yet\\\"), notes: [], cause: None, operator_chain: None }))\")",
		"Ok((TypeSpec { value_type: Digest { inner: TypeSpec { value_type: Duration, optional: false }, accuracy: 10000 }, optional: false }, [(GroupId(0), Digest(Digest { inner: Duration, accuracy: 10000, value_type: Digest { inner: TypeSpec { value_type: Duration, optional: false }, accuracy: 10000 }, negative: {}, zero: 0, positive: {1117: 1, 1146: 1}, negative_infinity: 0, positive_infinity: 0 })), (GroupId(1), Digest(Digest { inner: Duration, accuracy: 10000, value_type: Digest { inner: TypeSpec { value_type: Duration, optional: false }, accuracy: 10000 }, negative: {}, zero: 0, positive: {1071: 1}, negative_infinity: 0, positive_infinity: 0 }))]))",
		"Err(\"Wrapped(ValueError(Diagnostic { code: \\\"AGGREGATE_016\\\", rql: None, message: \\\"call not supported for Utf8\\\", column: None, fragment: Internal { text: \\\"call\\\" }, label: Some(\\\"unsupported input type\\\"), help: Some(\\\"Use an int, float or duration input; other types have no natural zero or no buckets yet\\\"), notes: [], cause: None, operator_chain: None }))\")",
		"Ok((TypeSpec { value_type: Digest { inner: TypeSpec { value_type: Float64, optional: false }, accuracy: 10000 }, optional: true }, [(GroupId(0), None { inner: Digest { inner: TypeSpec { value_type: Float64, optional: false }, accuracy: 10000 } })]))",
		"Ok((TypeSpec { value_type: Digest { inner: TypeSpec { value_type: Float64, optional: false }, accuracy: 10000 }, optional: true }, [(GroupId(0), None { inner: Digest { inner: TypeSpec { value_type: Float64, optional: false }, accuracy: 10000 } }), (GroupId(1), None { inner: Digest { inner: TypeSpec { value_type: Float64, optional: false }, accuracy: 10000 } })]))",
		"Ok((TypeSpec { value_type: Digest { inner: TypeSpec { value_type: Float64, optional: false }, accuracy: 10000 }, optional: false }, [(GroupId(0), Digest(Digest { inner: Float64, accuracy: 10000, value_type: Digest { inner: TypeSpec { value_type: Float64, optional: false }, accuracy: 10000 }, negative: {}, zero: 0, positive: {0: 1, 35: 1, 55: 1}, negative_infinity: 0, positive_infinity: 0 }))]))",
		"Err(\"Wrapped(ValueError(Diagnostic { code: \\\"AGGREGATE_014\\\", rql: None, message: \\\"accuracy is required for a non-digest input\\\", column: None, fragment: Internal { text: \\\"call\\\" }, label: Some(\\\"missing accuracy\\\"), help: Some(\\\"Add an accuracy argument, e.g., 'stats::digest(latency, 0.01)'\\\"), notes: [], cause: None, operator_chain: None }))\")",
	]);
	let none_int = Value::none_of(ValueType::Int32);
	let none_float = Value::none_of(ValueType::Float64);
	let none_decimal = Value::none_of(decimal_type(Precision::MAX.value(), 2));
	let ints = column(optional(ValueType::Int32), &[Value::Int32(5), none_int.clone(), Value::Int32(-7), none_int]);
	let small = column(
		TypeSpec::bare(ValueType::Int8),
		&[Value::Int8(100), Value::Int8(100), Value::Int8(-3), Value::Int8(9)],
	);
	let wide = column(TypeSpec::bare(ValueType::Uint64), &[Value::Uint64(u64::MAX), Value::Uint64(u64::MAX)]);
	let floats = column(
		optional(ValueType::Float64),
		&[Value::float64(1.5), none_float.clone(), Value::float64(-2.25), none_float],
	);
	let singles = column(TypeSpec::bare(ValueType::Float32), &[Value::float32(1.5f32), Value::float32(0.25f32)]);
	let decimals = column(
		optional(decimal_type(Precision::MAX.value(), 2)),
		&[decimal("1.50"), none_decimal.clone(), decimal("-0.25"), none_decimal],
	);
	let durations = column(TypeSpec::bare(ValueType::Duration), &[duration(5), duration(2), duration(9)]);
	let texts = column(TypeSpec::bare(ValueType::Utf8), &[Value::utf8("a"), Value::utf8("b")]);
	let none_texts = column(optional(ValueType::Utf8), &[Value::none_of(ValueType::Utf8)]);
	let untyped = none(2);
	let digests = column(
		optional(digest_of(&[Value::float64(1.0)]).get_type()),
		&[
			digest_of(&[Value::float64(1.0), Value::float64(2.0)]),
			Value::none_of(digest_of(&[Value::float64(1.0)]).get_type()),
			digest_of(&[Value::float64(3.0)]),
		],
	);

	let functions: [(&str, Box<dyn Function>, Vec<LiteralArgument>); 6] = [
		("count", Box::new(Count::new()), Vec::new()),
		("sum", Box::new(Sum::new()), Vec::new()),
		("min", Box::new(Min::new()), Vec::new()),
		("max", Box::new(Max::new()), Vec::new()),
		("avg", Box::new(Avg::new()), Vec::new()),
		("digest", Box::new(StatsDigest::new()), accuracy()),
	];
	let inputs: [(&str, &Vec<Value>, &[u32]); 9] = [
		("ints", &ints, &[0, 1, 0, 1]),
		("ints, a group of nones only", &ints, &[0, 1, 0, 1]),
		("small", &small, &[1, 0, 1, 0]),
		("wide", &wide, &[0, 0]),
		("floats", &floats, &[2, 0, 2, 0]),
		("singles", &singles, &[0, 0]),
		("decimals", &decimals, &[0, 1, 0, 1]),
		("durations", &durations, &[0, 1, 0]),
		("texts", &texts, &[0, 0]),
	];
	let mut wrong = Vec::new();
	for (name, function, literals) in &functions {
		for (input, column, groups) in inputs {
			let row = per_row(function.as_ref(), literals, column, groups);
			let batch = column_answer();
			if format!("{row:?}") != batch {
				wrong.push(format!("{name} over {input}: per batch {batch}, per row {row:?}"));
			}
		}
		for (input, column) in [("none texts", &none_texts), ("untyped nones", &untyped)] {
			let groups: Vec<u32> = (0..column.len() as u32).collect();
			let row = per_row(function.as_ref(), literals, column, &groups);
			let batch = column_answer();
			if format!("{row:?}") != batch {
				wrong.push(format!("{name} over {input}: per batch {batch}, per row {row:?}"));
			}
		}
	}
	let merge = StatsDigest::new();
	for (input, column) in [("digests", &digests), ("untyped nones, no accuracy", &untyped)] {
		let groups: Vec<u32> = vec![0; column.len()];
		let row = per_row(&merge, &[], column, &groups);
		let batch = column_answer();
		if format!("{row:?}") != batch {
			wrong.push(format!("digest merge over {input}: per batch {batch}, per row {row:?}"));
		}
	}
	assert!(wrong.is_empty(), "{wrong:#?}");
}

#[test]
fn count_per_row_counts_defined_values_whatever_the_column_is_called() {
	// A count that takes every row of a column named dummy answers 3 for two defined values.
	let none_int = Value::none_of(ValueType::Int32);
	let dummy = column(optional(ValueType::Int32), &[Value::Int32(1), none_int, Value::Int32(3)]);

	let counted = per_row(&Count::new(), &[], &dummy, &[0, 0, 0]);

	assert_eq!(counted, Ok((TypeSpec::bare(ValueType::Int64), vec![(GroupId(0), Value::Int64(2))])));
}

#[test]
fn a_group_of_nones_only_exists_with_a_typed_none() {
	// Dropping a group whose rows are all none loses its output row; an untyped none breaks the declared type.
	let none_int = Value::none_of(ValueType::Int32);
	let mut wrong = Vec::new();
	let cases: [(&str, Box<dyn Function>, TypeSpec, Value); 5] = [
		("count", Box::new(Count::new()), TypeSpec::bare(ValueType::Int64), Value::Int64(0)),
		("sum", Box::new(Sum::new()), optional(ValueType::Int64), Value::none_of(ValueType::Int64)),
		("min", Box::new(Min::new()), optional(ValueType::Int32), Value::none_of(ValueType::Int32)),
		("max", Box::new(Max::new()), optional(ValueType::Int32), Value::none_of(ValueType::Int32)),
		("avg", Box::new(Avg::new()), optional(decimal_type(Precision::MAX.value(), 6)), {
			Value::none_of(decimal_type(Precision::MAX.value(), 6))
		}),
	];
	for (name, function, value_type, value) in cases {
		let mut accumulator = function.accumulator(&mut ctx(), &[]).unwrap().expect("an aggregate");
		accumulator.update(GroupId(0), std::slice::from_ref(&none_int)).unwrap();
		let finalized = accumulator.finalize().unwrap();
		if finalized != (value_type.clone(), vec![(GroupId(0), value.clone())]) {
			wrong.push(format!("{name}: {finalized:?}"));
		}
	}
	assert!(wrong.is_empty(), "{wrong:#?}");
}

#[test]
fn sum_per_row_raises_where_the_running_sum_overflows() {
	// Adding the rows of a batch first hides an overflow that the running sum reaches at the second row.
	let mut accumulator = Sum::new().accumulator(&mut ctx(), &[]).unwrap().expect("an aggregate");
	accumulator.update(GroupId(0), &[Value::Int128(i128::MAX)]).unwrap();

	let overflow = accumulator.update(GroupId(0), &[Value::Int128(1)]);

	let shown = format!("{overflow:?}");
	assert!(shown.contains("NUMBER_002"), "got {shown}");
}

#[test]
fn sum_of_decimals_finalizes_with_the_widest_scale_seen() {
	// A result type fixed by the first value drops the digits of a later value with a wider scale.
	let mut accumulator = Sum::new().accumulator(&mut ctx(), &[]).unwrap().expect("an aggregate");
	accumulator.update(GroupId(0), &[decimal("1.25")]).unwrap();
	accumulator.update(GroupId(1), &[decimal("0.0001")]).unwrap();
	accumulator.update(GroupId(1), &[decimal("2.50")]).unwrap();

	let (value_type, sums) = accumulator.finalize().unwrap();

	assert_eq!(value_type, TypeSpec::bare(decimal_type(Precision::MAX.value(), 4)));
	let types: Vec<ValueType> = sums.iter().map(|(_, sum)| sum.get_type()).collect();
	assert_eq!(types, vec![value_type.value_type.clone(), value_type.value_type]);
	assert_eq!(sums, vec![(GroupId(0), decimal("1.25")), (GroupId(1), decimal("2.5001"))]);
}

#[test]
fn scalar_forms_answer_per_value_what_they_answer_per_column() {
	// A per-value form with another result type, none answer or error than the column form changes query results.
	// Column form answers at 9e0748cb71, one per compared call in call order.
	let _column = column_answers(&[
		"Ok((Int16, Int16(7)))",
		"Ok((Uint128, Uint128(18446744073709551615)))",
		"Ok((Int128, Int128(-3)))",
		"Ok((Decimal { precision: Precision(76), scale: Scale(2) }, Decimal(Decimal { unscaled: 150, scale: 2, precision: 76 })))",
		"Ok((Float32, Float32(OrderedF32(1.5))))",
		"Ok((Utf8, Utf8(\"a\")))",
		"Ok((Int64, Int64(2)))",
		"Ok((Int64, Int64(0)))",
		"Ok((Int64, Int64(0)))",
		"Ok((Int16, Int16(-4)))",
		"Ok((Int16, Int16(9)))",
		"Ok((Float64, Float64(OrderedF64(-0.5))))",
		"Ok((Float64, Float64(OrderedF64(0.5))))",
		"Ok((Duration, Duration(Duration { months: 0, days: 0, nanos: 2000000000 })))",
		"Ok((Duration, Duration(Duration { months: 0, days: 0, nanos: 5000000000 })))",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"call\\\" }, argument_index: 0, expected: [Int8, Int16, Int32, Int64, Int128, Uint8, Uint16, Uint32, Uint64, Uint128, Float32, Float64, Decimal { precision: Precision(76), scale: Scale(10) }], actual: TypeSpec { value_type: Duration, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"call\\\" }, argument_index: 1, expected: [Int8, Int16, Int32, Int64, Int128, Uint8, Uint16, Uint32, Uint64, Uint128, Float32, Float64, Decimal { precision: Precision(76), scale: Scale(10) }], actual: TypeSpec { value_type: Utf8, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"call\\\" }, argument_index: 0, expected: [Int8, Int16, Int32, Int64, Int128, Uint8, Uint16, Uint32, Uint64, Uint128, Float32, Float64, Decimal { precision: Precision(76), scale: Scale(10) }], actual: TypeSpec { value_type: Utf8, optional: false } }\")",
		"Ok((Decimal { precision: Precision(5), scale: Scale(4) }, Decimal(Decimal { unscaled: 12345, scale: 4, precision: 5 })))",
		"Ok((Decimal { precision: Precision(5), scale: Scale(4) }, Decimal(Decimal { unscaled: 12300, scale: 4, precision: 5 })))",
		"Ok((Decimal { precision: Precision(5), scale: Scale(4) }, Decimal(Decimal { unscaled: 12000, scale: 4, precision: 5 })))",
		"Ok((Decimal { precision: Precision(5), scale: Scale(4) }, Decimal(Decimal { unscaled: 72345, scale: 4, precision: 5 })))",
		"Ok((Decimal { precision: Precision(5), scale: Scale(4) }, Decimal(Decimal { unscaled: 72300, scale: 4, precision: 5 })))",
		"Ok((Decimal { precision: Precision(5), scale: Scale(4) }, Decimal(Decimal { unscaled: 72000, scale: 4, precision: 5 })))",
		"Ok((Decimal { precision: Precision(76), scale: Scale(6) }, Decimal(Decimal { unscaled: 1500000, scale: 6, precision: 76 })))",
		"Ok((Decimal { precision: Precision(76), scale: Scale(8) }, Decimal(Decimal { unscaled: 156172839, scale: 8, precision: 76 })))",
		"Ok((Decimal { precision: Precision(76), scale: Scale(6) }, Decimal(Decimal { unscaled: 1875000, scale: 6, precision: 76 })))",
		"Ok((Float32, Float32(OrderedF32(1.75))))",
		"Ok((Float64, Float64(OrderedF64(1.75))))",
		"Err(\"FunctionExecutionFailed { function: Internal { text: \\\"call\\\" }, reason: \\\"result is infinite\\\" }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"call\\\" }, argument_index: 0, expected: [Float32], actual: TypeSpec { value_type: Int8, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"call\\\" }, argument_index: 1, expected: [Int8, Int16, Int32, Int64, Int128, Uint8, Uint16, Uint32, Uint64, Uint128, Float32, Float64, Decimal { precision: Precision(76), scale: Scale(10) }], actual: TypeSpec { value_type: Float32, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"call\\\" }, argument_index: 1, expected: [Int8, Int16, Int32, Int64, Int128, Uint8, Uint16, Uint32, Uint64, Uint128, Float32, Float64, Decimal { precision: Precision(76), scale: Scale(10) }], actual: TypeSpec { value_type: Utf8, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"call\\\" }, argument_index: 0, expected: [Int8, Int16, Int32, Int64, Int128, Uint8, Uint16, Uint32, Uint64, Uint128, Float32, Float64, Decimal { precision: Precision(76), scale: Scale(10) }], actual: TypeSpec { value_type: Utf8, optional: false } }\")",
		"Ok((Decimal { precision: Precision(76), scale: Scale(6) }, None { inner: Decimal { precision: Precision(76), scale: Scale(6) } }))",
		"Ok((Decimal { precision: Precision(76), scale: Scale(6) }, None { inner: Decimal { precision: Precision(76), scale: Scale(6) } }))",
		"Ok((Float32, None { inner: Float32 }))",
		"Ok((Decimal { precision: Precision(76), scale: Scale(8) }, None { inner: Decimal { precision: Precision(76), scale: Scale(8) } }))",
		"Ok((Decimal { precision: Precision(76), scale: Scale(6) }, None { inner: Decimal { precision: Precision(76), scale: Scale(6) } }))",
		"Ok((Float64, Float64(OrderedF64(1.9936617014173446))))",
		"Ok((Float64, Float64(OrderedF64(2.9742334234767016))))",
		"Ok((Duration, Duration(Duration { months: 0, days: 0, nanos: 1007402466 })))",
		"Ok((Float64, None { inner: Float64 }))",
		"Ok((Float64, None { inner: Float64 }))",
		"Ok((Float64, None { inner: Float64 }))",
		"Ok((Float64, None { inner: Float64 }))",
		"Ok((Float64, None { inner: Float64 }))",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"call\\\" }, argument_index: 1, expected: [Int8, Int16, Int32, Int64, Int128, Uint8, Uint16, Uint32, Uint64, Uint128, Float32, Float64, Decimal { precision: Precision(76), scale: Scale(10) }], actual: TypeSpec { value_type: Utf8, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"call\\\" }, argument_index: 1, expected: [Int8, Int16, Int32, Int64, Int128, Uint8, Uint16, Uint32, Uint64, Uint128, Float32, Float64, Decimal { precision: Precision(76), scale: Scale(10) }], actual: TypeSpec { value_type: Utf8, optional: false } }\")",
		"Err(\"FunctionExecutionFailed { function: Internal { text: \\\"call\\\" }, reason: \\\"p must be between 0 and 1\\\" }\")",
		"Err(\"FunctionExecutionFailed { function: Internal { text: \\\"call\\\" }, reason: \\\"accuracy comes from the digest type, remove the argument\\\" }\")",
		"Err(\"FunctionExecutionFailed { function: Internal { text: \\\"call\\\" }, reason: \\\"a Float64 input needs an accuracy and is only supported inside window or aggregate\\\" }\")",
		"Err(\"FunctionExecutionFailed { function: Internal { text: \\\"call\\\" }, reason: \\\"a Int32 input needs an accuracy and is only supported inside window or aggregate\\\" }\")",
		"Err(\"FunctionExecutionFailed { function: Internal { text: \\\"call\\\" }, reason: \\\"a Any input needs an accuracy and is only supported inside window or aggregate\\\" }\")",
	]);
	let none_int = Value::none_of(ValueType::Int32);
	let digest = digest_of(&[Value::float64(1.0), Value::float64(2.0), Value::float64(3.0)]);
	let none_digest = Value::none_of(digest.get_type());
	let waits = digest_of(&[duration(1), duration(2)]);
	let half = Value::float64(0.5);
	let cases: Vec<(&str, Box<dyn Function>, Vec<Value>)> = vec![
		("sum", Box::new(Sum::new()), vec![Value::Int8(7)]),
		("sum", Box::new(Sum::new()), vec![Value::Uint64(u64::MAX)]),
		("sum", Box::new(Sum::new()), vec![Value::Int128(-3)]),
		("sum", Box::new(Sum::new()), vec![decimal("1.50")]),
		("sum", Box::new(Sum::new()), vec![Value::float32(1.5f32)]),
		("sum", Box::new(Sum::new()), vec![Value::utf8("a")]),
		("count", Box::new(Count::new()), vec![Value::Int8(7), none_int.clone(), Value::utf8("a")]),
		("count", Box::new(Count::new()), vec![Value::none(), none_int.clone()]),
		("count", Box::new(Count::new()), vec![]),
		("min", Box::new(Min::new()), vec![Value::Int16(3), Value::Int16(-4), Value::Int16(9)]),
		("max", Box::new(Max::new()), vec![Value::Int16(3), Value::Int16(-4), Value::Int16(9)]),
		("min", Box::new(Min::new()), vec![Value::float64(0.5), Value::float64(-0.5)]),
		("max", Box::new(Max::new()), vec![Value::float64(0.5), Value::float64(-0.5)]),
		("min", Box::new(Min::new()), vec![duration(5), duration(2)]),
		("max", Box::new(Max::new()), vec![duration(5), duration(2)]),
		("min", Box::new(Min::new()), vec![duration(5), Value::Int8(2)]),
		("min", Box::new(Min::new()), vec![Value::Int8(2), Value::utf8("a")]),
		("max", Box::new(Max::new()), vec![Value::utf8("a")]),
		("min", Box::new(Min::new()), vec![decimal("2.50"), decimal("1.2345")]),
		("min", Box::new(Min::new()), vec![decimal("2.50"), decimal("1.2300")]),
		("min", Box::new(Min::new()), vec![decimal("2.5000"), decimal("1.2")]),
		("max", Box::new(Max::new()), vec![decimal("2.50"), decimal("7.2345")]),
		("max", Box::new(Max::new()), vec![decimal("2.50"), decimal("7.2300")]),
		("max", Box::new(Max::new()), vec![decimal("2.5000"), decimal("7.2")]),
		("avg", Box::new(Avg::new()), vec![Value::Int32(1), Value::Int64(2)]),
		("avg", Box::new(Avg::new()), vec![Value::Int32(1), decimal("2.12345678")]),
		("avg", Box::new(Avg::new()), vec![decimal("1.50"), decimal("2.25")]),
		("avg", Box::new(Avg::new()), vec![Value::float32(1.5f32), Value::float32(2.0f32)]),
		("avg", Box::new(Avg::new()), vec![Value::float64(1.5), Value::float64(2.0)]),
		("avg", Box::new(Avg::new()), vec![Value::float64(f64::MAX), Value::float64(f64::MAX)]),
		("avg", Box::new(Avg::new()), vec![Value::float32(1.5f32), Value::Int8(2)]),
		("avg", Box::new(Avg::new()), vec![Value::Int8(2), Value::float32(1.5f32)]),
		("avg", Box::new(Avg::new()), vec![Value::Int8(2), Value::utf8("a")]),
		("avg", Box::new(Avg::new()), vec![Value::utf8("a")]),
		("avg", Box::new(Avg::new()), vec![Value::Int8(2), none_int.clone()]),
		("avg", Box::new(Avg::new()), vec![none_int.clone(), Value::float64(1.0)]),
		("avg", Box::new(Avg::new()), vec![Value::none_of(ValueType::Float32)]),
		("avg", Box::new(Avg::new()), vec![Value::none_of(decimal_type(10, 8)), Value::Int8(1)]),
		("avg", Box::new(Avg::new()), vec![Value::none(), Value::Int8(1)]),
		("percentile", Box::new(ApproxPercentile::new()), vec![digest.clone(), half.clone()]),
		("percentile", Box::new(ApproxPercentile::new()), vec![digest.clone(), Value::Int8(1)]),
		("percentile", Box::new(ApproxPercentile::new()), vec![waits, half.clone()]),
		("percentile", Box::new(ApproxPercentile::new()), vec![none_digest.clone(), half.clone()]),
		("percentile", Box::new(ApproxPercentile::new()), vec![none_digest, Value::float64(7.0)]),
		("percentile", Box::new(ApproxPercentile::new()), vec![Value::none(), half.clone()]),
		("percentile", Box::new(ApproxPercentile::new()), vec![digest.clone(), Value::none()]),
		(
			"percentile",
			Box::new(ApproxPercentile::new()),
			vec![digest.clone(), Value::none_of(ValueType::Float64)],
		),
		(
			"percentile",
			Box::new(ApproxPercentile::new()),
			vec![digest.clone(), Value::none_of(ValueType::Utf8)],
		),
		("percentile", Box::new(ApproxPercentile::new()), vec![digest.clone(), Value::utf8("a")]),
		("percentile", Box::new(ApproxPercentile::new()), vec![digest.clone(), Value::float64(1.5)]),
		("percentile", Box::new(ApproxPercentile::new()), vec![digest.clone(), half.clone(), half.clone()]),
		("percentile", Box::new(ApproxPercentile::new()), vec![Value::float64(1.0), half.clone()]),
		("percentile", Box::new(ApproxPercentile::new()), vec![none_int, half.clone()]),
		("percentile", Box::new(ApproxPercentile::new()), vec![Value::none(), half.clone(), half]),
	];
	let mut wrong = Vec::new();
	for (name, function, args) in &cases {
		let value = per_value(function.as_ref(), args);
		let column = column_answer();
		if format!("{value:?}") != column {
			wrong.push(format!("{name}{args:?}: per column {column}, per value {value:?}"));
		}
	}
	assert!(wrong.is_empty(), "{wrong:#?}");
}

fn generator_ctx() -> GeneratorContext<'static> {
	let function = ctx();
	GeneratorContext {
		fragment: function.fragment,
		identity: function.identity,
		runtime_context: function.runtime_context,
		statement: function.statement,
		input_types: function.input_types,
	}
}

fn generated(generator: &dyn Generator, start: Value, end: Value) -> Result<Vec<Value>, String> {
	let rows = generator.execute(&mut generator_ctx(), &[start, end]).map_err(|error| format!("{error:?}"))?;
	Ok(rows.iter().map(|row| row.value(overlay_slot(0))).collect())
}

#[test]
fn series_generate_reads_every_integer_type_whose_value_fits_int4() {
	// Reading Int4 only refuses a plain literal, which is typed Int1.
	let expected = Ok(vec![Value::Int32(1), Value::Int32(2), Value::Int32(3)]);
	let bounds = [
		(Value::Int8(1), Value::Int8(3)),
		(Value::Int16(1), Value::Int64(3)),
		(Value::Int32(1), Value::Int128(3)),
		(Value::Uint8(1), Value::Uint16(3)),
		(Value::Uint32(1), Value::Uint64(3)),
		(Value::Uint128(1), Value::Int32(3)),
	];
	for (start, end) in bounds {
		let shown = format!("{start:?}..{end:?}");
		assert_eq!(generated(&GenerateSeries::new(), start, end), expected, "{shown}");
	}
	assert_eq!(generated(&GenerateSeries::new(), Value::Int8(3), Value::Int8(1)), Ok(Vec::new()));
}

#[test]
fn series_generate_refuses_a_none_a_non_integer_and_a_value_past_int4() {
	// A bound read with a wrapping cast or a default turns a bad argument into a series nobody asked for.
	let none_int = Value::none_of(ValueType::Int8);
	let cases = [
		(none_int.clone(), Value::Int8(3), "start parameter must not be none"),
		(Value::Int8(1), none_int, "end parameter must not be none"),
		(Value::none(), Value::Int8(3), "start parameter must be an integer"),
		(Value::utf8("1"), Value::Int8(3), "start parameter must be an integer"),
		(Value::Int8(1), Value::float64(3.0), "end parameter must be an integer"),
		(Value::Int64(i64::from(i32::MAX) + 1), Value::Int8(3), "2147483648 is out of range for Int4"),
		(
			Value::Int8(1),
			Value::Uint128(u128::MAX),
			"340282366920938463463374607431768211455 is out of range for Int4",
		),
		(Value::utf8("1"), Value::utf8("3"), "start parameter must be an integer"),
	];
	for (start, end, reason) in cases {
		let shown = format!("{start:?}..{end:?}");
		let answered = generated(&GenerateSeries::new(), start, end);
		let error = answered.expect_err(&shown);
		assert!(error.contains("FunctionExecutionFailed") && error.contains(reason), "{shown}: {error}");
	}
}

#[test]
fn series_generate_declares_one_int4_column_named_value() {
	// A generator node that names the column after the call breaks every query that reads `value`.
	let call = Fragment::internal("series::generate(1, 3)");
	let declared = GenerateSeries::new()
		.output(&call, &[TypeSpec::bare(ValueType::Int8), TypeSpec::bare(ValueType::Int8)]);
	assert_eq!(declared, vec![("value".to_string(), TypeSpec::bare(ValueType::Int32))]);
}

fn overlay_slot(index: usize) -> RowSlot {
	RowSlot::Overlay(RowOverlayIndex::try_from(index).unwrap())
}
