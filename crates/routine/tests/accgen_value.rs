// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::LazyLock;

use arrow_array::ArrayRef;
use arrow_schema::FieldRef;
use reifydb_codec::row::view::RowSlot;
use reifydb_core::value::column::{builder::ColumnBuilder, factory::none, view::group_by::GroupId};
use reifydb_routine::function::{
	math::{avg::Avg, count::Count, max::Max, min::Min, sum::Sum},
	series::{GenerateSeries, Series},
	stats::{approx_percentile::ApproxPercentile, digest::StatsDigest},
};
use reifydb_routine_abi::{Function, LiteralArgument, LiteralKind, context::FunctionContext};
use reifydb_runtime::context::{RuntimeContext, statement::StatementContext};
use reifydb_value::{
	fragment::Fragment,
	value::{
		Value,
		column_view::ColumnView,
		constraint::{precision::Precision, scale::Scale},
		decimal::Decimal,
		duration::Duration,
		identity::IdentityId,
		value_type::ValueType,
	},
};

type Finalized = Result<(ValueType, Vec<(GroupId, Value)>), String>;

fn ctx(row_count: usize) -> FunctionContext<'static> {
	static RUNTIME: LazyLock<RuntimeContext> = LazyLock::new(|| RuntimeContext::testing(0, 0));
	static STATEMENT: LazyLock<StatementContext> = LazyLock::new(|| StatementContext {
		time: RUNTIME.clock.now(),
	});
	FunctionContext {
		fragment: Fragment::internal("call"),
		identity: IdentityId::root(),
		row_count,
		runtime_context: &RUNTIME,
		statement: &STATEMENT,
		input_types: &[],
	}
}

fn optional(value_type: ValueType) -> ValueType {
	ValueType::Option(Box::new(value_type))
}

fn decimal_type(precision: u8, scale: u8) -> ValueType {
	ValueType::decimal(Precision::new(precision), Scale::new(scale))
}

fn decimal(text: &str) -> Value {
	Value::Decimal(Decimal::parse(text).expect("the test decimal parses"))
}

fn column(value_type: ValueType, values: &[Value]) -> (FieldRef, ArrayRef) {
	// A none of an untyped column cannot go through a typed builder, so it is built as the untyped column.
	if value_type == ValueType::Any {
		return none("v", values.len());
	}
	let mut builder = ColumnBuilder::with_capacity(value_type, values.len());
	for value in values {
		builder.push_value(value.clone());
	}
	builder.finish("v")
}

fn accuracy() -> Vec<LiteralArgument> {
	vec![LiteralArgument {
		kind: LiteralKind::Number,
		fragment: Fragment::internal("0.01"),
	}]
}

fn per_batch(
	function: &dyn Function,
	literals: &[LiteralArgument],
	column: &(FieldRef, ArrayRef),
	groups: &[u32],
) -> Finalized {
	// The column form is the reference: one update for the whole batch, then the finalized column read back.
	let mut accumulator = function.accumulator(&mut ctx(0), literals).unwrap().expect("an aggregate");
	let mut rows: Vec<(GroupId, Vec<usize>)> = Vec::new();
	for (row, group) in groups.iter().enumerate() {
		match rows.iter_mut().find(|(id, _)| id.0 == *group) {
			Some((_, indices)) => indices.push(row),
			None => rows.push((GroupId(*group), vec![row])),
		}
	}
	accumulator.update(std::slice::from_ref(column), &rows).map_err(|error| format!("{error:?}"))?;
	let (keys, finalized) = accumulator.finalize().map_err(|error| format!("{error:?}"))?;
	let view = ColumnView::try_from(&finalized).unwrap();
	Ok((view.get_type(), keys.into_iter().enumerate().map(|(row, key)| (key, view.get_value(row))).collect()))
}

fn per_row(
	function: &dyn Function,
	literals: &[LiteralArgument],
	column: &(FieldRef, ArrayRef),
	groups: &[u32],
) -> Finalized {
	// The per-value form sees the same rows one at a time, in row order.
	let mut accumulator = function.accumulator(&mut ctx(0), literals).unwrap().expect("an aggregate");
	let view = ColumnView::try_from(column).unwrap();
	for (row, group) in groups.iter().enumerate() {
		accumulator
			.update_value(GroupId(*group), &[view.get_value(row)])
			.map_err(|error| format!("{error:?}"))?;
	}
	accumulator.finalize_value().map_err(|error| format!("{error:?}"))
}

fn per_column(function: &dyn Function, args: &[Value]) -> Result<(ValueType, Value), String> {
	// One row per argument column, read back at row 0, is what a caller of the column form gets for one row.
	let columns: Vec<(FieldRef, ArrayRef)> = args
		.iter()
		.map(|value| match value {
			Value::None {
				inner,
			} => column(inner.clone(), std::slice::from_ref(value)),
			other => column(other.get_type(), std::slice::from_ref(other)),
		})
		.collect();
	let answered = function.call(&mut ctx(1), &columns).map_err(|error| format!("{error:?}"))?;
	let value = ColumnView::try_from(&answered).unwrap().get_value(0);
	Ok((value.get_type(), value))
}

fn per_value(function: &dyn Function, args: &[Value]) -> Result<(ValueType, Value), String> {
	let value = function.execute_value(&mut ctx(1), args).map_err(|error| format!("{error:?}"))?;
	Ok((value.get_type(), value))
}

fn digest_of(values: &[Value]) -> Value {
	let mut accumulator = StatsDigest::new().accumulator(&mut ctx(0), &accuracy()).unwrap().expect("an aggregate");
	for value in values {
		accumulator.update_value(GroupId(0), std::slice::from_ref(value)).unwrap();
	}
	let (_, mut digests) = accumulator.finalize_value().unwrap();
	digests.remove(0).1
}

fn duration(seconds: i64) -> Value {
	Value::Duration(Duration::from_seconds(seconds).expect("the test duration is in range"))
}

#[test]
fn accumulators_answer_per_row_what_they_answer_per_batch() {
	// A per-row form that types a none, wraps the result type, orders groups or merges differently changes results.
	let none_int = Value::none_of(ValueType::Int32);
	let none_float = Value::none_of(ValueType::Float64);
	let none_decimal = Value::none_of(decimal_type(Precision::MAX.value(), 2));
	let ints = column(optional(ValueType::Int32), &[Value::Int32(5), none_int.clone(), Value::Int32(-7), none_int]);
	let small = column(ValueType::Int8, &[Value::Int8(100), Value::Int8(100), Value::Int8(-3), Value::Int8(9)]);
	let wide = column(ValueType::Uint64, &[Value::Uint64(u64::MAX), Value::Uint64(u64::MAX)]);
	let floats = column(
		optional(ValueType::Float64),
		&[Value::float64(1.5), none_float.clone(), Value::float64(-2.25), none_float],
	);
	let singles = column(ValueType::Float32, &[Value::float32(1.5f32), Value::float32(0.25f32)]);
	let decimals = column(
		optional(decimal_type(Precision::MAX.value(), 2)),
		&[decimal("1.50"), none_decimal.clone(), decimal("-0.25"), none_decimal],
	);
	let durations = column(ValueType::Duration, &[duration(5), duration(2), duration(9)]);
	let texts = column(ValueType::Utf8, &[Value::utf8("a"), Value::utf8("b")]);
	let none_texts = column(optional(ValueType::Utf8), &[Value::none_of(ValueType::Utf8)]);
	let untyped = none("v", 2);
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
	let inputs: [(&str, &(FieldRef, ArrayRef), &[u32]); 9] = [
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
			let batch = per_batch(function.as_ref(), literals, column, groups);
			let row = per_row(function.as_ref(), literals, column, groups);
			if batch != row {
				wrong.push(format!("{name} over {input}: per batch {batch:?}, per row {row:?}"));
			}
		}
		for (input, column) in [("none texts", &none_texts), ("untyped nones", &untyped)] {
			let groups: Vec<u32> = (0..column.1.len() as u32).collect();
			let batch = per_batch(function.as_ref(), literals, column, &groups);
			let row = per_row(function.as_ref(), literals, column, &groups);
			if batch != row {
				wrong.push(format!("{name} over {input}: per batch {batch:?}, per row {row:?}"));
			}
		}
	}
	let merge = StatsDigest::new();
	for (input, column) in [("digests", &digests), ("untyped nones, no accuracy", &untyped)] {
		let groups: Vec<u32> = vec![0; column.1.len()];
		let batch = per_batch(&merge, &[], column, &groups);
		let row = per_row(&merge, &[], column, &groups);
		if batch != row {
			wrong.push(format!("digest merge over {input}: per batch {batch:?}, per row {row:?}"));
		}
	}
	assert!(wrong.is_empty(), "{wrong:#?}");
}

#[test]
fn count_per_row_counts_defined_values_whatever_the_column_is_called() {
	// A count that takes every row of a column named dummy answers 3 for two defined values.
	let none_int = Value::none_of(ValueType::Int32);
	let mut builder = ColumnBuilder::with_capacity(optional(ValueType::Int32), 3);
	for value in [Value::Int32(1), none_int, Value::Int32(3)] {
		builder.push_value(value);
	}
	let dummy = builder.finish("dummy");

	let counted = per_row(&Count::new(), &[], &dummy, &[0, 0, 0]);

	assert_eq!(counted, Ok((ValueType::Int64, vec![(GroupId(0), Value::Int64(2))])));
}

#[test]
fn a_group_of_nones_only_exists_with_a_typed_none() {
	// Dropping a group whose rows are all none loses its output row; an untyped none breaks the declared type.
	let none_int = Value::none_of(ValueType::Int32);
	let mut wrong = Vec::new();
	let cases: [(&str, Box<dyn Function>, ValueType, Value); 5] = [
		("count", Box::new(Count::new()), ValueType::Int64, Value::Int64(0)),
		("sum", Box::new(Sum::new()), optional(ValueType::Int64), Value::none_of(ValueType::Int64)),
		("min", Box::new(Min::new()), optional(ValueType::Int32), Value::none_of(ValueType::Int32)),
		("max", Box::new(Max::new()), optional(ValueType::Int32), Value::none_of(ValueType::Int32)),
		("avg", Box::new(Avg::new()), optional(decimal_type(Precision::MAX.value(), 6)), {
			Value::none_of(decimal_type(Precision::MAX.value(), 6))
		}),
	];
	for (name, function, value_type, value) in cases {
		let mut accumulator = function.accumulator(&mut ctx(0), &[]).unwrap().expect("an aggregate");
		accumulator.update_value(GroupId(0), std::slice::from_ref(&none_int)).unwrap();
		let finalized = accumulator.finalize_value().unwrap();
		if finalized != (value_type.clone(), vec![(GroupId(0), value.clone())]) {
			wrong.push(format!("{name}: {finalized:?}"));
		}
	}
	assert!(wrong.is_empty(), "{wrong:#?}");
}

#[test]
fn sum_per_row_raises_where_the_running_sum_overflows() {
	// Adding the rows of a batch first hides an overflow that the running sum reaches at the second row.
	let mut accumulator = Sum::new().accumulator(&mut ctx(0), &[]).unwrap().expect("an aggregate");
	accumulator.update_value(GroupId(0), &[Value::Int128(i128::MAX)]).unwrap();

	let overflow = accumulator.update_value(GroupId(0), &[Value::Int128(1)]);

	let shown = format!("{overflow:?}");
	assert!(shown.contains("NUMBER_002"), "got {shown}");
}

#[test]
fn sum_of_decimals_finalizes_with_the_widest_scale_seen() {
	// A result type fixed by the first value drops the digits of a later value with a wider scale.
	let mut accumulator = Sum::new().accumulator(&mut ctx(0), &[]).unwrap().expect("an aggregate");
	accumulator.update_value(GroupId(0), &[decimal("1.25")]).unwrap();
	accumulator.update_value(GroupId(1), &[decimal("0.0001")]).unwrap();
	accumulator.update_value(GroupId(1), &[decimal("2.50")]).unwrap();

	let (value_type, sums) = accumulator.finalize_value().unwrap();

	assert_eq!(value_type, decimal_type(Precision::MAX.value(), 4));
	let types: Vec<ValueType> = sums.iter().map(|(_, sum)| sum.get_type()).collect();
	assert_eq!(types, vec![value_type.clone(), value_type]);
	assert_eq!(sums, vec![(GroupId(0), decimal("1.25")), (GroupId(1), decimal("2.5001"))]);
}

#[test]
fn scalar_forms_answer_per_value_what_they_answer_per_column() {
	// A per-value form with another result type, none answer or error than the column form changes query results.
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
		let column = per_column(function.as_ref(), args);
		let value = per_value(function.as_ref(), args);
		if column != value {
			wrong.push(format!("{name}{args:?}: per column {column:?}, per value {value:?}"));
		}
	}
	assert!(wrong.is_empty(), "{wrong:#?}");
}

fn generated(function: &dyn Function, start: Value, end: Value) -> Result<Vec<Value>, String> {
	let rows = function.generate(&mut ctx(1), &[start, end]).map_err(|error| format!("{error:?}"))?;
	Ok(rows.iter().map(|row| row.value(RowSlot::Overlay(0))).collect())
}

fn column_series(function: &dyn Function, start: &Value, end: &Value) -> Result<Vec<Value>, String> {
	let columns = [
		column(start.get_type(), std::slice::from_ref(start)),
		column(end.get_type(), std::slice::from_ref(end)),
	];
	let answered = function.call(&mut ctx(1), &columns).map_err(|error| format!("{error:?}"))?;
	let view = ColumnView::try_from(&answered).unwrap();
	Ok((0..view.len()).map(|row| view.get_value(row)).collect())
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
fn series_generate_declares_one_int4_column_named_value_and_gen_series_one_named_after_the_call() {
	// A generator node that names the column after the call breaks every query that reads `value`.
	let call = Fragment::internal("series::generate(1, 3)");
	let declared =
		GenerateSeries::new().generate_output(&call, &[(ValueType::Int8, false), (ValueType::Int8, false)]);
	assert_eq!(declared, vec![("value".to_string(), ValueType::Int32)]);

	let call = Fragment::internal("gen::series(1, 3)");
	let declared = Series::new().generate_output(&call, &[(ValueType::Int8, false), (ValueType::Int8, false)]);
	assert_eq!(declared, vec![("gen::series(1, 3)".to_string(), ValueType::Int32)]);
	assert!(Series::new().changes_row_count());
}

#[test]
fn gen_series_generates_per_value_what_it_answers_per_column() {
	// Another bound reading, range error or argument index than the column form changes results and errors.
	let cases = [
		(Value::Int8(1), Value::Int8(3)),
		(Value::Uint64(2), Value::Int128(4)),
		(Value::Uint128(2), Value::Uint128(3)),
		(Value::Int8(3), Value::Int8(1)),
		(Value::Int64(i64::from(i32::MAX) + 1), Value::Int8(3)),
		(Value::Int8(1), Value::Uint128(u128::MAX)),
		(Value::Int8(1), Value::Int128(i128::MIN)),
		(Value::utf8("a"), Value::Int8(3)),
		(Value::Int8(1), Value::float64(3.0)),
	];
	let mut wrong = Vec::new();
	for (start, end) in cases {
		let column = column_series(&Series::new(), &start, &end);
		let value = generated(&Series::new(), start.clone(), end.clone());
		if column != value {
			wrong.push(format!("{start:?}..{end:?}: per column {column:?}, per value {value:?}"));
		}
	}
	assert!(wrong.is_empty(), "{wrong:#?}");
}
