// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::LazyLock;

use reifydb_model::value::group::GroupId;
use reifydb_routine::function::math::{
	abs::Abs,
	add::{basic::Add, saturate::AddSaturate},
	avg::Avg,
	clamp::Clamp,
	max::Max,
	min::Min,
	power::Power,
	sqrt::Sqrt,
	sum::Sum,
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
	value::{Value, decimal::Decimal, identity::IdentityId, value_type::type_spec::TypeSpec},
};

const TWO_POW_64: u128 = 1 << 64;

fn spec_of(value: &Value) -> TypeSpec {
	TypeSpec {
		value_type: value.get_type(),
		optional: value.is_none(),
	}
}

fn ctx(input_types: &[TypeSpec]) -> FunctionContext<'_> {
	static RUNTIME: LazyLock<RuntimeContext> = LazyLock::new(|| RuntimeContext::testing(0, 0));
	static STATEMENT: LazyLock<StatementContext> = LazyLock::new(|| StatementContext {
		time: RUNTIME.clock.now(),
	});
	FunctionContext {
		fragment: Fragment::internal("math"),
		identity: IdentityId::root(),
		runtime_context: &RUNTIME,
		statement: &STATEMENT,
		input_types,
	}
}

fn call(function: impl Function, args: Vec<Vec<Value>>) -> Result<Vec<Value>, RoutineError> {
	let row_count = args.first().map_or(0, Vec::len);
	let mut out = Vec::with_capacity(row_count);
	for row in 0..row_count {
		let values: Vec<Value> = args.iter().map(|column| column[row].clone()).collect();
		let specs: Vec<TypeSpec> = values.iter().map(spec_of).collect();
		let declared = result_type(&function, &specs);
		out.push(call_value(&function, &mut ctx(&specs), &values, None, &declared)?);
	}
	Ok(out)
}

fn aggregate(function: impl Function, data: Vec<Value>) -> Vec<Value> {
	let input_types = [spec_of(&data[0])];
	let mut accumulator =
		function.accumulator(&mut ctx(&input_types), &[]).unwrap().expect("the function must be an aggregate");
	for value in data {
		accumulator.update(GroupId(0), &[value]).unwrap();
	}
	let (_, result) = accumulator.finalize().unwrap();
	let groups: Vec<GroupId> = result.iter().map(|(gid, _)| *gid).collect();
	assert_eq!(groups, vec![GroupId(0)]);
	result.into_iter().map(|(_, value)| value).collect()
}

fn uint128(values: Vec<u128>) -> Vec<Value> {
	values.into_iter().map(Value::Uint128).collect()
}

fn int128(values: Vec<i128>) -> Vec<Value> {
	values.into_iter().map(Value::Int128).collect()
}

fn uint128_rows(values: &[Value]) -> Vec<u128> {
	values.iter()
		.map(|value| match value {
			Value::Uint128(v) => *v,
			other => panic!("expected a Uint128 value, got {:?}", other.get_type()),
		})
		.collect()
}

fn int128_rows(values: &[Value]) -> Vec<i128> {
	values.iter()
		.map(|value| match value {
			Value::Int128(v) => *v,
			other => panic!("expected an Int128 value, got {:?}", other.get_type()),
		})
		.collect()
}

fn out_of_range_code(err: RoutineError) -> String {
	match err {
		RoutineError::Wrapped(e) => e.diagnostic().code,
		other => panic!("expected a wrapped type error, got {other:?}"),
	}
}

#[test]
fn abs_keeps_uint128_rows_above_64_bits() {
	// A read through a 64 bit cast turns every row above u64::MAX into none or zero.
	let out = call(Abs::new(), vec![uint128(vec![u128::MAX, TWO_POW_64, 0, 1 << 127])]).unwrap();
	assert_eq!(uint128_rows(&out), vec![u128::MAX, TWO_POW_64, 0, 1 << 127]);
}

#[test]
fn abs_of_int128_extremes_keeps_every_bit() {
	// Narrowing the i128 read clips values near i128::MAX before abs sees them.
	let out = call(Abs::new(), vec![int128(vec![i128::MIN + 1, i128::MAX, -(1 << 64), 0])]).unwrap();
	assert_eq!(int128_rows(&out), vec![i128::MAX, i128::MAX, 1 << 64, 0]);
}

#[test]
fn sqrt_reads_uint128_and_int128_rows_above_64_bits_as_numbers() {
	// A lossy cast gives none above 64 bits, which would turn these rows into none instead of a root.
	let out = call(Sqrt::new(), vec![uint128(vec![u128::MAX, TWO_POW_64])]).unwrap();
	assert_eq!(out[0], Value::float64((u128::MAX as f64).sqrt()));
	assert_eq!(out[1], Value::float64(4_294_967_296.0));

	let out = call(Sqrt::new(), vec![int128(vec![i128::MAX])]).unwrap();
	assert_eq!(out[0], Value::float64((i128::MAX as f64).sqrt()));
}

#[test]
fn clamp_compares_full_u128_values() {
	// Comparing truncated low halves would pick the wrong bound for rows that differ only above bit 64.
	let out = call(
		Clamp::new(),
		vec![
			uint128(vec![u128::MAX, 0, TWO_POW_64 + 5]),
			uint128(vec![TWO_POW_64, TWO_POW_64, TWO_POW_64]),
			uint128(vec![u128::MAX - 1, u128::MAX, u128::MAX]),
		],
	)
	.unwrap();
	assert_eq!(uint128_rows(&out), vec![u128::MAX - 1, TWO_POW_64, TWO_POW_64 + 5]);
}

#[test]
fn clamp_keeps_the_int128_extremes() {
	// A sign or width slip at i128::MIN / MAX would clamp to the wrong bound.
	let out = call(
		Clamp::new(),
		vec![
			int128(vec![i128::MIN, i128::MAX]),
			int128(vec![i128::MIN + 1, i128::MIN]),
			int128(vec![i128::MAX, i128::MAX - 1]),
		],
	)
	.unwrap();
	assert_eq!(int128_rows(&out), vec![i128::MIN + 1, i128::MAX - 1]);
}

#[test]
fn power_reaches_2_pow_127_and_overflows_past_u128_max() {
	// The result must be computed in u128: an i256 native would not overflow at 2^128 and a 64 bit read gives none.
	let out = call(Power::new(), vec![uint128(vec![2, u128::MAX, TWO_POW_64]), uint128(vec![127, 1, 1])]).unwrap();
	assert_eq!(uint128_rows(&out), vec![1 << 127, u128::MAX, TWO_POW_64]);

	let err = call(Power::new(), vec![uint128(vec![TWO_POW_64]), uint128(vec![2])]).unwrap_err();
	assert_eq!(out_of_range_code(err), "NUMBER_002");
}

#[test]
fn add_saturates_and_overflows_exactly_at_u128_max() {
	// Adding in a wider native would push past u128::MAX instead of saturating or raising the overflow error.
	let out =
		call(AddSaturate::new(), vec![uint128(vec![u128::MAX - 1, TWO_POW_64]), uint128(vec![5, TWO_POW_64])])
			.unwrap();
	assert_eq!(uint128_rows(&out), vec![u128::MAX, 1 << 65]);

	let err = call(Add::new(), vec![uint128(vec![u128::MAX]), uint128(vec![1])]).unwrap_err();
	assert_eq!(out_of_range_code(err), "NUMBER_002");
}

#[test]
fn sum_min_max_aggregate_uint128_rows_above_64_bits() {
	// Dropping the high half of each row would sum and compare only the low 64 bits.
	let rows = vec![u128::MAX, TWO_POW_64, TWO_POW_64 + 1];

	let min = aggregate(Min::new(), uint128(rows.clone()));
	assert_eq!(uint128_rows(&min), vec![TWO_POW_64]);

	let max = aggregate(Max::new(), uint128(rows));
	assert_eq!(uint128_rows(&max), vec![u128::MAX]);

	let sum = aggregate(Sum::new(), uint128(vec![TWO_POW_64, TWO_POW_64, 1 << 126]));
	assert_eq!(uint128_rows(&sum), vec![(1 << 65) + (1 << 126)]);
}

#[test]
fn sum_min_max_aggregate_the_int128_extremes() {
	// A narrowed or wrapped i128 read would lose i128::MIN / MAX in the aggregate.
	let rows = vec![i128::MIN, 0, i128::MAX];

	let min = aggregate(Min::new(), int128(rows.clone()));
	assert_eq!(int128_rows(&min), vec![i128::MIN]);

	let max = aggregate(Max::new(), int128(rows.clone()));
	assert_eq!(int128_rows(&max), vec![i128::MAX]);

	let sum = aggregate(Sum::new(), int128(rows));
	assert_eq!(int128_rows(&sum), vec![-1]);
}

#[test]
fn avg_of_uint128_rows_above_64_bits_is_exact() {
	// A 64 bit read would average the low halves, or skip the rows as none and give no average at all.
	let out = aggregate(Avg::new(), uint128(vec![u128::MAX, u128::MAX]));
	assert_eq!(out[0], Value::Decimal(Decimal::from(u128::MAX)));

	let out =
		call(Avg::new(), vec![uint128(vec![TWO_POW_64, u128::MAX]), uint128(vec![TWO_POW_64 + 2, u128::MAX])])
			.unwrap();
	assert_eq!(out[0], Value::Decimal(Decimal::from(TWO_POW_64 + 1)));
	assert_eq!(out[1], Value::Decimal(Decimal::from(u128::MAX)));
}
