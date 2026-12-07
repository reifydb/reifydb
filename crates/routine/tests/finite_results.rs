// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::LazyLock;

use reifydb_core::value::column::view::group_by::GroupId;
use reifydb_routine::function::{
	math::{
		acos::Acos,
		add::wrap::AddWrap,
		asin::Asin,
		avg::Avg,
		div::{default::DivDefault, none::DivNone, saturate::DivSaturate, strict::DivStrict, zero::DivZero},
		exp::Exp,
		log::Log,
		log2::Log2,
		log10::Log10,
		power::Power,
		round::Round,
		sqrt::Sqrt,
		sub::wrap::SubWrap,
		sum::Sum,
	},
	uuid::{v4::UuidV4, v7::UuidV7},
};
use reifydb_routine_abi::{
	Function, Routine,
	context::FunctionContext,
	error::RoutineError,
	value_call::{call_value, result_type},
};
use reifydb_runtime::context::{RuntimeContext, statement::StatementContext};
use reifydb_value::{
	fragment::Fragment,
	value::{Value, identity::IdentityId, value_type::ValueType},
};

const NOT_A_NUMBER: &str = "result is not a number";
const INFINITE: &str = "result is infinite";

fn ctx(input_types: &[ValueType]) -> FunctionContext<'_> {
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

fn column_type(values: &[Value]) -> ValueType {
	let defined = values.iter().find(|value| !matches!(value, Value::None { .. })).unwrap_or(&values[0]);
	let value_type = defined.get_type();
	if values.iter().any(|value| matches!(value, Value::None { .. })) && !value_type.is_option() {
		ValueType::Option(Box::new(value_type))
	} else {
		value_type
	}
}

fn call(function: &dyn Function, args: Vec<Vec<Value>>) -> Result<(ValueType, Vec<Value>), RoutineError> {
	let input_types: Vec<ValueType> = args.iter().map(|column| column_type(column)).collect();
	let declared = result_type(function, &input_types);
	let row_count = args.first().map_or(0, Vec::len);
	let mut out = Vec::with_capacity(row_count);
	for row in 0..row_count {
		let values: Vec<Value> = args.iter().map(|column| column[row].clone()).collect();
		out.push(call_value(function, &mut ctx(&input_types), &values, None, &declared)?);
	}
	Ok((declared, out))
}

fn f64s<const N: usize>(values: [f64; N]) -> Vec<Value> {
	values.into_iter().map(Value::float64).collect()
}

fn f32s<const N: usize>(values: [f32; N]) -> Vec<Value> {
	values.into_iter().map(Value::float32).collect()
}

fn int32s<const N: usize>(values: [i32; N]) -> Vec<Value> {
	values.into_iter().map(Value::Int32).collect()
}

fn utf8s<const N: usize>(values: [&str; N]) -> Vec<Value> {
	values.into_iter().map(|value| Value::Utf8(value.to_string())).collect()
}

fn none_in_the_middle(_placeholder: f64) -> Vec<Value> {
	// A none value carries no slot under it, so the out of domain placeholder can no longer reach the routine.
	vec![Value::float64(0.5), Value::none_of(ValueType::Float64), Value::float64(0.25)]
}

fn reason_of(result: Result<(ValueType, Vec<Value>), RoutineError>) -> String {
	match result {
		Err(RoutineError::FunctionExecutionFailed {
			reason,
			..
		}) => reason,
		other => format!("{other:?}"),
	}
}

fn aggregate_reason(function: &dyn Function, column: Vec<Value>) -> String {
	let input_types = [column_type(&column)];
	let mut accumulator = function.accumulator(&mut ctx(&input_types), &[]).unwrap().expect("an aggregate");
	for value in column {
		accumulator.update(GroupId(0), &[value]).unwrap();
	}
	match accumulator.finalize() {
		Err(RoutineError::FunctionExecutionFailed {
			reason,
			..
		}) => reason,
		other => format!("{:?}", other.map(|(_, values)| values)),
	}
}

#[test]
fn a_result_that_is_not_a_number_is_an_error() {
	// Without the check a NaN leaves the routine and compares equal to itself and greater than every number.
	let cases: Vec<(&str, Box<dyn Function>, Vec<Vec<Value>>)> = vec![
		("sqrt", Box::new(Sqrt::new()), vec![f64s([-1.0])]),
		("log", Box::new(Log::new()), vec![f64s([-1.0])]),
		("log2", Box::new(Log2::new()), vec![f64s([-1.0])]),
		("log10", Box::new(Log10::new()), vec![f64s([-1.0])]),
		("acos", Box::new(Acos::new()), vec![f64s([2.0])]),
		("asin", Box::new(Asin::new()), vec![f64s([2.0])]),
		("power float64", Box::new(Power::new()), vec![f64s([-0.25]), f64s([0.5])]),
		("power float32", Box::new(Power::new()), vec![f32s([-0.25]), f32s([0.5])]),
		("round float64", Box::new(Round::new()), vec![f64s([1.5]), int32s([400])]),
		("round float32", Box::new(Round::new()), vec![f32s([1.5]), int32s([39])]),
		("div_saturate", Box::new(DivSaturate::new()), vec![f64s([0.0]), f64s([0.0])]),
		("div_default", Box::new(DivDefault::new()), vec![f64s([0.0]), f64s([0.0]), f64s([5.0])]),
		("div_strict", Box::new(DivStrict::new()), vec![f64s([0.0]), f64s([0.0]), utf8s(["overflowed"])]),
	];
	for (name, function, args) in cases {
		assert_eq!(reason_of(call(function.as_ref(), args)), NOT_A_NUMBER, "{name}");
	}
}

#[test]
fn an_infinite_result_is_an_error() {
	// Without the check an infinity leaves the routine as an ordinary float and poisons every later sum.
	let cases: Vec<(&str, Box<dyn Function>, Vec<Vec<Value>>)> = vec![
		("log", Box::new(Log::new()), vec![f64s([0.0])]),
		("log2", Box::new(Log2::new()), vec![f64s([0.0])]),
		("log10", Box::new(Log10::new()), vec![f64s([0.0])]),
		("exp", Box::new(Exp::new()), vec![f64s([1000.0])]),
		("power float64", Box::new(Power::new()), vec![f64s([1e308]), f64s([2.0])]),
		("round float64", Box::new(Round::new()), vec![f64s([1e308]), int32s([2])]),
		("round float32", Box::new(Round::new()), vec![f32s([1e38]), int32s([2])]),
		("avg float64", Box::new(Avg::new()), vec![f64s([1e308]), f64s([1e308])]),
		("avg float32", Box::new(Avg::new()), vec![f32s([3e38]), f32s([3e38])]),
		("add_wrap", Box::new(AddWrap::new()), vec![f64s([1e308]), f64s([1e308])]),
		("sub_wrap", Box::new(SubWrap::new()), vec![f64s([-1e308]), f64s([1e308])]),
	];
	for (name, function, args) in cases {
		assert_eq!(reason_of(call(function.as_ref(), args)), INFINITE, "{name}");
	}
}

#[test]
fn a_finite_result_next_to_the_domain_edge_is_not_an_error() {
	// A check that fires on every row, or on the input instead of the result, must fail here.
	let (_, out) = call(&Sqrt::new(), vec![f64s([0.0, 4.0])]).unwrap();
	assert_eq!(out, f64s([0.0, 2.0]));
	let (_, out) = call(&Log::new(), vec![f64s([1.0])]).unwrap();
	assert_eq!(out, f64s([0.0]));
}

#[test]
fn zero_over_zero_follows_the_none_policy() {
	// Otherwise div_none answers a NaN on 0.0 / 0.0 while every other zero divisor answers none.
	let (declared, out) = call(&DivNone::new(), vec![f64s([0.0, 6.0]), f64s([0.0, 3.0])]).unwrap();
	assert!(declared.is_option());
	assert!(matches!(out[0], Value::None { .. }), "0.0 / 0.0 must be none, got {out:?}");
	assert_eq!(out[1], Value::float64(2.0));
}

#[test]
fn zero_over_zero_follows_the_zero_policy() {
	// Otherwise div_zero answers a NaN on 0.0 / 0.0 while every other zero divisor answers 0.0.
	let (_, out) = call(&DivZero::new(), vec![f64s([0.0, 6.0]), f64s([0.0, 3.0])]).unwrap();
	assert_eq!(out.iter().filter(|value| matches!(value, Value::None { .. })).count(), 0);
	assert_eq!(out, f64s([0.0, 2.0]));
}

#[test]
fn a_none_row_over_an_out_of_domain_placeholder_stays_none() {
	// The slot under a none holds an arbitrary value, so checking it must never turn a none row into an error.
	let cases: Vec<(&str, Box<dyn Function>, Vec<Vec<Value>>)> = vec![
		("sqrt", Box::new(Sqrt::new()), vec![none_in_the_middle(-1.0)]),
		("log", Box::new(Log::new()), vec![none_in_the_middle(0.0)]),
		("log2", Box::new(Log2::new()), vec![none_in_the_middle(0.0)]),
		("log10", Box::new(Log10::new()), vec![none_in_the_middle(0.0)]),
		("acos", Box::new(Acos::new()), vec![none_in_the_middle(2.0)]),
		("asin", Box::new(Asin::new()), vec![none_in_the_middle(2.0)]),
		("exp", Box::new(Exp::new()), vec![none_in_the_middle(1000.0)]),
		("round", Box::new(Round::new()), vec![none_in_the_middle(1e308), int32s([2, 2, 2])]),
		("avg", Box::new(Avg::new()), vec![none_in_the_middle(1e308), f64s([0.5, 1e308, 0.25])]),
	];
	for (name, function, args) in cases {
		let (declared, out) = call(function.as_ref(), args).unwrap_or_else(|err| panic!("{name}: {err:?}"));
		assert!(declared.is_option(), "{name}");
		let defined = |row: usize| !matches!(out[row], Value::None { .. });
		assert_eq!((defined(0), defined(1), defined(2)), (true, false, true), "{name}: got {out:?}");
	}
}

#[test]
fn an_out_of_domain_row_next_to_a_none_row_is_still_an_error() {
	// Skipping the check for the whole column once it holds a none would let the NaN of row 0 through.
	let column = vec![Value::float64(-1.0), Value::none_of(ValueType::Float64), Value::float64(4.0)];
	assert_eq!(reason_of(call(&Sqrt::new(), vec![column])), NOT_A_NUMBER);
}

#[test]
fn uuid_parsers_declare_an_option_for_an_optional_input() {
	// A none input row answers none, so a bare declared type would not match the column the routine returns.
	let optional = [(ValueType::Utf8, true)];
	let required = [(ValueType::Utf8, false)];
	assert_eq!(UuidV4::new().return_type_of(&optional), ValueType::Option(Box::new(ValueType::Uuid4)));
	assert_eq!(UuidV4::new().return_type_of(&required), ValueType::Uuid4);
	assert_eq!(UuidV7::new().return_type_of(&optional), ValueType::Option(Box::new(ValueType::Uuid7)));
	assert_eq!(UuidV7::new().return_type_of(&required), ValueType::Uuid7);
}

#[test]
fn an_aggregate_that_reaches_infinity_is_an_error() {
	// Without the check at finalize a group total of infinity is stored as an ordinary float.
	assert_eq!(aggregate_reason(&Avg::new(), f64s([1e308, 1e308, 1e308])), INFINITE, "avg float64");
	assert_eq!(aggregate_reason(&Avg::new(), f32s([3e38, 3e38, 3e38])), INFINITE, "avg float32");
	assert_eq!(aggregate_reason(&Sum::new(), f64s([1e308, 1e308])), INFINITE, "sum float64");
	assert_eq!(aggregate_reason(&Sum::new(), f32s([3e38, 3e38])), INFINITE, "sum float32");
}
