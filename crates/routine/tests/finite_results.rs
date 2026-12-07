// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::{Arc, LazyLock};

use arrow_array::{Array, ArrayRef, Float64Array, cast::AsArray, types::Float64Type};
use arrow_buffer::{NullBuffer, ScalarBuffer};
use arrow_schema::{DataType, Field, FieldRef};
use reifydb_core::value::column::{
	factory::{float32, float64, int32, utf8},
	view::group_by::GroupId,
};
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
use reifydb_routine_abi::{Function, Routine, context::FunctionContext, error::RoutineError};
use reifydb_runtime::context::{RuntimeContext, statement::StatementContext};
use reifydb_value::{
	fragment::Fragment,
	value::{identity::IdentityId, value_type::ValueType},
};

const NOT_A_NUMBER: &str = "result is not a number";
const INFINITE: &str = "result is infinite";

fn ctx(row_count: usize) -> FunctionContext<'static> {
	static RUNTIME: LazyLock<RuntimeContext> = LazyLock::new(|| RuntimeContext::testing(0, 0));
	static STATEMENT: LazyLock<StatementContext> = LazyLock::new(|| StatementContext {
		time: RUNTIME.clock.now(),
	});
	FunctionContext {
		fragment: Fragment::internal("math"),
		identity: IdentityId::root(),
		row_count,
		runtime_context: &RUNTIME,
		statement: &STATEMENT,
		input_types: &[],
	}
}

fn call(function: &dyn Function, args: Vec<(FieldRef, ArrayRef)>) -> Result<(FieldRef, ArrayRef), RoutineError> {
	let row_count = args.first().map_or(0, |(_, array)| array.len());
	function.call(&mut ctx(row_count), &args)
}

fn f64s<const N: usize>(values: [f64; N]) -> (FieldRef, ArrayRef) {
	float64("x", values)
}

fn f32s<const N: usize>(values: [f32; N]) -> (FieldRef, ArrayRef) {
	float32("x", values)
}

fn none_in_the_middle(placeholder: f64) -> (FieldRef, ArrayRef) {
	// The factory would zero the slot under a none, so the column is built raw to keep the placeholder there.
	let values = ScalarBuffer::from(vec![0.5, placeholder, 0.25]);
	let nulls = NullBuffer::from(vec![true, false, true]);
	(Arc::new(Field::new("x", DataType::Float64, true)), Arc::new(Float64Array::new(values, Some(nulls))))
}

fn reason_of(result: Result<(FieldRef, ArrayRef), RoutineError>) -> String {
	match result {
		Err(RoutineError::FunctionExecutionFailed {
			reason,
			..
		}) => reason,
		other => format!("{other:?}"),
	}
}

fn rows(count: usize) -> Vec<(GroupId, Vec<usize>)> {
	vec![(GroupId(0), (0..count).collect())]
}

fn aggregate_reason(function: &dyn Function, column: (FieldRef, ArrayRef)) -> String {
	let mut accumulator = function.accumulator(&mut ctx(0), &[]).unwrap().expect("an aggregate");
	let count = column.1.len();
	accumulator.update(&[column], &rows(count)).unwrap();
	match accumulator.finalize() {
		Err(RoutineError::FunctionExecutionFailed {
			reason,
			..
		}) => reason,
		other => format!("{:?}", other.map(|(_, column)| column)),
	}
}

#[test]
fn a_result_that_is_not_a_number_is_an_error() {
	// Without the check a NaN leaves the routine and compares equal to itself and greater than every number.
	let cases: Vec<(&str, Box<dyn Function>, Vec<(FieldRef, ArrayRef)>)> = vec![
		("sqrt", Box::new(Sqrt::new()), vec![f64s([-1.0])]),
		("log", Box::new(Log::new()), vec![f64s([-1.0])]),
		("log2", Box::new(Log2::new()), vec![f64s([-1.0])]),
		("log10", Box::new(Log10::new()), vec![f64s([-1.0])]),
		("acos", Box::new(Acos::new()), vec![f64s([2.0])]),
		("asin", Box::new(Asin::new()), vec![f64s([2.0])]),
		("power float64", Box::new(Power::new()), vec![f64s([-0.25]), f64s([0.5])]),
		("power float32", Box::new(Power::new()), vec![f32s([-0.25]), f32s([0.5])]),
		("round float64", Box::new(Round::new()), vec![f64s([1.5]), int32("p", [400])]),
		("round float32", Box::new(Round::new()), vec![f32s([1.5]), int32("p", [39])]),
		("div_saturate", Box::new(DivSaturate::new()), vec![f64s([0.0]), f64s([0.0])]),
		("div_default", Box::new(DivDefault::new()), vec![f64s([0.0]), f64s([0.0]), f64s([5.0])]),
		("div_strict", Box::new(DivStrict::new()), vec![f64s([0.0]), f64s([0.0]), utf8("m", ["overflowed"])]),
	];
	for (name, function, args) in cases {
		assert_eq!(reason_of(call(function.as_ref(), args)), NOT_A_NUMBER, "{name}");
	}
}

#[test]
fn an_infinite_result_is_an_error() {
	// Without the check an infinity leaves the routine as an ordinary float and poisons every later sum.
	let cases: Vec<(&str, Box<dyn Function>, Vec<(FieldRef, ArrayRef)>)> = vec![
		("log", Box::new(Log::new()), vec![f64s([0.0])]),
		("log2", Box::new(Log2::new()), vec![f64s([0.0])]),
		("log10", Box::new(Log10::new()), vec![f64s([0.0])]),
		("exp", Box::new(Exp::new()), vec![f64s([1000.0])]),
		("power float64", Box::new(Power::new()), vec![f64s([1e308]), f64s([2.0])]),
		("round float64", Box::new(Round::new()), vec![f64s([1e308]), int32("p", [2])]),
		("round float32", Box::new(Round::new()), vec![f32s([1e38]), int32("p", [2])]),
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
	assert_eq!(out.as_primitive::<Float64Type>().values().to_vec(), vec![0.0, 2.0]);
	let (_, out) = call(&Log::new(), vec![f64s([1.0])]).unwrap();
	assert_eq!(out.as_primitive::<Float64Type>().values().to_vec(), vec![0.0]);
}

#[test]
fn zero_over_zero_follows_the_none_policy() {
	// Otherwise div_none answers a NaN on 0.0 / 0.0 while every other zero divisor answers none.
	let (field, out) = call(&DivNone::new(), vec![f64s([0.0, 6.0]), f64s([0.0, 3.0])]).unwrap();
	assert!(field.is_nullable());
	assert!(out.is_null(0), "0.0 / 0.0 must be none, got {out:?}");
	assert_eq!(out.as_primitive::<Float64Type>().value(1), 2.0);
}

#[test]
fn zero_over_zero_follows_the_zero_policy() {
	// Otherwise div_zero answers a NaN on 0.0 / 0.0 while every other zero divisor answers 0.0.
	let (_, out) = call(&DivZero::new(), vec![f64s([0.0, 6.0]), f64s([0.0, 3.0])]).unwrap();
	assert_eq!(out.null_count(), 0);
	assert_eq!(out.as_primitive::<Float64Type>().values().to_vec(), vec![0.0, 2.0]);
}

#[test]
fn a_none_row_over_an_out_of_domain_placeholder_stays_none() {
	// The slot under a none holds an arbitrary value, so checking it must never turn a none row into an error.
	let cases: Vec<(&str, Box<dyn Function>, Vec<(FieldRef, ArrayRef)>)> = vec![
		("sqrt", Box::new(Sqrt::new()), vec![none_in_the_middle(-1.0)]),
		("log", Box::new(Log::new()), vec![none_in_the_middle(0.0)]),
		("log2", Box::new(Log2::new()), vec![none_in_the_middle(0.0)]),
		("log10", Box::new(Log10::new()), vec![none_in_the_middle(0.0)]),
		("acos", Box::new(Acos::new()), vec![none_in_the_middle(2.0)]),
		("asin", Box::new(Asin::new()), vec![none_in_the_middle(2.0)]),
		("exp", Box::new(Exp::new()), vec![none_in_the_middle(1000.0)]),
		("round", Box::new(Round::new()), vec![none_in_the_middle(1e308), int32("p", [2, 2, 2])]),
		("avg", Box::new(Avg::new()), vec![none_in_the_middle(1e308), f64s([0.5, 1e308, 0.25])]),
	];
	for (name, function, args) in cases {
		let (field, out) = call(function.as_ref(), args).unwrap_or_else(|err| panic!("{name}: {err:?}"));
		assert!(field.is_nullable(), "{name}");
		assert_eq!(
			(out.is_valid(0), out.is_valid(1), out.is_valid(2)),
			(true, false, true),
			"{name}: got {out:?}"
		);
	}
}

#[test]
fn an_out_of_domain_row_next_to_a_none_row_is_still_an_error() {
	// Skipping the check for the whole column once it holds a none would let the NaN of row 0 through.
	let values = ScalarBuffer::from(vec![-1.0, 0.0, 4.0]);
	let nulls = NullBuffer::from(vec![true, false, true]);
	let column: (FieldRef, ArrayRef) =
		(Arc::new(Field::new("x", DataType::Float64, true)), Arc::new(Float64Array::new(values, Some(nulls))));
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
