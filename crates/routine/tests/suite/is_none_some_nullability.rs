// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{slice::from_ref, sync::LazyLock};

use reifydb_routine::function::is::{none::IsNone, some::IsSome};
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
		identity::IdentityId,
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

fn optional_int32() -> TypeSpec {
	TypeSpec::optional(ValueType::Int32)
}

fn shapes() -> Vec<(&'static str, TypeSpec, Vec<Value>, Vec<bool>)> {
	vec![
		(
			"non nullable",
			TypeSpec::bare(ValueType::Int32),
			vec![Value::Int32(1), Value::Int32(2), Value::Int32(3)],
			vec![false, false, false],
		),
		(
			"nullable with no none rows",
			optional_int32(),
			vec![Value::Int32(1), Value::Int32(2), Value::Int32(3)],
			vec![false, false, false],
		),
		(
			"some none rows",
			optional_int32(),
			vec![Value::Int32(1), Value::none_of(ValueType::Int32), Value::Int32(3)],
			vec![false, true, false],
		),
		(
			"all none rows",
			optional_int32(),
			vec![
				Value::none_of(ValueType::Int32),
				Value::none_of(ValueType::Int32),
				Value::none_of(ValueType::Int32),
			],
			vec![true, true, true],
		),
		("empty", TypeSpec::bare(ValueType::Int32), vec![], vec![]),
	]
}

#[test]
fn is_none_and_is_some_answer_a_non_nullable_boolean_for_every_input_shape() {
	// Reading the none mask must never hand its mask on to the answer, which is always defined.
	for (label, column_type, values, _) in shapes() {
		assert_eq!(
			result_type(&IsNone::new(), from_ref(&column_type)),
			TypeSpec::bare(ValueType::Bool),
			"is::none declared over a {label} column"
		);
		assert_eq!(
			result_type(&IsSome::new(), from_ref(&column_type)),
			TypeSpec::bare(ValueType::Bool),
			"is::some declared over a {label} column"
		);
		for value in &values {
			let none = call(&IsNone::new(), "is::none", value).unwrap();
			let some = call(&IsSome::new(), "is::some", value).unwrap();

			assert_eq!(none.get_type(), ValueType::Bool, "is::none over a {label} column");
			assert_eq!(some.get_type(), ValueType::Bool, "is::some over a {label} column");
		}
	}
}

#[test]
fn is_none_marks_exactly_the_none_rows_and_is_some_is_its_complement() {
	// Reading the mask the wrong way round, or ignoring an all valid buffer, flips whole columns silently.
	for (label, _, values, expected) in shapes() {
		let none_answers: Vec<String> = values
			.iter()
			.map(|value| call(&IsNone::new(), "is::none", value).unwrap().to_string())
			.collect();
		let some_answers: Vec<String> = values
			.iter()
			.map(|value| call(&IsSome::new(), "is::some", value).unwrap().to_string())
			.collect();

		assert_eq!(
			none_answers,
			expected.iter().map(|v| v.to_string()).collect::<Vec<_>>(),
			"is::none over a {label} column"
		);
		assert_eq!(
			some_answers,
			expected.iter().map(|v| (!v).to_string()).collect::<Vec<_>>(),
			"is::some over a {label} column"
		);
	}
}
