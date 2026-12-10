// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::LazyLock;

use reifydb_routine::function::text::length::TextLength;
use reifydb_routine_abi::{
	Function, Routine,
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

fn call(function: &dyn Function, name: &str, args: &[Value]) -> Result<Value, RoutineError> {
	let specs: Vec<TypeSpec> = args.iter().map(spec_of).collect();
	let declared = result_type(function, &specs);
	call_value(function, &mut ctx(name), args, None, &declared)
}

#[test]
fn text_length_over_a_large_utf8_column_answers_int32_not_int64() {
	// A 64 bit byte length left unnarrowed changes the declared column type and the wire bytes.
	let routine = TextLength::new();

	for text in ["a", "cafe", ""] {
		let answer = call(&routine, "text::length", &[Value::Utf8(text.to_string())]).unwrap();

		assert!(matches!(answer, Value::Int32(_)), "{text:?} answered {answer:?}");
		assert_eq!(answer.get_type(), routine.return_type(&[ValueType::Utf8]));
	}
}

#[test]
fn text_length_counts_bytes_not_characters() {
	// A character count would silently answer 4 for a four character string holding five bytes.
	let routine = TextLength::new();

	let answer = call(&routine, "text::length", &[Value::Utf8("café".to_string())]).unwrap();

	assert_eq!(answer.to_string(), "5");
}

#[test]
fn text_length_of_an_empty_column_answers_an_empty_non_nullable_int32() {
	// An empty input must not gain a none mask, otherwise the column turns into an optional type.
	let routine = TextLength::new();

	assert_eq!(result_type(&routine, &[TypeSpec::bare(ValueType::Utf8)]), TypeSpec::bare(ValueType::Int32));
}
