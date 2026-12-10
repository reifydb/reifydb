// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::LazyLock;

use reifydb_routine::function::text::repeat::TextRepeat;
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

fn repeat(args: &[Value]) -> Result<Value, RoutineError> {
	let function = TextRepeat::new();
	let specs: Vec<TypeSpec> = args.iter().map(spec_of).collect();
	let declared = result_type(&function, &specs);
	call_value(&function, &mut ctx("text::repeat"), args, None, &declared)
}

#[test]
fn text_repeat_takes_every_integer_type_as_its_count() {
	// A sum over int32 answers int128; a count type left out fails every view that repeats by a sum.
	let counts = [
		Value::int8(3i8),
		Value::int16(3i16),
		Value::int32(3i32),
		Value::int64(3i64),
		Value::int128(3i128),
		Value::uint8(3u8),
		Value::uint16(3u16),
		Value::uint32(3u32),
		Value::uint64(3u64),
		Value::uint128(3u128),
	];
	for count in counts {
		let ty = count.get_type();
		let result = repeat(&[Value::Utf8("x".to_string()), count])
			.unwrap_or_else(|err| panic!("a {ty:?} count is refused: {err:?}"));
		assert_eq!(result.to_string(), "xxx", "a {ty:?} count of 3");
	}
}

#[test]
fn text_repeat_count_past_i64_is_out_of_range() {
	// A wide count narrowed by a plain cast wraps around and repeats a wrong number of times.
	let count = Value::int128(i64::MAX as i128 + 1);
	let err = repeat(&[Value::Utf8("x".to_string()), count]).expect_err("a count past i64 must be refused");
	match err {
		RoutineError::FunctionExecutionFailed {
			reason,
			..
		} => assert!(reason.contains("out of range"), "the reason names the range: {reason}"),
		other => panic!("expected an out of range failure, got {other:?}"),
	}
}

#[test]
fn text_repeat_rejects_a_non_integer_count_even_with_no_rows() {
	// A type check reached only per row lets a view over an empty table break on its first insert.
	let err = TextRepeat::new()
		.check_types(&Fragment::internal("text::repeat"), &[ValueType::Utf8, ValueType::Utf8])
		.expect_err("a utf8 count must be refused before any row is read");
	match err {
		RoutineError::FunctionInvalidArgumentType {
			argument_index,
			expected,
			actual,
			..
		} => {
			assert_eq!(argument_index, 1);
			assert_eq!(actual, TypeSpec::bare(ValueType::Utf8));
			assert_eq!(expected.len(), 10, "every integer type is named: {expected:?}");
			assert!(expected.contains(&ValueType::Int128), "int128 is named: {expected:?}");
		}
		other => panic!("expected an argument type error, got {other:?}"),
	}
}

#[test]
fn text_repeat_negative_count_is_empty() {
	// A negative count cast to usize would try to allocate an absurd string instead of answering empty.
	let negative = repeat(&[Value::Utf8("x".to_string()), Value::int32(-1)]).unwrap();
	assert_eq!(negative.to_string(), "");
}

#[test]
fn text_repeat_none_count_answers_none() {
	// A none count answered as an empty string would turn a missing value into a present one.
	let none = repeat(&[Value::Utf8("x".to_string()), Value::none_of(ValueType::Int32)]).unwrap();
	assert_eq!(none, Value::none_of(ValueType::Utf8));
}
