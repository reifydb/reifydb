// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{cell::RefCell, collections::VecDeque, sync::LazyLock, thread};

use reifydb_routine::function::math::{
	add::{basic::Add, default::AddDefault, strict::AddStrict},
	clamp::Clamp,
	div::{wrap::DivWrap, zero::DivZero},
	gcd::Gcd,
	lcm::Lcm,
	power::Power,
	round::Round,
	sqrt::Sqrt,
};
use reifydb_routine_abi::{Function, Routine, context::FunctionContext};
use reifydb_runtime::context::{RuntimeContext, statement::StatementContext};
use reifydb_value::{
	fragment::Fragment,
	value::{
		Value,
		identity::IdentityId,
		value_type::{ValueType, type_spec::TypeSpec},
	},
};

fn ctx() -> FunctionContext<'static> {
	static RUNTIME: LazyLock<RuntimeContext> = LazyLock::new(|| RuntimeContext::testing(0, 0));
	static STATEMENT: LazyLock<StatementContext> = LazyLock::new(|| StatementContext {
		time: RUNTIME.clock.now(),
	});
	FunctionContext {
		fragment: Fragment::internal("math"),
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

fn value_form(function: &dyn Function, args: &[Value]) -> Result<Value, String> {
	function.execute(&mut ctx(), args).map_err(|error| error.to_string())
}

fn both(function: &dyn Function, args: &[Value]) -> Result<Value, String> {
	// Every case must answer the same in both forms before its expected value is checked.
	let value = value_form(function, args);
	assert_eq!(format!("{value:?}"), column_answer(), "the value form differs from the column form");
	value
}

#[test]
fn an_overflowed_division_by_zero_answers_a_zero_of_the_result_type() {
	// Without the refill of the overflowed row div_zero answers none, and with the operand type it answers Int8.
	// Column form answers at 9e0748cb71, one per compared call in call order.
	let _column = column_answers(&["Ok(Int16(0))"]);
	assert_eq!(both(&DivZero::new(), &[Value::Int8(7), Value::Int8(0)]), Ok(Value::Int16(0)));
}

#[test]
fn a_none_operand_of_div_zero_stays_none() {
	// Without the check that both operands are defined a none row is filled with zero.
	// Column form answers at 9e0748cb71, one per compared call in call order.
	let _column = column_answers(&["Ok(None { inner: Int16 })"]);
	assert_eq!(
		both(&DivZero::new(), &[Value::none_of(ValueType::Int8), Value::Int8(0)]),
		Ok(Value::none_of(ValueType::Int16))
	);
}

#[test]
fn an_untyped_none_operand_of_div_zero_is_filled_like_an_overflow() {
	// The column form reads an untyped none operand as present, so the row must answer zero, never none.
	// Column form answers at 9e0748cb71, one per compared call in call order.
	let _column = column_answers(&["Ok(Int32(0))"]);
	assert_eq!(both(&DivZero::new(), &[Value::none(), Value::Int32(5)]), Ok(Value::Int32(0)));
}

#[test]
fn an_untyped_none_operand_of_add_strict_raises_the_message() {
	// The column form reads an untyped none operand as present, so the row must raise, never answer none.
	// Column form answers at 9e0748cb71, one per compared call in call order.
	let _column = column_answers(&["Err(\"function math execution failed: too big\")"]);
	let answer = both(&AddStrict::new(), &[Value::none(), Value::Int32(5), Value::Utf8("too big".to_string())]);
	assert!(answer.as_ref().is_err_and(|error| error.contains("too big")), "got {answer:?}");
}

#[test]
fn the_fallback_is_answered_in_the_result_type() {
	// Without the coercion the overflowed row answers the fallback as Int8, never the declared Int128.
	// Column form answers at 9e0748cb71, one per compared call in call order.
	let _column = column_answers(&["Ok(Int128(7))"]);
	assert_eq!(
		both(&AddDefault::new(), &[Value::Int128(i128::MAX), Value::Int128(1), Value::Int8(7)]),
		Ok(Value::Int128(7))
	);
}

#[test]
fn a_fallback_that_does_not_fit_the_result_type_is_an_error_on_every_row() {
	// The fallback must be coerced even when the row did not overflow, otherwise this row answers 2.
	// Column form answers at 9e0748cb71, one per compared call in call order.
	let _column = column_answers(&[
		"Err(\"Error NUMBER_002\\n  number out of range\\n\\nHELP\\n  use a value within range -32_768 to 32_767 or use a wider type\\n\\nNOTES\\n  • valid range: -32_768 to 32_767\\n\")",
	]);
	let answer = both(&AddDefault::new(), &[Value::Int8(1), Value::Int8(1), Value::Int32(100_000)]);
	assert!(answer.is_err(), "expected an out of range error, got {answer:?}");
}

#[test]
fn a_none_fallback_leaves_the_overflowed_row_none() {
	// Without the none arm the overflowed row would need a value that does not exist.
	// Column form answers at 9e0748cb71, one per compared call in call order.
	let _column = column_answers(&["Ok(None { inner: Int128 })"]);
	assert_eq!(
		both(
			&AddDefault::new(),
			&[Value::Int128(i128::MAX), Value::Int128(1), Value::none_of(ValueType::Int8)]
		),
		Ok(Value::none_of(ValueType::Int128))
	);
}

#[test]
fn a_strict_overflow_raises_the_message() {
	// Without the overflow check add_strict answers none instead of raising the caller's message.
	// Column form answers at 9e0748cb71, one per compared call in call order.
	let _column = column_answers(&["Err(\"function math execution failed: too big\")"]);
	let answer = both(
		&AddStrict::new(),
		&[Value::Int128(i128::MAX), Value::Int128(1), Value::Utf8("too big".to_string())],
	);
	assert!(answer.as_ref().is_err_and(|error| error.contains("too big")), "got {answer:?}");
}

#[test]
fn a_strict_overflow_with_a_none_message_raises_an_empty_reason() {
	// A none message must still raise, exactly as the column form does on the empty text under the none.
	// Column form answers at 9e0748cb71, one per compared call in call order.
	let _column = column_answers(&["Err(\"function math execution failed: \")"]);
	let answer =
		both(&AddStrict::new(), &[Value::Int128(i128::MAX), Value::Int128(1), Value::none_of(ValueType::Utf8)]);
	assert!(answer.is_err(), "expected an error, got {answer:?}");
}

#[test]
fn an_untyped_none_operand_answers_a_none_of_the_other_operand_type() {
	// The widened result type must never be used here: the column form answers Int32, not Int64.
	// Column form answers at 9e0748cb71, one per compared call in call order.
	let _column = column_answers(&["Ok(None { inner: Int32 })"]);
	assert_eq!(both(&Add::new(), &[Value::none(), Value::Int32(5)]), Ok(Value::none_of(ValueType::Int32)));
}

#[test]
fn a_typed_none_operand_answers_a_none_of_the_result_type() {
	// The operand type must never be used here: the column form answers the widened Int64.
	// Column form answers at 9e0748cb71, one per compared call in call order.
	let _column = column_answers(&["Ok(None { inner: Int64 })"]);
	assert_eq!(
		both(&Add::new(), &[Value::none_of(ValueType::Int8), Value::Int32(5)]),
		Ok(Value::none_of(ValueType::Int64))
	);
}

#[test]
fn two_untyped_none_operands_answer_an_untyped_none() {
	// Without the early answer the routine raises a type error for Any.
	// Column form answers at 9e0748cb71, one per compared call in call order.
	let _column = column_answers(&["Ok(None { inner: Any })"]);
	assert_eq!(both(&Add::new(), &[Value::none(), Value::none()]), Ok(Value::none()));
}

#[test]
fn a_text_operand_is_rejected_at_its_own_index() {
	// The argument index must be the one of the bad operand, otherwise the error points at the wrong argument.
	// Column form answers at 9e0748cb71, one per compared call in call order.
	let _column = column_answers(&["Err(\"function math argument 2 has invalid type: got Utf8\")"]);
	let answer = both(&Add::new(), &[Value::Int8(1), Value::Utf8("a".to_string())]);
	assert!(answer.is_err(), "expected a type error, got {answer:?}");
}

#[test]
fn a_wrapping_division_of_floats_answers_the_same_in_both_forms() {
	// The finite check must run on the value form too, otherwise a quotient by zero differs from the column form.
	// Column form answers at 9e0748cb71, one per compared call in call order.
	let _column = column_answers(&["Ok(Float64(OrderedF64(0.0)))", "Ok(Float64(OrderedF64(0.25)))"]);
	both(&DivWrap::new(), &[Value::float64(1.0), Value::float64(0.0)]).ok();
	assert_eq!(both(&DivWrap::new(), &[Value::float64(1.0), Value::float64(4.0)]), Ok(Value::float64(0.25)));
}

#[test]
fn gcd_of_a_fraction_is_none() {
	// An operand that is not a whole number must answer none, never an error.
	// Column form answers at 9e0748cb71, one per compared call in call order.
	let _column = column_answers(&["Ok(None { inner: Int64 })"]);
	assert_eq!(both(&Gcd::new(), &[Value::float64(1.5), Value::Int32(2)]), Ok(Value::none_of(ValueType::Int64)));
}

#[test]
fn power_with_a_negative_whole_exponent_is_zero() {
	// Without the sign check a negative exponent cannot be read as u32 and raises out of range.
	// Column form answers at 9e0748cb71, one per compared call in call order.
	let _column = column_answers(&["Ok(Int64(0))"]);
	assert_eq!(both(&Power::new(), &[Value::Int32(2), Value::Int32(-1)]), Ok(Value::Int64(0)));
}

#[test]
fn power_that_outgrows_the_result_type_is_an_error() {
	// The overflow must raise, never wrap or saturate.
	// Column form answers at 9e0748cb71, one per compared call in call order.
	let _column = column_answers(&[
		"Err(\"Error NUMBER_002\\n  number out of range\\n\\nHELP\\n  use a value within range -170_141_183_460_469_231_731_687_303_715_884_105_728 to 170_141_183_460_469_231_731_687_303_715_884_105_727 or use a wider type\\n\\nNOTES\\n  • valid range: -170_141_183_460_469_231_731_687_303_715_884_105_728 to 170_141_183_460_469_231_731_687_303_715_884_105_727\\n\")",
	]);
	let answer = both(&Power::new(), &[Value::Int128(i128::MAX), Value::Int128(2)]);
	assert!(answer.is_err(), "expected an out of range error, got {answer:?}");
}

#[test]
fn power_with_a_none_operand_answers_a_none_of_the_promoted_type() {
	// The none must carry the promoted type, not the type of the none operand.
	// Column form answers at 9e0748cb71, one per compared call in call order.
	let _column = column_answers(&["Ok(None { inner: Float64 })"]);
	assert_eq!(
		both(&Power::new(), &[Value::none_of(ValueType::Int8), Value::float64(2.0)]),
		Ok(Value::none_of(ValueType::Float64))
	);
}

#[test]
fn clamp_answers_in_the_promoted_type() {
	// Without the coercion the bound is answered in its own type, never the declared promoted type.
	// Column form answers at 9e0748cb71, one per compared call in call order.
	let _column = column_answers(&["Ok(Int128(3))"]);
	assert_eq!(both(&Clamp::new(), &[Value::Int8(5), Value::Int32(1), Value::Int64(3)]), Ok(Value::Int128(3)));
}

#[test]
fn clamp_with_crossed_bounds_is_an_error() {
	// The bounds must be checked before the value is compared, otherwise crossed bounds answer a value.
	// Column form answers at 9e0748cb71, one per compared call in call order.
	let _column =
		column_answers(&["Err(\"function math execution failed: clamp lower bound 9 exceeds upper bound 1\")"]);
	let answer = both(&Clamp::new(), &[Value::Int8(5), Value::Int8(9), Value::Int8(1)]);
	assert!(
		answer.as_ref().is_err_and(|error| error.contains("clamp lower bound 9 exceeds upper bound 1")),
		"got {answer:?}"
	);
}

#[test]
fn clamp_with_a_none_bound_is_none() {
	// A none bound must never be read as a number.
	// Column form answers at 9e0748cb71, one per compared call in call order.
	let _column = column_answers(&["Ok(None { inner: Int32 })"]);
	assert_eq!(
		both(&Clamp::new(), &[Value::Int8(5), Value::none_of(ValueType::Int8), Value::Int8(9)]),
		Ok(Value::none_of(ValueType::Int32))
	);
}

#[test]
fn round_with_none_digits_is_a_none_of_the_value_type() {
	// The none digits must make the row none before any rounding, otherwise the row rounds to 0 digits.
	// Column form answers at 9e0748cb71, one per compared call in call order.
	let _column = column_answers(&["Ok(None { inner: Float64 })"]);
	assert_eq!(
		both(&Round::new(), &[Value::float64(1.25), Value::none_of(ValueType::Int32)]),
		Ok(Value::none_of(ValueType::Float64))
	);
}

#[test]
fn round_of_a_whole_number_never_reads_the_digits() {
	// Digits that do not fit Int32 must not raise for a whole number, exactly as the column form.
	// Column form answers at 9e0748cb71, one per compared call in call order.
	let _column = column_answers(&["Ok(Int32(7))"]);
	assert_eq!(both(&Round::new(), &[Value::Int32(7), Value::Int64(i64::MAX)]), Ok(Value::Int32(7)));
}

#[test]
fn round_of_a_float_with_digits_out_of_range_is_an_error() {
	// The digits must be narrowed with a range check, otherwise they wrap to another number of digits.
	// Column form answers at 9e0748cb71, one per compared call in call order.
	let _column = column_answers(&[
		"Err(\"function math execution failed: 9223372036854775807 is out of range for Int32\")",
	]);
	let answer = both(&Round::new(), &[Value::float64(1.25), Value::Int64(i64::MAX)]);
	assert!(answer.as_ref().is_err_and(|error| error.contains("is out of range for")), "got {answer:?}");
}

#[test]
fn sqrt_of_a_none_is_none_and_of_a_negative_number_is_an_error() {
	// The none must be answered before the type check, and the NaN must stay an error.
	// Column form answers at 9e0748cb71, one per compared call in call order.
	let _column = column_answers(&[
		"Ok(None { inner: Float64 })",
		"Err(\"function math execution failed: result is not a number\")",
	]);
	assert_eq!(both(&Sqrt::new(), &[Value::none_of(ValueType::Utf8)]), Ok(Value::none_of(ValueType::Float64)));
	let answer = both(&Sqrt::new(), &[Value::Int32(-5)]);
	assert!(answer.as_ref().is_err_and(|error| error.contains("result is not a number")), "got {answer:?}");
}

#[test]
fn gcd_and_lcm_declare_an_optional_result_only_for_an_argument_they_answer_none_for() {
	// A plain Int64 declared for a float argument lets a none travel in a column declared not optional.
	let optional = TypeSpec::optional(ValueType::Int64);
	for whole in [ValueType::Int8, ValueType::Int128, ValueType::Uint64] {
		assert_eq!(Gcd::new().return_type(&[whole.clone(), ValueType::Int32]), ValueType::Int64, "{whole:?}");
		assert_eq!(Lcm::new().return_type(&[ValueType::Int32, whole.clone()]), ValueType::Int64, "{whole:?}");
	}
	for other in [ValueType::Float64, ValueType::Uint128] {
		assert_eq!(
			Gcd::new().return_type_of(&[TypeSpec::bare(other.clone()), TypeSpec::bare(ValueType::Int32)]),
			optional,
			"{other:?}"
		);
		assert_eq!(
			Lcm::new().return_type_of(&[TypeSpec::bare(ValueType::Int32), TypeSpec::bare(other.clone())]),
			optional,
			"{other:?}"
		);
	}
}
