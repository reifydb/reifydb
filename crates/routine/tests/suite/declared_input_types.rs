// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{cell::RefCell, collections::VecDeque, slice, sync::LazyLock, thread};

use reifydb_model::value::group::GroupId;
use reifydb_routine::function::{
	math::{
		avg::Avg,
		ceil::Ceil,
		floor::Floor,
		max::Max,
		min::Min,
		mul::{basic::Mul, default::MulDefault},
		round::Round,
		sum::Sum,
	},
	meta::r#type::Type,
	stats::digest::StatsDigest,
	text::repeat::TextRepeat,
	uuid::{v4::UuidV4, v7::UuidV7},
};
use reifydb_routine_abi::{Function, context::FunctionContext, error::RoutineError};
use reifydb_runtime::context::{RuntimeContext, statement::StatementContext};
use reifydb_value::{
	fragment::Fragment,
	value::{
		Value,
		constraint::{precision::Precision, scale::Scale},
		decimal::Decimal,
		identity::IdentityId,
		value_type::{ValueType, type_spec::TypeSpec},
	},
};

type Finalized = (TypeSpec, Vec<(GroupId, Value)>);

fn ctx(input_types: &[TypeSpec]) -> FunctionContext<'_> {
	static RUNTIME: LazyLock<RuntimeContext> = LazyLock::new(|| RuntimeContext::testing(0, 0));
	static STATEMENT: LazyLock<StatementContext> = LazyLock::new(|| StatementContext {
		time: RUNTIME.clock.now(),
	});
	FunctionContext {
		fragment: Fragment::internal("call"),
		identity: IdentityId::root(),
		runtime_context: &RUNTIME,
		statement: &STATEMENT,
		input_types,
	}
}

fn optional(value_type: ValueType) -> TypeSpec {
	TypeSpec::optional(value_type)
}

fn bare(value_type: ValueType) -> TypeSpec {
	TypeSpec::bare(value_type)
}

fn decimal_type(precision: u8, scale: u8) -> ValueType {
	ValueType::decimal(Precision::new(precision), Scale::new(scale))
}

fn decimal(text: &str) -> Value {
	Value::Decimal(Decimal::parse(text).expect("the test decimal parses"))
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

fn value_form(function: &dyn Function, types: &[TypeSpec], args: &[Value]) -> Result<Value, String> {
	function.execute(&mut ctx(types), args).map_err(|error| error.to_string())
}

fn per_row(function: &dyn Function, types: &[TypeSpec], values: &[Value]) -> Finalized {
	let mut accumulator = function.accumulator(&mut ctx(types), &[]).unwrap().expect("an aggregate");
	for value in values {
		accumulator.update(GroupId(0), slice::from_ref(value)).expect("the row update");
	}
	accumulator.finalize().expect("the row finalize")
}

#[test]
fn ceil_floor_and_round_per_value_raise_when_the_result_outgrows_the_declared_precision() {
	// Without the declared type the value reports the widest precision, so 10.00 fits and no error is raised.
	// Column form answers at 9e0748cb71, one per compared call in call order.
	let _column = column_answers(&[
		"Err(\"function call execution failed: ceil of 9.99 is out of range for Decimal(3, 2)\")",
		"Err(\"function call execution failed: floor of -9.99 is out of range for Decimal(3, 2)\")",
		"Err(\"function call execution failed: round of 9.99 is out of range for Decimal(3, 2)\")",
	]);
	let declared = [bare(decimal_type(3, 2))];
	let cases: [(&dyn Function, &str, &str); 3] = [
		(&Ceil::new(), "9.99", "ceil of 9.99 is out of range for Decimal(3, 2)"),
		(&Floor::new(), "-9.99", "floor of -9.99 is out of range for Decimal(3, 2)"),
		(&Round::new(), "9.99", "round of 9.99 is out of range for Decimal(3, 2)"),
	];
	for (function, input, reason) in cases {
		let args = [decimal(input)];
		let raised = value_form(function, &declared, &args).expect_err("the result needs four digits");
		assert!(raised.contains(reason), "the error names the declared type: {raised}");
		assert_eq!(format!("{:?}", Err::<Value, _>(raised)), column_answer(), "{reason}");
	}
}

#[test]
fn ceil_floor_and_round_per_value_without_declared_types_widen_by_one_digit_for_the_carry() {
	// An inferred precision is no user contract, so the carry must widen it by one digit instead of raising.
	let cases: [(&dyn Function, &str, &str); 3] =
		[(&Ceil::new(), "9.99", "10.00"), (&Floor::new(), "-9.99", "-10.00"), (&Round::new(), "9.99", "10.00")];
	for (function, input, expected) in cases {
		let answer = value_form(function, &[], &[decimal(input)]).expect("the carry fits one more digit");
		assert_eq!(answer, decimal(expected), "{input}");
		assert_eq!(answer.get_type(), decimal_type(4, 2), "{input}");
	}
	let none_digits = [decimal("9.99"), Value::none_of(ValueType::Int32)];
	let answer = value_form(&Round::new(), &[], &none_digits).expect("a none digit count answers a none");
	assert_eq!(
		format!("{answer:?}"),
		format!("{:?}", Value::none_of(decimal_type(4, 2))),
		"a none digit count widens like a value"
	);
}

#[test]
fn round_per_value_of_a_none_digit_count_answers_a_none_of_the_declared_decimal() {
	// Without the declared type the none carries the widest precision, never the column's Decimal(10, 2).
	// Column form answers at 9e0748cb71, one per compared call in call order.
	let _column = column_answers(&["Ok(None { inner: Decimal { precision: Precision(10), scale: Scale(2) } })"]);
	let declared = [bare(decimal_type(10, 2)), optional(ValueType::Int32)];
	let args = [decimal("1.25"), Value::none_of(ValueType::Int32)];
	assert_eq!(value_form(&Round::new(), &declared, &args), Ok(Value::none_of(decimal_type(10, 2))));
	assert_eq!(format!("{:?}", value_form(&Round::new(), &declared, &args)), column_answer());
}

#[test]
fn a_decimal_multiply_per_value_has_the_result_type_of_the_column_form() {
	// Without the declared types the result type is built from the widest precision: Decimal(76, 1), never
	// Decimal(13, 1).
	// Column form answers at 9e0748cb71, one per compared call in call order.
	let _column = column_answers(&["Ok(None { inner: Decimal { precision: Precision(13), scale: Scale(1) } })"]);
	let declared = [bare(decimal_type(3, 1)), optional(ValueType::Int32)];
	let args = [decimal("1.5"), Value::none_of(ValueType::Int32)];
	assert_eq!(value_form(&Mul::new(), &declared, &args), Ok(Value::none_of(decimal_type(13, 1))));
	assert_eq!(format!("{:?}", value_form(&Mul::new(), &declared, &args)), column_answer());
}

#[test]
fn a_decimal_multiply_per_value_computes_the_value_of_the_column_form() {
	// A native kernel that skipped the fit to the result type would answer other digits than the column form.
	// Column form answers at 9e0748cb71, one per compared call in call order.
	let _column = column_answers(&["Ok(Decimal(Decimal { unscaled: 3375, scale: 3, precision: 7 }))"]);
	let declared = [bare(decimal_type(3, 1)), bare(decimal_type(4, 2))];
	let args = [decimal("1.5"), decimal("2.25")];
	let answered = value_form(&Mul::new(), &declared, &args).expect("the product fits");
	assert_eq!(answered.to_string(), "3.375");
	assert_eq!(format!("{:?}", Ok::<_, String>(answered)), column_answer());
}

#[test]
fn a_decimal_multiply_with_a_fallback_per_value_widens_the_result_type_like_the_column_form() {
	// Without the fallback's declared digits the none is typed by the two operands only: Decimal(7, 3).
	// Column form answers at 9e0748cb71, one per compared call in call order.
	let _column = column_answers(&["Ok(None { inner: Decimal { precision: Precision(12), scale: Scale(4) } })"]);
	let declared = [bare(decimal_type(3, 1)), optional(decimal_type(4, 2)), bare(decimal_type(12, 4))];
	let args = [decimal("1.5"), Value::none_of(decimal_type(4, 2)), decimal("7.0000")];
	let answered = value_form(&MulDefault::new(), &declared, &args);
	assert_eq!(format!("{answered:?}"), column_answer());
	assert_eq!(answered, Ok(Value::none_of(decimal_type(12, 4))));
}

#[test]
fn meta_type_per_value_of_a_defined_value_from_an_optional_column_says_option() {
	// A defined value has no optional flag, so without the declared type the answer is Int4.
	// Column form answers at 9e0748cb71, one per compared call in call order.
	let _column = column_answers(&["Utf8(\"Option(Int32)\")"]);
	let declared = [optional(ValueType::Int32)];
	let args = [Value::Int32(7)];
	assert_eq!(value_form(&Type::new(), &declared, &args), Ok(Value::Utf8(declared[0].to_string())));
	assert_eq!(
		format!("{:?}", value_form(&Type::new(), &declared, &args).expect("the value form")),
		column_answer()
	);
}

#[test]
fn meta_type_per_value_without_declared_types_names_the_value_type() {
	// A fallback that named nothing would break every caller that does not fill the declared types yet.
	assert_eq!(value_form(&Type::new(), &[], &[Value::Int32(7)]), Ok(Value::Utf8(ValueType::Int32.to_string())));
}

#[test]
fn minimum_and_maximum_per_row_finalize_with_the_declared_decimal_precision() {
	// Without the declared type the first value sets the type, and a decimal value reports the widest precision.
	// Column form answers at 9e0748cb71, one per compared call in call order.
	let _column = column_answers(&[
		"(TypeSpec { value_type: Decimal { precision: Precision(10), scale: Scale(2) }, optional: false }, [(GroupId(0), Decimal(Decimal { unscaled: 150, scale: 2, precision: 10 }))])",
		"(TypeSpec { value_type: Decimal { precision: Precision(10), scale: Scale(2) }, optional: false }, [(GroupId(0), Decimal(Decimal { unscaled: 325, scale: 2, precision: 10 }))])",
	]);
	let declared = bare(decimal_type(10, 2));
	let values = [decimal("3.25"), decimal("1.50"), decimal("2.75")];
	let cases: [(&dyn Function, &str); 2] = [(&Min::new(), "1.50"), (&Max::new(), "3.25")];
	for (function, expected) in cases {
		let finalized = per_row(function, slice::from_ref(&declared), &values);
		assert_eq!(finalized, (declared.clone(), vec![(GroupId(0), decimal(expected))]));
		assert_eq!(format!("{finalized:?}"), column_answer());
	}
}

#[test]
fn accumulators_per_row_finalize_with_the_declared_type_when_no_row_arrives() {
	// Without the type read at creation a group-less finalize falls back to a made-up type: Float64, Int64 or
	// Decimal(76, 6).
	// Column form answers at 9e0748cb71, one per compared call in call order.
	let _column = column_answers(&[
		"(TypeSpec { value_type: Decimal { precision: Precision(10), scale: Scale(2) }, optional: false }, [])",
		"(TypeSpec { value_type: Decimal { precision: Precision(10), scale: Scale(2) }, optional: false }, [])",
		"(TypeSpec { value_type: Decimal { precision: Precision(76), scale: Scale(2) }, optional: false }, [])",
		"(TypeSpec { value_type: Decimal { precision: Precision(76), scale: Scale(6) }, optional: false }, [])",
	]);
	let declared = bare(decimal_type(10, 2));
	let cases: [&dyn Function; 4] = [&Min::new(), &Max::new(), &Sum::new(), &Avg::new()];
	for function in cases {
		let finalized = per_row(function, slice::from_ref(&declared), &[]);
		assert_eq!(format!("{finalized:?}"), column_answer(), "{}", function.info().name);
		assert!(finalized.1.is_empty(), "no row makes no group");
	}
	assert_eq!(per_row(&Min::new(), slice::from_ref(&declared), &[]).0, declared);
	assert_eq!(
		per_row(&Sum::new(), slice::from_ref(&declared), &[]).0,
		bare(decimal_type(Precision::MAX.value(), 2))
	);
}

#[test]
fn accumulators_per_row_without_declared_types_keep_the_type_of_no_input() {
	// A caller that does not fill the declared types yet must keep the answers it has today.
	assert_eq!(per_row(&Min::new(), &[], &[]).0, bare(ValueType::Float64));
	assert_eq!(per_row(&Sum::new(), &[], &[]).0, bare(ValueType::Int128));
	assert_eq!(per_row(&Min::new(), &[], &[decimal("1.50")]).0, bare(decimal_type(3, 2)));
}

#[test]
fn stats_digest_per_row_finalizes_with_the_declared_digest_type_when_no_row_arrives() {
	// Without the type read at creation a merge over no row answers an untyped none column, never the input digest
	// type.
	// Column form answers at 9e0748cb71, one per compared call in call order.
	let _column = column_answers(&[
		"(TypeSpec { value_type: Digest { inner: TypeSpec { value_type: Duration, optional: false }, accuracy: 30000 }, optional: false }, [])",
	]);
	let declared = bare(ValueType::digest(ValueType::Duration, 30000));
	let finalized = per_row(&StatsDigest::new(), slice::from_ref(&declared), &[]);
	assert_eq!(finalized, (declared.clone(), Vec::new()));
	assert_eq!(format!("{finalized:?}"), column_answer());
}

#[test]
fn uuid_parse_per_value_names_the_declared_optional_type_in_its_type_error() {
	// A defined value has no optional flag, so without the declared type the error names Int4, never Option(Int4).
	let declared = [optional(ValueType::Int32)];
	let cases: [&dyn Function; 2] = [&UuidV4::new(), &UuidV7::new()];
	for function in cases {
		let raised = function
			.execute(&mut ctx(&declared), &[Value::Int32(7)])
			.expect_err("an integer is not a uuid text");
		match raised {
			RoutineError::FunctionInvalidArgumentType {
				argument_index,
				actual,
				..
			} => {
				assert_eq!(argument_index, 0);
				assert_eq!(actual, declared[0], "{}", function.info().name);
			}
			other => panic!("expected an argument type error, got {other:?}"),
		}
	}
}

#[test]
fn text_repeat_check_types_rejects_a_non_integer_count_before_any_row() {
	// A type check reached only per row lets a view over an empty table break on its first insert.
	let call = Fragment::internal("text::repeat");
	let raised = TextRepeat::new()
		.check_types(&call, &[ValueType::Utf8, ValueType::Utf8])
		.expect_err("a utf8 count must be refused from the types alone");
	match raised {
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
fn text_repeat_check_types_accepts_every_integer_count_and_the_default_accepts_anything() {
	// A check that refused a valid call would break the statement at bind, before any row could prove it right.
	let call = Fragment::internal("call");
	for count in [ValueType::Int8, ValueType::Int128, ValueType::Uint128, optional(ValueType::Int32).value_type] {
		assert!(TextRepeat::new().check_types(&call, &[ValueType::Utf8, count]).is_ok());
	}
	assert!(Ceil::new().check_types(&call, &[ValueType::Utf8]).is_ok());
}

#[test]
fn meta_type_of_a_none_in_an_any_slot_reports_an_optional_of_its_own_type() {
	// A none must never report as a defined type, and an Any slot keeps the none's own inner type.
	let any = [optional(ValueType::Any)];
	assert_eq!(value_form(&Type::new(), &any, &[Value::none()]), Ok(Value::Utf8("Option(Any)".to_string())));
	assert_eq!(
		value_form(&Type::new(), &any, &[Value::none_of(ValueType::Int32)]),
		Ok(Value::Utf8("Option(Int32)".to_string()))
	);
}

#[test]
fn meta_type_of_a_defined_value_in_an_any_slot_stays_bare() {
	// Only nones report as optional, so a defined value in the same Any slot must keep its plain type.
	let any = [optional(ValueType::Any)];
	assert_eq!(
		value_form(&Type::new(), &any, &[Value::any(Value::Int32(1))]),
		Ok(Value::Utf8("Int32".to_string()))
	);
}
