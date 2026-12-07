// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{slice::from_ref, sync::LazyLock};

use reifydb_core::value::column::factory::from_many;
use reifydb_routine::function::{
	blob::{b58::BlobB58, b64::BlobB64, b64url::BlobB64url, hex::BlobHex, utf8::BlobUtf8},
	crypto::sha256::CryptoSha256,
	flow::to_json::OperatorDefToJson,
	identity::id::Id,
	is::{anonymous::IsAnonymous, none::IsNone, root::IsRoot, some::IsSome, r#type::IsType},
	json::{array::JsonArray, object::JsonObject, pretty::JsonPretty, serialize::JsonSerialize},
	rql::fingerprint::RqlFingerprint,
	text::{
		ascii::TextAscii, char::TextChar, concat::TextConcat, contains::TextContains, count::TextCount,
		ends_with::TextEndsWith, format_bytes::FormatBytes, format_bytes_si::FormatBytesSi,
		index_of::TextIndexOf, length::TextLength, lower::TextLower, pad_left::TextPadLeft,
		pad_right::TextPadRight, repeat::TextRepeat, replace::TextReplace, reverse::TextReverse,
		starts_with::TextStartsWith, substring::TextSubstring, trim::TextTrim, trim_end::TextTrimEnd,
		trim_start::TextTrimStart, upper::TextUpper,
	},
	uuid::{v4::UuidV4, v7::UuidV7},
};
use reifydb_routine_abi::{Function, Routine, context::FunctionContext, error::RoutineError};
use reifydb_runtime::context::{RuntimeContext, statement::StatementContext};
use reifydb_value::{
	fragment::Fragment,
	value::{Value, column_view::ColumnView, identity::IdentityId, value_type::ValueType},
};

fn ctx<'a>(runtime: &'a RuntimeContext, identity: IdentityId) -> FunctionContext<'a> {
	static STATEMENT: LazyLock<StatementContext> = LazyLock::new(|| StatementContext {
		time: RuntimeContext::testing(0, 0).clock.now(),
	});
	FunctionContext {
		fragment: Fragment::internal("routine"),
		identity,
		row_count: 1,
		runtime_context: runtime,
		statement: &STATEMENT,
		input_types: &[],
	}
}

fn column_form(function: &dyn Function, identity: IdentityId, args: &[Value]) -> Result<Value, String> {
	// The error is kept as its debug text, otherwise the expected list of a type error is not compared.
	let runtime = RuntimeContext::testing(0, 0);
	let columns: Vec<_> = args
		.iter()
		.enumerate()
		.map(|(index, value)| from_many(&format!("arg{index}"), value.clone(), 1))
		.collect();
	let column = function.call(&mut ctx(&runtime, identity), &columns).map_err(|error| format!("{error:?}"))?;
	Ok(ColumnView::try_from(&column).unwrap().get_value(0))
}

fn value_form(function: &dyn Function, identity: IdentityId, args: &[Value]) -> Result<Value, String> {
	let runtime = RuntimeContext::testing(0, 0);
	function.execute_value(&mut ctx(&runtime, identity), args).map_err(|error| format!("{error:?}"))
}

fn text(value: &str) -> Value {
	Value::Utf8(value.to_string())
}

fn same(function: &dyn Function, args: &[Value]) -> Result<Value, String> {
	let column = column_form(function, IdentityId::root(), args);
	let value = value_form(function, IdentityId::root(), args);
	let name = &function.info().name;
	assert_eq!(value, column, "{name} with {args:?}");
	if let (Ok(value), Ok(column)) = (&value, &column) {
		assert_eq!(value.get_type(), column.get_type(), "{name} with {args:?}");
	}
	value
}

fn single_text_routines() -> Vec<Box<dyn Function>> {
	vec![
		Box::new(TextAscii::new()),
		Box::new(TextCount::new()),
		Box::new(TextLength::new()),
		Box::new(TextLower::new()),
		Box::new(TextUpper::new()),
		Box::new(TextReverse::new()),
		Box::new(TextTrim::new()),
		Box::new(TextTrimStart::new()),
		Box::new(TextTrimEnd::new()),
		Box::new(BlobUtf8::new()),
		Box::new(BlobHex::new()),
		Box::new(BlobB58::new()),
		Box::new(BlobB64::new()),
		Box::new(BlobB64url::new()),
		Box::new(CryptoSha256::new()),
		Box::new(RqlFingerprint::new()),
	]
}

fn pair_text_routines() -> Vec<Box<dyn Function>> {
	vec![
		Box::new(TextContains::new()),
		Box::new(TextStartsWith::new()),
		Box::new(TextEndsWith::new()),
		Box::new(TextIndexOf::new()),
	]
}

#[test]
fn one_text_argument_routines_answer_like_the_column_form() {
	// A per-value body that drifts from the column body (bytes for chars, trim side, case) changes query results.
	let inputs = ["", "a", "  Grüße Ünïcode  ", "ß", "deadbeef", "3yZe7d", "aGVsbG8=", "aGVsbG8", "from a::b"];
	for function in single_text_routines() {
		for input in inputs {
			let _ = same(function.as_ref(), &[text(input)]);
		}
	}
}

#[test]
fn one_text_argument_routines_refuse_a_number_like_the_column_form() {
	// A wrong argument index or expected list in the per-value error points the user at the wrong argument.
	for function in single_text_routines() {
		let error = same(function.as_ref(), &[Value::Int32(7)]).expect_err("an int32 is not text");
		assert!(error.contains("FunctionInvalidArgumentType"), "{error}");
	}
}

#[test]
fn two_text_argument_routines_answer_like_the_column_form() {
	// An index counted in bytes, or an empty pattern answered differently, changes results on non-ascii text.
	let pairs =
		[("", ""), ("abc", ""), ("", "a"), ("Grüße", "ße"), ("Grüße", "Gr"), ("Grüße", "x"), ("aXbXc", "X")];
	for function in pair_text_routines() {
		for (left, right) in pairs {
			let _ = same(function.as_ref(), &[text(left), text(right)]);
		}
	}
}

#[test]
fn two_text_argument_routines_name_the_wrong_argument_like_the_column_form() {
	// The first argument is reported before the second; a swapped order names the wrong argument.
	for function in pair_text_routines() {
		for args in [
			[Value::Int32(1), text("a")],
			[text("a"), Value::Int32(1)],
			[Value::Int32(1), Value::Bool(true)],
		] {
			let error = same(function.as_ref(), &args).expect_err("a number is not text");
			assert!(error.contains("FunctionInvalidArgumentType"), "{error}");
		}
	}
}

#[test]
fn replace_and_concat_answer_like_the_column_form() {
	// The argument checked first decides which index the error names; a different order changes the message.
	let replace = TextReplace::new();
	assert_eq!(same(&replace, &[text("a-b-c"), text("-"), text("+")]), Ok(text("a+b+c")));
	assert_eq!(same(&replace, &[text("abc"), text(""), text("-")]), Ok(text("-a-b-c-")));
	for args in [
		[Value::Int32(1), Value::Int32(2), Value::Int32(3)],
		[text("a"), Value::Int32(2), Value::Int32(3)],
		[text("a"), text("b"), Value::Int32(3)],
	] {
		same(&replace, &args).expect_err("a number is not text");
	}

	let concat = TextConcat::new();
	assert_eq!(same(&concat, &[text("a"), text("ß"), text("")]), Ok(text("aß")));
	same(&concat, &[text("a"), Value::Int32(2), Value::Bool(true)]).expect_err("a number is not text");
}

#[test]
fn substring_answers_like_the_column_form() {
	// A start that is not an integer reads as 0 in the column form; raising an error there would change results.
	let substring = TextSubstring::new();
	assert_eq!(same(&substring, &[text("hello"), Value::Int32(1), Value::Int32(3)]), Ok(text("ell")));
	assert_eq!(same(&substring, &[text("hello"), Value::Int32(-3), Value::Int32(2)]), Ok(text("ll")));
	assert_eq!(same(&substring, &[text("hello"), Value::Int32(-9), Value::Int32(2)]), Ok(text("he")));
	assert_eq!(same(&substring, &[text("hello"), Value::Int32(9), Value::Int32(2)]), Ok(text("")));
	assert_eq!(same(&substring, &[text("hello"), Value::Int32(1), Value::Int32(-2)]), Ok(text("")));
	assert_eq!(same(&substring, &[text("Grüße"), Value::Uint8(2), Value::Int64(2)]), Ok(text("üß")));
	assert_eq!(same(&substring, &[text("hello"), text("x"), Value::Int32(2)]), Ok(text("he")));
	assert_eq!(same(&substring, &[text("hello"), Value::Int32(1), Value::Bool(true)]), Ok(text("")));
	let start = same(&substring, &[text("hello"), Value::Int64(i64::MAX), Value::Int128(i128::MAX)])
		.expect_err("a start past int32 is refused");
	assert!(start.contains(&format!("{} is out of range", i64::MAX)), "the start is reported first: {start}");
	same(&substring, &[text("hello"), Value::Int32(0), Value::Uint128(u128::MAX)])
		.expect_err("a length past int32 is refused");
	same(&substring, &[Value::Int32(1), Value::Int32(0), Value::Int32(1)]).expect_err("a number is not text");
}

#[test]
fn repeat_answers_like_the_column_form() {
	// A wide count narrowed by a plain cast wraps around and repeats a wrong number of times.
	let repeat = TextRepeat::new();
	assert_eq!(same(&repeat, &[text("ab"), Value::Uint128(3)]), Ok(text("ababab")));
	assert_eq!(same(&repeat, &[text("ab"), Value::Int8(-1)]), Ok(text("")));
	assert_eq!(same(&repeat, &[text("ab"), Value::Int64(0)]), Ok(text("")));
	for count in [Value::Uint128(u128::MAX), Value::Uint64(u64::MAX), Value::Int128(i128::MIN)] {
		let error = same(&repeat, &[text("ab"), count]).expect_err("a count past int64 is refused");
		assert!(error.contains("out of range"), "{error}");
	}
	same(&repeat, &[text("ab"), text("3")]).expect_err("a text count is refused");
	same(&repeat, &[Value::Int32(1), text("3")]).expect_err("the text argument is checked first");
}

#[test]
fn pad_answers_like_the_column_form() {
	// The pad argument is checked before the text and the length; another order names another argument.
	for function in [&TextPadLeft::new() as &dyn Function, &TextPadRight::new()] {
		same(function, &[text("ab"), Value::Int32(5), text("xy")]).unwrap();
		same(function, &[text("Grüße"), Value::Uint8(8), text("ß")]).unwrap();
		same(function, &[text("ab"), Value::Int64(1), text("x")]).unwrap();
		same(function, &[text("ab"), Value::Int16(5), text("")]).unwrap();
		assert_eq!(same(function, &[text("ab"), Value::Int8(-1), text("x")]), Ok(text("")));
		for args in [
			[Value::Int32(1), text("5"), Value::Int32(3)],
			[Value::Int32(1), text("5"), text("x")],
			[text("ab"), text("5"), text("x")],
			[text("ab"), Value::Uint64(5), text("x")],
			[text("ab"), Value::Int128(5), text("x")],
		] {
			same(function, &args).expect_err("a wrong argument type is refused");
		}
	}
	assert_eq!(same(&TextPadLeft::new(), &[text("ab"), Value::Int32(5), text("xy")]), Ok(text("xyxab")));
	assert_eq!(same(&TextPadRight::new(), &[text("ab"), Value::Int32(5), text("xy")]), Ok(text("abxyx")));
}

#[test]
fn char_answers_like_the_column_form() {
	// A code point that is no character must stay an error, otherwise a broken text value is stored.
	let char = TextChar::new();
	assert_eq!(same(&char, &[Value::Int32(223)]), Ok(text("ß")));
	assert_eq!(same(&char, &[Value::Uint8(65)]), Ok(text("A")));
	for code_point in [Value::Int8(-1), Value::Int64(0xD800), Value::Uint32(u32::MAX)] {
		let error = same(&char, &[code_point]).expect_err("not a character");
		assert!(error.contains("is not a character code point"), "{error}");
	}
	same(&char, &[Value::Uint64(65)]).expect_err("uint64 is not in the accepted list");
	same(&char, &[text("A")]).expect_err("text is not a code point");
}

#[test]
fn format_bytes_answers_like_the_column_form() {
	// A unit base or a sign lost in the per-value form prints a wrong size.
	for function in [&FormatBytes::new() as &dyn Function, &FormatBytesSi::new()] {
		for bytes in [
			Value::Int8(0),
			Value::Int16(-1536),
			Value::Int32(1024),
			Value::Int64(i64::MIN),
			Value::Uint8(255),
			Value::Uint16(1000),
			Value::Uint32(u32::MAX),
			Value::Uint64(u64::MAX),
			Value::float32(1536.7f32),
			Value::float64(-2_500_000.9f64),
		] {
			same(function, &[bytes]).unwrap();
		}
		same(function, &[text("1024")]).expect_err("text is not a size");
		same(function, &[Value::Int128(1)]).expect_err("int128 is not in the accepted list");
	}
	assert_eq!(same(&FormatBytes::new(), &[Value::Int32(1536)]), Ok(text("1.5 KiB")));
	assert_eq!(same(&FormatBytesSi::new(), &[Value::Int32(1500)]), Ok(text("1.5 KB")));
}

#[test]
fn json_routines_answer_like_the_column_form() {
	// A json value built without its any wrapper has another type than the routine declares.
	let array = JsonArray::new();
	assert_eq!(value_form(&array, IdentityId::root(), &[]), Ok(Value::Any(Box::new(Value::List(vec![])))));
	assert_eq!(
		same(&array, &[Value::Int32(1), text("a")]),
		Ok(Value::Any(Box::new(Value::List(vec![Value::Int32(1), text("a")]))))
	);

	let object = JsonObject::new();
	assert_eq!(value_form(&object, IdentityId::root(), &[]), Ok(Value::Any(Box::new(Value::Record(vec![])))));
	assert_eq!(
		same(&object, &[text("a"), Value::Int32(1), text("b"), text("x")]),
		Ok(Value::Any(Box::new(Value::Record(vec![
			("a".to_string(), Value::Int32(1)),
			("b".to_string(), text("x"))
		]))))
	);
	let odd = same(&object, &[text("a")]).expect_err("an odd argument count is refused");
	assert!(odd.contains("even number of arguments"), "{odd}");
	let key = same(&object, &[text("a"), Value::Int32(1), Value::Int32(2), Value::Int32(3)])
		.expect_err("a number is not a key");
	assert!(key.contains("argument_index: 2"), "the second key is named: {key}");

	let record = Value::Record(vec![
		("a\"b".to_string(), Value::List(vec![Value::Int32(1), Value::none()])),
		("c".to_string(), text("x\\y")),
	]);
	for function in [&JsonSerialize::new() as &dyn Function, &JsonPretty::new()] {
		same(function, &[Value::Any(Box::new(record.clone()))]).unwrap();
		same(function, &[Value::Int32(7)]).unwrap();
		same(function, &[text("q\"")]).unwrap();
	}
	assert_eq!(same(&JsonSerialize::new(), &[Value::Int32(7)]), Ok(text("7")));
}

#[test]
fn is_routines_answer_like_the_column_form() {
	// These routines see none arguments themselves; a none answered with a none would drop rows from filters.
	let none = IsNone::new();
	let some = IsSome::new();
	for (value, is_none) in [
		(Value::none(), true),
		(Value::none_of(ValueType::Int32), true),
		(Value::Int32(0), false),
		(text(""), false),
	] {
		assert_eq!(same(&none, from_ref(&value)), Ok(Value::Bool(is_none)));
		assert_eq!(same(&some, from_ref(&value)), Ok(Value::Bool(!is_none)));
	}

	let is_type = IsType::new();
	let int32 = Value::Any(Box::new(Value::Type(ValueType::Int32)));
	assert_eq!(same(&is_type, &[Value::Int32(1), int32.clone()]), Ok(Value::Bool(true)));
	assert_eq!(same(&is_type, &[text("1"), int32.clone()]), Ok(Value::Bool(false)));
	assert_eq!(same(&is_type, &[Value::none_of(ValueType::Int32), int32]), Ok(Value::Bool(false)));
	assert_eq!(same(&is_type, &[Value::none_of(ValueType::Int32), Value::none()]), Ok(Value::Bool(true)));
	assert_eq!(same(&is_type, &[Value::Int32(1), Value::none()]), Ok(Value::Bool(false)));
	same(&is_type, &[Value::Int32(1), Value::Int32(2)]).expect_err("a number is not a type");
	same(&is_type, &[Value::Int32(1), Value::Any(Box::new(Value::Int32(2)))]).expect_err("a number is not a type");
}

#[test]
fn identity_routines_answer_like_the_column_form() {
	// The anonymous identity answers a none of identity id; any other none type breaks the declared column type.
	for identity in [IdentityId::root(), IdentityId::anonymous()] {
		for function in [&Id::new() as &dyn Function, &IsRoot::new(), &IsAnonymous::new()] {
			let column = column_form(function, identity, &[]);
			let value = value_form(function, identity, &[]);
			assert_eq!(value, column, "{}", function.info().name);
		}
	}
	assert_eq!(value_form(&Id::new(), IdentityId::anonymous(), &[]), Ok(Value::none_of(ValueType::IdentityId)));
	assert_eq!(value_form(&Id::new(), IdentityId::root(), &[]), Ok(Value::IdentityId(IdentityId::root())));
	assert_eq!(value_form(&IsRoot::new(), IdentityId::root(), &[]), Ok(Value::Bool(true)));
	assert_eq!(value_form(&IsAnonymous::new(), IdentityId::root(), &[]), Ok(Value::Bool(false)));
}

#[test]
fn flow_to_json_refuses_other_input_like_the_column_form() {
	// Input that is no blob must stay an execution failure, never an empty text.
	let to_json = OperatorDefToJson::new();
	let not_a_blob = same(&to_json, &[text("x")]).expect_err("text is not a blob");
	assert!(not_a_blob.contains("only supports Blob input"), "{not_a_blob}");
}

fn uuids(function: &dyn Function, seed: u64, count: usize) -> (Vec<Value>, Vec<Value>) {
	let column_runtime = RuntimeContext::testing(1_700_000_000_000, seed);
	let mut column_ctx = ctx(&column_runtime, IdentityId::root());
	column_ctx.row_count = count;
	let column = function.call(&mut column_ctx, &[]).unwrap();
	let view = ColumnView::try_from(&column).unwrap();
	let from_columns = (0..count).map(|row| view.get_value(row)).collect();

	let value_runtime = RuntimeContext::testing(1_700_000_000_000, seed);
	let mut value_ctx = ctx(&value_runtime, IdentityId::root());
	let from_values = (0..count).map(|_| function.execute_value(&mut value_ctx, &[]).unwrap()).collect();
	(from_columns, from_values)
}

#[test]
fn uuid_routines_draw_once_per_value_from_the_shared_rng() {
	// One draw too many or too few per value shifts every later uuid of a seeded run.
	for function in [&UuidV4::new() as &dyn Function, &UuidV7::new()] {
		let (from_columns, from_values) = uuids(function, 42, 4);
		assert_eq!(from_values, from_columns, "{}", function.info().name);
		assert_ne!(from_values[0], from_values[1], "{}", function.info().name);
	}
}

#[test]
fn uuid_routines_parse_text_like_the_column_form() {
	// A text none answers a uuid none; a wrong version or a broken text must stay an error.
	let v4 = "fb780859-e8d8-47bc-b7b7-8e2f9b8d68d9";
	let v7 = "018f4e5c-7a3b-7c1d-8e9f-0a1b2c3d4e5f";
	for (function, own, other, none) in [
		(&UuidV4::new() as &dyn Function, v4, v7, ValueType::Uuid4),
		(&UuidV7::new(), v7, v4, ValueType::Uuid7),
	] {
		let parsed = same(function, &[text(own)]).unwrap();
		assert_eq!(parsed.to_string(), own);
		let version = same(function, &[text(other)]).expect_err("the other version is refused");
		assert!(version.contains("expected UUID v"), "{version}");
		let broken = same(function, &[text("not-a-uuid")]).expect_err("a broken text is refused");
		assert!(broken.contains("invalid UUID string"), "{broken}");
		assert_eq!(same(function, &[Value::none_of(ValueType::Utf8)]), Ok(Value::none_of(none)));
		same(function, &[Value::Int32(1)]).expect_err("a number is not text");
		same(function, &[Value::none()]).expect_err("an untyped none is not text");
		same(function, &[Value::none_of(ValueType::Int32)]).expect_err("an int32 none is not text");
	}
}

#[test]
fn value_form_errors_keep_the_routine_error_variants() {
	// A type error turned into an execution failure changes the error code from FUNCTION_004 to FUNCTION_007.
	let runtime = RuntimeContext::testing(0, 0);
	let error = TextUpper::new().execute_value(&mut ctx(&runtime, IdentityId::root()), &[Value::Int32(1)]);
	assert!(
		matches!(
			&error,
			Err(RoutineError::FunctionInvalidArgumentType { argument_index: 0, expected, actual: ValueType::Int32, .. })
				if *expected == vec![ValueType::Utf8]
		),
		"{error:?}"
	);
}
