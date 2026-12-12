// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{cell::RefCell, collections::VecDeque, slice::from_ref, sync::LazyLock, thread};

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
	value::{
		Value,
		identity::IdentityId,
		value_type::{ValueType, type_spec::TypeSpec},
	},
};

fn ctx<'a>(runtime: &'a RuntimeContext, identity: IdentityId) -> FunctionContext<'a> {
	static STATEMENT: LazyLock<StatementContext> = LazyLock::new(|| StatementContext {
		time: RuntimeContext::testing(0, 0).clock.now(),
	});
	FunctionContext {
		fragment: Fragment::internal("routine"),
		identity,
		runtime_context: runtime,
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

fn value_form(function: &dyn Function, identity: IdentityId, args: &[Value]) -> Result<Value, String> {
	// The error is kept as its debug text, otherwise the expected list of a type error is not compared.
	let runtime = RuntimeContext::testing(0, 0);
	function.execute(&mut ctx(&runtime, identity), args).map_err(|error| format!("{error:?}"))
}

fn text(value: &str) -> Value {
	Value::Utf8(value.to_string())
}

fn same(function: &dyn Function, args: &[Value]) -> Result<Value, String> {
	let value = value_form(function, IdentityId::root(), args);
	let name = &function.info().name;
	assert_eq!(format!("{value:?}"), column_answer(), "{name} with {args:?}");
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
	// Column form answers at 9e0748cb71, one per compared call in call order.
	let _column = column_answers(&[
		"Ok(Int32(0))",
		"Ok(Int32(97))",
		"Ok(Int32(32))",
		"Ok(Int32(223))",
		"Ok(Int32(100))",
		"Ok(Int32(51))",
		"Ok(Int32(97))",
		"Ok(Int32(97))",
		"Ok(Int32(102))",
		"Ok(Int32(0))",
		"Ok(Int32(1))",
		"Ok(Int32(17))",
		"Ok(Int32(1))",
		"Ok(Int32(8))",
		"Ok(Int32(6))",
		"Ok(Int32(8))",
		"Ok(Int32(7))",
		"Ok(Int32(9))",
		"Ok(Int32(0))",
		"Ok(Int32(1))",
		"Ok(Int32(21))",
		"Ok(Int32(2))",
		"Ok(Int32(8))",
		"Ok(Int32(6))",
		"Ok(Int32(8))",
		"Ok(Int32(7))",
		"Ok(Int32(9))",
		"Ok(Utf8(\"\"))",
		"Ok(Utf8(\"a\"))",
		"Ok(Utf8(\"  grüße ünïcode  \"))",
		"Ok(Utf8(\"ß\"))",
		"Ok(Utf8(\"deadbeef\"))",
		"Ok(Utf8(\"3yze7d\"))",
		"Ok(Utf8(\"agvsbg8=\"))",
		"Ok(Utf8(\"agvsbg8\"))",
		"Ok(Utf8(\"from a::b\"))",
		"Ok(Utf8(\"\"))",
		"Ok(Utf8(\"A\"))",
		"Ok(Utf8(\"  GRÜSSE ÜNÏCODE  \"))",
		"Ok(Utf8(\"SS\"))",
		"Ok(Utf8(\"DEADBEEF\"))",
		"Ok(Utf8(\"3YZE7D\"))",
		"Ok(Utf8(\"AGVSBG8=\"))",
		"Ok(Utf8(\"AGVSBG8\"))",
		"Ok(Utf8(\"FROM A::B\"))",
		"Ok(Utf8(\"\"))",
		"Ok(Utf8(\"a\"))",
		"Ok(Utf8(\"  edocïnÜ eßürG  \"))",
		"Ok(Utf8(\"ß\"))",
		"Ok(Utf8(\"feebdaed\"))",
		"Ok(Utf8(\"d7eZy3\"))",
		"Ok(Utf8(\"=8GbsVGa\"))",
		"Ok(Utf8(\"8GbsVGa\"))",
		"Ok(Utf8(\"b::a morf\"))",
		"Ok(Utf8(\"\"))",
		"Ok(Utf8(\"a\"))",
		"Ok(Utf8(\"Grüße Ünïcode\"))",
		"Ok(Utf8(\"ß\"))",
		"Ok(Utf8(\"deadbeef\"))",
		"Ok(Utf8(\"3yZe7d\"))",
		"Ok(Utf8(\"aGVsbG8=\"))",
		"Ok(Utf8(\"aGVsbG8\"))",
		"Ok(Utf8(\"from a::b\"))",
		"Ok(Utf8(\"\"))",
		"Ok(Utf8(\"a\"))",
		"Ok(Utf8(\"Grüße Ünïcode  \"))",
		"Ok(Utf8(\"ß\"))",
		"Ok(Utf8(\"deadbeef\"))",
		"Ok(Utf8(\"3yZe7d\"))",
		"Ok(Utf8(\"aGVsbG8=\"))",
		"Ok(Utf8(\"aGVsbG8\"))",
		"Ok(Utf8(\"from a::b\"))",
		"Ok(Utf8(\"\"))",
		"Ok(Utf8(\"a\"))",
		"Ok(Utf8(\"  Grüße Ünïcode\"))",
		"Ok(Utf8(\"ß\"))",
		"Ok(Utf8(\"deadbeef\"))",
		"Ok(Utf8(\"3yZe7d\"))",
		"Ok(Utf8(\"aGVsbG8=\"))",
		"Ok(Utf8(\"aGVsbG8\"))",
		"Ok(Utf8(\"from a::b\"))",
		"Ok(Blob(Blob([])))",
		"Ok(Blob(Blob([97])))",
		"Ok(Blob(Blob([32, 32, 71, 114, 195, 188, 195, 159, 101, 32, 195, 156, 110, 195, 175, 99, 111, 100, 101, 32, 32])))",
		"Ok(Blob(Blob([195, 159])))",
		"Ok(Blob(Blob([100, 101, 97, 100, 98, 101, 101, 102])))",
		"Ok(Blob(Blob([51, 121, 90, 101, 55, 100])))",
		"Ok(Blob(Blob([97, 71, 86, 115, 98, 71, 56, 61])))",
		"Ok(Blob(Blob([97, 71, 86, 115, 98, 71, 56])))",
		"Ok(Blob(Blob([102, 114, 111, 109, 32, 97, 58, 58, 98])))",
		"Ok(Blob(Blob([])))",
		"Err(\"Wrapped(ValueError(Diagnostic { code: \\\"BLOB_001\\\", rql: None, message: \\\"Invalid hexadecimal string: 'a'\\\", column: None, fragment: Internal { text: \\\"a\\\" }, label: Some(\\\"Invalid hex characters found\\\"), help: Some(\\\"Hex strings should only contain 0-9, a-f, A-F characters\\\"), notes: [], cause: None, operator_chain: None }))\")",
		"Err(\"Wrapped(ValueError(Diagnostic { code: \\\"BLOB_001\\\", rql: None, message: \\\"Invalid hexadecimal string: '  Grüße Ünïcode  '\\\", column: None, fragment: Internal { text: \\\"  Grüße Ünïcode  \\\" }, label: Some(\\\"Invalid hex characters found\\\"), help: Some(\\\"Hex strings should only contain 0-9, a-f, A-F characters\\\"), notes: [], cause: None, operator_chain: None }))\")",
		"Err(\"Wrapped(ValueError(Diagnostic { code: \\\"BLOB_001\\\", rql: None, message: \\\"Invalid hexadecimal string: 'ß'\\\", column: None, fragment: Internal { text: \\\"ß\\\" }, label: Some(\\\"Invalid hex characters found\\\"), help: Some(\\\"Hex strings should only contain 0-9, a-f, A-F characters\\\"), notes: [], cause: None, operator_chain: None }))\")",
		"Ok(Blob(Blob([222, 173, 190, 239])))",
		"Err(\"Wrapped(ValueError(Diagnostic { code: \\\"BLOB_001\\\", rql: None, message: \\\"Invalid hexadecimal string: '3yZe7d'\\\", column: None, fragment: Internal { text: \\\"3yZe7d\\\" }, label: Some(\\\"Invalid hex characters found\\\"), help: Some(\\\"Hex strings should only contain 0-9, a-f, A-F characters\\\"), notes: [], cause: None, operator_chain: None }))\")",
		"Err(\"Wrapped(ValueError(Diagnostic { code: \\\"BLOB_001\\\", rql: None, message: \\\"Invalid hexadecimal string: 'aGVsbG8='\\\", column: None, fragment: Internal { text: \\\"aGVsbG8=\\\" }, label: Some(\\\"Invalid hex characters found\\\"), help: Some(\\\"Hex strings should only contain 0-9, a-f, A-F characters\\\"), notes: [], cause: None, operator_chain: None }))\")",
		"Err(\"Wrapped(ValueError(Diagnostic { code: \\\"BLOB_001\\\", rql: None, message: \\\"Invalid hexadecimal string: 'aGVsbG8'\\\", column: None, fragment: Internal { text: \\\"aGVsbG8\\\" }, label: Some(\\\"Invalid hex characters found\\\"), help: Some(\\\"Hex strings should only contain 0-9, a-f, A-F characters\\\"), notes: [], cause: None, operator_chain: None }))\")",
		"Err(\"Wrapped(ValueError(Diagnostic { code: \\\"BLOB_001\\\", rql: None, message: \\\"Invalid hexadecimal string: 'from a::b'\\\", column: None, fragment: Internal { text: \\\"from a::b\\\" }, label: Some(\\\"Invalid hex characters found\\\"), help: Some(\\\"Hex strings should only contain 0-9, a-f, A-F characters\\\"), notes: [], cause: None, operator_chain: None }))\")",
		"Ok(Blob(Blob([])))",
		"Ok(Blob(Blob([33])))",
		"Err(\"Wrapped(ValueError(Diagnostic { code: \\\"BLOB_005\\\", rql: None, message: \\\"Invalid base58 string: '  Grüße Ünïcode  '\\\", column: None, fragment: Internal { text: \\\"  Grüße Ünïcode  \\\" }, label: Some(\\\"Invalid base58 encoding found\\\"), help: Some(\\\"Base58 strings should only contain 1-9, A-H, J-N, P-Z, a-k, m-z characters\\\"), notes: [], cause: None, operator_chain: None }))\")",
		"Err(\"Wrapped(ValueError(Diagnostic { code: \\\"BLOB_005\\\", rql: None, message: \\\"Invalid base58 string: 'ß'\\\", column: None, fragment: Internal { text: \\\"ß\\\" }, label: Some(\\\"Invalid base58 encoding found\\\"), help: Some(\\\"Base58 strings should only contain 1-9, A-H, J-N, P-Z, a-k, m-z characters\\\"), notes: [], cause: None, operator_chain: None }))\")",
		"Ok(Blob(Blob([73, 152, 51, 92, 233, 44])))",
		"Ok(Blob(Blob([116, 101, 115, 116])))",
		"Err(\"Wrapped(ValueError(Diagnostic { code: \\\"BLOB_005\\\", rql: None, message: \\\"Invalid base58 string: 'aGVsbG8='\\\", column: None, fragment: Internal { text: \\\"aGVsbG8=\\\" }, label: Some(\\\"Invalid base58 encoding found\\\"), help: Some(\\\"Base58 strings should only contain 1-9, A-H, J-N, P-Z, a-k, m-z characters\\\"), notes: [], cause: None, operator_chain: None }))\")",
		"Ok(Blob(Blob([1, 38, 221, 164, 158, 101])))",
		"Err(\"Wrapped(ValueError(Diagnostic { code: \\\"BLOB_005\\\", rql: None, message: \\\"Invalid base58 string: 'from a::b'\\\", column: None, fragment: Internal { text: \\\"from a::b\\\" }, label: Some(\\\"Invalid base58 encoding found\\\"), help: Some(\\\"Base58 strings should only contain 1-9, A-H, J-N, P-Z, a-k, m-z characters\\\"), notes: [], cause: None, operator_chain: None }))\")",
		"Ok(Blob(Blob([])))",
		"Ok(Blob(Blob([])))",
		"Err(\"Wrapped(ValueError(Diagnostic { code: \\\"BLOB_002\\\", rql: None, message: \\\"Invalid base64 string: '  Grüße Ünïcode  '\\\", column: None, fragment: Internal { text: \\\"  Grüße Ünïcode  \\\" }, label: Some(\\\"Invalid base64 encoding found\\\"), help: Some(\\\"Base64 strings should only contain A-Z, a-z, 0-9, +, / and = padding\\\"), notes: [], cause: None, operator_chain: None }))\")",
		"Err(\"Wrapped(ValueError(Diagnostic { code: \\\"BLOB_002\\\", rql: None, message: \\\"Invalid base64 string: 'ß'\\\", column: None, fragment: Internal { text: \\\"ß\\\" }, label: Some(\\\"Invalid base64 encoding found\\\"), help: Some(\\\"Base64 strings should only contain A-Z, a-z, 0-9, +, / and = padding\\\"), notes: [], cause: None, operator_chain: None }))\")",
		"Ok(Blob(Blob([117, 230, 157, 109, 231, 159])))",
		"Ok(Blob(Blob([223, 38, 94, 237])))",
		"Ok(Blob(Blob([104, 101, 108, 108, 111])))",
		"Ok(Blob(Blob([104, 101, 108, 108, 111])))",
		"Err(\"Wrapped(ValueError(Diagnostic { code: \\\"BLOB_002\\\", rql: None, message: \\\"Invalid base64 string: 'from a::b'\\\", column: None, fragment: Internal { text: \\\"from a::b\\\" }, label: Some(\\\"Invalid base64 encoding found\\\"), help: Some(\\\"Base64 strings should only contain A-Z, a-z, 0-9, +, / and = padding\\\"), notes: [], cause: None, operator_chain: None }))\")",
		"Ok(Blob(Blob([])))",
		"Ok(Blob(Blob([])))",
		"Err(\"Wrapped(ValueError(Diagnostic { code: \\\"BLOB_003\\\", rql: None, message: \\\"Invalid base64url string: '  Grüße Ünïcode  '\\\", column: None, fragment: Internal { text: \\\"  Grüße Ünïcode  \\\" }, label: Some(\\\"Invalid base64url encoding found\\\"), help: Some(\\\"Base64url strings should only contain A-Z, a-z, 0-9, -, _ characters\\\"), notes: [], cause: None, operator_chain: None }))\")",
		"Err(\"Wrapped(ValueError(Diagnostic { code: \\\"BLOB_003\\\", rql: None, message: \\\"Invalid base64url string: 'ß'\\\", column: None, fragment: Internal { text: \\\"ß\\\" }, label: Some(\\\"Invalid base64url encoding found\\\"), help: Some(\\\"Base64url strings should only contain A-Z, a-z, 0-9, -, _ characters\\\"), notes: [], cause: None, operator_chain: None }))\")",
		"Ok(Blob(Blob([117, 230, 157, 109, 231, 159])))",
		"Ok(Blob(Blob([223, 38, 94, 237])))",
		"Err(\"Wrapped(ValueError(Diagnostic { code: \\\"BLOB_003\\\", rql: None, message: \\\"Invalid base64url string: 'aGVsbG8='\\\", column: None, fragment: Internal { text: \\\"aGVsbG8=\\\" }, label: Some(\\\"Invalid base64url encoding found\\\"), help: Some(\\\"Base64url strings should only contain A-Z, a-z, 0-9, -, _ characters\\\"), notes: [], cause: None, operator_chain: None }))\")",
		"Ok(Blob(Blob([104, 101, 108, 108, 111])))",
		"Err(\"Wrapped(ValueError(Diagnostic { code: \\\"BLOB_003\\\", rql: None, message: \\\"Invalid base64url string: 'from a::b'\\\", column: None, fragment: Internal { text: \\\"from a::b\\\" }, label: Some(\\\"Invalid base64url encoding found\\\"), help: Some(\\\"Base64url strings should only contain A-Z, a-z, 0-9, -, _ characters\\\"), notes: [], cause: None, operator_chain: None }))\")",
		"Ok(Utf8(\"e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855\"))",
		"Ok(Utf8(\"ca978112ca1bbdcafac231b39a23dc4da786eff8147c4e72b9807785afee48bb\"))",
		"Ok(Utf8(\"d4351b0ab926c8a66d091b32d36c1c4b0cf60ff4ac0a2ae93029696b112c7c5b\"))",
		"Ok(Utf8(\"cd3a7e92a9114307055e4a0583acd6549ec3bb6d7c10ecc6ce11ae3d76b3d7db\"))",
		"Ok(Utf8(\"2baf1f40105d9501fe319a8ec463fdf4325a2a5df445adf3f572f626253678c9\"))",
		"Ok(Utf8(\"2b014b912fefa2043cf9d8aff41bd96c846a0045a4269a82d75b2b7fa5e32adf\"))",
		"Ok(Utf8(\"333d6b3a3c1f5db6c9bdda5939b136986d170f4649172a68368d54ecb44c2ff2\"))",
		"Ok(Utf8(\"499f7be5356c270a820bced10f881623a2c625479f8e0d94d5e8dcacfd2a15d9\"))",
		"Ok(Utf8(\"888e69aa5f530f20ef950a44e4699a6405d6b013ec98d9351175d4b342308239\"))",
		"Ok(Utf8(\"0x99aa06d3014798d86001c324468d497f\"))",
		"Ok(Utf8(\"0x57c914f69eb2c5584455c989e3667a2e\"))",
		"Err(\"FunctionExecutionFailed { function: Internal { text: \\\"routine\\\" }, reason: \\\"Error AST_001\\\\n  Unexpected character 'ü' at line 1, column 5\\\\n\\\\nHELP\\\\n  Check syntax and token format\\\\n\\\\n\\\" }\")",
		"Err(\"FunctionExecutionFailed { function: Internal { text: \\\"routine\\\" }, reason: \\\"Error AST_001\\\\n  Unexpected character 'ß' at line 1, column 1\\\\n\\\\nHELP\\\\n  Check syntax and token format\\\\n\\\\n\\\" }\")",
		"Ok(Utf8(\"0x2be5f525453bb91e91676501616ac288\"))",
		"Ok(Utf8(\"0x9ecdc3ca6092a74319ba73eb2529c9de\"))",
		"Ok(Utf8(\"0x1b55fe52b490813c3bbcc11bb6271ce0\"))",
		"Ok(Utf8(\"0x01b65795f6e08c4794c335c6a7378613\"))",
		"Ok(Utf8(\"0x5362ad015fe5a8adaf6571337c6bb0ba\"))",
	]);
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
	// Column form answers at 9e0748cb71, one per compared call in call order.
	let _column = column_answers(&[
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"routine\\\" }, argument_index: 0, expected: [Utf8], actual: TypeSpec { value_type: Int32, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"routine\\\" }, argument_index: 0, expected: [Utf8], actual: TypeSpec { value_type: Int32, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"routine\\\" }, argument_index: 0, expected: [Utf8], actual: TypeSpec { value_type: Int32, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"routine\\\" }, argument_index: 0, expected: [Utf8], actual: TypeSpec { value_type: Int32, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"routine\\\" }, argument_index: 0, expected: [Utf8], actual: TypeSpec { value_type: Int32, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"routine\\\" }, argument_index: 0, expected: [Utf8], actual: TypeSpec { value_type: Int32, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"routine\\\" }, argument_index: 0, expected: [Utf8], actual: TypeSpec { value_type: Int32, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"routine\\\" }, argument_index: 0, expected: [Utf8], actual: TypeSpec { value_type: Int32, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"routine\\\" }, argument_index: 0, expected: [Utf8], actual: TypeSpec { value_type: Int32, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"routine\\\" }, argument_index: 0, expected: [Utf8], actual: TypeSpec { value_type: Int32, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"routine\\\" }, argument_index: 0, expected: [Utf8], actual: TypeSpec { value_type: Int32, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"routine\\\" }, argument_index: 0, expected: [Utf8], actual: TypeSpec { value_type: Int32, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"routine\\\" }, argument_index: 0, expected: [Utf8], actual: TypeSpec { value_type: Int32, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"routine\\\" }, argument_index: 0, expected: [Utf8], actual: TypeSpec { value_type: Int32, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"routine\\\" }, argument_index: 0, expected: [Utf8], actual: TypeSpec { value_type: Int32, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"routine\\\" }, argument_index: 0, expected: [Utf8], actual: TypeSpec { value_type: Int32, optional: false } }\")",
	]);
	for function in single_text_routines() {
		let error = same(function.as_ref(), &[Value::Int32(7)]).expect_err("an int32 is not text");
		assert!(error.contains("FunctionInvalidArgumentType"), "{error}");
	}
}

#[test]
fn two_text_argument_routines_answer_like_the_column_form() {
	// An index counted in bytes, or an empty pattern answered differently, changes results on non-ascii text.
	// Column form answers at 9e0748cb71, one per compared call in call order.
	let _column = column_answers(&[
		"Ok(Bool(true))",
		"Ok(Bool(true))",
		"Ok(Bool(false))",
		"Ok(Bool(true))",
		"Ok(Bool(true))",
		"Ok(Bool(false))",
		"Ok(Bool(true))",
		"Ok(Bool(true))",
		"Ok(Bool(true))",
		"Ok(Bool(false))",
		"Ok(Bool(false))",
		"Ok(Bool(true))",
		"Ok(Bool(false))",
		"Ok(Bool(false))",
		"Ok(Bool(true))",
		"Ok(Bool(true))",
		"Ok(Bool(false))",
		"Ok(Bool(true))",
		"Ok(Bool(false))",
		"Ok(Bool(false))",
		"Ok(Bool(false))",
		"Ok(Int32(0))",
		"Ok(Int32(0))",
		"Ok(Int32(-1))",
		"Ok(Int32(3))",
		"Ok(Int32(0))",
		"Ok(Int32(-1))",
		"Ok(Int32(1))",
	]);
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
	// Column form answers at 9e0748cb71, one per compared call in call order.
	let _column = column_answers(&[
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"routine\\\" }, argument_index: 0, expected: [Utf8], actual: TypeSpec { value_type: Int32, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"routine\\\" }, argument_index: 1, expected: [Utf8], actual: TypeSpec { value_type: Int32, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"routine\\\" }, argument_index: 0, expected: [Utf8], actual: TypeSpec { value_type: Int32, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"routine\\\" }, argument_index: 0, expected: [Utf8], actual: TypeSpec { value_type: Int32, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"routine\\\" }, argument_index: 1, expected: [Utf8], actual: TypeSpec { value_type: Int32, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"routine\\\" }, argument_index: 0, expected: [Utf8], actual: TypeSpec { value_type: Int32, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"routine\\\" }, argument_index: 0, expected: [Utf8], actual: TypeSpec { value_type: Int32, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"routine\\\" }, argument_index: 1, expected: [Utf8], actual: TypeSpec { value_type: Int32, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"routine\\\" }, argument_index: 0, expected: [Utf8], actual: TypeSpec { value_type: Int32, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"routine\\\" }, argument_index: 0, expected: [Utf8], actual: TypeSpec { value_type: Int32, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"routine\\\" }, argument_index: 1, expected: [Utf8], actual: TypeSpec { value_type: Int32, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"routine\\\" }, argument_index: 0, expected: [Utf8], actual: TypeSpec { value_type: Int32, optional: false } }\")",
	]);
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
	// Column form answers at 9e0748cb71, one per compared call in call order.
	let _column = column_answers(&[
		"Ok(Utf8(\"a+b+c\"))",
		"Ok(Utf8(\"-a-b-c-\"))",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"routine\\\" }, argument_index: 0, expected: [Utf8], actual: TypeSpec { value_type: Int32, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"routine\\\" }, argument_index: 1, expected: [Utf8], actual: TypeSpec { value_type: Int32, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"routine\\\" }, argument_index: 2, expected: [Utf8], actual: TypeSpec { value_type: Int32, optional: false } }\")",
		"Ok(Utf8(\"aß\"))",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"routine\\\" }, argument_index: 1, expected: [Utf8], actual: TypeSpec { value_type: Int32, optional: false } }\")",
	]);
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
	// Column form answers at 9e0748cb71, one per compared call in call order.
	let _column = column_answers(&[
		"Ok(Utf8(\"ell\"))",
		"Ok(Utf8(\"ll\"))",
		"Ok(Utf8(\"he\"))",
		"Ok(Utf8(\"\"))",
		"Ok(Utf8(\"\"))",
		"Ok(Utf8(\"üß\"))",
		"Ok(Utf8(\"he\"))",
		"Ok(Utf8(\"\"))",
		"Err(\"FunctionExecutionFailed { function: Internal { text: \\\"routine\\\" }, reason: \\\"9223372036854775807 is out of range for Int32\\\" }\")",
		"Err(\"FunctionExecutionFailed { function: Internal { text: \\\"routine\\\" }, reason: \\\"340282366920938463463374607431768211455 is out of range for Int32\\\" }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"routine\\\" }, argument_index: 0, expected: [Utf8], actual: TypeSpec { value_type: Int32, optional: false } }\")",
	]);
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
	// Column form answers at 9e0748cb71, one per compared call in call order.
	let _column = column_answers(&[
		"Ok(Utf8(\"ababab\"))",
		"Ok(Utf8(\"\"))",
		"Ok(Utf8(\"\"))",
		"Err(\"FunctionExecutionFailed { function: Internal { text: \\\"routine\\\" }, reason: \\\"340282366920938463463374607431768211455 is out of range for Int64\\\" }\")",
		"Err(\"FunctionExecutionFailed { function: Internal { text: \\\"routine\\\" }, reason: \\\"18446744073709551615 is out of range for Int64\\\" }\")",
		"Err(\"FunctionExecutionFailed { function: Internal { text: \\\"routine\\\" }, reason: \\\"-170141183460469231731687303715884105728 is out of range for Int64\\\" }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"routine\\\" }, argument_index: 1, expected: [Int8, Int16, Int32, Int64, Int128, Uint8, Uint16, Uint32, Uint64, Uint128], actual: TypeSpec { value_type: Utf8, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"routine\\\" }, argument_index: 0, expected: [Utf8], actual: TypeSpec { value_type: Int32, optional: false } }\")",
	]);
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
	// Column form answers at 9e0748cb71, one per compared call in call order.
	let _column = column_answers(&[
		"Ok(Utf8(\"xyxab\"))",
		"Ok(Utf8(\"ßßßGrüße\"))",
		"Ok(Utf8(\"ab\"))",
		"Ok(Utf8(\"ab\"))",
		"Ok(Utf8(\"\"))",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"routine\\\" }, argument_index: 2, expected: [Utf8], actual: TypeSpec { value_type: Int32, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"routine\\\" }, argument_index: 0, expected: [Utf8], actual: TypeSpec { value_type: Int32, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"routine\\\" }, argument_index: 1, expected: [Int8, Int16, Int32, Int64], actual: TypeSpec { value_type: Utf8, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"routine\\\" }, argument_index: 1, expected: [Int8, Int16, Int32, Int64], actual: TypeSpec { value_type: Uint64, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"routine\\\" }, argument_index: 1, expected: [Int8, Int16, Int32, Int64], actual: TypeSpec { value_type: Int128, optional: false } }\")",
		"Ok(Utf8(\"abxyx\"))",
		"Ok(Utf8(\"Grüßeßßß\"))",
		"Ok(Utf8(\"ab\"))",
		"Ok(Utf8(\"ab\"))",
		"Ok(Utf8(\"\"))",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"routine\\\" }, argument_index: 2, expected: [Utf8], actual: TypeSpec { value_type: Int32, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"routine\\\" }, argument_index: 0, expected: [Utf8], actual: TypeSpec { value_type: Int32, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"routine\\\" }, argument_index: 1, expected: [Int8, Int16, Int32, Int64], actual: TypeSpec { value_type: Utf8, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"routine\\\" }, argument_index: 1, expected: [Int8, Int16, Int32, Int64], actual: TypeSpec { value_type: Uint64, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"routine\\\" }, argument_index: 1, expected: [Int8, Int16, Int32, Int64], actual: TypeSpec { value_type: Int128, optional: false } }\")",
		"Ok(Utf8(\"xyxab\"))",
		"Ok(Utf8(\"abxyx\"))",
	]);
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
	// Column form answers at 9e0748cb71, one per compared call in call order.
	let _column = column_answers(&[
		"Ok(Utf8(\"ß\"))",
		"Ok(Utf8(\"A\"))",
		"Err(\"FunctionExecutionFailed { function: Internal { text: \\\"routine\\\" }, reason: \\\"-1 is not a character code point\\\" }\")",
		"Err(\"FunctionExecutionFailed { function: Internal { text: \\\"routine\\\" }, reason: \\\"55296 is not a character code point\\\" }\")",
		"Err(\"FunctionExecutionFailed { function: Internal { text: \\\"routine\\\" }, reason: \\\"4294967295 is not a character code point\\\" }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"routine\\\" }, argument_index: 0, expected: [Int8, Int16, Int32, Int64, Uint8, Uint16, Uint32], actual: TypeSpec { value_type: Uint64, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"routine\\\" }, argument_index: 0, expected: [Int8, Int16, Int32, Int64, Uint8, Uint16, Uint32], actual: TypeSpec { value_type: Utf8, optional: false } }\")",
	]);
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
	// Column form answers at 9e0748cb71, one per compared call in call order.
	let _column = column_answers(&[
		"Ok(Utf8(\"0 B\"))",
		"Ok(Utf8(\"-1.5 KiB\"))",
		"Ok(Utf8(\"1 KiB\"))",
		"Ok(Utf8(\"-8192 PiB\"))",
		"Ok(Utf8(\"255 B\"))",
		"Ok(Utf8(\"1000 B\"))",
		"Ok(Utf8(\"4 GiB\"))",
		"Ok(Utf8(\"-1 B\"))",
		"Ok(Utf8(\"1.5 KiB\"))",
		"Ok(Utf8(\"-2.38 MiB\"))",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"routine\\\" }, argument_index: 0, expected: [Int8, Int16, Int32, Int64, Uint8, Uint16, Uint32, Uint64, Float32, Float64, Decimal { precision: Precision(76), scale: Scale(10) }], actual: TypeSpec { value_type: Utf8, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"routine\\\" }, argument_index: 0, expected: [Int8, Int16, Int32, Int64, Uint8, Uint16, Uint32, Uint64, Float32, Float64, Decimal { precision: Precision(76), scale: Scale(10) }], actual: TypeSpec { value_type: Int128, optional: false } }\")",
		"Ok(Utf8(\"0 B\"))",
		"Ok(Utf8(\"-1.54 KB\"))",
		"Ok(Utf8(\"1.02 KB\"))",
		"Ok(Utf8(\"-9223.37 PB\"))",
		"Ok(Utf8(\"255 B\"))",
		"Ok(Utf8(\"1 KB\"))",
		"Ok(Utf8(\"4.29 GB\"))",
		"Ok(Utf8(\"-1 B\"))",
		"Ok(Utf8(\"1.54 KB\"))",
		"Ok(Utf8(\"-2.5 MB\"))",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"routine\\\" }, argument_index: 0, expected: [Int8, Int16, Int32, Int64, Uint8, Uint16, Uint32, Uint64, Float32, Float64, Decimal { precision: Precision(76), scale: Scale(10) }], actual: TypeSpec { value_type: Utf8, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"routine\\\" }, argument_index: 0, expected: [Int8, Int16, Int32, Int64, Uint8, Uint16, Uint32, Uint64, Float32, Float64, Decimal { precision: Precision(76), scale: Scale(10) }], actual: TypeSpec { value_type: Int128, optional: false } }\")",
		"Ok(Utf8(\"1.5 KiB\"))",
		"Ok(Utf8(\"1.5 KB\"))",
	]);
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
	// Column form answers at 9e0748cb71, one per compared call in call order.
	let _column = column_answers(&[
		"Ok(Any(List([Int32(1), Utf8(\"a\")], TypeSpec { value_type: Any, optional: false })))",
		"Ok(Any(Record([(\"a\", Int32(1)), (\"b\", Utf8(\"x\"))], [(\"a\", TypeSpec { value_type: Int32, optional: false }), (\"b\", TypeSpec { value_type: Utf8, optional: false })])))",
		"Err(\"FunctionExecutionFailed { function: Internal { text: \\\"routine\\\" }, reason: \\\"json::object requires an even number of arguments (key-value pairs)\\\" }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"routine\\\" }, argument_index: 2, expected: [Utf8], actual: TypeSpec { value_type: Int32, optional: false } }\")",
		"Ok(Utf8(\"{\\\"a\\\\\\\"b\\\": [1, null], \\\"c\\\": \\\"x\\\\\\\\y\\\"}\"))",
		"Ok(Utf8(\"7\"))",
		"Ok(Utf8(\"\\\"q\\\\\\\"\\\"\"))",
		"Ok(Utf8(\"{\\n  \\\"a\\\\\\\"b\\\": [\\n    1,\\n    null\\n  ],\\n  \\\"c\\\": \\\"x\\\\\\\\y\\\"\\n}\"))",
		"Ok(Utf8(\"7\"))",
		"Ok(Utf8(\"\\\"q\\\\\\\"\\\"\"))",
		"Ok(Utf8(\"7\"))",
	]);
	let array = JsonArray::new();
	assert_eq!(
		value_form(&array, IdentityId::root(), &[]),
		Ok(Value::Any(Box::new(Value::list(vec![], TypeSpec::bare(ValueType::Any)))))
	);
	assert_eq!(
		same(&array, &[Value::Int32(1), text("a")]),
		Ok(Value::Any(Box::new(Value::list(vec![Value::Int32(1), text("a")], TypeSpec::bare(ValueType::Any)))))
	);

	let object = JsonObject::new();
	assert_eq!(
		value_form(&object, IdentityId::root(), &[]),
		Ok(Value::Any(Box::new(Value::record(vec![], vec![]))))
	);
	assert_eq!(
		same(&object, &[text("a"), Value::Int32(1), text("b"), text("x")]),
		Ok(Value::Any(Box::new(Value::record(
			vec![("a".to_string(), Value::Int32(1)), ("b".to_string(), text("x"))],
			vec![
				("a".to_string(), TypeSpec::bare(ValueType::Int32)),
				("b".to_string(), TypeSpec::bare(ValueType::Utf8))
			]
		))))
	);
	let odd = same(&object, &[text("a")]).expect_err("an odd argument count is refused");
	assert!(odd.contains("even number of arguments"), "{odd}");
	let key = same(&object, &[text("a"), Value::Int32(1), Value::Int32(2), Value::Int32(3)])
		.expect_err("a number is not a key");
	assert!(key.contains("argument_index: 2"), "the second key is named: {key}");

	let record = Value::record_literal(vec![
		("a\"b".to_string(), Value::list_literal(vec![Value::Int32(1), Value::none()])),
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
	// Column form answers at 9e0748cb71, one per compared call in call order.
	let _column = column_answers(&[
		"Ok(Bool(true))",
		"Ok(Bool(false))",
		"Ok(Bool(true))",
		"Ok(Bool(false))",
		"Ok(Bool(false))",
		"Ok(Bool(true))",
		"Ok(Bool(false))",
		"Ok(Bool(true))",
		"Ok(Bool(true))",
		"Ok(Bool(false))",
		"Ok(Bool(false))",
		"Ok(Bool(true))",
		"Ok(Bool(false))",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"routine\\\" }, argument_index: 1, expected: [Any], actual: TypeSpec { value_type: Int32, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"routine\\\" }, argument_index: 1, expected: [Any], actual: TypeSpec { value_type: Int32, optional: false } }\")",
	]);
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
	// Column form answers at 9e0748cb71, one per compared call in call order.
	let _column = column_answers(&[
		"Ok(IdentityId(IdentityId(Uuid7(ffffffff-ffff-7fff-bfff-ffffffffffff))))",
		"Ok(Bool(true))",
		"Ok(Bool(false))",
		"Ok(None { inner: IdentityId })",
		"Ok(Bool(false))",
		"Ok(Bool(true))",
	]);
	for identity in [IdentityId::root(), IdentityId::anonymous()] {
		for function in [&Id::new() as &dyn Function, &IsRoot::new(), &IsAnonymous::new()] {
			let value = value_form(function, identity, &[]);
			assert_eq!(format!("{value:?}"), column_answer(), "{}", function.info().name);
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
	// Column form answers at 9e0748cb71, one per compared call in call order.
	let _column = column_answers(&[
		"Err(\"FunctionExecutionFailed { function: Internal { text: \\\"routine\\\" }, reason: \\\"flow_node::to_json only supports Blob input\\\" }\")",
	]);
	let to_json = OperatorDefToJson::new();
	let not_a_blob = same(&to_json, &[text("x")]).expect_err("text is not a blob");
	assert!(not_a_blob.contains("only supports Blob input"), "{not_a_blob}");
}

fn uuids(function: &dyn Function, seed: u64, count: usize) -> Vec<Value> {
	let value_runtime = RuntimeContext::testing(1_700_000_000_000, seed);
	let mut value_ctx = ctx(&value_runtime, IdentityId::root());
	(0..count).map(|_| function.execute(&mut value_ctx, &[]).unwrap()).collect()
}

#[test]
fn uuid_routines_draw_once_per_value_from_the_shared_rng() {
	// One draw too many or too few per value shifts every later uuid of a seeded run.
	// Column form answers at 9e0748cb71, one per compared call in call order.
	let _column = column_answers(&[
		"[Uuid4(Uuid4(a2242722-6377-4c86-bd51-ad3f130af08a)), Uuid4(Uuid4(d13451de-7160-4fa2-b230-76fd782de967)), Uuid4(Uuid4(ea9f11f8-dfb0-4a08-a881-0f9ea39c3a6a)), Uuid4(Uuid4(fb780859-e8d8-47bc-b7b7-8e2f9b8d68d9))]",
		"[Uuid7(Uuid7(018bcfe5-6800-7224-a722-6377cc867d51)), Uuid7(Uuid7(018bcfe5-6800-730a-b08a-d13451de7160)), Uuid7(Uuid7(018bcfe5-6800-7230-b6fd-782de967ea9f)), Uuid7(Uuid7(018bcfe5-6800-7fb0-8a08-a8810f9ea39c))]",
	]);
	for function in [&UuidV4::new() as &dyn Function, &UuidV7::new()] {
		let from_values = uuids(function, 42, 4);
		assert_eq!(format!("{from_values:?}"), column_answer(), "{}", function.info().name);
		assert_ne!(from_values[0], from_values[1], "{}", function.info().name);
	}
}

#[test]
fn uuid_routines_parse_text_like_the_column_form() {
	// A text none answers a uuid none; a wrong version or a broken text must stay an error.
	// Column form answers at 9e0748cb71, one per compared call in call order.
	let _column = column_answers(&[
		"Ok(Uuid4(Uuid4(fb780859-e8d8-47bc-b7b7-8e2f9b8d68d9)))",
		"Err(\"FunctionExecutionFailed { function: Internal { text: \\\"routine\\\" }, reason: \\\"expected UUID v4, got v7\\\" }\")",
		"Err(\"FunctionExecutionFailed { function: Internal { text: \\\"routine\\\" }, reason: \\\"invalid UUID string 'not-a-uuid': invalid character: found `n` at 0\\\" }\")",
		"Ok(None { inner: Uuid4 })",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"routine\\\" }, argument_index: 0, expected: [Utf8], actual: TypeSpec { value_type: Int32, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"routine\\\" }, argument_index: 0, expected: [Utf8], actual: TypeSpec { value_type: Any, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"routine\\\" }, argument_index: 0, expected: [Utf8], actual: TypeSpec { value_type: Int32, optional: false } }\")",
		"Ok(Uuid7(Uuid7(018f4e5c-7a3b-7c1d-8e9f-0a1b2c3d4e5f)))",
		"Err(\"FunctionExecutionFailed { function: Internal { text: \\\"routine\\\" }, reason: \\\"expected UUID v7, got v4\\\" }\")",
		"Err(\"FunctionExecutionFailed { function: Internal { text: \\\"routine\\\" }, reason: \\\"invalid UUID string 'not-a-uuid': invalid character: found `n` at 0\\\" }\")",
		"Ok(None { inner: Uuid7 })",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"routine\\\" }, argument_index: 0, expected: [Utf8], actual: TypeSpec { value_type: Int32, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"routine\\\" }, argument_index: 0, expected: [Utf8], actual: TypeSpec { value_type: Any, optional: false } }\")",
		"Err(\"FunctionInvalidArgumentType { function: Internal { text: \\\"routine\\\" }, argument_index: 0, expected: [Utf8], actual: TypeSpec { value_type: Int32, optional: false } }\")",
	]);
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
	let error = TextUpper::new().execute(&mut ctx(&runtime, IdentityId::root()), &[Value::Int32(1)]);
	assert!(
		matches!(
			&error,
			Err(RoutineError::FunctionInvalidArgumentType { argument_index: 0, expected, actual: TypeSpec { value_type: ValueType::Int32, optional: false }, .. })
				if *expected == vec![ValueType::Utf8]
		),
		"{error:?}"
	);
}
