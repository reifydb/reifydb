// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::LazyLock;

use reifydb_routine::function::text::{contains::TextContains, ends_with::TextEndsWith, starts_with::TextStartsWith};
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

fn call(function: &dyn Function, name: &str, args: &[Value]) -> Result<Value, RoutineError> {
	let specs: Vec<TypeSpec> = args.iter().map(spec_of).collect();
	let declared = result_type(function, &specs);
	call_value(function, &mut ctx(name), args, None, &declared)
}

fn text(value: &str) -> Value {
	Value::Utf8(value.to_string())
}

fn answers(name: &str, haystacks: &[&str], needles: &[&str]) -> Vec<String> {
	let function: Box<dyn Function> = match name {
		"text::contains" => Box::new(TextContains::new()),
		"text::starts_with" => Box::new(TextStartsWith::new()),
		"text::ends_with" => Box::new(TextEndsWith::new()),
		other => panic!("unknown text predicate {other}"),
	};
	haystacks
		.iter()
		.zip(needles.iter())
		.map(|(haystack, needle)| {
			call(function.as_ref(), name, &[text(haystack), text(needle)]).unwrap().to_string()
		})
		.collect()
}

#[test]
fn text_predicates_over_a_multi_byte_column_match_by_bytes_not_characters() {
	// A character based matcher would miss a needle that only lines up on a byte boundary inside a code point run.
	let haystacks = ["café au lait", "naïve", "日本語テキスト", "ascii"];
	let contains_needles = ["é a", "ïve", "本語", "sci"];

	assert_eq!(answers("text::contains", &haystacks, &contains_needles), vec!["true"; 4]);

	let expected: Vec<String> =
		haystacks.iter().zip(contains_needles.iter()).map(|(h, n)| h.contains(n).to_string()).collect();
	assert_eq!(answers("text::contains", &haystacks, &contains_needles), expected);

	assert_eq!(answers("text::starts_with", &haystacks, &["café", "naï", "日本", "asc"]), vec!["true"; 4]);
	assert_eq!(answers("text::ends_with", &haystacks, &["lait", "ïve", "テキスト", "cii"]), vec!["true"; 4]);
}

#[test]
fn text_predicates_answer_false_when_a_needle_only_matches_as_characters() {
	// Stripping accents or folding case would turn these into true and hide a byte level mismatch.
	let haystacks = ["café", "café", "café"];

	assert_eq!(answers("text::contains", &haystacks, &["cafe", "CAFÉ", "e"]), vec!["false"; 3]);
}

#[test]
fn an_empty_pattern_is_true_for_every_row_in_all_three_predicates() {
	// An empty needle is a prefix, a suffix and a substring of every row, including an empty row.
	let haystacks = ["", "a", "日本語"];
	let needles = ["", "", ""];

	assert_eq!(answers("text::contains", &haystacks, &needles), vec!["true"; 3]);
	assert_eq!(answers("text::starts_with", &haystacks, &needles), vec!["true"; 3]);
	assert_eq!(answers("text::ends_with", &haystacks, &needles), vec!["true"; 3]);
}

#[test]
fn a_predicate_over_a_nullable_column_with_no_none_rows_keeps_the_column_nullable() {
	// An all defined none mask must survive the strip and reattach, otherwise the declared type loses its option.
	let optional_utf8 = TypeSpec::optional(ValueType::Utf8);
	assert_eq!(
		result_type(&TextContains::new(), &[optional_utf8, TypeSpec::bare(ValueType::Utf8)]),
		TypeSpec::optional(ValueType::Bool)
	);

	for haystack in ["abc", "abd"] {
		let answer = call(&TextContains::new(), "text::contains", &[text(haystack), text("ab")]).unwrap();
		assert_eq!(answer.to_string(), "true");
	}
}

#[test]
fn a_predicate_over_two_non_nullable_columns_answers_a_non_nullable_boolean() {
	// A spurious none mask on the result would change the declared type to an option and the wire bytes with it.
	assert_eq!(
		result_type(&TextContains::new(), &[TypeSpec::bare(ValueType::Utf8), TypeSpec::bare(ValueType::Utf8)]),
		TypeSpec::bare(ValueType::Bool)
	);

	let answers: Vec<Value> = [("abc", "ab"), ("abd", "zz")]
		.iter()
		.map(|(haystack, needle)| {
			call(&TextContains::new(), "text::contains", &[text(haystack), text(needle)]).unwrap()
		})
		.collect();

	for answer in &answers {
		assert_eq!(answer.get_type(), ValueType::Bool, "a defined answer is never a none");
	}
	assert_eq!(answers[0].to_string(), "true");
	assert_eq!(answers[1].to_string(), "false");
}
