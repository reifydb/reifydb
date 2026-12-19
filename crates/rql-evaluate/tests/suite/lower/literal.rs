// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::expression::{Expression, constant::TypeExpression, reference::ParameterExpression};
use reifydb_rql_evaluate::stack::Variable;
use reifydb_runtime::context::RuntimeContext;
use reifydb_value::value::{
	Value,
	value_type::{ValueType, type_spec::TypeSpec},
};

use crate::lower::common::{
	Env, Recorded, and, batch, between, bind, bool, call, closure, col, column, compare, duration, field_access,
	frag, frame, masked, none, number, registry, rows, run, strings, symbols, temporal, text, values_of, variable,
};

#[test]
fn every_constant_shape_lowers_to_the_field_and_array_of_the_old_path() {
	// A constant typed differently from today changes every compare and arithmetic built on it.
	let mut recorded = Recorded::load("every_constant_shape_lowers_to_the_field_and_array_of_the_old_path");
	let env = Env::new();
	let shapes = [
		none(),
		bool("true"),
		bool("false"),
		number("42"),
		number("300"),
		number("70000"),
		number("5000000000"),
		number("100000000000000000000"),
		number("1.5"),
		text("abc"),
		temporal("2024-01-02"),
		temporal("2024-01-02T03:04:05"),
		temporal("03:04:05"),
		temporal("P1D"),
		duration("30s"),
		duration("3mo"),
	];

	for shape in shapes {
		let lowered = env.lowered(&shape, rows(3)).unwrap();
		let old = recorded.old(&env, &shape, rows(3)).unwrap();
		assert_eq!((&lowered.0, &lowered.1), (&old.0, &old.1), "field of {shape:?}");
		assert_eq!(&lowered.2, &old.2, "array of {shape:?}");
	}
}

#[test]
fn a_constant_is_expanded_to_the_row_count_of_the_batch() {
	// A filter mask shorter than the batch would drop or panic on every row past the first.
	let env = Env::new();

	let result = env.lowered(&bool("true"), rows(3)).unwrap();

	assert_eq!(result.2.len(), 3);
}

#[test]
fn an_invalid_constant_fails_with_the_same_error_as_the_old_path() {
	// A constant that does not parse must keep its error code and fragment, or goldens that pin it move.
	let mut recorded = Recorded::inline(&[
		"TEMPORAL_005 \"not\" invalid year value 'not' [\"valid examples: 2024, 1999, 2000\"]",
	]);
	let env = Env::new();
	let bad = temporal("not-a-date");

	let lowered = env.lowered(&bad, rows(1)).unwrap_err();
	let old = recorded.old(&env, &bad, rows(1)).unwrap_err();

	assert_eq!(lowered.code, old.code);
	assert_eq!(lowered.fragment.text(), old.fragment.text());
}

#[test]
fn a_variable_lowers_to_the_field_and_array_of_the_old_path() {
	// The field must be named after the variable and typed from its value, never after the stored column.
	let mut recorded = Recorded::load("a_variable_lowers_to_the_field_and_array_of_the_old_path");
	let env = Env::with_symbols(symbols(vec![
		("x", Variable::scalar(Value::Int32(7))),
		("t", Variable::scalar(Value::Utf8("abc".to_string()))),
		("1", Variable::scalar(Value::Int32(9))),
	]));

	for (text, name, expected) in [("$x", "x", "7"), ("$t", "t", "abc"), ("$1", "1", "9")] {
		let lowered = env.lowered(&variable(text), rows(3)).unwrap();
		let old = recorded.old(&env, &variable(text), rows(3)).unwrap();
		assert_eq!((&lowered.0, &lowered.1), (&old.0, &old.1), "field of {text}");
		assert_eq!(&lowered.2, &old.2, "array of {text}");
		assert_eq!(lowered.0, name, "field name of {text}");
		assert_eq!(strings(&lowered), vec![expected; 3], "values of {text}");
	}
}

#[test]
fn a_none_variable_lowers_like_a_literal_none_and_not_as_any() {
	// A none variable typed as any makes every compare on it error where a literal none answers none.
	let env = Env::with_symbols(symbols(vec![("n", Variable::scalar(Value::none()))]));

	let lowered = env.lowered(&variable("$n"), rows(3)).unwrap();
	let literal = env.lowered(&none(), rows(3)).unwrap();

	assert_eq!(lowered.1, literal.1);
	assert_eq!(lowered.0, "n");
	assert_eq!(strings(&lowered), vec!["none"; 3]);
}

#[test]
fn env_a_frame_and_a_closure_variable_fail_with_the_same_error_as_the_old_path() {
	// A frame or closure must fail, otherwise the filter would read its first row as a value.
	let mut recorded = Recorded::inline(&[
		"RUNTIME_002 \"\" Variable 'env' contains a dataframe and cannot be used directly in scalar expressions [\"Dataframes must be explicitly converted to scalar values before use in expressions\", \"Use only() for exactly 1 row × 1 column dataframes\", \"Use first() to take the first value from the first column\"]",
		"RUNTIME_002 \"\" Variable 'f' contains a dataframe and cannot be used directly in scalar expressions [\"Dataframes must be explicitly converted to scalar values before use in expressions\", \"Use only() for exactly 1 row × 1 column dataframes\", \"Use first() to take the first value from the first column\"]",
		"RUNTIME_002 \"\" Variable 'c' contains a dataframe and cannot be used directly in scalar expressions [\"Dataframes must be explicitly converted to scalar values before use in expressions\", \"Use only() for exactly 1 row × 1 column dataframes\", \"Use first() to take the first value from the first column\"]",
	]);
	let env = Env::with_symbols(symbols(vec![
		(
			"f",
			frame(
				&[("a", TypeSpec::bare(ValueType::Int32))],
				vec![vec![Value::int32(1)], vec![Value::int32(2)]],
			),
		),
		("c", closure()),
	]));

	for text in ["$env", "$f", "$c"] {
		let lowered = env.lowered(&variable(text), rows(3)).unwrap_err();
		let old = recorded.old(&env, &variable(text), rows(3)).unwrap_err();
		assert_eq!(lowered, old, "error of {text}");
		assert_eq!(lowered.code, "RUNTIME_002", "code of {text}");
	}
}

#[test]
fn an_undefined_variable_fails_with_variable_not_found_at_its_fragment() {
	// Without the variable fragment the error would point at nothing in the query.
	let mut recorded = Recorded::inline(&["RUNTIME_001 \"$x\" Variable 'x' is not defined []"]);
	let env = Env::new();

	let lowered = env.lowered(&variable("$x"), rows(3)).unwrap_err();
	let old = recorded.old(&env, &variable("$x"), rows(3)).unwrap_err();

	assert_eq!(lowered, old);
	assert_eq!(lowered.code, "RUNTIME_001");
	assert_eq!(lowered.fragment.text(), "$x");
}

#[test]
fn a_record_field_lowers_to_the_value_field_and_type_of_the_old_path() {
	// The value must come from row zero under the field's own name, otherwise the filter reads another value.
	let mut recorded = Recorded::inline(&[
		"\"a\" FieldType { value_type: Int32, optional: false, bytes_max: None, dictionary_id: None, sumtype: None } [\"7\", \"7\", \"7\"]",
		"\"b\" FieldType { value_type: Utf8, optional: false, bytes_max: None, dictionary_id: None, sumtype: None } [\"abc\", \"abc\", \"abc\"]",
	]);
	let env = Env::with_symbols(symbols(vec![(
		"r",
		frame(
			&[("a", TypeSpec::bare(ValueType::Int32)), ("b", TypeSpec::bare(ValueType::Utf8))],
			vec![vec![Value::int32(7), Value::utf8("abc")]],
		),
	)]));

	for (field, expected) in [("a", "7"), ("b", "abc")] {
		let expression = field_access(variable("$r"), field);
		let lowered = env.lowered(&expression, rows(3)).unwrap();
		let old = recorded.old(&env, &expression, rows(3)).unwrap();
		assert_eq!((&lowered.0, &lowered.1), (&old.0, &old.1), "field of $r.{field}");
		assert_eq!(&lowered.2, &old.2, "array of $r.{field}");
		assert_eq!(lowered.0, field, "field name of $r.{field}");
		assert_eq!(strings(&lowered), vec![expected; 3], "values of $r.{field}");
	}
}

#[test]
fn a_missing_record_field_fails_with_the_same_available_fields() {
	// The help must list every field of the otherwise the user cannot see what to read.
	let mut recorded = Recorded::inline(&["RUNTIME_009 \"\" Field 'c' not found on variable 'r' []"]);
	let env = Env::with_symbols(symbols(vec![(
		"r",
		frame(
			&[("a", TypeSpec::bare(ValueType::Int32)), ("b", TypeSpec::bare(ValueType::Utf8))],
			vec![vec![Value::int32(7), Value::utf8("abc")]],
		),
	)]));
	let expression = field_access(variable("$r"), "c");

	let lowered = env.lowered(&expression, rows(3)).unwrap_err();
	let old = recorded.old(&env, &expression, rows(3)).unwrap_err();

	assert_eq!(lowered, old);
	assert_eq!(lowered.code, "RUNTIME_009");
	assert_eq!(lowered.help.as_deref(), Some("Available fields: a, b"));
}

#[test]
fn a_field_on_a_one_field_record_reads_its_field_and_a_closure_fails_with_no_available_fields() {
	// A one-cell frame is rows, not a scalar, so its field read must give the cell, while a closure still has no
	// fields.
	let mut recorded = Recorded::inline(&[
		"\"a\" FieldType { value_type: Int32, optional: false, bytes_max: None, dictionary_id: None, sumtype: None } [\"7\", \"7\", \"7\"]",
		"RUNTIME_009 \"\" Field 'a' not found on variable 'c' []",
	]);
	let env = Env::with_symbols(symbols(vec![
		("s", frame(&[("a", TypeSpec::bare(ValueType::Int32))], vec![vec![Value::int32(7)]])),
		("c", closure()),
	]));

	let read = field_access(variable("$s"), "a");
	let lowered = env.lowered(&read, rows(3)).unwrap();
	let old = recorded.old(&env, &read, rows(3)).unwrap();
	assert_eq!((&lowered.0, &lowered.1), (&old.0, &old.1), "field of $s.a");
	assert_eq!(&lowered.2, &old.2, "array of $s.a");
	assert_eq!(lowered.0, "a", "field name of $s.a");
	assert_eq!(strings(&lowered), vec!["7"; 3], "values of $s.a");

	let expression = field_access(variable("$c"), "a");
	let lowered = env.lowered(&expression, rows(3)).unwrap_err();
	let old = recorded.old(&env, &expression, rows(3)).unwrap_err();
	assert_eq!(lowered, old, "error of $c.a");
	assert_eq!(lowered.code, "RUNTIME_009", "code of $c.a");
	assert_eq!(lowered.help.as_deref(), Some("The variable 'c' has no fields"), "help of $c.a");
}

#[test]
fn a_field_on_an_empty_record_or_a_none_at_row_zero_matches_the_old_path() {
	// A record without rows or with none at row zero must give none, never a panic or a default value.
	let mut recorded = Recorded::inline(&[
		"\"a\" FieldType { value_type: Int32, optional: true, bytes_max: None, dictionary_id: None, sumtype: None } [\"none\", \"none\", \"none\"]",
		"\"a\" FieldType { value_type: Int32, optional: true, bytes_max: None, dictionary_id: None, sumtype: None } [\"none\", \"none\", \"none\"]",
	]);
	let env = Env::with_symbols(symbols(vec![
		(
			"e",
			frame(
				&[("a", TypeSpec::bare(ValueType::Int32)), ("b", TypeSpec::bare(ValueType::Int32))],
				vec![],
			),
		),
		(
			"n",
			frame(
				&[("a", TypeSpec::optional(ValueType::Int32)), ("b", TypeSpec::bare(ValueType::Int32))],
				vec![vec![Value::none_of(ValueType::Int32), Value::int32(1)]],
			),
		),
	]));

	for text in ["$e", "$n"] {
		let expression = field_access(variable(text), "a");
		let lowered = env.lowered(&expression, rows(3)).unwrap();
		let old = recorded.old(&env, &expression, rows(3)).unwrap();
		assert_eq!((&lowered.0, &lowered.1), (&old.0, &old.1), "field of {text}.a");
		assert_eq!(&lowered.2, &old.2, "array of {text}.a");
		assert_eq!(strings(&lowered), vec!["none"; 3], "values of {text}.a");
	}
}

#[test]
fn a_field_on_a_for_iterator_or_an_undefined_variable_fails_as_the_old_path() {
	// Each variable kind must keep its own error, otherwise a defined loop variable reads as missing.
	let mut recorded = Recorded::inline(&[
		"RUNTIME_002 \"\" Variable 'i' contains a dataframe and cannot be used directly in scalar expressions [\"Dataframes must be explicitly converted to scalar values before use in expressions\", \"Use only() for exactly 1 row × 1 column dataframes\", \"Use first() to take the first value from the first column\"]",
		"RUNTIME_001 \"$u\" Variable 'u' is not defined []",
	]);
	let Variable::Rows {
		layout,
		rows: iterated,
	} = frame(&[("a", TypeSpec::bare(ValueType::Int32))], vec![vec![Value::int32(1)], vec![Value::int32(2)]])
	else {
		unreachable!()
	};
	let env = Env::with_symbols(symbols(vec![(
		"i",
		Variable::ForIterator {
			layout,
			rows: iterated,
			index: 0,
		},
	)]));

	let iterator = field_access(variable("$i"), "a");
	let lowered = env.lowered(&iterator, rows(3)).unwrap_err();
	assert_eq!(lowered, recorded.old(&env, &iterator, rows(3)).unwrap_err());
	assert_eq!(lowered.code, "RUNTIME_002");

	let undefined = field_access(variable("$u"), "a");
	let lowered = env.lowered(&undefined, rows(3)).unwrap_err();
	assert_eq!(lowered, recorded.old(&env, &undefined, rows(3)).unwrap_err());
	assert_eq!(lowered.code, "RUNTIME_001");
	assert_eq!(lowered.fragment.text(), "$u");
}

#[test]
fn one_lowered_expr_keeps_the_first_variable_value_after_the_symbol_changes() {
	// The value must stay the one read at bind, or a later batch reads a symbol changed after bind.
	let mut recorded = Recorded::inline(&[
		"Field { name: \"x\", data_type: Int32 } [\"1\", \"1\"]",
		"Field { name: \"x\", data_type: Int32 } [\"1\", \"1\"]",
	]);
	let mut env = Env::with_symbols(symbols(vec![("x", Variable::scalar(Value::Int32(1)))]));
	let input = rows(2);
	let lowered = bind(&variable("$x"), &env.ctx(), &input).unwrap();

	assert_eq!(strings(&run(&lowered, &env.ctx(), &input).unwrap()), vec!["1", "1"]);
	assert_eq!(values_of(&recorded.next()), vec!["1", "1"]);

	env.symbols.set("x".to_string(), Variable::scalar(Value::Int32(2)), false).unwrap();

	assert_eq!(strings(&run(&lowered, &env.ctx(), &input).unwrap()), vec!["1", "1"]);
	assert_eq!(values_of(&recorded.next()), vec!["1", "1"]);
}

#[test]
fn a_parameter_lowers_with_the_rest_of_its_expression() {
	// A parameter must keep the between beside it answering per row over a nullable column.
	let env = Env::with_symbols(symbols(vec![("1", Variable::scalar(Value::Int32(99)))]));
	let input = batch(vec![
		masked(
			col("a", ValueType::Int32, vec![Value::Int32(5), Value::Int32(0), Value::Int32(20)]),
			vec![true, false, true],
		),
		col("id", ValueType::Int32, vec![Value::Int32(1), Value::Int32(2), Value::Int32(3)]),
	]);
	let parameter = Expression::Parameter(ParameterExpression::Ordinal {
		fragment: frag("$1"),
	});
	let expression = and(between(column("a"), number("2"), number("10")), compare("!=", column("id"), parameter));

	let lowered = env.lowered(&expression, input).unwrap();

	assert_eq!(strings(&lowered), vec!["true", "none", "false"]);
}

#[test]
fn a_type_literal_lowers_with_the_rest_of_its_expression() {
	// A type literal must keep the between beside it answering per row over a nullable column.
	let env = Env::with_routines(registry(), RuntimeContext::testing(0, 0));
	let input = batch(vec![masked(
		col("a", ValueType::Int32, vec![Value::Int32(5), Value::Int32(0), Value::Int32(20)]),
		vec![true, false, true],
	)]);
	let int32 = || {
		Expression::Type(TypeExpression {
			fragment: frag("int32"),
			ty: ValueType::Int32,
			optional: false,
			constraint: None,
		})
	};
	let expression =
		and(between(column("a"), number("2"), number("10")), call("is::type", vec![column("a"), int32()]));

	let lowered = env.lowered(&expression, input).unwrap();

	assert_eq!(strings(&lowered), vec!["true", "false", "false"]);
}
