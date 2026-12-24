// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_rql_expression::{Expression, compound::PrefixOperator, identifier::ColumnObject};
use reifydb_value::{
	fragment::Fragment,
	value::{Value, value_type::field::FieldType},
};

use crate::lower::common::{
	Env, access, and, arith, batch, between, bool, column, compare, frag, in_list, none, not, number, or, prefix,
	rows, xor,
};

fn operators(value: fn() -> Expression) -> Vec<Expression> {
	vec![
		and(value(), bool("true")),
		and(bool("false"), value()),
		or(value(), bool("true")),
		xor(value(), bool("true")),
		not(value()),
		compare("==", value(), number("5")),
		compare("<", number("5"), value()),
		arith("+", value(), number("5")),
		between(value(), number("1"), number("9")),
		in_list(value(), vec![number("5")], false),
		prefix(PrefixOperator::Minus(Fragment::None), value()),
	]
}

#[test]
fn a_none_only_column_answers_like_a_plain_none() {
	// The column and the literal are the same none, otherwise moving it into a row changes the answer.
	let env = Env::new();
	let input = batch(vec![("v".to_string(), FieldType::none_only(), vec![Value::none()])]);
	for (read, literal) in operators(|| column("v")).iter().zip(&operators(none)) {
		let (_, field, values) = env.lowered(read, input.clone()).unwrap_or_else(|e| panic!("{read:?}: {e:?}"));
		let (_, expected_field, expected) = env.lowered(literal, rows(1)).unwrap();
		assert_eq!((field, values), (expected_field, expected), "{read:?}");
	}
}

#[test]
fn a_column_of_unknown_type_with_a_real_value_is_refused_and_never_read_as_none() {
	// Reading the 5 as none would drop its row from a filter without any error.
	let env = Env::new();
	let input = batch(vec![(
		"v".to_string(),
		FieldType::optional_any(),
		vec![Value::Any(Box::new(Value::Int32(5))), Value::none()],
	)]);
	for expression in operators(|| column("v")) {
		let answer = env.lowered(&expression, input.clone());
		assert!(answer.is_err(), "{expression:?} answered {:?}", answer.map(|output| output.2));
	}
}

#[test]
fn a_qualified_read_of_a_none_only_column_answers_like_a_bare_read() {
	// A join condition reads through the alias on its own path, which would crash or refuse if it lost the mark.
	let env = Env::new();
	let input = batch(vec![("t.v".to_string(), FieldType::none_only(), vec![Value::none()])]);
	let read = access(ColumnObject::Alias(frag("t")), "v");
	let (_, _, values) = env.lowered(&and(read, bool("false")), input).unwrap();
	assert_eq!(values, vec![Value::Bool(false)]);
}
