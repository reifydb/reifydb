// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_rql_evaluate::stack::Variable;
use reifydb_rql_expression::reference::VariableExpression;
use reifydb_value::fragment::Fragment;

use super::*;

fn key(text: &str) -> RqlRowKey {
	RqlRowKey::Variable(VariableExpression {
		fragment: Fragment::internal(text),
	})
}

fn symbols(values: Vec<(&str, Value)>) -> SymbolTable {
	let mut symbols = SymbolTable::new();
	for (name, value) in values {
		symbols.set(name.to_string(), Variable::scalar(value), false).expect("a fresh name");
	}
	symbols
}

#[test]
fn an_integer_variable_resolves_to_a_row_lookup() {
	let point = [key("$1")];
	let list = [key("$1"), RqlRowKey::Constant(7)];

	assert_eq!(resolve_row_keys(&point, &symbols(vec![("1", Value::Int32(2))])), Some(vec![2]));
	assert_eq!(resolve_row_keys(&list, &symbols(vec![("1", Value::Uint64(3))])), Some(vec![3, 7]));
	assert_eq!(
		resolve_row_range(
			&key("$1"),
			&key("$2"),
			&symbols(vec![("1", Value::Int64(2)), ("2", Value::Uint8(4))])
		),
		Some((2, 4))
	);
}

#[test]
fn a_key_resolves_by_its_own_name() {
	let point = [key("$id")];

	assert_eq!(resolve_row_keys(&point, &symbols(vec![("id", Value::Uint16(9))])), Some(vec![9]));
	assert_eq!(resolve_row_keys(&point, &symbols(vec![("1", Value::Uint16(9))])), None);
}

#[test]
fn a_value_that_is_not_a_row_number_falls_back() {
	let point = [key("$1")];

	assert_eq!(resolve_row_keys(&point, &symbols(vec![("1", Value::Int32(-1))])), None);
	assert_eq!(resolve_row_keys(&point, &symbols(vec![("1", Value::Utf8("abc".to_string()))])), None);
	assert_eq!(resolve_row_keys(&point, &symbols(vec![("1", Value::none())])), None);
	assert_eq!(resolve_row_keys(&point, &symbols(vec![("1", Value::float64(5.0))])), None);
	assert_eq!(resolve_row_keys(&point, &symbols(vec![])), None);
	assert_eq!(
		resolve_row_range(&key("$1"), &RqlRowKey::Constant(2), &symbols(vec![("1", Value::Uint64(5))])),
		None
	);
}
