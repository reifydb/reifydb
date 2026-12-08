// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::expression::reference::VariableExpression;
use reifydb_evaluate::stack::Variable;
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
	let point = RowKeyPredicate::Point(key("$1"));
	let list = RowKeyPredicate::List(vec![key("$1"), RqlRowKey::Constant(7)]);
	let range = RowKeyPredicate::Range {
		start: key("$1"),
		end: key("$2"),
	};

	assert_eq!(resolve_row_keys(&point, &symbols(vec![("1", Value::Int32(2))])), Some(RowPredicate::Point(2)));
	assert_eq!(
		resolve_row_keys(&list, &symbols(vec![("1", Value::Uint64(3))])),
		Some(RowPredicate::List(vec![3, 7]))
	);
	assert_eq!(
		resolve_row_keys(&range, &symbols(vec![("1", Value::Int64(2)), ("2", Value::Uint8(4))])),
		Some(RowPredicate::Range {
			start: 2,
			end: 4
		})
	);
}

#[test]
fn a_key_resolves_by_its_own_name() {
	let point = RowKeyPredicate::Point(key("$id"));

	assert_eq!(resolve_row_keys(&point, &symbols(vec![("id", Value::Uint16(9))])), Some(RowPredicate::Point(9)));
	assert_eq!(resolve_row_keys(&point, &symbols(vec![("1", Value::Uint16(9))])), None);
}

#[test]
fn a_value_that_is_not_a_row_number_falls_back() {
	let point = RowKeyPredicate::Point(key("$1"));
	let range = RowKeyPredicate::Range {
		start: key("$1"),
		end: RqlRowKey::Constant(2),
	};

	assert_eq!(resolve_row_keys(&point, &symbols(vec![("1", Value::Int32(-1))])), None);
	assert_eq!(resolve_row_keys(&point, &symbols(vec![("1", Value::Utf8("abc".to_string()))])), None);
	assert_eq!(resolve_row_keys(&point, &symbols(vec![("1", Value::none())])), None);
	assert_eq!(resolve_row_keys(&point, &symbols(vec![("1", Value::float64(5.0))])), None);
	assert_eq!(resolve_row_keys(&point, &symbols(vec![])), None);
	assert_eq!(resolve_row_keys(&range, &symbols(vec![("1", Value::Uint64(5))])), None);
}

#[test]
fn a_row_layout_takes_the_lookup_and_a_column_layout_never_does() {
	let point = RowKeyPredicate::Point(key("$1"));
	let values = symbols(vec![("1", Value::Int32(2))]);

	assert_eq!(choose_row_lookup(&point, ScanLayout::Row, &values), Some(RowPredicate::Point(2)));
	assert_eq!(choose_row_lookup(&point, ScanLayout::Column, &values), None);
}
