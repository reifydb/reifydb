// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::value::{
	batch::batch,
	column::{builder::ColumnBuilder, factory::none_typed},
};
use reifydb_value::value::{Value, column_view::ColumnView, value_type::ValueType};

use super::*;

fn create_test_columns(values: Vec<Value>) -> RecordBatch {
	if values.is_empty() {
		return batch(vec![none_typed("test_col", ValueType::Boolean, 0)]).unwrap();
	}

	let empty = none_typed("test_col", values[0].get_type(), 0);
	let mut builder = ColumnBuilder::from_view(&ColumnView::try_from(&empty).unwrap());
	for value in values {
		builder.push_value(value);
	}

	batch(vec![builder.finish("test_col")]).unwrap()
}

#[test]
fn test_basic_variable_operations() {
	let mut ctx = SymbolTable::new();
	let cols = create_test_columns(vec![Value::utf8("Alice".to_string())]);

	ctx.set("name".to_string(), Variable::columns(cols.clone()), false).unwrap();

	assert!(ctx.get("name").is_some());
}

#[test]
fn test_mutable_variable() {
	let mut ctx = SymbolTable::new();
	let cols1 = create_test_columns(vec![Value::Int4(42)]);
	let cols2 = create_test_columns(vec![Value::Int4(84)]);

	ctx.set("counter".to_string(), Variable::columns(cols1.clone()), true).unwrap();
	assert!(ctx.get("counter").is_some());

	ctx.set("counter".to_string(), Variable::columns(cols2.clone()), true).unwrap();
	assert!(ctx.get("counter").is_some());
}

#[test]
fn test_scope_management() {
	let mut ctx = SymbolTable::new();

	ctx.enter_scope();
	ctx.enter_scope();
	ctx.exit_scope().unwrap();
	ctx.exit_scope().unwrap();

	assert!(ctx.exit_scope().is_err());
}

#[test]
fn test_variable_shadowing() {
	let mut ctx = SymbolTable::new();
	let outer_cols = create_test_columns(vec![Value::utf8("outer".to_string())]);
	let inner_cols = create_test_columns(vec![Value::utf8("inner".to_string())]);

	ctx.set("var".to_string(), Variable::columns(outer_cols.clone()), false).unwrap();
	assert!(ctx.get("var").is_some());

	ctx.enter_scope();
	ctx.set("var".to_string(), Variable::columns(inner_cols.clone()), false).unwrap();

	assert!(ctx.get("var").is_some());

	ctx.exit_scope().unwrap();
	assert!(ctx.get("var").is_some());
}

#[test]
fn test_parent_scope_access() {
	let mut ctx = SymbolTable::new();
	let outer_cols = create_test_columns(vec![Value::utf8("outer".to_string())]);

	ctx.set("global_var".to_string(), Variable::columns(outer_cols.clone()), false).unwrap();

	ctx.enter_scope();

	assert!(ctx.get("global_var").is_some());
}

#[test]
fn test_nonexistent_variable() {
	let ctx = SymbolTable::new();

	assert!(ctx.get("nonexistent").is_none());
}
