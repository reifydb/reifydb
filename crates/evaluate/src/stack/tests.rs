// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::value::Value;

use super::*;

#[test]
fn test_basic_variable_operations() {
	let mut ctx = SymbolTable::new();
	let cols = Variable::scalar(Value::utf8("Alice".to_string()));

	ctx.set("name".to_string(), cols.clone(), false).unwrap();

	assert!(ctx.get("name").is_some());
}

#[test]
fn test_mutable_variable() {
	let mut ctx = SymbolTable::new();
	let cols1 = Variable::scalar(Value::Int32(42));
	let cols2 = Variable::scalar(Value::Int32(84));

	ctx.set("counter".to_string(), cols1.clone(), true).unwrap();
	assert!(ctx.get("counter").is_some());

	ctx.set("counter".to_string(), cols2.clone(), true).unwrap();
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
	let outer_cols = Variable::scalar(Value::utf8("outer".to_string()));
	let inner_cols = Variable::scalar(Value::utf8("inner".to_string()));

	ctx.set("var".to_string(), outer_cols.clone(), false).unwrap();
	assert!(ctx.get("var").is_some());

	ctx.enter_scope();
	ctx.set("var".to_string(), inner_cols.clone(), false).unwrap();

	assert!(ctx.get("var").is_some());

	ctx.exit_scope().unwrap();
	assert!(ctx.get("var").is_some());
}

#[test]
fn test_parent_scope_access() {
	let mut ctx = SymbolTable::new();
	let outer_cols = Variable::scalar(Value::utf8("outer".to_string()));

	ctx.set("global_var".to_string(), outer_cols.clone(), false).unwrap();

	ctx.enter_scope();

	assert!(ctx.get("global_var").is_some());
}

#[test]
fn test_nonexistent_variable() {
	let ctx = SymbolTable::new();

	assert!(ctx.get("nonexistent").is_none());
}
