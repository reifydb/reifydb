// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::result_set::ResultSet;
use reifydb_testing::{engine::TestEngine, flow::rows::typed_columns};
use reifydb_value::value::{Value, identity::IdentityId};

fn run_script(rql: &str) -> Vec<ResultSet> {
	let t = TestEngine::new();
	let r = t.query_as(IdentityId::system(), rql, Default::default());
	if let Some(e) = r.error {
		panic!("{e:?}");
	}
	r.result_sets
}

fn scalar_i64(result_sets: &[ResultSet]) -> i64 {
	// Widens whatever integer width the expression happened to produce, so tests can assert on
	// the value without pinning the result type.
	let result_set = &result_sets[0];
	let (_, _, values) = typed_columns(&result_set.layout, &result_set.rows).into_iter().next().unwrap();
	let val = values[0].clone();
	match val {
		Value::Int8(v) => v as i64,
		Value::Int16(v) => v as i64,
		Value::Int32(v) => v as i64,
		Value::Int64(v) => v,
		other => panic!("Expected integer value, got {:?}", other),
	}
}

#[test]
fn test_closure_basic_call() {
	let result_sets = run_script("let $double = ($x) { $x * 2 }; $double(21)");
	assert_eq!(scalar_i64(&result_sets), 42);
}

#[test]
fn test_closure_capture_from_enclosing_scope() {
	let result_sets = run_script("let $base = 10; let $adder = ($x) { $x + $base }; $adder(5)");
	assert_eq!(scalar_i64(&result_sets), 15);
}

#[test]
fn test_closure_no_captures() {
	let result_sets = run_script("let $id = ($x) { $x }; $id(42)");
	assert_eq!(scalar_i64(&result_sets), 42);
}

#[test]
fn test_closure_parameter_shadows_capture() {
	let result_sets = run_script("let $x = 100; let $f = ($x) { $x + 1 }; $f(5)");
	assert_eq!(scalar_i64(&result_sets), 6);
}

#[test]
fn test_closure_from_function() {
	let result_sets = run_script("let $n = 5; let $add5 = ($x) { $x + $n }; $add5(10)");
	assert_eq!(scalar_i64(&result_sets), 15);
}

#[test]
fn test_closure_nested_propagation() {
	let result_sets = run_script("let $x = 10; let $outer = () { let $inner = () { $x + 1 }; $inner() }; $outer()");
	assert_eq!(scalar_i64(&result_sets), 11);
}

#[test]
fn test_closure_deep_nesting() {
	let result_sets = run_script(
		"let $x = 5; let $l1 = () { let $l2 = () { let $l3 = () { $x * 2 }; $l3() }; $l2() }; $l1()",
	);
	assert_eq!(scalar_i64(&result_sets), 10);
}

#[test]
fn test_closure_nested_with_local_variable() {
	let result_sets = run_script(
		"let $x = 100; let $outer = () { let $local = 42; let $inner = () { $local }; $inner() }; $outer()",
	);
	assert_eq!(scalar_i64(&result_sets), 42);
}
