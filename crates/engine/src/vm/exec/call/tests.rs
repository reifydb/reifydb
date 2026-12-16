// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::frame::Frame;
use reifydb_test_harness::engine::TestEngine;
use reifydb_testing_flow::rows::typed_columns;
use reifydb_value::{params, value::Value};

fn column(frames: &[Frame], name: &str) -> Value {
	let frame = frames.last().expect("script must emit a frame");
	let (_, _, values) = typed_columns(&frame.layout, &frame.rows)
		.into_iter()
		.find(|(column, _, _)| column == name)
		.unwrap_or_else(|| panic!("column {name} missing"));
	values[0].clone()
}

#[test]
fn recursion_past_max_call_depth_returns_the_depth_error() {
	// Without a frame limit this recursion overflows the Rust stack instead of failing the statement.
	let t = TestEngine::new();
	let err = t.command_err("UDF down($n) { if $n > 0 { down($n - 1) } else { 7 } }; down(5000)");
	assert!(err.contains("Max call depth (1024) exceeded"), "got: {err}");
}

#[test]
fn recursion_below_max_call_depth_still_returns_its_value() {
	// The limit must count frames, not reject legitimate recursion well inside it.
	let t = TestEngine::new();
	let frames = t.command("UDF down($n) { if $n > 0 { down($n - 1) } else { 7 } }; MAP { r: down(500) }");
	assert_eq!(column(&frames, "r"), Value::Int8(7));
}

#[test]
fn caught_error_in_nested_call_restores_caller_scope_and_params() {
	// A frame left behind by the error would make $secret read the callee argument 7 or hide $p.
	let t = TestEngine::new();
	let frames = t.command_with_params(
		"let $secret = 1; \
		 let $inner = ($v) { no_such_function($v) }; \
		 let $outer = ($secret) { $inner($secret) }; \
		 ASSERT ERROR { $outer(7) }; \
		 MAP { s: $secret, p: $p }",
		params! { p: 5 },
	);
	assert_eq!(column(&frames, "s"), Value::Int8(1));
	assert_eq!(column(&frames, "p"), Value::Int32(5));
}
