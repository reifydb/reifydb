// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_codec::frame::Frame;
use reifydb_rql_evaluate::stack::{SymbolTable, Variable};
use reifydb_runtime::context::statement::StatementContext;
use reifydb_test_harness::engine::{TestEngine, create_test_admin_transaction};
use reifydb_testing_flow::rows::typed_columns;
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{
	fragment::Fragment,
	params,
	params::Params,
	value::{Value, datetime::DateTime, identity::IdentityId},
};

use crate::vm::{
	services::Services,
	stack::ControlFlow,
	vm::{Vm, frame::CallKind},
};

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

#[test]
fn a_returning_call_whose_scope_is_already_gone_fails_instead_of_returning() {
	// Unreachable through RQL because every body balances its scopes, so the scope is removed by hand here.
	// A swallowed scope-exit failure would return the value while the caller runs in the wrong scope.
	let services = Services::testing();
	let mut txn = create_test_admin_transaction();
	let mut tx = Transaction::Admin(&mut txn);
	let mut vm = Vm::from_services(SymbolTable::new(), &services, Arc::new(Params::None), IdentityId::root());
	vm.push_base_frame(Arc::from(Vec::new()));
	let kind = CallKind::Function {
		name: Fragment::None,
		return_type: None,
		statement: StatementContext {
			time: DateTime::EPOCH,
		},
	};
	vm.push_call_frame(Arc::from(Vec::new()), kind);
	vm.symbols.truncate_scopes(1);
	vm.control_flow = ControlFlow::Return(Some(Variable::scalar(Value::Int32(7))));
	let Err(error) = vm.finish_call_frame(&services, &mut tx) else {
		panic!("a call whose scope cannot be exited must fail");
	};
	assert!(error.0.message.contains("Cannot exit global scope"), "got: {error:?}");
}
