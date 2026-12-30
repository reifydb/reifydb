// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_codec::result_set::ResultSet;
use reifydb_rql_evaluate::stack::{SymbolTable, Variable, callee::Callee};
use reifydb_runtime::context::statement::StatementContext;
use reifydb_testing::{
	engine::{TestEngine, create_test_admin_transaction},
	flow::rows::typed_columns,
};
use reifydb_transaction_api::transaction::Transaction;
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

fn column(result_sets: &[ResultSet], name: &str) -> Value {
	let result_set = result_sets.last().expect("script must emit a result set");
	let (_, _, values) = typed_columns(&result_set.layout, &result_set.rows)
		.into_iter()
		.find(|(column, _, _)| column == name)
		.unwrap_or_else(|| panic!("column {name} missing"));
	values[0].clone()
}

#[test]
fn caught_error_in_nested_call_restores_caller_scope_and_params() {
	// A frame left behind by the error would make $secret read the callee argument 7 or hide $p.
	let t = TestEngine::new();
	let result_sets = t.command_with_params(
		"let $secret = 1; \
		 let $inner = ($v) { no_such_function($v) }; \
		 let $outer = ($secret) { $inner($secret) }; \
		 ASSERT ERROR { $outer(7) }; \
		 MAP { s: $secret, p: $p }",
		params! { p: 5 },
	);
	assert_eq!(column(&result_sets, "s"), Value::Int8(1));
	assert_eq!(column(&result_sets, "p"), Value::Int32(5));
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
	vm.push_call_frame(Arc::from(Vec::new()), kind, Callee::Local(Fragment::None), &Fragment::None).unwrap();
	vm.symbols.truncate_scopes(1);
	vm.control_flow = ControlFlow::Return(Some(Variable::scalar(Value::Int32(7))));
	let Err(error) = vm.finish_call_frame(&services, &mut tx) else {
		panic!("a call whose scope cannot be exited must fail");
	};
	assert!(error.0.message.contains("Cannot exit global scope"), "got: {error:?}");
}
