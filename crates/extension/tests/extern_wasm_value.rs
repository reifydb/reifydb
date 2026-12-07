// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#![cfg(feature = "wasm")]

use reifydb_extension::function::extern_wasm::ExternWasmScalarFunction;
use reifydb_routine_abi::{Routine, context::FunctionContext, error::RoutineError};
use reifydb_runtime::context::{RuntimeContext, statement::StatementContext};
use reifydb_value::{
	fragment::Fragment,
	value::{Value, digest::Digest, identity::IdentityId, value_type::ValueType},
};

fn digest_value() -> Value {
	let mut digest = Digest::new(ValueType::Float64, 10_000).unwrap();
	for value in [1.0, 2.0, 3.0] {
		digest.add_value(&Value::float64(value)).unwrap();
	}
	Value::Digest(Box::new(digest))
}

#[test]
fn wasm_scalar_value_form_marshals_one_row_and_restores_the_row_count() {
	// The value must reach the column marshal check, and the batch row count must survive the one row call.
	let function = ExternWasmScalarFunction::new("f", Vec::new());
	let runtime_context = RuntimeContext::testing(0, 0);
	let statement = StatementContext {
		time: runtime_context.clock.now(),
	};
	let mut ctx = FunctionContext {
		fragment: Fragment::internal("f"),
		identity: IdentityId::default(),
		row_count: 7,
		runtime_context: &runtime_context,
		statement: &statement,
		input_types: &[],
	};

	let Err(err) = function.execute_value(&mut ctx, &[digest_value()]) else {
		panic!("a digest argument to a wasm function must fail");
	};

	assert_eq!(ctx.row_count, 7);
	let RoutineError::Wrapped(inner) = err else {
		panic!("expected the marshal error to be wrapped, got: {err:?}");
	};
	let diagnostic = inner.diagnostic();
	assert_eq!(diagnostic.code, "EXTERN_001", "got: {diagnostic:?}");
}
