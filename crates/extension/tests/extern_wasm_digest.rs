// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#![cfg(feature = "wasm")]

use reifydb_extension::function::extern_wasm::ExternWasmScalarFunction;
use reifydb_routine_abi::{Routine, context::FunctionContext, error::RoutineError};
use reifydb_runtime::context::{RuntimeContext, statement::StatementContext};
use reifydb_value::{
	error::Diagnostic,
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

fn assert_extern_001(diagnostic: &Diagnostic) {
	assert_eq!(diagnostic.code, "EXTERN_001", "got: {diagnostic:?}");
	assert!(
		diagnostic.message.contains(&digest_value().get_type().to_string()),
		"the message must name the digest type, got: {}",
		diagnostic.message
	);
}

#[test]
fn wasm_scalar_function_given_a_digest_argument_reports_extern_001_before_loading_the_module() {
	// A function error that is not wrapped would lose the code and read as a module load failure.
	let function = ExternWasmScalarFunction::new("f", Vec::new());
	let runtime_context = RuntimeContext::testing(0, 0);
	let statement = StatementContext {
		time: runtime_context.clock.now(),
	};
	let mut ctx = FunctionContext {
		fragment: Fragment::internal("f"),
		identity: IdentityId::default(),
		runtime_context: &runtime_context,
		statement: &statement,
		input_types: &[],
	};

	let Err(err) = function.execute(&mut ctx, &[digest_value()]) else {
		panic!("a digest argument to a wasm function must fail");
	};

	let RoutineError::Wrapped(inner) = err else {
		panic!("expected the marshal error to be wrapped, got: {err:?}");
	};
	assert_extern_001(&inner.diagnostic());
}
