// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#![cfg(feature = "wasm")]

use reifydb_extension::{function::extern_wasm::ExternWasmScalarFunction, loader::extern_wasm::ExternWasmModule};
use reifydb_routine_abi::{Routine, context::FunctionContext, error::RoutineError};
use reifydb_runtime::context::{RuntimeContext, statement::StatementContext};
use reifydb_value::{
	fragment::Fragment,
	value::{
		Value,
		digest::Digest,
		identity::IdentityId,
		value_type::{scalar::ScalarType, type_spec::TypeSpec},
	},
};

const NO_BIND_WAT: &str = r#"
(module
  (memory (export "memory") 1)
  (func (export "alloc") (param i32) (result i32) (i32.const 1024))
  (func (export "dealloc") (param i32) (param i32)))
"#;

fn no_bind_module() -> ExternWasmModule {
	let bytes = wat::parse_str(NO_BIND_WAT).expect("no-bind module must parse");
	ExternWasmModule::load(&bytes, "WASM test 'f'").expect("no-bind module must load")
}

fn digest_value() -> Value {
	let mut digest = Digest::new(ScalarType::Float64, 10_000).unwrap();
	for value in [1.0, 2.0, 3.0] {
		digest.add_value(&Value::float64(value)).unwrap();
	}
	Value::Digest(Box::new(digest))
}

#[test]
fn wasm_scalar_function_given_a_digest_argument_reports_extern_001_before_loading_the_module() {
	// The module has no bind export, so an argument check that ran after instancing would fail on bind instead.
	let function = ExternWasmScalarFunction::new("f", no_bind_module());
	let runtime_context = RuntimeContext::testing(0, 0);
	let statement = StatementContext {
		time: runtime_context.clock.now(),
	};
	let input_types = [TypeSpec::bare(digest_value().get_type())];
	let mut ctx = FunctionContext {
		fragment: Fragment::internal("f"),
		identity: IdentityId::default(),
		runtime_context: &runtime_context,
		statement: &statement,
		input_types: &input_types,
	};

	let Err(err) = function.execute(&mut ctx, &[digest_value()]) else {
		panic!("a digest argument to a wasm function must fail");
	};

	let RoutineError::FunctionExecutionFailed {
		reason,
		..
	} = err
	else {
		panic!("expected the argument check to fail the function, got: {err:?}");
	};
	assert!(
		reason.contains(&format!("{:?}", digest_value().get_type())),
		"the message must name the digest type, got: {reason}"
	);
	assert!(reason.contains("cannot be passed to a WASM function"), "got: {reason}");
}
