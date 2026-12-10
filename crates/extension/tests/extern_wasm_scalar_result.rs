// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#![cfg(feature = "wasm")]

use postcard::to_allocvec;
use reifydb_extension::{function::extern_wasm::ExternWasmScalarFunction, loader::extern_wasm::ExternWasmModule};
use reifydb_routine_abi::{Routine, context::FunctionContext, error::RoutineError};
use reifydb_runtime::context::{RuntimeContext, statement::StatementContext};
use reifydb_value::{
	fragment::Fragment,
	value::{
		Value,
		identity::IdentityId,
		uuid::{Uuid4, Uuid7},
		value_type::{ValueType, type_spec::TypeSpec},
	},
};
use uuid::Uuid;

fn versioned(fill: u8, version: u8) -> Uuid {
	// Version nibble in byte 6 and variant bits in byte 8, otherwise the bytes are not a valid uuid.
	let mut bytes = [fill; 16];
	bytes[6] = (version << 4) | (fill & 0x0f);
	bytes[8] = 0x80 | (fill & 0x3f);
	Uuid::from_bytes(bytes)
}

fn returning_module(result: &Value) -> ExternWasmModule {
	let payload = to_allocvec(result).expect("the result must encode");
	let mut framed = (payload.len() as u32).to_le_bytes().to_vec();
	framed.extend_from_slice(&payload);
	let data: String = framed.iter().map(|byte| format!("\\{byte:02x}")).collect();
	let wat = format!(r#"
(module
  (memory (export "memory") 1)
  (global $heap (mut i32) (i32.const 1024))
  (data (i32.const 16) "{data}")
  (func (export "alloc") (param $size i32) (result i32)
    (local $ptr i32)
    (local.set $ptr (global.get $heap))
    (global.set $heap (i32.add (global.get $heap) (local.get $size)))
    (local.get $ptr))
  (func (export "dealloc") (param i32) (param i32))
  (func (export "bind") (param i32) (param i32) (result i32) (i32.const 0))
  (func (export "scalar") (param i32) (param i32) (result i32) (i32.const 16)))
"#);
	let bytes = wat::parse_str(&wat).expect("returning module must parse");
	ExternWasmModule::load(&bytes, "WASM test 'f'").expect("returning module must load")
}

fn scalar_result(result: Value) -> Result<Value, RoutineError> {
	let function = ExternWasmScalarFunction::new("f", returning_module(&result));
	let runtime_context = RuntimeContext::testing(0, 0);
	let statement = StatementContext {
		time: runtime_context.clock.now(),
	};
	let input_types = [TypeSpec::bare(ValueType::Int32)];
	let mut ctx = FunctionContext {
		fragment: Fragment::internal("f"),
		identity: IdentityId::default(),
		runtime_context: &runtime_context,
		statement: &statement,
		input_types: &input_types,
	};
	function.execute(&mut ctx, &[Value::Int32(1)])
}

fn refusal(result: Value) -> String {
	match scalar_result(result) {
		Ok(value) => panic!("the guest result must be refused, got: {value:?}"),
		Err(RoutineError::FunctionExecutionFailed {
			function,
			reason,
		}) => {
			assert_eq!(function.text(), "f");
			reason
		}
		Err(err) => panic!("the refusal must fail the function, got: {err:?}"),
	}
}

fn accepted(result: Value) -> Value {
	scalar_result(result).unwrap_or_else(|err| panic!("the guest result must be accepted, got: {err:?}"))
}

#[test]
fn wasm_scalar_function_wraps_a_defined_guest_result_as_any() {
	// The declared return type is any, so a bare defined value must come back wrapped, otherwise the cell type
	// lies.
	assert_eq!(accepted(Value::Int32(7)), Value::Any(Box::new(Value::Int32(7))));
	assert_eq!(accepted(Value::utf8("guest")), Value::Any(Box::new(Value::utf8("guest"))));
}

#[test]
fn wasm_scalar_function_keeps_a_none_guest_result_as_none() {
	// A none result must stay none with its inner type, never become any holding none.
	assert_eq!(accepted(Value::none_of(ValueType::Int32)), Value::none_of(ValueType::Int32));
}

#[test]
fn wasm_scalar_function_never_double_wraps_an_any_guest_result() {
	// A guest result that is already any must pass through as is, otherwise readers see any inside any.
	let already_any = Value::Any(Box::new(Value::Int32(7)));
	assert_eq!(accepted(already_any.clone()), already_any);
}

#[test]
fn a_wasm_scalar_result_uuid7_of_another_version_is_refused() {
	// Otherwise a guest function hands the query a uuid7 that is not a uuid v7.
	let reason = refusal(Value::Uuid7(Uuid7(versioned(40, 4))));
	assert_eq!(reason, "guest uuid7 is a uuid v4, not a uuid v7");
}

#[test]
fn a_wasm_scalar_result_uuid4_of_another_version_is_refused() {
	// Otherwise a guest function hands the query a uuid4 that is not a uuid v4.
	let reason = refusal(Value::Uuid4(Uuid4(versioned(20, 7))));
	assert_eq!(reason, "guest uuid4 is a uuid v7, not a uuid v4");
}

#[test]
fn a_wasm_scalar_result_identity_id_of_another_version_is_refused_by_name() {
	// Otherwise a guest identity id that is not a uuid v7 fails with a vague decode error instead of naming the
	// version.
	let reason = refusal(Value::IdentityId(IdentityId(Uuid7(versioned(50, 4)))));
	assert_eq!(reason, "guest identity id is a uuid v4, not a uuid v7");
}

#[test]
fn a_wasm_scalar_result_of_the_right_uuid_version_comes_back_unchanged() {
	// A version check that refuses valid values would break every uuid returning function.
	for value in [
		Value::Uuid7(Uuid7(versioned(30, 7))),
		Value::Uuid4(Uuid4(versioned(10, 4))),
		Value::IdentityId(IdentityId(Uuid7(versioned(1, 7)))),
	] {
		assert_eq!(accepted(value.clone()), Value::Any(Box::new(value)));
	}
}

#[test]
fn a_wasm_scalar_result_of_none_is_never_version_checked() {
	// A none result carries no uuid, so the check must never refuse it.
	for value_type in [ValueType::Uuid7, ValueType::Uuid4, ValueType::IdentityId] {
		let back = accepted(Value::none_of(value_type.clone()));
		assert!(matches!(back, Value::None { .. }), "{value_type:?} gave {back:?}");
	}
}
