// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::LazyLock;

use reifydb_routine::function::math::sin::Sin;
use reifydb_routine_abi::{
	Function,
	context::FunctionContext,
	error::RoutineError,
	value_call::{call_value, result_type},
};
use reifydb_runtime::context::{RuntimeContext, statement::StatementContext};
use reifydb_value::{
	fragment::Fragment,
	value::{Value, identity::IdentityId, value_type::ValueType},
};

fn ctx(input_types: &[ValueType]) -> FunctionContext<'_> {
	static RUNTIME: LazyLock<RuntimeContext> = LazyLock::new(|| RuntimeContext::testing(0, 0));
	static STATEMENT: LazyLock<StatementContext> = LazyLock::new(|| StatementContext {
		time: RUNTIME.clock.now(),
	});
	FunctionContext {
		fragment: Fragment::internal("math"),
		identity: IdentityId::root(),
		runtime_context: &RUNTIME,
		statement: &STATEMENT,
		input_types,
	}
}

fn call(function: impl Function, args: Vec<Value>) -> Result<Value, RoutineError> {
	let input_types: Vec<ValueType> = args.iter().map(Value::get_type).collect();
	let declared = result_type(&function, &input_types);
	call_value(&function, &mut ctx(&input_types), &args, None, &declared)
}

fn raw_float64(value: f64) -> Value {
	// The value constructor turns a -0.0 into 0.0, so the input can no longer reach the routine as -0.0.
	Value::float64(value)
}

fn f64_bits(value: &Value) -> u64 {
	match value {
		Value::Float64(v) => v.value().to_bits(),
		other => panic!("expected a Float64 value, got {other:?}"),
	}
}

#[test]
fn sin_of_negative_zero_gives_positive_zero() {
	// IEEE sin keeps the sign of -0.0, so the routine output must canonicalize or compare splits zero.
	let out = call(Sin::new(), vec![raw_float64(-0.0)]).unwrap();
	assert!(!matches!(out, Value::None { .. }));
	assert_eq!(f64_bits(&out), 0.0f64.to_bits());
}
