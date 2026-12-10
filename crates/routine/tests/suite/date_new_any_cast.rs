// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::LazyLock;

use reifydb_routine::function::date::new::DateNew;
use reifydb_routine_abi::{
	Routine,
	context::FunctionContext,
	value_call::{call_value, result_type},
};
use reifydb_runtime::context::{RuntimeContext, statement::StatementContext};
use reifydb_value::{
	fragment::Fragment,
	value::{Value, identity::IdentityId, value_type::type_spec::TypeSpec},
};

fn spec_of(value: &Value) -> TypeSpec {
	TypeSpec {
		value_type: value.get_type(),
		optional: value.is_none(),
	}
}

fn ctx(input_types: &[TypeSpec]) -> FunctionContext<'_> {
	static RUNTIME: LazyLock<RuntimeContext> = LazyLock::new(|| RuntimeContext::testing(0, 0));
	static STATEMENT: LazyLock<StatementContext> = LazyLock::new(|| StatementContext {
		time: RUNTIME.clock.now(),
	});
	FunctionContext {
		fragment: Fragment::internal("date::new"),
		identity: IdentityId::root(),
		runtime_context: &RUNTIME,
		statement: &STATEMENT,
		input_types,
	}
}

fn both(args: &[Value]) -> Result<Value, String> {
	let routine = DateNew::new();
	let specs: Vec<TypeSpec> = args.iter().map(spec_of).collect();
	let declared = result_type(&routine, &specs);
	let per_call = call_value(&routine, &mut ctx(&specs), args, None, &declared)
		.map_err(|error| format!("{error:?}"));
	let per_value = routine.execute(&mut ctx(&specs), args).map_err(|error| format!("{error:?}"));
	assert_eq!(per_value, per_call, "date::new differs between the two forms for {args:?}");
	per_value
}

#[test]
fn any_arguments_cast_with_the_column_errors() {
	// An Any value cast per value must raise the same error as the column cast, else rows from Any columns change.
	let wide = Value::Any(Box::new(Value::Int64(i64::MAX)));
	assert!(both(&[wide, Value::Int32(2), Value::Int32(29)]).is_err());
	let unsigned = Value::Any(Box::new(Value::Uint8(12)));
	assert!(both(&[Value::Int32(2024), unsigned, Value::Int32(31)]).is_ok());
	let text = Value::Any(Box::new(Value::Utf8("x".to_string())));
	let _ = both(&[Value::Int32(2024), Value::Int32(2), text]);
	let all_any: Vec<Value> =
		[2024, 2, 29].into_iter().map(|part| Value::Any(Box::new(Value::Int16(part)))).collect();
	assert!(both(&all_any).is_ok());
}
