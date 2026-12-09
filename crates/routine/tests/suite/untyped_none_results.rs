// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::LazyLock;

use reifydb_routine::function::math::{add::basic::Add, clamp::Clamp, power::Power};
use reifydb_routine_abi::{
	Function,
	context::FunctionContext,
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

fn call(function: impl Function, rows: usize, arity: usize) -> Vec<Value> {
	let args = vec![Value::none(); arity];
	let input_types: Vec<ValueType> = args.iter().map(Value::get_type).collect();
	let declared = result_type(&function, &input_types);
	(0..rows).map(|_| call_value(&function, &mut ctx(&input_types), &args, None, &declared).unwrap()).collect()
}

#[test]
fn math_on_only_untyped_nones_answers_a_none_column() {
	// Otherwise the answer is an any column of nones that a typed branch beside it can not merge with.
	let cases = [
		("add", call(Add::new(), 2, 2)),
		("power", call(Power::new(), 2, 2)),
		("clamp", call(Clamp::new(), 2, 3)),
	];

	let wrong: Vec<String> = cases
		.iter()
		.filter(|(_, result)| {
			!result.iter().all(|value| matches!(value, Value::None { .. })) || result.len() != 2
		})
		.map(|(name, result)| format!("{name}: {result:?} of {} rows", result.len()))
		.collect();
	assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}
