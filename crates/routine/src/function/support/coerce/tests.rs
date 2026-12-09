// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::LazyLock;

use reifydb_routine_abi::context::FunctionContext;
use reifydb_runtime::context::{RuntimeContext, statement::StatementContext};
use reifydb_value::{
	error::IntoDiagnostic,
	fragment::Fragment,
	value::{Value, identity::IdentityId, value_type::ValueType},
};

use super::promote_all;
use crate::function::math::value::coerce_value;

fn ctx() -> FunctionContext<'static> {
	static RUNTIME: LazyLock<RuntimeContext> = LazyLock::new(|| RuntimeContext::testing(0, 0));
	static STATEMENT: LazyLock<StatementContext> = LazyLock::new(|| StatementContext {
		time: RUNTIME.clock.now(),
	});
	FunctionContext {
		fragment: Fragment::internal("coerce_test"),
		identity: IdentityId::root(),
		runtime_context: &RUNTIME,
		statement: &STATEMENT,
		input_types: &[],
	}
}

#[test]
fn error_policy_raises_number_out_of_range() {
	let ctx = ctx();
	let err = coerce_value(&ctx, &Value::Int16(300), &ValueType::Int8).unwrap_err();
	assert_eq!(err.into_diagnostic().code, "NUMBER_002");
}

#[test]
fn promote_all_folds_canonically() {
	assert_eq!(
		promote_all([ValueType::Int8, ValueType::Int8]),
		ValueType::promote(ValueType::Int8, ValueType::Int8)
	);
	assert_eq!(promote_all([ValueType::Float32, ValueType::Float64]), ValueType::Float64);
	assert_eq!(promote_all(Vec::<ValueType>::new()), ValueType::Float64);
}
