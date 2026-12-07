// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::LazyLock;

use arrow_buffer::{BooleanBuffer, NullBuffer};
use reifydb_core::value::column::{factory::int16, nulls::with_nulls};
use reifydb_routine_abi::context::FunctionContext;
use reifydb_runtime::context::{RuntimeContext, statement::StatementContext};
use reifydb_value::{
	error::IntoDiagnostic,
	fragment::Fragment,
	value::{column_view::ColumnView, identity::IdentityId, value_type::ValueType},
};

use super::{CoerceMode, coerce_column, promote_all};

fn ctx() -> FunctionContext<'static> {
	static RUNTIME: LazyLock<RuntimeContext> = LazyLock::new(|| RuntimeContext::testing(0, 0));
	static STATEMENT: LazyLock<StatementContext> = LazyLock::new(|| StatementContext {
		time: RUNTIME.clock.now(),
	});
	FunctionContext {
		fragment: Fragment::internal("coerce_test"),
		identity: IdentityId::root(),
		row_count: 0,
		runtime_context: &RUNTIME,
		statement: &STATEMENT,
		input_types: &[],
	}
}

#[test]
fn error_policy_raises_number_out_of_range() {
	let ctx = ctx();
	let data = int16("value", [300]);
	let input = ColumnView::try_from(&data).unwrap();
	let err = coerce_column(&ctx, &input, ValueType::Int8, CoerceMode::Error).unwrap_err();
	assert_eq!(err.into_diagnostic().code, "NUMBER_002");
}

#[test]
fn option_shape_and_nones_are_preserved() {
	let ctx = ctx();
	let inner = int16("value", [1, 2, 3]);
	let data = with_nulls(inner, NullBuffer::new(BooleanBuffer::from(vec![true, false, true]))).unwrap();
	let input = ColumnView::try_from(&data).unwrap();
	let cast = coerce_column(&ctx, &input, ValueType::Int32, CoerceMode::Error).unwrap();
	let view = ColumnView::try_from(&cast).unwrap();
	assert_eq!(view.get_type(), ValueType::Option(Box::new(ValueType::Int32)));
	assert!(view.is_defined(0));
	assert!(!view.is_defined(1));
	assert!(view.is_defined(2));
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
