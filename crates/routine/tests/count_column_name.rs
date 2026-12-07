// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::LazyLock;

use reifydb_core::value::column::{builder::ColumnBuilder, view::group_by::GroupId};
use reifydb_routine::function::math::count::Count;
use reifydb_routine_abi::{Function, context::FunctionContext};
use reifydb_runtime::context::{RuntimeContext, statement::StatementContext};
use reifydb_value::{
	fragment::Fragment,
	value::{Value, column_view::ColumnView, identity::IdentityId, value_type::ValueType},
};

fn ctx() -> FunctionContext<'static> {
	static RUNTIME: LazyLock<RuntimeContext> = LazyLock::new(|| RuntimeContext::testing(0, 0));
	static STATEMENT: LazyLock<StatementContext> = LazyLock::new(|| StatementContext {
		time: RUNTIME.clock.now(),
	});
	FunctionContext {
		fragment: Fragment::internal("call"),
		identity: IdentityId::root(),
		runtime_context: &RUNTIME,
		statement: &STATEMENT,
		input_types: &[],
	}
}

#[test]
fn the_column_form_counts_and_retracts_defined_values_whatever_the_column_is_called() {
	// A column named dummy must not make count count its none rows.
	let mut builder = ColumnBuilder::with_capacity(ValueType::Option(Box::new(ValueType::Int32)), 3);
	for value in [Value::Int32(1), Value::none_of(ValueType::Int32), Value::Int32(3)] {
		builder.push_value(value);
	}
	let dummy = builder.finish("dummy");
	let view = ColumnView::try_from(&dummy).unwrap();
	let mut accumulator = Count::new().accumulator(&mut ctx(), &[]).unwrap().expect("count is an aggregate");

	for row in 0..3 {
		accumulator.update(GroupId(0), &[view.get_value(row)]).unwrap();
	}
	let (_, groups) = accumulator.finalize().unwrap();

	assert_eq!(groups, vec![(GroupId(0), Value::Int64(2))]);
}
