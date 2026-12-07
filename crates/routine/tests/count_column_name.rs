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
		row_count: 0,
		runtime_context: &RUNTIME,
		statement: &STATEMENT,
		input_types: &[],
	}
}

#[test]
fn the_column_form_counts_and_retracts_defined_values_whatever_the_column_is_called() {
	// A column named dummy must not make the column form count or retract its none rows.
	let mut builder = ColumnBuilder::with_capacity(ValueType::Option(Box::new(ValueType::Int32)), 3);
	for value in [Value::Int32(1), Value::none_of(ValueType::Int32), Value::Int32(3)] {
		builder.push_value(value);
	}
	let dummy = builder.finish("dummy");
	let groups = vec![(GroupId(0), vec![0, 1, 2])];
	let mut accumulator = Count::new().accumulator(&mut ctx(), &[]).unwrap().expect("count is an aggregate");

	accumulator.update(std::slice::from_ref(&dummy), &groups).unwrap();
	accumulator.update(std::slice::from_ref(&dummy), &groups).unwrap();
	accumulator.retract(std::slice::from_ref(&dummy), &groups).unwrap();
	let (keys, column) = accumulator.finalize().unwrap();

	assert_eq!(keys, vec![GroupId(0)]);
	assert_eq!(ColumnView::try_from(&column).unwrap().get_value(0), Value::Int64(2));
}
