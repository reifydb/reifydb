// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::LazyLock;

use arrow_array::ArrayRef;
use arrow_schema::FieldRef;
use reifydb_core::value::column::builder::ColumnBuilder;
use reifydb_routine::function::date::new::DateNew;
use reifydb_routine_abi::{Routine, context::FunctionContext};
use reifydb_runtime::context::{RuntimeContext, statement::StatementContext};
use reifydb_value::{
	fragment::Fragment,
	value::{Value, column_view::ColumnView, identity::IdentityId},
};

fn ctx() -> FunctionContext<'static> {
	static RUNTIME: LazyLock<RuntimeContext> = LazyLock::new(|| RuntimeContext::testing(0, 0));
	static STATEMENT: LazyLock<StatementContext> = LazyLock::new(|| StatementContext {
		time: RUNTIME.clock.now(),
	});
	FunctionContext {
		fragment: Fragment::internal("date::new"),
		identity: IdentityId::root(),
		row_count: 1,
		runtime_context: &RUNTIME,
		statement: &STATEMENT,
		input_types: &[],
	}
}

fn column(index: usize, value: &Value) -> (FieldRef, ArrayRef) {
	let mut builder = ColumnBuilder::with_capacity(value.get_type(), 1);
	builder.push_value(value.clone());
	builder.finish(&format!("arg{index}"))
}

fn both(args: &[Value]) -> Result<Value, String> {
	let routine = DateNew::new();
	let columns: Vec<(FieldRef, ArrayRef)> =
		args.iter().enumerate().map(|(index, value)| column(index, value)).collect();
	let per_column = routine
		.call(&mut ctx(), &columns)
		.map(|result| ColumnView::try_from(&result).unwrap().get_value(0))
		.map_err(|error| format!("{error:?}"));
	let per_value = routine.execute_value(&mut ctx(), args).map_err(|error| format!("{error:?}"));
	assert_eq!(per_value, per_column, "date::new differs between the two forms for {args:?}");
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
