// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::{Arc, LazyLock};

use arrow_array::ArrayRef;
use arrow_schema::FieldRef;
use reifydb_codec::row::view::RowSlot;
use reifydb_core::value::column::builder::ColumnBuilder;
use reifydb_routine_abi::{
	Arity, Function, FunctionKind, Prepared, Routine, RoutineInfo, broadcast::row_of, context::FunctionContext,
	error::RoutineError,
};
use reifydb_runtime::context::{RuntimeContext, statement::StatementContext};
use reifydb_value::{
	fragment::Fragment,
	value::{Value, column_view::ColumnView, identity::IdentityId, value_type::ValueType},
};

fn int32_column(name: &str, values: &[Value]) -> (FieldRef, ArrayRef) {
	let mut builder = ColumnBuilder::with_capacity(ValueType::Option(Box::new(ValueType::Int32)), values.len());
	for value in values {
		builder.push_value(value.clone());
	}
	builder.finish(name)
}

fn doubled(
	ctx: &FunctionContext<'_>,
	args: &[(FieldRef, ArrayRef)],
	add: i32,
) -> Result<(FieldRef, ArrayRef), RoutineError> {
	let view = ColumnView::try_from(&args[0])?;
	let mut builder = ColumnBuilder::with_capacity(ValueType::Int32, ctx.row_count);
	for row in 0..ctx.row_count {
		let value = match view.get_value(row_of(view.len(), row)) {
			Value::Int32(value) => value,
			_ => 0,
		};
		if value < 0 {
			return Err(RoutineError::FunctionExecutionFailed {
				function: ctx.fragment.clone(),
				reason: "negative".to_string(),
			});
		}
		builder.push_value(Value::Int32(value * 2 + add));
	}
	Ok(builder.finish("doubled"))
}

struct Doubler {
	info: RoutineInfo,
}

impl<'a> Routine<FunctionContext<'a>> for Doubler {
	fn info(&self) -> &RoutineInfo {
		&self.info
	}

	fn return_type(&self, _input_types: &[ValueType]) -> ValueType {
		ValueType::Int32
	}

	fn execute(
		&self,
		ctx: &mut FunctionContext<'a>,
		args: &[(FieldRef, ArrayRef)],
	) -> Result<(FieldRef, ArrayRef), RoutineError> {
		doubled(ctx, args, 0)
	}
}

impl Function for Doubler {
	fn kinds(&self) -> &[FunctionKind] {
		&[FunctionKind::Scalar]
	}

	fn arity(&self) -> Arity {
		Arity::Exact(1)
	}

	fn prepare(
		&self,
		_ctx: &mut FunctionContext<'_>,
		constants: &[Option<&(FieldRef, ArrayRef)>],
	) -> Result<Option<Prepared>, RoutineError> {
		let Some(constant) = constants.get(1).copied().flatten() else {
			return Ok(None);
		};
		let Value::Int32(add) = ColumnView::try_from(constant)?.get_value(0) else {
			return Ok(None);
		};
		let prepared: Prepared = Arc::new(add);
		Ok(Some(prepared))
	}

	fn execute_prepared(
		&self,
		ctx: &mut FunctionContext<'_>,
		args: &[(FieldRef, ArrayRef)],
		prepared: Option<&Prepared>,
	) -> Result<(FieldRef, ArrayRef), RoutineError> {
		match prepared.and_then(|prepared| prepared.downcast_ref::<i32>()) {
			Some(add) => doubled(ctx, args, *add),
			None => self.call(ctx, args),
		}
	}
}

struct Ported {
	info: RoutineInfo,
}

impl<'a> Routine<FunctionContext<'a>> for Ported {
	fn info(&self) -> &RoutineInfo {
		&self.info
	}

	fn return_type(&self, _input_types: &[ValueType]) -> ValueType {
		ValueType::Int32
	}

	fn execute(
		&self,
		ctx: &mut FunctionContext<'a>,
		args: &[(FieldRef, ArrayRef)],
	) -> Result<(FieldRef, ArrayRef), RoutineError> {
		doubled(ctx, args, 0)
	}

	fn execute_value(&self, _ctx: &mut FunctionContext<'a>, _args: &[Value]) -> Result<Value, RoutineError> {
		Ok(Value::Int32(99))
	}
}

impl Function for Ported {
	fn kinds(&self) -> &[FunctionKind] {
		&[FunctionKind::Scalar]
	}

	fn arity(&self) -> Arity {
		Arity::Exact(1)
	}
}

struct Three {
	info: RoutineInfo,
}

impl<'a> Routine<FunctionContext<'a>> for Three {
	fn info(&self) -> &RoutineInfo {
		&self.info
	}

	fn return_type(&self, _input_types: &[ValueType]) -> ValueType {
		ValueType::Int32
	}

	fn execute(
		&self,
		_ctx: &mut FunctionContext<'a>,
		args: &[(FieldRef, ArrayRef)],
	) -> Result<(FieldRef, ArrayRef), RoutineError> {
		let Value::Int32(start) = ColumnView::try_from(&args[0])?.get_value(0) else {
			panic!("the generator takes an Int32 start");
		};
		Ok(int32_column("value", &[Value::Int32(start), Value::Int32(start + 1), Value::Int32(start + 2)]))
	}
}

impl Function for Three {
	fn kinds(&self) -> &[FunctionKind] {
		&[FunctionKind::Generator]
	}

	fn arity(&self) -> Arity {
		Arity::Exact(1)
	}
}

struct Untyped {
	info: RoutineInfo,
}

impl<'a> Routine<FunctionContext<'a>> for Untyped {
	fn info(&self) -> &RoutineInfo {
		&self.info
	}

	fn return_type(&self, _input_types: &[ValueType]) -> ValueType {
		ValueType::Bool
	}

	fn propagates_options(&self) -> bool {
		false
	}

	fn execute(
		&self,
		_ctx: &mut FunctionContext<'a>,
		args: &[(FieldRef, ArrayRef)],
	) -> Result<(FieldRef, ArrayRef), RoutineError> {
		let mut builder = ColumnBuilder::with_capacity(ValueType::Bool, 1);
		builder.push_value(Value::Bool(ColumnView::try_from(&args[0])?.is_untyped_none()));
		Ok(builder.finish("untyped"))
	}
}

fn context(runtime: &RuntimeContext, row_count: usize) -> FunctionContext<'_> {
	static STATEMENT: LazyLock<StatementContext> = LazyLock::new(|| StatementContext {
		time: RuntimeContext::testing(0, 0).clock.now(),
	});
	FunctionContext {
		fragment: Fragment::internal("bridged"),
		identity: IdentityId::root(),
		row_count,
		runtime_context: runtime,
		statement: &STATEMENT,
		input_types: &[],
	}
}

fn doubler() -> Doubler {
	Doubler {
		info: RoutineInfo::new("doubler"),
	}
}

#[test]
fn a_defined_value_answers_row_zero_of_a_one_row_column_call() {
	// The column form must run on exactly one row whatever the caller's row count is, and that count must stay.
	let runtime = RuntimeContext::testing(0, 0);
	let mut ctx = context(&runtime, 7);
	let answered = doubler().execute_value(&mut ctx, &[Value::Int32(4)]).expect("the call succeeds");
	assert_eq!(answered, Value::Int32(8));
	assert_eq!(ctx.row_count, 7, "the caller's row count must be restored");
}

#[test]
fn a_typed_none_argument_answers_the_none_the_column_call_answers() {
	// A propagating routine must never run on the placeholder under a none, exactly as the column call.
	let runtime = RuntimeContext::testing(0, 0);
	let mut ctx = context(&runtime, 1);
	let none = Value::none_of(ValueType::Int32);
	let column = doubler().call(&mut ctx, &[int32_column("arg", &[none.clone()])]).expect("the call succeeds");
	let expected = ColumnView::try_from(&column).expect("a readable column").get_value(0);
	let answered = doubler().execute_value(&mut ctx, &[none]).expect("the call succeeds");
	assert_eq!(answered, Value::none_of(ValueType::Int32), "a none of the declared type, never Int32(0)");
	assert_eq!(answered, expected);
}

#[test]
fn an_untyped_none_argument_answers_a_none_of_the_declared_type() {
	// An untyped none must still end as a none of the routine's declared type, never an untyped one.
	let runtime = RuntimeContext::testing(0, 0);
	let mut ctx = context(&runtime, 1);
	let answered = doubler().execute_value(&mut ctx, &[Value::none()]).expect("the call succeeds");
	assert_eq!(answered, Value::none_of(ValueType::Int32));
}

#[test]
fn an_error_of_the_column_form_is_the_error_of_the_value_form() {
	// The routine's own error must reach the caller unchanged, never a default value.
	let runtime = RuntimeContext::testing(0, 0);
	let mut ctx = context(&runtime, 1);
	let error = doubler().execute_value(&mut ctx, &[Value::Int32(-1)]).expect_err("a negative input is refused");
	let RoutineError::FunctionExecutionFailed {
		function,
		reason,
	} = error
	else {
		panic!("the error variant must be the one the column form raised, got {error:?}");
	};
	assert_eq!(function.text(), "bridged");
	assert_eq!(reason, "negative");
}

#[test]
fn prepared_state_from_values_reaches_the_column_override() {
	// A constant must reach the column prepare at its own position, and its state must reach the column override.
	let runtime = RuntimeContext::testing(0, 0);
	let mut ctx = context(&runtime, 5);
	let routine = doubler();
	let add = Value::Int32(5);
	let prepared = routine.prepare_value(&mut ctx, &[None, Some(&add)]).expect("prepare succeeds");
	assert!(prepared.is_some(), "the constant at position 1 must be seen at position 1");
	let answered = routine
		.execute_prepared_value(&mut ctx, &[Value::Int32(1)], prepared.as_ref())
		.expect("the call succeeds");
	assert_eq!(answered, Value::Int32(7), "1 * 2 + 5 is only answered by the prepared override");
	assert_eq!(ctx.row_count, 5, "the caller's row count must be restored");
	let unprepared = routine.prepare_value(&mut ctx, &[Some(&add), None]).expect("prepare succeeds");
	assert!(unprepared.is_none(), "a constant at position 0 must not be taken for position 1");
}

#[test]
fn without_prepared_state_the_prepared_call_runs_the_value_form() {
	// A ported routine must be reached through the prepared entry, otherwise callers keep running column code.
	let runtime = RuntimeContext::testing(0, 0);
	let mut ctx = context(&runtime, 1);
	let ported = Ported {
		info: RoutineInfo::new("ported"),
	};
	let answered = ported.execute_prepared_value(&mut ctx, &[Value::Int32(1)], None).expect("the call succeeds");
	assert_eq!(answered, Value::Int32(99));
	let bridged = doubler().execute_prepared_value(&mut ctx, &[Value::Int32(1)], None).expect("the call succeeds");
	assert_eq!(bridged, Value::Int32(2));
}

#[test]
fn generate_answers_one_row_per_row_of_the_column_form_in_order() {
	// Every row of the generated column must become exactly one row, in the column's order.
	let runtime = RuntimeContext::testing(0, 0);
	let mut ctx = context(&runtime, 4);
	let three = Three {
		info: RoutineInfo::new("three"),
	};
	let rows = three.generate(&mut ctx, &[Value::Int32(10)]).expect("the call succeeds");
	let values: Vec<Value> = rows.iter().map(|row| row.value(RowSlot::Overlay(0))).collect();
	assert_eq!(values, vec![Value::Int32(10), Value::Int32(11), Value::Int32(12)]);
	assert_eq!(ctx.row_count, 4, "the caller's row count must be restored");
}

#[test]
fn a_scalar_value_call_on_a_row_changing_routine_is_an_error() {
	// One value in must give one value out; a column of three rows must never be cut to its first row.
	let runtime = RuntimeContext::testing(0, 0);
	let mut ctx = context(&runtime, 1);
	let three = Three {
		info: RoutineInfo::new("three"),
	};
	let error = three.execute_value(&mut ctx, &[Value::Int32(10)]).expect_err("three rows are refused");
	assert!(matches!(error, RoutineError::FunctionExecutionFailed { .. }), "got {error:?}");
}

#[test]
fn the_declared_output_is_one_column_named_after_the_call_and_typed_by_the_routine() {
	// The column must take the call's own text and the routine's declared type, never a fixed name or type.
	let three = Three {
		info: RoutineInfo::new("three"),
	};
	let plain = three.generate_output(&Fragment::internal("three(1)"), &[(ValueType::Int32, false)]);
	assert_eq!(plain, vec![("three(1)".to_string(), ValueType::Int32)]);
	let optional = three.generate_output(&Fragment::internal("other(x)"), &[(ValueType::Int32, true)]);
	assert_eq!(optional, vec![("other(x)".to_string(), ValueType::Option(Box::new(ValueType::Int32)))]);
}

#[test]
fn a_routine_that_reads_nones_itself_sees_an_untyped_none_as_an_untyped_column() {
	// An untyped none must stay untyped on its way in, and a typed none must keep its type.
	let runtime = RuntimeContext::testing(0, 0);
	let mut ctx = context(&runtime, 1);
	let untyped = Untyped {
		info: RoutineInfo::new("untyped"),
	};
	assert_eq!(untyped.execute_value(&mut ctx, &[Value::none()]).expect("the call succeeds"), Value::Bool(true));
	let typed = Value::none_of(ValueType::Int32);
	assert_eq!(untyped.execute_value(&mut ctx, &[typed]).expect("the call succeeds"), Value::Bool(false));
}
