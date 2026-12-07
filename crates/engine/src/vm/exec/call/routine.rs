// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use arrow_array::{Array, ArrayRef};
use arrow_schema::FieldRef;
use reifydb_core::value::{batch::batch, column::builder::ColumnBuilder};
use reifydb_evaluate::stack::Variable;
use reifydb_routine_abi::{
	Function as RoutineFunction, Procedure as RoutineProcedure, context::FunctionContext as RoutineFunctionContext,
};
use reifydb_value::{
	error::ValueError,
	fragment::Fragment,
	params::Params,
	value::{Value, column_view::ColumnView, system_columns::user_columns},
};

use crate::{
	error::EngineError,
	vm::{
		callable::{CallSite, ProcedureCall, invoke_procedure_routine},
		exec::call::{CallContext, return_column::assign_row_numbers_if_absent},
		vm::Vm,
	},
};

impl<'a> Vm<'a> {
	#[inline]
	pub(crate) fn call_procedure_routine(
		&mut self,
		ctx: CallContext<'_, '_>,
		routine: Arc<dyn RoutineProcedure>,
		args: Vec<Value>,
		name: &Fragment,
		func_name: &str,
	) -> Result<(), ValueError> {
		let call_params = Params::Ordinal(Arc::new(args));
		let attach_metadata = routine.attaches_row_metadata();
		let columns = invoke_procedure_routine(
			ctx.services,
			&self.symbols,
			ctx.tx,
			self.identity,
			ProcedureCall {
				routine: &routine,
				fragment: name,
				target: func_name,
				params: &call_params,
			},
			CallSite::Named,
		)?;
		let columns = if attach_metadata {
			assign_row_numbers_if_absent(columns)?
		} else {
			columns
		};

		if func_name == "identity::inject"
			&& let Some((field, array)) = user_columns(&columns).next()
			&& let Value::IdentityId(id) = ColumnView::try_from((array, field.as_ref()))?.get_value(0)
		{
			let swapped = ctx.tx.context().with_current(id);
			ctx.tx.set_context(swapped);
		}

		self.stack.push(Variable::columns(columns));
		Ok(())
	}

	#[inline]
	pub(crate) fn call_generator_function(
		&mut self,
		ctx: CallContext<'_, '_>,
		generator: Arc<dyn RoutineFunction>,
		args: Vec<Value>,
		name: &Fragment,
	) -> Result<(), ValueError> {
		generator.arity().check(name, args.len())?;
		let arg_columns: Vec<(FieldRef, ArrayRef)> = args
			.into_iter()
			.enumerate()
			.map(|(i, v)| {
				let mut data = ColumnBuilder::with_capacity(v.get_type(), 1);
				data.push_value(v);
				data.finish(&format!("arg{}", i))
			})
			.collect();
		let identity = self.identity;
		let mut fn_ctx = RoutineFunctionContext {
			fragment: name.clone(),
			identity,
			row_count: arg_columns.first().map_or(0, |c| c.1.len()),
			runtime_context: &ctx.services.runtime_context,
			input_types: &[],
		};
		let column =
			generator.call(&mut fn_ctx, &arg_columns).map_err(|e| e.with_context(name.clone(), false))?;
		self.stack.push(Variable::columns(batch(vec![column])?));
		Ok(())
	}

	#[inline]
	pub(crate) fn call_plain_function(
		&mut self,
		ctx: CallContext<'_, '_>,
		args: Vec<Value>,
		name: &Fragment,
		func_name: &str,
	) -> Result<(), ValueError> {
		let function = ctx.services.routines.get_function(func_name).ok_or_else(|| {
			ValueError::from(EngineError::UnknownCallable {
				name: func_name.to_string(),
				fragment: name.clone(),
			})
		})?;
		function.arity().check(name, args.len())?;

		let arg_columns: Vec<(FieldRef, ArrayRef)> = args
			.into_iter()
			.enumerate()
			.map(|(i, v)| {
				let mut data = ColumnBuilder::with_capacity(v.get_type(), 1);
				data.push_value(v);
				data.finish(&format!("arg{}", i))
			})
			.collect();
		let identity = self.identity;
		let mut fn_ctx = RoutineFunctionContext {
			fragment: name.clone(),
			identity,
			row_count: 1,
			runtime_context: &ctx.services.runtime_context,
			input_types: &[],
		};
		let result_column =
			function.call(&mut fn_ctx, &arg_columns).map_err(|e| e.with_context(name.clone(), false))?;
		let value = if result_column.1.is_empty() {
			Value::none()
		} else {
			ColumnView::try_from(&result_column)?.get_value(0)
		};
		self.stack.push(Variable::scalar(value));
		Ok(())
	}
}
