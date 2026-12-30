// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_engine_api::error::EngineError;
use reifydb_routine_abi::{
	Procedure as RoutineProcedure,
	context::FunctionContext as RoutineFunctionContext,
	value_call::{call_value, result_type},
};
use reifydb_rql_evaluate::stack::Variable;
use reifydb_value::{
	error::ValueError,
	fragment::Fragment,
	params::Params,
	value::{Value, value_type::type_spec::TypeSpec},
};

use crate::vm::{
	callable::{CallSite, ProcedureCall, invoke_procedure_routine, number_rows},
	exec::call::CallContext,
	vm::Vm,
};

impl Vm {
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
		let (layout, rows) = invoke_procedure_routine(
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
		let (layout, rows) = if attach_metadata {
			number_rows(layout, rows)?
		} else {
			(layout, rows)
		};

		if func_name == "identity::inject"
			&& let Some(column) = layout.user_columns().next()
			&& let Some(row) = rows.first()
			&& let Value::IdentityId(id) = row.value(column.slot)
		{
			let swapped = ctx.tx.context().with_current(id);
			ctx.tx.set_context(swapped);
		}

		self.stack.push(Variable::rows(Arc::new(layout), Arc::new(rows)));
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

		let argument_types: Vec<TypeSpec> = args
			.iter()
			.map(|value| TypeSpec {
				value_type: value.get_type(),
				optional: value.is_none(),
			})
			.collect();
		let declared = result_type(function.as_ref(), &argument_types);
		let identity = self.identity;
		let statement = ctx.tx.context().statement;
		let mut fn_ctx = RoutineFunctionContext {
			fragment: name.clone(),
			identity,
			runtime_context: &ctx.services.runtime_context,
			statement: &statement,
			input_types: &argument_types,
		};
		let value = call_value(function.as_ref(), &mut fn_ctx, &args, None, &declared)
			.map_err(|e| e.with_context(name.clone(), false))?;
		self.stack.push(Variable::scalar(value));
		Ok(())
	}
}
