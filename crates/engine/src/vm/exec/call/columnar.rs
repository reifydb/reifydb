// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::HashMap, mem, sync::Arc};

use arrow_array::{Array, ArrayRef};
use arrow_schema::FieldRef;
use reifydb_catalog::catalog::procedure::ResolvedProcedure;
use reifydb_core::value::{
	batch::{
		batch,
		scalar::{is_scalar, scalar_value},
	},
	column::{arith::length_mismatch, builder::ColumnBuilder},
};
use reifydb_evaluate::stack::{Callable, Variable, strip_dollar_prefix};
use reifydb_routine_abi::{
	context::{FunctionContext as RoutineFunctionContext, check_lengths},
	value_call::{call_value, result_type},
};
use reifydb_rql::{instruction::Instruction, nodes::FunctionParameter};
use reifydb_runtime::context::statement::StatementContext;
use reifydb_transaction::transaction::Transaction;
#[cfg(reifydb_single_threaded)]
use reifydb_value::error::{ProcedureErrorKind, TypeError};
use reifydb_value::{
	error::ValueError,
	fragment::Fragment,
	reifydb_assertions,
	value::{
		Value, column_view::ColumnView, constraint::TypeConstraint, frame::frame::Frame, value_type::ValueType,
	},
};

use crate::{
	error::EngineError,
	vm::{
		exec::call::{
			CallContext, collect_call_result,
			return_column::{
				cast_to_parameter_type, check_arity, declared_return_column, untyped_return_column,
			},
		},
		services::Services,
		vm::{EMPTY_PARAMS, UdfCall, Vm},
		volcano::udf::is_vectorizable,
	},
};

impl<'a> Vm<'a> {
	#[inline]
	pub(crate) fn try_call_columnar(
		&mut self,
		services: &Arc<Services>,
		tx: &mut Transaction<'_>,
		func_name: &str,
		arity: usize,
		name: &Fragment,
	) -> Result<bool, ValueError> {
		if self.batch_size == 1 {
			return Ok(false);
		}
		if let Some(callable) = self.symbols.resolve_callable(func_name) {
			self.call_callable_columnar(services, tx, &callable, arity, name)?;
			return Ok(true);
		}
		if !self.resolves_to_plain_function(services, tx, func_name)? {
			return Ok(false);
		}
		let statement = tx.context().statement;
		self.call_plain_function_columnar(services, arity, name, func_name, &statement)?;
		Ok(true)
	}

	fn resolves_to_plain_function(
		&self,
		services: &Arc<Services>,
		tx: &mut Transaction<'_>,
		func_name: &str,
	) -> Result<bool, ValueError> {
		if services.routines.get_function(func_name).is_none() {
			return Ok(false);
		}
		if services.routines.get_procedure(func_name).is_some()
			|| services.routines.get_generator_function(func_name).is_some()
		{
			return Ok(false);
		}
		let mut tx_tmp = tx.reborrow();
		Ok(services.catalog.find_procedure_by_qualified_name(&mut tx_tmp, func_name)?.is_none())
	}

	fn call_plain_function_columnar(
		&mut self,
		services: &Arc<Services>,
		arity: usize,
		name: &Fragment,
		func_name: &str,
		statement: &StatementContext,
	) -> Result<(), ValueError> {
		let function = services.routines.get_function(func_name).ok_or_else(|| {
			ValueError::from(EngineError::UnknownCallable {
				name: func_name.to_string(),
				fragment: name.clone(),
			})
		})?;
		function.arity().check(name, arity)?;

		let arg_columns = self.pop_args_as_columns(arity, name)?;
		let arg_views = arg_columns.iter().map(ColumnView::try_from).collect::<Result<Vec<_>, ValueError>>()?;
		let input_types: Vec<ValueType> = arg_views.iter().map(ColumnView::get_type).collect();
		let declared = result_type(function.as_ref(), &input_types);
		let row_count = arg_columns.first().map_or(self.batch_size, |c| c.1.len());
		let identity = self.identity;
		let mut fn_ctx = RoutineFunctionContext {
			fragment: name.clone(),
			identity,
			row_count,
			runtime_context: &services.runtime_context,
			statement,
			input_types: &input_types,
		};
		check_lengths(&fn_ctx, &arg_columns).map_err(|e| e.with_context(name.clone(), false))?;
		let mut builder = ColumnBuilder::with_capacity(declared.clone(), row_count);
		for row in 0..row_count {
			let args: Vec<Value> =
				arg_views.iter().map(|view| view.get_value(broadcast_index(view, row))).collect();
			let value = call_value(function.as_ref(), &mut fn_ctx, &args, None, &declared)
				.map_err(|e| e.with_context(name.clone(), false))?;
			builder.push_value(value);
		}
		self.stack.push(Variable::columns(batch(vec![builder.finish(name.text())])?));
		Ok(())
	}

	#[inline]
	pub(crate) fn pop_scalar_args(&mut self, arity: usize) -> Result<Vec<Value>, ValueError> {
		let mut args = Vec::with_capacity(arity);
		for _ in 0..arity {
			args.push(self.pop_value()?);
		}
		args.reverse();
		reifydb_assertions! {
			let popped = args.len();
			assert!(
				popped == arity,
				"argument pop produced {popped} values for an arity-{arity} call; downstream \
				 callees zip params against args by index, so a miscount silently mis-binds \
				 or drops arguments instead of failing the call"
			);
		}
		Ok(args)
	}

	#[inline]
	pub(crate) fn dispatch_resolved_procedure(
		&mut self,
		services: &Arc<Services>,
		tx: &mut Transaction<'_>,
		args: Vec<Value>,
		name: &Fragment,
		func_name: &str,
		is_procedure_call: bool,
	) -> Result<(), ValueError> {
		let proc_def = {
			let mut tx_tmp = tx.reborrow();
			services.catalog.find_procedure_by_qualified_name(&mut tx_tmp, func_name)?
		};

		match proc_def {
			Some(ResolvedProcedure::Local(proc_def)) => {
				let ctx = CallContext {
					services,
					tx,
				};
				self.call_local_procedure(ctx, &proc_def, args, name, func_name)
			}
			Some(ResolvedProcedure::Test(proc_def)) => {
				let ctx = CallContext {
					services,
					tx,
				};
				self.call_test_procedure(ctx, &proc_def, args, name, func_name)
			}
			#[cfg(not(reifydb_single_threaded))]
			Some(ResolvedProcedure::Remote {
				address,
				token,
			}) => self.call_remote_procedure(services, args, name, func_name, &address, token.as_deref()),
			#[cfg(reifydb_single_threaded)]
			Some(ResolvedProcedure::Remote {
				..
			}) => Err(TypeError::Procedure {
				kind: ProcedureErrorKind::UndefinedProcedure {
					name: func_name.to_string(),
				},
				message: format!("Unknown procedure: {}", func_name),
				fragment: name.clone(),
			}
			.into()),
			None => {
				let ctx = CallContext {
					services,
					tx,
				};
				self.call_builtin_or_error(ctx, args, name, func_name, is_procedure_call)
			}
		}
	}

	fn call_callable_columnar(
		&mut self,
		services: &Arc<Services>,
		tx: &mut Transaction<'_>,
		callable: &Callable,
		arity: usize,
		name: &Fragment,
	) -> Result<(), ValueError> {
		let arg_columns = self.pop_args_as_columns(arity, name)?;
		check_arity(&callable.parameters, arity, name.text(), name)?;

		if is_vectorizable(&callable.body, &services.routines, &self.symbols) {
			let row_count = arg_columns.first().map(|c| c.1.len()).unwrap_or(self.batch_size);
			self.run_function_body_batch(
				services,
				tx,
				&callable.body,
				&callable.parameters,
				arg_columns,
				row_count,
				&callable.captured,
				callable.return_type.as_ref(),
				name,
			)
		} else {
			self.run_function_body_per_row(
				services,
				tx,
				&callable.body,
				&callable.parameters,
				arg_columns,
				&callable.captured,
				name,
				callable.return_type.as_ref(),
			)
		}
	}

	fn cast_arguments(
		&self,
		parameters: &[FunctionParameter],
		arguments: Vec<(FieldRef, ArrayRef)>,
		statement: &StatementContext,
	) -> Result<Vec<(FieldRef, ArrayRef)>, ValueError> {
		let ctx = self.eval_ctx(statement);
		parameters
			.iter()
			.zip(arguments)
			.map(|(parameter, argument)| cast_to_parameter_type(&ctx, parameter, argument))
			.collect()
	}

	fn pop_args_as_columns(
		&mut self,
		arity: usize,
		name: &Fragment,
	) -> Result<Vec<(FieldRef, ArrayRef)>, ValueError> {
		let mut arg_columns = Vec::with_capacity(arity);
		for _ in 0..arity {
			arg_columns.push(self.pop_as_column()?);
		}
		arg_columns.reverse();
		if let Some(first) = arg_columns.first() {
			let row_count = first.1.len();
			if let Some(other) = arg_columns.iter().find(|column| column.1.len() != row_count) {
				return Err(length_mismatch(row_count, other.1.len(), name).into());
			}
		}
		Ok(arg_columns)
	}

	#[allow(clippy::too_many_arguments)]
	fn run_function_body_batch(
		&mut self,
		services: &Arc<Services>,
		tx: &mut Transaction<'_>,
		body: &[Instruction],
		parameters: &[FunctionParameter],
		arg_columns: Vec<(FieldRef, ArrayRef)>,
		_row_count: usize,
		captured: &HashMap<String, Variable>,
		return_type: Option<&TypeConstraint>,
		name: &Fragment,
	) -> Result<(), ValueError> {
		let statement = tx.context().statement;
		let arguments = self.cast_arguments(parameters, arg_columns, &statement)?;
		let saved_ip = self.ip;
		let saved_pending_return = self.pending_return.take();
		let saved_returned_mask = self.returned_mask.take();
		let saved_udf_call = mem::replace(
			&mut self.udf_call,
			UdfCall {
				fragment: name.clone(),
				return_type: return_type.cloned(),
			},
		);
		self.symbols.enter_scope();

		for (cap_name, cap_var) in captured {
			self.symbols.set(cap_name.clone(), cap_var.clone(), true)?;
		}

		for (param, arg_col) in parameters.iter().zip(arguments) {
			let param_name = strip_dollar_prefix(param.name.text()).to_string();
			let col_var = Variable::columns(batch(vec![arg_col])?);
			self.symbols.set(param_name, col_var, true)?;
		}

		self.ip = 0;
		let mut func_result = Vec::new();
		self.run_isolated_body(services, tx, body, &mut func_result)?;

		let stack_value = collect_call_result(self, &mut func_result);
		self.ip = saved_ip;
		self.pending_return = saved_pending_return;
		self.returned_mask = saved_returned_mask;
		self.udf_call = saved_udf_call;
		let _ = self.symbols.exit_scope();
		let coerced = self.coerce_return_value(stack_value, return_type, name, &statement)?;
		self.stack.push(coerced);
		Ok(())
	}

	#[allow(clippy::too_many_arguments)]
	fn run_function_body_per_row(
		&mut self,
		services: &Arc<Services>,
		tx: &mut Transaction<'_>,
		body: &[Instruction],
		parameters: &[FunctionParameter],
		arg_columns: Vec<(FieldRef, ArrayRef)>,
		captured: &HashMap<String, Variable>,
		name: &Fragment,
		return_type: Option<&TypeConstraint>,
	) -> Result<(), ValueError> {
		let statement = tx.context().statement;
		let arg_columns = self.cast_arguments(parameters, arg_columns, &statement)?;
		let arg_views = arg_columns.iter().map(ColumnView::try_from).collect::<Result<Vec<_>, ValueError>>()?;
		let row_count = arg_columns.first().map(|c| c.1.len()).unwrap_or(0);
		let mut results: Vec<Value> = Vec::with_capacity(row_count);
		let mut func_symbols = self.symbols.clone();

		for row_idx in 0..row_count {
			func_symbols.enter_scope();
			for (cap_name, cap_var) in captured {
				func_symbols.set(cap_name.clone(), cap_var.clone(), true)?;
			}
			for (param, arg_view) in parameters.iter().zip(arg_views.iter()) {
				let param_name = strip_dollar_prefix(param.name.text()).to_string();
				let value = arg_view.get_value(row_idx);
				func_symbols.set(
					param_name.clone(),
					Variable::scalar_named(&param_name, value),
					true,
				)?;
			}

			let mut vm = Vm::from_services(func_symbols, services, &EMPTY_PARAMS, self.identity);
			let mut func_result: Vec<Frame> = Vec::new();
			vm.run(services, tx, body, &mut func_result)?;
			let result_var = collect_call_result(&mut vm, &mut func_result);
			let value = match result_var {
				Variable::Columns {
					batch: c,
				} if is_scalar(&c) => scalar_value(&c)?,
				_ => Value::none(),
			};

			func_symbols = vm.symbols;
			let _ = func_symbols.exit_scope();
			results.push(value);
		}

		let result_col = match return_type {
			Some(declared) => declared_return_column(
				&self.eval_ctx(&statement),
				results,
				declared,
				name.text(),
				name,
			)?,
			None => untyped_return_column(results, name.text(), name)?,
		};
		self.stack.push(Variable::columns(batch(vec![result_col])?));
		Ok(())
	}
}

fn broadcast_index(view: &ColumnView<'_>, row: usize) -> usize {
	if view.len() == 1 {
		0
	} else {
		row
	}
}
