// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub(crate) mod dispatch;
pub(crate) mod procedure;
pub(crate) mod return_column;
pub(crate) mod routine;

use std::{collections::HashMap, mem, sync::Arc};

use arrow_array::{ArrayRef, RecordBatch};
use arrow_schema::FieldRef;
use reifydb_codec::{
	frame::Frame,
	row::{layout::RowLayout, view::Row},
};
use reifydb_core::{
	internal_error,
	value::{
		batch::batch,
		column::{builder::ColumnBuilder, cast::cast_column_data, factory},
	},
};
use reifydb_evaluate::{
	stack::{ClosureValue, Variable, strip_dollar_prefix},
	tree::row::overlay_row,
};
use reifydb_routine_abi::value_call::{collect_batch, split_batch};
use reifydb_rql::instruction::{CompiledClosure, CompiledFunction};
use reifydb_runtime::context::statement::StatementContext;
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{
	error::ValueError,
	fragment::Fragment,
	value::{
		Value, column_view::ColumnView, constraint::TypeConstraint, system_columns::user_columns,
		value_type::ValueType,
	},
};

use crate::vm::{
	exec::call::return_column::cast_to_declared_return_type, services::Services, stack::ControlFlow, vm::Vm,
};

pub(crate) struct CallContext<'a, 'b> {
	pub services: &'a Arc<Services>,
	pub tx: &'a mut Transaction<'b>,
}

impl<'a> Vm<'a> {
	pub(crate) fn coerce_return_value(
		&self,
		result: Variable,
		return_type: Option<&TypeConstraint>,
		name: &Fragment,
		statement: &StatementContext,
	) -> Result<Variable, ValueError> {
		let Some(declared) = return_type else {
			return Ok(result);
		};
		let ctx = self.eval_ctx(statement);
		let coerce = |layout: &RowLayout, rows: &[Row]| -> Result<RecordBatch, ValueError> {
			let columns = collect_batch(layout, rows)?;
			let coerced: Vec<(FieldRef, ArrayRef)> = user_columns(&columns)
				.map(|(field, array)| {
					let casted = cast_to_declared_return_type(
						&ctx,
						&ColumnView::try_from((array, field.as_ref()))?,
						declared,
						name.text(),
						name,
					)?;
					Ok(factory::rename(casted, field.name()))
				})
				.collect::<Result<Vec<_>, ValueError>>()?;
			batch(coerced)
		};
		match result {
			Variable::Rows {
				layout,
				rows,
			} => batch_variable(&coerce(&layout, &rows)?),
			Variable::Scalar {
				value,
				field_type,
			} => {
				let layout = RowLayout::overlay([(name.text().to_string(), field_type)])?;
				let coerced = coerce(&layout, &[overlay_row([value])])?;
				let (layout, rows) = split_batch(&coerced)?;
				match (layout.user_columns().next(), rows.first()) {
					(Some(column), Some(row)) => Ok(Variable::typed_scalar(
						row.value(column.slot),
						column.field_type.clone(),
					)),
					_ => Err(internal_error!("a coerced return value must keep its one row")),
				}
			}
			other => Ok(other),
		}
	}

	fn coerce_value(
		&self,
		value: Value,
		target: &ValueType,
		fragment: Fragment,
		statement: &StatementContext,
	) -> Result<Value, ValueError> {
		match (value, target) {
			(Value::Any(inner), ValueType::List(_)) => {
				self.coerce_value(*inner, target, fragment, statement)
			}
			(Value::List(items), ValueType::List(item)) => Ok(Value::List(
				items.into_iter()
					.map(|value| self.coerce_value(value, item, fragment.clone(), statement))
					.collect::<Result<Vec<_>, ValueError>>()?,
			)),
			(value, target) => {
				let mut data = ColumnBuilder::with_capacity(value.get_type(), 1);
				data.push_value(value);
				let data = data.finish("value");
				let ctx = self.eval_ctx(statement);
				let cast = cast_column_data(
					&ctx,
					&ColumnView::try_from(&data)?,
					target.clone(),
					fragment,
				)?;
				Ok(ColumnView::try_from(&cast)?.get_value(0))
			}
		}
	}
}

pub(crate) fn collect_call_result(vm: &mut Vm, func_result: &mut Vec<Frame>) -> Result<Variable, ValueError> {
	let (emitted_scalar, emitted_column) = vm.emitted_scalar.take().unzip();
	vm.call_result_column = None;
	match mem::replace(&mut vm.control_flow, ControlFlow::Normal) {
		ControlFlow::Return(returned) => Ok(match returned {
			Some(returned) => returned,
			None => Variable::scalar(Value::none()),
		}),
		_ => {
			let Some(frame) = func_result.pop() else {
				return Ok(vm.stack.pop().ok().unwrap_or(Variable::scalar(Value::none())));
			};
			if let Some(scalar) = emitted_scalar {
				vm.call_result_column = emitted_column;
				return Ok(scalar);
			}
			let has_user_columns = frame.layout.user_columns().next().is_some();
			match has_user_columns {
				true => Ok(frame_variable(frame)),
				false => Ok(Variable::scalar(Value::none())),
			}
		}
	}
}

pub(crate) fn frame_variable(frame: Frame) -> Variable {
	Variable::rows(frame.layout, Arc::new(frame.rows))
}

pub(crate) fn batch_variable(batch: &RecordBatch) -> Result<Variable, ValueError> {
	let (layout, rows) = split_batch(batch)?;
	Ok(Variable::rows(Arc::new(layout), Arc::new(rows)))
}

impl<'a> Vm<'a> {
	pub(crate) fn exec_call(
		&mut self,
		services: &Arc<Services>,
		tx: &mut Transaction<'_>,
		name: &Fragment,
		arity: u8,
		is_procedure_call: bool,
		type_arguments: &[(usize, Fragment)],
	) -> Result<(), ValueError> {
		let arity = arity as usize;
		let func_name = name.text();

		if !type_arguments.is_empty() && self.resolves_to_user_routine(services, tx, func_name)? {
			self.rebind_type_arguments(arity, type_arguments)?;
		}

		let args = self.pop_scalar_args(arity)?;

		if let Some(callable) = self.symbols.resolve_callable(func_name) {
			return self.call_callable(services, tx, &callable, args, name);
		}

		self.dispatch_resolved_procedure(services, tx, args, name, func_name, is_procedure_call)
	}

	fn resolves_to_user_routine(
		&self,
		services: &Arc<Services>,
		tx: &mut Transaction<'_>,
		func_name: &str,
	) -> Result<bool, ValueError> {
		if self.symbols.resolve_callable(func_name).is_some() {
			return Ok(true);
		}
		let mut tx_tmp = tx.reborrow();
		Ok(services.catalog.find_procedure_by_qualified_name(&mut tx_tmp, func_name)?.is_some())
	}

	fn rebind_type_arguments(
		&mut self,
		arity: usize,
		type_arguments: &[(usize, Fragment)],
	) -> Result<(), ValueError> {
		let mut args = Vec::with_capacity(arity);
		for _ in 0..arity {
			args.push(self.stack.pop()?);
		}
		args.reverse();
		for (index, arg) in args.into_iter().enumerate() {
			match type_arguments.iter().find(|(at, _)| *at == index) {
				Some((_, name)) => self.exec_load_var(name)?,
				None => self.stack.push(arg),
			}
		}
		Ok(())
	}

	pub(crate) fn exec_define_function(&mut self, node: &CompiledFunction) {
		let func_name = node.name.text().to_string();
		self.symbols.define_function(func_name, node.clone());
	}

	pub(crate) fn exec_return_value(&mut self) -> Result<(), ValueError> {
		let returned = match self.stack.pop()? {
			Variable::ForIterator {
				layout,
				rows,
				..
			} => Variable::rows(layout, rows),
			Variable::Closure(_) => Variable::scalar(Value::none()),
			returned => returned,
		};
		self.control_flow = ControlFlow::Return(Some(returned));
		Ok(())
	}

	pub(crate) fn exec_return_void(&mut self) {
		self.control_flow = ControlFlow::Return(None);
	}

	pub(crate) fn exec_define_closure(&mut self, closure_def: &CompiledClosure) {
		let mut captured = HashMap::new();
		for cap_name in &closure_def.captures {
			let stripped = strip_dollar_prefix(cap_name.text()).to_string();
			if let Some(var) = self.symbols.get(&stripped) {
				captured.insert(stripped, var.clone());
			}
		}
		self.stack.push(Variable::Closure(ClosureValue {
			def: closure_def.clone(),
			captured,
		}));
	}
}
