// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub(crate) mod dispatch;
pub(crate) mod function;
pub(crate) mod procedure;
pub(crate) mod return_column;
pub(crate) mod routine;

use std::{mem, sync::Arc};

use reifydb_codec::{
	result_set::ResultSet,
	row::{layout::RowLayout, view::Row},
};
use reifydb_model::value::cast::cast_scalar;
use reifydb_rql_compiler::compiler::OUTPUT_COLUMN;
use reifydb_rql_evaluate::{
	expression::context::EvalContext,
	stack::{
		ClosureValue, Variable,
		captured::{Captured, CapturedVariable},
		strip_dollar_prefix,
	},
	tree::row::overlay_row,
};
use reifydb_rql_plan::instruction::{CompiledClosure, CompiledFunction};
use reifydb_runtime::context::statement::StatementContext;
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{
	error::ValueError,
	fragment::Fragment,
	value::{
		Value,
		constraint::TypeConstraint,
		value_type::{ValueType, field::FieldType, interned::Interned, type_spec::TypeSpec},
	},
};

use crate::vm::{exec::call::return_column::declared_return_value, services::Services, stack::ControlFlow, vm::Vm};

pub(crate) struct CallContext<'a, 'b> {
	pub services: &'a Arc<Services>,
	pub tx: &'a mut Transaction<'b>,
}

impl Vm {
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
		let context = self.eval_ctx(statement);
		let cast = ReturnCast::new(context, declared, name);
		match result {
			Variable::Rows {
				layout,
				rows,
			} => coerced_rows(&cast, &layout, &rows),
			Variable::Scalar {
				value,
				field_type,
			} => coerced_scalar(&cast, value, &field_type),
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
		let cast = ArgumentCast {
			context: self.eval_ctx(statement),
			fragment,
		};
		cast.coerce(value, target)
	}
}

struct ReturnCast<'a> {
	context: EvalContext<'a>,
	declared: &'a TypeConstraint,
	target: TypeSpec,
	name: &'a Fragment,
}

impl<'a> ReturnCast<'a> {
	fn new(context: EvalContext<'a>, declared: &'a TypeConstraint, name: &'a Fragment) -> Self {
		Self {
			context,
			declared,
			target: TypeSpec {
				value_type: declared.get_type(),
				optional: declared.is_optional(),
			},
			name,
		}
	}

	fn cast_value(&self, value: Value) -> Result<Value, ValueError> {
		declared_return_value(&self.context, value, self.declared, self.name.text(), self.name)
	}

	fn cast_field(&self, source: &FieldType) -> FieldType {
		if source.value_type == self.target.value_type && source.optional == self.target.optional {
			return source.clone();
		}
		FieldType {
			optional: source.optional || self.target.optional,
			..FieldType::from(self.target.value_type.clone())
		}
	}
}

struct ArgumentCast<'a> {
	context: EvalContext<'a>,
	fragment: Fragment,
}

impl ArgumentCast<'_> {
	fn coerce(&self, value: Value, target: &ValueType) -> Result<Value, ValueError> {
		match (value, target) {
			(Value::Any(inner), ValueType::List(_)) => self.coerce(*inner, target),
			(Value::List(items, _), ValueType::List(item)) => coerced_list(self, items, item.clone()),
			(value @ Value::Type(_), target) => self.cast(Value::Any(Box::new(value)), target),
			(value, target) => self.cast(value, target),
		}
	}

	fn cast(&self, value: Value, target: &ValueType) -> Result<Value, ValueError> {
		cast_scalar(&self.context, value, target.clone(), &self.fragment)
	}
}

fn coerced_list(cast: &ArgumentCast<'_>, items: Vec<Value>, item: Interned<TypeSpec>) -> Result<Value, ValueError> {
	let coerced = items
		.into_iter()
		.map(|value| cast.coerce(value, &item.value_type))
		.collect::<Result<Vec<_>, ValueError>>()?;
	Ok(Value::List(coerced, item))
}

fn coerced_rows(cast: &ReturnCast<'_>, layout: &RowLayout, rows: &[Row]) -> Result<Variable, ValueError> {
	let columns: Vec<_> = layout.user_columns().collect();
	let coerced_layout = RowLayout::overlay(
		columns.iter().map(|column| (column.name.clone(), cast.cast_field(&column.field_type))),
	)?;
	let mut coerced = Vec::with_capacity(rows.len());
	for row in rows.iter() {
		let values = columns
			.iter()
			.map(|column| cast.cast_value(row.value(column.slot)))
			.collect::<Result<Vec<_>, ValueError>>()?;
		coerced.push(overlay_row(values));
	}
	Ok(Variable::rows(Arc::new(coerced_layout), Arc::new(coerced)))
}

fn coerced_scalar(cast: &ReturnCast<'_>, value: Value, field_type: &FieldType) -> Result<Variable, ValueError> {
	Ok(Variable::typed_scalar(cast.cast_value(value)?, cast.cast_field(field_type)))
}

pub(crate) fn collect_call_result(vm: &mut Vm, func_result: &mut Vec<ResultSet>, stack_depth: usize) -> Variable {
	let emitted = vm.emitted_scalar.take();
	vm.call_result_column = None;
	match vm.take_returned() {
		Some(returned) => returned,
		None => unreturned_variable(vm, func_result, emitted, stack_depth),
	}
}

fn returned_variable(returned: Option<Variable>) -> Variable {
	match returned {
		Some(returned) => returned,
		None => Variable::scalar(Value::none()),
	}
}

fn unreturned_variable(
	vm: &mut Vm,
	func_result: &mut Vec<ResultSet>,
	emitted: Option<(Variable, String)>,
	stack_depth: usize,
) -> Variable {
	let result_set = func_result.pop();
	match (result_set, emitted) {
		(None, _) => stack_variable(vm, stack_depth),
		(Some(_), Some((scalar, column))) => emitted_variable(vm, scalar, column),
		(Some(result_set), None) => user_result_set_variable(result_set),
	}
}

fn stack_variable(vm: &mut Vm, stack_depth: usize) -> Variable {
	if vm.stack.len() <= stack_depth {
		return Variable::scalar(Value::none());
	}
	vm.stack.pop().ok().unwrap_or(Variable::scalar(Value::none()))
}

fn emitted_variable(vm: &mut Vm, scalar: Variable, column: String) -> Variable {
	vm.call_result_column = Some(column);
	scalar
}

fn has_user_columns(result_set: &ResultSet) -> bool {
	result_set.layout.user_columns().next().is_some()
}

fn user_result_set_variable(result_set: ResultSet) -> Variable {
	let none = Value::none();
	match has_user_columns(&result_set) {
		true => result_set_variable(result_set),
		false => Variable::scalar(none),
	}
}

pub(crate) fn result_set_variable(result_set: ResultSet) -> Variable {
	Variable::rows(result_set.layout, Arc::new(result_set.rows.into_vec()))
}

fn statement_context(tx: &Transaction<'_>) -> StatementContext {
	tx.context().statement
}

fn parameter_variable(value: Value, declared: Option<&TypeConstraint>) -> Variable {
	let Some(declared) = declared else {
		return Variable::scalar(value);
	};
	let value_type = declared.get_type();
	let untyped = value_type == ValueType::Any && !declared.is_optional();
	if untyped {
		return Variable::scalar(value);
	}
	let optional = declared.is_optional() || value.is_none();
	Variable::typed_scalar(
		value,
		FieldType {
			optional,
			..FieldType::from(value_type)
		},
	)
}

impl Vm {
	pub(crate) fn exec_call(
		&mut self,
		services: &Arc<Services>,
		tx: &mut Transaction<'_>,
		name: &Fragment,
		arity: u8,
		is_procedure_call: bool,
		type_arguments: &[(usize, Fragment)],
	) -> Result<(), ValueError> {
		let arity = usize::from(arity);
		let func_name = name.text();

		if !type_arguments.is_empty() && self.resolves_to_user_routine(services, tx, func_name)? {
			self.rebind_type_arguments(arity, type_arguments)?;
		}

		let args = self.pop_scalar_args(arity)?;

		if let Some(callable) = self.symbols.resolve_callable(func_name) {
			return self.call_callable(tx, callable, args, name);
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

	pub(crate) fn exec_define_function(&mut self, node: &CompiledFunction) -> Result<(), ValueError> {
		let func_name = node.name.text().to_string();
		self.symbols.define_function(func_name, node.clone())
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

	pub(crate) fn take_returned(&mut self) -> Option<Variable> {
		match mem::replace(&mut self.control_flow, ControlFlow::Normal) {
			ControlFlow::Return(returned) => Some(returned_variable(returned)),
			_ => None,
		}
	}

	pub(crate) fn emit_returned(
		&mut self,
		services: &Arc<Services>,
		tx: &mut Transaction<'_>,
	) -> Result<Option<Vec<ResultSet>>, ValueError> {
		let Some(returned) = self.take_returned() else {
			return Ok(None);
		};
		let mut answer = Vec::new();
		self.stack.push(returned);
		self.exec_emit(services, tx, &mut answer, OUTPUT_COLUMN)?;
		Ok(Some(answer))
	}

	pub(crate) fn exec_define_closure(&mut self, closure_def: &CompiledClosure) {
		let mut captured = Captured::new();
		for cap_name in &closure_def.captures {
			let stripped = strip_dollar_prefix(cap_name.text()).to_string();
			if let Some(var) = self.symbols.get(&stripped) {
				let shared = CapturedVariable::share(var.clone(), self.symbols.memory());
				captured.insert(stripped, shared);
			}
		}
		self.stack.push(Variable::Closure(ClosureValue {
			def: closure_def.clone(),
			captured,
		}));
	}
}

#[cfg(test)]
mod tests;
