// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_evaluate::stack::{Callable, Variable, strip_dollar_prefix};
use reifydb_rql::nodes::FunctionParameter;
use reifydb_runtime::context::statement::StatementContext;
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{
	error::ValueError,
	fragment::Fragment,
	value::{Value, value_type::field::FieldType},
};

use crate::vm::{
	exec::call::{
		CallContext, collect_call_result, parameter_variable,
		return_column::{cast_value_to_parameter_type, check_arity},
		statement_context,
	},
	services::Services,
	vm::Vm,
};

impl<'a> Vm<'a> {
	pub(crate) fn call_callable(
		&mut self,
		services: &Arc<Services>,
		tx: &mut Transaction<'_>,
		callable: &Callable,
		args: Vec<Value>,
		name: &Fragment,
	) -> Result<(), ValueError> {
		check_callable_arity(callable, &args, name)?;
		let statement = statement_context(tx);
		let arguments = self.cast_arguments(callable, args, &statement)?;
		let context = CallContext {
			services,
			tx,
		};
		let returned = self.run_callable(context, callable, arguments)?;
		let return_type = callable.return_type.as_ref();
		let coerced = self.coerce_return_value(returned, return_type, name, &statement)?;
		self.stack.push(coerced);
		Ok(())
	}

	fn cast_arguments(
		&self,
		callable: &Callable,
		args: Vec<Value>,
		statement: &StatementContext,
	) -> Result<Vec<Value>, ValueError> {
		let context = self.eval_ctx(statement);
		let mut arguments = Vec::with_capacity(args.len());
		for (param, arg) in callable.parameters.iter().zip(args) {
			if param.type_constraint.is_some() {
				let argument_type = FieldType::from(arg.get_type());
				arguments.push(cast_value_to_parameter_type(&context, param, arg, &argument_type)?);
				continue;
			}
			arguments.push(arg);
		}
		Ok(arguments)
	}

	fn run_callable(
		&mut self,
		context: CallContext<'_, '_>,
		callable: &Callable,
		arguments: Vec<Value>,
	) -> Result<Variable, ValueError> {
		let saved_ip = self.ip;
		self.symbols.enter_scope();
		self.declare_captured(callable)?;
		self.declare_arguments(callable, arguments)?;
		self.ip = 0;
		let mut result = Vec::new();
		let outer_emit = self.emitted_scalar.take();
		self.run_isolated_body(context.services, context.tx, &callable.body, &mut result)?;
		let returned = collect_call_result(self, &mut result)?;
		self.leave_body(saved_ip, outer_emit);
		Ok(returned)
	}

	fn declare_captured(&mut self, callable: &Callable) -> Result<(), ValueError> {
		for (name, var) in &callable.captured {
			self.symbols.set(name.clone(), var.clone(), true)?;
		}
		Ok(())
	}

	fn declare_arguments(&mut self, callable: &Callable, arguments: Vec<Value>) -> Result<(), ValueError> {
		let parameters = callable.parameters.iter();
		for (parameter, argument) in parameters.zip(arguments) {
			self.declare_argument(parameter, argument)?;
		}
		Ok(())
	}

	fn declare_argument(&mut self, parameter: &FunctionParameter, argument: Value) -> Result<(), ValueError> {
		let name = parameter_name(parameter);
		let declared = parameter.type_constraint.as_ref();
		let variable = parameter_variable(argument, declared);
		self.symbols.set(name, variable, true)
	}
}

fn check_callable_arity(callable: &Callable, args: &[Value], name: &Fragment) -> Result<(), ValueError> {
	check_arity(&callable.parameters, args.len(), name.text(), name)
}

fn parameter_name(parameter: &FunctionParameter) -> String {
	strip_dollar_prefix(parameter.name.text()).to_string()
}
