// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_rql_evaluate::stack::{Callable, captured::Captured, strip_dollar_prefix};
use reifydb_rql_plan::nodes::FunctionParameter;
use reifydb_runtime::context::statement::StatementContext;
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::{
	error::ValueError,
	fragment::Fragment,
	value::{Value, value_type::field::FieldType},
};

use crate::vm::{
	exec::call::{
		parameter_variable,
		return_column::{cast_value_to_parameter_type, check_arity},
		statement_context,
	},
	vm::{Vm, frame::CallKind},
};

impl Vm {
	pub(crate) fn call_callable(
		&mut self,
		tx: &Transaction<'_>,
		callable: Callable,
		args: Vec<Value>,
		name: &Fragment,
	) -> Result<(), ValueError> {
		check_callable_arity(&callable, &args, name)?;
		let statement = statement_context(tx);
		let arguments = self.cast_arguments(&callable, args, &statement)?;
		self.check_call_depth()?;
		let Callable {
			parameters,
			body,
			captured,
			return_type,
		} = callable;
		let kind = CallKind::Function {
			name: name.clone(),
			return_type,
			statement,
		};
		let callee = self.symbols.callee(name);
		self.push_call_frame(body, kind, callee, name)?;
		self.declare_captured(&captured)?;
		self.declare_arguments(&parameters, arguments)?;
		self.params_hidden = true;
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

	fn declare_captured(&mut self, captured: &Captured) -> Result<(), ValueError> {
		for (name, shared) in captured {
			self.symbols.set(name.clone(), shared.variable().clone(), true)?;
		}
		Ok(())
	}

	fn declare_arguments(
		&mut self,
		parameters: &[FunctionParameter],
		arguments: Vec<Value>,
	) -> Result<(), ValueError> {
		for (parameter, argument) in parameters.iter().zip(arguments) {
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
