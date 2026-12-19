// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::{
	expression::{
		Expression,
		reference::{CallExpression, ColumnExpression, IdentExpression},
	},
	interface::identifier::{ColumnIdentifier, ColumnObject},
};
use reifydb_rql_compiler::{instruction::Instruction, nodes::FunctionParameter};
use reifydb_value::{
	error::{FunctionErrorKind, TypeError, ValueError},
	fragment::Fragment,
};

use crate::stack::{
	infer::{
		Body, Infer, NamedType, State, Typed,
		expression::operand,
		types::{column_of, constraint_field, layout_columns, pending},
	},
	strip_dollar_prefix,
};

impl<'c, 'a> Infer<'c, 'a> {
	pub(crate) fn call(&mut self, body: Body<'_>, arguments: Vec<NamedType>) -> Result<NamedType, ValueError> {
		if !body.name.is_empty() && self.active.contains(&body.name) {
			return Ok(pending());
		}
		self.active.push(body.name.clone());
		let result = self.run(&body, arguments);
		self.active.pop();
		result
	}

	pub(crate) fn call_named(
		&mut self,
		body: &Body<'_>,
		state: &State,
		name: &Fragment,
		arguments: Vec<Typed>,
		type_arguments: &[(usize, Fragment)],
	) -> Result<Typed, ValueError> {
		let func_name = name.text();
		if let Some((_, at)) = state.functions.iter().rev().find(|(key, _)| key == func_name)
			&& let Some(Instruction::DefineFunction(function)) = body.instructions.get(*at)
		{
			if let Some(declared) = &function.return_type {
				return Ok(Typed::Column(constraint_field(func_name, declared)));
			}
			let arguments =
				self.callee_arguments(name, &function.parameters, &arguments, state, type_arguments)?;
			return self
				.call(
					Body {
						name: func_name.to_string(),
						parameters: &function.parameters,
						instructions: &function.body,
						captured: Vec::new(),
					},
					arguments,
				)
				.map(Typed::Column);
		}
		if let Some(Typed::Closure {
			def,
			captured,
		}) = state.get(strip_dollar_prefix(func_name)).cloned()
		{
			let arguments =
				self.callee_arguments(name, &def.parameters, &arguments, state, type_arguments)?;
			return self
				.call(
					Body {
						name: func_name.to_string(),
						parameters: &def.parameters,
						instructions: &def.body,
						captured,
					},
					arguments,
				)
				.map(Typed::Column);
		}
		if let Some(callable) = self.ctx.symbols.resolve_callable(func_name) {
			if let Some(declared) = &callable.return_type {
				return Ok(Typed::Column(constraint_field(func_name, declared)));
			}
			let arguments =
				self.callee_arguments(name, &callable.parameters, &arguments, state, type_arguments)?;
			let captured = callable
				.captured
				.iter()
				.map(|(name, variable)| Ok((name.clone(), self.global(variable)?)))
				.collect::<Result<Vec<_>, ValueError>>()?;
			return self
				.call(
					Body {
						name: func_name.to_string(),
						parameters: &callable.parameters,
						instructions: &callable.body,
						captured,
					},
					arguments,
				)
				.map(Typed::Column);
		}
		if let Some(schema) = self.typer.procedure(name)? {
			return Ok(Typed::Frame(layout_columns(&schema)));
		}
		let mut operands = Vec::with_capacity(arguments.len());
		let mut args = Vec::with_capacity(arguments.len());
		for (index, argument) in arguments.iter().enumerate() {
			match type_arguments.iter().find(|(at, _)| *at == index) {
				Some((_, type_name)) => {
					args.push(Expression::Column(ColumnExpression(ColumnIdentifier {
						object: ColumnObject::Alias(Fragment::internal("vm")),
						name: type_name.clone(),
					})))
				}
				None => {
					let key = format!("arg{index}");
					args.push(*operand(&key));
					operands.push((key, column_of(argument)?));
				}
			}
		}
		let expression = Expression::Call(CallExpression {
			func: IdentExpression(name.clone()),
			args,
			fragment: name.clone(),
			full_fragment: name.clone(),
		});
		self.bound(expression, operands.iter().map(|(key, field)| (key.as_str(), field.clone())).collect())
			.map(Typed::Column)
	}

	fn callee_arguments(
		&self,
		name: &Fragment,
		parameters: &[FunctionParameter],
		arguments: &[Typed],
		state: &State,
		type_arguments: &[(usize, Fragment)],
	) -> Result<Vec<NamedType>, ValueError> {
		if parameters.len() != arguments.len() {
			return Err(TypeError::Function {
				kind: FunctionErrorKind::ArityMismatch {
					expected: parameters.len(),
					actual: arguments.len(),
				},
				message: format!(
					"function {} expects {} arguments, got {}",
					name.text(),
					parameters.len(),
					arguments.len()
				),
				fragment: name.clone(),
			}
			.into());
		}
		arguments
			.iter()
			.enumerate()
			.map(|(index, argument)| match type_arguments.iter().find(|(at, _)| *at == index) {
				Some((_, type_name)) => column_of(&self.lookup(
					state,
					strip_dollar_prefix(type_name.text()),
					type_name,
				)?),
				None => column_of(argument),
			})
			.collect()
	}
}
