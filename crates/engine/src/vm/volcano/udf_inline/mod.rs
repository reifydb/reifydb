// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_rql_evaluate::stack::{Callable, strip_dollar_prefix};
use reifydb_rql_expression::{
	Expression,
	reference::{CallExpression, IdentExpression},
};
use reifydb_rql_plan::nodes::{ScalarNode, VariableNode};
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{error::ValueError, fragment::Fragment};

use crate::vm::volcano::{branch_count::BranchCount, query::QueryContext, udf_inline::expression::parameter_column};

mod expression;
mod substitute;
mod trace;
mod walk;

#[derive(Clone)]
pub(crate) struct Path {
	stack: Vec<Expression>,
	scopes: Vec<Vec<(String, Expression)>>,
}

pub(crate) enum End {
	Returned(Expression),
	Reached(Path),
}

pub(crate) struct Inliner<'c, 'r, 'tx> {
	context: &'c QueryContext,
	rx: &'r mut Transaction<'tx>,
	fragment: Fragment,
	active: Vec<String>,
	branches: BranchCount,
}

impl<'c, 'r, 'tx> Inliner<'c, 'r, 'tx> {
	pub(crate) fn new(context: &'c QueryContext, rx: &'r mut Transaction<'tx>, fragment: &Fragment) -> Self {
		Self {
			context,
			rx,
			fragment: fragment.clone(),
			active: Vec::new(),
			branches: BranchCount::ZERO,
		}
	}

	pub(crate) fn body(&mut self, name: &str, callable: &Callable) -> Result<Option<Expression>, ValueError> {
		if !callable.captured.is_empty() {
			return Ok(None);
		}
		let parameters = column_parameters(callable);
		let body = self.nested(name, callable, parameters)?;
		Ok(self.keep_repeatable(body))
	}

	pub(crate) fn spliced(
		&mut self,
		name: &str,
		callable: &Callable,
		arguments: Vec<Expression>,
	) -> Result<Option<Expression>, ValueError> {
		if !callable.captured.is_empty() {
			return Ok(None);
		}
		let parameters = named_parameters(callable, arguments);
		let body = self.nested(name, callable, parameters)?;
		Ok(self.keep_repeatable(body))
	}

	fn keep_repeatable(&self, body: Option<Expression>) -> Option<Expression> {
		let routines = &self.context.services.routines;
		body.filter(|body| {
			let mut varying = 0;
			body.visit(|expression| {
				if let Expression::Call(call) = expression
					&& routines
						.get_function(call.func.0.text())
						.is_some_and(|function| !function.answers_alike_when_repeated())
				{
					varying += 1;
				}
			});
			varying <= 1
		})
	}

	fn nested(
		&mut self,
		name: &str,
		callable: &Callable,
		parameters: Vec<(String, Expression)>,
	) -> Result<Option<Expression>, ValueError> {
		if self.active.iter().any(|active| active == name) {
			return Ok(None);
		}
		let active = name.to_string();
		self.active.push(active);
		let start = Path::rooted(parameters);
		let end = self.walk(&callable.body, 0, None, start);
		self.active.pop();
		let end = end?;
		let returned = returned_expression(end);
		Ok(returned)
	}

	fn call(
		&mut self,
		path: &Path,
		name: &Fragment,
		arguments: Vec<Expression>,
	) -> Result<Option<Expression>, ValueError> {
		let text = name.text();
		if path.is_bound(text) {
			return Ok(None);
		}
		if let Some(callable) = self.context.symbols.resolve_callable(text) {
			return self.call_closure(text, &callable, arguments);
		}
		if !self.is_scalar_function(text)? {
			return Ok(None);
		}
		let call = build_call(name, arguments);
		Ok(call)
	}

	fn call_closure(
		&mut self,
		name: &str,
		callable: &Callable,
		arguments: Vec<Expression>,
	) -> Result<Option<Expression>, ValueError> {
		if !callable.captured.is_empty()
			|| callable.return_type.is_some()
			|| callable.parameters.len() != arguments.len()
			|| callable.parameters.iter().any(|parameter| parameter.type_constraint.is_some())
		{
			return Ok(None);
		}
		let parameters = named_parameters(callable, arguments);
		self.nested(name, callable, parameters)
	}

	fn scalar(&mut self, path: &Path, node: &ScalarNode) -> Result<Option<Expression>, ValueError> {
		match node {
			ScalarNode::Variable(variable) => bound_variable(path, variable),
			ScalarNode::Expression(alias) => self.substitute(path, &alias.expression),
		}
	}

	fn is_scalar_function(&mut self, name: &str) -> Result<bool, ValueError> {
		let routines = &self.context.services.routines;
		if routines.get_function(name).is_none()
			|| routines.get_procedure(name).is_some()
			|| routines.get_generator(name).is_some()
		{
			return Ok(false);
		}
		let mut tx = self.rx.reborrow();
		Ok(self.context.services.catalog.find_procedure_by_qualified_name(&mut tx, name)?.is_none())
	}
}

impl Path {
	fn rooted(parameters: Vec<(String, Expression)>) -> Self {
		Self {
			stack: Vec::new(),
			scopes: vec![parameters],
		}
	}

	fn is_bound(&self, name: &str) -> bool {
		lookup(self, strip_dollar_prefix(name)).is_some()
	}
}

fn column_parameters(callable: &Callable) -> Vec<(String, Expression)> {
	callable.parameters
		.iter()
		.map(|parameter| {
			let name = strip_dollar_prefix(parameter.name.text()).to_string();
			let column = parameter_column(&name);
			(name, column)
		})
		.collect()
}

fn named_parameters(callable: &Callable, arguments: Vec<Expression>) -> Vec<(String, Expression)> {
	callable.parameters
		.iter()
		.map(|parameter| strip_dollar_prefix(parameter.name.text()).to_string())
		.zip(arguments)
		.collect()
}

fn returned_expression(end: Option<End>) -> Option<Expression> {
	match end {
		Some(End::Returned(expression)) => Some(expression),
		_ => None,
	}
}

fn build_call(name: &Fragment, arguments: Vec<Expression>) -> Option<Expression> {
	Some(Expression::Call(CallExpression {
		func: IdentExpression(name.clone()),
		args: arguments,
		fragment: name.clone(),
		full_fragment: name.clone(),
	}))
}

fn bound_variable(path: &Path, variable: &VariableNode) -> Result<Option<Expression>, ValueError> {
	let name = variable.variable_expr.name();
	let bound = lookup(path, name);
	Ok(bound)
}

fn lookup(path: &Path, name: &str) -> Option<Expression> {
	path.scopes.iter().rev().find_map(|scope| {
		scope.iter().rev().find(|(bound, _)| bound == name).map(|(_, expression)| expression.clone())
	})
}
