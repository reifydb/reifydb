// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::expression::{
	Expression,
	reference::{CallExpression, IdentExpression},
};
use reifydb_evaluate::stack::{Callable, strip_dollar_prefix};
use reifydb_rql::nodes::ScalarNode;
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{error::ValueError, fragment::Fragment};

use crate::vm::volcano::{branch_count::BranchCount, query::QueryContext, udf_inline::expression::parameter_column};

mod expression;
mod substitute;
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
		let parameters = callable
			.parameters
			.iter()
			.map(|parameter| {
				let name = strip_dollar_prefix(parameter.name.text()).to_string();
				let column = parameter_column(&name);
				(name, column)
			})
			.collect();
		self.nested(name, callable, parameters)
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
		let parameters = callable
			.parameters
			.iter()
			.map(|parameter| strip_dollar_prefix(parameter.name.text()).to_string())
			.zip(arguments)
			.collect();
		self.nested(name, callable, parameters)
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
		self.active.push(name.to_string());
		let start = Path {
			stack: Vec::new(),
			scopes: vec![parameters],
		};
		let end = self.walk(&callable.body, 0, None, start);
		self.active.pop();
		Ok(match end? {
			Some(End::Returned(expression)) => Some(expression),
			_ => None,
		})
	}

	fn call(
		&mut self,
		path: &Path,
		name: &Fragment,
		arguments: Vec<Expression>,
	) -> Result<Option<Expression>, ValueError> {
		let text = name.text();
		if lookup(path, strip_dollar_prefix(text)).is_some() {
			return Ok(None);
		}
		if let Some(callable) = self.context.symbols.resolve_callable(text) {
			if !callable.captured.is_empty()
				|| callable.return_type.is_some()
				|| callable.parameters.len() != arguments.len()
				|| callable.parameters.iter().any(|parameter| parameter.type_constraint.is_some())
			{
				return Ok(None);
			}
			let parameters = callable
				.parameters
				.iter()
				.map(|parameter| strip_dollar_prefix(parameter.name.text()).to_string())
				.zip(arguments)
				.collect();
			return self.nested(text, &callable, parameters);
		}
		if !self.is_scalar_function(text)? {
			return Ok(None);
		}
		Ok(Some(Expression::Call(CallExpression {
			func: IdentExpression(name.clone()),
			args: arguments,
			fragment: name.clone(),
			full_fragment: name.clone(),
		})))
	}

	fn scalar(&mut self, path: &Path, node: &ScalarNode) -> Result<Option<Expression>, ValueError> {
		match node {
			ScalarNode::Variable(variable) => Ok(lookup(path, variable.variable_expr.name())),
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

fn lookup(path: &Path, name: &str) -> Option<Expression> {
	path.scopes.iter().rev().find_map(|scope| {
		scope.iter().rev().find(|(bound, _)| bound == name).map(|(_, expression)| expression.clone())
	})
}
