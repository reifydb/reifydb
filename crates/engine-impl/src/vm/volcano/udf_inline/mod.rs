// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::mem::{replace, size_of};

use reifydb_rql_evaluate::stack::{Callable, ClosureValue, Variable, captured::Captured, strip_dollar_prefix};
use reifydb_rql_expression::{
	Expression,
	reference::{CallExpression, IdentExpression},
};
use reifydb_rql_plan::{
	instruction::{CompiledFunction, Instruction},
	nodes::{FunctionParameter, ScalarNode},
};
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::{error::ValueError, fragment::Fragment};

use crate::vm::volcano::{
	branch_count::BranchCount,
	copied_bytes::CopiedBytes,
	query::{QueryContext, eval_context_from_query},
	udf_inline::{
		expression::{parameter_column, typed_constant},
		owed::Owed,
		stepped::{Stepped, Steps},
	},
};

mod expression;
pub(crate) mod owed;
pub(crate) mod stepped;
mod substitute;
mod trace;
mod walk;

#[derive(Clone)]
pub(crate) struct Path {
	stack: Vec<Expression>,
	scopes: Vec<Vec<(String, Expression)>>,
	owed: Owed,
}

pub(crate) enum End {
	Returned(Expression),
	Reached(Path),
}

pub(crate) struct Inliner<'c, 'r, 'tx> {
	context: &'c QueryContext,
	rx: &'r mut Transaction<'tx>,
	fragment: Fragment,
	branches: BranchCount,
	copied: CopiedBytes,
	captured: Option<&'c Captured>,
	steps: Option<Steps>,
	depth: usize,
}

struct Body<'c> {
	parameters: &'c [FunctionParameter],
	instructions: &'c [Instruction],
	captured: Option<&'c Captured>,
}

impl<'c, 'r, 'tx> Inliner<'c, 'r, 'tx> {
	pub(crate) fn new(context: &'c QueryContext, rx: &'r mut Transaction<'tx>, fragment: &Fragment) -> Self {
		Self {
			context,
			rx,
			fragment: fragment.clone(),
			branches: BranchCount::ZERO,
			copied: CopiedBytes::ZERO,
			captured: None,
			steps: None,
			depth: 0,
		}
	}

	pub(crate) fn stepped(&mut self, callable: &'c Callable) -> Result<Option<Stepped>, ValueError> {
		self.steps = Some(Steps::new());
		let parameters = column_parameters(&callable.parameters);
		let result = self.nested(Body::of_callable(callable), parameters)?;
		let steps = self.steps.take();
		let (Some(result), Some(steps)) = (self.keep_repeatable(result), steps) else {
			return Ok(None);
		};
		let stepped = steps.finish(result);
		let is_repeatable =
			stepped.steps.iter().all(|step| self.keep_repeatable(Some(step.value.clone())).is_some());
		Ok(is_repeatable.then_some(stepped))
	}

	pub(crate) fn body(&mut self, callable: &'c Callable) -> Result<Option<Expression>, ValueError> {
		let parameters = column_parameters(&callable.parameters);
		let body = self.nested(Body::of_callable(callable), parameters)?;
		Ok(self.keep_repeatable(body))
	}

	pub(crate) fn spliced(
		&mut self,
		callable: &'c Callable,
		arguments: Vec<Expression>,
	) -> Result<Option<Expression>, ValueError> {
		let parameters = named_parameters(&callable.parameters, arguments);
		let body = self.nested(Body::of_callable(callable), parameters)?;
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
		body: Body<'c>,
		parameters: Vec<(String, Expression)>,
	) -> Result<Option<Expression>, ValueError> {
		if !self.may_copy(size_of::<Expression>()) {
			return Ok(None);
		}
		let start = Path::rooted(parameters);
		let outer = replace(&mut self.captured, body.captured);
		self.depth += 1;
		let end = self.walk(body.instructions, 0, None, start);
		self.depth -= 1;
		self.captured = outer;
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
		let context = self.context;
		if let Some(function) = context.symbols.get_function(text) {
			if function.return_type.is_some() {
				return Ok(None);
			}
			return self.call_body(Body::of_function(function), arguments);
		}
		match self.captured_variable(text) {
			Some(Variable::Closure(closure)) => {
				return self.call_body(Body::of_closure(closure), arguments);
			}
			Some(_) => return Ok(None),
			None => {}
		}
		if !self.is_scalar_function(text)? {
			return Ok(None);
		}
		let call = build_call(name, arguments);
		Ok(call)
	}

	fn call_body(&mut self, body: Body<'c>, arguments: Vec<Expression>) -> Result<Option<Expression>, ValueError> {
		if body.parameters.len() != arguments.len()
			|| body.parameters.iter().any(|parameter| parameter.type_constraint.is_some())
		{
			return Ok(None);
		}
		let parameters = named_parameters(body.parameters, arguments);
		self.nested(body, parameters)
	}

	fn variable(&mut self, path: &Path, name: &str) -> Option<Expression> {
		let value = lookup(path, name).or_else(|| self.captured_constant(name))?;
		self.may_copy(byte_size(&value)).then_some(value)
	}

	fn captured_variable(&self, name: &str) -> Option<&'c Variable> {
		self.captured?.get(strip_dollar_prefix(name)).map(|shared| shared.variable())
	}

	fn captured_constant(&self, name: &str) -> Option<Expression> {
		let (value, field_type) = self.captured_variable(name)?.as_scalar()?;
		let session = eval_context_from_query(self.context);
		typed_constant(value, field_type, &session.with_eval_empty())
	}

	fn may_copy(&mut self, bytes: usize) -> bool {
		self.copied = self.copied.plus(bytes);
		self.copied <= CopiedBytes::MAX
	}

	fn scalar(&mut self, path: &Path, node: &ScalarNode) -> Result<Option<Expression>, ValueError> {
		match node {
			ScalarNode::Variable(variable) => Ok(self.variable(path, variable.variable_expr.name())),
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

impl<'c> Body<'c> {
	fn of_callable(callable: &'c Callable) -> Self {
		Self {
			parameters: &callable.parameters,
			instructions: &callable.body,
			captured: Some(&callable.captured),
		}
	}

	fn of_function(function: &'c CompiledFunction) -> Self {
		Self {
			parameters: &function.parameters,
			instructions: &function.body,
			captured: None,
		}
	}

	fn of_closure(closure: &'c ClosureValue) -> Self {
		Self {
			parameters: &closure.def.parameters,
			instructions: &closure.def.body,
			captured: Some(&closure.captured),
		}
	}
}

impl Path {
	fn rooted(parameters: Vec<(String, Expression)>) -> Self {
		let owed = Owed::new(&parameters);
		Self {
			owed,
			stack: Vec::new(),
			scopes: vec![parameters],
		}
	}

	fn is_bound(&self, name: &str) -> bool {
		lookup(self, strip_dollar_prefix(name)).is_some()
	}
}

fn column_parameters(parameters: &[FunctionParameter]) -> Vec<(String, Expression)> {
	parameters
		.iter()
		.map(|parameter| {
			let name = strip_dollar_prefix(parameter.name.text()).to_string();
			let column = parameter_column(&name);
			(name, column)
		})
		.collect()
}

fn named_parameters(parameters: &[FunctionParameter], arguments: Vec<Expression>) -> Vec<(String, Expression)> {
	parameters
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

fn byte_size(expression: &Expression) -> usize {
	let mut bytes = 0;
	expression.visit(|node| {
		bytes += size_of::<Expression>();
		if let Expression::Constant(constant) = node {
			bytes += constant.fragment().text().len();
		}
	});
	bytes
}

fn build_call(name: &Fragment, arguments: Vec<Expression>) -> Option<Expression> {
	Some(Expression::Call(CallExpression {
		func: IdentExpression(name.clone()),
		args: arguments,
		fragment: name.clone(),
		full_fragment: name.clone(),
	}))
}

fn lookup(path: &Path, name: &str) -> Option<Expression> {
	path.scopes.iter().rev().find_map(|scope| {
		scope.iter().rev().find(|(bound, _)| bound == name).map(|(_, expression)| expression.clone())
	})
}
