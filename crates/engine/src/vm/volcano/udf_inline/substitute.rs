// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::expression::{
	Expression,
	binary::{
		AddExpression, AndExpression, BetweenExpression, DivExpression, EqExpression, GreaterThanEqExpression,
		GreaterThanExpression, InExpression, LessThanEqExpression, LessThanExpression, MulExpression,
		NotEqExpression, OrExpression, RemExpression, SubExpression, XorExpression,
	},
	compound::{ElseIfExpression, IfExpression, PrefixExpression, TupleExpression},
	constant::CastExpression,
	reference::{CallExpression, VariableExpression},
};
use reifydb_value::error::ValueError;

use crate::vm::volcano::udf_inline::{Inliner, Path, lookup};

impl<'c, 'r, 'tx> Inliner<'c, 'r, 'tx> {
	pub(crate) fn substitute(
		&mut self,
		path: &Path,
		expression: &Expression,
	) -> Result<Option<Expression>, ValueError> {
		match expression {
			Expression::Variable(variable) => bound_value(path, variable),
			Expression::Constant(_) => copy_constant(expression),
			Expression::Alias(alias) => self.substitute(path, &alias.expression),
			Expression::Prefix(prefix) => self.substitute_prefix(path, prefix),
			Expression::Cast(cast) => self.substitute_cast(path, cast),
			Expression::Between(between) => self.substitute_between(path, between),
			Expression::In(list) => self.substitute_in(path, list),
			Expression::Tuple(tuple) => self.substitute_tuple(path, tuple),
			Expression::If(branches) => self.substitute_if(path, branches),
			Expression::Call(call) => self.substitute_call(path, call),
			_ => self.substitute_binary(path, expression),
		}
	}

	fn substitute_prefix(
		&mut self,
		path: &Path,
		prefix: &PrefixExpression,
	) -> Result<Option<Expression>, ValueError> {
		let inner = self.substitute(path, &prefix.expression)?;
		let rebuilt = rebuild_prefix(prefix, inner);
		Ok(rebuilt)
	}

	fn substitute_cast(&mut self, path: &Path, cast: &CastExpression) -> Result<Option<Expression>, ValueError> {
		let inner = self.substitute(path, &cast.expression)?;
		let rebuilt = rebuild_cast(cast, inner);
		Ok(rebuilt)
	}

	fn substitute_between(
		&mut self,
		path: &Path,
		between: &BetweenExpression,
	) -> Result<Option<Expression>, ValueError> {
		let value = self.substitute(path, &between.value)?;
		let bounds = self.pair(path, &between.lower, &between.upper)?;
		let rebuilt = rebuild_between(between, value, bounds);
		Ok(rebuilt)
	}

	fn substitute_in(&mut self, path: &Path, list: &InExpression) -> Result<Option<Expression>, ValueError> {
		let operands = self.pair(path, &list.value, &list.list)?;
		let rebuilt = rebuild_in(list, operands);
		Ok(rebuilt)
	}

	fn substitute_tuple(&mut self, path: &Path, tuple: &TupleExpression) -> Result<Option<Expression>, ValueError> {
		let expressions = self.all(path, &tuple.expressions)?;
		let rebuilt = rebuild_tuple(tuple, expressions);
		Ok(rebuilt)
	}

	fn substitute_if(&mut self, path: &Path, branches: &IfExpression) -> Result<Option<Expression>, ValueError> {
		let Some((condition, then_expr)) = self.pair(path, &branches.condition, &branches.then_expr)? else {
			return Ok(None);
		};
		let Some(else_ifs) = self.substitute_else_ifs(path, &branches.else_ifs)? else {
			return Ok(None);
		};
		let fragment = branches.fragment.clone();
		let rebuilt = IfExpression {
			condition,
			then_expr,
			else_ifs,
			else_expr: None,
			fragment,
		};
		match &branches.else_expr {
			Some(otherwise) => self.substitute_else(path, rebuilt, otherwise),
			None => finish_if(rebuilt),
		}
	}

	fn substitute_else_ifs(
		&mut self,
		path: &Path,
		else_ifs: &[ElseIfExpression],
	) -> Result<Option<Vec<ElseIfExpression>>, ValueError> {
		let mut substituted = empty_list(else_ifs);
		for else_if in else_ifs {
			self.append_else_if(&mut substituted, path, else_if)?;
		}
		Ok(substituted)
	}

	fn append_else_if(
		&mut self,
		substituted: &mut Option<Vec<ElseIfExpression>>,
		path: &Path,
		else_if: &ElseIfExpression,
	) -> Result<(), ValueError> {
		if substituted.is_none() {
			return Ok(());
		}
		let operands = self.pair(path, &else_if.condition, &else_if.then_expr)?;
		let rebuilt = rebuild_else_if(else_if, operands);
		push_or_clear(substituted, rebuilt);
		Ok(())
	}

	fn substitute_else(
		&mut self,
		path: &Path,
		rebuilt: IfExpression,
		otherwise: &Expression,
	) -> Result<Option<Expression>, ValueError> {
		let Some(otherwise) = self.substitute(path, otherwise)? else {
			return Ok(None);
		};
		finish_if_else(rebuilt, otherwise)
	}

	fn substitute_call(&mut self, path: &Path, call: &CallExpression) -> Result<Option<Expression>, ValueError> {
		let Some(arguments) = self.all(path, &call.args)? else {
			return Ok(None);
		};
		self.call(path, &call.func.0, arguments)
	}

	fn substitute_binary(
		&mut self,
		path: &Path,
		expression: &Expression,
	) -> Result<Option<Expression>, ValueError> {
		let Some((left, right)) = split_operands(expression) else {
			return Ok(None);
		};
		let Some((left, right)) = self.pair(path, left, right)? else {
			return Ok(None);
		};
		let rebuilt = rebuild_binary(expression, left, right);
		Ok(rebuilt)
	}

	fn pair(
		&mut self,
		path: &Path,
		left: &Expression,
		right: &Expression,
	) -> Result<Option<(Box<Expression>, Box<Expression>)>, ValueError> {
		let left = self.substitute(path, left)?;
		let right = self.substitute(path, right)?;
		let boxed = box_pair(left, right);
		Ok(boxed)
	}

	fn all(&mut self, path: &Path, expressions: &[Expression]) -> Result<Option<Vec<Expression>>, ValueError> {
		let mut substituted = empty_list(expressions);
		for expression in expressions {
			self.append(&mut substituted, path, expression)?;
		}
		Ok(substituted)
	}

	fn append(
		&mut self,
		substituted: &mut Option<Vec<Expression>>,
		path: &Path,
		expression: &Expression,
	) -> Result<(), ValueError> {
		if substituted.is_none() {
			return Ok(());
		}
		let item = self.substitute(path, expression)?;
		push_or_clear(substituted, item);
		Ok(())
	}
}

type Operands = (Box<Expression>, Box<Expression>);

fn bound_value(path: &Path, variable: &VariableExpression) -> Result<Option<Expression>, ValueError> {
	Ok(lookup(path, variable.name()))
}

fn copy_constant(constant: &Expression) -> Result<Option<Expression>, ValueError> {
	Ok(Some(constant.clone()))
}

fn empty_list<T>(sources: &[T]) -> Option<Vec<T>> {
	Some(Vec::with_capacity(sources.len()))
}

fn push_or_clear<T>(list: &mut Option<Vec<T>>, item: Option<T>) {
	let Some(item) = item else {
		*list = None;
		return;
	};
	if let Some(items) = list {
		items.push(item);
	}
}

fn box_pair(left: Option<Expression>, right: Option<Expression>) -> Option<Operands> {
	Some((Box::new(left?), Box::new(right?)))
}

fn rebuild_prefix(prefix: &PrefixExpression, inner: Option<Expression>) -> Option<Expression> {
	Some(Expression::Prefix(PrefixExpression {
		operator: prefix.operator.clone(),
		expression: Box::new(inner?),
		fragment: prefix.fragment.clone(),
	}))
}

fn rebuild_cast(cast: &CastExpression, inner: Option<Expression>) -> Option<Expression> {
	Some(Expression::Cast(CastExpression {
		expression: Box::new(inner?),
		to: cast.to.clone(),
		fragment: cast.fragment.clone(),
	}))
}

fn rebuild_between(
	between: &BetweenExpression,
	value: Option<Expression>,
	bounds: Option<Operands>,
) -> Option<Expression> {
	let (lower, upper) = bounds?;
	Some(Expression::Between(BetweenExpression {
		value: Box::new(value?),
		lower,
		upper,
		fragment: between.fragment.clone(),
	}))
}

fn rebuild_in(source: &InExpression, operands: Option<Operands>) -> Option<Expression> {
	let (value, list) = operands?;
	Some(Expression::In(InExpression {
		value,
		list,
		negated: source.negated,
		fragment: source.fragment.clone(),
	}))
}

fn rebuild_tuple(tuple: &TupleExpression, expressions: Option<Vec<Expression>>) -> Option<Expression> {
	Some(Expression::Tuple(TupleExpression {
		expressions: expressions?,
		fragment: tuple.fragment.clone(),
	}))
}

fn rebuild_else_if(else_if: &ElseIfExpression, operands: Option<Operands>) -> Option<ElseIfExpression> {
	let (condition, then_expr) = operands?;
	Some(ElseIfExpression {
		condition,
		then_expr,
		fragment: else_if.fragment.clone(),
	})
}

fn finish_if(rebuilt: IfExpression) -> Result<Option<Expression>, ValueError> {
	Ok(Some(Expression::If(rebuilt)))
}

fn finish_if_else(mut rebuilt: IfExpression, otherwise: Expression) -> Result<Option<Expression>, ValueError> {
	rebuilt.else_expr = Some(Box::new(otherwise));
	Ok(Some(Expression::If(rebuilt)))
}

fn split_operands(expression: &Expression) -> Option<(&Expression, &Expression)> {
	match expression {
		Expression::Add(operation) => Some((&operation.left, &operation.right)),
		Expression::Sub(operation) => Some((&operation.left, &operation.right)),
		Expression::Mul(operation) => Some((&operation.left, &operation.right)),
		Expression::Div(operation) => Some((&operation.left, &operation.right)),
		Expression::Rem(operation) => Some((&operation.left, &operation.right)),
		Expression::Equal(operation) => Some((&operation.left, &operation.right)),
		Expression::NotEqual(operation) => Some((&operation.left, &operation.right)),
		Expression::LessThan(operation) => Some((&operation.left, &operation.right)),
		Expression::LessThanEqual(operation) => Some((&operation.left, &operation.right)),
		Expression::GreaterThan(operation) => Some((&operation.left, &operation.right)),
		Expression::GreaterThanEqual(operation) => Some((&operation.left, &operation.right)),
		Expression::And(operation) => Some((&operation.left, &operation.right)),
		Expression::Or(operation) => Some((&operation.left, &operation.right)),
		Expression::Xor(operation) => Some((&operation.left, &operation.right)),
		_ => None,
	}
}

fn rebuild_binary(expression: &Expression, left: Box<Expression>, right: Box<Expression>) -> Option<Expression> {
	match expression {
		Expression::Add(_)
		| Expression::Sub(_)
		| Expression::Mul(_)
		| Expression::Div(_)
		| Expression::Rem(_) => rebuild_arithmetic(expression, left, right),
		Expression::And(_) | Expression::Or(_) | Expression::Xor(_) => rebuild_logic(expression, left, right),
		_ => rebuild_comparison(expression, left, right),
	}
}

fn rebuild_arithmetic(expression: &Expression, left: Box<Expression>, right: Box<Expression>) -> Option<Expression> {
	let rebuilt = match expression {
		Expression::Add(operation) => Expression::Add(AddExpression {
			left,
			right,
			fragment: operation.fragment.clone(),
		}),
		Expression::Sub(operation) => Expression::Sub(SubExpression {
			left,
			right,
			fragment: operation.fragment.clone(),
		}),
		Expression::Mul(operation) => Expression::Mul(MulExpression {
			left,
			right,
			fragment: operation.fragment.clone(),
		}),
		Expression::Div(operation) => Expression::Div(DivExpression {
			left,
			right,
			fragment: operation.fragment.clone(),
		}),
		Expression::Rem(operation) => Expression::Rem(RemExpression {
			left,
			right,
			fragment: operation.fragment.clone(),
		}),
		_ => return None,
	};
	Some(rebuilt)
}

fn rebuild_logic(expression: &Expression, left: Box<Expression>, right: Box<Expression>) -> Option<Expression> {
	let rebuilt = match expression {
		Expression::And(operation) => Expression::And(AndExpression {
			left,
			right,
			fragment: operation.fragment.clone(),
		}),
		Expression::Or(operation) => Expression::Or(OrExpression {
			left,
			right,
			fragment: operation.fragment.clone(),
		}),
		Expression::Xor(operation) => Expression::Xor(XorExpression {
			left,
			right,
			fragment: operation.fragment.clone(),
		}),
		_ => return None,
	};
	Some(rebuilt)
}

fn rebuild_comparison(expression: &Expression, left: Box<Expression>, right: Box<Expression>) -> Option<Expression> {
	let rebuilt = match expression {
		Expression::Equal(operation) => Expression::Equal(EqExpression {
			left,
			right,
			fragment: operation.fragment.clone(),
		}),
		Expression::NotEqual(operation) => Expression::NotEqual(NotEqExpression {
			left,
			right,
			fragment: operation.fragment.clone(),
		}),
		Expression::LessThan(operation) => Expression::LessThan(LessThanExpression {
			left,
			right,
			fragment: operation.fragment.clone(),
		}),
		Expression::LessThanEqual(operation) => Expression::LessThanEqual(LessThanEqExpression {
			left,
			right,
			fragment: operation.fragment.clone(),
		}),
		Expression::GreaterThan(operation) => Expression::GreaterThan(GreaterThanExpression {
			left,
			right,
			fragment: operation.fragment.clone(),
		}),
		Expression::GreaterThanEqual(operation) => Expression::GreaterThanEqual(GreaterThanEqExpression {
			left,
			right,
			fragment: operation.fragment.clone(),
		}),
		_ => return None,
	};
	Some(rebuilt)
}
