// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

mod branch;
mod call;
mod member;
mod operator;

use reifydb_codec::row::view::{RowOverlayIndex, RowSlot, value_heap_size};
use reifydb_model::{error::diagnostic::query::column_not_found, internal_error};
use reifydb_rql_expression::{
	Expression,
	compound::PrefixOperator,
	constant::AccessObjectExpression,
	reference::{ColumnExpression, ParameterExpression, VariableExpression},
};
use reifydb_rql_syntax::print::expression::display_label;
use reifydb_value::{
	error,
	error::{BinaryOp, ValueError},
	value::{
		Value,
		decimal::arith::ArithOp,
		value_type::{ValueType, field::FieldType},
	},
};

use crate::{
	expression::{
		compile::{variable_field_scalar, variable_scalar},
		constant::constant_value,
		context::EvalContext,
	},
	memory::Held,
	stack::{Variable, is_untyped_scalar},
	tree::{Construct, Kind, Layout, Logic, Node, Tree, cell::Shape},
};

pub(crate) fn bind(expression: &Expression, layout: &Layout, ctx: &EvalContext) -> Result<Tree, ValueError> {
	let mut binder = Binder {
		ctx,
		layout,
		reads: Vec::new(),
		held: Vec::new(),
	};
	let root = binder.node(expression)?;
	Ok(Tree {
		root,
		reads: binder.reads,
		memory: ctx.symbols.memory().clone(),
		_held: binder.held,
	})
}

struct Binder<'c, 'a> {
	ctx: &'c EvalContext<'a>,
	layout: &'c Layout<'c>,
	reads: Vec<usize>,
	held: Vec<Held>,
}

impl Node {
	pub(crate) fn new(kind: Kind, field: (String, FieldType)) -> Result<Self, ValueError> {
		let shape = Shape::of(&field.1);
		Ok(Node::shaped(kind, field, shape))
	}

	pub(crate) fn untyped(kind: Kind, name: &str) -> Result<Self, ValueError> {
		Ok(Node::shaped(kind, (name.to_string(), FieldType::none_only()), Shape::Untyped))
	}

	fn shaped(kind: Kind, field: (String, FieldType), shape: Shape) -> Self {
		Self {
			kind,
			none: shape.none(),
			shape,
			field,
		}
	}

	fn constant(value: Value, field: (String, FieldType)) -> Result<Self, ValueError> {
		match is_untyped_scalar(&value, &field.1) {
			true => Node::untyped(Kind::Constant(value), &field.0),
			false => Node::new(Kind::Constant(value), field),
		}
	}

	pub(crate) fn renamed(self, name: &str) -> Result<Self, ValueError> {
		Ok(Node::shaped(self.kind, (name.to_string(), self.field.1), self.shape))
	}

	pub(crate) fn is_untyped(&self) -> bool {
		matches!(self.shape, Shape::Untyped)
	}

	pub(crate) fn inner_type(&self) -> Result<ValueType, ValueError> {
		match self.is_untyped() {
			false => Ok(self.field.1.value_type.clone()),
			true => Err(internal_error!("operand {} has no value type", self.field.0)),
		}
	}

	pub(crate) fn is_nullable(&self) -> bool {
		self.field.1.optional
	}
}

fn bool_field(name: &str, nullable: bool) -> (String, FieldType) {
	typed_field(name, ValueType::Bool, nullable)
}

fn typed_field(name: &str, value_type: ValueType, nullable: bool) -> (String, FieldType) {
	(
		name.to_string(),
		FieldType {
			optional: nullable,
			..FieldType::from(value_type)
		},
	)
}

fn value_field(value: &Value) -> FieldType {
	match value {
		Value::None {
			inner,
		} => FieldType {
			optional: true,
			..FieldType::from(inner.clone())
		},
		Value::Any(inner) if inner.is_none() => FieldType::none_only(),
		Value::Any(_) | Value::Type(_) => FieldType::from(ValueType::Any),
		other => FieldType::from(other.get_type()),
	}
}

fn constant_of(name: &str, value: Value) -> Result<Node, ValueError> {
	let field_type = value_field(&value);
	Node::constant(value, (name.to_string(), field_type))
}

fn scalar_constant(name: &str, value: Value, field_type: &FieldType) -> Result<Node, ValueError> {
	Node::constant(value, (name.to_string(), field_type.clone()))
}

fn none_bool(name: &str) -> Result<Node, ValueError> {
	Node::new(
		Kind::Constant(Value::None {
			inner: ValueType::Bool,
		}),
		bool_field(name, true),
	)
}

impl Binder<'_, '_> {
	fn hold(&mut self, value: &Value) -> Result<(), ValueError> {
		let bytes = value_heap_size(value);
		if bytes > 0 {
			self.held.push(self.ctx.symbols.memory().hold(bytes));
		}
		self.ctx.symbols.memory().check()
	}

	fn slot(&mut self, index: usize) -> Result<RowSlot, ValueError> {
		let position = match self.reads.iter().position(|read| *read == index) {
			Some(position) => position,
			None => {
				self.reads.push(index);
				self.reads.len() - 1
			}
		};
		Ok(RowSlot::Overlay(RowOverlayIndex::try_from(position)?))
	}

	fn node(&mut self, expression: &Expression) -> Result<Node, ValueError> {
		match expression {
			Expression::Column(column) => Ok(self.column(column)?),
			Expression::AccessSource(access) => Ok(self.access(access)?),
			Expression::LiftedLiteral(_) => Err(internal_error!(
				"a lifted literal reached the binder before the copy step restored it"
			)),
			Expression::Constant(constant) => {
				let (value, field_type) = constant_value(constant)?;
				Ok(Node::constant(value, (display_label(expression).text().to_string(), field_type))?)
			}
			Expression::Prefix(prefix) => match prefix.operator {
				PrefixOperator::Not(_) => self.not(expression, prefix),
				PrefixOperator::Minus(_) | PrefixOperator::Plus(_) => self.prefix(expression, prefix),
			},
			Expression::And(e) => {
				self.logical(expression, (&e.left, &e.right), &e.full_fragment_owned(), Logic::And)
			}
			Expression::Or(e) => {
				self.logical(expression, (&e.left, &e.right), &e.full_fragment_owned(), Logic::Or)
			}
			Expression::Equal(e) => self.compare(
				display_label(expression).text(),
				(&e.left, &e.right),
				|| e.full_fragment_owned(),
				BinaryOp::Equal,
			),
			Expression::NotEqual(e) => self.compare(
				display_label(expression).text(),
				(&e.left, &e.right),
				|| e.full_fragment_owned(),
				BinaryOp::NotEqual,
			),
			Expression::LessThan(e) => self.compare(
				display_label(expression).text(),
				(&e.left, &e.right),
				|| e.full_fragment_owned(),
				BinaryOp::LessThan,
			),
			Expression::LessThanEqual(e) => self.compare(
				display_label(expression).text(),
				(&e.left, &e.right),
				|| e.full_fragment_owned(),
				BinaryOp::LessThanEqual,
			),
			Expression::GreaterThan(e) => self.compare(
				display_label(expression).text(),
				(&e.left, &e.right),
				|| e.full_fragment_owned(),
				BinaryOp::GreaterThan,
			),
			Expression::GreaterThanEqual(e) => self.compare(
				display_label(expression).text(),
				(&e.left, &e.right),
				|| e.full_fragment_owned(),
				BinaryOp::GreaterThanEqual,
			),
			Expression::Between(e) => self.between(expression, e),
			Expression::Add(e) => {
				self.arith(expression, (&e.left, &e.right), e.full_fragment_owned(), ArithOp::Add)
			}
			Expression::Sub(e) => {
				self.arith(expression, (&e.left, &e.right), e.full_fragment_owned(), ArithOp::Sub)
			}
			Expression::Mul(e) => {
				self.arith(expression, (&e.left, &e.right), e.full_fragment_owned(), ArithOp::Mul)
			}
			Expression::Div(e) => {
				self.arith(expression, (&e.left, &e.right), e.full_fragment_owned(), ArithOp::Div)
			}
			Expression::Rem(e) => {
				self.arith(expression, (&e.left, &e.right), e.full_fragment_owned(), ArithOp::Rem)
			}
			Expression::Call(call) => self.call(expression, call),
			Expression::Variable(variable) => Ok(self.variable(variable)?),
			Expression::Parameter(parameter) => Ok(self.parameter(parameter)?),
			Expression::FieldAccess(access) => match access.object.as_ref() {
				Expression::Variable(variable) => {
					let (value, field_type) =
						variable_field_scalar(self.ctx, variable, access.field.text())?;
					self.hold(&value)?;
					Ok(scalar_constant(access.field.text(), value, &field_type)?)
				}
				_ => self.field_access(expression, access),
			},
			Expression::Alias(alias) => Ok(self.node(&alias.expression)?.renamed(alias.alias.name())?),
			Expression::Cast(cast) => self.cast(expression, cast),
			Expression::In(e) => self.membership(e),
			Expression::If(e) => self.conditional(e),
			Expression::Xor(e) => self.xor(expression, e),
			Expression::Tuple(e) => {
				self.construct(Construct::Tuple, e.expressions.iter().collect(), &e.fragment)
			}
			Expression::List(e) => {
				self.construct(Construct::List, e.expressions.items().iter().collect(), &e.fragment)
			}
			Expression::Record(e) => self.construct(
				Construct::Record(e.fields.iter().map(|(name, _)| name.text().to_string()).collect()),
				e.fields.iter().map(|(_, expression)| expression).collect(),
				&e.fragment,
			),
			Expression::Map(e) => self.projection(&e.expressions),
			Expression::Extend(e) => self.projection(&e.expressions),
			Expression::Contains(e) => self.contains(e),
			Expression::IsVariant(e) => Ok(self.is_variant(e)?),
		}
	}

	fn column(&mut self, column: &ColumnExpression) -> Result<Node, ValueError> {
		let name = column.0.name.text();
		if let Some(index) = self.layout.resolve(name) {
			let (column_name, field_type) = self.layout.field(index);
			let field = match column_name.starts_with('#') {
				true => (column.0.label().text().to_string(), field_type),
				false => (column_name, field_type),
			};
			return self.read(index, field);
		}
		if let Some((value, field_type)) = self.ctx.symbols.get(name).and_then(Variable::as_scalar) {
			self.hold(value)?;
			return scalar_constant(name, value.clone(), field_type);
		}
		Err(error!(column_not_found(column.0.name.clone())))
	}

	fn access(&mut self, access: &AccessObjectExpression) -> Result<Node, ValueError> {
		let index = self.layout.access(access)?;
		let field = self.layout.field(index);
		self.read(index, field)
	}

	fn read(&mut self, index: usize, field: (String, FieldType)) -> Result<Node, ValueError> {
		let kind = Kind::Slot(self.slot(index)?);
		match self.layout.is_untyped(index) {
			true => Node::untyped(kind, &field.0),
			false => Node::new(kind, field),
		}
	}

	fn variable(&mut self, variable: &VariableExpression) -> Result<Node, ValueError> {
		let (value, field_type) = variable_scalar(self.ctx, variable)?;
		self.hold(&value)?;
		scalar_constant(variable.name(), value, &field_type)
	}

	fn parameter(&mut self, parameter: &ParameterExpression) -> Result<Node, ValueError> {
		let fragment = match parameter {
			ParameterExpression::Ordinal {
				fragment,
			}
			| ParameterExpression::Named {
				fragment,
			} => fragment.clone(),
		};
		self.variable(&VariableExpression {
			fragment,
		})
	}
}

#[cfg(test)]
mod tests;
