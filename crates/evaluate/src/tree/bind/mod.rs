// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

mod branch;
mod call;
mod member;
mod operator;

use reifydb_codec::row::view::{RowOverlayIndex, RowSlot};
use reifydb_core::{
	error::diagnostic::query::column_not_found,
	expression::{
		Expression,
		compound::PrefixOperator,
		constant::AccessObjectExpression,
		name::display_label,
		reference::{ColumnExpression, ParameterExpression, VariableExpression},
	},
	internal_error,
	value::arith::ArithOp,
};
use reifydb_value::{
	error,
	error::{BinaryOp, ValueError},
	value::{
		Value,
		constraint::{precision::Precision, scale::Scale},
		value_type::{ValueType, field::FieldType},
	},
};

use crate::{
	expression::{
		compile::{variable_field_scalar, variable_scalar},
		constant::constant_value,
		context::EvalContext,
	},
	stack::Variable,
	tree::{Construct, Kind, Layout, Logic, Node, Tree, cell::Shape},
};

pub(crate) fn bind(expression: &Expression, layout: &Layout, ctx: &EvalContext) -> Result<Tree, ValueError> {
	let mut binder = Binder {
		ctx,
		layout,
		reads: Vec::new(),
	};
	let root = binder.node(expression)?;
	Ok(Tree {
		root,
		reads: binder.reads,
	})
}

pub(super) struct Binder<'c, 'a> {
	pub(super) ctx: &'c EvalContext<'a>,
	pub(super) layout: &'c Layout,
	pub(super) reads: Vec<usize>,
}

impl Node {
	pub(crate) fn new(kind: Kind, field: (String, FieldType)) -> Result<Self, ValueError> {
		let shape = Shape::of(&field.1);
		Ok(Self {
			kind,
			none: shape.none(),
			shape,
			field,
		})
	}

	pub(crate) fn renamed(self, name: &str) -> Result<Self, ValueError> {
		let field_type = self.field.1;
		Node::new(self.kind, (name.to_string(), field_type))
	}

	pub(crate) fn is_untyped(&self) -> bool {
		matches!(self.shape, Shape::Untyped)
	}

	pub(crate) fn inner_type(&self) -> Result<ValueType, ValueError> {
		match &self.field.1.value_type {
			Some(value_type) => Ok(value_type.inner_type().clone()),
			None => Err(internal_error!("operand {} has no value type", self.field.0)),
		}
	}

	pub(crate) fn is_nullable(&self) -> bool {
		is_optional(&self.field.1)
	}
}

fn is_optional(field_type: &FieldType) -> bool {
	matches!(field_type.value_type, None | Some(ValueType::Option(_)))
}

fn base_type(field_type: &FieldType) -> ValueType {
	match &field_type.value_type {
		Some(ValueType::Option(inner)) => inner.as_ref().clone(),
		Some(other) => other.clone(),
		None => ValueType::Any,
	}
}

fn view_type(field_type: &FieldType) -> ValueType {
	let base = base_type(field_type);
	match is_optional(field_type) {
		true => ValueType::Option(Box::new(base)),
		false => base,
	}
}

fn bool_field(name: &str, nullable: bool) -> (String, FieldType) {
	typed_field(name, ValueType::Bool, nullable)
}

fn typed_field(name: &str, value_type: ValueType, nullable: bool) -> (String, FieldType) {
	let value_type = match nullable {
		true => ValueType::Option(Box::new(value_type)),
		false => value_type,
	};
	(name.to_string(), FieldType::from(value_type))
}

fn value_field(value: &Value) -> FieldType {
	match value {
		Value::Decimal(decimal) => {
			FieldType::from(ValueType::decimal(Precision::MAX, Scale::new(decimal.scale())))
		}
		Value::None {
			inner: ValueType::Any,
		} => FieldType::default(),
		Value::None {
			inner,
		} => FieldType::from(ValueType::Option(Box::new(inner.inner_type().clone()))),
		Value::Any(inner) if matches!(inner.as_ref(), Value::None { .. }) => {
			FieldType::from(ValueType::Option(Box::new(ValueType::Any)))
		}
		Value::Any(_) | Value::Type(_) | Value::List(_) | Value::Record(_) | Value::Tuple(_) => {
			FieldType::from(ValueType::Any)
		}
		other => FieldType::from(other.get_type()),
	}
}

fn constant_of(name: &str, value: Value) -> Result<Node, ValueError> {
	let field_type = value_field(&value);
	Node::new(Kind::Constant(value), (name.to_string(), field_type))
}

fn scalar_constant(name: &str, value: Value, field_type: &FieldType) -> Result<Node, ValueError> {
	Node::new(Kind::Constant(value), (name.to_string(), field_type.clone()))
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
	pub(super) fn slot(&mut self, index: usize) -> Result<RowSlot, ValueError> {
		let position = match self.reads.iter().position(|read| *read == index) {
			Some(position) => position,
			None => {
				self.reads.push(index);
				self.reads.len() - 1
			}
		};
		Ok(RowSlot::Overlay(RowOverlayIndex::try_from(position)?))
	}

	pub(super) fn node(&mut self, expression: &Expression) -> Result<Node, ValueError> {
		match expression {
			Expression::Column(column) => Ok(self.column(column)?),
			Expression::AccessSource(access) => Ok(self.access(access)?),
			Expression::Constant(constant) => {
				let (value, field_type) = constant_value(constant)?;
				Ok(Node::new(
					Kind::Constant(value),
					(display_label(expression).text().to_string(), field_type),
				)?)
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
			Expression::Equal(e) => {
				self.compare(expression, (&e.left, &e.right), e.full_fragment_owned(), BinaryOp::Equal)
			}
			Expression::NotEqual(e) => self.compare(
				expression,
				(&e.left, &e.right),
				e.full_fragment_owned(),
				BinaryOp::NotEqual,
			),
			Expression::LessThan(e) => self.compare(
				expression,
				(&e.left, &e.right),
				e.full_fragment_owned(),
				BinaryOp::LessThan,
			),
			Expression::LessThanEqual(e) => self.compare(
				expression,
				(&e.left, &e.right),
				e.full_fragment_owned(),
				BinaryOp::LessThanEqual,
			),
			Expression::GreaterThan(e) => self.compare(
				expression,
				(&e.left, &e.right),
				e.full_fragment_owned(),
				BinaryOp::GreaterThan,
			),
			Expression::GreaterThanEqual(e) => self.compare(
				expression,
				(&e.left, &e.right),
				e.full_fragment_owned(),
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
			Expression::Type(ty) => Ok(constant_of(ty.fragment.text(), Value::Type(ty.ty.clone()))?),
			Expression::FieldAccess(access) => match access.object.as_ref() {
				Expression::Variable(variable) => {
					let (value, field_type) =
						variable_field_scalar(self.ctx, variable, access.field.text())?;
					Ok(scalar_constant(access.field.text(), value, &field_type)?)
				}
				_ => self.field_access(expression, access),
			},
			Expression::Alias(alias) => Ok(self.node(&alias.expression)?.renamed(alias.alias.name())?),
			Expression::Cast(cast) => self.cast(expression, cast),
			Expression::In(e) => self.membership(expression, e),
			Expression::If(e) => self.conditional(e),
			Expression::Xor(e) => self.xor(expression, e),
			Expression::Tuple(e) => {
				self.construct(Construct::Tuple, e.expressions.iter().collect(), &e.fragment)
			}
			Expression::List(e) => {
				self.construct(Construct::List, e.expressions.iter().collect(), &e.fragment)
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

	pub(super) fn column(&mut self, column: &ColumnExpression) -> Result<Node, ValueError> {
		let name = column.0.name.text();
		if let Some(index) = self.layout.resolve(name) {
			let (column_name, field_type) = self.layout.field(index);
			let field = match column_name.starts_with('#') {
				true => (name.to_string(), field_type),
				false => (column_name, field_type),
			};
			return Node::new(Kind::Slot(self.slot(index)?), field);
		}
		if let Some((value, field_type)) = self.ctx.symbols.get(name).and_then(Variable::as_scalar) {
			return scalar_constant(name, value.clone(), field_type);
		}
		Err(error!(column_not_found(column.0.name.clone())))
	}

	pub(super) fn access(&mut self, access: &AccessObjectExpression) -> Result<Node, ValueError> {
		let index = self.layout.access(access)?;
		let field = self.layout.field(index);
		Node::new(Kind::Slot(self.slot(index)?), field)
	}

	pub(super) fn variable(&mut self, variable: &VariableExpression) -> Result<Node, ValueError> {
		let (value, field_type) = variable_scalar(self.ctx, variable)?;
		scalar_constant(variable.name(), value, &field_type)
	}

	pub(super) fn parameter(&mut self, parameter: &ParameterExpression) -> Result<Node, ValueError> {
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
