// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

mod branch;
mod call;
mod member;
mod operator;

use std::sync::Arc;

use arrow_array::{ArrayRef, new_empty_array};
use arrow_schema::FieldRef;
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
	value::column::arith::ArithOp,
};
use reifydb_value::{
	error,
	error::{BinaryOp, ValueError},
	value::{
		Value,
		column_view::ColumnView,
		system_columns::is_system_field,
		value_type::{
			ValueType,
			field::{FieldType, from_field, to_field},
		},
	},
};

use crate::{
	expression::{
		compile::{type_column, variable_field_scalar, variable_scalar},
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
	pub(crate) fn new(kind: Kind, field: FieldRef) -> Result<Self, ValueError> {
		let shape = Shape::of(&field)?;
		Ok(Self {
			kind,
			none: shape.none(),
			shape,
			field,
		})
	}

	pub(crate) fn renamed(self, name: &str) -> Result<Self, ValueError> {
		let field = Arc::new(self.field.as_ref().clone().with_name(name));
		Node::new(self.kind, field)
	}

	pub(crate) fn is_untyped(&self) -> bool {
		matches!(self.shape, Shape::Untyped)
	}

	pub(crate) fn inner_type(&self) -> Result<ValueType, ValueError> {
		match from_field(&self.field)?.value_type {
			Some(value_type) => Ok(value_type.inner_type().clone()),
			None => Err(internal_error!("operand {} has no value type", self.field.name())),
		}
	}

	pub(crate) fn is_nullable(&self) -> bool {
		self.field.is_nullable()
	}
}

fn empty_of(field: &FieldRef) -> (FieldRef, ArrayRef) {
	(field.clone(), new_empty_array(field.data_type()))
}

fn base_type(field: &FieldRef) -> Result<ValueType, ValueError> {
	Ok(match from_field(field)?.value_type {
		Some(ValueType::Option(inner)) => *inner,
		Some(other) => other,
		None => ValueType::Any,
	})
}

fn view_type(field: &FieldRef) -> Result<ValueType, ValueError> {
	let base = base_type(field)?;
	Ok(match field.is_nullable() {
		true => ValueType::Option(Box::new(base)),
		false => base,
	})
}

fn bool_field(name: &str, nullable: bool) -> FieldRef {
	typed_field(name, ValueType::Bool, nullable)
}

fn typed_field(name: &str, value_type: ValueType, nullable: bool) -> FieldRef {
	let value_type = match nullable {
		true => ValueType::Option(Box::new(value_type)),
		false => value_type,
	};
	Arc::new(to_field(name, &FieldType::from(value_type)))
}

fn constant_of(column: &(FieldRef, ArrayRef)) -> Result<Node, ValueError> {
	let value = ColumnView::try_from(column)?.get_value(0);
	Node::new(Kind::Constant(value), column.0.clone())
}

fn scalar_constant(name: &str, value: Value, field_type: &FieldType) -> Result<Node, ValueError> {
	Node::new(Kind::Constant(value), Arc::new(to_field(name, field_type)))
}

fn none_bool(name: &str) -> Result<Node, ValueError> {
	Node::new(
		Kind::Constant(Value::None {
			inner: ValueType::Bool,
		}),
		bool_field(name, true),
	)
}

fn logic_probe(node: &Node) -> (FieldRef, ArrayRef) {
	if node.is_untyped() {
		return empty_of(&bool_field("none", true));
	}
	empty_of(&Arc::new(node.field.as_ref().clone().with_nullable(false)))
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
				Ok(constant_of(&constant_value(constant, display_label(expression).text(), 1)?)?)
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
			Expression::Type(ty) => Ok(constant_of(&type_column(1, &ty.ty, &ty.fragment))?),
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
			let field = self.layout.field(index);
			let field = match is_system_field(&field) {
				true => Arc::new(field.as_ref().clone().with_name(name)),
				false => field,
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
