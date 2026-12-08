// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_core::{
	expression::{
		Expression,
		binary::{BetweenExpression, XorExpression},
		compound::PrefixExpression,
		name::display_label,
	},
	interface::catalog::property::ColumnSaturationStrategy,
	internal_error,
	value::column::{
		arith::{ArithOp, arith_target},
		factory::typed_default,
	},
};
use reifydb_value::{
	error::{BinaryOp, LogicalOp, TypeError, ValueError},
	fragment::Fragment,
	value::{
		Value,
		value_type::{
			ValueType,
			field::{FieldType, from_field, to_field},
		},
	},
};

use crate::{
	expression::{compare::field_compare_target, logic::execute_logical_op, prefix::prefix_apply},
	tree::{
		Compare, Kind, Logic, Node,
		bind::{Binder, bool_field, empty_of, logic_probe, typed_field},
		cell::Shape,
		eval::{arith::Arith, arith_kernel},
	},
};

pub(super) fn is_enum(value_type: &ValueType) -> bool {
	matches!(value_type, ValueType::Enum(_))
}

pub(super) fn enum_comparable(left: &ValueType, right: &ValueType) -> bool {
	match (left, right) {
		(ValueType::Enum(left), ValueType::Enum(right)) => left == right,
		(ValueType::Enum(_), ValueType::Utf8) | (ValueType::Utf8, ValueType::Enum(_)) => true,
		_ => false,
	}
}

pub(super) fn not_applicable(operator: BinaryOp, left: ValueType, right: ValueType, fragment: Fragment) -> ValueError {
	TypeError::BinaryOperatorNotApplicable {
		operator,
		left,
		right,
		fragment,
	}
	.into()
}

impl Binder<'_, '_> {
	pub(super) fn logical(
		&mut self,
		expression: &Expression,
		(left, right): (&Expression, &Expression),
		fragment: &Fragment,
		op: Logic,
	) -> Result<Node, ValueError> {
		let left = self.node(left)?;
		let right = self.node(right)?;
		let logical_op = match op {
			Logic::And => LogicalOp::And,
			Logic::Or => LogicalOp::Or,
		};
		execute_logical_op(&logic_probe(&left), &logic_probe(&right), fragment, logical_op)?;
		let nullable = left.is_nullable() || right.is_nullable();
		Ok(Node::new(
			Kind::Logic {
				op,
				left: Box::new(left),
				right: Box::new(right),
			},
			bool_field(display_label(expression).text(), nullable),
		)?)
	}

	pub(super) fn xor(&mut self, expression: &Expression, xor: &XorExpression) -> Result<Node, ValueError> {
		let left = self.node(&xor.left)?;
		let right = self.node(&xor.right)?;
		let fragment = xor.full_fragment_owned();
		execute_logical_op(&logic_probe(&left), &logic_probe(&right), &fragment, LogicalOp::Xor)?;
		let nullable = left.is_nullable() || right.is_nullable();
		Ok(Node::new(
			Kind::Xor {
				left: Box::new(left),
				right: Box::new(right),
			},
			bool_field(display_label(expression).text(), nullable),
		)?)
	}

	pub(super) fn not(&mut self, expression: &Expression, prefix: &PrefixExpression) -> Result<Node, ValueError> {
		let inner = self.node(&prefix.expression)?;
		if !inner.is_untyped() {
			let fragment = prefix.full_fragment_owned();
			prefix_apply(&empty_of(&inner.field), &prefix.operator, &fragment)?;
			if let Some(value_type) = from_field(&inner.field)?.value_type {
				prefix_apply(&typed_default("probe", value_type, 1), &prefix.operator, &fragment)?;
			}
		}
		let nullable = inner.is_nullable();
		Ok(Node::new(Kind::Not(Box::new(inner)), bool_field(display_label(expression).text(), nullable))?)
	}

	pub(super) fn prefix(
		&mut self,
		expression: &Expression,
		prefix: &PrefixExpression,
	) -> Result<Node, ValueError> {
		let inner = self.node(&prefix.expression)?;
		let label = display_label(expression);
		if inner.is_untyped() {
			return Ok(inner.renamed(label.text())?);
		}
		let fragment = prefix.full_fragment_owned();
		let (probe, _) = prefix_apply(&empty_of(&inner.field), &prefix.operator, &fragment)?;
		let probe_type = match from_field(&probe)?.value_type {
			Some(value_type) => value_type.inner_type().clone(),
			None => return Err(internal_error!("operand {} has no value type", probe.name()).into()),
		};
		let field = typed_field(label.text(), probe_type, inner.is_nullable());
		Ok(Node::new(
			Kind::Prefix {
				operator: prefix.operator.clone(),
				inner: Box::new(inner),
				fragment,
			},
			field,
		)?)
	}

	pub(super) fn arith(
		&mut self,
		expression: &Expression,
		(left, right): (&Expression, &Expression),
		fragment: Fragment,
		op: ArithOp,
	) -> Result<Node, ValueError> {
		let left = self.node(left)?;
		let right = self.node(right)?;
		let arith = self.ctx.arith();
		let name = display_label(expression);
		let name = name.text();
		let field = match (left.is_untyped(), right.is_untyped()) {
			(true, true) => Arc::new(to_field(name, &FieldType::default())),
			(true, false) => typed_field(name, right.inner_type()?, true),
			(false, true) => typed_field(name, left.inner_type()?, true),
			(false, false) => typed_field(
				name,
				arith_target(op, left.inner_type()?, right.inner_type()?),
				left.is_nullable()
					|| right.is_nullable() || matches!(
					arith.saturation_policy(),
					ColumnSaturationStrategy::None
				),
			),
		};
		arith_kernel(op, &arith, &empty_of(&left.field), &empty_of(&right.field), &fragment)?;
		let how = match Shape::of(&field)? {
			Shape::Typed(declared) => Arith::bind(op, &left.shape, &right.shape, &declared),
			_ => Arith::Kernel,
		};
		Ok(Node::new(
			Kind::Arith {
				op,
				how,
				left: Box::new(left),
				right: Box::new(right),
				arith,
				fragment,
			},
			field,
		)?)
	}

	pub(super) fn compare(
		&mut self,
		expression: &Expression,
		(left, right): (&Expression, &Expression),
		fragment: Fragment,
		op: BinaryOp,
	) -> Result<Node, ValueError> {
		let left = self.node(left)?;
		let right = self.node(right)?;
		let name = display_label(expression);
		let field = bool_field(name.text(), left.is_nullable() || right.is_nullable());
		if left.is_untyped() || right.is_untyped() {
			return Ok(Node::new(
				Kind::Constant(Value::None {
					inner: ValueType::Bool,
				}),
				field,
			)?);
		}
		let (left_type, right_type) = (left.inner_type()?, right.inner_type()?);
		let equality = matches!(op, BinaryOp::Equal | BinaryOp::NotEqual);
		let how = if is_enum(&left_type) || is_enum(&right_type) {
			if !equality || !enum_comparable(&left_type, &right_type) {
				return Err(not_applicable(op, left_type, right_type, fragment).into());
			}
			Compare::EnumText
		} else {
			let Some(target) =
				field_compare_target((&left.field, &left_type), (&right.field, &right_type), equality)?
			else {
				return Err(not_applicable(op, left_type, right_type, fragment).into());
			};
			match left_type == target && right_type == target {
				true => Compare::Direct,
				false => Compare::Kernel,
			}
		};
		Ok(Node::new(
			Kind::Compare {
				op,
				how,
				left: Box::new(left),
				right: Box::new(right),
				fragment,
			},
			field,
		)?)
	}

	pub(super) fn between(
		&mut self,
		expression: &Expression,
		between: &BetweenExpression,
	) -> Result<Node, ValueError> {
		let value = self.node(&between.value)?;
		let lower = self.node(&between.lower)?;
		let upper = self.node(&between.upper)?;
		check_between(&value, &lower, &between.fragment)?;
		check_between(&value, &upper, &between.fragment)?;
		let nullable = [&value, &lower, &upper].iter().any(|node| node.is_nullable());
		Ok(Node::new(
			Kind::Between {
				value: Box::new(value),
				lower: Box::new(lower),
				upper: Box::new(upper),
				fragment: between.fragment.clone(),
			},
			bool_field(display_label(expression).text(), nullable),
		)?)
	}
}

fn check_between(value: &Node, bound: &Node, fragment: &Fragment) -> Result<(), ValueError> {
	if value.is_untyped() || bound.is_untyped() {
		return Ok(());
	}
	let (value_type, bound_type) = (value.inner_type()?, bound.inner_type()?);
	if is_enum(&value_type) || is_enum(&bound_type) {
		return Err(not_applicable(BinaryOp::Between, value_type, bound_type, fragment.clone()));
	}
	match field_compare_target((&value.field, &value_type), (&bound.field, &bound_type), false)? {
		Some(_) => Ok(()),
		None => Err(not_applicable(BinaryOp::Between, value_type, bound_type, fragment.clone())),
	}
}
