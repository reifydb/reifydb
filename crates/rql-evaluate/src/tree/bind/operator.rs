// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::interface::catalog::property::ColumnSaturationStrategy;
use reifydb_rql_expression::{
	Expression,
	binary::{BetweenExpression, XorExpression},
	compound::PrefixExpression,
};
use reifydb_rql_syntax::print::expression::display_label;
use reifydb_value::{
	error::{BinaryOp, LogicalOp, OperandCategory, TypeError, ValueError},
	fragment::{Fragment, LazyFragment},
	value::{
		Value,
		decimal::arith::ArithOp,
		value_type::{ValueType, field::FieldType},
	},
};

use crate::{
	expression::compare::field_compare_target,
	tree::{
		Compare, Kind, Logic, Node,
		bind::{Binder, bool_field, typed_field},
		eval::arith::{Arith, arith_type, prefix_type},
	},
};

pub(crate) fn is_enum(value_type: &ValueType) -> bool {
	matches!(value_type, ValueType::Enum(_))
}

pub(crate) fn enum_comparable(left: &ValueType, right: &ValueType) -> bool {
	match (left, right) {
		(ValueType::Enum(left), ValueType::Enum(right)) => left == right,
		(ValueType::Enum(_), ValueType::Utf8) | (ValueType::Utf8, ValueType::Enum(_)) => true,
		_ => false,
	}
}

pub(crate) fn not_applicable(operator: BinaryOp, left: ValueType, right: ValueType, fragment: Fragment) -> ValueError {
	TypeError::BinaryOperatorNotApplicable {
		operator,
		left,
		right,
		fragment,
	}
	.into()
}

fn logic_type(left: &Node, right: &Node, fragment: &Fragment, logical_op: LogicalOp) -> Result<(), ValueError> {
	let operand = |node: &Node| match node.is_untyped() {
		true => Ok(ValueType::Bool),
		false => node.inner_type(),
	};
	let (left, right) = (operand(left)?, operand(right)?);
	if left == ValueType::Bool && right == ValueType::Bool {
		return Ok(());
	}
	let operand_category = if left.is_number() || right.is_number() {
		OperandCategory::Number
	} else if left == ValueType::Utf8 || right == ValueType::Utf8 {
		OperandCategory::Text
	} else if left.is_temporal() || right.is_temporal() {
		OperandCategory::Temporal
	} else if left.is_uuid() || right.is_uuid() {
		OperandCategory::Uuid
	} else {
		OperandCategory::Other(match left == ValueType::Bool {
			true => right,
			false => left,
		})
	};
	Err(TypeError::LogicalOperatorNotApplicable {
		operator: logical_op,
		operand_category,
		fragment: fragment.clone(),
	}
	.into())
}

impl Binder<'_, '_> {
	pub(crate) fn logical(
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
		logic_type(&left, &right, fragment, logical_op)?;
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

	pub(crate) fn xor(&mut self, expression: &Expression, xor: &XorExpression) -> Result<Node, ValueError> {
		let left = self.node(&xor.left)?;
		let right = self.node(&xor.right)?;
		let fragment = xor.full_fragment_owned();
		logic_type(&left, &right, &fragment, LogicalOp::Xor)?;
		let nullable = left.is_nullable() || right.is_nullable();
		Ok(Node::new(
			Kind::Xor {
				left: Box::new(left),
				right: Box::new(right),
			},
			bool_field(display_label(expression).text(), nullable),
		)?)
	}

	pub(crate) fn not(&mut self, expression: &Expression, prefix: &PrefixExpression) -> Result<Node, ValueError> {
		let inner = self.node(&prefix.expression)?;
		if !inner.is_untyped() {
			prefix_type(&prefix.operator, &inner.inner_type()?, &prefix.full_fragment_owned())?;
		}
		let nullable = inner.is_nullable();
		Ok(Node::new(Kind::Not(Box::new(inner)), bool_field(display_label(expression).text(), nullable))?)
	}

	pub(crate) fn prefix(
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
		let field = typed_field(
			label.text(),
			prefix_type(&prefix.operator, &inner.inner_type()?, &fragment)?,
			inner.is_nullable(),
		);
		Ok(Node::new(
			Kind::Prefix {
				operator: prefix.operator.clone(),
				inner: Box::new(inner),
				fragment,
			},
			field,
		)?)
	}

	pub(crate) fn arith(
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
		let untyped = left.is_untyped() && right.is_untyped();
		let field = match (left.is_untyped(), right.is_untyped()) {
			(true, true) => (name.to_string(), FieldType::none_only()),
			(true, false) => typed_field(name, right.inner_type()?, true),
			(false, true) => typed_field(name, left.inner_type()?, true),
			(false, false) => typed_field(
				name,
				arith_type(op, left.inner_type()?, right.inner_type()?, &fragment)?,
				left.is_nullable()
					|| right.is_nullable() || matches!(
					arith.saturation_policy(),
					ColumnSaturationStrategy::None
				),
			),
		};
		let how = Arith::bind(op, &left.shape, &right.shape)?;
		let kind = Kind::Arith {
			op,
			how,
			left: Box::new(left),
			right: Box::new(right),
			arith,
			fragment,
		};
		match untyped {
			true => Node::untyped(kind, &field.0),
			false => Node::new(kind, field),
		}
	}

	pub(crate) fn compare(
		&mut self,
		name: &str,
		(left, right): (&Expression, &Expression),
		fragment: impl LazyFragment,
		op: BinaryOp,
	) -> Result<Node, ValueError> {
		let left = self.node(left)?;
		let right = self.node(right)?;
		let field = bool_field(name, left.is_nullable() || right.is_nullable());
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
				return Err(not_applicable(op, left_type, right_type, fragment.fragment()).into());
			}
			Compare::EnumText
		} else {
			let Some(target) = field_compare_target(
				(&left.field.1, &left_type),
				(&right.field.1, &right_type),
				equality,
			) else {
				return Err(not_applicable(op, left_type, right_type, fragment.fragment()).into());
			};
			match left_type == target && right_type == target {
				true => Compare::Direct,
				false => Compare::Widen(target),
			}
		};
		Ok(Node::new(
			Kind::Compare {
				op,
				how,
				left: Box::new(left),
				right: Box::new(right),
			},
			field,
		)?)
	}

	pub(crate) fn between(
		&mut self,
		expression: &Expression,
		between: &BetweenExpression,
	) -> Result<Node, ValueError> {
		let value = self.node(&between.value)?;
		let lower = self.node(&between.lower)?;
		let upper = self.node(&between.upper)?;
		let targets = (
			check_between(&value, &lower, &between.fragment)?,
			check_between(&value, &upper, &between.fragment)?,
		);
		let nullable = [&value, &lower, &upper].iter().any(|node| node.is_nullable());
		Ok(Node::new(
			Kind::Between {
				value: Box::new(value),
				lower: Box::new(lower),
				upper: Box::new(upper),
				targets,
			},
			bool_field(display_label(expression).text(), nullable),
		)?)
	}
}

fn check_between(value: &Node, bound: &Node, fragment: &Fragment) -> Result<Option<ValueType>, ValueError> {
	if value.is_untyped() || bound.is_untyped() {
		return Ok(None);
	}
	let (value_type, bound_type) = (value.inner_type()?, bound.inner_type()?);
	if is_enum(&value_type) || is_enum(&bound_type) {
		return Err(not_applicable(BinaryOp::Between, value_type, bound_type, fragment.clone()));
	}
	match field_compare_target((&value.field.1, &value_type), (&bound.field.1, &bound_type), false) {
		Some(target) => Ok(Some(target)),
		None => Err(not_applicable(BinaryOp::Between, value_type, bound_type, fragment.clone())),
	}
}
