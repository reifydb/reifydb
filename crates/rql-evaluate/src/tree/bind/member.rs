// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::HashSet, slice::from_ref};

use reifydb_model::internal_error;
use reifydb_rql_expression::{
	Expression,
	binary::{ContainsExpression, InExpression},
	compound::PrefixOperator,
	constant::ConstantExpression,
	reference::ParameterExpression,
};
use reifydb_value::{
	error::{BinaryOp, ValueError},
	value::{Value, value_type::ValueType},
};

use crate::{
	expression::compare::{decimal_unscaled, field_compare_target, widen_value},
	stack::Variable,
	tree::{
		Kind, Members, Node,
		bind::{
			Binder, bool_field, constant_of, none_bool,
			operator::{enum_comparable, is_enum, not_applicable},
		},
		cell::refit,
		eval::{arith::prefix_value, enum_text},
	},
};

fn constant_value(node: &Node) -> Result<Value, ValueError> {
	match &node.kind {
		Kind::Constant(value) => Ok(value.clone()),
		_ => Err(internal_error!("a list item did not bind to a constant")),
	}
}

fn items(list: &Expression) -> &[Expression] {
	match list {
		Expression::Tuple(tuple) => &tuple.expressions,
		Expression::List(list) => list.expressions.items(),
		other => from_ref(other),
	}
}

fn is_plain(item: &Expression) -> bool {
	match item {
		Expression::Constant(_) => true,
		Expression::Prefix(prefix) => {
			matches!(prefix.operator, PrefixOperator::Minus(_) | PrefixOperator::Plus(_))
				&& matches!(
					prefix.expression.as_ref(),
					Expression::Constant(ConstantExpression::Number { .. })
				)
		}
		_ => false,
	}
}

fn plain_constant(item: Node) -> Result<Option<Node>, ValueError> {
	let value = match &item.kind {
		Kind::Constant(_) => return Ok(Some(item)),
		Kind::Prefix {
			operator,
			inner,
			fragment,
		} => match &inner.kind {
			Kind::Constant(value) => prefix_value(operator, value, &inner.shape, fragment),
			_ => return Ok(None),
		},
		_ => return Ok(None),
	};
	match value {
		Ok(Some(value)) => Ok(Some(Node::new(Kind::Constant(value), item.field)?)),
		_ => Ok(None),
	}
}

fn members_of(target: ValueType, items: &[Node]) -> Result<Members, ValueError> {
	if let ValueType::Decimal {
		precision,
		scale,
	} = target
	{
		let mut unscaled = Vec::with_capacity(items.len());
		for node in items {
			unscaled.push(decimal_unscaled(&refit(constant_value(node)?, &node.shape)?, precision, scale)?);
		}
		return Ok(Members::Target {
			precision,
			scale,
			items: unscaled,
		});
	}
	let mut values = HashSet::with_capacity(items.len());
	for node in items {
		values.insert(widen_value(refit(constant_value(node)?, &node.shape)?, &target)?);
	}
	Ok(Members::Values {
		target,
		items: values,
	})
}

fn add_to_group(groups: &mut Vec<(ValueType, Vec<Node>)>, target: ValueType, item: Node) {
	match groups.iter_mut().find(|(group, _)| *group == target) {
		Some((_, items)) => items.push(item),
		None => groups.push((target, vec![item])),
	}
}

impl Binder<'_, '_> {
	pub(crate) fn membership(&mut self, e: &InExpression) -> Result<Node, ValueError> {
		if let Some(values) = self.list_values(&e.list)? {
			return self.membership_values(e, values);
		}
		let name = e.fragment.text();
		let items = items(&e.list);
		if items.is_empty() {
			self.node(&e.value)?;
			return Ok(constant_of(name, Value::Bool(e.negated))?);
		}
		if let Some(node) = self.plain_membership(e, items)? {
			return Ok(node);
		}
		let mut nullable = false;
		let mut tests = Vec::with_capacity(items.len());
		for item in items {
			let equal = self.compare(name, (&e.value, item), &e.fragment, BinaryOp::Equal)?;
			nullable |= equal.is_nullable();
			tests.push(equal);
		}
		Ok(Node::new(
			Kind::AnyOf {
				tests,
				negated: e.negated,
			},
			bool_field(name, nullable),
		)?)
	}

	fn plain_membership(&mut self, e: &InExpression, items: &[Expression]) -> Result<Option<Node>, ValueError> {
		if !items.iter().all(is_plain) {
			return Ok(None);
		}
		let name = e.fragment.text();
		let value = self.node(&e.value)?;
		let value_type = match value.is_untyped() {
			true => None,
			false => Some(value.inner_type()?),
		};
		if value_type.as_ref().is_some_and(is_enum) {
			return Ok(None);
		}
		let mut has_none = false;
		let mut groups: Vec<(ValueType, Vec<Node>)> = Vec::new();
		for item in items {
			let node = self.node(item)?;
			if node.is_untyped() {
				has_none = true;
				continue;
			}
			let Some(value_type) = &value_type else {
				continue;
			};
			let item_type = node.inner_type()?;
			let target =
				field_compare_target((&value.field.1, value_type), (&node.field.1, &item_type), true)
					.ok_or_else(|| {
					not_applicable(
						BinaryOp::Equal,
						value_type.clone(),
						item_type.clone(),
						e.fragment.clone(),
					)
				})?;
			let Some(constant) = plain_constant(node)? else {
				return Ok(None);
			};
			add_to_group(&mut groups, target, constant);
		}
		if value_type.is_none() {
			return Ok(Some(none_bool(name)?));
		}
		let nullable = value.is_nullable();
		Ok(Some(self.grouped_membership(e, value, groups, nullable, has_none)?))
	}

	fn list_values(&self, list: &Expression) -> Result<Option<Vec<Value>>, ValueError> {
		let name = match list {
			Expression::Variable(variable) => variable.name(),
			Expression::Parameter(ParameterExpression::Named {
				fragment,
			}) => fragment.text().strip_prefix('$').unwrap_or(fragment.text()),
			_ => return Ok(None),
		};
		let value = match self.ctx.symbols.get(name) {
			Some(Variable::Scalar {
				value,
				..
			}) => value.clone(),
			Some(_) => return Ok(None),
			None => match self.ctx.params.get_named(name) {
				Some(value) => value.clone(),
				None => return Ok(None),
			},
		};
		Ok(match value {
			Value::List(items, _) => Some(items),
			Value::Any(inner) => match *inner {
				Value::List(items, _) => Some(items),
				_ => None,
			},
			_ => None,
		})
	}

	fn membership_values(&mut self, e: &InExpression, values: Vec<Value>) -> Result<Node, ValueError> {
		let name = e.fragment.text();
		let value = self.node(&e.value)?;
		if values.is_empty() {
			return Ok(constant_of(name, Value::Bool(e.negated))?);
		}
		if value.is_untyped() {
			return Ok(none_bool(name)?);
		}
		let value_type = value.inner_type()?;
		let mut nullable = value.is_nullable();
		let mut has_none = false;
		let mut groups = Vec::new();
		let mut enum_items = Vec::new();
		for item in values {
			let node = constant_of(name, item)?;
			if node.is_untyped() {
				has_none = true;
				continue;
			}
			let item_type = node.inner_type()?;
			let none_item = matches!(node.kind, Kind::Constant(Value::None { .. }));
			if is_enum(&value_type) || is_enum(&item_type) {
				if !enum_comparable(&value_type, &item_type) {
					return Err(not_applicable(
						BinaryOp::Equal,
						value_type,
						item_type,
						e.fragment.clone(),
					)
					.into());
				}
				if none_item {
					has_none = true;
					continue;
				}
				nullable |= node.is_nullable();
				match &node.kind {
					Kind::Constant(item) => match enum_text(item) {
						Some(text) => enum_items.push(text),
						None => panic!("an enum list item answered no text"),
					},
					_ => {
						return Err(internal_error!("a list item did not bind to a constant")
							.into());
					}
				}
				continue;
			}
			let item_target =
				field_compare_target((&value.field.1, &value_type), (&node.field.1, &item_type), true)
					.ok_or_else(|| {
						not_applicable(
							BinaryOp::Equal,
							value_type.clone(),
							item_type.clone(),
							e.fragment.clone(),
						)
					})?;
			if none_item {
				has_none = true;
				continue;
			}
			nullable |= node.is_nullable();
			add_to_group(&mut groups, item_target, node);
		}
		if enum_items.is_empty() {
			return self.grouped_membership(e, value, groups, nullable, has_none);
		}
		Ok(Node::new(
			Kind::Member {
				value: Box::new(value),
				members: Members::EnumText(enum_items),
				has_none,
				negated: e.negated,
			},
			bool_field(name, nullable || has_none),
		)?)
	}

	fn grouped_membership(
		&mut self,
		e: &InExpression,
		value: Node,
		mut groups: Vec<(ValueType, Vec<Node>)>,
		nullable: bool,
		has_none: bool,
	) -> Result<Node, ValueError> {
		let field = bool_field(e.fragment.text(), nullable || has_none);
		if groups.len() < 2 {
			let members = match groups.pop() {
				Some((target, items)) => members_of(target, &items)?,
				None => Members::Never,
			};
			return Ok(Node::new(
				Kind::Member {
					value: Box::new(value),
					members,
					has_none,
					negated: e.negated,
				},
				field,
			)?);
		}
		let mut tests = Vec::with_capacity(groups.len());
		for (target, items) in groups {
			tests.push(Node::new(
				Kind::Member {
					value: Box::new(self.node(&e.value)?),
					members: members_of(target, &items)?,
					has_none,
					negated: false,
				},
				field.clone(),
			)?);
		}
		Ok(Node::new(
			Kind::AnyOf {
				tests,
				negated: e.negated,
			},
			field,
		)?)
	}

	pub(crate) fn contains(&mut self, contains: &ContainsExpression) -> Result<Node, ValueError> {
		let name = contains.fragment.text();
		let value = self.node(&contains.value)?;
		let list = items(&contains.list);
		if list.is_empty() {
			return Ok(constant_of(name, Value::Bool(true))?);
		}
		let optional = value.is_nullable();
		let mut items = Vec::with_capacity(list.len());
		for item in list {
			items.push(self.node(item)?);
		}
		Ok(Node::new(
			Kind::Contains {
				value: Box::new(value),
				items,
			},
			bool_field(name, optional),
		)?)
	}
}
