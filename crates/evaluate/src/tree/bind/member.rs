// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::HashSet, slice::from_ref};

use reifydb_core::{
	expression::{
		Expression,
		binary::{ContainsExpression, InExpression},
		reference::ParameterExpression,
	},
	internal_error,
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
		eval::enum_text,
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
		Expression::List(list) => &list.expressions,
		other => from_ref(other),
	}
}

impl Binder<'_, '_> {
	pub(super) fn membership(&mut self, expression: &Expression, e: &InExpression) -> Result<Node, ValueError> {
		if let Some(values) = self.list_values(&e.list)? {
			return self.membership_values(e, values);
		}
		let name = e.fragment.text();
		let items = items(&e.list);
		if items.is_empty() {
			self.node(&e.value)?;
			return Ok(constant_of(name, Value::Bool(e.negated))?);
		}
		let mut nullable = false;
		let mut tests = Vec::with_capacity(items.len());
		for item in items {
			let equal = self.compare(expression, (&e.value, item), e.fragment.clone(), BinaryOp::Equal)?;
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

	pub(super) fn list_values(&self, list: &Expression) -> Result<Option<Vec<Value>>, ValueError> {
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
			Value::List(items) => Some(items),
			Value::Any(inner) => match *inner {
				Value::List(items) => Some(items),
				_ => None,
			},
			_ => None,
		})
	}

	pub(super) fn membership_values(&mut self, e: &InExpression, values: Vec<Value>) -> Result<Node, ValueError> {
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
		let mut target = None;
		let mut columns = Vec::with_capacity(values.len());
		let mut enum_items = Vec::new();
		for item in values {
			let node = constant_of(name, item)?;
			if node.is_untyped() {
				has_none = true;
				continue;
			}
			let item_type = node.inner_type()?;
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
				nullable |= node.is_nullable();
				match &node.kind {
					Kind::Constant(item) => match enum_text(item) {
						Some(text) => enum_items.push(text),
						None => has_none = true,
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
			if target.get_or_insert_with(|| item_target.clone()) != &item_target {
				return Err(not_applicable(BinaryOp::Equal, value_type, item_type, e.fragment.clone())
					.into());
			}
			nullable |= node.is_nullable();
			columns.push(node);
		}
		let members = match target {
			_ if !enum_items.is_empty() => Members::EnumText(enum_items),
			Some(ValueType::Decimal {
				precision,
				scale,
			}) => {
				let mut items = Vec::with_capacity(columns.len());
				for node in &columns {
					items.push(match constant_value(node)? {
						Value::None {
							..
						} => None,
						item => Some(decimal_unscaled(
							&refit(item, &node.shape),
							precision,
							scale,
						)?),
					});
				}
				Members::Target {
					precision,
					scale,
					items,
				}
			}
			Some(target) => {
				let mut items = HashSet::with_capacity(columns.len());
				let mut item_none = false;
				for node in &columns {
					match widen_value(refit(constant_value(node)?, &node.shape), &target)? {
						Value::None {
							..
						} => item_none = true,
						item => {
							items.insert(item);
						}
					}
				}
				Members::Values {
					target,
					items,
					has_none: item_none,
				}
			}
			None => Members::Never,
		};
		Ok(Node::new(
			Kind::Member {
				value: Box::new(value),
				members,
				has_none,
				negated: e.negated,
			},
			bool_field(name, nullable || has_none),
		)?)
	}

	pub(super) fn contains(&mut self, contains: &ContainsExpression) -> Result<Node, ValueError> {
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
