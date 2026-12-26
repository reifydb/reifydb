// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use crate::{
	document::{ValueId, position::Pos, value::Value as GraphqlValue},
	values::{InputValue, Runnable},
};

#[derive(Debug, Clone, Copy)]
pub(crate) struct Given<'a> {
	pub pos: Pos,
	pub node: GivenNode<'a>,
}

#[derive(Debug, Clone, Copy)]
pub(crate) enum GivenNode<'a> {
	Written(&'a GraphqlValue),
	Passed(&'a InputValue),
}

impl<'a> Given<'a> {
	pub(crate) fn new(query: &'a Runnable<'a>, value: ValueId) -> Option<Self> {
		let value = query.document().value(value);
		let node = match &value.node {
			GraphqlValue::Variable(name) => GivenNode::Passed(query.variables.get(&name.0)?),
			node => GivenNode::Written(node),
		};
		Some(Self {
			pos: value.pos,
			node,
		})
	}

	pub(crate) fn is_null(&self) -> bool {
		matches!(self.node, GivenNode::Written(GraphqlValue::Null) | GivenNode::Passed(InputValue::Null))
	}

	pub(crate) fn items(&self, query: &'a Runnable<'a>) -> Vec<Given<'a>> {
		match self.node {
			GivenNode::Written(GraphqlValue::List(items)) => items
				.iter()
				.map(|item| {
					Given::new(query, *item).unwrap_or(Given {
						pos: query.document().value(*item).pos,
						node: GivenNode::Passed(&InputValue::Null),
					})
				})
				.collect(),
			GivenNode::Passed(InputValue::List(items)) => {
				items.iter().map(|item| self.passed(item)).collect()
			}
			_ => vec![*self],
		}
	}

	pub(crate) fn entries(&self, query: &'a Runnable<'a>) -> Vec<(&'a str, Given<'a>)> {
		match self.node {
			GivenNode::Written(GraphqlValue::Object(entries)) => entries
				.iter()
				.filter_map(|(name, value)| Some((name.node.0.as_str(), Given::new(query, *value)?)))
				.collect(),
			GivenNode::Passed(InputValue::Object(entries)) => {
				entries.iter().map(|(name, value)| (name.as_str(), self.passed(value))).collect()
			}
			_ => unreachable!("the checks accept only an object at {}", self.pos),
		}
	}

	fn passed(&self, value: &'a InputValue) -> Self {
		Self {
			pos: self.pos,
			node: GivenNode::Passed(value),
		}
	}
}
