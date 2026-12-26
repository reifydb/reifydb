// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::{HashMap, HashSet};

use crate::{
	document::{
		Directive,
		executable::{Field, Selection, SelectionSet},
		position::Positioned,
		value::{Name, Value as GraphqlValue},
	},
	schema::TypeId,
	values::{
		InputValue, Runnable,
		given::{Given, GivenNode},
	},
};

#[derive(Debug, Clone)]
pub(crate) struct CollectedField<'a> {
	pub key: &'a str,
	pub fields: Vec<&'a Positioned<Field>>,
}

pub(crate) fn collect_fields<'a>(
	query: &Runnable<'a>,
	object: TypeId,
	selections: &[&'a SelectionSet],
) -> Vec<CollectedField<'a>> {
	let document = query.document();
	let mut collected: Vec<CollectedField<'a>> = Vec::new();
	let mut by_key = HashMap::new();
	let mut seen = HashSet::new();
	let mut open = selections.iter().rev().map(|set| set.items.iter()).collect::<Vec<_>>();
	while let Some(items) = open.last_mut() {
		let Some(id) = items.next() else {
			open.pop();
			continue;
		};
		match document.selection(*id) {
			Selection::Field(field) => {
				if !is_included(query, &field.node.directives) {
					continue;
				}
				let key = field.node.response_key().node.0.as_str();
				let index = *by_key.entry(key).or_insert(collected.len());
				if index == collected.len() {
					collected.push(CollectedField {
						key,
						fields: Vec::new(),
					});
				}
				collected[index].fields.push(field);
			}
			Selection::FragmentSpread(spread) => {
				let name = spread.node.name.node.0.as_str();
				if !is_included(query, &spread.node.directives) || !seen.insert(name) {
					continue;
				}
				let fragment = query.fragment(name);
				if applies(query, object, &fragment.type_condition) {
					open.push(fragment.selection_set.node.items.iter());
				}
			}
			Selection::InlineFragment(fragment) => {
				let condition = &fragment.node.type_condition;
				if is_included(query, &fragment.node.directives)
					&& condition.as_ref().is_none_or(|name| applies(query, object, name))
				{
					open.push(fragment.node.selection_set.node.items.iter());
				}
			}
		}
	}
	collected
}

fn applies(query: &Runnable<'_>, object: TypeId, condition: &Positioned<Name>) -> bool {
	let schema = query.schema();
	let ty = schema.find(&condition.node.0).expect("the checks accept only known types");
	ty == object || schema.possible_types(ty).contains(&object)
}

fn is_included(query: &Runnable<'_>, directives: &[Positioned<Directive>]) -> bool {
	directives.iter().all(|directive| match directive.node.name.node.0.as_str() {
		"skip" => !condition(query, &directive.node),
		"include" => condition(query, &directive.node),
		_ => true,
	})
}

fn condition(query: &Runnable<'_>, directive: &Directive) -> bool {
	let given = directive.arguments.iter().find_map(|argument| Given::new(query, argument.value));
	match given.map(|given| given.node) {
		Some(
			GivenNode::Written(GraphqlValue::Boolean(value))
			| GivenNode::Passed(InputValue::Boolean(value)),
		) => *value,
		other => unreachable!("@{} has no true or false: {other:?}", directive.name.node.0),
	}
}
