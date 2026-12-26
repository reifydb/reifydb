// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::{HashMap, HashSet};

use crate::{
	TypeAt,
	check::{
		error::{CheckError, CheckErrors, Fault},
		scope::Scope,
	},
	document::{
		Argument, Definition, Directive, Document, ValueId,
		executable::{FragmentSpread, OperationType, Selection, SelectionSet},
		position::{Pos, Positioned},
		service::DirectiveLocation,
		value::{Name, Value},
	},
	schema::{
		Schema,
		types::{InputEntry, TypeShape},
	},
};

mod directives;
pub mod error;
mod fields;
mod fragments;
mod merge;
mod operations;
mod scope;
mod values;
mod variables;

#[derive(Debug)]
pub struct Checked<'a> {
	schema: &'a Schema,
	document: &'a Document,
}

impl<'a> Checked<'a> {
	pub fn schema(&self) -> &'a Schema {
		self.schema
	}

	pub fn document(&self) -> &'a Document {
		self.document
	}
}

pub fn check<'a>(schema: &'a Schema, document: &'a Document) -> Result<Checked<'a>, CheckErrors> {
	let scope = Scope::new(schema, document);
	let mut errors = Vec::new();
	operations::check(&scope, &mut errors);
	fields::check(&scope, &mut errors);
	merge::check(&scope, &mut errors);
	fragments::check(&scope, &mut errors);
	values::check(&scope, &mut errors);
	variables::check(&scope, &mut errors);
	directives::check(&scope, &mut errors);
	if !errors.is_empty() {
		errors.sort_by_key(|error| error.at);
		return Err(CheckErrors(errors));
	}
	Ok(Checked {
		schema,
		document,
	})
}

#[derive(Clone, Copy)]
struct Slot<'a> {
	ty: Option<TypeAt<'a>>,
	has_default: bool,
	one_of: bool,
	value: ValueId,
}

impl<'a> Slot<'a> {
	fn new(definition: Option<&'a InputEntry>, value: ValueId, one_of: bool) -> Self {
		Self {
			ty: definition.map(|definition| TypeAt::new(&definition.ty)),
			has_default: definition.is_some_and(|definition| definition.value_by_default.is_some()),
			one_of,
			value,
		}
	}
}

struct Owner<'a> {
	directives: &'a [Positioned<Directive>],
	selections: &'a SelectionSet,
}

impl<'a> Owner<'a> {
	fn new(definition: &'a Definition) -> Option<Self> {
		match definition {
			Definition::Operation(operation) => Some(Self {
				directives: &operation.node.directives,
				selections: &operation.node.selection_set.node,
			}),
			Definition::Fragment(fragment) => Some(Self {
				directives: &fragment.node.directives,
				selections: &fragment.node.selection_set.node,
			}),
			_ => None,
		}
	}
}

impl<'a> Scope<'a> {
	fn selections_in(&self, set: &'a SelectionSet) -> Vec<usize> {
		let mut found = Vec::new();
		let mut open = vec![set.items.iter()];
		while let Some(items) = open.last_mut() {
			let Some(id) = items.next() else {
				open.pop();
				continue;
			};
			found.push(id.0 as usize);
			let inner = match self.document.selection(*id) {
				Selection::Field(field) => field.node.selection_set.as_ref(),
				Selection::InlineFragment(fragment) => Some(&fragment.node.selection_set),
				Selection::FragmentSpread(_) => None,
			};
			open.extend(inner.map(|set| set.node.items.iter()));
		}
		found
	}

	fn spreads_in(&self, set: &'a SelectionSet) -> Vec<&'a Positioned<FragmentSpread>> {
		let selections = self.selections_in(set).into_iter();
		selections
			.filter_map(|index| match &self.document.selections[index] {
				Selection::FragmentSpread(spread) => Some(spread),
				_ => None,
			})
			.collect()
	}

	fn reached_from(&self, set: &'a SelectionSet) -> HashSet<&'a str> {
		let mut reached = HashSet::new();
		let mut waiting = vec![set];
		while let Some(set) = waiting.pop() {
			for spread in self.spreads_in(set) {
				let name = spread.node.name.node.0.as_str();
				if let Some(fragment) = self.fragments.get(name).filter(|_| reached.insert(name)) {
					waiting.push(&fragment.node.selection_set.node);
				}
			}
		}
		reached
	}

	fn slots_in(&self, owner: &Owner<'a>) -> Vec<Slot<'a>> {
		let mut slots = self.directive_slots(owner.directives);
		for index in self.selections_in(owner.selections) {
			let selection = &self.document.selections[index];
			if let Selection::Field(field) = selection {
				let entry = self.parents[index]
					.and_then(|parent| self.schema.field(parent, &field.node.name.node.0));
				slots.extend(argument_slots(
					entry.map(|entry| entry.arguments.as_slice()),
					&field.node.arguments,
				));
			}
			slots.extend(self.directive_slots(directives_of(selection)));
		}
		slots
	}

	fn directive_slots(&self, directives: &'a [Positioned<Directive>]) -> Vec<Slot<'a>> {
		let slots = directives.iter().flat_map(|directive| {
			let entry = self.schema.directive(&directive.node.name.node.0);
			argument_slots(entry.map(|entry| entry.arguments.as_slice()), &directive.node.arguments)
		});
		slots.collect()
	}

	fn inner_slots(&self, slot: Slot<'a>) -> Vec<Slot<'a>> {
		match &self.document.value(slot.value).node {
			Value::List(items) => {
				let inner = |value: &ValueId| Slot {
					ty: slot.ty.filter(|at| at.is_list()).map(TypeAt::item),
					has_default: false,
					one_of: false,
					value: *value,
				};
				items.iter().map(inner).collect()
			}
			Value::Object(entries) => {
				let shape = slot.ty.and_then(|at| self.shape_of(at));
				let (one_of, fields) = match shape {
					Some(TypeShape::InputObject {
						one_of,
						fields,
					}) => (*one_of, fields.as_slice()),
					_ => (false, &[][..]),
				};
				let inner = |(name, value): &(Positioned<Name>, ValueId)| {
					Slot::new(fields.iter().find(|field| field.name == name.node.0), *value, one_of)
				};
				entries.iter().map(inner).collect()
			}
			_ => Vec::new(),
		}
	}

	fn shape_of(&self, at: TypeAt<'_>) -> Option<&'a TypeShape> {
		self.schema.find(at.name()).map(|id| &self.schema.entry(id).kind)
	}
}

fn argument_slots<'a>(definitions: Option<&'a [InputEntry]>, arguments: &'a [Argument]) -> Vec<Slot<'a>> {
	let slot = |argument: &Argument| {
		let mut known = definitions.into_iter().flatten();
		Slot::new(known.find(|known| known.name == argument.name.node.0), argument.value, false)
	};
	arguments.iter().map(slot).collect()
}

fn directives_of(selection: &Selection) -> &[Positioned<Directive>] {
	match selection {
		Selection::Field(field) => &field.node.directives,
		Selection::FragmentSpread(spread) => &spread.node.directives,
		Selection::InlineFragment(fragment) => &fragment.node.directives,
	}
}

fn repeated<'a, T>(items: &'a [T], name: impl Fn(&'a T) -> &'a str) -> Vec<(&'a str, Vec<&'a T>)> {
	let mut seen = HashSet::new();
	let doubled = items.iter().map(&name).filter(|name| !seen.insert(*name)).collect::<HashSet<_>>();
	let mut groups: Vec<(&str, Vec<&T>)> = Vec::new();
	let mut index = HashMap::new();
	for item in items.iter().filter(|item| doubled.contains(name(item))) {
		let place = *index.entry(name(item)).or_insert(groups.len());
		if place == groups.len() {
			groups.push((name(item), Vec::new()));
		}
		groups[place].1.push(item);
	}
	groups
}

fn fault_at(fault: Fault, at: Pos) -> CheckError {
	CheckError {
		fault,
		at,
		positions: vec![at],
	}
}

fn fault_at_second(fault: Fault, positions: Vec<Pos>) -> CheckError {
	CheckError {
		fault,
		at: positions[1],
		positions,
	}
}

fn is_required(definition: &InputEntry) -> bool {
	definition.value_by_default.is_none() && !TypeAt::new(&definition.ty).is_nullable()
}

fn directive_lists(document: &Document) -> Vec<(DirectiveLocation, &[Positioned<Directive>])> {
	let mut lists: Vec<(DirectiveLocation, &[_])> = Vec::new();
	for definition in &document.definitions {
		match definition {
			Definition::Operation(operation) => {
				let location = match operation.node.ty {
					OperationType::Query => DirectiveLocation::Query,
					OperationType::Mutation => DirectiveLocation::Mutation,
					OperationType::Subscription => DirectiveLocation::Subscription,
				};
				lists.push((location, &operation.node.directives));
				lists.extend(operation.node.variable_definitions.iter().map(|variable| {
					(DirectiveLocation::VariableDefinition, variable.node.directives.as_slice())
				}));
			}
			Definition::Fragment(fragment) => {
				lists.push((DirectiveLocation::FragmentDefinition, &fragment.node.directives))
			}
			_ => {}
		}
	}
	lists.extend(document.selections.iter().map(|selection| {
		let location = match selection {
			Selection::Field(_) => DirectiveLocation::Field,
			Selection::FragmentSpread(_) => DirectiveLocation::FragmentSpread,
			Selection::InlineFragment(_) => DirectiveLocation::InlineFragment,
		};
		(location, directives_of(selection))
	}));
	lists
}
