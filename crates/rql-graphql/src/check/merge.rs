// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::{BTreeSet, HashMap, HashSet},
	hash::Hash,
};

use crate::{
	check::{
		error::{CheckError, Fault},
		fault_at,
		scope::Scope,
	},
	document::{
		Definition,
		executable::{Field, Selection, SelectionSet},
		position::{Pos, Positioned},
		value::Value,
	},
	schema::types::TypeShape,
};

const STEPS_LIMIT: usize = 1_000_000;

#[derive(Clone, Copy)]
struct Member {
	field: u32,
	source: u32,
}

struct Merged {
	members: Vec<Member>,
	from: Option<usize>,
	by_parent: bool,
}

struct Walk<'s, 'a> {
	scope: &'s Scope<'a>,
	calls: HashMap<u32, usize>,
	shapes: HashMap<u32, usize>,
	sets: Vec<Merged>,
	seen: HashSet<(bool, Vec<u32>)>,
	expanded: HashSet<&'a str>,
	reported: HashSet<(Pos, &'a str)>,
	steps: usize,
}

pub(crate) fn check(scope: &Scope<'_>, errors: &mut Vec<CheckError>) {
	let mut walk = Walk {
		scope,
		calls: calls(scope),
		shapes: shapes(scope),
		sets: Vec::new(),
		seen: HashSet::new(),
		expanded: HashSet::new(),
		reported: HashSet::new(),
		steps: 0,
	};
	for definition in &scope.document.definitions {
		if let Definition::Operation(operation) = definition {
			walk.run(&operation.node.selection_set.node, errors);
			if walk.steps > STEPS_LIMIT {
				errors.push(fault_at(Fault::TooManySteps, operation.pos));
				return;
			}
		}
	}
	let spread = scope
		.document
		.selections
		.iter()
		.filter_map(|selection| match selection {
			Selection::FragmentSpread(spread) => Some(spread.node.name.node.0.as_str()),
			_ => None,
		})
		.collect::<HashSet<_>>();
	for only_unspread in [true, false] {
		for definition in &scope.document.definitions {
			let Definition::Fragment(fragment) = definition else {
				continue;
			};
			let name = fragment.node.name.node.0.as_str();
			if !walk.expanded.contains(name) && (!only_unspread || !spread.contains(name)) {
				walk.expanded.insert(name);
				walk.run(&fragment.node.selection_set.node, errors);
			}
		}
	}
}

impl<'a> Walk<'_, 'a> {
	fn run(&mut self, root: &'a SelectionSet, errors: &mut Vec<CheckError>) {
		let mut next = self.sets.len();
		let members = self.expand([(0, root)]);
		for by_parent in [true, false] {
			self.push(members.clone(), None, by_parent);
		}
		while next < self.sets.len() && self.steps <= STEPS_LIMIT {
			self.check_set(next, errors);
			next += 1;
		}
	}

	fn push(&mut self, members: Vec<Member>, from: Option<usize>, by_parent: bool) {
		let mut key = members.iter().map(|member| member.field).collect::<Vec<_>>();
		key.sort_unstable();
		if !members.is_empty() && self.seen.insert((by_parent, key)) {
			self.sets.push(Merged {
				members,
				from,
				by_parent,
			});
		}
	}

	fn expand(&mut self, sources: impl IntoIterator<Item = (u32, &'a SelectionSet)>) -> Vec<Member> {
		let document = self.scope.document;
		let mut members = Vec::new();
		let mut seen = HashSet::new();
		for (source, set) in sources {
			let mut open = vec![set.items.iter()];
			while let Some(items) = open.last_mut() {
				let Some(id) = items.next() else {
					open.pop();
					continue;
				};
				self.steps += 1;
				match document.selection(*id) {
					Selection::Field(_) => members.push(Member {
						field: id.0,
						source,
					}),
					Selection::InlineFragment(fragment) => {
						open.push(fragment.node.selection_set.node.items.iter())
					}
					Selection::FragmentSpread(spread) => {
						let name = spread.node.name.node.0.as_str();
						let fragment =
							self.scope.fragments.get(name).filter(|_| seen.insert(name));
						if let Some(fragment) = fragment {
							self.expanded.insert(name);
							open.push(fragment.node.selection_set.node.items.iter());
						}
					}
				}
			}
		}
		members
	}

	fn check_set(&mut self, set: usize, errors: &mut Vec<CheckError>) {
		let by_parent = self.sets[set].by_parent;
		let groups = group(&self.sets[set].members, |member| {
			self.field(member.field).node.response_key().node.0.as_str()
		});
		for members in groups {
			let parts = match by_parent {
				true => self.split_by_parent(members),
				false => vec![members],
			};
			for part in parts {
				let classes = if by_parent {
					&self.calls
				} else {
					&self.shapes
				};
				let class = |member: &Member| classes.get(&member.field).copied();
				let known = part.iter().filter_map(class).collect::<HashSet<_>>();
				let equal = if known.len() > 1 {
					let found = self.conflict(set, &part, class);
					let equal = group(&part, class);
					self.report(found, errors);
					equal
				} else if !by_parent && self.has_different_calls(&part) {
					group(&part, |member| self.calls[&member.field])
				} else {
					vec![part]
				};
				for members in equal {
					let sources = members
						.iter()
						.filter_map(|member| {
							let inner =
								self.field(member.field).node.selection_set.as_ref()?;
							Some((member.field, &inner.node))
						})
						.collect::<Vec<_>>();
					let inner = self.expand(sources);
					self.push(inner, Some(set), by_parent);
				}
			}
		}
	}

	fn has_different_calls(&self, part: &[Member]) -> bool {
		self.split_by_parent(part.to_vec())
			.iter()
			.any(|own| own.iter().any(|member| self.calls[&member.field] != self.calls[&own[0].field]))
	}

	fn split_by_parent(&self, members: Vec<Member>) -> Vec<Vec<Member>> {
		if members.len() == 1 {
			return vec![members];
		}
		let object = |member: &Member| {
			self.scope.parents[member.field as usize].filter(|parent| {
				matches!(self.scope.schema.entry(*parent).kind, TypeShape::Object { .. })
			})
		};
		let (known, open): (Vec<_>, Vec<_>) = members.into_iter().partition(|member| object(member).is_some());
		if known.is_empty() {
			return vec![open];
		}
		let mut parts = group(&known, object);
		for part in &mut parts {
			part.extend(&open);
		}
		parts
	}

	fn conflict(
		&self,
		set: usize,
		part: &[Member],
		class: impl Fn(&Member) -> Option<usize>,
	) -> (&'a str, Vec<Pos>, Vec<Pos>) {
		let mut known = part.iter().filter(|member| class(member).is_some()).collect::<Vec<_>>();
		known.sort_by_key(|member| self.field(member.field).pos);
		let second = known.iter().position(|member| class(member) != class(known[0])).unwrap_or(0);
		known.swap(1, second);
		let own = known.iter().map(|member| self.field(member.field).pos).collect();

		let mut by_class: HashMap<_, BTreeSet<u32>> = HashMap::new();
		for member in &known {
			by_class.entry(class(member)).or_default().insert(member.source);
		}
		let differs = |member: &&&Member| {
			by_class.iter().any(|(other, sources)| {
				*other != class(member) && (sources.len() > 1 || !sources.contains(&member.source))
			})
		};
		let mut sources = known.iter().filter(differs).map(|member| member.source).collect::<BTreeSet<_>>();
		let mut above = Vec::new();
		let mut from = self.sets[set].from;
		while let Some(index) = from.filter(|_| sources.len() > 1) {
			above.extend(sources.iter().map(|source| self.field(*source).pos));
			let members = self.sets[index].members.iter();
			sources = members
				.filter(|member| sources.contains(&member.field))
				.map(|member| member.source)
				.collect();
			from = self.sets[index].from;
		}
		(self.field(known[0].field).node.response_key().node.0.as_str(), own, above)
	}

	fn report(&mut self, (key, own, above): (&'a str, Vec<Pos>, Vec<Pos>), errors: &mut Vec<CheckError>) {
		let at = own[1];
		if self.reported.insert((at, key)) {
			errors.push(CheckError {
				fault: Fault::RepeatedKey {
					key: key.to_string(),
				},
				at,
				positions: own.into_iter().chain(above).collect(),
			});
		}
	}

	fn field(&self, id: u32) -> &'a Positioned<Field> {
		match &self.scope.document.selections[id as usize] {
			Selection::Field(field) => field,
			_ => unreachable!("only fields are merged"),
		}
	}
}

fn group<'a, K: Hash + Eq>(members: &'a [Member], key: impl Fn(&'a Member) -> K) -> Vec<Vec<Member>> {
	let mut groups: Vec<Vec<Member>> = Vec::new();
	let mut places = HashMap::new();
	for member in members {
		let place = *places.entry(key(member)).or_insert(groups.len());
		if place == groups.len() {
			groups.push(Vec::new());
		}
		groups[place].push(*member);
	}
	groups
}

fn fields<'a>(scope: &Scope<'a>) -> impl Iterator<Item = (u32, &'a Positioned<Field>)> {
	let numbered = scope.document.selections.iter().enumerate();
	numbered.filter_map(|(index, selection)| match selection {
		Selection::Field(field) => Some((index as u32, field)),
		_ => None,
	})
}

fn shapes(scope: &Scope<'_>) -> HashMap<u32, usize> {
	let mut known = HashMap::new();
	fields(scope)
		.filter_map(|(id, field)| {
			let parent = scope.parents[id as usize]?;
			let ty = &scope.schema.field(parent, &field.node.name.node.0)?.ty;
			let named = scope.schema.entry(scope.schema.find(&ty.name.0)?);
			let leaf = (!named.is_composite()).then_some(ty.name.0.as_str());
			let next = known.len();
			Some((id, *known.entry((leaf, ty.nullable, &ty.lists_nullable)).or_insert(next)))
		})
		.collect()
}

fn calls(scope: &Scope<'_>) -> HashMap<u32, usize> {
	let values = value_classes(scope);
	let mut known = HashMap::new();
	fields(scope)
		.map(|(id, field)| {
			let mut arguments = field
				.node
				.arguments
				.iter()
				.map(|argument| (argument.name.node.0.as_str(), values[argument.value.0 as usize]))
				.collect::<Vec<_>>();
			arguments.sort_unstable();
			let next = known.len();
			(id, *known.entry((field.node.name.node.0.as_str(), arguments)).or_insert(next))
		})
		.collect()
}

#[derive(PartialEq, Eq, Hash)]
enum ValueClass<'a> {
	Plain(u8, &'a str),
	List(Vec<usize>),
	Object(Vec<(&'a str, usize)>),
}

fn value_classes(scope: &Scope<'_>) -> Vec<usize> {
	let mut known = HashMap::new();
	let mut classes: Vec<usize> = Vec::with_capacity(scope.document.values.len());
	for value in &scope.document.values {
		let class = match &value.node {
			Value::List(items) => {
				ValueClass::List(items.iter().map(|item| classes[item.0 as usize]).collect())
			}
			Value::Object(entries) => {
				let mut entries = entries
					.iter()
					.map(|(name, value)| (name.node.0.as_str(), classes[value.0 as usize]))
					.collect::<Vec<_>>();
				entries.sort_unstable();
				ValueClass::Object(entries)
			}
			Value::Variable(name) => ValueClass::Plain(0, &name.0),
			Value::Number(number) => ValueClass::Plain(1, number),
			Value::String(text) => ValueClass::Plain(2, text),
			Value::Enum(name) => ValueClass::Plain(3, &name.0),
			Value::Boolean(true) => ValueClass::Plain(4, "true"),
			Value::Boolean(false) => ValueClass::Plain(4, "false"),
			Value::Null => ValueClass::Plain(5, "null"),
		};
		let next = known.len();
		classes.push(*known.entry(class).or_insert(next));
	}
	classes
}
