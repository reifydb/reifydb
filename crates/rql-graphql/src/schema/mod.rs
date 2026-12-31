// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::{HashMap, HashSet};

use crate::schema::{
	builtin::{own_directives, own_fields, own_types},
	catalog::LeftOut,
	types::{DirectiveEntry, FieldEntry, InputEntry, ObjectEntry, ObjectId, TypeEntry, TypeShape, TypeSystem},
};

pub mod address;
mod build;
mod builtin;
pub mod catalog;
mod changes;
mod inputs;
mod names;
mod objects;
pub mod types;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct TypeId(pub u32);

#[derive(Debug, Clone, PartialEq)]
pub struct Schema {
	system: TypeSystem,
	by_name: HashMap<String, TypeId>,
	objects: Vec<ObjectEntry>,
	left_out: Vec<LeftOut>,
}

impl Schema {
	pub fn new(mut system: TypeSystem, objects: Vec<ObjectEntry>, left_out: Vec<LeftOut>) -> Self {
		for directive in own_directives() {
			if !system.directives.iter().any(|known| known.name == directive.name) {
				system.directives.push(directive);
			}
		}
		let used = used_types(&system);
		let known = system.types.iter().map(|ty| ty.name.clone()).collect::<HashSet<_>>();
		system.types.extend(own_types().into_iter().filter(|ty| {
			!known.contains(&ty.name) && (ty.name.starts_with("__") || used.contains(&ty.name))
		}));
		let by_name = system
			.types
			.iter()
			.enumerate()
			.map(|(index, ty)| (ty.name.clone(), TypeId(index as u32)))
			.collect();
		Self {
			system,
			by_name,
			objects,
			left_out,
		}
	}

	pub fn system(&self) -> &TypeSystem {
		&self.system
	}

	pub fn is_empty(&self) -> bool {
		self.objects.is_empty()
	}

	pub fn left_out(&self) -> &[LeftOut] {
		&self.left_out
	}

	pub fn find(&self, name: &str) -> Option<TypeId> {
		self.by_name.get(name).copied()
	}

	pub fn entry(&self, id: TypeId) -> &TypeEntry {
		&self.system.types[id.0 as usize]
	}

	pub fn possible_types(&self, id: TypeId) -> Vec<TypeId> {
		let entry = self.entry(id);
		match &entry.kind {
			TypeShape::Object {
				..
			} => vec![id],
			TypeShape::Union {
				members,
			} => members.iter().filter_map(|member| self.find(member)).collect(),
			TypeShape::Interface {
				..
			} => self.system
				.types
				.iter()
				.enumerate()
				.filter(
					|(_, ty)| matches!(&ty.kind, TypeShape::Object { implements, .. } if implements.contains(&entry.name)),
				)
				.map(|(index, _)| TypeId(index as u32))
				.collect(),
			TypeShape::Scalar(_)
			| TypeShape::Enum {
				..
			}
			| TypeShape::InputObject {
				..
			} => Vec::new(),
		}
	}

	pub(crate) fn object(&self, id: ObjectId) -> &ObjectEntry {
		&self.objects[id.0]
	}

	pub(crate) fn field(&self, parent: TypeId, name: &str) -> Option<&FieldEntry> {
		let entry = self.entry(parent);
		let own = own_fields();
		match name {
			"__typename" => return entry.is_composite().then_some(&own.typename),
			"__schema" if self.is_query(entry) => return Some(&own.schema),
			"__type" if self.is_query(entry) => return Some(&own.ty),
			_ => {}
		}
		match &entry.kind {
			TypeShape::Object {
				fields,
				..
			}
			| TypeShape::Interface {
				fields,
				..
			} => fields.iter().find(|field| field.name == name),
			_ => None,
		}
	}

	pub(crate) fn directive(&self, name: &str) -> Option<&DirectiveEntry> {
		self.system.directives.iter().find(|directive| directive.name == name)
	}

	pub(crate) fn is_query(&self, entry: &TypeEntry) -> bool {
		self.system.query.as_ref() == Some(&entry.name)
	}
}

fn used_types(system: &TypeSystem) -> HashSet<String> {
	let mut used = HashSet::from(["String".to_string(), "Boolean".to_string()]);
	let mut add_inputs = |inputs: &[InputEntry]| {
		for input in inputs {
			used.insert(input.ty.name.0.clone());
		}
	};
	for directive in &system.directives {
		add_inputs(&directive.arguments);
	}
	for ty in &system.types {
		match &ty.kind {
			TypeShape::Object {
				fields,
				..
			}
			| TypeShape::Interface {
				fields,
				..
			} => fields.iter().for_each(|field| add_inputs(&field.arguments)),
			TypeShape::InputObject {
				fields,
				..
			} => add_inputs(fields),
			_ => {}
		}
	}
	for ty in &system.types {
		if let TypeShape::Object {
			fields,
			..
		}
		| TypeShape::Interface {
			fields,
			..
		} = &ty.kind
		{
			used.extend(fields.iter().map(|field| field.ty.name.0.clone()));
		}
	}
	used
}
