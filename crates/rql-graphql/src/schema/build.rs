// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::{HashMap, HashSet};

use reifydb_catalog_api::catalog::Catalog;
use reifydb_model::interface::catalog::{
	column::Column, id::object::NamespaceId, namespace::Namespace, policy::PolicyTargetType,
	relationship::RelationshipObject,
};
use reifydb_policy::visible::ReadPolicies;
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::error::ValueError;

use crate::schema::{
	Schema,
	builtin::{OWN_SCALARS, type_of},
	catalog::{LeftOut, LeftOutReason, Visibility},
	changes::{CHANGE_OP, SUBSCRIPTION, change_op_type, change_type, change_type_name, changes_field},
	names::{TypeNames, field_name, type_name},
	objects::{Objects, read_field},
	types::{FieldEntry, FieldOrigin, ObjectId, TypeEntry, TypeShape, TypeSystem},
};

pub(crate) const QUERY: &str = "Query";
pub(crate) const ORDER_DIRECTION: &str = "OrderDirection";

#[derive(Clone)]
pub(crate) struct Candidate {
	pub id: RelationshipObject,
	pub namespace: NamespaceId,
	pub path: String,
	pub name: String,
	pub columns: Vec<Column>,
	pub partition: Option<String>,
	pub field: String,
	pub ty: String,
}

impl Candidate {
	pub(crate) fn own_type_names(&self) -> [String; 4] {
		[self.ty.clone(), format!("{}Where", self.ty), format!("{}OrderBy", self.ty), change_type_name(self)]
	}
}

struct Space {
	namespace: Namespace,
	field: String,
	ty: String,
}

impl Space {
	fn subscription_type(&self) -> String {
		format!("{}{SUBSCRIPTION}", self.ty)
	}
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Root {
	Query,
	Subscription,
}

#[derive(Clone, Copy, PartialEq, Eq, Hash)]
enum Member {
	Space(usize),
	Object(usize),
}

pub(crate) fn build(catalog: &Catalog, tx: &mut Transaction<'_>, visibility: Visibility) -> Result<Schema, ValueError> {
	let mut left_out = Vec::new();
	let mut namespaces = catalog.list_namespaces_all(tx)?;
	namespaces.sort_by_key(|namespace| namespace.id());
	if visibility == Visibility::Everything {
		left_out.extend(namespaces.iter().filter(|namespace| namespace.is_remote()).map(|namespace| LeftOut {
			object: namespace.name().to_string(),
			reason: LeftOutReason::RemoteNamespace,
		}));
	}
	namespaces.retain(|namespace| !namespace.is_remote());

	let paths = namespaces
		.iter()
		.map(|namespace| (namespace.id(), namespace.name().to_string()))
		.collect::<HashMap<_, _>>();
	let visible = candidates(catalog, tx, visibility, &paths)?;
	let mut objects = visible.clone();
	let mut spaces = spaces_with_objects(namespaces, &objects);
	let ambiguous = choose_field_names(&mut spaces, &mut objects, &mut left_out);
	let names = choose_type_names(&mut spaces, &mut objects, &mut left_out);
	drop_empty(&mut spaces, &objects);

	let mut types = level_types(Root::Query, &spaces, &objects, &ambiguous);
	let content = Objects {
		visible: &visible,
		objects: &objects,
		paths: &paths,
	};
	let entries = content.build(catalog, tx, names, &mut types, &mut left_out)?;
	let subscription = (!objects.is_empty()).then(|| SUBSCRIPTION.to_string());
	if subscription.is_some() {
		types.extend(level_types(Root::Subscription, &spaces, &objects, &ambiguous));
		types.extend(objects.iter().map(change_type));
		types.push(change_op_type());
	}
	let system = TypeSystem {
		types,
		query: Some(QUERY.to_string()),
		subscription,
		..TypeSystem::default()
	};
	Ok(Schema::new(system, entries, left_out))
}

fn candidates(
	catalog: &Catalog,
	tx: &mut Transaction<'_>,
	visibility: Visibility,
	paths: &HashMap<NamespaceId, String>,
) -> Result<Vec<Candidate>, ValueError> {
	let tables = catalog.list_tables(tx)?.into_iter().map(|table| Candidate {
		id: table.id.into(),
		namespace: table.namespace,
		path: String::new(),
		name: table.name.clone(),
		partition: table.partition_by.first().map(|column| column.name.clone()),
		columns: table.columns,
		field: String::new(),
		ty: String::new(),
	});
	let views = catalog.list_views_all(tx)?.into_iter().map(|view| Candidate {
		id: view.id().into(),
		namespace: view.namespace(),
		path: String::new(),
		name: view.name().to_string(),
		partition: view.partition_by().first().map(|column| column.name.clone()),
		columns: view.columns().to_vec(),
		field: String::new(),
		ty: String::new(),
	});
	let mut objects = tables.chain(views).collect::<Vec<_>>();
	objects.retain(|object| paths.contains_key(&object.namespace));
	for object in &mut objects {
		object.path = paths[&object.namespace].clone();
	}
	if visibility == Visibility::WithReadPolicy {
		let policies = ReadPolicies::load(catalog, tx)?;
		objects.retain(|object| {
			let target = match object.id {
				RelationshipObject::Table(_) => PolicyTargetType::Table,
				RelationshipObject::View(_) => PolicyTargetType::View,
			};
			policies.opens(target, &object.path, &object.name)
		});
	}
	objects.sort_by_key(|object| object.id.number());
	Ok(objects)
}

fn spaces_with_objects(namespaces: Vec<Namespace>, objects: &[Candidate]) -> Vec<Space> {
	let used = used_namespaces(namespaces.iter(), objects);
	namespaces
		.into_iter()
		.filter(|namespace| namespace.id() != NamespaceId::DEFAULT && used.contains(&namespace.id()))
		.map(|namespace| Space {
			namespace,
			field: String::new(),
			ty: String::new(),
		})
		.collect()
}

fn choose_field_names(
	spaces: &mut Vec<Space>,
	objects: &mut Vec<Candidate>,
	left_out: &mut Vec<LeftOut>,
) -> Vec<String> {
	let mut levels: HashMap<NamespaceId, Vec<Member>> = HashMap::new();
	for (index, space) in spaces.iter().enumerate() {
		levels.entry(space.namespace.parent_id()).or_default().push(Member::Space(index));
	}
	for (index, object) in objects.iter().enumerate() {
		let level = match object.namespace {
			NamespaceId::DEFAULT => NamespaceId::ROOT,
			namespace => namespace,
		};
		levels.entry(level).or_default().push(Member::Object(index));
	}

	let real_name = |member: &Member| match member {
		Member::Space(index) => spaces[*index].namespace.local_name().to_string(),
		Member::Object(index) => objects[*index].name.clone(),
	};
	let mut ambiguous = Vec::new();
	let mut chosen: HashMap<Member, String> = HashMap::new();
	let mut lost = Vec::new();
	for members in levels.values() {
		let names = members.iter().map(real_name).collect::<Vec<_>>();
		let doubled = names
			.iter()
			.enumerate()
			.filter(|(index, name)| names[..*index].contains(name))
			.map(|(_, name)| name.clone())
			.collect::<HashSet<_>>();
		let (clear, unclear): (Vec<_>, Vec<_>) =
			members.iter().zip(names).partition(|(_, name)| !doubled.contains(name));
		for (member, name) in unclear {
			lost.push((*member, LeftOutReason::FieldNameTaken(name)));
		}
		let (fields, taken) = unique_fields(clear.iter().map(|(_, name)| name.as_str()), &doubled, field_name);
		for ((member, _), field) in clear.iter().zip(fields) {
			if let Some(field) = field {
				chosen.insert(**member, field);
			}
		}
		lost.extend(taken.into_iter().map(|(index, reason)| (*clear[index].0, reason)));
		ambiguous.extend(doubled);
	}

	lost.sort_by_key(|(member, _)| match member {
		Member::Space(index) => (0, *index),
		Member::Object(index) => (1, *index),
	});
	left_out.extend(lost.into_iter().map(|(member, reason)| LeftOut {
		object: match member {
			Member::Space(index) => spaces[index].namespace.name().to_string(),
			Member::Object(index) => format!("{}::{}", objects[index].path, objects[index].name),
		},
		reason,
	}));
	for (index, space) in spaces.iter_mut().enumerate() {
		space.field = chosen.remove(&Member::Space(index)).unwrap_or_default();
	}
	for (index, object) in objects.iter_mut().enumerate() {
		object.field = chosen.remove(&Member::Object(index)).unwrap_or_default();
	}
	drop_unreachable(spaces, objects);
	ambiguous.sort();
	ambiguous
}

pub(crate) type Lost = Vec<(usize, LeftOutReason)>;

pub(crate) fn unique_fields<'a>(
	names: impl Iterator<Item = &'a str>,
	reserved: &HashSet<String>,
	fit: impl Fn(&str) -> Option<String>,
) -> (Vec<Option<String>>, Lost) {
	let names = names.collect::<Vec<_>>();
	let mut fields = names.iter().map(|name| fit(name)).collect::<Vec<_>>();
	let mut lost = Vec::new();
	let mut taken = reserved.clone();
	let unchanged = |index: usize| fields[index].as_deref() == Some(names[index]);
	let order = (0..names.len())
		.filter(|index| unchanged(*index))
		.chain((0..names.len()).filter(|index| !unchanged(*index)))
		.collect::<Vec<_>>();
	for index in order {
		match fields[index].take() {
			None => lost.push((index, LeftOutReason::ReservedName)),
			Some(field) if !taken.insert(field.clone()) => {
				lost.push((index, LeftOutReason::FieldNameTaken(field)))
			}
			Some(field) => fields[index] = Some(field),
		}
	}
	lost.sort_by_key(|(index, _)| *index);
	(fields, lost)
}

fn drop_unreachable(spaces: &mut Vec<Space>, objects: &mut Vec<Candidate>) {
	let mut reachable = HashSet::from([NamespaceId::ROOT, NamespaceId::DEFAULT]);
	let mut waiting = spaces.iter().filter(|space| !space.field.is_empty()).collect::<Vec<_>>();
	loop {
		let before = waiting.len();
		waiting.retain(|space| {
			let found = reachable.contains(&space.namespace.parent_id());
			if found {
				reachable.insert(space.namespace.id());
			}
			!found
		});
		if waiting.len() == before {
			break;
		}
	}
	spaces.retain(|space| reachable.contains(&space.namespace.id()));
	objects.retain(|object| !object.field.is_empty() && reachable.contains(&object.namespace));
}

fn used_namespaces<'a>(namespaces: impl Iterator<Item = &'a Namespace>, objects: &[Candidate]) -> HashSet<NamespaceId> {
	let parents = namespaces.map(|namespace| (namespace.id(), namespace.parent_id())).collect::<HashMap<_, _>>();
	let mut used = HashSet::new();
	for object in objects {
		let mut next = Some(object.namespace);
		while let Some(id) = next.filter(|id| used.insert(*id)) {
			next = parents.get(&id).copied();
		}
	}
	used
}

fn drop_empty(spaces: &mut Vec<Space>, objects: &[Candidate]) {
	let used = used_namespaces(spaces.iter().map(|space| &space.namespace), objects);
	spaces.retain(|space| used.contains(&space.namespace.id()));
}

fn choose_type_names(spaces: &mut Vec<Space>, objects: &mut Vec<Candidate>, left_out: &mut Vec<LeftOut>) -> TypeNames {
	let mut names = TypeNames::default();
	let own = OWN_SCALARS.iter().map(|(name, _)| *name).chain([QUERY, ORDER_DIRECTION, SUBSCRIPTION, CHANGE_OP]);
	names.take(&own.map(String::from).collect::<Vec<_>>());
	for space in spaces.iter_mut() {
		space.ty = type_name(space.namespace.name(), "");
		let own = [space.ty.clone(), space.subscription_type()];
		if let Some(taken) = names.find_taken(&own) {
			space.field.clear();
			left_out.push(LeftOut {
				object: space.namespace.name().to_string(),
				reason: LeftOutReason::TypeNameTaken(taken),
			});
		} else {
			names.take(&own);
		}
	}
	drop_unreachable(spaces, objects);
	for object in objects.iter_mut() {
		let namespace = match object.namespace {
			NamespaceId::DEFAULT => "",
			_ => &object.path,
		};
		object.ty = type_name(namespace, &object.name);
		let own = object.own_type_names();
		if let Some(taken) = names.find_taken(&own) {
			object.field.clear();
			left_out.push(LeftOut {
				object: format!("{}::{}", object.path, object.name),
				reason: LeftOutReason::TypeNameTaken(taken),
			});
		} else {
			names.take(&own);
		}
	}
	objects.retain(|object| !object.field.is_empty());
	names
}

fn level_types(root: Root, spaces: &[Space], objects: &[Candidate], ambiguous: &[String]) -> Vec<TypeEntry> {
	let name = match root {
		Root::Query => QUERY,
		Root::Subscription => SUBSCRIPTION,
	};
	let mut types = vec![level_type(root, name, NamespaceId::ROOT, spaces, objects, ambiguous)];
	types.extend(spaces
		.iter()
		.map(|space| level_type(root, &space_type(root, space), space.namespace.id(), spaces, objects, &[])));
	types
}

fn space_type(root: Root, space: &Space) -> String {
	match root {
		Root::Query => space.ty.clone(),
		Root::Subscription => space.subscription_type(),
	}
}

fn level_type(
	root: Root,
	name: &str,
	level: NamespaceId,
	spaces: &[Space],
	objects: &[Candidate],
	ambiguous: &[String],
) -> TypeEntry {
	let below = spaces.iter().filter(|space| space.namespace.parent_id() == level).map(|space| FieldEntry {
		name: space.field.clone(),
		description: None,
		arguments: Vec::new(),
		ty: type_of(&format!("{}!", space_type(root, space))),
		deprecated: None,
		origin: FieldOrigin::Namespace,
	});
	let own = match level {
		NamespaceId::ROOT => NamespaceId::DEFAULT,
		_ => level,
	};
	let own_objects = objects.iter().enumerate().filter(|(_, object)| object.namespace == own);
	let reads = own_objects.map(|(index, object)| match root {
		Root::Query => read_field(&object.field, &object.ty, true, FieldOrigin::Object(ObjectId(index))),
		Root::Subscription => changes_field(object, ObjectId(index)),
	});
	let unclear = ambiguous.iter().map(|name| FieldEntry {
		name: name.clone(),
		description: None,
		arguments: Vec::new(),
		ty: type_of("String"),
		deprecated: None,
		origin: FieldOrigin::Ambiguous,
	});
	TypeEntry {
		name: name.to_string(),
		description: None,
		kind: TypeShape::Object {
			implements: Vec::new(),
			fields: below.chain(reads).chain(unclear).collect(),
		},
	}
}
