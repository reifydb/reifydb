// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::{HashMap, HashSet};

use reifydb_catalog_api::catalog::Catalog;
use reifydb_model::interface::catalog::{
	column::Column,
	id::{column::ColumnId, object::NamespaceId},
	namespace::Namespace,
	partition::PartitionColumn,
	policy::PolicyTargetType,
	relationship::RelationshipObject,
	ringbuffer::EvictionVisibility,
	storage::StorageId,
};
use reifydb_policy::visible::ReadPolicies;
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::{
	error::ValueError,
	value::{
		constraint::{Constraint, TypeConstraint},
		sumtype::SumTypeId,
		value_type::ValueType,
	},
};

use crate::schema::{
	Schema,
	builtin::{own_scalars, type_of},
	catalog::{LeftOut, LeftOutReason, Visibility},
	changes::{CHANGE_OP, SUBSCRIPTION, change_op_type, change_type, change_type_name, changes_field},
	names::{Start, TypeNames, field_name},
	objects::{Objects, read_field},
	types::{FieldEntry, FieldOrigin, ObjectId, TypeEntry, TypeShape, TypeSystem},
};

pub(crate) const QUERY: &str = "Query";
pub(crate) const ORDER_DIRECTION: &str = "OrderDirection";
const SERIES_TAG: &str = "tag";

#[derive(Clone)]
pub(crate) struct Candidate {
	pub id: RelationshipObject,
	pub namespace: NamespaceId,
	pub path: String,
	pub name: String,
	pub columns: Vec<Column>,
	pub partition: Option<String>,
	pub ttl_is_silent: bool,
	pub field: String,
	pub ty: String,
}

impl Candidate {
	fn new(
		id: impl Into<RelationshipObject>,
		namespace: NamespaceId,
		name: &str,
		columns: Vec<Column>,
		partition_by: &[PartitionColumn],
	) -> Self {
		Self {
			id: id.into(),
			namespace,
			path: String::new(),
			name: name.to_string(),
			columns,
			partition: partition_by.first().map(|column| column.name.clone()),
			ttl_is_silent: false,
			field: String::new(),
			ty: String::new(),
		}
	}

	fn is_below(&self, start: &Start) -> bool {
		start.below(&self.path).is_some()
	}
}

struct Space {
	namespace: Namespace,
	field: String,
	ty: String,
}

fn object_type_names(ty: &str) -> [String; 4] {
	[ty.to_string(), format!("{ty}Where"), format!("{ty}OrderBy"), change_type_name(ty)]
}

fn space_type_names(ty: &str) -> [String; 2] {
	[ty.to_string(), format!("{ty}{SUBSCRIPTION}")]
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

pub(crate) fn build(
	catalog: &Catalog,
	tx: &mut Transaction<'_>,
	visibility: Visibility,
	start: NamespaceId,
) -> Result<Schema, ValueError> {
	let mut left_out = Vec::new();
	let mut namespaces = catalog.list_namespaces_all(tx)?;
	namespaces.sort_by_key(|namespace| namespace.id());
	let start = Start {
		id: start,
		path: match start {
			NamespaceId::ROOT => String::new(),
			_ => catalog.get_namespace(tx, start)?.name().to_string(),
		},
	};
	if visibility == Visibility::Everything {
		let remote = namespaces
			.iter()
			.filter(|namespace| namespace.is_remote() && start.below(namespace.name()).is_some());
		left_out.extend(remote.map(|namespace| LeftOut {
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
	let mut objects = visible.iter().filter(|object| object.is_below(&start)).cloned().collect::<Vec<_>>();
	for object in &mut objects {
		object.ttl_is_silent = ttl_is_silent(catalog, tx, object.id.into())?;
	}
	namespaces.retain(|namespace| namespace.id() != start.id && start.below(namespace.name()).is_some());
	let mut spaces = spaces_with_objects(namespaces, &objects);
	let ambiguous = choose_field_names(&start, &mut spaces, &mut objects, &mut left_out);
	let names = choose_type_names(&start, &mut spaces, &mut objects, &mut left_out);
	drop_empty(&mut spaces, &objects);

	let mut types = level_types(Root::Query, start.id, &spaces, &objects, &ambiguous);
	let content = Objects {
		start: &start,
		visible: &visible,
		objects: &objects,
		paths: &paths,
	};
	let entries = content.build(catalog, tx, names, &mut types, &mut left_out)?;
	let subscription = (!objects.is_empty()).then(|| SUBSCRIPTION.to_string());
	if subscription.is_some() {
		types.extend(level_types(Root::Subscription, start.id, &spaces, &objects, &ambiguous));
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
	let mut objects = Vec::new();
	objects.extend(catalog.list_tables(tx)?.into_iter().map(|table| {
		Candidate::new(table.id, table.namespace, &table.name, table.columns, &table.partition_by)
	}));
	objects.extend(catalog.list_views_all(tx)?.into_iter().map(|view| {
		Candidate::new(view.id(), view.namespace(), view.name(), view.columns().to_vec(), view.partition_by())
	}));
	objects.extend(catalog.list_series(tx)?.into_iter().map(|series| {
		let columns = series.columns.into_iter().chain(series.tag.map(tag_column)).collect();
		Candidate::new(series.id, series.namespace, &series.name, columns, &series.partition_by)
	}));
	objects.extend(catalog.list_ringbuffers(tx)?.into_iter().map(|ringbuffer| {
		let columns = ringbuffer.columns;
		Candidate::new(ringbuffer.id, ringbuffer.namespace, &ringbuffer.name, columns, &ringbuffer.partition_by)
	}));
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
				RelationshipObject::Series(_) => PolicyTargetType::Series,
				RelationshipObject::RingBuffer(_) => PolicyTargetType::RingBuffer,
			};
			policies.opens(target, &object.path, &object.name)
		});
	}
	objects.sort_by_key(|object| object.id.number());
	Ok(objects)
}

fn ttl_is_silent(catalog: &Catalog, tx: &mut Transaction<'_>, storage: StorageId) -> Result<bool, ValueError> {
	let settings = catalog.find_row_settings(tx, storage)?;
	if settings.is_none_or(|settings| settings.ttl.is_none()) {
		return Ok(false);
	}
	Ok(catalog.find_ttl_eviction(tx, storage)? == EvictionVisibility::Silent)
}

fn tag_column(tag: SumTypeId) -> Column {
	Column {
		id: ColumnId(0),
		name: SERIES_TAG.to_string(),
		constraint: TypeConstraint::with_constraint(ValueType::Uint8, Constraint::SumType(tag)),
		properties: Vec::new(),
		auto_increment: false,
		dictionary_id: None,
	}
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
	start: &Start,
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
	drop_unreachable(start, spaces, objects);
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

fn drop_unreachable(start: &Start, spaces: &mut Vec<Space>, objects: &mut Vec<Candidate>) {
	let mut reachable = HashSet::from([start.id]);
	if start.id == NamespaceId::ROOT {
		reachable.insert(NamespaceId::DEFAULT);
	}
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

fn choose_type_names(
	start: &Start,
	spaces: &mut Vec<Space>,
	objects: &mut Vec<Candidate>,
	left_out: &mut Vec<LeftOut>,
) -> TypeNames {
	let own = [QUERY, ORDER_DIRECTION, SUBSCRIPTION, CHANGE_OP].map(String::from);
	let mut names = TypeNames::new(own_scalars().map(|(name, _)| name).chain(own));
	for space in spaces.iter_mut() {
		space.ty = names.choose(start, space.namespace.name(), "", space_type_names);
		let own = space_type_names(&space.ty);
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
	drop_unreachable(start, spaces, objects);
	for object in objects.iter_mut() {
		let namespace = match object.namespace {
			NamespaceId::DEFAULT => "",
			_ => &object.path,
		};
		object.ty = names.choose(start, namespace, &object.name, object_type_names);
		let own = object_type_names(&object.ty);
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

fn level_types(
	root: Root,
	start: NamespaceId,
	spaces: &[Space],
	objects: &[Candidate],
	ambiguous: &[String],
) -> Vec<TypeEntry> {
	let name = match root {
		Root::Query => QUERY,
		Root::Subscription => SUBSCRIPTION,
	};
	let mut types = vec![level_type(root, name, start, spaces, objects, ambiguous)];
	types.extend(spaces
		.iter()
		.map(|space| level_type(root, &space_type(root, space), space.namespace.id(), spaces, objects, &[])));
	types
}

fn space_type(root: Root, space: &Space) -> String {
	match root {
		Root::Query => space.ty.clone(),
		Root::Subscription => format!("{}{SUBSCRIPTION}", space.ty),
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
