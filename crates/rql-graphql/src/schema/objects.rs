// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::{HashMap, HashSet},
	sync::Arc,
};

use reifydb_catalog_api::catalog::Catalog;
use reifydb_model::interface::catalog::{
	column::Column,
	id::{column::ColumnId, object::NamespaceId},
	relationship::{Relationship, RelationshipObject},
};
use reifydb_rql_syntax::print::quote_ident;
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::{
	error::ValueError,
	value::{constraint::Constraint, sumtype::SumTypeId, value_type::ValueType},
};

use crate::{
	compiler::compiler::plan::EnumNames,
	schema::{
		build::{Candidate, ORDER_DIRECTION, unique_fields},
		builtin::type_of,
		catalog::{LeftOut, LeftOutReason},
		changes::{ROW_NUMBER, row_number_column},
		inputs::{direction_type, input, order_type, where_type},
		names::{Start, TypeNames, enum_value_name, field_name},
		types::{
			ColumnEntry, EnumEntry, EnumOrigin, FieldEntry, FieldOrigin, JunctionEntry, LinkEntry,
			ObjectEntry, ObjectId, TypeEntry, TypeShape,
		},
	},
	values::scalar::shown_type,
};

const TAG_ENDING: &str = "_tag";
const KEY_ENDING: &str = "_key";

pub(crate) struct Objects<'a> {
	pub start: &'a Start,
	pub visible: &'a [Candidate],
	pub objects: &'a [Candidate],
	pub paths: &'a HashMap<NamespaceId, String>,
}

struct EnumType {
	name: String,
	taken: bool,
	names: EnumNames,
	all_named: bool,
}

pub(crate) struct Shown {
	pub column: usize,
	pub field: String,
	pub ty: String,
	pub is_enum: bool,
	required: bool,
}

impl Objects<'_> {
	pub(crate) fn build(
		&self,
		catalog: &Catalog,
		tx: &mut Transaction<'_>,
		mut names: TypeNames,
		types: &mut Vec<TypeEntry>,
		left_out: &mut Vec<LeftOut>,
	) -> Result<Vec<ObjectEntry>, ValueError> {
		let enums = self.enum_types(catalog, tx, &mut names, types, left_out)?;
		let mut relationships = catalog.list_relationships_all(tx)?;
		relationships.sort_by_key(|relationship| relationship.id);

		let mut entries = Vec::with_capacity(self.objects.len());
		for object in self.objects {
			let shown = shown_columns(object, &enums, left_out);
			let (links, link_fields) = self.links(object, &relationships, &shown, left_out)?;
			let mut fields = column_fields(object, &shown, &link_fields, left_out);
			fields.extend(link_fields);
			types.push(TypeEntry {
				name: object.ty.clone(),
				description: None,
				kind: TypeShape::Object {
					implements: Vec::new(),
					fields,
				},
			});
			types.push(where_type(object, &shown));
			types.push(order_type(object, &shown, left_out));
			entries.push(ObjectEntry {
				rql: qualified(object)?,
				columns: object
					.columns
					.iter()
					.map(|column| column_entry(column, &enums))
					.chain([row_number_column()])
					.collect(),
				links,
				partition: object.partition.clone(),
			});
		}
		if !entries.is_empty() {
			types.push(direction_type());
		}
		Ok(entries)
	}

	fn enum_types(
		&self,
		catalog: &Catalog,
		tx: &mut Transaction<'_>,
		names: &mut TypeNames,
		types: &mut Vec<TypeEntry>,
		left_out: &mut Vec<LeftOut>,
	) -> Result<HashMap<SumTypeId, EnumType>, ValueError> {
		let mut ids =
			self.objects.iter().flat_map(|object| &object.columns).filter_map(enum_of).collect::<Vec<_>>();
		ids.sort();
		ids.dedup();
		let mut enums = HashMap::new();
		for id in ids {
			let sumtype = catalog.get_sumtype(tx, id)?;
			let namespace = match sumtype.namespace {
				NamespaceId::DEFAULT => "",
				namespace => &self.paths[&namespace],
			};
			let name = names.choose(self.start, namespace, &sumtype.name, |name| [name.to_string()]);
			let taken = !names.take(&[name.clone()]);
			let mut value_names = HashMap::new();
			if !taken {
				let (own, lost) = unique_fields(
					sumtype.variants.iter().map(|variant| variant.name.as_str()),
					&HashSet::new(),
					enum_value_name,
				);
				left_out.extend(lost.into_iter().map(|(index, reason)| LeftOut {
					object: format!(
						"{}::{}.{}",
						self.paths[&sumtype.namespace],
						sumtype.name,
						sumtype.variants[index].name
					),
					reason,
				}));
				value_names.extend(sumtype
					.variants
					.iter()
					.zip(&own)
					.filter_map(|(variant, name)| Some((variant.name.clone(), name.clone()?))));
				let values = sumtype.variants.iter().zip(own).filter_map(|(variant, name)| {
					Some(EnumEntry {
						name: name?,
						description: None,
						deprecated: None,
						origin: EnumOrigin::Tag(variant.tag),
					})
				});
				types.push(TypeEntry {
					name: name.clone(),
					description: None,
					kind: TypeShape::Enum {
						values: values.collect(),
					},
				});
			}
			enums.insert(
				id,
				EnumType {
					name,
					taken,
					all_named: value_names.len() == sumtype.variants.len(),
					names: Arc::new(value_names),
				},
			);
		}
		Ok(enums)
	}

	fn links(
		&self,
		object: &Candidate,
		relationships: &[Relationship],
		shown: &[Shown],
		left_out: &mut Vec<LeftOut>,
	) -> Result<(Vec<LinkEntry>, Vec<FieldEntry>), ValueError> {
		let leaves = |relationship: &Relationship| {
			find(self.visible, relationship.target)
				.is_some_and(|target| self.start.below(&target.path).is_none())
		};
		let (outside, inside) = relationships
			.iter()
			.filter(|relationship| relationship.source == object.id)
			.partition::<Vec<_>, _>(|relationship| leaves(relationship));
		left_out.extend(outside.into_iter().map(|relationship| LeftOut {
			object: format!("{}::{}.{}", object.path, object.name, relationship.name),
			reason: LeftOutReason::OutsideAddress,
		}));
		let (on_enums, own) = inside
			.into_iter()
			.filter_map(|relationship| {
				let target = self.objects.iter().position(|other| other.id == relationship.target)?;
				let junction = match &relationship.junction {
					Some(junction) => Some((junction, find(self.visible, junction.object)?)),
					None => None,
				};
				Some((relationship, target, junction))
			})
			.partition::<Vec<_>, _>(|(relationship, target, junction)| {
				let is_enum = |table: &Candidate, id| {
					enum_of(&table.columns[column_index(table, id, relationship)]).is_some()
				};
				is_enum(object, relationship.source_column)
					|| is_enum(&self.objects[*target], relationship.target_column)
					|| junction.is_some_and(|(junction, table)| {
						is_enum(table, junction.source_column)
							|| is_enum(table, junction.target_column)
					})
			});
		left_out.extend(on_enums.into_iter().map(|(relationship, _, _)| LeftOut {
			object: format!("{}::{}.{}", object.path, object.name, relationship.name),
			reason: LeftOutReason::EnumRelationship,
		}));
		let takes_key = |relationship: &Relationship| {
			let column = column_index(object, relationship.source_column, relationship);
			let key = shown.iter().find(|shown| shown.column == column);
			!relationship.cardinality.is_list()
				&& key.is_some_and(|key| field_name(&relationship.name).as_ref() == Some(&key.field))
		};
		let (keyed, others) =
			own.into_iter().partition::<Vec<_>, _>(|(relationship, _, _)| takes_key(relationship));
		let keys = keyed
			.iter()
			.filter_map(|(relationship, _, _)| Some(key_field(&field_name(&relationship.name)?)));
		let taken = shown.iter().map(|shown| shown.field.clone()).chain(keys).collect();
		let mut own = Vec::new();
		for (group, taken) in [(keyed, HashSet::new()), (others, taken)] {
			let (names, lost) = unique_fields(
				group.iter().map(|(relationship, _, _)| relationship.name.as_str()),
				&taken,
				field_name,
			);
			left_out.extend(lost.into_iter().map(|(index, reason)| LeftOut {
				object: format!("{}::{}.{}", object.path, object.name, group[index].0.name),
				reason,
			}));
			own.extend(group.into_iter().zip(names));
		}
		own.sort_by_key(|((relationship, _, _), _)| relationship.id);

		let mut links = Vec::new();
		let mut fields = Vec::new();
		for ((relationship, target, junction), name) in own {
			let Some(name) = name else {
				continue;
			};
			let other = &self.objects[target];
			fields.push(read_field(
				&name,
				&other.ty,
				relationship.cardinality.is_list(),
				FieldOrigin::Link(links.len()),
			));
			links.push(LinkEntry {
				target: ObjectId(target),
				parent_column: column_index(object, relationship.source_column, relationship),
				child_column: column_index(other, relationship.target_column, relationship),
				cardinality: relationship.cardinality,
				junction: match junction {
					Some((junction, table)) => {
						let name = |id| {
							table.columns[column_index(table, id, relationship)]
								.name
								.clone()
						};
						Some(JunctionEntry {
							rql: qualified(table)?,
							parent_column: name(junction.source_column),
							child_column: name(junction.target_column),
							partition: table.partition.clone(),
						})
					}
					None => None,
				},
			});
		}
		Ok((links, fields))
	}
}

fn find(objects: &[Candidate], id: RelationshipObject) -> Option<&Candidate> {
	objects.iter().find(|object| object.id == id)
}

fn column_index(object: &Candidate, id: ColumnId, relationship: &Relationship) -> usize {
	object.columns.iter().position(|column| column.id == id).unwrap_or_else(|| {
		panic!("relationship '{}' names a column that '{}' does not have", relationship.name, object.name)
	})
}

fn enum_of(column: &Column) -> Option<SumTypeId> {
	match column.constraint.constraint() {
		Some(Constraint::SumType(id)) => Some(*id),
		_ => None,
	}
}

fn shown_name(column: &Column) -> &str {
	match enum_of(column) {
		Some(_) => column.name.strip_suffix(TAG_ENDING).unwrap_or(&column.name),
		None => &column.name,
	}
}

fn column_entry(column: &Column, enums: &HashMap<SumTypeId, EnumType>) -> ColumnEntry {
	ColumnEntry {
		read_as: shown_name(column).to_string(),
		filter_as: column.name.clone(),
		enum_names: enum_of(column).map(|id| enums[&id].names.clone()),
		ty: column.constraint.get_type(),
		required: !column.constraint.is_optional(),
	}
}

fn shown_columns(object: &Candidate, enums: &HashMap<SumTypeId, EnumType>, left_out: &mut Vec<LeftOut>) -> Vec<Shown> {
	let (fields, mut lost) = unique_fields(object.columns.iter().map(shown_name), &HashSet::new(), field_name);
	let mut shown = Vec::new();
	for (index, (column, field)) in object.columns.iter().zip(fields).enumerate() {
		let Some(field) = field else {
			continue;
		};
		let ty = column.constraint.get_type();
		let (name, is_enum, may_be_empty) = match enum_of(column).map(|id| &enums[&id]) {
			Some(own) if own.taken => {
				lost.push((index, LeftOutReason::TypeNameTaken(own.name.clone())));
				continue;
			}
			Some(own) => (own.name.clone(), true, !own.all_named),
			None => match shown_type(&ty) {
				Some(own) => {
					(own.to_string(), false, matches!(ty, ValueType::Float32 | ValueType::Float64))
				}
				None => {
					lost.push((index, LeftOutReason::NoType(ty)));
					continue;
				}
			},
		};
		shown.push(Shown {
			column: index,
			field,
			ty: name,
			is_enum,
			required: !column.constraint.is_optional() && !may_be_empty,
		});
	}
	if !shown.iter().any(|shown| shown.field == ROW_NUMBER) {
		shown.push(Shown {
			column: object.columns.len(),
			field: ROW_NUMBER.to_string(),
			ty: ValueType::Uint64.to_string(),
			is_enum: false,
			required: true,
		});
	}
	lost.sort_by_key(|(index, _)| *index);
	left_out.extend(lost.into_iter().map(|(index, reason)| LeftOut {
		object: format!("{}::{}.{}", object.path, object.name, shown_name(&object.columns[index])),
		reason,
	}));
	shown
}

fn key_field(link: &str) -> String {
	format!("{link}{KEY_ENDING}")
}

fn column_fields(
	object: &Candidate,
	shown: &[Shown],
	links: &[FieldEntry],
	left_out: &mut Vec<LeftOut>,
) -> Vec<FieldEntry> {
	let is_link = |name: &str| links.iter().any(|link| link.name == name);
	let mut fields = Vec::with_capacity(shown.len());
	for own in shown {
		if !is_link(&own.field) {
			fields.push(column_field(own, own.field.clone()));
			continue;
		}
		let name = key_field(&own.field);
		if is_link(&name) || shown.iter().any(|other| other.field == name) {
			left_out.push(LeftOut {
				object: format!("{}::{}.{}", object.path, object.name, object.columns[own.column].name),
				reason: LeftOutReason::FieldNameTaken(name),
			});
			continue;
		}
		fields.push(column_field(own, name));
	}
	fields
}

fn column_field(shown: &Shown, name: String) -> FieldEntry {
	let end = if shown.required {
		"!"
	} else {
		""
	};
	FieldEntry {
		name,
		description: None,
		arguments: Vec::new(),
		ty: type_of(&format!("{}{end}", shown.ty)),
		deprecated: None,
		origin: FieldOrigin::Column(shown.column),
	}
}

pub(crate) fn read_field(name: &str, ty: &str, is_list: bool, origin: FieldOrigin) -> FieldEntry {
	let argument = |name: &str, ty: &str| input(name.to_string(), ty, None);
	FieldEntry {
		name: name.to_string(),
		description: None,
		arguments: vec![
			argument("where", &format!("{ty}Where")),
			argument("orderBy", &format!("{ty}OrderBy")),
			argument("orderDirection", ORDER_DIRECTION),
			argument("skip", "Int32"),
			argument("first", "Int32"),
		],
		ty: match is_list {
			true => type_of(&format!("[{ty}!]")),
			false => type_of(ty),
		},
		deprecated: None,
		origin,
	}
}

fn quoted(name: &str) -> Result<String, ValueError> {
	Ok(quote_ident(name)?.into_owned())
}

fn qualified(object: &Candidate) -> Result<String, ValueError> {
	let segments = object.path.split("::").chain([object.name.as_str()]);
	Ok(segments.map(quoted).collect::<Result<Vec<_>, _>>()?.join("::"))
}
