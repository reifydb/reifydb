// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::HashSet;

use reifydb_model::sort::SortDirection;
use reifydb_rql_syntax::print::quote_ident;
use reifydb_value::value::system_columns::SystemColumn;
use thiserror::Error;

use crate::{
	collect::{CollectedField, collect_fields},
	compiler::compiler::{
		arguments::{ParamList, read_arguments},
		introspection::meta_field,
		plan::{FieldSource, JunctionRead, KEYS_PARAM, ParentLink, PlanField, PlanLimits, Read, ReadPlan},
	},
	document::{
		executable::{OperationType, SelectionSet},
		position::Pos,
	},
	schema::{
		Schema, TypeId,
		types::{FieldEntry, FieldOrigin, JunctionEntry, LinkEntry, ObjectEntry, ObjectId, TypeShape},
	},
	values::Runnable,
};

mod arguments;
mod introspection;
pub mod plan;
pub mod subscription;

pub const LEVELS_MAX: usize = 64;
const TYPE_NAME: &str = "__typename";

#[derive(Error, Debug)]
pub enum CompilerError {
	#[error("more than {max} nested levels at {pos}")]
	TooManyLevels {
		max: usize,
		pos: Pos,
	},
	#[error("the query needs more than {max} reads at {pos}")]
	TooManyReads {
		max: usize,
		pos: Pos,
	},
	#[error("the query asks for more than {max} schema fields at {pos}")]
	TooManyMetaFields {
		max: usize,
		pos: Pos,
	},
	#[error("expected {expected} at {pos}")]
	WrongValue {
		expected: String,
		pos: Pos,
	},
}

impl CompilerError {
	pub(crate) fn position(&self) -> Pos {
		match self {
			CompilerError::TooManyLevels {
				pos,
				..
			}
			| CompilerError::TooManyReads {
				pos,
				..
			}
			| CompilerError::TooManyMetaFields {
				pos,
				..
			}
			| CompilerError::WrongValue {
				pos,
				..
			} => *pos,
		}
	}
}

struct Level {
	object: ObjectId,
	path: Vec<String>,
	link: Option<ParentLink>,
	depth: usize,
}

pub(crate) struct Budget {
	limits: PlanLimits,
	meta_fields: usize,
}

impl Budget {
	pub(crate) fn take_meta_field(&mut self, pos: Pos) -> Result<(), CompilerError> {
		if self.meta_fields == self.limits.meta_fields_max {
			return Err(CompilerError::TooManyMetaFields {
				max: self.limits.meta_fields_max,
				pos,
			});
		}
		self.meta_fields += 1;
		Ok(())
	}
}

pub fn compile(query: &Runnable<'_>, limits: PlanLimits) -> Result<ReadPlan, CompilerError> {
	let system = query.schema().system();
	let root = match query.operation().ty {
		OperationType::Query => &system.query,
		OperationType::Mutation => &system.mutation,
		OperationType::Subscription => &system.subscription,
	};
	let root = root.as_ref().and_then(|name| query.schema().find(name));
	let root = root.expect("the checks accept only an operation with a type");
	let mut budget = Budget {
		limits,
		meta_fields: 0,
	};
	let mut reads = Vec::new();
	let fields =
		walk_namespace(query, &mut budget, &mut reads, root, &[&query.operation().selection_set.node], &[])?;
	Ok(ReadPlan {
		fields,
		reads,
	})
}

fn walk_namespace(
	query: &Runnable<'_>,
	budget: &mut Budget,
	reads: &mut Vec<Read>,
	namespace: TypeId,
	selections: &[&SelectionSet],
	path: &[String],
) -> Result<Vec<PlanField>, CompilerError> {
	let schema = query.schema();
	let mut fields = Vec::new();
	for field in collect_fields(query, namespace, selections) {
		let name = &field.fields[0].node.name.node.0;
		let entry = schema.field(namespace, name).expect("the checks accept only known fields");
		let path = extend(path, field.key);
		let source = match entry.origin {
			FieldOrigin::None if name == TYPE_NAME => {
				FieldSource::TypeName(schema.entry(namespace).name.clone())
			}
			FieldOrigin::None => {
				FieldSource::Introspection(meta_field(query, budget, namespace, &field, 1)?)
			}
			FieldOrigin::Namespace => {
				let inner = schema.find(&entry.ty.name.0).expect("a namespace has a type");
				FieldSource::Namespace(walk_namespace(
					query,
					budget,
					reads,
					inner,
					&selections_of(&field),
					&path,
				)?)
			}
			FieldOrigin::Object(object) => FieldSource::Read(add_read(
				query,
				budget,
				reads,
				&field,
				Level {
					object,
					path,
					link: None,
					depth: 1,
				},
			)?),
			FieldOrigin::Column(_)
			| FieldOrigin::Link(_)
			| FieldOrigin::Changes(_)
			| FieldOrigin::ChangeOp
			| FieldOrigin::ChangeId
			| FieldOrigin::ChangeRow
			| FieldOrigin::Ambiguous => {
				unreachable!("'{name}' is no namespace, table or view")
			}
		};
		fields.push(plan_field(&field, source));
	}
	Ok(fields)
}

fn add_read(
	query: &Runnable<'_>,
	budget: &mut Budget,
	reads: &mut Vec<Read>,
	field: &CollectedField<'_>,
	level: Level,
) -> Result<usize, CompilerError> {
	let first = field.fields[0];
	if level.depth > LEVELS_MAX {
		return Err(CompilerError::TooManyLevels {
			max: LEVELS_MAX,
			pos: first.pos,
		});
	}
	if reads.len() == budget.limits.reads_max {
		return Err(CompilerError::TooManyReads {
			max: budget.limits.reads_max,
			pos: first.pos,
		});
	}
	let schema = query.schema();
	let object = schema.object(level.object);
	let entry = read_entry(schema, level.object);
	let ty = schema.find(&entry.ty.name.0).expect("a table or view has a type");
	let mut params = ParamList::default();
	let arguments = read_arguments(query, first, entry, object, &mut params)?;

	let index = reads.len();
	reads.push(Read {
		path: level.path.clone(),
		pos: first.pos,
		link: level.link,
		rql: String::new(),
		params: params.into_params(),
		fields: Vec::new(),
		skip: arguments.skip,
		first: arguments.first,
	});

	let mut columns = ReadColumns::default();
	let parent = Parent {
		index,
		object: level.object,
		ty,
		path: &level.path,
		depth: level.depth,
	};
	let fields = row_fields(query, budget, reads, &parent, &selections_of(field), &mut columns)?;
	let ReadColumns {
		shown: mut columns,
		keys: parent_columns,
	} = columns;

	let mut steps = vec![format!("from {}", object.rql)];
	if let Some(link) = &reads[index].link {
		steps.push(format!("filter {{ {} in ${KEYS_PARAM} }}", quoted(&link.child_column)));
		columns.push(link.child_column.clone());
	}
	columns.extend(parent_columns);
	if let Some(filter) = arguments.filter {
		steps.push(format!("filter {{ {filter} }}"));
	}
	if let Some(sort) = arguments.sort {
		steps.push(format!("sort {{ {}: {} }}", quoted(&sort.column), direction_word(sort.direction)));
	}
	if let (None, Some(first)) = (&reads[index].link, arguments.first) {
		steps.push(format!("take {}", arguments.skip + first));
	}
	if columns.is_empty() {
		columns.extend(object.columns.first().map(|column| column.read_as.clone()));
	}
	steps.push(map_step(columns));

	reads[index].rql = steps.join(" | ");
	reads[index].fields = fields;
	Ok(index)
}

#[derive(Default)]
struct ReadColumns {
	shown: Vec<String>,
	keys: Vec<String>,
}

struct Parent<'a> {
	index: usize,
	object: ObjectId,
	ty: TypeId,
	path: &'a [String],
	depth: usize,
}

fn row_fields(
	query: &Runnable<'_>,
	budget: &mut Budget,
	reads: &mut Vec<Read>,
	parent: &Parent<'_>,
	selections: &[&SelectionSet],
	columns: &mut ReadColumns,
) -> Result<Vec<PlanField>, CompilerError> {
	let schema = query.schema();
	let object = schema.object(parent.object);
	let ty = parent.ty;
	let mut fields = Vec::new();
	for child in collect_fields(query, ty, selections) {
		let name = &child.fields[0].node.name.node.0;
		let source = match schema.field(ty, name).expect("the checks accept only known fields").origin {
			FieldOrigin::None => FieldSource::TypeName(schema.entry(ty).name.clone()),
			FieldOrigin::Column(column) => {
				let column = &object.columns[column];
				columns.shown.push(column.read_as.clone());
				FieldSource::Column {
					name: column.read_as.clone(),
					enum_names: column.enum_names.clone(),
				}
			}
			FieldOrigin::Link(link) => {
				let entry = &object.links[link];
				let link = parent_link(schema, parent.index, object, entry);
				columns.keys.push(link.parent_column.clone());
				FieldSource::Read(add_read(
					query,
					budget,
					reads,
					&child,
					Level {
						object: entry.target,
						path: extend(parent.path, child.key),
						link: Some(link),
						depth: parent.depth + 1,
					},
				)?)
			}
			FieldOrigin::Namespace
			| FieldOrigin::Object(_)
			| FieldOrigin::Changes(_)
			| FieldOrigin::ChangeOp
			| FieldOrigin::ChangeId
			| FieldOrigin::ChangeRow
			| FieldOrigin::Ambiguous => {
				unreachable!("'{name}' is no column or relationship")
			}
		};
		fields.push(plan_field(&child, source));
	}
	Ok(fields)
}

fn read_entry(schema: &Schema, object: ObjectId) -> &FieldEntry {
	schema.system()
		.types
		.iter()
		.filter_map(|ty| match &ty.kind {
			TypeShape::Object {
				fields,
				..
			} => fields.iter().find(|field| field.origin == FieldOrigin::Object(object)),
			_ => None,
		})
		.next()
		.expect("every table and view has a field in its namespace")
}

fn parent_link(schema: &Schema, parent: usize, object: &ObjectEntry, link: &LinkEntry) -> ParentLink {
	let target = schema.object(link.target);
	let child_column = target.columns[link.child_column].read_as.clone();
	ParentLink {
		parent,
		parent_column: object.columns[link.parent_column].read_as.clone(),
		reads_whole_table: target.partition.as_ref() != Some(&child_column),
		child_column,
		cardinality: link.cardinality,
		junction: link.junction.as_ref().map(junction_read),
	}
}

fn junction_read(junction: &JunctionEntry) -> JunctionRead {
	let steps = [
		format!("from {}", junction.rql),
		format!("filter {{ {} in ${KEYS_PARAM} }}", quoted(&junction.parent_column)),
		map_step(vec![junction.parent_column.clone(), junction.child_column.clone()]),
	];
	JunctionRead {
		rql: steps.join(" | "),
		parent_column: junction.parent_column.clone(),
		child_column: junction.child_column.clone(),
		reads_whole_table: junction.partition.as_ref() != Some(&junction.parent_column),
	}
}

fn selections_of<'a>(field: &CollectedField<'a>) -> Vec<&'a SelectionSet> {
	field.fields.iter().filter_map(|field| field.node.selection_set.as_ref()).map(|set| &set.node).collect()
}

fn plan_field(field: &CollectedField<'_>, source: FieldSource) -> PlanField {
	PlanField {
		key: field.key.to_string(),
		pos: field.fields[0].pos,
		source,
	}
}

fn extend(path: &[String], key: &str) -> Vec<String> {
	let mut path = path.to_vec();
	path.push(key.to_string());
	path
}

fn map_step(columns: Vec<String>) -> String {
	let mut seen = HashSet::new();
	let columns = columns.iter().filter(|column| seen.insert(column.as_str())).map(|column| quoted(column));
	format!("map {{ {} }}", columns.collect::<Vec<_>>().join(", "))
}

fn direction_word(direction: SortDirection) -> &'static str {
	match direction {
		SortDirection::Asc => "asc",
		SortDirection::Desc => "desc",
	}
}

fn quoted(name: &str) -> String {
	if SystemColumn::from_name(name).is_some() {
		return name.to_string();
	}
	quote_ident(name).unwrap_or_else(|error| panic!("the column '{name}' has no name in RQL: {error}")).into_owned()
}
