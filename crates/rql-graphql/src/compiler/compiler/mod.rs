// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::HashSet;

use reifydb_catalog::catalog::Catalog;
use reifydb_model::{
	interface::catalog::{
		id::column::ColumnId,
		namespace::Namespace,
		relationship::{Relationship, RelationshipJunction},
	},
	sort::SortDirection,
};
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{error::ValueError, value::value_type::ValueType};
use thiserror::Error;

use crate::{
	compiler::compiler::{
		arguments::{ParamList, read_arguments, unknown_argument},
		plan::{FieldSource, JunctionRead, KEYS_PARAM, ParentLink, PlanField, Read, ReadPlan},
		resolve::{Entry, ReadObject, quoted},
	},
	document::{
		Definition, Document,
		executable::{Field, OperationDefinition, OperationType, Selection, SelectionSet},
		position::{Pos, Positioned},
		value::{Name, Value},
	},
};

mod arguments;
pub mod plan;
mod resolve;
mod value;

pub const LEVELS_MAX: usize = 64;

#[derive(Error, Debug)]
pub enum CompilerError {
	#[error("the document has no operation")]
	NoOperation,
	#[error("{syntax} at {pos} is not supported")]
	UnsupportedSyntax {
		syntax: &'static str,
		pos: Pos,
	},
	#[error("more than {max} nested levels at {pos}")]
	TooManyLevels {
		max: usize,
		pos: Pos,
	},
	#[error("unknown field '{field}' at {pos}")]
	UnknownField {
		field: String,
		pos: Pos,
	},
	#[error("'{name}' at {pos} is both a table or view of the default namespace and a namespace")]
	AmbiguousName {
		name: String,
		pos: Pos,
	},
	#[error("remote namespace '{name}' at {pos} is not supported")]
	RemoteNamespace {
		name: String,
		pos: Pos,
	},
	#[error("field '{field}' at {pos} needs a selection of fields")]
	MissingSelection {
		field: String,
		pos: Pos,
	},
	#[error("the answer already has a field '{key}', the second one is at {pos}")]
	RepeatedField {
		key: String,
		pos: Pos,
	},
	#[error("unknown argument '{argument}' at {pos}")]
	UnknownArgument {
		argument: String,
		pos: Pos,
	},
	#[error("expected {expected} at {pos}")]
	WrongValue {
		expected: String,
		pos: Pos,
	},
	#[error("column '{column}' has the type {ty}, which has no literal yet, at {pos}")]
	UnsupportedType {
		column: String,
		ty: ValueType,
		pos: Pos,
	},
	#[error("relationship '{relationship}' points at an object or column that does not exist")]
	BrokenRelationship {
		relationship: String,
	},
	#[error("catalog error: {0}")]
	Catalog(#[from] ValueError),
}

pub struct Compiler {
	catalog: Catalog,
}

struct Reads<'a> {
	document: &'a Document,
	list: Vec<Read>,
}

struct Level<'a> {
	object: &'a ReadObject,
	path: Vec<String>,
	link: Option<ParentLink>,
	depth: usize,
}

impl Compiler {
	pub fn new(catalog: Catalog) -> Self {
		Self {
			catalog,
		}
	}

	pub fn compile(&self, tx: &mut Transaction<'_>, document: &Document) -> Result<ReadPlan, CompilerError> {
		let operation = runnable_operation(document)?;
		let mut reads = Reads {
			document,
			list: Vec::new(),
		};
		let fields = self.walk_namespace(tx, &mut reads, None, &operation.selection_set.node, &[])?;
		Ok(ReadPlan {
			fields,
			reads: reads.list,
		})
	}

	fn walk_namespace(
		&self,
		tx: &mut Transaction<'_>,
		reads: &mut Reads<'_>,
		namespace: Option<&Namespace>,
		selection: &SelectionSet,
		path: &[String],
	) -> Result<Vec<PlanField>, CompilerError> {
		let mut fields = Vec::new();
		for field in selected_fields(reads.document, selection)? {
			let name = &field.node.name;
			let entry = match namespace {
				Some(namespace) => self.resolve_in(tx, namespace, name)?,
				None => self.resolve_top(tx, name)?,
			};
			let path = extend(path, field);
			let source = match entry {
				Entry::Namespace(child) => {
					refuse_arguments(field)?;
					let selection = selection_of(field)?;
					FieldSource::Namespace(self.walk_namespace(
						tx,
						reads,
						Some(&child),
						selection,
						&path,
					)?)
				}
				Entry::Object(object) => FieldSource::Read(self.add_read(
					tx,
					reads,
					field,
					Level {
						object: &object,
						path,
						link: None,
						depth: 1,
					},
				)?),
			};
			fields.push(plan_field(field, source));
		}
		Ok(fields)
	}

	fn add_read(
		&self,
		tx: &mut Transaction<'_>,
		reads: &mut Reads<'_>,
		field: &Positioned<Field>,
		level: Level<'_>,
	) -> Result<usize, CompilerError> {
		if level.depth > LEVELS_MAX {
			return Err(CompilerError::TooManyLevels {
				max: LEVELS_MAX,
				pos: field.pos,
			});
		}
		let object = level.object;
		let selection = selection_of(field)?;
		let mut params = ParamList::default();
		let arguments = read_arguments(reads.document, field, object, &mut params)?;

		let index = reads.list.len();
		reads.list.push(Read {
			path: level.path.clone(),
			link: level.link,
			rql: String::new(),
			params: params.into_params(),
			fields: Vec::new(),
			skip: arguments.skip,
			first: arguments.first,
		});

		let mut fields = Vec::new();
		let mut columns = Vec::new();
		let mut parent_columns = Vec::new();
		for child in selected_fields(reads.document, selection)? {
			let name = &child.node.name;
			if child.node.selection_set.is_some() {
				let (target, link) = self.link_child(tx, index, object, child)?;
				parent_columns.push(link.parent_column.clone());
				let read = self.add_read(
					tx,
					reads,
					child,
					Level {
						object: &target,
						path: extend(&level.path, child),
						link: Some(link),
						depth: level.depth + 1,
					},
				)?;
				fields.push(plan_field(child, FieldSource::Read(read)));
			} else if let Some(column) = object.columns().iter().find(|column| column.name == name.node.0) {
				refuse_arguments(child)?;
				columns.push(column.name.clone());
				fields.push(plan_field(child, FieldSource::Column(column.name.clone())));
			} else if self.find_relationship(tx, object, name)?.is_some() {
				return Err(missing_selection(child));
			} else {
				return Err(unknown_field(name));
			}
		}

		let mut steps = vec![format!("from {}", self.qualified_name(tx, object)?)];
		if let Some(link) = &reads.list[index].link {
			steps.push(format!("filter {{ {} in ${KEYS_PARAM} }}", quoted(&link.child_column)?));
			columns.push(link.child_column.clone());
		}
		columns.extend(parent_columns);
		if let Some(filter) = arguments.filter {
			steps.push(format!("filter {{ {filter} }}"));
		}
		if let Some(sort) = arguments.sort {
			steps.push(format!("sort {{ {}: {} }}", quoted(&sort.column)?, direction_word(sort.direction)));
		}
		if let (None, Some(first)) = (&reads.list[index].link, arguments.first) {
			steps.push(format!("take {}", arguments.skip + first));
		}
		steps.push(map_step(columns)?);

		reads.list[index].rql = steps.join(" | ");
		reads.list[index].fields = fields;
		Ok(index)
	}

	fn link_child(
		&self,
		tx: &mut Transaction<'_>,
		parent: usize,
		object: &ReadObject,
		field: &Positioned<Field>,
	) -> Result<(ReadObject, ParentLink), CompilerError> {
		let name = &field.node.name;
		let relationship = self.find_relationship(tx, object, name)?.ok_or_else(|| unknown_field(name))?;
		let target = self.find_object(tx, relationship.target)?;
		let child_column = column_name(&target, relationship.target_column, &relationship)?;
		let junction = match &relationship.junction {
			Some(junction) => Some(self.junction_read(tx, junction, &relationship)?),
			None => None,
		};
		let link = ParentLink {
			parent,
			parent_column: column_name(object, relationship.source_column, &relationship)?,
			reads_whole_table: reads_whole_table(&target, &child_column),
			child_column,
			cardinality: relationship.cardinality,
			junction,
		};
		Ok((target, link))
	}

	fn junction_read(
		&self,
		tx: &mut Transaction<'_>,
		junction: &RelationshipJunction,
		relationship: &Relationship,
	) -> Result<JunctionRead, CompilerError> {
		let object = self.find_object(tx, junction.object)?;
		let parent_column = column_name(&object, junction.source_column, relationship)?;
		let child_column = column_name(&object, junction.target_column, relationship)?;
		let steps = [
			format!("from {}", self.qualified_name(tx, &object)?),
			format!("filter {{ {} in ${KEYS_PARAM} }}", quoted(&parent_column)?),
			map_step(vec![parent_column.clone(), child_column.clone()])?,
		];
		Ok(JunctionRead {
			rql: steps.join(" | "),
			reads_whole_table: reads_whole_table(&object, &parent_column),
			parent_column,
			child_column,
		})
	}

	fn find_relationship(
		&self,
		tx: &mut Transaction<'_>,
		object: &ReadObject,
		name: &Positioned<Name>,
	) -> Result<Option<Relationship>, CompilerError> {
		Ok(self.catalog.find_relationship_by_name(tx, object.namespace(), object.id(), &name.node.0)?)
	}
}

fn selected_fields<'a>(
	document: &'a Document,
	selection: &SelectionSet,
) -> Result<Vec<&'a Positioned<Field>>, CompilerError> {
	let mut keys = HashSet::new();
	let mut fields = Vec::with_capacity(selection.items.len());
	for id in &selection.items {
		let Selection::Field(field) = document.selection(*id) else {
			unreachable!("fragments are refused before a level is built");
		};
		let key = field.node.response_key();
		if !keys.insert(key.node.0.as_str()) {
			return Err(CompilerError::RepeatedField {
				key: key.node.0.clone(),
				pos: field.pos,
			});
		}
		fields.push(field);
	}
	Ok(fields)
}

fn selection_of(field: &Positioned<Field>) -> Result<&SelectionSet, CompilerError> {
	field.node.selection_set.as_ref().map(|selection| &selection.node).ok_or_else(|| missing_selection(field))
}

fn refuse_arguments(field: &Positioned<Field>) -> Result<(), CompilerError> {
	match field.node.arguments.first() {
		Some(argument) => Err(unknown_argument(&argument.name)),
		None => Ok(()),
	}
}

fn missing_selection(field: &Positioned<Field>) -> CompilerError {
	CompilerError::MissingSelection {
		field: field.node.name.node.0.clone(),
		pos: field.node.name.pos,
	}
}

fn unknown_field(name: &Positioned<Name>) -> CompilerError {
	CompilerError::UnknownField {
		field: name.node.0.clone(),
		pos: name.pos,
	}
}

fn plan_field(field: &Positioned<Field>, source: FieldSource) -> PlanField {
	PlanField {
		key: field.node.response_key().node.0.clone(),
		source,
	}
}

fn extend(path: &[String], field: &Positioned<Field>) -> Vec<String> {
	let mut path = path.to_vec();
	path.push(field.node.response_key().node.0.clone());
	path
}

fn map_step(columns: Vec<String>) -> Result<String, CompilerError> {
	let mut seen = HashSet::new();
	let columns = columns
		.iter()
		.filter(|column| seen.insert(column.as_str()))
		.map(|column| quoted(column))
		.collect::<Result<Vec<_>, _>>()?;
	Ok(format!("map {{ {} }}", columns.join(", ")))
}

fn direction_word(direction: SortDirection) -> &'static str {
	match direction {
		SortDirection::Asc => "asc",
		SortDirection::Desc => "desc",
	}
}

fn reads_whole_table(object: &ReadObject, column: &str) -> bool {
	object.partition_by().first().is_none_or(|partition| partition.name != column)
}

fn column_name(object: &ReadObject, id: ColumnId, relationship: &Relationship) -> Result<String, CompilerError> {
	object.columns().iter().find(|column| column.id == id).map(|column| column.name.clone()).ok_or_else(|| {
		CompilerError::BrokenRelationship {
			relationship: relationship.name.clone(),
		}
	})
}

fn runnable_operation(document: &Document) -> Result<&OperationDefinition, CompilerError> {
	if let Some((syntax, pos)) = first_unsupported(document) {
		return Err(CompilerError::UnsupportedSyntax {
			syntax,
			pos,
		});
	}
	document.definitions
		.iter()
		.find_map(|definition| match definition {
			Definition::Operation(operation) => Some(&operation.node),
			_ => None,
		})
		.ok_or(CompilerError::NoOperation)
}

fn first_unsupported(document: &Document) -> Option<(&'static str, Pos)> {
	let mut operations = 0;
	let definitions = document.definitions.iter().filter_map(|definition| match definition {
		Definition::Operation(operation) => {
			operations += 1;
			if operations > 1 {
				return Some(("second operation", operation.pos));
			}
			unsupported_operation(operation)
		}
		Definition::Fragment(fragment) => Some(("fragment definition", fragment.pos)),
		Definition::Schema(schema) => Some(("schema definition", schema.pos)),
		Definition::Type(ty) => Some(("type definition", ty.pos)),
		Definition::Directive(directive) => Some(("directive definition", directive.pos)),
	});
	let selections = document.selections.iter().filter_map(|selection| match selection {
		Selection::Field(field) => field.node.directives.first().map(|directive| ("directive", directive.pos)),
		Selection::FragmentSpread(spread) => Some(("fragment spread", spread.pos)),
		Selection::InlineFragment(fragment) => Some(("inline fragment", fragment.pos)),
	});
	let values = document
		.values
		.iter()
		.filter(|value| matches!(value.node, Value::Variable(_)))
		.map(|value| ("variable", value.pos));
	definitions.chain(selections).chain(values).min_by_key(|(_, pos)| *pos)
}

fn unsupported_operation(operation: &Positioned<OperationDefinition>) -> Option<(&'static str, Pos)> {
	match operation.node.ty {
		OperationType::Mutation => return Some(("mutation", operation.pos)),
		OperationType::Subscription => return Some(("subscription", operation.pos)),
		OperationType::Query => {}
	}
	let variable = operation.node.variable_definitions.first();
	variable.map(|variable| ("variable definition", variable.pos))
		.or_else(|| operation.node.directives.first().map(|directive| ("directive", directive.pos)))
}
