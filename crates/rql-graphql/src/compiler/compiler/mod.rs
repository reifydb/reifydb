// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog::catalog::Catalog;
use reifydb_model::interface::catalog::{
	column::Column,
	id::{
		column::ColumnId,
		object::{NamespaceId, TableId},
	},
	relationship::{Relationship, RelationshipCardinality, RelationshipJunction},
	table::Table,
};
use reifydb_rql_syntax::ast::ast::{Ast, AstStatement};
use reifydb_transaction::transaction::Transaction;
use reifydb_value::fragment::Fragment;
use thiserror::Error;

use crate::document::{
	Definition, Document,
	executable::{Field, OperationDefinition, OperationType, Selection},
	position::{Pos, Positioned},
	value::Value,
};

mod ast;
mod lets;

pub const MAX_LEVELS: usize = 64;

#[derive(Error, Debug)]
pub enum CompilerError {
	#[error("Unsupported operation: {0}")]
	UnsupportedOperation(String),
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
	#[error("Top-level selection must be a field")]
	TopLevelSelectionNotField,
	#[error("Unknown root field '{0}'")]
	UnknownRootField(String),
	#[error("Unknown relationship '{field}' on table '{table}'")]
	UnknownRelationship {
		field: String,
		table: String,
	},
	#[error("Catalog error: {0}")]
	Catalog(String),
	#[error("Column id {0:?} not found on table '{1}'")]
	ColumnNotFound(ColumnId, String),
	#[error("Junction table id {0:?} not found")]
	JunctionTableNotFound(TableId),
}

pub struct Compiler {
	catalog: Catalog,
}

impl Compiler {
	pub fn new(catalog: Catalog) -> Self {
		Self {
			catalog,
		}
	}

	pub fn compile(&self, tx: &mut Transaction<'_>, document: &Document) -> Result<AstStatement, CompilerError> {
		let operation = runnable_operation(document)?;
		let root_field = match operation.selection_set.node.items.first().map(|id| document.selection(*id)) {
			Some(Selection::Field(field)) => field,
			_ => return Err(CompilerError::TopLevelSelectionNotField),
		};
		let root_token = self.token(root_field);

		let namespace_id = NamespaceId::DEFAULT;
		let root_name = root_field.node.name.node.0.clone();
		let root_table = self
			.catalog
			.find_table_by_name(tx, namespace_id, &root_name)
			.map_err(|e| CompilerError::Catalog(format!("{e}")))?
			.ok_or_else(|| CompilerError::UnknownRootField(root_name.clone()))?;

		let mut counter: usize = 0;
		let level =
			self.build_level(tx, document, namespace_id, root_field, &root_table, None, &mut counter, 1)?;

		let mut nodes: Vec<Ast> = Vec::new();

		self.emit_level_lets(&level, &mut nodes)?;

		let rows_let = self.let_empty_list("rows", &root_token);
		nodes.push(Ast::Let(rows_let));

		let for_node = self.emit_for(&level, &root_token)?;
		nodes.push(Ast::For(for_node));

		nodes.push(Ast::Variable(self.make_variable("rows", &root_token)));

		Ok(AstStatement {
			nodes,
			has_pipes: false,
			is_output: false,
			rql: Fragment::None,
		})
	}

	fn build_level<'a>(
		&self,
		tx: &mut Transaction<'_>,
		document: &'a Document,
		namespace_id: NamespaceId,
		field: &'a Positioned<Field>,
		table: &Table,
		relation: Option<ResolvedRelation>,
		counter: &mut usize,
		levels: usize,
	) -> Result<LevelNode<'a>, CompilerError> {
		if levels > MAX_LEVELS {
			return Err(CompilerError::TooManyLevels {
				max: MAX_LEVELS,
				pos: field.pos,
			});
		}

		let index = *counter;
		*counter += 1;

		let mut leaves: Vec<&'a Positioned<Field>> = Vec::new();
		let mut children: Vec<LevelNode<'a>> = Vec::new();

		if let Some(selection_set) = &field.node.selection_set {
			for selection in &selection_set.node.items {
				let Selection::Field(child_field) = document.selection(*selection) else {
					unreachable!("fragments are refused before a level is built");
				};
				if child_field.node.selection_set.is_some() {
					let child_name = child_field.node.name.node.0.as_str();
					let rel = self
						.catalog
						.find_relationship_by_name(tx, namespace_id, table.id, child_name)
						.map_err(|e| CompilerError::Catalog(format!("{e}")))?
						.ok_or_else(|| CompilerError::UnknownRelationship {
							field: child_name.to_string(),
							table: table.name.clone(),
						})?;
					let resolved = self.resolve_relation(tx, table, &rel)?;
					let target_table = self
						.catalog
						.find_table(tx, rel.target_table)
						.map_err(|e| CompilerError::Catalog(format!("{e}")))?
						.ok_or_else(|| {
							CompilerError::Catalog(format!(
								"target table {:?} not found for relationship '{}'",
								rel.target_table, rel.name
							))
						})?;
					let child_node = self.build_level(
						tx,
						document,
						namespace_id,
						child_field,
						&target_table,
						Some(resolved),
						counter,
						levels + 1,
					)?;
					children.push(child_node);
				} else {
					leaves.push(child_field);
				}
			}
		}

		Ok(LevelNode {
			document,
			index,
			field,
			table_name: table.name.clone(),
			relation,
			leaves,
			children,
		})
	}

	fn resolve_relation(
		&self,
		tx: &mut Transaction<'_>,
		parent_table: &Table,
		rel: &Relationship,
	) -> Result<ResolvedRelation, CompilerError> {
		let source_column_name = column_name_or_err(parent_table, rel.source_column)?;

		let target_table = self
			.catalog
			.find_table(tx, rel.target_table)
			.map_err(|e| CompilerError::Catalog(format!("{e}")))?
			.ok_or_else(|| {
				CompilerError::Catalog(format!(
					"target table {:?} not found for relationship '{}'",
					rel.target_table, rel.name
				))
			})?;
		let target_column_name = column_name_or_err(&target_table, rel.target_column)?;

		let junction = match &rel.junction {
			Some(j) => Some(self.resolve_junction(tx, j)?),
			None => None,
		};

		Ok(ResolvedRelation {
			cardinality: rel.cardinality,
			source_column_name,
			target_column_name,
			junction,
		})
	}

	fn resolve_junction(
		&self,
		tx: &mut Transaction<'_>,
		j: &RelationshipJunction,
	) -> Result<ResolvedJunction, CompilerError> {
		let table = self
			.catalog
			.find_table(tx, j.table)
			.map_err(|e| CompilerError::Catalog(format!("{e}")))?
			.ok_or(CompilerError::JunctionTableNotFound(j.table))?;
		let source_column_name = column_name_or_err(&table, j.source_column)?;
		let target_column_name = column_name_or_err(&table, j.target_column)?;
		Ok(ResolvedJunction {
			table_name: table.name.clone(),
			source_column_name,
			target_column_name,
		})
	}
}

pub(crate) struct LevelNode<'a> {
	document: &'a Document,
	index: usize,
	field: &'a Positioned<Field>,
	table_name: String,
	relation: Option<ResolvedRelation>,
	leaves: Vec<&'a Positioned<Field>>,
	children: Vec<LevelNode<'a>>,
}

struct ResolvedRelation {
	cardinality: RelationshipCardinality,
	source_column_name: String,
	target_column_name: String,
	junction: Option<ResolvedJunction>,
}

struct ResolvedJunction {
	table_name: String,
	source_column_name: String,
	target_column_name: String,
}

fn column_name_or_err(table: &Table, col_id: ColumnId) -> Result<String, CompilerError> {
	table.columns
		.iter()
		.find(|c| c.id == col_id)
		.map(|c: &Column| c.name.clone())
		.ok_or(CompilerError::ColumnNotFound(col_id, table.name.clone()))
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
		.ok_or(CompilerError::TopLevelSelectionNotField)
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
