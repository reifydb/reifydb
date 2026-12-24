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

use crate::ast::ast::*;

mod ast;
mod lets;

#[derive(Error, Debug)]
pub enum CompilerError {
	#[error("Unsupported operation: {0}")]
	UnsupportedOperation(String),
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

	pub fn compile(
		&self,
		tx: &mut Transaction<'_>,
		operation: &AstOperation,
	) -> Result<AstStatement, CompilerError> {
		let root_field = match operation.selections.first() {
			Some(AstSelection::Field(field)) => field,
			_ => return Err(CompilerError::TopLevelSelectionNotField),
		};

		let namespace_id = NamespaceId::DEFAULT;
		let root_name = root_field.name.text().to_string();
		let root_table = self
			.catalog
			.find_table_by_name(tx, namespace_id, &root_name)
			.map_err(|e| CompilerError::Catalog(format!("{e}")))?
			.ok_or_else(|| CompilerError::UnknownRootField(root_name.clone()))?;

		let mut counter: usize = 0;
		let level = self.build_level(tx, namespace_id, root_field, &root_table, None, &mut counter)?;

		let mut nodes: Vec<Ast> = Vec::new();

		self.emit_level_lets(&level, &mut nodes)?;

		let rows_let = self.let_empty_list("rows", &root_field.token);
		nodes.push(Ast::Let(rows_let));

		let for_node = self.emit_for(&level, &root_field.token)?;
		nodes.push(Ast::For(for_node));

		nodes.push(Ast::Variable(self.make_variable("rows", &root_field.token)));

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
		namespace_id: NamespaceId,
		field: &'a AstField,
		table: &Table,
		relation: Option<ResolvedRelation>,
		counter: &mut usize,
	) -> Result<LevelNode<'a>, CompilerError> {
		let index = *counter;
		*counter += 1;

		let mut leaves: Vec<&'a AstField> = Vec::new();
		let mut children: Vec<LevelNode<'a>> = Vec::new();

		if let Some(selections) = &field.selections {
			for selection in selections {
				let AstSelection::Field(child_field) = selection;
				if child_field.selections.is_some() {
					let child_name = child_field.name.text();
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
						namespace_id,
						child_field,
						&target_table,
						Some(resolved),
						counter,
					)?;
					children.push(child_node);
				} else {
					leaves.push(child_field);
				}
			}
		}

		Ok(LevelNode {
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
	index: usize,
	field: &'a AstField,
	table_name: String,
	relation: Option<ResolvedRelation>,
	leaves: Vec<&'a AstField>,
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
