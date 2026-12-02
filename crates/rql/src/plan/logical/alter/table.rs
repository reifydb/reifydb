// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog::catalog::table::TableColumnToCreate;
use reifydb_rql_frontend::{
	ast::{
		ast::{
			Ast,
			alter::{AstAlterTable, AstAlterTableAction},
			column::AstColumnProperty,
			query::AstLiteral,
		},
		identifier::MaybeQualifiedTableIdentifier,
	},
	bump::BumpFragment,
	diagnostic::AstError,
};
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{error::ValueError, fragment::Fragment};

use crate::{
	convert_data_type_with_constraints,
	plan::logical::{Compiler, LogicalPlan, reserved::reject_reserved_column_name},
};

#[derive(Debug)]
pub struct AlterTableNode<'bump> {
	pub table: MaybeQualifiedTableIdentifier<'bump>,
	pub action: AlterTableAction<'bump>,
}

#[derive(Debug)]
pub enum AlterTableAction<'bump> {
	AddColumn {
		column: TableColumnToCreate,
	},
	DropColumn {
		column: BumpFragment<'bump>,
	},
	RenameColumn {
		old_name: BumpFragment<'bump>,
		new_name: BumpFragment<'bump>,
	},
	DropPartition {
		values: Vec<(String, String)>,
		remove_registry: bool,
	},
}

impl<'bump> Compiler<'bump> {
	pub(crate) fn compile_alter_table(
		&self,
		ast: AstAlterTable<'bump>,
		_tx: &mut Transaction<'_>,
	) -> Result<LogicalPlan<'bump>, ValueError> {
		let table = ast.table;

		let action = match ast.action {
			AstAlterTableAction::AddColumn {
				column,
			} => {
				reject_reserved_column_name(&column.name.to_owned())?;
				let constraint = convert_data_type_with_constraints(&column.ty)?;

				let mut auto_increment = false;
				let dictionary_id = None;
				for property in &column.properties {
					if let AstColumnProperty::AutoIncrement = property {
						auto_increment = true
					}
				}

				let col = TableColumnToCreate {
					name: Fragment::internal(column.name.text()),
					fragment: Fragment::internal(column.name.text()),
					constraint,
					properties: vec![],
					auto_increment,
					dictionary_id,
				};
				AlterTableAction::AddColumn {
					column: col,
				}
			}
			AstAlterTableAction::DropColumn {
				column,
			} => AlterTableAction::DropColumn {
				column,
			},
			AstAlterTableAction::RenameColumn {
				old_name,
				new_name,
			} => {
				reject_reserved_column_name(&new_name.to_owned())?;
				AlterTableAction::RenameColumn {
					old_name,
					new_name,
				}
			}
			AstAlterTableAction::DropPartition {
				spec,
				remove_registry,
			} => {
				let mut values = Vec::with_capacity(spec.keyed_values.len());
				for kv in &spec.keyed_values {
					let Ast::Literal(AstLiteral::Text(text)) = &*kv.value else {
						return Err(AstError::UnsupportedAstNode {
							node_type: "DROP PARTITION value (expected a string literal)"
								.to_string(),
							fragment: Fragment::internal(kv.key.text()),
						}
						.into());
					};
					values.push((kv.key.text().to_string(), text.value().to_string()));
				}
				AlterTableAction::DropPartition {
					values,
					remove_registry,
				}
			}
		};

		Ok(LogicalPlan::AlterTable(AlterTableNode {
			table,
			action,
		}))
	}
}
