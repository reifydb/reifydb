// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog::catalog::table::TableColumnToCreate;
use reifydb_rql_syntax::{
	ast::{
		ast::{
			Ast,
			alter::{AstAlterTable, AstAlterTableAction},
			column::AstColumnProperty,
			query::AstLiteral,
		},
		identifier::MaybeQualifiedTableIdentifier,
	},
	diagnostic::AstError,
};
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{error::ValueError, fragment::Fragment};

use crate::{
	convert_data_type_with_constraints,
	plan::logical::{Compiler, LogicalPlan, reserved::reject_reserved_column_name},
};

#[derive(Debug)]
pub struct AlterTableNode {
	pub table: MaybeQualifiedTableIdentifier,
	pub action: AlterTableAction,
}

#[derive(Debug)]
pub enum AlterTableAction {
	AddColumn {
		column: TableColumnToCreate,
	},
	DropColumn {
		column: Fragment,
	},
	RenameColumn {
		old_name: Fragment,
		new_name: Fragment,
	},
	DropPartition {
		values: Vec<(Fragment, String)>,
		remove_registry: bool,
	},
}

impl Compiler {
	pub(crate) fn compile_alter_table(
		&self,
		ast: AstAlterTable,
		tx: &mut Transaction<'_>,
	) -> Result<LogicalPlan, ValueError> {
		let table = ast.table;

		let action = match ast.action {
			AstAlterTableAction::AddColumn {
				column,
			} => {
				reject_reserved_column_name(&column.name.to_owned())?;
				self.refuse_enum_on_existing_table(tx, &column)?;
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
				column: column.to_owned(),
			},
			AstAlterTableAction::RenameColumn {
				old_name,
				new_name,
			} => {
				reject_reserved_column_name(&new_name.to_owned())?;
				AlterTableAction::RenameColumn {
					old_name: old_name.to_owned(),
					new_name: new_name.to_owned(),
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
					values.push((kv.key.token.clone(), text.value().to_string()));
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
