// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_rql_plan::logical::{CreatePrimaryKeyNode, LogicalPlan, create::PrimaryKeyColumn};
use reifydb_rql_syntax::ast::ast::column::AstCreatePrimaryKey;
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::error::ValueError;

use crate::plan::logical::{Compiler, syntax};

impl Compiler {
	pub(crate) fn compile_create_primary_key(
		&self,
		ast: AstCreatePrimaryKey,
		_tx: &mut Transaction<'_>,
	) -> Result<LogicalPlan, ValueError> {
		let columns = ast
			.columns
			.into_iter()
			.map(|col| PrimaryKeyColumn {
				column: col.column.name.to_owned(),
				order: col.order.map(syntax::sort_direction),
			})
			.collect();

		Ok(LogicalPlan::CreatePrimaryKey(CreatePrimaryKeyNode {
			table: ast.table,
			columns,
		}))
	}
}
