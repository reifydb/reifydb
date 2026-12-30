// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_rql_plan::logical::{CreateColumnPropertyNode, LogicalPlan};
use reifydb_rql_syntax::ast::ast::column::{AstColumnPropertyKind, AstCreateColumnProperty};
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::error::ValueError;

use crate::plan::logical::{
	Compiler,
	create::{column_saturation_property, reject_column_default},
};

impl Compiler {
	pub(crate) fn compile_create_column_property(
		&self,
		ast: AstCreateColumnProperty,
		_tx: &mut Transaction<'_>,
	) -> Result<LogicalPlan, ValueError> {
		let properties = ast
			.properties
			.iter()
			.map(|entry| match entry.kind {
				AstColumnPropertyKind::Saturation => column_saturation_property(&entry.value),
				AstColumnPropertyKind::Default => Err(reject_column_default(&entry.value)),
			})
			.collect::<Result<Vec<_>, ValueError>>()?;

		Ok(LogicalPlan::CreateColumnProperty(CreateColumnPropertyNode {
			column: ast.column,
			properties,
		}))
	}
}
