// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_rql_plan::logical::{
	LogicalPlan,
	create::{CreateRelationshipNode, RelationshipJunctionNode},
};
use reifydb_rql_syntax::ast::ast::create::AstCreateRelationship;
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::error::ValueError;

use crate::plan::logical::Compiler;

impl Compiler {
	pub(crate) fn compile_create_relationship(
		&self,
		ast: AstCreateRelationship,
		_tx: &mut Transaction<'_>,
	) -> Result<LogicalPlan, ValueError> {
		let node = CreateRelationshipNode {
			name: ast.name.to_owned(),
			source: ast.source,
			source_column: ast.source_column.to_owned(),
			target: ast.target,
			target_column: ast.target_column.to_owned(),
			junction: ast.junction.map(|j| RelationshipJunctionNode {
				table: j.table,
				source_column: j.source_column.to_owned(),
				target_column: j.target_column.to_owned(),
			}),
			cardinality: ast.cardinality,
		};
		Ok(LogicalPlan::CreateRelationship(Box::new(node)))
	}
}
