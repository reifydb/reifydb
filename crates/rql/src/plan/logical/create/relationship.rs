// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_rql_frontend::{ast::ast::create::AstCreateRelationship, bump::BumpBox};
use reifydb_transaction::transaction::Transaction;
use reifydb_value::error::ValueError;

use crate::plan::logical::{
	Compiler, LogicalPlan,
	create::node::{CreateRelationshipNode, RelationshipJunctionNode},
};

impl<'bump> Compiler<'bump> {
	pub(crate) fn compile_create_relationship(
		&self,
		ast: AstCreateRelationship<'bump>,
		_tx: &mut Transaction<'_>,
	) -> Result<LogicalPlan<'bump>, ValueError> {
		let node = CreateRelationshipNode {
			name: ast.name,
			source: ast.source,
			source_column: ast.source_column,
			target: ast.target,
			target_column: ast.target_column,
			junction: ast.junction.map(|j| RelationshipJunctionNode {
				table: j.table,
				source_column: j.source_column,
				target_column: j.target_column,
			}),
			cardinality: ast.cardinality,
		};
		Ok(LogicalPlan::CreateRelationship(BumpBox::new_in(node, self.bump)))
	}
}
