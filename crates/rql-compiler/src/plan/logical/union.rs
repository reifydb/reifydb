// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_rql_plan::logical::{LogicalPlan, UnionNode};
use reifydb_rql_syntax::ast::ast::dml::AstUnion;
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::error::ValueError;

use crate::plan::logical::Compiler;

impl Compiler {
	pub(crate) fn compile_union(&self, ast: AstUnion, tx: &mut Transaction<'_>) -> Result<LogicalPlan, ValueError> {
		let fragment = ast.token.to_owned();
		let with = self.compile(ast.with.statement, tx)?;
		Ok(LogicalPlan::Union(UnionNode {
			fragment,
			with,
		}))
	}
}
