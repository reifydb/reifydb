// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_rql_expression_compile::expression::ExpressionCompiler;
use reifydb_rql_plan::logical::{DispatchNode, LogicalPlan};
use reifydb_rql_syntax::ast::ast::handler::AstDispatch;
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::error::ValueError;

use crate::plan::logical::Compiler;

impl Compiler {
	pub(crate) fn compile_dispatch(
		&self,
		ast: AstDispatch,
		_tx: &mut Transaction<'_>,
	) -> Result<LogicalPlan, ValueError> {
		let mut fields = Vec::with_capacity(ast.fields.len());
		for (name, expr_box) in ast.fields {
			let expr = ExpressionCompiler::compile(*expr_box)?;
			fields.push((name.to_owned(), expr));
		}

		Ok(LogicalPlan::Dispatch(DispatchNode {
			on_event: ast.on_event,
			variant: ast.variant.to_owned(),
			fields,
		}))
	}
}
