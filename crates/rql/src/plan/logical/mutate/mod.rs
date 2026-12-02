// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub mod delete;
pub mod dispatch;
pub mod insert;
pub(crate) mod node;
pub mod update;

use reifydb_core::expression::Expression;
use reifydb_rql_frontend::ast::ast::Ast;
use reifydb_value::error::ValueError;

use crate::{expression::ExpressionCompiler, plan::logical::reserved::reject_reserved_output_names};

pub(crate) fn compile_returning_clause<'bump>(
	returning: Option<Vec<Ast<'bump>>>,
) -> Result<Option<Vec<Expression>>, ValueError> {
	let Some(returning_asts) = returning else {
		return Ok(None);
	};
	let mut exprs = Vec::with_capacity(returning_asts.len());
	for ast_node in returning_asts {
		exprs.push(ExpressionCompiler::compile(ast_node)?);
	}
	reject_reserved_output_names(&exprs)?;
	Ok(Some(exprs))
}
