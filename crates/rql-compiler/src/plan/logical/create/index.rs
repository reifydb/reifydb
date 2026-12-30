// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_rql_expression_compile::expression::ExpressionCompiler;
use reifydb_rql_plan::logical::{CreateIndexNode, LogicalPlan, create::IndexColumn};
use reifydb_rql_syntax::ast::ast::column::{AstCreateIndex, AstIndexColumn};
use reifydb_value::error::ValueError;

use crate::plan::logical::{Compiler, syntax};

impl Compiler {
	pub(crate) fn compile_create_index(&self, ast: AstCreateIndex) -> Result<LogicalPlan, ValueError> {
		let columns = ast
			.columns
			.into_iter()
			.map(|col: AstIndexColumn| IndexColumn {
				column: col.column.name.to_owned(),
				order: col.order.map(syntax::sort_direction),
			})
			.collect();

		let filter = ast
			.filters
			.into_iter()
			.map(|filter_ast| ExpressionCompiler::compile(*filter_ast))
			.collect::<Result<Vec<_>, ValueError>>()?;

		let map = if let Some(map_ast) = ast.map {
			Some(ExpressionCompiler::compile(*map_ast)?)
		} else {
			None
		};

		Ok(LogicalPlan::CreateIndex(CreateIndexNode {
			index_type: syntax::index_type(ast.index_type),
			index: ast.index,
			columns,
			filter,
			map,
		}))
	}
}
