// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_rql_syntax::{
	ast::ast::column::{AstCreateIndex, AstIndexColumn},
	bump::BumpBox,
};
use reifydb_value::error::ValueError;

use crate::{
	expression::ExpressionCompiler,
	plan::logical::{Compiler, CreateIndexNode, LogicalPlan, create::node::IndexColumn, syntax},
};

impl Compiler {
	pub(crate) fn compile_create_index<'bump>(
		&self,
		ast: AstCreateIndex<'bump>,
	) -> Result<LogicalPlan<'bump>, ValueError> {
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
			.map(|filter_ast| ExpressionCompiler::compile(BumpBox::into_inner(filter_ast)))
			.collect::<Result<Vec<_>, ValueError>>()?;

		let map = if let Some(map_ast) = ast.map {
			Some(ExpressionCompiler::compile(BumpBox::into_inner(map_ast))?)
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
