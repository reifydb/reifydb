// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::error::diagnostic::query::empty_map;
use reifydb_rql_expression::syntax::to_syntax;
use reifydb_rql_syntax::{
	ast::ast::{Ast, query::AstMap},
	print::error::PrintError,
};
use reifydb_value::{error::ValueError, fragment::Fragment, return_error};

use crate::{
	expression::ExpressionCompiler,
	plan::logical::{Compiler, LogicalPlan, MapNode, reserved::reject_reserved_output_names},
};

impl Compiler {
	pub(crate) fn compile_map(&self, ast: AstMap) -> Result<LogicalPlan, ValueError> {
		if ast.nodes.is_empty() {
			return_error!(empty_map(ast.token.to_owned()));
		}
		let map = ast
			.nodes
			.into_iter()
			.map(ExpressionCompiler::compile_projection)
			.collect::<Result<Vec<_>, ValueError>>()?;
		reject_reserved_output_names(&map)?;
		Ok(LogicalPlan::Map(MapNode {
			map,
		}))
	}
}

impl MapNode {
	pub(crate) fn ast(&self) -> Result<Ast, PrintError> {
		Ok(Ast::Map(AstMap {
			token: Fragment::internal("map"),
			nodes: self.map.iter().map(to_syntax).collect::<Result<_, _>>()?,
		}))
	}
}
