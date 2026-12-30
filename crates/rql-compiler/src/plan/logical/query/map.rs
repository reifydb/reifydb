// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::error::diagnostic::query::empty_map;
use reifydb_rql_expression_compile::expression::ExpressionCompiler;
use reifydb_rql_plan::logical::{LogicalPlan, MapNode};
use reifydb_rql_syntax::{
	ast::ast::{Ast, query::AstMap},
	print::{error::PrintError, expression::to_syntax},
};
use reifydb_value::{error::ValueError, fragment::Fragment, return_error};

use crate::plan::logical::{Compiler, reserved::reject_reserved_output_names};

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

pub(crate) fn map_ast(node: &MapNode) -> Result<Ast, PrintError> {
	Ok(Ast::Map(AstMap {
		token: Fragment::internal("map"),
		nodes: node.map.iter().map(to_syntax).collect::<Result<_, _>>()?,
	}))
}
