// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::error::diagnostic::query::empty_aggregate;
use reifydb_rql_expression_compile::expression::ExpressionCompiler;
use reifydb_rql_plan::logical::{AggregateNode, LogicalPlan};
use reifydb_rql_syntax::{
	ast::ast::{Ast, query::AstAggregate},
	print::{error::PrintError, expression::to_syntax},
};
use reifydb_value::{error::ValueError, fragment::Fragment, return_error};

use crate::plan::logical::{Compiler, reserved::reject_reserved_output_names};

impl Compiler {
	pub(crate) fn compile_aggregate(&self, ast: AstAggregate) -> Result<LogicalPlan, ValueError> {
		if ast.by.is_empty() && ast.map.is_empty() {
			return_error!(empty_aggregate(ast.token.to_owned()));
		}
		let by =
			ast.by.into_iter()
				.map(ExpressionCompiler::compile_projection)
				.collect::<Result<Vec<_>, ValueError>>()?;
		let map =
			ast.map.into_iter()
				.map(ExpressionCompiler::compile_projection)
				.collect::<Result<Vec<_>, ValueError>>()?;
		reject_reserved_output_names(&map)?;
		let with = Self::compile_aggregate_with(ast.with.as_ref())?;
		Ok(LogicalPlan::Aggregate(AggregateNode {
			by,
			map,
			with,
		}))
	}
}

pub(crate) fn aggregate_ast(node: &AggregateNode) -> Result<Ast, PrintError> {
	Ok(Ast::Aggregate(AstAggregate {
		token: Fragment::internal("aggregate"),
		by: node.by.iter().map(to_syntax).collect::<Result<_, _>>()?,
		map: node.map.iter().map(to_syntax).collect::<Result<_, _>>()?,
		with: None,
	}))
}
