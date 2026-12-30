// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_rql_expression_compile::expression::ExpressionCompiler;
use reifydb_rql_plan::logical::{ApplyNode, LogicalPlan};
use reifydb_rql_syntax::{
	ast::{
		ast::{Ast, AstApply},
		identifier::UnqualifiedIdentifier,
	},
	print::{error::PrintError, expression::to_syntax},
};
use reifydb_value::error::ValueError;

use crate::plan::logical::{Compiler, operator_with::apply::print::apply_with_ast};

impl Compiler {
	pub(crate) fn compile_apply(&self, ast: AstApply) -> Result<LogicalPlan, ValueError> {
		let params = ast
			.params
			.into_iter()
			.map(ExpressionCompiler::compile)
			.collect::<Result<Vec<_>, ValueError>>()?;
		let with = Self::compile_apply_with(ast.with.as_ref())?;
		Ok(LogicalPlan::Apply(ApplyNode {
			operator: ast.operator.into_fragment().to_owned(),
			params,
			with,
		}))
	}
}

pub(crate) fn apply_ast(node: &ApplyNode) -> Result<Ast, PrintError> {
	Ok(Ast::Apply(AstApply {
		token: node.operator.clone(),
		operator: UnqualifiedIdentifier::new(node.operator.clone()),
		params: node.params.iter().map(to_syntax).collect::<Result<_, _>>()?,
		with: apply_with_ast(&node.with)?,
	}))
}
