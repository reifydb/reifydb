// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_rql_expression::syntax::to_syntax;
use reifydb_rql_syntax::{
	ast::{
		ast::{Ast, AstApply},
		identifier::UnqualifiedIdentifier,
	},
	print::error::PrintError,
};
use reifydb_value::{error::ValueError, fragment::Fragment};

use crate::{
	expression::ExpressionCompiler,
	plan::logical::{ApplyNode, Compiler, LogicalPlan, operator_with::apply::print::apply_with_ast},
};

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

impl ApplyNode {
	pub(crate) fn ast(&self) -> Result<Ast, PrintError> {
		Ok(Ast::Apply(AstApply {
			token: Fragment::internal("apply"),
			operator: UnqualifiedIdentifier::new(Fragment::internal(self.operator.text())),
			params: self.params.iter().map(to_syntax).collect::<Result<_, _>>()?,
			with: apply_with_ast(&self.with)?,
		}))
	}
}
