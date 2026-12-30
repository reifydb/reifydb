// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_rql_expression_compile::convert::convert_data_type_with_constraints;
use reifydb_rql_plan::logical::{LogicalPlan, control::DefineClosureNode, function::FunctionParameter};
use reifydb_rql_syntax::ast::ast::expression::AstClosure;
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::error::ValueError;

use crate::plan::logical::Compiler;

impl Compiler {
	pub(crate) fn compile_closure(
		&self,
		ast: AstClosure,
		tx: &mut Transaction<'_>,
	) -> Result<LogicalPlan, ValueError> {
		let mut parameters = Vec::new();
		for param in ast.parameters {
			let param_name = param.variable.token;
			let type_constraint = if let Some(ref ty) = param.type_annotation {
				Some(convert_data_type_with_constraints(ty)?)
			} else {
				None
			};
			parameters.push(FunctionParameter {
				name: param_name.to_owned(),
				type_constraint,
			});
		}

		let body = self.compile_block(ast.body, tx)?;

		Ok(LogicalPlan::DefineClosure(DefineClosureNode {
			parameters,
			body,
		}))
	}
}
