// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_rql_expression::{AliasExpression, reference::IdentExpression};
use reifydb_rql_expression_compile::expression::ExpressionCompiler;
use reifydb_rql_plan::logical::{AppendNode, AppendSourcePlan, InlineDataNode, LogicalPlan};
use reifydb_rql_syntax::ast::ast::{
	Ast,
	dml::{AstAppend, AstAppendSource},
	query::AstList,
};
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::{
	err,
	error::{Diagnostic, ValueError},
	fragment::Fragment,
};

use crate::plan::logical::{Compiler, reserved::reject_reserved_column_name};

impl Compiler {
	pub(crate) fn compile_append(
		&self,
		ast: AstAppend,
		tx: &mut Transaction<'_>,
	) -> Result<LogicalPlan, ValueError> {
		let AstAppend {
			target,
			source,
			..
		} = ast;
		let target = target.token;

		let source = match source {
			AstAppendSource::Statement(statement) => {
				let plans = self.compile(statement, tx)?;
				AppendSourcePlan::Statement(plans)
			}
			AstAppendSource::Inline(list) => {
				let inline = compile_inline_list(list)?;
				AppendSourcePlan::Inline(inline)
			}
		};

		Ok(LogicalPlan::Append(AppendNode {
			target: target.to_owned(),
			source,
		}))
	}
}

fn compile_inline_list(list: AstList) -> Result<InlineDataNode, ValueError> {
	let mut rows = Vec::new();

	for row in list.nodes {
		match row {
			Ast::Inline(row) => {
				let mut alias_fields = Vec::new();
				for field in row.keyed_values {
					let key_fragment = field.key.token.to_owned();
					reject_reserved_column_name(&key_fragment)?;
					let alias = IdentExpression(key_fragment.clone());
					let expr = ExpressionCompiler::compile(*field.value)?;

					let alias_expr = AliasExpression {
						alias,
						expression: Box::new(expr),
						fragment: key_fragment,
					};
					alias_fields.push(alias_expr);
				}
				rows.push(alias_fields);
			}
			_ => {
				return err!(Diagnostic {
					code: "E0001".to_string(),
					rql: None,
					message: "Expected inline data row".to_string(),
					column: None,
					fragment: Fragment::None,
					label: None,
					help: None,
					notes: vec![],
					cause: None,
					operator_chain: None,
				});
			}
		}
	}

	Ok(InlineDataNode {
		rows,
	})
}
