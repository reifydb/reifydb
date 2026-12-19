// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_rql_expression::{AliasExpression, reference::IdentExpression};
use reifydb_rql_syntax::{
	ast::ast::{
		Ast,
		dml::{AstAppend, AstAppendSource},
		query::AstList,
	},
	bump::BumpBox,
};
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{
	err,
	error::{Diagnostic, ValueError},
	fragment::Fragment,
};

use crate::{
	expression::ExpressionCompiler,
	plan::logical::{
		AppendNode, AppendSourcePlan, Compiler, InlineDataNode, LogicalPlan,
		reserved::reject_reserved_column_name,
	},
};

impl Compiler {
	pub(crate) fn compile_append<'bump>(
		&self,
		ast: AstAppend<'bump>,
		tx: &mut Transaction<'_>,
	) -> Result<LogicalPlan<'bump>, ValueError> {
		match ast {
			AstAppend::IntoVariable {
				target,
				source,
				..
			} => {
				let target = target.token.fragment;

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

				Ok(LogicalPlan::Append(AppendNode::IntoVariable {
					target: target.to_owned(),
					source,
				}))
			}
			AstAppend::Query {
				token,
				with,
			} => {
				let fragment = token.fragment.to_owned();
				let with = self.compile(with.statement, tx)?;
				Ok(LogicalPlan::Append(AppendNode::Query {
					fragment,
					with,
				}))
			}
		}
	}
}

fn compile_inline_list(list: AstList<'_>) -> Result<InlineDataNode, ValueError> {
	let mut rows = Vec::new();

	for row in list.nodes {
		match row {
			Ast::Inline(row) => {
				let mut alias_fields = Vec::new();
				for field in row.keyed_values {
					let key_fragment = field.key.token.fragment.to_owned();
					reject_reserved_column_name(&key_fragment)?;
					let alias = IdentExpression(key_fragment.clone());
					let expr = ExpressionCompiler::compile(BumpBox::into_inner(field.value))?;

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
