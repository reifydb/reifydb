// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::error::diagnostic::{catalog::index_not_supported, query};
use reifydb_rql_expression::{AliasExpression, reference::IdentExpression};
use reifydb_rql_expression_compile::expression::ExpressionCompiler;
use reifydb_rql_plan::logical::{
	EnvironmentNode, GeneratorNode, InlineDataNode, LogicalPlan, ObjectScanNode, RemoteScanNode, ScanPolicy,
	VariableSourceNode,
};
use reifydb_rql_syntax::{
	ast::{
		ast::{Ast, query::AstFrom},
		identifier::UnresolvedObjectIdentifier,
	},
	print::error::PrintError,
};
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::{
	err, error,
	error::{Diagnostic, ValueError},
	fragment::Fragment,
};

use crate::plan::logical::{Compiler, resolver, resolver::ResolvedSource};

pub(crate) fn refuse_index(index_name: Option<Fragment>) -> Result<(), ValueError> {
	match index_name {
		None => Ok(()),
		Some(fragment) => Err(error!(Diagnostic {
			fragment,
			..index_not_supported()
		})),
	}
}

impl Compiler {
	pub(crate) fn compile_from(&self, ast: AstFrom, tx: &mut Transaction<'_>) -> Result<LogicalPlan, ValueError> {
		match ast {
			AstFrom::Source {
				token,
				source,
				index_name,
			} => {
				refuse_index(index_name)?;
				let resolved_source = resolver::resolve_unresolved_source(&self.catalog, tx, &source)?;
				match resolved_source {
					ResolvedSource::Remote {
						address,
						token: auth,
						local_namespace,
						remote_name,
					} => Ok(LogicalPlan::RemoteScan(RemoteScanNode {
						address,
						token: auth,
						local_namespace,
						remote_name,
						from: token,
					})),
					ResolvedSource::Object(resolved) => {
						Ok(LogicalPlan::SourceScan(ObjectScanNode {
							source: resolved,
							columns: None,
							index: None,
							policy: ScanPolicy::Pending,
						}))
					}
				}
			}
			AstFrom::Inline {
				list,
				..
			} => {
				let mut rows = Vec::new();

				for row in list.nodes {
					match row {
						Ast::Inline(row) => {
							let mut alias_fields = Vec::new();
							for field in row.keyed_values {
								if field.key.token.text().starts_with('#') {
									return Err(error!(
										query::system_column_read_only(
											field.key.token.to_owned()
										)
									));
								}
								let key_fragment = field.key.token.to_owned();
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
								message: "Expected encoded in static data".to_string(),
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

				Ok(LogicalPlan::InlineData(InlineDataNode {
					rows,
				}))
			}
			AstFrom::Generator(generator) => {
				let expressions = generator
					.nodes
					.into_iter()
					.map(ExpressionCompiler::compile)
					.collect::<Result<Vec<_>, ValueError>>()?;

				Ok(LogicalPlan::Generator(GeneratorNode {
					name: generator.name.to_owned(),
					expressions,
				}))
			}
			AstFrom::Variable {
				variable,
				..
			} => {
				let variable_name = variable.token;
				Ok(LogicalPlan::VariableSource(VariableSourceNode {
					name: variable_name.to_owned(),
				}))
			}

			AstFrom::Environment {
				..
			} => Ok(LogicalPlan::Environment(EnvironmentNode {})),
		}
	}
}

pub(crate) fn remote_scan_ast(node: &RemoteScanNode) -> Result<Ast, PrintError> {
	Ok(Ast::From(AstFrom::Source {
		token: node.from.clone(),
		source: UnresolvedObjectIdentifier::new(
			vec![Fragment::internal(&node.local_namespace)],
			Fragment::internal(&node.remote_name),
		),
		index_name: None,
	}))
}
