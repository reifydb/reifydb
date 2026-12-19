// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::cell::Cell;

use bumpalo::{Bump, collections::Vec as BumpVec};
use reifydb_catalog::catalog::Catalog;
use reifydb_core::interface::catalog::namespace::Namespace;
use reifydb_rql_expression::{AliasExpression, Expression, reference::IdentExpression};
use reifydb_rql_syntax::{
	ast::ast::{
		Ast, AstStatement,
		create_object::AstRunTests,
		expression::{AstInfix, InfixOperator},
	},
	bump::{BumpBox, BumpFragment},
	diagnostic::AstError,
};
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{error::ValueError, fragment::Fragment};
use tracing::instrument;

use crate::{
	expression::ExpressionCompiler,
	plan::logical::{
		AssignValue, Compiler, LogicalPlan, MapNode, PipelineNode, ScalarNode, VariableSourceNode,
		control::AssignNode,
		create::node::{MigrateNode, RollbackMigrationNode, RunTestsNode},
		function,
		security::{GrantNode, RevokeNode},
	},
};

impl<'bump> Compiler<'bump> {
	pub fn compile(
		&self,
		ast: AstStatement<'bump>,
		tx: &mut Transaction<'_>,
	) -> Result<BumpVec<'bump, LogicalPlan<'bump>>, ValueError> {
		if ast.is_empty() {
			return Ok(BumpVec::new_in(self.bump));
		}

		let ast_len = ast.len();
		let has_pipes = ast.has_pipes;
		let ast_vec = ast.nodes;

		if has_pipes && ast_len > 1 {
			let mut pipeline_nodes = BumpVec::with_capacity_in(ast_len, self.bump);
			for node in ast_vec {
				pipeline_nodes.push(self.compile_query_step(node, tx)?);
			}
			let mut result = BumpVec::with_capacity_in(1, self.bump);
			result.push(LogicalPlan::Pipeline(PipelineNode {
				steps: pipeline_nodes,
			}));
			return Ok(result);
		}

		let mut result = BumpVec::with_capacity_in(ast_len, self.bump);
		for node in ast_vec {
			result.push(match ast_len {
				1 => self.compile_single(node, tx)?,
				_ => self.compile_query_step(node, tx)?,
			});
		}
		Ok(result)
	}

	pub(crate) fn compile_query_step(
		&self,
		node: Ast<'bump>,
		tx: &mut Transaction<'_>,
	) -> Result<LogicalPlan<'bump>, ValueError> {
		Ok(match self.compile_single(node, tx)? {
			LogicalPlan::Scalar(ScalarNode::Expression(alias)) => LogicalPlan::Map(MapNode {
				map: vec![Expression::Alias(alias)],
				rql: String::new(),
			}),
			LogicalPlan::Scalar(ScalarNode::Variable(node)) => LogicalPlan::VariableSource(node),
			plan => plan,
		})
	}

	pub fn compile_single(
		&self,
		node: Ast<'bump>,
		tx: &mut Transaction<'_>,
	) -> Result<LogicalPlan<'bump>, ValueError> {
		match node {
			Ast::Create(node) => self.compile_create(BumpBox::into_inner(node), tx),
			Ast::Drop(node) => self.compile_drop(node),
			Ast::Alter(node) => self.compile_alter(BumpBox::into_inner(node), tx),
			Ast::Delete(node) => self.compile_delete(node, tx),
			Ast::Insert(node) => self.compile_insert(node, tx),
			Ast::Update(node) => self.compile_update(node, tx),
			Ast::Append(node) => self.compile_append(node, tx),
			Ast::If(node) => self.compile_if(node, tx),
			Ast::Match(node) => self.compile_match(node, tx),
			Ast::Loop(node) => self.compile_loop(node, tx),
			Ast::While(node) => self.compile_while(node, tx),
			Ast::For(node) => self.compile_for(node, tx),
			Ast::Break(_) => Ok(LogicalPlan::Break),
			Ast::Continue(_) => Ok(LogicalPlan::Continue),
			Ast::Let(node) => self.compile_let(node, tx),
			Ast::Assign(node) => self.compile_assign(node, tx),
			Ast::StatementExpression(node) => self.compile_scalar(BumpBox::into_inner(node.expression)),
			Ast::Prefix(node) => self.compile_scalar(Ast::Prefix(node)),
			Ast::Infix(infix_node) => match infix_node.operator {
				InfixOperator::Assign(_) => self.compile_infix(infix_node),

				InfixOperator::Call(_) if matches!(*infix_node.left, Ast::Variable(_)) => {
					let Ast::Variable(var) = BumpBox::into_inner(infix_node.left) else {
						unreachable!()
					};
					let right = BumpBox::into_inner(infix_node.right);
					let args_nodes = match right {
						Ast::Tuple(tuple) => tuple.nodes,
						other => vec![other],
					};
					let mut arguments = Vec::new();
					for arg in args_nodes {
						arguments.push(ExpressionCompiler::compile(arg)?);
					}
					Ok(LogicalPlan::CallFunction(function::CallFunctionNode {
						name: var.token.fragment,
						arguments,
						is_procedure_call: false,
					}))
				}

				InfixOperator::Add(_)
				| InfixOperator::Subtract(_)
				| InfixOperator::Multiply(_)
				| InfixOperator::Divide(_)
				| InfixOperator::Rem(_)
				| InfixOperator::Equal(_)
				| InfixOperator::NotEqual(_)
				| InfixOperator::GreaterThan(_)
				| InfixOperator::LessThan(_)
				| InfixOperator::GreaterThanEqual(_)
				| InfixOperator::LessThanEqual(_)
				| InfixOperator::And(_)
				| InfixOperator::Or(_)
				| InfixOperator::Xor(_)
				| InfixOperator::Call(_)
				| InfixOperator::As(_)
				| InfixOperator::TypeAscription(_)
				| InfixOperator::In(_)
				| InfixOperator::NotIn(_)
				| InfixOperator::Contains(_) => self.compile_scalar(Ast::Infix(infix_node)),

				InfixOperator::AccessTable(_) | InfixOperator::AccessNamespace(_) => {
					self.compile_infix(infix_node)
				}
			},
			Ast::Aggregate(node) => self.compile_aggregate(node),
			Ast::Assert(node) => self.compile_assert(node),
			Ast::Filter(node) => self.compile_filter(node),
			Ast::Gate(node) => self.compile_gate(node),
			Ast::From(node) => self.compile_from(node, tx),
			Ast::Join(node) => self.compile_join(BumpBox::into_inner(node), tx),
			Ast::Lookup(node) => self.compile_lookup(BumpBox::into_inner(node), tx),
			Ast::Take(node) => self.compile_take(node),
			Ast::Sort(node) => self.compile_sort(node),
			Ast::Distinct(node) => self.compile_distinct(node),
			Ast::Changes(node) => self.compile_changes(node),
			Ast::Map(node) => self.compile_map(node),
			Ast::Extend(node) => self.compile_extend(node),
			Ast::Patch(node) => self.compile_patch(node),
			Ast::Apply(node) => self.compile_apply(node),
			Ast::Window(node) => self.compile_window(node),
			Ast::Identifier(ref id) => Err(AstError::UnsupportedAstNode {
				node_type: "standalone identifier".to_string(),
				fragment: id.token.fragment.to_owned(),
			}
			.into()),

			Ast::Literal(_) => self.compile_scalar(node),
			Ast::Variable(var) => {
				let name = var.token.fragment;
				Ok(LogicalPlan::Scalar(ScalarNode::Variable(VariableSourceNode {
					name,
				})))
			}

			Ast::CallFunction(call_node) => {
				if call_node.function.namespaces.is_empty()
					|| call_node.function.namespaces.first().map(|ns| ns.text()) == Some("testing")
				{
					self.compile_call_function(call_node)
				} else {
					self.compile_scalar(Ast::CallFunction(call_node))
				}
			}
			Ast::Block(_) => Err(AstError::UnsupportedAstNode {
				node_type: "standalone block".to_string(),
				fragment: node.token().fragment.to_owned(),
			}
			.into()),
			Ast::DefFunction(node) => self.compile_def_function(node, tx),
			Ast::Return(node) => self.compile_return(node, tx),
			Ast::Closure(node) => self.compile_closure(node, tx),
			Ast::Call(call_node) => self.compile_call(call_node),
			Ast::Dispatch(node) => self.compile_dispatch(node, tx),
			Ast::Grant(node) => Ok(LogicalPlan::Grant(GrantNode {
				role: node.role,
				user: node.user,
			})),
			Ast::Revoke(node) => Ok(LogicalPlan::Revoke(RevokeNode {
				role: node.role,
				user: node.user,
			})),
			Ast::Identity(_) | Ast::Require(_) => self.compile_scalar(node),
			Ast::Migrate(node) => Ok(LogicalPlan::Migrate(MigrateNode {
				target: node.target,
			})),
			Ast::RollbackMigration(node) => Ok(LogicalPlan::RollbackMigration(RollbackMigrationNode {
				target: node.target,
			})),
			Ast::RunTests(node) => match node {
				AstRunTests::All {
					..
				} => Ok(LogicalPlan::RunTests(RunTestsNode::All)),
				AstRunTests::Namespace {
					namespace,
					..
				} => Ok(LogicalPlan::RunTests(RunTestsNode::Namespace(namespace))),
				AstRunTests::Single {
					test,
					..
				} => Ok(LogicalPlan::RunTests(RunTestsNode::Single(test))),
			},
			node => {
				let node_type =
					format!("{:?}", node).split('(').next().unwrap_or("Unknown").to_string();
				Err(AstError::UnsupportedAstNode {
					node_type: node_type.to_string(),
					fragment: node.token().fragment.to_owned(),
				}
				.into())
			}
		}
	}

	pub(crate) fn compile_scalar(&self, scalar_node: Ast<'bump>) -> Result<LogicalPlan<'bump>, ValueError> {
		let fragment = scalar_node.token().fragment.to_owned();
		let expr = ExpressionCompiler::compile(scalar_node)?;
		let alias_expr = AliasExpression {
			alias: IdentExpression(Fragment::internal("value")),
			expression: Box::new(expr),
			fragment,
		};

		Ok(LogicalPlan::Scalar(ScalarNode::Expression(alias_expr)))
	}

	fn compile_infix(&self, node: AstInfix<'bump>) -> Result<LogicalPlan<'bump>, ValueError> {
		match node.operator {
			InfixOperator::Assign(_token) => {
				let variable = match BumpBox::into_inner(node.left) {
					Ast::Variable(var) => var,
					_ => {
						return Err(AstError::UnsupportedAstNode {
							node_type: "assignment to non-variable".to_string(),
							fragment: node.token.fragment.to_owned(),
						}
						.into());
					}
				};

				let expr = ExpressionCompiler::compile(BumpBox::into_inner(node.right))?;
				let value = AssignValue::Expression(expr);

				let name_text = variable.token.fragment.text();
				let clean_name = name_text.strip_prefix('$').unwrap_or(name_text);

				Ok(LogicalPlan::Assign(AssignNode {
					name: BumpFragment::internal(self.bump, clean_name),
					value,
				}))
			}
			_ => Err(AstError::UnsupportedAstNode {
				node_type: "infix operation as statement".to_string(),
				fragment: node.token.fragment.to_owned(),
			}
			.into()),
		}
	}
}

#[instrument(name = "rql::compile::remote_target", level = "trace", skip(bump, catalog, tx, ast))]
pub(crate) fn find_remote_target<'b>(
	bump: &'b Bump,
	catalog: &Catalog,
	tx: &mut Transaction<'_>,
	ast: AstStatement<'b>,
) -> Result<Option<Namespace>, ValueError> {
	let compiler = Compiler {
		catalog: catalog.clone(),
		bump,
		remote_target: Cell::new(None),
	};
	let compiled = compiler.compile(ast, tx);
	match compiler.remote_target.take() {
		Some(namespace) => Ok(Some(namespace)),
		None => compiled.map(|_| None),
	}
}
