// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub(crate) mod matching;

use reifydb_rql_expression::Expression;
use reifydb_rql_expression_compile::{convert::convert_data_type_with_constraints, expression::ExpressionCompiler};
use reifydb_rql_plan::logical::{
	AssignValue, ElseIfBranch, LetValue, LogicalPlan, PipelineNode,
	control::{AssignNode, ConditionalNode, DeclareNode, ForNode, LoopNode, WhileNode},
	function::{CallFunctionNode, DefineFunctionNode, FunctionParameter, ReturnNode, ReturnValue},
};
use reifydb_rql_syntax::ast::ast::{
	Ast, AstCall, AstCallFunction, AstStatement,
	control::{
		AstAssign, AstBlock, AstDefFunction, AstFor, AstIf, AstLet, AstLoop, AstReturn, AstWhile,
		LetValue as AstLetValue,
	},
	expression::AstLiteralNone,
	query::AstLiteral,
};
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::{error::ValueError, fragment::Fragment};

use crate::plan::logical::Compiler;

enum ExprOrPlan {
	Expr(Expression),
	Plan(Vec<LogicalPlan>),
}

impl Compiler {
	fn compile_value_expression(&self, inner: Ast, tx: &mut Transaction<'_>) -> Result<ExprOrPlan, ValueError> {
		match inner {
			inner @ (Ast::If(_) | Ast::Match(_)) => {
				let plan = self.compile_single(inner, tx)?;
				let mut plans = Vec::new();
				plans.push(plan);
				Ok(ExprOrPlan::Plan(plans))
			}
			other => Ok(ExprOrPlan::Expr(ExpressionCompiler::compile_script(other)?)),
		}
	}

	pub(crate) fn compile_let(&self, ast: AstLet, tx: &mut Transaction<'_>) -> Result<LogicalPlan, ValueError> {
		let value = match ast.value {
			AstLetValue::Expression(expr) => {
				let inner = *expr;

				if matches!(&inner, Ast::List(list) if list.is_empty()) {
					LetValue::EmptyResultSet
				} else if matches!(&inner, Ast::Closure(_)) {
					let Ast::Closure(closure_node) = inner else {
						unreachable!()
					};
					let closure_plan = self.compile_closure(closure_node, tx)?;
					let mut plans = Vec::new();
					plans.push(closure_plan);
					LetValue::Statement(plans)
				} else {
					match self.compile_value_expression(inner, tx)? {
						ExprOrPlan::Expr(expr) => LetValue::Expression(expr),
						ExprOrPlan::Plan(plans) => LetValue::Statement(plans),
					}
				}
			}
			AstLetValue::Statement(statement) => {
				let plan = self.compile(statement, tx)?;
				LetValue::Statement(plan)
			}
		};

		Ok(LogicalPlan::Declare(DeclareNode {
			name: Fragment::internal(ast.name.text()),
			value,
		}))
	}

	pub(crate) fn compile_assign(
		&self,
		ast: AstAssign,
		tx: &mut Transaction<'_>,
	) -> Result<LogicalPlan, ValueError> {
		let value = match ast.value {
			AstLetValue::Expression(expr) => match self.compile_value_expression(*expr, tx)? {
				ExprOrPlan::Expr(expr) => AssignValue::Expression(expr),
				ExprOrPlan::Plan(plans) => AssignValue::Statement(plans),
			},
			AstLetValue::Statement(statement) => {
				let plan = self.compile(statement, tx)?;
				AssignValue::Statement(plan)
			}
		};

		Ok(LogicalPlan::Assign(AssignNode {
			name: Fragment::internal(ast.variable.name()),
			value,
		}))
	}

	fn none_scalar(&self) -> Result<LogicalPlan, ValueError> {
		let none_literal = Ast::Literal(AstLiteral::None(AstLiteralNone {
			fragment: Fragment::internal("none"),
			lifted: None,
		}));
		self.compile_scalar(none_literal)
	}

	pub(crate) fn compile_if(&self, ast: AstIf, tx: &mut Transaction<'_>) -> Result<LogicalPlan, ValueError> {
		let condition = ExpressionCompiler::compile_script(*ast.condition)?;

		let then_branch = self.compile_branch(ast.then_block, tx)?;

		let mut else_ifs = Vec::new();
		for else_if in ast.else_ifs {
			let condition = ExpressionCompiler::compile_script(*else_if.condition)?;
			let then_branch = self.compile_branch(else_if.then_block, tx)?;

			else_ifs.push(ElseIfBranch {
				condition,
				then_branch,
			});
		}

		let else_branch = match ast.else_block {
			Some(else_block) => Some(self.compile_branch(else_block, tx)?),
			None => None,
		};

		Ok(LogicalPlan::Conditional(ConditionalNode {
			condition,
			then_branch,
			else_ifs,
			else_branch,
		}))
	}

	fn compile_branch(
		&self,
		block: AstBlock,
		tx: &mut Transaction<'_>,
	) -> Result<Vec<Vec<LogicalPlan>>, ValueError> {
		let statements = self.compile_block(block, tx)?;
		if statements.is_empty() {
			return Ok(self.single_statement(self.none_scalar()?));
		}
		Ok(statements)
	}

	fn single_statement(&self, plan: LogicalPlan) -> Vec<Vec<LogicalPlan>> {
		let mut statement = Vec::new();
		statement.push(plan);
		vec![statement]
	}

	fn fold_plans_into_single(&self, mut plans: Vec<LogicalPlan>) -> Result<LogicalPlan, ValueError> {
		match plans.len() {
			0 => self.none_scalar(),
			1 => Ok(plans.pop().unwrap()),
			_ => Ok(LogicalPlan::Pipeline(PipelineNode {
				steps: plans,
			})),
		}
	}

	pub(crate) fn compile_block(
		&self,
		block: AstBlock,
		tx: &mut Transaction<'_>,
	) -> Result<Vec<Vec<LogicalPlan>>, ValueError> {
		let mut result = Vec::new();
		for stmt in block.statements {
			let plans = self.compile(stmt, tx)?;
			result.push(plans);
		}
		Ok(result)
	}

	pub(crate) fn compile_loop(&self, ast: AstLoop, tx: &mut Transaction<'_>) -> Result<LogicalPlan, ValueError> {
		let body = self.compile_block(ast.body, tx)?;
		Ok(LogicalPlan::Loop(LoopNode {
			body,
		}))
	}

	pub(crate) fn compile_while(&self, ast: AstWhile, tx: &mut Transaction<'_>) -> Result<LogicalPlan, ValueError> {
		let condition = ExpressionCompiler::compile_script(*ast.condition)?;
		let body = self.compile_block(ast.body, tx)?;
		Ok(LogicalPlan::While(WhileNode {
			condition,
			body,
		}))
	}

	pub(crate) fn compile_for(&self, ast: AstFor, tx: &mut Transaction<'_>) -> Result<LogicalPlan, ValueError> {
		let variable_name = {
			let text = ast.variable.token.text();
			let clean = text.strip_prefix('$').unwrap_or(text);
			Fragment::internal(clean)
		};
		let iterable = match ast.iterable {
			AstLetValue::Expression(expr) => {
				let iterable_stmt = AstStatement {
					nodes: vec![without_brackets(*expr)],
					has_pipes: false,
					is_output: false,
					rql: Fragment::None,
				};
				self.compile(iterable_stmt, tx)?
			}
			AstLetValue::Statement(statement) => self.compile(statement, tx)?,
		};
		let body = self.compile_block(ast.body, tx)?;
		Ok(LogicalPlan::For(ForNode {
			variable_name,
			iterable,
			body,
		}))
	}

	pub(crate) fn compile_def_function(
		&self,
		ast: AstDefFunction,
		tx: &mut Transaction<'_>,
	) -> Result<LogicalPlan, ValueError> {
		let name = ast.name.token;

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

		let return_type = if let Some(ref ty) = ast.return_type {
			Some(convert_data_type_with_constraints(ty)?)
		} else {
			None
		};

		let body = self.compile_block(ast.body, tx)?;

		Ok(LogicalPlan::DefineFunction(DefineFunctionNode {
			name: name.to_owned(),
			parameters,
			return_type,
			body,
		}))
	}

	pub(crate) fn compile_return(
		&self,
		ast: AstReturn,
		tx: &mut Transaction<'_>,
	) -> Result<LogicalPlan, ValueError> {
		let value = match ast.value {
			Some(AstLetValue::Expression(expr)) => {
				Some(match self.compile_value_expression(*expr, tx)? {
					ExprOrPlan::Expr(expr) => ReturnValue::Expression(expr),
					ExprOrPlan::Plan(plans) => ReturnValue::Statement(plans),
				})
			}
			Some(AstLetValue::Statement(statement)) => {
				let plan = self.compile(statement, tx)?;
				Some(ReturnValue::Statement(plan))
			}
			None => None,
		};

		Ok(LogicalPlan::Return(ReturnNode {
			value,
		}))
	}

	pub(crate) fn compile_call_function(&self, ast: AstCallFunction) -> Result<LogicalPlan, ValueError> {
		let name = if ast.function.namespaces.is_empty() {
			ast.function.name.to_owned()
		} else {
			let first_ns = &ast.function.namespaces[0];
			let mut qualified = String::new();
			for ns in &ast.function.namespaces {
				qualified.push_str(ns.text());
				qualified.push_str("::");
			}
			qualified.push_str(ast.function.name.text());
			Fragment::derived(&qualified, first_ns)
		};

		let mut arguments = Vec::new();
		for arg in ast.arguments.nodes {
			arguments.push(ExpressionCompiler::compile_script(arg)?);
		}

		Ok(LogicalPlan::CallFunction(CallFunctionNode {
			name,
			arguments,
			is_procedure_call: false,
		}))
	}

	pub(crate) fn compile_call(&self, ast: AstCall) -> Result<LogicalPlan, ValueError> {
		let name = if ast.function.namespaces.is_empty() {
			ast.function.name.to_owned()
		} else {
			let first_ns = &ast.function.namespaces[0];
			let mut qualified = String::new();
			for ns in &ast.function.namespaces {
				qualified.push_str(ns.text());
				qualified.push_str("::");
			}
			qualified.push_str(ast.function.name.text());
			Fragment::derived(&qualified, first_ns)
		};

		let mut arguments = Vec::new();
		for arg in ast.arguments.nodes {
			arguments.push(ExpressionCompiler::compile_script(arg)?);
		}

		Ok(LogicalPlan::CallFunction(CallFunctionNode {
			name,
			arguments,
			is_procedure_call: true,
		}))
	}
}

fn without_brackets(mut node: Ast) -> Ast {
	loop {
		node = match node {
			Ast::Tuple(mut tuple) if tuple.nodes.len() == 1 => tuple.nodes.remove(0),
			other => return other,
		};
	}
}
