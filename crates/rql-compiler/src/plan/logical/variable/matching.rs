// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_rql_expression::{
	Expression,
	binary::{AndExpression, EqExpression},
};
use reifydb_rql_expression_compile::expression::{ExpressionCompiler, script_value};
use reifydb_rql_plan::logical::{ElseIfBranch, LogicalPlan, control::ConditionalNode};
use reifydb_rql_syntax::ast::ast::{
	Ast,
	control::LetValue as AstLetValue,
	expression::{AstMatch, AstMatchArm},
};
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::{error::ValueError, fragment::Fragment};

use crate::plan::logical::Compiler;

type MatchBranches = (Vec<(Expression, LogicalPlan)>, Option<LogicalPlan>);

impl Compiler {
	pub(crate) fn compile_match(&self, ast: AstMatch, tx: &mut Transaction<'_>) -> Result<LogicalPlan, ValueError> {
		let fragment = ast.token.to_owned();
		let subject = Self::compile_match_subject(ast.subject)?;
		let (branches, else_plan) = self.lower_match_arms(ast.arms, &fragment, &subject, tx)?;
		self.assemble_match_conditional(branches, else_plan)
	}

	fn compile_match_arm_result(
		&self,
		result: AstLetValue,
		tx: &mut Transaction<'_>,
	) -> Result<LogicalPlan, ValueError> {
		match result {
			AstLetValue::Expression(expr) => self.compile_scalar(*expr),
			AstLetValue::Statement(statement) => {
				let plans = self.compile(statement, tx)?;
				self.fold_plans_into_single(plans)
			}
		}
	}

	#[inline]
	fn compile_match_subject(subject: Option<Box<Ast>>) -> Result<Option<Expression>, ValueError> {
		match subject {
			Some(s) => Ok(Some(ExpressionCompiler::compile(*s)?)),
			None => Ok(None),
		}
	}

	#[inline]
	fn lower_match_arms(
		&self,
		arms: Vec<AstMatchArm>,
		fragment: &Fragment,
		subject: &Option<Expression>,
		tx: &mut Transaction<'_>,
	) -> Result<MatchBranches, ValueError> {
		let mut branches: Vec<(Expression, LogicalPlan)> = Vec::new();
		let mut else_plan: Option<LogicalPlan> = None;

		for arm in arms {
			match arm {
				AstMatchArm::Else {
					result,
				} => {
					else_plan = Some(self.compile_match_arm_result(result, tx)?);
				}
				AstMatchArm::Value {
					pattern,
					guard,
					result,
				} => {
					let subject_expr = subject.clone().expect("Value arm requires a MATCH subject");
					let pattern_expr = ExpressionCompiler::compile(*pattern)?;

					let mut condition = Expression::Equal(EqExpression {
						left: Box::new(subject_expr),
						right: Box::new(pattern_expr),
						fragment: fragment.clone(),
					});

					if let Some(guard) = guard {
						let guard_expr = ExpressionCompiler::compile(*guard)?;
						condition = Expression::And(AndExpression {
							left: Box::new(condition),
							right: Box::new(guard_expr),
							fragment: fragment.clone(),
						});
					}

					let result_plan = self.compile_match_arm_result(result, tx)?;
					branches.push((script_value(condition), result_plan));
				}
				AstMatchArm::Condition {
					condition,
					guard,
					result,
				} => {
					let mut cond = ExpressionCompiler::compile(*condition)?;

					if let Some(guard) = guard {
						let guard_expr = ExpressionCompiler::compile(*guard)?;
						cond = Expression::And(AndExpression {
							left: Box::new(cond),
							right: Box::new(guard_expr),
							fragment: fragment.clone(),
						});
					}

					let result_plan = self.compile_match_arm_result(result, tx)?;
					branches.push((script_value(cond), result_plan));
				}
			}
		}

		Ok((branches, else_plan))
	}

	#[inline]
	fn assemble_match_conditional(
		&self,
		mut branches: Vec<(Expression, LogicalPlan)>,
		else_plan: Option<LogicalPlan>,
	) -> Result<LogicalPlan, ValueError> {
		if branches.is_empty() {
			return match else_plan {
				Some(plan) => Ok(plan),
				None => self.none_scalar(),
			};
		}

		let (first_cond, first_then) = branches.remove(0);

		let else_ifs: Vec<ElseIfBranch> = branches
			.into_iter()
			.map(|(cond, plan)| ElseIfBranch {
				condition: cond,
				then_branch: self.single_statement(plan),
			})
			.collect();

		let else_branch = else_plan.map(|plan| self.single_statement(plan));

		Ok(LogicalPlan::Conditional(ConditionalNode {
			condition: first_cond,
			then_branch: self.single_statement(first_then),
			else_ifs,
			else_branch,
		}))
	}
}
