// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_rql_expression::{
	Expression,
	binary::{AndExpression, EqExpression},
};
use reifydb_rql_syntax::{
	ast::ast::{
		Ast,
		control::LetValue as AstLetValue,
		expression::{AstMatch, AstMatchArm},
	},
	bump::BumpBox,
};
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{error::ValueError, fragment::Fragment};

use crate::{
	expression::ExpressionCompiler,
	plan::logical::{Compiler, ElseIfBranch, LogicalPlan, control::ConditionalNode},
};

type MatchBranches<'bump> = (Vec<(Expression, LogicalPlan<'bump>)>, Option<LogicalPlan<'bump>>);

impl Compiler {
	pub(crate) fn compile_match<'bump>(
		&self,
		ast: AstMatch<'bump>,
		tx: &mut Transaction<'_>,
	) -> Result<LogicalPlan<'bump>, ValueError> {
		let fragment = ast.token.fragment.to_owned();
		let subject = Self::compile_match_subject(ast.subject)?;
		let (branches, else_plan) = self.lower_match_arms(ast.arms, &fragment, &subject, tx)?;
		self.assemble_match_conditional(branches, else_plan)
	}

	fn compile_match_arm_result<'bump>(
		&self,
		result: AstLetValue<'bump>,
		tx: &mut Transaction<'_>,
	) -> Result<LogicalPlan<'bump>, ValueError> {
		match result {
			AstLetValue::Expression(expr) => self.compile_scalar(BumpBox::into_inner(expr)),
			AstLetValue::Statement(statement) => {
				let plans = self.compile(statement, tx)?;
				self.fold_plans_into_single(plans)
			}
		}
	}

	#[inline]
	fn compile_match_subject<'bump>(
		subject: Option<BumpBox<'bump, Ast<'bump>>>,
	) -> Result<Option<Expression>, ValueError> {
		match subject {
			Some(s) => Ok(Some(ExpressionCompiler::compile(BumpBox::into_inner(s))?)),
			None => Ok(None),
		}
	}

	#[inline]
	fn lower_match_arms<'bump>(
		&self,
		arms: Vec<AstMatchArm<'bump>>,
		fragment: &Fragment,
		subject: &Option<Expression>,
		tx: &mut Transaction<'_>,
	) -> Result<MatchBranches<'bump>, ValueError> {
		let mut branches: Vec<(Expression, LogicalPlan<'bump>)> = Vec::new();
		let mut else_plan: Option<LogicalPlan<'bump>> = None;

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
					let pattern_expr = ExpressionCompiler::compile(BumpBox::into_inner(pattern))?;

					let mut condition = Expression::Equal(EqExpression {
						left: Box::new(subject_expr),
						right: Box::new(pattern_expr),
						fragment: fragment.clone(),
					});

					if let Some(guard) = guard {
						let guard_expr =
							ExpressionCompiler::compile(BumpBox::into_inner(guard))?;
						condition = Expression::And(AndExpression {
							left: Box::new(condition),
							right: Box::new(guard_expr),
							fragment: fragment.clone(),
						});
					}

					let result_plan = self.compile_match_arm_result(result, tx)?;
					branches.push((condition, result_plan));
				}
				AstMatchArm::Condition {
					condition,
					guard,
					result,
				} => {
					let mut cond = ExpressionCompiler::compile(BumpBox::into_inner(condition))?;

					if let Some(guard) = guard {
						let guard_expr =
							ExpressionCompiler::compile(BumpBox::into_inner(guard))?;
						cond = Expression::And(AndExpression {
							left: Box::new(cond),
							right: Box::new(guard_expr),
							fragment: fragment.clone(),
						});
					}

					let result_plan = self.compile_match_arm_result(result, tx)?;
					branches.push((cond, result_plan));
				}
			}
		}

		Ok((branches, else_plan))
	}

	#[inline]
	fn assemble_match_conditional<'bump>(
		&self,
		mut branches: Vec<(Expression, LogicalPlan<'bump>)>,
		else_plan: Option<LogicalPlan<'bump>>,
	) -> Result<LogicalPlan<'bump>, ValueError> {
		if branches.is_empty() {
			return match else_plan {
				Some(plan) => Ok(plan),
				None => self.none_scalar(),
			};
		}

		let (first_cond, first_then) = branches.remove(0);

		let else_ifs: Vec<ElseIfBranch<'bump>> = branches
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
