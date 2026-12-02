// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use ast::ast::{control::LetValue, expression::AstMatchArm};
use reifydb_core::expression::{
	Expression,
	binary::{AndExpression, EqExpression},
	compound::{ElseIfExpression, IfExpression},
	constant::ConstantExpression,
};
use reifydb_rql_frontend::{ast, ast::ast::control::AstBlock, bump::BumpBox, diagnostic::AstError};
use reifydb_value::{error::ValueError, fragment::Fragment};

use crate::expression::ExpressionCompiler;

impl ExpressionCompiler {
	pub(crate) fn compile_block_as_expr(block: AstBlock<'_>) -> Result<Expression, ValueError> {
		let fragment = block.token.fragment.to_owned();

		let mut statements = block.statements.into_iter();
		let Some(first_stmt) = statements.next() else {
			return Ok(Expression::Constant(ConstantExpression::None {
				fragment,
			}));
		};
		if statements.next().is_some() {
			return Err(AstError::UnsupportedAstNode {
				node_type: "multi-statement block used as a value".to_string(),
				fragment,
			}
			.into());
		}

		let mut nodes = first_stmt.nodes.into_iter();
		let Some(first_node) = nodes.next() else {
			return Ok(Expression::Constant(ConstantExpression::None {
				fragment,
			}));
		};
		if nodes.next().is_some() {
			return Err(AstError::UnsupportedAstNode {
				node_type: "multi-step pipeline used as a value".to_string(),
				fragment,
			}
			.into());
		}

		Self::compile(first_node)
	}

	fn compile_match_arm_result(result: LetValue<'_>) -> Result<Expression, ValueError> {
		match result {
			LetValue::Expression(expr) => Self::compile(BumpBox::into_inner(expr)),
			LetValue::Statement(_) => Err(AstError::UnsupportedAstNode {
				node_type: "braced query result in a scalar MATCH".to_string(),
				fragment: Fragment::internal("match"),
			}
			.into()),
		}
	}

	pub(crate) fn compile_match(match_ast: ast::ast::expression::AstMatch<'_>) -> Result<Expression, ValueError> {
		let fragment = match_ast.token.fragment.to_owned();

		let subject = match match_ast.subject {
			Some(s) => Some(Self::compile(BumpBox::into_inner(s))?),
			None => None,
		};

		let mut branches: Vec<(Expression, Expression)> = Vec::new();
		let mut else_result: Option<Expression> = None;

		for arm in match_ast.arms {
			match arm {
				AstMatchArm::Else {
					result,
				} => {
					else_result = Some(Self::compile_match_arm_result(result)?);
				}
				AstMatchArm::Value {
					pattern,
					guard,
					result,
				} => {
					let subject_expr = subject.clone().expect("Value arm requires a MATCH subject");
					let pattern_expr = Self::compile(BumpBox::into_inner(pattern))?;

					let mut condition = Expression::Equal(EqExpression {
						left: Box::new(subject_expr),
						right: Box::new(pattern_expr),
						fragment: fragment.clone(),
					});

					if let Some(guard) = guard {
						let guard_expr = Self::compile(BumpBox::into_inner(guard))?;
						condition = Expression::And(AndExpression {
							left: Box::new(condition),
							right: Box::new(guard_expr),
							fragment: fragment.clone(),
						});
					}

					let result_expr = Self::compile_match_arm_result(result)?;
					branches.push((condition, result_expr));
				}
				AstMatchArm::Condition {
					condition,
					guard,
					result,
				} => {
					let mut cond = Self::compile(BumpBox::into_inner(condition))?;

					if let Some(guard) = guard {
						let guard_expr = Self::compile(BumpBox::into_inner(guard))?;
						cond = Expression::And(AndExpression {
							left: Box::new(cond),
							right: Box::new(guard_expr),
							fragment: fragment.clone(),
						});
					}

					let result_expr = Self::compile_match_arm_result(result)?;
					branches.push((cond, result_expr));
				}
			}
		}

		if branches.is_empty() {
			return Ok(else_result.unwrap_or(Expression::Constant(ConstantExpression::None {
				fragment,
			})));
		}

		let (first_cond, first_then) = branches.remove(0);

		let else_ifs: Vec<ElseIfExpression> = branches
			.into_iter()
			.map(|(cond, then_expr)| ElseIfExpression {
				condition: Box::new(cond),
				then_expr: Box::new(then_expr),
				fragment: fragment.clone(),
			})
			.collect();

		Ok(Expression::If(IfExpression {
			condition: Box::new(first_cond),
			then_expr: Box::new(first_then),
			else_ifs,
			else_expr: else_result.map(Box::new),
			fragment,
		}))
	}
}
