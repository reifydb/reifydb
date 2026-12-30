// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::error::diagnostic::query::unsupported_source_qualification;
use reifydb_rql_expression::{
	Expression,
	binary::{
		AddExpression, AndExpression, DivExpression, EqExpression, GreaterThanEqExpression,
		GreaterThanExpression, LessThanEqExpression, LessThanExpression, MulExpression, NotEqExpression,
		OrExpression, RemExpression, SubExpression, XorExpression,
	},
	compound::{PrefixExpression, PrefixOperator, TupleExpression},
	constant::AccessObjectExpression,
	identifier::{ColumnIdentifier, ColumnObject},
};
use reifydb_rql_syntax::{
	ast::ast::{
		Ast,
		expression::{AstInfix, AstPrefixOperator, InfixOperator},
	},
	diagnostic::AstError,
};
use reifydb_value::{error::ValueError, fragment::Fragment, return_error};

use crate::expression::ExpressionCompiler;

pub struct JoinConditionCompiler {
	alias: Option<Fragment>,
}

impl JoinConditionCompiler {
	pub fn new(alias: Option<Fragment>) -> Self {
		Self {
			alias,
		}
	}

	pub fn compile(&self, ast: Ast) -> Result<Expression, ValueError> {
		match ast {
			Ast::Infix(ast_infix) if matches!(ast_infix.operator, InfixOperator::AccessTable(_)) => {
				self.compile_qualified_column(ast_infix)
			}

			Ast::Infix(ast_infix) => self.compile_infix(ast_infix),

			Ast::Tuple(tuple) => {
				let mut expressions = Vec::with_capacity(tuple.len());
				for ast in tuple.nodes {
					expressions.push(self.compile(ast)?);
				}

				if expressions.len() == 1 {
					Ok(expressions.into_iter().next().unwrap())
				} else {
					Ok(Expression::Tuple(TupleExpression {
						expressions,
						fragment: tuple.token.to_owned(),
					}))
				}
			}

			Ast::Prefix(prefix) => {
				let inner = self.compile(*prefix.node)?;
				let (fragment, operator) = match prefix.operator {
					AstPrefixOperator::Plus(token) => {
						(token.to_owned(), PrefixOperator::Plus(token.to_owned()))
					}
					AstPrefixOperator::Negate(token) => {
						(token.to_owned(), PrefixOperator::Minus(token.to_owned()))
					}
					AstPrefixOperator::Not(token) => {
						(token.to_owned(), PrefixOperator::Not(token.to_owned()))
					}
				};

				Ok(Expression::Prefix(PrefixExpression {
					expression: Box::new(inner),
					operator,
					fragment,
				}))
			}

			_ => ExpressionCompiler::compile(ast),
		}
	}

	fn compile_qualified_column(&self, ast: AstInfix) -> Result<Expression, ValueError> {
		assert!(matches!(ast.operator, InfixOperator::AccessTable(_)));

		let Ast::Identifier(left) = *ast.left else {
			return Err(AstError::UnexpectedToken {
				expected: "join alias".to_string(),
				fragment: ast.token,
			}
			.into());
		};
		let right = match *ast.right {
			Ast::Identifier(right) => right,
			Ast::Nop => return Err(AstError::UnexpectedEof.into()),
			other => {
				return Err(AstError::UnexpectedToken {
					expected: "column name".to_string(),
					fragment: other.token().to_owned(),
				}
				.into());
			}
		};

		if let Some(ref alias) = self.alias
			&& left.token.text() == alias.text()
		{
			let column = ColumnIdentifier {
				object: ColumnObject::Alias(left.token.to_owned()),
				name: right.token.to_owned(),
			};
			return Ok(Expression::AccessSource(AccessObjectExpression {
				column,
			}));
		}

		return_error!(unsupported_source_qualification(left.token.to_owned(), left.token.text()))
	}

	fn compile_infix(&self, ast: AstInfix) -> Result<Expression, ValueError> {
		match ast.operator {
			InfixOperator::AccessTable(_) => self.compile_qualified_column(ast),
			InfixOperator::Add(token) => {
				let left = self.compile(*ast.left)?;
				let right = self.compile(*ast.right)?;
				Ok(Expression::Add(AddExpression {
					left: Box::new(left),
					right: Box::new(right),
					fragment: token.to_owned(),
				}))
			}
			InfixOperator::Divide(token) => {
				let left = self.compile(*ast.left)?;
				let right = self.compile(*ast.right)?;
				Ok(Expression::Div(DivExpression {
					left: Box::new(left),
					right: Box::new(right),
					fragment: token.to_owned(),
				}))
			}
			InfixOperator::Multiply(token) => {
				let left = self.compile(*ast.left)?;
				let right = self.compile(*ast.right)?;
				Ok(Expression::Mul(MulExpression {
					left: Box::new(left),
					right: Box::new(right),
					fragment: token.to_owned(),
				}))
			}
			InfixOperator::Rem(token) => {
				let left = self.compile(*ast.left)?;
				let right = self.compile(*ast.right)?;
				Ok(Expression::Rem(RemExpression {
					left: Box::new(left),
					right: Box::new(right),
					fragment: token.to_owned(),
				}))
			}
			InfixOperator::Subtract(token) => {
				let left = self.compile(*ast.left)?;
				let right = self.compile(*ast.right)?;
				Ok(Expression::Sub(SubExpression {
					left: Box::new(left),
					right: Box::new(right),
					fragment: token.to_owned(),
				}))
			}
			InfixOperator::Equal(token) => {
				let left = self.compile(*ast.left)?;
				let right = self.compile(*ast.right)?;
				Ok(Expression::Equal(EqExpression {
					left: Box::new(left),
					right: Box::new(right),
					fragment: token.to_owned(),
				}))
			}
			InfixOperator::NotEqual(token) => {
				let left = self.compile(*ast.left)?;
				let right = self.compile(*ast.right)?;
				Ok(Expression::NotEqual(NotEqExpression {
					left: Box::new(left),
					right: Box::new(right),
					fragment: token.to_owned(),
				}))
			}
			InfixOperator::LessThan(token) => {
				let left = self.compile(*ast.left)?;
				let right = self.compile(*ast.right)?;
				Ok(Expression::LessThan(LessThanExpression {
					left: Box::new(left),
					right: Box::new(right),
					fragment: token.to_owned(),
				}))
			}
			InfixOperator::LessThanEqual(token) => {
				let left = self.compile(*ast.left)?;
				let right = self.compile(*ast.right)?;
				Ok(Expression::LessThanEqual(LessThanEqExpression {
					left: Box::new(left),
					right: Box::new(right),
					fragment: token.to_owned(),
				}))
			}
			InfixOperator::GreaterThan(token) => {
				let left = self.compile(*ast.left)?;
				let right = self.compile(*ast.right)?;
				Ok(Expression::GreaterThan(GreaterThanExpression {
					left: Box::new(left),
					right: Box::new(right),
					fragment: token.to_owned(),
				}))
			}
			InfixOperator::GreaterThanEqual(token) => {
				let left = self.compile(*ast.left)?;
				let right = self.compile(*ast.right)?;
				Ok(Expression::GreaterThanEqual(GreaterThanEqExpression {
					left: Box::new(left),
					right: Box::new(right),
					fragment: token.to_owned(),
				}))
			}
			InfixOperator::And(token) => {
				let left = self.compile(*ast.left)?;
				let right = self.compile(*ast.right)?;
				Ok(Expression::And(AndExpression {
					left: Box::new(left),
					right: Box::new(right),
					fragment: token.to_owned(),
				}))
			}
			InfixOperator::Or(token) => {
				let left = self.compile(*ast.left)?;
				let right = self.compile(*ast.right)?;
				Ok(Expression::Or(OrExpression {
					left: Box::new(left),
					right: Box::new(right),
					fragment: token.to_owned(),
				}))
			}
			InfixOperator::Xor(token) => {
				let left = self.compile(*ast.left)?;
				let right = self.compile(*ast.right)?;
				Ok(Expression::Xor(XorExpression {
					left: Box::new(left),
					right: Box::new(right),
					fragment: token.to_owned(),
				}))
			}
			_ => ExpressionCompiler::compile(Ast::Infix(ast)),
		}
	}
}
