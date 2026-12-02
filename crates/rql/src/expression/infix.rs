// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_core::{
	expression::{
		AliasExpression, Expression,
		binary::{
			AddExpression, AndExpression, ContainsExpression, DivExpression, EqExpression,
			GreaterThanEqExpression, GreaterThanExpression, InExpression, LessThanEqExpression,
			LessThanExpression, MulExpression, NotEqExpression, OrExpression, RemExpression, SubExpression,
			XorExpression,
		},
		reference::{CallExpression, ColumnExpression, FieldAccessExpression, IdentExpression},
	},
	interface::identifier::{ColumnIdentifier, ColumnObject},
};
use reifydb_rql_frontend::{
	ast::ast::{
		Ast,
		expression::{AstInfix, InfixOperator},
		query::AstLiteral,
	},
	bump::BumpBox,
	diagnostic::AstError,
};
use reifydb_value::{
	err,
	error::{Diagnostic, ValueError},
	fragment::Fragment,
};

use crate::expression::ExpressionCompiler;

impl ExpressionCompiler {
	pub(crate) fn infix(ast: AstInfix<'_>) -> Result<Expression, ValueError> {
		match ast.operator {
			InfixOperator::Add(token) => {
				let left = Self::compile(BumpBox::into_inner(ast.left))?;
				let right = Self::compile(BumpBox::into_inner(ast.right))?;
				Ok(Expression::Add(AddExpression {
					left: Box::new(left),
					right: Box::new(right),
					fragment: token.fragment.to_owned(),
				}))
			}
			InfixOperator::Divide(token) => {
				let left = Self::compile(BumpBox::into_inner(ast.left))?;
				let right = Self::compile(BumpBox::into_inner(ast.right))?;
				Ok(Expression::Div(DivExpression {
					left: Box::new(left),
					right: Box::new(right),
					fragment: token.fragment.to_owned(),
				}))
			}
			InfixOperator::Subtract(token) => {
				let left = Self::compile(BumpBox::into_inner(ast.left))?;
				let right = Self::compile(BumpBox::into_inner(ast.right))?;
				Ok(Expression::Sub(SubExpression {
					left: Box::new(left),
					right: Box::new(right),
					fragment: token.fragment.to_owned(),
				}))
			}
			InfixOperator::Rem(token) => {
				let left = Self::compile(BumpBox::into_inner(ast.left))?;
				let right = Self::compile(BumpBox::into_inner(ast.right))?;
				Ok(Expression::Rem(RemExpression {
					left: Box::new(left),
					right: Box::new(right),
					fragment: token.fragment.to_owned(),
				}))
			}
			InfixOperator::Multiply(token) => {
				let left = Self::compile(BumpBox::into_inner(ast.left))?;
				let right = Self::compile(BumpBox::into_inner(ast.right))?;
				Ok(Expression::Mul(MulExpression {
					left: Box::new(left),
					right: Box::new(right),
					fragment: token.fragment.to_owned(),
				}))
			}
			InfixOperator::Call(token) => {
				let left = Self::compile(BumpBox::into_inner(ast.left))?;
				let right = Self::compile(BumpBox::into_inner(ast.right))?;

				let func_name = match left {
					Expression::Column(ColumnExpression(column)) => column.name,
					Expression::Variable(var) => var.fragment,
					_ => panic!("unexpected left-hand side in call expression"),
				};
				let Expression::Tuple(tuple) = right else {
					panic!()
				};

				Ok(Expression::Call(CallExpression {
					func: IdentExpression(func_name),
					args: tuple.expressions,
					fragment: token.fragment.to_owned(),
					full_fragment: ast.full_fragment.to_owned(),
				}))
			}
			InfixOperator::GreaterThan(token) => {
				let left = Self::compile(BumpBox::into_inner(ast.left))?;
				let right = Self::compile(BumpBox::into_inner(ast.right))?;

				Ok(Expression::GreaterThan(GreaterThanExpression {
					left: Box::new(left),
					right: Box::new(right),
					fragment: token.fragment.to_owned(),
				}))
			}
			InfixOperator::GreaterThanEqual(token) => {
				let left = Self::compile(BumpBox::into_inner(ast.left))?;
				let right = Self::compile(BumpBox::into_inner(ast.right))?;

				Ok(Expression::GreaterThanEqual(GreaterThanEqExpression {
					left: Box::new(left),
					right: Box::new(right),
					fragment: token.fragment.to_owned(),
				}))
			}
			InfixOperator::LessThan(token) => {
				let left = Self::compile(BumpBox::into_inner(ast.left))?;
				let right = Self::compile(BumpBox::into_inner(ast.right))?;

				Ok(Expression::LessThan(LessThanExpression {
					left: Box::new(left),
					right: Box::new(right),
					fragment: token.fragment.to_owned(),
				}))
			}
			InfixOperator::LessThanEqual(token) => {
				let left = Self::compile(BumpBox::into_inner(ast.left))?;
				let right = Self::compile(BumpBox::into_inner(ast.right))?;

				Ok(Expression::LessThanEqual(LessThanEqExpression {
					left: Box::new(left),
					right: Box::new(right),
					fragment: token.fragment.to_owned(),
				}))
			}
			InfixOperator::Equal(token) => {
				let left = Self::compile(BumpBox::into_inner(ast.left))?;
				let right = Self::compile(BumpBox::into_inner(ast.right))?;

				Ok(Expression::Equal(EqExpression {
					left: Box::new(left),
					right: Box::new(right),
					fragment: token.fragment.to_owned(),
				}))
			}
			InfixOperator::NotEqual(token) => {
				let left = Self::compile(BumpBox::into_inner(ast.left))?;
				let right = Self::compile(BumpBox::into_inner(ast.right))?;

				Ok(Expression::NotEqual(NotEqExpression {
					left: Box::new(left),
					right: Box::new(right),
					fragment: token.fragment.to_owned(),
				}))
			}
			InfixOperator::As(token) => {
				let left = Self::compile(BumpBox::into_inner(ast.left))?;
				let alias_fragment = match BumpBox::into_inner(ast.right) {
					Ast::Identifier(ident) => ident.token.fragment.to_owned(),
					Ast::Literal(AstLiteral::Text(text)) => {
						let raw = text.0.fragment.text();
						let unquoted = raw.trim_matches('"');
						Fragment::internal(unquoted)
					}
					_ => unimplemented!(),
				};

				Ok(Expression::Alias(AliasExpression {
					alias: IdentExpression(alias_fragment),
					expression: Box::new(left),
					fragment: token.fragment.to_owned(),
				}))
			}

			InfixOperator::And(token) => {
				let left = Self::compile(BumpBox::into_inner(ast.left))?;
				let right = Self::compile(BumpBox::into_inner(ast.right))?;

				Ok(Expression::And(AndExpression {
					left: Box::new(left),
					right: Box::new(right),
					fragment: token.fragment.to_owned(),
				}))
			}

			InfixOperator::Or(token) => {
				let left = Self::compile(BumpBox::into_inner(ast.left))?;
				let right = Self::compile(BumpBox::into_inner(ast.right))?;

				Ok(Expression::Or(OrExpression {
					left: Box::new(left),
					right: Box::new(right),
					fragment: token.fragment.to_owned(),
				}))
			}

			InfixOperator::Xor(token) => {
				let left = Self::compile(BumpBox::into_inner(ast.left))?;
				let right = Self::compile(BumpBox::into_inner(ast.right))?;

				Ok(Expression::Xor(XorExpression {
					left: Box::new(left),
					right: Box::new(right),
					fragment: token.fragment.to_owned(),
				}))
			}

			InfixOperator::In(token) => {
				let value = Self::compile(BumpBox::into_inner(ast.left))?;
				let list = Self::compile(BumpBox::into_inner(ast.right))?;

				Ok(Expression::In(InExpression {
					value: Box::new(value),
					list: Box::new(list),
					negated: false,
					fragment: token.fragment.to_owned(),
				}))
			}

			InfixOperator::NotIn(token) => {
				let value = Self::compile(BumpBox::into_inner(ast.left))?;
				let list = Self::compile(BumpBox::into_inner(ast.right))?;

				Ok(Expression::In(InExpression {
					value: Box::new(value),
					list: Box::new(list),
					negated: true,
					fragment: token.fragment.to_owned(),
				}))
			}

			InfixOperator::Contains(token) => {
				let value = Self::compile(BumpBox::into_inner(ast.left))?;
				let list = Self::compile(BumpBox::into_inner(ast.right))?;

				Ok(Expression::Contains(ContainsExpression {
					value: Box::new(value),
					list: Box::new(list),
					fragment: token.fragment.to_owned(),
				}))
			}

			InfixOperator::Assign(token) => Err(AstError::UnsupportedToken {
				fragment: token.fragment.to_owned(),
			}
			.into()),

			InfixOperator::TypeAscription(token) => match BumpBox::into_inner(ast.left) {
				Ast::Identifier(alias) => {
					let right = Self::compile(BumpBox::into_inner(ast.right))?;

					Ok(Expression::Alias(AliasExpression {
						alias: IdentExpression(alias.token.fragment.to_owned()),
						expression: Box::new(right),
						fragment: token.fragment.to_owned(),
					}))
				}
				Ast::Literal(AstLiteral::Text(text)) => {
					let right = Self::compile(BumpBox::into_inner(ast.right))?;

					Ok(Expression::Alias(AliasExpression {
						alias: IdentExpression(text.0.fragment.to_owned()),
						expression: Box::new(right),
						fragment: token.fragment.to_owned(),
					}))
				}
				_ => {
					err!(Diagnostic {
							code: "EXPR_001".to_string(),
							rql: None,
							message: "Invalid alias expression".to_string(),
							column: None,
							fragment: Fragment::None,
							label: Some("Only identifiers and string literals can be used as alias names".to_string()),
							help: Some("Use an identifier or string literal for the alias name".to_string()),
							notes: vec![],
							cause: None,
							operator_chain: None,
						})
				}
			},
			InfixOperator::AccessNamespace(_token) => {
				let left = Self::compile(BumpBox::into_inner(ast.left))?;
				let namespace = match &left {
					Expression::Column(ColumnExpression(col)) => col.name.clone(),
					other => unimplemented!("unsupported namespace expression: {other:?}"),
				};

				let right_ast = BumpBox::into_inner(ast.right);
				Self::compile_namespace_right(&namespace, right_ast, ast.full_fragment.to_owned())
			}

			InfixOperator::AccessTable(token) => {
				let left = Self::compile(BumpBox::into_inner(ast.left))?;
				let right_ast = BumpBox::into_inner(ast.right);
				let field_name = right_ast.token().fragment.to_owned();
				let fragment = token.fragment.to_owned();
				Ok(Expression::FieldAccess(FieldAccessExpression {
					object: Box::new(left),
					field: field_name,
					fragment,
				}))
			}
		}
	}

	fn compile_namespace_right(
		namespace: &Fragment,
		right_ast: Ast<'_>,
		full_fragment: Fragment,
	) -> Result<Expression, ValueError> {
		fn identifier_or_keyword_name(ast: &Ast<'_>) -> Option<String> {
			Some(ast.token().fragment.text().to_string())
		}

		match right_ast {
			Ast::Infix(infix) if matches!(infix.operator, InfixOperator::Call(_)) => {
				let func_name = identifier_or_keyword_name(&infix.left)
					.expect("namespace function name must be extractable");
				let full_name = format!("{}::{}", namespace, func_name);

				let right = Self::compile(BumpBox::into_inner(infix.right))?;
				let Expression::Tuple(tuple) = right else {
					panic!("expected tuple arguments for namespaced call");
				};

				Ok(Expression::Call(CallExpression {
					func: IdentExpression(Fragment::statement(
						&full_name,
						namespace.line().0,
						namespace.column().0,
					)),
					args: tuple.expressions,
					fragment: infix.token.fragment.to_owned(),
					full_fragment,
				}))
			}
			Ast::CallFunction(call) => {
				let func_name = call.function.name.text().to_string();
				let full_name = if call.function.namespaces.is_empty() {
					format!("{}::{}", namespace, func_name)
				} else {
					let sub_ns = call
						.function
						.namespaces
						.iter()
						.map(|ns| ns.text())
						.collect::<Vec<_>>()
						.join("::");
					format!("{}::{}::{}", namespace, sub_ns, func_name)
				};

				let mut arg_expressions = Vec::new();
				for arg_ast in call.arguments.nodes {
					arg_expressions.push(Self::compile(arg_ast)?);
				}

				Ok(Expression::Call(CallExpression {
					func: IdentExpression(Fragment::statement(
						&full_name,
						namespace.line().0,
						namespace.column().0,
					)),
					args: arg_expressions,
					fragment: call.token.fragment.to_owned(),
					full_fragment,
				}))
			}
			other => {
				if let Some(name) = identifier_or_keyword_name(&other) {
					let full_name = format!("{}::{}", namespace, name);
					Ok(Expression::Column(ColumnExpression(ColumnIdentifier {
						object: ColumnObject::Qualified {
							namespace: Fragment::Internal {
								text: Arc::from("_context"),
							},
							name: Fragment::Internal {
								text: Arc::from("_context"),
							},
						},
						name: Fragment::statement(
							&full_name,
							namespace.line().0,
							namespace.column().0,
						),
					})))
				} else {
					let compiled = Self::compile(other)?;
					match compiled {
						Expression::Column(ColumnExpression(col)) => {
							let full_name = format!("{}::{}", namespace, col.name.text());
							Ok(Expression::Column(ColumnExpression(ColumnIdentifier {
								object: col.object,
								name: Fragment::statement(
									&full_name,
									namespace.line().0,
									namespace.column().0,
								),
							})))
						}
						other => unimplemented!(
							"unsupported namespace right-hand side: {other:?}"
						),
					}
				}
			}
		}
	}
}
