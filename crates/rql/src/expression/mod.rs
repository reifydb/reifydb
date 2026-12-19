// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub(crate) mod infix;
pub(crate) mod matching;

pub mod join;
pub mod json;
pub mod variant;

use bumpalo::Bump;
use reifydb_rql_frontend::{
	ast,
	ast::{
		ast::{
			Ast,
			query::{AstFrom, AstLiteral},
		},
		parse_str,
	},
	bump::BumpBox,
};

use crate::convert_data_type_with_constraints;

pub fn parse_expression(rql: &str) -> Result<Vec<Expression>, ValueError> {
	let source: Arc<str> = Arc::from(rql);
	let bump = Bump::new();
	let statements = parse_str(&bump, &source)?;
	if statements.is_empty() {
		return Ok(vec![]);
	}

	let mut result = Vec::new();
	for statement in statements {
		for ast in statement.nodes {
			result.push(ExpressionCompiler::compile(ast)?);
		}
	}

	Ok(result)
}

use std::sync::Arc;

use reifydb_core::{
	error::diagnostic::query::duplicate_field,
	expression::{
		Expression,
		binary::BetweenExpression,
		compound::{
			ElseIfExpression, ExtendExpression, IfExpression, ListExpression, MapExpression,
			PrefixExpression, PrefixOperator, RecordExpression, TupleExpression,
		},
		constant::{CastExpression, ConstantExpression, TypeExpression},
		reference::{CallExpression, ColumnExpression, IdentExpression, VariableExpression},
	},
	interface::identifier::{ColumnIdentifier, ColumnObject},
};
use reifydb_rql_frontend::diagnostic::AstError;
use reifydb_value::{err, error::ValueError, fragment::Fragment, value::row_number::ROW_NUMBER_COLUMN_NAME};

pub struct ExpressionCompiler {}

impl ExpressionCompiler {
	pub fn compile(ast: Ast<'_>) -> Result<Expression, ValueError> {
		match ast {
			Ast::Literal(literal) => match literal {
				AstLiteral::Bool(_) => Ok(Expression::Constant(ConstantExpression::Bool {
					fragment: literal.fragment().to_owned(),
				})),
				AstLiteral::Number(_) => Ok(Expression::Constant(ConstantExpression::Number {
					fragment: literal.fragment().to_owned(),
				})),
				AstLiteral::Temporal(_) => Ok(Expression::Constant(ConstantExpression::Temporal {
					fragment: literal.fragment().to_owned(),
				})),
				AstLiteral::Duration(_) => Ok(Expression::Constant(ConstantExpression::Duration {
					fragment: literal.fragment().to_owned(),
				})),
				AstLiteral::Text(_) => Ok(Expression::Constant(ConstantExpression::Text {
					fragment: literal.fragment().to_owned(),
				})),
				AstLiteral::None(_) => Ok(Expression::Constant(ConstantExpression::None {
					fragment: literal.fragment().to_owned(),
				})),
			},
			Ast::Identifier(identifier) => {
				let column = ColumnIdentifier {
					object: ColumnObject::Qualified {
						namespace: Fragment::Internal {
							text: Arc::from("_context"),
						},
						name: Fragment::Internal {
							text: Arc::from("_context"),
						},
					},
					name: identifier.token.fragment.to_owned(),
				};
				Ok(Expression::Column(ColumnExpression(column)))
			}
			Ast::CallFunction(call) => {
				let full_name = if call.function.namespaces.is_empty() {
					call.function.name.text().to_string()
				} else {
					let namespace_path = call
						.function
						.namespaces
						.iter()
						.map(|ns| ns.text())
						.collect::<Vec<_>>()
						.join("::");
					format!("{}::{}", namespace_path, call.function.name.text())
				};

				let mut arg_expressions = Vec::new();
				for arg_ast in call.arguments.nodes {
					arg_expressions.push(Self::compile(arg_ast)?);
				}

				let start = call.function.namespaces.first().unwrap_or(&call.function.name);
				Ok(Expression::Call(CallExpression {
					func: IdentExpression(Fragment::statement(
						&full_name,
						start.line().0,
						start.column().0,
					)),
					args: arg_expressions,
					fragment: call.token.fragment.to_owned(),
					full_fragment: call.full_fragment.to_owned(),
				}))
			}
			Ast::Infix(ast) => Self::infix(ast),
			Ast::Between(between) => {
				let value = Self::compile(BumpBox::into_inner(between.value))?;
				let lower = Self::compile(BumpBox::into_inner(between.lower))?;
				let upper = Self::compile(BumpBox::into_inner(between.upper))?;

				Ok(Expression::Between(BetweenExpression {
					value: Box::new(value),
					lower: Box::new(lower),
					upper: Box::new(upper),
					fragment: between.token.fragment.to_owned(),
				}))
			}
			Ast::Tuple(tuple) => {
				let mut expressions = Vec::with_capacity(tuple.len());

				for ast in tuple.nodes {
					expressions.push(Self::compile(ast)?);
				}

				Ok(Expression::Tuple(TupleExpression {
					expressions,
					fragment: tuple.token.fragment.to_owned(),
				}))
			}
			Ast::Prefix(prefix) => {
				let (fragment, operator) = match prefix.operator {
					ast::ast::expression::AstPrefixOperator::Plus(token) => (
						token.fragment.to_owned(),
						PrefixOperator::Plus(token.fragment.to_owned()),
					),
					ast::ast::expression::AstPrefixOperator::Negate(token) => (
						token.fragment.to_owned(),
						PrefixOperator::Minus(token.fragment.to_owned()),
					),
					ast::ast::expression::AstPrefixOperator::Not(token) => (
						token.fragment.to_owned(),
						PrefixOperator::Not(token.fragment.to_owned()),
					),
				};

				Ok(Expression::Prefix(PrefixExpression {
					operator,
					expression: Box::new(Self::compile(BumpBox::into_inner(prefix.node))?),
					fragment,
				}))
			}
			Ast::Cast(node) => {
				let target = convert_data_type_with_constraints(&node.ty)?;
				Ok(Expression::Cast(CastExpression {
					fragment: node.paren.fragment.to_owned(),
					expression: Box::new(Self::compile(BumpBox::into_inner(node.expression))?),
					to: TypeExpression {
						fragment: node.ty.name_fragment().to_owned(),
						ty: target.get_type(),
						optional: target.is_optional(),
						constraint: target.constraint().clone(),
					},
				}))
			}
			Ast::Variable(var) => Ok(Expression::Variable(VariableExpression {
				fragment: var.token.fragment.to_owned(),
			})),
			Ast::Rownum(_rownum) => {
				let column = ColumnIdentifier {
					object: ColumnObject::Qualified {
						namespace: Fragment::Internal {
							text: Arc::from("_context"),
						},
						name: Fragment::Internal {
							text: Arc::from("_context"),
						},
					},
					name: Fragment::Internal {
						text: Arc::from(ROW_NUMBER_COLUMN_NAME),
					},
				};
				Ok(Expression::Column(ColumnExpression(column)))
			}
			Ast::SystemColumn(node) => {
				let token = node.token.fragment.to_owned();
				let name = match token.text().strip_prefix('#') {
					Some(stripped) => token.sub_fragment(1, stripped.len()),
					None => token,
				};
				let column = ColumnIdentifier {
					object: ColumnObject::Qualified {
						namespace: Fragment::Internal {
							text: Arc::from("_context"),
						},
						name: Fragment::Internal {
							text: Arc::from("_context"),
						},
					},
					name,
				};
				Ok(Expression::Column(ColumnExpression(column)))
			}
			Ast::If(if_ast) => {
				let condition = Box::new(Self::compile(BumpBox::into_inner(if_ast.condition))?);

				let then_expr = Box::new(Self::compile_block_as_expr(if_ast.then_block)?);

				let mut else_ifs = Vec::new();
				for else_if in if_ast.else_ifs {
					let else_if_condition =
						Box::new(Self::compile(BumpBox::into_inner(else_if.condition))?);
					let else_if_then = Box::new(Self::compile_block_as_expr(else_if.then_block)?);
					else_ifs.push(ElseIfExpression {
						condition: else_if_condition,
						then_expr: else_if_then,
						fragment: else_if.token.fragment.to_owned(),
					});
				}

				let else_expr = if let Some(else_block) = if_ast.else_block {
					Some(Box::new(Self::compile_block_as_expr(else_block)?))
				} else {
					None
				};

				Ok(Expression::If(IfExpression {
					condition,
					then_expr,
					else_ifs,
					else_expr,
					fragment: if_ast.token.fragment.to_owned(),
				}))
			}
			Ast::Map(map) => {
				let mut expressions = Vec::with_capacity(map.nodes.len());
				for node in map.nodes {
					expressions.push(Self::compile(node)?);
				}

				Ok(Expression::Map(MapExpression {
					expressions,
					fragment: map.token.fragment.to_owned(),
				}))
			}
			Ast::Extend(extend) => {
				let mut expressions = Vec::with_capacity(extend.nodes.len());
				for node in extend.nodes {
					expressions.push(Self::compile(node)?);
				}

				Ok(Expression::Extend(ExtendExpression {
					expressions,
					fragment: extend.token.fragment.to_owned(),
				}))
			}
			Ast::List(list) => {
				let mut expressions = Vec::with_capacity(list.nodes.len());
				for ast in list.nodes {
					expressions.push(Self::compile(ast)?);
				}
				Ok(Expression::List(ListExpression {
					expressions,
					fragment: list.token.fragment.to_owned(),
				}))
			}
			Ast::Inline(inline) => {
				let fragment = inline.token.fragment.to_owned();
				let mut fields: Vec<(Fragment, Expression)> =
					Vec::with_capacity(inline.keyed_values.len());
				for kv in inline.keyed_values {
					let name = kv.key.token.fragment.to_owned();
					if fields.iter().any(|(earlier, _)| earlier.text() == name.text()) {
						let text = name.text().to_string();
						return err!(duplicate_field(name, &text));
					}
					let expr = Self::compile(BumpBox::into_inner(kv.value))?;
					fields.push((name, expr));
				}
				Ok(Expression::Record(RecordExpression {
					fields,
					fragment,
				}))
			}
			Ast::Match(match_ast) => Self::compile_match(match_ast),
			Ast::Identity(ident) => Ok(Expression::Variable(VariableExpression {
				fragment: ident.token.fragment.to_owned(),
			})),
			Ast::From(AstFrom::Variable {
				variable,
				..
			}) => Ok(Expression::Variable(VariableExpression {
				fragment: variable.token.fragment.to_owned(),
			})),
			Ast::Nop => Err(AstError::UnexpectedEof.into()),
			ast => {
				let node_type = format!("{:?}", ast).split('(').next().unwrap_or("Unknown").to_string();
				Err(AstError::UnsupportedAstNode {
					node_type,
					fragment: ast.token().fragment.to_owned(),
				}
				.into())
			}
		}
	}
}
