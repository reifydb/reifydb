// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub(crate) mod infix;
pub(crate) mod matching;

pub mod join;
pub mod variant;

use reifydb_rql_syntax::{
	ast,
	ast::{
		ast::{
			Ast,
			query::{AstFrom, AstLiteral},
		},
		parse,
	},
};

use crate::convert_data_type_with_constraints;

pub fn parse_expression(rql: &str) -> Result<Vec<Expression>, ValueError> {
	let source: Arc<str> = Arc::from(rql);
	let statements = parse(&source)?;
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

use std::{collections::HashSet, sync::Arc};

use reifydb_rql_expression::{
	Expression,
	binary::BetweenExpression,
	compound::{
		ElseIfExpression, ExtendExpression, IfExpression, ListExpression, ListItems, MapExpression,
		PrefixExpression, PrefixOperator, RecordExpression, TupleExpression,
	},
	constant::{CastExpression, ConstantExpression, LiftedLiteralExpression, TypeExpression},
	identifier::{ColumnIdentifier, ColumnObject},
	reference::{CallExpression, ColumnExpression, IdentExpression, VariableExpression},
};
use reifydb_rql_syntax::diagnostic::AstError;
use reifydb_value::{
	err,
	error::{ValueError, diagnostic::query::duplicate_field},
	fragment::Fragment,
	value::{
		row_number::ROW_NUMBER_COLUMN_NAME,
		value_type::{name_length::TypeNameLength, size::TypeSize},
	},
};

pub struct ExpressionCompiler {}

fn literal_expression(literal: AstLiteral) -> Expression {
	let lifted = literal.lifted();
	let constant = match literal {
		AstLiteral::Bool(literal) => ConstantExpression::Bool {
			fragment: literal.fragment,
		},
		AstLiteral::Number(literal) => ConstantExpression::Number {
			fragment: literal.fragment,
		},
		AstLiteral::Temporal(literal) => ConstantExpression::Temporal {
			fragment: literal.fragment,
		},
		AstLiteral::Duration(literal) => ConstantExpression::Duration {
			fragment: literal.fragment,
		},
		AstLiteral::Text(literal) => ConstantExpression::Text {
			fragment: literal.fragment,
		},
		AstLiteral::None(literal) => ConstantExpression::None {
			fragment: literal.fragment,
		},
	};
	match lifted {
		None => Expression::Constant(constant),
		Some(index) => Expression::LiftedLiteral(LiftedLiteralExpression {
			index,
			negated: matches!(&constant, ConstantExpression::Number { fragment } if fragment.text().starts_with('-')),
			constant,
		}),
	}
}

pub(crate) fn script_value(expression: Expression) -> Expression {
	match expression {
		Expression::LiftedLiteral(_) => expression,
		other => other.keep_literals(),
	}
}

impl ExpressionCompiler {
	pub(crate) fn compile_projection(ast: Ast) -> Result<Expression, ValueError> {
		let expression = Self::compile(ast)?;
		Ok(match expression {
			Expression::Alias(_) => expression,
			unnamed => unnamed.keep_literals(),
		})
	}

	pub(crate) fn compile_script(ast: Ast) -> Result<Expression, ValueError> {
		Ok(script_value(Self::compile(ast)?))
	}

	pub fn compile(ast: Ast) -> Result<Expression, ValueError> {
		match ast {
			Ast::Literal(literal) => Ok(literal_expression(literal)),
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
					name: identifier.token.to_owned(),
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
					func: IdentExpression(Fragment::derived(&full_name, start)),
					args: arg_expressions,
					fragment: call.token.to_owned(),
					full_fragment: call.full_fragment.to_owned(),
				}))
			}
			Ast::Infix(ast) => Self::infix(ast),
			Ast::Between(between) => {
				let value = Self::compile(*between.value)?;
				let lower = Self::compile(*between.lower)?;
				let upper = Self::compile(*between.upper)?;

				Ok(Expression::Between(BetweenExpression {
					value: Box::new(value),
					lower: Box::new(lower),
					upper: Box::new(upper),
					fragment: between.token.to_owned(),
				}))
			}
			Ast::Tuple(tuple) => {
				let mut expressions = Vec::with_capacity(tuple.len());

				for ast in tuple.nodes {
					expressions.push(Self::compile(ast)?);
				}

				Ok(Expression::Tuple(TupleExpression {
					expressions,
					fragment: tuple.token.to_owned(),
				}))
			}
			Ast::Prefix(prefix) => {
				let (fragment, operator) = match prefix.operator {
					ast::ast::expression::AstPrefixOperator::Plus(token) => {
						(token.to_owned(), PrefixOperator::Plus(token.to_owned()))
					}
					ast::ast::expression::AstPrefixOperator::Negate(token) => {
						(token.to_owned(), PrefixOperator::Minus(token.to_owned()))
					}
					ast::ast::expression::AstPrefixOperator::Not(token) => {
						(token.to_owned(), PrefixOperator::Not(token.to_owned()))
					}
				};

				Ok(Expression::Prefix(PrefixExpression {
					operator,
					expression: Box::new(Self::compile(*prefix.node)?),
					fragment,
				}))
			}
			Ast::Cast(node) => {
				let target = convert_data_type_with_constraints(&node.ty)?;
				Ok(Expression::Cast(CastExpression {
					fragment: node.paren.to_owned(),
					expression: Box::new(Self::compile(*node.expression)?),
					to: TypeExpression {
						fragment: node.ty.name_fragment().to_owned(),
						ty: target.get_type(),
						optional: target.is_optional(),
						constraint: target.constraint().clone(),
					},
				}))
			}
			Ast::Variable(var) => Ok(Expression::Variable(VariableExpression {
				fragment: var.token.to_owned(),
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
				let token = node.token.to_owned();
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
				let condition = Box::new(Self::compile(*if_ast.condition)?);

				let then_expr = Box::new(Self::compile_block_as_expr(if_ast.then_block)?);

				let mut else_ifs = Vec::new();
				for else_if in if_ast.else_ifs {
					let else_if_condition = Box::new(Self::compile(*else_if.condition)?);
					let else_if_then = Box::new(Self::compile_block_as_expr(else_if.then_block)?);
					else_ifs.push(ElseIfExpression {
						condition: else_if_condition,
						then_expr: else_if_then,
						fragment: else_if.token.to_owned(),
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
					fragment: if_ast.token.to_owned(),
				}))
			}
			Ast::Map(map) => {
				let mut expressions = Vec::with_capacity(map.nodes.len());
				for node in map.nodes {
					expressions.push(Self::compile(node)?);
				}

				Ok(Expression::Map(MapExpression {
					expressions,
					fragment: map.token.to_owned(),
				}))
			}
			Ast::Extend(extend) => {
				let mut expressions = Vec::with_capacity(extend.nodes.len());
				for node in extend.nodes {
					expressions.push(Self::compile(node)?);
				}

				Ok(Expression::Extend(ExtendExpression {
					expressions,
					fragment: extend.token.to_owned(),
				}))
			}
			Ast::List(list) => {
				let mut expressions = Vec::with_capacity(list.nodes.len());
				for ast in list.nodes {
					expressions.push(Self::compile(ast)?);
				}
				Ok(Expression::List(ListExpression {
					expressions: ListItems::Items(expressions),
					fragment: list.token.to_owned(),
				}))
			}
			Ast::Inline(inline) => {
				let fragment = inline.token.to_owned();
				let mut fields: Vec<(Fragment, Expression)> =
					Vec::with_capacity(inline.keyed_values.len());
				let mut seen = HashSet::with_capacity(inline.keyed_values.len());
				for kv in inline.keyed_values {
					let name = kv.key.token.to_owned();
					TypeNameLength::check(name.text(), &name)?;
					if !seen.insert(name.clone()) {
						let text = name.text().to_string();
						return err!(duplicate_field(name, &text));
					}
					let expr = Self::compile(*kv.value)?;
					fields.push((name, expr));
				}
				TypeSize::of_fields(fields.iter().map(|(name, _)| name.text())).check(&fragment)?;
				Ok(Expression::Record(RecordExpression {
					fields,
					fragment,
				}))
			}
			Ast::Match(match_ast) => Self::compile_match(match_ast),
			Ast::Identity(ident) => Ok(Expression::Variable(VariableExpression {
				fragment: ident.token.to_owned(),
			})),
			Ast::From(AstFrom::Variable {
				variable,
				..
			}) => Ok(Expression::Variable(VariableExpression {
				fragment: variable.token.to_owned(),
			})),
			Ast::Nop => Err(AstError::UnexpectedEof.into()),
			ast => {
				let node_type = format!("{:?}", ast).split('(').next().unwrap_or("Unknown").to_string();
				Err(AstError::UnsupportedAstNode {
					node_type,
					fragment: ast.token().to_owned(),
				}
				.into())
			}
		}
	}
}
