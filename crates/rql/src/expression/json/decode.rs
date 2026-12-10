// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_core::{
	expression::{
		AliasExpression, Expression,
		binary::{
			AddExpression, AndExpression, BetweenExpression, ContainsExpression, DivExpression,
			EqExpression, GreaterThanEqExpression, GreaterThanExpression, InExpression,
			LessThanEqExpression, LessThanExpression, MulExpression, NotEqExpression, OrExpression,
			RemExpression, SubExpression, XorExpression,
		},
		compound::{
			ElseIfExpression, ExtendExpression, IfExpression, ListExpression, MapExpression,
			PrefixExpression, PrefixOperator, RecordExpression, TupleExpression,
		},
		constant::{AccessObjectExpression, CastExpression, ConstantExpression, TypeExpression},
		reference::{
			CallExpression, ColumnExpression, FieldAccessExpression, IdentExpression, ParameterExpression,
			VariableExpression,
		},
	},
	interface::identifier::{ColumnIdentifier, ColumnObject},
	internal,
};
use reifydb_value::{error::ValueError, fragment::Fragment};

use crate::expression::json::{
	JsonExpression,
	types::parse_cast_type,
};

fn joined_call_fragment(func: &IdentExpression, args: &[Expression]) -> Fragment {
	let args = args.iter().map(|arg| arg.full_fragment_owned().text().to_string()).collect::<Vec<_>>().join(",");
	Fragment::Internal {
		text: Arc::from(format!("{}({})", func.0.text(), args)),
	}
}

pub(crate) fn internal_fragment(text: &str) -> Fragment {
	Fragment::Internal {
		text: Arc::from(text),
	}
}

impl TryFrom<JsonExpression> for Expression {
	type Error = ValueError;

	fn try_from(json: JsonExpression) -> Result<Self, ValueError> {
		Ok(match json {
			JsonExpression::None => Expression::Constant(ConstantExpression::None {
				fragment: Fragment::None,
			}),
			JsonExpression::Bool {
				value,
			} => Expression::Constant(ConstantExpression::Bool {
				fragment: internal_fragment(&value),
			}),
			JsonExpression::Number {
				value,
			} => Expression::Constant(ConstantExpression::Number {
				fragment: internal_fragment(&value),
			}),
			JsonExpression::Text {
				value,
			} => Expression::Constant(ConstantExpression::Text {
				fragment: internal_fragment(&value),
			}),
			JsonExpression::Temporal {
				value,
			} => Expression::Constant(ConstantExpression::Temporal {
				fragment: internal_fragment(&value),
			}),
			JsonExpression::Duration {
				value,
			} => Expression::Constant(ConstantExpression::Duration {
				fragment: internal_fragment(&value),
			}),

			JsonExpression::Column {
				namespace,
				object,
				name,
			} => Expression::Column(ColumnExpression(ColumnIdentifier {
				object: ColumnObject::Qualified {
					namespace: internal_fragment(&namespace),
					name: internal_fragment(&object),
				},
				name: internal_fragment(&name),
			})),
			JsonExpression::AccessSource {
				namespace,
				object,
				name,
			} => Expression::AccessSource(AccessObjectExpression {
				column: ColumnIdentifier {
					object: ColumnObject::Qualified {
						namespace: internal_fragment(&namespace),
						name: internal_fragment(&object),
					},
					name: internal_fragment(&name),
				},
			}),
			JsonExpression::Variable {
				name,
			} => Expression::Variable(VariableExpression {
				fragment: internal_fragment(&format!("${}", name)),
			}),
			JsonExpression::ParameterOrdinal {
				ordinal,
			} => Expression::Parameter(ParameterExpression::Ordinal {
				fragment: internal_fragment(&format!("${}", ordinal)),
			}),
			JsonExpression::ParameterNamed {
				name,
			} => Expression::Parameter(ParameterExpression::Named {
				fragment: internal_fragment(&format!("${}", name)),
			}),

			JsonExpression::GreaterThan {
				left,
				right,
			} => Expression::GreaterThan(GreaterThanExpression {
				left: Box::new((*left).try_into()?),
				right: Box::new((*right).try_into()?),
				fragment: Fragment::None,
			}),
			JsonExpression::GreaterThanEqual {
				left,
				right,
			} => Expression::GreaterThanEqual(GreaterThanEqExpression {
				left: Box::new((*left).try_into()?),
				right: Box::new((*right).try_into()?),
				fragment: Fragment::None,
			}),
			JsonExpression::LessThan {
				left,
				right,
			} => Expression::LessThan(LessThanExpression {
				left: Box::new((*left).try_into()?),
				right: Box::new((*right).try_into()?),
				fragment: Fragment::None,
			}),
			JsonExpression::LessThanEqual {
				left,
				right,
			} => Expression::LessThanEqual(LessThanEqExpression {
				left: Box::new((*left).try_into()?),
				right: Box::new((*right).try_into()?),
				fragment: Fragment::None,
			}),
			JsonExpression::Equal {
				left,
				right,
			} => Expression::Equal(EqExpression {
				left: Box::new((*left).try_into()?),
				right: Box::new((*right).try_into()?),
				fragment: Fragment::None,
			}),
			JsonExpression::NotEqual {
				left,
				right,
			} => Expression::NotEqual(NotEqExpression {
				left: Box::new((*left).try_into()?),
				right: Box::new((*right).try_into()?),
				fragment: Fragment::None,
			}),

			JsonExpression::And {
				left,
				right,
			} => Expression::And(AndExpression {
				left: Box::new((*left).try_into()?),
				right: Box::new((*right).try_into()?),
				fragment: Fragment::None,
			}),
			JsonExpression::Or {
				left,
				right,
			} => Expression::Or(OrExpression {
				left: Box::new((*left).try_into()?),
				right: Box::new((*right).try_into()?),
				fragment: Fragment::None,
			}),
			JsonExpression::Xor {
				left,
				right,
			} => Expression::Xor(XorExpression {
				left: Box::new((*left).try_into()?),
				right: Box::new((*right).try_into()?),
				fragment: Fragment::None,
			}),

			JsonExpression::Add {
				left,
				right,
			} => Expression::Add(AddExpression {
				left: Box::new((*left).try_into()?),
				right: Box::new((*right).try_into()?),
				fragment: Fragment::None,
			}),
			JsonExpression::Sub {
				left,
				right,
			} => Expression::Sub(SubExpression {
				left: Box::new((*left).try_into()?),
				right: Box::new((*right).try_into()?),
				fragment: Fragment::None,
			}),
			JsonExpression::Mul {
				left,
				right,
			} => Expression::Mul(MulExpression {
				left: Box::new((*left).try_into()?),
				right: Box::new((*right).try_into()?),
				fragment: Fragment::None,
			}),
			JsonExpression::Div {
				left,
				right,
			} => Expression::Div(DivExpression {
				left: Box::new((*left).try_into()?),
				right: Box::new((*right).try_into()?),
				fragment: Fragment::None,
			}),
			JsonExpression::Rem {
				left,
				right,
			} => Expression::Rem(RemExpression {
				left: Box::new((*left).try_into()?),
				right: Box::new((*right).try_into()?),
				fragment: Fragment::None,
			}),

			JsonExpression::Alias {
				alias,
				expression,
			} => Expression::Alias(AliasExpression {
				alias: IdentExpression(internal_fragment(&alias)),
				expression: Box::new((*expression).try_into()?),
				fragment: Fragment::None,
			}),
			JsonExpression::Cast {
				expression,
				to,
			} => {
				let (ty, optional, constraint) = parse_cast_type(&to)?;
				Expression::Cast(CastExpression {
					expression: Box::new((*expression).try_into()?),
					to: TypeExpression {
						ty,
						fragment: internal_fragment(&to),
						optional,
						constraint,
					},
					fragment: Fragment::None,
				})
			}
			JsonExpression::Call {
				function,
				args,
			} => {
				let func = IdentExpression(internal_fragment(&function));
				let args = args
					.into_iter()
					.map(|a| a.try_into())
					.collect::<Result<Vec<_>, ValueError>>()?;
				let full_fragment = joined_call_fragment(&func, &args);
				Expression::Call(CallExpression {
					func,
					args,
					fragment: Fragment::None,
					full_fragment,
				})
			}
			JsonExpression::Tuple {
				expressions,
			} => Expression::Tuple(TupleExpression {
				expressions: expressions
					.into_iter()
					.map(|a| a.try_into())
					.collect::<Result<Vec<_>, ValueError>>()?,
				fragment: Fragment::None,
			}),
			JsonExpression::List {
				expressions,
			} => Expression::List(ListExpression {
				expressions: expressions
					.into_iter()
					.map(|a| a.try_into())
					.collect::<Result<Vec<_>, ValueError>>()?,
				fragment: Fragment::None,
			}),
			JsonExpression::Record {
				fields,
			} => Expression::Record(RecordExpression {
				fields: fields
					.into_iter()
					.map(|(name, a)| Ok((internal_fragment(&name), a.try_into()?)))
					.collect::<Result<Vec<_>, ValueError>>()?,
				fragment: Fragment::None,
			}),
			JsonExpression::Prefix {
				operator,
				expression,
			} => {
				let op = match operator.as_str() {
					"-" => PrefixOperator::Minus(Fragment::None),
					"+" => PrefixOperator::Plus(Fragment::None),
					"not" => PrefixOperator::Not(Fragment::None),
					_ => {
						return Err(ValueError(Box::new(internal!(
							"Unknown prefix operator: {}",
							operator
						))));
					}
				};
				Expression::Prefix(PrefixExpression {
					operator: op,
					expression: Box::new((*expression).try_into()?),
					fragment: Fragment::None,
				})
			}
			JsonExpression::Between {
				value,
				lower,
				upper,
			} => Expression::Between(BetweenExpression {
				value: Box::new((*value).try_into()?),
				lower: Box::new((*lower).try_into()?),
				upper: Box::new((*upper).try_into()?),
				fragment: Fragment::None,
			}),
			JsonExpression::In {
				value,
				list,
				negated,
			} => Expression::In(InExpression {
				value: Box::new((*value).try_into()?),
				list: Box::new((*list).try_into()?),
				negated,
				fragment: Fragment::None,
			}),
			JsonExpression::Contains {
				value,
				list,
			} => Expression::Contains(ContainsExpression {
				value: Box::new((*value).try_into()?),
				list: Box::new((*list).try_into()?),
				fragment: Fragment::None,
			}),
			JsonExpression::If {
				condition,
				then,
				else_ifs,
				else_expr,
			} => {
				let converted_else: Option<Box<Expression>> = match else_expr {
					Some(ee) => Some(Box::new((*ee).try_into()?)),
					None => None,
				};
				Expression::If(IfExpression {
					condition: Box::new((*condition).try_into()?),
					then_expr: Box::new((*then).try_into()?),
					else_ifs: else_ifs
						.into_iter()
						.map(|ei| {
							Ok(ElseIfExpression {
								condition: Box::new((*ei.condition).try_into()?),
								then_expr: Box::new((*ei.then).try_into()?),
								fragment: Fragment::None,
							})
						})
						.collect::<Result<Vec<_>, ValueError>>()?,
					else_expr: converted_else,
					fragment: Fragment::None,
				})
			}
			JsonExpression::Map {
				expressions,
			} => Expression::Map(MapExpression {
				expressions: expressions
					.into_iter()
					.map(|a| a.try_into())
					.collect::<Result<Vec<_>, ValueError>>()?,
				fragment: Fragment::None,
			}),
			JsonExpression::Extend {
				expressions,
			} => Expression::Extend(ExtendExpression {
				expressions: expressions
					.into_iter()
					.map(|a| a.try_into())
					.collect::<Result<Vec<_>, ValueError>>()?,
				fragment: Fragment::None,
			}),
			JsonExpression::Type {
				ty,
			} => {
				let (parsed_ty, optional, constraint) = parse_cast_type(&ty)?;
				Expression::Type(TypeExpression {
					ty: parsed_ty,
					fragment: internal_fragment(&ty),
					optional,
					constraint,
				})
			}
			JsonExpression::FieldAccess {
				object,
				field,
			} => Expression::FieldAccess(FieldAccessExpression {
				object: Box::new((*object).try_into()?),
				field: internal_fragment(&field),
				fragment: Fragment::None,
			}),
		})
	}
}
