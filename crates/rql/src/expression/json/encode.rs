// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::{
	expression::{
		Expression,
		compound::PrefixOperator,
		constant::{AccessObjectExpression, ConstantExpression},
		reference::{ColumnExpression, ParameterExpression},
	},
	interface::identifier::ColumnObject,
};

use crate::expression::json::{
	JsonElseIf, JsonExpression,
	types::{cast_type_name, type_name},
};

fn extract_object(cp: &ColumnObject) -> (String, String) {
	match cp {
		ColumnObject::Qualified {
			namespace,
			name,
		} => (namespace.text().to_string(), name.text().to_string()),
		ColumnObject::Alias(alias) => ("_alias".to_string(), alias.text().to_string()),
	}
}

impl From<&Expression> for JsonExpression {
	fn from(expr: &Expression) -> Self {
		match expr {
			Expression::Constant(constant) => match constant {
				ConstantExpression::None {
					..
				} => JsonExpression::None,
				ConstantExpression::Bool {
					fragment,
				} => JsonExpression::Bool {
					value: fragment.text().to_string(),
				},
				ConstantExpression::Number {
					fragment,
				} => JsonExpression::Number {
					value: fragment.text().to_string(),
				},
				ConstantExpression::Text {
					fragment,
				} => JsonExpression::Text {
					value: fragment.text().to_string(),
				},
				ConstantExpression::Temporal {
					fragment,
				} => JsonExpression::Temporal {
					value: fragment.text().to_string(),
				},
				ConstantExpression::Duration {
					fragment,
				} => JsonExpression::Duration {
					value: fragment.text().to_string(),
				},
			},

			Expression::Column(ColumnExpression(col)) => {
				let (namespace, object) = extract_object(&col.object);
				JsonExpression::Column {
					namespace,
					object,
					name: col.name.text().to_string(),
				}
			}
			Expression::AccessSource(AccessObjectExpression {
				column,
			}) => {
				let (namespace, object) = extract_object(&column.object);
				JsonExpression::AccessSource {
					namespace,
					object,
					name: column.name.text().to_string(),
				}
			}
			Expression::Variable(var) => JsonExpression::Variable {
				name: var.name().to_string(),
			},
			Expression::Parameter(param) => match param {
				ParameterExpression::Ordinal {
					fragment,
				} => JsonExpression::ParameterOrdinal {
					ordinal: fragment.text()[1..].to_string(),
				},
				ParameterExpression::Named {
					fragment,
				} => JsonExpression::ParameterNamed {
					name: fragment.text()[1..].to_string(),
				},
			},

			Expression::GreaterThan(e) => JsonExpression::GreaterThan {
				left: Box::new((&*e.left).into()),
				right: Box::new((&*e.right).into()),
			},
			Expression::GreaterThanEqual(e) => JsonExpression::GreaterThanEqual {
				left: Box::new((&*e.left).into()),
				right: Box::new((&*e.right).into()),
			},
			Expression::LessThan(e) => JsonExpression::LessThan {
				left: Box::new((&*e.left).into()),
				right: Box::new((&*e.right).into()),
			},
			Expression::LessThanEqual(e) => JsonExpression::LessThanEqual {
				left: Box::new((&*e.left).into()),
				right: Box::new((&*e.right).into()),
			},
			Expression::Equal(e) => JsonExpression::Equal {
				left: Box::new((&*e.left).into()),
				right: Box::new((&*e.right).into()),
			},
			Expression::NotEqual(e) => JsonExpression::NotEqual {
				left: Box::new((&*e.left).into()),
				right: Box::new((&*e.right).into()),
			},

			Expression::And(e) => JsonExpression::And {
				left: Box::new((&*e.left).into()),
				right: Box::new((&*e.right).into()),
			},
			Expression::Or(e) => JsonExpression::Or {
				left: Box::new((&*e.left).into()),
				right: Box::new((&*e.right).into()),
			},
			Expression::Xor(e) => JsonExpression::Xor {
				left: Box::new((&*e.left).into()),
				right: Box::new((&*e.right).into()),
			},

			Expression::Add(e) => JsonExpression::Add {
				left: Box::new((&*e.left).into()),
				right: Box::new((&*e.right).into()),
			},
			Expression::Sub(e) => JsonExpression::Sub {
				left: Box::new((&*e.left).into()),
				right: Box::new((&*e.right).into()),
			},
			Expression::Mul(e) => JsonExpression::Mul {
				left: Box::new((&*e.left).into()),
				right: Box::new((&*e.right).into()),
			},
			Expression::Div(e) => JsonExpression::Div {
				left: Box::new((&*e.left).into()),
				right: Box::new((&*e.right).into()),
			},
			Expression::Rem(e) => JsonExpression::Rem {
				left: Box::new((&*e.left).into()),
				right: Box::new((&*e.right).into()),
			},

			Expression::Alias(e) => JsonExpression::Alias {
				alias: e.alias.name().to_string(),
				expression: Box::new((&*e.expression).into()),
			},
			Expression::Cast(e) => JsonExpression::Cast {
				expression: Box::new((&*e.expression).into()),
				to: cast_type_name(&e.to),
			},
			Expression::Call(e) => JsonExpression::Call {
				function: e.func.name().to_string(),
				args: e.args.iter().map(|a| a.into()).collect(),
			},
			Expression::Tuple(e) => JsonExpression::Tuple {
				expressions: e.expressions.iter().map(|a| a.into()).collect(),
			},
			Expression::List(e) => JsonExpression::List {
				expressions: e.expressions.iter().map(|a| a.into()).collect(),
			},
			Expression::Record(e) => JsonExpression::Record {
				fields: e.fields.iter().map(|(name, a)| (name.text().to_string(), a.into())).collect(),
			},
			Expression::Prefix(e) => {
				let operator = match &e.operator {
					PrefixOperator::Minus(_) => "-",
					PrefixOperator::Plus(_) => "+",
					PrefixOperator::Not(_) => "not",
				};
				JsonExpression::Prefix {
					operator: operator.to_string(),
					expression: Box::new((&*e.expression).into()),
				}
			}
			Expression::Between(e) => JsonExpression::Between {
				value: Box::new((&*e.value).into()),
				lower: Box::new((&*e.lower).into()),
				upper: Box::new((&*e.upper).into()),
			},
			Expression::In(e) => JsonExpression::In {
				value: Box::new((&*e.value).into()),
				list: Box::new((&*e.list).into()),
				negated: e.negated,
			},
			Expression::Contains(e) => JsonExpression::Contains {
				value: Box::new((&*e.value).into()),
				list: Box::new((&*e.list).into()),
			},
			Expression::If(e) => JsonExpression::If {
				condition: Box::new((&*e.condition).into()),
				then: Box::new((&*e.then_expr).into()),
				else_ifs: e
					.else_ifs
					.iter()
					.map(|ei| JsonElseIf {
						condition: Box::new((&*ei.condition).into()),
						then: Box::new((&*ei.then_expr).into()),
					})
					.collect(),
				else_expr: e.else_expr.as_ref().map(|ee| Box::new((&**ee).into())),
			},
			Expression::Map(e) => JsonExpression::Map {
				expressions: e.expressions.iter().map(|a| a.into()).collect(),
			},
			Expression::Extend(e) => JsonExpression::Extend {
				expressions: e.expressions.iter().map(|a| a.into()).collect(),
			},
			Expression::Type(e) => JsonExpression::Type {
				ty: type_name(&e.ty),
			},
			Expression::IsVariant(_) => JsonExpression::Type {
				ty: "IsVariant".to_string(),
			},
			Expression::FieldAccess(e) => JsonExpression::FieldAccess {
				object: Box::new((&*e.object).into()),
				field: e.field.text().to_string(),
			},
		}
	}
}
