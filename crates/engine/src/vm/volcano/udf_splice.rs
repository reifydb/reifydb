// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::expression::{
	AliasExpression, Expression,
	binary::{
		AddExpression, AndExpression, BetweenExpression, ContainsExpression, DivExpression, EqExpression,
		GreaterThanEqExpression, GreaterThanExpression, InExpression, LessThanEqExpression, LessThanExpression,
		MulExpression, NotEqExpression, OrExpression, RemExpression, SubExpression, XorExpression,
	},
	compound::{
		ElseIfExpression, ExtendExpression, IfExpression, ListExpression, MapExpression, PrefixExpression,
		RecordExpression, TupleExpression,
	},
	constant::CastExpression,
	reference::{CallExpression, FieldAccessExpression},
};

pub(crate) fn splice_columns(expr: &Expression, spliced: &[(String, Expression)]) -> Expression {
	match expr {
		Expression::Call(call) => Expression::Call(CallExpression {
			func: call.func.clone(),
			args: spliced_all(&call.args, spliced),
			fragment: call.fragment.clone(),
			full_fragment: call.full_fragment.clone(),
		}),

		Expression::Add(e) => Expression::Add(AddExpression {
			left: Box::new(splice_columns(&e.left, spliced)),
			right: Box::new(splice_columns(&e.right, spliced)),
			fragment: e.fragment.clone(),
		}),
		Expression::Sub(e) => Expression::Sub(SubExpression {
			left: Box::new(splice_columns(&e.left, spliced)),
			right: Box::new(splice_columns(&e.right, spliced)),
			fragment: e.fragment.clone(),
		}),
		Expression::Mul(e) => Expression::Mul(MulExpression {
			left: Box::new(splice_columns(&e.left, spliced)),
			right: Box::new(splice_columns(&e.right, spliced)),
			fragment: e.fragment.clone(),
		}),
		Expression::Div(e) => Expression::Div(DivExpression {
			left: Box::new(splice_columns(&e.left, spliced)),
			right: Box::new(splice_columns(&e.right, spliced)),
			fragment: e.fragment.clone(),
		}),
		Expression::Rem(e) => Expression::Rem(RemExpression {
			left: Box::new(splice_columns(&e.left, spliced)),
			right: Box::new(splice_columns(&e.right, spliced)),
			fragment: e.fragment.clone(),
		}),
		Expression::GreaterThan(e) => Expression::GreaterThan(GreaterThanExpression {
			left: Box::new(splice_columns(&e.left, spliced)),
			right: Box::new(splice_columns(&e.right, spliced)),
			fragment: e.fragment.clone(),
		}),
		Expression::GreaterThanEqual(e) => Expression::GreaterThanEqual(GreaterThanEqExpression {
			left: Box::new(splice_columns(&e.left, spliced)),
			right: Box::new(splice_columns(&e.right, spliced)),
			fragment: e.fragment.clone(),
		}),
		Expression::LessThan(e) => Expression::LessThan(LessThanExpression {
			left: Box::new(splice_columns(&e.left, spliced)),
			right: Box::new(splice_columns(&e.right, spliced)),
			fragment: e.fragment.clone(),
		}),
		Expression::LessThanEqual(e) => Expression::LessThanEqual(LessThanEqExpression {
			left: Box::new(splice_columns(&e.left, spliced)),
			right: Box::new(splice_columns(&e.right, spliced)),
			fragment: e.fragment.clone(),
		}),
		Expression::Equal(e) => Expression::Equal(EqExpression {
			left: Box::new(splice_columns(&e.left, spliced)),
			right: Box::new(splice_columns(&e.right, spliced)),
			fragment: e.fragment.clone(),
		}),
		Expression::NotEqual(e) => Expression::NotEqual(NotEqExpression {
			left: Box::new(splice_columns(&e.left, spliced)),
			right: Box::new(splice_columns(&e.right, spliced)),
			fragment: e.fragment.clone(),
		}),
		Expression::And(e) => Expression::And(AndExpression {
			left: Box::new(splice_columns(&e.left, spliced)),
			right: Box::new(splice_columns(&e.right, spliced)),
			fragment: e.fragment.clone(),
		}),
		Expression::Or(e) => Expression::Or(OrExpression {
			left: Box::new(splice_columns(&e.left, spliced)),
			right: Box::new(splice_columns(&e.right, spliced)),
			fragment: e.fragment.clone(),
		}),
		Expression::Xor(e) => Expression::Xor(XorExpression {
			left: Box::new(splice_columns(&e.left, spliced)),
			right: Box::new(splice_columns(&e.right, spliced)),
			fragment: e.fragment.clone(),
		}),

		Expression::Between(e) => Expression::Between(BetweenExpression {
			value: Box::new(splice_columns(&e.value, spliced)),
			lower: Box::new(splice_columns(&e.lower, spliced)),
			upper: Box::new(splice_columns(&e.upper, spliced)),
			fragment: e.fragment.clone(),
		}),
		Expression::In(e) => Expression::In(InExpression {
			value: Box::new(splice_columns(&e.value, spliced)),
			list: Box::new(splice_columns(&e.list, spliced)),
			negated: e.negated,
			fragment: e.fragment.clone(),
		}),
		Expression::Contains(e) => Expression::Contains(ContainsExpression {
			value: Box::new(splice_columns(&e.value, spliced)),
			list: Box::new(splice_columns(&e.list, spliced)),
			fragment: e.fragment.clone(),
		}),
		Expression::Cast(e) => Expression::Cast(CastExpression {
			expression: Box::new(splice_columns(&e.expression, spliced)),
			to: e.to.clone(),
			fragment: e.fragment.clone(),
		}),
		Expression::Prefix(e) => Expression::Prefix(PrefixExpression {
			operator: e.operator.clone(),
			expression: Box::new(splice_columns(&e.expression, spliced)),
			fragment: e.fragment.clone(),
		}),
		Expression::Alias(e) => Expression::Alias(AliasExpression {
			alias: e.alias.clone(),
			expression: Box::new(splice_columns(&e.expression, spliced)),
			fragment: e.fragment.clone(),
		}),
		Expression::If(e) => Expression::If(IfExpression {
			condition: Box::new(splice_columns(&e.condition, spliced)),
			then_expr: Box::new(splice_columns(&e.then_expr, spliced)),
			else_ifs: e
				.else_ifs
				.iter()
				.map(|ei| ElseIfExpression {
					condition: Box::new(splice_columns(&ei.condition, spliced)),
					then_expr: Box::new(splice_columns(&ei.then_expr, spliced)),
					fragment: ei.fragment.clone(),
				})
				.collect(),
			else_expr: e.else_expr.as_ref().map(|b| Box::new(splice_columns(b, spliced))),
			fragment: e.fragment.clone(),
		}),
		Expression::FieldAccess(e) => Expression::FieldAccess(FieldAccessExpression {
			object: Box::new(splice_columns(&e.object, spliced)),
			field: e.field.clone(),
			fragment: e.fragment.clone(),
		}),

		Expression::Tuple(e) => Expression::Tuple(TupleExpression {
			expressions: spliced_all(&e.expressions, spliced),
			fragment: e.fragment.clone(),
		}),
		Expression::List(e) => Expression::List(ListExpression {
			expressions: spliced_all(&e.expressions, spliced),
			fragment: e.fragment.clone(),
		}),
		Expression::Map(e) => Expression::Map(MapExpression {
			expressions: spliced_all(&e.expressions, spliced),
			fragment: e.fragment.clone(),
		}),
		Expression::Extend(e) => Expression::Extend(ExtendExpression {
			expressions: spliced_all(&e.expressions, spliced),
			fragment: e.fragment.clone(),
		}),
		Expression::Record(e) => Expression::Record(RecordExpression {
			fields: e
				.fields
				.iter()
				.map(|(name, expression)| (name.clone(), splice_columns(expression, spliced)))
				.collect(),
			fragment: e.fragment.clone(),
		}),

		Expression::Column(column) => {
			match spliced.iter().find(|(name, _)| name.as_str() == column.0.name.text()) {
				Some((_, expression)) => expression.clone(),
				None => expr.clone(),
			}
		}
		Expression::Constant(_)
		| Expression::AccessSource(_)
		| Expression::Parameter(_)
		| Expression::Variable(_)
		| Expression::Type(_)
		| Expression::IsVariant(_) => expr.clone(),
	}
}

fn spliced_all(exprs: &[Expression], spliced: &[(String, Expression)]) -> Vec<Expression> {
	exprs.iter().map(|expr| splice_columns(expr, spliced)).collect()
}
