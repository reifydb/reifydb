// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_rql_expression::{
	AliasExpression, Expression,
	binary::{
		AddExpression, AndExpression, BetweenExpression, ContainsExpression, DivExpression, EqExpression,
		GreaterThanEqExpression, GreaterThanExpression, InExpression, LessThanEqExpression, LessThanExpression,
		MulExpression, NotEqExpression, OrExpression, RemExpression, SubExpression, XorExpression,
	},
	compound::{
		ElseIfExpression, ExtendExpression, IfExpression, ListExpression, ListItems, MapExpression,
		PrefixExpression, RecordExpression, TupleExpression,
	},
	constant::CastExpression,
	identifier::{ColumnIdentifier, ColumnObject},
	reference::{CallExpression, ColumnExpression, FieldAccessExpression},
};
use reifydb_value::fragment::Fragment;

use crate::{
	memory::Held,
	stack::{Callable, SymbolTable},
};

pub struct ExtractedUdf {
	pub callable: Callable,
	pub arg_expressions: Vec<Expression>,
	pub result_column: Fragment,
	pub name: String,
	pub fragment: Fragment,
	pub nested_calls: usize,
	_held: Held,
}

pub fn extract_udf_calls(
	expr: &Expression,
	symbols: &SymbolTable,
	counter: &mut usize,
) -> (Expression, Vec<ExtractedUdf>) {
	let mut extracted = Vec::new();
	let rewritten = rewrite_expr(expr, symbols, counter, &mut extracted);
	(rewritten, extracted)
}

fn rw_vec(exprs: &[Expression], s: &SymbolTable, c: &mut usize, x: &mut Vec<ExtractedUdf>) -> Vec<Expression> {
	exprs.iter().map(|e| rewrite_expr(e, s, c, x)).collect()
}

fn rewrite_expr(
	expr: &Expression,
	symbols: &SymbolTable,
	counter: &mut usize,
	extracted: &mut Vec<ExtractedUdf>,
) -> Expression {
	match expr {
		Expression::Call(call) => {
			let outer_calls = extracted.len();
			let rewritten_args = rw_vec(&call.args, symbols, counter, extracted);
			let function_name = call.func.0.text();

			if symbols.memory().check().is_ok()
				&& let Some(callable) = symbols.resolve_callable(function_name)
			{
				let captured =
					callable.captured.values().map(|shared| shared.variable().heap_size()).sum();
				let col_name = Fragment::internal(format!("__udf_{}", counter));
				*counter += 1;

				let nested_calls = extracted.len() - outer_calls;
				extracted.push(ExtractedUdf {
					callable,
					_held: symbols.memory().hold(captured),
					arg_expressions: rewritten_args,
					result_column: col_name.clone(),
					name: function_name.to_string(),
					fragment: call.func.0.clone(),
					nested_calls,
				});

				Expression::Column(ColumnExpression(ColumnIdentifier {
					object: ColumnObject::Alias(Fragment::internal("")),
					name: col_name,
				}))
			} else {
				Expression::Call(CallExpression {
					func: call.func.clone(),
					args: rewritten_args,
					fragment: call.fragment.clone(),
					full_fragment: call.full_fragment.clone(),
				})
			}
		}

		Expression::Add(e) => Expression::Add(AddExpression {
			left: Box::new(rewrite_expr(&e.left, symbols, counter, extracted)),
			right: Box::new(rewrite_expr(&e.right, symbols, counter, extracted)),
			fragment: e.fragment.clone(),
		}),
		Expression::Sub(e) => Expression::Sub(SubExpression {
			left: Box::new(rewrite_expr(&e.left, symbols, counter, extracted)),
			right: Box::new(rewrite_expr(&e.right, symbols, counter, extracted)),
			fragment: e.fragment.clone(),
		}),
		Expression::Mul(e) => Expression::Mul(MulExpression {
			left: Box::new(rewrite_expr(&e.left, symbols, counter, extracted)),
			right: Box::new(rewrite_expr(&e.right, symbols, counter, extracted)),
			fragment: e.fragment.clone(),
		}),
		Expression::Div(e) => Expression::Div(DivExpression {
			left: Box::new(rewrite_expr(&e.left, symbols, counter, extracted)),
			right: Box::new(rewrite_expr(&e.right, symbols, counter, extracted)),
			fragment: e.fragment.clone(),
		}),
		Expression::Rem(e) => Expression::Rem(RemExpression {
			left: Box::new(rewrite_expr(&e.left, symbols, counter, extracted)),
			right: Box::new(rewrite_expr(&e.right, symbols, counter, extracted)),
			fragment: e.fragment.clone(),
		}),
		Expression::GreaterThan(e) => Expression::GreaterThan(GreaterThanExpression {
			left: Box::new(rewrite_expr(&e.left, symbols, counter, extracted)),
			right: Box::new(rewrite_expr(&e.right, symbols, counter, extracted)),
			fragment: e.fragment.clone(),
		}),
		Expression::GreaterThanEqual(e) => Expression::GreaterThanEqual(GreaterThanEqExpression {
			left: Box::new(rewrite_expr(&e.left, symbols, counter, extracted)),
			right: Box::new(rewrite_expr(&e.right, symbols, counter, extracted)),
			fragment: e.fragment.clone(),
		}),
		Expression::LessThan(e) => Expression::LessThan(LessThanExpression {
			left: Box::new(rewrite_expr(&e.left, symbols, counter, extracted)),
			right: Box::new(rewrite_expr(&e.right, symbols, counter, extracted)),
			fragment: e.fragment.clone(),
		}),
		Expression::LessThanEqual(e) => Expression::LessThanEqual(LessThanEqExpression {
			left: Box::new(rewrite_expr(&e.left, symbols, counter, extracted)),
			right: Box::new(rewrite_expr(&e.right, symbols, counter, extracted)),
			fragment: e.fragment.clone(),
		}),
		Expression::Equal(e) => Expression::Equal(EqExpression {
			left: Box::new(rewrite_expr(&e.left, symbols, counter, extracted)),
			right: Box::new(rewrite_expr(&e.right, symbols, counter, extracted)),
			fragment: e.fragment.clone(),
		}),
		Expression::NotEqual(e) => Expression::NotEqual(NotEqExpression {
			left: Box::new(rewrite_expr(&e.left, symbols, counter, extracted)),
			right: Box::new(rewrite_expr(&e.right, symbols, counter, extracted)),
			fragment: e.fragment.clone(),
		}),
		Expression::And(e) => Expression::And(AndExpression {
			left: Box::new(rewrite_expr(&e.left, symbols, counter, extracted)),
			right: Box::new(rewrite_expr(&e.right, symbols, counter, extracted)),
			fragment: e.fragment.clone(),
		}),
		Expression::Or(e) => Expression::Or(OrExpression {
			left: Box::new(rewrite_expr(&e.left, symbols, counter, extracted)),
			right: Box::new(rewrite_expr(&e.right, symbols, counter, extracted)),
			fragment: e.fragment.clone(),
		}),
		Expression::Xor(e) => Expression::Xor(XorExpression {
			left: Box::new(rewrite_expr(&e.left, symbols, counter, extracted)),
			right: Box::new(rewrite_expr(&e.right, symbols, counter, extracted)),
			fragment: e.fragment.clone(),
		}),

		Expression::Between(e) => Expression::Between(BetweenExpression {
			value: Box::new(rewrite_expr(&e.value, symbols, counter, extracted)),
			lower: Box::new(rewrite_expr(&e.lower, symbols, counter, extracted)),
			upper: Box::new(rewrite_expr(&e.upper, symbols, counter, extracted)),
			fragment: e.fragment.clone(),
		}),
		Expression::In(e) => Expression::In(InExpression {
			value: Box::new(rewrite_expr(&e.value, symbols, counter, extracted)),
			list: Box::new(rewrite_expr(&e.list, symbols, counter, extracted)),
			negated: e.negated,
			fragment: e.fragment.clone(),
		}),
		Expression::Contains(e) => Expression::Contains(ContainsExpression {
			value: Box::new(rewrite_expr(&e.value, symbols, counter, extracted)),
			list: Box::new(rewrite_expr(&e.list, symbols, counter, extracted)),
			fragment: e.fragment.clone(),
		}),
		Expression::Cast(e) => Expression::Cast(CastExpression {
			expression: Box::new(rewrite_expr(&e.expression, symbols, counter, extracted)),
			to: e.to.clone(),
			fragment: e.fragment.clone(),
		}),
		Expression::Prefix(e) => Expression::Prefix(PrefixExpression {
			operator: e.operator.clone(),
			expression: Box::new(rewrite_expr(&e.expression, symbols, counter, extracted)),
			fragment: e.fragment.clone(),
		}),
		Expression::Alias(e) => Expression::Alias(AliasExpression {
			alias: e.alias.clone(),
			expression: Box::new(rewrite_expr(&e.expression, symbols, counter, extracted)),
			fragment: e.fragment.clone(),
		}),
		Expression::If(e) => Expression::If(IfExpression {
			condition: Box::new(rewrite_expr(&e.condition, symbols, counter, extracted)),
			then_expr: Box::new(rewrite_expr(&e.then_expr, symbols, counter, extracted)),
			else_ifs: e
				.else_ifs
				.iter()
				.map(|ei| ElseIfExpression {
					condition: Box::new(rewrite_expr(&ei.condition, symbols, counter, extracted)),
					then_expr: Box::new(rewrite_expr(&ei.then_expr, symbols, counter, extracted)),
					fragment: ei.fragment.clone(),
				})
				.collect(),
			else_expr: e.else_expr.as_ref().map(|b| Box::new(rewrite_expr(b, symbols, counter, extracted))),
			fragment: e.fragment.clone(),
		}),
		Expression::FieldAccess(e) => Expression::FieldAccess(FieldAccessExpression {
			object: Box::new(rewrite_expr(&e.object, symbols, counter, extracted)),
			field: e.field.clone(),
			fragment: e.fragment.clone(),
		}),

		Expression::Tuple(e) => Expression::Tuple(TupleExpression {
			expressions: rw_vec(&e.expressions, symbols, counter, extracted),
			fragment: e.fragment.clone(),
		}),
		Expression::List(e) => Expression::List(ListExpression {
			expressions: ListItems::Items(rw_vec(e.expressions.items(), symbols, counter, extracted)),
			fragment: e.fragment.clone(),
		}),
		Expression::Map(e) => Expression::Map(MapExpression {
			expressions: rw_vec(&e.expressions, symbols, counter, extracted),
			fragment: e.fragment.clone(),
		}),
		Expression::Extend(e) => Expression::Extend(ExtendExpression {
			expressions: rw_vec(&e.expressions, symbols, counter, extracted),
			fragment: e.fragment.clone(),
		}),
		Expression::Record(e) => Expression::Record(RecordExpression {
			fields: e
				.fields
				.iter()
				.map(|(name, expression)| {
					(name.clone(), rewrite_expr(expression, symbols, counter, extracted))
				})
				.collect(),
			fragment: e.fragment.clone(),
		}),

		Expression::LiftedLiteral(_) => {
			panic!("a lifted literal reached the evaluator before the copy step restored it")
		}
		Expression::Constant(_)
		| Expression::Column(_)
		| Expression::AccessSource(_)
		| Expression::Parameter(_)
		| Expression::Variable(_)
		| Expression::IsVariant(_) => expr.clone(),
	}
}
