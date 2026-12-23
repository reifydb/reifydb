// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::str::FromStr;

use reifydb_model::sort::SortKey;
use reifydb_rql_expression::Expression;
use reifydb_value::{fragment::Fragment, value::value_type::ValueType};

use crate::plan::system_columns::{Reference, system_column};

pub(crate) fn sort_references(keys: &[SortKey]) -> Vec<Reference> {
	keys.iter()
		.filter_map(|key| {
			system_column(key.column.text()).map(|column| Reference {
				column,
				fragment: key.column.clone(),
			})
		})
		.collect()
}

pub(crate) fn references<'a>(expressions: impl IntoIterator<Item = &'a Expression>) -> Vec<Reference> {
	let mut found = Vec::new();
	for expression in expressions {
		collect(expression, &mut found);
	}
	found
}

fn push(name: &Fragment, found: &mut Vec<Reference>) {
	if let Some(column) = system_column(name.text()) {
		found.push(Reference {
			column,
			fragment: name.clone(),
		});
	}
}

fn collect(expression: &Expression, found: &mut Vec<Reference>) {
	match expression {
		Expression::Column(column) => push(&column.0.name, found),
		Expression::AccessSource(access) => push(&access.column.name, found),
		Expression::Alias(alias) => collect(&alias.expression, found),
		Expression::Call(call) => {
			call.args.iter().filter(|arg| !names_a_type(arg)).for_each(|arg| collect(arg, found))
		}
		Expression::Cast(cast) => collect(&cast.expression, found),
		Expression::Prefix(prefix) => collect(&prefix.expression, found),
		Expression::Add(e) => both(&e.left, &e.right, found),
		Expression::Sub(e) => both(&e.left, &e.right, found),
		Expression::Mul(e) => both(&e.left, &e.right, found),
		Expression::Div(e) => both(&e.left, &e.right, found),
		Expression::Rem(e) => both(&e.left, &e.right, found),
		Expression::GreaterThan(e) => both(&e.left, &e.right, found),
		Expression::GreaterThanEqual(e) => both(&e.left, &e.right, found),
		Expression::LessThan(e) => both(&e.left, &e.right, found),
		Expression::LessThanEqual(e) => both(&e.left, &e.right, found),
		Expression::Equal(e) => both(&e.left, &e.right, found),
		Expression::NotEqual(e) => both(&e.left, &e.right, found),
		Expression::And(e) => both(&e.left, &e.right, found),
		Expression::Or(e) => both(&e.left, &e.right, found),
		Expression::Xor(e) => both(&e.left, &e.right, found),
		Expression::Between(between) => {
			collect(&between.value, found);
			both(&between.lower, &between.upper, found);
		}
		Expression::In(e) => both(&e.value, &e.list, found),
		Expression::Contains(e) => both(&e.value, &e.list, found),
		Expression::If(e) => {
			both(&e.condition, &e.then_expr, found);
			for else_if in &e.else_ifs {
				both(&else_if.condition, &else_if.then_expr, found);
			}
			if let Some(else_expr) = &e.else_expr {
				collect(else_expr, found);
			}
		}
		Expression::Tuple(e) => e.expressions.iter().for_each(|inner| collect(inner, found)),
		Expression::List(e) => e.expressions.items().iter().for_each(|inner| collect(inner, found)),
		Expression::Map(e) => e.expressions.iter().for_each(|inner| collect(inner, found)),
		Expression::Extend(e) => e.expressions.iter().for_each(|inner| collect(inner, found)),
		Expression::Record(e) => e.fields.iter().for_each(|(_, inner)| collect(inner, found)),
		Expression::IsVariant(e) => collect(&e.expression, found),
		Expression::FieldAccess(e) => collect(&e.object, found),
		Expression::Constant(_)
		| Expression::LiftedLiteral(_)
		| Expression::Parameter(_)
		| Expression::Variable(_) => {}
	}
}

fn names_a_type(expression: &Expression) -> bool {
	matches!(expression, Expression::Column(column) if ValueType::from_str(column.0.name.text()).is_ok())
}

fn both(left: &Expression, right: &Expression, found: &mut Vec<Reference>) {
	collect(left, found);
	collect(right, found);
}
