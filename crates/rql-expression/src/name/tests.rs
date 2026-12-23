// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::HashSet, sync::Arc};

use reifydb_value::{fragment::Fragment, value::value_type::ValueType};

use super::column_refs;
use crate::{
	AliasExpression, Expression,
	binary::{AddExpression, BetweenExpression, InExpression},
	compound::{
		ElseIfExpression, IfExpression, IsVariantExpression, ListExpression, ListItems, PrefixExpression,
		PrefixOperator, TupleExpression,
	},
	constant::{AccessObjectExpression, CastExpression, ConstantExpression, TypeExpression},
	identifier::{ColumnIdentifier, ColumnObject},
	reference::{
		CallExpression, ColumnExpression, FieldAccessExpression, IdentExpression, ParameterExpression,
		VariableExpression,
	},
};

fn frag(text: &str) -> Fragment {
	Fragment::Internal {
		text: Arc::from(text),
	}
}

fn col(name: &str) -> Expression {
	Expression::Column(ColumnExpression(ColumnIdentifier {
		object: ColumnObject::Qualified {
			namespace: frag("ns"),
			name: frag("tbl"),
		},
		name: frag(name),
	}))
}

fn num(val: &str) -> Expression {
	Expression::Constant(ConstantExpression::Number {
		fragment: frag(val),
	})
}

fn add(l: Expression, r: Expression) -> Expression {
	Expression::Add(AddExpression {
		left: Box::new(l),
		right: Box::new(r),
		fragment: frag("+"),
	})
}

fn collect(expr: &Expression) -> HashSet<String> {
	column_refs(expr).into_iter().map(|c| c.name.text().to_string()).collect()
}

#[test]
fn column_collects_name() {
	let result = collect(&col("age"));
	assert_eq!(result, HashSet::from(["age".to_string()]));
}

#[test]
fn access_source_collects_name() {
	let expr = Expression::AccessSource(AccessObjectExpression {
		column: ColumnIdentifier {
			object: ColumnObject::Qualified {
				namespace: frag("ns"),
				name: frag("tbl"),
			},
			name: frag("salary"),
		},
	});
	let result = collect(&expr);
	assert_eq!(result, HashSet::from(["salary".to_string()]));
}

#[test]
fn leaf_nodes_produce_nothing() {
	assert!(collect(&num("42")).is_empty());

	let var = Expression::Variable(VariableExpression {
		fragment: frag("$x"),
	});
	assert!(collect(&var).is_empty());

	let param = Expression::Parameter(ParameterExpression::Ordinal {
		fragment: frag("$1"),
	});
	assert!(collect(&param).is_empty());
}

#[test]
fn binary_op_collects_from_both_sides() {
	let result = collect(&add(col("a"), col("b")));
	assert_eq!(result, HashSet::from(["a".to_string(), "b".to_string()]));
}

#[test]
fn alias_collects_from_inner() {
	let expr = Expression::Alias(AliasExpression {
		alias: IdentExpression(frag("my_alias")),
		expression: Box::new(col("x")),
		fragment: frag("as"),
	});
	let result = collect(&expr);
	assert_eq!(result, HashSet::from(["x".to_string()]));
}

#[test]
fn cast_collects_from_inner() {
	let expr = Expression::Cast(CastExpression {
		fragment: frag("cast"),
		expression: Box::new(col("y")),
		to: TypeExpression {
			fragment: frag("Int32"),
			ty: ValueType::Int32,
			optional: false,
			constraint: None,
		},
	});
	let result = collect(&expr);
	assert_eq!(result, HashSet::from(["y".to_string()]));
}

#[test]
fn prefix_collects_from_inner() {
	let expr = Expression::Prefix(PrefixExpression {
		operator: PrefixOperator::Minus(frag("-")),
		expression: Box::new(col("z")),
		fragment: frag("-"),
	});
	let result = collect(&expr);
	assert_eq!(result, HashSet::from(["z".to_string()]));
}

#[test]
fn tuple_collects_from_all_elements() {
	let expr = Expression::Tuple(TupleExpression {
		expressions: vec![col("a"), col("b"), num("1")],
		fragment: frag("()"),
	});
	let result = collect(&expr);
	assert_eq!(result, HashSet::from(["a".to_string(), "b".to_string()]));
}

#[test]
fn call_collects_from_args() {
	let expr = Expression::Call(CallExpression {
		func: IdentExpression(frag("sum")),
		args: vec![col("price"), col("qty")],
		fragment: frag("sum()"),
		full_fragment: frag("sum()"),
	});
	let result = collect(&expr);
	assert_eq!(result, HashSet::from(["price".to_string(), "qty".to_string()]));
}

#[test]
fn between_collects_from_value_lower_upper() {
	let expr = Expression::Between(BetweenExpression {
		value: Box::new(col("age")),
		lower: Box::new(col("min_age")),
		upper: Box::new(col("max_age")),
		fragment: frag("BETWEEN"),
	});
	let result = collect(&expr);
	assert_eq!(result, HashSet::from(["age".to_string(), "min_age".to_string(), "max_age".to_string()]));
}

#[test]
fn if_collects_from_all_branches() {
	let expr = Expression::If(IfExpression {
		condition: Box::new(col("cond")),
		then_expr: Box::new(col("then_col")),
		else_ifs: vec![ElseIfExpression {
			condition: Box::new(col("elif_cond")),
			then_expr: Box::new(col("elif_then")),
			fragment: frag("else if"),
		}],
		else_expr: Some(Box::new(col("else_col"))),
		fragment: frag("if"),
	});
	let result = collect(&expr);
	assert_eq!(
		result,
		HashSet::from([
			"cond".to_string(),
			"then_col".to_string(),
			"elif_cond".to_string(),
			"elif_then".to_string(),
			"else_col".to_string(),
		])
	);
}

#[test]
fn in_collects_from_value_and_list() {
	let expr = Expression::In(InExpression {
		value: Box::new(col("status")),
		list: Box::new(Expression::List(ListExpression {
			expressions: ListItems::Items(vec![col("s1"), col("s2")]),
			fragment: frag("[]"),
		})),
		negated: false,
		fragment: frag("IN"),
	});
	let result = collect(&expr);
	assert_eq!(result, HashSet::from(["status".to_string(), "s1".to_string(), "s2".to_string()]));
}

#[test]
fn is_variant_collects_its_subject() {
	let is_v = Expression::IsVariant(IsVariantExpression {
		expression: Box::new(col("my_col")),
		sumtype_name: frag("Status"),
		variant_name: frag("Active"),
		tag: 0,
		fragment: frag("IS"),
	});
	assert_eq!(collect(&is_v), HashSet::from(["my_col".to_string()]));
}

#[test]
fn field_access_collects_from_object() {
	let expr = Expression::FieldAccess(FieldAccessExpression {
		object: Box::new(col("record")),
		field: frag("name"),
		fragment: frag("."),
	});
	let result = collect(&expr);
	assert_eq!(result, HashSet::from(["record".to_string()]));
}

#[test]
fn nested_expression_deduplicates() {
	let expr = add(add(col("a"), col("a")), col("b"));
	let result = collect(&expr);
	assert_eq!(result, HashSet::from(["a".to_string(), "b".to_string()]));
}

#[test]
fn collect_all_column_names_across_expressions() {
	let exprs = vec![col("x"), col("y"), num("1"), col("x")];
	let result: HashSet<String> = exprs.iter().flat_map(collect).collect();
	assert_eq!(result, HashSet::from(["x".to_string(), "y".to_string()]));
}
