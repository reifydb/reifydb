// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::HashSet, sync::Arc};

use reifydb_value::{fragment::Fragment, value::value_type::ValueType};

use super::{canonical_name, column_refs, display_label};
use crate::{
	expression::{
		AliasExpression, Expression,
		binary::{
			AddExpression, AndExpression, BetweenExpression, ContainsExpression, EqExpression,
			GreaterThanExpression, InExpression, LessThanExpression, MulExpression, NotEqExpression,
			OrExpression, SubExpression, XorExpression,
		},
		compound::{
			ElseIfExpression, ExtendExpression, IfExpression, IsVariantExpression, ListExpression,
			MapExpression, PrefixExpression, PrefixOperator, TupleExpression,
		},
		constant::{AccessObjectExpression, CastExpression, ConstantExpression, TypeExpression},
		reference::{
			CallExpression, ColumnExpression, FieldAccessExpression, IdentExpression, ParameterExpression,
			VariableExpression,
		},
	},
	interface::identifier::{ColumnIdentifier, ColumnObject},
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

fn text(val: &str) -> Expression {
	Expression::Constant(ConstantExpression::Text {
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

fn sub(l: Expression, r: Expression) -> Expression {
	Expression::Sub(SubExpression {
		left: Box::new(l),
		right: Box::new(r),
		fragment: frag("-"),
	})
}

fn mul(l: Expression, r: Expression) -> Expression {
	Expression::Mul(MulExpression {
		left: Box::new(l),
		right: Box::new(r),
		fragment: frag("*"),
	})
}

fn and_e(l: Expression, r: Expression) -> Expression {
	Expression::And(AndExpression {
		left: Box::new(l),
		right: Box::new(r),
		fragment: frag("and"),
	})
}

fn or_e(l: Expression, r: Expression) -> Expression {
	Expression::Or(OrExpression {
		left: Box::new(l),
		right: Box::new(r),
		fragment: frag("or"),
	})
}

fn xor_e(l: Expression, r: Expression) -> Expression {
	Expression::Xor(XorExpression {
		left: Box::new(l),
		right: Box::new(r),
		fragment: frag("xor"),
	})
}

fn gt(l: Expression, r: Expression) -> Expression {
	Expression::GreaterThan(GreaterThanExpression {
		left: Box::new(l),
		right: Box::new(r),
		fragment: frag(">"),
	})
}

fn lt(l: Expression, r: Expression) -> Expression {
	Expression::LessThan(LessThanExpression {
		left: Box::new(l),
		right: Box::new(r),
		fragment: frag("<"),
	})
}

fn eq(l: Expression, r: Expression) -> Expression {
	Expression::Equal(EqExpression {
		left: Box::new(l),
		right: Box::new(r),
		fragment: frag("=="),
	})
}

fn neq(l: Expression, r: Expression) -> Expression {
	Expression::NotEqual(NotEqExpression {
		left: Box::new(l),
		right: Box::new(r),
		fragment: frag("!="),
	})
}

fn collect(expr: &Expression) -> HashSet<String> {
	column_refs(expr).into_iter().map(|c| c.name.text().to_string()).collect()
}

#[test]
fn canonical_column() {
	assert_eq!(canonical_name(&col("age")).text(), "age");
}

#[test]
fn canonical_constant_number() {
	assert_eq!(canonical_name(&num("42")).text(), "42");
}

#[test]
fn canonical_constant_text_keeps_quotes() {
	assert_eq!(canonical_name(&text("hello")).text(), "\"hello\"");
}

#[test]
fn canonical_constant_none() {
	let none = Expression::Constant(ConstantExpression::None {
		fragment: frag("none"),
	});
	assert_eq!(canonical_name(&none).text(), "none");
}

#[test]
fn canonical_add() {
	assert_eq!(canonical_name(&add(col("a"), col("b"))).text(), "a + b");
}

#[test]
fn canonical_sub() {
	assert_eq!(canonical_name(&sub(col("a"), col("b"))).text(), "a - b");
}

#[test]
fn canonical_and_lowercase_spaced() {
	assert_eq!(canonical_name(&and_e(col("a"), col("b"))).text(), "a and b");
}

#[test]
fn canonical_or_lowercase_spaced() {
	assert_eq!(canonical_name(&or_e(col("a"), col("b"))).text(), "a or b");
}

#[test]
fn canonical_xor_lowercase_spaced() {
	assert_eq!(canonical_name(&xor_e(col("a"), col("b"))).text(), "a xor b");
}

#[test]
fn canonical_comparison_operators() {
	assert_eq!(canonical_name(&gt(col("a"), num("0"))).text(), "a > 0");
	assert_eq!(canonical_name(&lt(col("a"), num("0"))).text(), "a < 0");
	assert_eq!(canonical_name(&eq(col("a"), num("0"))).text(), "a == 0");
	assert_eq!(canonical_name(&neq(col("a"), num("0"))).text(), "a != 0");
}

#[test]
fn canonical_precedence_no_parens_when_higher_child() {
	let e = add(col("a"), mul(col("b"), col("c")));
	assert_eq!(canonical_name(&e).text(), "a + b * c");
}

#[test]
fn canonical_precedence_parens_when_lower_child() {
	let e = mul(add(col("a"), col("b")), col("c"));
	assert_eq!(canonical_name(&e).text(), "(a + b) * c");
}

#[test]
fn canonical_precedence_chained_and_or() {
	let e = or_e(and_e(col("a"), col("b")), col("c"));
	assert_eq!(canonical_name(&e).text(), "a and b or c");
}

#[test]
fn canonical_precedence_or_inside_and() {
	let e = and_e(col("a"), or_e(col("b"), col("c")));
	assert_eq!(canonical_name(&e).text(), "a and (b or c)");
}

#[test]
fn canonical_between_symmetric() {
	let e = Expression::Between(BetweenExpression {
		value: Box::new(col("x")),
		lower: Box::new(num("1")),
		upper: Box::new(num("10")),
		fragment: frag("between"),
	});
	assert_eq!(canonical_name(&e).text(), "x between 1 and 10");
}

#[test]
fn canonical_in_and_not_in() {
	let in_e = Expression::In(InExpression {
		value: Box::new(col("status")),
		list: Box::new(Expression::List(ListExpression {
			expressions: vec![text("a"), text("b")],
			fragment: frag("[]"),
		})),
		negated: false,
		fragment: frag("in"),
	});
	assert_eq!(canonical_name(&in_e).text(), "status in [\"a\", \"b\"]");

	let not_in = Expression::In(InExpression {
		value: Box::new(col("status")),
		list: Box::new(Expression::List(ListExpression {
			expressions: vec![text("a")],
			fragment: frag("[]"),
		})),
		negated: true,
		fragment: frag("in"),
	});
	assert_eq!(canonical_name(&not_in).text(), "status not in [\"a\"]");
}

#[test]
fn canonical_contains() {
	let e = Expression::Contains(ContainsExpression {
		value: Box::new(col("tags")),
		list: Box::new(text("urgent")),
		fragment: frag("contains"),
	});
	assert_eq!(canonical_name(&e).text(), "tags contains \"urgent\"");
}

#[test]
fn canonical_cast_preserves_type() {
	let e = Expression::Cast(CastExpression {
		fragment: frag("cast"),
		expression: Box::new(col("y")),
		to: TypeExpression {
			fragment: frag("Int32"),
			ty: ValueType::Int32,
			optional: false,
			constraint: None,
		},
	});
	assert_eq!(canonical_name(&e).text(), "cast(y, Int32)");
}

#[test]
fn canonical_call_with_space_after_comma() {
	let e = Expression::Call(CallExpression {
		func: IdentExpression(frag("count")),
		args: vec![col("price"), col("qty")],
		fragment: frag("count()"),
		full_fragment: frag("count()"),
	});
	assert_eq!(canonical_name(&e).text(), "count(price, qty)");
}

#[test]
fn canonical_map_not_hardcoded() {
	let e = Expression::Map(MapExpression {
		expressions: vec![col("a"), col("b")],
		fragment: frag("{}"),
	});
	assert_eq!(canonical_name(&e).text(), "map(a, b)");
}

#[test]
fn canonical_extend_not_hardcoded() {
	let e = Expression::Extend(ExtendExpression {
		expressions: vec![col("x")],
		fragment: frag("{}"),
	});
	assert_eq!(canonical_name(&e).text(), "extend(x)");
}

#[test]
fn canonical_tuple() {
	let e = Expression::Tuple(TupleExpression {
		expressions: vec![col("a"), num("1")],
		fragment: frag("()"),
	});
	assert_eq!(canonical_name(&e).text(), "(a, 1)");
}

#[test]
fn canonical_list() {
	let e = Expression::List(ListExpression {
		expressions: vec![num("1"), num("2"), num("3")],
		fragment: frag("[]"),
	});
	assert_eq!(canonical_name(&e).text(), "[1, 2, 3]");
}

#[test]
fn canonical_parameter_ordinal() {
	let e = Expression::Parameter(ParameterExpression::Ordinal {
		fragment: frag("$1"),
	});
	assert_eq!(canonical_name(&e).text(), "$1");
}

#[test]
fn canonical_parameter_named() {
	let e = Expression::Parameter(ParameterExpression::Named {
		fragment: frag(":foo"),
	});
	assert_eq!(canonical_name(&e).text(), ":foo");
}

#[test]
fn canonical_variable_dollar() {
	let e = Expression::Variable(VariableExpression {
		fragment: frag("$x"),
	});
	assert_eq!(canonical_name(&e).text(), "$x");
}

#[test]
fn canonical_prefix_minus_no_space() {
	let e = Expression::Prefix(PrefixExpression {
		operator: PrefixOperator::Minus(frag("-")),
		expression: Box::new(col("x")),
		fragment: frag("-"),
	});
	assert_eq!(canonical_name(&e).text(), "-x");
}

#[test]
fn canonical_prefix_not_with_space() {
	let e = Expression::Prefix(PrefixExpression {
		operator: PrefixOperator::Not(frag("not")),
		expression: Box::new(col("x")),
		fragment: frag("not"),
	});
	assert_eq!(canonical_name(&e).text(), "not x");
}

#[test]
fn canonical_if_else_chain() {
	let e = Expression::If(IfExpression {
		condition: Box::new(col("c")),
		then_expr: Box::new(col("t")),
		else_ifs: vec![ElseIfExpression {
			condition: Box::new(col("c2")),
			then_expr: Box::new(col("t2")),
			fragment: frag("else if"),
		}],
		else_expr: Some(Box::new(col("e"))),
		fragment: frag("if"),
	});
	assert_eq!(canonical_name(&e).text(), "if c then t else if c2 then t2 else e");
}

#[test]
fn canonical_if_no_else() {
	let e = Expression::If(IfExpression {
		condition: Box::new(col("c")),
		then_expr: Box::new(col("t")),
		else_ifs: vec![],
		else_expr: None,
		fragment: frag("if"),
	});
	assert_eq!(canonical_name(&e).text(), "if c then t");
}

#[test]
fn canonical_alias_transparent() {
	let inner = add(col("a"), col("b"));
	let aliased = Expression::Alias(AliasExpression {
		alias: IdentExpression(frag("sum")),
		expression: Box::new(inner.clone()),
		fragment: frag("as"),
	});
	assert_eq!(canonical_name(&aliased).text(), canonical_name(&inner).text());
	assert_eq!(canonical_name(&aliased).text(), "a + b");
}

#[test]
fn canonical_access_source_flat_underscore() {
	let e = Expression::AccessSource(AccessObjectExpression {
		column: ColumnIdentifier {
			object: ColumnObject::Alias(frag("u")),
			name: frag("col"),
		},
	});
	assert_eq!(canonical_name(&e).text(), "u_col");
}

#[test]
fn canonical_access_source_qualified_uses_table_name() {
	let e = Expression::AccessSource(AccessObjectExpression {
		column: ColumnIdentifier {
			object: ColumnObject::Qualified {
				namespace: frag("ns"),
				name: frag("users"),
			},
			name: frag("id"),
		},
	});
	assert_eq!(canonical_name(&e).text(), "users_id");
}

#[test]
fn canonical_field_access_keeps_dot() {
	let e = Expression::FieldAccess(FieldAccessExpression {
		object: Box::new(col("record")),
		field: frag("name"),
		fragment: frag("."),
	});
	assert_eq!(canonical_name(&e).text(), "record.name");
}

#[test]
fn canonical_is_variant_without_namespace() {
	let e = Expression::IsVariant(IsVariantExpression {
		expression: Box::new(col("x")),
		sumtype_name: frag("Status"),
		variant_name: frag("Active"),
		tag: 0,
		fragment: frag("is"),
	});
	assert_eq!(canonical_name(&e).text(), "x is Status::Active");
}

#[test]
fn display_alias_visible() {
	let e = Expression::Alias(AliasExpression {
		alias: IdentExpression(frag("sum")),
		expression: Box::new(add(col("a"), col("b"))),
		fragment: frag("as"),
	});
	assert_eq!(display_label(&e).text(), "sum");
}

#[test]
fn display_column_returns_name() {
	assert_eq!(display_label(&col("age")).text(), "age");
}

#[test]
fn display_constant_text_with_quotes() {
	assert_eq!(display_label(&text("hello")).text(), "\"hello\"");
}

#[test]
fn display_constant_number_verbatim() {
	assert_eq!(display_label(&num("42")).text(), "42");
}

#[test]
fn display_compound_falls_back_to_canonical() {
	let e = add(text("Hello "), text("World"));
	assert_eq!(display_label(&e).text(), "\"Hello \" + \"World\"");
}

#[test]
fn display_access_source_flat() {
	let e = Expression::AccessSource(AccessObjectExpression {
		column: ColumnIdentifier {
			object: ColumnObject::Alias(frag("u")),
			name: frag("col"),
		},
	});
	assert_eq!(display_label(&e).text(), "u_col");
}

#[test]
fn display_variable_includes_dollar() {
	let e = Expression::Variable(VariableExpression {
		fragment: frag("$x"),
	});
	assert_eq!(display_label(&e).text(), "$x");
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

	let ty = Expression::Type(TypeExpression {
		fragment: frag("Int32"),
		ty: ValueType::Int32,
		optional: false,
		constraint: None,
	});
	assert!(collect(&ty).is_empty());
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
			expressions: vec![col("s1"), col("s2")],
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
