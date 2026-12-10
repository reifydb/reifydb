// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::{
	expression::{
		binary::{
			AddExpression, AndExpression, DivExpression, EqExpression, GreaterThanExpression,
			MulExpression, OrExpression,
		},
		compound::{ElseIfExpression, IfExpression, PrefixExpression, PrefixOperator},
		constant::ConstantExpression,
		reference::{CallExpression, ColumnExpression, IdentExpression},
	},
	interface::identifier::{ColumnIdentifier, ColumnObject},
};
use reifydb_value::fragment::Fragment;

use super::*;

fn frag(s: &str) -> Fragment {
	Fragment::internal(s)
}

fn num(n: &str) -> Expression {
	Expression::Constant(ConstantExpression::Number {
		fragment: frag(n),
	})
}

fn bool(s: &str) -> Expression {
	Expression::Constant(ConstantExpression::Bool {
		fragment: frag(s),
	})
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

fn add(l: Expression, r: Expression) -> Expression {
	Expression::Add(AddExpression {
		left: Box::new(l),
		right: Box::new(r),
		fragment: frag("+"),
	})
}

fn mul(l: Expression, r: Expression) -> Expression {
	Expression::Mul(MulExpression {
		left: Box::new(l),
		right: Box::new(r),
		fragment: frag("*"),
	})
}

fn gt(l: Expression, r: Expression) -> Expression {
	Expression::GreaterThan(GreaterThanExpression {
		left: Box::new(l),
		right: Box::new(r),
		fragment: frag(">"),
	})
}

fn eq(l: Expression, r: Expression) -> Expression {
	Expression::Equal(EqExpression {
		left: Box::new(l),
		right: Box::new(r),
		fragment: frag("=="),
	})
}

fn and(l: Expression, r: Expression) -> Expression {
	Expression::And(AndExpression {
		left: Box::new(l),
		right: Box::new(r),
		fragment: frag("and"),
	})
}

fn or(l: Expression, r: Expression) -> Expression {
	Expression::Or(OrExpression {
		left: Box::new(l),
		right: Box::new(r),
		fragment: frag("or"),
	})
}

fn not(e: Expression) -> Expression {
	Expression::Prefix(PrefixExpression {
		operator: PrefixOperator::Not(frag("not")),
		expression: Box::new(e),
		fragment: frag("not"),
	})
}

fn neg(e: Expression) -> Expression {
	Expression::Prefix(PrefixExpression {
		operator: PrefixOperator::Minus(frag("-")),
		expression: Box::new(e),
		fragment: frag("-"),
	})
}

fn assert_constant_number(expr: &Expression, expected: &str) {
	match expr {
		Expression::Constant(ConstantExpression::Number {
			fragment,
		}) => assert_eq!(fragment.text(), expected),
		other => panic!("expected Constant(Number {:?}), got {:?}", expected, other),
	}
}

fn assert_constant_bool(expr: &Expression, expected: bool) {
	match expr {
		Expression::Constant(ConstantExpression::Bool {
			fragment,
		}) => assert_eq!(
			fragment.text(),
			if expected {
				"true"
			} else {
				"false"
			}
		),
		other => panic!("expected Constant(Bool {}), got {:?}", expected, other),
	}
}

#[test]
fn folds_int_addition() {
	let mut e = add(num("1"), num("2"));
	fold(&mut e);
	assert_constant_number(&e, "3");
}

#[test]
fn folds_nested_int_arith() {
	let mut e = add(num("1"), mul(num("2"), num("3")));
	fold(&mut e);
	assert_constant_number(&e, "7");
}

#[test]
fn partial_fold_with_column() {
	let mut e = add(add(num("1"), num("2")), col("x"));
	fold(&mut e);
	match &e {
		Expression::Add(a) => {
			assert_constant_number(&a.left, "3");
			assert!(matches!(&*a.right, Expression::Column(_)));
		}
		other => panic!("expected Add, got {:?}", other),
	}
}

#[test]
fn folds_comparison_int() {
	let mut e = gt(num("5"), num("3"));
	fold(&mut e);
	assert_constant_bool(&e, true);
}

#[test]
fn folds_comparison_eq_bool() {
	let mut e = eq(bool("true"), bool("true"));
	fold(&mut e);
	assert_constant_bool(&e, true);
}

#[test]
fn folds_logic_and_both_known() {
	let mut e = and(bool("true"), bool("false"));
	fold(&mut e);
	assert_constant_bool(&e, false);
}

#[test]
fn true_and_an_untyped_column_is_not_folded() {
	let mut e = and(bool("true"), col("x"));
	fold(&mut e);
	assert!(matches!(e, Expression::And(_)));
}

#[test]
fn false_and_an_untyped_column_is_not_folded() {
	let mut e = and(bool("false"), col("x"));
	fold(&mut e);
	assert!(matches!(e, Expression::And(_)));
}

#[test]
fn false_or_an_untyped_column_is_not_folded() {
	let mut e = or(bool("false"), col("x"));
	fold(&mut e);
	assert!(matches!(e, Expression::Or(_)));
}

#[test]
fn true_or_an_untyped_column_is_not_folded() {
	let mut e = or(bool("true"), col("x"));
	fold(&mut e);
	assert!(matches!(e, Expression::Or(_)));
}

#[test]
fn true_and_a_compare_folds_to_the_compare() {
	for mut e in [and(bool("true"), gt(col("x"), num("1"))), and(gt(col("x"), num("1")), bool("true"))] {
		fold(&mut e);
		assert!(matches!(e, Expression::GreaterThan(_)), "{e:?}");
	}
}

#[test]
fn false_or_a_compare_folds_to_the_compare() {
	for mut e in [or(bool("false"), gt(col("x"), num("1"))), or(gt(col("x"), num("1")), bool("false"))] {
		fold(&mut e);
		assert!(matches!(e, Expression::GreaterThan(_)), "{e:?}");
	}
}

#[test]
fn folds_not_true_to_false() {
	let mut e = not(bool("true"));
	fold(&mut e);
	assert_constant_bool(&e, false);
}

#[test]
fn folds_negation_of_int() {
	let mut e = neg(num("5"));
	fold(&mut e);
	assert_constant_number(&e, "-5");
}

#[test]
fn dead_branch_if_true_takes_then() {
	let mut e = Expression::If(IfExpression {
		condition: Box::new(bool("true")),
		then_expr: Box::new(col("x")),
		else_ifs: vec![],
		else_expr: Some(Box::new(col("y"))),
		fragment: frag("if"),
	});
	fold(&mut e);
	match &e {
		Expression::Column(c) => assert_eq!(c.0.name.text(), "x"),
		other => panic!("expected col(x), got {:?}", other),
	}
}

#[test]
fn dead_branch_if_false_else_if_true_takes_elif_then() {
	let mut e = Expression::If(IfExpression {
		condition: Box::new(bool("false")),
		then_expr: Box::new(col("x")),
		else_ifs: vec![ElseIfExpression {
			condition: Box::new(bool("true")),
			then_expr: Box::new(col("y")),
			fragment: frag("else if"),
		}],
		else_expr: Some(Box::new(col("z"))),
		fragment: frag("if"),
	});
	fold(&mut e);
	match &e {
		Expression::Column(c) => assert_eq!(c.0.name.text(), "y"),
		other => panic!("expected col(y), got {:?}", other),
	}
}

#[test]
fn an_if_false_without_else_and_a_value_arm_is_not_folded() {
	// Folding to an untypeable none would drop the arm's type that the evaluator gives the unfolded if.
	let mut e = Expression::If(IfExpression {
		condition: Box::new(bool("false")),
		then_expr: Box::new(col("x")),
		else_ifs: vec![],
		else_expr: None,
		fragment: frag("if"),
	});
	fold(&mut e);
	assert!(matches!(e, Expression::If(_)));
}

#[test]
fn an_if_false_without_else_and_a_none_arm_folds_to_none() {
	// A none arm carries no type to lose, so the fold must still collapse it.
	let mut e = Expression::If(IfExpression {
		condition: Box::new(bool("false")),
		then_expr: Box::new(Expression::Constant(ConstantExpression::None {
			fragment: frag("none"),
		})),
		else_ifs: vec![],
		else_expr: None,
		fragment: frag("if"),
	});
	fold(&mut e);
	assert!(matches!(e, Expression::Constant(ConstantExpression::None { .. })));
}

#[test]
fn if_with_non_constant_condition_unchanged() {
	let mut e = Expression::If(IfExpression {
		condition: Box::new(col("c")),
		then_expr: Box::new(col("x")),
		else_ifs: vec![],
		else_expr: Some(Box::new(col("y"))),
		fragment: frag("if"),
	});
	fold(&mut e);
	assert!(matches!(e, Expression::If(_)));
}

#[test]
fn does_not_fold_when_column_present() {
	let mut e = add(col("x"), num("1"));
	fold(&mut e);
	assert!(matches!(e, Expression::Add(_)));
}

#[test]
fn does_not_fold_through_call() {
	let mut e = Expression::Call(CallExpression {
		func: IdentExpression(frag("len")),
		args: vec![num("1"), num("2")],
		fragment: frag("len()"),
		full_fragment: frag("len()"),
	});
	fold(&mut e);
	assert!(matches!(e, Expression::Call(_)));
}

#[test]
fn does_not_fold_div_by_zero() {
	let mut e = Expression::Div(DivExpression {
		left: Box::new(num("10")),
		right: Box::new(num("0")),
		fragment: frag("/"),
	});
	fold(&mut e);
	assert!(matches!(e, Expression::Div(_)));
}

fn none_lit() -> Expression {
	Expression::Constant(ConstantExpression::None {
		fragment: frag("none"),
	})
}

fn if_expr(condition: Expression, then_expr: Expression, else_expr: Option<Expression>) -> Expression {
	Expression::If(IfExpression {
		condition: Box::new(condition),
		then_expr: Box::new(then_expr),
		else_ifs: vec![],
		else_expr: else_expr.map(Box::new),
		fragment: frag("if"),
	})
}

#[test]
fn a_taken_none_arm_beside_a_value_arm_is_not_folded() {
	// Folding to the none would drop the value arm's type that the unfolded if carries.
	let mut e = if_expr(bool("true"), none_lit(), Some(num("1")));
	fold(&mut e);
	assert!(matches!(e, Expression::If(_)), "{e:?}");
}

#[test]
fn a_taken_value_arm_beside_a_none_arm_is_not_folded() {
	// Folding to the value would drop the optional flag the none arm gives the unfolded if.
	let mut e = if_expr(bool("true"), num("1"), Some(none_lit()));
	fold(&mut e);
	assert!(matches!(e, Expression::If(_)), "{e:?}");
}

#[test]
fn a_taken_value_arm_without_else_is_not_folded() {
	// A missing else is a none arm, so folding to the value would drop the result's optional flag.
	let mut e = if_expr(bool("true"), num("1"), None);
	fold(&mut e);
	assert!(matches!(e, Expression::If(_)), "{e:?}");
}

#[test]
fn an_if_with_value_arms_only_still_folds_to_the_taken_arm() {
	// With no none arm the type cannot change, so dead-branch pruning must keep working.
	let mut e = if_expr(bool("false"), num("1"), Some(num("2")));
	fold(&mut e);
	assert_constant_number(&e, "2");
}
