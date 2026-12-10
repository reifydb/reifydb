// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::{
	expression::{
		AliasExpression,
		binary::{
			AddExpression, AndExpression, BetweenExpression, DivExpression, EqExpression,
			GreaterThanEqExpression, GreaterThanExpression, InExpression, LessThanEqExpression,
			LessThanExpression, MulExpression, NotEqExpression, OrExpression, RemExpression, SubExpression,
			XorExpression,
		},
		compound::{
			ElseIfExpression, ExtendExpression, IfExpression, MapExpression, PrefixExpression,
			PrefixOperator, TupleExpression,
		},
		constant::{AccessObjectExpression, CastExpression, ConstantExpression, TypeExpression},
		reference::{
			CallExpression, ColumnExpression, IdentExpression, ParameterExpression, VariableExpression,
		},
	},
	interface::identifier::{ColumnIdentifier, ColumnObject},
};
use reifydb_value::{
	fragment::Fragment,
	value::{
		constraint::{Constraint, bytes::FieldBytes, precision::Precision, scale::Scale},
		value_type::ValueType,
	},
};

use super::*;
use crate::expression::json::decode::internal_fragment;

fn column_expr(name: &str) -> Expression {
	Expression::Column(ColumnExpression(ColumnIdentifier {
		object: ColumnObject::Qualified {
			namespace: internal_fragment("_context"),
			name: internal_fragment("_context"),
		},
		name: internal_fragment(name),
	}))
}

fn constant_number(val: &str) -> Expression {
	Expression::Constant(ConstantExpression::Number {
		fragment: internal_fragment(val),
	})
}

fn constant_text(val: &str) -> Expression {
	Expression::Constant(ConstantExpression::Text {
		fragment: internal_fragment(val),
	})
}

fn constant_bool(val: &str) -> Expression {
	Expression::Constant(ConstantExpression::Bool {
		fragment: internal_fragment(val),
	})
}

#[test]
fn test_undefined() {
	let expr = Expression::Constant(ConstantExpression::None {
		fragment: Fragment::None,
	});

	let json = to_json(&expr);
	assert_eq!(json, r#"{"type":"none"}"#);

	let recovered = from_json(&json).unwrap();
	assert_eq!(to_json(&recovered), json);
}

#[test]
fn test_bool() {
	let expr = constant_bool("true");

	let json = to_json(&expr);
	assert_eq!(json, r#"{"type":"bool","value":"true"}"#);

	let recovered = from_json(&json).unwrap();
	assert_eq!(to_json(&recovered), json);
}

#[test]
fn test_number() {
	let expr = constant_number("42");

	let json = to_json(&expr);
	assert_eq!(json, r#"{"type":"number","value":"42"}"#);

	let recovered = from_json(&json).unwrap();
	assert_eq!(to_json(&recovered), json);
}

#[test]
fn test_text() {
	let expr = constant_text("hello world");

	let json = to_json(&expr);
	assert_eq!(json, r#"{"type":"text","value":"hello world"}"#);

	let recovered = from_json(&json).unwrap();
	assert_eq!(to_json(&recovered), json);
}

#[test]
fn test_temporal() {
	let expr = Expression::Constant(ConstantExpression::Temporal {
		fragment: internal_fragment("2024-01-15T10:30:00"),
	});

	let json = to_json(&expr);
	assert_eq!(json, r#"{"type":"temporal","value":"2024-01-15T10:30:00"}"#);

	let recovered = from_json(&json).unwrap();
	assert_eq!(to_json(&recovered), json);
}

#[test]
fn test_column() {
	let expr = column_expr("age");

	let json = to_json(&expr);
	assert_eq!(json, r#"{"type":"column","namespace":"_context","object":"_context","name":"age"}"#);

	let recovered = from_json(&json).unwrap();
	assert_eq!(to_json(&recovered), json);
}

#[test]
fn test_variable() {
	let expr = Expression::Variable(VariableExpression {
		fragment: internal_fragment("$my_var"),
	});

	let json = to_json(&expr);
	assert_eq!(json, r#"{"type":"variable","name":"my_var"}"#);

	let recovered = from_json(&json).unwrap();
	assert_eq!(to_json(&recovered), json);
}

#[test]
fn test_parameter_ordinal() {
	let expr = Expression::Parameter(ParameterExpression::Ordinal {
		fragment: internal_fragment("$1"),
	});

	let json = to_json(&expr);
	assert_eq!(json, r#"{"type":"parameter_ordinal","ordinal":"1"}"#);

	let recovered = from_json(&json).unwrap();
	assert_eq!(to_json(&recovered), json);
}

#[test]
fn test_parameter_named() {
	let expr = Expression::Parameter(ParameterExpression::Named {
		fragment: internal_fragment("$name"),
	});

	let json = to_json(&expr);
	assert_eq!(json, r#"{"type":"parameter_named","name":"name"}"#);

	let recovered = from_json(&json).unwrap();
	assert_eq!(to_json(&recovered), json);
}

#[test]
fn test_greater_than() {
	let expr = Expression::GreaterThan(GreaterThanExpression {
		left: Box::new(column_expr("age")),
		right: Box::new(constant_number("18")),
		fragment: Fragment::None,
	});

	let json = to_json(&expr);
	assert_eq!(
		json,
		r#"{"type":"greater_than","left":{"type":"column","namespace":"_context","object":"_context","name":"age"},"right":{"type":"number","value":"18"}}"#
	);

	let recovered = from_json(&json).unwrap();
	assert_eq!(to_json(&recovered), json);
}

#[test]
fn test_greater_than_equal() {
	let expr = Expression::GreaterThanEqual(GreaterThanEqExpression {
		left: Box::new(column_expr("price")),
		right: Box::new(constant_number("100")),
		fragment: Fragment::None,
	});

	let json = to_json(&expr);
	assert_eq!(
		json,
		r#"{"type":"greater_than_equal","left":{"type":"column","namespace":"_context","object":"_context","name":"price"},"right":{"type":"number","value":"100"}}"#
	);

	let recovered = from_json(&json).unwrap();
	assert_eq!(to_json(&recovered), json);
}

#[test]
fn test_less_than() {
	let expr = Expression::LessThan(LessThanExpression {
		left: Box::new(column_expr("count")),
		right: Box::new(constant_number("10")),
		fragment: Fragment::None,
	});

	let json = to_json(&expr);
	assert_eq!(
		json,
		r#"{"type":"less_than","left":{"type":"column","namespace":"_context","object":"_context","name":"count"},"right":{"type":"number","value":"10"}}"#
	);

	let recovered = from_json(&json).unwrap();
	assert_eq!(to_json(&recovered), json);
}

#[test]
fn test_less_than_equal() {
	let expr = Expression::LessThanEqual(LessThanEqExpression {
		left: Box::new(column_expr("quantity")),
		right: Box::new(constant_number("5")),
		fragment: Fragment::None,
	});

	let json = to_json(&expr);
	assert_eq!(
		json,
		r#"{"type":"less_than_equal","left":{"type":"column","namespace":"_context","object":"_context","name":"quantity"},"right":{"type":"number","value":"5"}}"#
	);

	let recovered = from_json(&json).unwrap();
	assert_eq!(to_json(&recovered), json);
}

#[test]
fn test_equal() {
	let expr = Expression::Equal(EqExpression {
		left: Box::new(column_expr("status")),
		right: Box::new(constant_text("active")),
		fragment: Fragment::None,
	});

	let json = to_json(&expr);
	assert_eq!(
		json,
		r#"{"type":"equal","left":{"type":"column","namespace":"_context","object":"_context","name":"status"},"right":{"type":"text","value":"active"}}"#
	);

	let recovered = from_json(&json).unwrap();
	assert_eq!(to_json(&recovered), json);
}

#[test]
fn test_not_equal() {
	let expr = Expression::NotEqual(NotEqExpression {
		left: Box::new(column_expr("type")),
		right: Box::new(constant_text("deleted")),
		fragment: Fragment::None,
	});

	let json = to_json(&expr);
	assert_eq!(
		json,
		r#"{"type":"not_equal","left":{"type":"column","namespace":"_context","object":"_context","name":"type"},"right":{"type":"text","value":"deleted"}}"#
	);

	let recovered = from_json(&json).unwrap();
	assert_eq!(to_json(&recovered), json);
}

#[test]
fn test_and() {
	let expr = Expression::And(AndExpression {
		left: Box::new(Expression::GreaterThan(GreaterThanExpression {
			left: Box::new(column_expr("age")),
			right: Box::new(constant_number("18")),
			fragment: Fragment::None,
		})),
		right: Box::new(Expression::Equal(EqExpression {
			left: Box::new(column_expr("active")),
			right: Box::new(constant_bool("true")),
			fragment: Fragment::None,
		})),
		fragment: Fragment::None,
	});

	let json = to_json(&expr);
	assert_eq!(
		json,
		r#"{"type":"and","left":{"type":"greater_than","left":{"type":"column","namespace":"_context","object":"_context","name":"age"},"right":{"type":"number","value":"18"}},"right":{"type":"equal","left":{"type":"column","namespace":"_context","object":"_context","name":"active"},"right":{"type":"bool","value":"true"}}}"#
	);

	let recovered = from_json(&json).unwrap();
	assert_eq!(to_json(&recovered), json);
}

#[test]
fn test_or() {
	let expr = Expression::Or(OrExpression {
		left: Box::new(column_expr("a")),
		right: Box::new(column_expr("b")),
		fragment: Fragment::None,
	});

	let json = to_json(&expr);
	assert_eq!(
		json,
		r#"{"type":"or","left":{"type":"column","namespace":"_context","object":"_context","name":"a"},"right":{"type":"column","namespace":"_context","object":"_context","name":"b"}}"#
	);

	let recovered = from_json(&json).unwrap();
	assert_eq!(to_json(&recovered), json);
}

#[test]
fn test_xor() {
	let expr = Expression::Xor(XorExpression {
		left: Box::new(column_expr("x")),
		right: Box::new(column_expr("y")),
		fragment: Fragment::None,
	});

	let json = to_json(&expr);
	assert_eq!(
		json,
		r#"{"type":"xor","left":{"type":"column","namespace":"_context","object":"_context","name":"x"},"right":{"type":"column","namespace":"_context","object":"_context","name":"y"}}"#
	);

	let recovered = from_json(&json).unwrap();
	assert_eq!(to_json(&recovered), json);
}

#[test]
fn test_add() {
	let expr = Expression::Add(AddExpression {
		left: Box::new(column_expr("price")),
		right: Box::new(constant_number("10")),
		fragment: Fragment::None,
	});

	let json = to_json(&expr);
	assert_eq!(
		json,
		r#"{"type":"add","left":{"type":"column","namespace":"_context","object":"_context","name":"price"},"right":{"type":"number","value":"10"}}"#
	);

	let recovered = from_json(&json).unwrap();
	assert_eq!(to_json(&recovered), json);
}

#[test]
fn test_sub() {
	let expr = Expression::Sub(SubExpression {
		left: Box::new(column_expr("total")),
		right: Box::new(constant_number("5")),
		fragment: Fragment::None,
	});

	let json = to_json(&expr);
	assert_eq!(
		json,
		r#"{"type":"sub","left":{"type":"column","namespace":"_context","object":"_context","name":"total"},"right":{"type":"number","value":"5"}}"#
	);

	let recovered = from_json(&json).unwrap();
	assert_eq!(to_json(&recovered), json);
}

#[test]
fn test_mul() {
	let expr = Expression::Mul(MulExpression {
		left: Box::new(column_expr("qty")),
		right: Box::new(constant_number("2")),
		fragment: Fragment::None,
	});

	let json = to_json(&expr);
	assert_eq!(
		json,
		r#"{"type":"mul","left":{"type":"column","namespace":"_context","object":"_context","name":"qty"},"right":{"type":"number","value":"2"}}"#
	);

	let recovered = from_json(&json).unwrap();
	assert_eq!(to_json(&recovered), json);
}

#[test]
fn test_div() {
	let expr = Expression::Div(DivExpression {
		left: Box::new(column_expr("amount")),
		right: Box::new(constant_number("4")),
		fragment: Fragment::None,
	});

	let json = to_json(&expr);
	assert_eq!(
		json,
		r#"{"type":"div","left":{"type":"column","namespace":"_context","object":"_context","name":"amount"},"right":{"type":"number","value":"4"}}"#
	);

	let recovered = from_json(&json).unwrap();
	assert_eq!(to_json(&recovered), json);
}

#[test]
fn test_rem() {
	let expr = Expression::Rem(RemExpression {
		left: Box::new(column_expr("num")),
		right: Box::new(constant_number("3")),
		fragment: Fragment::None,
	});

	let json = to_json(&expr);
	assert_eq!(
		json,
		r#"{"type":"rem","left":{"type":"column","namespace":"_context","object":"_context","name":"num"},"right":{"type":"number","value":"3"}}"#
	);

	let recovered = from_json(&json).unwrap();
	assert_eq!(to_json(&recovered), json);
}

#[test]
fn test_alias() {
	let expr = Expression::Alias(AliasExpression {
		alias: IdentExpression(internal_fragment("user_name")),
		expression: Box::new(column_expr("name")),
		fragment: Fragment::None,
	});

	let json = to_json(&expr);
	assert_eq!(
		json,
		r#"{"type":"alias","alias":"user_name","expression":{"type":"column","namespace":"_context","object":"_context","name":"name"}}"#
	);

	let recovered = from_json(&json).unwrap();
	assert_eq!(to_json(&recovered), json);
}

#[test]
fn test_cast() {
	let expr = Expression::Cast(CastExpression {
		expression: Box::new(column_expr("value")),
		to: TypeExpression {
			ty: ValueType::Int32,
			fragment: internal_fragment("Int32"),
			optional: false,
			constraint: None,
		},
		fragment: Fragment::None,
	});

	let json = to_json(&expr);
	assert_eq!(
		json,
		r#"{"type":"cast","expression":{"type":"column","namespace":"_context","object":"_context","name":"value"},"to":"Int32"}"#
	);

	let recovered = from_json(&json).unwrap();
	assert_eq!(to_json(&recovered), json);
}

#[test]
fn test_cast_to_optional() {
	// The optional bit must survive the round trip, otherwise a cast to Option(T) decodes as a bare cast.
	let expr = Expression::Cast(CastExpression {
		expression: Box::new(column_expr("value")),
		to: TypeExpression {
			ty: ValueType::Utf8,
			fragment: internal_fragment("Utf8"),
			optional: true,
			constraint: Some(Constraint::BytesMax(FieldBytes::new(16))),
		},
		fragment: Fragment::None,
	});

	let json = to_json(&expr);
	assert_eq!(
		json,
		r#"{"type":"cast","expression":{"type":"column","namespace":"_context","object":"_context","name":"value"},"to":"Option(Utf8(16))"}"#
	);

	let recovered = from_json(&json).unwrap();
	let Expression::Cast(cast) = &recovered else {
		panic!("expected a cast, got {:?}", recovered);
	};
	assert_eq!(cast.to.ty, ValueType::Utf8);
	assert!(cast.to.optional);
	assert_eq!(cast.to.constraint, Some(Constraint::BytesMax(FieldBytes::new(16))));
	assert_eq!(to_json(&recovered), json);
}

#[test]
fn test_type_expression_to_optional() {
	// The optional bit and the byte bound must survive the round trip, otherwise Option(Utf8(16)) decodes as Utf8.
	let expr = Expression::Type(TypeExpression {
		ty: ValueType::Utf8,
		fragment: internal_fragment("Utf8"),
		optional: true,
		constraint: Some(Constraint::BytesMax(FieldBytes::new(16))),
	});

	let json = to_json(&expr);
	assert_eq!(json, r#"{"type":"type","ty":"Option(Utf8(16))"}"#);

	let recovered = from_json(&json).unwrap();
	let Expression::Type(ty) = &recovered else {
		panic!("expected a type expression, got {:?}", recovered);
	};
	assert_eq!(ty.ty, ValueType::Utf8);
	assert!(ty.optional);
	assert_eq!(ty.constraint, Some(Constraint::BytesMax(FieldBytes::new(16))));
	assert_eq!(to_json(&recovered), json);
}

#[test]
fn test_call() {
	let expr = Expression::Call(CallExpression {
		func: IdentExpression(internal_fragment("math::avg")),
		args: vec![column_expr("price")],
		fragment: Fragment::None,
		full_fragment: Fragment::None,
	});

	let json = to_json(&expr);
	assert_eq!(
		json,
		r#"{"type":"call","function":"math::avg","args":[{"type":"column","namespace":"_context","object":"_context","name":"price"}]}"#
	);

	let recovered = from_json(&json).unwrap();
	assert_eq!(to_json(&recovered), json);
}

#[test]
fn test_tuple() {
	let expr = Expression::Tuple(TupleExpression {
		expressions: vec![constant_number("1"), constant_number("2"), constant_number("3")],
		fragment: Fragment::None,
	});

	let json = to_json(&expr);
	assert_eq!(
		json,
		r#"{"type":"tuple","expressions":[{"type":"number","value":"1"},{"type":"number","value":"2"},{"type":"number","value":"3"}]}"#
	);

	let recovered = from_json(&json).unwrap();
	assert_eq!(to_json(&recovered), json);
}

#[test]
fn test_prefix_minus() {
	let expr = Expression::Prefix(PrefixExpression {
		operator: PrefixOperator::Minus(Fragment::None),
		expression: Box::new(column_expr("value")),
		fragment: Fragment::None,
	});

	let json = to_json(&expr);
	assert_eq!(
		json,
		r#"{"type":"prefix","operator":"-","expression":{"type":"column","namespace":"_context","object":"_context","name":"value"}}"#
	);

	let recovered = from_json(&json).unwrap();
	assert_eq!(to_json(&recovered), json);
}

#[test]
fn test_prefix_not() {
	let expr = Expression::Prefix(PrefixExpression {
		operator: PrefixOperator::Not(Fragment::None),
		expression: Box::new(column_expr("flag")),
		fragment: Fragment::None,
	});

	let json = to_json(&expr);
	assert_eq!(
		json,
		r#"{"type":"prefix","operator":"not","expression":{"type":"column","namespace":"_context","object":"_context","name":"flag"}}"#
	);

	let recovered = from_json(&json).unwrap();
	assert_eq!(to_json(&recovered), json);
}

#[test]
fn test_between() {
	let expr = Expression::Between(BetweenExpression {
		value: Box::new(column_expr("age")),
		lower: Box::new(constant_number("18")),
		upper: Box::new(constant_number("65")),
		fragment: Fragment::None,
	});

	let json = to_json(&expr);
	assert_eq!(
		json,
		r#"{"type":"between","value":{"type":"column","namespace":"_context","object":"_context","name":"age"},"lower":{"type":"number","value":"18"},"upper":{"type":"number","value":"65"}}"#
	);

	let recovered = from_json(&json).unwrap();
	assert_eq!(to_json(&recovered), json);
}

#[test]
fn test_in() {
	let expr = Expression::In(InExpression {
		value: Box::new(column_expr("status")),
		list: Box::new(Expression::Tuple(TupleExpression {
			expressions: vec![constant_text("active"), constant_text("pending")],
			fragment: Fragment::None,
		})),
		negated: false,
		fragment: Fragment::None,
	});

	let json = to_json(&expr);
	assert_eq!(
		json,
		r#"{"type":"in","value":{"type":"column","namespace":"_context","object":"_context","name":"status"},"list":{"type":"tuple","expressions":[{"type":"text","value":"active"},{"type":"text","value":"pending"}]},"negated":false}"#
	);

	let recovered = from_json(&json).unwrap();
	assert_eq!(to_json(&recovered), json);
}

#[test]
fn test_not_in() {
	let expr = Expression::In(InExpression {
		value: Box::new(column_expr("type")),
		list: Box::new(Expression::Tuple(TupleExpression {
			expressions: vec![constant_text("deleted"), constant_text("archived")],
			fragment: Fragment::None,
		})),
		negated: true,
		fragment: Fragment::None,
	});

	let json = to_json(&expr);
	assert_eq!(
		json,
		r#"{"type":"in","value":{"type":"column","namespace":"_context","object":"_context","name":"type"},"list":{"type":"tuple","expressions":[{"type":"text","value":"deleted"},{"type":"text","value":"archived"}]},"negated":true}"#
	);

	let recovered = from_json(&json).unwrap();
	assert_eq!(to_json(&recovered), json);
}

#[test]
fn test_if_simple() {
	let expr = Expression::If(IfExpression {
		condition: Box::new(Expression::GreaterThan(GreaterThanExpression {
			left: Box::new(column_expr("age")),
			right: Box::new(constant_number("18")),
			fragment: Fragment::None,
		})),
		then_expr: Box::new(constant_text("adult")),
		else_ifs: vec![],
		else_expr: Some(Box::new(constant_text("minor"))),
		fragment: Fragment::None,
	});

	let json = to_json(&expr);
	assert_eq!(
		json,
		r#"{"type":"if","condition":{"type":"greater_than","left":{"type":"column","namespace":"_context","object":"_context","name":"age"},"right":{"type":"number","value":"18"}},"then":{"type":"text","value":"adult"},"else_ifs":[],"else_expr":{"type":"text","value":"minor"}}"#
	);

	let recovered = from_json(&json).unwrap();
	assert_eq!(to_json(&recovered), json);
}

#[test]
fn test_if_with_else_if() {
	let expr = Expression::If(IfExpression {
		condition: Box::new(Expression::GreaterThan(GreaterThanExpression {
			left: Box::new(column_expr("score")),
			right: Box::new(constant_number("90")),
			fragment: Fragment::None,
		})),
		then_expr: Box::new(constant_text("A")),
		else_ifs: vec![ElseIfExpression {
			condition: Box::new(Expression::GreaterThan(GreaterThanExpression {
				left: Box::new(column_expr("score")),
				right: Box::new(constant_number("80")),
				fragment: Fragment::None,
			})),
			then_expr: Box::new(constant_text("B")),
			fragment: Fragment::None,
		}],
		else_expr: Some(Box::new(constant_text("C"))),
		fragment: Fragment::None,
	});

	let json = to_json(&expr);
	assert_eq!(
		json,
		r#"{"type":"if","condition":{"type":"greater_than","left":{"type":"column","namespace":"_context","object":"_context","name":"score"},"right":{"type":"number","value":"90"}},"then":{"type":"text","value":"A"},"else_ifs":[{"condition":{"type":"greater_than","left":{"type":"column","namespace":"_context","object":"_context","name":"score"},"right":{"type":"number","value":"80"}},"then":{"type":"text","value":"B"}}],"else_expr":{"type":"text","value":"C"}}"#
	);

	let recovered = from_json(&json).unwrap();
	assert_eq!(to_json(&recovered), json);
}

#[test]
fn test_map() {
	let expr = Expression::Map(MapExpression {
		expressions: vec![
			Expression::Alias(AliasExpression {
				alias: IdentExpression(internal_fragment("user_name")),
				expression: Box::new(column_expr("name")),
				fragment: Fragment::None,
			}),
			column_expr("id"),
		],
		fragment: Fragment::None,
	});

	let json = to_json(&expr);
	assert_eq!(
		json,
		r#"{"type":"map","expressions":[{"type":"alias","alias":"user_name","expression":{"type":"column","namespace":"_context","object":"_context","name":"name"}},{"type":"column","namespace":"_context","object":"_context","name":"id"}]}"#
	);

	let recovered = from_json(&json).unwrap();
	assert_eq!(to_json(&recovered), json);
}

#[test]
fn test_extend() {
	let expr = Expression::Extend(ExtendExpression {
		expressions: vec![Expression::Alias(AliasExpression {
			alias: IdentExpression(internal_fragment("full_name")),
			expression: Box::new(Expression::Add(AddExpression {
				left: Box::new(column_expr("first")),
				right: Box::new(column_expr("last")),
				fragment: Fragment::None,
			})),
			fragment: Fragment::None,
		})],
		fragment: Fragment::None,
	});

	let json = to_json(&expr);
	assert_eq!(
		json,
		r#"{"type":"extend","expressions":[{"type":"alias","alias":"full_name","expression":{"type":"add","left":{"type":"column","namespace":"_context","object":"_context","name":"first"},"right":{"type":"column","namespace":"_context","object":"_context","name":"last"}}}]}"#
	);

	let recovered = from_json(&json).unwrap();
	assert_eq!(to_json(&recovered), json);
}

#[test]
fn test_type_expression() {
	let expr = Expression::Type(TypeExpression {
		ty: ValueType::Utf8,
		fragment: internal_fragment("Utf8"),
		optional: false,
		constraint: None,
	});

	let json = to_json(&expr);
	assert_eq!(json, r#"{"type":"type","ty":"Utf8"}"#);

	let recovered = from_json(&json).unwrap();
	assert_eq!(to_json(&recovered), json);
}

#[test]
fn test_family_type_expression_keeps_its_parameters() {
	for ty in [ValueType::DECIMAL, ValueType::decimal(Precision::new(10), Scale::new(2))] {
		let expr = Expression::Type(TypeExpression {
			ty: ty.clone(),
			fragment: internal_fragment("t"),
			optional: false,
			constraint: None,
		});
		let Expression::Type(recovered) = from_json(&to_json(&expr)).unwrap() else {
			panic!("a type expression must come back as a type expression");
		};
		assert_eq!(recovered.ty, ty);
	}
}

#[test]
fn test_complex_nested_expression() {
	let expr = Expression::Or(OrExpression {
		left: Box::new(Expression::And(AndExpression {
			left: Box::new(Expression::GreaterThan(GreaterThanExpression {
				left: Box::new(column_expr("age")),
				right: Box::new(constant_number("18")),
				fragment: Fragment::None,
			})),
			right: Box::new(Expression::Equal(EqExpression {
				left: Box::new(column_expr("status")),
				right: Box::new(constant_text("active")),
				fragment: Fragment::None,
			})),
			fragment: Fragment::None,
		})),
		right: Box::new(Expression::Equal(EqExpression {
			left: Box::new(column_expr("role")),
			right: Box::new(constant_text("admin")),
			fragment: Fragment::None,
		})),
		fragment: Fragment::None,
	});

	let json = to_json(&expr);
	let recovered = from_json(&json).unwrap();
	assert_eq!(to_json(&recovered), json);

	let pretty = to_json_pretty(&expr);
	assert!(pretty.contains('\n'));
	assert!(pretty.contains("greater_than"));
}

#[test]
fn test_access_source() {
	let expr = Expression::AccessSource(AccessObjectExpression {
		column: ColumnIdentifier {
			object: ColumnObject::Qualified {
				namespace: internal_fragment("public"),
				name: internal_fragment("users"),
			},
			name: internal_fragment("email"),
		},
	});

	let json = to_json(&expr);
	assert_eq!(json, r#"{"type":"access_source","namespace":"public","object":"users","name":"email"}"#);

	let recovered = from_json(&json).unwrap();
	assert_eq!(to_json(&recovered), json);
}
