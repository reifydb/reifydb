// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::{
	bytes::RowBuilder,
	shape::{RowFamily, RowShape, id::RowShapeId, registered::RegisteredRowShape},
	view::{Row, RowBase, RowOverlayIndex, RowSlot},
};
use reifydb_rql_expression::{
	Expression,
	binary::{
		AddExpression, AndExpression, BetweenExpression, DivExpression, EqExpression, GreaterThanEqExpression,
		GreaterThanExpression, InExpression, LessThanEqExpression, LessThanExpression, MulExpression,
		NotEqExpression, OrExpression, RemExpression, SubExpression, XorExpression,
	},
	compound::{IfExpression, ListExpression, ListItems, PrefixExpression, PrefixOperator, TupleExpression},
	constant::{CastExpression, ConstantExpression, TypeExpression},
	identifier::{ColumnIdentifier, ColumnObject},
	reference::ColumnExpression,
};
use reifydb_value::{
	fragment::Fragment,
	value::{
		Value,
		blob::Blob,
		constraint::{precision::Precision, scale::Scale},
		date::Date,
		datetime::DateTime,
		decimal::Decimal,
		duration::Duration,
		identity::IdentityId,
		ordered_f32::OrderedF32,
		ordered_f64::OrderedF64,
		row_number::RowNumber,
		time::Time,
		uuid::{
			Uuid7,
			parse::{parse_uuid4, parse_uuid7},
		},
		value_type::{ValueType, field::FieldType},
	},
};

use crate::{
	expression::context::EvalContext,
	tree::{Layout, Tree},
};

const NUMERIC: [&str; 13] = [
	"int1", "int2", "int4", "int8", "int16", "uint1", "uint2", "uint4", "uint8", "uint16", "float4", "float8",
	"decimal",
];

const INTEGERS: [&str; 10] = ["int1", "int2", "int4", "int8", "int16", "uint1", "uint2", "uint4", "uint8", "uint16"];

const SCALARS: [&str; 23] = [
	"bool", "int1", "int2", "int4", "int8", "int16", "uint1", "uint2", "uint4", "uint8", "uint16", "float4",
	"float8", "decimal", "utf8", "blob", "date", "datetime", "time", "duration", "identity", "uuid4", "uuid7",
];

const ARITH: [&str; 5] = ["+", "-", "*", "/", "%"];

const COMPARE: [&str; 6] = ["==", "!=", "<", "<=", ">", ">="];

fn col(name: &str) -> Expression {
	Expression::Column(ColumnExpression(ColumnIdentifier {
		object: ColumnObject::Qualified {
			namespace: Fragment::internal("_context"),
			name: Fragment::internal("_context"),
		},
		name: Fragment::internal(name),
	}))
}

fn num(text: &str) -> Expression {
	Expression::Constant(ConstantExpression::Number {
		fragment: Fragment::internal(text),
	})
}

fn binary(op: &str, left: Expression, right: Expression) -> Expression {
	let left = Box::new(left);
	let right = Box::new(right);
	let fragment = Fragment::internal(op);
	match op {
		"+" => Expression::Add(AddExpression {
			left,
			right,
			fragment,
		}),
		"-" => Expression::Sub(SubExpression {
			left,
			right,
			fragment,
		}),
		"*" => Expression::Mul(MulExpression {
			left,
			right,
			fragment,
		}),
		"/" => Expression::Div(DivExpression {
			left,
			right,
			fragment,
		}),
		"%" => Expression::Rem(RemExpression {
			left,
			right,
			fragment,
		}),
		"==" => Expression::Equal(EqExpression {
			left,
			right,
			fragment,
		}),
		"!=" => Expression::NotEqual(NotEqExpression {
			left,
			right,
			fragment,
		}),
		"<" => Expression::LessThan(LessThanExpression {
			left,
			right,
			fragment,
		}),
		"<=" => Expression::LessThanEqual(LessThanEqExpression {
			left,
			right,
			fragment,
		}),
		">" => Expression::GreaterThan(GreaterThanExpression {
			left,
			right,
			fragment,
		}),
		">=" => Expression::GreaterThanEqual(GreaterThanEqExpression {
			left,
			right,
			fragment,
		}),
		"and" => Expression::And(AndExpression {
			left,
			right,
			fragment,
		}),
		"or" => Expression::Or(OrExpression {
			left,
			right,
			fragment,
		}),
		"xor" => Expression::Xor(XorExpression {
			left,
			right,
			fragment,
		}),
		other => panic!("no binary operator {other}"),
	}
}

fn prefix(op: &str, expression: Expression) -> Expression {
	let fragment = Fragment::internal(op);
	let operator = match op {
		"-" => PrefixOperator::Minus(fragment.clone()),
		"+" => PrefixOperator::Plus(fragment.clone()),
		"not" => PrefixOperator::Not(fragment.clone()),
		other => panic!("no prefix operator {other}"),
	};
	Expression::Prefix(PrefixExpression {
		operator,
		expression: Box::new(expression),
		fragment,
	})
}

fn parens(expression: Expression) -> Expression {
	Expression::Tuple(TupleExpression {
		expressions: vec![expression],
		fragment: Fragment::internal("("),
	})
}

fn value_type(name: &str) -> ValueType {
	match name {
		"bool" => ValueType::Bool,
		"int1" => ValueType::Int8,
		"int2" => ValueType::Int16,
		"int4" => ValueType::Int32,
		"int8" => ValueType::Int64,
		"int16" => ValueType::Int128,
		"uint1" => ValueType::Uint8,
		"uint2" => ValueType::Uint16,
		"uint4" => ValueType::Uint32,
		"uint8" => ValueType::Uint64,
		"uint16" => ValueType::Uint128,
		"float4" => ValueType::Float32,
		"float8" => ValueType::Float64,
		"decimal" => ValueType::Decimal {
			precision: Precision::new(10),
			scale: Scale::new(2),
		},
		"utf8" => ValueType::Utf8,
		"blob" => ValueType::Blob,
		"date" => ValueType::Date,
		"datetime" => ValueType::DateTime,
		"time" => ValueType::Time,
		"duration" => ValueType::Duration,
		"identity" => ValueType::IdentityId,
		"uuid4" => ValueType::Uuid4,
		"uuid7" => ValueType::Uuid7,
		other => panic!("no test type {other}"),
	}
}

fn decimal(text: &str) -> Value {
	Value::Decimal(Decimal::parse(text).unwrap())
}

fn values(name: &str) -> Vec<Value> {
	let mut values = vec![Value::None {
		inner: value_type(name),
	}];
	values.extend(match name {
		"bool" => vec![Value::Bool(true), Value::Bool(false)],
		"int1" => [0, 1, -1, 7, i8::MIN, i8::MAX].map(Value::Int8).to_vec(),
		"int2" => [0, 1, -1, 300, i16::MIN, i16::MAX].map(Value::Int16).to_vec(),
		"int4" => [0, 1, -1, 70000, i32::MIN, i32::MAX].map(Value::Int32).to_vec(),
		"int8" => [0, 1, -1, 5_000_000_000, i64::MIN, i64::MAX].map(Value::Int64).to_vec(),
		"int16" => [0, 1, -1, 3, i128::MIN, i128::MAX].map(Value::Int128).to_vec(),
		"uint1" => [0, 1, 7, 128, u8::MAX].map(Value::Uint8).to_vec(),
		"uint2" => [0, 1, 300, 32768, u16::MAX].map(Value::Uint16).to_vec(),
		"uint4" => [0, 1, 70000, 2_147_483_648, u32::MAX].map(Value::Uint32).to_vec(),
		"uint8" => [0, 1, 5_000_000_000, 9_223_372_036_854_775_808, u64::MAX].map(Value::Uint64).to_vec(),
		"uint16" => [0, 1, 3, 1u128 << 127, u128::MAX].map(Value::Uint128).to_vec(),
		"float4" => [0.0, 1.5, -2.25, 3.0e38, f32::MIN_POSITIVE, -7.0]
			.map(|value| Value::Float32(OrderedF32::try_from(value).unwrap()))
			.to_vec(),
		"float8" => [0.0, 1.5, -2.25, 1.0e308, f64::MIN_POSITIVE, -7.0]
			.map(|value| Value::Float64(OrderedF64::try_from(value).unwrap()))
			.to_vec(),
		"decimal" => vec![
			decimal("0"),
			decimal("1.50"),
			decimal("-2.25"),
			decimal("12345678.99"),
			decimal("-99999999.99"),
			decimal("0.01"),
		],
		"utf8" => ["", "a", "abc", "b", "ab"].map(|text| Value::Utf8(text.to_string())).to_vec(),
		"blob" => [&b""[..], b"\x00", b"\x00\x01", b"\xff"]
			.map(|bytes| Value::Blob(Blob::from_slice(bytes)))
			.to_vec(),
		"date" => [(2024, 2, 29), (1970, 1, 1), (1969, 12, 31)]
			.map(|(year, month, day)| Value::Date(Date::new(year, month, day).unwrap()))
			.to_vec(),
		"datetime" => [0, 1, 1_700_000_000_000_000_000]
			.map(|nanos| Value::DateTime(DateTime::from_nanos(nanos)))
			.to_vec(),
		"time" => [(0, 0, 0, 0), (23, 59, 59, 999_999_999), (12, 0, 0, 1)]
			.map(|(hour, min, sec, nano)| Value::Time(Time::new(hour, min, sec, nano).unwrap()))
			.to_vec(),
		"duration" => [(0, 0, 0), (1, 0, 0), (0, 30, 5), (0, 0, -5)]
			.map(|(months, days, nanos)| Value::Duration(Duration::new(months, days, nanos).unwrap()))
			.to_vec(),
		"identity" => vec![Value::IdentityId(IdentityId::root()), Value::IdentityId(IdentityId::system())],
		"uuid4" => ["00000000-0000-4000-8000-000000000000", "f47ac10b-58cc-4372-a567-0e02b2c3d479"]
			.map(|text| Value::Uuid4(parse_uuid4(Fragment::internal(text)).unwrap()))
			.to_vec(),
		"uuid7" => vec![
			Value::Uuid7(Uuid7::default()),
			Value::Uuid7(parse_uuid7(Fragment::internal("01890a5d-ac96-774b-bcce-b302099a8057")).unwrap()),
			Value::Uuid7(IdentityId::root().0),
		],
		other => panic!("no test values for {other}"),
	});
	values
}

fn columns(types: &[&str]) -> Vec<(String, ValueType)> {
	types.iter().zip(["a", "b"]).map(|(name, column)| (column.to_string(), value_type(name))).collect()
}

fn layout(columns: &[(String, ValueType)]) -> Layout {
	Layout::of_columns(
		columns.iter()
			.map(|(name, value_type)| {
				(
					name.clone(),
					FieldType {
						optional: true,
						..FieldType::from(value_type.clone())
					},
				)
			})
			.collect(),
	)
}

fn stored(columns: &[(String, ValueType)], values: &[Value]) -> Row {
	let types: Vec<ValueType> = columns.iter().map(|(_, value_type)| value_type.clone()).collect();
	let shape = RowShape::testing(RowFamily::Table, &types);
	let mut builder = RegisteredRowShape::new(shape.clone(), RowShapeId(1)).allocate_table();
	shape.set_values(&mut builder, values).expect("test row value must encode");
	let base = RowBase::new(builder.freeze_bytes(), shape, RowNumber(1));
	Row::new([base].into_iter().collect(), Default::default())
}

fn overlaid(_columns: &[(String, ValueType)], values: &[Value]) -> Row {
	Row::new(Default::default(), values.iter().cloned().collect())
}

fn rows(types: &[&str]) -> Vec<Vec<Value>> {
	match types {
		[one] => values(one).into_iter().map(|value| vec![value]).collect(),
		[left, right] => values(left)
			.into_iter()
			.flat_map(|left| values(right).into_iter().map(move |right| vec![left.clone(), right]))
			.collect(),
		_ => panic!("one or two columns"),
	}
}

#[derive(Debug, PartialEq)]
enum Parity {
	Unbound,
	Bridge,
	Typed,
}

fn parity(rql: &str, expression: &Expression, types: &[&str]) -> Parity {
	let columns = columns(types);
	let ctx = EvalContext::testing();
	let Ok(tree) = Tree::resolve(expression, &layout(&columns), &ctx) else {
		return Parity::Unbound;
	};
	let base_slots = tree
		.reads()
		.iter()
		.map(|index| RowSlot::Base {
			base: 0,
			index: u16::try_from(*index).unwrap(),
		})
		.collect::<Vec<_>>();
	let overlay_slots = tree.reads().iter().map(|index| overlay_slot(*index)).collect::<Vec<_>>();
	let forms: [(Vec<RowSlot>, fn(&[(String, ValueType)], &[Value]) -> Row); 2] =
		[(base_slots, stored), (overlay_slots, overlaid)];
	let mut typed_forms = 0;
	for (slots, build) in forms {
		let Some(typed) = tree.typed(&slots) else {
			continue;
		};
		typed_forms += 1;
		for values in rows(types) {
			let row = build(&columns, &values);
			let read = Row::new(Default::default(), slots.iter().map(|slot| row.value(*slot)).collect());
			let bridge = tree.eval(&read, ctx.statement);
			let answer = typed.eval(&row);
			assert_eq!(
				format!("{answer:?}"),
				format!("{bridge:?}"),
				"{rql} over {types:?} on {values:?}: the typed node and the tree disagree"
			);
		}
	}
	match typed_forms {
		0 => Parity::Bridge,
		2 => Parity::Typed,
		_ => panic!("{rql} over {types:?} is typed for one row form only"),
	}
}

fn bridged(cases: Vec<(String, Expression, Vec<&'static str>)>) -> Vec<String> {
	cases.into_iter()
		.filter_map(|(rql, expression, types)| match parity(&rql, &expression, &types) {
			Parity::Bridge => Some(format!("{rql} {types:?}")),
			Parity::Typed | Parity::Unbound => None,
		})
		.collect()
}

#[test]
fn arithmetic_over_every_numeric_pair_answers_what_the_tree_answers() {
	// A typed add, sub, mul, div or remainder that wraps, saturates or narrows differently from the tree gives a
	// wrong number.
	let mut cases = Vec::new();
	for left in NUMERIC {
		for right in NUMERIC {
			for op in ARITH {
				cases.push((format!("a {op} b"), binary(op, col("a"), col("b")), vec![left, right]));
			}
		}
	}
	let bridged = bridged(cases);
	let must_type = |case: &&String| {
		let integers = INTEGERS.iter().filter(|name| case.contains(&format!("\"{name}\""))).count();
		integers == 2
			|| (integers == 1
				&& INTEGERS.iter().any(|name| case.ends_with(&format!("[\"{name}\", \"{name}\"]"))))
			|| case.ends_with("[\"float8\", \"float8\"]")
			|| case.ends_with("[\"decimal\", \"decimal\"]")
	};
	let wrongly: Vec<&String> = bridged.iter().filter(must_type).collect();
	assert!(wrongly.is_empty(), "integer, float8 and decimal pairs must be typed: {wrongly:#?}");
}

#[test]
fn arithmetic_with_constants_answers_what_the_tree_answers() {
	// A constant operand lowered to the wrong type, or left on the bridge, answers differently from the tree.
	let cases = [
		("a + 1", binary("+", col("a"), num("1")), "int4"),
		("a * 3", binary("*", col("a"), num("3")), "int8"),
		("a - 200", binary("-", col("a"), num("200")), "int1"),
		("a / 2", binary("/", col("a"), num("2")), "uint4"),
		("a % 7", binary("%", col("a"), num("7")), "int16"),
		("a + 1.5", binary("+", col("a"), num("1.5")), "float8"),
		("a * 2.5", binary("*", col("a"), num("2.5")), "decimal"),
		("1 + 2 * a", binary("+", num("1"), binary("*", num("2"), col("a"))), "int2"),
		("-a + 1", binary("+", prefix("-", col("a")), num("1")), "int4"),
	]
	.map(|(rql, expression, name)| (rql.to_string(), expression, vec![name]))
	.to_vec();
	let bridged = bridged(cases);
	assert!(bridged.is_empty(), "arithmetic with constants must be typed: {bridged:#?}");
}

#[test]
fn comparison_over_every_same_type_pair_answers_what_the_tree_answers() {
	// Swapped or wrong order checks in a typed compare flip filter results.
	let mut cases = Vec::new();
	for name in SCALARS {
		for op in COMPARE {
			cases.push((format!("a {op} b"), binary(op, col("a"), col("b")), vec![name, name]));
		}
	}
	let bridged = bridged(cases);
	assert!(bridged.is_empty(), "same type comparisons that bind must all be typed: {bridged:#?}");
}

#[test]
fn comparison_across_integer_types_answers_what_the_tree_answers() {
	// Comparing mixed-width or mixed-sign integers in one narrow type gets u128::MAX against -1 wrong.
	let mut cases = Vec::new();
	for left in INTEGERS {
		for right in INTEGERS {
			for op in COMPARE {
				cases.push((format!("a {op} b"), binary(op, col("a"), col("b")), vec![left, right]));
			}
		}
	}
	let bridged = bridged(cases);
	assert!(bridged.is_empty(), "integer comparisons must all be typed: {bridged:#?}");
}

#[test]
fn comparison_across_mixed_numeric_families_stays_on_the_tree() {
	// A typed compare across int, float and decimal must never run, since the tree widens those pairs first.
	for left in ["float4", "float8", "decimal", "int4", "uint8"] {
		for right in ["float4", "float8", "decimal", "int4", "uint8"] {
			if left == right || (INTEGERS.contains(&left) && INTEGERS.contains(&right)) {
				continue;
			}
			for op in COMPARE {
				let rql = format!("a {op} b");
				let expression = binary(op, col("a"), col("b"));
				assert_ne!(
					parity(&rql, &expression, &[left, right]),
					Parity::Typed,
					"{rql} {left} {right}"
				);
			}
		}
	}
}

#[test]
fn logic_answers_what_the_tree_answers() {
	// Dropping the and/or short circuit raises a division by zero the tree never evaluates.
	let cases = [
		("a and b", binary("and", col("a"), col("b")), vec!["bool", "bool"]),
		("a or b", binary("or", col("a"), col("b")), vec!["bool", "bool"]),
		("a xor b", binary("xor", col("a"), col("b")), vec!["bool", "bool"]),
		("not a", prefix("not", col("a")), vec!["bool"]),
		("not (a and b)", prefix("not", parens(binary("and", col("a"), col("b")))), vec!["bool", "bool"]),
		(
			"a > 0 and b > 0",
			binary("and", binary(">", col("a"), num("0")), binary(">", col("b"), num("0"))),
			vec!["int4", "int8"],
		),
		(
			"a > 0 or 10 / b > 1",
			binary(
				"or",
				binary(">", col("a"), num("0")),
				binary(">", binary("/", num("10"), col("b")), num("1")),
			),
			vec!["int4", "int4"],
		),
		(
			"a == 0 and 1 / a > 0",
			binary(
				"and",
				binary("==", col("a"), num("0")),
				binary(">", binary("/", num("1"), col("a")), num("0")),
			),
			vec!["int4"],
		),
		(
			"a != 0 or 1 / a > 0",
			binary(
				"or",
				binary("!=", col("a"), num("0")),
				binary(">", binary("/", num("1"), col("a")), num("0")),
			),
			vec!["int4"],
		),
		(
			"a < 0 xor b < 0",
			binary("xor", binary("<", col("a"), num("0")), binary("<", col("b"), num("0"))),
			vec!["int4", "int8"],
		),
	]
	.map(|(rql, expression, types)| (rql.to_string(), expression, types))
	.to_vec();
	let bridged = bridged(cases);
	assert!(bridged.is_empty(), "logic must be typed: {bridged:#?}");
}

#[test]
fn prefix_answers_what_the_tree_answers() {
	// A wrapping negation where the tree raises an overflow returns a wrong value silently.
	let mut cases = Vec::new();
	for name in &NUMERIC[..12] {
		cases.push(("-a".to_string(), prefix("-", col("a")), vec![*name]));
		cases.push(("+a".to_string(), prefix("+", col("a")), vec![*name]));
	}
	let bridged = bridged(cases);
	assert!(bridged.is_empty(), "prefix over integers and floats must be typed: {bridged:#?}");
}

#[test]
fn columns_read_typed_answer_what_the_tree_answers() {
	// A typed column read from the wrong slot or type gives a different value than the tree's read.
	let cases = SCALARS.map(|name| ("a".to_string(), col("a"), vec![name])).to_vec();
	let bridged = bridged(cases);
	assert!(bridged.is_empty(), "every scalar column read must be typed: {bridged:#?}");
}

#[test]
fn non_scalar_expressions_stay_on_the_tree() {
	// Lowering a cast, if, in, between or temporal add to typed nodes skips rules only the tree implements.
	for (rql, expression, types) in [
		(
			"cast(a, int8)",
			Expression::Cast(CastExpression {
				fragment: Fragment::internal("("),
				expression: Box::new(col("a")),
				to: TypeExpression {
					fragment: Fragment::internal("int8"),
					ty: ValueType::Int8,
					optional: false,
					constraint: None,
				},
			}),
			vec!["int4"],
		),
		(
			"if a > 7 { a } else { b }",
			Expression::If(IfExpression {
				condition: Box::new(binary(">", col("a"), num("7"))),
				then_expr: Box::new(col("a")),
				else_ifs: vec![],
				else_expr: Some(Box::new(col("b"))),
				fragment: Fragment::internal("if"),
			}),
			vec!["int4", "int4"],
		),
		(
			"a in [1, 2]",
			Expression::In(InExpression {
				value: Box::new(col("a")),
				list: Box::new(Expression::List(ListExpression {
					expressions: ListItems::Items(vec![num("1"), num("2")]),
					fragment: Fragment::internal("["),
				})),
				negated: false,
				fragment: Fragment::internal("in"),
			}),
			vec!["int4"],
		),
		(
			"a between 1 and 5",
			Expression::Between(BetweenExpression {
				value: Box::new(col("a")),
				lower: Box::new(num("1")),
				upper: Box::new(num("5")),
				fragment: Fragment::internal("between"),
			}),
			vec!["int4"],
		),
		("a + b", binary("+", col("a"), col("b")), vec!["date", "duration"]),
	] {
		assert_ne!(parity(rql, &expression, &types), Parity::Typed, "{rql} {types:?}");
	}
}

fn overlay_slot(index: usize) -> RowSlot {
	RowSlot::Overlay(RowOverlayIndex::try_from(index).unwrap())
}
