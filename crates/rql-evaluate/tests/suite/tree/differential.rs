// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use ethnum::I256;
use reifydb_codec::row::view::Row;
use reifydb_model::interface::{
	catalog::property::{ColumnPropertyKind, ColumnSaturationStrategy},
	evaluate::TargetColumn,
};
use reifydb_rql_evaluate::tree::{Layout, Tree};
use reifydb_value::{
	error::ValueError,
	value::{
		Value,
		constraint::{precision::Precision, scale::Scale},
		decimal::Decimal,
		value_type::{ValueType, type_spec::TypeSpec},
	},
};

use crate::tree::common::{ARITH_OPS, Env, arith, batch, col, column};

const SUMS: Answers = [
	["2", "4", "-6", "2.5", "3.5", "1"],
	["4", "6", "-4", "4.5", "5.5", "3"],
	["-6", "-4", "-14", "-5.5", "-4.5", "-7"],
	["2.5", "4.5", "-5.5", "3", "4", "1.5"],
	["3.5", "5.5", "-4.5", "4", "5", "2.5"],
	["1", "3", "-7", "1.5", "2.5", "0"],
];

const DIFFERENCES: Answers = [
	["0", "-2", "8", "-0.5", "-1.5", "1"],
	["2", "0", "10", "1.5", "0.5", "3"],
	["-8", "-10", "0", "-8.5", "-9.5", "-7"],
	["0.5", "-1.5", "8.5", "0", "-1", "1.5"],
	["1.5", "-0.5", "9.5", "1", "0", "2.5"],
	["-1", "-3", "7", "-1.5", "-2.5", "0"],
];

const PRODUCTS: Answers = [
	["1", "3", "-7", "1.5", "2.5", "0"],
	["3", "9", "-21", "4.5", "7.5", "0"],
	["-7", "-21", "49", "-10.5", "-17.5", "0"],
	["1.5", "4.5", "-10.5", "2.25", "3.75", "0"],
	["2.5", "7.5", "-17.5", "3.75", "6.25", "0"],
	["0", "0", "0", "0", "0", "0"],
];

const QUOTIENTS_AT_SCALE_6: Answers = [
	["1", "0.333333", "-0.142857", "0.666667", "0.4", "by zero"],
	["3", "1", "-0.428571", "2", "1.2", "by zero"],
	["-7", "-2.333333", "1", "-4.666667", "-2.8", "by zero"],
	["1.5", "0.5", "-0.214286", "1", "0.6", "by zero"],
	["2.5", "0.833333", "-0.357143", "1.666667", "1", "by zero"],
	["0", "0", "0", "0", "0", "by zero"],
];

const QUOTIENTS_AT_SCALE_40: Answers = [
	[
		"1",
		"0.3333333333333333333333333333333333333333",
		"-0.1428571428571428571428571428571428571429",
		"0.6666666666666666666666666666666666666667",
		"0.4",
		"by zero",
	],
	["3", "1", "-0.4285714285714285714285714285714285714286", "2", "1.2", "by zero"],
	[
		"-7",
		"-2.3333333333333333333333333333333333333333",
		"1",
		"-4.6666666666666666666666666666666666666667",
		"-2.8",
		"by zero",
	],
	["1.5", "0.5", "-0.2142857142857142857142857142857142857143", "1", "0.6", "by zero"],
	[
		"2.5",
		"0.8333333333333333333333333333333333333333",
		"-0.3571428571428571428571428571428571428571",
		"1.6666666666666666666666666666666666666667",
		"1",
		"by zero",
	],
	["0", "0", "0", "0", "0", "by zero"],
];

const REMAINDERS: Answers = [
	["0", "1", "1", "1", "1", "by zero"],
	["0", "0", "3", "0", "0.5", "by zero"],
	["0", "-1", "0", "-1", "-2", "by zero"],
	["0.5", "1.5", "1.5", "0", "1.5", "by zero"],
	["0.5", "2.5", "2.5", "1", "0", "by zero"],
	["0", "0", "0", "0", "0", "by zero"],
];

type Answers = [[&'static str; 6]; 6];

fn decimal_type(precision: u8, scale: u8) -> ValueType {
	ValueType::decimal(Precision::new(precision), Scale::new(scale))
}

fn policies() -> Vec<(&'static str, Option<TargetColumn>)> {
	let target = |strategy| TargetColumn::Partial {
		source_name: None,
		column_name: Some("out".to_string()),
		column_type: TypeSpec::bare(ValueType::Int32),
		properties: vec![ColumnPropertyKind::Saturation(strategy)],
	};
	vec![
		("no target", None),
		("error", Some(target(ColumnSaturationStrategy::Error))),
		("none", Some(target(ColumnSaturationStrategy::None))),
	]
}

fn answer_of(result: Result<Value, ValueError>) -> String {
	match result {
		Ok(Value::Decimal(value)) => format!("{} at scale {}", value.normalize(), value.scale()),
		Ok(Value::None {
			..
		}) => "none".to_string(),
		Ok(other) => format!("{other:?}"),
		Err(error) => error.code.to_string(),
	}
}

#[test]
fn a_decimal_cell_at_another_scale_is_read_at_the_declared_scale() {
	// A row cell at a lower scale than its column must be rescaled first, otherwise division rounds differently.
	let env = Env::new();
	let off_scale = |unscaled: i128, scale: u8| {
		Value::Decimal(Decimal::from_parts(I256::new(unscaled), scale, Precision::MAX).unwrap())
	};
	let cells = [
		off_scale(1, 0),
		off_scale(3, 0),
		off_scale(-7, 0),
		off_scale(15, 1),
		off_scale(25, 1),
		off_scale(0, 0),
	];
	let types = [
		(decimal_type(10, 2), [2, 2, 4, 6, 2], &QUOTIENTS_AT_SCALE_6),
		(decimal_type(38, 6), [6, 6, 12, 6, 6], &QUOTIENTS_AT_SCALE_6),
		(decimal_type(76, 40), [40, 40, 6, 40, 40], &QUOTIENTS_AT_SCALE_40),
	];
	for (value_type, scales, quotients) in types {
		let input = batch(vec![col("a", value_type.clone(), vec![]), col("b", value_type.clone(), vec![])]);
		for (policy, target) in policies() {
			let mut ctx = env.ctx();
			ctx.target = target;
			let tables = [&SUMS, &DIFFERENCES, &PRODUCTS, quotients, &REMAINDERS];
			for ((op, scale), table) in ARITH_OPS.into_iter().zip(scales).zip(tables) {
				let expression = arith(op, column("a"), column("b"));
				let tree = Tree::resolve(&expression, &Layout::of(&input.layout), &ctx).unwrap();
				assert_eq!(tree.reads(), [0, 1]);
				for (l, left) in cells.iter().enumerate() {
					for (r, right) in cells.iter().enumerate() {
						let expected = match (table[l][r], policy) {
							("by zero", "none") => "none".to_string(),
							("by zero", _) => "NUMBER_007".to_string(),
							(value, _) => format!("{value} at scale {scale}"),
						};
						let row = Row::new(
							Default::default(),
							[left.clone(), right.clone()].into_iter().collect(),
						);
						assert_eq!(
							answer_of(tree.eval(&row, ctx.statement)),
							expected,
							"{value_type} {op} {value_type}, policy {policy}: {left:?} {op} {right:?}"
						);
					}
				}
			}
		}
	}
}
