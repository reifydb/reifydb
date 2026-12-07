// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use arrow_array::{ArrayRef, RecordBatch};
use arrow_buffer::i256;
use arrow_schema::FieldRef;
use reifydb_codec::row::view::Row;
use reifydb_core::{
	expression::{Expression, compound::PrefixOperator},
	interface::{
		catalog::property::{ColumnPropertyKind, ColumnSaturationStrategy},
		evaluate::TargetColumn,
	},
	value::column::{
		arith::{
			add::add_columns, context::ArithContext, div::div_columns, mul::mul_columns, rem::rem_columns,
			sub::sub_columns,
		},
		builder::ColumnBuilder,
		factory,
	},
};
use reifydb_evaluate::{
	expression::{
		compare::{Equal, GreaterThan, GreaterThanEqual, LessThan, LessThanEqual, NotEqual, compare_columns},
		prefix::prefix_apply,
	},
	tree::{Layout, Tree},
};
use reifydb_value::{
	error::{BinaryOp, IntoDiagnostic, TypeError, ValueError},
	fragment::Fragment,
	value::{
		Value,
		column_view::ColumnView,
		constraint::{precision::Precision, scale::Scale},
		decimal::{Decimal, unscaled},
		ordered_f32::OrderedF32,
		ordered_f64::OrderedF64,
		value_type::ValueType,
	},
};

use crate::{
	common::{ARITH_OPS, COMPARE_OPS, Env, arith, batch, column, compare, frag, none, prefix},
	row_of,
};

fn decimal_type(precision: u8, scale: u8) -> ValueType {
	ValueType::decimal(Precision::new(precision), Scale::new(scale))
}

fn numeric_types() -> Vec<ValueType> {
	vec![
		ValueType::Float32,
		ValueType::Float64,
		ValueType::Int8,
		ValueType::Int16,
		ValueType::Int32,
		ValueType::Int64,
		ValueType::Int128,
		ValueType::Uint8,
		ValueType::Uint16,
		ValueType::Uint32,
		ValueType::Uint64,
		ValueType::Uint128,
		decimal_type(1, 0),
		decimal_type(5, 3),
		decimal_type(10, 2),
		decimal_type(38, 6),
		decimal_type(39, 0),
		decimal_type(76, 0),
		decimal_type(76, 40),
	]
}

fn decimal_edges(precision: u8, scale: u8) -> Vec<Value> {
	// Every edge is kept only if it fits the type, otherwise the column builder would widen the column type.
	let max = unscaled::pow10(precision).unwrap().wrapping_sub(i256::ONE);
	let one = unscaled::pow10(scale).unwrap();
	let half = unscaled::pow10(scale.saturating_sub(1)).unwrap().wrapping_mul(i256::from_i128(5));
	let candidates = [
		i256::ZERO,
		one,
		one.wrapping_neg(),
		i256::ONE,
		i256::ONE.wrapping_neg(),
		half,
		half.wrapping_neg(),
		i256::from_i128(3),
		i256::from_i128(-7),
		max,
		max.wrapping_neg(),
		max.wrapping_sub(i256::ONE),
		max.wrapping_div(i256::from_i128(3)),
	];
	let mut edges: Vec<Value> = Vec::new();
	for candidate in candidates {
		let Some(decimal) = Decimal::from_parts(candidate, scale) else {
			continue;
		};
		let value = Value::Decimal(decimal);
		if candidate.wrapping_abs() <= max && !edges.contains(&value) {
			edges.push(value);
		}
	}
	edges
}

fn edges(value_type: &ValueType) -> Vec<Value> {
	macro_rules! signed {
		($variant:ident, $native:ty) => {
			[
				0,
				1,
				-1,
				2,
				-2,
				7,
				-10,
				<$native>::MIN,
				<$native>::MIN + 1,
				<$native>::MAX,
				<$native>::MAX - 1,
			]
			.into_iter()
			.map(Value::$variant)
			.collect()
		};
	}
	macro_rules! unsigned {
		($variant:ident, $native:ty) => {
			[0, 1, 2, 7, 10, <$native>::MAX / 2, <$native>::MAX / 2 + 1, <$native>::MAX - 1, <$native>::MAX]
				.into_iter()
				.map(Value::$variant)
				.collect()
		};
	}
	match value_type {
		ValueType::Float32 => [
			0.0,
			1.0,
			-1.0,
			0.5,
			-2.5,
			3.0,
			1e30,
			-1e30,
			f32::MAX,
			f32::MIN,
			f32::MIN_POSITIVE,
			f32::EPSILON,
		]
		.into_iter()
		.map(|value| Value::Float32(OrderedF32::try_from(value).unwrap()))
		.collect(),
		ValueType::Float64 => [
			0.0,
			1.0,
			-1.0,
			0.5,
			-2.5,
			3.0,
			1e300,
			-1e300,
			f64::MAX,
			f64::MIN,
			f64::MIN_POSITIVE,
			f64::EPSILON,
		]
		.into_iter()
		.map(|value| Value::Float64(OrderedF64::try_from(value).unwrap()))
		.collect(),
		ValueType::Int8 => signed!(Int8, i8),
		ValueType::Int16 => signed!(Int16, i16),
		ValueType::Int32 => signed!(Int32, i32),
		ValueType::Int64 => signed!(Int64, i64),
		ValueType::Int128 => signed!(Int128, i128),
		ValueType::Uint8 => unsigned!(Uint8, u8),
		ValueType::Uint16 => unsigned!(Uint16, u16),
		ValueType::Uint32 => unsigned!(Uint32, u32),
		ValueType::Uint64 => unsigned!(Uint64, u64),
		ValueType::Uint128 => unsigned!(Uint128, u128),
		ValueType::Decimal {
			precision,
			scale,
		} => decimal_edges(precision.value(), scale.value()),
		other => panic!("no edge values for {other}"),
	}
}

fn with_none(value_type: &ValueType) -> Vec<Value> {
	let mut values = edges(value_type);
	values.push(Value::None {
		inner: value_type.clone(),
	});
	values
}

fn column_of(name: &str, value_type: &ValueType, values: impl IntoIterator<Item = Value>) -> (FieldRef, ArrayRef) {
	let mut builder = ColumnBuilder::with_capacity(value_type.clone(), 1);
	for value in values {
		match value {
			Value::None {
				..
			} => builder.push_none(),
			value => builder.push_value(value),
		}
	}
	builder.finish(name)
}

fn one_row(field: &FieldRef, value_type: &ValueType, value: &Value) -> (FieldRef, ArrayRef) {
	// The oracle input is a fresh one row column under the batch field, the shape the interpreter fed the kernel.
	let (_, array) = column_of(field.name(), value_type, [value.clone()]);
	assert_eq!(array.data_type(), field.data_type(), "{value:?} widened {value_type}");
	(field.clone(), array)
}

fn policies() -> Vec<(&'static str, Option<TargetColumn>)> {
	let target = |strategy| TargetColumn::Partial {
		source_name: None,
		column_name: Some("out".to_string()),
		column_type: ValueType::Int32,
		properties: vec![ColumnPropertyKind::Saturation(strategy)],
	};
	vec![
		("no target", None),
		("error", Some(target(ColumnSaturationStrategy::Error))),
		("none", Some(target(ColumnSaturationStrategy::None))),
	]
}

fn kernel_arith(
	op: &str,
	arith: &ArithContext,
	left: &(FieldRef, ArrayRef),
	right: &(FieldRef, ArrayRef),
	fragment: &Fragment,
) -> Result<(FieldRef, ArrayRef), ValueError> {
	let fragment = || fragment.clone();
	match op {
		"+" => add_columns(arith, left, right, fragment),
		"-" => sub_columns(arith, left, right, fragment),
		"*" => mul_columns(arith, left, right, fragment),
		"/" => div_columns(arith, left, right, fragment),
		"%" => rem_columns(arith, left, right, fragment),
		other => panic!("no arithmetic operator {other}"),
	}
}

fn kernel_compare(
	op: &str,
	left: &(FieldRef, ArrayRef),
	right: &(FieldRef, ArrayRef),
	fragment: &Fragment,
) -> Result<(FieldRef, ArrayRef), ValueError> {
	let error = |operator: BinaryOp| {
		move |fragment, left, right| {
			TypeError::BinaryOperatorNotApplicable {
				operator,
				left,
				right,
				fragment,
			}
			.into_diagnostic()
		}
	};
	let fragment = fragment.clone();
	match op {
		"==" => compare_columns::<Equal>(left, right, fragment, error(BinaryOp::Equal)),
		"!=" => compare_columns::<NotEqual>(left, right, fragment, error(BinaryOp::NotEqual)),
		"<" => compare_columns::<LessThan>(left, right, fragment, error(BinaryOp::LessThan)),
		"<=" => compare_columns::<LessThanEqual>(left, right, fragment, error(BinaryOp::LessThanEqual)),
		">" => compare_columns::<GreaterThan>(left, right, fragment, error(BinaryOp::GreaterThan)),
		">=" => compare_columns::<GreaterThanEqual>(left, right, fragment, error(BinaryOp::GreaterThanEqual)),
		other => panic!("no compare operator {other}"),
	}
}

fn answer(result: Result<(FieldRef, ArrayRef), ValueError>) -> String {
	match result {
		Ok(column) => {
			assert_eq!(column.1.len(), 1);
			format!("{:?}", ColumnView::try_from(&column).unwrap().get_value(0))
		}
		Err(error) => format!("{error:?}"),
	}
}

fn answer_of(result: Result<Value, ValueError>) -> String {
	match result {
		Ok(value) => format!("{value:?}"),
		Err(error) => format!("{error:?}"),
	}
}

struct Tally {
	cases: usize,
	errors: usize,
	nones: usize,
	differences: Vec<String>,
}

impl Tally {
	fn new() -> Self {
		Self {
			cases: 0,
			errors: 0,
			nones: 0,
			differences: Vec::new(),
		}
	}

	fn check(&mut self, what: impl Fn() -> String, tree: String, kernel: String) {
		self.cases += 1;
		if kernel.starts_with("ValueError") {
			self.errors += 1;
		}
		if kernel.starts_with("None") {
			self.nones += 1;
		}
		if tree != kernel {
			self.differences.push(format!("{}\n  tree:   {tree}\n  kernel: {kernel}", what()));
		}
	}

	fn finish(self, name: &str) {
		println!(
			"{name}: {} cases, {} kernel errors, {} kernel nones, {} differences",
			self.cases,
			self.errors,
			self.nones,
			self.differences.len()
		);
		assert!(
			self.differences.is_empty(),
			"{} of {} cases differ, first ones:\n{}",
			self.differences.len(),
			self.cases,
			self.differences.iter().take(20).cloned().collect::<Vec<_>>().join("\n")
		);
	}
}

fn pairs_batch(left_type: &ValueType, right_type: &ValueType) -> (RecordBatch, Vec<(Value, Value)>) {
	let mut rows = Vec::new();
	for left in with_none(left_type) {
		for right in with_none(right_type) {
			rows.push((left.clone(), right));
		}
	}
	let input = batch(vec![
		column_of("a", left_type, rows.iter().map(|(left, _)| left.clone())),
		column_of("b", right_type, rows.iter().map(|(_, right)| right.clone())),
	]);
	(input, rows)
}

#[test]
fn per_value_arithmetic_answers_what_the_one_row_kernel_answers() {
	// A per-value result that differs from the column kernel on any pair, policy or edge would change RQL results.
	let env = Env::new();
	let mut tally = Tally::new();
	let types = numeric_types();
	for left_type in &types {
		for right_type in &types {
			let (input, rows) = pairs_batch(left_type, right_type);
			let schema = input.schema();
			let (left_field, right_field) = (schema.field(0).clone(), schema.field(1).clone());
			let (left_field, right_field) = (FieldRef::new(left_field), FieldRef::new(right_field));
			for (policy, target) in policies() {
				let mut ctx = env.ctx(input.clone());
				ctx.target = target;
				for op in ARITH_OPS {
					let expression = arith(op, column("a"), column("b"));
					let fragment = expression.full_fragment_owned();
					let tree =
						Tree::resolve(&expression, &Layout::of(schema.clone()), &ctx).unwrap();
					for (index, (left, right)) in rows.iter().enumerate() {
						let kernel = kernel_arith(
							op,
							&ctx.arith(),
							&one_row(&left_field, left_type, left),
							&one_row(&right_field, right_type, right),
							&fragment,
						);
						tally.check(
							|| {
								format!(
									"{left_type} {op} {right_type}, policy {policy}: {left:?} {op} {right:?}"
								)
							},
							answer_of(
								tree.eval(&row_of(&tree, &input, index), ctx.statement),
							),
							answer(kernel),
						);
					}
				}
			}
		}
	}
	tally.finish("arithmetic");
}

#[test]
fn an_untyped_none_side_answers_what_the_one_row_kernel_answers() {
	// An untyped none must give a none of the other side's type on every row, otherwise typed nones drift.
	let env = Env::new();
	let mut tally = Tally::new();
	for value_type in &numeric_types() {
		let values = with_none(value_type);
		let input = batch(vec![column_of("a", value_type, values.clone())]);
		let schema = input.schema();
		let field = FieldRef::new(schema.field(0).clone());
		let untyped = factory::none("none", 1);
		for (policy, target) in policies() {
			let mut ctx = env.ctx(input.clone());
			ctx.target = target;
			for op in ARITH_OPS {
				for none_on_left in [true, false] {
					let expression = match none_on_left {
						true => arith(op, none(), column("a")),
						false => arith(op, column("a"), none()),
					};
					let fragment = expression.full_fragment_owned();
					let tree =
						Tree::resolve(&expression, &Layout::of(schema.clone()), &ctx).unwrap();
					for (index, value) in values.iter().enumerate() {
						let typed = one_row(&field, value_type, value);
						let kernel = match none_on_left {
							true => kernel_arith(
								op,
								&ctx.arith(),
								&untyped,
								&typed,
								&fragment,
							),
							false => kernel_arith(
								op,
								&ctx.arith(),
								&typed,
								&untyped,
								&fragment,
							),
						};
						tally.check(
							|| {
								format!(
									"{value_type} {op} untyped none (none on left {none_on_left}), policy {policy}: {value:?}"
								)
							},
							answer_of(
								tree.eval(&row_of(&tree, &input, index), ctx.statement),
							),
							answer(kernel),
						);
					}
				}
			}
		}
	}
	tally.finish("untyped none");
}

#[test]
fn per_value_prefix_answers_what_the_one_row_kernel_answers() {
	// A per-value minus or plus that differs from the kernel would change the sign, the type or the range error.
	let env = Env::new();
	let mut tally = Tally::new();
	for value_type in &numeric_types() {
		let values = with_none(value_type);
		let input = batch(vec![column_of("a", value_type, values.clone())]);
		let schema = input.schema();
		let field = FieldRef::new(schema.field(0).clone());
		let ctx = env.ctx(input.clone());
		for operator in [PrefixOperator::Minus(frag("-")), PrefixOperator::Plus(frag("+"))] {
			let expression = prefix(operator.clone(), column("a"));
			let Expression::Prefix(inner) = &expression else {
				panic!("the helper builds a prefix expression");
			};
			let fragment = inner.full_fragment_owned();
			let tree = Tree::resolve(&expression, &Layout::of(schema.clone()), &ctx).unwrap();
			for (index, value) in values.iter().enumerate() {
				let kernel = prefix_apply(&one_row(&field, value_type, value), &operator, &fragment);
				tally.check(
					|| format!("{operator} {value_type}: {value:?}"),
					answer_of(tree.eval(&row_of(&tree, &input, index), ctx.statement)),
					answer(kernel),
				);
			}
		}
	}
	tally.finish("prefix");
}

#[test]
fn per_value_compare_answers_what_the_one_row_kernel_answers() {
	// A per-value compare of mixed integer types that differs from the kernel would flip a filter.
	let env = Env::new();
	let mut tally = Tally::new();
	let types = numeric_types();
	for left_type in &types {
		for right_type in &types {
			let (input, rows) = pairs_batch(left_type, right_type);
			let schema = input.schema();
			let (left_field, right_field) =
				(FieldRef::new(schema.field(0).clone()), FieldRef::new(schema.field(1).clone()));
			let ctx = env.ctx(input.clone());
			for op in COMPARE_OPS {
				let expression = compare(op, column("a"), column("b"));
				let fragment = expression.full_fragment_owned();
				let tree = Tree::resolve(&expression, &Layout::of(schema.clone()), &ctx).unwrap();
				for (index, (left, right)) in rows.iter().enumerate() {
					let kernel = kernel_compare(
						op,
						&one_row(&left_field, left_type, left),
						&one_row(&right_field, right_type, right),
						&fragment,
					);
					tally.check(
						|| format!("{left_type} {op} {right_type}: {left:?} {op} {right:?}"),
						answer_of(tree.eval(&row_of(&tree, &input, index), ctx.statement)),
						answer(kernel),
					);
				}
			}
		}
	}
	tally.finish("compare");
}

#[test]
fn a_decimal_cell_at_another_scale_is_read_at_the_declared_scale() {
	// A row cell at a lower scale than its column must be rescaled first, otherwise division rounds differently.
	let env = Env::new();
	let mut tally = Tally::new();
	let off_scale = |unscaled: i128, scale: u8| {
		Value::Decimal(Decimal::from_parts(i256::from_i128(unscaled), scale).unwrap())
	};
	let cells = [
		off_scale(1, 0),
		off_scale(3, 0),
		off_scale(-7, 0),
		off_scale(15, 1),
		off_scale(25, 1),
		off_scale(0, 0),
	];
	for value_type in [decimal_type(10, 2), decimal_type(38, 6), decimal_type(76, 40)] {
		let input = batch(vec![
			column_of("a", &value_type, edges(&value_type)),
			column_of("b", &value_type, edges(&value_type)),
		]);
		let schema = input.schema();
		let (left_field, right_field) =
			(FieldRef::new(schema.field(0).clone()), FieldRef::new(schema.field(1).clone()));
		for (policy, target) in policies() {
			let mut ctx = env.ctx(input.clone());
			ctx.target = target;
			for op in ARITH_OPS {
				let expression = arith(op, column("a"), column("b"));
				let fragment = expression.full_fragment_owned();
				let tree = Tree::resolve(&expression, &Layout::of(schema.clone()), &ctx).unwrap();
				assert_eq!(tree.reads(), [0, 1]);
				for left in &cells {
					for right in &cells {
						let kernel = kernel_arith(
							op,
							&ctx.arith(),
							&one_row(&left_field, &value_type, left),
							&one_row(&right_field, &value_type, right),
							&fragment,
						);
						let row = Row::new(
							Default::default(),
							[left.clone(), right.clone()].into_iter().collect(),
						);
						tally.check(
							|| {
								format!(
									"{value_type} {op} {value_type}, policy {policy}: {left:?} {op} {right:?}"
								)
							},
							answer_of(tree.eval(&row, ctx.statement)),
							answer(kernel),
						);
					}
				}
			}
		}
	}
	tally.finish("off scale decimal cells");
}
