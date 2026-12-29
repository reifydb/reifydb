// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{slice::from_ref, sync::Arc};

use reifydb_codec::{
	result_set::{
		ResultSet, decode::decode_result_sets, encode::encode_result_sets, format::Encoding,
		options::EncodeOptions, rows::Rows,
	},
	row::{layout::RowLayout, view::Row},
};
use reifydb_runtime::context::rng::Rng;
use reifydb_testing_core::rows::typed_columns;
use reifydb_value::value::{
	Value,
	blob::Blob,
	date::Date,
	value_type::{ValueType, field::FieldType},
};
use smallvec::SmallVec;

const SEEDS: u64 = 512;

const SCALARS: &[ValueType] = &[
	ValueType::Bool,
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
	ValueType::Float32,
	ValueType::Float64,
	ValueType::Utf8,
	ValueType::Blob,
	ValueType::Date,
];

struct Draw(Rng);

impl Draw {
	fn new(seed: u64) -> Self {
		Draw(Rng::seeded(seed))
	}

	fn below(&self, bound: usize) -> usize {
		let bytes = self.0.bytes_16();
		(u64::from_le_bytes(bytes[..8].try_into().unwrap()) % bound as u64) as usize
	}

	fn chance(&self, percent: usize) -> bool {
		self.below(100) < percent
	}
}

enum Shape {
	Plain(ValueType),
	Optional(ValueType),
	AllNone(ValueType),
	Any,
	AnyAllNone,
	OptionalAny,
}

fn scalar(draw: &Draw, value_type: &ValueType, row: usize) -> Value {
	let small = match draw.chance(50) {
		true => row as i64,
		false => draw.below(4) as i64,
	};
	match value_type {
		ValueType::Bool => Value::Bool(small % 2 == 0),
		ValueType::Int8 => Value::Int8((small % 100) as i8 - 50),
		ValueType::Int16 => Value::Int16(small as i16 * 7 - 30),
		ValueType::Int32 => Value::Int32(small as i32 * 1_000 - 2),
		ValueType::Int64 => Value::Int64(small * 1_000_000 - 5),
		ValueType::Int128 => Value::Int128(small as i128 * i64::MAX as i128),
		ValueType::Uint8 => Value::Uint8((small % 200) as u8),
		ValueType::Uint16 => Value::Uint16(small as u16 * 3),
		ValueType::Uint32 => Value::Uint32(small as u32 * 11),
		ValueType::Uint64 => Value::Uint64(small as u64 * 13),
		ValueType::Uint128 => Value::Uint128(small as u128 * u64::MAX as u128),
		ValueType::Float32 => Value::float32(small as f32 * 0.5),
		ValueType::Float64 => Value::float64(small as f64 * -1.25),
		ValueType::Utf8 => Value::Utf8("v".repeat(small as usize % 5)),
		ValueType::Blob => Value::Blob(Blob::new(vec![small as u8; small as usize % 4])),
		ValueType::Date => Value::Date(Date::from_days_since_epoch(small as i32 * 30 - 100).unwrap()),
		other => panic!("generator has no scalar for {other:?}"),
	}
}

fn optional(value_type: ValueType) -> FieldType {
	FieldType {
		optional: true,
		..FieldType::from(value_type)
	}
}

fn column(draw: &Draw, rows: usize) -> (FieldType, Vec<Value>) {
	let base = SCALARS[draw.below(SCALARS.len())].clone();
	let shape = match draw.below(6) {
		0 => Shape::Plain(base),
		1 => Shape::Optional(base),
		2 => Shape::AllNone(base),
		3 => Shape::Any,
		4 => Shape::AnyAllNone,
		_ => Shape::OptionalAny,
	};
	let none_percent = draw.below(101);
	let present_any = |row: usize| Value::Any(Box::new(scalar(draw, &SCALARS[draw.below(SCALARS.len())], row)));
	let any_cell = |row: usize| match draw.chance(none_percent) {
		true => Value::none_of(ValueType::Any),
		false => present_any(row),
	};
	match shape {
		Shape::Plain(base) => {
			(FieldType::from(base.clone()), (0..rows).map(|row| scalar(draw, &base, row)).collect())
		}
		Shape::Optional(base) => (
			optional(base.clone()),
			(0..rows)
				.map(|row| match draw.chance(none_percent) {
					true => Value::none_of(base.clone()),
					false => scalar(draw, &base, row),
				})
				.collect(),
		),
		Shape::AllNone(base) => {
			(optional(base.clone()), (0..rows).map(|_| Value::none_of(base.clone())).collect())
		}
		Shape::Any => (FieldType::from(ValueType::Any), (0..rows).map(present_any).collect()),
		Shape::AnyAllNone => {
			(optional(ValueType::Any), (0..rows).map(|_| Value::none_of(ValueType::Any)).collect())
		}
		Shape::OptionalAny => (optional(ValueType::Any), (0..rows).map(any_cell).collect()),
	}
}

fn random_result_set(draw: &Draw) -> ResultSet {
	let rows = match draw.below(4) {
		0 => 0,
		1 => 1,
		_ => 2 + draw.below(40),
	};
	let width = match rows {
		0 => draw.below(4),
		_ => 1 + draw.below(4),
	};
	let columns: Vec<(FieldType, Vec<Value>)> = (0..width).map(|_| column(draw, rows)).collect();
	ResultSet {
		layout: Arc::new(
			RowLayout::overlay(
				columns.iter()
					.enumerate()
					.map(|(i, (field_type, _))| (format!("c{i}"), field_type.clone())),
			)
			.unwrap(),
		),
		rows: Rows::new(
			(0..rows)
				.map(|row| {
					Row::new(
						SmallVec::new(),
						columns.iter().map(|(_, values)| values[row].clone()).collect(),
					)
				})
				.collect(),
		),
		op: None,
	}
}

fn random_options(draw: &Draw) -> EncodeOptions {
	match draw.below(7) {
		0 => EncodeOptions::none(),
		1 => EncodeOptions::default(),
		2 => EncodeOptions::forced(Encoding::Plain),
		3 => EncodeOptions::forced(Encoding::Dict),
		4 => EncodeOptions::forced(Encoding::Rle),
		5 => EncodeOptions::forced(Encoding::Delta),
		_ => EncodeOptions::forced(Encoding::DeltaRle),
	}
}

fn decode_single(bytes: &[u8]) -> Result<ResultSet, String> {
	let mut result_sets = decode_result_sets(bytes).map_err(|err| format!("decode failed: {err}"))?;
	match result_sets.len() {
		1 => Ok(result_sets.remove(0)),
		n => Err(format!("decoded {n} result sets, expected exactly one")),
	}
}

fn check(seed: u64) -> Result<(), String> {
	let draw = Draw::new(seed);
	let input = random_result_set(&draw);
	let options = random_options(&draw);
	let context = |err: String| {
		format!(
			"seed {seed} {:?}: {err}\ninput {:?}",
			options.force_encoding,
			typed_columns(&input.layout, &input.rows)
		)
	};
	let first = encode_result_sets(from_ref(&input), &options)
		.map_err(|err| context(format!("encode failed: {err}")))?;
	let decoded = decode_single(&first).map_err(context)?;
	if decoded.rows.len() != input.rows.len() {
		return Err(context(format!("decoded {} rows", decoded.rows.len())));
	}
	let (expected, actual) =
		(typed_columns(&input.layout, &input.rows), typed_columns(&decoded.layout, &decoded.rows));
	if expected != actual {
		return Err(context(format!("decoded columns {actual:?}")));
	}
	let second = encode_result_sets(from_ref(&decoded), &options)
		.map_err(|err| context(format!("re-encode failed: {err}")))?;
	if first != second {
		return Err(context("re-encoded bytes differ from the first encoding".to_string()));
	}
	Ok(())
}

#[test]
fn random_result_sets_round_trip_with_stable_bytes() {
	// Decode then re-encode must keep every byte and every typed none, otherwise relays corrupt or reject result
	// sets.
	let failures: Vec<String> = (0..SEEDS).filter_map(|seed| check(seed).err()).collect();
	assert!(
		failures.is_empty(),
		"{} of {SEEDS} seeds failed, first:\n{}",
		failures.len(),
		failures.first().map_or("", String::as_str)
	);
}

#[test]
fn generator_reaches_any_columns_holding_none() {
	// Without result sets whose optional Any column holds a none the round trip cannot catch a dropped mask.
	let hits = (0..SEEDS)
		.filter(|seed| {
			let result_set = random_result_set(&Draw::new(*seed));
			typed_columns(&result_set.layout, &result_set.rows).iter().any(|(_, field_type, values)| {
				field_type.value_type == ValueType::Any
					&& field_type.optional && values.iter().any(|value| matches!(value, Value::None { .. }))
			})
		})
		.count();
	assert!(hits >= 50, "only {hits} of {SEEDS} seeds hold a none in an optional Any column");
}
