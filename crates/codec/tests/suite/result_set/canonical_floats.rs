// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::slice::from_ref;

use reifydb_codec::result_set::{
	ResultSet, decode::decode_result_sets, encode::encode_result_sets, format::Encoding, options::EncodeOptions,
};
use reifydb_testing_core::rows::row_values;
use reifydb_value::value::{Value, value_type::ValueType};

use crate::result_set::common::{ColumnData, data, result_set_of};

const ENCODINGS: [Encoding; 4] = [Encoding::Plain, Encoding::Rle, Encoding::Delta, Encoding::DeltaRle];

const SENTINEL_F64: u64 = 0x4142_4344_4546_4748;

const SENTINEL_F32: u32 = 0x4142_4344;

fn encoded(column: ColumnData, encoding: Encoding) -> Vec<u8> {
	let result_set = result_set_of(vec![("c", column)]);
	let forced =
		encode_result_sets(from_ref(&result_set), &EncodeOptions::forced(encoding)).expect("encode failed");
	if encoding != Encoding::Plain {
		let plain = encode_result_sets(from_ref(&result_set), &EncodeOptions::none()).expect("encode failed");
		assert!(
			forced.len() < plain.len(),
			"{encoding:?} fell back to plain, so its decode site was not reached"
		);
	}
	forced
}

fn patched(mut bytes: Vec<u8>, from: &[u8], to: &[u8], expected: usize) -> Vec<u8> {
	// A sentinel found more or fewer times than stored would patch header bytes or leave a row unpatched.
	let mut found = 0;
	let mut at = 0;
	while at + from.len() <= bytes.len() {
		match &bytes[at..at + from.len()] == from {
			true => {
				bytes[at..at + from.len()].copy_from_slice(to);
				found += 1;
				at += from.len();
			}
			false => at += 1,
		}
	}
	assert_eq!(found, expected, "the sentinel must appear exactly once per stored value");
	bytes
}

fn decoded(bytes: &[u8]) -> ResultSet {
	let mut decoded = decode_result_sets(bytes).expect("decode failed");
	assert_eq!(decoded.len(), 1);
	decoded.remove(0)
}

fn stored_copies(encoding: Encoding, rows: usize) -> usize {
	match encoding {
		Encoding::Plain => rows,
		_ => 1,
	}
}

fn f64_rbcf(encoding: Encoding, rows: Vec<f64>, sentinels: usize, bits: u64) -> ResultSet {
	let column = data(ValueType::Float64, rows.into_iter().map(Value::float64));
	let bytes = encoded(column, encoding);
	decoded(&patched(bytes, &SENTINEL_F64.to_le_bytes(), &bits.to_le_bytes(), stored_copies(encoding, sentinels)))
}

fn f32_rbcf(encoding: Encoding, rows: Vec<f32>, sentinels: usize, bits: u32) -> ResultSet {
	let column = data(ValueType::Float32, rows.into_iter().map(Value::float32));
	let bytes = encoded(column, encoding);
	decoded(&patched(bytes, &SENTINEL_F32.to_le_bytes(), &bits.to_le_bytes(), stored_copies(encoding, sentinels)))
}

fn f64_rows(encoding: Encoding) -> (Vec<f64>, usize) {
	let sentinel = f64::from_bits(SENTINEL_F64);
	match encoding {
		Encoding::Rle => {
			let mut rows = vec![1.5; 63];
			rows.push(sentinel);
			(rows, 1)
		}
		_ => (vec![sentinel; 64], 64),
	}
}

fn f32_rows(encoding: Encoding) -> (Vec<f32>, usize) {
	let sentinel = f32::from_bits(SENTINEL_F32);
	match encoding {
		Encoding::Rle => {
			let mut rows = vec![1.5; 63];
			rows.push(sentinel);
			(rows, 1)
		}
		_ => (vec![sentinel; 64], 64),
	}
}

fn f64_bits(result_set: &ResultSet) -> Vec<Option<u64>> {
	row_values(&result_set.layout, &result_set.rows, "c")
		.into_iter()
		.map(|value| match value {
			Value::Float64(value) => Some(value.value().to_bits()),
			Value::None {
				..
			} => None,
			other => panic!("a float64 column holds {other:?}"),
		})
		.collect()
}

fn f32_bits(result_set: &ResultSet) -> Vec<Option<u32>> {
	row_values(&result_set.layout, &result_set.rows, "c")
		.into_iter()
		.map(|value| match value {
			Value::Float32(value) => Some(value.value().to_bits()),
			Value::None {
				..
			} => None,
			other => panic!("a float32 column holds {other:?}"),
		})
		.collect()
}

fn nan_expected<T: Copy>(encoding: Encoding, one_and_a_half: T) -> Vec<Option<T>> {
	match encoding {
		Encoding::Rle => {
			let mut expected = vec![Some(one_and_a_half); 63];
			expected.push(None);
			expected
		}
		_ => vec![None; 64],
	}
}

#[test]
fn decode_canonicalizes_float64_in_every_encoding() {
	// Stored data may hold -0.0 or any NaN, so every decode site must canonicalize or compare splits zero.
	let negative_nan = f64::NAN.to_bits() | 0x8000_0000_0000_0000;
	for encoding in ENCODINGS {
		let sentinel = vec![f64::from_bits(SENTINEL_F64); 64];
		let zero = f64_rbcf(encoding, sentinel, 64, (-0.0f64).to_bits());
		assert_eq!(f64_bits(&zero), vec![Some(0.0f64.to_bits()); 64], "{encoding:?}: -0.0 must decode as 0.0");

		let (rows, sentinels) = f64_rows(encoding);
		let nan = f64_rbcf(encoding, rows, sentinels, negative_nan);
		assert_eq!(
			f64_bits(&nan),
			nan_expected(encoding, 1.5f64.to_bits()),
			"{encoding:?}: a negative NaN must decode as none"
		);
	}
}

#[test]
fn decode_canonicalizes_float32_in_every_encoding() {
	// Stored data may hold -0.0 or any NaN, so every decode site must canonicalize or compare splits zero.
	let negative_nan = f32::NAN.to_bits() | 0x8000_0000;
	for encoding in ENCODINGS {
		let sentinel = vec![f32::from_bits(SENTINEL_F32); 64];
		let zero = f32_rbcf(encoding, sentinel, 64, (-0.0f32).to_bits());
		assert_eq!(f32_bits(&zero), vec![Some(0.0f32.to_bits()); 64], "{encoding:?}: -0.0 must decode as 0.0");

		let (rows, sentinels) = f32_rows(encoding);
		let nan = f32_rbcf(encoding, rows, sentinels, negative_nan);
		assert_eq!(
			f32_bits(&nan),
			nan_expected(encoding, 1.5f32.to_bits()),
			"{encoding:?}: a negative NaN must decode as none"
		);
	}
}
