// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{iter::repeat_n, slice::from_ref, sync::Arc};

use reifydb_codec::{
	frame::{
		Frame,
		decode::decode_frames,
		encode::encode_frames,
		format::{Encoding, FRAME_HEADER_SIZE, MESSAGE_HEADER_SIZE},
		options::EncodeOptions,
	},
	row::{layout::RowLayout, view::Row},
};
use reifydb_testing_flow::rows::typed_columns;
use reifydb_value::value::{Value, dictionary::DictionaryEntryId, value_type::ValueType};
use smallvec::{SmallVec, smallvec};

const FIRST_COLUMN_ENCODING_BYTE: usize = MESSAGE_HEADER_SIZE + FRAME_HEADER_SIZE + 1;

const NUMERIC_ENCODINGS: [Encoding; 4] = [Encoding::Plain, Encoding::Rle, Encoding::Delta, Encoding::DeltaRle];

const INT128_EXTREMES: [i128; 4] = [i128::MIN, -1, 0, i128::MAX];

const UINT128_BOUNDARIES: [u128; 4] = [0, 1 << 64, 1 << 127, u128::MAX];

const PAD: usize = 3;

fn frame(value_type: ValueType, values: Vec<Value>) -> Frame {
	Frame {
		layout: Arc::new(RowLayout::overlay([("c".to_string(), value_type.into())]).unwrap()),
		rows: values.into_iter().map(|value| Row::new(SmallVec::new(), smallvec![value])).collect(),
		op: None,
	}
}

fn view(frame: &Frame) -> (ValueType, Vec<Value>) {
	let (_, value_type, values) = typed_columns(&frame.layout, &frame.rows).remove(0);
	(value_type, values)
}

fn int128_values(values: Vec<i128>) -> Vec<Value> {
	values.into_iter().map(Value::Int128).collect()
}

fn uint128_values(values: Vec<u128>) -> Vec<Value> {
	values.into_iter().map(Value::Uint128).collect()
}

fn dictionary_values(entries: impl IntoIterator<Item = DictionaryEntryId>) -> Vec<Value> {
	entries.into_iter().map(Value::DictionaryId).collect()
}

fn round_trip(frame: &Frame, encoding: Encoding) -> Frame {
	let encoded = encode_frames(from_ref(frame), &EncodeOptions::forced(encoding)).expect("encode failed");
	// A silent fallback to plain would leave the forced encoding untested.
	assert_eq!(encoded[FIRST_COLUMN_ENCODING_BYTE], encoding as u8, "encoder fell back from {encoding:?}");
	let mut frames = decode_frames(&encoded).expect("decode failed");
	assert_eq!(frames.len(), 1);
	frames.remove(0)
}

fn repeat_each<T: Copy>(values: &[T], times: usize) -> Vec<T> {
	values.iter().flat_map(|&value| repeat_n(value, times)).collect()
}

fn padded<T: Copy>(pad: T, values: &[T]) -> Vec<T> {
	let mut rows = vec![pad; PAD];
	rows.extend_from_slice(values);
	rows.extend(repeat_n(pad, PAD));
	rows
}

fn int128_shapes(encoding: Encoding) -> Vec<Vec<i128>> {
	// Each shape must be one the forced encoding accepts, otherwise the round trip refuses the fallback.
	match encoding {
		Encoding::Rle => vec![repeat_each(&INT128_EXTREMES, 4)],
		Encoding::Delta | Encoding::DeltaRle => {
			vec![vec![i128::MAX - 1, i128::MAX, i128::MIN, i128::MIN + 1], vec![-2, -1, 0, 1]]
		}
		_ => vec![INT128_EXTREMES.to_vec()],
	}
}

fn uint128_shapes(encoding: Encoding) -> Vec<Vec<u128>> {
	// Each shape must be one the forced encoding accepts, otherwise the round trip refuses the fallback.
	match encoding {
		Encoding::Rle => vec![repeat_each(&UINT128_BOUNDARIES, 4)],
		Encoding::Delta | Encoding::DeltaRle => vec![
			vec![u128::MAX - 1, u128::MAX, 0, 1],
			vec![(1 << 64) - 1, 1 << 64, (1 << 64) + 1, (1 << 64) + 2],
			vec![(1 << 127) - 1, 1 << 127, (1 << 127) + 1, (1 << 127) + 2],
		],
		_ => vec![UINT128_BOUNDARIES.to_vec()],
	}
}

fn fixed(frame: &Frame, expected: ValueType) -> Vec<Value> {
	let (found, values) = view(frame);
	assert_eq!(found, expected, "expected a {expected:?} column, found {found:?}");
	values
}

fn int128s(frame: &Frame) -> Vec<i128> {
	fixed(frame, ValueType::Int128)
		.into_iter()
		.map(|value| match value {
			Value::Int128(value) => value,
			other => panic!("an int128 column holds {other:?}"),
		})
		.collect()
}

fn uint128s(frame: &Frame) -> Vec<u128> {
	fixed(frame, ValueType::Uint128)
		.into_iter()
		.map(|value| match value {
			Value::Uint128(value) => value,
			other => panic!("a uint128 column holds {other:?}"),
		})
		.collect()
}

fn dictionary_column(values: Vec<Value>) -> Frame {
	frame(ValueType::DictionaryId, values)
}

fn dictionary_entries(frame: &Frame) -> Vec<DictionaryEntryId> {
	fixed(frame, ValueType::DictionaryId)
		.into_iter()
		.map(|value| match value {
			Value::DictionaryId(entry) => entry,
			other => panic!("a dictionary id column holds {other:?}"),
		})
		.collect()
}

fn with_none_at_row_one(value_type: ValueType, inner: Vec<Value>) -> Frame {
	let values = inner
		.into_iter()
		.enumerate()
		.map(|(row, value)| match row != 1 {
			true => value,
			false => Value::none_of(value_type.clone()),
		})
		.collect();
	frame(ValueType::Option(Box::new(value_type)), values)
}

fn row_values(frame: &Frame) -> Vec<Value> {
	view(frame).1
}

#[test]
fn int128_extremes_round_trip_through_every_encoding() {
	// A narrowing or wrapping encoder would change a value only a 128 bit column can hold.
	for encoding in NUMERIC_ENCODINGS {
		for values in int128_shapes(encoding) {
			let decoded =
				round_trip(&frame(ValueType::Int128, int128_values(values.clone())), encoding);
			assert_eq!(int128s(&decoded), values, "{encoding:?}");
		}
	}
}

#[test]
fn uint128_width_boundaries_round_trip_through_every_encoding() {
	// Rows at 2^64, 2^127 or u128::MAX would be clipped or pick up a sign through the signed 256 bit native.
	for encoding in NUMERIC_ENCODINGS {
		for values in uint128_shapes(encoding) {
			let decoded =
				round_trip(&frame(ValueType::Uint128, uint128_values(values.clone())), encoding);
			assert_eq!(uint128s(&decoded), values, "{encoding:?}");
		}
	}
}

#[test]
fn dictionary_ids_round_trip_each_width_at_zero_and_its_max() {
	// Writing a row at the wrong width would truncate the max or change the variant on the way back.
	let columns = [
		vec![DictionaryEntryId::U1(0), DictionaryEntryId::U1(u8::MAX)],
		vec![DictionaryEntryId::U2(0), DictionaryEntryId::U2(u16::MAX)],
		vec![DictionaryEntryId::U4(0), DictionaryEntryId::U4(u32::MAX)],
		vec![DictionaryEntryId::U8(0), DictionaryEntryId::U8(u64::MAX)],
		vec![DictionaryEntryId::U16(0), DictionaryEntryId::U16(u128::MAX)],
	];
	for entries in columns {
		let decoded = round_trip(&dictionary_column(dictionary_values(entries.clone())), Encoding::Plain);
		assert_eq!(dictionary_entries(&decoded), entries);
	}
}

#[test]
fn mixed_width_dictionary_ids_keep_every_value_at_the_widest_width() {
	// A row written at its own width inside a column read at the widest width would shift every later row.
	let up_to_u4 = [DictionaryEntryId::U1(u8::MAX), DictionaryEntryId::U4(u32::MAX), DictionaryEntryId::U2(0)];
	let decoded = round_trip(&dictionary_column(dictionary_values(up_to_u4)), Encoding::Plain);
	assert_eq!(
		dictionary_entries(&decoded),
		[DictionaryEntryId::U4(u8::MAX as u32), DictionaryEntryId::U4(u32::MAX), DictionaryEntryId::U4(0)]
	);
	let up_to_u16 = [
		DictionaryEntryId::U1(u8::MAX),
		DictionaryEntryId::U16(u128::MAX),
		DictionaryEntryId::U2(0),
		DictionaryEntryId::U8(u64::MAX),
		DictionaryEntryId::U4(u32::MAX),
		DictionaryEntryId::U1(0),
	];
	let widened: Vec<DictionaryEntryId> =
		up_to_u16.iter().map(|entry| DictionaryEntryId::U16(entry.to_u128())).collect();
	let decoded = round_trip(&dictionary_column(dictionary_values(up_to_u16)), Encoding::Plain);
	assert_eq!(dictionary_entries(&decoded), widened);
}

#[test]
fn option_wrapped_columns_keep_their_none_row_through_every_encoding() {
	// Dropping the none row, or losing its inner type, would shift a value or return an untyped none.
	for encoding in NUMERIC_ENCODINGS {
		for values in int128_shapes(encoding) {
			let column = with_none_at_row_one(ValueType::Int128, int128_values(values));
			let decoded = round_trip(&column, encoding);
			assert_eq!(row_values(&decoded), row_values(&column), "{encoding:?}");
		}
		for values in uint128_shapes(encoding) {
			let column = with_none_at_row_one(ValueType::Uint128, uint128_values(values));
			let decoded = round_trip(&column, encoding);
			assert_eq!(row_values(&decoded), row_values(&column), "{encoding:?}");
		}
	}
	let entries = [DictionaryEntryId::U4(0), DictionaryEntryId::U4(7), DictionaryEntryId::U4(u32::MAX)];
	let column = with_none_at_row_one(ValueType::DictionaryId, dictionary_values(entries));
	let decoded = round_trip(&column, Encoding::Plain);
	assert_eq!(row_values(&decoded), row_values(&column));
}

#[test]
fn sliced_columns_round_trip_only_their_window() {
	// An encoder reading from the start of the shared buffer instead of the slice offset would emit the padding.
	for encoding in NUMERIC_ENCODINGS {
		for values in int128_shapes(encoding) {
			let sliced = fixed_array::slice(&wide_array(padded(42, &values)), PAD, PAD + values.len());
			let decoded = round_trip(&frame(ValueType::Int128, Arc::new(sliced)), encoding);
			assert_eq!(wides::<i128>(int128s(&decoded)), values, "{encoding:?}");
		}
		for values in uint128_shapes(encoding) {
			let sliced = fixed_array::slice(&wide_array(padded(42, &values)), PAD, PAD + values.len());
			let decoded = round_trip(&frame(ValueType::Uint128, Arc::new(sliced)), encoding);
			assert_eq!(wides::<u128>(uint128s(&decoded)), values, "{encoding:?}");
		}
	}
	let entries = [DictionaryEntryId::U1(0), DictionaryEntryId::U1(u8::MAX), DictionaryEntryId::U1(7)];
	let all = dictionary_array(padded(DictionaryEntryId::U16(u128::MAX), &entries));
	let sliced = fixed_array::slice(&all, PAD, PAD + entries.len());
	let decoded = round_trip(&dictionary_column(sliced), Encoding::Plain);
	assert_eq!(dictionary_entries(&decoded), entries);
}
