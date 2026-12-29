// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::result_set::{
	ResultSet,
	decode::decode_result_sets,
	encode::encode_result_sets,
	format::{COLUMN_DESCRIPTOR_SIZE, MESSAGE_HEADER_SIZE, RESULT_SET_HEADER_SIZE},
	options::EncodeOptions,
};
use reifydb_value::value::{Value, value_type::ValueType};

use crate::result_set::common::{ColumnData, ColumnRead, data, optional, result_set_of, view_at};

const DESCRIPTOR: usize = MESSAGE_HEADER_SIZE + RESULT_SET_HEADER_SIZE;
const TYPE_CODE_AT: usize = DESCRIPTOR;
const FLAGS_AT: usize = DESCRIPTOR + 2;

fn option(inner: ColumnData, defined: &[bool]) -> ColumnData {
	optional(inner, defined)
}

fn int32(values: Vec<i32>) -> ColumnData {
	data(ValueType::Int32, values.into_iter().map(Value::Int32))
}

fn result_set(input: ColumnData) -> ResultSet {
	result_set_of(vec![("c", input)])
}

fn encode(input: ColumnData, options: &EncodeOptions) -> Vec<u8> {
	encode_result_sets(&[result_set(input)], options).expect("encode failed")
}

fn with_extra_mask_bytes(mut bytes: Vec<u8>, extra: &[u8]) -> Vec<u8> {
	// The encoder always sizes the mask to the row count, so an oversized mask must be spliced by hand.
	let d = DESCRIPTOR;
	let name_len = u16::from_le_bytes([bytes[d + 4], bytes[d + 5]]) as usize;
	let nones_at = d + COLUMN_DESCRIPTOR_SIZE + name_len + (4 - name_len % 4) % 4;
	let nones_len = u32::from_le_bytes([bytes[d + 12], bytes[d + 13], bytes[d + 14], bytes[d + 15]]);
	bytes[d + 12..d + 16].copy_from_slice(&(nones_len + extra.len() as u32).to_le_bytes());
	let result_set_size_at = MESSAGE_HEADER_SIZE + 8;
	let result_set_size = u32::from_le_bytes(bytes[result_set_size_at..result_set_size_at + 4].try_into().unwrap());
	bytes[result_set_size_at..result_set_size_at + 4]
		.copy_from_slice(&(result_set_size + extra.len() as u32).to_le_bytes());
	let total_size = u32::from_le_bytes(bytes[12..16].try_into().unwrap());
	bytes[12..16].copy_from_slice(&(total_size + extra.len() as u32).to_le_bytes());
	bytes.splice(nones_at..nones_at, extra.iter().copied());
	bytes
}

struct Descriptor {
	type_code: u8,
	flags: u8,
	row_count: u32,
	nones: Vec<u8>,
}

fn descriptor(bytes: &[u8]) -> Descriptor {
	let d = &bytes[DESCRIPTOR..];
	let name_len = u16::from_le_bytes([d[4], d[5]]) as usize;
	let row_count = u32::from_le_bytes([d[8], d[9], d[10], d[11]]);
	let nones_len = u32::from_le_bytes([d[12], d[13], d[14], d[15]]) as usize;
	let nones_at = COLUMN_DESCRIPTOR_SIZE + name_len + (4 - name_len % 4) % 4;
	Descriptor {
		type_code: d[0],
		flags: d[2],
		row_count,
		nones: d[nones_at..nones_at + nones_len].to_vec(),
	}
}

fn layers(view: &ColumnRead) -> Vec<Vec<bool>> {
	match view.is_optional() {
		true => vec![(0..view.len()).map(|i| view.is_defined(i)).collect()],
		false => Vec::new(),
	}
}

fn decode_single(bytes: &[u8]) -> ResultSet {
	let mut result_sets = decode_result_sets(bytes).expect("decode failed");
	assert_eq!(result_sets.len(), 1);
	result_sets.remove(0)
}

#[test]
fn option_int32_writes_one_bitmap_and_a_bare_kind_in_the_type_code() {
	// Optionality travels only in the has-nones flag, so the type byte must stay the bare kind.
	let bytes = encode(option(int32(vec![1, 0, 3]), &[true, false, true]), &EncodeOptions::none());
	let d = descriptor(&bytes);
	assert_eq!(d.type_code, 0x06, "Int32 kind 6, bare");
	assert_eq!(d.flags, 0x01, "has-nones flag");
	assert_eq!(d.row_count, 3);
	assert_eq!(d.nones, vec![0b0000_0101]);

	let decoded = decode_single(&bytes);
	let decoded = view_at(&decoded, 0);
	assert_eq!(decoded.get_type(), ValueType::Int32);
	assert!(decoded.is_optional());
	assert_eq!(layers(&decoded), vec![vec![true, false, true]]);
	assert_eq!(decoded.get_value(1), Value::none_of(ValueType::Int32));
	assert_eq!(decoded.get_value(2), Value::Int32(3));
}

#[test]
fn a_fully_populated_option_column_keeps_its_option_type() {
	// Without a none to see, only the flag says optional, so decode must not narrow the column to bare.
	let bytes = encode(option(int32(vec![1, 2, 3]), &[true, true, true]), &EncodeOptions::none());
	let d = descriptor(&bytes);
	assert_eq!(d.type_code, 0x06);
	assert_eq!(d.flags, 0x01);
	assert_eq!(d.nones, vec![0b0000_0111]);
	let decoded = decode_single(&bytes);
	let decoded = view_at(&decoded, 0);
	assert_eq!(decoded.get_type(), ValueType::Int32);
	assert!(decoded.is_optional());
	assert_eq!(layers(&decoded), vec![vec![true, true, true]]);
}

#[test]
fn a_nones_length_that_disagrees_with_the_row_count_is_rejected() {
	// A mask longer than ceil(rows / 8) would shift every later section, so it must be refused.
	let column = option(int32(vec![0, 0, 7]), &[false, false, true]);
	let bytes = with_extra_mask_bytes(encode(column, &EncodeOptions::none()), &[0b0000_0111]);
	assert_eq!(bytes[TYPE_CODE_AT], 0x06);
	let err = decode_result_sets(&bytes).unwrap_err().to_string();
	assert!(err.contains("nones length 2 disagrees with the has-nones flag and row count 3 (expected 1)"), "{err}");
}

#[test]
fn a_type_byte_with_the_optional_bit_is_rejected() {
	// Bit 6 is not part of the result set format, so accepting it would let two spellings of optional drift apart.
	let mut bytes = encode(option(int32(vec![1, 0, 3]), &[true, false, true]), &EncodeOptions::none());
	assert_eq!(bytes[TYPE_CODE_AT], 0x06);
	bytes[TYPE_CODE_AT] = 0x46;
	let err = decode_result_sets(&bytes).unwrap_err().to_string();
	assert!(err.contains("column type code 0x46 sets the optional bit"), "{err}");
}

#[test]
fn a_has_nones_flag_on_a_bare_kind_byte_decodes_as_an_optional_column() {
	// The flag alone marks a column optional, so a bare kind byte with the flag must decode with its nones.
	let bytes = encode(option(int32(vec![1, 0, 3]), &[true, false, true]), &EncodeOptions::none());
	assert_eq!(bytes[TYPE_CODE_AT], 0x06);
	assert_eq!(bytes[FLAGS_AT], 0x01);
	let decoded = decode_single(&bytes);
	let decoded = view_at(&decoded, 0);
	assert_eq!(decoded.get_type(), ValueType::Int32);
	assert!(decoded.is_optional());
	assert_eq!(decoded.get_value(0), Value::Int32(1));
	assert_eq!(decoded.get_value(1), Value::none_of(ValueType::Int32));
	assert_eq!(decoded.get_value(2), Value::Int32(3));
}
