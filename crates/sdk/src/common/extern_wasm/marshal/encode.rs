// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{mem, slice, str};

use arrow_array::Array;
use reifydb_codec::extern_c::cells::{encode_any_cell, encode_dictionary_id_cell, encode_duration_cell};
use reifydb_value::value::{
	Value,
	column_view::{ColumnView, ViewData},
	container::{
		any_array::{self},
		decimal_array::DecimalView,
		dictionary_array,
		temporal_array::{dates, datetimes, durations, times},
		uuid_array::{identity_ids, uuid4s, uuid7s},
		wide_int_array::wides,
	},
	dictionary::DictionaryEntryId,
	duration::Duration,
	identity::IdentityId,
	uuid::{Uuid4, Uuid7},
};

pub(crate) fn marshal_column_data_bytes_to_buf(buf: &mut Vec<u8>, view: &ColumnView<'_>) -> (u32, u32, u32, u32) {
	match &view.data {
		ViewData::Enum {
			..
		} => unreachable!("enum columns are only made at the result edge"),
		ViewData::Bool(container) => {
			let len = container.len();
			if len == 0 {
				return (0, 0, 0, 0);
			}
			let byte_count = len.div_ceil(8);
			let offset = buf.len() as u32;
			buf.resize(buf.len() + byte_count, 0);
			let start = offset as usize;
			for i in 0..len {
				if container.value(i) {
					buf[start + i / 8] |= 1 << (i % 8);
				}
			}
			(offset, byte_count as u32, 0, 0)
		}

		ViewData::Float32(container) => marshal_numeric_to_buf(buf, container.values()),
		ViewData::Float64(container) => marshal_numeric_to_buf(buf, container.values()),
		ViewData::Int1(container) => marshal_numeric_to_buf(buf, container.values()),
		ViewData::Int16(container) => marshal_numeric_to_buf(buf, container.values()),
		ViewData::Int32(container) => marshal_numeric_to_buf(buf, container.values()),
		ViewData::Int64(container) => marshal_numeric_to_buf(buf, container.values()),
		ViewData::Int128(container) => marshal_numeric_to_buf(buf, &wides::<i128>(container)),
		ViewData::Uint1(container) => marshal_numeric_to_buf(buf, container.values()),
		ViewData::Uint16(container) => marshal_numeric_to_buf(buf, container.values()),
		ViewData::Uint32(container) => marshal_numeric_to_buf(buf, container.values()),
		ViewData::Uint64(container) => marshal_numeric_to_buf(buf, container.values()),
		ViewData::Uint128(container) => marshal_numeric_to_buf(buf, &wides::<u128>(container)),

		ViewData::Date(container) => {
			let encoded: Vec<i32> = dates(container).iter().map(|d| d.to_days_since_epoch()).collect();
			marshal_numeric_to_buf(buf, &encoded)
		}
		ViewData::DateTime(container) => {
			let encoded: Vec<i64> = datetimes(container).iter().map(|dt| dt.to_nanos()).collect();
			marshal_numeric_to_buf(buf, &encoded)
		}
		ViewData::Time(container) => {
			let encoded: Vec<u64> = times(container).iter().map(|t| t.to_nanos_since_midnight()).collect();
			marshal_numeric_to_buf(buf, &encoded)
		}
		ViewData::Duration(container) => {
			let values: &[Duration] = durations(container);
			marshal_cells_to_buf(buf, values.len(), |i, out| encode_duration_cell(&values[i], out))
		}

		ViewData::IdentityId(container) => {
			let ids: &[IdentityId] = identity_ids(container);
			let bytes: Vec<u8> = ids.iter().flat_map(|id| id.0.as_bytes().iter().copied()).collect();
			marshal_raw_bytes_to_buf(buf, &bytes)
		}
		ViewData::Uuid4(container) => {
			let uuids: &[Uuid4] = uuid4s(container);
			let bytes: Vec<u8> = uuids.iter().flat_map(|u| u.0.as_bytes().iter().copied()).collect();
			marshal_raw_bytes_to_buf(buf, &bytes)
		}
		ViewData::Uuid7(container) => {
			let uuids: &[Uuid7] = uuid7s(container);
			let bytes: Vec<u8> = uuids.iter().flat_map(|u| u.0.as_bytes().iter().copied()).collect();
			marshal_raw_bytes_to_buf(buf, &bytes)
		}

		ViewData::Utf8 {
			container,
			..
		} => marshal_strings_iter_to_buf(buf, (0..container.len()).map(|i| container.value(i))),
		ViewData::Blob {
			container,
			..
		} => marshal_blobs_iter_to_buf(buf, (0..container.len()).map(|i| container.value(i))),

		ViewData::Decimal(array) => match array {
			DecimalView::Decimal128(array) => marshal_numeric_to_buf(buf, array.values()),
			DecimalView::Decimal256(array) => marshal_numeric_to_buf(buf, array.values()),
		},
		ViewData::Any {
			container,
			..
		} => {
			let values: Vec<Value> = any_array::values(container);
			let mut offsets: Vec<u64> = Vec::with_capacity(values.len() + 1);
			let mut data_bytes: Vec<u8> = Vec::new();
			offsets.push(0);
			for value in &values {
				encode_any_cell(value, &mut data_bytes).expect("unsupported value in any column cell");
				offsets.push(data_bytes.len() as u64);
			}
			marshal_data_with_offsets_to_buf(buf, &data_bytes, &offsets)
		}

		ViewData::DictionaryId {
			container,
			..
		} => {
			let entries: Vec<DictionaryEntryId> = dictionary_array::iter(container).collect();
			let mut offsets: Vec<u64> = Vec::with_capacity(entries.len() + 1);
			let mut data_bytes: Vec<u8> = Vec::new();
			offsets.push(0);
			for entry in &entries {
				encode_dictionary_id_cell(entry, &mut data_bytes);
				offsets.push(data_bytes.len() as u64);
			}
			marshal_data_with_offsets_to_buf(buf, &data_bytes, &offsets)
		}

		ViewData::Digest {
			inner,
			accuracy,
			..
		} => panic!("a Digest({inner}, {accuracy}) column cannot be marshalled to a wasm guest"),
		ViewData::None {
			..
		} => (0, 0, 0, 0),
	}
}

fn marshal_numeric_to_buf<T: Copy>(buf: &mut Vec<u8>, slice: &[T]) -> (u32, u32, u32, u32) {
	let byte_len = mem::size_of_val(slice);
	if byte_len == 0 {
		return (0, 0, 0, 0);
	}
	let offset = buf.len() as u32;
	let src = slice.as_ptr() as *const u8;
	// SAFETY: `src`/`byte_len` describe exactly `slice`'s own live allocation reinterpreted as bytes,
	// and every `T` reaching here is a padding-free primitive, so all `byte_len` bytes are initialised.
	buf.extend_from_slice(unsafe { slice::from_raw_parts(src, byte_len) });
	(offset, byte_len as u32, 0, 0)
}

fn marshal_raw_bytes_to_buf(buf: &mut Vec<u8>, data: &[u8]) -> (u32, u32, u32, u32) {
	if data.is_empty() {
		return (0, 0, 0, 0);
	}
	let offset = buf.len() as u32;
	buf.extend_from_slice(data);
	(offset, data.len() as u32, 0, 0)
}

fn marshal_strings_iter_to_buf<'a, I: Iterator<Item = &'a str>>(buf: &mut Vec<u8>, strings: I) -> (u32, u32, u32, u32) {
	let mut offsets: Vec<u64> = Vec::new();
	let mut data: Vec<u8> = Vec::new();
	offsets.push(0);
	for s in strings {
		data.extend_from_slice(s.as_bytes());
		offsets.push(data.len() as u64);
	}
	marshal_data_with_offsets_to_buf(buf, &data, &offsets)
}

fn marshal_blobs_iter_to_buf<'a, I: Iterator<Item = &'a [u8]>>(buf: &mut Vec<u8>, blobs: I) -> (u32, u32, u32, u32) {
	let mut offsets: Vec<u64> = Vec::new();
	let mut data: Vec<u8> = Vec::new();
	offsets.push(0);
	for b in blobs {
		data.extend_from_slice(b);
		offsets.push(data.len() as u64);
	}
	marshal_data_with_offsets_to_buf(buf, &data, &offsets)
}

fn marshal_cells_to_buf(
	buf: &mut Vec<u8>,
	count: usize,
	mut write: impl FnMut(usize, &mut Vec<u8>),
) -> (u32, u32, u32, u32) {
	let mut offsets: Vec<u64> = Vec::with_capacity(count + 1);
	let mut data: Vec<u8> = Vec::new();
	offsets.push(0);
	for i in 0..count {
		write(i, &mut data);
		offsets.push(data.len() as u64);
	}
	marshal_data_with_offsets_to_buf(buf, &data, &offsets)
}

fn marshal_data_with_offsets_to_buf(buf: &mut Vec<u8>, data: &[u8], offsets: &[u64]) -> (u32, u32, u32, u32) {
	let data_offset = buf.len() as u32;
	buf.extend_from_slice(data);
	let data_len = data.len() as u32;

	let offsets_offset = buf.len() as u32;
	let offsets_byte_len = mem::size_of_val(offsets);
	let src = offsets.as_ptr() as *const u8;
	// SAFETY: `src`/`offsets_byte_len` describe exactly the `&[u64]`'s own live allocation reinterpreted
	// as bytes; u64 has no padding, so every one of those bytes is initialised.
	buf.extend_from_slice(unsafe { slice::from_raw_parts(src, offsets_byte_len) });
	let offsets_len = offsets_byte_len as u32;

	(data_offset, data_len, offsets_offset, offsets_len)
}
