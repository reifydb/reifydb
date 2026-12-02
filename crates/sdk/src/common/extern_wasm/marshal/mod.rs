// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub mod column;
mod decode;
mod encode;
pub mod util;

use std::{str, sync::Arc};

use arrow_array::{ArrayRef, RecordBatch, UInt64Array};
use arrow_buffer::BooleanBuffer;
use arrow_schema::FieldRef;
use reifydb_codec::tag::ValueKind;
use reifydb_core::value::batch::{batch, empty_batch};
use reifydb_value::{
	error::ValueError,
	value::{
		column_view::ColumnView,
		row_number::RowNumber,
		system_columns::{SystemColumn, with_system_column},
	},
};

use crate::{
	common::{
		buffer_check::malformed,
		extern_wasm::{
			layout::{
				EXTERN_WASM_COLUMN_SIZE, EXTERN_WASM_COLUMNS_HEADER_SIZE, ExternWasmColumn,
				ExternWasmColumns,
			},
			marshal::{
				decode::{maybe_wrap_option, unmarshal_column_data, unmarshal_family},
				encode::marshal_column_data_bytes_to_buf,
				util::{column_data_to_type_code, ensure_view_marshallable},
			},
		},
		family::{column_params, family_params, is_family},
	},
	error::SdkError,
};

const COLUMN_FLAG_OPTIONAL: u8 = 0b0000_0001;

pub fn marshal_columns_to_bytes(
	columns: &[(FieldRef, ArrayRef)],
	row_count: usize,
	row_numbers: &[RowNumber],
) -> Result<Vec<u8>, ValueError> {
	let views = columns.iter().map(ColumnView::try_from).collect::<Result<Vec<_>, ValueError>>()?;
	for view in &views {
		ensure_view_marshallable(view)?;
	}
	let column_count = views.len();

	let header_total = EXTERN_WASM_COLUMNS_HEADER_SIZE + column_count * EXTERN_WASM_COLUMN_SIZE;
	let mut buf: Vec<u8> = vec![0u8; header_total];

	let (rn_offset, rn_len) = if !row_numbers.is_empty() {
		let offset = header_total as u32;
		for rn in row_numbers.iter() {
			let val: u64 = (*rn).into();
			buf.extend_from_slice(&val.to_le_bytes());
		}
		let len = (buf.len() - header_total) as u32;
		(offset, len)
	} else {
		(0u32, 0u32)
	};

	let mut col_descriptors: Vec<ExternWasmColumn> = Vec::with_capacity(column_count);

	for view in &views {
		let name_bytes = view.field.name().as_bytes();
		let name_offset = buf.len() as u32;
		buf.extend_from_slice(name_bytes);
		let name_len = name_bytes.len() as u32;

		let data_row_count = view.len() as u32;
		let type_code = column_data_to_type_code(view).byte();
		let (precision, scale) = column_params(view);
		let flags = if view.is_nullable() {
			COLUMN_FLAG_OPTIONAL
		} else {
			0
		};

		let (bitvec_offset, bitvec_len) = if let Some(nulls) = view.logical_nulls() {
			marshal_bitvec_to_buf(&mut buf, nulls.inner())
		} else if data_row_count > 0 {
			let all_ones = BooleanBuffer::new_set(data_row_count as usize);
			marshal_bitvec_to_buf(&mut buf, &all_ones)
		} else {
			(0u32, 0u32)
		};

		let (data_offset, data_len, offsets_offset, offsets_len) =
			marshal_column_data_bytes_to_buf(&mut buf, view);

		col_descriptors.push(ExternWasmColumn {
			name_offset,
			name_len,
			type_code,
			precision,
			scale,
			data_row_count,
			data_offset,
			data_len,
			bitvec_offset,
			bitvec_len,
			offsets_offset,
			offsets_len,
			flags,
		});
	}

	let header = ExternWasmColumns {
		row_count: row_count as u32,
		column_count: column_count as u32,
		row_numbers_offset: rn_offset,
		row_numbers_len: rn_len,
	};

	let mut hdr_buf = Vec::with_capacity(EXTERN_WASM_COLUMNS_HEADER_SIZE);
	header.write_to_bytes(&mut hdr_buf);
	buf[..EXTERN_WASM_COLUMNS_HEADER_SIZE].copy_from_slice(&hdr_buf);

	for (i, desc) in col_descriptors.iter().enumerate() {
		let offset = EXTERN_WASM_COLUMNS_HEADER_SIZE + i * EXTERN_WASM_COLUMN_SIZE;
		desc.write_at(&mut buf, offset);
	}

	Ok(buf)
}

pub fn unmarshal_columns_from_bytes(bytes: &[u8]) -> Result<RecordBatch, SdkError> {
	if bytes.len() < EXTERN_WASM_COLUMNS_HEADER_SIZE {
		return Err(malformed(format!(
			"guest sent {} bytes, fewer than the {EXTERN_WASM_COLUMNS_HEADER_SIZE} byte header",
			bytes.len()
		)));
	}

	let header = ExternWasmColumns::read_from_bytes(bytes);
	let row_count = header.row_count as usize;
	let column_count = header.column_count as usize;

	if row_count == 0 && column_count == 0 {
		return Ok(empty_batch());
	}
	if column_count == 0 {
		return Err(malformed(format!("guest sent {row_count} rows but no columns")));
	}

	let descriptors_end = column_count
		.checked_mul(EXTERN_WASM_COLUMN_SIZE)
		.and_then(|len| len.checked_add(EXTERN_WASM_COLUMNS_HEADER_SIZE))
		.ok_or_else(|| {
			malformed(format!("guest declared {column_count} columns, more than can be addressed"))
		})?;
	if descriptors_end > bytes.len() {
		return Err(malformed(format!(
			"guest declared {column_count} columns needing {descriptors_end} bytes, but sent {}",
			bytes.len()
		)));
	}

	let row_numbers: Vec<u64> = if header.row_numbers_offset > 0 && header.row_numbers_len > 0 {
		let region = region(bytes, header.row_numbers_offset, header.row_numbers_len, "row numbers")?;
		if region.len() % 8 != 0 {
			return Err(malformed(format!(
				"guest sent {} bytes of row numbers, not a multiple of the 8 byte row number width",
				region.len()
			)));
		}
		region.chunks_exact(8).map(|chunk| u64::from_le_bytes(chunk.try_into().unwrap())).collect()
	} else {
		Vec::new()
	};

	let mut columns: Vec<(FieldRef, ArrayRef)> = Vec::with_capacity(column_count);
	for i in 0..column_count {
		let desc_start = EXTERN_WASM_COLUMNS_HEADER_SIZE + i * EXTERN_WASM_COLUMN_SIZE;
		let desc = ExternWasmColumn::read_from_bytes(&bytes[desc_start..]);

		let name_bytes = region(bytes, desc.name_offset, desc.name_len, "column name")?;
		let name = str::from_utf8(name_bytes)
			.map_err(|_| malformed(format!("guest column {i} name is not utf8")))?;

		if desc.flags & !COLUMN_FLAG_OPTIONAL != 0 {
			return Err(malformed(format!("guest column {i} sets unknown flag bits {:#010b}", desc.flags)));
		}

		let data_row_count = desc.data_row_count as usize;
		let type_code = ValueKind::from_byte(desc.type_code).ok_or_else(|| {
			malformed(format!("guest column {i} carries unknown type code {}", desc.type_code))
		})?;

		let bitvec = if desc.bitvec_len > 0 {
			let bitvec_bytes = region(bytes, desc.bitvec_offset, desc.bitvec_len, "bitvec")?;
			if bitvec_bytes.len() * 8 < data_row_count {
				return Err(malformed(format!(
					"guest column {i} sent {} bitvec bytes for {data_row_count} rows",
					bitvec_bytes.len()
				)));
			}
			unmarshal_bitvec_from_bytes(bitvec_bytes, data_row_count)
		} else {
			BooleanBuffer::new_set(data_row_count)
		};

		let data_slice = region(bytes, desc.data_offset, desc.data_len, "data")?;
		let offsets_slice = region(bytes, desc.offsets_offset, desc.offsets_len, "offsets")?;

		let inner = if is_family(type_code) {
			let (precision, scale) =
				family_params(type_code, desc.precision, desc.scale).ok_or_else(|| {
					malformed(format!(
						"guest column {i} carries {type_code:?} precision {} and scale {}",
						desc.precision, desc.scale
					))
				})?;
			unmarshal_family(name, type_code, precision, scale, data_row_count, data_slice)?
		} else {
			unmarshal_column_data(name, type_code, data_row_count, data_slice, &bitvec, offsets_slice)?
		};

		columns.push(maybe_wrap_option(inner, bitvec, desc.flags, i)?);
	}

	let columns = batch(columns)?;
	if row_numbers.is_empty() {
		Ok(columns)
	} else {
		Ok(with_system_column(columns, SystemColumn::RowNumbers, Arc::new(UInt64Array::from(row_numbers)))?)
	}
}

fn region<'a>(bytes: &'a [u8], offset: u32, len: u32, what: &str) -> Result<&'a [u8], SdkError> {
	if len == 0 {
		return Ok(&[]);
	}
	let start = offset as usize;
	let end = start + len as usize;
	bytes.get(start..end).ok_or_else(|| {
		malformed(format!("guest {what} region spans {start}..{end}, past the {} bytes sent", bytes.len()))
	})
}

fn marshal_bitvec_to_buf(buf: &mut Vec<u8>, bitvec: &BooleanBuffer) -> (u32, u32) {
	let len = bitvec.len();
	if len == 0 {
		return (0, 0);
	}

	let byte_count = len.div_ceil(8);
	let offset = buf.len() as u32;

	buf.resize(buf.len() + byte_count, 0);
	let start = offset as usize;

	for (i, bit) in bitvec.iter().enumerate() {
		if bit {
			buf[start + i / 8] |= 1 << (i % 8);
		}
	}

	(offset, byte_count as u32)
}

fn unmarshal_bitvec_from_bytes(bytes: &[u8], len: usize) -> BooleanBuffer {
	let mut bits = Vec::with_capacity(len);
	for i in 0..len {
		let byte_idx = i / 8;
		let bit_idx = i % 8;
		let bit = if byte_idx < bytes.len() {
			(bytes[byte_idx] & (1 << bit_idx)) != 0
		} else {
			true
		};
		bits.push(bit);
	}
	BooleanBuffer::from(bits)
}
