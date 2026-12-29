// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

mod any;
mod fixed;
mod varlen;

use std::{str, sync::Arc};

use postcard::{from_bytes, to_allocvec};
use reifydb_value::{
	encoding::LeBytes,
	error::ValueError,
	reifydb_assertions,
	value::{
		Value,
		change_op::ChangeOp,
		enum_variant::EnumVariant,
		to_value::ToValue,
		value_type::{ValueType, field::FieldType},
	},
};
use smallvec::SmallVec;

use crate::{
	error::DecodeError,
	reader::Reader,
	result_set::{
		ResultSet,
		encoding::dict::{decode_dict_blob, decode_dict_utf8},
		format::{
			COL_FLAG_HAS_NONES, COLUMN_DESCRIPTOR_SIZE, Encoding, MESSAGE_HEADER_SIZE, RBCF_MAGIC,
			RBCF_VERSION, RESULT_SET_HEADER_SIZE, dict_index_width_from_flags,
		},
		rows::Rows,
	},
	row::{layout::RowLayout, view::Row},
	tag::{TypeTag, ValueKind},
	typeinfo::decode_type_children,
};

pub fn decode_result_sets(data: &[u8]) -> Result<Vec<ResultSet>, DecodeError> {
	let mut pos = 0;

	check_len(data, pos, MESSAGE_HEADER_SIZE)?;
	let magic = read_u32(data, pos);
	pos += 4;
	if magic != RBCF_MAGIC {
		return Err(DecodeError::InvalidMagic(magic));
	}
	let version = read_u16(data, pos);
	pos += 2;
	if version != RBCF_VERSION {
		return Err(DecodeError::UnsupportedVersion(version));
	}
	let _flags = read_u16(data, pos);
	pos += 2;
	let result_set_count = read_u32(data, pos) as usize;
	pos += 4;
	let _total_size = read_u32(data, pos) as usize;
	pos += 4;

	let mut result_sets = Vec::with_capacity(result_set_count);
	for _ in 0..result_set_count {
		let (result_set, new_pos) = decode_result_set(data, pos)?;
		result_sets.push(result_set);
		pos = new_pos;
	}

	reifydb_assertions! {
		assert!(
			pos == _total_size,
			"the RBCF message header declared a total size that disagrees with the bytes consumed while decoding, so the message is truncated or carries trailing bytes and a peer would mis-frame the following message (declared={} consumed={})",
			_total_size,
			pos
		);
	}

	Ok(result_sets)
}

struct ResultSetHeader {
	row_count: usize,
	column_count: usize,
	op: Option<ChangeOp>,
}

fn decode_result_set(data: &[u8], start: usize) -> Result<(ResultSet, usize), DecodeError> {
	let (header, pos) = read_result_set_header(data, start)?;
	let (columns, pos) = read_result_set_columns(data, pos, header.column_count)?;

	let mut result_set = result_set_rows(columns, header.row_count)?;
	result_set.op = header.op;
	Ok((result_set, pos))
}

pub(crate) type Cells = Vec<Option<Value>>;

pub(crate) fn cells<T: ToValue>(values: Vec<T>) -> Cells {
	values.iter().map(|value| Some(value.to_value())).collect()
}

pub(crate) fn result_set_rows(
	columns: Vec<(String, FieldType, Vec<Value>)>,
	row_count: usize,
) -> Result<ResultSet, DecodeError> {
	let mut layout = Vec::with_capacity(columns.len());
	let mut values = Vec::with_capacity(columns.len());
	for (name, field_type, column) in columns {
		if column.len() != row_count {
			return Err(DecodeError::InvalidData(format!(
				"result set columns do not form a batch: column {name} holds {} rows, the result set {row_count}",
				column.len()
			)));
		}
		layout.push((name, field_type));
		values.push(column.into_iter());
	}
	let rows = (0..row_count)
		.map(|_| {
			Row::new(
				SmallVec::new(),
				values.iter_mut()
					.map(|column| column.next().expect("every column holds row_count values"))
					.collect(),
			)
		})
		.collect();
	Ok(ResultSet {
		layout: Arc::new(RowLayout::overlay(layout).map_err(invalid)?),
		rows: Rows::new(rows),
		op: None,
	})
}

fn invalid(error: ValueError) -> DecodeError {
	DecodeError::InvalidData(error.to_string())
}

#[inline]
fn read_result_set_header(data: &[u8], start: usize) -> Result<(ResultSetHeader, usize), DecodeError> {
	let mut pos = start;
	check_len(data, pos, RESULT_SET_HEADER_SIZE)?;
	let row_count = read_u32(data, pos) as usize;
	pos += 4;
	let column_count = read_u16(data, pos) as usize;
	pos += 2;
	let meta_flags = data[pos];
	if meta_flags != 0 {
		return Err(DecodeError::InvalidData(format!(
			"result set meta byte must be 0, found 0x{meta_flags:02X}"
		)));
	}
	pos += 1;
	let op = match data[pos] {
		0 => None,
		raw => Some(ChangeOp::from_u8(raw)
			.ok_or_else(|| DecodeError::InvalidData(format!("unknown result set op {raw}")))?),
	};
	pos += 1;
	let _result_set_size = read_u32(data, pos);
	pos += 4;
	Ok((
		ResultSetHeader {
			row_count,
			column_count,
			op,
		},
		pos,
	))
}

#[inline]
fn read_result_set_columns(
	data: &[u8],
	mut pos: usize,
	column_count: usize,
) -> Result<(Vec<(String, FieldType, Vec<Value>)>, usize), DecodeError> {
	let mut columns = Vec::with_capacity(column_count);
	for _ in 0..column_count {
		let (col, new_pos) = decode_column(data, pos)?;
		columns.push(col);
		pos = new_pos;
	}
	Ok((columns, pos))
}

fn decode_column(data: &[u8], start: usize) -> Result<((String, FieldType, Vec<Value>), usize), DecodeError> {
	let mut pos = start;
	check_len(data, pos, COLUMN_DESCRIPTOR_SIZE)?;

	let type_code = data[pos];
	pos += 1;
	let encoding_byte = data[pos];
	pos += 1;
	let flags = data[pos];
	pos += 1;
	let _reserved = data[pos];
	pos += 1;
	let name_len = read_u16(data, pos) as usize;
	pos += 2;
	let _reserved2 = read_u16(data, pos);
	pos += 2;
	let row_count = read_u32(data, pos) as usize;
	pos += 4;
	let nones_len = read_u32(data, pos) as usize;
	pos += 4;
	let data_len = read_u32(data, pos) as usize;
	pos += 4;
	let offsets_len = read_u32(data, pos) as usize;
	pos += 4;
	let extra_len = read_u32(data, pos) as usize;
	pos += 4;

	let encoding = Encoding::from_u8(encoding_byte).ok_or(DecodeError::UnknownEncoding(encoding_byte))?;
	let has_nones = flags & COL_FLAG_HAS_NONES != 0;
	let tag = TypeTag::from_byte(type_code)?;
	let base_code = tag.kind_bits();

	check_len(data, pos, name_len)?;
	let name = str::from_utf8(&data[pos..pos + name_len])
		.map_err(|e| DecodeError::InvalidData(format!("invalid column name: {}", e)))?
		.to_string();
	pos += name_len;
	let name_pad = (4 - (name_len % 4)) % 4;
	pos += name_pad;

	let result = (|| -> Result<((String, FieldType, Vec<Value>), usize), DecodeError> {
		let mut pos = pos;

		if tag.optional() {
			return Err(DecodeError::InvalidData(format!(
				"column type code 0x{type_code:02X} sets the optional bit, but a column is optional only through the has-nones flag"
			)));
		}
		let mask_len = match has_nones {
			true => row_count.div_ceil(8),
			false => 0,
		};
		if nones_len != mask_len {
			return Err(DecodeError::InvalidData(format!(
				"nones length {nones_len} disagrees with the has-nones flag and row count {row_count} (expected {mask_len})"
			)));
		}
		check_len(data, pos, nones_len)?;
		let mask = has_nones.then(|| decode_bitvec(&data[pos..pos + nones_len], row_count));
		pos += nones_len;

		check_len(data, pos, data_len)?;
		let data_bytes = &data[pos..pos + data_len];
		pos += data_len;

		check_len(data, pos, offsets_len)?;
		let offsets_bytes = &data[pos..pos + offsets_len];
		pos += offsets_len;

		check_len(data, pos, extra_len)?;
		let extra_bytes = &data[pos..pos + extra_len];
		pos += extra_len;

		let (enum_name, base_code, extra_bytes) = match base_code == ValueKind::Enum.byte() {
			true => {
				let (enum_name, rest) = decode_enum_name(extra_bytes)?;
				(Some(enum_name), ValueKind::Utf8.byte(), rest)
			}
			false => (None, base_code, extra_bytes),
		};
		let (declared, extra_bytes) = declared_composite(base_code, extra_bytes)?;
		let (value_type, cells) = match declared {
			Some(ValueType::DictionaryId(decoded)) => (
				ValueType::DictionaryId(decoded.clone()),
				fixed::decode_dictionary_column(encoding, row_count, data_bytes, decoded)?,
			),
			Some(declared) => {
				let (_, cells) = decode_column_dispatch(
					ValueKind::Any.byte(),
					encoding,
					flags,
					row_count,
					data_bytes,
					offsets_bytes,
					extra_bytes,
					mask.as_deref(),
				)?;
				(declared, cells)
			}
			None => decode_column_dispatch(
				base_code,
				encoding,
				flags,
				row_count,
				data_bytes,
				offsets_bytes,
				extra_bytes,
				mask.as_deref(),
			)?,
		};

		let column = decoded_column(&name, value_type, cells, mask, enum_name)?;
		Ok((column, pos))
	})()
	.map_err(|e| DecodeError::ColumnDecodeFailed {
		column_name: name.clone(),
		row_index: None,
		source: Box::new(e),
	})?;

	Ok(result)
}

fn declared_composite(base_code: u8, extra: &[u8]) -> Result<(Option<ValueType>, &[u8]), DecodeError> {
	match ValueKind::from_byte(base_code) {
		Some(ValueKind::DictionaryId | ValueKind::List | ValueKind::Record | ValueKind::Tuple) => {
			let mut reader = Reader::new(extra);
			let declared = decode_type_children(&mut reader, TypeTag::from_byte(base_code)?)?;
			Ok((Some(declared), &extra[reader.offset()..]))
		}
		_ => Ok((None, extra)),
	}
}

pub(crate) fn decoded_column(
	name: &str,
	value_type: ValueType,
	cells: Cells,
	layer: Option<Vec<bool>>,
	enum_name: Option<String>,
) -> Result<(String, FieldType, Vec<Value>), DecodeError> {
	let value_type = match enum_name {
		Some(name) => ValueType::enum_named(name),
		None => value_type,
	};
	let declared_type = matches!(value_type, ValueType::List(_) | ValueType::Record(_) | ValueType::Tuple(_))
		.then(|| value_type.clone());
	let base = value_type.clone();
	let any_cells = declared_type.is_some() || value_type == ValueType::Any;
	let nones = cells.iter().filter(|cell| cell.is_none()).count();
	let (optional, defined) = match layer {
		Some(layer) if layer.len() != cells.len() => {
			return Err(DecodeError::InvalidData(format!(
				"option layer does not fit the column: the layer holds {} rows, the column {}",
				layer.len(),
				cells.len()
			)));
		}
		Some(layer) => (true, layer),
		None if nones == 0 => (false, vec![true; cells.len()]),
		None => {
			return Err(DecodeError::InvalidData(format!(
				"column of type {value_type:?} holds {nones} none cells but has no option layer"
			)));
		}
	};
	let present = |value: Value| match (value, &value_type) {
		(Value::Utf8(variant), ValueType::Enum(r#enum)) => {
			Value::Enum(EnumVariant::new(r#enum.clone(), variant))
		}
		(value @ Value::Any(_), _) if any_cells => reloaded_any_cell(&value),
		(value, _) if any_cells => Value::from_any_cell(reloaded_any_cell(&value), declared_type.as_ref()),
		(value, _) => value,
	};
	let values = cells
		.into_iter()
		.zip(defined)
		.map(|(cell, defined)| match cell {
			Some(value) if defined => present(value),
			Some(
				none @ Value::None {
					..
				},
			) if any_cells => none,
			_ => Value::None {
				inner: base.clone(),
			},
		})
		.collect();
	let field_type = FieldType {
		value_type: value_type.clone(),
		optional,
		bytes_max: None,
		dictionary_id: None,
		sumtype: None,
		none_only: false,
	};
	Ok((name.to_string(), field_type, values))
}

fn reloaded_any_cell(value: &Value) -> Value {
	let stored = to_allocvec(value).expect("postcard serialization of a Value is total");
	from_bytes(&stored).unwrap_or_else(|error| panic!("corrupt Any row {stored:02x?}: {error}"))
}

fn decode_enum_name(extra: &[u8]) -> Result<(String, &[u8]), DecodeError> {
	let short = || DecodeError::InvalidData("enum column name is truncated".to_string());
	let len = u16::from_le_bytes(extra.get(0..2).ok_or_else(short)?.try_into().map_err(|_| short())?) as usize;
	let name = str::from_utf8(extra.get(2..2 + len).ok_or_else(short)?)
		.map_err(|e| DecodeError::InvalidData(format!("enum column name is not utf8: {e}")))?;
	Ok((name.to_string(), &extra[2 + len..]))
}

pub(crate) fn column_type_from_code(type_code: u8) -> Result<ValueType, DecodeError> {
	TypeTag::from_byte(type_code)?.to_type()
}

#[allow(clippy::too_many_arguments)]
fn decode_column_dispatch(
	type_code: u8,
	encoding: Encoding,
	flags: u8,
	row_count: usize,
	data: &[u8],
	offsets: &[u8],
	extra: &[u8],
	defined: Option<&[bool]>,
) -> Result<(ValueType, Cells), DecodeError> {
	if type_code == ValueKind::Digest.byte() {
		if encoding != Encoding::Plain {
			return Err(DecodeError::InvalidData(format!(
				"digest column must use plain encoding, found {encoding:?}"
			)));
		}
		return varlen::decode_digest_plain(row_count, data, offsets, extra);
	}
	if let Some(kind @ ValueKind::Decimal) = ValueKind::from_byte(type_code) {
		return fixed::decode_unscaled_column(kind, encoding, row_count, data, extra);
	}
	let ty = column_type_from_code(type_code)?;

	let cells: Cells = match encoding {
		Encoding::Plain | Encoding::BitPack => {
			if ty == ValueType::Any {
				any::decode_any_column(row_count, data, defined)?
			} else if let Some(result) = fixed::decode_fixed_plain(type_code, row_count, data) {
				result?
			} else if let Some(result) = varlen::decode_varlen_plain(type_code, row_count, data, offsets) {
				result?
			} else {
				return Err(DecodeError::UnsupportedType(format!("{:?}", ty)));
			}
		}
		Encoding::Dict => match ty {
			ValueType::Utf8 => {
				let index_width = dict_index_width_from_flags(flags);
				let strings = decode_dict_utf8(data, extra, row_count, index_width)?;
				strings.into_iter().map(|text| Some(Value::Utf8(text))).collect()
			}
			ValueType::Blob => {
				let index_width = dict_index_width_from_flags(flags);
				let blobs = decode_dict_blob(data, extra, row_count, index_width)?;
				blobs.into_iter().map(|blob| Some(Value::Blob(blob))).collect()
			}
			_ => {
				return Err(DecodeError::InvalidData(format!(
					"Dict encoding not supported for type {:?}",
					ty
				)));
			}
		},
		Encoding::Rle => fixed::rle::decode_rle_column(type_code, row_count, data)?,
		Encoding::Delta => fixed::delta::decode_delta_column(type_code, row_count, data)?,
		Encoding::DeltaRle => fixed::delta::decode_delta_rle_column(type_code, row_count, data)?,
	};
	Ok((ty, cells))
}

fn decode_bitvec(data: &[u8], len: usize) -> Vec<bool> {
	(0..len).map(|index| data[index / 8] & (1 << (index % 8)) != 0).collect()
}

#[inline]
fn read_u16(data: &[u8], pos: usize) -> u16 {
	u16::read_le(&data[pos..])
}

#[inline]
fn read_u32(data: &[u8], pos: usize) -> u32 {
	u32::read_le(&data[pos..])
}

fn check_len(data: &[u8], pos: usize, needed: usize) -> Result<(), DecodeError> {
	if pos + needed > data.len() {
		Err(DecodeError::UnexpectedEof {
			expected: needed,
			available: data.len().saturating_sub(pos),
		})
	} else {
		Ok(())
	}
}
