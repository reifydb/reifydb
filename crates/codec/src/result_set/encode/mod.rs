// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

mod fixed;
pub(crate) mod scratch;
mod varlen;

use reifydb_value::value::{
	change_op::ChangeOp,
	value_type::{ValueType, field::FieldType},
};
use scratch::Scratch;
use tracing::{Span, instrument};

use crate::{
	error::EncodeError,
	result_set::{
		ResultSet,
		encoding::plain::{encode_bitvec, encode_plain},
		format::{
			COL_FLAG_HAS_NONES, Encoding, MESSAGE_HEADER_SIZE, RBCF_MAGIC, RBCF_VERSION,
			RESULT_SET_HEADER_SIZE,
		},
		heuristics::choose_encoding,
		options::EncodeOptions,
	},
	row::{layout::LayoutColumn, view::Row},
	tag::ValueKind,
	typeinfo::{encode_digest_params, encode_type_children, length_u16},
	unscaled::params,
	writer::Writer,
};

pub(crate) struct EncodedColumn {
	pub(crate) type_code: u8,
	pub(crate) encoding: Encoding,
	pub(crate) flags: u8,
	pub(crate) nones: Vec<u8>,
	pub(crate) data: Vec<u8>,
	pub(crate) offsets: Vec<u8>,
	pub(crate) extra: Vec<u8>,
	pub(crate) row_count: u32,
}

#[instrument(
	name = "wire::encode_result_sets",
	level = "trace",
	skip_all,
	fields(
		result_set_count = result_sets.len(),
		total_rows = result_sets.iter().map(|f| f.rows.len()).sum::<usize>(),
		bytes,
	),
)]
pub fn encode_result_sets(result_sets: &[ResultSet], options: &EncodeOptions) -> Result<Vec<u8>, EncodeError> {
	let mut buf = Vec::with_capacity(4096);
	reserve_message_header(&mut buf);
	for result_set in result_sets {
		encode_result_set(result_set, &mut buf, options)?;
	}
	write_message_header(&mut buf, result_sets.len() as u32);
	Span::current().record("bytes", buf.len());
	Ok(buf)
}

#[inline]
fn reserve_message_header(buf: &mut Vec<u8>) {
	buf.extend_from_slice(&[0u8; MESSAGE_HEADER_SIZE]);
}

#[inline]
fn write_message_header(buf: &mut [u8], result_set_count: u32) {
	let total_size = buf.len() as u32;
	buf[0..4].copy_from_slice(&RBCF_MAGIC.to_le_bytes());
	buf[4..6].copy_from_slice(&RBCF_VERSION.to_le_bytes());
	buf[6..8].copy_from_slice(&0u16.to_le_bytes());
	buf[8..12].copy_from_slice(&result_set_count.to_le_bytes());
	buf[12..16].copy_from_slice(&total_size.to_le_bytes());
}

fn encode_result_set(result_set: &ResultSet, buf: &mut Vec<u8>, options: &EncodeOptions) -> Result<(), EncodeError> {
	let result_set_start = buf.len();
	let row_count = result_set.rows.len() as u32;
	let column_count = length_u16("column count", result_set.layout.columns().len())?;

	reserve_result_set_header(buf);
	encode_result_set_columns(result_set, buf, options)?;

	let result_set_size = (buf.len() - result_set_start) as u32;
	let op = result_set.op.map_or(0, ChangeOp::as_u8);
	write_result_set_header(buf, result_set_start, row_count, column_count, op, result_set_size);
	Ok(())
}

#[inline]
fn reserve_result_set_header(buf: &mut Vec<u8>) {
	buf.extend_from_slice(&[0u8; RESULT_SET_HEADER_SIZE]);
}

#[inline]
fn encode_result_set_columns(
	result_set: &ResultSet,
	buf: &mut Vec<u8>,
	options: &EncodeOptions,
) -> Result<(), EncodeError> {
	for column in result_set.layout.columns() {
		encode_column(column, &result_set.rows, buf, options)?;
	}
	Ok(())
}

#[inline]
fn write_result_set_header(
	buf: &mut [u8],
	result_set_start: usize,
	row_count: u32,
	column_count: u16,
	op: u8,
	result_set_size: u32,
) {
	let h = result_set_start;
	buf[h..h + 4].copy_from_slice(&row_count.to_le_bytes());
	buf[h + 4..h + 6].copy_from_slice(&column_count.to_le_bytes());
	buf[h + 6] = 0;
	buf[h + 7] = op;
	buf[h + 8..h + 12].copy_from_slice(&result_set_size.to_le_bytes());
}

fn encode_column(
	column: &LayoutColumn,
	rows: &[Row],
	buf: &mut Vec<u8>,
	options: &EncodeOptions,
) -> Result<(), EncodeError> {
	let base_type = column.field_type.value_type.clone();
	let mut scratch = Scratch::for_type(&base_type, rows.len());
	for row in rows {
		scratch.push(row.value(column.slot))?;
	}
	if !column.field_type.optional && scratch.defined.iter().any(|defined| !defined) {
		return Err(EncodeError::NoneInBareColumn {
			column: column.name.clone(),
		});
	}
	let desired = options.force_encoding.unwrap_or_else(|| choose_encoding(&scratch, options.compression));
	let enc = try_encode_with(&column.field_type, &base_type, &scratch, desired)?;
	write_column(&column.name, &enc, buf)
}

fn try_encode_with(
	field_type: &FieldType,
	base_type: &ValueType,
	scratch: &Scratch,
	desired: Encoding,
) -> Result<EncodedColumn, EncodeError> {
	let has_nones = field_type.optional;
	let row_count = scratch.len() as u32;

	let result = match desired {
		Encoding::Dict => varlen::try_dict_varlen(scratch),
		Encoding::Rle => fixed::try_rle_fixed(scratch),
		Encoding::Delta => fixed::delta::try_delta_fixed(scratch),
		Encoding::DeltaRle => fixed::delta_rle::try_delta_rle_fixed(scratch),
		_ => None,
	};

	let mut enc = match result {
		Some(enc) => enc,
		None => {
			let plain = encode_plain(scratch)?;
			let mut extra = Vec::new();
			if let ValueType::Digest {
				inner: digest_inner,
				accuracy,
			} = base_type
			{
				encode_digest_params(
					&mut Writer::new(&mut extra),
					digest_inner.ok_or_else(|| {
						EncodeError::UnsupportedType(
							"a digest of an untyped input cannot be encoded".to_string(),
						)
					})?,
					*accuracy,
				)?;
			}
			EncodedColumn {
				type_code: plain.type_code,
				encoding: Encoding::Plain,
				flags: 0,
				nones: vec![],
				data: plain.data,
				offsets: plain.offsets,
				extra,
				row_count,
			}
		}
	};

	if let Some((precision, scale)) = params(base_type) {
		enc.extra = vec![precision.value(), scale.value()];
	}

	if has_nones {
		enc.nones = encode_bitvec(&scratch.defined);
		enc.flags |= COL_FLAG_HAS_NONES;
	}
	if let ValueType::Enum(name) = base_type {
		mark_enum(&mut enc, name.as_str())?;
	}
	if matches!(
		base_type,
		ValueType::DictionaryId(_) | ValueType::List(_) | ValueType::Record(_) | ValueType::Tuple(_)
	) {
		mark_composite(&mut enc, base_type)?;
	}
	enc.row_count = row_count;
	Ok(enc)
}

fn mark_enum(enc: &mut EncodedColumn, name: &str) -> Result<(), EncodeError> {
	let len = u16::try_from(name.len())
		.map_err(|_| EncodeError::UnsupportedType(format!("enum name {name} is longer than 65535 bytes")))?;
	let mut extra = Vec::with_capacity(2 + name.len() + enc.extra.len());
	extra.extend_from_slice(&len.to_le_bytes());
	extra.extend_from_slice(name.as_bytes());
	extra.append(&mut enc.extra);
	enc.extra = extra;
	enc.type_code = ValueKind::Enum.byte();
	Ok(())
}

fn mark_composite(enc: &mut EncodedColumn, base_type: &ValueType) -> Result<(), EncodeError> {
	let mut extra = Vec::new();
	encode_type_children(&mut Writer::new(&mut extra), base_type)?;
	extra.append(&mut enc.extra);
	enc.extra = extra;
	enc.type_code = ValueKind::of_type(base_type).byte();
	Ok(())
}

fn write_column(name: &str, enc: &EncodedColumn, buf: &mut Vec<u8>) -> Result<(), EncodeError> {
	let name_bytes = name.as_bytes();
	let name_len = length_u16("column name length", name_bytes.len())?;
	let name_pad = (4 - (name_bytes.len() % 4)) % 4;

	buf.push(enc.type_code);
	buf.push(enc.encoding as u8);
	buf.push(enc.flags);
	buf.push(0);
	buf.extend_from_slice(&name_len.to_le_bytes());
	buf.extend_from_slice(&0u16.to_le_bytes());
	buf.extend_from_slice(&enc.row_count.to_le_bytes());
	buf.extend_from_slice(&(enc.nones.len() as u32).to_le_bytes());
	buf.extend_from_slice(&(enc.data.len() as u32).to_le_bytes());
	buf.extend_from_slice(&(enc.offsets.len() as u32).to_le_bytes());
	buf.extend_from_slice(&(enc.extra.len() as u32).to_le_bytes());

	buf.extend_from_slice(name_bytes);
	for _ in 0..name_pad {
		buf.push(0);
	}

	buf.extend_from_slice(&enc.nones);

	buf.extend_from_slice(&enc.data);

	buf.extend_from_slice(&enc.offsets);

	buf.extend_from_slice(&enc.extra);
	Ok(())
}
