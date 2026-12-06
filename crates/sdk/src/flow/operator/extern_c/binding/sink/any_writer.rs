// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::tag::ValueKind;

use crate::{
	common::{
		extern_c::binding::builder::{ColumnsBuilder, CommittedColumn},
		family::family_params_default,
	},
	error::SdkError,
	flow::operator::column::{
		sink::{column_type, unsupported_column},
		writer::{
			BlobWriter, BoolWriter, DateTimeWriter, DateWriter, DecimalWriter, DictionaryIdWriter,
			DurationWriter, F32Writer, F64Writer, I8Writer, I16Writer, I32Writer, I64Writer, I128Writer,
			TimeWriter, U8Writer, U16Writer, U32Writer, U64Writer, U128Writer, Utf8Writer,
		},
	},
};

pub(crate) enum AnyWriter<'a> {
	U8(U8Writer<'a>),
	U16(U16Writer<'a>),
	U32(U32Writer<'a>),
	U64(U64Writer<'a>),
	U128(U128Writer<'a>),
	I8(I8Writer<'a>),
	I16(I16Writer<'a>),
	I32(I32Writer<'a>),
	I64(I64Writer<'a>),
	I128(I128Writer<'a>),
	F32(F32Writer<'a>),
	F64(F64Writer<'a>),
	Date(DateWriter<'a>),
	DateTime(DateTimeWriter<'a>),
	Time(TimeWriter<'a>),
	Duration(DurationWriter<'a>),
	Bool(BoolWriter<'a>),
	Utf8(Utf8Writer<'a>),
	Blob(BlobWriter<'a>),
	Decimal(DecimalWriter<'a>),
	DictionaryId(DictionaryIdWriter<'a>),
	Passed(CommittedColumn),
}

impl<'a> AnyWriter<'a> {
	pub(crate) fn new(
		builder: &mut ColumnsBuilder<'a>,
		type_code: ValueKind,
		row_capacity: usize,
		var_bytes_hint: usize,
	) -> Result<AnyWriter<'a>, SdkError> {
		// SAFETY: this only launders the outer borrow's lifetime up to `'a`; each writer copies the
		// ctx pointer and buffer handle out of the builder and never keeps a reference into it, and
		// the ExternCContextRaw behind that pointer outlives `'a`.
		let builder: &mut ColumnsBuilder<'a> =
			unsafe { core::mem::transmute::<&mut ColumnsBuilder<'_>, &mut ColumnsBuilder<'a>>(builder) };
		column_type(type_code)?;
		if let Some((precision, scale)) = family_params_default(type_code) {
			return Ok(AnyWriter::Decimal(builder.decimal_writer(row_capacity, precision, scale)?));
		}
		Ok(match type_code {
			ValueKind::Uint1 => AnyWriter::U8(builder.u8_writer(row_capacity)?),
			ValueKind::Uint16 => AnyWriter::U16(builder.u16_writer(row_capacity)?),
			ValueKind::Uint32 => AnyWriter::U32(builder.u32_writer(row_capacity)?),
			ValueKind::Uint64 => AnyWriter::U64(builder.u64_writer(row_capacity)?),
			ValueKind::Uint128 => AnyWriter::U128(builder.u128_writer(row_capacity)?),
			ValueKind::Int1 => AnyWriter::I8(builder.i8_writer(row_capacity)?),
			ValueKind::Int16 => AnyWriter::I16(builder.i16_writer(row_capacity)?),
			ValueKind::Int32 => AnyWriter::I32(builder.i32_writer(row_capacity)?),
			ValueKind::Int64 => AnyWriter::I64(builder.i64_writer(row_capacity)?),
			ValueKind::Int128 => AnyWriter::I128(builder.i128_writer(row_capacity)?),
			ValueKind::Float32 => AnyWriter::F32(builder.f32_writer(row_capacity)?),
			ValueKind::Float64 => AnyWriter::F64(builder.f64_writer(row_capacity)?),
			ValueKind::Date => AnyWriter::Date(builder.date_writer(row_capacity)?),
			ValueKind::DateTime => AnyWriter::DateTime(builder.datetime_writer(row_capacity)?),
			ValueKind::Time => AnyWriter::Time(builder.time_writer(row_capacity)?),
			ValueKind::Duration => AnyWriter::Duration(builder.duration_writer(row_capacity)?),
			ValueKind::Bool => AnyWriter::Bool(builder.bool_writer(row_capacity)?),
			ValueKind::Utf8 => AnyWriter::Utf8(builder.utf8_writer(row_capacity, var_bytes_hint)?),
			ValueKind::Blob => AnyWriter::Blob(builder.blob_writer(row_capacity, var_bytes_hint)?),
			ValueKind::DictionaryId => AnyWriter::DictionaryId(builder.dictionary_id_writer(row_capacity)?),
			other => return Err(unsupported_column(other)),
		})
	}

	pub(crate) fn len(&self) -> usize {
		match self {
			AnyWriter::U8(w) => w.len(),
			AnyWriter::U16(w) => w.len(),
			AnyWriter::U32(w) => w.len(),
			AnyWriter::U64(w) => w.len(),
			AnyWriter::U128(w) => w.len(),
			AnyWriter::I8(w) => w.len(),
			AnyWriter::I16(w) => w.len(),
			AnyWriter::I32(w) => w.len(),
			AnyWriter::I64(w) => w.len(),
			AnyWriter::I128(w) => w.len(),
			AnyWriter::F32(w) => w.len(),
			AnyWriter::F64(w) => w.len(),
			AnyWriter::Date(w) => w.len(),
			AnyWriter::DateTime(w) => w.len(),
			AnyWriter::Time(w) => w.len(),
			AnyWriter::Duration(w) => w.len(),
			AnyWriter::Bool(w) => w.len(),
			AnyWriter::Utf8(w) => w.len(),
			AnyWriter::Blob(w) => w.len(),
			AnyWriter::Decimal(w) => w.len(),
			AnyWriter::DictionaryId(w) => w.len(),
			AnyWriter::Passed(c) => c.row_count(),
		}
	}

	pub(crate) fn finish(self) -> Result<CommittedColumn, SdkError> {
		match self {
			AnyWriter::U8(w) => w.finish(),
			AnyWriter::U16(w) => w.finish(),
			AnyWriter::U32(w) => w.finish(),
			AnyWriter::U64(w) => w.finish(),
			AnyWriter::U128(w) => w.finish(),
			AnyWriter::I8(w) => w.finish(),
			AnyWriter::I16(w) => w.finish(),
			AnyWriter::I32(w) => w.finish(),
			AnyWriter::I64(w) => w.finish(),
			AnyWriter::I128(w) => w.finish(),
			AnyWriter::F32(w) => w.finish(),
			AnyWriter::F64(w) => w.finish(),
			AnyWriter::Date(w) => w.finish(),
			AnyWriter::DateTime(w) => w.finish(),
			AnyWriter::Time(w) => w.finish(),
			AnyWriter::Duration(w) => w.finish(),
			AnyWriter::Bool(w) => w.finish(),
			AnyWriter::Utf8(w) => w.finish(),
			AnyWriter::Blob(w) => w.finish(),
			AnyWriter::Decimal(w) => w.finish(),
			AnyWriter::DictionaryId(w) => w.finish(),
			AnyWriter::Passed(c) => Ok(c),
		}
	}
}
