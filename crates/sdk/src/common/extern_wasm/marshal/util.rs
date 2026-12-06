// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use arrow_array::RecordBatch;
use reifydb_codec::tag::ValueKind;
use reifydb_core::error::diagnostic::flow::external::extern_column_type_unsupported;
use reifydb_value::{
	error,
	error::ValueError,
	value::{
		column_view::{ColumnView, ViewData},
		system_columns::user_columns,
	},
};

pub fn ensure_marshallable(batch: &RecordBatch) -> Result<(), ValueError> {
	for (field, array) in user_columns(batch) {
		ensure_view_marshallable(&ColumnView::try_from((array, field.as_ref()))?)?;
	}
	Ok(())
}

pub(crate) fn ensure_view_marshallable(view: &ColumnView<'_>) -> Result<(), ValueError> {
	if matches!(column_data_to_type_code(view), ValueKind::Digest) {
		return Err(error!(extern_column_type_unsupported(view.field.name(), view.get_type())));
	}
	Ok(())
}

pub(crate) fn column_data_to_type_code(view: &ColumnView<'_>) -> ValueKind {
	match &view.data {
		ViewData::Enum {
			..
		} => unreachable!("enum columns are only made at the result edge"),
		ViewData::Bool(_) => ValueKind::Bool,
		ViewData::Float32(_) => ValueKind::Float32,
		ViewData::Float64(_) => ValueKind::Float64,
		ViewData::Int8(_) => ValueKind::Int8,
		ViewData::Int16(_) => ValueKind::Int16,
		ViewData::Int32(_) => ValueKind::Int32,
		ViewData::Int64(_) => ValueKind::Int64,
		ViewData::Int128(_) => ValueKind::Int128,
		ViewData::Uint8(_) => ValueKind::Uint8,
		ViewData::Uint16(_) => ValueKind::Uint16,
		ViewData::Uint32(_) => ValueKind::Uint32,
		ViewData::Uint64(_) => ValueKind::Uint64,
		ViewData::Uint128(_) => ValueKind::Uint128,
		ViewData::Utf8 {
			..
		} => ValueKind::Utf8,
		ViewData::Date(_) => ValueKind::Date,
		ViewData::DateTime(_) => ValueKind::DateTime,
		ViewData::Time(_) => ValueKind::Time,
		ViewData::Duration(_) => ValueKind::Duration,
		ViewData::IdentityId(_) => ValueKind::IdentityId,
		ViewData::Uuid4(_) => ValueKind::Uuid4,
		ViewData::Uuid7(_) => ValueKind::Uuid7,
		ViewData::Blob {
			..
		} => ValueKind::Blob,
		ViewData::Decimal(_) => ValueKind::Decimal,
		ViewData::Any {
			..
		} => ValueKind::Any,
		ViewData::DictionaryId {
			..
		} => ValueKind::DictionaryId,
		ViewData::Digest {
			..
		} => ValueKind::Digest,
		ViewData::None {
			..
		} => ValueKind::None,
	}
}
