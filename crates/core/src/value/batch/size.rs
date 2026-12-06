// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::mem;

use arrow_array::{Array, ArrowPrimitiveType, GenericByteArray, PrimitiveArray, RecordBatch, types::ByteArrayType};
use reifydb_value::{
	error::ValueError,
	value::{
		column_view::{ColumnView, ViewData},
		container::{
			decimal_array::DecimalView,
			digest_array::{self},
		},
		digest::Digest,
	},
};

use crate::{metrics::heap::HeapSize, value::batch::views};
pub fn data_size(batch: &RecordBatch) -> Result<usize, ValueError> {
	Ok(views(batch)?.iter().map(view_data_size).sum())
}

fn view_data_size(view: &ColumnView<'_>) -> usize {
	match &view.data {
		ViewData::Digest {
			container,
			..
		} => {
			varlen_size(*container)
				+ digest_array::iter(container)
					.flatten()
					.map(|digest| mem::size_of::<Digest>() + digest.heap_size())
					.sum::<usize>()
		}
		ViewData::Bool(a) => a.len(),
		ViewData::Decimal(DecimalView::Decimal128(d)) => primitive_size(*d),
		ViewData::Decimal(DecimalView::Decimal256(d)) => primitive_size(*d),
		ViewData::None {
			..
		} => 0,
		ViewData::Float32(a) => primitive_size(*a),
		ViewData::Float64(a) => primitive_size(*a),
		ViewData::Int1(a) => primitive_size(*a),
		ViewData::Int16(a) => primitive_size(*a),
		ViewData::Int32(a) => primitive_size(*a),
		ViewData::Int64(a) => primitive_size(*a),
		ViewData::Uint1(a) => primitive_size(*a),
		ViewData::Uint16(a) => primitive_size(*a),
		ViewData::Uint32(a) => primitive_size(*a),
		ViewData::Uint64(a) => primitive_size(*a),
		ViewData::Date(t) => primitive_size(*t),
		ViewData::DateTime(t) => primitive_size(*t),
		ViewData::Time(t) => primitive_size(*t),
		ViewData::Duration(t) => primitive_size(*t),
		ViewData::IdentityId(u)
		| ViewData::Uuid4(u)
		| ViewData::Uuid7(u)
		| ViewData::Int128(u)
		| ViewData::Uint128(u)
		| ViewData::DictionaryId {
			container: u,
			..
		} => u.len() * u.value_length() as usize,
		ViewData::Utf8 {
			container: v,
			..
		}
		| ViewData::Enum {
			container: v,
			..
		} => varlen_size(*v),
		ViewData::Blob {
			container: v,
			..
		}
		| ViewData::Any {
			container: v,
			..
		} => varlen_size(*v),
	}
}

fn primitive_size<A: ArrowPrimitiveType>(array: &PrimitiveArray<A>) -> usize {
	array.len() * mem::size_of::<A::Native>()
}

fn varlen_size<T: ByteArrayType<Offset = i64>>(array: &GenericByteArray<T>) -> usize {
	let offsets = array.value_offsets();
	let payload = offsets[offsets.len() - 1] - offsets[0];
	usize::try_from(payload).unwrap_or_else(|_| panic!("negative payload length {payload} in a byte array"))
		+ array.len() * mem::size_of::<i64>()
}
