// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::fmt::Debug;

use arrow_array::{
	builder::{
		BooleanBuilder, FixedSizeBinaryBuilder, LargeBinaryBuilder, LargeStringBuilder, NullBuilder,
		PrimitiveBuilder,
	},
	types::{
		Date32Type, Float32Type, Float64Type, Int8Type, Int16Type, Int32Type, Int64Type,
		IntervalMonthDayNanoType, Time64NanosecondType, TimestampNanosecondType, UInt8Type, UInt16Type,
		UInt32Type, UInt64Type,
	},
};
use reifydb_value::value::{constraint::bytes::FieldBytes, dictionary::DictionaryId, value_type::ValueType};

use crate::value::column::builder::{decimal::DecimalBuilder, wide::WideBuilder};
pub(crate) mod array;
mod column;
pub mod decimal;
mod typed;
pub mod wide;

#[derive(Debug)]
pub struct ColumnBuilder {
	pub(crate) inner: TypedBuilder,
	pub(crate) optional: bool,
}

#[derive(Debug)]
pub enum TypedBuilder {
	Bool(BooleanBuilder),
	Int8(PrimitiveBuilder<Int8Type>),
	Int16(PrimitiveBuilder<Int16Type>),
	Int32(PrimitiveBuilder<Int32Type>),
	Int64(PrimitiveBuilder<Int64Type>),
	Int128(WideBuilder<i128>),
	Uint8(PrimitiveBuilder<UInt8Type>),
	Uint16(PrimitiveBuilder<UInt16Type>),
	Uint32(PrimitiveBuilder<UInt32Type>),
	Uint64(PrimitiveBuilder<UInt64Type>),
	Uint128(WideBuilder<u128>),
	Float32(PrimitiveBuilder<Float32Type>),
	Float64(PrimitiveBuilder<Float64Type>),
	Date(PrimitiveBuilder<Date32Type>),
	DateTime(PrimitiveBuilder<TimestampNanosecondType>),
	Time(PrimitiveBuilder<Time64NanosecondType>),
	Duration(PrimitiveBuilder<IntervalMonthDayNanoType>),
	IdentityId(FixedSizeBinaryBuilder),
	Uuid4(FixedSizeBinaryBuilder),
	Uuid7(FixedSizeBinaryBuilder),
	DictionaryId {
		builder: FixedSizeBinaryBuilder,
		dictionary_id: Option<DictionaryId>,
	},
	Utf8 {
		builder: LargeStringBuilder,
		bytes_max: FieldBytes,
	},
	Blob {
		builder: LargeBinaryBuilder,
		bytes_max: FieldBytes,
	},
	Decimal(DecimalBuilder),
	Any {
		builder: LargeBinaryBuilder,
		declared_type: Option<ValueType>,
	},
	Digest {
		builder: LargeBinaryBuilder,
		inner: ValueType,
		accuracy: u32,
	},
	None(NullBuilder),
}

#[cfg(test)]
mod tests;
