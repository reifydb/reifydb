// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::any::type_name;

use arrow_array::{
	Array, ArrayRef, BooleanArray, Date32Array, Decimal128Array, Decimal256Array, FixedSizeBinaryArray,
	Float32Array, Float64Array, Int8Array, Int16Array, Int32Array, Int64Array, IntervalMonthDayNanoArray,
	LargeBinaryArray, LargeStringArray, NullArray, Time64NanosecondArray, TimestampNanosecondArray, UInt8Array,
	UInt16Array, UInt32Array, UInt64Array,
};
use arrow_schema::{Field, FieldRef};

use crate::{
	error::{ColumnReadReason, ValueError},
	value::{
		Value,
		constraint::bytes::FieldBytes,
		container::{decimal_array::DecimalView, varlen_array::utf8_get_value},
		dictionary::DictionaryId,
		enum_variant::EnumVariant,
		value_type::{
			ValueType,
			field::{field_error, from_field},
		},
	},
};

mod access;
mod as_slice;
mod from_column_view;

#[derive(Clone, Debug)]
pub enum ViewData<'a> {
	Bool(&'a BooleanArray),
	Float32(&'a Float32Array),
	Float64(&'a Float64Array),
	Int8(&'a Int8Array),
	Int16(&'a Int16Array),
	Int32(&'a Int32Array),
	Int64(&'a Int64Array),
	Int128(&'a FixedSizeBinaryArray),
	Uint8(&'a UInt8Array),
	Uint16(&'a UInt16Array),
	Uint32(&'a UInt32Array),
	Uint64(&'a UInt64Array),
	Uint128(&'a FixedSizeBinaryArray),
	Utf8 {
		container: &'a LargeStringArray,
		bytes_max: FieldBytes,
	},
	Enum {
		container: &'a LargeStringArray,
		r#enum: String,
	},
	Date(&'a Date32Array),
	DateTime(&'a TimestampNanosecondArray),
	Time(&'a Time64NanosecondArray),
	Duration(&'a IntervalMonthDayNanoArray),
	IdentityId(&'a FixedSizeBinaryArray),
	Uuid4(&'a FixedSizeBinaryArray),
	Uuid7(&'a FixedSizeBinaryArray),
	Blob {
		container: &'a LargeBinaryArray,
		bytes_max: FieldBytes,
	},
	Decimal(DecimalView<'a>),
	Any {
		container: &'a LargeBinaryArray,
		declared_type: Option<ValueType>,
	},
	DictionaryId {
		container: &'a FixedSizeBinaryArray,
		dictionary_id: Option<DictionaryId>,
	},
	Digest {
		container: &'a LargeBinaryArray,
		inner: ValueType,
		accuracy: u32,
	},
	None {
		array: &'a NullArray,
	},
}

#[derive(Clone, Debug)]
pub struct ColumnView<'a> {
	pub data: ViewData<'a>,
	pub field: &'a Field,
}

impl<'a> TryFrom<(&'a ArrayRef, &'a Field)> for ColumnView<'a> {
	type Error = ValueError;

	fn try_from((array, field): (&'a ArrayRef, &'a Field)) -> Result<Self, ValueError> {
		if array.data_type() != field.data_type() {
			return Err(field_error(format!(
				"column {} holds arrow type {}, but its field says {}",
				field.name(),
				array.data_type(),
				field.data_type()
			)));
		}
		Ok(ColumnView {
			data: view_data(array, field)?,
			field,
		})
	}
}

impl<'a> TryFrom<&'a (FieldRef, ArrayRef)> for ColumnView<'a> {
	type Error = ValueError;

	fn try_from((field, array): &'a (FieldRef, ArrayRef)) -> Result<Self, ValueError> {
		ColumnView::try_from((array, field.as_ref()))
	}
}

fn view_data<'a>(array: &'a ArrayRef, field: &'a Field) -> Result<ViewData<'a>, ValueError> {
	let field_type = from_field(field)?;
	let Some(value_type) = field_type.value_type else {
		return Ok(ViewData::None {
			array: downcast(array, field)?,
		});
	};
	let bare = match value_type {
		ValueType::Option(inner) => *inner,
		other => other,
	};
	Ok(match bare {
		ValueType::Bool => ViewData::Bool(downcast(array, field)?),
		ValueType::Float32 => ViewData::Float32(downcast(array, field)?),
		ValueType::Float64 => ViewData::Float64(downcast(array, field)?),
		ValueType::Int8 => ViewData::Int8(downcast(array, field)?),
		ValueType::Int16 => ViewData::Int16(downcast(array, field)?),
		ValueType::Int32 => ViewData::Int32(downcast(array, field)?),
		ValueType::Int64 => ViewData::Int64(downcast(array, field)?),
		ValueType::Int128 => ViewData::Int128(downcast(array, field)?),
		ValueType::Uint8 => ViewData::Uint8(downcast(array, field)?),
		ValueType::Uint16 => ViewData::Uint16(downcast(array, field)?),
		ValueType::Uint32 => ViewData::Uint32(downcast(array, field)?),
		ValueType::Uint64 => ViewData::Uint64(downcast(array, field)?),
		ValueType::Uint128 => ViewData::Uint128(downcast(array, field)?),
		ValueType::Utf8 => ViewData::Utf8 {
			container: downcast(array, field)?,
			bytes_max: field_type.bytes_max.unwrap_or(FieldBytes::MAX),
		},
		ValueType::Enum(name) => ViewData::Enum {
			container: downcast(array, field)?,
			r#enum: name.clone(),
		},
		ValueType::Date => ViewData::Date(downcast(array, field)?),
		ValueType::DateTime => ViewData::DateTime(downcast(array, field)?),
		ValueType::Time => ViewData::Time(downcast(array, field)?),
		ValueType::Duration => ViewData::Duration(downcast(array, field)?),
		ValueType::IdentityId => ViewData::IdentityId(downcast(array, field)?),
		ValueType::Uuid4 => ViewData::Uuid4(downcast(array, field)?),
		ValueType::Uuid7 => ViewData::Uuid7(downcast(array, field)?),
		ValueType::Blob => ViewData::Blob {
			container: downcast(array, field)?,
			bytes_max: field_type.bytes_max.unwrap_or(FieldBytes::MAX),
		},
		ValueType::Decimal {
			..
		} => match array.as_any().downcast_ref::<Decimal128Array>() {
			Some(container) => ViewData::Decimal(DecimalView::Decimal128(container)),
			None => ViewData::Decimal(DecimalView::Decimal256(downcast::<Decimal256Array>(array, field)?)),
		},
		ValueType::Any | ValueType::List(_) | ValueType::Record(_) | ValueType::Tuple(_) => ViewData::Any {
			container: downcast(array, field)?,
			declared_type: field_type.declared_type,
		},
		ValueType::DictionaryId => ViewData::DictionaryId {
			container: downcast(array, field)?,
			dictionary_id: field_type.dictionary_id,
		},
		ValueType::Digest {
			inner,
			accuracy,
		} => ViewData::Digest {
			container: downcast(array, field)?,
			inner: *inner,
			accuracy,
		},
		ValueType::Option(_) => {
			return Err(field_error(format!("column {} has a nested Option type", field.name())));
		}
	})
}

fn downcast<'a, T: 'static>(array: &'a ArrayRef, field: &Field) -> Result<&'a T, ValueError> {
	array.as_any().downcast_ref::<T>().ok_or_else(|| {
		field_error(format!(
			"column {} holds arrow type {}, which is not a {}",
			field.name(),
			array.data_type(),
			type_name::<T>()
		))
	})
}

pub trait FromColumnView: Sized {
	fn from_column_view(view: &ColumnView<'_>, index: usize) -> Result<Option<Self>, ColumnReadReason>;
}

pub trait AsSlice<'a, T> {
	fn as_slice(&self) -> &'a [T];
}

fn enum_get_value(container: &LargeStringArray, r#enum: &str, index: usize) -> Value {
	match utf8_get_value(container, index) {
		Value::Utf8(variant) => Value::Enum(EnumVariant::new(r#enum, variant)),
		none => none,
	}
}
