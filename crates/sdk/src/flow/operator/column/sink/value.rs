// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::{operator::EncodedOperatorRowBuilder, shape::RowShape};
use reifydb_value::value::{
	Value,
	blob::Blob,
	constraint::{precision::Precision, scale::Scale},
	date::Date,
	datetime::DateTime,
	decimal::Decimal,
	dictionary::DictionaryEntryId,
	duration::Duration,
	time::Time,
	value_type::interned::TypeRef,
};

use crate::error::SdkError;

mod sealed {
	pub trait Sealed {}
}

pub trait SinkValue: sealed::Sealed {
	type Fit: Copy;

	#[inline]
	fn writes_none(&self) -> bool {
		false
	}

	fn build_value(&self, fit: Self::Fit, column: usize) -> Result<Value, SdkError>;

	#[inline]
	fn check_field(&self, _shape: &RowShape, _index: usize) -> Result<(), SdkError> {
		Ok(())
	}

	fn set_field(&self, shape: &RowShape, row: &mut EncodedOperatorRowBuilder, index: usize);
}

macro_rules! fixed_value {
	($($t:ty => $value:path),* $(,)?) => {$(
		impl sealed::Sealed for $t {}

		impl SinkValue for $t {
			type Fit = ();

			#[inline]
			fn build_value(&self, _fit: (), _column: usize) -> Result<Value, SdkError> {
				Ok($value(*self))
			}

			#[inline]
			fn set_field(&self, shape: &RowShape, row: &mut EncodedOperatorRowBuilder, index: usize) {
				shape.set::<$t>(row, index, *self);
			}
		}
	)*};
}

macro_rules! float_value {
	($($t:ty => $value:path),* $(,)?) => {$(
		impl sealed::Sealed for $t {}

		impl SinkValue for $t {
			type Fit = ();

			#[inline]
			fn writes_none(&self) -> bool {
				self.is_nan()
			}

			#[inline]
			fn build_value(&self, _fit: (), _column: usize) -> Result<Value, SdkError> {
				Ok($value(*self))
			}

			#[inline]
			fn set_field(&self, shape: &RowShape, row: &mut EncodedOperatorRowBuilder, index: usize) {
				shape.set::<$t>(row, index, *self);
			}
		}
	)*};
}

fixed_value!(
	u8 => Value::Uint8,
	u16 => Value::Uint16,
	u32 => Value::Uint32,
	u64 => Value::Uint64,
	u128 => Value::Uint128,
	i8 => Value::Int8,
	i16 => Value::Int16,
	i32 => Value::Int32,
	i64 => Value::Int64,
	i128 => Value::Int128,
	bool => Value::Bool,
	Date => Value::Date,
	DateTime => Value::DateTime,
	Time => Value::Time,
	Duration => Value::Duration,
);

float_value!(f32 => Value::float32, f64 => Value::float64);

impl sealed::Sealed for str {}

impl SinkValue for str {
	type Fit = ();

	#[inline]
	fn build_value(&self, _fit: (), _column: usize) -> Result<Value, SdkError> {
		Ok(Value::Utf8(self.to_string()))
	}

	#[inline]
	fn set_field(&self, shape: &RowShape, row: &mut EncodedOperatorRowBuilder, index: usize) {
		shape.set_utf8(row, index, self);
	}
}

impl sealed::Sealed for [u8] {}

impl SinkValue for [u8] {
	type Fit = ();

	#[inline]
	fn build_value(&self, _fit: (), _column: usize) -> Result<Value, SdkError> {
		Ok(Value::Blob(Blob::new(self.to_vec())))
	}

	#[inline]
	fn set_field(&self, shape: &RowShape, row: &mut EncodedOperatorRowBuilder, index: usize) {
		shape.set_blob_from_slice(row, index, self);
	}
}

impl sealed::Sealed for Decimal {}

impl SinkValue for Decimal {
	type Fit = (Precision, Scale);

	#[inline]
	fn build_value(&self, (precision, scale): (Precision, Scale), column: usize) -> Result<Value, SdkError> {
		let fitted = self.fits(precision.value(), scale.value()).ok_or_else(|| {
			SdkError::InvalidInput(format!(
				"{self} does not fit native sink column {column} of precision {} and scale {}",
				precision.value(),
				scale.value()
			))
		})?;
		Ok(Value::Decimal(fitted))
	}

	#[inline]
	fn check_field(&self, shape: &RowShape, index: usize) -> Result<(), SdkError> {
		if shape.decimal_fits(index, self) {
			return Ok(());
		}
		Err(SdkError::InvalidInput(format!(
			"decimal {self} does not fit output field {} of {}",
			shape.fields()[index].name,
			shape.fields()[index].constraint.get_type()
		)))
	}

	#[inline]
	fn set_field(&self, shape: &RowShape, row: &mut EncodedOperatorRowBuilder, index: usize) {
		shape.set_decimal(row, index, self);
	}
}

impl sealed::Sealed for DictionaryEntryId {}

impl SinkValue for DictionaryEntryId {
	type Fit = TypeRef;

	#[inline]
	fn build_value(&self, decoded: TypeRef, _column: usize) -> Result<Value, SdkError> {
		Ok(DictionaryEntryId::to_value(*self, decoded))
	}

	#[inline]
	fn set_field(&self, shape: &RowShape, row: &mut EncodedOperatorRowBuilder, index: usize) {
		shape.set_dictionary_id(row, index, self);
	}
}
