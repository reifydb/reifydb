// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{borrow::Borrow, sync::Arc};

use arrow_array::{Array, ArrayRef, Decimal128Array, Decimal256Array, PrimitiveArray};
use arrow_buffer::{ScalarBuffer, i256};
use arrow_schema::DataType;
use ethnum::I256;

use crate::value::{
	Value,
	constraint::{precision::Precision, scale::Scale},
	decimal::{Decimal, unscaled},
};

pub const DECIMAL128_MAX_PRECISION: u8 = 38;

#[derive(Clone, Debug)]
pub enum DecimalArray {
	Decimal128(Decimal128Array),
	Decimal256(Decimal256Array),
}

impl DecimalArray {
	pub fn from_unscaled(precision: Precision, scale: Scale, values: impl IntoIterator<Item = I256>) -> Self {
		let values = values.into_iter().inspect(|&value| {
			assert!(
				unscaled::digits(value) <= precision.value(),
				"unscaled value {value} does not fit precision {precision}"
			)
		});
		if precision.value() <= DECIMAL128_MAX_PRECISION {
			let natives: Vec<i128> = values
				.map(|value| i128::try_from(value).expect("a value within precision 38 fits i128"))
				.collect();
			DecimalArray::Decimal128(
				PrimitiveArray::new(ScalarBuffer::from(natives), None)
					.with_data_type(data_type(precision, scale)),
			)
		} else {
			let natives: Vec<i256> = values.map(unscaled_to_arrow).collect();
			DecimalArray::Decimal256(
				PrimitiveArray::new(ScalarBuffer::from(natives), None)
					.with_data_type(data_type(precision, scale)),
			)
		}
	}

	pub fn view(&self) -> DecimalView<'_> {
		DecimalView::from(self)
	}

	pub fn into_array(self) -> ArrayRef {
		match self {
			DecimalArray::Decimal128(array) => Arc::new(array),
			DecimalArray::Decimal256(array) => Arc::new(array),
		}
	}

	pub fn len(&self) -> usize {
		self.view().len()
	}

	pub fn is_empty(&self) -> bool {
		self.len() == 0
	}

	pub fn precision(&self) -> Precision {
		self.view().precision()
	}

	pub fn scale(&self) -> Scale {
		self.view().scale()
	}

	pub fn data_type(&self) -> &DataType {
		self.view().data_type()
	}

	pub fn unscaled_at(&self, index: usize) -> Option<I256> {
		self.view().unscaled_at(index)
	}

	pub fn unscaled_values(&self) -> Vec<I256> {
		self.view().unscaled_values()
	}
}

#[derive(Clone, Copy, Debug)]
pub enum DecimalView<'a> {
	Decimal128(&'a Decimal128Array),
	Decimal256(&'a Decimal256Array),
}

impl<'a> From<&'a DecimalArray> for DecimalView<'a> {
	fn from(array: &'a DecimalArray) -> Self {
		match array {
			DecimalArray::Decimal128(array) => DecimalView::Decimal128(array),
			DecimalArray::Decimal256(array) => DecimalView::Decimal256(array),
		}
	}
}

impl<'a> From<&DecimalView<'a>> for DecimalView<'a> {
	fn from(view: &DecimalView<'a>) -> Self {
		*view
	}
}

impl From<DecimalView<'_>> for DecimalArray {
	fn from(view: DecimalView<'_>) -> Self {
		match view {
			DecimalView::Decimal128(array) => DecimalArray::Decimal128(array.clone()),
			DecimalView::Decimal256(array) => DecimalArray::Decimal256(array.clone()),
		}
	}
}

impl<'a> DecimalView<'a> {
	pub fn array(&self) -> &'a dyn Array {
		match *self {
			DecimalView::Decimal128(array) => array,
			DecimalView::Decimal256(array) => array,
		}
	}

	pub fn len(&self) -> usize {
		self.array().len()
	}

	pub fn is_empty(&self) -> bool {
		self.len() == 0
	}

	pub fn precision(&self) -> Precision {
		Precision::new(match *self {
			DecimalView::Decimal128(array) => array.precision(),
			DecimalView::Decimal256(array) => array.precision(),
		})
	}

	pub fn scale(&self) -> Scale {
		let scale = match *self {
			DecimalView::Decimal128(array) => array.scale(),
			DecimalView::Decimal256(array) => array.scale(),
		};
		Scale::new(u8::try_from(scale).expect("decimal arrays are built with a non-negative scale"))
	}

	pub fn data_type(&self) -> &'a DataType {
		self.array().data_type()
	}

	pub fn unscaled_at(&self, index: usize) -> Option<I256> {
		match *self {
			DecimalView::Decimal128(array) => array.values().get(index).map(|&value| I256::new(value)),
			DecimalView::Decimal256(array) => array.values().get(index).map(|&value| unscaled_from_arrow(value)),
		}
	}

	pub fn unscaled_values(&self) -> Vec<I256> {
		match *self {
			DecimalView::Decimal128(array) => array.values().iter().map(|&value| I256::new(value)).collect(),
			DecimalView::Decimal256(array) => array.values().iter().map(|&value| unscaled_from_arrow(value)).collect(),
		}
	}
}

impl PartialEq for DecimalArray {
	fn eq(&self, other: &Self) -> bool {
		self.len() == other.len()
			&& (0..self.len()).all(|index| decimal_at(self, index) == decimal_at(other, index))
	}
}

pub fn unscaled_to_arrow(value: I256) -> i256 {
	i256::from_le_bytes(value.to_le_bytes())
}

pub fn unscaled_from_arrow(value: i256) -> I256 {
	I256::from_le_bytes(value.to_le_bytes())
}

pub fn data_type(precision: Precision, scale: Scale) -> DataType {
	if precision.value() <= DECIMAL128_MAX_PRECISION {
		DataType::Decimal128(precision.value(), scale.value() as i8)
	} else {
		DataType::Decimal256(precision.value(), scale.value() as i8)
	}
}

pub fn decimal_array<B: Borrow<Decimal>>(
	precision: Precision,
	scale: Scale,
	values: impl IntoIterator<Item = B>,
) -> DecimalArray {
	let unscaled = values.into_iter().map(|value| {
		let value = value.borrow();
		value.rescale(scale.value())
			.unwrap_or_else(|| panic!("decimal {value} does not rescale exactly to scale {scale}"))
			.unscaled()
	});
	DecimalArray::from_unscaled(precision, scale, unscaled)
}

pub fn decimal_at<'a>(array: impl Into<DecimalView<'a>>, index: usize) -> Option<Decimal> {
	checked_decimal_at(array, index).expect("a decimal array holds only valid decimals")
}

pub fn checked_decimal_at<'a>(array: impl Into<DecimalView<'a>>, index: usize) -> Option<Option<Decimal>> {
	let array = array.into();
	let scale = array.scale().value();
	match array.unscaled_at(index) {
		Some(value) => Decimal::from_parts(value, scale).map(Some),
		None => Some(None),
	}
}

pub fn decimals<'a>(array: impl Into<DecimalView<'a>>) -> Vec<Decimal> {
	let array = array.into();
	(0..array.len()).filter_map(|index| decimal_at(array, index)).collect()
}

pub fn decimal_get_value<'a>(array: impl Into<DecimalView<'a>>, index: usize) -> Value {
	decimal_at(array, index).map(Value::Decimal).unwrap_or_else(Value::none)
}

pub fn decimal_as_string<'a>(array: impl Into<DecimalView<'a>>, index: usize) -> String {
	decimal_at(array, index).map(|value| value.to_string()).unwrap_or_else(|| "none".to_string())
}

#[cfg(test)]
pub(crate) mod tests;
