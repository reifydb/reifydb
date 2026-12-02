// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::fmt::Debug;

use arrow_array::{
	builder::{ArrayBuilder, PrimitiveBuilder},
	types::{Decimal128Type, Decimal256Type},
};
use arrow_buffer::{NullBuffer, i256};
use reifydb_value::value::{
	constraint::{precision::Precision, scale::Scale},
	container::decimal_array::{self, DECIMAL128_MAX_PRECISION, DecimalArray, DecimalView, decimal_at},
	decimal::{Decimal, unscaled},
};

use crate::value::column::builder::array::primitive_builder;
#[derive(Debug)]
pub enum DecimalBuilder {
	Decimal128 {
		builder: PrimitiveBuilder<Decimal128Type>,
		precision: Precision,
		scale: Scale,
	},
	Decimal256 {
		builder: PrimitiveBuilder<Decimal256Type>,
		precision: Precision,
		scale: Scale,
	},
}

impl DecimalBuilder {
	pub fn with_capacity(precision: Precision, scale: Scale, capacity: usize) -> Self {
		let data_type = decimal_array::data_type(precision, scale);
		if precision.value() <= DECIMAL128_MAX_PRECISION {
			DecimalBuilder::Decimal128 {
				builder: PrimitiveBuilder::with_capacity(capacity).with_data_type(data_type),
				precision,
				scale,
			}
		} else {
			DecimalBuilder::Decimal256 {
				builder: PrimitiveBuilder::with_capacity(capacity).with_data_type(data_type),
				precision,
				scale,
			}
		}
	}

	pub(crate) fn from_array(array: DecimalArray) -> Self {
		let (precision, scale) = (array.precision(), array.scale());
		match array {
			DecimalArray::Decimal128(array) => DecimalBuilder::Decimal128 {
				builder: primitive_builder(array),
				precision,
				scale,
			},
			DecimalArray::Decimal256(array) => DecimalBuilder::Decimal256 {
				builder: primitive_builder(array),
				precision,
				scale,
			},
		}
	}

	pub fn precision(&self) -> Precision {
		match self {
			DecimalBuilder::Decimal128 {
				precision,
				..
			}
			| DecimalBuilder::Decimal256 {
				precision,
				..
			} => *precision,
		}
	}

	pub fn scale(&self) -> Scale {
		match self {
			DecimalBuilder::Decimal128 {
				scale,
				..
			}
			| DecimalBuilder::Decimal256 {
				scale,
				..
			} => *scale,
		}
	}

	pub fn len(&self) -> usize {
		match self {
			DecimalBuilder::Decimal128 {
				builder,
				..
			} => builder.len(),
			DecimalBuilder::Decimal256 {
				builder,
				..
			} => builder.len(),
		}
	}

	pub fn is_empty(&self) -> bool {
		self.len() == 0
	}

	pub fn finish(&mut self) -> DecimalArray {
		match self {
			DecimalBuilder::Decimal128 {
				builder,
				..
			} => DecimalArray::Decimal128(builder.finish()),
			DecimalBuilder::Decimal256 {
				builder,
				..
			} => DecimalArray::Decimal256(builder.finish()),
		}
	}

	pub(crate) fn append_null(&mut self) {
		match self {
			DecimalBuilder::Decimal128 {
				builder,
				..
			} => builder.append_null(),
			DecimalBuilder::Decimal256 {
				builder,
				..
			} => builder.append_null(),
		}
	}

	pub fn push(&mut self, value: &Decimal) {
		if let Some(fitted) = value.fits(self.precision().value(), self.scale().value()) {
			return self.append_fitting(fitted.unscaled());
		}
		let fitted = self.widen_for(value);
		self.append_fitting(fitted.unscaled());
	}

	pub(crate) fn append_array(&mut self, array: DecimalView<'_>) {
		match (self, array) {
			(
				DecimalBuilder::Decimal128 {
					builder,
					precision,
					scale,
				},
				DecimalView::Decimal128(array),
			) if array.precision() == precision.value() && array.scale() as u8 == scale.value() => builder.append_array(array),
			(
				DecimalBuilder::Decimal256 {
					builder,
					precision,
					scale,
				},
				DecimalView::Decimal256(array),
			) if array.precision() == precision.value() && array.scale() as u8 == scale.value() => builder.append_array(array),
			(this, array) => {
				let nulls = decimal_nulls(array);
				for index in 0..array.len() {
					if nulls.as_ref().is_some_and(|nulls| nulls.is_null(index)) {
						this.append_null();
						continue;
					}
					let value = decimal_at(array, index).expect("index is below the array length");
					this.push(&value);
				}
			}
		}
	}

	fn append_fitting(&mut self, unscaled: i256) {
		match self {
			DecimalBuilder::Decimal128 {
				builder,
				..
			} => builder.append_value(unscaled.to_i128().expect("a value within precision 38 fits i128")),
			DecimalBuilder::Decimal256 {
				builder,
				..
			} => builder.append_value(unscaled),
		}
	}

	fn widen_for(&mut self, value: &Decimal) -> Decimal {
		let (precision, scale) = (self.precision().value(), self.scale().value());
		let finished = self.finish();
		let nulls = decimal_nulls(&finished);
		let existing: Vec<Decimal> = finished
			.unscaled_values()
			.into_iter()
			.map(|unscaled| {
				Decimal::from_parts(unscaled, scale)
					.expect("a decimal builder holds only valid decimals")
			})
			.collect();
		let integer_digits = |decimal: &Decimal| decimal.digits().saturating_sub(decimal.scale());
		let needed = existing.iter().chain([value]).map(integer_digits).max().unwrap_or(0);
		let wide_scale = scale.max(value.scale()).min(unscaled::MAX_DIGITS - needed);
		let round = |decimal: &Decimal| {
			decimal.round_to_scale(wide_scale)
				.expect("rounding never adds a whole digit past the widest value")
		};
		let rounded: Vec<Decimal> = existing.iter().map(round).collect();
		let fitted = round(value);
		let wide_precision = ((precision - scale).max(needed) + wide_scale).min(unscaled::MAX_DIGITS);
		let mut widened = DecimalBuilder::with_capacity(
			Precision::new(wide_precision),
			Scale::new(wide_scale),
			rounded.len() + 1,
		);
		for (index, decimal) in rounded.into_iter().enumerate() {
			match nulls.as_ref().is_some_and(|nulls| nulls.is_null(index)) {
				true => widened.append_null(),
				false => widened.append_fitting(decimal.unscaled()),
			}
		}
		*self = widened;
		fitted
	}
}

fn decimal_nulls<'a>(array: impl Into<DecimalView<'a>>) -> Option<NullBuffer> {
	array.into().array().logical_nulls()
}
