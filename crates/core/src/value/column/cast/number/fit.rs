// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use arrow_array::ArrayRef;
use arrow_buffer::i256;
use arrow_schema::FieldRef;
use reifydb_value::{
	error::ValueError,
	fragment::LazyFragment,
	value::{
		decimal::{Decimal, unscaled},
		number::safe::convert::SafeConvert,
		value_type::{ValueType, get::GetType},
	},
};

use crate::value::column::{builder::ColumnBuilder, cast::convert::Convert};

pub(crate) struct Fit<T> {
	value: T,
	precision: u8,
	scale: u8,
}

impl<T> Fit<T> {
	fn new(value: T, target: &ValueType) -> Self {
		let (precision, scale) = match target {
			ValueType::Decimal {
				precision,
				scale,
			} => (precision.value(), scale.value()),
			other => unreachable!("{other:?} carries no precision"),
		};
		Self {
			value,
			precision,
			scale,
		}
	}

	fn bound(&self) -> i256 {
		unscaled::pow10(self.precision).expect("a precision is at most 76 digits").wrapping_sub(i256::ONE)
	}
}

impl<T: GetType> GetType for Fit<T> {
	fn get_type() -> ValueType {
		T::get_type()
	}
}

impl SafeConvert<Decimal> for Fit<Decimal> {
	fn checked_convert(self) -> Option<Decimal> {
		let rounded = self.value.round_to_scale(self.scale)?;
		(rounded.digits() <= self.precision).then_some(rounded)
	}

	fn saturating_convert(self) -> Decimal {
		let bound = self.bound();
		let unscaled = match self.value.round_to_scale(self.scale) {
			Some(rounded) => rounded.unscaled().clamp(bound.wrapping_neg(), bound),
			None if self.value.is_negative() => bound.wrapping_neg(),
			None => bound,
		};
		Decimal::from_parts(unscaled, self.scale).expect("a clamped value is a decimal")
	}

	fn wrapping_convert(self) -> Decimal {
		self.saturating_convert()
	}
}

pub(crate) fn fit_one<T>(
	ctx: &impl Convert,
	value: T,
	target: &ValueType,
	lazy_fragment: &impl LazyFragment,
) -> Result<Option<T>, ValueError>
where
	T: GetType,
	Fit<T>: SafeConvert<T>,
{
	ctx.convert::<Fit<T>, T>(Fit::new(value, target), || lazy_fragment.fragment())
}

pub(crate) fn convert_fitted<From, To>(
	ctx: &impl Convert,
	value: From,
	target: &ValueType,
	lazy_fragment: &impl LazyFragment,
) -> Result<Option<To>, ValueError>
where
	From: SafeConvert<To> + GetType,
	To: GetType,
	Fit<To>: SafeConvert<To>,
{
	match ctx.convert::<From, To>(value, || lazy_fragment.fragment())? {
		Some(value) => fit_one(ctx, value, target, lazy_fragment),
		None => Ok(None),
	}
}

pub(crate) fn convert_family<From, To>(
	values: &[From],
	name: &str,
	ctx: impl Convert,
	lazy_fragment: impl LazyFragment,
	target: ValueType,
	mut push: impl FnMut(&mut ColumnBuilder, To),
) -> Result<(FieldRef, ArrayRef), ValueError>
where
	From: Clone + SafeConvert<To> + GetType,
	To: GetType,
	Fit<To>: SafeConvert<To>,
{
	let mut out = ColumnBuilder::with_capacity(target.clone(), values.len());
	for value in values {
		match convert_fitted::<From, To>(&ctx, value.clone(), &target, &lazy_fragment)? {
			Some(value) => push(&mut out, value),
			None => out.push_none(),
		}
	}
	Ok(out.finish(name))
}
