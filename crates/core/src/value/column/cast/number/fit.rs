// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::fmt::Debug;

use arrow_array::ArrayRef;
use arrow_buffer::i256;
use arrow_schema::FieldRef;
use reifydb_value::{
	error::ValueError,
	fragment::{Fragment, LazyFragment},
	value::{
		decimal::{Decimal, unscaled},
		number::safe::convert::SafeConvert,
		value_type::{ValueType, get::GetType},
	},
};

use crate::value::column::{builder::ColumnBuilder, cast::convert::Convert, push::Push};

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

pub(crate) fn push_fitted<T>(
	ctx: &impl Convert,
	out: &mut ColumnBuilder,
	value: T,
	target: &ValueType,
	fragment: Fragment,
) -> Result<(), ValueError>
where
	T: GetType + Debug,
	Fit<T>: SafeConvert<T>,
	ColumnBuilder: Push<T>,
{
	match ctx.convert::<Fit<T>, T>(Fit::new(value, target), &fragment)? {
		Some(value) => out.push::<T>(value),
		None => out.push_none(),
	}
	Ok(())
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
		let converted = match ctx.convert::<From, To>(value.clone(), || lazy_fragment.fragment())? {
			Some(value) => {
				ctx.convert::<Fit<To>, To>(Fit::new(value, &target), || lazy_fragment.fragment())?
			}
			None => None,
		};
		match converted {
			Some(value) => push(&mut out, value),
			None => out.push_none(),
		}
	}
	Ok(out.finish(name))
}
