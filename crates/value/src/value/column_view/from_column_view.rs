// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use arrow_array::Array;

use crate::{
	error::ColumnReadReason,
	value::{
		column_view::{ColumnView, FromColumnView, ViewData},
		container::{
			decimal_array::checked_decimal_at,
			temporal_array::{dates, datetimes, durations, times},
			uuid_array::{identity_ids, uuid4s, uuid7s},
			varlen_array::{self},
			wide_int_array::wide_at,
		},
		date::Date,
		datetime::DateTime,
		decimal::Decimal,
		duration::Duration,
		identity::IdentityId,
		time::Time,
		uuid::{Uuid4, Uuid7},
	},
};

fn wrong_type<T>() -> Result<Option<T>, ColumnReadReason> {
	Err(ColumnReadReason::WrongType)
}

macro_rules! impl_from_column_view_widening {
	($($t:ty => [$($variant:ident),*]),* $(,)?) => { $(
		impl FromColumnView for $t {
			fn from_column_view(view: &ColumnView<'_>, index: usize) -> Result<Option<Self>, ColumnReadReason> {
				match &view.data {
					$(ViewData::$variant(c) => Ok(c.values().get(index).map(|&v| <$t>::from(v))),)*
					_ => wrong_type(),
				}
			}
		}
	)* };
}

impl_from_column_view_widening!(
	i8 => [Int1],
	i16 => [Int1, Int16],
	i32 => [Int1, Int16, Int32],
	i64 => [Int1, Int16, Int32, Int64],
	u8 => [Uint1],
	u16 => [Uint1, Uint16],
	u32 => [Uint1, Uint16, Uint32],
	u64 => [Uint1, Uint16, Uint32, Uint64],
	f32 => [Float32],
	f64 => [Float32, Float64],
);

impl FromColumnView for i128 {
	fn from_column_view(view: &ColumnView<'_>, index: usize) -> Result<Option<Self>, ColumnReadReason> {
		match &view.data {
			ViewData::Int1(c) => Ok(c.values().get(index).map(|&v| i128::from(v))),
			ViewData::Int16(c) => Ok(c.values().get(index).map(|&v| i128::from(v))),
			ViewData::Int32(c) => Ok(c.values().get(index).map(|&v| i128::from(v))),
			ViewData::Int64(c) => Ok(c.values().get(index).map(|&v| i128::from(v))),
			ViewData::Int128(c) => Ok(wide_at::<i128>(c, index)),
			_ => wrong_type(),
		}
	}
}

impl FromColumnView for u128 {
	fn from_column_view(view: &ColumnView<'_>, index: usize) -> Result<Option<Self>, ColumnReadReason> {
		match &view.data {
			ViewData::Uint1(c) => Ok(c.values().get(index).map(|&v| u128::from(v))),
			ViewData::Uint16(c) => Ok(c.values().get(index).map(|&v| u128::from(v))),
			ViewData::Uint32(c) => Ok(c.values().get(index).map(|&v| u128::from(v))),
			ViewData::Uint64(c) => Ok(c.values().get(index).map(|&v| u128::from(v))),
			ViewData::Uint128(c) => Ok(wide_at::<u128>(c, index)),
			_ => wrong_type(),
		}
	}
}

impl FromColumnView for bool {
	fn from_column_view(view: &ColumnView<'_>, index: usize) -> Result<Option<Self>, ColumnReadReason> {
		match &view.data {
			ViewData::Bool(c) => Ok((index < c.len()).then(|| c.value(index))),
			_ => wrong_type(),
		}
	}
}

impl FromColumnView for String {
	fn from_column_view(view: &ColumnView<'_>, index: usize) -> Result<Option<Self>, ColumnReadReason> {
		match &view.data {
			ViewData::Utf8 {
				container,
				..
			} => Ok(varlen_array::get(*container, index).map(str::to_string)),
			_ => wrong_type(),
		}
	}
}

impl FromColumnView for Vec<u8> {
	fn from_column_view(view: &ColumnView<'_>, index: usize) -> Result<Option<Self>, ColumnReadReason> {
		match &view.data {
			ViewData::Blob {
				container,
				..
			} => Ok(varlen_array::get(*container, index).map(<[u8]>::to_vec)),
			_ => wrong_type(),
		}
	}
}

impl FromColumnView for Date {
	fn from_column_view(view: &ColumnView<'_>, index: usize) -> Result<Option<Self>, ColumnReadReason> {
		match &view.data {
			ViewData::Date(c) => Ok(dates(c).get(index).copied()),
			_ => wrong_type(),
		}
	}
}

impl FromColumnView for DateTime {
	fn from_column_view(view: &ColumnView<'_>, index: usize) -> Result<Option<Self>, ColumnReadReason> {
		match &view.data {
			ViewData::DateTime(c) => Ok(datetimes(c).get(index).copied()),
			_ => wrong_type(),
		}
	}
}

impl FromColumnView for Time {
	fn from_column_view(view: &ColumnView<'_>, index: usize) -> Result<Option<Self>, ColumnReadReason> {
		match &view.data {
			ViewData::Time(c) => Ok(times(c).get(index).copied()),
			_ => wrong_type(),
		}
	}
}

impl FromColumnView for Duration {
	fn from_column_view(view: &ColumnView<'_>, index: usize) -> Result<Option<Self>, ColumnReadReason> {
		match &view.data {
			ViewData::Duration(c) => Ok(durations(c).get(index).copied()),
			_ => wrong_type(),
		}
	}
}

impl FromColumnView for Uuid4 {
	fn from_column_view(view: &ColumnView<'_>, index: usize) -> Result<Option<Self>, ColumnReadReason> {
		match &view.data {
			ViewData::Uuid4(c) => Ok(uuid4s(c).get(index).copied()),
			_ => wrong_type(),
		}
	}
}

impl FromColumnView for Uuid7 {
	fn from_column_view(view: &ColumnView<'_>, index: usize) -> Result<Option<Self>, ColumnReadReason> {
		match &view.data {
			ViewData::Uuid7(c) => Ok(uuid7s(c).get(index).copied()),
			_ => wrong_type(),
		}
	}
}

impl FromColumnView for Decimal {
	fn from_column_view(view: &ColumnView<'_>, index: usize) -> Result<Option<Self>, ColumnReadReason> {
		match &view.data {
			ViewData::Decimal(d) => checked_decimal_at(d, index).ok_or(ColumnReadReason::DoesNotFit),
			ViewData::Float32(c) => c
				.values()
				.get(index)
				.map(|&v| Decimal::from_f32(v).ok_or(ColumnReadReason::DoesNotFit))
				.transpose(),
			ViewData::Float64(c) => c
				.values()
				.get(index)
				.map(|&v| Decimal::from_f64(v).ok_or(ColumnReadReason::DoesNotFit))
				.transpose(),
			_ => wrong_type(),
		}
	}
}

impl FromColumnView for IdentityId {
	fn from_column_view(view: &ColumnView<'_>, index: usize) -> Result<Option<Self>, ColumnReadReason> {
		match &view.data {
			ViewData::IdentityId(c) => Ok(identity_ids(c).get(index).copied()),
			_ => wrong_type(),
		}
	}
}
