// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use crate::value::{
	column_view::{AsSlice, ColumnView, ViewData},
	container::temporal_array::{dates, datetimes, durations, times},
	date::Date,
	datetime::DateTime,
	duration::Duration,
	time::Time,
};

impl<'a> AsSlice<'a, bool> for ColumnView<'a> {
	fn as_slice(&self) -> &'a [bool] {
		match &self.data {
			ViewData::Bool(_) => {
				panic!("as_slice() is not supported for BooleanArray. Use to_vec() instead.")
			}
			_ => panic!("called `as_slice::<bool>()` on ColumnView::{:?}", self.get_type()),
		}
	}
}

macro_rules! impl_as_slice {
	($t:ty, $variant:ident native) => {
		impl<'a> AsSlice<'a, $t> for ColumnView<'a> {
			fn as_slice(&self) -> &'a [$t] {
				match &self.data {
					ViewData::$variant(array) => array.values(),
					_ => panic!(
						"called `as_slice::<{}>()` on ColumnView::{:?}",
						stringify!($t),
						self.get_type()
					),
				}
			}
		}
	};
	($t:ty, $variant:ident typed $typed:ident) => {
		impl<'a> AsSlice<'a, $t> for ColumnView<'a> {
			fn as_slice(&self) -> &'a [$t] {
				match &self.data {
					ViewData::$variant(array) => $typed(array),
					_ => panic!(
						"called `as_slice::<{}>()` on ColumnView::{:?}",
						stringify!($t),
						self.get_type()
					),
				}
			}
		}
	};
}

impl_as_slice!(f32, Float32 native);
impl_as_slice!(f64, Float64 native);
impl_as_slice!(i8, Int1 native);
impl_as_slice!(i16, Int16 native);
impl_as_slice!(i32, Int32 native);
impl_as_slice!(i64, Int64 native);
impl_as_slice!(u8, Uint1 native);
impl_as_slice!(u16, Uint16 native);
impl_as_slice!(u32, Uint32 native);
impl_as_slice!(u64, Uint64 native);
impl_as_slice!(Date, Date typed dates);
impl_as_slice!(DateTime, DateTime typed datetimes);
impl_as_slice!(Time, Time typed times);
impl_as_slice!(Duration, Duration typed durations);
