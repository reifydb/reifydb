// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::value::{
	blob::Blob,
	container::{
		dictionary_array,
		temporal_array::{date_to_native, datetime_to_native, duration_to_native, time_to_native},
	},
	date::Date,
	datetime::DateTime,
	dictionary::DictionaryEntryId,
	duration::Duration,
	number::safe::convert::SafeConvert,
	ordered_f32::OrderedF32,
	ordered_f64::OrderedF64,
	time::Time,
};

use crate::value::column::builder::{ColumnBuilder, TypedBuilder, array::append_fixed};

pub mod decimal;
pub mod none;
pub mod typed;
pub mod uuid;
pub mod value;

pub trait Push<T> {
	fn push(&mut self, value: T);
}

macro_rules! impl_native_push {
	($t:ty, $variant:ident, $canonical:expr) => {
		impl Push<$t> for ColumnBuilder {
			fn push(&mut self, value: $t) {
				match &mut self.inner {
					TypedBuilder::$variant(builder) => {
						builder.append_value($canonical(value));
					}
					other => panic!(
						"called `push::<{}>()` on ColumnBuilder::{:?}",
						stringify!($t),
						other.get_type()
					),
				}
			}
		}
	};
}

macro_rules! impl_temporal_push {
	($t:ty, $variant:ident, $to_native:ident) => {
		impl Push<$t> for ColumnBuilder {
			fn push(&mut self, value: $t) {
				match &mut self.inner {
					TypedBuilder::$variant(builder) => {
						builder.append_value($to_native(value));
					}
					other => panic!(
						"called `push::<{}>()` on ColumnBuilder::{:?}",
						stringify!($t),
						other.get_type()
					),
				}
			}
		}
	};
}

macro_rules! impl_numeric_push {
	($from:ty,
		$own:ident,
		native [$(($variant:ident, $target:ty)),* $(,)?]
	) => {
		impl Push<$from> for ColumnBuilder {
			fn push(&mut self, value: $from) {
				match &mut self.inner {
					$(
						TypedBuilder::$variant(builder) => {
							builder.append_value(<$from as SafeConvert<$target>>::saturating_convert(value));
						},
					)*
					TypedBuilder::$own(builder) => {
						builder.append_value(value);
					}
					other => {
						panic!(
							"called `push::<{}>()` on incompatible ColumnBuilder::{:?}",
							stringify!($from),
							other.get_type()
						);
					}
				}
			}
		}
	};
}

impl Push<bool> for ColumnBuilder {
	fn push(&mut self, value: bool) {
		match &mut self.inner {
			TypedBuilder::Bool(builder) => builder.append_value(value),
			other => panic!("called `push::<bool>()` on ColumnBuilder::{:?}", other.get_type()),
		}
	}
}

impl_native_push!(f32, Float32, OrderedF32::canonical);
impl_native_push!(f64, Float64, OrderedF64::canonical);
impl_temporal_push!(Date, Date, date_to_native);
impl_temporal_push!(DateTime, DateTime, datetime_to_native);
impl_temporal_push!(Time, Time, time_to_native);
impl_temporal_push!(Duration, Duration, duration_to_native);

impl_numeric_push!(
	i8,
	Int8,
	native [(Float32, f32), (Float64, f64), (Int16, i16), (Int32, i32), (Int64, i64), (Uint8, u8), (Uint16, u16), (Uint32, u32), (Uint64, u64), (Int128, i128), (Uint128, u128)]
);

impl_numeric_push!(
	i16,
	Int16,
	native [(Float32, f32), (Float64, f64), (Int8, i8), (Int32, i32), (Int64, i64), (Uint8, u8), (Uint16, u16), (Uint32, u32), (Uint64, u64), (Int128, i128), (Uint128, u128)]
);

impl_numeric_push!(
	i32,
	Int32,
	native [(Float32, f32), (Float64, f64), (Int8, i8), (Int16, i16), (Int64, i64), (Uint8, u8), (Uint16, u16), (Uint32, u32), (Uint64, u64), (Int128, i128), (Uint128, u128)]
);

impl_numeric_push!(
	i64,
	Int64,
	native [(Float32, f32), (Float64, f64), (Int8, i8), (Int16, i16), (Int32, i32), (Uint8, u8), (Uint16, u16), (Uint32, u32), (Uint64, u64), (Int128, i128), (Uint128, u128)]
);

impl_numeric_push!(
	i128,
	Int128,
	native [(Float32, f32), (Float64, f64), (Int8, i8), (Int16, i16), (Int32, i32), (Int64, i64), (Uint8, u8), (Uint16, u16), (Uint32, u32), (Uint64, u64), (Uint128, u128)]
);

impl_numeric_push!(
	u8,
	Uint8,
	native [(Float32, f32), (Float64, f64), (Uint16, u16), (Uint32, u32), (Uint64, u64), (Int8, i8), (Int16, i16), (Int32, i32), (Int64, i64), (Int128, i128), (Uint128, u128)]
);

impl_numeric_push!(
	u16,
	Uint16,
	native [(Float32, f32), (Float64, f64), (Uint8, u8), (Uint32, u32), (Uint64, u64), (Int8, i8), (Int16, i16), (Int32, i32), (Int64, i64), (Int128, i128), (Uint128, u128)]
);

impl_numeric_push!(
	u32,
	Uint32,
	native [(Float32, f32), (Float64, f64), (Uint8, u8), (Uint16, u16), (Uint64, u64), (Int8, i8), (Int16, i16), (Int32, i32), (Int64, i64), (Int128, i128), (Uint128, u128)]
);

impl_numeric_push!(
	u64,
	Uint64,
	native [(Float32, f32), (Float64, f64), (Uint8, u8), (Uint16, u16), (Uint32, u32), (Int8, i8), (Int16, i16), (Int32, i32), (Int64, i64), (Int128, i128), (Uint128, u128)]
);

impl_numeric_push!(
	u128,
	Uint128,
	native [(Float32, f32), (Float64, f64), (Uint8, u8), (Uint16, u16), (Uint32, u32), (Uint64, u64), (Int8, i8), (Int16, i16), (Int32, i32), (Int64, i64), (Int128, i128)]
);

impl Push<Blob> for ColumnBuilder {
	fn push(&mut self, value: Blob) {
		match &mut self.inner {
			TypedBuilder::Blob {
				builder,
				..
			} => {
				builder.append_value(value.as_bytes());
			}
			other => panic!("called `push::<Blob>()` on ColumnBuilder::{:?}", other.get_type()),
		}
	}
}

impl Push<String> for ColumnBuilder {
	fn push(&mut self, value: String) {
		match &mut self.inner {
			TypedBuilder::Utf8 {
				builder,
				..
			} => {
				builder.append_value(value);
			}
			other => {
				panic!("called `push::<String>()` on ColumnBuilder::{:?}", other.get_type())
			}
		}
	}
}

impl Push<DictionaryEntryId> for ColumnBuilder {
	fn push(&mut self, value: DictionaryEntryId) {
		match &mut self.inner {
			TypedBuilder::DictionaryId {
				builder,
				..
			} => append_fixed(builder, &dictionary_array::encode(value)),
			other => {
				panic!("called `push::<DictionaryEntryId>()` on ColumnBuilder::{:?}", other.get_type())
			}
		}
	}
}

impl Push<&str> for ColumnBuilder {
	fn push(&mut self, value: &str) {
		self.push(value.to_string());
	}
}
