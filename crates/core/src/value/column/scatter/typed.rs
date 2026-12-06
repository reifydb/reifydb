// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::fmt::Debug;

use arrow_array::{ArrayRef, BooleanArray};
use arrow_buffer::{BooleanBuffer, BooleanBufferBuilder, NullBuffer};
use arrow_schema::FieldRef;
use reifydb_value::{
	error::ValueError,
	value::{
		column_view::{ColumnView, ViewData},
		container::{
			decimal_array::decimals,
			temporal_array::{dates, datetimes, durations, times},
			uuid_array::{uuid4s, uuid7s},
			wide_int_array::wides,
		},
		date::Date,
		datetime::DateTime,
		decimal::Decimal,
		duration::Duration,
		is::{IsNumber, IsTemporal, IsUuid},
		time::Time,
		uuid::{Uuid4, Uuid7},
	},
};

use crate::value::column::{factory, nulls::with_nulls};

pub(crate) fn scatter_merge_typed(
	then: &ColumnView,
	other: &ColumnView,
	then_mask: &BooleanBuffer,
	else_mask: &BooleanBuffer,
	total_len: usize,
	name: &str,
) -> Result<Option<(FieldRef, ArrayRef)>, ValueError> {
	macro_rules! native_kernel {
		($variant:ident, $t:ty, $build:path) => {
			if let (ViewData::$variant(a), ViewData::$variant(b)) = (&then.data, &other.data) {
				let (data, validity) =
					number_scatter::<$t>(a.values(), b.values(), then_mask, else_mask, total_len);
				return finalize($build(name, data), validity).map(Some);
			}
		};
	}
	macro_rules! number_kernel {
		($variant:ident, $t:ty, $values:path, $build:path) => {
			if let (ViewData::$variant(a), ViewData::$variant(b)) = (&then.data, &other.data) {
				let (data, validity) =
					number_scatter::<$t>(&$values(a), &$values(b), then_mask, else_mask, total_len);
				return finalize($build(name, data), validity).map(Some);
			}
		};
	}
	macro_rules! family_kernel {
		($variant:ident, $t:ty, $values:ident, |$a:ident, $data:ident| $build:expr) => {
			if let (ViewData::$variant($a), ViewData::$variant(b)) = (&then.data, &other.data)
				&& $a.data_type() == b.data_type()
			{
				let ($data, validity) = number_scatter::<$t>(
					&$values(*$a),
					&$values(*b),
					then_mask,
					else_mask,
					total_len,
				);
				return finalize($build, validity).map(Some);
			}
		};
	}
	macro_rules! temporal_kernel {
		($variant:ident, $t:ty, $typed:ident, $build:path) => {
			if let (ViewData::$variant(a), ViewData::$variant(b)) = (&then.data, &other.data) {
				let (data, validity) =
					temporal_scatter::<$t>($typed(a), $typed(b), then_mask, else_mask, total_len);
				return finalize($build(name, data), validity).map(Some);
			}
		};
	}
	macro_rules! uuid_kernel {
		($variant:ident, $t:ty, $typed:ident, $build:path) => {
			if let (ViewData::$variant(a), ViewData::$variant(b)) = (&then.data, &other.data) {
				let (data, validity) =
					uuid_scatter::<$t>($typed(a), $typed(b), then_mask, else_mask, total_len);
				return finalize($build(name, data), validity).map(Some);
			}
		};
	}

	if let (ViewData::Bool(a), ViewData::Bool(b)) = (&then.data, &other.data) {
		let (data, validity) = bool_scatter(a, b, then_mask, else_mask, total_len);
		return finalize(factory::bool(name, data.iter()), validity).map(Some);
	}
	native_kernel!(Float32, f32, factory::float32);
	native_kernel!(Float64, f64, factory::float64);
	native_kernel!(Int1, i8, factory::int1);
	native_kernel!(Int16, i16, factory::int16);
	native_kernel!(Int32, i32, factory::int32);
	native_kernel!(Int64, i64, factory::int64);
	number_kernel!(Int128, i128, wides::<i128>, factory::int128);
	native_kernel!(Uint1, u8, factory::uint1);
	native_kernel!(Uint16, u16, factory::uint16);
	native_kernel!(Uint32, u32, factory::uint32);
	native_kernel!(Uint64, u64, factory::uint64);
	number_kernel!(Uint128, u128, wides::<u128>, factory::uint128);
	family_kernel!(Decimal, Decimal, decimals, |a, data| factory::decimal(name, a.precision(), a.scale(), data));
	temporal_kernel!(Date, Date, dates, factory::date);
	temporal_kernel!(DateTime, DateTime, datetimes, factory::datetime);
	temporal_kernel!(Time, Time, times, factory::time);
	temporal_kernel!(Duration, Duration, durations, factory::duration);
	uuid_kernel!(Uuid4, Uuid4, uuid4s, factory::uuid4);
	uuid_kernel!(Uuid7, Uuid7, uuid7s, factory::uuid7);
	Ok(None)
}

fn finalize(inner: (FieldRef, ArrayRef), validity: Option<BooleanBuffer>) -> Result<(FieldRef, ArrayRef), ValueError> {
	match validity {
		Some(bv) => with_nulls(inner, NullBuffer::new(bv)),
		None => Ok(inner),
	}
}

fn bool_scatter(
	a: &BooleanArray,
	b: &BooleanArray,
	then_mask: &BooleanBuffer,
	else_mask: &BooleanBuffer,
	total_len: usize,
) -> (BooleanBuffer, Option<BooleanBuffer>) {
	let a_data = a.values();
	let b_data = b.values();
	let mut out = BooleanBufferBuilder::new(total_len);
	let mut validity: Option<BooleanBufferBuilder> = None;
	for i in 0..total_len {
		let in_then = then_mask.value(i);
		let in_else = !in_then && else_mask.value(i);
		let bit = if in_then && i < a_data.len() {
			a_data.value(i)
		} else if in_else && i < b_data.len() {
			b_data.value(i)
		} else {
			false
		};
		out.append(bit);
		if !in_then && !in_else {
			let v = validity.get_or_insert_with(|| {
				let mut bv = BooleanBufferBuilder::new(total_len);
				bv.append_n(i, true);
				bv
			});
			v.append(false);
		} else if let Some(v) = validity.as_mut() {
			v.append(true);
		}
	}
	(out.finish(), validity.map(|mut v| v.finish()))
}

fn number_scatter<T>(
	a_data: &[T],
	b_data: &[T],
	then_mask: &BooleanBuffer,
	else_mask: &BooleanBuffer,
	total_len: usize,
) -> (Vec<T>, Option<BooleanBuffer>)
where
	T: IsNumber + Clone + Default + Debug,
{
	let mut out: Vec<T> = Vec::with_capacity(total_len);
	let mut validity: Option<BooleanBufferBuilder> = None;
	for i in 0..total_len {
		let in_then = then_mask.value(i);
		let in_else = !in_then && else_mask.value(i);
		let value = if in_then {
			a_data.get(i).cloned().unwrap_or_default()
		} else if in_else {
			b_data.get(i).cloned().unwrap_or_default()
		} else {
			T::default()
		};
		out.push(value);
		if !in_then && !in_else {
			let v = validity.get_or_insert_with(|| {
				let mut bv = BooleanBufferBuilder::new(total_len);
				bv.append_n(i, true);
				bv
			});
			v.append(false);
		} else if let Some(v) = validity.as_mut() {
			v.append(true);
		}
	}
	(out, validity.map(|mut v| v.finish()))
}

fn temporal_scatter<T>(
	a_data: &[T],
	b_data: &[T],
	then_mask: &BooleanBuffer,
	else_mask: &BooleanBuffer,
	total_len: usize,
) -> (Vec<T>, Option<BooleanBuffer>)
where
	T: IsTemporal + Clone + Default + Debug,
{
	let mut out: Vec<T> = Vec::with_capacity(total_len);
	let mut validity: Option<BooleanBufferBuilder> = None;
	for i in 0..total_len {
		let in_then = then_mask.value(i);
		let in_else = !in_then && else_mask.value(i);
		let value = if in_then {
			a_data.get(i).cloned().unwrap_or_default()
		} else if in_else {
			b_data.get(i).cloned().unwrap_or_default()
		} else {
			T::default()
		};
		out.push(value);
		if !in_then && !in_else {
			let v = validity.get_or_insert_with(|| {
				let mut bv = BooleanBufferBuilder::new(total_len);
				bv.append_n(i, true);
				bv
			});
			v.append(false);
		} else if let Some(v) = validity.as_mut() {
			v.append(true);
		}
	}
	(out, validity.map(|mut v| v.finish()))
}

fn uuid_scatter<T>(
	a_data: &[T],
	b_data: &[T],
	then_mask: &BooleanBuffer,
	else_mask: &BooleanBuffer,
	total_len: usize,
) -> (Vec<T>, Option<BooleanBuffer>)
where
	T: IsUuid + Clone + Default + Debug,
{
	let mut out: Vec<T> = Vec::with_capacity(total_len);
	let mut validity: Option<BooleanBufferBuilder> = None;
	for i in 0..total_len {
		let in_then = then_mask.value(i);
		let in_else = !in_then && else_mask.value(i);
		let value = if in_then {
			a_data.get(i).cloned().unwrap_or_default()
		} else if in_else {
			b_data.get(i).cloned().unwrap_or_default()
		} else {
			T::default()
		};
		out.push(value);
		if !in_then && !in_else {
			let v = validity.get_or_insert_with(|| {
				let mut bv = BooleanBufferBuilder::new(total_len);
				bv.append_n(i, true);
				bv
			});
			v.append(false);
		} else if let Some(v) = validity.as_mut() {
			v.append(true);
		}
	}
	(out, validity.map(|mut v| v.finish()))
}
