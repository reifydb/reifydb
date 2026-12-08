// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	iter::{Enumerate, FilterMap},
	mem,
	sync::Arc,
	vec::IntoIter as VecIntoIter,
};

use arrow_array::{Array, ArrayRef, Decimal128Array, Decimal256Array, PrimitiveArray};
use arrow_buffer::{NullBuffer, ScalarBuffer, i256};
use arrow_schema::FieldRef;
use indexmap::{IndexMap, IndexSet};
use reifydb_codec::key::{encoded::EncodedKey, serializer::KeySerializer};
use reifydb_value::{
	error::ValueError,
	value::{
		Value,
		column_view::ColumnView,
		constraint::{precision::Precision, scale::Scale},
		container::decimal_array::{DECIMAL128_MAX_PRECISION, DecimalArray, data_type},
		decimal::unscaled,
		value_type::ValueType,
	},
};

use crate::{
	metrics::heap::HeapSize,
	value::column::{builder::ColumnBuilder, factory::none, key::extend_key},
};

#[repr(transparent)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct GroupId(pub u32);

impl GroupId {
	pub fn index(self) -> usize {
		self.0 as usize
	}
}

pub type GroupRows = Vec<(GroupId, Vec<usize>)>;

#[derive(Debug, Clone)]
pub struct GroupSlots<T> {
	slots: Vec<Option<T>>,
	occupied: usize,
}

impl<T> Default for GroupSlots<T> {
	fn default() -> Self {
		Self::new()
	}
}

impl<T> GroupSlots<T> {
	pub fn new() -> Self {
		Self {
			slots: Vec::new(),
			occupied: 0,
		}
	}

	pub fn len(&self) -> usize {
		self.occupied
	}

	pub fn is_empty(&self) -> bool {
		self.occupied == 0
	}

	pub fn get(&self, group: GroupId) -> Option<&T> {
		self.slots.get(group.index()).and_then(Option::as_ref)
	}

	pub fn insert(&mut self, group: GroupId, value: T) {
		self.reserve_for(group);
		if self.slots[group.index()].replace(value).is_none() {
			self.occupied += 1;
		}
	}

	pub fn get_or_insert_with(&mut self, group: GroupId, default: impl FnOnce() -> T) -> &mut T {
		self.reserve_for(group);
		if self.slots[group.index()].is_none() {
			self.occupied += 1;
		}
		self.slots[group.index()].get_or_insert_with(default)
	}

	pub fn or_insert(&mut self, group: GroupId, default: T) -> &mut T {
		self.get_or_insert_with(group, || default)
	}

	pub fn remove(&mut self, group: GroupId) -> Option<T> {
		let removed = self.slots.get_mut(group.index()).and_then(Option::take);
		if removed.is_some() {
			self.occupied -= 1;
		}
		removed
	}

	fn reserve_for(&mut self, group: GroupId) {
		if self.slots.len() <= group.index() {
			self.slots.resize_with(group.index() + 1, || None);
		}
	}
}

impl<T: HeapSize> HeapSize for GroupSlots<T> {
	fn heap_size(&self) -> usize {
		self.slots.heap_size()
	}
}

fn occupied_slot<T>((index, slot): (usize, Option<T>)) -> Option<(GroupId, T)> {
	slot.map(|value| (GroupId(index as u32), value))
}

impl<T> IntoIterator for GroupSlots<T> {
	type Item = (GroupId, T);
	type IntoIter = FilterMap<Enumerate<VecIntoIter<Option<T>>>, fn((usize, Option<T>)) -> Option<(GroupId, T)>>;

	fn into_iter(self) -> Self::IntoIter {
		self.slots
			.into_iter()
			.enumerate()
			.filter_map(occupied_slot as fn((usize, Option<T>)) -> Option<(GroupId, T)>)
	}
}

#[derive(Debug, Default, Clone)]
pub struct GroupKeyDict {
	entries: IndexSet<EncodedKey>,
	key_rows: Vec<Vec<Value>>,
}

impl GroupKeyDict {
	pub fn new() -> Self {
		Self {
			entries: IndexSet::new(),
			key_rows: Vec::new(),
		}
	}

	pub fn len(&self) -> usize {
		self.entries.len()
	}

	pub fn is_empty(&self) -> bool {
		self.entries.is_empty()
	}

	pub fn key_values(&self, group: GroupId) -> Option<Vec<Value>> {
		self.key_rows.get(group.index()).cloned()
	}

	pub fn key_column(
		&self,
		column: usize,
		declared: Option<ValueType>,
		name: &str,
	) -> Result<(FieldRef, ArrayRef), ValueError> {
		let values = self.key_rows.iter().filter_map(|row| row.get(column));
		let first = values.clone().find(|value| !matches!(value, Value::None { .. }));
		let mut builder = match first.map(|value| value.get_type()).or(declared) {
			Some(key_type) => ColumnBuilder::with_capacity(key_type, self.len()),
			None => ColumnBuilder::from_view(&ColumnView::try_from(&none(name, 0))?),
		};
		for value in values {
			builder.push_value(value.clone());
		}
		Ok(builder.finish(name))
	}

	fn intern(&mut self, key: EncodedKey, values: impl FnOnce() -> Vec<Value>) -> GroupId {
		if let Some(index) = self.entries.get_index_of(&key) {
			return GroupId(index as u32);
		}
		let (index, _) = self.entries.insert_full(key);
		self.key_rows.push(values());
		GroupId(index as u32)
	}
}

pub fn common_key_type(left: &ValueType, right: &ValueType) -> Option<ValueType> {
	match (left, right) {
		_ if left == right => Some(left.clone()),
		(
			ValueType::Decimal {
				precision: lp,
				scale: ls,
			},
			ValueType::Decimal {
				precision: rp,
				scale: rs,
			},
		) => {
			let scale = ls.value().max(rs.value());
			let digits = (lp.value() - ls.value()).max(rp.value() - rs.value());
			let precision = (digits + scale).min(Precision::MAX.value());
			Some(ValueType::decimal(Precision::new(precision), Scale::new(scale)))
		}
		(ValueType::Option(_), _) | (_, ValueType::Option(_)) => {
			common_key_type(left.inner_type(), right.inner_type())
				.map(|merged| ValueType::Option(Box::new(merged)))
		}
		_ => None,
	}
}

pub fn cast_key(array: &ArrayRef, target: &ValueType) -> (ArrayRef, usize) {
	let (Some(precision), Some(scale)) = (target.inner_type().precision(), target.inner_type().scale()) else {
		return (array.clone(), 0);
	};
	if *array.data_type() == data_type(precision, scale) {
		return (array.clone(), 0);
	}
	cast_key_array(array.clone(), target)
}

fn cast_key_array(array: ArrayRef, target: &ValueType) -> (ArrayRef, usize) {
	let (Some(precision), Some(scale)) = (target.inner_type().precision(), target.inner_type().scale()) else {
		return (array, 0);
	};
	let decimal = if let Some(array) = array.as_any().downcast_ref::<Decimal128Array>() {
		DecimalArray::Decimal128(array.clone())
	} else if let Some(array) = array.as_any().downcast_ref::<Decimal256Array>() {
		DecimalArray::Decimal256(array.clone())
	} else {
		return (array, 0);
	};
	let (cast, dropped) = rescale_exact(&decimal, precision, scale);
	let cast: ArrayRef = match cast {
		DecimalArray::Decimal128(array) => Arc::new(array),
		DecimalArray::Decimal256(array) => Arc::new(array),
	};
	(cast, dropped)
}

fn rescale_exact(array: &DecimalArray, precision: Precision, scale: Scale) -> (DecimalArray, usize) {
	let from = array.scale().value();
	let nulls = match array {
		DecimalArray::Decimal128(array) => array.logical_nulls(),
		DecimalArray::Decimal256(array) => array.logical_nulls(),
	};
	let mut dropped = 0;
	let mut valid = Vec::with_capacity(array.len());
	let mut values = Vec::with_capacity(array.len());
	for (index, value) in array.unscaled_values().into_iter().enumerate() {
		let present = nulls.as_ref().is_none_or(|nulls| nulls.is_valid(index));
		let exact = present.then(|| rescaled(value, from, scale.value(), precision.value())).flatten();
		if present && exact.is_none() {
			dropped += 1;
		}
		valid.push(exact.is_some());
		values.push(exact.unwrap_or(i256::ZERO));
	}
	let nulls = (nulls.is_some() || dropped > 0).then(|| NullBuffer::from(valid));
	let cast = if precision.value() <= DECIMAL128_MAX_PRECISION {
		let natives: Vec<i128> = values
			.into_iter()
			.map(|value| value.to_i128().expect("a value within precision 38 fits i128"))
			.collect();
		DecimalArray::Decimal128(
			PrimitiveArray::new(ScalarBuffer::from(natives), nulls)
				.with_data_type(data_type(precision, scale)),
		)
	} else {
		DecimalArray::Decimal256(
			PrimitiveArray::new(ScalarBuffer::from(values), nulls)
				.with_data_type(data_type(precision, scale)),
		)
	};
	(cast, dropped)
}

fn rescaled(value: i256, from: u8, to: u8, precision: u8) -> Option<i256> {
	let value = if to >= from {
		unscaled::upscale(value, to - from)?
	} else {
		let divisor = unscaled::pow10(from - to)?;
		if value.checked_rem(divisor)? != i256::ZERO {
			return None;
		}
		value.checked_div(divisor)?
	};
	(unscaled::digits(value) <= precision).then_some(value)
}

impl HeapSize for GroupKeyDict {
	fn heap_size(&self) -> usize {
		self.entries.capacity() * mem::size_of::<EncodedKey>()
			+ self.entries.iter().map(HeapSize::heap_size).sum::<usize>()
			+ self.key_rows.heap_size()
	}
}

pub(crate) fn group_rows(
	views: &[ColumnView<'_>],
	row_count: usize,
	dict: &mut GroupKeyDict,
) -> Result<GroupRows, ValueError> {
	let key_types: Vec<ValueType> = views.iter().map(ColumnView::base_type).collect();
	let mut keys = Vec::with_capacity(row_count);
	for row in 0..row_count {
		let mut key = KeySerializer::new();
		for (view, key_type) in views.iter().zip(&key_types) {
			extend_key(&mut key, &view.get_value(row), key_type)?;
		}
		keys.push(key.finish());
	}

	let mut rows_by_group: IndexMap<GroupId, Vec<usize>> = IndexMap::new();
	for (row, key) in keys.into_iter().enumerate() {
		let group = dict.intern(key, || views.iter().map(|view| view.get_value(row)).collect());
		rows_by_group.entry(group).or_default().push(row);
	}

	Ok(rows_by_group.into_iter().collect())
}
