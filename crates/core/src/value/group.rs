// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	iter::{Enumerate, FusedIterator},
	mem,
	vec::IntoIter as VecIntoIter,
};

use indexmap::IndexSet;
use reifydb_codec::key::encoded::EncodedKey;
use reifydb_value::value::{
	Value,
	constraint::{precision::Precision, scale::Scale},
	value_type::ValueType,
};

use crate::metrics::heap::HeapSize;

#[repr(transparent)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct GroupId(pub u32);

impl GroupId {
	pub fn index(self) -> usize {
		self.0 as usize
	}
}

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
	type IntoIter = OccupiedSlots<T>;

	fn into_iter(self) -> Self::IntoIter {
		OccupiedSlots {
			slots: self.slots.into_iter().enumerate(),
		}
	}
}

pub struct OccupiedSlots<T> {
	slots: Enumerate<VecIntoIter<Option<T>>>,
}

impl<T> Iterator for OccupiedSlots<T> {
	type Item = (GroupId, T);

	fn next(&mut self) -> Option<(GroupId, T)> {
		self.slots.find_map(occupied_slot)
	}

	fn size_hint(&self) -> (usize, Option<usize>) {
		let (_, upper) = self.slots.size_hint();
		(0, upper)
	}

	fn fold<B, F>(self, init: B, step: F) -> B
	where
		F: FnMut(B, (GroupId, T)) -> B,
	{
		self.slots.filter_map(occupied_slot).fold(init, step)
	}
}

impl<T> DoubleEndedIterator for OccupiedSlots<T> {
	fn next_back(&mut self) -> Option<(GroupId, T)> {
		self.slots.by_ref().rev().find_map(occupied_slot)
	}

	fn rfold<B, F>(self, init: B, step: F) -> B
	where
		F: FnMut(B, (GroupId, T)) -> B,
	{
		self.slots.filter_map(occupied_slot).rfold(init, step)
	}
}

impl<T> FusedIterator for OccupiedSlots<T> {}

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

	pub fn intern(&mut self, key: EncodedKey, values: impl FnOnce() -> Vec<Value>) -> GroupId {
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
		_ => None,
	}
}

impl HeapSize for GroupKeyDict {
	fn heap_size(&self) -> usize {
		self.entries.capacity() * mem::size_of::<EncodedKey>()
			+ self.entries.iter().map(HeapSize::heap_size).sum::<usize>()
			+ self.key_rows.heap_size()
	}
}
