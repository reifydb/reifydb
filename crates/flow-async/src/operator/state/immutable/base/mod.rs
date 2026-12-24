// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::mem;

use reifydb_macro::operator_state;
use reifydb_model::{metrics::heap::HeapSize, util::flat_map::FlatMap};

use crate::{
	operator::state::seal::coord::Coord,
	window::{
		accumulator::TailShare,
		span::{Slot, SlotSpan},
	},
};

#[operator_state]
#[derive(Debug, Clone, PartialEq)]
pub struct ImmutableBase<S: Slot, V> {
	immutable: Option<SlotSpan<S>>,
	high_water: Option<S>,
	immutable_high: Option<S>,
	immutable_count: u64,
	tail: FlatMap<S, V>,
}

impl<S: Slot, V> Default for ImmutableBase<S, V> {
	fn default() -> Self {
		Self {
			immutable: None,
			high_water: None,
			immutable_high: None,
			immutable_count: 0,
			tail: FlatMap::new(),
		}
	}
}

impl<S: Slot, V> ImmutableBase<S, V> {
	pub fn maybe_immutable(immutable: Option<SlotSpan<S>>) -> Self {
		Self {
			immutable,
			high_water: None,
			immutable_high: None,
			immutable_count: 0,
			tail: FlatMap::new(),
		}
	}

	pub fn push(&mut self, slot: S, value: V) -> Vec<(S, V)> {
		if matches!(self.immutable_high, Some(immutable) if slot <= immutable) {
			return Vec::new();
		}
		self.high_water = Some(match self.high_water {
			Some(hw) if hw >= slot => hw,
			_ => slot,
		});
		self.tail.insert(slot, value);
		let mut aged = Vec::new();
		let (Some(hw), Some(l)) = (self.high_water, self.immutable) else {
			return aged;
		};
		while let Some((&c, _)) = self.tail.first_key_value() {
			if hw.order_key().span_since(c.order_key()) > l {
				self.immutable_high = Some(c);
				self.immutable_count += 1;
				aged.push(self.tail.pop_first().expect("non-empty"));
			} else {
				break;
			}
		}
		aged
	}

	pub fn absorb<F>(&mut self, other: &Self, combine: F) -> Vec<(S, V)>
	where
		V: Clone,
		F: Fn(&V, &V) -> V,
	{
		self.immutable_count += other.immutable_count;
		let mut aged = Vec::new();
		for (slot, value) in &other.tail {
			let merged = match self.tail.get(slot) {
				Some(mine) => combine(mine, value),
				None => value.clone(),
			};
			aged.extend(self.absorb_push(*slot, merged));
		}
		aged
	}

	fn absorb_push(&mut self, slot: S, value: V) -> Vec<(S, V)> {
		if matches!(self.immutable_high, Some(immutable) if slot <= immutable) {
			self.immutable_count += 1;
			return vec![(slot, value)];
		}
		self.push(slot, value)
	}

	pub fn remove(&mut self, slot: &S) {
		self.tail.remove(slot);
	}

	pub fn drain_tail(&mut self) -> FlatMap<S, V> {
		self.immutable_count += self.tail.len() as u64;
		mem::take(&mut self.tail)
	}

	pub fn tail(&self) -> &FlatMap<S, V> {
		&self.tail
	}

	pub fn len(&self) -> u64 {
		self.immutable_count + self.tail.len() as u64
	}

	pub fn is_empty(&self) -> bool {
		self.immutable_count == 0 && self.tail.is_empty()
	}

	pub fn immutable_count(&self) -> u64 {
		self.immutable_count
	}

	pub fn is_tail_empty(&self) -> bool {
		self.tail.is_empty()
	}

	pub fn immutable(&self) -> Option<SlotSpan<S>> {
		self.immutable
	}
}

impl<S: Slot, V: Clone + PartialEq> TailShare<S::Coord> for ImmutableBase<S, V> {
	fn tail_fits(&self, donor: &Self, start: S::Coord) -> bool {
		self.tail.iter().eq(donor.tail.iter().filter(|(slot, _)| slot.order_key() >= start))
	}

	fn clear_tail(&mut self) {
		self.tail = FlatMap::new();
	}

	fn borrow_tail(&mut self, donor: &Self, start: S::Coord) {
		for (slot, value) in donor.tail.iter().filter(|(slot, _)| slot.order_key() >= start) {
			self.tail.insert(*slot, value.clone());
		}
	}
}

impl<S: Slot + HeapSize, V: HeapSize> HeapSize for ImmutableBase<S, V> {
	fn heap_size(&self) -> usize {
		self.high_water.heap_size() + self.immutable_high.heap_size() + self.tail.heap_size()
	}
}

#[cfg(test)]
mod tests;
