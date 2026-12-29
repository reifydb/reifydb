// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{mem, ops::Range};

use reifydb_flow::aggregate::SlotKind;
use reifydb_flow_window::{
	accumulator::{
		ContributionSlice, Contributions, MergeAccumulator, TailShare, UnmergeAccumulator, WindowAccumulator,
		invertible::multiset::Multiset,
	},
	coord::ByDateTime,
	span::Slot,
	state::immutable::{endpoint::ImmutableEndpoint, max::ImmutableMax, min::ImmutableMin},
};
use reifydb_macro::operator_state;
use reifydb_model::metrics::heap::HeapSize;
use reifydb_value::{
	reifydb_assertions,
	value::{Value, digest::Digest, duration::Duration, value_type::scalar::ScalarType},
};

use crate::operator::aggregation::{accumulator::keyed::KeyedExtremum, core::SlotRow};

pub(crate) mod keyed;
mod merge;
pub(crate) mod numeric;
mod slot;

#[operator_state]
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct WindowSlotKey {
	pub coord: ByDateTime,
	pub seq: u64,
}

impl HeapSize for WindowSlotKey {
	fn heap_size(&self) -> usize {
		0
	}
}

impl WindowSlotKey {
	pub fn new(coord: ByDateTime, seq: u64) -> Self {
		Self {
			coord,
			seq,
		}
	}
}

impl Slot for WindowSlotKey {
	type Coord = ByDateTime;

	fn order_key(&self) -> ByDateTime {
		self.coord
	}
}

#[operator_state]
#[derive(Clone, Debug)]
pub enum AggregateSlot {
	Count {
		n: i64,
		count_star: bool,
	},
	Sum {
		accumulator: Value,
		n: u64,
		compensation: f64,
		seen_negative: bool,
	},
	Avg {
		sum: Value,
		n: i64,
		compensation: f64,
		seen_negative: bool,
	},
	Min(Multiset<Value>),
	Max(Multiset<Value>),
	KeyedMin(KeyedExtremum),
	KeyedMax(KeyedExtremum),
	MinImmutable(ImmutableMin<WindowSlotKey, Value>),
	MaxImmutable(ImmutableMax<WindowSlotKey, Value>),
	First(ImmutableEndpoint<WindowSlotKey, Value>),
	Last(ImmutableEndpoint<WindowSlotKey, Value>),
	Span {
		n: i64,
	},
	Digest(Box<DigestSlot>),
}

#[operator_state]
#[derive(Clone, Debug)]
pub struct DigestSlot {
	accuracy: Option<u32>,
	digest: Option<Digest>,
}

impl DigestSlot {
	fn add(&mut self, value: &Value) {
		match (self.accuracy, value) {
			(None, Value::Digest(part)) => self.merge_digest(part),
			(Some(accuracy), value) => {
				let digest = self.digest.get_or_insert_with(|| {
					let inner = ScalarType::try_from(&value.get_type()).unwrap_or_else(|err| {
						panic!(
							"digest slot cannot start from {value}, which passed input checks: {err}"
						)
					});
					Digest::new(inner, accuracy).unwrap_or_else(|err| {
						panic!(
							"digest slot cannot start from {value}, which passed input checks: {err}"
						)
					})
				});
				digest.add_value(value).unwrap_or_else(|err| {
					panic!("digest slot add of {value} failed after input checks: {err}")
				});
			}
			(None, value) => panic!("digest slot without an accuracy takes only digests, got {value}"),
		}
		self.reset_when_empty();
	}

	fn remove(&mut self, value: &Value) {
		match (self.accuracy, value) {
			(None, Value::Digest(part)) => self.unmerge_digest(part),
			(Some(_), value) => {
				let Some(digest) = self.digest.as_mut() else {
					panic!("digest slot remove of {value} from an empty slot");
				};
				digest.remove_value(value).unwrap_or_else(|err| {
					panic!("digest slot remove of {value} failed after input checks: {err}")
				});
			}
			(None, value) => panic!("digest slot without an accuracy takes only digests, got {value}"),
		}
		self.reset_when_empty();
	}

	fn merge(&mut self, other: &DigestSlot) {
		if let Some(part) = &other.digest {
			self.merge_digest(part);
			self.reset_when_empty();
		}
	}

	fn unmerge(&mut self, other: &DigestSlot) {
		if let Some(part) = &other.digest {
			self.unmerge_digest(part);
			self.reset_when_empty();
		}
	}

	fn merge_digest(&mut self, part: &Digest) {
		match &mut self.digest {
			Some(digest) => {
				digest.merge(part).unwrap_or_else(|err| panic!("digest slot merge failed: {err}"))
			}
			None => self.digest = Some(part.clone()),
		}
	}

	fn unmerge_digest(&mut self, part: &Digest) {
		match &mut self.digest {
			Some(digest) => {
				digest.unmerge(part).unwrap_or_else(|err| panic!("digest slot unmerge failed: {err}"))
			}
			None if part.count() == 0 => {}
			None => panic!("digest slot unmerge of {} values from an empty slot", part.count()),
		}
	}

	fn reset_when_empty(&mut self) {
		if self.digest.as_ref().is_some_and(|digest| digest.bucket_count() == 0 && digest.count() == 0) {
			self.digest = None;
		}
	}

	fn finalize(&self) -> Value {
		match &self.digest {
			Some(digest) => Value::Digest(Box::new(digest.clone())),
			None => Value::none(),
		}
	}
}

fn endpoint(immutable: Option<Duration>) -> ImmutableEndpoint<WindowSlotKey, Value> {
	match immutable {
		Some(immutable) => ImmutableEndpoint::immutable(immutable),
		None => ImmutableEndpoint::default(),
	}
}

#[operator_state]
#[derive(Clone, Debug, Default)]
pub struct RowAccumulator {
	slots: Vec<AggregateSlot>,
}

impl HeapSize for RowAccumulator {
	fn heap_size(&self) -> usize {
		self.slots.capacity() * mem::size_of::<AggregateSlot>()
	}
}

impl RowAccumulator {
	pub fn new(kinds: &[SlotKind], immutable: Option<Duration>) -> Self {
		Self {
			slots: kinds.iter().map(|k| AggregateSlot::empty(*k, immutable)).collect(),
		}
	}

	pub fn merge(&mut self, other: &RowAccumulator) {
		for (slot, other_slot) in self.slots.iter_mut().zip(other.slots.iter()) {
			slot.merge(other_slot);
		}
	}

	pub fn unmerge(&mut self, other: &RowAccumulator) {
		for (slot, other_slot) in self.slots.iter_mut().zip(other.slots.iter()) {
			slot.unmerge(other_slot);
		}
	}

	pub fn compact(&mut self) {
		for slot in &mut self.slots {
			slot.compact();
		}
	}

	fn run(&mut self, adding: bool, slice: SlotSlice<'_>) {
		if slice.is_empty() {
			return;
		}
		reifydb_assertions! {
			for row in slice.rows {
				let width = row.width();
				assert!(
					width == self.slots.len(),
					"RowAccumulator contribution length {} != slot count {}; a default-constructed \
					 zero-slot accumulator (e.g. routed through an engine that builds empties via Default \
					 instead of new(kinds)) would silently swallow every contribution and retraction",
					width,
					self.slots.len()
				);
			}
		}
		for (index, slot) in self.slots.iter_mut().enumerate() {
			slot.apply(index, adding, slice);
		}
	}
}

impl WindowAccumulator for RowAccumulator {
	type Contributions = SlotContributions;
	type Output = Vec<Value>;

	fn add(&mut self, slice: SlotSlice<'_>) {
		self.run(true, slice);
	}

	fn remove(&mut self, slice: SlotSlice<'_>) {
		self.run(false, slice);
	}

	fn finalize(&self) -> Option<Self::Output> {
		Some(self.slots.iter().map(AggregateSlot::finalize).collect())
	}
}

impl AggregateSlot {
	fn tail_fits(&self, donor: &Self, start: ByDateTime) -> Option<bool> {
		self.refuse_keyed("tail share");
		match (self, donor) {
			(AggregateSlot::MinImmutable(mine), AggregateSlot::MinImmutable(donor)) => {
				Some(mine.tail_fits(donor, start))
			}
			(AggregateSlot::MaxImmutable(mine), AggregateSlot::MaxImmutable(donor)) => {
				Some(mine.tail_fits(donor, start))
			}
			(AggregateSlot::First(mine), AggregateSlot::First(donor))
			| (AggregateSlot::Last(mine), AggregateSlot::Last(donor)) => Some(mine.tail_fits(donor, start)),
			(
				AggregateSlot::MinImmutable(_)
				| AggregateSlot::MaxImmutable(_)
				| AggregateSlot::First(_)
				| AggregateSlot::Last(_),
				_,
			) => Some(false),
			_ => None,
		}
	}

	fn clear_tail(&mut self) {
		self.refuse_keyed("tail clear");
		match self {
			AggregateSlot::MinImmutable(mine) => mine.clear_tail(),
			AggregateSlot::MaxImmutable(mine) => mine.clear_tail(),
			AggregateSlot::First(mine) | AggregateSlot::Last(mine) => mine.clear_tail(),
			_ => {}
		}
	}

	fn borrow_tail(&mut self, donor: &Self, start: ByDateTime) {
		self.refuse_keyed("tail borrow");
		match (self, donor) {
			(AggregateSlot::MinImmutable(mine), AggregateSlot::MinImmutable(donor)) => {
				mine.borrow_tail(donor, start)
			}
			(AggregateSlot::MaxImmutable(mine), AggregateSlot::MaxImmutable(donor)) => {
				mine.borrow_tail(donor, start)
			}
			(AggregateSlot::First(mine), AggregateSlot::First(donor))
			| (AggregateSlot::Last(mine), AggregateSlot::Last(donor)) => mine.borrow_tail(donor, start),
			_ => {}
		}
	}
}

impl TailShare<ByDateTime> for RowAccumulator {
	fn tail_fits(&self, donor: &Self, start: ByDateTime) -> bool {
		if self.slots.len() != donor.slots.len() {
			return false;
		}
		let mut fits = self
			.slots
			.iter()
			.zip(&donor.slots)
			.filter_map(|(slot, donor)| slot.tail_fits(donor, start))
			.peekable();
		fits.peek().is_some() && fits.all(|fits| fits)
	}

	fn clear_tail(&mut self) {
		for slot in &mut self.slots {
			slot.clear_tail();
		}
	}

	fn borrow_tail(&mut self, donor: &Self, start: ByDateTime) {
		for (slot, donor) in self.slots.iter_mut().zip(&donor.slots) {
			slot.borrow_tail(donor, start);
		}
	}
}

impl MergeAccumulator for RowAccumulator {
	fn merge(&mut self, other: &Self) {
		RowAccumulator::merge(self, other);
	}

	fn compact(&mut self) {
		RowAccumulator::compact(self);
	}
}

impl UnmergeAccumulator for RowAccumulator {
	fn unmerge(&mut self, other: &Self) {
		RowAccumulator::unmerge(self, other);
	}
}

pub type Contribution = (WindowSlotKey, SlotRow);

fn parts(adding: bool, (key, row): (WindowSlotKey, &SlotRow)) -> (bool, WindowSlotKey, &SlotRow) {
	(adding, key, row)
}

#[derive(Clone, Debug, Default)]
pub struct SlotContributions {
	keys: Vec<WindowSlotKey>,
	rows: Vec<SlotRow>,
}

#[derive(Clone, Copy)]
pub struct SlotSlice<'a> {
	keys: &'a [WindowSlotKey],
	rows: &'a [SlotRow],
}

impl<'a> SlotSlice<'a> {
	fn iter(self) -> impl Iterator<Item = (WindowSlotKey, &'a SlotRow)> {
		self.keys.iter().copied().zip(self.rows.iter())
	}
}

impl ContributionSlice for SlotSlice<'_> {
	fn len(&self) -> usize {
		self.keys.len()
	}

	fn range(self, range: Range<usize>) -> Self {
		Self {
			keys: &self.keys[range.clone()],
			rows: &self.rows[range],
		}
	}
}

impl Contributions for SlotContributions {
	type Item = Contribution;
	type Slice<'a> = SlotSlice<'a>;

	fn push(&mut self, (key, row): Contribution) {
		self.keys.push(key);
		self.rows.push(row);
	}

	fn len(&self) -> usize {
		self.keys.len()
	}

	fn slice(&self) -> SlotSlice<'_> {
		SlotSlice {
			keys: &self.keys,
			rows: &self.rows,
		}
	}
}

#[cfg(test)]
mod tests;
