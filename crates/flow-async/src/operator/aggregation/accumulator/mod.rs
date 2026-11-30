// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{mem, ops::Range};

use reifydb_core::metrics::heap::HeapSize;
use reifydb_flow::aggregate::SlotKind;
use reifydb_macro::operator_state;
use reifydb_value::{
	reifydb_assertions,
	value::{
		Value,
		digest::Digest,
		duration::Duration,
		number::safe::{add::SafeAdd, div::SafeDiv, sub::SafeSub},
		value_type::ValueType,
	},
};

use crate::{
	operator::{
		aggregation::core::SlotRow,
		state::immutable::{endpoint::ImmutableEndpoint, max::ImmutableMax, min::ImmutableMin},
	},
	window::{
		accumulator::{
			ContributionSlice, Contributions, MergeAccumulator, UnmergeAccumulator, WindowAccumulator,
			invertible::multiset::Multiset,
		},
		coord::ByDateTime,
		span::Slot,
	},
};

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
					Digest::new(value.get_type(), accuracy).unwrap_or_else(|err| {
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

impl AggregateSlot {
	fn empty(kind: SlotKind, immutable: Option<Duration>) -> Self {
		match kind {
			SlotKind::Count {
				count_star,
			} => AggregateSlot::Count {
				n: 0,
				count_star,
			},
			SlotKind::Sum => AggregateSlot::Sum {
				accumulator: Value::none(),
				n: 0,
				compensation: 0.0,
				seen_negative: false,
			},
			SlotKind::Avg => AggregateSlot::Avg {
				sum: Value::none(),
				n: 0,
				compensation: 0.0,
				seen_negative: false,
			},
			SlotKind::Min => match immutable {
				Some(immutable) => AggregateSlot::MinImmutable(ImmutableMin::immutable(immutable)),
				None => AggregateSlot::Min(Multiset::default()),
			},
			SlotKind::Max | SlotKind::WindowLast => match immutable {
				Some(immutable) => AggregateSlot::MaxImmutable(ImmutableMax::immutable(immutable)),
				None => AggregateSlot::Max(Multiset::default()),
			},
			SlotKind::First => AggregateSlot::First(endpoint(immutable)),
			SlotKind::Last => AggregateSlot::Last(endpoint(immutable)),
			SlotKind::WindowStart | SlotKind::WindowEnd | SlotKind::WindowDuration => AggregateSlot::Span {
				n: 0,
			},
			SlotKind::Digest {
				accuracy,
			} => AggregateSlot::Digest(Box::new(DigestSlot {
				accuracy,
				digest: None,
			})),
		}
	}

	fn apply(&mut self, index: usize, adding: bool, slice: SlotSlice<'_>) {
		match self {
			AggregateSlot::Count {
				n,
				count_star,
			} => {
				for event in slice.iter() {
					let (adding, _, row) = parts(adding, event);
					if *count_star || present(row.cell(index).as_deref()).is_some() {
						if adding {
							*n += 1;
						} else {
							assert!(
								*n > 0,
								"RowAccumulator remove of a row it never added"
							);
							*n -= 1;
						}
					}
				}
			}
			AggregateSlot::Sum {
				accumulator,
				n,
				compensation,
				seen_negative,
			} => {
				for event in slice.iter() {
					let (adding, _, row) = parts(adding, event);
					let cell = row.cell(index);
					let Some(v) = present(cell.as_deref()) else {
						continue;
					};
					if adding {
						if is_negative(v) {
							*seen_negative = true;
						}
						*accumulator = if *n == 0 {
							*compensation = 0.0;
							widen(v)
						} else {
							accumulate(accumulator, compensation, v, false)
						};
						*n += 1;
					} else {
						if *n == 0 {
							#[cfg(reifydb_assertions)]
							panic!("Sum remove from an empty slot");
							#[cfg(not(reifydb_assertions))]
							continue;
						}
						*n -= 1;
						*accumulator = if *n == 0 {
							*compensation = 0.0;
							Value::none()
						} else {
							accumulate(accumulator, compensation, v, true)
						};
					}
				}
			}
			AggregateSlot::Avg {
				sum,
				n,
				compensation,
				seen_negative,
			} => {
				for event in slice.iter() {
					let (adding, _, row) = parts(adding, event);
					let cell = row.cell(index);
					let Some(v) = present(cell.as_deref()) else {
						continue;
					};
					if adding {
						if is_negative(v) {
							*seen_negative = true;
						}
						*sum = if *n == 0 {
							*compensation = 0.0;
							widen(v)
						} else {
							accumulate(sum, compensation, v, false)
						};
						*n += 1;
					} else {
						*n -= 1;
						*sum = if *n == 0 {
							*compensation = 0.0;
							Value::none()
						} else {
							accumulate(sum, compensation, v, true)
						};
					}
				}
			}
			AggregateSlot::Min(set) | AggregateSlot::Max(set) => {
				for event in slice.iter() {
					let (adding, _, row) = parts(adding, event);
					let cell = row.cell(index);
					if let Some(v) = present(cell.as_deref()) {
						if adding {
							set.add(v.clone());
						} else {
							set.remove(v);
						}
					}
				}
			}
			AggregateSlot::MinImmutable(s) => {
				for event in slice.iter() {
					let (adding, coord, row) = parts(adding, event);
					let cell = row.cell(index);
					if let Some(v) = present(cell.as_deref()) {
						if adding {
							s.add(&[(coord, v.clone())]);
						} else {
							s.remove(&[(coord, v.clone())]);
						}
					}
				}
			}
			AggregateSlot::MaxImmutable(s) => {
				for event in slice.iter() {
					let (adding, coord, row) = parts(adding, event);
					let cell = row.cell(index);
					if let Some(v) = present(cell.as_deref()) {
						if adding {
							s.add(&[(coord, v.clone())]);
						} else {
							s.remove(&[(coord, v.clone())]);
						}
					}
				}
			}
			AggregateSlot::First(e) | AggregateSlot::Last(e) => {
				for event in slice.iter() {
					let (adding, coord, row) = parts(adding, event);
					let cell = row.cell(index);
					if let Some(v) = present(cell.as_deref()) {
						if adding {
							e.add(&[(coord, v.clone())]);
						} else {
							e.remove(&[(coord, v.clone())]);
						}
					}
				}
			}
			AggregateSlot::Span {
				n,
			} => {
				for event in slice.iter() {
					if parts(adding, event).0 {
						*n += 1;
					} else {
						*n -= 1;
					}
				}
			}
			AggregateSlot::Digest(slot) => {
				for event in slice.iter() {
					let (adding, _, row) = parts(adding, event);
					let cell = row.cell(index);
					if let Some(v) = present(cell.as_deref()) {
						if adding {
							slot.add(v);
						} else {
							slot.remove(v);
						}
					}
				}
			}
		}
	}

	fn merge(&mut self, other: &AggregateSlot) {
		match (self, other) {
			(
				AggregateSlot::Count {
					n,
					..
				},
				AggregateSlot::Count {
					n: on,
					..
				},
			) => *n += *on,
			(
				AggregateSlot::Sum {
					accumulator,
					n,
					compensation,
					seen_negative,
				},
				AggregateSlot::Sum {
					accumulator: other_accumulator,
					n: on,
					compensation: other_compensation,
					seen_negative: other_seen_negative,
				},
			) if *on > 0 => {
				*seen_negative |= *other_seen_negative;
				if *n == 0 {
					*accumulator = other_accumulator.clone();
					*compensation = *other_compensation;
				} else {
					*accumulator = accumulate_pair(
						accumulator,
						compensation,
						other_accumulator,
						*other_compensation,
						false,
					);
				}
				*n += *on;
			}
			(
				AggregateSlot::Avg {
					sum,
					n,
					compensation,
					seen_negative,
				},
				AggregateSlot::Avg {
					sum: osum,
					n: on,
					compensation: other_compensation,
					seen_negative: other_seen_negative,
				},
			) if *on > 0 => {
				*seen_negative |= *other_seen_negative;
				if *n == 0 {
					*sum = osum.clone();
					*compensation = *other_compensation;
				} else {
					*sum = accumulate_pair(sum, compensation, osum, *other_compensation, false);
				}
				*n += *on;
			}
			(
				AggregateSlot::Min(set) | AggregateSlot::Max(set),
				AggregateSlot::Min(oset) | AggregateSlot::Max(oset),
			) => set.merge(oset),
			(AggregateSlot::MinImmutable(a), AggregateSlot::MinImmutable(b)) => a.merge(b),
			(AggregateSlot::MaxImmutable(a), AggregateSlot::MaxImmutable(b)) => a.merge(b),
			(
				AggregateSlot::First(a) | AggregateSlot::Last(a),
				AggregateSlot::First(b) | AggregateSlot::Last(b),
			) => a.merge(b),
			(
				AggregateSlot::Span {
					n,
				},
				AggregateSlot::Span {
					n: on,
				},
			) => *n += *on,
			(AggregateSlot::Digest(a), AggregateSlot::Digest(b)) => a.merge(b),
			_ => {}
		}
	}

	fn unmerge(&mut self, other: &AggregateSlot) {
		match (self, other) {
			(
				AggregateSlot::Count {
					n,
					..
				},
				AggregateSlot::Count {
					n: on,
					..
				},
			) => *n = (*n - *on).max(0),
			(
				AggregateSlot::Sum {
					accumulator,
					n,
					compensation,
					seen_negative,
				},
				AggregateSlot::Sum {
					accumulator: other_accumulator,
					n: on,
					compensation: other_compensation,
					seen_negative: other_seen_negative,
				},
			) => {
				if *on > 0 {
					*seen_negative |= *other_seen_negative;
					*n = n.saturating_sub(*on);
					if *n == 0 {
						*accumulator = Value::none();
						*compensation = 0.0;
					} else {
						*accumulator = accumulate_pair(
							accumulator,
							compensation,
							other_accumulator,
							*other_compensation,
							true,
						);
					}
				}
			}
			(
				AggregateSlot::Avg {
					sum,
					n,
					compensation,
					seen_negative,
				},
				AggregateSlot::Avg {
					sum: osum,
					n: on,
					compensation: other_compensation,
					seen_negative: other_seen_negative,
				},
			) => {
				if *on > 0 {
					*seen_negative |= *other_seen_negative;
					*n = (*n - *on).max(0);
					if *n == 0 {
						*sum = Value::none();
						*compensation = 0.0;
					} else {
						*sum = accumulate_pair(
							sum,
							compensation,
							osum,
							*other_compensation,
							true,
						);
					}
				}
			}
			(
				AggregateSlot::Min(set) | AggregateSlot::Max(set),
				AggregateSlot::Min(oset) | AggregateSlot::Max(oset),
			) => set.unmerge(oset),
			(
				AggregateSlot::Span {
					n,
				},
				AggregateSlot::Span {
					n: on,
				},
			) => *n = (*n - *on).max(0),
			(AggregateSlot::Digest(a), AggregateSlot::Digest(b)) => a.unmerge(b),
			_ => {
				#[cfg(reifydb_assertions)]
				panic!("unmerge on non-invertible aggregate slot");
			}
		}
	}

	fn compact(&mut self) {
		match self {
			AggregateSlot::Min(set) => set.keep_min(),
			AggregateSlot::Max(set) => set.keep_max(),
			AggregateSlot::First(e) | AggregateSlot::Last(e) => e.fold_immutable_tail(),
			_ => {}
		}
	}

	fn finalize(&self) -> Value {
		match self {
			AggregateSlot::Count {
				n,
				..
			} => Value::Int8(*n),
			AggregateSlot::Sum {
				accumulator,
				compensation,
				seen_negative,
				..
			} => finalize_compensated(accumulator, *compensation, *seen_negative),
			AggregateSlot::Avg {
				sum,
				n,
				compensation,
				seen_negative,
			} => finalize_compensated(sum, *compensation, *seen_negative)
				.checked_div(&Value::Int8(*n))
				.unwrap_or_else(Value::none),
			AggregateSlot::Min(set) => set.min().cloned().unwrap_or_else(Value::none),
			AggregateSlot::Max(set) => set.max().cloned().unwrap_or_else(Value::none),
			AggregateSlot::MinImmutable(s) => s.min().unwrap_or_else(Value::none),
			AggregateSlot::MaxImmutable(s) => s.max().unwrap_or_else(Value::none),
			AggregateSlot::First(e) => e.open().cloned().unwrap_or_else(Value::none),
			AggregateSlot::Last(e) => e.close().cloned().unwrap_or_else(Value::none),
			AggregateSlot::Span {
				..
			} => Value::none(),
			AggregateSlot::Digest(slot) => slot.finalize(),
		}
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

fn present(input: Option<&Value>) -> Option<&Value> {
	input.filter(|v| !matches!(v, Value::None { .. }))
}

pub(crate) fn sum_type(input: &ValueType) -> Option<ValueType> {
	Some(widen(&Value::zero_of(input)?).get_type())
}

pub(crate) fn avg_type(input: &ValueType) -> Option<ValueType> {
	Some(widen(&Value::zero_of(input)?).checked_div(&Value::Int8(1))?.get_type())
}

fn widen(v: &Value) -> Value {
	v.checked_add(v).and_then(|two| two.checked_sub(v)).unwrap_or_else(|| v.clone())
}

fn is_negative(v: &Value) -> bool {
	match v {
		Value::Float8(f) => f.value() < 0.0,
		Value::Float4(f) => f.value() < 0.0,
		Value::Int1(i) => *i < 0,
		Value::Int2(i) => *i < 0,
		Value::Int4(i) => *i < 0,
		Value::Int8(i) => *i < 0,
		Value::Int16(i) => *i < 0,
		_ => false,
	}
}

fn neumaier(sum: f64, compensation: &mut f64, x: f64) -> f64 {
	let t = sum + x;
	if sum.abs() >= x.abs() {
		*compensation += (sum - t) + x;
	} else {
		*compensation += (x - t) + sum;
	}
	t
}

fn accumulate(accumulator: &Value, compensation: &mut f64, v: &Value, negate: bool) -> Value {
	if let (Value::Float8(sum), Value::Float8(x)) = (accumulator, v) {
		let x = if negate {
			-x.value()
		} else {
			x.value()
		};
		Value::float8(neumaier(sum.value(), compensation, x))
	} else if negate {
		accumulator.checked_sub(v).unwrap_or_else(Value::none)
	} else {
		accumulator.checked_add(v).unwrap_or_else(Value::none)
	}
}

fn accumulate_pair(
	accumulator: &Value,
	compensation: &mut f64,
	other: &Value,
	other_compensation: f64,
	negate: bool,
) -> Value {
	let folded = accumulate(accumulator, compensation, other, negate);
	if let Value::Float8(sum) = &folded {
		let x = if negate {
			-other_compensation
		} else {
			other_compensation
		};
		Value::float8(neumaier(sum.value(), compensation, x))
	} else {
		folded
	}
}

fn finalize_compensated(accumulator: &Value, compensation: f64, seen_negative: bool) -> Value {
	match accumulator {
		Value::Float8(f) => {
			let x = f.value() + compensation;
			if !seen_negative && x < 0.0 {
				Value::float8(0.0)
			} else {
				Value::float8(x)
			}
		}
		other => other.clone(),
	}
}

#[cfg(test)]
mod tests;
