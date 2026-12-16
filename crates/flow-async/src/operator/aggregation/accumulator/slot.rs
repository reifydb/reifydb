// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_flow::aggregate::SlotKind;
use reifydb_value::value::{Value, duration::Duration};

use crate::{
	operator::{
		aggregation::accumulator::{
			AggregateSlot, DigestSlot, SlotSlice, endpoint,
			keyed::{Extreme, KeyedExtremum},
			numeric::{accumulate, is_negative, present, widen},
			parts,
		},
		state::immutable::{max::ImmutableMax, min::ImmutableMin},
	},
	window::accumulator::{WindowAccumulator, invertible::multiset::Multiset},
};

impl AggregateSlot {
	pub(crate) fn keyed(kind: SlotKind) -> Self {
		match kind {
			SlotKind::Min => AggregateSlot::KeyedMin(KeyedExtremum::default()),
			SlotKind::Max | SlotKind::WindowLast => AggregateSlot::KeyedMax(KeyedExtremum::default()),
			kind => AggregateSlot::empty(kind, None),
		}
	}

	pub(crate) fn refuse_keyed(&self, operation: &str) {
		if matches!(self, AggregateSlot::KeyedMin(_) | AggregateSlot::KeyedMax(_)) {
			panic!(
				"{operation} on a keyed min or max slot, which only the plain aggregate holds and never merges"
			);
		}
	}

	pub(crate) fn empty(kind: SlotKind, immutable: Option<Duration>) -> Self {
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

	pub(crate) fn apply(&mut self, index: usize, adding: bool, slice: SlotSlice<'_>) {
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
			AggregateSlot::KeyedMin(extremum) => apply_keyed(extremum, Extreme::Min, index, adding, slice),
			AggregateSlot::KeyedMax(extremum) => apply_keyed(extremum, Extreme::Max, index, adding, slice),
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
}

fn apply_keyed(extremum: &mut KeyedExtremum, extreme: Extreme, index: usize, adding: bool, slice: SlotSlice<'_>) {
	for event in slice.iter() {
		let (adding, _, row) = parts(adding, event);
		let cell = row.cell(index);
		if let Some(v) = present(cell.as_deref()) {
			if adding {
				extremum.add(extreme, v);
			} else {
				extremum.remove(v);
			}
		}
	}
}
