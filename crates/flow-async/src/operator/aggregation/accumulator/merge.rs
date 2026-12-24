// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_flow_window::accumulator::MergeAccumulator;
use reifydb_value::value::{Value, number::safe::div::SafeDiv};

use crate::operator::aggregation::accumulator::{
	AggregateSlot,
	numeric::{accumulate_pair, declared, finalize_compensated},
};

impl AggregateSlot {
	pub(crate) fn merge(&mut self, other: &AggregateSlot) {
		self.refuse_keyed("merge");
		other.refuse_keyed("merge");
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

	pub(crate) fn unmerge(&mut self, other: &AggregateSlot) {
		self.refuse_keyed("unmerge");
		other.refuse_keyed("unmerge");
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

	pub(crate) fn compact(&mut self) {
		match self {
			AggregateSlot::Min(set) => set.keep_min(),
			AggregateSlot::Max(set) => set.keep_max(),
			AggregateSlot::First(e) | AggregateSlot::Last(e) => e.fold_immutable_tail(),
			_ => {}
		}
	}

	pub(crate) fn finalize(&self) -> Value {
		match self {
			AggregateSlot::Count {
				n,
				..
			} => Value::Int64(*n),
			AggregateSlot::Sum {
				accumulator,
				compensation,
				seen_negative,
				..
			} => declared(finalize_compensated(accumulator, *compensation, *seen_negative)),
			AggregateSlot::Avg {
				sum,
				n,
				compensation,
				seen_negative,
			} => declared(
				finalize_compensated(sum, *compensation, *seen_negative)
					.checked_div(&Value::Int64(*n))
					.unwrap_or_else(Value::none),
			),
			AggregateSlot::Min(set) => set.min().cloned().unwrap_or_else(Value::none),
			AggregateSlot::Max(set) => set.max().cloned().unwrap_or_else(Value::none),
			AggregateSlot::KeyedMin(extremum) | AggregateSlot::KeyedMax(extremum) => extremum.finalize(),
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
