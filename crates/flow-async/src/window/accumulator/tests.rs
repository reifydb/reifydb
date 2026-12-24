// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_macro::operator_state;
use reifydb_model::metrics::heap::HeapSize;

use crate::window::{
	accumulator::{MergeAccumulator, TailShare, UnmergeAccumulator, WindowAccumulator},
	coord::ByDateTime,
};

#[operator_state]
#[derive(Clone, Debug, Default)]
pub(crate) struct SumAccumulator {
	pub sum: i64,
	pub count: u64,
}

impl HeapSize for SumAccumulator {
	fn heap_size(&self) -> usize {
		0
	}
}

impl WindowAccumulator for SumAccumulator {
	type Contributions = Vec<i64>;
	type Output = i64;

	fn add(&mut self, contributions: &[i64]) {
		for contribution in contributions {
			self.sum += *contribution;
			self.count += 1;
		}
	}
	fn remove(&mut self, contributions: &[i64]) {
		for contribution in contributions {
			self.sum -= *contribution;
			self.count = self.count.saturating_sub(1);
		}
	}
	fn finalize(&self) -> Option<i64> {
		if self.count == 0 {
			None
		} else {
			Some(self.sum)
		}
	}
}

impl TailShare<ByDateTime> for SumAccumulator {}

impl MergeAccumulator for SumAccumulator {
	fn merge(&mut self, other: &Self) {
		self.sum += other.sum;
		self.count += other.count;
	}
}

impl UnmergeAccumulator for SumAccumulator {
	fn unmerge(&mut self, other: &Self) {
		self.sum -= other.sum;
		self.count = self.count.saturating_sub(other.count);
	}
}

use crate::window::accumulator::{
	AccumulatorEvents, AccumulatorOp, Contribution, Contributions, invertible::ordf64::OrdF64, one,
};

pub(crate) fn assert_add_remove_is_inverse<A: WindowAccumulator>(initial: &[Contribution<A>], probe: Contribution<A>) {
	let mut accumulator = A::default();
	for c in initial {
		accumulator.add(one::<A::Contributions>(c.clone()).slice());
	}
	let before = accumulator.finalize();
	let probe = one::<A::Contributions>(probe);
	accumulator.add(probe.slice());
	accumulator.remove(probe.slice());
	assert_eq!(accumulator.finalize(), before, "add then remove must restore finalize()");
}

pub(crate) fn assert_order_independent<A>(contributions: &[Contribution<A>])
where
	A: WindowAccumulator,
{
	let mut forward = A::default();
	for c in contributions {
		forward.add(one::<A::Contributions>(c.clone()).slice());
	}
	let mut backward = A::default();
	for c in contributions.iter().rev() {
		backward.add(one::<A::Contributions>(c.clone()).slice());
	}
	assert_eq!(forward.finalize(), backward.finalize(), "finalize() must be order-independent");
}

pub(crate) fn of64(v: f64) -> OrdF64 {
	OrdF64::new(v).expect("not nan")
}

pub(crate) enum Op<Contribution> {
	Add(Contribution),
	Remove(Contribution),
}

pub(crate) fn drive<A: WindowAccumulator>(accumulator: &mut A, ops: &[Op<Contribution<A>>]) {
	for op in ops {
		match op {
			Op::Add(c) => accumulator.add(one::<A::Contributions>(c.clone()).slice()),
			Op::Remove(c) => accumulator.remove(one::<A::Contributions>(c.clone()).slice()),
		}
	}
}

pub(crate) fn assert_arms_agree<A: WindowAccumulator>(
	mut immutable: A,
	mut plain: A,
	ops: &[Op<Contribution<A>>],
	why: &str,
) {
	drive(&mut immutable, ops);
	drive(&mut plain, ops);
	assert_eq!(immutable.finalize(), plain.finalize(), "{why}");
}

pub(crate) fn events<X: Contributions>(
	ops: impl IntoIterator<Item = (AccumulatorOp, X::Item)>,
) -> AccumulatorEvents<X> {
	let mut events = AccumulatorEvents::new();
	for (op, contribution) in ops {
		events.push(op, contribution);
	}
	events
}
