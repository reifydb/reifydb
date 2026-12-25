// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{fmt::Debug, hash::Hash};

use reifydb_codec::row::operator::state::StateCodec;
use reifydb_model::{
	interface::catalog::flow::OperatorId, key::operator::state::group::GroupId, metrics::heap::HeapSize,
	state::timer::StateStore,
};
use reifydb_value::{error::ValueError, value::datetime::DateTime};
use rustc_hash::FxHashMap;

use crate::{
	accumulator::{CountedAccumulator, WindowAccumulator},
	engine::{
		WindowStateKey,
		tumbling::{
			PendingEmit, ResolvedSlot, RoutedWindow, TumblingEngine, WindowSlot, stage::carry::chain::Chain,
		},
	},
	span::WindowAnchor,
};

pub mod carry;

pub trait Stage: 'static {
	type Extra: Clone + Debug + StateCodec + HeapSize;
	type Carry: Clone + Debug + Send + 'static;
	type Headers: Clone + Debug + Default + StateCodec;

	fn chain_of(headers: &Self::Headers, member: OperatorId) -> Chain<Self::Carry>;

	fn put_chain(headers: &mut Self::Headers, member: OperatorId, chain: Chain<Self::Carry>, section: Option<u64>);

	fn lists(headers: &Self::Headers, member: OperatorId, start: u64) -> bool;

	fn list(headers: &mut Self::Headers, member: OperatorId, start: u64);

	fn fold_sealed(headers: &mut Self::Headers, member: OperatorId, start: u64, extra: &Self::Extra);

	fn trim(headers: &mut Self::Headers, sealed_below: &FxHashMap<OperatorId, u64>);

	fn lists_any(headers: &Self::Headers) -> bool;
}

pub struct NoCarry;

impl Stage for NoCarry {
	type Extra = ();
	type Carry = ();
	type Headers = ();

	fn chain_of(_headers: &(), _member: OperatorId) -> Chain<()> {
		Chain::default()
	}

	fn put_chain(_headers: &mut (), _member: OperatorId, _chain: Chain<()>, _section: Option<u64>) {}

	fn lists(_headers: &(), _member: OperatorId, _start: u64) -> bool {
		false
	}

	fn list(_headers: &mut (), _member: OperatorId, _start: u64) {}

	fn fold_sealed(_headers: &mut (), _member: OperatorId, _start: u64, _extra: &()) {}

	fn trim(_headers: &mut (), _sealed_below: &FxHashMap<OperatorId, u64>) {}

	fn lists_any(_headers: &()) -> bool {
		false
	}
}

pub struct Claimed<'a, G, S, X> {
	pub(crate) windows: &'a [RoutedWindow<G, S, X>],
	pub(crate) resolved: &'a [ResolvedSlot],
	pub(crate) keys: &'a mut Vec<WindowStateKey>,
}

pub struct FoldBatch<'a, G, S, A: WindowAccumulator> {
	pub(crate) store: &'a mut dyn StateStore,
	pub(crate) windows: &'a [RoutedWindow<G, S, A::Contributions>],
	pub(crate) resolved: &'a [ResolvedSlot],
	pub(crate) batch_time: DateTime,
}

pub struct Folded<G, S, A, X, Output> {
	pub(crate) pending: Vec<PendingEmit<G, S, Output>>,
	pub(crate) held: Vec<(usize, WindowSlot<A, X>)>,
	pub(crate) dropped: Vec<usize>,
}

pub trait Fold<G, S, A: WindowAccumulator, St: Stage> {
	type Output;
	type Plan;

	fn widen(
		&self,
		engine: &mut TumblingEngine<G, S, A, St>,
		claimed: Claimed<'_, G, S, A::Contributions>,
	) -> Result<Self::Plan, ValueError>;

	fn fold(
		&self,
		engine: &mut TumblingEngine<G, S, A, St>,
		plan: Self::Plan,
		batch: FoldBatch<'_, G, S, A>,
	) -> Result<Folded<G, S, A, St::Extra, Self::Output>, ValueError>;
}

pub trait Settle<A> {
	fn settle(&self, store: &mut dyn StateStore, group: GroupId, acc: &mut A) -> Result<(), ValueError>;
}

pub struct NoSettle;

impl<A> Settle<A> for NoSettle {
	fn settle(&self, _store: &mut dyn StateStore, _group: GroupId, _acc: &mut A) -> Result<(), ValueError> {
		Ok(())
	}
}

impl<A, F> Settle<A> for F
where
	F: Fn(&mut dyn StateStore, GroupId, &mut A) -> Result<(), ValueError>,
{
	fn settle(&self, store: &mut dyn StateStore, group: GroupId, acc: &mut A) -> Result<(), ValueError> {
		self(store, group, acc)
	}
}

pub struct PlainFold<NA, SE = NoSettle> {
	new_accumulator: NA,
	settle: SE,
}

impl<NA> PlainFold<NA> {
	pub fn new(new_accumulator: NA) -> Self {
		Self {
			new_accumulator,
			settle: NoSettle,
		}
	}
}

impl<NA, SE> PlainFold<NA, SE> {
	pub fn settled(new_accumulator: NA, settle: SE) -> Self {
		Self {
			new_accumulator,
			settle,
		}
	}
}

impl<G, S, A, NA, SE> Fold<G, S, A, NoCarry> for PlainFold<NA, SE>
where
	G: Clone + Eq + Ord + Hash + Debug,
	S: WindowAnchor + Hash,
	A: WindowAccumulator,
	NA: Fn() -> A,
	SE: Settle<A>,
{
	type Output = A::Output;
	type Plan = ();

	fn widen(
		&self,
		_engine: &mut TumblingEngine<G, S, A>,
		_claimed: Claimed<'_, G, S, A::Contributions>,
	) -> Result<(), ValueError> {
		Ok(())
	}

	fn fold(
		&self,
		engine: &mut TumblingEngine<G, S, A>,
		_plan: (),
		batch: FoldBatch<'_, G, S, A>,
	) -> Result<Folded<G, S, A, (), A::Output>, ValueError> {
		let FoldBatch {
			store,
			windows,
			resolved,
			batch_time,
		} = batch;
		let mut pending: Vec<PendingEmit<G, S, A::Output>> = Vec::with_capacity(windows.len());
		let mut held: Vec<(usize, WindowSlot<A>)> = Vec::with_capacity(windows.len());

		for (slot, (routed, resolved)) in windows.iter().zip(resolved).enumerate() {
			let mut window = match engine.home.load(slot)? {
				Some(window) => window,
				None => {
					engine.opened.push(slot);
					WindowSlot {
						row: None,
						first_time: routed.span.start.as_time().unwrap_or(batch_time),
						acc: CountedAccumulator::new((self.new_accumulator)()),
						extra: (),
					}
				}
			};
			let was_empty_before = window.acc.is_empty();
			let prior = if was_empty_before {
				None
			} else {
				window.acc.finalize()
			};

			engine.dropped_retractions += window.acc.apply(&routed.events).dropped;
			self.settle.settle(&mut *store, resolved.group, window.acc.inner_mut())?;

			let value = window.acc.finalize();

			match value {
				Some(value) => {
					pending.push(PendingEmit {
						group_id: resolved.group,
						group: routed.group.clone(),
						span: routed.span,
						value,
						prior,
						withdraw: false,
					});
					held.push((slot, window));
				}
				None => match prior.clone() {
					Some(p) => {
						pending.push(PendingEmit {
							group_id: resolved.group,
							group: routed.group.clone(),
							span: routed.span,
							value: p,
							prior,
							withdraw: true,
						});
						held.push((slot, window));
					}
					None => {
						engine.home.store(slot, &window)?;
					}
				},
			}
		}
		Ok(Folded {
			pending,
			held,
			dropped: Vec::new(),
		})
	}
}
