// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{fmt::Debug, hash::Hash};

use reifydb_codec::{
	key::encoded::EncodedKey,
	row::operator::state::{OperatorState, StateCodec},
};
use reifydb_core::{
	interface::catalog::flow::OperatorId,
	metrics::heap::{DropCounts, HeapSize},
};
use reifydb_value::error::ValueError;

use crate::{
	operator::{
		drops::DropCounter,
		state::seal::{
			domain::SealDomain,
			ledger::{FiredAt, SealLedger},
			rule::is_sealed,
		},
	},
	window::{
		accumulator::WindowAccumulator,
		driver::{
			seal::{rearm_fired, rearming},
			store::WindowStore,
		},
		engine::{
			WindowResult,
			tumbling::TumblingBuckets,
			tumbling_carry::{CarryMeta, TumblingCarryEngine},
		},
		span::{WindowAnchor, WindowSpan},
	},
};

pub struct CarryRunner<C: SealDomain> {
	seal_span: Option<C::SealSpan>,
	idle_forget: Option<C::Span>,
	sealed_drops: DropCounter,
}

impl<C> CarryRunner<C>
where
	C: SealDomain + WindowAnchor + Hash + HeapSize,
{
	pub fn new(operator: OperatorId, seal_span: Option<C::SealSpan>, idle_forget: Option<C::Span>) -> Self {
		Self {
			seal_span,
			idle_forget,
			sealed_drops: DropCounter::new(operator, "mutations targeting sealed windows"),
		}
	}

	pub fn drops(&self) -> DropCounts {
		DropCounts {
			rows_in_sealed_windows: Some(self.sealed_drops.total()),
			..DropCounts::default()
		}
	}

	pub fn apply<G, A, Carry, Output, K, NA, BO, CF>(
		&mut self,
		engine: &mut TumblingCarryEngine<G, C, A, Carry, Output>,
		store: &mut dyn WindowStore,
		mut buckets: TumblingBuckets<G, C, A::Contributions>,
		mut order: Vec<(G, WindowSpan<C>)>,
		row_key: K,
		new_accumulator: NA,
		build_output: BO,
		carry_forward: CF,
	) -> Result<Vec<WindowResult<G, C, Output>>, ValueError>
	where
		G: Clone + Eq + Ord + Hash + Debug + StateCodec,
		A: WindowAccumulator,
		Carry: Clone + Debug + HeapSize,
		Output: Clone + Debug + HeapSize,
		CarryMeta<C, Carry, Output>: OperatorState,
		K: Fn(&G, C) -> EncodedKey,
		NA: Fn() -> A,
		BO: Fn(&G, WindowSpan<C>, &A::Output, Option<&Carry>) -> Option<Output>,
		CF: Fn(&A::Output, Option<&Carry>) -> Option<Carry>,
	{
		let Some(seal_span) = self.seal_span else {
			return engine.apply(
				store,
				buckets,
				&order,
				row_key,
				new_accumulator,
				build_output,
				carry_forward,
			);
		};
		let newest = buckets.keys().map(|(_, span)| span.start).max();
		if let Some(newest) = newest {
			if !C::arms_timer() {
				C::observe(store, newest, seal_span)?;
			}
			if let Some(idle_forget) = self.idle_forget {
				C::observe(store, newest.add_span(idle_forget), seal_span)?;
			}
		}
		let sealed_drops = &self.sealed_drops;
		rearming::<_, C, _>(engine, store, seal_span, |engine, store| {
			let operator_watermark = C::operator_watermark(store)?;
			let first_admitted = C::first_admitted(operator_watermark, seal_span);
			if !C::arms_timer() && first_admitted > C::from_order(0) {
				engine.seal_due(store, first_admitted, &row_key)?;
			}
			let mut dropped = 0u64;
			buckets.retain(|(_, span), events| {
				if is_sealed(span.start, first_admitted) {
					dropped += events.len() as u64;
					false
				} else {
					true
				}
			});
			sealed_drops.note(dropped);
			order.retain(|key| buckets.contains_key(key));
			engine.apply(store, buckets, &order, row_key, new_accumulator, build_output, carry_forward)
		})
	}

	pub fn on_timer<G, A, Carry, Output, K>(
		&mut self,
		engine: &mut TumblingCarryEngine<G, C, A, Carry, Output>,
		store: &mut dyn WindowStore,
		fired: FiredAt,
		row_key: K,
	) -> Result<(), ValueError>
	where
		G: Clone + Eq + Ord + Hash + Debug + StateCodec,
		A: WindowAccumulator,
		Carry: Clone + Debug + HeapSize,
		Output: Clone + Debug + HeapSize,
		CarryMeta<C, Carry, Output>: OperatorState,
		K: Fn(&G, C) -> EncodedKey,
	{
		let Some(seal_span) = self.seal_span else {
			return Ok(());
		};
		if !C::arms_timer() {
			return Ok(());
		}
		SealLedger::advance(store, fired)?;
		let fired_at = C::from_order(fired.at().to_order());
		let first_admitted = C::first_admitted(fired_at, seal_span);
		seal_through(engine, store, first_admitted, seal_span, row_key)
	}
}

fn seal_through<G, C, A, Carry, Output, K>(
	engine: &mut TumblingCarryEngine<G, C, A, Carry, Output>,
	store: &mut dyn WindowStore,
	first_admitted: C,
	seal_span: C::SealSpan,
	row_key: K,
) -> Result<(), ValueError>
where
	G: Clone + Eq + Ord + Hash + Debug + StateCodec,
	C: SealDomain + WindowAnchor + Hash + HeapSize,
	A: WindowAccumulator,
	Carry: Clone + Debug + HeapSize,
	Output: Clone + Debug + HeapSize,
	CarryMeta<C, Carry, Output>: OperatorState,
	K: Fn(&G, C) -> EncodedKey,
{
	if first_admitted > C::from_order(0) {
		engine.seal_due(store, first_admitted, row_key)?;
	}
	rearm_fired::<_, C>(engine, store, seal_span)
}

#[cfg(test)]
mod tests;
