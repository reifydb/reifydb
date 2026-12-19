// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{fmt::Debug, hash::Hash};

use reifydb_codec::row::operator::state::StateCodec;
use reifydb_value::error::ValueError;

use crate::{
	operator::state::{
		forget_pass::{
			DrainOutcome,
			batch::{enqueue_batches, enqueue_forgotten},
			drain,
		},
		seal::{
			domain::SealDomain,
			ledger::{FiredAt, SealLedger},
		},
	},
	window::{
		accumulator::WindowAccumulator,
		driver::{seal_rows_per_fire::SealRowsPerFire, store::WindowStore},
		engine::{
			SealOrder,
			tumbling::{TumblingEngine, stage::Stage},
		},
		span::WindowAnchor,
	},
};

pub fn rearming<E, C, T>(
	engine: &mut E,
	store: &mut dyn WindowStore,
	seal_span: C::SealSpan,
	work: impl FnOnce(&mut E, &mut dyn WindowStore) -> Result<T, ValueError>,
) -> Result<T, ValueError>
where
	E: SealOrder,
	C: SealDomain,
{
	engine.watch_seal();
	let out = work(engine, store)?;
	if let Some(before) = engine.take_seal_before() {
		let after = engine.earliest_seal(store)?;
		C::rearm_seal(store, seal_span, before, after)?;
	}
	Ok(out)
}

pub fn rearm_fired<E, C>(engine: &mut E, store: &mut dyn WindowStore, seal_span: C::SealSpan) -> Result<(), ValueError>
where
	E: SealOrder,
	C: SealDomain,
{
	let earliest = engine.earliest_seal(store)?;
	C::rearm_seal(store, seal_span, None, earliest)
}

pub fn close_through<G, C, A, St>(
	engine: &mut TumblingEngine<G, C, A, St>,
	store: &mut dyn WindowStore,
	operator_watermark: C,
	seal_span: C::SealSpan,
	budget: usize,
	may_forget: bool,
) -> Result<bool, ValueError>
where
	G: Clone + Eq + Ord + Hash + Debug + StateCodec,
	C: SealDomain + WindowAnchor + Hash,
	A: WindowAccumulator,
	St: Stage,
{
	let first_admitted = C::first_admitted(operator_watermark, seal_span);
	if first_admitted <= C::from_order(0) {
		return Ok(false);
	}
	let groups = engine.seal_due_within(store, first_admitted.to_order().saturating_sub(1), budget)?;
	if may_forget && store.state_forgets_groups() {
		enqueue_forgotten(store, &groups)?;
		return Ok(false);
	}
	enqueue_batches(store, &groups)?;
	Ok(!groups.is_empty())
}

pub fn seal<G, C, A, St>(
	engine: &mut TumblingEngine<G, C, A, St>,
	store: &mut dyn WindowStore,
	fired: FiredAt,
	seal_span: C::SealSpan,
	budget: usize,
	may_forget: bool,
) -> Result<(), ValueError>
where
	G: Clone + Eq + Ord + Hash + Debug + StateCodec,
	C: SealDomain + WindowAnchor + Hash,
	A: WindowAccumulator,
	St: Stage,
{
	seal_through(engine, store, fired, seal_span, budget, may_forget)?;
	rearm_fired::<_, C>(engine, store, seal_span)
}

pub fn seal_slice<G, C, A, St>(
	engine: &mut TumblingEngine<G, C, A, St>,
	store: &mut dyn WindowStore,
	fired: FiredAt,
	seal_span: C::SealSpan,
) -> Result<(), ValueError>
where
	G: Clone + Eq + Ord + Hash + Debug + StateCodec,
	C: SealDomain + WindowAnchor + Hash,
	A: WindowAccumulator,
	St: Stage,
{
	let budget = match C::arms_timer() {
		true => SealRowsPerFire::MAX.rows(),
		false => usize::MAX,
	};
	let Some(first_admitted) = seal_through(engine, store, fired, seal_span, budget, true)? else {
		return rearm_fired::<_, C>(engine, store, seal_span);
	};
	match engine.earliest_seal(store)? {
		Some(earliest) if earliest < first_admitted.to_order() => C::arm_seal_slice(store, fired.at()),
		_ => rearm_fired::<_, C>(engine, store, seal_span),
	}
}

fn seal_through<G, C, A, St>(
	engine: &mut TumblingEngine<G, C, A, St>,
	store: &mut dyn WindowStore,
	fired: FiredAt,
	seal_span: C::SealSpan,
	budget: usize,
	may_forget: bool,
) -> Result<Option<C>, ValueError>
where
	G: Clone + Eq + Ord + Hash + Debug + StateCodec,
	C: SealDomain + WindowAnchor + Hash,
	A: WindowAccumulator,
	St: Stage,
{
	let ledger = SealLedger::advance_state(store, fired)?;
	let operator_watermark = C::from_order(fired.at().to_order());
	let first_admitted = C::first_admitted(operator_watermark, seal_span);
	if first_admitted <= C::from_order(0) {
		return Ok(None);
	}
	if close_through(engine, store, operator_watermark, seal_span, budget, may_forget)? {
		C::arm_forget_pass(store, ledger, fired.at(), seal_span)?;
	}
	Ok(Some(first_admitted))
}

pub fn forget_pass<G, C, A, St>(
	engine: &mut TumblingEngine<G, C, A, St>,
	store: &mut dyn WindowStore,
	fired: FiredAt,
	budget: usize,
) -> Result<DrainOutcome, ValueError>
where
	G: Clone + Eq + Ord + Hash + Debug + StateCodec,
	C: SealDomain + WindowAnchor + Hash,
	A: WindowAccumulator,
	St: Stage,
{
	SealLedger::set_forget_pass_armed(store, None)?;
	let drained = drain(store, engine, budget)?;
	if !drained.queue_is_empty() {
		C::retry_forget_pass(store, fired.at())?;
	}
	Ok(drained)
}
