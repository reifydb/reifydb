// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::HashMap, fmt::Debug, hash::Hash};

use reifydb_codec::row::operator::state::StateCodec;
use reifydb_core::{
	interface::catalog::flow::OperatorId,
	internal_err,
	key::operator::state::{GroupId, GroupStateKey, IntoGroupStateKey},
	metrics::heap::DropCounts,
	state::timer::TimerKind,
};
use reifydb_value::{error::ValueError, value::row_number::RowNumber};

use crate::{
	operator::{
		drops::DropCounter,
		state::{
			forget_pass::{drain, drain_groups},
			seal::{domain::SealDomain, ledger::FiredAt, rule::is_sealed},
		},
	},
	window::{
		accumulator::{Contributions, WindowAccumulator},
		driver::{
			hooks::WindowHooks,
			route::{Routed, route_sliding, route_tumbling},
			rows::WindowRows,
			seal::{close_through, forget_pass, rearming, seal},
			session::{
				SessionOp, SessionPass, SessionRows, finish_session, forget_trackers, gate_sessions,
				tracker_hash, tracker_moves,
			},
			store::WindowStore,
			tumbling::finish_tumbling,
		},
		engine::{SealAnchor, config::WindowEngineConfig, tumbling::TumblingEngine},
		meta::{RowIndexKey, WindowMeta},
		prefetch::Prefetched,
		span::WindowAnchor,
	},
};

type HookContributions<H> = <<H as WindowHooks>::Accumulator as WindowAccumulator>::Contributions;

type HookItem<H> = <HookContributions<H> as Contributions>::Item;

pub struct WindowRunner<C: SealDomain> {
	size: C::Span,
	slide: Option<C::Span>,
	seal_span: Option<C::SealSpan>,
	due_batch: usize,
	gap: Option<C::Span>,
	sealed_drops: DropCounter,
	refused: DropCounter,
	forget_pass_pending: bool,
}

impl<C> WindowRunner<C>
where
	C: SealDomain + WindowAnchor + Hash,
{
	pub fn new(
		operator: OperatorId,
		size: C::Span,
		slide: Option<C::Span>,
		seal_span: Option<C::SealSpan>,
		config: &WindowEngineConfig,
	) -> Self {
		Self {
			size,
			slide,
			seal_span,
			due_batch: config.due_batch(),
			gap: None,
			sealed_drops: DropCounter::new(operator, "mutations targeting sealed windows"),
			refused: DropCounter::new(operator, "session rows refused by assignment"),
			forget_pass_pending: true,
		}
	}

	pub fn drops(&self) -> DropCounts {
		DropCounts {
			rows_in_sealed_windows: Some(self.sealed_drops.total()),
			refused_session_rows: Some(self.refused.total()),
			..DropCounts::default()
		}
	}

	pub fn sessions(
		operator: OperatorId,
		gap: C::Span,
		seal_span: Option<C::SealSpan>,
		config: &WindowEngineConfig,
	) -> Self {
		Self {
			gap: Some(gap),
			..Self::new(operator, gap, None, seal_span, config)
		}
	}

	pub fn route<R, X>(&self, rows: &mut R) -> Result<Routed<R::Group, C, X>, ValueError>
	where
		R: WindowRows<Coord = C>,
		X: Contributions<Item = R::Contribution>,
		R::Group: Clone + Ord + Hash,
	{
		match self.slide {
			Some(slide) => route_sliding(rows, self.size, slide),
			None => route_tumbling(rows, self.size),
		}
	}

	pub fn apply<H>(
		&mut self,
		engine: &mut TumblingEngine<H::Group, C, H::Accumulator>,
		store: &mut dyn WindowStore,
		mut routed: Routed<H::Group, C, HookContributions<H>>,
		hooks: &mut H,
	) -> Result<H::Out, ValueError>
	where
		H: WindowHooks<Coord = C>,
		H::Group: Clone + Eq + Ord + Hash + Debug + StateCodec,
	{
		let Some(seal_span) = self.seal_span else {
			return finish_tumbling(engine, store, routed, hooks, SealAnchor::WindowStart);
		};
		if !C::arms_timer()
			&& let Some(newest) = routed.buckets.keys().map(|(_, span)| span.start).max()
		{
			C::observe(store, newest, seal_span)?;
		}
		let operator_watermark = C::operator_watermark(store)?;
		let first_admitted = C::first_admitted(operator_watermark, seal_span);
		let mut dropped = 0u64;
		routed.buckets.retain(|(_, span), events| {
			if is_sealed(span.start, first_admitted) {
				dropped += events.len() as u64;
				false
			} else {
				true
			}
		});
		let buckets = &routed.buckets;
		routed.arrival.retain(|window| buckets.contains_key(window));
		self.sealed_drops.note(dropped);
		if !C::arms_timer() {
			let out = finish_tumbling(engine, store, routed, hooks, SealAnchor::WindowStart)?;
			self.close_inline(engine, store, operator_watermark, seal_span)?;
			return Ok(out);
		}
		rearming::<_, C, _>(engine, store, seal_span, |engine, store| {
			finish_tumbling(engine, store, routed, hooks, SealAnchor::WindowStart)
		})
	}

	fn close_inline<G, A>(
		&mut self,
		engine: &mut TumblingEngine<G, C, A>,
		store: &mut dyn WindowStore,
		operator_watermark: C,
		seal_span: C::SealSpan,
	) -> Result<(), ValueError>
	where
		G: Clone + Eq + Ord + Hash + Debug + StateCodec,
		A: WindowAccumulator,
	{
		if close_through(engine, store, operator_watermark, seal_span, usize::MAX, true)? {
			self.forget_pass_pending = true;
		}
		if self.forget_pass_pending {
			self.forget_pass_pending = !drain(store, engine, self.due_batch)?.queue_is_empty();
		}
		Ok(())
	}

	pub fn on_timer<G, A>(
		&mut self,
		engine: &mut TumblingEngine<G, C, A>,
		store: &mut dyn WindowStore,
		kind: TimerKind,
		fired: FiredAt,
	) -> Result<(), ValueError>
	where
		G: Clone + Eq + Ord + Hash + Debug + StateCodec,
		A: WindowAccumulator,
	{
		let Some(seal_span) = self.seal_span else {
			return Ok(());
		};
		match kind {
			TimerKind::Seal => seal(engine, store, fired, seal_span, usize::MAX, true),
			TimerKind::ForgetPass | TimerKind::Tick => {
				forget_pass(engine, store, fired, self.due_batch).map(|_| ())
			}
			other => internal_err!("a window runner fired a {:?} timer it never arms", other),
		}
	}

	pub fn apply_session<H>(
		&mut self,
		engine: &mut TumblingEngine<H::Group, C, H::Accumulator>,
		store: &mut dyn WindowStore,
		rows: SessionRows<H::Group, C, HookItem<H>>,
		hooks: &mut H,
	) -> Result<H::Out, ValueError>
	where
		H: WindowHooks<Coord = C>,
		H::Group: Clone + Eq + Ord + Hash + Debug + StateCodec,
		HookItem<H>: StateCodec,
	{
		let (Some(seal_span), Some(gap)) = (self.seal_span, self.gap) else {
			return internal_err!("a session window runner needs a seal span and a gap");
		};
		let first_admitted = C::first_admitted(C::operator_watermark(store)?, seal_span);
		let SessionRows {
			ops,
			mut refused,
		} = rows;
		let mut identities = HashMap::new();
		let mut keys: Vec<GroupStateKey> = Vec::with_capacity(ops.len());
		let mut note = |group: &H::Group, row| {
			let hash = identities.entry(group.clone()).or_insert_with(|| hooks.group_identity(group)).0;
			keys.push((&RowIndexKey(GroupId::hashed(hash), row)).into_group_state_key());
		};
		for op in &ops {
			match op {
				SessionOp::Admit {
					group,
					row,
					..
				}
				| SessionOp::Retract {
					group,
					row,
					..
				} => note(group, *row),
				SessionOp::Revise {
					row,
					pre,
					post,
				} => {
					note(&pre.0, *row);
					note(&post.0, *row);
				}
			}
		}
		let mut pass = SessionPass::<_, C, HookContributions<H>>::new(&identities, first_admitted, gap);
		{
			let mut prefetched = Prefetched::read(store, keys)?;
			pass.load(&mut prefetched)?;
			let retracted: Vec<(&H::Group, RowNumber)> = ops
				.iter()
				.filter_map(|op| match op {
					SessionOp::Admit {
						..
					} => None,
					SessionOp::Retract {
						group,
						row,
					} => Some((group, *row)),
					SessionOp::Revise {
						row,
						pre,
						post,
					} => (pre.0 != post.0 || pre.1 != post.1).then_some((&pre.0, *row)),
				})
				.collect();
			let members = pass.member_keys(&mut prefetched, &retracted)?;
			prefetched.read_ahead(members)?;
			for op in ops {
				match op {
					SessionOp::Admit {
						group,
						at,
						row,
						contribution,
					} => {
						if !pass.admit(&mut prefetched, &group, at, row, contribution)? {
							refused += 1;
						}
					}
					SessionOp::Retract {
						group,
						row,
					} => pass.retract(&mut prefetched, &group, row)?,
					SessionOp::Revise {
						row,
						pre: (pre_group, pre_at, pre),
						post: (post_group, at, post),
					} => {
						let indexed = pass.indexed(&mut prefetched, &pre_group, row)?;
						if indexed && pre_group == post_group && pre_at == at {
							pass.revalue(&mut prefetched, &pre_group, at, row, pre, post)?;
							continue;
						}
						if indexed {
							pass.retract(&mut prefetched, &pre_group, row)?;
						}
						if !pass.admit(&mut prefetched, &post_group, at, row, post)? {
							refused += 1;
						}
					}
				}
			}
			prefetched.write()?;
		}
		self.refused.note(refused);
		let mut routed = pass.take_routed();
		let (gated, sealed, dropped) = gate_sessions(store, &mut routed, &identities, first_admitted)?;
		self.sealed_drops.note(dropped);
		if !sealed.is_empty() {
			pass.withdraw_sealed(store, &sealed)?;
		}
		let passed = pass.finish(routed);
		let mut meta = WindowMeta::new();
		meta.save_open_sessions(store, passed.saving)?;
		meta.drop_sessions(store, &passed.emptied)?;
		store.rearm_timers(TimerKind::Seal, &tracker_moves::<C>(seal_span, passed.moves))?;
		let gone: Vec<GroupId> = passed
			.routed
			.arrival
			.iter()
			.map(|(group, span)| (identities[group].0, span.start.to_order()))
			.filter(|window| !passed.bounds.contains_key(window))
			.map(|(hash, start)| GroupId::window(hash, start))
			.collect();
		rearming::<_, C, _>(engine, store, seal_span, |engine, store| {
			let out = finish_session(
				engine,
				store,
				passed.routed,
				&gated,
				&passed.bounds,
				&identities,
				gap,
				hooks,
			)?;
			if !gone.is_empty() {
				drain_groups(store, &gone, engine, usize::MAX)?;
			}
			Ok(out)
		})
	}

	pub fn on_session_timers<G, A>(
		&mut self,
		engine: &mut TumblingEngine<G, C, A>,
		store: &mut dyn WindowStore,
		keys: &[&[u8]],
		fired: FiredAt,
	) -> Result<(), ValueError>
	where
		G: Clone + Eq + Ord + Hash + Debug + StateCodec,
		A: WindowAccumulator,
	{
		let (Some(seal_span), Some(gap)) = (self.seal_span, self.gap) else {
			return internal_err!("a session window runner needs a seal span and a gap");
		};
		seal(engine, store, fired, seal_span, self.due_batch.saturating_mul(keys.len()), false)?;
		let mut hashes = keys
			.iter()
			.filter(|key| !key.is_empty())
			.map(|key| tracker_hash(key))
			.collect::<Result<Vec<_>, ValueError>>()?;
		hashes.sort();
		hashes.dedup();
		if hashes.is_empty() {
			return Ok(());
		}
		let first_admitted = C::first_admitted(C::from_order(fired.at().to_order()), seal_span);
		let moves = forget_trackers::<C>(store, &hashes, first_admitted, gap)?;
		store.rearm_timers(TimerKind::Seal, &tracker_moves::<C>(seal_span, moves))
	}
}

#[cfg(test)]
mod drop_tests {
	use reifydb_core::{interface::catalog::flow::OperatorId, metrics::heap::DropCounts};
	use reifydb_value::value::duration::Duration;

	use super::WindowRunner;
	use crate::window::{coord::ByDateTime, engine::config::WindowEngineConfig};

	#[test]
	fn the_runner_reports_sealed_and_refused_drops_under_their_own_reasons() {
		// swapped reasons would blame a late row on session assignment, or the reverse
		let runner = WindowRunner::<ByDateTime>::new(
			OperatorId(1),
			Duration::from_seconds(10).unwrap(),
			None,
			None,
			&WindowEngineConfig::builder().build(),
		);
		runner.sealed_drops.note(3);
		runner.refused.note(5);

		assert_eq!(
			runner.drops(),
			DropCounts {
				rows_in_sealed_windows: Some(3),
				refused_session_rows: Some(5),
				..DropCounts::default()
			}
		);
	}
}

#[cfg(test)]
mod timer_tests {
	use std::collections::{BTreeMap, HashMap};

	use reifydb_codec::key::encoded::EncodedKey;
	use reifydb_core::{
		interface::catalog::flow::OperatorId, key::operator::state::GroupId, metrics::scan::PageRequests,
		state::timer::TimerKind,
	};
	use reifydb_store_operator::actor::resident_flush::flush_now;
	use reifydb_test_harness::engine::TestEngine;
	use reifydb_value::{
		error::ValueError,
		factory::time::{at_millis, millis},
		util::hash::Hash128,
	};

	use super::WindowRunner;
	use crate::{
		factory::coord::event_coord_at_millis,
		operator::{
			host::TxnHostContext,
			state::{
				seal::ledger::FiredAt,
				tests::{MockStore, RecordedTimer},
			},
		},
		timer::Timer,
		transaction::{FlowTransaction, substrate::persist, tests::FlowTxn},
		window::{
			accumulator::{
				AccumulatorOp,
				tests::{SumAccumulator, events},
			},
			coord::ByDateTime,
			driver::{
				hooks::{WindowEmits, WindowHooks},
				route::Routed,
			},
			engine::{
				WindowReindex,
				config::WindowEngineConfig,
				tumbling::{TumblingBuckets, TumblingEngine},
			},
			span::WindowSpan,
		},
	};

	type Engine = TumblingEngine<u32, ByDateTime, SumAccumulator>;

	const WINDOW: u64 = 60;
	const SEAL_SPAN: u64 = 1_000;

	struct SumHooks;

	impl WindowHooks for SumHooks {
		type Group = u32;
		type Coord = ByDateTime;
		type Accumulator = SumAccumulator;
		type Row = i64;
		type Out = ();

		fn new_accumulator(&self) -> SumAccumulator {
			SumAccumulator::default()
		}

		fn group_identity(&self, group: &u32) -> (Hash128, EncodedKey) {
			(Hash128(u128::from(*group)), EncodedKey::new(Vec::new()))
		}

		fn build(&self, _group: &u32, _span: WindowSpan<ByDateTime>, value: &i64) -> Option<i64> {
			Some(*value)
		}

		fn emit(&mut self, _emits: WindowEmits<i64>) -> Result<(), ValueError> {
			Ok(())
		}
	}

	fn pair(due_batch: usize) -> (WindowRunner<ByDateTime>, Engine) {
		let config = WindowEngineConfig::builder().due_batch(due_batch).build();
		let runner = WindowRunner::new(OperatorId(1), millis(WINDOW), None, Some(millis(SEAL_SPAN)), &config);
		(runner, Engine::new(config))
	}

	fn seal_timer(window_start: u64) -> Timer {
		// The seal instant must be the window start plus the seal span plus the one millisecond gate step.
		Timer {
			due: at_millis(i64::try_from(window_start + SEAL_SPAN + 1).expect("test instant fits in i64")),
			kind: TimerKind::Seal,
			key: EncodedKey::new(Vec::new()),
		}
	}

	fn seal_timers(store: &MockStore) -> Vec<RecordedTimer> {
		// Only seal timers count here, otherwise the forget pass timer of a seal hides in the list.
		store.timers()
			.iter()
			.filter(|recorded| {
				let (RecordedTimer::Armed(timer) | RecordedTimer::Disarmed(timer)) = recorded;
				timer.kind == TimerKind::Seal
			})
			.cloned()
			.collect()
	}

	fn feed(
		runner: &mut WindowRunner<ByDateTime>,
		engine: &mut Engine,
		store: &mut MockStore,
		group: u32,
		start: u64,
	) {
		// One row per apply, otherwise a test cannot tell which row caused a timer.
		let ws = event_coord_at_millis(i64::try_from(start).expect("test window offset fits in i64"));
		let span = WindowSpan::for_coord(ws, millis(WINDOW));
		let mut buckets: TumblingBuckets<u32, ByDateTime, Vec<i64>> = BTreeMap::new();
		buckets.insert((group, span), events([(AccumulatorOp::Add, 1)]));
		let routed = Routed {
			buckets,
			arrival: vec![(group, span)],
			window_max_coord: HashMap::from([((group, span), ws)]),
		};
		runner.apply(engine, store, routed, &mut SumHooks).expect("apply");
	}

	#[test]
	fn a_first_window_arms_the_seal_timer_at_its_instant() {
		// The first open window must arm its seal timer, otherwise nothing ever seals it.
		let mut store = MockStore::recording_timers();
		let (mut runner, mut engine) = pair(256);

		feed(&mut runner, &mut engine, &mut store, 1, WINDOW);

		assert_eq!(seal_timers(&store), vec![RecordedTimer::Armed(seal_timer(WINDOW))]);
	}

	#[test]
	fn an_apply_that_leaves_the_oldest_due_row_in_place_arms_no_timer() {
		// An apply that does not move the oldest due row must touch no timer, otherwise every batch pays a
		// timer call.
		let mut store = MockStore::recording_timers();
		let (mut runner, mut engine) = pair(256);
		feed(&mut runner, &mut engine, &mut store, 1, 0);

		feed(&mut runner, &mut engine, &mut store, 1, WINDOW);
		feed(&mut runner, &mut engine, &mut store, 2, 2 * WINDOW);

		assert_eq!(store.timers(), &[RecordedTimer::Armed(seal_timer(0))]);
	}

	#[test]
	fn a_late_row_that_opens_an_older_window_moves_the_seal_timer_to_it() {
		// The timer must follow the oldest due row back, otherwise the older window seals late and a stale
		// timer stays.
		let mut store = MockStore::recording_timers();
		let (mut runner, mut engine) = pair(256);
		feed(&mut runner, &mut engine, &mut store, 1, 2 * WINDOW);

		feed(&mut runner, &mut engine, &mut store, 1, 0);

		assert_eq!(
			seal_timers(&store),
			vec![
				RecordedTimer::Armed(seal_timer(2 * WINDOW)),
				RecordedTimer::Disarmed(seal_timer(2 * WINDOW)),
				RecordedTimer::Armed(seal_timer(0)),
			]
		);
	}

	#[test]
	fn a_fired_seal_timer_seals_every_due_window_and_arms_nothing_at_its_instant() {
		// A fire must take the whole due set, otherwise the leftover arms the same instant and every round
		// re-reads the backlog.
		let mut store = MockStore::recording_timers();
		let (mut runner, mut engine) = pair(2);
		for group in 0..5 {
			feed(&mut runner, &mut engine, &mut store, group, 0);
		}
		assert_eq!(seal_timers(&store), vec![RecordedTimer::Armed(seal_timer(0))], "precondition: one timer");

		runner.on_timer(&mut engine, &mut store, TimerKind::Seal, FiredAt::of(&seal_timer(0))).expect("timer");

		assert_eq!(
			seal_timers(&store),
			vec![RecordedTimer::Armed(seal_timer(0))],
			"all five windows sealed in one fire, so nothing may be armed again"
		);
		assert_eq!(engine.earliest_seal(&mut store).expect("earliest"), None, "no window may be left due");
	}

	fn pages_for_a_seal_burst(windows: u32) -> u64 {
		// The fire must repeat while a window is still due at its instant, otherwise a capped fire hides its
		// rounds.
		let test_engine = TestEngine::new();
		let (mut runner, mut engine) = pair(256);
		let slot = EncodedKey::new(Vec::new());
		let groups: Vec<u32> = (0..windows).collect();
		let entries: Vec<WindowReindex<'_, u32, ByDateTime>> = groups
			.iter()
			.map(|group| WindowReindex {
				group,
				window_start: event_coord_at_millis(0),
				id: GroupId::window(Hash128(u128::from(*group)), 0),
				slot_key: &slot,
				prior: None,
				new: Some(0),
			})
			.collect();
		let mut seed = test_engine.flow_txn().deferred();
		engine.reindex_windows(&mut TxnHostContext::new(&mut seed, OperatorId(1)), &entries).expect("reindex");
		persist(&test_engine.inner().operator_state(), &seed.take_pending());
		flush_now(test_engine.inner().operator_state().resident());

		let mut txn = test_engine.flow_txn().deferred();
		let mut host = TxnHostContext::new(&mut txn, OperatorId(1));
		let before = PageRequests::sample();
		let mut fires = 0u32;
		loop {
			runner.on_timer(&mut engine, &mut host, TimerKind::Seal, FiredAt::of(&seal_timer(0)))
				.expect("timer");
			fires += 1;
			assert!(fires <= windows, "a fire must seal at least one window");
			if engine.earliest_seal(&mut host).expect("earliest").is_none() {
				break;
			}
		}
		before.since()
	}

	#[test]
	fn a_seal_burst_on_the_real_store_asks_for_pages_in_line_with_its_windows() {
		// Four times the windows must cost at most four times the pages, otherwise each round reads the backlog
		// again.
		let small = pages_for_a_seal_burst(4_096);
		let large = pages_for_a_seal_burst(16_384);

		assert!(large <= small * 4, "4,096 windows asked for {small} pages, 16,384 for {large}");
	}
}
