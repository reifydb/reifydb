// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::BTreeMap;

use reifydb_codec::key::encoded::EncodedKey;
use reifydb_model::{
	interface::{catalog::flow::OperatorId, change::BatchPlace},
	key::operator::state::group::GroupId,
};
use reifydb_value::{
	error::ValueError,
	factory::time::{at_millis, millis},
	util::hash::Hash128,
	value::row_number::RowNumber,
};

use super::Engine;
use crate::{
	accumulator::tests::SumAccumulator,
	coord::ByDateTime,
	driver::{
		hooks::{WindowEmits, WindowHooks},
		runner::WindowRunner,
		session::{SessionOp, SessionRows},
	},
	engine::config::WindowEngineConfig,
	factory::coord::event_coord_at_millis,
	meta::{EngineMeta, EngineMetaKey},
	span::WindowSpan,
	state::{seal::coord::Coord, tests::MockStore},
	state_access::get_classified,
};

const GAP: u64 = 10;

type Session = (u32, ByDateTime, ByDateTime, i64);

#[derive(Default)]
struct View {
	rows: BTreeMap<RowNumber, Session>,
}

impl WindowHooks for View {
	type Group = u32;
	type Coord = ByDateTime;
	type Accumulator = SumAccumulator;
	type Row = Session;
	type Out = ();

	fn new_accumulator(&self) -> SumAccumulator {
		SumAccumulator::default()
	}

	fn group_identity(&self, group: &u32) -> (Hash128, EncodedKey) {
		(Hash128(1 + u128::from(*group)), EncodedKey::new(Vec::new()))
	}

	fn build(&self, group: &u32, span: WindowSpan<ByDateTime>, value: &i64) -> Option<Session> {
		Some((*group, span.start, span.end, *value))
	}

	fn emit(&mut self, emits: WindowEmits<Session>) -> Result<(), ValueError> {
		for (row, ..) in &emits.removes {
			self.rows.remove(row);
		}
		self.rows.extend(emits.inserts.into_iter().map(|(row, _, session)| (row, session)));
		self.rows.extend(emits.updates.into_iter().map(|(row, _, _, _, session)| (row, session)));
		Ok(())
	}
}

type Side = (u32, i64, i64);

#[derive(Clone, Copy, Debug)]
enum Step {
	Admit(u64, Side),
	Retract(u64, Side),
	Revise(u64, Side, Side),
}

struct Sessions {
	runner: WindowRunner<ByDateTime>,
	engine: Engine,
	store: MockStore,
	view: View,
}

impl Sessions {
	fn new(drop: u64) -> Self {
		let config = WindowEngineConfig::builder().build();
		Self {
			runner: WindowRunner::sessions(OperatorId(1), millis(GAP), Some(millis(GAP + drop)), &config),
			engine: Engine::new(config),
			store: MockStore::recording_timers(),
			view: View::default(),
		}
	}

	fn change(&mut self, steps: &[Step], batch: usize, watermark: i64) {
		self.store = std::mem::take(&mut self.store).with_flow_watermark(at_millis(watermark));
		let count = steps.len().div_ceil(batch);
		let side = |(group, at, value): Side| (group, event_coord_at_millis(at), value);
		for (index, steps) in steps.chunks(batch).enumerate() {
			self.store.set_batch_place(BatchPlace {
				continues: index > 0,
				more: index + 1 < count,
			});
			let ops = steps
				.iter()
				.map(|step| match *step {
					Step::Admit(row, (group, at, contribution)) => SessionOp::Admit {
						group,
						at: event_coord_at_millis(at),
						row: RowNumber(row),
						contribution,
					},
					Step::Retract(row, (group, ..)) => SessionOp::Retract {
						group,
						row: RowNumber(row),
					},
					Step::Revise(row, pre, post) => SessionOp::Revise {
						row: RowNumber(row),
						pre: side(pre),
						post: side(post),
					},
				})
				.collect();
			let rows = SessionRows {
				ops,
				refused: 0,
			};
			self.runner.apply_session(&mut self.engine, &mut self.store, rows, &mut self.view).unwrap();
		}
	}

	fn content(&self) -> Vec<Session> {
		let mut rows: Vec<Session> = self.view.rows.values().copied().collect();
		rows.sort();
		rows
	}
}

struct Lcg(u64);

impl Lcg {
	fn below(&mut self, bound: u64) -> u64 {
		self.0 = self.0.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
		(self.0 >> 33) % bound
	}
}

fn history(seed: u64) -> Vec<(Vec<Step>, i64)> {
	let mut rng = Lcg(seed | 1);
	let (mut base, mut next) = (1_000i64, 0u64);
	let mut live: BTreeMap<u64, Side> = BTreeMap::new();
	(0..40).map(|_| {
		let watermark = base;
		let mut touched = Vec::new();
		let steps = (0..1 + rng.below(16))
			.filter_map(|_| {
				base += rng.below(5) as i64;
				let side =
					(rng.below(2) as u32, base - rng.below(45) as i64, 1 + rng.below(100) as i64);
				let known: Vec<u64> =
					live.keys().copied().filter(|row| !touched.contains(row)).collect();
				if known.is_empty() || rng.below(2) == 0 {
					next += 1;
					touched.push(next);
					live.insert(next, side);
					return Some(Step::Admit(next, side));
				}
				let back = rng.below(known.len().min(16) as u64) as usize;
				let row = known[known.len() - 1 - back];
				touched.push(row);
				if rng.below(2) == 0 {
					return live.remove(&row).map(|old| Step::Retract(row, old));
				}
				live.insert(row, side).map(|old| Step::Revise(row, old, side))
			})
			.collect();
		(steps, watermark)
	})
	.collect()
}

#[test]
fn a_session_after_one_that_published_nothing_keeps_its_own_event_time() {
	// Results skip the empty session, so reading times by result position stores the time of the wrong session.
	let mut sessions = Sessions::new(25);
	let empty = (0, 1_000, 5);
	sessions.change(
		&[Step::Admit(1, empty), Step::Retract(1, empty), Step::Admit(2, (1, 1_100, 7))],
		usize::MAX,
		1_000,
	);

	let start = event_coord_at_millis(1_100);
	let key = EngineMetaKey(GroupId::window(sessions.view.group_identity(&1).0, start.to_order()));
	let stored: Vec<Option<EngineMeta>> = get_classified(&mut sessions.store, &[key]).unwrap();

	assert_eq!(sessions.content(), vec![(1, start, event_coord_at_millis(1_110), 7)]);
	assert_eq!(stored[0].as_ref().map(|meta| meta.last_event_time), Some(start.to_order()));
}

#[test]
fn sessions_end_the_same_wherever_a_change_is_cut() {
	// Which sessions are still open must be settled once per change, never again at each batch boundary.
	for drop in [0, 5, 25] {
		for batch in [1, 2, 3, 7] {
			for seed in 0..60 {
				let (mut whole, mut cut) = (Sessions::new(drop), Sessions::new(drop));
				for (round, (steps, watermark)) in history(seed).into_iter().enumerate() {
					whole.change(&steps, usize::MAX, watermark);
					cut.change(&steps, batch, watermark);
					assert_eq!(
						cut.content(),
						whole.content(),
						"drop {drop} batch {batch} seed {seed} round {round} watermark {watermark}: \
						 {steps:?}"
					);
				}
			}
		}
	}
}

#[test]
fn a_piece_cut_out_of_an_open_session_keeps_its_rows_wherever_the_change_is_cut() {
	// The piece at 16 is older than any row a new session may start with, but its row was admitted long ago.
	let rows: Vec<(u64, Side)> = (1..).zip([1_000, 1_008, 1_016, 1_024, 1_032].map(|at| (0, at, 1))).collect();
	let piece = |start, end, value| (0, event_coord_at_millis(start), event_coord_at_millis(end), value);
	let apart = [piece(1_000, 1_010, 1), piece(1_016, 1_026, 1), piece(1_032, 1_042, 1)];
	let cases: [(&[Step], &[Session]); 4] = [
		(&[], &apart),
		(&[Step::Retract(3, (0, 1_016, 1))], &[apart[0], apart[2]]),
		(&[Step::Admit(6, (0, 1_024, 1))], &[apart[0], piece(1_016, 1_042, 3)]),
		(&[Step::Admit(6, (0, 1_024, 1)), Step::Admit(7, (0, 1_008, 1))], &[piece(1_000, 1_042, 5)]),
	];
	for (after, expected) in cases {
		let steps = [&[Step::Retract(4, rows[3].1), Step::Retract(2, rows[1].1)], after].concat();
		for batch in [1, 2, 3, usize::MAX] {
			let mut sessions = Sessions::new(5);
			let inserts: Vec<Step> = rows.iter().map(|(row, side)| Step::Admit(*row, *side)).collect();
			sessions.change(&inserts, usize::MAX, 1_000);
			sessions.change(&steps, batch, 1_045);
			assert_eq!(sessions.content(), expected, "batch {batch}: {after:?}");
			assert_eq!(sessions.runner.drops().rows_in_sealed_windows, Some(0), "batch {batch}: {after:?}");
		}
	}
}
