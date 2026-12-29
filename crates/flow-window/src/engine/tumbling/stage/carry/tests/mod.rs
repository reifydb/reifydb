// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::{BTreeMap, BTreeSet},
	ops::{Bound, Range},
	slice::from_ref,
};

use reifydb_codec::{
	key::encoded::EncodedKey,
	row::{operator::state::decode, pod::EncodedPodRow},
};
use reifydb_model::{
	interface::{catalog::flow::OperatorId, change::BatchPlace},
	key::operator::state::{
		GroupStateKey, KeyspaceId,
		group::GroupId,
		group_key::{GroupStateRange, IntoGroupStateKey},
		mask::KeyspaceMask,
	},
	state::{
		batch::StateBatch,
		operator_queue::{OperatorQueueAccess, OperatorQueueEntry},
		timer::{GroupSweep, ScannedCell, StateStore, TimerKind, TimerStore},
	},
};
use reifydb_testing_core::per_key;
use reifydb_value::{
	error::ValueError,
	factory::time::millis,
	util::hash::Hash128,
	value::{datetime::DateTime, duration::Duration, row_number::RowNumber},
};

use crate::{
	accumulator::{AccumulatorEvents, AccumulatorOp, invertible::entry_map::EntryMapAccumulator},
	coord::ByDateTime,
	driver::seal::close_through,
	engine::{
		EmitKind, KeyspaceFamily, WindowResult, WindowStateKey,
		config::WindowEngineConfig,
		tumbling::{
			RoutedWindow, TumblingEngine, WindowSlot,
			home::{
				SlotHome,
				cell::{Cell, cell_key, stored::StoredCell},
			},
			stage::carry::{Carry, CarryFold, CarrySlot, header::Header},
		},
	},
	factory::coord::event_coord_at_millis,
	span::WindowSpan,
	state::{
		forget_pass::{Forgetter, IdentityForgetPass, drain, queued},
		forget_pass_outcome::ForgetPassOutcome,
		seal::coord::Coord,
		tests::MockStore,
	},
};

pub(crate) const WINDOW: u64 = 60;
pub(crate) const BTC: u32 = 1;
pub(crate) const ETH: u32 = 2;
pub(crate) const ADD: AccumulatorOp = AccumulatorOp::Add;
pub(crate) const DEL: AccumulatorOp = AccumulatorOp::Remove;
const TICK: OperatorId = OperatorId(21);
const MINUTE: OperatorId = OperatorId(22);
const HOUR: OperatorId = OperatorId(23);
const LONG: u64 = 8;
const SEAL_SPAN: u64 = 1_000;

pub(crate) const STEPS: [(&str, &[Event]); 20] = [
	("open", &[(ADD, BTC, 0, 1, 10.0)]),
	("update", &[(ADD, BTC, 0, 2, 11.0)]),
	("rollover of two pairs against group order", &[(ADD, ETH, 1, 1, 50.0), (ADD, BTC, 1, 1, 12.0)]),
	("three new windows out of order", &[(ADD, BTC, 4, 1, 15.0), (ADD, BTC, 2, 1, 13.0), (ADD, BTC, 3, 1, 14.0)]),
	("late row into an older window", &[(ADD, BTC, 1, 2, 12.5)]),
	("a gap", &[(ADD, BTC, 7, 1, 17.0), (ADD, ETH, 3, 1, 52.0)]),
	("late row that opens a window in the gap", &[(ADD, BTC, 5, 1, 16.0)]),
	("late row that opens a window older than the oldest", &[(ADD, ETH, 0, 1, 49.0)]),
	("retraction of a window that never opened", &[(DEL, BTC, 9, 1, 1.0)]),
	("remove", &[(DEL, BTC, 3, 1, 14.0)]),
	("retraction of an emptied window", &[(DEL, BTC, 3, 1, 14.0)]),
	("late row before an emptied window", &[(ADD, BTC, 2, 2, 13.2)]),
	("update after an emptied window", &[(ADD, BTC, 4, 2, 15.5)]),
	("reopen", &[(ADD, BTC, 3, 1, 14.5)]),
	("a close that carries nothing forward", &[(ADD, BTC, 2, 3, -1.0)]),
	("update after a stored none carry", &[(ADD, BTC, 3, 2, 14.6)]),
	("update of the oldest unsealed window", &[(ADD, BTC, 2, 4, 13.5)]),
	("new windows after a seal", &[(ADD, BTC, 8, 1, 18.0), (ADD, ETH, 4, 1, 51.0)]),
	("an output built as none", &[(ADD, BTC, 8, 2, -18.0)]),
	("an output built again", &[(ADD, BTC, 8, 3, 1.0)]),
];
const STEP_ROWS: [usize; 20] = [1, 1, 2, 3, 4, 2, 2, 3, 0, 4, 0, 4, 3, 4, 5, 4, 5, 2, 1, 1];
pub(crate) const SEAL_STEP: &str = "update of the oldest unsealed window";
pub(crate) const INSERT: EmitKind = EmitKind::Insert;
pub(crate) const UPDATE: EmitKind = EmitKind::Update;
pub(crate) const REMOVE: EmitKind = EmitKind::Remove;
pub(crate) const OLD_STEPS: [&[Pinned]; 20] = [
	&[(1, BTC, 0, (10.0, None), None, INSERT)],
	&[(1, BTC, 0, (21.0, None), Some((10.0, None)), UPDATE)],
	&[(2, ETH, 1, (50.0, None), None, INSERT), (3, BTC, 1, (12.0, Some(11.0)), None, INSERT)],
	&[
		(4, BTC, 4, (15.0, Some(14.0)), None, INSERT),
		(5, BTC, 2, (13.0, Some(12.0)), None, INSERT),
		(6, BTC, 3, (14.0, Some(13.0)), None, INSERT),
	],
	&[
		(3, BTC, 1, (24.5, Some(11.0)), Some((12.0, Some(11.0))), UPDATE),
		(5, BTC, 2, (13.0, Some(12.5)), Some((13.0, Some(12.0))), UPDATE),
		(6, BTC, 3, (14.0, Some(13.0)), Some((14.0, Some(13.0))), UPDATE),
		(4, BTC, 4, (15.0, Some(14.0)), Some((15.0, Some(14.0))), UPDATE),
	],
	&[(7, BTC, 7, (17.0, Some(15.0)), None, INSERT), (8, ETH, 3, (52.0, Some(50.0)), None, INSERT)],
	&[
		(9, BTC, 5, (16.0, Some(15.0)), None, INSERT),
		(7, BTC, 7, (17.0, Some(16.0)), Some((17.0, Some(15.0))), UPDATE),
	],
	&[
		(10, ETH, 0, (49.0, None), None, INSERT),
		(2, ETH, 1, (50.0, Some(49.0)), Some((50.0, None)), UPDATE),
		(8, ETH, 3, (52.0, Some(50.0)), Some((52.0, Some(50.0))), UPDATE),
	],
	&[],
	&[
		(6, BTC, 3, (14.0, Some(13.0)), None, REMOVE),
		(4, BTC, 4, (15.0, Some(13.0)), Some((15.0, Some(14.0))), UPDATE),
		(9, BTC, 5, (16.0, Some(15.0)), Some((16.0, Some(15.0))), UPDATE),
		(7, BTC, 7, (17.0, Some(16.0)), Some((17.0, Some(16.0))), UPDATE),
	],
	&[],
	&[
		(5, BTC, 2, (26.2, Some(12.5)), Some((13.0, Some(12.5))), UPDATE),
		(4, BTC, 4, (15.0, Some(13.2)), Some((15.0, Some(13.0))), UPDATE),
		(9, BTC, 5, (16.0, Some(15.0)), Some((16.0, Some(15.0))), UPDATE),
		(7, BTC, 7, (17.0, Some(16.0)), Some((17.0, Some(16.0))), UPDATE),
	],
	&[
		(4, BTC, 4, (30.5, Some(13.2)), Some((15.0, Some(13.2))), UPDATE),
		(9, BTC, 5, (16.0, Some(15.5)), Some((16.0, Some(15.0))), UPDATE),
		(7, BTC, 7, (17.0, Some(16.0)), Some((17.0, Some(16.0))), UPDATE),
	],
	&[
		(11, BTC, 3, (14.5, Some(13.2)), None, INSERT),
		(4, BTC, 4, (30.5, Some(14.5)), Some((30.5, Some(13.2))), UPDATE),
		(9, BTC, 5, (16.0, Some(15.5)), Some((16.0, Some(15.5))), UPDATE),
		(7, BTC, 7, (17.0, Some(16.0)), Some((17.0, Some(16.0))), UPDATE),
	],
	&[
		(5, BTC, 2, (25.2, Some(12.5)), Some((26.2, Some(12.5))), UPDATE),
		(11, BTC, 3, (14.5, Some(12.5)), Some((14.5, Some(13.2))), UPDATE),
		(4, BTC, 4, (30.5, Some(14.5)), Some((30.5, Some(14.5))), UPDATE),
		(9, BTC, 5, (16.0, Some(15.5)), Some((16.0, Some(15.5))), UPDATE),
		(7, BTC, 7, (17.0, Some(16.0)), Some((17.0, Some(16.0))), UPDATE),
	],
	&[
		(11, BTC, 3, (29.1, None), Some((14.5, Some(12.5))), UPDATE),
		(4, BTC, 4, (30.5, Some(14.6)), Some((30.5, Some(14.5))), UPDATE),
		(9, BTC, 5, (16.0, Some(15.5)), Some((16.0, Some(15.5))), UPDATE),
		(7, BTC, 7, (17.0, Some(16.0)), Some((17.0, Some(16.0))), UPDATE),
	],
	&[
		(5, BTC, 2, (38.7, Some(12.5)), Some((25.2, Some(12.5))), UPDATE),
		(11, BTC, 3, (29.1, Some(13.5)), Some((29.1, None)), UPDATE),
		(4, BTC, 4, (30.5, Some(14.6)), Some((30.5, Some(14.6))), UPDATE),
		(9, BTC, 5, (16.0, Some(15.5)), Some((16.0, Some(15.5))), UPDATE),
		(7, BTC, 7, (17.0, Some(16.0)), Some((17.0, Some(16.0))), UPDATE),
	],
	&[(12, BTC, 8, (18.0, Some(17.0)), None, INSERT), (13, ETH, 4, (51.0, Some(52.0)), None, INSERT)],
	&[(12, BTC, 8, (18.0, Some(17.0)), None, REMOVE)],
	&[(14, BTC, 8, (1.0, Some(17.0)), None, INSERT)],
];
const OLD_AFTER_PAUSE: [&[Pinned]; 3] = [
	&[(15, ETH, 30, (60.0, Some(51.0)), None, INSERT)],
	&[(16, BTC, 30, (70.0, Some(1.0)), None, INSERT)],
	&[(17, ETH, 31, (61.0, Some(60.0)), None, INSERT), (18, BTC, 31, (71.0, Some(70.0)), None, INSERT)],
];
const OLD_GROUP: [[&[Pinned]; 2]; 11] = [
	[
		&[(1, BTC, 0, (10.0, None), None, INSERT), (2, ETH, 0, (50.0, None), None, INSERT)],
		&[(1, BTC, 0, (10.0, None), None, INSERT), (2, ETH, 0, (50.0, None), None, INSERT)],
	],
	[
		&[(3, BTC, 1, (11.0, Some(10.0)), None, INSERT), (4, ETH, 1, (51.0, Some(50.0)), None, INSERT)],
		&[
			(1, BTC, 0, (21.0, None), Some((10.0, None)), UPDATE),
			(2, ETH, 0, (101.0, None), Some((50.0, None)), UPDATE),
		],
	],
	[
		&[(5, BTC, 2, (12.0, Some(11.0)), None, INSERT), (6, ETH, 2, (52.0, Some(51.0)), None, INSERT)],
		&[
			(1, BTC, 0, (33.0, None), Some((21.0, None)), UPDATE),
			(2, ETH, 0, (153.0, None), Some((101.0, None)), UPDATE),
		],
	],
	[
		&[
			(3, BTC, 1, (22.5, Some(10.0)), Some((11.0, Some(10.0))), UPDATE),
			(2, ETH, 0, (100.5, None), Some((50.0, None)), UPDATE),
			(5, BTC, 2, (12.0, Some(11.5)), Some((12.0, Some(11.0))), UPDATE),
			(4, ETH, 1, (51.0, Some(50.5)), Some((51.0, Some(50.0))), UPDATE),
			(6, ETH, 2, (52.0, Some(51.0)), Some((52.0, Some(51.0))), UPDATE),
		],
		&[
			(1, BTC, 0, (44.5, None), Some((33.0, None)), UPDATE),
			(2, ETH, 0, (203.5, None), Some((153.0, None)), UPDATE),
		],
	],
	[&[(5, BTC, 2, (12.0, Some(11.5)), None, REMOVE)], &[(1, BTC, 0, (32.5, None), Some((44.5, None)), UPDATE)]],
	[
		&[(7, BTC, 9, (19.0, Some(11.5)), None, INSERT), (8, ETH, 9, (59.0, Some(52.0)), None, INSERT)],
		&[(3, BTC, 8, (19.0, Some(11.5)), None, INSERT), (4, ETH, 8, (59.0, Some(50.5)), None, INSERT)],
	],
	[
		&[
			(7, BTC, 9, (38.5, Some(11.5)), Some((19.0, Some(11.5))), UPDATE),
			(8, ETH, 9, (118.5, Some(52.0)), Some((59.0, Some(52.0))), UPDATE),
		],
		&[
			(3, BTC, 8, (38.5, Some(11.5)), Some((19.0, Some(11.5))), UPDATE),
			(4, ETH, 8, (118.5, Some(50.5)), Some((59.0, Some(50.5))), UPDATE),
		],
	],
	[
		&[(9, ETH, 13, (63.0, Some(59.5)), None, INSERT)],
		&[(4, ETH, 8, (181.5, Some(50.5)), Some((118.5, Some(50.5))), UPDATE)],
	],
	[
		&[(10, BTC, 13, (23.0, Some(19.5)), None, INSERT)],
		&[(3, BTC, 8, (61.5, Some(11.5)), Some((38.5, Some(11.5))), UPDATE)],
	],
	[
		&[(11, BTC, 14, (24.0, Some(23.0)), None, INSERT), (12, ETH, 14, (64.0, Some(63.0)), None, INSERT)],
		&[
			(3, BTC, 8, (85.5, Some(11.5)), Some((61.5, Some(11.5))), UPDATE),
			(4, ETH, 8, (245.5, Some(50.5)), Some((181.5, Some(50.5))), UPDATE),
		],
	],
	[&[(13, ETH, 50, (80.0, Some(64.0)), None, INSERT)], &[(5, ETH, 48, (80.0, Some(64.0)), None, INSERT)]],
];
const OLD_PUSHED_OUT: [&[Pinned]; 4] = [
	&[(1, BTC, 0, (10.0, None), None, INSERT)],
	&[],
	&[(1, BTC, 0, (21.0, None), Some((10.0, None)), UPDATE)],
	&[(2, BTC, 1, (20.0, Some(11.0)), None, INSERT)],
];
const OLD_LATE_ROW: [&[Pinned]; 5] = [
	&[(1, BTC, 0, (10.0, None), None, INSERT)],
	&[(2, BTC, 1, (10.0, Some(10.0)), None, INSERT)],
	&[(3, BTC, 2, (10.0, Some(20.0)), None, INSERT)],
	&[(4, BTC, 3, (10.0, Some(30.0)), None, INSERT)],
	&[
		(1, BTC, 0, (15.0, None), Some((10.0, None)), UPDATE),
		(2, BTC, 1, (10.0, Some(15.0)), Some((10.0, Some(10.0))), UPDATE),
		(3, BTC, 2, (10.0, Some(25.0)), Some((10.0, Some(20.0))), UPDATE),
		(4, BTC, 3, (10.0, Some(35.0)), Some((10.0, Some(30.0))), UPDATE),
	],
];
const OLD_FLUSH_FOLD: [[&[Pinned]; 2]; 3] = [
	[&[(1, BTC, 0, (10.0, None), None, INSERT)], &[(1, BTC, 0, (10.0, None), None, INSERT)]],
	[&[(2, BTC, 9, (19.0, Some(10.0)), None, INSERT)], &[(2, BTC, 8, (19.0, Some(10.0)), None, INSERT)]],
	[
		&[(3, BTC, 13, (23.0, Some(19.0)), None, INSERT)],
		&[(2, BTC, 8, (42.0, Some(10.0)), Some((19.0, Some(10.0))), UPDATE)],
	],
];
const OLD_NEVER_SEALING: [&[Pinned]; 8] = [
	&[(1, BTC, 0, (10.0, None), None, INSERT)],
	&[(2, BTC, 1, (11.0, Some(10.0)), None, INSERT)],
	&[(3, BTC, 2, (12.0, Some(11.0)), None, INSERT)],
	&[(4, BTC, 3, (13.0, Some(12.0)), None, INSERT)],
	&[(5, BTC, 4, (14.0, Some(13.0)), None, INSERT)],
	&[(6, BTC, 5, (15.0, Some(14.0)), None, INSERT)],
	&[],
	&[
		(4, BTC, 3, (14.0, Some(12.0)), Some((13.0, Some(12.0))), UPDATE),
		(5, BTC, 4, (14.0, Some(1.0)), Some((14.0, Some(13.0))), UPDATE),
		(6, BTC, 5, (15.0, Some(14.0)), Some((15.0, Some(14.0))), UPDATE),
	],
];

pub(crate) type Acc = EntryMapAccumulator<u64, f64>;
pub(crate) type Out = (f64, Option<f64>);
pub(crate) type Slot = WindowSlot<Acc, CarrySlot<f64, Out>>;
pub(crate) type Staged = TumblingEngine<u32, ByDateTime, Acc, Carry<f64, Out>>;
pub(crate) type Windows = Vec<RoutedWindow<u32, ByDateTime, Vec<(u64, f64)>>>;
pub(crate) type Emitted = (u64, u32, u64, Out, Option<Out>, EmitKind, Option<DateTime>);
pub(crate) type Event = (AccumulatorOp, u32, u64, u64, f64);
pub(crate) type Pinned = (u64, u32, u64, Out, Option<Out>, EmitKind);

#[derive(Default)]
pub(crate) struct Counted {
	pub(crate) inner: MockStore,
	pub(crate) gets: Vec<Vec<GroupStateKey>>,
	pub(crate) sets: Vec<GroupStateKey>,
	pub(crate) removes: Vec<GroupStateKey>,
	pub(crate) forgets: bool,
	pub(crate) ranges: usize,
}

impl Counted {
	pub(crate) fn reset(&mut self) {
		self.gets.clear();
		self.sets.clear();
		self.removes.clear();
	}

	fn windows(keys: &[GroupStateKey]) -> BTreeSet<u64> {
		keys.iter()
			.filter(|key| key.keyspace() == Some(KeyspaceId::ACCUMULATOR))
			.filter_map(|key| key.group().and_then(|group| group.window_id()))
			.map(window_of)
			.collect()
	}

	pub(crate) fn window_reads(&self) -> Vec<BTreeSet<u64>> {
		self.gets.iter().map(|keys| Self::windows(keys)).filter(|windows| !windows.is_empty()).collect()
	}

	pub(crate) fn windows_written(&self) -> BTreeSet<u64> {
		Self::windows(&self.sets)
	}
}

impl TimerStore for Counted {
	fn arm_timer(&mut self, due: DateTime, kind: TimerKind, key: &EncodedKey) -> Result<(), ValueError> {
		self.inner.arm_timer(due, kind, key)
	}

	fn disarm_timer(&mut self, due: DateTime, kind: TimerKind, key: &EncodedKey) -> Result<(), ValueError> {
		self.inner.disarm_timer(due, kind, key)
	}

	fn flow_watermark(&mut self) -> Result<Option<DateTime>, ValueError> {
		self.inner.flow_watermark()
	}
}

impl IdentityForgetPass for Counted {
	fn forget_identities(
		&mut self,
		groups: &[GroupId],
		limit: usize,
	) -> Result<Vec<ForgetPassOutcome>, ValueError> {
		self.inner.forget_identities(groups, limit)
	}

	fn forget_at_flush(&mut self, groups: &[GroupId]) -> Result<(), ValueError> {
		self.inner.forget_at_flush(groups)
	}
}

impl OperatorQueueAccess for Counted {
	fn operator_queue_push(&mut self, queue: KeyspaceId, rows: Vec<OperatorQueueEntry>) -> Result<(), ValueError> {
		self.inner.operator_queue_push(queue, rows)
	}

	fn operator_queue_pop(
		&mut self,
		queue: KeyspaceId,
		from: Bound<&[u8]>,
		through: &[u8],
		limit: usize,
	) -> Result<Vec<OperatorQueueEntry>, ValueError> {
		self.inner.operator_queue_pop(queue, from, through, limit)
	}

	fn operator_queue_first(
		&mut self,
		queue: KeyspaceId,
		from: Bound<&[u8]>,
	) -> Result<Option<OperatorQueueEntry>, ValueError> {
		self.inner.operator_queue_first(queue, from)
	}

	fn operator_queue_peek(
		&mut self,
		queue: KeyspaceId,
		from: Bound<&[u8]>,
		limit: usize,
	) -> Result<Vec<OperatorQueueEntry>, ValueError> {
		self.inner.operator_queue_peek(queue, from, limit)
	}

	fn operator_queue_remove(&mut self, queue: KeyspaceId, keys: &[EncodedKey]) -> Result<(), ValueError> {
		self.inner.operator_queue_remove(queue, keys)
	}
}

impl StateStore for Counted {
	fn batch_place(&self) -> BatchPlace {
		self.inner.batch_place()
	}

	fn state_forgets_groups(&self) -> bool {
		self.forgets
	}

	fn state_last(&mut self, range: GroupStateRange) -> Result<Option<(GroupStateKey, EncodedPodRow)>, ValueError> {
		self.ranges += 1;
		self.inner.state_last(range)
	}

	fn state_get(&mut self, keys: &[GroupStateKey]) -> Result<Vec<Option<EncodedPodRow>>, ValueError> {
		self.gets.push(keys.to_vec());
		self.inner.state_get(keys)
	}

	fn state_set(&mut self, rows: Vec<(GroupStateKey, EncodedPodRow)>) -> Result<(), ValueError> {
		self.sets.extend(rows.iter().map(|(key, _)| key.clone()));
		self.inner.state_set(rows)
	}

	fn state_remove(&mut self, keys: &[GroupStateKey]) -> Result<(), ValueError> {
		self.removes.extend(keys.iter().cloned());
		self.inner.state_remove(keys)
	}

	fn state_batch(&mut self, keys: Vec<GroupStateKey>) -> Result<StateBatch, ValueError> {
		per_key::read_batch(self, keys)
	}

	fn state_write_batch(&mut self, batch: StateBatch) -> Result<(), ValueError> {
		per_key::write_batch(self, batch)
	}

	fn state_page_inner(
		&mut self,
		range: GroupStateRange,
		limit: Option<usize>,
	) -> Result<Vec<(GroupStateKey, EncodedPodRow)>, ValueError> {
		self.ranges += 1;
		self.inner.state_page_inner(range, limit)
	}

	fn group_sweep(
		&mut self,
		groups: &[GroupId],
		limit: usize,
		keyspaces: KeyspaceMask,
	) -> Result<GroupSweep, ValueError> {
		self.inner.group_sweep(groups, limit, keyspaces)
	}

	fn take_scanned_cells(&mut self) -> Result<Vec<ScannedCell>, ValueError> {
		self.inner.take_scanned_cells()
	}

	fn get_or_create_row_numbers(
		&mut self,
		group: GroupId,
		keys: &[EncodedKey],
	) -> Result<Vec<(RowNumber, bool)>, ValueError> {
		self.inner.get_or_create_row_numbers(group, keys)
	}

	fn get_or_create_row_numbers_for_groups(
		&mut self,
		groups: &[GroupId],
	) -> Result<Vec<(RowNumber, bool)>, ValueError> {
		self.inner.get_or_create_row_numbers_for_groups(groups)
	}

	fn get_row_numbers(
		&mut self,
		group: GroupId,
		keys: &[EncodedKey],
	) -> Result<Vec<Option<RowNumber>>, ValueError> {
		self.inner.get_row_numbers(group, keys)
	}

	fn remove_row_number(&mut self, group: GroupId, keys: &[EncodedKey]) -> Result<(), ValueError> {
		self.inner.remove_row_number(group, keys)
	}

	fn remove_row_number_for_group(&mut self, groups: &[GroupId]) -> Result<(), ValueError> {
		self.inner.remove_row_number_for_group(groups)
	}

	fn mint_row_numbers(&mut self, count: usize) -> Result<RowNumber, ValueError> {
		self.inner.mint_row_numbers(count)
	}

	fn get_row_numbers_for_groups(&mut self, groups: &[GroupId]) -> Result<Vec<Option<RowNumber>>, ValueError> {
		self.inner.get_row_numbers_for_groups(groups)
	}

	fn set_row_numbers_for_groups(&mut self, rows: &[(GroupId, RowNumber)]) -> Result<(), ValueError> {
		self.inner.set_row_numbers_for_groups(rows)
	}

	fn batch_time(&self) -> DateTime {
		self.inner.batch_time()
	}
}

pub(crate) fn window_at(window: u64) -> ByDateTime {
	event_coord_at_millis(i64::try_from(window * WINDOW).expect("a test window offset fits in i64 milliseconds"))
}

pub(crate) fn order(window: u64) -> u64 {
	window_at(window).to_order()
}

pub(crate) fn window_of(start: u64) -> u64 {
	(start - order(0)) / (order(1) - order(0))
}

pub(crate) fn slot(group: &u32, start: ByDateTime) -> (GroupId, EncodedKey) {
	(GroupId::window(Hash128(u128::from(*group)), start.to_order()), EncodedKey::new(Vec::new()))
}

pub(crate) fn build(
	_group: &u32,
	_span: WindowSpan<ByDateTime>,
	value: &BTreeMap<u64, f64>,
	prev: Option<&f64>,
) -> Option<Out> {
	let sum: f64 = value.values().sum();
	(sum != 0.0).then(|| (sum, prev.copied()))
}

pub(crate) fn forward(value: &BTreeMap<u64, f64>, _prev: Option<&f64>) -> Option<f64> {
	value.last_key_value().map(|(_, close)| *close).filter(|close| *close >= 0.0)
}

pub(crate) fn route(events: &[Event]) -> Windows {
	route_sized(events, 1)
}

pub(crate) fn route_sized(events: &[Event], size: u64) -> Windows {
	let mut windows: Windows = Vec::new();
	for (op, group, window, entry, price) in events {
		let coord = window_at(*window);
		let span = WindowSpan::for_coord(coord, millis(size * WINDOW));
		let at = match windows.iter().position(|window| window.group == *group && window.span == span) {
			Some(at) => at,
			None => {
				windows.push(RoutedWindow {
					group: *group,
					span,
					events: AccumulatorEvents::new(),
					latest: None,
				});
				windows.len() - 1
			}
		};
		if *op == ADD {
			windows[at].latest = windows[at].latest.max(Some(coord));
		}
		windows[at].events.push(*op, (*entry, *price));
	}
	windows
}

pub(crate) fn emitted(results: Vec<WindowResult<u32, ByDateTime, Out>>) -> Vec<Emitted> {
	results.into_iter()
		.map(|result| {
			(
				result.row_number.0,
				result.group,
				window_of(result.span.start.to_order()),
				result.value,
				result.prior,
				result.kind,
				result.first_time,
			)
		})
		.collect()
}

pub(crate) fn staged() -> Staged {
	TumblingEngine::staged(WindowEngineConfig::builder().build())
}

pub(crate) fn pinned(rows: &[Pinned]) -> Vec<Emitted> {
	rows.iter()
		.map(|(row, pair, window, value, prior, kind)| {
			(*row, *pair, *window, *value, *prior, *kind, Some(window_at(*window).0))
		})
		.collect()
}

pub(crate) fn stored(store: &mut Counted, group: u32, window: u64) -> Option<Slot> {
	let (id, key) = slot(&group, window_at(window));
	let key = (&WindowStateKey::new(KeyspaceFamily::Host, id, key)).into_group_state_key();
	store.inner
		.state_get(from_ref(&key))
		.expect("the store reads")
		.pop()
		.flatten()
		.map(|row| decode::<Slot>(&row).expect("a carry slot decodes"))
}

fn fold_one(node: &mut Counted, members: &mut [Carried], events: &[Event]) -> Vec<Emitted> {
	trade(node, members, events).remove(0)
}

fn held_slot(node: &mut Counted, members: &mut [Carried], pair: u32, window: u64) -> Option<Slot> {
	let state = members[0].state;
	stored(&mut members[0].store, pair, window)
		.or_else(|| section(node, pair, state).filter(|(start, _)| *start == window).map(|(_, slot)| slot))
}

fn three_closes(node: &mut Counted, members: &mut [Carried], windows: [u64; 3]) -> Vec<u64> {
	let mut rows = Vec::new();
	for (window, price) in windows.into_iter().zip([10.0, 20.0, 30.0]) {
		rows.push(fold_one(node, members, &[(ADD, BTC, window, 1, price)])[0].0);
	}
	node.reset();
	members[0].store.reset();
	rows
}

#[test]
fn a_stored_carry_in_is_the_stored_carry_out_of_the_window_before_it() {
	// Without this a window stores the walk's running carry, which the window before it never stored.
	let mut node = Counted::default();
	let mut members = [carried(TICK, 1)];
	let first = fold_one(&mut node, &mut members, &[(ADD, BTC, 0, 1, 10.0)]);
	assert_eq!(first[0].3, (10.0, None), "the first window has nothing to carry in");
	let second = fold_one(&mut node, &mut members, &[(ADD, BTC, 1, 1, 20.0)]);
	assert_eq!(second[0].3, (20.0, Some(10.0)), "the second window carries in the first window's close");

	let rotated = fold_one(
		&mut node,
		&mut members,
		&[(ADD, BTC, 2, 1, -5.0), (ADD, BTC, 3, 1, 30.0), (ADD, BTC, 4, 1, 40.0)],
	);
	let values: Vec<Out> = rotated.iter().map(|row| row.3).collect();
	assert_eq!(
		values,
		vec![(-5.0, Some(20.0)), (30.0, Some(20.0)), (40.0, Some(30.0))],
		"three windows of one batch must rotate the carry, keeping the older carry past a none"
	);

	let slots: Vec<Slot> = (0..5)
		.map(|window| held_slot(&mut node, &mut members, BTC, window).expect("the window row or section"))
		.collect();
	assert_eq!(slots[0].extra.carry_in, None);
	assert_eq!(slots[2].extra.carry_out, None, "a close that carries nothing forward stores none");
	for window in 1..5 {
		assert_eq!(
			slots[window].extra.carry_in,
			slots[window - 1].extra.carry_out,
			"window {window} stores a carry in that is not the stored carry out before it"
		);
	}
}

#[test]
fn a_late_row_updates_every_later_window_with_its_stored_prior_and_rewrites_only_changed_rows() {
	// Without this a late row emits a rebuilt prior no sink holds, or rewrites rows whose carry did not move.
	let mut node = Counted::default();
	let mut members = [carried(TICK, 1)];
	let rows = three_closes(&mut node, &mut members, [0, 1, 2]);

	let late = fold_one(&mut node, &mut members, &[(ADD, BTC, 0, 2, 11.0)]);
	let time = |window: u64| window_at(window).0;
	assert_eq!(
		late,
		vec![
			(rows[0], BTC, 0, (21.0, None), Some((10.0, None)), EmitKind::Update, Some(time(0))),
			(
				rows[1],
				BTC,
				1,
				(20.0, Some(11.0)),
				Some((20.0, Some(10.0))),
				EmitKind::Update,
				Some(time(1))
			),
			(
				rows[2],
				BTC,
				2,
				(30.0, Some(20.0)),
				Some((30.0, Some(20.0))),
				EmitKind::Update,
				Some(time(2))
			),
		],
		"every later window must update with the output it stored last as its prior"
	);
	assert_eq!(
		members[0].store.window_reads(),
		vec![BTreeSet::from([0, 1])],
		"the late window and every later plain window must be read in one slot batch"
	);
	assert_eq!(
		members[0].store.windows_written(),
		BTreeSet::from([0, 1]),
		"only the rows whose carry or output changed may be rewritten"
	);
}

#[test]
fn a_batch_that_changes_nothing_emits_nothing_and_writes_nothing() {
	// Without this a retraction that matches no row opens a window, writes its slot and indexes a seal.
	let mut node = Counted::default();
	let mut members = [carried(TICK, 1)];
	fold_one(&mut node, &mut members, &[(ADD, BTC, 0, 1, 10.0)]);
	node.reset();
	members[0].store.reset();

	let missing = fold_one(&mut node, &mut members, &[(DEL, BTC, 1, 1, 5.0)]);
	assert!(missing.is_empty(), "a retraction of a window that never opened must emit nothing");
	assert!(members[0].engine.opened().is_empty(), "a window nothing changed must not be opened");
	assert!(held_slot(&mut node, &mut members, BTC, 1).is_none(), "a window nothing changed must leave no row");

	let removed = fold_one(&mut node, &mut members, &[(DEL, BTC, 0, 1, 10.0)]);
	assert_eq!(removed.len(), 1, "precondition: the window empties and withdraws its row");
	node.reset();
	members[0].store.reset();
	let emptied = fold_one(&mut node, &mut members, &[(DEL, BTC, 0, 1, 10.0)]);
	assert!(emptied.is_empty(), "a retraction of an emptied window must emit nothing");
	assert!(
		members[0].store.sets.is_empty() && members[0].store.removes.is_empty(),
		"a batch that changes nothing must write no window row"
	);
	assert!(node.sets.is_empty() && node.removes.is_empty(), "a batch that changes nothing must write no cell");
}

#[test]
fn an_emptied_window_removes_its_row_keeps_its_slot_and_passes_the_carry_through() {
	// Without this an emptied window cuts the chain, and the window after it loses the carry of the window before.
	let mut node = Counted::default();
	let mut members = [carried(TICK, 1)];
	let rows = three_closes(&mut node, &mut members, [0, 1, 2]);

	let emptied = fold_one(&mut node, &mut members, &[(DEL, BTC, 1, 1, 20.0)]);
	let time = |window: u64| window_at(window).0;
	assert_eq!(
		emptied,
		vec![
			(rows[1], BTC, 1, (20.0, Some(10.0)), None, EmitKind::Remove, Some(time(1))),
			(
				rows[2],
				BTC,
				2,
				(30.0, Some(10.0)),
				Some((30.0, Some(20.0))),
				EmitKind::Update,
				Some(time(2))
			),
		],
		"the emptied window withdraws its row and the next window carries in the close before it"
	);
	let slot =
		held_slot(&mut node, &mut members, BTC, 1).expect("an emptied carry window keeps its slot until seal");
	assert_eq!(slot.row, None, "a withdrawn window owns no row");
	assert!(slot.extra.last_output.is_none(), "a withdrawn window stores no last output");
	assert_eq!(slot.extra.carry_out, Some(10.0), "an emptied window stores the carry it passes through");

	let after = fold_one(&mut node, &mut members, &[(ADD, BTC, 2, 2, 31.0)]);
	assert_eq!(after[0].3, (61.0, Some(10.0)), "a later batch must still read the passed carry");

	let reopened = fold_one(&mut node, &mut members, &[(ADD, BTC, 1, 1, 21.0)]);
	assert_eq!(reopened[0].5, EmitKind::Insert, "a reopened window publishes a new row");
	assert_ne!(reopened[0].0, rows[1], "a reopened window must not reuse the row it withdrew");
}

#[test]
fn a_late_row_that_opens_an_older_window_takes_the_next_windows_carry_in_and_reads_no_row_before_it() {
	// Without this a late opened window reads the row before it on every such trade, or starts with no carry.
	let mut node = Counted::default();
	let mut members = [carried(TICK, 1)];
	three_closes(&mut node, &mut members, [0, 3, 4]);

	let between = fold_one(&mut node, &mut members, &[(ADD, BTC, 2, 1, 15.0)]);
	assert_eq!(between[0].3, (15.0, Some(10.0)), "the opened window carries in what the next window carried in");
	assert_eq!(between[0].5, EmitKind::Insert);
	assert_eq!(
		members[0].store.window_reads(),
		vec![BTreeSet::from([2, 3])],
		"the window before a late opened window must not be read"
	);

	members[0].sealed = Some(1);
	timer(&mut node, &mut members, 0);
	node.reset();
	members[0].store.reset();
	let oldest = fold_one(&mut node, &mut members, &[(ADD, BTC, 1, 1, 12.0)]);
	assert_eq!(
		oldest[0].3,
		(12.0, Some(10.0)),
		"a window opened below the oldest listed one carries in that window's old carry in"
	);
	assert_eq!(oldest[1].3, (15.0, Some(12.0)), "the window after it now carries in the late close");
	assert_eq!(members[0].store.window_reads(), vec![BTreeSet::from([1, 2, 3])]);
}

type CarryHome = SlotHome<Acc, Carry<f64, Out>>;
type CarryCell = Cell<Acc, CarrySlot<f64, Out>, Vec<Header<f64>>>;
type StoredCarryCell = StoredCell<Acc, CarrySlot<f64, Out>, Vec<Header<f64>>>;
type Forward = fn(&BTreeMap<u64, f64>, Option<&f64>) -> Option<f64>;
type Build = fn(&u32, WindowSpan<ByDateTime>, &BTreeMap<u64, f64>, Option<&f64>) -> Option<Out>;

struct Carried {
	state: OperatorId,
	size: u64,
	engine: Staged,
	store: Counted,
	sealed: Option<u64>,
	immutable: Option<Duration>,
	build: Build,
	forward: Forward,
}

fn carried(state: OperatorId, size: u64) -> Carried {
	Carried {
		state,
		size,
		engine: staged(),
		store: Counted::default(),
		sealed: None,
		immutable: None,
		build,
		forward,
	}
}

fn never_sealing(state: OperatorId, immutable: Duration) -> Carried {
	Carried {
		immutable: Some(immutable),
		..carried(state, 1)
	}
}

fn running_total(value: &BTreeMap<u64, f64>, prev: Option<&f64>) -> Option<f64> {
	Some(value.values().sum::<f64>() + prev.copied().unwrap_or(0.0))
}

fn cells(node: &mut Counted, members: &[Carried], events: &[Event]) -> CarryHome {
	let mut home: CarryHome = SlotHome::cell(KeyspaceFamily::Host, members.last().map(|longest| longest.state));
	for member in members {
		if let Some(first_admitted) = member.sealed {
			home.seal_member_below(member.state, order(first_admitted));
		}
	}
	let pairs: BTreeSet<u32> = events.iter().map(|event| event.1).collect();
	home.preload::<ByDateTime>(
		node,
		pairs.into_iter().map(|pair| (Hash128(u128::from(pair)), EncodedKey::new(Vec::new()))),
	)
	.expect("the cells preload");
	home
}

fn trade_some(
	node: &mut Counted,
	members: &mut [Carried],
	active: &[usize],
	events: &[Event],
) -> Result<Vec<Vec<Emitted>>, ValueError> {
	let mut home = cells(node, members, events);
	let mut out = Vec::new();
	for index in active {
		let Carried {
			state,
			size,
			engine,
			store,
			immutable,
			build,
			forward,
			..
		} = &mut members[*index];
		let windows = route_sized(events, *size);
		let stage = CarryFold::new(Acc::default, *build, *forward).immutable(*immutable);
		let results = home.lend(*state, engine, |engine| {
			let results = engine.apply_with(store, &windows, slot, &stage)?;
			let opened: Vec<(u64, GroupId)> = engine
				.opened()
				.iter()
				.map(|&at| (windows[at].span.start, windows[at].group))
				.map(|(start, group)| (start.to_order(), slot(&group, start).0))
				.collect();
			engine.index_opened(store, &opened)?;
			Ok::<_, ValueError>(results)
		})?;
		out.push(emitted(results));
	}
	home.flush::<ByDateTime>(node)?;
	Ok(out)
}

fn trade(node: &mut Counted, members: &mut [Carried], events: &[Event]) -> Vec<Vec<Emitted>> {
	let active: Vec<usize> = (0..members.len()).collect();
	trade_some(node, members, &active, events).expect("the carry members fold the batch")
}

fn pinned_trade(
	node: &mut Counted,
	members: &mut [Carried],
	events: &[Event],
	step: &str,
	old: &[&[Pinned]],
) -> Vec<Vec<Emitted>> {
	let new = trade(node, members, events);
	let old: Vec<Vec<Emitted>> = old.iter().map(|rows| pinned(rows)).collect();
	assert_eq!(new, old, "{step}: the stage on the cell home and the old engine emit different rows");
	new
}

fn timer(node: &mut Counted, members: &mut [Carried], index: usize) {
	let mut home = cells(node, members, &[]);
	let Carried {
		state,
		engine,
		store,
		sealed,
		..
	} = &mut members[index];
	let first_admitted = sealed.expect("a member that seals knows its first admitted window");
	home.lend(*state, engine, |engine| {
		let due = engine
			.seal_due_within(store, order(first_admitted) - 1, usize::MAX)
			.expect("the due windows seal");
		for group in due {
			let swept = store
				.group_sweep(&[group], usize::MAX, KeyspaceMask::data())
				.expect("the sweep reads")
				.rows;
			engine.forget(store, &swept).expect("a sealed carry slot is forgotten");
		}
	});
	home.flush::<ByDateTime>(node).expect("the cells flush");
	close_cells(node, members);
}

fn close_cells(node: &mut Counted, members: &[Carried]) {
	cells(node, members, &[]).close_scanned::<ByDateTime>(node).expect("the queued cells close");
}

fn close(node: &mut Counted, members: &mut [Carried], index: usize, first_admitted: u64) -> bool {
	members[index].sealed = Some(first_admitted);
	let mut home = cells(node, members, &[]);
	let Carried {
		state,
		engine,
		store,
		..
	} = &mut members[index];
	let last_sealed =
		i64::try_from((first_admitted - 1) * WINDOW + SEAL_SPAN + 1).expect("a test instant fits in i64");
	let watermark = event_coord_at_millis(last_sealed);
	let pending = home
		.lend(*state, engine, |engine| {
			close_through(engine, store, watermark, millis(SEAL_SPAN), usize::MAX, true)
		})
		.expect("the due windows close");
	home.flush::<ByDateTime>(node).expect("the cells flush");
	close_cells(node, members);
	pending
}

fn forget_pass(node: &mut Counted, members: &mut [Carried], index: usize) {
	let mut home = cells(node, members, &[]);
	let Carried {
		state,
		engine,
		store,
		..
	} = &mut members[index];
	let drained = home.lend(*state, engine, |engine| drain(store, engine, usize::MAX)).expect("the queue drains");
	assert!(drained.queue_is_empty(), "an unbounded forget pass must leave nothing queued");
	home.flush::<ByDateTime>(node).expect("the cells flush");
}

fn kept(node: &mut Counted, member: &mut Carried, pair: u32, windows: Range<u64>) -> Vec<u64> {
	let newest = section(node, pair, member.state).map(|(window, _)| window);
	windows.filter(|window| newest == Some(*window) || stored(&mut member.store, pair, *window).is_some()).collect()
}

fn mapped(member: &mut Carried, pair: u32, windows: Range<u64>) -> Vec<u64> {
	windows.filter(|window| {
		let id = slot(&pair, window_at(*window)).0;
		member.store.get_row_numbers_for_groups(&[id]).expect("the mapping reads")[0].is_some()
	})
	.collect()
}

fn seal_rows(member: &mut Carried) -> usize {
	member.store
		.operator_queue_peek(KeyspaceId::OPERATOR_QUEUE_TUMBLING_SEAL, Bound::Unbounded, usize::MAX)
		.expect("the due rows read")
		.len()
}

fn earliest(member: &mut Carried) -> Option<u64> {
	member.engine.earliest_seal(&mut member.store).expect("the earliest seal reads")
}

fn queue(member: &mut Carried) -> Vec<Vec<u8>> {
	let groups = queued(&mut member.store, usize::MAX - 1).expect("the queue reads").groups.len();
	let rows = member
		.store
		.inner
		.operator_queue_peek(KeyspaceId::OPERATOR_QUEUE_FORGET_PASS, Bound::Unbounded, usize::MAX)
		.expect("the queue rows read");
	assert_eq!(rows.len(), groups, "every queue row must name one group");
	rows.into_iter().map(|(_, row)| row.body().to_vec()).collect()
}

fn at_flush(member: &mut Carried) -> usize {
	member.store.inner.forgotten_at_flush().len()
}

fn batched(member: &mut Carried) -> usize {
	member.store
		.inner
		.operator_queue_peek(KeyspaceId::OPERATOR_QUEUE_FORGET_BATCH, Bound::Unbounded, usize::MAX)
		.expect("the batch rows read")
		.into_iter()
		.map(|(_, row)| decode::<Vec<u8>>(&row).expect("a batch decodes").len() / GroupId::WIDTH)
		.sum()
}

fn cell_address(pair: u32) -> GroupStateKey {
	cell_key(KeyspaceFamily::Host, Hash128(u128::from(pair)), &EncodedKey::new(Vec::new()))
}

fn cell(node: &mut Counted, pair: u32) -> Option<CarryCell> {
	node.inner
		.state_get(from_ref(&cell_address(pair)))
		.expect("the node store reads")
		.pop()
		.flatten()
		.map(|row| decode::<StoredCarryCell>(&row).expect("a carry cell decodes").into_cell::<ByDateTime>())
}

fn header(node: &mut Counted, pair: u32, member: OperatorId) -> Header<f64> {
	cell(node, pair)
		.expect("the pair cell")
		.headers
		.into_iter()
		.find(|header| header.member == member)
		.expect("the member header")
}

fn section(node: &mut Counted, pair: u32, member: OperatorId) -> Option<(u64, Slot)> {
	cell(node, pair)?
		.sections
		.into_iter()
		.find(|section| section.member == member)
		.map(|section| (window_of(section.start), section.slot))
}

fn fresh(emitted: &[Emitted]) -> Vec<Emitted> {
	emitted.iter()
		.cloned()
		.map(|(row, pair, window, (sum, _), prior, kind, time)| {
			(row, pair, window, (sum, None), prior, kind, time)
		})
		.collect()
}

#[test]
fn a_single_carry_member_on_the_cell_home_emits_what_the_old_carry_engine_emits() {
	// Without this a carry view housed in a cell emits rows the old engine does not while its pair keeps trading.
	let mut node = Counted::default();
	let mut members = [carried(TICK, 1)];
	for (index, (step, events)) in STEPS.into_iter().enumerate() {
		if step == SEAL_STEP {
			members[0].sealed = Some(2);
			timer(&mut node, &mut members, 0);
			assert!(
				stored(&mut members[0].store, BTC, 1).is_none(),
				"a sealed older carry window must leave no row"
			);
		}
		let new = pinned_trade(&mut node, &mut members, events, step, &[OLD_STEPS[index]]);
		assert_eq!(
			new[0].len(),
			STEP_ROWS[index],
			"step {index} ({step}): the row count moved, so the step tests another case"
		);
	}

	members[0].sealed = Some(20);
	let trade_first = trade(&mut node, &mut members, &[(ADD, ETH, 30, 1, 60.0)]);
	assert_eq!(
		trade_first[0],
		fresh(&pinned(OLD_AFTER_PAUSE[0])),
		"a trade before the seal timer must start a paused pair fresh"
	);

	timer(&mut node, &mut members, 0);
	assert!(cell(&mut node, BTC).is_none(), "a cell whose every section sealed must be deleted with its header");
	let timer_first = trade(&mut node, &mut members, &[(ADD, BTC, 30, 1, 70.0)]);
	assert_eq!(
		timer_first[0],
		fresh(&pinned(OLD_AFTER_PAUSE[1])),
		"a trade after the seal timer must start a paused pair fresh"
	);

	pinned_trade(
		&mut node,
		&mut members,
		&[(ADD, ETH, 31, 1, 61.0), (ADD, BTC, 31, 1, 71.0)],
		"after the pause",
		&[OLD_AFTER_PAUSE[2]],
	);
}

#[test]
fn a_carry_group_on_the_cell_home_gives_each_member_what_the_old_carry_engine_gives_it() {
	// Without this a short member of a group loses or keeps a carry the old engine would not, per seal order.
	let mut node = Counted::default();
	let mut members = [carried(TICK, 1), carried(HOUR, LONG)];
	let steps: [(&str, &[Event]); 7] = [
		("open", &[(ADD, BTC, 0, 1, 10.0), (ADD, ETH, 0, 1, 50.0)]),
		("short rollover", &[(ADD, BTC, 1, 2, 11.0), (ADD, ETH, 1, 2, 51.0)]),
		("short rollover again", &[(ADD, BTC, 2, 3, 12.0), (ADD, ETH, 2, 3, 52.0)]),
		("late row", &[(ADD, BTC, 1, 4, 11.5), (ADD, ETH, 0, 4, 50.5)]),
		("remove", &[(DEL, BTC, 2, 3, 12.0)]),
		("both roll over", &[(ADD, BTC, 9, 5, 19.0), (ADD, ETH, 9, 5, 59.0)]),
		("update", &[(ADD, BTC, 9, 6, 19.5), (ADD, ETH, 9, 6, 59.5)]),
	];
	for (index, (step, events)) in steps.into_iter().enumerate() {
		pinned_trade(&mut node, &mut members, events, step, &OLD_GROUP[index]);
	}

	members[0].sealed = Some(12);
	let trade_first = pinned_trade(
		&mut node,
		&mut members,
		&[(ADD, ETH, 13, 7, 63.0)],
		"trade before the short seal",
		&OLD_GROUP[7],
	);
	assert_eq!(
		trade_first[0][0].3,
		(63.0, Some(59.5)),
		"the short member keeps its carry while the long window is open"
	);
	timer(&mut node, &mut members, 0);
	let timer_first = pinned_trade(
		&mut node,
		&mut members,
		&[(ADD, BTC, 13, 7, 23.0)],
		"trade after the short seal",
		&OLD_GROUP[8],
	);
	assert_eq!(
		timer_first[0][0].3,
		(23.0, Some(19.5)),
		"the short member keeps its carry while the long window is open"
	);
	pinned_trade(
		&mut node,
		&mut members,
		&[(ADD, BTC, 14, 8, 24.0), (ADD, ETH, 14, 8, 64.0)],
		"after the short pause",
		&OLD_GROUP[9],
	);

	members[0].sealed = Some(40);
	members[1].sealed = Some(40);
	let paused = trade(&mut node, &mut members, &[(ADD, ETH, 50, 9, 80.0)]);
	assert_eq!(
		paused,
		[fresh(&pinned(OLD_GROUP[10][0])), fresh(&pinned(OLD_GROUP[10][1]))],
		"a pair paused past its longest window must start fresh"
	);
}

#[test]
fn a_trade_into_the_newest_window_of_every_carry_member_reads_and_writes_one_cell_and_no_plain_row() {
	// Without this the walk reads a plain row per member on every trade of a pair that keeps trading.
	let mut node = Counted::default();
	let mut members = [carried(TICK, 1), carried(MINUTE, 2), carried(HOUR, LONG)];
	for window in 0..6 {
		trade(&mut node, &mut members, &[(ADD, BTC, window, window, 10.0 + window as f64)]);
	}
	assert_eq!(header(&mut node, BTC, TICK).starts.len(), 5, "precondition: the short member lists older windows");
	node.reset();
	members.iter_mut().for_each(|member| member.store.reset());

	let emitted = trade(&mut node, &mut members, &[(ADD, BTC, 5, 9, 16.0)]);
	assert!(emitted.iter().all(|member| member.len() == 1), "every member updates its newest window");
	assert_eq!(node.gets, [vec![cell_address(BTC)]], "the batch must read the pair cell once");
	assert_eq!(node.sets, [cell_address(BTC)], "the batch must write the pair cell once");
	assert!(node.removes.is_empty());
	for member in &members {
		assert!(member.store.window_reads().is_empty(), "member {:?} read a plain window row", member.state);
		assert!(
			member.store.sets.is_empty() && member.store.removes.is_empty(),
			"member {:?} wrote a state row of its own",
			member.state
		);
	}
}

#[test]
fn a_rollover_carries_in_the_leaving_sections_carry_out_with_no_plain_read() {
	// Without this a rollover reads the row it just wrote, or leaves the older window off the chain.
	let mut node = Counted::default();
	let mut members = [carried(TICK, 1)];
	trade(&mut node, &mut members, &[(ADD, BTC, 0, 1, 10.0)]);
	node.reset();
	members[0].store.reset();

	let rolled = trade(&mut node, &mut members, &[(ADD, BTC, 1, 1, 20.0)]);
	assert_eq!(rolled[0][0].3, (20.0, Some(10.0)), "the new window carries in the leaving window's close");
	assert!(members[0].store.window_reads().is_empty(), "a rollover must read no plain window row");
	assert_eq!(members[0].store.windows_written(), BTreeSet::from([0]), "the leaving section becomes a plain row");
	let left = stored(&mut members[0].store, BTC, 0).expect("the leaving window's plain row");
	assert_eq!(left.extra.carry_out, Some(10.0), "the plain row keeps the carry out");
	assert_eq!(left.extra.last_output, Some((10.0, None)), "the plain row keeps the last output");
	assert_eq!(header(&mut node, BTC, TICK).starts, [order(0)], "the leaving window's start is listed");
	let (newest, slot) = section(&mut node, BTC, TICK).expect("the member section");
	assert_eq!((newest, slot.extra.carry_in), (1, Some(10.0)), "the new section stores its carry in");
}

#[test]
fn a_retraction_that_changes_nothing_in_a_new_window_still_lists_the_window_it_pushed_out() {
	// Without this a window pushed out of the cell by a no-op batch is on no chain and its next row fails.
	let mut node = Counted::default();
	let mut members = [carried(TICK, 1)];
	pinned_trade(&mut node, &mut members, &[(ADD, BTC, 0, 1, 10.0)], "open", &[OLD_PUSHED_OUT[0]]);
	let nothing = pinned_trade(
		&mut node,
		&mut members,
		&[(DEL, BTC, 1, 9, 99.0)],
		"retraction of a row never seen",
		&[OLD_PUSHED_OUT[1]],
	);
	assert!(nothing[0].is_empty(), "precondition: the retraction changes nothing");
	assert_eq!(header(&mut node, BTC, TICK).starts, [order(0)], "the pushed out window must be listed");
	assert!(section(&mut node, BTC, TICK).is_none());

	pinned_trade(
		&mut node,
		&mut members,
		&[(ADD, BTC, 0, 2, 11.0)],
		"update of the pushed out window",
		&[OLD_PUSHED_OUT[2]],
	);
	pinned_trade(&mut node, &mut members, &[(ADD, BTC, 1, 3, 20.0)], "the window after it", &[OLD_PUSHED_OUT[3]]);
}

#[test]
fn a_late_row_reads_every_later_listed_window_in_one_batch_and_its_carry_reaches_the_section() {
	// Without this a late row leaves the newest section on a carry the windows before it no longer store.
	let mut node = Counted::default();
	let mut members = [Carried {
		forward: running_total,
		..carried(TICK, 1)
	}];
	for window in 0..4 {
		let old = OLD_LATE_ROW[window as usize];
		pinned_trade(&mut node, &mut members, &[(ADD, BTC, window, 1, 10.0)], "open", &[old]);
	}
	node.reset();
	members[0].store.reset();

	let late = pinned_trade(&mut node, &mut members, &[(ADD, BTC, 0, 2, 5.0)], "late row", &[OLD_LATE_ROW[4]]);
	assert_eq!(late[0].len(), 4, "the late window and the three after it update");
	assert_eq!(
		members[0].store.window_reads(),
		[BTreeSet::from([0, 1, 2])],
		"the late window and every later listed window must be read in one slot batch"
	);
	assert_eq!(members[0].store.windows_written(), BTreeSet::from([0, 1, 2]));
	let (newest, slot) = section(&mut node, BTC, TICK).expect("the member section");
	assert_eq!(newest, 3);
	assert_eq!(slot.extra.carry_in, Some(35.0), "the carry of the late row must reach the newest section");
	assert_eq!(slot.extra.last_output, Some((10.0, Some(35.0))));
	assert_eq!(node.sets, [cell_address(BTC)]);
}

#[test]
fn a_sealed_section_of_a_short_member_folds_its_carry_into_the_header_when_a_trade_loads_the_cell() {
	// Without this a short member of a group loses its carry while the cell still lives.
	let mut node = Counted::default();
	let mut members = [carried(TICK, 1), carried(HOUR, LONG)];
	trade(&mut node, &mut members, &[(ADD, BTC, 0, 1, 10.0)]);
	members[0].sealed = Some(3);

	let next = trade(&mut node, &mut members, &[(ADD, BTC, 5, 2, 20.0)]);
	assert_eq!(next[0][0].3, (20.0, Some(10.0)), "the next window carries in the folded carry");
	let header = header(&mut node, BTC, TICK);
	assert_eq!((header.immutable_up_to, header.immutable_carry), (Some(order(0)), Some(10.0)));
	assert!(header.starts.is_empty(), "a sealed section must not be listed");
	assert!(stored(&mut members[0].store, BTC, 0).is_none(), "a sealed section must leave no plain row");
}

#[test]
fn a_sealed_section_of_a_short_member_folds_its_carry_into_the_header_at_the_next_trade() {
	// Without this a cell the long member's seal left open loses the carry of its sealed short section.
	let mut node = Counted::default();
	let mut members = [carried(TICK, 1), carried(HOUR, LONG)];
	pinned_trade(&mut node, &mut members, &[(ADD, BTC, 0, 1, 10.0)], "open", &OLD_FLUSH_FOLD[0]);
	pinned_trade(&mut node, &mut members, &[(ADD, BTC, 9, 2, 19.0)], "both roll over", &OLD_FLUSH_FOLD[1]);
	members[0].sealed = Some(12);
	members[1].sealed = Some(LONG);

	timer(&mut node, &mut members, 1);
	assert!(section(&mut node, BTC, TICK).is_some(), "a cell that stays open must be left as it was");
	assert!(section(&mut node, BTC, HOUR).is_some(), "precondition: the long window keeps the cell alive");

	let next = pinned_trade(
		&mut node,
		&mut members,
		&[(ADD, BTC, 13, 3, 23.0)],
		"trade after the seal",
		&OLD_FLUSH_FOLD[2],
	);
	assert_eq!(next[0][0].3, (23.0, Some(19.0)), "the next window carries in the folded carry");
	let header = header(&mut node, BTC, TICK);
	assert_eq!((header.immutable_up_to, header.immutable_carry), (Some(order(9)), Some(19.0)));
}

#[test]
fn the_header_list_is_trimmed_by_the_sealed_threshold_and_a_listed_window_with_no_row_is_an_error() {
	// Without this a late row walks a start whose row was forgotten, or skips a window it should rewrite.
	let mut node = Counted::default();
	let mut members = [carried(TICK, 1)];
	for window in 0..4 {
		trade(&mut node, &mut members, &[(ADD, BTC, window, 1, 10.0)]);
	}
	assert_eq!(header(&mut node, BTC, TICK).starts, [order(0), order(1), order(2)]);
	members[0].sealed = Some(2);
	timer(&mut node, &mut members, 0);
	members[0].store.reset();

	trade(&mut node, &mut members, &[(ADD, BTC, 3, 2, 11.0)]);
	assert_eq!(header(&mut node, BTC, TICK).starts, [order(2)], "sealed starts must leave the list at load");
	assert!(members[0].store.window_reads().is_empty(), "trimming the list must read no row");

	let (id, key) = slot(&BTC, window_at(2));
	let key = (&WindowStateKey::new(KeyspaceFamily::Host, id, key)).into_group_state_key();
	members[0].store.inner.state_remove(from_ref(&key)).expect("the row is removed behind the engine");
	let late = trade_some(&mut node, &mut members, &[0], &[(ADD, BTC, 2, 2, 12.0)]);
	assert!(late.is_err(), "a listed window whose row is missing must fail the batch, never be skipped");
}

#[test]
fn a_never_sealing_carry_member_folds_windows_past_its_immutable_span_and_drops_rows_below_them() {
	// Without this a carry view with no seal keeps a plain row per window for ever.
	let mut node = Counted::default();
	let mut members = [never_sealing(TICK, millis(2 * WINDOW))];
	for window in 0..6 {
		let old = OLD_NEVER_SEALING[window as usize];
		pinned_trade(&mut node, &mut members, &[(ADD, BTC, window, 1, 10.0 + window as f64)], "open", &[old]);
	}
	let rows: Vec<u64> = (0..6).filter(|window| stored(&mut members[0].store, BTC, *window).is_some()).collect();
	assert_eq!(rows, [3, 4], "only the unfolded older windows may keep a plain row");
	let header = header(&mut node, BTC, TICK);
	assert_eq!((header.immutable_up_to, header.immutable_carry), (Some(order(2)), Some(12.0)));
	assert_eq!(header.starts, [order(3), order(4)]);
	assert_eq!(header.high_water, Some(order(5)));

	members[0].store.reset();
	let dropped = pinned_trade(
		&mut node,
		&mut members,
		&[(ADD, BTC, 1, 2, 99.0)],
		"row below the fold",
		&[OLD_NEVER_SEALING[6]],
	);
	assert!(dropped[0].is_empty(), "a row at or below the folded windows must be dropped");
	assert!(members[0].store.sets.is_empty(), "a dropped row must write nothing");
	pinned_trade(
		&mut node,
		&mut members,
		&[(ADD, BTC, 3, 2, 1.0)],
		"late row above the fold",
		&[OLD_NEVER_SEALING[7]],
	);
}

#[test]
fn a_late_row_into_a_window_folded_in_the_same_batch_folds_the_carry_that_batch_gave_it() {
	// Without the carries of the walk, the fold takes the carry stored before the batch and every later window
	// inherits it.
	let mut node = Counted::default();
	let mut members = [never_sealing(TICK, millis(2 * WINDOW))];
	for window in 0..6 {
		trade(&mut node, &mut members, &[(ADD, BTC, window, 1, 10.0 + window as f64)]);
	}
	let before = header(&mut node, BTC, TICK);
	assert_eq!(
		(before.immutable_up_to, before.starts.first().copied()),
		(Some(order(2)), Some(order(3))),
		"the fixture must leave window 3 as the oldest unfolded one, or the batch below folds nothing new"
	);

	trade(&mut node, &mut members, &[(ADD, BTC, 3, 2, 77.0), (ADD, BTC, 6, 1, 16.0)]);

	let header = header(&mut node, BTC, TICK);
	assert_eq!(header.immutable_up_to, Some(order(3)), "the new high water must push window 3 past the span");
	assert_eq!(
		header.immutable_carry,
		Some(77.0),
		"the folded carry must be the close the late row of this batch gave window 3"
	);
	assert_eq!(header.starts, [order(4), order(5)]);
}

#[test]
fn the_forget_pass_decodes_a_carry_slot_and_keeps_its_row_number() {
	// Without this a sealed carry window fails to decode in the forget pass, or loses the row it published.
	let mut node = Counted::default();
	let mut members = [carried(TICK, 1)];
	let mut home = CarryHome::default();
	let (id, key) = slot(&BTC, window_at(0));
	let address = WindowStateKey::new(KeyspaceFamily::Host, id, key);
	let key = (&address).into_group_state_key();
	let row = fold_one(&mut node, &mut members, &[(ADD, BTC, 0, 1, 10.0)])[0].0;
	fold_one(&mut node, &mut members, &[(ADD, BTC, 1, 1, 20.0)]);
	let store = &mut members[0].store;
	let stored = store.inner.state_get(from_ref(&key)).expect("the store reads").pop().flatten().expect("the row");

	home.forget(store, KeyspaceFamily::Host, &[(key.clone(), stored)]).expect("the carry slot decodes");
	assert!(store.inner.state_get(from_ref(&key)).expect("the store reads")[0].is_none());
	assert_eq!(
		store.get_row_numbers_for_groups(&[id]).expect("the mapping reads"),
		[Some(RowNumber(row))],
		"a forgotten carry window must keep the row it published"
	);
}

#[test]
fn the_plain_home_refuses_a_carry_stage() {
	// Without this a carry stage on the plain home folds with no chain, so every window starts with no carry.
	let mut engine = staged();
	let mut store = Counted::default();
	let windows = route(&[(ADD, BTC, 0, 1, 10.0)]);
	let refused = engine
		.apply_with(&mut store, &windows, slot, &CarryFold::new(Acc::default, build, forward))
		.err()
		.expect("a carry stage on the plain home must be refused");
	assert!(
		format!("{refused:?}").contains("a carry stage needs the cell home"),
		"the refusal must name the cell home: {refused:?}"
	);
}

mod fold;
mod random;
mod rows;
mod seal;
