// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::HashMap, ops::Bound};

use reifydb_codec::{key::encoded::EncodedKey, row::pod::EncodedPodRow};
use reifydb_model::{
	key::operator::{
		keyspace::operator_queue::{OPERATOR_QUEUES, operator_queue_slot},
		state::{
			GroupStateKey, KeyspaceId, OperatorStateKey, group::GroupId, group_key::GroupStateRange,
			mask::KeyspaceMask,
		},
	},
	state::{
		batch::StateBatch,
		operator_queue::{OperatorQueueAccess, OperatorQueueEntry},
		per_key,
		timer::{GroupSweep, ScannedCell, StateStore, TimerKind, TimerStore, sweep_order},
	},
};
use reifydb_store_operator::operator_queue::map::OperatorQueue;
use reifydb_value::{
	count::Count,
	error::ValueError,
	value::{datetime::DateTime, row_number::RowNumber},
};

use crate::{
	engine::cell_scans::queued_pair,
	operator::state::{
		cell_close::{cell_keyspaces, scanned_cells},
		forget_pass::IdentityForgetPass,
		forget_pass_outcome::ForgetPassOutcome,
	},
	timer::Timer,
};

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum RecordedTimer {
	Armed(Timer),
	Disarmed(Timer),
}

impl RecordedTimer {
	pub(crate) fn armed(due: DateTime, kind: TimerKind, key: EncodedKey) -> Self {
		RecordedTimer::Armed(Timer {
			due,
			kind,
			key,
		})
	}

	pub(crate) fn disarmed(due: DateTime, kind: TimerKind, key: EncodedKey) -> Self {
		RecordedTimer::Disarmed(Timer {
			due,
			kind,
			key,
		})
	}
}

#[derive(Default)]
pub(crate) struct MockStore {
	data: HashMap<Vec<u8>, EncodedPodRow>,
	groups: HashMap<Vec<u8>, GroupId>,
	rows: HashMap<(GroupId, Vec<u8>), u64>,
	next_row: u64,
	timers: Option<Vec<RecordedTimer>>,
	cell_closes: Vec<DateTime>,
	flow_watermark: Option<DateTime>,
	batch_time: Option<DateTime>,
	rows_visited: usize,
	range_reads: usize,
	identity_sweeps: bool,
	identity_scans: usize,
	forgotten_at_flush: Vec<GroupId>,
	queues: HashMap<KeyspaceId, OperatorQueue>,
}

impl MockStore {
	pub(crate) fn recording_timers() -> Self {
		Self {
			timers: Some(Vec::new()),
			..Self::default()
		}
	}

	pub(crate) fn serving_identity_sweeps() -> Self {
		Self {
			identity_sweeps: true,
			..Self::default()
		}
	}

	pub(crate) fn identity_scans(&self) -> usize {
		self.identity_scans
	}

	pub(crate) fn set_batch_time(&mut self, at: DateTime) {
		self.batch_time = Some(at);
	}

	pub(crate) fn with_flow_watermark(mut self, flow_watermark: DateTime) -> Self {
		self.flow_watermark = Some(flow_watermark);
		self
	}

	pub(crate) fn timers(&self) -> &[RecordedTimer] {
		self.timers.as_deref().unwrap_or_default()
	}

	fn record_timer(&mut self, recorded: RecordedTimer) -> Result<(), ValueError> {
		let Some(timers) = self.timers.as_mut() else {
			unreachable!("the window engine never touches timers; only the shell above it does")
		};
		timers.push(recorded);
		Ok(())
	}

	fn keyspace_count(&self, keyspace: KeyspaceId) -> usize {
		self.data
			.keys()
			.filter(|k| OperatorStateKey::decode_inner(k).is_some_and(|(_, found, _)| found == keyspace))
			.count()
	}

	pub(crate) fn pane_count(&mut self) -> usize {
		self.keyspace_count(KeyspaceId::ROLLING_PANE)
	}

	pub(crate) fn contains_row_mapping(&self, group: GroupId) -> bool {
		self.rows.contains_key(&(group, Vec::new()))
	}

	pub(crate) fn rows_visited(&self) -> usize {
		self.rows_visited
	}

	pub(crate) fn range_reads(&self) -> usize {
		self.range_reads
	}

	pub(crate) fn forgotten_at_flush(&self) -> &[GroupId] {
		&self.forgotten_at_flush
	}
}

impl IdentityForgetPass for MockStore {
	fn forget_identities(
		&mut self,
		groups: &[GroupId],
		limit: usize,
	) -> Result<Vec<ForgetPassOutcome>, ValueError> {
		let mut left = limit;
		let mut outcomes = Vec::with_capacity(groups.len());
		for group in groups {
			self.identity_scans += 1;
			let outcome = self.forget_one(*group, left);
			left = left.saturating_sub(outcome.removed.as_u64() as usize);
			outcomes.push(outcome);
		}
		Ok(outcomes)
	}

	fn forget_at_flush(&mut self, groups: &[GroupId]) -> Result<(), ValueError> {
		self.forgotten_at_flush.extend_from_slice(groups);
		Ok(())
	}

	fn group_sweep_identity(&mut self, groups: &[GroupId], limit: usize) -> Result<Option<GroupSweep>, ValueError> {
		if !self.identity_sweeps {
			return Ok(None);
		}
		let whole =
			KeyspaceMask::of((KeyspaceId::HIGHEST_DATA + 1..=KeyspaceId::NODE_COUNTER.0).map(KeyspaceId));
		per_key::group_sweep(self, groups, limit, whole).map(Some)
	}
}

impl MockStore {
	fn forget_one(&mut self, group: GroupId, limit: usize) -> ForgetPassOutcome {
		let rows: Vec<Vec<u8>> =
			self.rows.keys().filter(|(owner, _)| *owner == group).map(|(_, key)| key.clone()).collect();
		let keys: Vec<Vec<u8>> = self
			.data
			.keys()
			.filter(|key| {
				OperatorStateKey::decode_inner(key)
					.is_some_and(|(owner, keyspace, _)| owner == group && keyspace.is_identity())
			})
			.cloned()
			.collect();
		let total = rows.len() + keys.len();
		let mut removed = 0usize;
		for key in rows.into_iter().take(limit) {
			self.rows.remove(&(group, key));
			removed += 1;
		}
		for key in keys.into_iter().take(limit.saturating_sub(removed)) {
			self.data.remove(&key);
			removed += 1;
		}
		let more = removed < total;
		if !more {
			self.groups.retain(|_, owner| *owner != group);
		}
		ForgetPassOutcome {
			removed: Count::new(removed as u64),
			more,
		}
	}
}

impl TimerStore for MockStore {
	fn arm_timer(&mut self, due: DateTime, kind: TimerKind, key: &EncodedKey) -> Result<(), ValueError> {
		if self.timers.is_none() && kind == TimerKind::CellClose {
			self.cell_closes.push(due);
			return Ok(());
		}
		self.record_timer(RecordedTimer::armed(due, kind, key.clone()))
	}

	fn disarm_timer(&mut self, due: DateTime, kind: TimerKind, key: &EncodedKey) -> Result<(), ValueError> {
		self.record_timer(RecordedTimer::disarmed(due, kind, key.clone()))
	}

	fn flow_watermark(&mut self) -> Result<Option<DateTime>, ValueError> {
		Ok(self.flow_watermark)
	}
}

impl MockStore {
	fn row_number_for(&mut self, group: GroupId, key: &EncodedKey) -> (RowNumber, bool) {
		let slot = (group, key.as_bytes().to_vec());
		if let Some(rn) = self.rows.get(&slot) {
			return (RowNumber(*rn), false);
		}
		self.next_row += 1;
		self.rows.insert(slot, self.next_row);
		(RowNumber(self.next_row), true)
	}
}

impl MockStore {
	fn queue(&mut self, queue: KeyspaceId) -> &mut OperatorQueue {
		self.queues.entry(queue).or_insert_with(|| {
			OperatorQueue::new(&OPERATOR_QUEUES[operator_queue_slot(queue).expect("an operator queue id")])
		})
	}
}

impl OperatorQueueAccess for MockStore {
	fn operator_queue_push(&mut self, queue: KeyspaceId, rows: Vec<OperatorQueueEntry>) -> Result<(), ValueError> {
		for (key, row) in rows {
			self.queue(queue).push(key.as_slice(), row);
		}
		Ok(())
	}

	fn operator_queue_pop(
		&mut self,
		queue: KeyspaceId,
		from: Bound<&[u8]>,
		through: &[u8],
		limit: usize,
	) -> Result<Vec<OperatorQueueEntry>, ValueError> {
		Ok(self.queue(queue).pop_through(from, through, limit))
	}

	fn operator_queue_first(
		&mut self,
		queue: KeyspaceId,
		from: Bound<&[u8]>,
	) -> Result<Option<OperatorQueueEntry>, ValueError> {
		Ok(self.queue(queue).peek(from, 1).pop())
	}

	fn operator_queue_peek(
		&mut self,
		queue: KeyspaceId,
		from: Bound<&[u8]>,
		limit: usize,
	) -> Result<Vec<OperatorQueueEntry>, ValueError> {
		Ok(self.queue(queue).peek(from, limit))
	}

	fn operator_queue_remove(&mut self, queue: KeyspaceId, keys: &[EncodedKey]) -> Result<(), ValueError> {
		for key in keys {
			self.queue(queue).remove(key.as_slice());
		}
		Ok(())
	}
}

impl StateStore for MockStore {
	fn state_get(&mut self, keys: &[GroupStateKey]) -> Result<Vec<Option<EncodedPodRow>>, ValueError> {
		Ok(keys.iter().map(|key| self.data.get(key.as_slice()).cloned()).collect())
	}
	fn state_last(&mut self, range: GroupStateRange) -> Result<Option<(GroupStateKey, EncodedPodRow)>, ValueError> {
		self.range_reads += 1;
		let range = inner_bytes(range);
		let last = self
			.data
			.iter()
			.filter(|(k, _)| {
				let after_start = match &range.start {
					Bound::Included(s) => k.as_slice() >= s.as_bytes(),
					Bound::Excluded(s) => k.as_slice() > s.as_bytes(),
					Bound::Unbounded => true,
				};
				let before_end = match &range.end {
					Bound::Included(e) => k.as_slice() <= e.as_bytes(),
					Bound::Excluded(e) => k.as_slice() < e.as_bytes(),
					Bound::Unbounded => true,
				};
				after_start && before_end
			})
			.max_by(|a, b| a.0.cmp(b.0))
			.map(|(k, v)| (k.clone(), v.clone()));
		Ok(last.map(|(k, v)| {
			self.rows_visited += 1;
			(
				GroupStateKey::from_framed(EncodedKey::new(k))
					.expect("fake store holds an unframed state key"),
				v,
			)
		}))
	}
	fn state_page_inner(
		&mut self,
		range: GroupStateRange,
		limit: Option<usize>,
	) -> Result<Vec<(GroupStateKey, EncodedPodRow)>, ValueError> {
		self.range_reads += 1;
		let range = inner_bytes(range);
		let after_start = |k: &[u8]| match &range.start {
			Bound::Included(s) => k >= s.as_bytes(),
			Bound::Excluded(s) => k > s.as_bytes(),
			Bound::Unbounded => true,
		};
		let before_end = |k: &[u8]| match &range.end {
			Bound::Included(e) => k <= e.as_bytes(),
			Bound::Excluded(e) => k < e.as_bytes(),
			Bound::Unbounded => true,
		};
		let mut matched: Vec<(Vec<u8>, EncodedPodRow)> = self
			.data
			.iter()
			.filter(|(k, _)| after_start(k) && before_end(k))
			.map(|(k, v)| (k.clone(), v.clone()))
			.collect();
		matched.sort_by(|a, b| a.0.cmp(&b.0));
		if let Some(limit) = limit {
			matched.truncate(limit);
		}
		Ok(matched
			.into_iter()
			.map(|(k, b)| {
				let k = GroupStateKey::from_framed(EncodedKey::new(k))
					.expect("fake store holds an unframed state key");
				self.rows_visited += 1;
				(k, b)
			})
			.collect())
	}
	fn get_or_create_row_numbers(
		&mut self,
		group: GroupId,
		keys: &[EncodedKey],
	) -> Result<Vec<(RowNumber, bool)>, ValueError> {
		Ok(keys.iter().map(|key| self.row_number_for(group, key)).collect())
	}
	fn get_or_create_row_numbers_for_groups(
		&mut self,
		groups: &[GroupId],
	) -> Result<Vec<(RowNumber, bool)>, ValueError> {
		Ok(groups.iter().map(|group| self.row_number_for(*group, &EncodedKey::new(Vec::new()))).collect())
	}

	fn mint_row_numbers(&mut self, count: usize) -> Result<RowNumber, ValueError> {
		let first = self.next_row + 1;
		self.next_row += count as u64;
		Ok(RowNumber(first))
	}

	fn get_row_numbers_for_groups(&mut self, groups: &[GroupId]) -> Result<Vec<Option<RowNumber>>, ValueError> {
		Ok(groups.iter().map(|group| self.rows.get(&(*group, Vec::new())).map(|rn| RowNumber(*rn))).collect())
	}

	fn set_row_numbers_for_groups(&mut self, rows: &[(GroupId, RowNumber)]) -> Result<(), ValueError> {
		for (group, row) in rows {
			self.rows.insert((*group, Vec::new()), row.0);
		}
		Ok(())
	}
	fn get_row_numbers(
		&mut self,
		group: GroupId,
		keys: &[EncodedKey],
	) -> Result<Vec<Option<RowNumber>>, ValueError> {
		Ok(keys.iter()
			.map(|key| self.rows.get(&(group, key.as_bytes().to_vec())).map(|rn| RowNumber(*rn)))
			.collect())
	}

	fn state_remove(&mut self, keys: &[GroupStateKey]) -> Result<(), ValueError> {
		for key in keys {
			self.data.remove(key.as_slice());
		}
		Ok(())
	}

	fn state_batch(&mut self, keys: Vec<GroupStateKey>) -> Result<StateBatch, ValueError> {
		per_key::read_batch(self, keys)
	}

	fn state_write_batch(&mut self, batch: StateBatch) -> Result<(), ValueError> {
		per_key::write_batch(self, batch)
	}

	fn state_set(&mut self, rows: Vec<(GroupStateKey, EncodedPodRow)>) -> Result<(), ValueError> {
		for (key, payload) in rows {
			self.data.insert(key.as_slice().to_vec(), payload);
		}
		Ok(())
	}

	fn group_sweep(
		&mut self,
		groups: &[GroupId],
		limit: usize,
		keyspaces: KeyspaceMask,
	) -> Result<GroupSweep, ValueError> {
		per_key::group_sweep(self, groups, limit, keyspaces)
	}

	fn take_scanned_cells(&mut self) -> Result<Vec<ScannedCell>, ValueError> {
		let groups = self
			.operator_queue_peek(KeyspaceId::OPERATOR_QUEUE_CELL_CLOSE, Bound::Unbounded, usize::MAX)?
			.iter()
			.map(|(key, _)| queued_pair(key))
			.collect::<Result<Vec<GroupId>, ValueError>>()?;
		let rows = self.group_sweep(&sweep_order(&groups), usize::MAX, cell_keyspaces())?.rows;
		Ok(scanned_cells(&groups, rows))
	}

	fn remove_row_number(&mut self, group: GroupId, keys: &[EncodedKey]) -> Result<(), ValueError> {
		for key in keys {
			self.rows.remove(&(group, key.as_bytes().to_vec()));
		}
		Ok(())
	}

	fn remove_row_number_for_group(&mut self, groups: &[GroupId]) -> Result<(), ValueError> {
		for group in groups {
			self.rows.remove(&(*group, Vec::new()));
		}
		Ok(())
	}

	fn batch_time(&self) -> DateTime {
		self.batch_time.unwrap_or(DateTime::EPOCH)
	}
}

use reifydb_codec::key::encoded::EncodedKeyRange;
use reifydb_core::interface::store::{MultiVersionRow, WalkStep};
use reifydb_model::{
	interface::catalog::flow::OperatorId,
	key::{
		any::TaggedKey,
		operator::state::range::{inner_range, unmanaged_key},
	},
};
use reifydb_transaction::multi::RangeScope;

use crate::transaction::FlowTransaction;

pub fn whole_keyspace(group: GroupId, keyspace: KeyspaceId) -> GroupStateRange {
	GroupStateRange::Keyspace {
		group,
		keyspace,
		start: Bound::Unbounded,
		end: Bound::Unbounded,
	}
}

pub fn inner_bytes(range: GroupStateRange) -> EncodedKeyRange {
	inner_range(&range.for_operator(OperatorId(0))).expect("a group state range addresses operator state").1
}

pub fn scan_operator(txn: &mut impl FlowTransaction, operator: OperatorId) -> Vec<MultiVersionRow<TaggedKey>> {
	txn.range(OperatorStateKey::node_range(operator), RangeScope::All, WalkStep::of(1024))
		.collect::<Result<Vec<_>, ValueError>>()
		.unwrap()
}

pub fn test_row() -> EncodedPodRow {
	EncodedPodRow::new(&[1, 2, 3, 4, 5])
}

pub fn test_key(suffix: &str) -> GroupStateKey {
	unmanaged_key(format!("test_{}", suffix).as_bytes())
		.expect("a fixture name must fit the keyspace's id width")
		.into()
}

pub fn assert_row_eq(actual: &EncodedPodRow, expected: &EncodedPodRow) {
	assert_eq!(actual, expected, "Rows do not match");
}
