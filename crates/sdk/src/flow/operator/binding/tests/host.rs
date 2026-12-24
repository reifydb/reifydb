// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::{BTreeMap, HashMap},
	fmt::Debug,
	num::NonZeroUsize,
	ops::Bound,
};

use reifydb_codec::{key::encoded::EncodedKey, row::pod::EncodedPodRow};
use reifydb_flow_window::state::{
	cell_close::{CELL_SCAN_PAIRS, cell_keyspaces, scanned_cells},
	forget_pass_outcome::ForgetPassOutcome,
};
use reifydb_model::{
	interface::catalog::flow::OperatorId,
	key::operator::{
		keyspace::due::CellCloseKey,
		state::{
			GroupStateKey, KeyspaceId, OperatorStateKey, group::GroupId, group_key::GroupStateRange,
			mask::KeyspaceMask,
		},
	},
	state::{
		batch::StateBatch,
		operator_queue::OperatorQueueEntry,
		timer::{ScannedCell, StateStore, TimerKind, TimerMove, sweep_order},
		typed::SuffixBytes,
	},
};
use reifydb_testing::sdk::state_store::MemoryStateStore;
use reifydb_value::value::{
	Value,
	datetime::DateTime,
	dictionary::{DictionaryEntryId, DictionaryId},
	row_number::RowNumber,
};

use crate::{
	error::SdkError,
	flow::port::{EmitDiff, HostPort, RangePage},
};

const MOST_CALLS: usize = 5_000;

type Queue = BTreeMap<Vec<u8>, EncodedPodRow>;

pub(crate) type Armed = (DateTime, u8, Vec<u8>);

pub(crate) struct MemoryHost {
	target: OperatorId,
	stores: HashMap<OperatorId, MemoryStateStore>,
	queues: BTreeMap<(OperatorId, KeyspaceId), Queue>,
	dictionary: Vec<Value>,
	pub(crate) armed: Vec<Armed>,
	pub(crate) watermark: Option<DateTime>,
	pub(crate) emitted: Vec<EmitDiff>,
	pub(crate) calls: Vec<String>,
}

impl MemoryHost {
	pub(crate) fn new(node: OperatorId) -> Self {
		Self {
			target: node,
			stores: HashMap::new(),
			queues: BTreeMap::new(),
			dictionary: Vec::new(),
			armed: Vec::new(),
			watermark: None,
			emitted: Vec::new(),
			calls: Vec::new(),
		}
	}

	pub(crate) fn called(&self, method: &str) -> usize {
		self.calls.iter().filter(|call| call.split(' ').next() == Some(method)).count()
	}

	pub(crate) fn pop_due(&mut self, watermark: DateTime) -> Option<(DateTime, TimerKind, Vec<u8>)> {
		self.watermark = Some(watermark);
		let position = self.armed.iter().position(|(due, ..)| *due <= watermark)?;
		let (due, kind, key) = self.armed.remove(position);
		Some((due, TimerKind::from_u8(kind).unwrap(), key))
	}

	fn log(&mut self, method: &str, arguments: impl Debug) {
		assert!(
			self.calls.len() < MOST_CALLS,
			"the guest called the host {MOST_CALLS} times and does not stop"
		);
		self.calls.push(format!("{method} {arguments:?}"));
	}

	fn store(&mut self) -> &mut MemoryStateStore {
		self.stores.entry(self.target).or_default()
	}

	fn queue(&mut self, queue: KeyspaceId) -> &mut Queue {
		self.queues.entry((self.target, queue)).or_default()
	}

	fn queued(&mut self, queue: KeyspaceId, from: Bound<&[u8]>, limit: usize) -> Vec<OperatorQueueEntry> {
		self.queue(queue)
			.range::<[u8], _>((from, Bound::Unbounded))
			.take(limit)
			.map(|(key, row)| (EncodedKey::new(key), row.clone()))
			.collect()
	}
}

impl HostPort for MemoryHost {
	fn state_target(&mut self, operator: OperatorId) -> Result<(), SdkError> {
		self.log("state_target", operator);
		self.target = operator;
		Ok(())
	}

	fn state_get(&mut self, keys: &[GroupStateKey]) -> Result<Vec<Option<EncodedPodRow>>, SdkError> {
		self.log("state_get", keys);
		Ok(self.store().state_get(keys)?)
	}

	fn state_set(&mut self, rows: Vec<(GroupStateKey, EncodedPodRow)>) -> Result<(), SdkError> {
		self.log("state_set", &rows);
		Ok(self.store().state_set(rows)?)
	}

	fn state_remove(&mut self, keys: &[GroupStateKey]) -> Result<(), SdkError> {
		self.log("state_remove", keys);
		Ok(self.store().state_remove(keys)?)
	}

	fn state_batch(&mut self, keys: Vec<GroupStateKey>) -> Result<StateBatch, SdkError> {
		self.log("state_batch", &keys);
		Ok(self.store().state_batch(keys)?)
	}

	fn state_write_batch(&mut self, batch: StateBatch) -> Result<(), SdkError> {
		self.log("state_write_batch", &batch);
		Ok(self.store().state_write_batch(batch)?)
	}

	fn state_range(
		&mut self,
		group: GroupId,
		keyspace: KeyspaceId,
		start: Bound<&[u8]>,
		end: Bound<&[u8]>,
		page: NonZeroUsize,
	) -> Result<RangePage, SdkError> {
		self.log("state_range", (group, keyspace, start, end, page));
		let range = GroupStateRange::Keyspace {
			group,
			keyspace,
			start: start.map(<[u8]>::to_vec),
			end: end.map(<[u8]>::to_vec),
		};
		let rows = self.store().state_page(range, Some(page.get()))?;
		let resume = rows.last().filter(|_| rows.len() == page.get()).map(|(key, _)| {
			let (_, _, suffix) = OperatorStateKey::decode_inner(key.as_slice()).unwrap();
			Bound::Excluded(suffix.to_vec())
		});
		Ok(RangePage {
			rows,
			resume,
		})
	}

	fn state_last(
		&mut self,
		group: GroupId,
		keyspace: KeyspaceId,
		start: Bound<&[u8]>,
		end: Bound<&[u8]>,
	) -> Result<Option<(GroupStateKey, EncodedPodRow)>, SdkError> {
		self.log("state_last", (group, keyspace, start, end));
		Ok(self.store().state_last(GroupStateRange::Keyspace {
			group,
			keyspace,
			start: start.map(<[u8]>::to_vec),
			end: end.map(<[u8]>::to_vec),
		})?)
	}

	fn state_sweep(
		&mut self,
		groups: &[GroupId],
		limit: usize,
		keyspaces: KeyspaceMask,
	) -> Result<(Vec<(GroupStateKey, EncodedPodRow)>, bool), SdkError> {
		self.log("state_sweep", (groups, limit, keyspaces));
		let sweep = self.store().group_sweep(groups, limit, keyspaces)?;
		Ok((sweep.rows, sweep.complete))
	}

	fn take_scanned_cells(&mut self) -> Result<Vec<ScannedCell>, SdkError> {
		self.log("take_scanned_cells", ());
		let queued = self.queued(KeyspaceId::OPERATOR_QUEUE_CELL_CLOSE, Bound::Unbounded, CELL_SCAN_PAIRS);
		let group = |(key, _): &OperatorQueueEntry| {
			CellCloseKey::from_suffix_bytes(key.as_slice()).unwrap().group.0
		};
		let groups: Vec<GroupId> = queued.iter().map(group).collect();
		let swept = self.store().group_sweep(&sweep_order(&groups), usize::MAX, cell_keyspaces())?;
		Ok(scanned_cells(&groups, swept.rows))
	}

	fn get_or_create_row_numbers(
		&mut self,
		group: GroupId,
		keys: &[EncodedKey],
	) -> Result<Vec<(RowNumber, bool)>, SdkError> {
		self.log("get_or_create_row_numbers", (group, keys));
		Ok(self.store().get_or_create_row_numbers(group, keys)?)
	}

	fn get_or_create_row_numbers_for_groups(
		&mut self,
		groups: &[GroupId],
	) -> Result<Vec<(RowNumber, bool)>, SdkError> {
		self.log("get_or_create_row_numbers_for_groups", groups);
		Ok(self.store().get_or_create_row_numbers_for_groups(groups)?)
	}

	fn get_row_numbers(&mut self, group: GroupId, keys: &[EncodedKey]) -> Result<Vec<Option<RowNumber>>, SdkError> {
		self.log("get_row_numbers", (group, keys));
		Ok(self.store().get_row_numbers(group, keys)?)
	}

	fn remove_row_number(&mut self, group: GroupId, keys: &[EncodedKey]) -> Result<(), SdkError> {
		self.log("remove_row_number", (group, keys));
		Ok(self.store().remove_row_number(group, keys)?)
	}

	fn remove_row_number_for_group(&mut self, groups: &[GroupId]) -> Result<(), SdkError> {
		self.log("remove_row_number_for_group", groups);
		Ok(self.store().remove_row_number_for_group(groups)?)
	}

	fn mint_row_numbers(&mut self, count: usize) -> Result<RowNumber, SdkError> {
		self.log("mint_row_numbers", count);
		Ok(self.store().mint_row_numbers(count)?)
	}

	fn get_row_numbers_for_groups(&mut self, groups: &[GroupId]) -> Result<Vec<Option<RowNumber>>, SdkError> {
		self.log("get_row_numbers_for_groups", groups);
		Ok(self.store().get_row_numbers_for_groups(groups)?)
	}

	fn set_row_numbers_for_groups(&mut self, rows: &[(GroupId, RowNumber)]) -> Result<(), SdkError> {
		self.log("set_row_numbers_for_groups", rows);
		Ok(self.store().set_row_numbers_for_groups(rows)?)
	}

	fn arm_timer(&mut self, due: DateTime, kind: TimerKind, key: &EncodedKey) -> Result<(), SdkError> {
		self.log("arm_timer", (due, kind, key));
		if kind.is_unique() {
			self.armed.retain(|(_, armed, at)| (*armed, at.as_slice()) != (kind as u8, key.as_slice()));
		}
		self.armed.push((due, kind as u8, key.as_slice().to_vec()));
		self.armed.sort();
		self.armed.dedup();
		Ok(())
	}

	fn disarm_timer(&mut self, due: DateTime, kind: TimerKind, key: &EncodedKey) -> Result<(), SdkError> {
		self.log("disarm_timer", (due, kind, key));
		self.armed.retain(|armed| *armed != (due, kind as u8, key.as_slice().to_vec()));
		Ok(())
	}

	fn rearm_timers(&mut self, kind: TimerKind, moves: &[TimerMove]) -> Result<(), SdkError> {
		self.log("rearm_timers", (kind, moves));
		for timer in moves {
			if let Some(before) = timer.before {
				self.armed
					.retain(|armed| *armed != (before, kind as u8, timer.key.as_slice().to_vec()));
			}
			if let Some(after) = timer.after {
				self.armed.push((after, kind as u8, timer.key.as_slice().to_vec()));
			}
		}
		self.armed.sort();
		self.armed.dedup();
		Ok(())
	}

	fn flow_watermark(&mut self) -> Result<Option<DateTime>, SdkError> {
		self.log("flow_watermark", ());
		Ok(self.watermark)
	}

	fn dictionary_find(
		&mut self,
		dictionary: DictionaryId,
		values: &[Value],
	) -> Result<Vec<Option<DictionaryEntryId>>, SdkError> {
		self.log("dictionary_find", (dictionary, values));
		let entry = |value| self.dictionary.iter().position(|known| known == value);
		Ok(values.iter().map(|value| entry(value).map(|at| DictionaryEntryId::U32(at as u32))).collect())
	}

	fn dictionary_intern(
		&mut self,
		dictionary: DictionaryId,
		values: &[Value],
	) -> Result<Vec<DictionaryEntryId>, SdkError> {
		self.log("dictionary_intern", (dictionary, values));
		let mut ids = Vec::new();
		for value in values {
			let at = self.dictionary.iter().position(|known| known == value).unwrap_or_else(|| {
				self.dictionary.push(value.clone());
				self.dictionary.len() - 1
			});
			ids.push(DictionaryEntryId::U32(at as u32));
		}
		Ok(ids)
	}

	fn emit(&mut self, diff: EmitDiff) -> Result<(), SdkError> {
		self.log("emit", &diff);
		self.emitted.push(diff);
		Ok(())
	}

	fn forget_group_identities(
		&mut self,
		groups: &[GroupId],
		limit: usize,
	) -> Result<Vec<ForgetPassOutcome>, SdkError> {
		self.log("forget_group_identities", (groups, limit));
		Ok(vec![ForgetPassOutcome::NOTHING; groups.len()])
	}

	fn forget_groups_at_flush(&mut self, groups: &[GroupId]) -> Result<(), SdkError> {
		self.log("forget_groups_at_flush", groups);
		Ok(())
	}

	fn operator_queue_push(&mut self, queue: KeyspaceId, rows: Vec<OperatorQueueEntry>) -> Result<(), SdkError> {
		self.log("operator_queue_push", (queue, &rows));
		self.queue(queue).extend(rows.into_iter().map(|(key, row)| (key.as_slice().to_vec(), row)));
		Ok(())
	}

	fn operator_queue_pop(
		&mut self,
		queue: KeyspaceId,
		from: Bound<&[u8]>,
		through: &[u8],
		limit: usize,
	) -> Result<Vec<OperatorQueueEntry>, SdkError> {
		self.log("operator_queue_pop", (queue, from, through, limit));
		let due = |key: &[u8]| &key[..through.len().min(key.len())] <= through;
		let mut popped = self.queued(queue, from, usize::MAX);
		popped.retain(|(key, _)| due(key.as_slice()));
		popped.truncate(limit);
		for (key, _) in &popped {
			self.queue(queue).remove(key.as_slice());
		}
		Ok(popped)
	}

	fn operator_queue_first(
		&mut self,
		queue: KeyspaceId,
		from: Bound<&[u8]>,
	) -> Result<Option<OperatorQueueEntry>, SdkError> {
		self.log("operator_queue_first", (queue, from));
		Ok(self.queued(queue, from, 1).pop())
	}

	fn operator_queue_peek(
		&mut self,
		queue: KeyspaceId,
		from: Bound<&[u8]>,
		limit: usize,
	) -> Result<Vec<OperatorQueueEntry>, SdkError> {
		self.log("operator_queue_peek", (queue, from, limit));
		Ok(self.queued(queue, from, limit))
	}

	fn operator_queue_remove(&mut self, queue: KeyspaceId, keys: &[EncodedKey]) -> Result<(), SdkError> {
		self.log("operator_queue_remove", (queue, keys));
		for key in keys {
			self.queue(queue).remove(key.as_slice());
		}
		Ok(())
	}
}
