// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::{BTreeSet, HashMap},
	mem::replace,
};

use reifydb_codec::{
	key::encoded::EncodedKey,
	row::{
		bytes::EncodedBytes,
		operator::state::{OperatorState, decode},
		pod::EncodedPodRow,
		shape::RowShape,
	},
};
use reifydb_flow::txn::{Find, Resolve};
use reifydb_flow_window::{
	driver::store::WindowStore,
	state::{forget_pass::dequeue, forget_pass_outcome::ForgetPassOutcome, seal::rule::SEAL_GATE_STEP},
	timer::Timer,
};
use reifydb_model::{
	common::{CommitVersion, SourceVersion},
	interface::{
		catalog::{
			config::ConfigKey, dictionary::Dictionary, flow::OperatorId, id::object::ViewId,
			storage::StorageId,
		},
		change::BatchPlace,
	},
	internal_err,
	key::operator::{
		keyspace::{due::CustomManagedDue, join::JoinRowMappingKey},
		state::{GroupStateKey, KeyspaceId, group::GroupId, group_key::GroupStateRange},
	},
	state::{operator_queue::DueOperatorQueue, timer::TimerKind},
};
use reifydb_value::{
	error::ValueError,
	value::{
		Value,
		datetime::DateTime,
		dictionary::{DictionaryEntryId, DictionaryId},
		duration::Duration,
		partition::Partition,
		row_number::RowNumber,
		value_type::ValueType,
	},
};

use crate::{
	engine::{cell_scans::CellScans, forget_scans::ForgetScans},
	operator::state::due::{managed_due_key, managed_latest_key},
	timer::{extension::TimerExtension, wheel::TimerWheel},
	transaction::{FlowTransaction, LookupAt, join_forget::JoinDueEntry, state::StateExtension},
};

mod context;
mod store;

const NANOS_PER_SECOND: i64 = 1_000_000_000;

const FORGET_PASS_STEP: i64 = NANOS_PER_SECOND / 10;

pub trait HostContext: WindowStore + Resolve {
	fn version(&self) -> CommitVersion;

	fn snapshot_version(&self) -> CommitVersion {
		self.version()
	}

	fn position(&self) -> CommitVersion {
		self.version()
	}

	fn now(&self) -> DateTime;

	fn disarm_timer_by_key(&mut self, kind: TimerKind, key: &EncodedKey) -> Result<(), ValueError>;

	fn join_forget_arm(&mut self, side: u8, rows: &[(GroupId, RowNumber, DateTime)]) -> Result<(), ValueError>;

	fn join_forget_clear(
		&mut self,
		side: u8,
		rows: &[(GroupId, RowNumber)],
	) -> Result<Vec<Option<DateTime>>, ValueError>;

	fn join_forget_free(&mut self, entries: &[JoinDueEntry]) -> Result<(), ValueError>;

	fn join_forget_min(&mut self) -> Result<Option<DateTime>, ValueError>;

	fn join_due_pop(&mut self, at: DateTime, budget: usize) -> Result<Vec<JoinDueEntry>, ValueError>;

	fn config_uint64(&self, key: ConfigKey) -> u64;

	fn row_shape_cache(&mut self) -> &mut HashMap<EncodedKey, RowShape>;

	fn state_range(&mut self, range: GroupStateRange) -> Result<Vec<(GroupStateKey, EncodedPodRow)>, ValueError>;

	fn state_range_limited(
		&mut self,
		range: GroupStateRange,
		limit: Option<usize>,
	) -> Result<Vec<(GroupStateKey, EncodedPodRow)>, ValueError>;

	fn state_range_limited_visit(
		&mut self,
		range: GroupStateRange,
		limit: Option<usize>,
		visit: &mut dyn FnMut(GroupStateKey, EncodedPodRow) -> Result<(), ValueError>,
	) -> Result<(), ValueError> {
		for (key, row) in self.state_range_limited(range, limit)? {
			visit(key, row)?;
		}
		Ok(())
	}

	fn forget_group_identities(
		&mut self,
		groups: &[GroupId],
		limit: usize,
	) -> Result<Vec<ForgetPassOutcome>, ValueError>;

	fn get_join_row_numbers(&mut self, keys: &[JoinRowMappingKey]) -> Result<Vec<Option<RowNumber>>, ValueError>;

	fn get_or_create_join_row_numbers(
		&mut self,
		keys: &[JoinRowMappingKey],
	) -> Result<Vec<(RowNumber, bool)>, ValueError>;

	fn remove_join_row_numbers(&mut self, keys: &[JoinRowMappingKey]) -> Result<(), ValueError>;

	fn remove_join_row_numbers_for_left(&mut self, tag: u8, left: u64) -> Result<(), ValueError>;

	fn dictionary_id_type(&mut self, dictionary: DictionaryId) -> Option<ValueType>;

	fn dictionary_find(
		&mut self,
		dictionary: DictionaryId,
		values: &[Value],
	) -> Result<Vec<Option<DictionaryEntryId>>, ValueError>;

	fn dictionary_get(
		&mut self,
		dictionary: DictionaryId,
		ids: &[DictionaryEntryId],
	) -> Result<Vec<Option<Value>>, ValueError>;

	fn dictionary_intern(
		&mut self,
		dictionary: &Dictionary,
		values: &[Value],
	) -> Result<Vec<DictionaryEntryId>, ValueError>;

	fn lookup_read(
		&mut self,
		storage: StorageId,
		version: CommitVersion,
		partitions: &[Partition],
	) -> Result<Vec<Option<(RowNumber, EncodedBytes)>>, ValueError>;

	fn lookup_view_read(&self, view: ViewId, source: SourceVersion) -> LookupAt;

	fn lookup_read_at(
		&mut self,
		storage: StorageId,
		at: LookupAt,
		partitions: &[Partition],
	) -> Result<Vec<Option<(RowNumber, EncodedBytes)>>, ValueError> {
		match at {
			LookupAt::Commit(version) => self.lookup_read(storage, version, partitions),
			LookupAt::Layered {
				..
			} => panic!("lookup at {at:?} reads inside a layered commit, which this host cannot read"),
		}
	}

	fn lookup_floor(&self) -> Option<CommitVersion>;

	fn state_target(&mut self, operator: OperatorId) -> Result<(), ValueError>;
}

pub struct TxnHostContext<'a, T: FlowTransaction> {
	txn: &'a mut T,
	operator: OperatorId,
	target: OperatorId,
	members: Vec<OperatorId>,
	batch_time: DateTime,
	batch_place: BatchPlace,
	forget: Option<Duration>,
	scans: Option<&'a mut ForgetScans>,
	cell_scans: Option<&'a mut CellScans>,
	#[cfg(test)]
	pub dictionary_resolves: usize,
}

impl<'a, T: FlowTransaction> TxnHostContext<'a, T> {
	pub fn new(txn: &'a mut T, operator: OperatorId) -> Self {
		Self::with_forget(txn, operator, None)
	}

	pub fn with_forget(txn: &'a mut T, operator: OperatorId, forget: Option<Duration>) -> Self {
		let batch_time = txn.batch_time();
		Self {
			txn,
			operator,
			target: operator,
			members: Vec::new(),
			batch_time,
			batch_place: BatchPlace::default(),
			forget,
			scans: None,
			cell_scans: None,
			#[cfg(test)]
			dictionary_resolves: 0,
		}
	}

	pub fn with_scans(mut self, scans: &'a mut ForgetScans) -> Self {
		self.scans = Some(scans);
		self
	}

	pub fn with_batch_place(mut self, place: BatchPlace) -> Self {
		self.batch_place = place;
		self
	}

	pub fn with_cell_scans(mut self, scans: &'a mut CellScans) -> Self {
		self.cell_scans = Some(scans);
		self
	}

	pub fn with_member_states(mut self, members: Vec<OperatorId>) -> Self {
		self.members = members;
		self
	}

	fn timer_operator(&self) -> Result<OperatorId, ValueError> {
		if self.target != self.operator {
			return internal_err!(
				"operator {} refused a timer call for member state {}: timers live under the node id",
				self.operator,
				self.target
			);
		}
		Ok(self.operator)
	}

	fn arm_forget_passes(&mut self, groups: &BTreeSet<GroupId>) -> Result<(), ValueError> {
		let target = replace(&mut self.target, self.operator);
		let armed = self.arm_node_forget_passes(groups);
		self.target = target;
		if let Some(scans) = self.scans.as_deref_mut() {
			scans.cancel(self.operator, groups);
		}
		armed
	}

	fn arm_node_forget_passes(&mut self, groups: &BTreeSet<GroupId>) -> Result<(), ValueError> {
		if groups.is_empty() {
			return Ok(());
		}
		let Some(forget) = self.forget else {
			return internal_err!("operator {} wrote managed state but has no forget", self.operator);
		};
		let latest_keys: Vec<GroupStateKey> = groups.iter().map(|group| managed_latest_key(*group)).collect();
		let stored = self.txn.state_get(self.target, &latest_keys)?;
		let fresh = forget_pass_due(self.batch_time, forget);
		let mut left = BTreeSet::new();
		let mut lowest: Option<DateTime> = None;
		let mut removes = Vec::new();
		let mut arms = Vec::with_capacity(groups.len());
		let mut sets = Vec::with_capacity(groups.len());
		for ((group, latest), stored) in groups.iter().zip(latest_keys).zip(stored) {
			let previous = stored.map(|payload| decode::<DateTime>(&payload)).transpose()?;
			let due = previous.map_or(fresh, |previous| previous.max(fresh));
			if let Some(previous) = previous.filter(|previous| *previous != due) {
				removes.push(managed_due_key(previous, *group));
				left.insert(previous);
			}
			arms.push((managed_due_key(due, *group), EncodedPodRow::new(&[])));
			sets.push((latest, due.encode_state()?));
			lowest = Some(lowest.map_or(due, |seen| seen.min(due)));
		}
		DueOperatorQueue::<CustomManagedDue>::remove(self, &removes)?;
		DueOperatorQueue::<CustomManagedDue>::arm(self, arms)?;
		self.txn.state_set(self.target, sets)?;
		dequeue(self, &groups.iter().copied().collect::<Vec<_>>())?;
		let Some(lowest) = lowest else {
			return Ok(());
		};
		let key = EncodedKey::new(Vec::new());
		let due = match TimerWheel::armed(self.operator, self.txn, TimerKind::ForgetPass, &key)? {
			Some(armed) if left.contains(&armed) => {
				let standing =
					DueOperatorQueue::<CustomManagedDue>::earliest_from(self, &armed.to_order())?;
				standing.map_or(lowest, |key| DateTime::from_order(key.threshold.0).min(lowest))
			}
			Some(armed) => armed.min(lowest),
			None => lowest,
		};
		self.txn.arm_timer(
			self.operator,
			&Timer {
				due,
				kind: TimerKind::ForgetPass,
				key,
			},
		)
	}
}

fn managed_group(key: &GroupStateKey) -> Option<GroupId> {
	if key.keyspace() != Some(KeyspaceId::CUSTOM_MANAGED) {
		return None;
	}
	key.group().filter(|group| !group.is_root())
}

fn forget_pass_due(batch_time: DateTime, forget: Duration) -> DateTime {
	let free = batch_time.saturating_add(forget).saturating_add(SEAL_GATE_STEP);
	let nanos = free.to_nanos();
	let ceil = nanos.div_euclid(FORGET_PASS_STEP) + i64::from(nanos.rem_euclid(FORGET_PASS_STEP) != 0);
	DateTime::from_nanos(ceil.saturating_mul(FORGET_PASS_STEP))
}

pub(crate) struct HostFind<'a>(pub(crate) &'a mut dyn HostContext);

impl Resolve for HostFind<'_> {
	fn dictionary(&mut self, id: DictionaryId) -> Result<Option<Dictionary>, ValueError> {
		self.0.dictionary(id)
	}

	fn resolve(
		&mut self,
		dictionary: &Dictionary,
		ids: &[DictionaryEntryId],
	) -> Result<Vec<Option<Value>>, ValueError> {
		self.0.resolve(dictionary, ids)
	}
}

impl Find for HostFind<'_> {
	fn find(
		&mut self,
		dictionary: &Dictionary,
		values: &[Value],
	) -> Result<Vec<Option<DictionaryEntryId>>, ValueError> {
		self.0.dictionary_find(dictionary.id, values)
	}
}
