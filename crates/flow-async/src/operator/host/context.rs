// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::{BTreeMap, HashMap},
	ops::Bound,
};

use reifydb_codec::{
	key::encoded::EncodedKey,
	row::{bytes::EncodedBytes, pod::EncodedPodRow, shape::RowShape},
};
use reifydb_flow::txn::{Intern, Resolve};
use reifydb_flow_window::state::forget_pass_outcome::ForgetPassOutcome;
use reifydb_model::{
	common::{CommitVersion, SourceVersion},
	interface::catalog::{
		config::{ConfigKey, GetConfig},
		dictionary::Dictionary,
		flow::OperatorId,
		id::object::ViewId,
		storage::StorageId,
	},
	internal_err,
	key::{
		operator::{
			keyspace::join::JoinRowMappingKey,
			state::{GroupStateKey, group::GroupId, group_key::GroupStateRange},
		},
		row::partitioned::StoragePartitionedRowKey,
	},
	state::timer::TimerKind,
};
use reifydb_transaction_api::multi::RangeScope;
use reifydb_value::{
	error::ValueError,
	value::{
		Value,
		datetime::DateTime,
		dictionary::{DictionaryEntryId, DictionaryId},
		partition::Partition,
		row_number::RowNumber,
		value_type::ValueType,
	},
};

use crate::{
	operator::host::{
		HostContext, TxnHostContext,
		store::{framed_state_key, range_site},
	},
	timer::extension::TimerExtension,
	transaction::{
		FlowTransaction, LookupAt,
		dictionary::DictionaryExtension,
		forget_pass::ForgetPassExtension,
		join_forget::{JoinDueEntry, JoinRowForgetExtension},
		row_number::RowNumberExtension,
		state::{StateExtension, StateRange},
	},
};

impl<T: FlowTransaction + Intern> HostContext for TxnHostContext<'_, T> {
	fn version(&self) -> CommitVersion {
		self.txn.version()
	}

	fn snapshot_version(&self) -> CommitVersion {
		self.txn.snapshot_version()
	}

	fn position(&self) -> CommitVersion {
		self.txn.position()
	}

	fn now(&self) -> DateTime {
		self.txn.clock().now()
	}

	fn lookup_read(
		&mut self,
		storage: StorageId,
		version: CommitVersion,
		partitions: &[Partition],
	) -> Result<Vec<Option<(RowNumber, EncodedBytes)>>, ValueError> {
		if let Some(version_floor) = self.txn.lookup_floor()
			&& version < version_floor
		{
			panic!("lookup of storage {storage:?} must read at version {version:?}, below the held lease \
				 floor {version_floor:?}: that version may be collected, so the read could return a different row");
		}
		let ctx = self.txn.context().clone();
		let mut query = self.txn.query();
		query.read_as_of_version_inclusive(version);
		let rows = query.newest_partitioned_rows(&ctx, storage, partitions, RangeScope::All)?;
		Ok(rows.into_iter().map(|row| row.map(|row| (row.key.row.0, row.bytes))).collect())
	}

	fn lookup_view_read(&self, view: ViewId, source: SourceVersion) -> LookupAt {
		let Some(version_floor) = self.txn.lookup_floor() else {
			return LookupAt::Commit(CommitVersion(source.0).min(self.version()));
		};
		let read = self.txn.lookup_view_read(view, source);
		let commit = read.map(LookupAt::commit);
		if version_floor.0 > source.0
			&& commit.is_none_or(|commit| {
				self.txn.lookup_view_commit_through(view, version_floor) != Some(commit)
			}) {
			panic!(
				"lookup of view {view:?} for source {source:?} sits below the held lease floor {version_floor:?} and its \
				 producer committed after {commit:?}: the producer commit it needs may be collected"
			);
		}
		let Some(read) = read else {
			panic!(
				"lookup of view {view:?} found no completion of its producer flow with a source at or below \
				 {source:?}: the tracker history no longer covers it"
			);
		};
		match read {
			LookupAt::Commit(commit) => LookupAt::Commit(commit.max(version_floor)),
			LookupAt::Layered {
				..
			} => read,
		}
	}

	fn lookup_read_at(
		&mut self,
		storage: StorageId,
		at: LookupAt,
		partitions: &[Partition],
	) -> Result<Vec<Option<(RowNumber, EncodedBytes)>>, ValueError> {
		let LookupAt::Layered {
			view,
			base,
			commit,
			through,
		} = at
		else {
			return self.lookup_read(storage, at.commit(), partitions);
		};
		let Some(layers) = self.txn.lookup_view_layers(view, commit) else {
			panic!(
				"lookup of view {view:?} reads inside commit {commit:?}, but the tracker holds no layers for it"
			);
		};
		let mut written: HashMap<Partition, BTreeMap<RowNumber, Option<EncodedBytes>>> = HashMap::new();
		for (key, row) in layers.rows_through(through) {
			if key.storage != storage || !partitions.contains(&key.partition) {
				continue;
			}
			written.entry(key.partition.clone()).or_default().insert(key.row, row.clone());
		}
		if let Some(version_floor) = self.txn.lookup_floor()
			&& base < version_floor
		{
			panic!(
				"lookup of view {view:?} must read below commit {commit:?} at {base:?}, below the held lease \
				 floor {version_floor:?}: that version may be collected, so the read could return a different row"
			);
		}
		let ctx = self.txn.context().clone();
		let mut query = self.txn.query();
		query.read_as_of_version_inclusive(base);
		let untouched: Vec<Partition> =
			partitions.iter().filter(|partition| !written.contains_key(*partition)).cloned().collect();
		let mut newest = query.newest_partitioned_rows(&ctx, storage, &untouched, RangeScope::All)?.into_iter();
		partitions
			.iter()
			.map(|partition| {
				let Some(layered) = written.get(partition) else {
					let row = newest.next().expect("one answer per partition asked");
					return Ok(row.map(|row| (row.key.row.0, row.bytes)));
				};
				let key = |row: u64| StoragePartitionedRowKey::new(partition.clone(), RowNumber(row));
				let mut newest_base = None;
				for row in query.range_partitioned_row(
					&ctx,
					storage,
					Bound::Included(key(u64::MAX)),
					Bound::Included(key(0)),
					RangeScope::All,
					layered.len() + 1,
				) {
					let row = row?;
					if layered.contains_key(&row.key.row.0) {
						continue;
					}
					newest_base = Some((row.key.row.0, row.bytes));
					break;
				}
				let newest_layered = layered
					.iter()
					.rev()
					.find_map(|(row, bytes)| bytes.clone().map(|bytes| (*row, bytes)));
				Ok(match (newest_layered, newest_base) {
					(Some(layered), Some(base)) => Some(if layered.0 >= base.0 {
						layered
					} else {
						base
					}),
					(layered, base) => layered.or(base),
				})
			})
			.collect()
	}

	fn lookup_floor(&self) -> Option<CommitVersion> {
		self.txn.lookup_floor()
	}

	fn row_shape_cache(&mut self) -> &mut HashMap<EncodedKey, RowShape> {
		self.txn.row_shape_cache(self.operator)
	}

	fn disarm_timer_by_key(&mut self, kind: TimerKind, key: &EncodedKey) -> Result<(), ValueError> {
		self.txn.disarm_timer_by_key(self.operator, kind, key)
	}

	fn join_forget_arm(&mut self, side: u8, rows: &[(GroupId, RowNumber, DateTime)]) -> Result<(), ValueError> {
		self.txn.join_forget_arm(self.operator, side, rows)
	}

	fn join_forget_clear(
		&mut self,
		side: u8,
		rows: &[(GroupId, RowNumber)],
	) -> Result<Vec<Option<DateTime>>, ValueError> {
		self.txn.join_forget_clear(self.operator, side, rows)
	}

	fn join_forget_free(&mut self, entries: &[JoinDueEntry]) -> Result<(), ValueError> {
		self.txn.join_forget_free(self.operator, entries)
	}

	fn join_forget_min(&mut self) -> Result<Option<DateTime>, ValueError> {
		self.txn.join_forget_min(self.operator)
	}

	fn join_due_pop(&mut self, at: DateTime, budget: usize) -> Result<Vec<JoinDueEntry>, ValueError> {
		self.txn.join_due_pop(self.operator, at, budget)
	}

	fn config_uint64(&self, key: ConfigKey) -> u64 {
		self.txn.catalog().get_config_uint64(key)
	}

	fn state_range(&mut self, range: GroupStateRange) -> Result<Vec<(GroupStateKey, EncodedPodRow)>, ValueError> {
		self.state_range_limited(range, None)
	}

	fn state_range_limited(
		&mut self,
		range: GroupStateRange,
		limit: Option<usize>,
	) -> Result<Vec<(GroupStateKey, EncodedPodRow)>, ValueError> {
		let mut out = Vec::new();
		self.state_range_limited_visit(range, limit, &mut |key, row| {
			out.push((key, row));
			Ok(())
		})?;
		Ok(out)
	}

	fn state_range_limited_visit(
		&mut self,
		range: GroupStateRange,
		limit: Option<usize>,
		visit: &mut dyn FnMut(GroupStateKey, EncodedPodRow) -> Result<(), ValueError>,
	) -> Result<(), ValueError> {
		let site = range_site(&range);
		let mut query = StateRange::forward(range, site);
		query.limit = limit;
		let batch = self.txn.state_range(self.target, query)?;
		for r in batch.items {
			visit(framed_state_key(self.target, &r.key)?, EncodedPodRow::from(r.bytes))?;
		}
		Ok(())
	}

	fn forget_group_identities(
		&mut self,
		groups: &[GroupId],
		limit: usize,
	) -> Result<Vec<ForgetPassOutcome>, ValueError> {
		self.txn.forget_group_identities(self.target, groups, limit)
	}

	fn state_target(&mut self, operator: OperatorId) -> Result<(), ValueError> {
		if operator != self.operator && !self.members.contains(&operator) {
			return internal_err!(
				"operator {} refused a state call for operator {}, which is neither the node nor one of its members",
				self.operator,
				operator
			);
		}
		self.target = operator;
		Ok(())
	}

	fn get_join_row_numbers(&mut self, keys: &[JoinRowMappingKey]) -> Result<Vec<Option<RowNumber>>, ValueError> {
		self.txn.get_join_row_numbers(self.operator, keys)
	}

	fn get_or_create_join_row_numbers(
		&mut self,
		keys: &[JoinRowMappingKey],
	) -> Result<Vec<(RowNumber, bool)>, ValueError> {
		self.txn.get_or_create_join_row_numbers(self.operator, keys)
	}

	fn remove_join_row_numbers(&mut self, keys: &[JoinRowMappingKey]) -> Result<(), ValueError> {
		self.txn.remove_join_row_numbers(self.operator, keys)
	}

	fn remove_join_row_numbers_for_left(&mut self, tag: u8, left: u64) -> Result<(), ValueError> {
		self.txn.remove_join_row_numbers_for_left(self.operator, tag, left)
	}

	fn dictionary_id_type(&mut self, dictionary: DictionaryId) -> Option<ValueType> {
		self.txn.find_dictionary(dictionary).map(|d| d.id_type)
	}

	fn dictionary_find(
		&mut self,
		dictionary: DictionaryId,
		values: &[Value],
	) -> Result<Vec<Option<DictionaryEntryId>>, ValueError> {
		match self.txn.find_dictionary(dictionary) {
			Some(dict) => self.txn.find_in_dictionary(&dict, values),
			None => Ok(vec![None; values.len()]),
		}
	}

	fn dictionary_get(
		&mut self,
		dictionary: DictionaryId,
		ids: &[DictionaryEntryId],
	) -> Result<Vec<Option<Value>>, ValueError> {
		match self.txn.find_dictionary(dictionary) {
			Some(dict) => self.txn.get_from_dictionary(&dict, ids),
			None => Ok(vec![None; ids.len()]),
		}
	}

	fn dictionary_intern(
		&mut self,
		dictionary: &Dictionary,
		values: &[Value],
	) -> Result<Vec<DictionaryEntryId>, ValueError> {
		self.txn.intern(dictionary, values)
	}
}

impl<T: FlowTransaction> Resolve for TxnHostContext<'_, T> {
	fn dictionary(&mut self, id: DictionaryId) -> Result<Option<Dictionary>, ValueError> {
		Ok(self.txn.find_dictionary(id))
	}

	fn resolve(
		&mut self,
		dictionary: &Dictionary,
		ids: &[DictionaryEntryId],
	) -> Result<Vec<Option<Value>>, ValueError> {
		#[cfg(test)]
		{
			self.dictionary_resolves += 1;
		}
		self.txn.get_from_dictionary(dictionary, ids)
	}
}
