// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{cmp::Ordering, collections::BTreeMap, num::NonZeroU64, ops::Bound};

use reifydb_codec::{
	key::encoded::EncodedKey,
	row::{
		bytes::EncodedBytes,
		operator::state::{OperatorState, decode},
		pod::EncodedPodRow,
	},
};
use reifydb_core::{
	actors::pending::PendingWrite,
	delta::RemoveVisibility,
	interface::{
		catalog::flow::OperatorId,
		store::{MultiVersionBatch, MultiVersionRow, RowLimit, WalkStep},
	},
	key::{
		any::TaggedKey,
		operator::state::{
			GroupStateKey, OperatorStateKey, group::GroupId, group_key::GroupStateRange,
			mask::KeyspaceMask, range::node_prefix,
		},
	},
	metrics::scan::{DeadEntries, MemoryRowsRead, PageRequests, StoredRowsRead},
	state::{
		batch::{StateBatch, check_batch_key, check_batch_keys},
		timer::sweep_order,
	},
};
use reifydb_store_operator::store::state::StateLastIter;
use reifydb_transaction::multi::RangeScope;
use reifydb_value::error::ValueError;
use tracing::{Span, field, instrument};

use crate::{
	error::FlowAsyncError,
	operator::metrics::ReadTotals,
	transaction::{FlowTransaction, read::flow_merge_pending_iterator, scope::scoped_key},
};

const PENDING_LAST_PAGE: usize = 64;

const SCAN_PAGE: WalkStep = WalkStep::of(1024);
const UNDECODABLE_STATE_KEY: &str = "a scoped operator-state key must decode";

fn deny_operator_queue_keys<'a>(keys: impl IntoIterator<Item = &'a GroupStateKey>) {
	for key in keys {
		if let Some(keyspace) = key.keyspace().filter(|keyspace| keyspace.is_operator_queue()) {
			panic!(
				"state call on queue keyspace {}; operator queues are reached only through the operator queue calls",
				keyspace.name()
			);
		}
	}
}

fn deny_operator_queue_range(range: &GroupStateRange) {
	match range {
		GroupStateRange::Keyspace {
			keyspace,
			..
		} if keyspace.is_operator_queue() => panic!(
			"state range over queue keyspace {}; operator queues are reached only through the operator queue calls",
			keyspace.name()
		),
		GroupStateRange::Group(group) | GroupStateRange::GroupIdentity(group) if group.is_root() => panic!(
			"state range {range:?} spans every queue keyspace of the root group; operator queues are reached only \
			 through the operator queue calls"
		),
		_ => {}
	}
}

pub(crate) fn encode_payload<T: OperatorState>(value: &T) -> Result<EncodedPodRow, ValueError> {
	Ok(value.encode_state()?)
}

pub(crate) fn decode_payload<T: OperatorState>(row: &EncodedPodRow) -> Result<T, ValueError> {
	Ok(decode(row)?)
}

#[derive(Debug, Clone)]
pub struct StateRange {
	pub range: GroupStateRange,
	pub limit: Option<usize>,
	pub site: &'static str,
}

impl StateRange {
	pub fn forward(range: GroupStateRange, site: &'static str) -> Self {
		Self {
			range,
			limit: None,
			site,
		}
	}

	pub fn limit(mut self, limit: usize) -> Self {
		self.limit = Some(limit);
		self
	}
}

fn limited<T: FlowTransaction + ?Sized>(
	txn: &mut T,
	id: OperatorId,
	range: GroupStateRange,
	limit: usize,
) -> Result<(Vec<MultiVersionRow<TaggedKey>>, bool), ValueError> {
	let encoded = range.clone().for_operator(id).encode();
	let mut merged = BTreeMap::new();
	txn.pending().collect_range((encoded.start.as_ref(), encoded.end.as_ref()), &mut merged);
	let pending: Vec<(EncodedKey, PendingWrite)> = merged.into_iter().collect();
	let wanted = limit.saturating_add(pending.len()).saturating_add(1);
	let rows = RowLimit::new(NonZeroU64::new(wanted as u64).expect("a row limit is at least one"));
	let version = txn.version();
	let (page, truncated) = txn.fetch_state_page(id, range, rows)?;
	let stored: Vec<Result<MultiVersionRow<TaggedKey>, ValueError>> = page
		.into_iter()
		.map(|(inner, row)| {
			let (group, keyspace, suffix) = OperatorStateKey::decode_inner(inner.as_slice())
				.expect("inner keys must carry a structured encoding");
			Ok(MultiVersionRow {
				key: OperatorStateKey::new(id, group, keyspace, suffix).into(),
				bytes: row.into_bytes(),
				version,
			})
		})
		.collect();
	let mut items = Vec::new();
	let mut has_more = truncated;
	for result in flow_merge_pending_iterator(pending, stored.into_iter(), version, false) {
		if items.len() == limit {
			has_more = true;
			break;
		}
		items.push(result?);
	}
	Ok((items, has_more))
}

pub trait StateExtension: FlowTransaction {
	#[instrument(name = "flow::state::get", level = "trace", skip(self, keys), fields(
		operator_id = id.0,
		key_count = keys.len()
	))]
	fn state_get(
		&mut self,
		id: OperatorId,
		keys: &[GroupStateKey],
	) -> Result<Vec<Option<EncodedPodRow>>, ValueError> {
		deny_operator_queue_keys(keys);
		let mut answers: Vec<Option<EncodedPodRow>> = Vec::with_capacity(keys.len());
		let mut missed: Vec<usize> = Vec::new();
		for (slot, key) in keys.iter().enumerate() {
			match self.lookup_overlays(&scoped_key(id, key)) {
				Some(overlay) => answers.push(overlay.map(EncodedPodRow::from)),
				None => {
					answers.push(None);
					missed.push(slot);
				}
			}
		}

		let fetched = if missed.len() == keys.len() {
			self.fetch_state(id, keys)?
		} else {
			let misses: Vec<GroupStateKey> = missed.iter().map(|slot| keys[*slot].clone()).collect();
			self.fetch_state(id, &misses)?
		};
		for (slot, row) in missed.into_iter().zip(fetched) {
			answers[slot] = row.map(EncodedPodRow::from);
		}
		Ok(answers)
	}

	fn state_classify(&mut self, id: OperatorId, key: &GroupStateKey, exists: bool) {
		let scoped = scoped_key(id, key);
		if self.pending().contains_key(&scoped) {
			return;
		}
		self.classify(&scoped, exists);
	}

	#[instrument(name = "flow::state::batch", level = "trace", skip(self, keys), fields(
		operator_id = id.0,
		key_count = keys.len()
	))]
	fn state_batch(&mut self, id: OperatorId, keys: Vec<GroupStateKey>) -> Result<StateBatch, ValueError> {
		deny_operator_queue_keys(&keys);
		let batch = StateBatch::read(keys, |keys| self.state_get(id, keys))?;
		for slot in 0..batch.len() {
			self.state_classify(id, batch.key(slot), batch.value(slot).is_some());
		}
		Ok(batch)
	}

	#[instrument(name = "flow::state::write_batch", level = "trace", skip(self, batch), fields(
		operator_id = id.0,
		write_count = field::Empty
	))]
	fn state_write_batch(&mut self, id: OperatorId, batch: StateBatch) -> Result<(), ValueError> {
		deny_operator_queue_keys((0..batch.len()).map(|slot| batch.key(slot)));
		let writes: Vec<_> =
			batch.into_writes().into_iter().map(|(key, write)| (scoped_key(id, &key), write)).collect();
		Span::current().record("write_count", writes.len());
		self.pending_mut().put(writes);
		Ok(())
	}

	#[instrument(name = "flow::state::set", level = "trace", skip(self, rows), fields(
		operator_id = id.0,
		key_count = rows.len()
	))]
	fn state_set(&mut self, id: OperatorId, rows: Vec<(GroupStateKey, EncodedPodRow)>) -> Result<(), ValueError> {
		deny_operator_queue_keys(rows.iter().map(|(key, _)| key));
		for (key, _) in &rows {
			check_batch_key(key)?;
		}
		let writes = rows
			.into_iter()
			.map(|(key, row)| (scoped_key(id, &key), PendingWrite::Set(row.into_bytes())))
			.collect();
		self.pending_mut().put(writes);
		Ok(())
	}

	#[instrument(name = "flow::state::remove", level = "trace", skip(self, keys), fields(
		operator_id = id.0,
		key_count = keys.len()
	))]
	fn state_remove(&mut self, id: OperatorId, keys: &[GroupStateKey]) -> Result<(), ValueError> {
		deny_operator_queue_keys(keys);
		check_batch_keys(keys)?;
		let writes = keys
			.iter()
			.map(|key| {
				(
					scoped_key(id, key),
					PendingWrite::Remove {
						announce: RemoveVisibility::Silent,
					},
				)
			})
			.collect();
		self.pending_mut().put(writes);
		Ok(())
	}

	#[instrument(name = "flow::state::range", level = "trace", skip(self, query), fields(
		operator_id = id.0,
		site = query.site,
		rows_read = field::Empty,
		rows_tombstoned = field::Empty
	))]
	fn state_range(
		&mut self,
		id: OperatorId,
		query: StateRange,
	) -> Result<MultiVersionBatch<TaggedKey>, ValueError> {
		deny_operator_queue_range(&query.range);
		let read = StoredRowsRead::sample();
		let memory = MemoryRowsRead::sample();
		let dead = DeadEntries::sample();
		let pages = PageRequests::sample();
		let (items, has_more) = match query.limit {
			Some(limit) => limited(self, id, query.range, limit)?,
			None => {
				let mut items = Vec::new();
				for result in self.range(query.range.for_operator(id), RangeScope::All, SCAN_PAGE) {
					items.push(result?);
				}
				(items, false)
			}
		};
		let totals = ReadTotals {
			stored_rows_read: read.since(),
			memory_rows_read: memory.since(),
			dead_entries_walked: dead.since(),
			page_requests: pages.since(),
		};
		let span = Span::current();
		span.record("rows_read", totals.stored_rows_read);
		span.record("rows_tombstoned", totals.dead_entries_walked);
		if let Some(reads) = self.read_totals_mut() {
			reads.entry(id).or_default().add(totals);
		}
		Ok(MultiVersionBatch {
			items,
			has_more,
		})
	}

	#[instrument(name = "flow::state::range", level = "trace", skip(self, range), fields(
		operator_id = id.0,
		site = site,
		rows_read = field::Empty,
		rows_tombstoned = field::Empty
	))]
	fn state_first(
		&mut self,
		id: OperatorId,
		range: GroupStateRange,
		site: &'static str,
	) -> Result<Option<MultiVersionRow<TaggedKey>>, ValueError> {
		deny_operator_queue_range(&range);
		let read = StoredRowsRead::sample();
		let memory = MemoryRowsRead::sample();
		let dead = DeadEntries::sample();
		let pages = PageRequests::sample();
		let first = self.range(range.for_operator(id), RangeScope::All, SCAN_PAGE).next().transpose()?;
		let totals = ReadTotals {
			stored_rows_read: read.since(),
			memory_rows_read: memory.since(),
			dead_entries_walked: dead.since(),
			page_requests: pages.since(),
		};
		let span = Span::current();
		span.record("rows_read", totals.stored_rows_read);
		span.record("rows_tombstoned", totals.dead_entries_walked);
		if let Some(reads) = self.read_totals_mut() {
			reads.entry(id).or_default().add(totals);
		}
		Ok(first)
	}

	#[instrument(name = "flow::state::group_range", level = "debug", skip(self, groups), fields(
		operator_id = id.0,
		groups = groups.len()
	))]
	fn state_group_range(
		&mut self,
		id: OperatorId,
		groups: &[GroupId],
		limit: usize,
		keyspaces: KeyspaceMask,
	) -> Result<MultiVersionBatch<TaggedKey>, ValueError> {
		let read = StoredRowsRead::sample();
		let memory = MemoryRowsRead::sample();
		let dead = DeadEntries::sample();
		let pages = PageRequests::sample();
		let ordered = sweep_order(groups);
		let prefix = EncodedKey::new(node_prefix(id));
		let mut merged = BTreeMap::new();
		for group in &ordered {
			let range = GroupStateRange::Group(*group).for_operator(id).encode();
			self.pending().collect_range((range.start.as_ref(), range.end.as_ref()), &mut merged);
		}
		let mut pending: Vec<(EncodedKey, PendingWrite)> = Vec::with_capacity(merged.len());
		for (key, write) in merged {
			let Some((_, keyspace, _)) = key
				.as_slice()
				.strip_prefix(prefix.as_slice())
				.and_then(OperatorStateKey::decode_inner)
				.filter(|(_, keyspace, _)| keyspace.is_known())
			else {
				return Err(FlowAsyncError::StateKeyUnframed {
					operator: id,
					key,
				}
				.into());
			};
			if keyspaces.holds(keyspace) {
				pending.push((key, write));
			}
		}
		let version = self.version();
		let (page, truncated) = self.fetch_group_page(
			id,
			&ordered,
			limit.saturating_add(pending.len()).saturating_add(1) as u64,
			keyspaces,
		)?;
		let stored: Vec<Result<MultiVersionRow<TaggedKey>, ValueError>> = page
			.into_iter()
			.map(|(inner, row)| {
				let (group, keyspace, suffix) = OperatorStateKey::decode_inner(inner.as_slice())
					.expect("inner keys must carry a structured encoding");
				Ok(MultiVersionRow {
					key: OperatorStateKey::new(id, group, keyspace, suffix).into(),
					bytes: row.into_bytes(),
					version,
				})
			})
			.collect();

		let mut items = Vec::new();
		let mut has_more = truncated;
		for result in flow_merge_pending_iterator(pending, stored.into_iter(), version, false) {
			if items.len() == limit {
				has_more = true;
				break;
			}
			items.push(result?);
		}
		let totals = ReadTotals {
			stored_rows_read: read.since(),
			memory_rows_read: memory.since(),
			dead_entries_walked: dead.since(),
			page_requests: pages.since(),
		};
		if let Some(reads) = self.read_totals_mut() {
			reads.entry(id).or_default().add(totals);
		}
		Ok(MultiVersionBatch {
			items,
			has_more,
		})
	}

	#[instrument(name = "flow::state::last", level = "trace", skip(self, range), fields(
		operator_id = id.0
	))]
	fn state_last(
		&mut self,
		id: OperatorId,
		range: GroupStateRange,
	) -> Result<Option<MultiVersionRow<TaggedKey>>, ValueError> {
		deny_operator_queue_range(&range);
		let prefix = node_prefix(id);
		let operator_range = range.for_operator(id);
		let prefixed_range = operator_range.encode();

		let version = self.version();
		let store = self.operator_store();
		let mut scan = store.state_last_iter(operator_range);
		let mut stored = next_stored(&mut scan, &prefix)?;

		let mut pending: Vec<(EncodedKey, PendingWrite)> = Vec::new();
		let mut pending_end = prefixed_range.end.clone();
		let mut pending_done = false;
		let mut index = 0usize;

		let found = loop {
			if index == pending.len() && !pending_done {
				let mut merged = BTreeMap::new();
				self.pending().collect_range_back(
					(prefixed_range.start.as_ref(), pending_end.as_ref()),
					PENDING_LAST_PAGE,
					&mut merged,
				);
				pending_done = merged.len() < PENDING_LAST_PAGE;
				pending = merged.into_iter().rev().collect();
				index = 0;
				if let Some((key, _)) = pending.last() {
					pending_end = Bound::Excluded(key.clone());
				}
				continue;
			}
			match (pending.get(index), stored.take()) {
				(None, None) => break None,
				(None, Some((_, key, bytes))) => {
					break Some(MultiVersionRow {
						key,
						bytes,
						version,
					});
				}
				(Some((key, write)), None) => {
					index += 1;
					if let PendingWrite::Set(value) = write {
						break Some(MultiVersionRow {
							key: key.clone(),
							bytes: value.clone(),
							version,
						});
					}
				}
				(Some((pending_key, write)), Some((inner, key, bytes))) => {
					match pending_key.cmp(&key) {
						Ordering::Greater => {
							index += 1;
							stored = Some((inner, key, bytes));
							if let PendingWrite::Set(value) = write {
								break Some(MultiVersionRow {
									key: pending_key.clone(),
									bytes: value.clone(),
									version,
								});
							}
						}
						Ordering::Less => {
							break Some(MultiVersionRow {
								key,
								bytes,
								version,
							});
						}
						Ordering::Equal => {
							index += 1;
							if let PendingWrite::Set(value) = write {
								break Some(MultiVersionRow {
									key: pending_key.clone(),
									bytes: value.clone(),
									version,
								});
							}
							stored = next_stored(&mut scan, &prefix)?;
						}
					}
				}
			}
		};
		Ok(found.map(|row| MultiVersionRow {
			key: TaggedKey::decode(&row.key).expect(UNDECODABLE_STATE_KEY),
			bytes: row.bytes,
			version: row.version,
		}))
	}
}

impl<T: FlowTransaction> StateExtension for T {}

fn next_stored(
	scan: &mut StateLastIter<'_>,
	prefix: &[u8],
) -> Result<Option<(EncodedKey, EncodedKey, EncodedBytes)>, ValueError> {
	scan.next()
		.transpose()
		.map(|entry| {
			entry.map(|(inner, row)| {
				let mut scoped = Vec::with_capacity(prefix.len() + inner.len());
				scoped.extend_from_slice(prefix);
				scoped.extend_from_slice(inner.as_slice());
				(inner, EncodedKey::new(scoped), row.into_bytes())
			})
		})
		.map_err(Into::into)
}
