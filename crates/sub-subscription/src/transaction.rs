// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{cmp::Ordering, collections::HashMap, mem, ops::RangeBounds, sync::Arc};

use reifydb_catalog::catalog::Catalog;
use reifydb_codec::{
	key::encoded::EncodedKey,
	row::{bytes::EncodedBytes, pod::EncodedPodRow, shape::RowShape},
};
use reifydb_core::{
	actors::pending::{Pending, PendingWrite},
	common::CommitVersion,
	interface::{
		catalog::{dictionary::Dictionary, flow::OperatorId},
		change::Change,
		store::{MultiVersionRow, RowLimit, WalkStep},
	},
	key::{
		any::TaggedKey,
		bound::TaggedKeyBoundRange,
		operator::state::{
			GroupId, GroupStateKey, GroupStateRange, KeyspaceMask, OperatorStateKey, node_prefix,
		},
	},
};
use reifydb_flow::{
	error::FlowGraphError,
	txn::{Find, FlowBatch, FlowGet, Intern, Resolve},
};
use reifydb_flow_async::{
	operator::{TimedOutput, sink::DurableSink},
	timer::{Timer, TimerDue},
	transaction::{
		FlowTransaction,
		dictionary::DictionaryExtension,
		pending_get,
		read::{ReadFrom, range_read_from, read_from},
		scope::scoped_key,
		substrate::FlowSubstrate,
	},
};
use reifydb_runtime::context::{clock::Clock, transaction::TransactionContext};
use reifydb_transaction::multi::{RangeScope, transaction::read::MultiReadTransaction};
use reifydb_value::{
	error::ValueError,
	value::{
		Value,
		datetime::DateTime,
		dictionary::{DictionaryEntryId, DictionaryId},
	},
};

pub struct EphemeralTransaction {
	pub ctx: Arc<TransactionContext>,
	pub version: CommitVersion,
	pub pending: Pending,
	pub query: MultiReadTransaction,
	pub catalog: Catalog,
	pub armed: Vec<TimerDue>,
	pub clock: Clock,
	pub batch_time: Option<DateTime>,
	pub flow_watermark: Option<DateTime>,
	pub substrate: FlowSubstrate,
	pub state: HashMap<EncodedKey, EncodedBytes>,
	pub source_watermark_cache: HashMap<OperatorId, i64>,
	pub row_shape_cache: HashMap<OperatorId, HashMap<EncodedKey, RowShape>>,
}

impl EphemeralTransaction {
	pub fn new(
		ctx: Arc<TransactionContext>,
		version: CommitVersion,
		query: MultiReadTransaction,
		catalog: Catalog,
		state: HashMap<EncodedKey, EncodedBytes>,
		clock: Clock,
		substrate: FlowSubstrate,
	) -> Self {
		let mut query = query;
		query.read_as_of_version_inclusive(version);

		Self {
			ctx,
			version,
			pending: Pending::new(),
			query,
			catalog,
			armed: Vec::new(),
			clock,
			batch_time: None,
			flow_watermark: None,
			substrate,
			state,
			source_watermark_cache: HashMap::new(),
			row_shape_cache: HashMap::new(),
		}
	}

	pub fn merge_state(&mut self) {
		let own = mem::take(&mut self.pending);
		for (key, write) in own.iter_sorted() {
			if matches!(read_from(key), ReadFrom::OperatorState | ReadFrom::StateQuery) {
				match write {
					PendingWrite::Set(row) => {
						self.state.insert(key.clone(), row.clone());
					}
					PendingWrite::Remove {
						..
					} => {
						self.state.remove(key);
					}
				}
			}
		}
	}

	pub fn take_state(&mut self) -> HashMap<EncodedKey, EncodedBytes> {
		mem::take(&mut self.state)
	}
}

fn is_state_range(range: &TaggedKeyBoundRange) -> bool {
	matches!(range_read_from(range), ReadFrom::OperatorState | ReadFrom::StateQuery)
}

fn state_items(
	state: &HashMap<EncodedKey, EncodedBytes>,
	range: &TaggedKeyBoundRange,
	version: CommitVersion,
) -> Vec<Result<MultiVersionRow<TaggedKey>, ValueError>> {
	let range = range.encode();
	state.iter()
		.filter(|(key, _)| range.contains(*key))
		.map(|(key, bytes)| {
			Ok(MultiVersionRow {
				key: decoded(key),
				bytes: bytes.clone(),
				version,
			})
		})
		.collect()
}

fn decoded(key: &EncodedKey) -> TaggedKey {
	TaggedKey::decode(key).expect("a key routed to the multi store must decode")
}

fn ephemeral_storage_get(
	ctx: &TransactionContext,
	state: &HashMap<EncodedKey, EncodedBytes>,
	query: &MultiReadTransaction,
	keys: &[EncodedKey],
) -> Result<Vec<Option<EncodedBytes>>, ValueError> {
	let mut rows = vec![None; keys.len()];
	let (mut query_slots, mut query_keys) = (Vec::new(), Vec::new());
	for (slot, key) in keys.iter().enumerate() {
		match read_from(key) {
			ReadFrom::OperatorState | ReadFrom::StateQuery => rows[slot] = state.get(key).cloned(),
			ReadFrom::Query | ReadFrom::OwnedRow => {
				query_slots.push(slot);
				query_keys.push(decoded(key));
			}
		}
	}
	if !query_keys.is_empty() {
		for (slot, multi) in query_slots.into_iter().zip(query.get(ctx, &query_keys)?) {
			rows[slot] = multi.map(|multi| multi.bytes().clone());
		}
	}
	Ok(rows)
}

fn ephemeral_storage_range<'a>(
	ctx: &Arc<TransactionContext>,
	state: &HashMap<EncodedKey, EncodedBytes>,
	query: &'a MultiReadTransaction,
	version: CommitVersion,
	range: TaggedKeyBoundRange,
	scope: RangeScope,
	step: WalkStep,
) -> Box<dyn Iterator<Item = Result<MultiVersionRow<TaggedKey>, ValueError>> + Send + 'a> {
	if is_state_range(&range) {
		let mut items = state_items(state, &range, version);
		items.sort_by(|a, b| match (a, b) {
			(Ok(a), Ok(b)) => a.key.cmp(&b.key),
			_ => Ordering::Equal,
		});
		return Box::new(items.into_iter());
	}
	Box::new(query.range(ctx, range, scope, step.entries() as usize))
}

fn ephemeral_fetch_state(
	state: &HashMap<EncodedKey, EncodedBytes>,
	id: OperatorId,
	keys: &[GroupStateKey],
) -> Vec<Option<EncodedBytes>> {
	keys.iter().map(|key| state.get(&scoped_key(id, key)).cloned()).collect()
}

fn ephemeral_state_page(
	state: &HashMap<EncodedKey, EncodedBytes>,
	id: OperatorId,
	range: GroupStateRange,
	rows: RowLimit,
) -> (Vec<(GroupStateKey, EncodedPodRow)>, bool) {
	let prefix = node_prefix(id);
	let encoded = range.for_operator(id).encode();
	let mut page: Vec<(GroupStateKey, EncodedPodRow)> = state
		.iter()
		.filter(|(key, _)| encoded.contains(*key))
		.filter_map(|(key, bytes)| {
			let (group, keyspace, suffix) =
				OperatorStateKey::decode_inner(key.as_slice().strip_prefix(prefix.as_slice())?)?;
			Some((GroupStateKey::new(group, keyspace, suffix), EncodedPodRow::from(bytes.clone())))
		})
		.collect();
	page.sort_by(|a, b| a.0.as_slice().cmp(b.0.as_slice()));
	let limit = usize::try_from(rows.rows()).unwrap_or(usize::MAX);
	let more = page.len() > limit;
	page.truncate(limit);
	(page, more)
}

fn ephemeral_group_page(
	state: &HashMap<EncodedKey, EncodedBytes>,
	id: OperatorId,
	groups: &[GroupId],
	keyspaces: KeyspaceMask,
) -> (Vec<(GroupStateKey, EncodedPodRow)>, bool) {
	let prefix = node_prefix(id);
	let mut page: Vec<(GroupStateKey, EncodedPodRow)> = state
		.iter()
		.filter_map(|(key, bytes)| {
			let (group, keyspace, suffix) =
				OperatorStateKey::decode_inner(key.as_slice().strip_prefix(prefix.as_slice())?)?;
			(groups.contains(&group) && keyspaces.holds(keyspace)).then(|| {
				(GroupStateKey::new(group, keyspace, suffix), EncodedPodRow::from(bytes.clone()))
			})
		})
		.collect();
	page.sort_by(|a, b| a.0.as_slice().cmp(b.0.as_slice()));
	(page, false)
}

impl FlowGet for EphemeralTransaction {
	fn get(&mut self, keys: &[EncodedKey]) -> Result<Vec<Option<EncodedBytes>>, ValueError> {
		pending_get(self, keys)
	}
}

impl FlowBatch for EphemeralTransaction {
	fn set(&mut self, keys: Vec<EncodedKey>, rows: Vec<EncodedBytes>) -> Result<(), ValueError> {
		self.pending_mut().insert(keys, rows);
		Ok(())
	}

	fn remove(&mut self, keys: Vec<EncodedKey>) -> Result<(), ValueError> {
		self.pending_mut().remove(keys);
		Ok(())
	}
}

impl Resolve for EphemeralTransaction {
	fn dictionary(&mut self, id: DictionaryId) -> Result<Option<Dictionary>, ValueError> {
		Ok(self.find_dictionary(id))
	}

	fn resolve(
		&mut self,
		dictionary: &Dictionary,
		ids: &[DictionaryEntryId],
	) -> Result<Vec<Option<Value>>, ValueError> {
		self.get_from_dictionary(dictionary, ids)
	}
}

impl Find for EphemeralTransaction {
	fn find(
		&mut self,
		dictionary: &Dictionary,
		values: &[Value],
	) -> Result<Vec<Option<DictionaryEntryId>>, ValueError> {
		self.find_in_dictionary(dictionary, values)
	}
}

impl Intern for EphemeralTransaction {
	fn intern(
		&mut self,
		_dictionary: &Dictionary,
		_values: &[Value],
	) -> Result<Vec<DictionaryEntryId>, ValueError> {
		Err(ValueError::from(FlowGraphError::UnsupportedNode {
			kind: "DictionaryIntern",
		}))
	}
}

impl FlowTransaction for EphemeralTransaction {
	fn version(&self) -> CommitVersion {
		self.version
	}

	fn clock(&self) -> &Clock {
		&self.clock
	}

	fn catalog(&self) -> &Catalog {
		&self.catalog
	}

	fn context(&self) -> &Arc<TransactionContext> {
		&self.ctx
	}

	fn query(&self) -> MultiReadTransaction {
		self.query.clone()
	}

	fn substrate(&self) -> &FlowSubstrate {
		&self.substrate
	}

	fn pending(&self) -> &Pending {
		&self.pending
	}

	fn pending_mut(&mut self) -> &mut Pending {
		&mut self.pending
	}

	fn armed_mut(&mut self) -> &mut Vec<TimerDue> {
		&mut self.armed
	}

	fn batch_time_if_set(&self) -> Option<DateTime> {
		self.batch_time
	}

	fn set_batch_time(&mut self, at: Option<DateTime>) {
		self.batch_time = at;
	}

	fn flow_watermark(&self) -> Option<DateTime> {
		self.flow_watermark
	}

	fn set_flow_watermark(&mut self, flow_watermark: DateTime) {
		self.flow_watermark = Some(flow_watermark);
	}

	fn source_watermark_cache(&mut self) -> &mut HashMap<OperatorId, i64> {
		&mut self.source_watermark_cache
	}

	fn row_shape_cache(&mut self, operator: OperatorId) -> &mut HashMap<EncodedKey, RowShape> {
		self.row_shape_cache.entry(operator).or_default()
	}

	fn run_durable_sink(&mut self, _sink: &mut dyn DurableSink, _change: Change) -> Result<Change, ValueError> {
		Err(ValueError::from(FlowGraphError::UnsupportedNode {
			kind: "DurableSink",
		}))
	}

	fn run_durable_sink_timer(
		&mut self,
		_sink: &mut dyn DurableSink,
		_timer: Timer,
	) -> Result<Option<TimedOutput>, ValueError> {
		Err(ValueError::from(FlowGraphError::UnsupportedNode {
			kind: "DurableSink",
		}))
	}

	fn storage_get_many(&mut self, keys: &[EncodedKey]) -> Result<Vec<Option<EncodedBytes>>, ValueError> {
		ephemeral_storage_get(&self.ctx, &self.state, &self.query, keys)
	}

	fn storage_range(
		&mut self,
		range: TaggedKeyBoundRange,
		scope: RangeScope,
		step: WalkStep,
	) -> Box<dyn Iterator<Item = Result<MultiVersionRow<TaggedKey>, ValueError>> + Send + '_> {
		ephemeral_storage_range(&self.ctx, &self.state, &self.query, self.version, range, scope, step)
	}

	fn fetch_state(
		&mut self,
		id: OperatorId,
		keys: &[GroupStateKey],
	) -> Result<Vec<Option<EncodedBytes>>, ValueError> {
		Ok(ephemeral_fetch_state(&self.state, id, keys))
	}

	fn fetch_state_page(
		&mut self,
		id: OperatorId,
		range: GroupStateRange,
		rows: RowLimit,
	) -> Result<(Vec<(GroupStateKey, EncodedPodRow)>, bool), ValueError> {
		Ok(ephemeral_state_page(&self.state, id, range, rows))
	}

	fn fetch_group_page(
		&self,
		id: OperatorId,
		groups: &[GroupId],
		_batch: u64,
		keyspaces: KeyspaceMask,
	) -> Result<(Vec<(GroupStateKey, EncodedPodRow)>, bool), ValueError> {
		Ok(ephemeral_group_page(&self.state, id, groups, keyspaces))
	}
}

#[cfg(test)]
mod tests {
	use std::collections::HashMap;

	use reifydb_codec::{
		key::encoded::EncodedKey,
		row::{bytes::EncodedBytes, pod::EncodedPodRow},
	};
	use reifydb_core::{
		interface::{catalog::flow::OperatorId, store::RowLimit},
		key::operator::state::{GroupId, GroupStateKey, GroupStateRange, KeyspaceId, OperatorStateKey},
	};
	use reifydb_value::util::hash::Hash128;

	use super::ephemeral_state_page;

	const OPERATOR: OperatorId = OperatorId(7);
	const NEIGHBOUR: OperatorId = OperatorId(8);

	fn group(id: u128) -> GroupId {
		GroupId::hashed(Hash128(id))
	}

	fn stored(operator: OperatorId, group: GroupId, suffix: u64) -> (EncodedKey, EncodedBytes) {
		let key = OperatorStateKey::encoded(operator, group, KeyspaceId::JOIN_LEFT, suffix.to_be_bytes());
		(key, EncodedPodRow::new(&suffix.to_be_bytes()).into_bytes())
	}

	#[test]
	fn an_ephemeral_state_page_answers_in_key_order_cuts_at_its_limit_and_reports_more() {
		// A page cut before the sort hands out whichever rows the map happened to yield first.
		let mut state: HashMap<EncodedKey, EncodedBytes> = HashMap::new();
		for suffix in [4u64, 1, 5, 3, 2] {
			state.extend([stored(OPERATOR, group(1), suffix)]);
		}
		state.extend([stored(NEIGHBOUR, group(1), 1), stored(OPERATOR, group(2), 1)]);
		let mut expected: Vec<GroupStateKey> = (1..=5u64)
			.map(|suffix| GroupStateKey::new(group(1), KeyspaceId::JOIN_LEFT, suffix.to_be_bytes()))
			.collect();
		expected.sort_by(|left, right| left.as_slice().cmp(right.as_slice()));

		for limit in 1..=6u64 {
			let (page, more) = ephemeral_state_page(
				&state,
				OPERATOR,
				GroupStateRange::Group(group(1)),
				RowLimit::of(limit),
			);
			let cut = (limit as usize).min(expected.len());
			let got: Vec<GroupStateKey> = page.into_iter().map(|(key, _)| key).collect();

			assert_eq!(
				got,
				expected[..cut],
				"a limit of {limit} must hold the first {cut} rows of the range"
			);
			assert_eq!(
				more,
				expected.len() > limit as usize,
				"a limit of {limit} must say whether rows remain"
			);
		}
	}
}
