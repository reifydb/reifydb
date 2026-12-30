// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::{BTreeMap, HashMap},
	mem::take,
	num::NonZeroU64,
	sync::Arc,
};

use reifydb_catalog_api::catalog::Catalog;
use reifydb_codec::{
	key::encoded::EncodedKey,
	row::{bytes::EncodedBytes, pod::EncodedPodRow, shape::RowShape},
};
use reifydb_core::interface::{
	commit::CommitEntry,
	store::{MultiVersionRow, RowLimit, WalkStep},
};
use reifydb_flow::txn::{FlowBatch, FlowGet};
use reifydb_model::{
	actors::pending::{Pending, PendingWrite},
	common::{CommitVersion, SourceVersion},
	delta::{Delta, RemoveVisibility},
	interface::{
		catalog::{flow::OperatorId, id::object::ViewId},
		change::Change,
	},
	key::{
		any::TaggedKey,
		bound::TaggedKeyBoundRange,
		operator::state::{
			GroupStateKey, KeyspaceId, group::GroupId, group_key::GroupStateRange, mask::KeyspaceMask,
		},
		row::partitioned::PartitionedRowKey,
	},
};
use reifydb_runtime::context::{clock::Clock, transaction::TransactionContext};
use reifydb_store_operator::{operator_queue::map::OperatorQueue, store::OperatorStore};
use reifydb_transaction::{
	dictionary::DictionaryAllocatorRegistry,
	interceptor::interceptors::Interceptors,
	multi::{RangeScope, transaction::read::MultiReadTransaction},
};
use reifydb_value::value::datetime::DateTime;

pub mod deferred;
pub mod dictionary;
pub mod forget_pass;
pub mod join_forget;
pub mod operator_queue;
pub mod output_watermark;
pub mod read;
pub mod row_number;
pub mod scope;
pub mod source_watermark;
pub mod state;
pub mod substrate;

use reifydb_flow_window::timer::Timer;
use reifydb_store_operator::api::StateRead;
use reifydb_value::error::ValueError;

use crate::{
	operator::{OperatorOutput, metrics::ReadTotals, sink::DurableSink},
	transaction::{operator_queue::TxnOperatorQueues, read::flow_merge_pending_iterator, substrate::FlowSubstrate},
};

pub struct DeferredParams {
	pub ctx: Arc<TransactionContext>,
	pub version: CommitVersion,
	pub pending: Pending,
	pub query: Option<MultiReadTransaction>,
	pub state_query: Option<MultiReadTransaction>,
	pub catalog: Catalog,
	pub interceptors: Interceptors,
	pub clock: Clock,

	pub substrate: FlowSubstrate,

	pub lookup: Option<LookupContext>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum LookupAt {
	Commit(CommitVersion),
	Layered {
		view: ViewId,
		base: CommitVersion,
		commit: CommitVersion,
		through: SourceVersion,
	},
}

#[derive(Debug, Default)]
pub struct ViewLayers {
	layers: Vec<(SourceVersion, Vec<(PartitionedRowKey, Option<EncodedBytes>)>)>,
}

impl ViewLayers {
	pub fn from_pending(layers: &[(SourceVersion, Pending)]) -> Self {
		Self {
			layers: layers
				.iter()
				.map(|(source, pending)| {
					let rows = pending
						.rows_ordered()
						.filter_map(|(key, write)| match TaggedKey::decode(key)? {
							TaggedKey::PartitionedRow(row) => {
								Some((row, written_row(write)))
							}
							_ => None,
						})
						.collect();
					(*source, rows)
				})
				.filter(|(_, rows): &(SourceVersion, Vec<_>)| !rows.is_empty())
				.collect(),
		}
	}

	pub fn from_entry(entry: &CommitEntry) -> Self {
		let mut layers: Vec<(SourceVersion, Vec<(PartitionedRowKey, Option<EncodedBytes>)>)> = Vec::new();
		for (index, delta) in entry.deltas.iter().enumerate() {
			let TaggedKey::PartitionedRow(row) = delta.key() else {
				continue;
			};
			let bytes = match delta {
				Delta::Set {
					bytes,
					..
				} => Some(bytes.clone()),
				Delta::Remove {
					..
				} => None,
			};
			let source = entry.source_at(index);
			match layers.last_mut() {
				Some((last, rows)) if *last == source => rows.push((row.clone(), bytes)),
				_ => layers.push((source, vec![(row.clone(), bytes)])),
			}
		}
		Self {
			layers,
		}
	}

	pub fn is_empty(&self) -> bool {
		self.layers.is_empty()
	}

	pub fn rows_through(
		&self,
		through: SourceVersion,
	) -> impl Iterator<Item = &(PartitionedRowKey, Option<EncodedBytes>)> + '_ {
		self.layers.iter().take_while(move |(source, _)| *source <= through).flat_map(|(_, rows)| rows.iter())
	}
}

fn written_row(write: &PendingWrite) -> Option<EncodedBytes> {
	match write {
		PendingWrite::Set(bytes) => Some(bytes.clone()),
		PendingWrite::Remove {
			..
		} => None,
	}
}

impl LookupAt {
	pub fn commit(self) -> CommitVersion {
		match self {
			LookupAt::Commit(commit) => commit,
			LookupAt::Layered {
				commit,
				..
			} => commit,
		}
	}
}

pub trait LookupVersions: Send + Sync {
	fn view_version(&self, view: ViewId, source: SourceVersion) -> Option<CommitVersion>;

	fn view_commit_through(&self, view: ViewId, commit: CommitVersion) -> Option<CommitVersion>;

	fn view_read(&self, view: ViewId, source: SourceVersion) -> Option<LookupAt> {
		self.view_version(view, source).map(LookupAt::Commit)
	}

	fn view_layers(&self, _view: ViewId, _commit: CommitVersion) -> Option<Arc<ViewLayers>> {
		None
	}
}

#[derive(Clone)]
pub struct LookupContext {
	pub versions: Arc<dyn LookupVersions>,
	pub floor: CommitVersion,
}

pub trait FlowTransaction: FlowGet + FlowBatch + Sized + Send + 'static {
	fn version(&self) -> CommitVersion;

	fn snapshot_version(&self) -> CommitVersion {
		self.version()
	}

	fn position(&self) -> CommitVersion {
		self.version()
	}

	fn clock(&self) -> &Clock;

	fn catalog(&self) -> &Catalog;

	fn context(&self) -> &Arc<TransactionContext>;

	fn query(&self) -> MultiReadTransaction;

	fn substrate(&self) -> &FlowSubstrate;

	fn pending(&self) -> &Pending;

	fn pending_mut(&mut self) -> &mut Pending;

	fn operator_queues_mut(&mut self) -> &mut TxnOperatorQueues;

	fn operator_queue_snapshot(&self, operator: OperatorId, queue: KeyspaceId) -> OperatorQueue {
		self.operator_store().operator_queue_snapshot(operator, queue)
	}

	fn operator_queue_has_wheel(&self, operator: OperatorId) -> bool {
		self.operator_store().operator_queue_has_wheel(operator)
	}

	fn read_totals_mut(&mut self) -> Option<&mut HashMap<OperatorId, ReadTotals>> {
		None
	}

	fn batch_time_if_set(&self) -> Option<DateTime>;

	fn set_batch_time(&mut self, at: Option<DateTime>);

	fn flow_watermark(&self) -> Option<DateTime>;

	fn set_flow_watermark(&mut self, flow_watermark: DateTime);

	fn source_watermark_cache(&mut self) -> &mut HashMap<OperatorId, i64>;

	fn row_shape_cache(&mut self, operator: OperatorId) -> &mut HashMap<EncodedKey, RowShape>;

	fn run_durable_sink(&mut self, sink: &mut dyn DurableSink, change: Change) -> Result<Change, ValueError>;

	fn run_durable_sink_timer(
		&mut self,
		sink: &mut dyn DurableSink,
		timer: Timer,
	) -> Result<Option<OperatorOutput>, ValueError>;

	fn storage_get_many(&mut self, keys: &[EncodedKey]) -> Result<Vec<Option<EncodedBytes>>, ValueError>;

	fn storage_range(
		&mut self,
		range: TaggedKeyBoundRange,
		scope: RangeScope,
		step: WalkStep,
	) -> Box<dyn Iterator<Item = Result<MultiVersionRow<TaggedKey>, ValueError>> + Send + '_>;

	fn fetch_state(
		&mut self,
		id: OperatorId,
		keys: &[GroupStateKey],
	) -> Result<Vec<Option<EncodedBytes>>, ValueError>;

	fn lookup_floor(&self) -> Option<CommitVersion> {
		None
	}

	fn lookup_view_commit_through(&self, _view: ViewId, _commit: CommitVersion) -> Option<CommitVersion> {
		None
	}

	fn lookup_view_read(&self, _view: ViewId, _source: SourceVersion) -> Option<LookupAt> {
		None
	}

	fn lookup_view_layers(&self, _view: ViewId, _commit: CommitVersion) -> Option<Arc<ViewLayers>> {
		None
	}

	fn take_pending(&mut self) -> Pending {
		take(self.pending_mut())
	}

	fn range(
		&mut self,
		range: TaggedKeyBoundRange,
		scope: RangeScope,
		step: WalkStep,
	) -> Box<dyn Iterator<Item = Result<MultiVersionRow<TaggedKey>, ValueError>> + Send + '_> {
		let encoded = range.encode();
		let mut merged = BTreeMap::new();
		self.pending().collect_range((encoded.start.as_ref(), encoded.end.as_ref()), &mut merged);
		let pending_vec: Vec<(EncodedKey, PendingWrite)> = merged.into_iter().collect();
		let version = self.version();
		let storage_iter = self.storage_range(range, scope, step);
		Box::new(flow_merge_pending_iterator(pending_vec, storage_iter, version, false))
	}

	fn remove_unobserved(&mut self, keys: Vec<EncodedKey>) -> Result<(), ValueError> {
		self.pending_mut().put(keys
			.into_iter()
			.map(|key| {
				(
					key,
					PendingWrite::Remove {
						announce: RemoveVisibility::Unobserved,
					},
				)
			})
			.collect());
		Ok(())
	}

	fn classify(&mut self, key: &EncodedKey, exists: bool) {
		self.pending_mut().classify(key.clone(), exists);
	}

	#[inline]
	fn lookup_overlays(&self, key: &EncodedKey) -> Option<Option<EncodedBytes>> {
		match self.pending().write_at(key) {
			Some(PendingWrite::Remove {
				..
			}) => Some(None),
			Some(PendingWrite::Set(value)) => Some(Some(value.clone())),
			None => None,
		}
	}

	fn dictionary_allocators(&self) -> DictionaryAllocatorRegistry {
		self.substrate().dictionary.clone()
	}

	fn operator_store(&self) -> OperatorStore {
		self.substrate().operators.clone().expect("flow transaction was built without an operator store")
	}

	fn fetch_group_page(
		&self,
		id: OperatorId,
		groups: &[GroupId],
		batch: u64,
		keyspaces: KeyspaceMask,
	) -> Result<(Vec<(GroupStateKey, EncodedPodRow)>, bool), ValueError> {
		let rows = RowLimit::new(NonZeroU64::new(batch.max(1)).expect("a row limit is at least one"));
		let page = self.operator_store().group_pages(id, groups, rows, keyspaces)?;
		Ok((page.items, page.has_more))
	}

	fn fetch_state_page(
		&mut self,
		id: OperatorId,
		range: GroupStateRange,
		rows: RowLimit,
	) -> Result<(Vec<(GroupStateKey, EncodedPodRow)>, bool), ValueError> {
		let page = self.operator_store().pages(range.for_operator(id), rows)?;
		Ok((page.items, page.has_more))
	}

	fn batch_time(&self) -> DateTime {
		match self.batch_time_if_set() {
			Some(at) => at,
			None => self.clock().now(),
		}
	}
}

pub fn pending_get<T: FlowTransaction>(
	txn: &mut T,
	keys: &[EncodedKey],
) -> Result<Vec<Option<EncodedBytes>>, ValueError> {
	let mut rows = Vec::with_capacity(keys.len());
	let mut misses = Vec::new();
	let mut miss_keys = Vec::new();
	for (slot, key) in keys.iter().enumerate() {
		match txn.lookup_overlays(key) {
			Some(overlay) => rows.push(overlay),
			None => {
				rows.push(None);
				misses.push(slot);
				miss_keys.push(key.clone());
			}
		}
	}
	if !miss_keys.is_empty() {
		for (slot, row) in misses.into_iter().zip(txn.storage_get_many(&miss_keys)?) {
			rows[slot] = row;
		}
	}
	Ok(rows)
}

#[cfg(test)]
pub(crate) mod tests;
