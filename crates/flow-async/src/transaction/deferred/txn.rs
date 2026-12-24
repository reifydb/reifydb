// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::{BTreeMap, HashMap, HashSet},
	sync::Arc,
};

use reifydb_catalog::catalog::Catalog;
use reifydb_codec::{
	key::encoded::EncodedKey,
	row::{bytes::EncodedBytes, pod::EncodedPodRow, shape::RowShape},
};
use reifydb_core::interface::store::{MultiVersionRow, RowLimit, WalkStep};
use reifydb_flow::txn::{Emit, Find, FlowBatch, FlowGet, Intern, Range, Resolve};
use reifydb_flow_window::timer::Timer;
use reifydb_model::{
	actors::pending::{Pending, PendingWrite},
	common::{CommitVersion, SourceVersion},
	interface::{
		catalog::{dictionary::Dictionary, flow::OperatorId, id::object::ViewId, storage::StorageId},
		change::{Change, Diff},
	},
	key::{
		any::TaggedKey,
		bound::TaggedKeyBoundRange,
		operator::state::{GroupStateKey, group_key::GroupStateRange},
	},
	return_internal_error,
};
use reifydb_runtime::context::{clock::Clock, transaction::TransactionContext};
use reifydb_store_operator::api::StateRead;
use reifydb_transaction::{
	interceptor::dictionary_row::DictionaryRowInterceptor,
	multi::{RangeScope, transaction::read::MultiReadTransaction},
};
use reifydb_value::{
	error::ValueError,
	value::{
		Value,
		datetime::DateTime,
		dictionary::{DictionaryEntryId, DictionaryId},
	},
};

use crate::{
	operator::{OperatorOutput, metrics::ReadTotals, sink::DurableSink},
	transaction::{
		FlowTransaction, LookupAt, ViewLayers,
		deferred::{
			DeferredTransaction, NO_OPERATOR_STORE, NO_READ_TRANSACTION, deferred_fetch_state,
			deferred_storage_get, deferred_storage_range,
		},
		dictionary::DictionaryExtension,
		operator_queue::TxnOperatorQueues,
		pending_get,
		read::{ReadFrom, flow_merge_pending_iterator, range_read_from, read_from},
		substrate::FlowSubstrate,
	},
};

impl FlowTransaction for DeferredTransaction {
	fn version(&self) -> CommitVersion {
		self.version
	}

	fn snapshot_version(&self) -> CommitVersion {
		self.snapshot
	}

	fn position(&self) -> CommitVersion {
		self.position
	}

	fn lookup_floor(&self) -> Option<CommitVersion> {
		self.lookup.as_ref().map(|lookup| lookup.floor)
	}

	fn lookup_view_commit_through(&self, view: ViewId, commit: CommitVersion) -> Option<CommitVersion> {
		self.lookup.as_ref().and_then(|lookup| lookup.versions.view_commit_through(view, commit))
	}

	fn lookup_view_read(&self, view: ViewId, source: SourceVersion) -> Option<LookupAt> {
		self.lookup.as_ref().and_then(|lookup| lookup.versions.view_read(view, source))
	}

	fn lookup_view_layers(&self, view: ViewId, commit: CommitVersion) -> Option<Arc<ViewLayers>> {
		self.lookup.as_ref().and_then(|lookup| lookup.versions.view_layers(view, commit))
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
		self.query.clone().expect(NO_READ_TRANSACTION)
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

	fn operator_queues_mut(&mut self) -> &mut TxnOperatorQueues {
		&mut self.operator_queues
	}

	fn read_totals_mut(&mut self) -> Option<&mut HashMap<OperatorId, ReadTotals>> {
		Some(&mut self.read_totals)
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

	fn run_durable_sink(&mut self, sink: &mut dyn DurableSink, change: Change) -> Result<Change, ValueError> {
		sink.apply(self, change)
	}

	fn run_durable_sink_timer(
		&mut self,
		sink: &mut dyn DurableSink,
		timer: Timer,
	) -> Result<Option<OperatorOutput>, ValueError> {
		sink.on_timer(self, timer)
	}

	fn storage_get_many(&mut self, keys: &[EncodedKey]) -> Result<Vec<Option<EncodedBytes>>, ValueError> {
		let mut rows: Vec<Option<EncodedBytes>> = Vec::with_capacity(keys.len());
		let mut slots = Vec::new();
		let mut unknown = Vec::new();
		for (slot, key) in keys.iter().enumerate() {
			let known = self.pending.stored_at(key);
			if known.is_none() {
				slots.push(slot);
				unknown.push(key.clone());
			}
			rows.push(known.flatten().cloned());
		}
		if unknown.is_empty() {
			return Ok(rows);
		}
		#[cfg(test)]
		{
			self.storage_counts.get_many_calls += 1;
		}
		let found = deferred_storage_get(
			&self.ctx,
			self.substrate.operators.as_ref(),
			self.query.as_ref(),
			self.state_query.as_ref(),
			&unknown,
		)?;
		for ((slot, key), row) in slots.into_iter().zip(unknown).zip(found) {
			if is_view_row(&key) {
				self.pending.remember(key, row.clone());
			}
			rows[slot] = row;
		}
		Ok(rows)
	}

	fn storage_range(
		&mut self,
		range: TaggedKeyBoundRange,
		scope: RangeScope,
		step: WalkStep,
	) -> Box<dyn Iterator<Item = Result<MultiVersionRow<TaggedKey>, ValueError>> + Send + '_> {
		#[cfg(test)]
		{
			self.storage_counts.ranges += 1;
		}
		deferred_storage_range(
			&self.ctx,
			self.substrate.operators.as_ref(),
			self.query.as_ref(),
			self.state_query.as_ref(),
			self.version,
			range,
			scope,
			step,
		)
	}

	fn fetch_state_page(
		&mut self,
		id: OperatorId,
		range: GroupStateRange,
		rows: RowLimit,
	) -> Result<(Vec<(GroupStateKey, EncodedPodRow)>, bool), ValueError> {
		#[cfg(test)]
		{
			self.storage_counts.ranges += 1;
		}
		let page = self
			.substrate
			.operators
			.as_ref()
			.expect(NO_OPERATOR_STORE)
			.pages(range.for_operator(id), rows)?;
		Ok((page.items, page.has_more))
	}

	fn fetch_state(
		&mut self,
		id: OperatorId,
		keys: &[GroupStateKey],
	) -> Result<Vec<Option<EncodedBytes>>, ValueError> {
		#[cfg(test)]
		if !keys.is_empty() {
			self.storage_counts.state_fetch_calls += 1;
		}
		deferred_fetch_state(self.substrate.operators.as_ref(), id, keys)
	}
}

impl FlowGet for DeferredTransaction {
	fn get(&mut self, keys: &[EncodedKey]) -> Result<Vec<Option<EncodedBytes>>, ValueError> {
		pending_get(self, keys)
	}
}

impl FlowBatch for DeferredTransaction {
	fn set(&mut self, keys: Vec<EncodedKey>, rows: Vec<EncodedBytes>) -> Result<(), ValueError> {
		self.pending_mut().insert(keys, rows);
		Ok(())
	}

	fn remove(&mut self, keys: Vec<EncodedKey>) -> Result<(), ValueError> {
		self.pending_mut().remove(keys);
		Ok(())
	}

	fn set_absent(&mut self, keys: Vec<EncodedKey>, rows: Vec<EncodedBytes>) -> Result<(), ValueError> {
		let pending = self.pending_mut();
		for key in &keys {
			if pending.write_at(key).is_none() {
				pending.classify(key.clone(), false);
			}
		}
		pending.insert(keys, rows);
		Ok(())
	}
}

impl Range for DeferredTransaction {
	fn range(
		&mut self,
		range: TaggedKeyBoundRange,
		batch_size: usize,
	) -> Result<Box<dyn Iterator<Item = Result<MultiVersionRow<TaggedKey>, ValueError>> + Send + '_>, ValueError> {
		Ok(FlowTransaction::range(self, range, RangeScope::All, WalkStep::of(batch_size as u64)))
	}

	fn range_rev_untracked(
		&mut self,
		range: TaggedKeyBoundRange,
		batch_size: usize,
	) -> Result<Box<dyn Iterator<Item = Result<MultiVersionRow<TaggedKey>, ValueError>> + Send + '_>, ValueError> {
		Range::range_rev(self, range, batch_size)
	}

	fn mark_range(&mut self, _range: TaggedKeyBoundRange) -> Result<(), ValueError> {
		Ok(())
	}

	fn range_rev(
		&mut self,
		range: TaggedKeyBoundRange,
		batch_size: usize,
	) -> Result<Box<dyn Iterator<Item = Result<MultiVersionRow<TaggedKey>, ValueError>> + Send + '_>, ValueError> {
		#[cfg(test)]
		{
			self.storage_counts.ranges += 1;
		}
		let read = match range_read_from(&range) {
			ReadFrom::OperatorState => {
				return_internal_error!(
					"a reverse range over operator state is not supported: {:?}",
					range
				)
			}
			ReadFrom::StateQuery | ReadFrom::OwnedRow => self.state_query.as_ref(),
			ReadFrom::Query => self.query.as_ref(),
		};
		let encoded = range.encode();
		let mut merged = BTreeMap::new();
		self.pending().collect_range((encoded.start.as_ref(), encoded.end.as_ref()), &mut merged);
		let pending: Vec<(EncodedKey, PendingWrite)> = merged.into_iter().rev().collect();
		let stored = read.expect(NO_READ_TRANSACTION).range_rev(&self.ctx, range, RangeScope::All, batch_size);
		Ok(Box::new(flow_merge_pending_iterator(pending, stored, self.version, true)))
	}
}

impl Emit for DeferredTransaction {
	fn emit<F>(&mut self, view: ViewId, rows: usize, build: F) -> Result<(), ValueError>
	where
		F: FnOnce(&mut Self) -> Result<Diff, ValueError>,
	{
		if self.captured.is_none() {
			self.emitted |= rows > 0;
			return Ok(());
		}
		let diff = build(self)?;
		self.emitted |= diff.row_count() > 0;
		if let Some(captured) = &mut self.captured {
			captured.push((view, diff));
		}
		Ok(())
	}
}

impl Resolve for DeferredTransaction {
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

impl Find for DeferredTransaction {
	fn find(
		&mut self,
		dictionary: &Dictionary,
		values: &[Value],
	) -> Result<Vec<Option<DictionaryEntryId>>, ValueError> {
		self.find_in_dictionary(dictionary, values)
	}
}

impl Intern for DeferredTransaction {
	fn intern(&mut self, dictionary: &Dictionary, values: &[Value]) -> Result<Vec<DictionaryEntryId>, ValueError> {
		if values.is_empty() {
			return Ok(Vec::new());
		}
		let mut prepared = values.to_vec();
		DictionaryRowInterceptor::pre_insert(self, dictionary, &mut prepared)?;

		let outcomes = self.dictionary_allocators().intern_batch(dictionary, &prepared)?;

		let mut seen = HashSet::new();
		let mut created_ids: Vec<DictionaryEntryId> = Vec::new();
		let mut created_values: Vec<Value> = Vec::new();
		for (outcome, value) in outcomes.iter().zip(&prepared) {
			if outcome.created && seen.insert(outcome.id) {
				created_ids.push(outcome.id);
				created_values.push(value.clone());
			}
		}
		if !created_ids.is_empty() {
			DictionaryRowInterceptor::post_insert(self, dictionary, &created_ids, &created_values)?;
		}

		Ok(outcomes.into_iter().map(|outcome| outcome.id).collect())
	}
}

fn is_view_row(key: &EncodedKey) -> bool {
	read_from(key) == ReadFrom::OwnedRow
		&& TaggedKey::decode(key).is_some_and(|key| matches!(key.flow_storage(), Some(StorageId::View(_))))
}
