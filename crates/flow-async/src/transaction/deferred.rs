// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::{BTreeMap, HashMap, HashSet},
	mem::take,
	sync::Arc,
};

use reifydb_catalog::catalog::Catalog;
use reifydb_codec::{
	key::encoded::EncodedKey,
	row::{bytes::EncodedBytes, pod::EncodedPodRow, shape::RowShape},
};
use reifydb_core::{
	actors::pending::{Pending, PendingWrite},
	common::{CommitVersion, SourceVersion},
	interface::{
		catalog::{dictionary::Dictionary, flow::OperatorId, id::ViewId},
		change::{Change, Diff},
		store::{MultiVersionRow, RowLimit, WalkStep},
	},
	key::{
		any::TaggedKey,
		bound::TaggedKeyBoundRange,
		operator::state::{GroupStateKey, GroupStateRange},
	},
	return_internal_error,
};
use reifydb_flow::txn::{Emit, Find, FlowBatch, FlowGet, Intern, Range, Resolve};
use reifydb_runtime::context::{clock::Clock, transaction::TransactionContext};
use reifydb_store_operator::store::OperatorStore;
use reifydb_transaction::{
	interceptor::{
		WithInterceptors,
		authentication::{AuthenticationPostCreateInterceptor, AuthenticationPreDeleteInterceptor},
		chain::InterceptorChain as Chain,
		dictionary::{
			DictionaryPostCreateInterceptor, DictionaryPostUpdateInterceptor,
			DictionaryPreDeleteInterceptor, DictionaryPreUpdateInterceptor,
		},
		dictionary_row::{
			DictionaryRowInterceptor, DictionaryRowPostDeleteInterceptor,
			DictionaryRowPostInsertInterceptor, DictionaryRowPostUpdateInterceptor,
			DictionaryRowPreDeleteInterceptor, DictionaryRowPreInsertInterceptor,
			DictionaryRowPreUpdateInterceptor,
		},
		granted_role::{GrantedRolePostCreateInterceptor, GrantedRolePreDeleteInterceptor},
		identity::{IdentityPostCreateInterceptor, IdentityPreDeleteInterceptor},
		identity_attribute::{IdentityAttributePostCreateInterceptor, IdentityAttributePreDeleteInterceptor},
		identity_attribute_value::{
			IdentityAttributeValuePostCreateInterceptor, IdentityAttributeValuePreDeleteInterceptor,
		},
		interceptors::Interceptors,
		namespace::{
			NamespacePostCreateInterceptor, NamespacePostUpdateInterceptor, NamespacePreDeleteInterceptor,
			NamespacePreUpdateInterceptor,
		},
		ringbuffer::{
			RingBufferPostCreateInterceptor, RingBufferPostUpdateInterceptor,
			RingBufferPreDeleteInterceptor, RingBufferPreUpdateInterceptor,
		},
		ringbuffer_row::{
			RingBufferRowPostDeleteInterceptor, RingBufferRowPostInsertInterceptor,
			RingBufferRowPostUpdateInterceptor, RingBufferRowPreDeleteInterceptor,
			RingBufferRowPreInsertInterceptor, RingBufferRowPreUpdateInterceptor,
		},
		role::{RolePostCreateInterceptor, RolePreDeleteInterceptor},
		series::{
			SeriesPostCreateInterceptor, SeriesPostUpdateInterceptor, SeriesPreDeleteInterceptor,
			SeriesPreUpdateInterceptor,
		},
		series_row::{
			SeriesRowPostDeleteInterceptor, SeriesRowPostInsertInterceptor, SeriesRowPostUpdateInterceptor,
			SeriesRowPreDeleteInterceptor, SeriesRowPreInsertInterceptor, SeriesRowPreUpdateInterceptor,
		},
		table::{
			TablePostCreateInterceptor, TablePostUpdateInterceptor, TablePreDeleteInterceptor,
			TablePreUpdateInterceptor,
		},
		table_row::{
			TableRowPostDeleteInterceptor, TableRowPostInsertInterceptor, TableRowPostUpdateInterceptor,
			TableRowPreDeleteInterceptor, TableRowPreInsertInterceptor, TableRowPreUpdateInterceptor,
		},
		transaction::PostCommitInterceptor,
		view::{
			ViewPostCreateInterceptor, ViewPostUpdateInterceptor, ViewPreDeleteInterceptor,
			ViewPreUpdateInterceptor,
		},
	},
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
use tracing::instrument;

use crate::{
	operator::{TimedOutput, metrics::ReadTotals, sink::DurableSink},
	timer::{Timer, TimerDue},
	transaction::{
		DeferredParams, FlowTransaction, LookupAt, LookupContext, ViewLayers,
		dictionary::DictionaryExtension,
		pending_get,
		read::{OperatorStateRangeIter, ReadFrom, flow_merge_pending_iterator, range_read_from, read_from},
		scope::{OperatorScope, operator_state_coordinates},
		substrate::FlowSubstrate,
	},
};

pub struct DeferredTransaction {
	pub ctx: Arc<TransactionContext>,
	pub version: CommitVersion,
	pub snapshot: CommitVersion,
	pub pending: Pending,
	pub query: Option<MultiReadTransaction>,
	pub state_query: Option<MultiReadTransaction>,
	pub catalog: Catalog,
	pub interceptors: Interceptors,
	pub emitted: bool,
	pub captured: Option<Vec<(ViewId, Diff)>>,
	pub armed: Vec<TimerDue>,
	pub read_totals: HashMap<OperatorId, ReadTotals>,
	pub clock: Clock,

	pub batch_time: Option<DateTime>,

	pub flow_watermark: Option<DateTime>,

	pub source_watermark_cache: HashMap<OperatorId, i64>,

	pub row_shape_cache: HashMap<OperatorId, HashMap<EncodedKey, RowShape>>,

	pub substrate: FlowSubstrate,

	pub lookup: Option<LookupContext>,

	#[cfg(test)]
	pub storage_counts: StorageCounts,
}

#[cfg(test)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct StorageCounts {
	pub get_many_calls: usize,
	pub state_fetch_calls: usize,
	pub ranges: usize,
}

impl DeferredTransaction {
	#[instrument(name = "flow::transaction::deferred", level = "debug", skip(params), fields(version = params.version.0))]
	pub fn new(params: DeferredParams) -> Self {
		let mut query = params.query;
		if let Some(query) = query.as_mut() {
			query.read_as_of_version_inclusive(params.version);
		}

		Self {
			ctx: params.ctx,
			version: params.version,
			snapshot: params.version,
			pending: params.pending,
			query,
			state_query: params.state_query,
			catalog: params.catalog,
			interceptors: params.interceptors,
			emitted: false,
			captured: None,
			armed: Vec::new(),
			read_totals: HashMap::new(),
			clock: params.clock,
			batch_time: None,
			flow_watermark: None,
			source_watermark_cache: HashMap::new(),
			row_shape_cache: HashMap::new(),
			substrate: params.substrate,
			lookup: params.lookup,
			#[cfg(test)]
			storage_counts: StorageCounts::default(),
		}
	}

	pub fn take_read_totals(&mut self) -> HashMap<OperatorId, ReadTotals> {
		take(&mut self.read_totals)
	}

	pub fn capture_emits(&mut self) {
		self.captured.get_or_insert_with(Vec::new);
	}

	pub fn take_emits(&mut self, view: ViewId) -> Vec<Diff> {
		let Some(captured) = &mut self.captured else {
			return Vec::new();
		};
		let (taken, kept): (Vec<_>, Vec<_>) = captured.drain(..).partition(|(emitted, _)| *emitted == view);
		*captured = kept;
		taken.into_iter().map(|(_, diff)| diff).collect()
	}
}

const NO_OPERATOR_STORE: &str = "flow transaction was built without an operator store";
const NO_READ_TRANSACTION: &str = "flow transaction was built without a read transaction";
const UNDECODABLE_KEY: &str = "a key routed to the multi store must decode";

pub(crate) fn deferred_storage_get(
	ctx: &TransactionContext,
	operators: Option<&OperatorStore>,
	query: Option<&MultiReadTransaction>,
	state_query: Option<&MultiReadTransaction>,
	keys: &[EncodedKey],
) -> Result<Vec<Option<EncodedBytes>>, ValueError> {
	let mut rows = vec![None; keys.len()];
	let mut operator_state: BTreeMap<OperatorId, (Vec<usize>, Vec<GroupStateKey>)> = BTreeMap::new();
	let (mut state_slots, mut state_keys) = (Vec::new(), Vec::new());
	let (mut query_slots, mut query_keys) = (Vec::new(), Vec::new());
	for (slot, key) in keys.iter().enumerate() {
		match read_from(key) {
			ReadFrom::OperatorState => {
				let OperatorScope {
					operator,
					inner,
				} = operator_state_coordinates(key)
					.expect("an OperatorState-routed key must carry an operator id");
				let (slots, grouped) = operator_state.entry(operator).or_default();
				slots.push(slot);
				grouped.push(GroupStateKey::bound_unchecked(inner));
			}
			ReadFrom::StateQuery | ReadFrom::OwnedRow => {
				state_slots.push(slot);
				state_keys.push(TaggedKey::decode(key).expect(UNDECODABLE_KEY));
			}
			ReadFrom::Query => {
				query_slots.push(slot);
				query_keys.push(TaggedKey::decode(key).expect(UNDECODABLE_KEY));
			}
		}
	}
	for (operator, (slots, grouped)) in operator_state {
		let found = operators.expect(NO_OPERATOR_STORE).state_get(operator, &grouped)?;
		for (slot, row) in slots.into_iter().zip(found) {
			rows[slot] = row.map(EncodedPodRow::into_bytes);
		}
	}
	for (read, slots, tagged) in [(state_query, state_slots, state_keys), (query, query_slots, query_keys)] {
		if tagged.is_empty() {
			continue;
		}
		for (slot, value) in slots.into_iter().zip(read.expect(NO_READ_TRANSACTION).get(ctx, &tagged)?) {
			rows[slot] = value.map(|value| value.into_multi_version_row().bytes);
		}
	}
	Ok(rows)
}

pub(crate) fn deferred_storage_range<'a>(
	ctx: &Arc<TransactionContext>,
	operators: Option<&OperatorStore>,
	query: Option<&'a MultiReadTransaction>,
	state_query: Option<&'a MultiReadTransaction>,
	version: CommitVersion,
	range: TaggedKeyBoundRange,
	scope: RangeScope,
	step: WalkStep,
) -> Box<dyn Iterator<Item = Result<MultiVersionRow<TaggedKey>, ValueError>> + Send + 'a> {
	let target = match range_read_from(&range) {
		ReadFrom::OperatorState => {
			return Box::new(OperatorStateRangeIter::new(
				operators.expect(NO_OPERATOR_STORE).clone(),
				range,
				step,
				version,
			));
		}
		ReadFrom::StateQuery | ReadFrom::OwnedRow => state_query,
		ReadFrom::Query => query,
	};
	Box::new(target.expect(NO_READ_TRANSACTION).range(ctx, range, scope, step.entries() as usize))
}

pub(crate) fn deferred_fetch_state(
	operators: Option<&OperatorStore>,
	id: OperatorId,
	keys: &[GroupStateKey],
) -> Result<Vec<Option<EncodedBytes>>, ValueError> {
	if keys.is_empty() {
		return Ok(Vec::new());
	}
	Ok(operators
		.expect(NO_OPERATOR_STORE)
		.state_get(id, keys)?
		.into_iter()
		.map(|row| row.map(EncodedPodRow::into_bytes))
		.collect())
}

impl FlowTransaction for DeferredTransaction {
	fn version(&self) -> CommitVersion {
		self.version
	}

	fn snapshot_version(&self) -> CommitVersion {
		self.snapshot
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

	fn armed_mut(&mut self) -> &mut Vec<TimerDue> {
		&mut self.armed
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
	) -> Result<Option<TimedOutput>, ValueError> {
		sink.on_timer(self, timer)
	}

	fn storage_get_many(&mut self, keys: &[EncodedKey]) -> Result<Vec<Option<EncodedBytes>>, ValueError> {
		#[cfg(test)]
		{
			self.storage_counts.get_many_calls += 1;
		}
		deferred_storage_get(
			&self.ctx,
			self.substrate.operators.as_ref(),
			self.query.as_ref(),
			self.state_query.as_ref(),
			keys,
		)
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
	fn emit(&mut self, view: ViewId, diff: Diff) -> Result<(), ValueError> {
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

macro_rules! interceptor_method {
	($method:ident, $field:ident, $trait_name:ident) => {
		fn $method(&mut self) -> &mut Chain<dyn $trait_name + Send + Sync> {
			&mut self.interceptors.$field
		}
	};
}

impl WithInterceptors for DeferredTransaction {
	interceptor_method!(table_row_pre_insert_interceptors, table_row_pre_insert, TableRowPreInsertInterceptor);
	interceptor_method!(table_row_post_insert_interceptors, table_row_post_insert, TableRowPostInsertInterceptor);
	interceptor_method!(table_row_pre_update_interceptors, table_row_pre_update, TableRowPreUpdateInterceptor);
	interceptor_method!(table_row_post_update_interceptors, table_row_post_update, TableRowPostUpdateInterceptor);
	interceptor_method!(table_row_pre_delete_interceptors, table_row_pre_delete, TableRowPreDeleteInterceptor);
	interceptor_method!(table_row_post_delete_interceptors, table_row_post_delete, TableRowPostDeleteInterceptor);

	interceptor_method!(
		ringbuffer_row_pre_insert_interceptors,
		ringbuffer_row_pre_insert,
		RingBufferRowPreInsertInterceptor
	);
	interceptor_method!(
		ringbuffer_row_post_insert_interceptors,
		ringbuffer_row_post_insert,
		RingBufferRowPostInsertInterceptor
	);
	interceptor_method!(
		ringbuffer_row_pre_update_interceptors,
		ringbuffer_row_pre_update,
		RingBufferRowPreUpdateInterceptor
	);
	interceptor_method!(
		ringbuffer_row_post_update_interceptors,
		ringbuffer_row_post_update,
		RingBufferRowPostUpdateInterceptor
	);
	interceptor_method!(
		ringbuffer_row_pre_delete_interceptors,
		ringbuffer_row_pre_delete,
		RingBufferRowPreDeleteInterceptor
	);
	interceptor_method!(
		ringbuffer_row_post_delete_interceptors,
		ringbuffer_row_post_delete,
		RingBufferRowPostDeleteInterceptor
	);

	interceptor_method!(post_commit_interceptors, post_commit, PostCommitInterceptor);

	interceptor_method!(namespace_post_create_interceptors, namespace_post_create, NamespacePostCreateInterceptor);
	interceptor_method!(namespace_pre_update_interceptors, namespace_pre_update, NamespacePreUpdateInterceptor);
	interceptor_method!(namespace_post_update_interceptors, namespace_post_update, NamespacePostUpdateInterceptor);
	interceptor_method!(namespace_pre_delete_interceptors, namespace_pre_delete, NamespacePreDeleteInterceptor);

	interceptor_method!(table_post_create_interceptors, table_post_create, TablePostCreateInterceptor);
	interceptor_method!(table_pre_update_interceptors, table_pre_update, TablePreUpdateInterceptor);
	interceptor_method!(table_post_update_interceptors, table_post_update, TablePostUpdateInterceptor);
	interceptor_method!(table_pre_delete_interceptors, table_pre_delete, TablePreDeleteInterceptor);

	interceptor_method!(view_post_create_interceptors, view_post_create, ViewPostCreateInterceptor);
	interceptor_method!(view_pre_update_interceptors, view_pre_update, ViewPreUpdateInterceptor);
	interceptor_method!(view_post_update_interceptors, view_post_update, ViewPostUpdateInterceptor);
	interceptor_method!(view_pre_delete_interceptors, view_pre_delete, ViewPreDeleteInterceptor);

	interceptor_method!(
		ringbuffer_post_create_interceptors,
		ringbuffer_post_create,
		RingBufferPostCreateInterceptor
	);
	interceptor_method!(ringbuffer_pre_update_interceptors, ringbuffer_pre_update, RingBufferPreUpdateInterceptor);
	interceptor_method!(
		ringbuffer_post_update_interceptors,
		ringbuffer_post_update,
		RingBufferPostUpdateInterceptor
	);
	interceptor_method!(ringbuffer_pre_delete_interceptors, ringbuffer_pre_delete, RingBufferPreDeleteInterceptor);

	interceptor_method!(
		dictionary_row_pre_insert_interceptors,
		dictionary_row_pre_insert,
		DictionaryRowPreInsertInterceptor
	);
	interceptor_method!(
		dictionary_row_post_insert_interceptors,
		dictionary_row_post_insert,
		DictionaryRowPostInsertInterceptor
	);
	interceptor_method!(
		dictionary_row_pre_update_interceptors,
		dictionary_row_pre_update,
		DictionaryRowPreUpdateInterceptor
	);
	interceptor_method!(
		dictionary_row_post_update_interceptors,
		dictionary_row_post_update,
		DictionaryRowPostUpdateInterceptor
	);
	interceptor_method!(
		dictionary_row_pre_delete_interceptors,
		dictionary_row_pre_delete,
		DictionaryRowPreDeleteInterceptor
	);
	interceptor_method!(
		dictionary_row_post_delete_interceptors,
		dictionary_row_post_delete,
		DictionaryRowPostDeleteInterceptor
	);

	interceptor_method!(
		dictionary_post_create_interceptors,
		dictionary_post_create,
		DictionaryPostCreateInterceptor
	);
	interceptor_method!(dictionary_pre_update_interceptors, dictionary_pre_update, DictionaryPreUpdateInterceptor);
	interceptor_method!(
		dictionary_post_update_interceptors,
		dictionary_post_update,
		DictionaryPostUpdateInterceptor
	);
	interceptor_method!(dictionary_pre_delete_interceptors, dictionary_pre_delete, DictionaryPreDeleteInterceptor);

	interceptor_method!(series_row_pre_insert_interceptors, series_row_pre_insert, SeriesRowPreInsertInterceptor);
	interceptor_method!(
		series_row_post_insert_interceptors,
		series_row_post_insert,
		SeriesRowPostInsertInterceptor
	);
	interceptor_method!(series_row_pre_update_interceptors, series_row_pre_update, SeriesRowPreUpdateInterceptor);
	interceptor_method!(
		series_row_post_update_interceptors,
		series_row_post_update,
		SeriesRowPostUpdateInterceptor
	);
	interceptor_method!(series_row_pre_delete_interceptors, series_row_pre_delete, SeriesRowPreDeleteInterceptor);
	interceptor_method!(
		series_row_post_delete_interceptors,
		series_row_post_delete,
		SeriesRowPostDeleteInterceptor
	);

	interceptor_method!(series_post_create_interceptors, series_post_create, SeriesPostCreateInterceptor);
	interceptor_method!(series_pre_update_interceptors, series_pre_update, SeriesPreUpdateInterceptor);
	interceptor_method!(series_post_update_interceptors, series_post_update, SeriesPostUpdateInterceptor);
	interceptor_method!(series_pre_delete_interceptors, series_pre_delete, SeriesPreDeleteInterceptor);

	interceptor_method!(identity_post_create_interceptors, identity_post_create, IdentityPostCreateInterceptor);
	interceptor_method!(identity_pre_delete_interceptors, identity_pre_delete, IdentityPreDeleteInterceptor);
	interceptor_method!(
		identity_attribute_post_create_interceptors,
		identity_attribute_post_create,
		IdentityAttributePostCreateInterceptor
	);
	interceptor_method!(
		identity_attribute_pre_delete_interceptors,
		identity_attribute_pre_delete,
		IdentityAttributePreDeleteInterceptor
	);
	interceptor_method!(
		identity_attribute_value_post_create_interceptors,
		identity_attribute_value_post_create,
		IdentityAttributeValuePostCreateInterceptor
	);
	interceptor_method!(
		identity_attribute_value_pre_delete_interceptors,
		identity_attribute_value_pre_delete,
		IdentityAttributeValuePreDeleteInterceptor
	);

	interceptor_method!(role_post_create_interceptors, role_post_create, RolePostCreateInterceptor);
	interceptor_method!(role_pre_delete_interceptors, role_pre_delete, RolePreDeleteInterceptor);
	interceptor_method!(
		granted_role_post_create_interceptors,
		granted_role_post_create,
		GrantedRolePostCreateInterceptor
	);
	interceptor_method!(
		granted_role_pre_delete_interceptors,
		granted_role_pre_delete,
		GrantedRolePreDeleteInterceptor
	);
	interceptor_method!(
		authentication_post_create_interceptors,
		authentication_post_create,
		AuthenticationPostCreateInterceptor
	);
	interceptor_method!(
		authentication_pre_delete_interceptors,
		authentication_pre_delete,
		AuthenticationPreDeleteInterceptor
	);
}

#[cfg(test)]
mod tests {
	use std::sync::Arc;

	use arrow_array::{ArrayRef, Int32Array, RecordBatch};
	use reifydb_core::{
		interface::catalog::storage::StorageId,
		key::row::{RowKey, RowKeyRange},
		value::batch::empty_batch,
	};
	use reifydb_test_harness::engine::TestEngine;
	use reifydb_value::{util::cowvec::CowVec, value::row_number::RowNumber};

	use super::*;
	use crate::transaction::tests::FlowTxn;

	#[test]
	fn a_forward_range_sees_pending_rows_in_key_order() {
		// A range skipping pending writes would miss rows the same step just wrote.
		let engine = TestEngine::new();
		let mut txn = engine.flow_txn().clock_millis(0).deferred();
		let storage = StorageId::from(ViewId(1));
		let row = |row: u64| EncodedBytes(CowVec::new(vec![row as u8]));
		FlowBatch::set(
			&mut txn,
			vec![RowKey::encoded(storage, RowNumber(2)), RowKey::encoded(storage, RowNumber(1))],
			vec![row(2), row(1)],
		)
		.unwrap();
		let rows: Vec<EncodedBytes> = Range::range(&mut txn, RowKeyRange::storage_scan(storage), 16)
			.unwrap()
			.map(|found| found.unwrap().bytes)
			.collect();
		assert_eq!(rows, vec![row(2), row(1)], "row keys encode the row number descending");
	}

	#[test]
	fn a_reverse_range_sees_pending_rows_oldest_first() {
		// The ring picks its eviction victims here, so pending rows out of order would evict the newest row.
		let engine = TestEngine::new();
		let mut txn = engine.flow_txn().clock_millis(0).deferred();
		let storage = StorageId::from(ViewId(1));
		let row = |row: u64| EncodedBytes(CowVec::new(vec![row as u8]));
		FlowBatch::set(
			&mut txn,
			vec![RowKey::encoded(storage, RowNumber(2)), RowKey::encoded(storage, RowNumber(1))],
			vec![row(2), row(1)],
		)
		.unwrap();
		let rows: Vec<EncodedBytes> = Range::range_rev(&mut txn, RowKeyRange::storage_scan(storage), 16)
			.unwrap()
			.map(|found| found.unwrap().bytes)
			.collect();
		assert_eq!(rows, vec![row(1), row(2)], "a reverse range walks the row numbers upward");
	}

	#[test]
	fn emit_marks_the_transaction_only_for_a_diff_with_rows() {
		// The flag decides whether a step commits; emit owns that rule because an emitter may send an empty
		// diff, and an empty diff that set the flag would commit a step that changed nothing.
		let engine = TestEngine::new();
		let mut txn = engine.flow_txn().clock_millis(0).deferred();

		txn.emit(ViewId(1), Diff::insert(empty_batch())).unwrap();
		assert!(!txn.emitted, "an empty diff must not mark the transaction emitted");

		let column: ArrayRef = Arc::new(Int32Array::from(vec![1]));
		txn.emit(ViewId(1), Diff::insert(RecordBatch::try_from_iter([("c", column)]).unwrap())).unwrap();
		assert!(txn.emitted, "a diff with a row must mark the transaction emitted");
	}
}
