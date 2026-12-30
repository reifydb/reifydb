// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::{BTreeMap, HashMap},
	mem::take,
	sync::Arc,
};

use reifydb_catalog_api::catalog::Catalog;
use reifydb_codec::{
	key::encoded::EncodedKey,
	row::{bytes::EncodedBytes, pod::EncodedPodRow, shape::RowShape},
};
use reifydb_core::interface::store::{MultiVersionRow, WalkStep};
use reifydb_model::{
	actors::pending::Pending,
	common::CommitVersion,
	interface::{
		catalog::{flow::OperatorId, id::object::ViewId},
		change::Diff,
	},
	key::{any::TaggedKey, bound::TaggedKeyBoundRange, operator::state::GroupStateKey},
};
use reifydb_runtime::context::{clock::Clock, transaction::TransactionContext};
use reifydb_store_api::operator::store::OperatorStore;
use reifydb_transaction_api::{
	interceptor::interceptors::Interceptors,
	multi::{RangeScope, transaction::read::MultiReadTransaction},
};
use reifydb_value::{error::ValueError, value::datetime::DateTime};
use tracing::instrument;

use crate::{
	operator::metrics::ReadTotals,
	transaction::{
		DeferredParams, LookupContext,
		operator_queue::TxnOperatorQueues,
		read::{OperatorStateRangeIter, ReadFrom, range_read_from, read_from},
		scope::{OperatorScope, operator_state_coordinates},
		source_watermark::Reach,
		substrate::FlowSubstrate,
	},
};

mod interceptors;
mod txn;

const NO_OPERATOR_STORE: &str = "flow transaction was built without an operator store";
const NO_READ_TRANSACTION: &str = "flow transaction was built without a read transaction";
const UNDECODABLE_KEY: &str = "a key routed to the multi store must decode";

pub struct DeferredTransaction {
	pub ctx: Arc<TransactionContext>,
	pub version: CommitVersion,
	pub snapshot: CommitVersion,
	pub position: CommitVersion,
	pub pending: Pending,
	pub query: Option<MultiReadTransaction>,
	pub state_query: Option<MultiReadTransaction>,
	pub catalog: Catalog,
	pub interceptors: Interceptors,
	pub emitted: bool,
	pub captured: Option<Vec<(ViewId, Diff)>>,
	pub operator_queues: TxnOperatorQueues,
	pub read_totals: HashMap<OperatorId, ReadTotals>,
	pub clock: Clock,

	pub batch_time: Option<DateTime>,

	pub flow_watermark: Option<DateTime>,

	pub source_watermark_cache: HashMap<OperatorId, Reach>,

	pub row_shape_cache: HashMap<OperatorId, HashMap<EncodedKey, RowShape>>,

	pub substrate: FlowSubstrate,

	pub lookup: Option<LookupContext>,

	#[cfg(test)]
	pub(crate) storage_counts: tests::StorageCounts,
}

impl DeferredTransaction {
	#[instrument(name = "flow::transaction::deferred", level = "trace", skip(params), fields(version = params.version.0))]
	pub fn new(params: DeferredParams) -> Self {
		let mut query = params.query;
		if let Some(query) = query.as_mut() {
			query.read_as_of_version_inclusive(params.version);
		}

		Self {
			ctx: params.ctx,
			version: params.version,
			snapshot: params.version,
			position: params.version,
			pending: params.pending,
			query,
			state_query: params.state_query,
			catalog: params.catalog,
			interceptors: params.interceptors,
			emitted: false,
			captured: None,
			operator_queues: TxnOperatorQueues::default(),
			read_totals: HashMap::new(),
			clock: params.clock,
			batch_time: None,
			flow_watermark: None,
			source_watermark_cache: HashMap::new(),
			row_shape_cache: HashMap::new(),
			substrate: params.substrate,
			lookup: params.lookup,
			#[cfg(test)]
			storage_counts: tests::StorageCounts::default(),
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

#[cfg(test)]
pub(crate) mod tests;
