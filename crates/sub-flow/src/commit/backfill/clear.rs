// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::num::NonZeroU64;

use reifydb_codec::key::encoded::EncodedKey;
use reifydb_core::interface::store::WalkStep;
use reifydb_engine_api::engine::StandardEngine;
use reifydb_flow::txn::FlowBatch;
use reifydb_flow_async::transaction::{FlowTransaction, deferred::DeferredTransaction};
use reifydb_model::{
	flow::dag::FlowDag,
	interface::catalog::config::{ConfigKey, GetConfig},
	internal_err,
	key::{
		ringbuffer::RingBufferMetadataKey,
		row::{
			RowKey,
			partitioned::PartitionedRowKey,
			sorted::{PartitionedSortedViewRowKey, SortedViewRowKey},
		},
		series::{SeriesRowKeyRange, partitioned::PartitionedSeriesRowKeyRange},
	},
};
use reifydb_transaction_api::{
	multi::{RangeScope, lease::VersionLeaseGuard},
	transaction::Transaction,
};
use reifydb_value::{error::ValueError, value::identity::IdentityId};

pub(crate) fn clear_views(
	engine: &StandardEngine,
	txn: &mut DeferredTransaction,
	flow: &FlowDag,
	lease: &VersionLeaseGuard,
	batch_size: NonZeroU64,
	budget: u64,
) -> Result<bool, ValueError> {
	let catalog = engine.catalog();
	let mut query = engine.begin_query_at_version(lease, IdentityId::system())?;
	let mut keys: Vec<EncodedKey> = Vec::new();
	let mut bytes = txn.pending.bytes() as u64;
	let mut finished = true;
	'views: for view in flow.sink_views() {
		let storage = catalog.get_view(&mut Transaction::Query(&mut query), view)?.storage_id();
		let ranges = [
			RowKey::full_scan(storage),
			PartitionedRowKey::full_scan(storage),
			SortedViewRowKey::storage_scan(storage),
			PartitionedSortedViewRowKey::storage_scan(storage),
			SeriesRowKeyRange::full_scan(storage, None),
			PartitionedSeriesRowKeyRange::full_scan(storage),
			RingBufferMetadataKey::full_scan_for_storage(storage),
		];
		for range in ranges {
			for row in txn.range(range, RangeScope::All, WalkStep::of(batch_size.get())) {
				if bytes >= budget {
					finished = false;
					break 'views;
				}
				let key = row?.key.encode();
				bytes += key.len() as u64;
				keys.push(key);
			}
		}
	}
	txn.remove(keys)?;
	Ok(finished)
}

pub(crate) fn query_batch_size(engine: &StandardEngine) -> Result<NonZeroU64, ValueError> {
	match NonZeroU64::new(u64::from(engine.catalog().get_config_uint16(ConfigKey::QueryRowBatchSize))) {
		Some(batch_size) => Ok(batch_size),
		None => internal_err!("QUERY_ROW_BATCH_SIZE is 0, which its config validation rejects"),
	}
}
