// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{borrow::Borrow, sync::Arc};

use reifydb_codec::{
	key::encoded::{EncodedKey, EncodedKeyRange},
	row::pod::EncodedPodRow,
};
use reifydb_core::{interface::operator::FlowCheckpoint, wal::lsn::Lsn};
use reifydb_model::{
	common::CommitVersion,
	interface::catalog::flow::{FlowId, OperatorId},
	key::operator::state::GroupStateKey,
	metrics::collect::MetricsCollector,
};
#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
use reifydb_store_api::operator::types::DropMarker;
use reifydb_store_api::operator::{
	error::StoreOperatorError,
	types::{OperatorBatch, Scan},
};

use crate::{
	persistent::{Apply, Checkpoint, Enumerate, Fetch, Measure, Page, Persistent, PersistentTier},
	types::FlushBatch,
};

impl Persistent for PersistentTier {
	fn metrics_collectors(&self) -> Vec<Arc<dyn MetricsCollector>> {
		match self {
			#[cfg(all(any(test, feature = "testing"), feature = "sqlite", not(target_arch = "wasm32")))]
			PersistentTier::Testing(testing) => Persistent::metrics_collectors(testing),
			#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
			PersistentTier::Sqlite(storage) => storage.metrics_collectors(),
			#[cfg(not(all(feature = "sqlite", not(target_arch = "wasm32"))))]
			_ => match *self {},
		}
	}
}

#[cfg_attr(not(all(feature = "sqlite", not(target_arch = "wasm32"))), allow(unused_variables))]
impl Fetch for PersistentTier {
	fn get<Q: Borrow<GroupStateKey>>(
		&self,
		operator: OperatorId,
		keys: &[Q],
	) -> Result<Vec<Option<EncodedPodRow>>, StoreOperatorError> {
		match self {
			#[cfg(all(any(test, feature = "testing"), feature = "sqlite", not(target_arch = "wasm32")))]
			PersistentTier::Testing(testing) => Fetch::get(testing, operator, keys),
			#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
			PersistentTier::Sqlite(storage) => {
				let refs: Vec<&EncodedKey> = keys.iter().map(|key| key.borrow().as_encoded()).collect();
				storage.get(operator, &refs)
			}
			#[cfg(not(all(feature = "sqlite", not(target_arch = "wasm32"))))]
			_ => match *self {},
		}
	}
}

#[cfg_attr(not(all(feature = "sqlite", not(target_arch = "wasm32"))), allow(unused_variables))]
impl Page for PersistentTier {
	fn ranges_batch(
		&self,
		operator: OperatorId,
		ranges: &[EncodedKeyRange],
		after: Option<&EncodedKey>,
		limit: u64,
		scan: Scan,
	) -> Result<OperatorBatch, StoreOperatorError> {
		match self {
			#[cfg(all(any(test, feature = "testing"), feature = "sqlite", not(target_arch = "wasm32")))]
			PersistentTier::Testing(testing) => Page::ranges_batch(testing, operator, ranges, after, limit, scan),
			#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
			PersistentTier::Sqlite(storage) => storage.ranges_batch(operator, ranges, after, limit, scan),
			#[cfg(not(all(feature = "sqlite", not(target_arch = "wasm32"))))]
			_ => match *self {},
		}
	}
}

#[cfg_attr(not(all(feature = "sqlite", not(target_arch = "wasm32"))), allow(unused_variables))]
impl Measure for PersistentTier {
	fn state_exists<Q: Borrow<GroupStateKey>>(
		&self,
		operator: OperatorId,
		keys: &[Q],
	) -> Result<Vec<bool>, StoreOperatorError> {
		match self {
			#[cfg(all(any(test, feature = "testing"), feature = "sqlite", not(target_arch = "wasm32")))]
			PersistentTier::Testing(testing) => Measure::state_exists(testing, operator, keys),
			#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
			PersistentTier::Sqlite(storage) => {
				let refs: Vec<&EncodedKey> = keys.iter().map(|key| key.borrow().as_encoded()).collect();
				storage.state_exists(operator, &refs)
			}
			#[cfg(not(all(feature = "sqlite", not(target_arch = "wasm32"))))]
			_ => match *self {},
		}
	}
}

#[cfg_attr(not(all(feature = "sqlite", not(target_arch = "wasm32"))), allow(unused_variables))]
impl Enumerate for PersistentTier {
	fn operators(&self) -> Result<Vec<OperatorId>, StoreOperatorError> {
		match self {
			#[cfg(all(any(test, feature = "testing"), feature = "sqlite", not(target_arch = "wasm32")))]
			PersistentTier::Testing(testing) => Enumerate::operators(testing),
			#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
			PersistentTier::Sqlite(storage) => storage.occupied_operators(),
			#[cfg(not(all(feature = "sqlite", not(target_arch = "wasm32"))))]
			_ => match *self {},
		}
	}

	fn state_keys(
		&self,
		operator: OperatorId,
		after: Option<&EncodedKey>,
		limit: usize,
	) -> Result<Vec<EncodedKey>, StoreOperatorError> {
		match self {
			#[cfg(all(any(test, feature = "testing"), feature = "sqlite", not(target_arch = "wasm32")))]
			PersistentTier::Testing(testing) => Enumerate::state_keys(testing, operator, after, limit),
			#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
			PersistentTier::Sqlite(storage) => storage.state_keys(operator, after, limit),
			#[cfg(not(all(feature = "sqlite", not(target_arch = "wasm32"))))]
			_ => match *self {},
		}
	}

	fn state_key_count(&self, operator: OperatorId) -> Result<u64, StoreOperatorError> {
		match self {
			#[cfg(all(any(test, feature = "testing"), feature = "sqlite", not(target_arch = "wasm32")))]
			PersistentTier::Testing(testing) => Enumerate::state_key_count(testing, operator),
			#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
			PersistentTier::Sqlite(storage) => storage.state_key_count(operator),
			#[cfg(not(all(feature = "sqlite", not(target_arch = "wasm32"))))]
			_ => match *self {},
		}
	}
}

#[cfg_attr(not(all(feature = "sqlite", not(target_arch = "wasm32"))), allow(unused_variables))]
impl Checkpoint for PersistentTier {
	fn checkpoint_get(&self, flow: FlowId) -> Result<Option<FlowCheckpoint>, StoreOperatorError> {
		match self {
			#[cfg(all(any(test, feature = "testing"), feature = "sqlite", not(target_arch = "wasm32")))]
			PersistentTier::Testing(testing) => Checkpoint::checkpoint_get(testing, flow),
			#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
			PersistentTier::Sqlite(storage) => storage.checkpoint_get(flow),
			#[cfg(not(all(feature = "sqlite", not(target_arch = "wasm32"))))]
			_ => match *self {},
		}
	}

	fn checkpoint_set(&self, flow: FlowId, checkpoint: FlowCheckpoint) -> Result<(), StoreOperatorError> {
		match self {
			#[cfg(all(any(test, feature = "testing"), feature = "sqlite", not(target_arch = "wasm32")))]
			PersistentTier::Testing(testing) => Checkpoint::checkpoint_set(testing, flow, checkpoint),
			#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
			PersistentTier::Sqlite(storage) => {
				let mut batch = FlushBatch::default();
				batch.checkpoints.insert(flow, Some(checkpoint));
				storage.flush_batch(&batch);
				Ok(())
			}
			#[cfg(not(all(feature = "sqlite", not(target_arch = "wasm32"))))]
			_ => match *self {},
		}
	}

	fn checkpoint_remove(&self, flow: FlowId) -> Result<(), StoreOperatorError> {
		match self {
			#[cfg(all(any(test, feature = "testing"), feature = "sqlite", not(target_arch = "wasm32")))]
			PersistentTier::Testing(testing) => Checkpoint::checkpoint_remove(testing, flow),
			#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
			PersistentTier::Sqlite(storage) => {
				let mut batch = FlushBatch::default();
				batch.checkpoints.insert(flow, None);
				storage.flush_batch(&batch);
				Ok(())
			}
			#[cfg(not(all(feature = "sqlite", not(target_arch = "wasm32"))))]
			_ => match *self {},
		}
	}

	fn lowest_checkpoint(&self) -> Result<Option<CommitVersion>, StoreOperatorError> {
		match self {
			#[cfg(all(any(test, feature = "testing"), feature = "sqlite", not(target_arch = "wasm32")))]
			PersistentTier::Testing(testing) => Checkpoint::lowest_checkpoint(testing),
			#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
			PersistentTier::Sqlite(storage) => storage.lowest_checkpoint(),
			#[cfg(not(all(feature = "sqlite", not(target_arch = "wasm32"))))]
			_ => match *self {},
		}
	}

	fn lowest_checkpoint_lsn(&self) -> Result<Option<Lsn>, StoreOperatorError> {
		match self {
			#[cfg(all(any(test, feature = "testing"), feature = "sqlite", not(target_arch = "wasm32")))]
			PersistentTier::Testing(testing) => Checkpoint::lowest_checkpoint_lsn(testing),
			#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
			PersistentTier::Sqlite(storage) => storage.lowest_checkpoint_lsn(),
			#[cfg(not(all(feature = "sqlite", not(target_arch = "wasm32"))))]
			_ => match *self {},
		}
	}

	fn checkpoint_list(&self) -> Result<Vec<FlowId>, StoreOperatorError> {
		match self {
			#[cfg(all(any(test, feature = "testing"), feature = "sqlite", not(target_arch = "wasm32")))]
			PersistentTier::Testing(testing) => Checkpoint::checkpoint_list(testing),
			#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
			PersistentTier::Sqlite(storage) => storage.checkpoint_list(),
			#[cfg(not(all(feature = "sqlite", not(target_arch = "wasm32"))))]
			_ => match *self {},
		}
	}
}

impl PersistentTier {
	pub fn forgets_groups(&self) -> bool {
		#[cfg(all(any(test, feature = "testing"), feature = "sqlite", not(target_arch = "wasm32")))]
		if let PersistentTier::Testing(testing) = self {
			return testing.durable().tier().forgets_groups();
		}
		#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
		if matches!(self, Self::Sqlite(_)) {
			return true;
		}
		false
	}
}

#[cfg_attr(not(all(feature = "sqlite", not(target_arch = "wasm32"))), allow(unused_variables))]
impl Apply for PersistentTier {
	fn apply(&self, batch: &FlushBatch) -> Result<(), StoreOperatorError> {
		match self {
			#[cfg(all(any(test, feature = "testing"), feature = "sqlite", not(target_arch = "wasm32")))]
			PersistentTier::Testing(testing) => Apply::apply(testing, batch),
			#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
			PersistentTier::Sqlite(storage) => {
				storage.flush_batch(batch);
				Ok(())
			}
			#[cfg(not(all(feature = "sqlite", not(target_arch = "wasm32"))))]
			_ => match *self {},
		}
	}

	fn drop_operator(&self, operator: OperatorId) -> Result<(), StoreOperatorError> {
		match self {
			#[cfg(all(any(test, feature = "testing"), feature = "sqlite", not(target_arch = "wasm32")))]
			PersistentTier::Testing(testing) => Apply::drop_operator(testing, operator),
			#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
			PersistentTier::Sqlite(storage) => {
				let mut batch = FlushBatch::default();
				batch.drops.push(DropMarker::OperatorState(operator));
				storage.flush_batch(&batch);
				Ok(())
			}
			#[cfg(not(all(feature = "sqlite", not(target_arch = "wasm32"))))]
			_ => match *self {},
		}
	}
}
