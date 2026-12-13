// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::borrow::Borrow;

#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
use reifydb_codec::key::encoded::EncodedKey;
use reifydb_core::{
	interface::catalog::flow::OperatorId,
	key::operator::state::{GroupStateKey, KeyspaceId},
};
use tracing::instrument;

use crate::{
	error::StoreOperatorError,
	persistent::{Enumerate, Measure, memory::MemoryPersistent},
};

impl Measure for MemoryPersistent {
	#[instrument(name = "store::operator::persistent::memory::state_exists", level = "trace", skip_all)]
	fn state_exists<Q: Borrow<GroupStateKey>>(
		&self,
		operator: OperatorId,
		keys: &[Q],
	) -> Result<Vec<bool>, StoreOperatorError> {
		let rows = self.0.rows.lock();
		let Some(rows) = rows.get(&operator) else {
			return Ok(vec![false; keys.len()]);
		};
		Ok(keys.iter().map(|key| rows.contains_key(key.borrow())).collect())
	}
}

impl MemoryPersistent {
	#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
	#[instrument(name = "store::operator::persistent::memory::state_keys_after", level = "trace", skip_all)]
	pub fn state_keys_after(
		&self,
		operator: OperatorId,
		keyspace: KeyspaceId,
		after: Option<&EncodedKey>,
		limit: u64,
	) -> Vec<EncodedKey> {
		let rows = self.0.rows.lock();
		let Some(rows) = rows.get(&operator) else {
			return Vec::new();
		};
		rows.keys()
			.filter(|key| key.keyspace() == Some(keyspace))
			.filter(|key| after.is_none_or(|after| key.as_encoded() > after))
			.take(usize::try_from(limit).unwrap_or(usize::MAX))
			.map(|key| key.as_encoded().clone())
			.collect()
	}
}

impl Enumerate for MemoryPersistent {
	#[instrument(name = "store::operator::persistent::memory::operators", level = "trace", skip_all)]
	fn operators(&self) -> Result<Vec<OperatorId>, StoreOperatorError> {
		Ok(self.0.rows.lock().keys().copied().collect())
	}

	#[instrument(name = "store::operator::persistent::memory::keyspaces", level = "trace", skip_all)]
	fn keyspaces(&self, operator: OperatorId) -> Result<Vec<KeyspaceId>, StoreOperatorError> {
		let rows = self.0.rows.lock();
		let Some(rows) = rows.get(&operator) else {
			return Ok(Vec::new());
		};
		let mut seen: Vec<KeyspaceId> = rows.keys().filter_map(|key| key.keyspace()).collect();
		seen.sort_unstable();
		seen.dedup();
		Ok(seen)
	}
}
