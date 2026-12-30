// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#![cfg_attr(not(debug_assertions), deny(clippy::disallowed_methods))]
#![cfg_attr(debug_assertions, warn(clippy::disallowed_methods))]
#![cfg_attr(not(debug_assertions), deny(warnings))]
#![allow(clippy::tabs_in_doc_comments)]

#[cfg(all(test, reifydb_test_dylib))]
extern crate reifydb_test_dylib;

use std::sync::Arc;

use reifydb_model::{
	interface::version::{ComponentType, HasVersion, SystemVersion},
	metrics::collect::MetricsCollector,
};

pub mod config;
pub mod flush;
pub mod store;
pub mod tier;

use config::SingleStoreConfig;
use reifydb_codec::key::encoded::{EncodedKey, EncodedKeyRange};
use reifydb_core::interface::store::{
	SingleVersionBatch, SingleVersionCommit, SingleVersionGet, SingleVersionRange, SingleVersionRangeRev,
	SingleVersionRow, SingleVersionStore,
};
use reifydb_model::delta::Delta;
use reifydb_runtime::{context::transaction::TransactionContext, shutdown::Shutdown};
use reifydb_value::{error::ValueError, util::cowvec::CowVec};
use reifydb_wal::lsn::Lsn;
use store::{SingleCommitGuard, SinglePersistentProbeMetrics, StandardSingleStore};
use tier::{commit::buffer::SingleCommitMetrics, persistent::SinglePageCacheMetrics};

pub struct SingleStoreVersion;

impl HasVersion for SingleStoreVersion {
	fn version(&self) -> SystemVersion {
		SystemVersion {
			name: env!("CARGO_PKG_NAME")
				.strip_prefix("reifydb-")
				.unwrap_or(env!("CARGO_PKG_NAME"))
				.to_string(),
			version: env!("CARGO_PKG_VERSION").to_string(),
			description: "Single-version storage for OLTP operations without version history".to_string(),
			r#type: ComponentType::Module,
		}
	}
}

#[repr(u8)]
#[derive(Clone)]
pub enum SingleStore {
	Standard(StandardSingleStore) = 0,
}

impl SingleStore {
	pub fn standard(config: SingleStoreConfig) -> Self {
		SingleStore::Standard(StandardSingleStore::new(config).unwrap())
	}
}

impl SingleStore {
	pub fn testing_memory() -> Self {
		SingleStore::Standard(StandardSingleStore::testing_memory())
	}

	pub fn commit(&self) -> Option<&tier::commit::buffer::SingleCommitBufferTier> {
		match self {
			SingleStore::Standard(store) => store.commit(),
		}
	}

	pub fn persistent(&self) -> Option<&tier::persistent::SinglePersistentTier> {
		match self {
			SingleStore::Standard(store) => store.persistent(),
		}
	}

	pub fn commit_metrics(&self) -> Option<SingleCommitMetrics> {
		match self {
			SingleStore::Standard(store) => store.commit_metrics(),
		}
	}

	pub fn persistent_page_cache_metrics(&self) -> Option<SinglePageCacheMetrics> {
		match self {
			SingleStore::Standard(store) => store.persistent_page_cache_metrics(),
		}
	}

	pub fn persistent_probe_metrics(&self) -> Option<SinglePersistentProbeMetrics> {
		match self {
			SingleStore::Standard(store) => store.persistent_probe_metrics(),
		}
	}

	pub fn metrics_collectors(&self) -> Vec<Arc<dyn MetricsCollector>> {
		match self {
			SingleStore::Standard(store) => store.metrics_collectors(),
		}
	}

	pub fn flush_pending_blocking(&self) -> bool {
		match self {
			SingleStore::Standard(store) => store.flush_pending_blocking(),
		}
	}

	pub fn commit_logged(&self, deltas: CowVec<Delta>, lsn: Lsn) -> Result<(), ValueError> {
		match self {
			SingleStore::Standard(store) => store.commit_logged(deltas, lsn),
		}
	}

	pub fn saved_lsn(&self) -> Result<Option<Lsn>, ValueError> {
		match self {
			SingleStore::Standard(store) => store.saved_lsn(),
		}
	}

	pub fn begin_commit(&self) -> SingleCommitGuard {
		match self {
			SingleStore::Standard(store) => store.begin_commit(),
		}
	}
}

impl Shutdown for SingleStore {
	fn shutdown(&self) -> Result<(), ValueError> {
		match self {
			SingleStore::Standard(store) => store.shutdown(),
		}
	}
}

impl SingleVersionGet for SingleStore {
	#[inline]
	fn get(
		&self,
		ctx: &TransactionContext,
		keys: &[EncodedKey],
	) -> Result<Vec<Option<SingleVersionRow>>, ValueError> {
		match self {
			SingleStore::Standard(store) => SingleVersionGet::get(store, ctx, keys),
		}
	}
}

impl SingleVersionCommit for SingleStore {
	#[inline]
	fn commit(&mut self, deltas: CowVec<Delta>) -> Result<(), ValueError> {
		match self {
			SingleStore::Standard(store) => SingleVersionCommit::commit(store, deltas),
		}
	}
}

impl SingleVersionRange for SingleStore {
	#[inline]
	fn range_batch(
		&self,
		ctx: &TransactionContext,
		range: EncodedKeyRange,
		batch_size: u64,
	) -> Result<SingleVersionBatch, ValueError> {
		match self {
			SingleStore::Standard(store) => SingleVersionRange::range_batch(store, ctx, range, batch_size),
		}
	}
}

impl SingleVersionRangeRev for SingleStore {
	#[inline]
	fn range_rev_batch(
		&self,
		ctx: &TransactionContext,
		range: EncodedKeyRange,
		batch_size: u64,
	) -> Result<SingleVersionBatch, ValueError> {
		match self {
			SingleStore::Standard(store) => {
				SingleVersionRangeRev::range_rev_batch(store, ctx, range, batch_size)
			}
		}
	}
}

impl SingleVersionStore for SingleStore {}
