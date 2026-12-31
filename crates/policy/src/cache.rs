// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::{
	Arc,
	atomic::{AtomicU64, Ordering},
};

use reifydb_catalog_api::catalog::Catalog;
use reifydb_core::event::catalog::CatalogStamp;
use reifydb_model::{
	common::CommitVersion,
	interface::catalog::policy::PolicyTargetType,
	metrics::{collect::MetricsCollector, sample::MetricsSample},
};
use reifydb_runtime::cache::sync::SyncLru;
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::error::ValueError;

use crate::{
	enforce::{CompiledPolicies, PolicyTarget},
	resolve_policies,
};

#[derive(Clone, PartialEq, Eq, Hash)]
struct PolicyKey {
	namespace: String,
	object: String,
	operation: &'static str,
	target_type: PolicyTargetType,
}

#[derive(Clone)]
struct CachedPolicies {
	stamp: CommitVersion,
	compiled: CompiledPolicies,
}

struct PolicyCacheInner {
	lru: SyncLru<PolicyKey, CachedPolicies>,
	stamp: CatalogStamp,
	hits: AtomicU64,
	misses: AtomicU64,
}

#[derive(Clone)]
pub struct PolicyCache(Arc<PolicyCacheInner>);

impl PolicyCache {
	pub fn new(stamp: CatalogStamp) -> Self {
		Self(Arc::new(PolicyCacheInner {
			lru: SyncLru::new(1024),
			stamp,
			hits: AtomicU64::new(0),
			misses: AtomicU64::new(0),
		}))
	}

	pub(crate) fn get_or_compile(
		&self,
		catalog: &Catalog,
		tx: &mut Transaction<'_>,
		target: &PolicyTarget<'_>,
	) -> Result<CompiledPolicies, ValueError> {
		let key = PolicyKey {
			namespace: target.namespace.to_string(),
			object: target.object.to_string(),
			operation: target.operation,
			target_type: target.target_type,
		};
		let version = tx.version();
		let pending = tx.has_pending_catalog_changes();
		if self.0.stamp.may_read(version, pending)
			&& let Some(entry) =
				self.0.lru.get(&key).filter(|entry| self.0.stamp.may_use(entry.stamp, version))
		{
			self.0.hits.fetch_add(1, Ordering::Relaxed);
			return Ok(entry.compiled);
		}
		self.0.misses.fetch_add(1, Ordering::Relaxed);
		let policies = resolve_policies(
			catalog,
			tx,
			target.namespace,
			target.object,
			target.operation,
			target.target_type,
		)?;
		let compiled = CompiledPolicies::compile(&policies, target)?;
		if self.0.stamp.may_store(version, pending) {
			self.0.lru.put(
				key,
				CachedPolicies {
					stamp: version,
					compiled: compiled.clone(),
				},
			);
		}
		Ok(compiled)
	}

	pub fn clear(&self) {
		self.0.lru.clear();
	}
}

impl MetricsCollector for PolicyCache {
	fn collect(&self, out: &mut Vec<MetricsSample>) {
		out.push(MetricsSample::counter("policy_cache", "hits", self.0.hits.load(Ordering::Relaxed)));
		out.push(MetricsSample::counter("policy_cache", "misses", self.0.misses.load(Ordering::Relaxed)));
	}
}
