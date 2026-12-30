// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_core::event::{
	EventListener,
	catalog::{CatalogChangedEvent, CatalogStamp},
};
use reifydb_policy::cache::PolicyCache;
use reifydb_rql_plan::compile::RqlCompiler;

pub struct PlanCacheListener {
	stamp: CatalogStamp,
	compiler: Arc<dyn RqlCompiler>,
	policies: PolicyCache,
}

impl PlanCacheListener {
	pub fn new(stamp: CatalogStamp, compiler: Arc<dyn RqlCompiler>, policies: PolicyCache) -> Self {
		Self {
			stamp,
			compiler,
			policies,
		}
	}
}

impl EventListener<CatalogChangedEvent> for PlanCacheListener {
	fn on(&self, event: &CatalogChangedEvent) {
		self.stamp.record(*event.version());
		self.compiler.clear();
		self.policies.clear();
	}
}
