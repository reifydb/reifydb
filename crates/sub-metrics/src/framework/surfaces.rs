// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_engine_api::engine::StandardEngine;
use reifydb_model::interface::catalog::id::object::NamespaceId;
use reifydb_value::error::ValueError;

use crate::framework::{
	accumulator::PublishedSurface,
	current::{CurrentCache, CurrentVTable},
	spec::{DomainSpec, MetricsDomain, Surface},
};

pub struct MetricsSurfaces {
	entries: Vec<SurfaceEntry>,
}

struct SurfaceEntry {
	domain: MetricsDomain,
	surface: Surface,
	namespace: NamespaceId,
	cache: CurrentCache,
}

impl MetricsSurfaces {
	pub fn build(specs: impl IntoIterator<Item = DomainSpec>) -> Result<Self, ValueError> {
		let mut entries = Vec::new();
		for spec in specs {
			entries.push(SurfaceEntry {
				domain: spec.domain,
				surface: Surface::Current,
				namespace: spec.namespace,
				cache: CurrentCache::new(spec.columns(Surface::Current))?,
			});
			if spec.has_total {
				entries.push(SurfaceEntry {
					domain: spec.domain,
					surface: Surface::Total,
					namespace: spec.namespace,
					cache: CurrentCache::new(spec.columns(Surface::Total))?,
				});
			}
		}
		Ok(Self {
			entries,
		})
	}

	pub fn cache(&self, domain: MetricsDomain, surface: Surface) -> Option<&CurrentCache> {
		self.entries.iter().find(|e| e.domain == domain && e.surface == surface).map(|e| &e.cache)
	}

	pub fn store(&self, published: PublishedSurface) {
		if let Some(cache) = self.cache(published.domain, published.surface) {
			cache.store(published.layout, published.rows);
		}
	}

	pub fn register_all(&self, engine: &StandardEngine) -> Result<(), ValueError> {
		for entry in &self.entries {
			if entry.domain == MetricsDomain::ProfilerSpans {
				continue;
			}
			engine.register_virtual_table(
				entry.namespace,
				entry.surface.table_name(),
				CurrentVTable::new(entry.cache.clone()),
			)?;
		}
		Ok(())
	}
}
