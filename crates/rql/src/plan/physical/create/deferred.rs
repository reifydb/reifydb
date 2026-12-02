// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use PhysicalPlan::CreateDeferredView;
use reifydb_catalog::error::{CatalogError, CatalogObjectKind};
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{error::ValueError, fragment::Fragment};

use crate::plan::{
	logical,
	physical::{Compiler, CreateDeferredViewNode, PhysicalPlan},
};

impl<'bump> Compiler<'bump> {
	pub(crate) fn compile_create_deferred(
		&mut self,
		rx: &mut Transaction<'_>,
		create: logical::create::node::CreateDeferredViewNode<'bump>,
	) -> Result<PhysicalPlan<'bump>, ValueError> {
		let ns_segments: Vec<&str> = create.view.namespace.iter().map(|n| n.text()).collect();
		let Some(namespace) = self.catalog.find_namespace_by_segments(rx, &ns_segments)? else {
			let ns_fragment = if let Some(n) = create.view.namespace.first() {
				let interned = self.interner.intern_fragment(n);
				interned.with_text(ns_segments.join("::"))
			} else {
				Fragment::internal("default")
			};
			return Err(CatalogError::NotFound {
				kind: CatalogObjectKind::Namespace,
				namespace: ns_segments.join("::"),
				name: String::new(),
				fragment: ns_fragment,
			}
			.into());
		};

		let physical_plan = self.compile(rx, create.as_clause)?.unwrap();

		Ok(CreateDeferredView(CreateDeferredViewNode {
			namespace,
			view: self.interner.intern_fragment(&create.view.name),
			if_not_exists: create.if_not_exists,
			columns: create.columns,
			as_clause: self.bump_box(physical_plan),
			storage_kind: create.storage_kind,
			ttl: create.ttl,
			ttl_eviction: create.ttl_eviction,
			persistent: create.persistent,
		}))
	}
}
