// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog_api::error::{CatalogError, kind::CatalogObjectKind};
use reifydb_rql_plan::{
	error::RqlError,
	logical,
	physical::{CreateDeferredViewNode, PhysicalPlan},
};
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::{error::ValueError, fragment::Fragment};

use crate::plan::physical::Compiler;

impl Compiler {
	pub(crate) fn compile_create_deferred(
		&mut self,
		rx: &mut Transaction<'_>,
		create: logical::create::CreateDeferredViewNode,
	) -> Result<PhysicalPlan, ValueError> {
		let ns_segments: Vec<&str> = create.view.namespace.iter().map(|n| n.text()).collect();
		let Some(namespace) = self.catalog.find_namespace_by_segments(rx, &ns_segments)? else {
			let ns_fragment = if let Some(n) = create.view.namespace.first() {
				let interned = n.to_owned();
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

		let Some(physical_plan) = self.compile(rx, create.as_clause)? else {
			return Err(RqlError::MissingInput {
				operator: "create deferred view",
				fragment: Fragment::internal("create deferred view"),
			}
			.into());
		};

		Ok(PhysicalPlan::CreateDeferredView(CreateDeferredViewNode {
			namespace,
			view: create.view.name.to_owned(),
			if_not_exists: create.if_not_exists,
			columns: create.columns,
			as_clause: Box::new(physical_plan),
			storage_kind: create.storage_kind,
			ttl: create.ttl,
			ttl_eviction: create.ttl_eviction,
		}))
	}
}
