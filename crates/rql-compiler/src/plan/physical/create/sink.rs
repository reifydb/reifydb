// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog::error::{CatalogError, CatalogObjectKind};
use reifydb_rql_plan::nodes::create::{ConfigPair, CreateSinkNode};
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{error::ValueError, fragment::Fragment};

use crate::plan::{
	logical,
	physical::{Compiler, PhysicalPlan},
};

impl<'bump> Compiler<'bump> {
	pub(crate) fn compile_create_sink(
		&mut self,
		rx: &mut Transaction<'_>,
		create: logical::create::node::CreateSinkNode<'_>,
	) -> Result<PhysicalPlan<'bump>, ValueError> {
		let ns_segments: Vec<&str> = create.name.namespace.iter().map(|n| n.text()).collect();
		let Some(namespace) = self.catalog.find_namespace_by_segments(rx, &ns_segments)? else {
			let ns_fragment = if let Some(n) = create.name.namespace.first() {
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

		let source_ns_segments: Vec<&str> = create.source.namespace.iter().map(|n| n.text()).collect();
		let Some(source_namespace) = self.catalog.find_namespace_by_segments(rx, &source_ns_segments)? else {
			let ns_fragment = if let Some(n) = create.source.namespace.first() {
				let interned = n.to_owned();
				interned.with_text(source_ns_segments.join("::"))
			} else {
				Fragment::internal("default")
			};
			return Err(CatalogError::NotFound {
				kind: CatalogObjectKind::Namespace,
				namespace: source_ns_segments.join("::"),
				name: String::new(),
				fragment: ns_fragment,
			}
			.into());
		};

		let config = create
			.config
			.iter()
			.map(|pair| ConfigPair {
				key: pair.key.to_owned(),
				value: Fragment::internal(pair.value.value().to_string()),
			})
			.collect();

		Ok(PhysicalPlan::CreateSink(CreateSinkNode {
			namespace,
			name: create.name.name.to_owned(),
			source_namespace,
			source_name: create.source.name.to_owned(),
			connector: create.connector.to_owned(),
			config,
		}))
	}
}
