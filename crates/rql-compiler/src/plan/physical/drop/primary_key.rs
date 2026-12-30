// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::error::diagnostic::catalog::namespace_not_found;
use reifydb_rql_plan::{logical, nodes, physical::PhysicalPlan};
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::{error::ValueError, fragment::Fragment, return_error};

use crate::plan::physical::Compiler;

impl Compiler {
	pub(crate) fn compile_drop_primary_key(
		&mut self,
		rx: &mut Transaction<'_>,
		drop: logical::drop::DropPrimaryKeyNode,
	) -> Result<PhysicalPlan, ValueError> {
		let ns_segments: Vec<&str> = drop.table.namespace.iter().map(|n| n.text()).collect();
		let Some(namespace) = self.catalog.find_namespace_by_segments(rx, &ns_segments)? else {
			let ns_name = ns_segments.join("::");
			let ns_fragment = if let Some(n) = drop.table.namespace.first() {
				n.to_owned().with_text(&ns_name)
			} else {
				Fragment::internal("default")
			};
			return_error!(namespace_not_found(ns_fragment, &ns_name));
		};

		Ok(PhysicalPlan::DropPrimaryKey(nodes::drop::DropPrimaryKeyNode {
			namespace,
			table: drop.table.name.to_owned(),
			if_exists: drop.if_exists,
		}))
	}
}
