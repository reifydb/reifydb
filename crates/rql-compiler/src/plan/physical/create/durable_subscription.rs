// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog_api::error::{CatalogError, kind::CatalogObjectKind};
use reifydb_rql_plan::{
	error::RqlError,
	logical,
	physical::{PhysicalPlan, create::CreateDurableSubscriptionNode},
};
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::{error::ValueError, fragment::Fragment};

use crate::plan::physical::Compiler;

impl Compiler {
	pub(crate) fn compile_create_durable_subscription(
		&mut self,
		rx: &mut Transaction<'_>,
		create: logical::create::CreateDurableSubscriptionNode,
	) -> Result<PhysicalPlan, ValueError> {
		let ns_segments: Vec<&str> = create.subscription.namespace.iter().map(|n| n.text()).collect();
		let Some(namespace) = self.catalog.find_namespace_by_segments(rx, &ns_segments)? else {
			let ns_fragment = if let Some(n) = create.subscription.namespace.first() {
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
				operator: "create durable subscription",
				fragment: Fragment::internal("create durable subscription"),
			}
			.into());
		};

		Ok(PhysicalPlan::CreateDurableSubscription(CreateDurableSubscriptionNode {
			namespace,
			subscription: create.subscription.name.to_owned(),
			columns: create.columns,
			as_clause: Box::new(physical_plan),
			partition_by: create.partition_by,
			dispatch: create.dispatch,
			done: create.done,
			retry: create.retry,
		}))
	}
}
