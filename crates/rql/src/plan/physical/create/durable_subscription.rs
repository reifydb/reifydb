// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog::{
	catalog::view::ViewColumnToCreate,
	error::{CatalogError, CatalogObjectKind},
};
use reifydb_core::interface::catalog::{
	namespace::Namespace,
	partition::PartitionColumn,
	queue::{QueueDispatch, QueueDone, QueueRetry},
};
use reifydb_rql_frontend::bump::BumpBox;
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{error::ValueError, fragment::Fragment};

use crate::plan::{
	logical,
	physical::{Compiler, PhysicalPlan},
};

#[derive(Debug)]
pub struct CreateDurableSubscriptionNode<'bump> {
	pub namespace: Namespace,
	pub subscription: Fragment,
	pub columns: Vec<ViewColumnToCreate>,
	pub as_clause: BumpBox<'bump, PhysicalPlan<'bump>>,
	pub partition_by: Vec<PartitionColumn>,
	pub dispatch: QueueDispatch,
	pub done: QueueDone,
	pub retry: QueueRetry,
}

impl<'bump> Compiler<'bump> {
	pub(crate) fn compile_create_durable_subscription(
		&mut self,
		rx: &mut Transaction<'_>,
		create: logical::create::node::CreateDurableSubscriptionNode<'bump>,
	) -> Result<PhysicalPlan<'bump>, ValueError> {
		let ns_segments: Vec<&str> = create.subscription.namespace.iter().map(|n| n.text()).collect();
		let Some(namespace) = self.catalog.find_namespace_by_segments(rx, &ns_segments)? else {
			let ns_fragment = if let Some(n) = create.subscription.namespace.first() {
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

		Ok(PhysicalPlan::CreateDurableSubscription(CreateDurableSubscriptionNode {
			namespace,
			subscription: self.interner.intern_fragment(&create.subscription.name),
			columns: create.columns,
			as_clause: self.bump_box(physical_plan),
			partition_by: create.partition_by,
			dispatch: create.dispatch,
			done: create.done,
			retry: create.retry,
		}))
	}
}
