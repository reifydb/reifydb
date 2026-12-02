// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use PhysicalPlan::CreateQueue;
use reifydb_core::{error::diagnostic::catalog::namespace_not_found, interface::resolved::ResolvedNamespace};
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{error::ValueError, fragment::Fragment, return_error};

use crate::plan::{
	logical,
	physical::{Compiler, CreateQueueNode, PhysicalPlan},
};

impl<'bump> Compiler<'bump> {
	pub(crate) fn compile_create_queue(
		&mut self,
		rx: &mut Transaction<'_>,
		create: logical::create::node::CreateQueueNode<'_>,
	) -> Result<PhysicalPlan<'bump>, ValueError> {
		let ns_segments: Vec<&str> = create.queue.namespace.iter().map(|n| n.text()).collect();
		let Some(namespace) = self.catalog.find_namespace_by_segments(rx, &ns_segments)? else {
			let ns_fragment = if let Some(n) = create.queue.namespace.first() {
				let interned = self.interner.intern_fragment(n);
				interned.with_text(ns_segments.join("::"))
			} else {
				Fragment::internal("default")
			};
			return_error!(namespace_not_found(ns_fragment, &ns_segments.join("::")));
		};

		let namespace_id = if let Some(n) = create.queue.namespace.first() {
			let interned = self.interner.intern_fragment(n);
			interned.with_text(namespace.name())
		} else {
			Fragment::internal(namespace.name())
		};
		let resolved_namespace = ResolvedNamespace::new(namespace_id, namespace);

		Ok(CreateQueue(CreateQueueNode {
			namespace: resolved_namespace,
			queue: self.interner.intern_fragment(&create.queue.name),
			if_not_exists: create.if_not_exists,
			columns: create.columns,
			partition_by: create.partition_by,
			dispatch: create.dispatch,
			deduplicate: create.deduplicate,
			done: create.done,
			retry: create.retry,
			time: create.time,
		}))
	}
}
