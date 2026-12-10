// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::error::diagnostic::catalog::{namespace_not_found, table_not_found};
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{error::ValueError, fragment::Fragment, return_error};

use crate::{
	nodes,
	plan::{
		logical,
		physical::{Compiler, PhysicalPlan},
	},
};

impl<'bump> Compiler<'bump> {
	pub(crate) fn compile_drop_source(
		&mut self,
		rx: &mut Transaction<'_>,
		drop: logical::drop::node::DropSourceNode<'_>,
	) -> Result<PhysicalPlan<'bump>, ValueError> {
		let ns_segments: Vec<&str> = drop.source.namespace.iter().map(|n| n.text()).collect();
		let Some(namespace) = self.catalog.find_namespace_by_segments(rx, &ns_segments)? else {
			let ns_name = ns_segments.join("::");
			let ns_fragment = if let Some(n) = drop.source.namespace.first() {
				self.interner.intern_fragment(n).with_text(&ns_name)
			} else {
				Fragment::internal("default")
			};
			return_error!(namespace_not_found(ns_fragment, &ns_name));
		};

		Ok(PhysicalPlan::DropSource(nodes::drop::DropSourceNode {
			if_exists: drop.if_exists,
			namespace,
			name: self.interner.intern_fragment(&drop.source.name),
			cascade: drop.cascade,
		}))
	}

	pub(crate) fn compile_drop_sink(
		&mut self,
		rx: &mut Transaction<'_>,
		drop: logical::drop::node::DropSinkNode<'_>,
	) -> Result<PhysicalPlan<'bump>, ValueError> {
		let ns_segments: Vec<&str> = drop.sink.namespace.iter().map(|n| n.text()).collect();
		let Some(namespace) = self.catalog.find_namespace_by_segments(rx, &ns_segments)? else {
			let ns_name = ns_segments.join("::");
			let ns_fragment = if let Some(n) = drop.sink.namespace.first() {
				self.interner.intern_fragment(n).with_text(&ns_name)
			} else {
				Fragment::internal("default")
			};
			return_error!(namespace_not_found(ns_fragment, &ns_name));
		};

		Ok(PhysicalPlan::DropSink(nodes::drop::DropSinkNode {
			if_exists: drop.if_exists,
			namespace,
			name: self.interner.intern_fragment(&drop.sink.name),
			cascade: drop.cascade,
		}))
	}

	pub(crate) fn compile_drop_binding(
		&mut self,
		rx: &mut Transaction<'_>,
		drop: logical::drop::node::DropBindingNode<'_>,
	) -> Result<PhysicalPlan<'bump>, ValueError> {
		let ns_segments: Vec<&str> = drop.binding.namespace.iter().map(|n| n.text()).collect();
		let Some(namespace) = self.catalog.find_namespace_by_segments(rx, &ns_segments)? else {
			let ns_name = ns_segments.join("::");
			let ns_fragment = if let Some(n) = drop.binding.namespace.first() {
				self.interner.intern_fragment(n).with_text(&ns_name)
			} else {
				Fragment::internal("default")
			};
			return_error!(namespace_not_found(ns_fragment, &ns_name));
		};

		Ok(PhysicalPlan::DropBinding(nodes::drop::DropBindingNode {
			namespace,
			name: self.interner.intern_fragment(&drop.binding.name),
			if_exists: drop.if_exists,
		}))
	}

	pub(crate) fn compile_drop_windowed_view_group(
		&mut self,
		rx: &mut Transaction<'_>,
		drop: logical::drop::node::DropWindowedViewGroupNode<'_>,
	) -> Result<PhysicalPlan<'bump>, ValueError> {
		let ns_segments: Vec<&str> = drop.group.namespace.iter().map(|n| n.text()).collect();
		let Some(namespace) = self.catalog.find_namespace_by_segments(rx, &ns_segments)? else {
			let ns_name = ns_segments.join("::");
			let ns_fragment = if let Some(n) = drop.group.namespace.first() {
				self.interner.intern_fragment(n).with_text(&ns_name)
			} else {
				Fragment::internal("default")
			};
			return_error!(namespace_not_found(ns_fragment, &ns_name));
		};

		Ok(PhysicalPlan::DropWindowedViewGroup(nodes::drop::DropWindowedViewGroupNode {
			if_exists: drop.if_exists,
			namespace,
			group: self.interner.intern_fragment(&drop.group.name),
		}))
	}

	pub(crate) fn compile_drop_durable_subscription(
		&mut self,
		rx: &mut Transaction<'_>,
		drop: logical::drop::node::DropDurableSubscriptionNode<'_>,
	) -> Result<PhysicalPlan<'bump>, ValueError> {
		let ns_segments: Vec<&str> = drop.subscription.namespace.iter().map(|n| n.text()).collect();
		let Some(namespace) = self.catalog.find_namespace_by_segments(rx, &ns_segments)? else {
			let ns_name = ns_segments.join("::");
			let ns_fragment = if let Some(n) = drop.subscription.namespace.first() {
				self.interner.intern_fragment(n).with_text(&ns_name)
			} else {
				Fragment::internal("default")
			};
			return_error!(namespace_not_found(ns_fragment, &ns_name));
		};

		Ok(PhysicalPlan::DropDurableSubscription(nodes::drop::DropDurableSubscriptionNode {
			if_exists: drop.if_exists,
			namespace,
			subscription: self.interner.intern_fragment(&drop.subscription.name),
		}))
	}

	pub(crate) fn compile_drop_relationship(
		&mut self,
		rx: &mut Transaction<'_>,
		drop: logical::drop::node::DropRelationshipNode<'_>,
	) -> Result<PhysicalPlan<'bump>, ValueError> {
		let ns_segments: Vec<&str> = drop.source.namespace.iter().map(|n| n.text()).collect();
		let Some(namespace) = self.catalog.find_namespace_by_segments(rx, &ns_segments)? else {
			let ns_name = ns_segments.join("::");
			let ns_fragment = if let Some(n) = drop.source.namespace.first() {
				self.interner.intern_fragment(n).with_text(&ns_name)
			} else {
				Fragment::internal("default")
			};
			return_error!(namespace_not_found(ns_fragment, &ns_name));
		};

		let Some(table) = self.catalog.find_table_by_name(rx, namespace.id(), drop.source.name.text())? else {
			let table_name = self.interner.intern_fragment(&drop.source.name);
			return_error!(table_not_found(table_name, namespace.name(), drop.source.name.text()));
		};

		Ok(PhysicalPlan::DropRelationship(nodes::drop::DropRelationshipNode {
			namespace: namespace.id(),
			source_table: table.id,
			name: self.interner.intern_fragment(&drop.name),
			if_exists: drop.if_exists,
		}))
	}
}
