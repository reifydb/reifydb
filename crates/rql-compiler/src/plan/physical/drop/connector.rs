// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::{
	error::diagnostic::catalog::{namespace_not_found, table_not_found},
	interface::catalog::{namespace::Namespace, relationship::RelationshipObject},
};
use reifydb_rql_plan::{logical, nodes, physical::PhysicalPlan};
use reifydb_rql_syntax::ast::identifier::MaybeQualifiedTableIdentifier;
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::{error::ValueError, fragment::Fragment, return_error};

use crate::plan::physical::Compiler;

impl Compiler {
	pub(crate) fn compile_drop_source(
		&mut self,
		rx: &mut Transaction<'_>,
		drop: logical::drop::DropSourceNode,
	) -> Result<PhysicalPlan, ValueError> {
		let ns_segments: Vec<&str> = drop.source.namespace.iter().map(|n| n.text()).collect();
		let Some(namespace) = self.catalog.find_namespace_by_segments(rx, &ns_segments)? else {
			let ns_name = ns_segments.join("::");
			let ns_fragment = if let Some(n) = drop.source.namespace.first() {
				n.to_owned().with_text(&ns_name)
			} else {
				Fragment::internal("default")
			};
			return_error!(namespace_not_found(ns_fragment, &ns_name));
		};

		Ok(PhysicalPlan::DropSource(nodes::drop::DropSourceNode {
			if_exists: drop.if_exists,
			namespace,
			name: drop.source.name.to_owned(),
			cascade: drop.cascade,
		}))
	}

	pub(crate) fn compile_drop_sink(
		&mut self,
		rx: &mut Transaction<'_>,
		drop: logical::drop::DropSinkNode,
	) -> Result<PhysicalPlan, ValueError> {
		let ns_segments: Vec<&str> = drop.sink.namespace.iter().map(|n| n.text()).collect();
		let Some(namespace) = self.catalog.find_namespace_by_segments(rx, &ns_segments)? else {
			let ns_name = ns_segments.join("::");
			let ns_fragment = if let Some(n) = drop.sink.namespace.first() {
				n.to_owned().with_text(&ns_name)
			} else {
				Fragment::internal("default")
			};
			return_error!(namespace_not_found(ns_fragment, &ns_name));
		};

		Ok(PhysicalPlan::DropSink(nodes::drop::DropSinkNode {
			if_exists: drop.if_exists,
			namespace,
			name: drop.sink.name.to_owned(),
			cascade: drop.cascade,
		}))
	}

	pub(crate) fn compile_drop_binding(
		&mut self,
		rx: &mut Transaction<'_>,
		drop: logical::drop::DropBindingNode,
	) -> Result<PhysicalPlan, ValueError> {
		let ns_segments: Vec<&str> = drop.binding.namespace.iter().map(|n| n.text()).collect();
		let Some(namespace) = self.catalog.find_namespace_by_segments(rx, &ns_segments)? else {
			let ns_name = ns_segments.join("::");
			let ns_fragment = if let Some(n) = drop.binding.namespace.first() {
				n.to_owned().with_text(&ns_name)
			} else {
				Fragment::internal("default")
			};
			return_error!(namespace_not_found(ns_fragment, &ns_name));
		};

		Ok(PhysicalPlan::DropBinding(nodes::drop::DropBindingNode {
			namespace,
			name: drop.binding.name.to_owned(),
			if_exists: drop.if_exists,
		}))
	}

	pub(crate) fn compile_drop_windowed_view_group(
		&mut self,
		rx: &mut Transaction<'_>,
		drop: logical::drop::DropWindowedViewGroupNode,
	) -> Result<PhysicalPlan, ValueError> {
		let ns_segments: Vec<&str> = drop.group.namespace.iter().map(|n| n.text()).collect();
		let Some(namespace) = self.catalog.find_namespace_by_segments(rx, &ns_segments)? else {
			let ns_name = ns_segments.join("::");
			let ns_fragment = if let Some(n) = drop.group.namespace.first() {
				n.to_owned().with_text(&ns_name)
			} else {
				Fragment::internal("default")
			};
			return_error!(namespace_not_found(ns_fragment, &ns_name));
		};

		Ok(PhysicalPlan::DropWindowedViewGroup(nodes::drop::DropWindowedViewGroupNode {
			if_exists: drop.if_exists,
			namespace,
			group: drop.group.name.to_owned(),
		}))
	}

	pub(crate) fn compile_drop_durable_subscription(
		&mut self,
		rx: &mut Transaction<'_>,
		drop: logical::drop::DropDurableSubscriptionNode,
	) -> Result<PhysicalPlan, ValueError> {
		let ns_segments: Vec<&str> = drop.subscription.namespace.iter().map(|n| n.text()).collect();
		let Some(namespace) = self.catalog.find_namespace_by_segments(rx, &ns_segments)? else {
			let ns_name = ns_segments.join("::");
			let ns_fragment = if let Some(n) = drop.subscription.namespace.first() {
				n.to_owned().with_text(&ns_name)
			} else {
				Fragment::internal("default")
			};
			return_error!(namespace_not_found(ns_fragment, &ns_name));
		};

		Ok(PhysicalPlan::DropDurableSubscription(nodes::drop::DropDurableSubscriptionNode {
			if_exists: drop.if_exists,
			namespace,
			subscription: drop.subscription.name.to_owned(),
		}))
	}

	pub(crate) fn compile_drop_relationship(
		&mut self,
		rx: &mut Transaction<'_>,
		drop: logical::drop::DropRelationshipNode,
	) -> Result<PhysicalPlan, ValueError> {
		let ns_segments: Vec<&str> = drop.source.namespace.iter().map(|n| n.text()).collect();
		let Some(namespace) = self.catalog.find_namespace_by_segments(rx, &ns_segments)? else {
			let ns_name = ns_segments.join("::");
			let ns_fragment = if let Some(n) = drop.source.namespace.first() {
				n.to_owned().with_text(&ns_name)
			} else {
				Fragment::internal("default")
			};
			return_error!(namespace_not_found(ns_fragment, &ns_name));
		};

		let source = resolve_relationship_source(self, rx, &namespace, &drop.source)?;

		Ok(PhysicalPlan::DropRelationship(nodes::drop::DropRelationshipNode {
			namespace: namespace.id(),
			source,
			name: drop.name.to_owned(),
			if_exists: drop.if_exists,
		}))
	}
}

fn resolve_relationship_source(
	compiler: &Compiler,
	rx: &mut Transaction<'_>,
	namespace: &Namespace,
	source: &MaybeQualifiedTableIdentifier,
) -> Result<RelationshipObject, ValueError> {
	let name = source.name.text();
	if let Some(table) = compiler.catalog.find_table_by_name(rx, namespace.id(), name)? {
		return Ok(table.id.into());
	}
	if let Some(view) = compiler.catalog.find_view_by_name(rx, namespace.id(), name)? {
		return Ok(view.id().into());
	}
	if let Some(series) = compiler.catalog.find_series_by_name(rx, namespace.id(), name)? {
		return Ok(series.id.into());
	}
	if let Some(ringbuffer) = compiler.catalog.find_ringbuffer_by_name(rx, namespace.id(), name)? {
		return Ok(ringbuffer.id.into());
	}
	return_error!(table_not_found(source.name.to_owned(), namespace.name(), name));
}
