// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub(crate) mod connector;
pub(crate) mod routine;

use reifydb_catalog::error::CatalogError;
use reifydb_core::{
	error::diagnostic::catalog::{
		dictionary_not_found, namespace_not_found, queue_not_found, ringbuffer_not_found, series_not_found,
		sumtype_not_found, table_not_found, view_not_found,
	},
	interface::catalog::view::ViewStorageKind,
};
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
	pub(crate) fn compile_drop_namespace(
		&mut self,
		rx: &mut Transaction<'_>,
		drop: logical::drop::node::DropNamespaceNode<'_>,
	) -> Result<PhysicalPlan<'bump>, ValueError> {
		let full_name: String = drop.segments.iter().map(|s| s.text()).collect::<Vec<_>>().join("::");
		let ns_segments: Vec<&str> = drop.segments.iter().map(|s| s.text()).collect();
		let namespace_name = self.interner.intern_fragment(drop.segments.last().unwrap()).with_text(&full_name);

		match self.catalog.find_namespace_by_segments(rx, &ns_segments)? {
			Some(def) => Ok(PhysicalPlan::DropNamespace(nodes::drop::DropNamespaceNode {
				namespace_name,
				namespace_id: Some(def.id()),
				if_exists: drop.if_exists,
				cascade: drop.cascade,
			})),
			None if drop.if_exists => Ok(PhysicalPlan::DropNamespace(nodes::drop::DropNamespaceNode {
				namespace_name,
				namespace_id: None,
				if_exists: true,
				cascade: drop.cascade,
			})),
			None => {
				return_error!(namespace_not_found(namespace_name, &full_name));
			}
		}
	}

	pub(crate) fn compile_drop_table(
		&mut self,
		rx: &mut Transaction<'_>,
		drop: logical::drop::node::DropTableNode<'_>,
	) -> Result<PhysicalPlan<'bump>, ValueError> {
		let ns_segments: Vec<&str> = drop.table.namespace.iter().map(|n| n.text()).collect();
		let Some(namespace) = self.catalog.find_namespace_by_segments(rx, &ns_segments)? else {
			let ns_name = ns_segments.join("::");
			let ns_fragment = if let Some(n) = drop.table.namespace.first() {
				self.interner.intern_fragment(n).with_text(&ns_name)
			} else {
				Fragment::internal("default")
			};
			return_error!(namespace_not_found(ns_fragment, &ns_name));
		};

		let table_name = self.interner.intern_fragment(&drop.table.name);
		let ns_fragment = if let Some(n) = drop.table.namespace.first() {
			self.interner.intern_fragment(n).with_text(namespace.name())
		} else {
			Fragment::internal(namespace.name())
		};

		match self.catalog.find_table_by_name(rx, namespace.id(), drop.table.name.text())? {
			Some(def) => Ok(PhysicalPlan::DropTable(nodes::drop::DropTableNode {
				namespace_name: ns_fragment,
				table_name,
				table_id: Some(def.id),
				if_exists: drop.if_exists,
				cascade: drop.cascade,
			})),
			None if drop.if_exists => Ok(PhysicalPlan::DropTable(nodes::drop::DropTableNode {
				namespace_name: ns_fragment,
				table_name,
				table_id: None,
				if_exists: true,
				cascade: drop.cascade,
			})),
			None => {
				return_error!(table_not_found(table_name, namespace.name(), drop.table.name.text()));
			}
		}
	}

	pub(crate) fn compile_drop_view(
		&mut self,
		rx: &mut Transaction<'_>,
		drop: logical::drop::node::DropViewNode<'_>,
	) -> Result<PhysicalPlan<'bump>, ValueError> {
		let ns_segments: Vec<&str> = drop.view.namespace.iter().map(|n| n.text()).collect();
		let Some(namespace) = self.catalog.find_namespace_by_segments(rx, &ns_segments)? else {
			let ns_name = ns_segments.join("::");
			let ns_fragment = if let Some(n) = drop.view.namespace.first() {
				self.interner.intern_fragment(n).with_text(&ns_name)
			} else {
				Fragment::internal("default")
			};
			return_error!(namespace_not_found(ns_fragment, &ns_name));
		};

		let view_name = self.interner.intern_fragment(&drop.view.name);
		let ns_fragment = if let Some(n) = drop.view.namespace.first() {
			self.interner.intern_fragment(n).with_text(namespace.name())
		} else {
			Fragment::internal(namespace.name())
		};

		match self.catalog.find_view_by_name(rx, namespace.id(), drop.view.name.text())? {
			Some(def) => Ok(PhysicalPlan::DropView(nodes::drop::DropViewNode {
				namespace_name: ns_fragment,
				view_name,
				view_id: Some(def.id()),
				if_exists: drop.if_exists,
				cascade: drop.cascade,
			})),
			None if drop.if_exists => Ok(PhysicalPlan::DropView(nodes::drop::DropViewNode {
				namespace_name: ns_fragment,
				view_name,
				view_id: None,
				if_exists: true,
				cascade: drop.cascade,
			})),
			None => {
				return_error!(view_not_found(view_name, namespace.name(), drop.view.name.text()));
			}
		}
	}

	pub(crate) fn compile_drop_ringbuffer(
		&mut self,
		rx: &mut Transaction<'_>,
		drop: logical::drop::node::DropRingBufferNode<'_>,
	) -> Result<PhysicalPlan<'bump>, ValueError> {
		let ns_segments: Vec<&str> = drop.ringbuffer.namespace.iter().map(|n| n.text()).collect();
		let Some(namespace) = self.catalog.find_namespace_by_segments(rx, &ns_segments)? else {
			let ns_name = ns_segments.join("::");
			let ns_fragment = if let Some(n) = drop.ringbuffer.namespace.first() {
				self.interner.intern_fragment(n).with_text(&ns_name)
			} else {
				Fragment::internal("default")
			};
			return_error!(namespace_not_found(ns_fragment, &ns_name));
		};

		let rb_name = self.interner.intern_fragment(&drop.ringbuffer.name);
		let ns_fragment = if let Some(n) = drop.ringbuffer.namespace.first() {
			self.interner.intern_fragment(n).with_text(namespace.name())
		} else {
			Fragment::internal(namespace.name())
		};

		match self.catalog.find_ringbuffer_by_name(rx, namespace.id(), drop.ringbuffer.name.text())? {
			Some(def) => Ok(PhysicalPlan::DropRingBuffer(nodes::drop::DropRingBufferNode {
				namespace_name: ns_fragment,
				ringbuffer_name: rb_name,
				ringbuffer_id: Some(def.id),
				if_exists: drop.if_exists,
				cascade: drop.cascade,
			})),
			None if drop.if_exists => Ok(PhysicalPlan::DropRingBuffer(nodes::drop::DropRingBufferNode {
				namespace_name: ns_fragment,
				ringbuffer_name: rb_name,
				ringbuffer_id: None,
				if_exists: true,
				cascade: drop.cascade,
			})),
			None => {
				return_error!(ringbuffer_not_found(
					rb_name,
					namespace.name(),
					drop.ringbuffer.name.text()
				));
			}
		}
	}

	pub(crate) fn compile_drop_queue(
		&mut self,
		rx: &mut Transaction<'_>,
		drop: logical::drop::node::DropQueueNode<'_>,
	) -> Result<PhysicalPlan<'bump>, ValueError> {
		let ns_segments: Vec<&str> = drop.queue.namespace.iter().map(|n| n.text()).collect();
		let Some(namespace) = self.catalog.find_namespace_by_segments(rx, &ns_segments)? else {
			let ns_name = ns_segments.join("::");
			let ns_fragment = if let Some(n) = drop.queue.namespace.first() {
				self.interner.intern_fragment(n).with_text(&ns_name)
			} else {
				Fragment::internal("default")
			};
			return_error!(namespace_not_found(ns_fragment, &ns_name));
		};

		let queue_name = self.interner.intern_fragment(&drop.queue.name);
		let ns_fragment = if let Some(n) = drop.queue.namespace.first() {
			self.interner.intern_fragment(n).with_text(namespace.name())
		} else {
			Fragment::internal(namespace.name())
		};

		match self.catalog.find_queue_by_name(rx, namespace.id(), drop.queue.name.text())? {
			Some(_) if self
				.catalog
				.find_view_by_name(rx, namespace.id(), drop.queue.name.text())?
				.is_some_and(|view| view.storage_kind() == ViewStorageKind::Queue) =>
			{
				Err(CatalogError::QueueOwnedByView {
					name: drop.queue.name.text().to_string(),
					operation: "DROP QUEUE",
					help: "use DROP VIEW, which removes the queue and its scheduling state with the view",
					fragment: queue_name,
				}
				.into())
			}
			Some(def) => Ok(PhysicalPlan::DropQueue(nodes::drop::DropQueueNode {
				namespace_name: ns_fragment,
				queue_name,
				queue_id: Some(def.id),
				if_exists: drop.if_exists,
				cascade: drop.cascade,
			})),
			None if drop.if_exists => Ok(PhysicalPlan::DropQueue(nodes::drop::DropQueueNode {
				namespace_name: ns_fragment,
				queue_name,
				queue_id: None,
				if_exists: true,
				cascade: drop.cascade,
			})),
			None => {
				return_error!(queue_not_found(queue_name, namespace.name(), drop.queue.name.text()));
			}
		}
	}

	pub(crate) fn compile_drop_dictionary(
		&mut self,
		rx: &mut Transaction<'_>,
		drop: logical::drop::node::DropDictionaryNode<'_>,
	) -> Result<PhysicalPlan<'bump>, ValueError> {
		let ns_segments: Vec<&str> = drop.dictionary.namespace.iter().map(|n| n.text()).collect();
		let Some(namespace) = self.catalog.find_namespace_by_segments(rx, &ns_segments)? else {
			let ns_name = ns_segments.join("::");
			let ns_fragment = if let Some(n) = drop.dictionary.namespace.first() {
				self.interner.intern_fragment(n).with_text(&ns_name)
			} else {
				Fragment::internal("default")
			};
			return_error!(namespace_not_found(ns_fragment, &ns_name));
		};

		let dict_name = self.interner.intern_fragment(&drop.dictionary.name);
		let ns_fragment = if let Some(n) = drop.dictionary.namespace.first() {
			self.interner.intern_fragment(n).with_text(namespace.name())
		} else {
			Fragment::internal(namespace.name())
		};

		match self.catalog.find_dictionary_by_name(rx, namespace.id(), drop.dictionary.name.text())? {
			Some(def) => Ok(PhysicalPlan::DropDictionary(nodes::drop::DropDictionaryNode {
				namespace_name: ns_fragment,
				dictionary_name: dict_name,
				dictionary_id: Some(def.id),
				if_exists: drop.if_exists,
				cascade: drop.cascade,
			})),
			None if drop.if_exists => Ok(PhysicalPlan::DropDictionary(nodes::drop::DropDictionaryNode {
				namespace_name: ns_fragment,
				dictionary_name: dict_name,
				dictionary_id: None,
				if_exists: true,
				cascade: drop.cascade,
			})),
			None => {
				return_error!(dictionary_not_found(
					dict_name,
					namespace.name(),
					drop.dictionary.name.text()
				));
			}
		}
	}

	pub(crate) fn compile_drop_sumtype(
		&mut self,
		rx: &mut Transaction<'_>,
		drop: logical::drop::node::DropSumTypeNode<'_>,
	) -> Result<PhysicalPlan<'bump>, ValueError> {
		let ns_segments: Vec<&str> = drop.sumtype.namespace.iter().map(|n| n.text()).collect();
		let Some(namespace) = self.catalog.find_namespace_by_segments(rx, &ns_segments)? else {
			let ns_name = ns_segments.join("::");
			let ns_fragment = if let Some(n) = drop.sumtype.namespace.first() {
				self.interner.intern_fragment(n).with_text(&ns_name)
			} else {
				Fragment::internal("default")
			};
			return_error!(namespace_not_found(ns_fragment, &ns_name));
		};

		let sumtype_name = self.interner.intern_fragment(&drop.sumtype.name);
		let ns_fragment = if let Some(n) = drop.sumtype.namespace.first() {
			self.interner.intern_fragment(n).with_text(namespace.name())
		} else {
			Fragment::internal(namespace.name())
		};

		match self.catalog.find_sumtype_by_name(rx, namespace.id(), drop.sumtype.name.text())? {
			Some(def) => Ok(PhysicalPlan::DropSumType(nodes::drop::DropSumTypeNode {
				namespace_name: ns_fragment,
				sumtype_name,
				sumtype_id: Some(def.id),
				if_exists: drop.if_exists,
				cascade: drop.cascade,
			})),
			None if drop.if_exists => Ok(PhysicalPlan::DropSumType(nodes::drop::DropSumTypeNode {
				namespace_name: ns_fragment,
				sumtype_name,
				sumtype_id: None,
				if_exists: true,
				cascade: drop.cascade,
			})),
			None => {
				return_error!(sumtype_not_found(
					sumtype_name,
					namespace.name(),
					drop.sumtype.name.text()
				));
			}
		}
	}

	pub(crate) fn compile_drop_series(
		&mut self,
		rx: &mut Transaction<'_>,
		drop: logical::drop::node::DropSeriesNode<'_>,
	) -> Result<PhysicalPlan<'bump>, ValueError> {
		let ns_segments: Vec<&str> = drop.series.namespace.iter().map(|n| n.text()).collect();
		let Some(namespace) = self.catalog.find_namespace_by_segments(rx, &ns_segments)? else {
			let ns_name = ns_segments.join("::");
			let ns_fragment = if let Some(n) = drop.series.namespace.first() {
				self.interner.intern_fragment(n).with_text(&ns_name)
			} else {
				Fragment::internal("default")
			};
			return_error!(namespace_not_found(ns_fragment, &ns_name));
		};

		let series_name = self.interner.intern_fragment(&drop.series.name);
		let ns_fragment = if let Some(n) = drop.series.namespace.first() {
			self.interner.intern_fragment(n).with_text(namespace.name())
		} else {
			Fragment::internal(namespace.name())
		};

		match self.catalog.find_series_by_name(rx, namespace.id(), drop.series.name.text())? {
			Some(def) => Ok(PhysicalPlan::DropSeries(nodes::drop::DropSeriesNode {
				namespace_name: ns_fragment,
				series_name,
				series_id: Some(def.id),
				if_exists: drop.if_exists,
				cascade: drop.cascade,
			})),
			None if drop.if_exists => Ok(PhysicalPlan::DropSeries(nodes::drop::DropSeriesNode {
				namespace_name: ns_fragment,
				series_name,
				series_id: None,
				if_exists: true,
				cascade: drop.cascade,
			})),
			None => {
				return_error!(series_not_found(series_name, namespace.name(), drop.series.name.text()));
			}
		}
	}
}
