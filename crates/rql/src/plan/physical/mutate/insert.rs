// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::iter::once;

use reifydb_core::{
	error::diagnostic::catalog::{
		dictionary_not_found, namespace_not_found, queue_not_found, queue_reserved_column_collision,
		ringbuffer_not_found, series_not_found,
	},
	interface::resolved::{
		ResolvedNamespace,
		buffer::{ResolvedDictionary, ResolvedQueue, ResolvedRingBuffer, ResolvedSeries},
		table::ResolvedTable,
	},
};
use reifydb_rql_frontend::bump::BumpBox;
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{error::ValueError, fragment::Fragment, return_error};

use crate::{
	error::RqlError,
	nodes::{QUEUE_DEDUPLICATION_KEY_FIELD, QUEUE_NOT_BEFORE_FIELD},
	plan::{
		logical,
		physical::{
			Compiler, PhysicalPlan,
			mutate::node::{
				InsertDictionaryNode, InsertQueueNode, InsertRingBufferNode, InsertSeriesNode,
				InsertTableNode,
			},
		},
	},
};

impl<'bump> Compiler<'bump> {
	#[inline(never)]
	pub(crate) fn compile_insert_table(
		&mut self,
		rx: &mut Transaction<'_>,
		insert: logical::mutate::node::InsertTableNode<'bump>,
	) -> Result<PhysicalPlan<'bump>, ValueError> {
		let input = self
			.compile(rx, once(BumpBox::into_inner(insert.source)))?
			.expect("Insert source must produce a plan");

		let table = insert.target;
		let ns_segments: Vec<&str> = table.namespace.iter().map(|n| n.text()).collect();
		let Some(namespace) = self.catalog.find_namespace_by_segments(rx, &ns_segments)? else {
			let ns_name = ns_segments.join("::");
			let fragment = table
				.namespace
				.first()
				.map(|n| self.interner.intern_fragment(n))
				.unwrap_or_else(|| Fragment::internal(&ns_name));
			return_error!(namespace_not_found(fragment, &ns_name));
		};
		let Some(table_def) = self.catalog.find_table_by_name(rx, namespace.id(), table.name.text())? else {
			return Err(self.view_or_table_not_found(rx, &namespace, &table.name, "INSERT")?);
		};

		let namespace_id = if let Some(n) = table.namespace.first() {
			let interned = self.interner.intern_fragment(n);
			interned.with_text(namespace.name())
		} else {
			Fragment::internal(namespace.name())
		};
		let resolved_namespace = ResolvedNamespace::new(namespace_id, namespace);
		let target =
			ResolvedTable::new(self.interner.intern_fragment(&table.name), resolved_namespace, table_def);

		return Ok(PhysicalPlan::InsertTable(InsertTableNode {
			input: self.bump_box(input),
			target,
			returning: self.compile_returning_plans(rx, insert.returning)?,
		}));
	}

	#[inline(never)]
	pub(crate) fn compile_insert_ring_buffer(
		&mut self,
		rx: &mut Transaction<'_>,
		insert_rb: logical::mutate::node::InsertRingBufferNode<'bump>,
	) -> Result<PhysicalPlan<'bump>, ValueError> {
		let input = self
			.compile(rx, once(BumpBox::into_inner(insert_rb.source)))?
			.expect("Insert source must produce a plan");

		let ringbuffer_id = insert_rb.target;
		let ns_segments: Vec<&str> = ringbuffer_id.namespace.iter().map(|n| n.text()).collect();
		let Some(namespace) = self.catalog.find_namespace_by_segments(rx, &ns_segments)? else {
			let ns_name = ns_segments.join("::");
			let fragment = ringbuffer_id
				.namespace
				.first()
				.map(|n| self.interner.intern_fragment(n))
				.unwrap_or_else(|| Fragment::internal(&ns_name));
			return_error!(namespace_not_found(fragment, &ns_name));
		};
		let Some(ringbuffer_def) =
			self.catalog.find_ringbuffer_by_name(rx, namespace.id(), ringbuffer_id.name.text())?
		else {
			return_error!(ringbuffer_not_found(
				self.interner.intern_fragment(&ringbuffer_id.name),
				namespace.name(),
				ringbuffer_id.name.text()
			));
		};

		let namespace_id = if let Some(n) = ringbuffer_id.namespace.first() {
			let interned = self.interner.intern_fragment(n);
			interned.with_text(namespace.name())
		} else {
			Fragment::internal(namespace.name())
		};
		let resolved_namespace = ResolvedNamespace::new(namespace_id, namespace);
		let target = ResolvedRingBuffer::new(
			self.interner.intern_fragment(&ringbuffer_id.name),
			resolved_namespace,
			ringbuffer_def,
		);

		return Ok(PhysicalPlan::InsertRingBuffer(InsertRingBufferNode {
			input: self.bump_box(input),
			target,
			returning: self.compile_returning_plans(rx, insert_rb.returning)?,
		}));
	}

	#[inline(never)]
	pub(crate) fn compile_insert_queue(
		&mut self,
		rx: &mut Transaction<'_>,
		insert_queue: logical::mutate::node::InsertQueueNode<'bump>,
	) -> Result<PhysicalPlan<'bump>, ValueError> {
		let input = self
			.compile(rx, once(BumpBox::into_inner(insert_queue.source)))?
			.expect("Insert source must produce a plan");

		let queue_id = insert_queue.target;
		let ns_segments: Vec<&str> = queue_id.namespace.iter().map(|n| n.text()).collect();
		let Some(namespace) = self.catalog.find_namespace_by_segments(rx, &ns_segments)? else {
			let ns_name = ns_segments.join("::");
			let fragment = queue_id
				.namespace
				.first()
				.map(|n| self.interner.intern_fragment(n))
				.unwrap_or_else(|| Fragment::internal(&ns_name));
			return_error!(namespace_not_found(fragment, &ns_name));
		};
		let Some(queue_def) = self.catalog.find_queue_by_name(rx, namespace.id(), queue_id.name.text())? else {
			return_error!(queue_not_found(
				self.interner.intern_fragment(&queue_id.name),
				namespace.name(),
				queue_id.name.text()
			));
		};

		if let Some(key) = &insert_queue.deduplication_key
			&& let Some(deduplicate) = &queue_def.deduplicate
		{
			return Err(RqlError::InsertWithKeyOnDeduplicatingQueue {
				fragment: key.full_fragment_owned(),
				queue: format!("{}::{}", namespace.name(), queue_id.name.text()),
				by: deduplicate.by.join(", "),
			}
			.into());
		}

		let namespace_id = if let Some(n) = queue_id.namespace.first() {
			let interned = self.interner.intern_fragment(n);
			interned.with_text(namespace.name())
		} else {
			Fragment::internal(namespace.name())
		};
		let resolved_namespace = ResolvedNamespace::new(namespace_id, namespace);
		let target = ResolvedQueue::new(
			self.interner.intern_fragment(&queue_id.name),
			resolved_namespace,
			queue_def,
		);

		if insert_queue.deduplication_key.is_some() || insert_queue.not_before.is_some() {
			for reserved in [QUEUE_DEDUPLICATION_KEY_FIELD, QUEUE_NOT_BEFORE_FIELD] {
				if target.find_column(reserved).is_some() {
					return_error!(queue_reserved_column_collision(
						self.interner.intern_fragment(&queue_id.name),
						target.name(),
						reserved
					));
				}
			}
		}

		return Ok(PhysicalPlan::InsertQueue(InsertQueueNode {
			input: self.bump_box(input),
			target,
			deduplication_key: insert_queue.deduplication_key,
			not_before: insert_queue.not_before,
			returning: self.compile_returning_plans(rx, insert_queue.returning)?,
		}));
	}

	#[inline(never)]
	pub(crate) fn compile_insert_dictionary(
		&mut self,
		rx: &mut Transaction<'_>,
		insert_dict: logical::mutate::node::InsertDictionaryNode<'bump>,
	) -> Result<PhysicalPlan<'bump>, ValueError> {
		let input = self
			.compile(rx, once(BumpBox::into_inner(insert_dict.source)))?
			.expect("Insert source must produce a plan");

		let dictionary_id = insert_dict.target;
		let ns_segments: Vec<&str> = dictionary_id.namespace.iter().map(|n| n.text()).collect();
		let Some(namespace) = self.catalog.find_namespace_by_segments(rx, &ns_segments)? else {
			let ns_name = ns_segments.join("::");
			let fragment = dictionary_id
				.namespace
				.first()
				.map(|n| self.interner.intern_fragment(n))
				.unwrap_or_else(|| Fragment::internal(&ns_name));
			return_error!(namespace_not_found(fragment, &ns_name));
		};
		let Some(dictionary_def) =
			self.catalog.find_dictionary_by_name(rx, namespace.id(), dictionary_id.name.text())?
		else {
			return_error!(dictionary_not_found(
				self.interner.intern_fragment(&dictionary_id.name),
				namespace.name(),
				dictionary_id.name.text()
			));
		};

		let namespace_id = if let Some(n) = dictionary_id.namespace.first() {
			let interned = self.interner.intern_fragment(n);
			interned.with_text(namespace.name())
		} else {
			Fragment::internal(namespace.name())
		};
		let resolved_namespace = ResolvedNamespace::new(namespace_id, namespace);
		let target = ResolvedDictionary::new(
			self.interner.intern_fragment(&dictionary_id.name),
			resolved_namespace,
			dictionary_def,
		);

		return Ok(PhysicalPlan::InsertDictionary(InsertDictionaryNode {
			input: self.bump_box(input),
			target,
			returning: self.compile_returning_plans(rx, insert_dict.returning)?,
		}));
	}

	#[inline(never)]
	pub(crate) fn compile_insert_series(
		&mut self,
		rx: &mut Transaction<'_>,
		insert_series: logical::mutate::node::InsertSeriesNode<'bump>,
	) -> Result<PhysicalPlan<'bump>, ValueError> {
		let input = self
			.compile(rx, once(BumpBox::into_inner(insert_series.source)))?
			.expect("Insert source must produce a plan");

		let series_id = insert_series.target;
		let ns_segments: Vec<&str> = series_id.namespace.iter().map(|n| n.text()).collect();
		let Some(namespace) = self.catalog.find_namespace_by_segments(rx, &ns_segments)? else {
			let ns_name = ns_segments.join("::");
			let fragment = series_id
				.namespace
				.first()
				.map(|n| self.interner.intern_fragment(n))
				.unwrap_or_else(|| Fragment::internal(&ns_name));
			return_error!(namespace_not_found(fragment, &ns_name));
		};
		let Some(series_def) = self.catalog.find_series_by_name(rx, namespace.id(), series_id.name.text())?
		else {
			return_error!(series_not_found(
				self.interner.intern_fragment(&series_id.name),
				namespace.name(),
				series_id.name.text()
			));
		};

		let namespace_id = if let Some(n) = series_id.namespace.first() {
			let interned = self.interner.intern_fragment(n);
			interned.with_text(namespace.name())
		} else {
			Fragment::internal(namespace.name())
		};
		let resolved_namespace = ResolvedNamespace::new(namespace_id, namespace);
		let target = ResolvedSeries::new(
			self.interner.intern_fragment(&series_id.name),
			resolved_namespace,
			series_def,
		);

		return Ok(PhysicalPlan::InsertSeries(InsertSeriesNode {
			input: self.bump_box(input),
			target,
			returning: self.compile_returning_plans(rx, insert_series.returning)?,
		}));
	}
}
