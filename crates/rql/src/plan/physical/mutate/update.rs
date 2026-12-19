// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::{
	error::diagnostic::catalog::{namespace_not_found, ringbuffer_not_found, series_not_found},
	interface::resolved::{
		ResolvedNamespace,
		buffer::{ResolvedRingBuffer, ResolvedSeries},
		table::ResolvedTable,
	},
};
use reifydb_rql_frontend::{
	ast::identifier::{
		MaybeQualifiedRingBufferIdentifier, MaybeQualifiedSeriesIdentifier, MaybeQualifiedTableIdentifier,
	},
	bump::BumpBox,
};
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{error::ValueError, fragment::Fragment, return_error};

use crate::plan::{
	logical::tree::QueryTree,
	physical::{
		Compiler, PhysicalPlan,
		mutate::node::{UpdateRingBufferNode, UpdateSeriesNode, UpdateTableNode},
	},
};

impl<'bump> Compiler<'bump> {
	#[inline(never)]
	pub(crate) fn compile_update(
		&mut self,
		rx: &mut Transaction<'_>,
		target: MaybeQualifiedTableIdentifier<'bump>,
		returning: Option<BumpBox<'bump, QueryTree<'bump>>>,
		input: BumpBox<'bump, QueryTree<'bump>>,
	) -> Result<PhysicalPlan<'bump>, ValueError> {
		let input = self.compile_tree(rx, BumpBox::into_inner(input))?;
		let input = self.bump_box(input);
		let returning = self.compile_returning_tree(rx, returning)?;

		let table_id = target;
		let ns_segments: Vec<&str> = table_id.namespace.iter().map(|n| n.text()).collect();
		let Some(namespace) = self.catalog.find_namespace_by_segments(rx, &ns_segments)? else {
			let ns_name = ns_segments.join("::");
			let fragment = table_id
				.namespace
				.first()
				.map(|n| self.interner.intern_fragment(n))
				.unwrap_or_else(|| Fragment::internal(&ns_name));
			return_error!(namespace_not_found(fragment, &ns_name));
		};
		let Some(table_def) = self.catalog.find_table_by_name(rx, namespace.id(), table_id.name.text())? else {
			return Err(self.view_or_table_not_found(rx, &namespace, &table_id.name, "UPDATE")?);
		};

		let namespace_id = if let Some(n) = table_id.namespace.first() {
			let interned = self.interner.intern_fragment(n);
			interned.with_text(namespace.name())
		} else {
			Fragment::internal(namespace.name())
		};
		let resolved_namespace = ResolvedNamespace::new(namespace_id, namespace);
		let target = ResolvedTable::new(
			self.interner.intern_fragment(&table_id.name),
			resolved_namespace,
			table_def,
		);

		return Ok(PhysicalPlan::Update(UpdateTableNode {
			input,
			target,
			returning,
		}));
	}

	#[inline(never)]
	pub(crate) fn compile_update_ring_buffer(
		&mut self,
		rx: &mut Transaction<'_>,
		target: MaybeQualifiedRingBufferIdentifier<'bump>,
		returning: Option<BumpBox<'bump, QueryTree<'bump>>>,
		input: BumpBox<'bump, QueryTree<'bump>>,
	) -> Result<PhysicalPlan<'bump>, ValueError> {
		let input = self.compile_tree(rx, BumpBox::into_inner(input))?;
		let input = self.bump_box(input);
		let returning = self.compile_returning_tree(rx, returning)?;

		let ringbuffer_id = target;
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

		return Ok(PhysicalPlan::UpdateRingBuffer(UpdateRingBufferNode {
			input,
			target,
			returning,
		}));
	}

	#[inline(never)]
	pub(crate) fn compile_update_series(
		&mut self,
		rx: &mut Transaction<'_>,
		target: MaybeQualifiedSeriesIdentifier<'bump>,
		returning: Option<BumpBox<'bump, QueryTree<'bump>>>,
		input: BumpBox<'bump, QueryTree<'bump>>,
	) -> Result<PhysicalPlan<'bump>, ValueError> {
		let input = self.compile_tree(rx, BumpBox::into_inner(input))?;
		let input = self.bump_box(input);
		let returning = self.compile_returning_tree(rx, returning)?;

		let series_id = target;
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

		return Ok(PhysicalPlan::UpdateSeries(UpdateSeriesNode {
			input,
			target,
			returning,
		}));
	}
}
