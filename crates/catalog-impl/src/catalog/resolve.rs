// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::interface::{
	catalog::id::{
		buffer::RingBufferId,
		object::{NamespaceId, TableId, ViewId},
	},
	resolved::{ResolvedNamespace, buffer::ResolvedRingBuffer, table::ResolvedTable, view::ResolvedView},
};
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::{error::ValueError, fragment::Fragment};
use tracing::instrument;

use super::CatalogImpl;

impl CatalogImpl {
	#[instrument(name = "catalog::resolve::namespace", level = "trace", skip(self, txn))]
	pub fn resolve_namespace(
		&self,
		txn: &mut Transaction<'_>,
		namespace_id: NamespaceId,
	) -> Result<ResolvedNamespace, ValueError> {
		let def = self.get_namespace(txn, namespace_id)?;
		let ident = Fragment::internal(def.name());
		Ok(ResolvedNamespace::new(ident, def))
	}

	#[instrument(name = "catalog::resolve::table", level = "trace", skip(self, txn))]
	pub fn resolve_table(&self, txn: &mut Transaction<'_>, table_id: TableId) -> Result<ResolvedTable, ValueError> {
		let table = self.get_table(txn, table_id)?;
		let resolved_namespace = self.resolve_namespace(txn, table.namespace)?;
		let table_ident = Fragment::internal(table.name.clone());

		Ok(ResolvedTable::new(table_ident, resolved_namespace, table))
	}

	#[instrument(name = "catalog::resolve::view", level = "trace", skip(self, txn))]
	pub fn resolve_view(&self, txn: &mut Transaction<'_>, view_id: ViewId) -> Result<ResolvedView, ValueError> {
		let view = self.get_view(txn, view_id)?;
		let resolved_namespace = self.resolve_namespace(txn, view.namespace())?;
		let view_ident = Fragment::internal(view.name());

		Ok(ResolvedView::new(view_ident, resolved_namespace, view))
	}

	#[instrument(name = "catalog::resolve::ringbuffer", level = "trace", skip(self, txn))]
	pub fn resolve_ringbuffer(
		&self,
		txn: &mut Transaction<'_>,
		ringbuffer_id: RingBufferId,
	) -> Result<ResolvedRingBuffer, ValueError> {
		let ringbuffer = self.get_ringbuffer(txn, ringbuffer_id)?;
		let resolved_namespace = self.resolve_namespace(txn, ringbuffer.namespace)?;
		let ringbuffer_ident = Fragment::internal(ringbuffer.name.clone());

		Ok(ResolvedRingBuffer::new(ringbuffer_ident, resolved_namespace, ringbuffer))
	}

	pub fn resolve_column_names(
		&self,
		txn: &mut Transaction<'_>,
		namespace_name: &str,
		target_name: &str,
	) -> Result<Vec<String>, ValueError> {
		let namespace_id = if let Some(ns) = self.find_namespace_by_name(txn, namespace_name)? {
			ns.id()
		} else {
			return Ok(vec![]);
		};

		if let Some(table) = self.find_table_by_name(txn, namespace_id, target_name)? {
			return Ok(table.columns.iter().map(|c| c.name.clone()).collect());
		}

		if let Some(rb_def) = self.find_ringbuffer_by_name(txn, namespace_id, target_name)? {
			return Ok(rb_def.columns.iter().map(|c| c.name.clone()).collect());
		}

		if self.find_dictionary_by_name(txn, namespace_id, target_name)?.is_some() {
			return Ok(vec!["id".to_string(), "value".to_string()]);
		}

		Ok(vec![])
	}
}
