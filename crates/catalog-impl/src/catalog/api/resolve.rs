// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog_api::catalog::resolve::ResolveCatalog;
use reifydb_model::interface::{
	catalog::id::{
		buffer::RingBufferId,
		object::{NamespaceId, TableId, ViewId},
	},
	resolved::{ResolvedNamespace, buffer::ResolvedRingBuffer, table::ResolvedTable, view::ResolvedView},
};
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::error::ValueError;

use crate::catalog::CatalogImpl;

impl ResolveCatalog for CatalogImpl {
	fn resolve_namespace(
		&self,
		txn: &mut Transaction<'_>,
		namespace_id: NamespaceId,
	) -> Result<ResolvedNamespace, ValueError> {
		CatalogImpl::resolve_namespace(self, txn, namespace_id)
	}

	fn resolve_table(&self, txn: &mut Transaction<'_>, table_id: TableId) -> Result<ResolvedTable, ValueError> {
		CatalogImpl::resolve_table(self, txn, table_id)
	}

	fn resolve_view(&self, txn: &mut Transaction<'_>, view_id: ViewId) -> Result<ResolvedView, ValueError> {
		CatalogImpl::resolve_view(self, txn, view_id)
	}

	fn resolve_ringbuffer(
		&self,
		txn: &mut Transaction<'_>,
		ringbuffer_id: RingBufferId,
	) -> Result<ResolvedRingBuffer, ValueError> {
		CatalogImpl::resolve_ringbuffer(self, txn, ringbuffer_id)
	}

	fn resolve_column_names(
		&self,
		txn: &mut Transaction<'_>,
		namespace_name: &str,
		target_name: &str,
	) -> Result<Vec<String>, ValueError> {
		CatalogImpl::resolve_column_names(self, txn, namespace_name, target_name)
	}
}
