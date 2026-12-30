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
use reifydb_value::error::ValueError;

pub trait ResolveCatalog {
	fn resolve_namespace(
		&self,
		txn: &mut Transaction<'_>,
		namespace_id: NamespaceId,
	) -> Result<ResolvedNamespace, ValueError>;

	fn resolve_table(&self, txn: &mut Transaction<'_>, table_id: TableId) -> Result<ResolvedTable, ValueError>;

	fn resolve_view(&self, txn: &mut Transaction<'_>, view_id: ViewId) -> Result<ResolvedView, ValueError>;

	fn resolve_ringbuffer(
		&self,
		txn: &mut Transaction<'_>,
		ringbuffer_id: RingBufferId,
	) -> Result<ResolvedRingBuffer, ValueError>;

	fn resolve_column_names(
		&self,
		txn: &mut Transaction<'_>,
		namespace_name: &str,
		target_name: &str,
	) -> Result<Vec<String>, ValueError>;
}
