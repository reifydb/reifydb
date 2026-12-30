// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog_api::catalog::sink::{SinkCatalog, SinkToCreate};
use reifydb_model::interface::catalog::{id::object::NamespaceId, sink::Sink};
use reifydb_transaction_api::transaction::{Transaction, admin::AdminTransaction};
use reifydb_value::error::ValueError;

use crate::catalog::CatalogImpl;

impl SinkCatalog for CatalogImpl {
	fn find_sink_by_name(
		&self,
		txn: &mut Transaction<'_>,
		namespace: NamespaceId,
		name: &str,
	) -> Result<Option<Sink>, ValueError> {
		CatalogImpl::find_sink_by_name(self, txn, namespace, name)
	}

	fn create_sink(&self, txn: &mut AdminTransaction, to_create: SinkToCreate) -> Result<Sink, ValueError> {
		CatalogImpl::create_sink(self, txn, to_create)
	}

	fn drop_sink(&self, txn: &mut AdminTransaction, sink: Sink) -> Result<(), ValueError> {
		CatalogImpl::drop_sink(self, txn, sink)
	}

	fn list_sinks_all(&self, txn: &mut Transaction<'_>) -> Result<Vec<Sink>, ValueError> {
		CatalogImpl::list_sinks_all(self, txn)
	}
}
