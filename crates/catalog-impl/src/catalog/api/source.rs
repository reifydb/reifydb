// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog_api::catalog::source::{SourceCatalog, SourceToCreate};
use reifydb_model::interface::catalog::{id::object::NamespaceId, source::Source};
use reifydb_transaction_api::transaction::{Transaction, admin::AdminTransaction};
use reifydb_value::error::ValueError;

use crate::catalog::CatalogImpl;

impl SourceCatalog for CatalogImpl {
	fn find_source_by_name(
		&self,
		txn: &mut Transaction<'_>,
		namespace: NamespaceId,
		name: &str,
	) -> Result<Option<Source>, ValueError> {
		CatalogImpl::find_source_by_name(self, txn, namespace, name)
	}

	fn create_source(&self, txn: &mut AdminTransaction, to_create: SourceToCreate) -> Result<Source, ValueError> {
		CatalogImpl::create_source(self, txn, to_create)
	}

	fn drop_source(&self, txn: &mut AdminTransaction, source: Source) -> Result<(), ValueError> {
		CatalogImpl::drop_source(self, txn, source)
	}

	fn list_sources_all(&self, txn: &mut Transaction<'_>) -> Result<Vec<Source>, ValueError> {
		CatalogImpl::list_sources_all(self, txn)
	}
}
