// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_catalog_api::catalog::vtable::VtableCatalog;
use reifydb_model::interface::catalog::{id::object::NamespaceId, vtable::VTable};
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::error::ValueError;

use crate::catalog::CatalogImpl;

impl VtableCatalog for CatalogImpl {
	fn register_vtable_user(&self, def: Arc<VTable>) -> Result<(), ValueError> {
		CatalogImpl::register_vtable_user(self, def)
	}

	fn find_vtable_user_by_name(
		&self,
		_txn: &mut Transaction<'_>,
		namespace: NamespaceId,
		name: &str,
	) -> Option<Arc<VTable>> {
		CatalogImpl::find_vtable_user_by_name(self, _txn, namespace, name)
	}

	fn list_user_vtables(&self) -> Vec<Arc<VTable>> {
		CatalogImpl::list_user_vtables(self)
	}
}
