// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog_api::catalog::binding::{BindingCatalog, BindingToCreate};
use reifydb_model::interface::catalog::{
	binding::{Binding, BindingProtocol},
	id::{connector::BindingId, object::NamespaceId, routine::ProcedureId},
};
use reifydb_transaction_api::transaction::{Transaction, admin::AdminTransaction};
use reifydb_value::error::ValueError;

use crate::catalog::CatalogImpl;

impl BindingCatalog for CatalogImpl {
	fn find_binding(&self, txn: &mut Transaction<'_>, id: BindingId) -> Result<Option<Binding>, ValueError> {
		CatalogImpl::find_binding(self, txn, id)
	}

	fn find_binding_by_name(
		&self,
		txn: &mut Transaction<'_>,
		namespace: NamespaceId,
		name: &str,
	) -> Result<Option<Binding>, ValueError> {
		CatalogImpl::find_binding_by_name(self, txn, namespace, name)
	}

	fn list_bindings_for_procedure(
		&self,
		txn: &mut Transaction<'_>,
		procedure_id: ProcedureId,
	) -> Result<Vec<Binding>, ValueError> {
		CatalogImpl::list_bindings_for_procedure(self, txn, procedure_id)
	}

	fn find_binding_by_protocol(
		&self,
		txn: &mut AdminTransaction,
		protocol: &BindingProtocol,
	) -> Result<Option<Binding>, ValueError> {
		CatalogImpl::find_binding_by_protocol(self, txn, protocol)
	}

	fn create_binding(
		&self,
		txn: &mut AdminTransaction,
		to_create: BindingToCreate,
	) -> Result<Binding, ValueError> {
		CatalogImpl::create_binding(self, txn, to_create)
	}

	fn list_bindings_all(&self, txn: &mut Transaction<'_>) -> Result<Vec<Binding>, ValueError> {
		CatalogImpl::list_bindings_all(self, txn)
	}

	fn drop_binding(&self, txn: &mut AdminTransaction, id: BindingId) -> Result<(), ValueError> {
		CatalogImpl::drop_binding(self, txn, id)
	}
}
