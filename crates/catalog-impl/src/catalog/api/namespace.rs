// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog_api::catalog::namespace::{NamespaceCatalog, NamespaceToCreate};
use reifydb_model::interface::catalog::{id::object::NamespaceId, namespace::Namespace};
use reifydb_transaction_api::transaction::{Transaction, admin::AdminTransaction};
use reifydb_value::{error::ValueError, fragment::Fragment};

use crate::catalog::CatalogImpl;

impl NamespaceCatalog for CatalogImpl {
	fn find_namespace(&self, txn: &mut Transaction<'_>, id: NamespaceId) -> Result<Option<Namespace>, ValueError> {
		CatalogImpl::find_namespace(self, txn, id)
	}

	fn find_namespace_by_name(
		&self,
		txn: &mut Transaction<'_>,
		name: &str,
	) -> Result<Option<Namespace>, ValueError> {
		CatalogImpl::find_namespace_by_name(self, txn, name)
	}

	fn find_namespace_by_segments(
		&self,
		txn: &mut Transaction<'_>,
		segments: &[&str],
	) -> Result<Option<Namespace>, ValueError> {
		CatalogImpl::find_namespace_by_segments(self, txn, segments)
	}

	fn find_namespace_by_path(
		&self,
		txn: &mut Transaction<'_>,
		path: &str,
	) -> Result<Option<Namespace>, ValueError> {
		CatalogImpl::find_namespace_by_path(self, txn, path)
	}

	fn get_namespace(&self, txn: &mut Transaction<'_>, id: NamespaceId) -> Result<Namespace, ValueError> {
		CatalogImpl::get_namespace(self, txn, id)
	}

	fn get_namespace_by_name(&self, txn: &mut Transaction<'_>, name: Fragment) -> Result<Namespace, ValueError> {
		CatalogImpl::get_namespace_by_name(self, txn, name)
	}

	fn create_namespace(
		&self,
		txn: &mut AdminTransaction,
		to_create: NamespaceToCreate,
	) -> Result<Namespace, ValueError> {
		CatalogImpl::create_namespace(self, txn, to_create)
	}

	fn create_namespace_with_id(
		&self,
		txn: &mut AdminTransaction,
		namespace_id: NamespaceId,
		to_create: NamespaceToCreate,
	) -> Result<Namespace, ValueError> {
		CatalogImpl::create_namespace_with_id(self, txn, namespace_id, to_create)
	}

	fn drop_namespace(&self, txn: &mut AdminTransaction, namespace: Namespace) -> Result<(), ValueError> {
		CatalogImpl::drop_namespace(self, txn, namespace)
	}

	fn list_namespaces_all(&self, txn: &mut Transaction<'_>) -> Result<Vec<Namespace>, ValueError> {
		CatalogImpl::list_namespaces_all(self, txn)
	}

	fn update_namespace_grpc(
		&self,
		txn: &mut AdminTransaction,
		namespace_id: NamespaceId,
		grpc: Option<String>,
	) -> Result<(), ValueError> {
		CatalogImpl::update_namespace_grpc(self, txn, namespace_id, grpc)
	}
}
