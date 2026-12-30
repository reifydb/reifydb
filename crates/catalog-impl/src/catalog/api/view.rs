// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog_api::catalog::{
	name::NameAllowed,
	view::{ViewCatalog, ViewToCreate},
};
use reifydb_codec::row::{bytes::EncodedBytes, shape::registered::RegisteredRowShape};
use reifydb_model::interface::catalog::{
	id::{
		buffer::QueueId,
		object::{NamespaceId, ViewId},
	},
	view::View,
};
use reifydb_transaction_api::transaction::{Transaction, admin::AdminTransaction};
use reifydb_value::error::ValueError;

use crate::{CatalogStore, catalog::CatalogImpl};

impl ViewCatalog for CatalogImpl {
	fn find_view(&self, txn: &mut Transaction<'_>, id: ViewId) -> Result<Option<View>, ValueError> {
		CatalogImpl::find_view(self, txn, id)
	}

	fn find_view_by_name(
		&self,
		txn: &mut Transaction<'_>,
		namespace: NamespaceId,
		name: &str,
	) -> Result<Option<View>, ValueError> {
		CatalogImpl::find_view_by_name(self, txn, namespace, name)
	}

	fn get_view(&self, txn: &mut Transaction<'_>, id: ViewId) -> Result<View, ValueError> {
		CatalogImpl::get_view(self, txn, id)
	}

	fn create_deferred_view(
		&self,
		txn: &mut AdminTransaction,
		to_create: ViewToCreate,
	) -> Result<View, ValueError> {
		CatalogImpl::create_deferred_view(self, txn, to_create)
	}

	fn create_deferred_view_allowing(
		&self,
		txn: &mut AdminTransaction,
		to_create: ViewToCreate,
		allowed: NameAllowed,
	) -> Result<View, ValueError> {
		CatalogImpl::create_deferred_view_allowing(self, txn, to_create, allowed)
	}

	fn find_view_shape(&self, txn: &mut Transaction<'_>, view: &View) -> Result<RegisteredRowShape, ValueError> {
		CatalogImpl::find_view_shape(self, txn, view)
	}

	fn create_transactional_view(
		&self,
		txn: &mut AdminTransaction,
		to_create: ViewToCreate,
	) -> Result<View, ValueError> {
		CatalogImpl::create_transactional_view(self, txn, to_create)
	}

	fn drop_view(&self, txn: &mut AdminTransaction, view: View) -> Result<(), ValueError> {
		CatalogImpl::drop_view(self, txn, view)
	}

	fn list_views_all(&self, txn: &mut Transaction<'_>) -> Result<Vec<View>, ValueError> {
		CatalogImpl::list_views_all(self, txn)
	}

	fn view_queue_id(&self, row: &EncodedBytes) -> QueueId {
		CatalogStore::view_queue_id(row)
	}
}
