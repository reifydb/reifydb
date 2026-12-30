// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog_api::catalog::windowed_view_group::{WindowedViewGroupCatalog, WindowedViewGroupToCreate};
use reifydb_model::interface::catalog::{id::object::NamespaceId, windowed_view_group::WindowedViewGroup};
use reifydb_transaction_api::transaction::{Transaction, admin::AdminTransaction};
use reifydb_value::error::ValueError;

use crate::catalog::CatalogImpl;

impl WindowedViewGroupCatalog for CatalogImpl {
	fn find_windowed_view_group_by_name(
		&self,
		txn: &mut Transaction<'_>,
		namespace: NamespaceId,
		name: &str,
	) -> Result<Option<WindowedViewGroup>, ValueError> {
		CatalogImpl::find_windowed_view_group_by_name(self, txn, namespace, name)
	}

	fn create_windowed_view_group(
		&self,
		txn: &mut AdminTransaction,
		to_create: WindowedViewGroupToCreate,
	) -> Result<WindowedViewGroup, ValueError> {
		CatalogImpl::create_windowed_view_group(self, txn, to_create)
	}

	fn drop_windowed_view_group(
		&self,
		txn: &mut AdminTransaction,
		group: WindowedViewGroup,
	) -> Result<(), ValueError> {
		CatalogImpl::drop_windowed_view_group(self, txn, group)
	}

	fn list_windowed_view_groups_all(
		&self,
		txn: &mut Transaction<'_>,
	) -> Result<Vec<WindowedViewGroup>, ValueError> {
		CatalogImpl::list_windowed_view_groups_all(self, txn)
	}
}
