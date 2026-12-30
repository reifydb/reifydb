// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog_api::catalog::sumtype::{SumTypeToCreate, SumtypeCatalog};
use reifydb_model::interface::catalog::{id::object::NamespaceId, sumtype::SumType};
use reifydb_transaction_api::transaction::{Transaction, admin::AdminTransaction};
use reifydb_value::{error::ValueError, value::sumtype::SumTypeId};

use crate::catalog::CatalogImpl;

impl SumtypeCatalog for CatalogImpl {
	fn find_sumtype(&self, txn: &mut Transaction<'_>, id: SumTypeId) -> Result<Option<SumType>, ValueError> {
		CatalogImpl::find_sumtype(self, txn, id)
	}

	fn find_sumtype_by_name(
		&self,
		txn: &mut Transaction<'_>,
		namespace: NamespaceId,
		name: &str,
	) -> Result<Option<SumType>, ValueError> {
		CatalogImpl::find_sumtype_by_name(self, txn, namespace, name)
	}

	fn get_sumtype(&self, txn: &mut Transaction<'_>, id: SumTypeId) -> Result<SumType, ValueError> {
		CatalogImpl::get_sumtype(self, txn, id)
	}

	fn enum_name(&self, txn: &mut Transaction<'_>, id: SumTypeId) -> Result<String, ValueError> {
		CatalogImpl::enum_name(self, txn, id)
	}

	fn create_sumtype(
		&self,
		txn: &mut AdminTransaction,
		to_create: SumTypeToCreate,
	) -> Result<SumType, ValueError> {
		CatalogImpl::create_sumtype(self, txn, to_create)
	}

	fn drop_sumtype(&self, txn: &mut AdminTransaction, sumtype: SumType) -> Result<(), ValueError> {
		CatalogImpl::drop_sumtype(self, txn, sumtype)
	}

	fn list_sumtypes(&self, txn: &mut Transaction<'_>, namespace: NamespaceId) -> Result<Vec<SumType>, ValueError> {
		CatalogImpl::list_sumtypes(self, txn, namespace)
	}
}
