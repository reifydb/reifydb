// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog_api::catalog::procedure::{ProcedureCatalog, ProcedureToCreate, ResolvedProcedure};
use reifydb_model::interface::catalog::{
	id::{object::NamespaceId, routine::ProcedureId},
	procedure::Procedure,
};
use reifydb_transaction_api::transaction::{Transaction, admin::AdminTransaction};
use reifydb_value::{error::ValueError, value::sumtype::VariantRef};

use crate::catalog::CatalogImpl;

impl ProcedureCatalog for CatalogImpl {
	fn find_procedure_by_name(
		&self,
		txn: &mut Transaction<'_>,
		namespace: NamespaceId,
		name: &str,
	) -> Result<Option<Procedure>, ValueError> {
		CatalogImpl::find_procedure_by_name(self, txn, namespace, name)
	}

	fn find_procedure_by_qualified_name(
		&self,
		txn: &mut Transaction<'_>,
		qualified_name: &str,
	) -> Result<Option<ResolvedProcedure>, ValueError> {
		CatalogImpl::find_procedure_by_qualified_name(self, txn, qualified_name)
	}

	fn list_procedures_for_variant(
		&self,
		txn: &mut Transaction<'_>,
		variant: VariantRef,
	) -> Result<Vec<Procedure>, ValueError> {
		CatalogImpl::list_procedures_for_variant(self, txn, variant)
	}

	fn create_procedure(
		&self,
		txn: &mut AdminTransaction,
		to_create: ProcedureToCreate,
	) -> Result<Procedure, ValueError> {
		CatalogImpl::create_procedure(self, txn, to_create)
	}

	fn list_procedures_all(&self, txn: &mut Transaction<'_>) -> Result<Vec<Procedure>, ValueError> {
		CatalogImpl::list_procedures_all(self, txn)
	}

	fn drop_procedure(&self, txn: &mut AdminTransaction, id: ProcedureId) -> Result<(), ValueError> {
		CatalogImpl::drop_procedure(self, txn, id)
	}
}
